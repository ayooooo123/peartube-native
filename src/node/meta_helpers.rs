//! Helper primitives for PearTube's P2P Metadata & Artwork Engine (`src/node/meta-helpers.js`).
//!
//! Includes:
//! - [`ArtDiskCache`]: flat bounded disk LRU under `<storage>/meta-art-cache/` (`index.json` +
//!   `<hash>.bin`) with BLAKE2b verification on read and atomic writes.
//! - [`MetaApply`]: deterministic ACL-gated Autobee `Handlers` for multi-writer Metadata channels
//!   (owner/mod/writer roles, immutable shard ownership, cross-writer artwork dedup, and
//!   fast-forward `is_trusted`).
//! - Shared list/index-bucket builders and `meta-sources.json` / `meta-channel.json` persistence.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use autobee::apply_calls::{AddWriterOptions, ApplyCalls, BoxFuture, Error, Result as ApplyResult};
use autobee::apply_view::{FastForwardOptions, Handlers};
use autobee::types::{Key, Node};
use autobee::updates::Changes;
use bytes::Bytes;
use hyperbee::{Bee, ReadOptions};
use hypercore::crypto::{self, KeyPair};
use hypercore_storage::{HashAlgo, Manifest, SignatureAlgo, Signer};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::meta_image::sniff_art_header;
use crate::meta_wire::{
    ArtBlobPtr, MAX_ART_BYTES, MAX_LIST_IDS, META_KINDS, MetaCard, MetaDetail, MetaDetailItem,
    MetaExternalId, MetaIndexBucket, MetaIndexHit, MetaList, MetaOp, art_hash_hex, art_mime_code,
    art_mime_from_code, canonical_meta_id, decode_card, decode_detail, decode_meta_op,
    decode_shard_entry, encode_card, encode_detail, fold_prefix3, fold_text,
};
use crate::protocol::{
    ParsedUri, ROLES, clean_text, hex_decode, hex_encode, is_hex64, js_trim, parse_uri,
};

const REFERENCE_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_CACHE_ART_BYTES: usize = 256 * 1024;
pub const MAX_BUCKET_CAP: usize = 48;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u128::from(u64::MAX)) as u64)
}

pub fn pad5(n: u16) -> String {
    format!("{n:05}")
}

pub fn is_removable_key(k: &str) -> bool {
    k.starts_with("card/")
        || k.starts_with("detail/")
        || k.starts_with("art/")
        || k.starts_with("shard/")
}

pub fn as_mime_code(mime: &str) -> Result<u8, String> {
    art_mime_code(mime).ok_or_else(|| format!("Unsupported artwork mime: {mime}"))
}

pub fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    let lower = text.trim().to_ascii_lowercase();
    if !is_hex64(&lower) {
        return None;
    }
    let bytes = hex_decode(&lower)?;
    <[u8; 32]>::try_from(bytes).ok()
}

/// Computes the deterministic Hypercore manifest key for a newly generated founder `KeyPair`.
pub fn manifest_key_for_key_pair(key_pair: &KeyPair, manifest_version: u64) -> [u8; 32] {
    crypto::manifest_hash(&Manifest {
        version: manifest_version,
        hash: HashAlgo::Blake2b,
        allow_patch: false,
        quorum: 1,
        signers: vec![Signer {
            signature: SignatureAlgo::Ed25519,
            namespace: crypto::default_namespace(),
            public_key: key_pair.public_key,
        }],
        prologue: None,
        linked: None,
        user_data: None,
    })
}

/// Parsed metadata channel subscription spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaSourceSpec {
    pub key: String,
    pub alias: String,
    pub seed_full: Option<bool>,
}

/// Parses a `peartube://meta/<64hex>[?name=...]` URI or raw 64-hex key.
pub fn parse_meta_spec(
    spec: &str,
    alias: Option<&str>,
    seed_full: Option<bool>,
) -> Result<MetaSourceSpec, String> {
    let raw = spec.trim();
    let lower = raw.to_ascii_lowercase();
    if is_hex64(&lower) {
        return Ok(MetaSourceSpec {
            key: lower,
            alias: clean_text(alias, ""),
            seed_full,
        });
    }
    let parsed = parse_uri(raw).map_err(|_| "Expected a peartube://meta/ URI or 64-hex key")?;
    let ParsedUri::Meta {
        key,
        alias: uri_alias,
    } = parsed
    else {
        return Err("Expected a peartube://meta/ URI or 64-hex key".to_owned());
    };
    let final_alias = match alias {
        Some(explicit) => clean_text(Some(explicit), ""),
        None => clean_text(Some(&uri_alias), ""),
    };
    Ok(MetaSourceSpec {
        key,
        alias: final_alias,
        seed_full,
    })
}

/// Parses either a JSON string or `{ uri?, key?, alias?, seedFull? }` object into `MetaSourceSpec`.
pub fn parse_meta_spec_value(value: &Value) -> Result<MetaSourceSpec, String> {
    if let Some(s) = value.as_str() {
        return parse_meta_spec(s, None, None);
    }
    let Some(obj) = value.as_object() else {
        return Err("Metadata source URI or 64-hex key required".to_owned());
    };
    let raw = obj
        .get("uri")
        .or_else(|| obj.get("key"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let alias = obj.get("alias").and_then(Value::as_str);
    let seed_full = obj.get("seedFull").and_then(Value::as_bool);
    parse_meta_spec(raw, alias, seed_full)
}

// --- Public API result types (camelCase JSON parity with JS) ---

/// Summary of an active metadata channel source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaSourceInfo {
    pub key: String,
    pub uri: String,
    pub alias: String,
    pub writable: bool,
    pub writer_key: String,
    pub seed_full: bool,
    pub active: bool,
}

/// A `MetaCard` tagged with the channel hex or `peer:<prefix>` that supplied it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaCardWithSource {
    #[serde(flatten)]
    pub card: MetaCard,
    pub source: String,
}

/// A `MetaDetail` tagged with the channel hex or `peer:<prefix>` that supplied it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaDetailWithSource {
    #[serde(flatten)]
    pub detail: MetaDetail,
    pub source: String,
}

/// Verified artwork bytes resolved from disk cache, a subscribed metadata channel, or peer mesh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedArt {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub width: u16,
    pub height: u16,
    pub hash: String,
    pub cached: bool,
    pub source: String,
}

/// Result of storing or deduplicating an artwork blob into a writable metadata channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredArt {
    pub hash: String,
    pub ptr: ArtBlobPtr,
    pub deduplicated: bool,
}

/// A `MetaList` hydrated with its resolved `MetaCardWithSource` entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaListWithCards {
    #[serde(flatten)]
    pub list: MetaList,
    pub cards: Vec<MetaCardWithSource>,
    pub source: String,
}

/// A search hit returned by `MetaStore::search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaSearchHit {
    #[serde(flatten)]
    pub hit: MetaIndexHit,
    pub kind: String,
    pub source: String,
}

/// Result of granting a writer on a metadata channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaGrantResult {
    pub granted: bool,
    pub writer: String,
    pub role: String,
    pub alias: String,
    pub indexer: bool,
}

/// Result of revoking a writer on a metadata channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaRevokeResult {
    pub revoked: bool,
    pub writer: String,
}

const MAX_LOOKUP_BUCKETS: usize = 4;

/// The index buckets (`idx/<kind>/<prefix>`) that can hold a title answering `query`
/// (`bucketPrefixes`). The mirror files a title under its squashed 3-letter prefix and under the
/// prefix of every title and subtitle word of 3 or more letters, keeping each bucket's 48
/// best-scored titles, so a crowded prefix like "the" drops most of its titles. Each significant
/// query word's own bucket is read instead (a leading the/a/an is skipped); a query with no such
/// word reads its squashed prefix, which is where a short title like "Up" sits.
pub fn bucket_prefixes(query: &str) -> Vec<String> {
    let folded = fold_text(query);
    let ws: Vec<&str> = folded.split(' ').filter(|w| !w.is_empty()).collect();
    let sig = if ws.len() > 1 && matches!(ws[0], "the" | "a" | "an") {
        &ws[1..]
    } else {
        &ws[..]
    };
    let mut out: Vec<String> = Vec::new();
    for w in sig {
        if w.chars().count() >= 3 {
            let pfx = fold_prefix3(w);
            if !out.contains(&pfx) {
                out.push(pfx);
            }
        }
    }
    if out.is_empty() {
        let pfx = fold_prefix3(query);
        if !pfx.is_empty() {
            out.push(pfx);
        }
    }
    out.truncate(MAX_LOOKUP_BUCKETS);
    out
}

/// The query words a bucket hit must answer: search words, or every folded word when none
/// qualifies (a one-letter title).
pub fn meta_query_words(query: &str) -> Vec<String> {
    let ws = crate::search::words(query);
    if !ws.is_empty() {
        return ws;
    }
    fold_text(query)
        .split(' ')
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Whether a bucket hit answers every query word, over its title, subtitle and year.
pub fn bucket_hit_matches(hit: &MetaIndexHit, ws: &[String]) -> bool {
    let year = if hit.year > 0 {
        hit.year.to_string()
    } else {
        String::new()
    };
    crate::search::matches_words(
        &crate::search::fold(&format!("{} {} {}", hit.title, hit.subtitle, year)),
        ws,
    )
}

/// A bucket hit's rank (`rankTitle`, the title's year counted): exact title first.
pub fn bucket_hit_rank(hit: &MetaIndexHit, ws: &[String]) -> i64 {
    if hit.year > 0 {
        crate::search::rank_title(&format!("{} {}", hit.title, hit.year), ws)
    } else {
        crate::search::rank_title(&hit.title, ws)
    }
}

/// Runs every source's read at once, each for at most `timeout`. Once one answers with hits, the
/// rest get `grace` more, so a slow or unreachable source never holds back what a fast one has.
/// Answers arrive in completion order.
pub async fn gather_sources<T, F>(reads: Vec<F>, timeout: Duration, grace: Duration) -> Vec<Vec<T>>
where
    F: std::future::Future<Output = Vec<T>>,
{
    use futures_util::stream::{FuturesUnordered, StreamExt};
    let mut pending: FuturesUnordered<_> = reads
        .into_iter()
        .map(|read| async move {
            tokio::time::timeout(timeout, read)
                .await
                .unwrap_or_default()
        })
        .collect();
    let mut out = Vec::new();
    let mut deadline: Option<tokio::time::Instant> = None;
    loop {
        let next = match deadline {
            Some(at) => match tokio::time::timeout_at(at, pending.next()).await {
                Ok(next) => next,
                Err(_) => break,
            },
            None => pending.next().await,
        };
        let Some(hits) = next else { break };
        if !hits.is_empty() && deadline.is_none() {
            deadline = Some(tokio::time::Instant::now() + grace);
        }
        out.push(hits);
    }
    out
}

// --- Snapshot list & index bucket generation (shared between MetaStore & MetaMirror) ---

fn shelf_spec(kind: &str) -> Option<(&'static str, &'static str)> {
    match kind {
        "movie" => Some(("popular", "Popular Movies")),
        "series" => Some(("popular", "Popular Series")),
        "album" => Some(("featured", "Featured Albums")),
        "artist" => Some(("featured", "Featured Artists")),
        _ => None,
    }
}

fn compare_cards(a: &MetaCard, b: &MetaCard) -> std::cmp::Ordering {
    b.rating_x10
        .cmp(&a.rating_x10)
        .then_with(|| b.year.cmp(&a.year))
        .then_with(|| a.title.cmp(&b.title))
        .then_with(|| a.id.cmp(&b.id))
}

fn card_score(card: &MetaCard) -> u16 {
    let rating_part = u32::from(card.rating_x10) * 10;
    let year_part = if card.year > 1950 {
        u32::from(card.year - 1950).min(100)
    } else {
        0
    };
    let poster_part = if card.poster_hash.is_empty() { 0 } else { 50 };
    (rating_part + year_part + poster_part).min(u32::from(u16::MAX)) as u16
}

fn prefixes_for_card(card: &MetaCard) -> Vec<String> {
    let mut out = Vec::new();
    let title_pfx = fold_prefix3(&card.title);
    if !title_pfx.is_empty() {
        out.push(title_pfx);
    }
    for field in [&card.title, &card.subtitle] {
        let folded = fold_text(field);
        if folded.is_empty() {
            continue;
        }
        for word in folded.split(' ') {
            if word.chars().count() < 3 {
                continue;
            }
            let pfx = fold_prefix3(word);
            if !pfx.is_empty() && !out.contains(&pfx) {
                out.push(pfx);
            }
        }
    }
    out
}

fn genre_slug(name: &str) -> String {
    let folded = fold_text(name);
    let slug: String = folded
        .split_whitespace()
        .collect::<Vec<_>>()
        .join("-")
        .chars()
        .take(48)
        .collect();
    if slug.is_empty() {
        String::new()
    } else {
        format!("genre/{slug}")
    }
}

fn add_card_to_buckets(
    card: &MetaCard,
    bucket_map: &mut HashMap<(String, String), HashMap<String, MetaIndexHit>>,
) {
    let hit = MetaIndexHit {
        id: card.id.clone(),
        title: card.title.clone(),
        subtitle: card.subtitle.clone(),
        year: card.year,
        score: card_score(card),
        thumb_hash: card.thumb_hash.clone(),
        poster_hash: card.poster_hash.clone(),
    };
    for prefix in prefixes_for_card(card) {
        let by_id = bucket_map.entry((card.kind.clone(), prefix)).or_default();
        by_id.entry(card.id.clone()).or_insert_with(|| hit.clone());
    }
}

/// Builds shelf lists, per-genre lists, extra curated lists, and 3-char prefix search buckets
/// from a metadata channel's cards (matches JS `buildListsAndBuckets`).
pub fn build_lists_and_buckets(
    cards: &[MetaCard],
    extra_lists: &[MetaList],
    max_hits_per_bucket: usize,
) -> (Vec<MetaList>, Vec<MetaIndexBucket>) {
    let now = now_unix_ms();
    let mut sorted: Vec<&MetaCard> = cards.iter().collect();
    sorted.sort_by(|a, b| compare_cards(a, b));
    let cap = max_hits_per_bucket.clamp(1, MAX_BUCKET_CAP);

    let mut by_kind: HashMap<String, Vec<String>> = HashMap::new();
    let mut by_genre: HashMap<(String, String), (String, Vec<String>)> = HashMap::new();
    let mut bucket_map: HashMap<(String, String), HashMap<String, MetaIndexHit>> = HashMap::new();

    for card in sorted {
        by_kind
            .entry(card.kind.clone())
            .or_default()
            .push(card.id.clone());
        if card.kind == "movie" || card.kind == "series" {
            for genre in &card.genres {
                let slug = genre_slug(genre);
                if slug.is_empty() {
                    continue;
                }
                let entry = by_genre
                    .entry((card.kind.clone(), slug))
                    .or_insert_with(|| (genre.clone(), Vec::new()));
                entry.1.push(card.id.clone());
            }
        }
        add_card_to_buckets(card, &mut bucket_map);
    }

    let mut list_map: HashMap<(String, String), MetaList> = HashMap::new();
    for (kind, mut ids) in by_kind {
        if let Some((slug, title)) = shelf_spec(&kind)
            && !ids.is_empty()
        {
            ids.truncate(MAX_LIST_IDS);
            list_map.insert(
                (kind.clone(), slug.to_owned()),
                MetaList {
                    kind,
                    slug: slug.to_owned(),
                    title: title.to_owned(),
                    ids,
                    updated_at: now,
                },
            );
        }
    }
    for ((kind, slug), (title, mut ids)) in by_genre {
        if !ids.is_empty() {
            ids.truncate(MAX_LIST_IDS);
            list_map.insert(
                (kind.clone(), slug.clone()),
                MetaList {
                    kind,
                    slug,
                    title,
                    ids,
                    updated_at: now,
                },
            );
        }
    }
    for extra in extra_lists {
        let kind = extra.kind.trim().to_ascii_lowercase();
        let slug = extra.slug.trim().to_ascii_lowercase();
        if kind.is_empty() || slug.is_empty() {
            continue;
        }
        let mut item = extra.clone();
        item.kind = kind.clone();
        item.slug = slug.clone();
        if item.updated_at == 0 {
            item.updated_at = now;
        }
        list_map.insert((kind, slug), item);
    }

    let mut buckets = Vec::with_capacity(bucket_map.len());
    for ((kind, prefix), by_id) in bucket_map {
        let mut hits: Vec<MetaIndexHit> = by_id.into_values().collect();
        hits.sort_by(|a, b| {
            b.score
                .cmp(&a.score)
                .then_with(|| b.year.cmp(&a.year))
                .then_with(|| a.title.cmp(&b.title))
                .then_with(|| a.id.cmp(&b.id))
        });
        hits.truncate(cap);
        buckets.push(MetaIndexBucket {
            kind,
            prefix,
            hits,
            updated_at: now,
        });
    }

    (list_map.into_values().collect(), buckets)
}

// --- Flat bounded disk LRU cache for verified artwork ---

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiskIndexEntry {
    hash: String,
    size: u64,
    mime_code: u8,
    width: u16,
    height: u16,
}

#[derive(Default)]
struct ArtCacheState {
    /// Oldest entry at front, most recently used at back.
    order: VecDeque<DiskIndexEntry>,
    total_bytes: u64,
}

impl ArtCacheState {
    fn find(&self, hash: &str) -> Option<&DiskIndexEntry> {
        self.order.iter().find(|e| e.hash == hash)
    }

    fn remove_entry(&mut self, hash: &str) -> Option<DiskIndexEntry> {
        let pos = self.order.iter().position(|e| e.hash == hash)?;
        let removed = self.order.remove(pos)?;
        self.total_bytes = self.total_bytes.saturating_sub(removed.size);
        Some(removed)
    }

    fn touch(&mut self, hash: &str) -> Option<DiskIndexEntry> {
        let entry = self.remove_entry(hash)?;
        self.total_bytes = self.total_bytes.saturating_add(entry.size);
        self.order.push_back(entry.clone());
        Some(entry)
    }

    fn upsert(&mut self, entry: DiskIndexEntry) {
        let _ = self.remove_entry(&entry.hash);
        self.total_bytes = self.total_bytes.saturating_add(entry.size);
        self.order.push_back(entry);
    }

    fn evict_over(&mut self, max_bytes: u64) -> Vec<String> {
        let mut evicted = Vec::new();
        while self.total_bytes > max_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(oldest.size);
            evicted.push(oldest.hash);
        }
        evicted
    }
}

/// Flat bounded disk LRU cache under `<storage>/meta-art-cache/` (`index.json` + `<hash>.bin`).
pub struct ArtDiskCache {
    dir: PathBuf,
    max_bytes: AtomicU64,
    tmp_seq: AtomicU64,
    state: Mutex<ArtCacheState>,
}

impl ArtDiskCache {
    pub fn open(dir: PathBuf, max_bytes: u64) -> Arc<Self> {
        let max_bytes = max_bytes.max(1024);
        let cache = Arc::new(Self {
            dir,
            max_bytes: AtomicU64::new(max_bytes),
            tmp_seq: AtomicU64::new(0),
            state: Mutex::new(ArtCacheState::default()),
        });
        cache.load_existing();
        cache
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes.load(Ordering::Relaxed)
    }

    /// Changes the byte ceiling (at least 1024) and evicts the least recently used art over it.
    pub fn set_max_bytes(&self, next: u64) -> u64 {
        let clean = next.max(1024);
        self.max_bytes.store(clean, Ordering::Relaxed);
        let (evicted, snapshot) = {
            let mut st = lock(&self.state);
            let evicted = st.evict_over(clean);
            if evicted.is_empty() {
                return clean;
            }
            let snapshot: Vec<DiskIndexEntry> = st.order.iter().cloned().collect();
            (evicted, snapshot)
        };
        for h in evicted {
            let _ = fs::remove_file(self.bin_path(&h));
        }
        self.persist_index(&snapshot);
        clean
    }

    pub fn total_bytes(&self) -> u64 {
        lock(&self.state).total_bytes
    }

    pub fn len(&self) -> usize {
        lock(&self.state).order.len()
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.state).order.is_empty()
    }

    fn bin_path(&self, hash: &str) -> PathBuf {
        self.dir.join(format!("{hash}.bin"))
    }

    fn index_path(&self) -> PathBuf {
        self.dir.join("index.json")
    }

    fn atomic_write(&self, dest: &Path, data: &[u8]) -> Result<(), String> {
        fs::create_dir_all(&self.dir).map_err(|e| format!("create art cache dir: {e}"))?;
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let tmp = self
            .dir
            .join(format!("tmp.{}.{seq}.tmp", std::process::id()));
        if let Err(err) = write_private_file(&tmp, data) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = fs::rename(&tmp, dest) {
            let _ = fs::remove_file(&tmp);
            return Err(format!("rename cache file: {err}"));
        }
        Ok(())
    }

    fn persist_index(&self, snapshot: &[DiskIndexEntry]) {
        if let Ok(raw) = serde_json::to_vec(snapshot) {
            let _ = self.atomic_write(&self.index_path(), &raw);
        }
    }

    fn load_existing(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut disk_bins: HashMap<String, u64> = HashMap::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.ends_with(".tmp") || name_str.contains(".tmp.") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(stem) = name_str.strip_suffix(".bin") else {
                continue;
            };
            let lower = stem.to_ascii_lowercase();
            if !is_hex64(&lower) {
                continue;
            }
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                disk_bins.insert(lower, meta.len());
            }
        }

        let loaded_index: Vec<DiskIndexEntry> = fs::read(self.index_path())
            .ok()
            .and_then(|raw| serde_json::from_slice(&raw).ok())
            .unwrap_or_default();

        let (evicted, snapshot) = {
            let mut st = lock(&self.state);
            let mut seen = HashSet::new();
            for item in loaded_index {
                let h = item.hash.to_ascii_lowercase();
                if let Some(&actual_size) = disk_bins.get(&h)
                    && seen.insert(h.clone())
                    && art_mime_from_code(item.mime_code).is_some()
                {
                    st.upsert(DiskIndexEntry {
                        hash: h,
                        size: actual_size,
                        mime_code: item.mime_code,
                        width: item.width,
                        height: item.height,
                    });
                }
            }
            // Also track any orphaned `.bin` files not yet in `index.json`.
            for (h, sz) in disk_bins {
                if seen.contains(&h) {
                    continue;
                }
                if let Ok(bytes) = fs::read(self.bin_path(&h))
                    && let Some(hdr) = sniff_art_header(&bytes)
                {
                    st.upsert(DiskIndexEntry {
                        hash: h,
                        size: sz,
                        mime_code: hdr.mime_code,
                        width: hdr.width,
                        height: hdr.height,
                    });
                } else {
                    let _ = fs::remove_file(self.bin_path(&h));
                }
            }
            let evicted = st.evict_over(self.max_bytes());
            let snapshot: Vec<DiskIndexEntry> = st.order.iter().cloned().collect();
            (evicted, snapshot)
        };

        for h in evicted {
            let _ = fs::remove_file(self.bin_path(&h));
        }
        if !snapshot.is_empty() || self.index_path().exists() {
            self.persist_index(&snapshot);
        }
    }

    /// Reads and BLAKE2b-verifies cached artwork bytes. Corrupt files are purged immediately.
    pub fn get(&self, hash_hex: &str) -> Option<ResolvedArt> {
        let hash = hash_hex.trim().to_ascii_lowercase();
        if !is_hex64(&hash) {
            return None;
        }
        let raw = fs::read(self.bin_path(&hash)).ok()?;
        if raw.is_empty() || raw.len() > MAX_ART_BYTES {
            self.remove(&hash);
            return None;
        }
        if art_hash_hex(&raw).ok().as_deref() != Some(hash.as_str()) {
            self.remove(&hash);
            return None;
        }

        let meta = {
            let mut st = lock(&self.state);
            st.touch(&hash).or_else(|| {
                let hdr = sniff_art_header(&raw)?;
                let entry = DiskIndexEntry {
                    hash: hash.clone(),
                    size: raw.len() as u64,
                    mime_code: hdr.mime_code,
                    width: hdr.width,
                    height: hdr.height,
                };
                st.upsert(entry.clone());
                Some(entry)
            })
        };
        let entry = match meta {
            Some(e) => e,
            None => {
                self.remove(&hash);
                return None;
            }
        };
        let Some(mime) = art_mime_from_code(entry.mime_code) else {
            self.remove(&hash);
            return None;
        };
        Some(ResolvedArt {
            bytes: raw,
            mime: mime.to_owned(),
            width: entry.width,
            height: entry.height,
            hash,
            cached: true,
            source: String::new(),
        })
    }

    /// Atomically persists verified artwork bytes and enforces the LRU byte ceiling.
    pub fn put(&self, hash_hex: &str, bytes: &[u8], mime_code: u8, width: u16, height: u16) {
        let hash = hash_hex.trim().to_ascii_lowercase();
        if !is_hex64(&hash)
            || bytes.is_empty()
            || bytes.len() > MAX_ART_BYTES
            || (bytes.len() as u64) > self.max_bytes()
            || art_mime_from_code(mime_code).is_none()
        {
            return;
        }
        if self.atomic_write(&self.bin_path(&hash), bytes).is_err() {
            return;
        }
        let (evicted, snapshot) = {
            let mut st = lock(&self.state);
            st.upsert(DiskIndexEntry {
                hash,
                size: bytes.len() as u64,
                mime_code,
                width,
                height,
            });
            let evicted = st.evict_over(self.max_bytes());
            let snapshot: Vec<DiskIndexEntry> = st.order.iter().cloned().collect();
            (evicted, snapshot)
        };
        for h in evicted {
            let _ = fs::remove_file(self.bin_path(&h));
        }
        self.persist_index(&snapshot);
    }

    /// Removes a single artwork entry from the cache and disk.
    pub fn remove(&self, hash_hex: &str) {
        let hash = hash_hex.trim().to_ascii_lowercase();
        if !is_hex64(&hash) {
            return;
        }
        let snapshot = {
            let mut st = lock(&self.state);
            let had = st.remove_entry(&hash).is_some();
            had.then(|| st.order.iter().cloned().collect::<Vec<_>>())
        };
        let _ = fs::remove_file(self.bin_path(&hash));
        if let Some(snap) = snapshot {
            self.persist_index(&snap);
        }
    }

    /// Returns whether an entry is currently indexed (for diagnostics and tests).
    pub fn contains(&self, hash_hex: &str) -> bool {
        let hash = hash_hex.trim().to_ascii_lowercase();
        lock(&self.state).find(&hash).is_some()
    }

    /// Deletes every cached artwork file and resets the LRU index, returning bytes freed.
    pub fn clear(&self) -> u64 {
        let items: Vec<(String, u64)> = {
            let mut st = lock(&self.state);
            st.total_bytes = 0;
            st.order.drain(..).map(|e| (e.hash, e.size)).collect()
        };
        let mut freed = 0u64;
        for (hash, size) in items {
            if fs::remove_file(self.bin_path(&hash)).is_ok() {
                freed = freed.saturating_add(size);
            }
        }
        let idx = self.index_path();
        if let Ok(meta) = fs::symlink_metadata(&idx)
            && meta.is_file()
            && fs::remove_file(&idx).is_ok()
        {
            freed = freed.saturating_add(meta.len());
        }
        freed
    }
}

// --- Flat bounded disk LRU caches for locally cached metadata cards and details ---

/// A record that a [`RecordDiskCache`] stores in its canonical wire encoding.
pub trait DiskRecord: Sized {
    /// The file extension, with its leading dot.
    const EXT: &'static str;
    fn record_id(&self) -> &str;
    fn encode_record(&self) -> Result<Vec<u8>, String>;
    fn decode_record(raw: &[u8]) -> Result<Self, String>;
}

impl DiskRecord for MetaCard {
    const EXT: &'static str = ".card";

    fn record_id(&self) -> &str {
        &self.id
    }

    fn encode_record(&self) -> Result<Vec<u8>, String> {
        encode_card(self)
    }

    fn decode_record(raw: &[u8]) -> Result<Self, String> {
        decode_card(raw)
    }
}

impl DiskRecord for MetaDetail {
    const EXT: &'static str = ".detail";

    fn record_id(&self) -> &str {
        &self.id
    }

    fn encode_record(&self) -> Result<Vec<u8>, String> {
        encode_detail(self)
    }

    fn decode_record(raw: &[u8]) -> Result<Self, String> {
        decode_detail(raw)
    }
}

#[derive(Default)]
struct RecordCacheState {
    /// Key hash to `(file size, use sequence)`.
    entries: HashMap<String, (u64, u64)>,
    /// Use sequence to key hash. The smallest sequence is the least recently used entry.
    order: BTreeMap<u64, String>,
    next_seq: u64,
    total_bytes: u64,
    max_entries: usize,
    /// `0` means no byte limit.
    max_bytes: u64,
}

impl RecordCacheState {
    fn forget(&mut self, hash: &str) {
        if let Some((size, seq)) = self.entries.remove(hash) {
            self.order.remove(&seq);
            self.total_bytes = self.total_bytes.saturating_sub(size);
        }
    }

    fn touch(&mut self, hash: &str, size: u64) {
        self.forget(hash);
        let seq = self.next_seq;
        self.next_seq += 1;
        self.entries.insert(hash.to_owned(), (size, seq));
        self.order.insert(seq, hash.to_owned());
        self.total_bytes = self.total_bytes.saturating_add(size);
    }

    fn evict(&mut self) -> Vec<String> {
        let mut evicted = Vec::new();
        while self.entries.len() > self.max_entries
            || (self.max_bytes > 0 && self.total_bytes > self.max_bytes)
        {
            let Some((_, hash)) = self.order.pop_first() else {
                break;
            };
            if let Some((size, _)) = self.entries.remove(&hash) {
                self.total_bytes = self.total_bytes.saturating_sub(size);
            }
            evicted.push(hash);
        }
        evicted
    }
}

fn clean_record_max_bytes(max_bytes: u64) -> u64 {
    if max_bytes > 0 { max_bytes.max(512) } else { 0 }
}

#[cfg(test)]
type MergeTestHook = Arc<dyn Fn() + Send + Sync>;

/// Flat bounded disk LRU cache of one record kind (`<blake2b(id)><ext>` files in one folder).
///
/// The files hold the canonical wire encoding and memory holds only the 64-hex key hashes with
/// their sizes, so locally fetched records survive restarts and are served to connected P2P
/// peers over `peartube/meta-query/v1`.
pub struct RecordDiskCache<R> {
    dir: PathBuf,
    tmp_seq: AtomicU64,
    state: Mutex<RecordCacheState>,
    /// Serializes read-merge-write cycles and removals so overlapping updates keep all fields.
    merge_lock: Mutex<()>,
    #[cfg(test)]
    before_merge_lock_hook: Mutex<Option<MergeTestHook>>,
    #[cfg(test)]
    after_merge_read_hook: Mutex<Option<MergeTestHook>>,
    record: PhantomData<fn() -> R>,
}

/// `<storage>/meta-card-cache/` (`.card` files).
pub type CardDiskCache = RecordDiskCache<MetaCard>;
/// `<storage>/meta-detail-cache/` (`.detail` files).
pub type DetailDiskCache = RecordDiskCache<MetaDetail>;

impl<R: DiskRecord> RecordDiskCache<R> {
    /// Opens the cache folder. `max_entries` is at least 1. `max_bytes` is `0` for no byte limit
    /// and at least 512 otherwise.
    pub fn open(dir: PathBuf, max_entries: usize, max_bytes: u64) -> Arc<Self> {
        let cache = Arc::new(Self {
            dir,
            tmp_seq: AtomicU64::new(0),
            state: Mutex::new(RecordCacheState {
                max_entries: max_entries.max(1),
                max_bytes: clean_record_max_bytes(max_bytes),
                ..RecordCacheState::default()
            }),
            merge_lock: Mutex::new(()),
            #[cfg(test)]
            before_merge_lock_hook: Mutex::new(None),
            #[cfg(test)]
            after_merge_read_hook: Mutex::new(None),
            record: PhantomData,
        });
        cache.load_existing();
        cache
    }

    #[cfg(test)]
    fn set_merge_hooks(
        &self,
        before_lock: Option<MergeTestHook>,
        after_read: Option<MergeTestHook>,
    ) {
        *lock(&self.before_merge_lock_hook) = before_lock;
        *lock(&self.after_merge_read_hook) = after_read;
    }

    #[cfg(test)]
    fn run_before_merge_lock_hook(&self) {
        let hook = lock(&self.before_merge_lock_hook).clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    fn run_after_merge_read_hook(&self) {
        let hook = lock(&self.after_merge_read_hook).clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn key_hash(cid: &str) -> Option<String> {
        art_hash_hex(cid.as_bytes()).ok()
    }

    fn file_path(&self, hash: &str) -> PathBuf {
        self.dir.join(format!("{hash}{}", R::EXT))
    }

    fn unlink(&self, hashes: Vec<String>) {
        for hash in hashes {
            let _ = fs::remove_file(self.file_path(&hash));
        }
    }

    fn drop_hash(&self, hash: &str) {
        lock(&self.state).forget(hash);
        let _ = fs::remove_file(self.file_path(hash));
    }

    fn load_existing(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut items: Vec<(String, u64, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.contains(".tmp.") || name_str.ends_with(".tmp") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(stem) = name_str.strip_suffix(R::EXT) else {
                continue;
            };
            let lower = stem.to_ascii_lowercase();
            if !is_hex64(&lower) {
                continue;
            }
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
                items.push((lower, meta.len(), mtime));
            }
        }
        items.sort_by_key(|(_, _, mtime)| *mtime);
        let evicted = {
            let mut st = lock(&self.state);
            for (hash, size, _) in items {
                st.touch(&hash, size);
            }
            st.evict()
        };
        self.unlink(evicted);
    }

    pub fn get(&self, cid: &str) -> Option<R> {
        let hash = Self::key_hash(cid)?;
        let raw = fs::read(self.file_path(&hash)).ok()?;
        match R::decode_record(&raw) {
            Ok(record) if record.record_id() == cid => {
                lock(&self.state).touch(&hash, raw.len() as u64);
                Some(record)
            }
            Ok(_) => None,
            Err(_) => {
                self.drop_hash(&hash);
                None
            }
        }
    }

    /// Stores the canonical encoding of `record` and returns the record as it decodes. A record
    /// larger than the byte limit is returned without being stored.
    pub fn put(&self, record: &R) -> Result<R, String> {
        let encoded = record.encode_record()?;
        let decoded = R::decode_record(&encoded)?;
        let size = encoded.len() as u64;
        let max_bytes = lock(&self.state).max_bytes;
        if max_bytes > 0 && size > max_bytes {
            return Ok(decoded);
        }
        let Some(hash) = Self::key_hash(decoded.record_id()) else {
            return Err("Failed to hash record id".to_owned());
        };
        if fs::create_dir_all(&self.dir).is_ok() {
            let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let tmp = self
                .dir
                .join(format!("{hash}.tmp.{}.{seq}", std::process::id()));
            if write_private_file(&tmp, &encoded).is_ok()
                && fs::rename(&tmp, self.file_path(&hash)).is_ok()
            {
                let evicted = {
                    let mut st = lock(&self.state);
                    st.touch(&hash, size);
                    st.evict()
                };
                self.unlink(evicted);
            } else {
                let _ = fs::remove_file(&tmp);
            }
        }
        Ok(decoded)
    }

    pub fn remove(&self, cid: &str) {
        let _guard = lock(&self.merge_lock);
        if let Some(hash) = Self::key_hash(cid) {
            self.drop_hash(&hash);
        }
    }

    /// Changes the entry limit (at least 1) and evicts the least recently used records over it.
    pub fn set_max_entries(&self, next: usize) -> usize {
        let clean = next.max(1);
        let evicted = {
            let mut st = lock(&self.state);
            st.max_entries = clean;
            st.evict()
        };
        self.unlink(evicted);
        clean
    }

    pub fn max_entries(&self) -> usize {
        lock(&self.state).max_entries
    }

    /// Changes the byte limit (`0` for none, at least 512 otherwise) and evicts the least recently
    /// used records over it.
    pub fn set_max_bytes(&self, next: u64) -> u64 {
        let clean = clean_record_max_bytes(next);
        let evicted = {
            let mut st = lock(&self.state);
            st.max_bytes = clean;
            st.evict()
        };
        self.unlink(evicted);
        clean
    }

    pub fn max_bytes(&self) -> u64 {
        lock(&self.state).max_bytes
    }

    pub fn total_bytes(&self) -> u64 {
        lock(&self.state).total_bytes
    }

    /// Deletes every cached record file and resets the LRU index, returning bytes freed.
    pub fn clear(&self) -> u64 {
        let _guard = lock(&self.merge_lock);
        let items: Vec<(String, u64)> = {
            let mut st = lock(&self.state);
            st.order.clear();
            st.total_bytes = 0;
            st.entries.drain().map(|(h, (sz, _))| (h, sz)).collect()
        };
        let mut freed = 0u64;
        for (hash, size) in items {
            if fs::remove_file(self.file_path(&hash)).is_ok() {
                freed = freed.saturating_add(size);
            }
        }
        freed
    }
}

/// Detail fields accepted by [`cache_local_meta`]. An empty field keeps the cached value.
#[derive(Debug, Clone, Default)]
pub struct CacheLocalDetailInput {
    pub synopsis: String,
    pub cast: Vec<String>,
    pub directors: Vec<String>,
    pub tags: Vec<String>,
    pub items: Vec<MetaDetailItem>,
    pub external_ids: Vec<MetaExternalId>,
    pub backdrop_hash: String,
}

/// Input accepted by [`cache_local_meta`] / `POST /v1/meta/cache`.
#[derive(Debug, Clone, Default)]
pub struct CacheLocalMetaInput {
    pub id: String,
    pub kind: Option<String>,
    pub title: Option<String>,
    pub subtitle: Option<String>,
    pub year: Option<u16>,
    pub rating_x10: Option<u16>,
    pub runtime_min: Option<u16>,
    pub genres: Option<Vec<String>>,
    pub poster_bytes: Option<Vec<u8>>,
    pub backdrop_bytes: Option<Vec<u8>>,
    pub detail: Option<CacheLocalDetailInput>,
}

/// Output produced by [`cache_local_meta`].
#[derive(Debug, Clone)]
pub struct CacheLocalMetaResult {
    pub cached: bool,
    pub id: String,
    pub poster_hash: String,
    pub backdrop_hash: String,
    /// `None` when no card is cached for the id and the input names no title.
    pub card: Option<MetaCard>,
    /// The merged detail, when the input carried one.
    pub detail: Option<MetaDetail>,
}

/// Validates and writes a client-supplied downscaled artwork blob into `ArtDiskCache`.
pub fn store_cached_art_blob(
    art_cache: &ArtDiskCache,
    bytes: Option<&[u8]>,
) -> Result<String, (u16, String)> {
    let Some(raw) = bytes.filter(|b| !b.is_empty()) else {
        return Ok(String::new());
    };
    if raw.len() > MAX_CACHE_ART_BYTES {
        return Err((
            413,
            format!("Cached artwork exceeds {MAX_CACHE_ART_BYTES} bytes"),
        ));
    }
    let Some(sniffed) = sniff_art_header(raw) else {
        return Err((400, "Unsupported or corrupt artwork image".to_owned()));
    };
    let hash = art_hash_hex(raw).map_err(|e| (400, e))?;
    art_cache.put(&hash, raw, sniffed.mime_code, sniffed.width, sniffed.height);
    Ok(hash)
}

fn merge_local_detail(
    detail_cache: &DetailDiskCache,
    cid: &str,
    input: CacheLocalDetailInput,
    backdrop_hash: &str,
) -> Result<MetaDetail, (u16, String)> {
    let _guard = lock(&detail_cache.merge_lock);
    let mut detail = detail_cache.get(cid).unwrap_or_else(|| MetaDetail {
        id: cid.to_owned(),
        synopsis: String::new(),
        cast: Vec::new(),
        directors: Vec::new(),
        tags: Vec::new(),
        backdrop_hash: String::new(),
        items: Vec::new(),
        external_ids: Vec::new(),
        updated_at: 0,
    });
    if !js_trim(&input.synopsis).is_empty() {
        detail.synopsis = input.synopsis;
    }
    if !input.cast.is_empty() {
        detail.cast = input.cast;
    }
    if !input.directors.is_empty() {
        detail.directors = input.directors;
    }
    if !input.tags.is_empty() {
        detail.tags = input.tags;
    }
    if !input.items.is_empty() {
        detail.items = input.items;
    }
    if !input.external_ids.is_empty() {
        detail.external_ids = input.external_ids;
    }
    let hinted = js_trim(&input.backdrop_hash).to_ascii_lowercase();
    if !backdrop_hash.is_empty() {
        detail.backdrop_hash = backdrop_hash.to_owned();
    } else if is_hex64(&hinted) {
        detail.backdrop_hash = hinted;
    }
    detail.updated_at = now_unix_ms();
    detail_cache.put(&detail).map_err(|err| {
        let message = if err.is_empty() {
            "Invalid metadata detail".to_owned()
        } else {
            err
        };
        (400, message)
    })
}

fn merge_local_card(
    card_cache: &CardDiskCache,
    cid: &str,
    input: &CacheLocalMetaInput,
    new_poster: String,
    new_backdrop: String,
) -> Result<(String, String, Option<MetaCard>), (u16, String)> {
    #[cfg(test)]
    card_cache.run_before_merge_lock_hook();
    let _guard = lock(&card_cache.merge_lock);
    let prev = card_cache.get(cid);
    #[cfg(test)]
    card_cache.run_after_merge_read_hook();
    let poster_hash = if !new_poster.is_empty() {
        new_poster
    } else {
        prev.as_ref()
            .map_or_else(String::new, |p| p.poster_hash.clone())
    };
    let backdrop_hash = if !new_backdrop.is_empty() {
        new_backdrop
    } else {
        prev.as_ref()
            .map_or_else(String::new, |p| p.backdrop_hash.clone())
    };

    let clean_title = clean_text(input.title.as_deref(), "");
    let has_prev_title = prev.as_ref().is_some_and(|p| !p.title.is_empty());
    // JS writes the card only when it has a real title: the new one, or the cached one. With a
    // real title there is always something to write, because a cached title means a cached card.
    let card = if clean_title.is_empty() && !has_prev_title {
        prev
    } else {
        let default_kind =
            if cid.starts_with("album:") || cid.starts_with("mb:") || cid.starts_with("discogs:") {
                "album"
            } else if cid.starts_with("artist:") {
                "artist"
            } else {
                "movie"
            };
        let raw_kind = input
            .kind
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let kind = if META_KINDS.contains(&raw_kind.as_str()) {
            raw_kind
        } else {
            prev.as_ref()
                .map_or_else(|| default_kind.to_owned(), |p| p.kind.clone())
        };
        let title = if clean_title.is_empty() {
            prev.as_ref().map_or_else(String::new, |p| p.title.clone())
        } else {
            clean_title
        };
        let subtitle_in = clean_text(input.subtitle.as_deref(), "");
        let subtitle = if subtitle_in.is_empty() {
            prev.as_ref()
                .map_or_else(String::new, |p| p.subtitle.clone())
        } else {
            subtitle_in
        };
        let year = input
            .year
            .filter(|&y| y > 0)
            .unwrap_or_else(|| prev.as_ref().map_or(0, |p| p.year));
        let rating_x10 = input
            .rating_x10
            .filter(|&r| r > 0 && r <= 100)
            .unwrap_or_else(|| prev.as_ref().map_or(0, |p| p.rating_x10));
        let runtime_min = input
            .runtime_min
            .filter(|&m| m > 0)
            .unwrap_or_else(|| prev.as_ref().map_or(0, |p| p.runtime_min));
        let genres = input
            .genres
            .as_ref()
            .filter(|g| !g.is_empty())
            .cloned()
            .unwrap_or_else(|| prev.as_ref().map_or_else(Vec::new, |p| p.genres.clone()));
        let next = MetaCard {
            id: cid.to_owned(),
            kind,
            title,
            subtitle,
            year,
            rating_x10,
            genres,
            runtime_min,
            thumb_hash: prev.map_or_else(Vec::new, |p| p.thumb_hash),
            poster_hash: poster_hash.clone(),
            backdrop_hash: backdrop_hash.clone(),
            updated_at: now_unix_ms(),
        };
        let stored = card_cache.put(&next).map_err(|err| {
            let message = if err.is_empty() {
                "Invalid metadata card".to_owned()
            } else {
                err
            };
            (400, message)
        })?;
        Some(stored)
    };
    Ok((poster_hash, backdrop_hash, card))
}

/// Persists validated local artwork and merges canonical metadata into the card and detail
/// caches.
pub fn cache_local_meta(
    art_cache: &ArtDiskCache,
    card_cache: &CardDiskCache,
    detail_cache: &DetailDiskCache,
    input: CacheLocalMetaInput,
) -> Result<CacheLocalMetaResult, (u16, String)> {
    let Some(cid) = canonical_meta_id(&input.id) else {
        return Err((400, "Valid canonical metadata id is required".to_owned()));
    };
    let new_poster = store_cached_art_blob(art_cache, input.poster_bytes.as_deref())?;
    let new_backdrop = store_cached_art_blob(art_cache, input.backdrop_bytes.as_deref())?;
    let (poster_hash, backdrop_hash, card) =
        merge_local_card(card_cache, &cid, &input, new_poster, new_backdrop)?;
    let detail = match input.detail {
        Some(detail) => Some(merge_local_detail(
            detail_cache,
            &cid,
            detail,
            &backdrop_hash,
        )?),
        None => None,
    };

    Ok(CacheLocalMetaResult {
        cached: true,
        id: cid,
        poster_hash,
        backdrop_hash,
        card,
        detail,
    })
}

// --- Private JSON persistence helpers (`meta-sources.json`, `meta-channel.json`) ---

/// Persisted subscription entry in `<storage>/meta-sources.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedMetaSource {
    pub key: String,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub seed_full: bool,
}

/// Persisted owned metadata channel record in `<storage>/meta-channel.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedMetaChannel {
    pub key: String,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub writer_key: String,
}

pub(crate) fn write_private_file(path: &Path, data: &[u8]) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| format!("open {}: {e}", path.display()))?;
        f.write_all(data)
            .map_err(|e| format!("write {}: {e}", path.display()))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::write(path, data).map_err(|e| format!("write {}: {e}", path.display()))
    }
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    let data = serde_json::to_vec_pretty(value).map_err(|e| format!("serialize json: {e}"))?;
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    if let Err(err) = write_private_file(&tmp, &data) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(format!("rename {}: {err}", path.display()));
    }
    Ok(())
}

/// Persists subscribed metadata sources atomically to `<storage>/meta-sources.json`.
pub fn save_meta_sources(
    storage_dir: &Path,
    sources: &[PersistedMetaSource],
) -> Result<(), String> {
    write_json_atomic(&storage_dir.join("meta-sources.json"), &sources)
}

/// Loads persisted metadata sources from `<storage>/meta-sources.json`.
pub fn load_meta_sources(storage_dir: &Path) -> Vec<PersistedMetaSource> {
    let raw = match fs::read(storage_dir.join("meta-sources.json")) {
        Ok(bytes) => bytes,
        Err(_) => return Vec::new(),
    };
    serde_json::from_slice::<Vec<PersistedMetaSource>>(&raw)
        .unwrap_or_default()
        .into_iter()
        .filter(|s| is_hex64(&s.key.to_ascii_lowercase()))
        .map(|mut s| {
            s.key = s.key.to_ascii_lowercase();
            s
        })
        .collect()
}

/// Persists the node's own created metadata channel info to `<storage>/meta-channel.json`.
/// Durable, and refused while a corrupt file sits quarantined, so the key of the owned channel is
/// never overwritten.
pub fn save_meta_channel(storage_dir: &Path, channel: &PersistedMetaChannel) -> Result<(), String> {
    let mut data =
        serde_json::to_vec_pretty(channel).map_err(|e| format!("serialize json: {e}"))?;
    data.push(b'\n');
    crate::external::store::write_json_state(&storage_dir.join("meta-channel.json"), &data)
        .map_err(|e| e.message())
}

/// Loads the node's own metadata channel info from `<storage>/meta-channel.json`. A file that is
/// not a JSON object is moved aside (`readSavedMetaChannelKey`); an object without a valid key is
/// no channel.
pub fn load_meta_channel(storage_dir: &Path) -> Option<PersistedMetaChannel> {
    let saved = crate::external::store::load_json_state(
        &storage_dir.join("meta-channel.json"),
        || None,
        |bytes| match serde_json::from_slice::<Value>(bytes) {
            Ok(value) if value.is_object() => Ok(Some(value)),
            Ok(_) => Err("State file failed schema validation".to_owned()),
            Err(err) => Err(err.to_string()),
        },
    )
    .unwrap_or_else(|error| {
        eprintln!("meta-channel.json load failed: {}", error.message());
        None
    })?;
    let mut rec: PersistedMetaChannel = serde_json::from_value(saved).ok()?;
    rec.key = rec.key.trim().to_ascii_lowercase();
    is_hex64(&rec.key).then_some(rec)
}

// --- Deterministic ACL-gated Autobee Handlers for Metadata Channels ---

enum ViewOp {
    Put(Bytes, Bytes),
    Del(Bytes),
}

fn writer_record_bytes(role: &str, alias: &str, is_indexer: bool) -> Bytes {
    let mut rec = Map::new();
    rec.insert("role".to_owned(), Value::String(role.to_owned()));
    rec.insert("alias".to_owned(), Value::String(alias.to_owned()));
    if is_indexer {
        rec.insert("indexer".to_owned(), Value::Bool(true));
    }
    Bytes::from(serde_json::to_vec(&Value::Object(rec)).unwrap_or_default())
}

fn host_error(error: hyperbee::Error) -> Error {
    Error::Host(Box::new(error))
}

async fn is_meta_trusted(channel: &str, key: &Key, reference: Option<&Bee>) -> bool {
    let hex = hex_encode(key);
    if hex == channel {
        return true;
    }
    let Some(reference) = reference else {
        return false;
    };
    let opts = ReadOptions {
        timeout: Some(REFERENCE_TIMEOUT),
        ..ReadOptions::default()
    };
    if !matches!(
        reference
            .get_with_options(format!("revoked/{hex}").as_bytes(), opts.clone())
            .await,
        Ok(None)
    ) {
        return false;
    }
    let Ok(Some(record)) = reference
        .get_with_options(format!("writer/{hex}").as_bytes(), opts)
        .await
    else {
        return false;
    };
    let Ok(parsed) = serde_json::from_slice::<Value>(&record.value) else {
        return false;
    };
    parsed.get("role").and_then(Value::as_str) == Some("owner")
}

/// Callback invoked whenever a metadata channel Autobee view updates.
pub type MetaUpdateHook = Arc<dyn Fn(Changes) + Send + Sync>;

/// The card and detail keys that one applied batch wrote and removed, in apply order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetaBatch {
    pub source_key: String,
    pub puts: Vec<String>,
    pub removes: Vec<String>,
}

/// Callback invoked after a batch that wrote or removed a card or a detail is flushed.
pub type MetaBatchHook = Arc<dyn Fn(MetaBatch) + Send + Sync>;

/// Deterministic Autobee `Handlers` for Metadata channels (exact port of `makeMetaApply`).
pub struct MetaApply {
    channel: String,
    key_pair: Option<KeyPair>,
    on_update: Option<MetaUpdateHook>,
    on_batch: Option<MetaBatchHook>,
}

impl MetaApply {
    pub fn new(
        channel: impl Into<String>,
        key_pair: Option<KeyPair>,
        on_update: Option<MetaUpdateHook>,
    ) -> Self {
        Self {
            channel: channel.into(),
            key_pair,
            on_update,
            on_batch: None,
        }
    }

    /// Reports each flushed batch of card and detail writes and removals to `hook`.
    pub fn with_batch_hook(mut self, hook: MetaBatchHook) -> Self {
        self.on_batch = Some(hook);
        self
    }
}

/// The keys of a JS `Set`, in insertion order.
fn ordered_keys(set: HashMap<String, usize>) -> Vec<String> {
    let mut keys: Vec<(usize, String)> = set.into_iter().map(|(key, seq)| (seq, key)).collect();
    keys.sort_unstable_by_key(|(seq, _)| *seq);
    keys.into_iter().map(|(_, key)| key).collect()
}

struct MetaApplyCtx<'a, 'b> {
    channel: &'a str,
    view: &'a Bee,
    host: &'a ApplyCalls<'a, 'b>,
    roles: HashMap<String, String>,
    seen_art: HashSet<String>,
    deleted_art: HashSet<String>,
    pending_shards: HashMap<String, (String, String)>,
    ops: Vec<ViewOp>,
    /// Card and detail keys that this batch wrote, each with its insertion sequence.
    batch_put: HashMap<String, usize>,
    /// Card and detail keys that this batch removed, each with its insertion sequence.
    batch_del: HashMap<String, usize>,
    batch_seq: usize,
    on_batch: Option<&'a MetaBatchHook>,
}

impl<'a, 'b> MetaApplyCtx<'a, 'b> {
    async fn resolve_role(&mut self, writer: &str) -> String {
        if writer == self.channel {
            return "owner".to_owned();
        }
        if let Some(role) = self.roles.get(writer) {
            return role.clone();
        }
        let mut role = String::new();
        if let Ok(Some(rec)) = self.view.get(format!("writer/{writer}").as_bytes()).await
            && let Ok(parsed) = serde_json::from_slice::<Value>(&rec.value)
            && let Some(r) = parsed.get("role").and_then(Value::as_str)
        {
            role = r.to_owned();
        }
        self.roles.insert(writer.to_owned(), role.clone());
        role
    }

    fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) {
        self.ops.push(ViewOp::Put(key.into(), value.into()));
    }

    fn del(&mut self, key: impl Into<Bytes>) {
        self.ops.push(ViewOp::Del(key.into()));
    }

    fn track_put(&mut self, key: &str) {
        self.batch_seq += 1;
        let seq = self.batch_seq;
        self.batch_put.entry(key.to_owned()).or_insert(seq);
        self.batch_del.remove(key);
    }

    fn track_del(&mut self, key: &str) {
        self.batch_seq += 1;
        let seq = self.batch_seq;
        self.batch_put.remove(key);
        self.batch_del.entry(key.to_owned()).or_insert(seq);
    }

    async fn apply_put_shard(
        &mut self,
        writer: &str,
        role: &str,
        shard: crate::meta_wire::MetaShardEntry,
        raw: Vec<u8>,
    ) {
        if shard.writer != writer && role != "owner" {
            return;
        }
        let sk = format!("shard/{}", pad5(shard.shard_id));
        let cur = if let Some(pair) = self.pending_shards.get(&sk) {
            Some(pair.clone())
        } else if let Ok(Some(rec)) = self.view.get(sk.as_bytes()).await {
            decode_shard_entry(&rec.value)
                .ok()
                .map(|d| (d.writer, d.core_key))
        } else {
            None
        };
        // Immutable shard ownership: once claimed by (writer, coreKey), another writer
        // cannot hijack or overwrite it; only the same (writer, coreKey) may update `retired`.
        if let Some((cur_writer, cur_core)) = cur
            && (cur_writer != shard.writer || cur_core != shard.core_key)
        {
            return;
        }
        self.pending_shards
            .insert(sk.clone(), (shard.writer, shard.core_key));
        self.put(sk, raw);
    }

    async fn apply_put_art(&mut self, hash: String, raw: Vec<u8>) {
        if self.seen_art.contains(&hash) {
            return;
        }
        let existing = if self.deleted_art.contains(&hash) {
            None
        } else {
            self.view
                .get(format!("art/{hash}").as_bytes())
                .await
                .ok()
                .flatten()
        };
        self.deleted_art.remove(&hash);
        self.seen_art.insert(hash.clone());
        if existing.is_none() {
            self.put(format!("art/{hash}"), raw);
        }
    }

    async fn apply_one(&mut self, writer: &str, role: &str, op: MetaOp) -> ApplyResult<()> {
        match op {
            MetaOp::Init { owner, alias } => {
                if writer != self.channel {
                    return Ok(());
                }
                self.roles.insert(writer.to_owned(), "owner".to_owned());
                let alias_label = if alias.is_empty() { "primary" } else { &alias };
                self.put(
                    format!("writer/{writer}"),
                    writer_record_bytes("owner", alias_label, false),
                );
                if !owner.is_empty() {
                    self.put("meta/owner", owner);
                }
                if !alias.is_empty() {
                    self.put("meta/alias", alias);
                }
            }
            MetaOp::Grant {
                writer: target,
                role: req_role,
                alias,
                indexer,
            } => {
                if role != "owner" {
                    return Ok(());
                }
                let next_role = if ROLES.contains(&req_role.as_str()) {
                    req_role
                } else {
                    "writer".to_owned()
                };
                let is_indexer = next_role == "owner" && indexer;
                self.roles.insert(target.clone(), next_role.clone());
                self.del(format!("revoked/{target}"));
                let opts = if is_indexer {
                    AddWriterOptions::indexer()
                } else {
                    AddWriterOptions::writer()
                };
                self.host.add_writer_id(&target, opts).await?;
                let cleaned = clean_text(Some(&alias), "");
                self.put(
                    format!("writer/{target}"),
                    writer_record_bytes(&next_role, &cleaned, is_indexer),
                );
            }
            MetaOp::Revoke { writer: target } => {
                if role != "owner" || target == self.channel {
                    return Ok(());
                }
                self.host.remove_writer_id(&target).await?;
                self.roles.insert(target.clone(), String::new());
                self.del(format!("writer/{target}"));
                self.put(format!("revoked/{target}"), "1");
            }
            MetaOp::PutShard { shard, raw } => {
                self.apply_put_shard(writer, role, shard, raw).await;
            }
            MetaOp::PutArt { hash, raw, .. } => {
                self.apply_put_art(hash, raw).await;
            }
            MetaOp::PutCard { card, raw } => {
                let key = format!("card/{}", card.id);
                self.track_put(&key);
                self.put(key, raw);
            }
            MetaOp::PutDetail { detail, raw } => {
                let key = format!("detail/{}", detail.id);
                self.track_put(&key);
                self.put(key, raw);
            }
            MetaOp::SetSnapshot { raw, .. } => {
                if role == "owner" || role == "mod" {
                    self.put("meta/searchSnapshot", raw);
                }
            }
            MetaOp::Remove { key } => {
                if (role != "owner" && role != "mod") || !is_removable_key(&key) {
                    return Ok(());
                }
                if let Some(h) = key.strip_prefix("art/") {
                    self.seen_art.remove(h);
                    self.deleted_art.insert(h.to_owned());
                    self.del(key);
                } else if key.starts_with("card/") || key.starts_with("detail/") {
                    // Removing a record that this batch did not write and the view does not hold
                    // changes nothing, so it writes no delete and leaves no tombstone.
                    let existed = self.batch_put.contains_key(&key)
                        || (!self.batch_del.contains_key(&key)
                            && self.view.get(key.as_bytes()).await.ok().flatten().is_some());
                    if existed {
                        self.track_del(&key);
                        self.del(key);
                    }
                } else {
                    self.del(key);
                }
            }
        }
        Ok(())
    }

    async fn run(&mut self, nodes: &[Node]) -> ApplyResult<()> {
        for node in nodes {
            let Some(raw) = node.value.as_ref() else {
                continue;
            };
            let Some(op) = decode_meta_op(raw) else {
                continue;
            };
            let writer = hex_encode(&node.key);
            let role = self.resolve_role(&writer).await;
            if role.is_empty() {
                continue;
            }
            self.apply_one(&writer, &role, op).await?;
        }
        if self.ops.is_empty() {
            return Ok(());
        }
        let mut batch = self.view.batch();
        for op in self.ops.drain(..) {
            match op {
                ViewOp::Put(k, v) => batch.put(k, v),
                ViewOp::Del(k) => batch.del(k),
            }
        }
        batch.flush().await.map_err(host_error)?;
        if let Some(hook) = self.on_batch
            && (!self.batch_put.is_empty() || !self.batch_del.is_empty())
        {
            hook(MetaBatch {
                source_key: self.channel.to_owned(),
                puts: ordered_keys(std::mem::take(&mut self.batch_put)),
                removes: ordered_keys(std::mem::take(&mut self.batch_del)),
            });
        }
        Ok(())
    }
}

impl Handlers for MetaApply {
    fn apply<'a, 'b>(
        &'a self,
        nodes: &'a [Node],
        view: &'a Bee,
        host: &'a ApplyCalls<'a, 'b>,
    ) -> BoxFuture<'a, ApplyResult<()>> {
        Box::pin(async move {
            let mut ctx = MetaApplyCtx {
                channel: &self.channel,
                view,
                host,
                roles: HashMap::new(),
                seen_art: HashSet::new(),
                deleted_art: HashSet::new(),
                pending_shards: HashMap::new(),
                ops: Vec::new(),
                batch_put: HashMap::new(),
                batch_del: HashMap::new(),
                batch_seq: 0,
                on_batch: self.on_batch.as_ref(),
            };
            ctx.run(nodes).await
        })
    }

    fn is_trusted<'a>(&'a self, key: &'a Key, reference: Option<&'a Bee>) -> BoxFuture<'a, bool> {
        Box::pin(is_meta_trusted(&self.channel, key, reference))
    }

    fn update<'a>(&'a self, _view: &'a Bee, changes: &'a Changes) -> BoxFuture<'a, ()> {
        let changes = *changes;
        Box::pin(async move {
            if let Some(hook) = &self.on_update {
                hook(changes);
            }
        })
    }

    fn has_update(&self) -> bool {
        self.on_update.is_some()
    }

    fn key_pair(&self) -> Option<KeyPair> {
        self.key_pair.clone()
    }

    fn fast_forward(&self) -> Option<FastForwardOptions> {
        Some(FastForwardOptions::default())
    }

    fn optimistic(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

    fn meta_hit(title: &str, score: u16, year: u16) -> MetaIndexHit {
        MetaIndexHit {
            id: title.to_owned(),
            title: title.to_owned(),
            subtitle: String::new(),
            year,
            score,
            thumb_hash: Vec::new(),
            poster_hash: String::new(),
        }
    }

    /// Ranks hits the way `MetaStore::search` does: matching hits, rank, then score.
    fn ranked(hits: &[MetaIndexHit], query: &str) -> Vec<String> {
        let ws = meta_query_words(query);
        let mut out: Vec<(i64, &MetaIndexHit)> = hits
            .iter()
            .filter(|h| bucket_hit_matches(h, &ws))
            .map(|h| (bucket_hit_rank(h, &ws), h))
            .collect();
        out.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.score.cmp(&a.1.score)));
        out.into_iter().map(|(_, h)| h.title.clone()).collect()
    }

    /// `the office` reads the "off" bucket, not the crowded "the" one; `up` keeps its squashed
    /// prefix; at most 4 buckets.
    #[test]
    fn meta_search_reads_each_significant_words_bucket() {
        assert_eq!(bucket_prefixes("The Office"), ["off"]);
        assert_eq!(bucket_prefixes("weeds 2005")[0], "wee");
        assert_eq!(bucket_prefixes("Up"), [fold_prefix3("Up")]);
        assert_eq!(bucket_prefixes("the"), ["the"]);
        assert_eq!(bucket_prefixes("aaa bbb ccc ddd eee").len(), 4);
    }

    /// `weeds` and `weeds 2005` put Weeds first over higher-scored near matches.
    #[test]
    fn meta_search_ranks_the_exact_title_first() {
        let bucket = [
            meta_hit("Seaweeds Saga", 900, 2019),
            meta_hit("Weeds of Wrath", 800, 1999),
            meta_hit("Tumbleweeds", 700, 2010),
            meta_hit("Weeds", 10, 2005),
        ];
        for q in ["weeds", "Weeds 2005"] {
            let got = ranked(&bucket, q);
            assert_eq!(
                got.first().map(String::as_str),
                Some("Weeds"),
                "{q}: {got:?}"
            );
            assert_eq!(
                got.get(1).map(String::as_str),
                Some("Weeds of Wrath"),
                "{q}"
            );
        }
    }

    /// A slow source does not hold back a fast one past the grace.
    #[tokio::test]
    async fn meta_search_does_not_wait_for_a_slow_source() {
        let slow = Box::pin(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            vec![1]
        })
            as std::pin::Pin<Box<dyn std::future::Future<Output = Vec<i32>> + Send>>;
        let fast = Box::pin(async { vec![2] })
            as std::pin::Pin<Box<dyn std::future::Future<Output = Vec<i32>> + Send>>;
        let started = std::time::Instant::now();
        let got = gather_sources(
            vec![slow, fast],
            Duration::from_secs(10),
            Duration::from_millis(100),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(got, [vec![2]]);
    }

    fn minimal_png(tag: u8) -> Vec<u8> {
        let mut bytes = vec![
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, b'I', b'H',
            b'D', b'R', 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
        ];
        bytes.push(tag);
        bytes
    }

    #[test]
    fn cache_local_meta_serializes_concurrent_poster_and_backdrop_updates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let art = ArtDiskCache::open(dir.path().join("art"), 2 * 1024 * 1024);
        let cards = CardDiskCache::open(dir.path().join("cards"), 64, 0);
        let details = DetailDiskCache::open(dir.path().join("details"), 64, 2 * 1024 * 1024);

        for (iter, poster_first) in [(0u8, true), (1u8, false)] {
            let id = format!("imdb:tt{:07}", 1000 + u32::from(iter));
            let poster = minimal_png(iter.wrapping_mul(2).wrapping_add(1));
            let backdrop = minimal_png(iter.wrapping_mul(2).wrapping_add(2));
            let expected_poster = art_hash_hex(&poster).expect("poster hash");
            let expected_backdrop = art_hash_hex(&backdrop).expect("backdrop hash");

            cards.set_merge_hooks(None, None);
            cache_local_meta(
                &art,
                &cards,
                &details,
                CacheLocalMetaInput {
                    id: id.clone(),
                    kind: Some("movie".to_owned()),
                    title: Some(format!("Title {iter}")),
                    ..Default::default()
                },
            )
            .expect("seed card");

            // Hold writer 1 right after reading the card (before writing it) behind an explicit
            // gate, bring writer 2 to `before_merge_lock`, prove `merge_lock` is actively held
            // and writer 2 has not read yet, then release writer 1 and verify both hashes persist.
            let before_lock_count = Arc::new(AtomicUsize::new(0));
            let after_read_count = Arc::new(AtomicUsize::new(0));
            let (writer1_after_read_tx, writer1_after_read_rx) = mpsc::sync_channel::<()>(1);
            let (release_writer1_tx, release_writer1_rx) = mpsc::sync_channel::<()>(1);
            let (writer2_before_lock_tx, writer2_before_lock_rx) = mpsc::sync_channel::<()>(1);
            let release_writer1_rx = Arc::new(Mutex::new(release_writer1_rx));

            cards.set_merge_hooks(
                Some(Arc::new({
                    let before_lock_count = Arc::clone(&before_lock_count);
                    move || {
                        if before_lock_count.fetch_add(1, Ordering::SeqCst) == 1 {
                            writer2_before_lock_tx
                                .send(())
                                .expect("signal writer 2 before merge_lock");
                        }
                    }
                })),
                Some(Arc::new({
                    let after_read_count = Arc::clone(&after_read_count);
                    let release_writer1_rx = Arc::clone(&release_writer1_rx);
                    move || {
                        if after_read_count.fetch_add(1, Ordering::SeqCst) == 0 {
                            writer1_after_read_tx
                                .send(())
                                .expect("signal writer 1 after read");
                            lock(&release_writer1_rx)
                                .recv_timeout(HANDSHAKE_TIMEOUT)
                                .expect("writer 1 release gate timed out");
                        }
                    }
                })),
            );

            let first_input = CacheLocalMetaInput {
                id: id.clone(),
                kind: Some("movie".to_owned()),
                title: Some(format!("Title {iter}")),
                poster_bytes: poster_first.then(|| poster.clone()),
                backdrop_bytes: (!poster_first).then(|| backdrop.clone()),
                ..Default::default()
            };
            let second_input = CacheLocalMetaInput {
                id: id.clone(),
                kind: Some("movie".to_owned()),
                title: Some(format!("Title {iter}")),
                poster_bytes: (!poster_first).then_some(poster),
                backdrop_bytes: poster_first.then_some(backdrop),
                ..Default::default()
            };

            std::thread::scope(|scope| {
                scope.spawn(|| {
                    cache_local_meta(&art, &cards, &details, first_input).expect("writer 1 update");
                });
                writer1_after_read_rx
                    .recv_timeout(HANDSHAKE_TIMEOUT)
                    .expect("writer 1 must reach after_merge_read");

                scope.spawn(|| {
                    cache_local_meta(&art, &cards, &details, second_input)
                        .expect("writer 2 update");
                });
                let w2_ready = writer2_before_lock_rx.recv_timeout(HANDSHAKE_TIMEOUT);
                let lock_check = cards.merge_lock.try_lock();
                let lock_held = lock_check.is_err();
                drop(lock_check);
                let after_read_while_paused = after_read_count.load(Ordering::SeqCst);
                // Always release writer 1 before asserting so scoped threads exit cleanly on panic.
                release_writer1_tx.send(()).expect("release writer 1");

                w2_ready.expect("writer 2 must reach before_merge_lock");
                assert!(
                    lock_held,
                    "merge_lock must be held across card read-modify-write"
                );
                assert_eq!(
                    after_read_while_paused, 1,
                    "second writer must not read the card before the first writer commits"
                );
            });
            cards.set_merge_hooks(None, None);

            assert_eq!(
                after_read_count.load(Ordering::SeqCst),
                2,
                "both writers must complete merge_local_card"
            );
            let merged = cards.get(&id).expect("merged card");
            assert_eq!(merged.poster_hash, expected_poster);
            assert_eq!(merged.backdrop_hash, expected_backdrop);
        }
    }
}
