//! Helper primitives for PearTube's P2P Metadata & Artwork Engine (`src/node/meta-helpers.js`).
//!
//! Includes:
//! - [`ArtDiskCache`]: flat bounded disk LRU under `<storage>/meta-art-cache/` (`index.json` +
//!   `<hash>.bin`) with BLAKE2b verification on read and atomic writes.
//! - [`MetaApply`]: deterministic ACL-gated Autobee `Handlers` for multi-writer Metadata channels
//!   (owner/mod/writer roles, immutable shard ownership, cross-writer artwork dedup, and
//!   fast-forward `is_trusted`).
//! - Shared list/index-bucket builders and `meta-sources.json` / `meta-channel.json` persistence.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use autobee::apply_calls::{AddWriterOptions, ApplyCalls, BoxFuture, Error, Result as ApplyResult};
use autobee::apply_view::{FastForwardOptions, Handlers};
use autobee::types::{Key, Node};
use autobee::updates::Changes;
use bytes::Bytes;
use compact_encoding::hypercore::{HashAlgo, Manifest, SignatureAlgo, Signer};
use hyperbee::{Bee, ReadOptions};
use hypercore::crypto::{self, KeyPair};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::meta_image::sniff_art_header;
use crate::meta_wire::{
    ArtBlobPtr, MAX_ART_BYTES, MAX_LIST_IDS, META_KINDS, MetaCard, MetaDetail, MetaIndexBucket,
    MetaIndexHit, MetaList, MetaOp, art_hash_hex, art_mime_code, art_mime_from_code,
    canonical_meta_id, decode_card, decode_meta_op, decode_shard_entry, encode_card, fold_prefix3,
    fold_text,
};
use crate::protocol::{ParsedUri, ROLES, clean_text, hex_decode, hex_encode, is_hex64, parse_uri};

const REFERENCE_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_WORKLET_ART_CACHE_BYTES: u64 = 100 * 1024 * 1024;
pub const DEFAULT_RELAY_ART_CACHE_BYTES: u64 = 500 * 1024 * 1024;
pub const DEFAULT_WORKLET_CARD_CACHE_MAX: usize = 2_000;
pub const DEFAULT_RELAY_CARD_CACHE_MAX: usize = 8_000;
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

/// Scores a prefix-bucket hit against a folded query (`-1` if not all words match).
pub fn match_bucket_hit(hit: &MetaIndexHit, q_fold: &str, q_words: &[&str]) -> i64 {
    let hay = fold_text(&format!("{} {}", hit.title, hit.subtitle));
    if !q_words.iter().all(|w| hay.contains(w)) {
        return -1;
    }
    let title_fold = fold_text(&hit.title);
    if title_fold == q_fold {
        i64::from(hit.score) + 20_000
    } else if title_fold.starts_with(q_fold) {
        i64::from(hit.score) + 10_000
    } else {
        i64::from(hit.score)
    }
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
    max_bytes: u64,
    tmp_seq: AtomicU64,
    state: Mutex<ArtCacheState>,
}

impl ArtDiskCache {
    pub fn open(dir: PathBuf, max_bytes: u64) -> Arc<Self> {
        let max_bytes = max_bytes.max(1024);
        let cache = Arc::new(Self {
            dir,
            max_bytes,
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
        self.max_bytes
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
            let evicted = st.evict_over(self.max_bytes);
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
            || (bytes.len() as u64) > self.max_bytes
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
            let evicted = st.evict_over(self.max_bytes);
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
}

// --- Flat bounded disk LRU cache for locally cached metadata cards ---

/// Flat bounded disk LRU cache under `<storage>/meta-card-cache/` (`<blake2b(id)>.card`).
///
/// Holds canonical `encode_card` bytes on disk with only 64-hex key hashes in memory, so
/// locally fetched cards survive restarts and are automatically served to connected P2P peers
/// over `peartube/meta-query/v1` at virtually zero RAM overhead.
pub struct CardDiskCache {
    dir: PathBuf,
    max_cards: usize,
    tmp_seq: AtomicU64,
    order: Mutex<VecDeque<String>>,
}

impl CardDiskCache {
    pub fn open(dir: PathBuf, max_cards: usize) -> Arc<Self> {
        let cache = Arc::new(Self {
            dir,
            max_cards: max_cards.max(16),
            tmp_seq: AtomicU64::new(0),
            order: Mutex::new(VecDeque::new()),
        });
        cache.load_existing();
        cache
    }

    fn key_hash(cid: &str) -> Option<String> {
        art_hash_hex(cid.as_bytes()).ok()
    }

    fn card_path(&self, hash: &str) -> PathBuf {
        self.dir.join(format!("{hash}.card"))
    }

    fn touch_locked(order: &mut VecDeque<String>, hash: &str) {
        if let Some(pos) = order.iter().position(|h| h == hash) {
            let _ = order.remove(pos);
        }
        order.push_back(hash.to_owned());
    }

    fn evict_locked(&self, order: &mut VecDeque<String>) -> Vec<String> {
        let mut evicted = Vec::new();
        while order.len() > self.max_cards {
            if let Some(oldest) = order.pop_front() {
                evicted.push(oldest);
            }
        }
        evicted
    }

    fn load_existing(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut items: Vec<(String, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.contains(".tmp.") || name_str.ends_with(".tmp") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(stem) = name_str.strip_suffix(".card") else {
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
                items.push((lower, mtime));
            }
        }
        items.sort_by_key(|(_, mtime)| *mtime);
        let evicted = {
            let mut order = lock(&self.order);
            for (h, _) in items {
                order.push_back(h);
            }
            self.evict_locked(&mut order)
        };
        for h in evicted {
            let _ = fs::remove_file(self.card_path(&h));
        }
    }

    pub fn get(&self, cid: &str) -> Option<MetaCard> {
        let hash = Self::key_hash(cid)?;
        let raw = fs::read(self.card_path(&hash)).ok()?;
        match decode_card(&raw) {
            Ok(card) if card.id == cid => {
                let mut order = lock(&self.order);
                Self::touch_locked(&mut order, &hash);
                Some(card)
            }
            Ok(_) => None,
            Err(_) => {
                let mut order = lock(&self.order);
                if let Some(pos) = order.iter().position(|h| h == &hash) {
                    let _ = order.remove(pos);
                }
                drop(order);
                let _ = fs::remove_file(self.card_path(&hash));
                None
            }
        }
    }

    pub fn put(&self, card: &MetaCard) -> Result<MetaCard, String> {
        let encoded = encode_card(card)?;
        let decoded = decode_card(&encoded)?;
        let Some(hash) = Self::key_hash(&decoded.id) else {
            return Err("Failed to hash card id".to_owned());
        };
        if fs::create_dir_all(&self.dir).is_ok() {
            let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let tmp = self
                .dir
                .join(format!("{hash}.tmp.{}.{seq}", std::process::id()));
            if write_private_file(&tmp, &encoded).is_ok() {
                if fs::rename(&tmp, self.card_path(&hash)).is_ok() {
                    let evicted = {
                        let mut order = lock(&self.order);
                        Self::touch_locked(&mut order, &hash);
                        self.evict_locked(&mut order)
                    };
                    for h in evicted {
                        let _ = fs::remove_file(self.card_path(&h));
                    }
                } else {
                    let _ = fs::remove_file(&tmp);
                }
            } else {
                let _ = fs::remove_file(&tmp);
            }
        }
        Ok(decoded)
    }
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
    pub genres: Option<Vec<String>>,
    pub poster_bytes: Option<Vec<u8>>,
    pub backdrop_bytes: Option<Vec<u8>>,
}

/// Output produced by [`cache_local_meta`].
#[derive(Debug, Clone)]
pub struct CacheLocalMetaResult {
    pub cached: bool,
    pub id: String,
    pub poster_hash: String,
    pub backdrop_hash: String,
    pub card: MetaCard,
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

/// Persists validated local artwork and merges canonical metadata into `CardDiskCache`.
pub fn cache_local_meta(
    art_cache: &ArtDiskCache,
    card_cache: &CardDiskCache,
    input: CacheLocalMetaInput,
) -> Result<CacheLocalMetaResult, (u16, String)> {
    let Some(cid) = canonical_meta_id(&input.id) else {
        return Err((400, "Valid canonical metadata id is required".to_owned()));
    };
    let prev = card_cache.get(&cid);
    let new_poster = store_cached_art_blob(art_cache, input.poster_bytes.as_deref())?;
    let poster_hash = if !new_poster.is_empty() {
        new_poster
    } else {
        prev.as_ref()
            .map_or_else(String::new, |p| p.poster_hash.clone())
    };
    let new_backdrop = store_cached_art_blob(art_cache, input.backdrop_bytes.as_deref())?;
    let backdrop_hash = if !new_backdrop.is_empty() {
        new_backdrop
    } else {
        prev.as_ref()
            .map_or_else(String::new, |p| p.backdrop_hash.clone())
    };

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

    let title_in = clean_text(input.title.as_deref(), "");
    let title = if !title_in.is_empty() {
        title_in
    } else {
        prev.as_ref()
            .map(|p| p.title.clone())
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| cid.clone())
    };
    let subtitle_in = clean_text(input.subtitle.as_deref(), "");
    let subtitle = if !subtitle_in.is_empty() {
        subtitle_in
    } else {
        prev.as_ref()
            .map_or_else(String::new, |p| p.subtitle.clone())
    };
    let year = input
        .year
        .filter(|&y| y > 0)
        .unwrap_or_else(|| prev.as_ref().map_or(0, |p| p.year));
    let rating_x10 = input
        .rating_x10
        .filter(|&r| r > 0 && r <= 100)
        .unwrap_or_else(|| prev.as_ref().map_or(0, |p| p.rating_x10));
    let genres = input
        .genres
        .filter(|g| !g.is_empty())
        .unwrap_or_else(|| prev.as_ref().map_or_else(Vec::new, |p| p.genres.clone()));

    let card = card_cache
        .put(&MetaCard {
            id: cid.clone(),
            kind,
            title,
            subtitle,
            year,
            rating_x10,
            genres,
            runtime_min: prev.as_ref().map_or(0, |p| p.runtime_min),
            thumb_hash: prev
                .as_ref()
                .map_or_else(Vec::new, |p| p.thumb_hash.clone()),
            poster_hash: poster_hash.clone(),
            backdrop_hash: backdrop_hash.clone(),
            updated_at: now_unix_ms(),
        })
        .map_err(|e| (400, e))?;

    Ok(CacheLocalMetaResult {
        cached: true,
        id: cid,
        poster_hash,
        backdrop_hash,
        card,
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

fn write_private_file(path: &Path, data: &[u8]) -> Result<(), String> {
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
pub fn save_meta_channel(storage_dir: &Path, channel: &PersistedMetaChannel) -> Result<(), String> {
    write_json_atomic(&storage_dir.join("meta-channel.json"), channel)
}

/// Loads the node's own metadata channel info from `<storage>/meta-channel.json`.
pub fn load_meta_channel(storage_dir: &Path) -> Option<PersistedMetaChannel> {
    let raw = fs::read(storage_dir.join("meta-channel.json")).ok()?;
    let mut rec: PersistedMetaChannel = serde_json::from_slice(&raw).ok()?;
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

/// Deterministic Autobee `Handlers` for Metadata channels (exact port of `makeMetaApply`).
pub struct MetaApply {
    channel: String,
    key_pair: Option<KeyPair>,
    on_update: Option<MetaUpdateHook>,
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
        }
    }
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
                self.put(format!("card/{}", card.id), raw);
            }
            MetaOp::PutDetail { detail, raw } => {
                self.put(format!("detail/{}", detail.id), raw);
            }
            MetaOp::SetSnapshot { raw, .. } => {
                if role == "owner" || role == "mod" {
                    self.put("meta/searchSnapshot", raw);
                }
            }
            MetaOp::Remove { key } => {
                if (role == "owner" || role == "mod") && is_removable_key(&key) {
                    if let Some(h) = key.strip_prefix("art/") {
                        self.seen_art.remove(h);
                        self.deleted_art.insert(h.to_owned());
                    }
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
        batch.flush().await.map_err(host_error)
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
