//! `src/node/catalog.js`: the listing the app searches, and the URI opener.
//!
//! A listing unions the node's own channel with every awake channel's authoritative applied view,
//! using the persisted snapshot only while that channel sleeps. It deduplicates by id/sha256 in
//! catalog order with the JS ranking, then adds the play and share links.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::hash::{BuildHasher, Hash};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use futures_util::future::join_all;
use serde_json::{Value, json};

use super::api::{
    Announce, Availability, Blob, Entry, EntryHealth, OpenUri, SearchOptions, SwarmState,
};
use super::channel::Channel;
use super::local_db::{LocalDb, LocalDbError};
use super::sources::{Item, Sources};
use crate::protocol::{
    BlobPointer, ParsedUri, WatchEntry, clean_text, decode_op, describe_entry, format_watch_uri,
    is_hex64, parse_uri,
};

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(key)
}

/// A listing's playability from what is already open here (`entryHealth`): `seeders` counts peers
/// holding the whole file, and a complete local copy plays offline whatever the swarm says.
/// Settled needs a finished lookup and the ranges of every peer it found, both from the core that
/// serves (after a failover, the other copy): a seeder that has not sent its ranges counts as 0
/// whole peers, and Android hides a settled entry with no seeders. Discovering means that a lookup
/// runs now; in every other case nothing is being checked, so the state is idle.
fn availability(entry: &Entry, health: &EntryHealth) -> Availability {
    let open = health.open;
    let seeders = if open { health.whole_peers } else { 0 };
    let settled =
        open && health.discovery_settled == Some(true) && health.ranges_known == Some(true);
    let full_cache = entry.size > 0 && entry.cached_bytes >= entry.size;
    Availability {
        open,
        seeders,
        swarm_state: if settled {
            SwarmState::Settled
        } else if open && health.discovering == Some(true) {
            SwarmState::Discovering
        } else {
            SwarmState::Idle
        },
        playable: entry.local || full_cache || (open && seeders > 0),
    }
}

/// A shared slot's contribution to status uses the core's average block size.
#[derive(Clone, Copy, Default)]
pub struct EntryUsage {
    pub bytes: u64,
    pub blocks: u64,
    pub length: u64,
    pub byte_length: u64,
}

impl EntryUsage {
    fn contribution(self, covered: &mut u64) -> u64 {
        if self.length == 0 {
            return self.bytes;
        }
        let estimate = |n| super::blobs::scaled(n, self.length, self.byte_length);
        let before = estimate(*covered);
        *covered += self.blocks;
        estimate(*covered) - before
    }
}

/// What the catalog asks of the blob store.
pub trait CatalogBlobs: Send + Sync {
    fn owned(&self, blob: &[u8; 32]) -> bool;
    /// `blobs.entryHealth(entry)`: what is already open here, from memory only.
    fn entry_health(&self, _entry: &Announce) -> EntryHealth {
        EntryHealth::default()
    }
    fn slot_contains(&self, blob: &[u8; 32]) -> bool;
    fn is_kept(&self, _blob: &[u8; 32]) -> bool {
        false
    }
    fn is_held(&self, blob: &[u8; 32]) -> bool {
        self.is_kept(blob)
    }
    fn is_pinned_key(&self, _key: &str) -> bool {
        false
    }
    fn set_alternates(&self, _group: Vec<super::blobs::CopyMember>) {}
    fn slot_keys(&self) -> Vec<[u8; 32]>;
    fn open_core(&self, blob: &[u8; 32]) -> bool;
    fn cached_meta(&self, blob: &[u8; 32]) -> Option<(u64, u64, u64)>;
    fn absent(&self, discovery: &[u8; 32]) -> bool;
    fn blob_disc(&self, blob: &[u8; 32]) -> [u8; 32];
    /// `coreStorage.getInfos(discs, { auth: false, head: true, hints: false })`: one RocksDB
    /// pass. `None` means the probe failed, which says nothing about the batch.
    fn infos(&self, discovery: &[[u8; 32]]) -> Option<Vec<Option<(u64, u64)>>>;
    /// `absentDisc.add`: this discovery key is not on disk.
    fn mark_absent(&self, discovery: &[u8; 32]);
    /// `recordCached(hex, 0, 0, 0)`: a stored core with no blocks.
    fn record_probe(&self, blob: [u8; 32], length: u64, byte_length: u64, blocks: u64);
    /// `blobCore(hex)`: the open session for a slot or open core, kept for the ledger.
    fn blob_core<'a>(&'a self, blob: &'a [u8; 32])
    -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    /// A stored core with data: open it inactive, count its blocks and record the ledger entry.
    fn probe_blocks<'a>(
        &'a self,
        blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn entry_cached_bytes<'a>(
        &'a self,
        blob: &'a [u8; 32],
        entry: &'a Announce,
    ) -> Pin<Box<dyn Future<Output = u64> + Send + 'a>>;
    fn resolve_video_key(&self, source: &str, entry: &Announce) -> bool;
    fn entry_usage<'a>(
        &'a self,
        blob: &'a [u8; 32],
        entry: &'a Announce,
    ) -> Pin<Box<dyn Future<Output = EntryUsage> + Send + 'a>> {
        Box::pin(async move {
            EntryUsage {
                bytes: self.entry_cached_bytes(blob, entry).await,
                ..Default::default()
            }
        })
    }
    /// `offerCopy`: a complete cached copy a relay may announce when a slot is free.
    fn offer_copy(&self, blob: &[u8; 32]);
    /// `ctx.net.dht`: private routing reaches only followed channels.
    fn private_routing(&self) -> bool;
    fn join_source_swarm(&self, source: &[u8; 32]);
    fn leave_source_swarm(&self, source: &[u8; 32]);
    fn join_ephemeral_source(&self, source: &[u8; 32]) {
        self.join_source_swarm(source);
    }
    fn register_blob_scope(&self, _blob: [u8; 32], _scope: &str) {}
    fn stream_url(&self, entry: &Announce) -> String;
    fn warm<'a>(&'a self, entry: &'a Announce) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// The node's own channel snapshot.
#[derive(Default)]
struct PrimaryCache {
    entries: Vec<Item>,
    discovered: Vec<super::api::DiscoveredSource>,
    head: Option<hyperbee::Head>,
}

/// A record the catalog has not yet turned into an `Entry`.
#[derive(Clone)]
struct Raw {
    key: String,
    entry: Value,
    source: String,
    source_kind: String,
}

/// Opened watch links kept at once (`MAX_WATCHES`).
const MAX_WATCHES: usize = 32;
const LOCAL_ANNOUNCES_FILE: &str = "local-announces.json";

/// `createCatalog(ctx)`.
pub struct Catalog {
    channel: Arc<Channel>,
    sources: Arc<Sources>,
    blobs: Arc<dyn CatalogBlobs>,
    local_db: Option<Arc<LocalDb>>,
    primary: Mutex<PrimaryCache>,
    /// Locally ingested announces for the primary channel, persisted to disk so locally downloaded
    /// media stays visible and playable even if the primary channel view is unindexed, read-only,
    /// or temporarily sparse on a linked mobile device.
    local_announces: Mutex<HashMap<String, Value>>,
    local_announces_path: Option<PathBuf>,
    ephemeral: Mutex<HashMap<String, (Value, String, String)>>,
    /// The `ephemeral` keys, oldest first (the JS `Map`'s insertion order).
    watch_order: Mutex<Vec<String>>,
    /// `opts.includeSynthetic`: test harnesses list announces a fixture writer marked `synthetic`.
    include_synthetic: bool,
}

impl Catalog {
    pub fn new(
        channel: Arc<Channel>,
        sources: Arc<Sources>,
        blobs: Arc<dyn CatalogBlobs>,
        storage_dir: Option<PathBuf>,
        local_db: Option<Arc<LocalDb>>,
        include_synthetic: bool,
    ) -> Arc<Self> {
        let local_announces_path = storage_dir.map(|dir| dir.join(LOCAL_ANNOUNCES_FILE));
        let primary_key = channel.primary_key();
        let local_announces = local_announces_path
            .as_deref()
            .map(|path| load_local_announces(path, &primary_key))
            .unwrap_or_default();
        let initial_primary = local_db
            .as_deref()
            .and_then(|db| load_primary_projection(db, &primary_key))
            .unwrap_or_default();
        if !local_announces.is_empty() || !initial_primary.entries.is_empty() {
            channel.mark_has_entries();
            let scope = format!("channel:{primary_key}");
            for op in local_announces.values() {
                if let Some(blob) = op
                    .get("blobs")
                    .and_then(Value::as_str)
                    .and_then(parse_hex32)
                {
                    blobs.register_blob_scope(blob, &scope);
                }
            }
            for item in &initial_primary.entries {
                if let Some(blob) = item
                    .entry
                    .get("blobs")
                    .and_then(Value::as_str)
                    .and_then(parse_hex32)
                {
                    blobs.register_blob_scope(blob, &scope);
                }
            }
        }
        Arc::new(Self {
            channel,
            sources,
            blobs,
            local_db,
            primary: Mutex::new(initial_primary),
            local_announces: Mutex::new(local_announces),
            local_announces_path,
            ephemeral: Mutex::new(HashMap::new()),
            watch_order: Mutex::new(Vec::new()),
            include_synthetic,
        })
    }

    /// `sourceOf(key)`: the channel a listing key comes from: the one a followed channel's key
    /// names, or the one an opened watch link named (`direct` when it named none). `None` for any
    /// other key.
    pub fn source_of(&self, key: &str) -> Option<String> {
        if let Some((_, source, _)) = lock(&self.ephemeral).get(key) {
            return Some(source.clone());
        }
        let rest = key
            .strip_prefix("channel:")
            .or_else(|| key.strip_prefix("tracker:"))?;
        let hex = rest.get(..64)?;
        (rest.as_bytes().get(64) == Some(&b'/')
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| hex.to_owned())
    }

    /// Records a locally ingested announce op in the persistent local fallback overlay.
    pub fn record_local_announce(&self, op: &Value) {
        let Ok(bytes) = serde_json::to_vec(op) else {
            return;
        };
        let Some(decoded) = decode_op(bytes) else {
            return;
        };
        if decoded.get("type").and_then(Value::as_str) != Some("announce") {
            return;
        }
        let writer = self.channel.local_key();
        let Some(announce) = announce_from(&decoded) else {
            if let (Some(id), Some(blobs_hex)) = (
                decoded.get("id").and_then(Value::as_str),
                decoded.get("blobs").and_then(Value::as_str),
            ) {
                let offset = decoded
                    .get("blob")
                    .and_then(|blob| blob.get("blockOffset"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let key = format!("{id}/{writer}/{blobs_hex}:{offset}");
                self.remove_local_announce(&key);
            }
            return;
        };
        let key = format!(
            "{}/{}/{}:{}",
            announce.id, writer, announce.blobs, announce.blob.block_offset
        );
        let primary_key = self.channel.primary_key();
        if let Some(blob) = parse_hex32(&announce.blobs) {
            self.blobs
                .register_blob_scope(blob, &format!("channel:{primary_key}"));
        }
        self.channel.mark_use_primary();
        self.channel.mark_has_entries();
        let snapshot = {
            let mut local = lock(&self.local_announces);
            local.insert(key, decoded);
            local.clone()
        };
        if let Some(path) = &self.local_announces_path {
            save_local_announces(path, &primary_key, &snapshot);
        }
    }

    /// Removes a key from the persistent local announce overlay (on explicit delete).
    pub fn remove_local_announce(&self, key: &str) {
        let primary_key = self.channel.primary_key();
        let clean = key
            .strip_prefix(&format!("channel:{primary_key}/"))
            .or_else(|| key.strip_prefix(&format!("tracker:{primary_key}/")))
            .unwrap_or(key);
        let snapshot = {
            let mut local = lock(&self.local_announces);
            if local.remove(clean).is_none() {
                return;
            }
            local.clone()
        };
        if let Some(path) = &self.local_announces_path {
            save_local_announces(path, &primary_key, &snapshot);
        }
    }

    /// `refreshPrimaryCache()`: replace, never merge. Returns `Err` when the primary view scan
    /// fails, so the migrator can surface the update failure instead of trusting a stale set.
    pub async fn refresh_primary(&self, force: bool) -> Result<(), String> {
        if self.channel.closing() {
            return Ok(());
        }
        if force {
            self.channel.auto().wakeup.request_lookup();
            // A timeout is a benign budget expiry; a rejection means the update failed and must
            // surface instead of silently trusting a stale primary set.
            match tokio::time::timeout(
                std::time::Duration::from_secs(2),
                self.channel.auto().update(),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error.to_string()),
                Err(_elapsed) => {}
            }
        } else {
            self.channel.try_applied().await?;
        }
        let head = self.channel.view().head();
        if head.is_some() && lock(&self.primary).head == head {
            return Ok(());
        }
        // A landed view whose blocks nobody serves ends at the read timeout: the last complete
        // scan stands, and the head is left unrecorded so the next tick rescans.
        let primary_key = self.channel.primary_key();
        let Ok((entries, discovered)) =
            super::sources::scan_view(self.channel.view(), &primary_key).await
        else {
            return Err("primary channel view scan failed".to_owned());
        };
        let scope = format!("channel:{primary_key}");
        for item in &entries {
            if let Some(announce) = announce_from(&item.entry)
                && let Some(blob) = parse_hex32(&announce.blobs)
            {
                self.blobs.register_blob_scope(blob, &scope);
            }
        }
        let persist_snapshot = self.local_db.as_ref().map(|db| {
            let entry_pairs: Vec<Value> = entries
                .iter()
                .map(|item| json!([item.sub, item.entry]))
                .collect();
            (
                Arc::clone(db),
                json!({
                    "primaryKey": primary_key,
                    "entries": entry_pairs,
                    "discovered": discovered,
                }),
            )
        });
        {
            let mut primary = lock(&self.primary);
            primary.entries = entries;
            primary.discovered = discovered;
            // A sparse/failed walk must be retried, and an apply during the walk invalidates it.
            primary.head = head.filter(|head| Some(*head) == self.channel.view().head());
        }
        if let Some((local_db, projection)) = persist_snapshot {
            let _done = tokio::task::spawn_blocking(move || {
                if let Err(err) = local_db.put_primary(&projection)
                    && !matches!(err, LocalDbError::VaultLocked)
                {
                    eprintln!("catalog: failed to persist primary projection: {err}");
                }
            })
            .await;
        }
        Ok(())
    }

    /// Reads the node's own channel snapshot (`primaryCache.entries`) under its lock.
    pub fn with_primary_entries<R>(&self, read: impl FnOnce(&[Item]) -> R) -> R {
        read(&lock(&self.primary).entries)
    }

    /// Blob core public keys referenced by the active primary, followed, and ephemeral catalogs.
    pub fn active_catalog_blobs(&self) -> HashSet<[u8; 32]> {
        let mut active = self.sources.active_blob_keys();
        for item in &lock(&self.primary).entries {
            if let Some(blobs) = item.entry.get("blobs").and_then(Value::as_str)
                && let Some(key) = parse_hex32(blobs)
            {
                active.insert(key);
            }
        }
        for entry in lock(&self.local_announces).values() {
            if let Some(blobs) = entry.get("blobs").and_then(Value::as_str)
                && let Some(key) = parse_hex32(blobs)
            {
                active.insert(key);
            }
        }
        for (entry, _, _) in lock(&self.ephemeral).values() {
            if let Some(blobs) = entry.get("blobs").and_then(Value::as_str)
                && let Some(key) = parse_hex32(blobs)
            {
                active.insert(key);
            }
        }
        active
    }

    /// Bounded B-tree range read for one title `id` on an awake channel view.
    async fn read_view_range(
        &self,
        view: &hyperbee::Bee,
        via_key: &str,
        prefix: Option<&str>,
        id: &str,
        raw: &mut Vec<Raw>,
        seen_keys: &mut HashSet<String>,
    ) {
        let mut upper = format!("{id}/").into_bytes();
        upper.push(0xff);
        let range = hyperbee::RangeOptions {
            gte: Some(bytes::Bytes::from(format!("{id}/"))),
            lt: Some(bytes::Bytes::from(upper)),
            ..hyperbee::RangeOptions::default()
        };
        let scope = format!("channel:{via_key}");
        let mut stream = view.range(range);
        while let Ok(Ok(Some(node))) =
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.next()).await
        {
            let sub = String::from_utf8_lossy(&node.key).into_owned();
            if crate::protocol::is_system_view_key(&sub) {
                continue;
            }
            if let Some(op) = decode_op(node.value)
                && let Some(announce) = announce_from(&op)
            {
                if let Some(blob) = parse_hex32(&announce.blobs) {
                    self.blobs.register_blob_scope(blob, &scope);
                }
                let full = match prefix {
                    Some(prefix) => format!("{prefix}{sub}"),
                    None => sub,
                };
                if seen_keys.insert(full.clone()) {
                    raw.push(Raw {
                        key: full,
                        entry: op,
                        source: via_key.to_owned(),
                        source_kind: "channel".to_owned(),
                    });
                }
            }
        }
    }

    /// Every catalog record the node knows, one per file (id + hash), with its raw announce.
    async fn collect(&self, id: Option<&str>, filter: Option<String>) -> Vec<(Entry, Announce)> {
        if let Some(filter) = &filter {
            let _ = self.sources.focus(filter).await;
        }
        let has_local_announces = !lock(&self.local_announces).is_empty();
        let primary_used =
            self.channel.use_primary() || self.channel.has_entries() || has_local_announces;
        let primary_wanted = filter
            .as_deref()
            .is_none_or(|key| key == self.channel.primary_key());
        let source_keys: Vec<_> = self
            .sources
            .keys()
            .into_iter()
            .filter(|key| filter.as_deref().is_none_or(|filter| filter == key))
            .collect();
        let primary_refresh = async {
            if primary_used
                && primary_wanted
                && let Err(_error) = self.refresh_primary(false).await
            {
                // Best-effort during listing: a failed scan keeps the last complete one.
            }
        };
        let source_refresh = join_all(
            source_keys
                .iter()
                .map(|key| self.sources.refresh(key, false)),
        );
        let (_, _) = tokio::join!(primary_refresh, source_refresh);

        let mut raw: Vec<Raw> = Vec::new();
        let mut seen_keys: HashSet<String> = HashSet::new();
        if primary_used && primary_wanted {
            let primary_key = self.channel.primary_key();
            if let Some(id) = id {
                self.read_view_range(
                    self.channel.view(),
                    &primary_key,
                    None,
                    id,
                    &mut raw,
                    &mut seen_keys,
                )
                .await;
            } else {
                let items = lock(&self.primary).entries.clone();
                for item in items {
                    if seen_keys.insert(item.sub.clone()) {
                        raw.push(Raw {
                            key: item.sub,
                            entry: item.entry,
                            source: primary_key.clone(),
                            source_kind: "channel".to_owned(),
                        });
                    }
                }
            }
            let local_items: Vec<(String, Value)> = lock(&self.local_announces)
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (sub, entry) in local_items {
                if id.is_none_or(|want| entry.get("id").and_then(Value::as_str) == Some(want))
                    && seen_keys.insert(sub.clone())
                {
                    raw.push(Raw {
                        key: sub,
                        entry,
                        source: primary_key.clone(),
                        source_kind: "channel".to_owned(),
                    });
                }
            }
        }
        for key in source_keys {
            let Some(record) = self.sources.get(&key) else {
                continue;
            };
            if let Some(id) = id
                && let Some(bee) = record.bee()
                && bee.view.view().head().is_some_and(|head| head.length > 0)
            {
                let prefix = format!("channel:{key}/");
                self.read_view_range(
                    bee.view.view(),
                    &key,
                    Some(&prefix),
                    id,
                    &mut raw,
                    &mut seen_keys,
                )
                .await;
                continue;
            }
            let items = match id {
                Some(id) => record.entries_for_id(id),
                None => record.entries(),
            };
            for item in items {
                let full = format!("channel:{key}/{}", item.sub);
                if seen_keys.insert(full.clone()) {
                    raw.push(Raw {
                        key: full,
                        entry: item.entry,
                        source: key.clone(),
                        source_kind: "channel".to_owned(),
                    });
                }
            }
        }
        for (key, (entry, source, source_kind)) in lock(&self.ephemeral).iter() {
            if filter.as_deref().is_some_and(|filter| filter != "direct") {
                continue;
            }
            raw.push(Raw {
                key: key.clone(),
                entry: entry.clone(),
                source: source.clone(),
                source_kind: source_kind.clone(),
            });
        }

        if let Some(id) = id {
            raw.retain(|item| item.entry.get("id").and_then(Value::as_str) == Some(id));
        }
        // An explicit flag, never the title, keeps fixture media out of every listing on a normal node.
        if !self.include_synthetic {
            raw.retain(|item| item.entry.get("synthetic") != Some(&Value::Bool(true)));
        }

        // Batch-probe unindexed candidate discovery keys straight out of RocksDB in one `getInfos`
        // pass, negative-caching absent keys in `absent` so repeat catalog searches touch zero disk.
        let mut open_to_probe: Vec<[u8; 32]> = Vec::new();
        let mut disk_to_probe: Vec<[u8; 32]> = Vec::new();
        let mut seen_blobs: HashSet<[u8; 32]> = HashSet::new();
        for item in &raw {
            let Some(announce) = announce_from(&item.entry) else {
                continue;
            };
            let Some(blob) = parse_hex32(&announce.blobs) else {
                continue;
            };
            if !seen_blobs.insert(blob) || self.blobs.owned(&blob) {
                continue;
            }
            if self.blobs.slot_contains(&blob) || self.blobs.open_core(&blob) {
                open_to_probe.push(blob);
                continue;
            }
            if self.blobs.cached_meta(&blob).is_some() {
                continue;
            }
            if self.blobs.absent(&self.blobs.blob_disc(&blob)) {
                continue;
            }
            disk_to_probe.push(blob);
        }
        for chunk in open_to_probe.chunks(16) {
            join_all(chunk.iter().map(|blob| self.blobs.blob_core(blob))).await;
        }
        for batch in disk_to_probe.chunks(256) {
            let discovery: Vec<[u8; 32]> = batch
                .iter()
                .map(|blob| self.blobs.blob_disc(blob))
                .collect();
            // A failed probe says nothing about its batch: skipping it leaves those keys uncached
            // for the next search, where an empty answer would have recorded all of them absent.
            let Some(infos) = self.blobs.infos(&discovery) else {
                continue;
            };
            let mut with_data: Vec<[u8; 32]> = Vec::new();
            for (index, blob) in batch.iter().enumerate() {
                match infos.get(index).copied().flatten() {
                    None => {
                        let discovery = self.blobs.blob_disc(blob);
                        self.blobs.mark_absent(&discovery);
                    }
                    Some((0, _)) => {
                        self.blobs.record_probe(*blob, 0, 0, 0);
                    }
                    Some(_) => with_data.push(*blob),
                }
            }
            for chunk in with_data.chunks(16) {
                join_all(chunk.iter().map(|blob| self.blobs.probe_blocks(blob))).await;
            }
        }

        // Insertion order, as the JS `Map` keeps it: listings must come back in catalog order.
        let mut files: Vec<(Entry, Announce)> = Vec::new();
        let mut positions: HashMap<String, usize> = HashMap::new();
        let mut copies: Vec<Vec<super::blobs::CopyMember>> = Vec::new();
        let mut copy_positions: HashMap<String, usize> = HashMap::new();
        // Per title (id/sha256), the bytes held here of each copy: core and offset, bytes.
        let mut held_copies: HashMap<usize, HashMap<_, EntryUsage>> = HashMap::new();
        let range = |a: &Announce| {
            (
                parse_hex32(&a.blobs).unwrap_or_default(),
                a.blob.block_offset,
                a.blob.block_length,
            )
        };
        for item in raw {
            let Some(announce) = announce_from(&item.entry) else {
                continue;
            };
            let private_entry = item.entry.get("wrappedKey").is_some();
            let locked = private_entry && !self.blobs.resolve_video_key(&item.source, &announce);
            let blob = parse_hex32(&announce.blobs).unwrap_or_default();
            let owned = self.blobs.owned(&blob);
            let usage = if owned {
                EntryUsage {
                    bytes: announce.size,
                    ..Default::default()
                }
            } else {
                self.blobs.entry_usage(&blob, &announce).await
            };
            let cached = usage.bytes;
            if !owned && announce.size > 0 && cached > 0 && cached >= announce.size {
                self.blobs.offer_copy(&blob);
            }
            let local = owned
                || ((self.blobs.slot_contains(&blob) || self.blobs.is_held(&blob))
                    && announce.size > 0
                    && cached >= announce.size);
            let pinned = self.blobs.is_pinned_key(&item.key);
            let info = describe_entry(
                &item.entry_id(),
                &clean_text(Some(&announce.title), &announce.id),
            );
            let entry = Entry {
                key: item.key.clone(),
                id: announce.id.clone(),
                title: clean_text(Some(&announce.title), &announce.id),
                size: announce.size,
                sha256: announce.sha256.clone(),
                local,
                pinned: Some(pinned),
                cached_bytes: cached,
                copy_bytes: 0,
                listed_bytes: None,
                private_entry,
                epoch: announce.epoch.unwrap_or(0),
                locked,
                source: item.source.clone(),
                source_kind: item.source_kind.clone(),
                // `music` arrives from any peer, so it is clamped again on the way out, never
                // trusted from the log; an announce written by a build without it has none.
                music: crate::protocol::clean_music(announce.music.as_ref()),
                season: info.season.map(u64::from),
                episode: info.episode.map(u64::from),
                series_key: info.series_key.clone(),
                base_title: info.base_title.clone(),
                year: info.year.clone(),
                stream_url: self.blobs.stream_url(&announce),
                magnet_url: format_watch_uri(&watch_entry(&announce), &item.source, "channel"),
                availability: None,
            };
            let dedupe = format!("{}/{}", entry.id, entry.sha256);
            // Every copy of a title held here is the title's: after a failover the node holds
            // bytes of both copies, and the listing keeps one of them.
            if cached > 0 {
                let index = positions.get(&dedupe).copied().unwrap_or(files.len());
                let held = held_copies.entry(index).or_default();
                let existing = held.entry(range(&announce)).or_default();
                if existing.bytes < cached {
                    *existing = usage;
                }
            }
            if !private_entry && announce.epoch.unwrap_or(0) == 0 && is_hex64(&announce.sha256) {
                let ck = format!("{}:{}", announce.sha256, announce.size);
                let member = super::blobs::CopyMember {
                    blobs: announce.blobs.clone(),
                    blob: announce.blob.clone(),
                };
                let index = group_index(&mut copy_positions, ck);
                match copies.get_mut(index) {
                    Some(group) => {
                        if let Some(slot) = group.iter_mut().find(|m| m.blobs == member.blobs) {
                            *slot = member;
                        } else if group.len() < 8 {
                            group.push(member);
                        }
                    }
                    None => copies.push(vec![member]),
                }
            }
            match positions.get(&dedupe).copied() {
                Some(index) => {
                    let existing = &mut files[index];
                    if better(&entry, &existing.0) {
                        *existing = (entry, announce);
                    }
                }
                None => {
                    positions.insert(dedupe, files.len());
                    files.push((entry, announce));
                }
            }
        }

        for group in copies {
            if group.len() > 1 {
                self.blobs.set_alternates(group);
            }
        }
        let mut counted = HashSet::new();
        let mut covered = HashMap::new();
        for (index, (entry, announce)) in files.iter_mut().enumerate() {
            let Some(group) = held_copies.get(&index) else {
                continue;
            };
            let own = range(announce);
            let mut listed = 0;
            for (&copy, &usage) in group {
                if copy != own {
                    entry.copy_bytes += usage.bytes;
                }
                if counted.insert(copy) {
                    listed += if usage.length == 0 || (copy.1 == 0 && copy.2 == usage.length) {
                        usage.bytes
                    } else {
                        usage.contribution(covered.entry(copy.0).or_default())
                    };
                }
            }
            if listed != entry.cached_bytes.min(entry.size) + entry.copy_bytes {
                entry.listed_bytes = Some(listed);
            }
        }
        files
    }

    /// `entryView`'s live swarm playability, read only from in-memory state so listing the
    /// catalog never triggers a DHT lookup or opens a closed core.
    fn availability(&self, entry: &Entry, announce: &Announce) -> Availability {
        availability(entry, &self.blobs.entry_health(announce))
    }

    /// `search(id, { source, query, limit, offset })`.
    pub async fn search(&self, id: Option<&str>, options: SearchOptions) -> Vec<Entry> {
        let mut list = self.collect(id, options.source.clone().flatten()).await;
        let query = options
            .query
            .clone()
            .flatten()
            .unwrap_or_default()
            .trim()
            .to_lowercase();
        if !query.is_empty() {
            list.retain(|(entry, _)| {
                entry.title.to_lowercase().contains(&query)
                    || entry.id.to_lowercase().contains(&query)
            });
        }
        let offset = options
            .offset
            .as_ref()
            .and_then(|number| number.as_u64())
            .unwrap_or(0) as usize;
        let limit = options
            .limit
            .as_ref()
            .and_then(|number| number.as_u64())
            .unwrap_or(0) as usize;
        if offset > 0 || limit > 0 {
            list = if limit > 0 {
                list.into_iter().skip(offset).take(limit).collect()
            } else {
                list.into_iter().skip(offset).collect()
            };
        }
        list.into_iter()
            .map(|(mut entry, announce)| {
                entry.availability = Some(self.availability(&entry, &announce));
                entry
            })
            .collect()
    }

    /// `publicEntries()`: the announces global search may offer (`search`): public, from a
    /// channel, and held whole by this node, so whoever finds one can read it from this node over
    /// the connection the search came on. Whether a file is media is the relay's `media-check`
    /// plugin's call, not the catalog's.
    pub async fn public_entries(&self) -> Vec<Announce> {
        self.collect(None, None)
            .await
            .into_iter()
            .filter(|(entry, announce)| {
                entry.source_kind == "channel"
                    && announce.wrapped_key.is_none()
                    && announce.epoch.unwrap_or(0) == 0
                    && entry.size > 0
                    && entry.cached_bytes >= entry.size
            })
            .map(|(_, announce)| announce)
            .collect()
    }

    fn primary_cached_entry(&self, sub: &str) -> Option<Value> {
        let primary = lock(&self.primary);
        primary
            .entries
            .iter()
            .find(|item| item.sub == sub)
            .map(|item| item.entry.clone())
    }

    fn streamable_entry(&self, source: &str, op: Value) -> Option<Value> {
        let announce = announce_from(&op)?;
        let _ = self.blobs.resolve_video_key(source, &announce);
        Some(op)
    }

    /// `findEntry(key)`: one record, with the shared `channel:<hex>/<sub>` form.
    pub async fn find_entry(&self, key: &str) -> Option<Value> {
        if let Some((entry, _, _)) = lock(&self.ephemeral).get(key) {
            return announce_from(entry).map(|_| entry.clone());
        }
        if let Some((channel, sub)) = split_key(key) {
            if channel == self.channel.primary_key() {
                if let Some(entry) = self.primary_cached_entry(&sub) {
                    return self.streamable_entry(&channel, entry);
                }
                self.channel.applied().await;
                let op = self
                    .channel
                    .view_get_timeout(sub.as_bytes())
                    .await
                    .or_else(|| lock(&self.local_announces).get(&sub).cloned())?;
                return self.streamable_entry(&channel, op);
            }
            let record = self.sources.get(&channel)?;
            if record.hydrated()
                && let Some(entry) = record.entry_by_sub(&sub)
            {
                return self.streamable_entry(&channel, entry);
            }
            let bee = self.sources.wake(&channel, true).await?;
            let mut node = bee.view.view().get(sub.as_bytes()).await.ok().flatten();
            if node.is_none() {
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), bee.update()).await;
                node = bee.view.view().get(sub.as_bytes()).await.ok().flatten();
            }
            let mut op = node.and_then(|entry| decode_op(entry.value));
            if op.is_none()
                && bee.view.view().head().is_none_or(|head| head.length == 0)
                && record.hydrated()
            {
                op = record.entry_by_sub(&sub);
            }
            return op.and_then(|op| self.streamable_entry(&channel, op));
        }
        if let Some(entry) = self.primary_cached_entry(key) {
            return self.streamable_entry(&self.channel.primary_key(), entry);
        }
        self.channel.applied().await;
        let op = self
            .channel
            .view_get_timeout(key.as_bytes())
            .await
            .or_else(|| lock(&self.local_announces).get(key).cloned())?;
        self.streamable_entry(&self.channel.primary_key(), op)
    }

    /// `openUri(uri)`. The Rust API keeps the caller's `joinSource` flag for its own callers
    /// (cast, the app and the relay HTTP routes), but the reference no longer reads it: a watch
    /// link joins the channel's swarm ephemerally on both public and private routing without
    /// following the channel.
    pub async fn open_uri(&self, uri: &str, _join_source: bool) -> Result<OpenUri, String> {
        let parsed = parse_uri(uri).map_err(|error| error.to_string())?;
        match parsed {
            ParsedUri::Receiver { .. } => {
                Err("A TV receiver link pairs through casting, not the catalog".into())
            }
            ParsedUri::Meta { .. } => Err("Metadata channels are not enabled on this node".into()),
            ParsedUri::Pair { .. } => {
                Err("A device pairing link joins through device pairing, not the catalog".into())
            }
            ParsedUri::Access { channel, epoch, .. } => {
                let source = self
                    .sources
                    .add(super::api::SourceSpec::Uri(uri.to_owned()), true)
                    .await?;
                Ok(OpenUri::Access {
                    channel,
                    epoch,
                    source,
                })
            }
            ParsedUri::Source { key, .. } => {
                let source = self
                    .sources
                    .add(
                        super::api::SourceSpec::Object(super::api::SourceObject {
                            uri: Some(uri.to_owned()),
                            key: Some(key),
                            kind: Some("channel".into()),
                            alias: None,
                        }),
                        true,
                    )
                    .await?;
                Ok(OpenUri::Source { source })
            }
            ParsedUri::Watch {
                source_key,
                entry: parsed_entry,
                ..
            } => {
                // A watch link's channel is where the video's peers are. Both public and private
                // routing join an ephemeral `source-swarm:` topic (LRU-capped at 4 inside
                // network.rs) without following the channel.
                if let Some(key) = &source_key
                    && let Some(source) = parse_hex32(key)
                {
                    self.blobs.join_ephemeral_source(&source);
                }
                if let Some(blob) = parse_hex32(&parsed_entry.blobs) {
                    self.blobs
                        .register_blob_scope(blob, &format!("watch:{}", parsed_entry.blobs));
                    if let Some(key) = &source_key {
                        self.blobs
                            .register_blob_scope(blob, &format!("channel:{key}"));
                    }
                }
                let announce = Announce {
                    kind: "announce".to_owned(),
                    id: parsed_entry.id.clone(),
                    title: parsed_entry.title.clone(),
                    size: parsed_entry.size,
                    sha256: parsed_entry.sha256.clone(),
                    blobs: parsed_entry.blobs.clone(),
                    blob: Blob {
                        block_offset: parsed_entry.blob.block_offset,
                        block_length: parsed_entry.blob.block_length,
                        byte_offset: parsed_entry.blob.byte_offset,
                        byte_length: parsed_entry.blob.byte_length,
                        extra: serde_json::Map::new(),
                    },
                    music: None,
                    epoch: None,
                    wrapped_key: None,
                    extra: serde_json::Map::new(),
                };
                let key = format!("watch/{}:{}", announce.blobs, announce.blob.block_offset);
                let source = source_key.clone().unwrap_or_else(|| "direct".to_owned());
                // Newest last; an opened link that nothing plays any more leaves once 32 are held.
                {
                    let mut ephemeral = lock(&self.ephemeral);
                    let mut order = lock(&self.watch_order);
                    ephemeral.insert(
                        key.clone(),
                        (
                            serde_json::to_value(&parsed_entry).unwrap_or(Value::Null),
                            source.clone(),
                            "watch".to_owned(),
                        ),
                    );
                    order.retain(|held| held != &key);
                    order.push(key.clone());
                    let mut index = 0;
                    while order.len() > MAX_WATCHES && index < order.len() {
                        let held = order[index].clone();
                        let open = ephemeral
                            .get(&held)
                            .and_then(|(entry, _, _)| entry.get("blobs").and_then(Value::as_str))
                            .and_then(parse_hex32)
                            .is_some_and(|blob| self.blobs.open_core(&blob));
                        if held != key && !open {
                            ephemeral.remove(&held);
                            order.remove(index);
                        } else {
                            index += 1;
                        }
                    }
                }
                self.blobs.warm(&announce).await;
                self.channel.changed();
                let blob = parse_hex32(&announce.blobs).unwrap_or_default();
                let cached = self.blobs.entry_cached_bytes(&blob, &announce).await;
                let info = describe_entry(
                    &announce.id,
                    &clean_text(Some(&announce.title), &announce.id),
                );
                let magnet_url = format_watch_uri(&watch_entry(&announce), &source, "channel");
                let pinned = self.blobs.is_pinned_key(&key);
                let mut entry = Entry {
                    key,
                    id: announce.id.clone(),
                    title: clean_text(Some(&announce.title), &announce.id),
                    size: announce.size,
                    sha256: announce.sha256.clone(),
                    local: self.blobs.owned(&blob),
                    pinned: Some(pinned),
                    cached_bytes: cached,
                    copy_bytes: 0,
                    listed_bytes: None,
                    private_entry: false,
                    epoch: 0,
                    locked: false,
                    source,
                    source_kind: "watch".to_owned(),
                    music: None,
                    season: info.season.map(u64::from),
                    episode: info.episode.map(u64::from),
                    series_key: info.series_key.clone(),
                    base_title: info.base_title.clone(),
                    year: info.year.clone(),
                    stream_url: self.blobs.stream_url(&announce),
                    magnet_url,
                    availability: None,
                };
                entry.availability = Some(self.availability(&entry, &announce));
                Ok(OpenUri::Watch { entry })
            }
        }
    }

    /// `discoveredSources()`.
    pub async fn discovered_sources(&self) -> Vec<super::api::DiscoveredSource> {
        if (self.channel.use_primary() || self.channel.has_entries())
            && let Err(_error) = self.refresh_primary(false).await
        {
            // Best-effort discovery: a failed scan keeps the last complete one.
        }
        let primary = lock(&self.primary).discovered.clone();
        let active: Vec<String> = self
            .sources
            .list(None)
            .into_iter()
            .map(|source| source.key)
            .collect();
        self.sources.discovered(primary, active).await
    }

    /// The direct watch links the catalog keeps in memory.
    pub fn ephemeral_announces(&self) -> Vec<Announce> {
        lock(&self.ephemeral)
            .values()
            .filter_map(|(entry, _, _)| announce_from(entry))
            .collect()
    }
}

/// Returns true when an announce points to a valid 64-hex blob core with non-zero size and blocks.
pub(crate) fn is_streamable_announce(announce: &Announce) -> bool {
    announce.kind == "announce"
        && is_hex64(&announce.blobs)
        && announce.size > 0
        && announce.blob.block_length > 0
        && announce.blob.byte_length > 0
}

/// `announce` records decode into the API type only when structurally streamable.
pub(crate) fn announce_from(value: &Value) -> Option<Announce> {
    if value.get("type").and_then(Value::as_str) != Some("announce") {
        return None;
    }
    let announce: Announce = serde_json::from_value(value.clone()).ok()?;
    is_streamable_announce(&announce).then_some(announce)
}

fn watch_entry(entry: &Announce) -> WatchEntry {
    WatchEntry {
        id: entry.id.clone(),
        title: entry.title.clone(),
        sha256: Some(entry.sha256.clone()),
        blobs: entry.blobs.clone(),
        blob: Some(BlobPointer {
            block_offset: entry.blob.block_offset,
            block_length: entry.blob.block_length,
            byte_offset: entry.blob.byte_offset,
            byte_length: entry.blob.byte_length,
        }),
        synthetic: entry.extra.get("synthetic") == Some(&serde_json::Value::Bool(true)),
    }
}

/// `key.match(/^(?:channel|tracker):([0-9a-f]{64})\/(.+)$/)`.
fn split_key(key: &str) -> Option<(String, String)> {
    let rest = key
        .strip_prefix("channel:")
        .or_else(|| key.strip_prefix("tracker:"))?;
    let (channel, sub) = rest.split_once('/')?;
    if !crate::protocol::is_hex64(channel) || sub.is_empty() {
        return None;
    }
    Some((channel.to_owned(), sub.to_owned()))
}

/// JS ranking: unlocked, local, cached bytes, a `:0` suffix, same-source parent.
fn rank(entry: &Entry) -> (u8, u8, u64, u8, u8) {
    let parts: Vec<&str> = entry.key.split('/').collect();
    let same_source = parts
        .len()
        .checked_sub(2)
        .map(|index| parts[index] == entry.source)
        .unwrap_or(false);
    (
        u8::from(!entry.locked),
        u8::from(entry.local),
        entry.cached_bytes,
        u8::from(entry.key.ends_with(":0")),
        u8::from(same_source),
    )
}

/// The index of a key's group: the old one, or the next free one for a new key.
fn group_index<K: Eq + Hash, S: BuildHasher>(groups: &mut HashMap<K, usize, S>, key: K) -> usize {
    let next = groups.len();
    *groups.entry(key).or_insert(next)
}

fn better(a: &Entry, b: &Entry) -> bool {
    rank(a) > rank(b)
}

impl Raw {
    fn entry_id(&self) -> String {
        self.entry
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    }
}

fn load_local_announces(path: &Path, expected_channel: &str) -> HashMap<String, Value> {
    let Ok(bytes) = std::fs::read(path) else {
        return HashMap::new();
    };
    let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
        return HashMap::new();
    };
    if parsed.get("channel").and_then(Value::as_str) != Some(expected_channel) {
        return HashMap::new();
    }
    let Some(entries) = parsed.get("entries").and_then(Value::as_object) else {
        return HashMap::new();
    };
    let mut out = HashMap::with_capacity(entries.len());
    for (key, value) in entries {
        if let Ok(raw) = serde_json::to_vec(value)
            && let Some(decoded) = decode_op(raw)
            && announce_from(&decoded).is_some()
        {
            out.insert(key.clone(), decoded);
        }
    }
    out
}

fn save_local_announces(path: &Path, channel: &str, entries: &HashMap<String, Value>) {
    let payload = json!({
        "channel": channel,
        "entries": entries,
    });
    let Ok(bytes) = serde_json::to_vec(&payload) else {
        return;
    };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, &bytes).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

fn load_primary_projection(local_db: &LocalDb, expected_channel: &str) -> Option<PrimaryCache> {
    let saved = match local_db.get_primary() {
        Ok(Some(value)) => value,
        Ok(None) => return None,
        Err(err) => {
            eprintln!("catalog: failed to load primary projection from local-db: {err}");
            return None;
        }
    };
    if saved.get("primaryKey").and_then(Value::as_str) != Some(expected_channel) {
        return None;
    }
    let mut entries = Vec::new();
    if let Some(pairs) = saved.get("entries").and_then(Value::as_array) {
        for pair in pairs {
            let Some(pair) = pair.as_array() else {
                continue;
            };
            let (Some(sub), Some(entry)) = (pair.first().and_then(Value::as_str), pair.get(1))
            else {
                continue;
            };
            if entry.get("type").and_then(Value::as_str) == Some("announce") {
                entries.push(Item {
                    sub: sub.to_owned(),
                    entry: entry.clone(),
                });
            }
        }
    }
    let mut discovered = Vec::new();
    if let Some(list) = saved.get("discovered").and_then(Value::as_array) {
        for item in list {
            discovered.push(super::api::DiscoveredSource {
                key: item
                    .get("key")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                kind: item
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("channel")
                    .to_owned(),
                title: item
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                via: item
                    .get("via")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            });
        }
    }
    Some(PrimaryCache {
        entries,
        discovered,
        head: None,
    })
}

#[cfg(test)]
mod tests {
    use super::{announce_from, group_index, is_streamable_announce};

    #[test]
    fn a_copy_group_is_found_by_hash_not_by_a_scan() {
        use std::cell::Cell;
        use std::collections::HashMap;
        use std::hash::{BuildHasherDefault, DefaultHasher, Hash, Hasher};

        const KEYS: usize = 512;
        thread_local!(static COMPARED: Cell<usize> = const { Cell::new(0) });
        struct Key(usize);
        impl PartialEq for Key {
            fn eq(&self, other: &Self) -> bool {
                COMPARED.set(COMPARED.get() + 1);
                self.0 == other.0
            }
        }
        impl Eq for Key {}
        impl Hash for Key {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.0.hash(state);
            }
        }

        let mut groups: HashMap<_, _, BuildHasherDefault<DefaultHasher>> = HashMap::default();
        for _ in 0..2 {
            for key in 0..KEYS {
                assert_eq!(group_index(&mut groups, Key(key)), key);
            }
        }
        assert_eq!(groups.len(), KEYS);
        let compared = COMPARED.get();
        println!("key comparisons: {compared}");
        // A scan compares each new key with all earlier ones: 130,816 times.
        assert!(compared < 4096, "{compared} key comparisons");
    }

    #[test]
    fn shared_slot_contributions_round_like_status() {
        let byte_length = 1450 * 1024 + 18;
        for (first, second, expected) in [
            (7, 0, 1039373),
            (0, 3, 445445),
            (4, 1, 742409),
            (7, 3, 1484818),
        ] {
            let mut covered = 0;
            let mut total = 0;
            for (blocks, bytes) in [(first, 400 * 1024 + 11), (second, 1050 * 1024 + 7)] {
                total += super::EntryUsage {
                    bytes,
                    blocks,
                    length: 10,
                    byte_length,
                }
                .contribution(&mut covered);
            }
            assert_eq!(total, expected);
        }
    }
    use crate::protocol::decode_op;
    use serde_json::json;

    const HEX_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HEX_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn valid_announce_json() -> serde_json::Value {
        json!({
            "type": "announce",
            "id": "mb:soadsteal0001:s01e01",
            "title": "System of a Down · Steal This Album!",
            "size": 28_500_000,
            "sha256": HEX_A,
            "blobs": HEX_B,
            "blob": {
                "blockOffset": 0,
                "blockLength": 55,
                "byteOffset": 0,
                "byteLength": 28_500_000
            }
        })
    }

    /// App `test/catalog-availability.test.js` ("catalog availability: exact
    /// open/seeders/swarmState/playable across every local/cache/swarm combination", "an opened
    /// core with 0 whole peers after discovery settles reports settled/seeders:0/playable:false").
    /// Discovering needs a lookup that runs (app #987).
    #[test]
    fn availability_across_every_local_cache_and_swarm_combination() {
        use super::availability;
        use crate::node::api::{Entry, EntryHealth, SwarmState};
        const SIZE: u64 = 28_000_000;
        // (owned, cachedBytes)
        let states = [(true, SIZE), (false, SIZE), (false, SIZE / 2), (false, 0)];
        // (open, wholePeers, rangesKnown)
        let mut swarms = vec![(false, 0, false)];
        for whole_peers in [0, 2] {
            for ranges_known in [false, true] {
                swarms.push((true, whole_peers, ranges_known));
            }
        }
        for (owned, cached) in states {
            for &(open, whole_peers, ranges_known) in &swarms {
                for (settled, discovering) in [(false, false), (false, true), (true, false)] {
                    let entry: Entry = serde_json::from_value(json!({
                        "key": "k", "id": "mb:avail:s01e01", "title": "Availability",
                        "size": SIZE, "sha256": HEX_A, "local": owned,
                        "cachedBytes": cached, "private": false, "epoch": 0, "locked": false,
                        "source": "s", "sourceKind": "channel", "season": null, "episode": null,
                        "seriesKey": "", "baseTitle": "", "year": null, "streamUrl": "",
                        "magnetUrl": "",
                    }))
                    .expect("entry");
                    let health = EntryHealth {
                        open,
                        whole_peers,
                        discovery_settled: open.then_some(settled),
                        discovering: open.then_some(discovering),
                        ranges_known: open.then_some(ranges_known),
                        ..EntryHealth::default()
                    };
                    let got = availability(&entry, &health);
                    let case = format!(
                        "owned={owned} cached={cached} open={open} whole={whole_peers} \
                         ranges={ranges_known} settled={settled} discovering={discovering}"
                    );
                    let seeders = if open { whole_peers } else { 0 };
                    assert_eq!(got.open, open, "open for {case}");
                    assert_eq!(got.seeders, seeders, "seeders for {case}");
                    assert_eq!(
                        got.swarm_state,
                        if open && settled && ranges_known {
                            SwarmState::Settled
                        } else if open && discovering {
                            SwarmState::Discovering
                        } else {
                            SwarmState::Idle
                        },
                        "swarmState for {case}"
                    );
                    assert_eq!(
                        got.playable,
                        owned || cached >= SIZE || (open && seeders > 0),
                        "playable for {case}"
                    );
                }
            }
        }
    }

    /// App `test/catalog-availability.test.js` ("a complete local copy plays offline regardless
    /// of open/seeders/discovery"): a listing carries the swarm fields.
    #[tokio::test]
    async fn a_listing_reports_that_a_complete_local_copy_plays_offline() {
        use crate::node::Node;
        use crate::node::api::{PutMeta, SearchOptions};
        use crate::node::core::{NodeSource, create_node};

        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
            "streamHost": "127.0.0.1", "streamPort": 0,
        }))
        .await
        .expect("node");
        node.publish(
            PutMeta {
                id: "mb:soadsteal:s01e01".into(),
                title: "System of a Down · Steal This Album!".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: None,
                extra: serde_json::Map::new(),
            },
            NodeSource::bytes(vec![5u8; 4096]),
        )
        .await
        .expect("publish");
        let listed = node
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        let row = serde_json::to_value(&listed[0]).expect("row");
        assert_eq!(row["local"], json!(true));
        assert!(
            row["open"].is_boolean(),
            "the listing says whether the core is open"
        );
        assert_eq!(row["seeders"], json!(0));
        assert_eq!(row["swarmState"], json!("idle"), "nothing looks it up");
        assert_eq!(row["playable"], json!(true), "a local copy plays offline");
        node.close().await.expect("close");
    }

    /// App `test/catalog-synthetic-media.test.js` ("a synthetic flag keeps fixture media out of
    /// normal browsing without title rules"): the fixture's title reads like real media, so only
    /// the explicit flag tells them apart.
    #[tokio::test]
    async fn a_synthetic_flag_keeps_fixture_media_out_of_normal_browsing() {
        use crate::node::Node;
        use crate::node::api::{PutMeta, SearchOptions};
        use crate::node::core::{NodeSource, create_node};

        let dir = tempfile::tempdir().expect("tempdir");
        let open = |include_synthetic: bool| {
            create_node(json!({
                "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
                "streamHost": "127.0.0.1", "streamPort": 0, "includeSynthetic": include_synthetic,
            }))
        };
        let meta = |id: &str, synthetic: Option<serde_json::Value>| PutMeta {
            id: id.into(),
            title: "Real Film".into(),
            private_entry: None,
            epoch: None,
            store: None,
            expected_size: None,
            extra: synthetic
                .map(|flag| serde_json::Map::from_iter([("synthetic".to_owned(), flag)]))
                .unwrap_or_default(),
        };
        let bytes = || NodeSource::bytes(vec![9u8; 4096]);
        let ids = |list: Vec<String>| {
            let mut list = list;
            list.sort();
            list
        };

        let writer = open(true).await.expect("writer");
        writer
            .publish(meta("imdb:tt0111161", None), bytes())
            .await
            .expect("publish real");
        writer
            .publish(meta("imdb:tt0068646", Some(json!(true))), bytes())
            .await
            .expect("publish synthetic");
        let refused = writer
            .publish(meta("imdb:tt0071562", Some(json!("true"))), bytes())
            .await
            .err()
            .map(|error| error.to_string());
        assert!(
            refused
                .as_deref()
                .is_some_and(|text| text.contains("synthetic must be true or false")),
            "the writer refuses a flag that is not a boolean: {refused:?}"
        );
        let listed = writer
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        assert_eq!(
            ids(listed.into_iter().map(|entry| entry.id).collect()),
            ["imdb:tt0068646", "imdb:tt0111161"],
            "a test harness that opts in sees both entries"
        );
        let flags: std::collections::BTreeMap<String, Option<serde_json::Value>> = writer
            .public_entries()
            .await
            .into_iter()
            .map(|entry| (entry.id.clone(), entry.extra.get("synthetic").cloned()))
            .collect();
        assert_eq!(
            flags,
            std::collections::BTreeMap::from([
                ("imdb:tt0068646".to_owned(), Some(json!(true))),
                ("imdb:tt0111161".to_owned(), None),
            ]),
            "only the marked publish carries the flag"
        );
        writer.close().await.expect("close writer");

        let normal = open(false).await.expect("normal");
        let listed = normal
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        assert_eq!(
            ids(listed.into_iter().map(|entry| entry.id).collect()),
            ["imdb:tt0111161"],
            "normal browsing hides the synthetic entry"
        );
        let by_id = normal
            .search(Some("imdb:tt0068646"), SearchOptions::default())
            .await
            .expect("search by id");
        assert!(by_id.is_empty(), "an id lookup hides it too");
        assert_eq!(
            ids(normal
                .public_entries()
                .await
                .into_iter()
                .map(|entry| entry.id)
                .collect()),
            ["imdb:tt0111161"],
            "global search never serves the synthetic entry to other peers"
        );
        normal.close().await.expect("close normal");
    }

    #[test]
    fn is_streamable_announce_rejects_empty_and_invalid_blobs_but_keeps_valid() {
        let valid = announce_from(&valid_announce_json()).expect("valid announce");
        assert!(is_streamable_announce(&valid));

        let mut zero_size = valid.clone();
        zero_size.size = 0;
        assert!(!is_streamable_announce(&zero_size));

        let mut zero_blocks = valid.clone();
        zero_blocks.blob.block_length = 0;
        assert!(!is_streamable_announce(&zero_blocks));

        let mut zero_bytes = valid.clone();
        zero_bytes.blob.byte_length = 0;
        assert!(!is_streamable_announce(&zero_bytes));

        let mut bad_blobs = valid.clone();
        bad_blobs.blobs = "not-hex64".to_owned();
        assert!(!is_streamable_announce(&bad_blobs));

        let mut upper_blobs = valid.clone();
        upper_blobs.blobs = "B".repeat(64);
        assert!(!is_streamable_announce(&upper_blobs));

        let mut wrong_kind = valid;
        wrong_kind.kind = "remove".to_owned();
        assert!(!is_streamable_announce(&wrong_kind));
    }

    #[test]
    fn decode_op_preserves_oplog_determinism_while_announce_from_filters_unstreamable() {
        let zero_byte = json!({
            "type": "announce",
            "id": "mb:soadtox000001:s01e01",
            "title": "Toxicity",
            "size": 0,
            "sha256": HEX_A,
            "blobs": HEX_B,
            "blob": {
                "blockOffset": 0,
                "blockLength": 0,
                "byteOffset": 0,
                "byteLength": 0
            }
        });
        let raw = serde_json::to_vec(&zero_byte).expect("serialize");
        let decoded = decode_op(raw).expect("decode_op must still accept historical oplog entries");
        assert_eq!(
            decoded.get("type").and_then(|v| v.as_str()),
            Some("announce")
        );
        assert!(
            announce_from(&decoded).is_none(),
            "announce_from must reject zero-byte / zero-block announces"
        );
    }
}
