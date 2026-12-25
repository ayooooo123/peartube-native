//! Read-only storage breakdown inspection, ported from `src/node/storage-breakdown.js`.
//!
//! Reports Corestore disk usage, per-core buckets (`owned`, `pinned`, `kept`,
//! `cachedCatalog`, `cachedLruUnindexed`, `channelOrSystem`, `unclassified`),
//! storage subdirectories, trackers directories, cast directory, and orphan scan stats
//! without opening `Corestore` sessions or triggering replication.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use hypercore::storage::{InfoOptions, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::blobs::{CachedMeta, OrphanScanStats, OwnedMeta};
use super::safe_dir_scan::{
    DbDirScan, SafeDirStats, list_direct_subdirs, safe_dir_stats, scan_db_dir,
};
use super::storage::{STORE_VERSION, read_core_stats_from_store};
use crate::protocol::hex_encode;

const ALLOWED_ACTIVE_FOLDERS: &[&str] = &[
    "default",
    "primary",
    "store",
    "storage",
    "linked",
    "channels-v2",
    "cast",
    "receiver",
    "peartube",
    "peartube-cast",
];

const ALLOWED_STORAGE_ENTRIES: &[&str] = &[
    "corestore",
    "account-store",
    "meta-art-cache",
    "meta-card-cache",
    "meta-detail-cache",
    "meta-segments-cache",
    "art-cache",
    "torrent-cache",
    "staging",
    "youtube-work",
    "soundcloud-work",
    "rumble-work",
    "ubit",
    "plugins",
    "discover.json",
    "discover.enc",
    "cache-lru.json",
    "kept-copies.json",
    "kept-copies.json.bak",
    "pins.json",
    "identity.json",
    "storage-format.json",
    "settings.json",
    "jobs.json",
    "sources.json",
    "liked.json",
    "history.json",
    "catalog-cache.json",
    "catalog-cache.enc",
    "magnet-index.json",
    "media-checked.json",
    "mirror-watch.json",
    "meta-tombstones.json",
    "cast-receivers.json",
    "external-providers.json",
    "cast",
    "tmp",
    "db",
];

const ALLOWED_TRACKER_FOLDERS: &[&str] = &[
    "default",
    "primary",
    "linked",
    "channels-v2",
    "cast",
    "receiver",
    "peartube",
    "peartube-cast",
];

const ALLOWED_SCOPE_KINDS: &[&str] = &[
    "channel",
    "watch",
    "meta",
    "search",
    "magnet-index",
    "account",
    "relay",
    "source",
    "cast",
];

const ALLOWED_EXACT_ALIASES: &[&str] = &[
    "blobs",
    "bee",
    "local",
    "probe",
    "magnet-index",
    "hivemind",
    "hiverelay-beacon-blobs",
    "hiverelay-beacon",
    "channel",
    "meta",
    "search",
];

/// Options passed to `storageBreakdown`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageBreakdownOptions {
    pub trackers_dir: Option<String>,
    pub cast_dir: Option<String>,
}

/// Lookup callback mapping a discovery key to its registered replication scope ids.
pub type ScopeLookup<'a> = Box<dyn Fn(&[u8; 32]) -> Vec<String> + Send + Sync + 'a>;

/// Snapshot of blob-store state needed to classify cores without holding locks across I/O.
pub struct BreakdownContext<'a> {
    pub storage_dir: &'a Path,
    pub store: &'a Store,
    pub closing: bool,
    pub owned_blobs: HashMap<[u8; 32], OwnedMeta>,
    pub slot_bytes: HashMap<[u8; 32], (u64, u64)>,
    pub pinned_blobs: HashSet<[u8; 32]>,
    pub kept_blobs: HashSet<[u8; 32]>,
    pub open_blob_bytes: HashMap<[u8; 32], (u64, u64)>,
    pub cached_blobs: HashMap<[u8; 32], CachedMeta>,
    pub last_used: HashSet<[u8; 32]>,
    pub known_system_discs: HashSet<[u8; 32]>,
    pub active_catalog_blobs: HashSet<[u8; 32]>,
    pub scopes_for_discovery: ScopeLookup<'a>,
    pub orphan_adoption: Option<OrphanScanStats>,
}

#[derive(Default)]
struct LabelState {
    storage_entry: u64,
    tracker_dir: u64,
    alias: u64,
}

#[derive(Clone, Debug, Default)]
struct CoreBucket {
    count: u64,
    non_empty_count: u64,
    unavailable_count: u64,
    local_bytes: u64,
    signed_bytes: u64,
    top: Option<Vec<TopCore>>,
}

#[derive(Clone, Debug)]
struct TopCore {
    key: String,
    alias: Option<String>,
    length: u64,
    local_bytes: u64,
    signed_bytes: u64,
    unavailable: bool,
    writable: bool,
    scopes: Vec<String>,
}

impl CoreBucket {
    fn new(with_top: bool) -> Self {
        Self {
            top: with_top.then(Vec::new),
            ..Self::default()
        }
    }

    fn push_top(&mut self, item: TopCore) {
        let Some(top) = self.top.as_mut() else {
            return;
        };
        if !item.unavailable && item.local_bytes == 0 && item.signed_bytes == 0 {
            return;
        }
        top.push(item);
        top.sort_by(|a, b| {
            b.local_bytes
                .cmp(&a.local_bytes)
                .then_with(|| b.signed_bytes.cmp(&a.signed_bytes))
        });
        if top.len() > 10 {
            top.truncate(10);
        }
    }

    fn to_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("count".to_owned(), json!(self.count));
        obj.insert("nonEmptyCount".to_owned(), json!(self.non_empty_count));
        obj.insert("unavailableCount".to_owned(), json!(self.unavailable_count));
        obj.insert("localBytes".to_owned(), json!(self.local_bytes));
        obj.insert("signedBytes".to_owned(), json!(self.signed_bytes));
        if let Some(top) = &self.top {
            let items: Vec<Value> = top
                .iter()
                .map(|item| {
                    let mut m = serde_json::Map::new();
                    m.insert("key".to_owned(), json!(item.key));
                    m.insert("alias".to_owned(), json!(item.alias));
                    m.insert("length".to_owned(), json!(item.length));
                    m.insert("localBytes".to_owned(), json!(item.local_bytes));
                    m.insert("signedBytes".to_owned(), json!(item.signed_bytes));
                    if item.unavailable {
                        m.insert("unavailable".to_owned(), json!(true));
                    }
                    if item.writable {
                        m.insert("writable".to_owned(), json!(true));
                    }
                    m.insert("scopes".to_owned(), json!(item.scopes));
                    Value::Object(m)
                })
                .collect();
            obj.insert("top".to_owned(), Value::Array(items));
        }
        Value::Object(obj)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BucketKind {
    Owned,
    Pinned,
    Kept,
    CachedCatalog,
    CachedLruUnindexed,
    ChannelOrSystem,
    Unclassified,
}

fn is_hex_at_least(text: &str, min_len: usize) -> bool {
    text.len() >= min_len && text.bytes().all(|b| b.is_ascii_hexdigit())
}

fn prefix12(text: &str) -> String {
    text.chars()
        .take(12)
        .collect::<String>()
        .to_ascii_lowercase()
}

fn sanitize_active_folder(name: Option<&str>) -> String {
    let Some(name) = name.filter(|s| !s.is_empty()) else {
        return "custom".to_owned();
    };
    if ALLOWED_ACTIVE_FOLDERS.contains(&name) {
        return name.to_owned();
    }
    if is_hex_at_least(name, 12) {
        return prefix12(name);
    }
    "custom".to_owned()
}

fn sanitize_storage_entry_name(name: &str, state: &mut LabelState) -> String {
    if ALLOWED_STORAGE_ENTRIES.contains(&name) {
        return name.to_owned();
    }
    state.storage_entry += 1;
    format!("entry#{}", state.storage_entry)
}

fn sanitize_tracker_dir_name(name: &str, state: &mut LabelState) -> String {
    if ALLOWED_TRACKER_FOLDERS.contains(&name) {
        return name.to_owned();
    }
    if is_hex_at_least(name, 12) {
        return prefix12(name);
    }
    state.tracker_dir += 1;
    format!("tracker#{}", state.tracker_dir)
}

fn is_blob_slot_alias(alias: &str) -> bool {
    alias
        .strip_prefix("blobs-")
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn sanitize_core_alias(alias: Option<&str>, state: &mut LabelState) -> Option<String> {
    let alias = alias.filter(|s| !s.is_empty())?;
    if ALLOWED_EXACT_ALIASES.contains(&alias) || is_blob_slot_alias(alias) {
        return Some(alias.to_owned());
    }
    if let Some((prefix, rest)) = alias.split_once(':') {
        let lower_prefix = prefix.to_ascii_lowercase();
        if matches!(lower_prefix.as_str(), "video" | "meta" | "channel")
            && is_hex_at_least(rest, 12)
        {
            return Some(format!("{lower_prefix}:{}", prefix12(rest)));
        }
    }
    state.alias += 1;
    Some(format!("alias#{}", state.alias))
}

fn sanitize_scope_types(scopes: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for scope in scopes {
        let raw_kind = scope.split(':').next().unwrap_or("");
        if raw_kind.is_empty() {
            continue;
        }
        let kind = if ALLOWED_SCOPE_KINDS.contains(&raw_kind) {
            raw_kind.to_owned()
        } else {
            "other".to_owned()
        };
        if seen.insert(kind.clone()) {
            out.push(kind);
        }
    }
    out
}

fn is_system_scope_list(scopes: &[String]) -> bool {
    scopes
        .iter()
        .any(|s| s == "search" || s == "magnet-index" || s.starts_with("meta:"))
}

fn scaled(numerator: u64, denominator: u64, scale: u64) -> u64 {
    if denominator == 0 {
        return 0;
    }
    let v = (numerator as f64 / denominator as f64) * scale as f64;
    v.round().min(u64::MAX as f64) as u64
}

fn classify_core(
    ctx: &BreakdownContext<'_>,
    disc: &[u8; 32],
    alias: Option<&str>,
    key: Option<[u8; 32]>,
    scopes: &[String],
) -> BucketKind {
    if let Some(k) = key {
        if ctx.owned_blobs.contains_key(&k) || ctx.slot_bytes.contains_key(&k) {
            return BucketKind::Owned;
        }
        if ctx.pinned_blobs.contains(&k) {
            return BucketKind::Pinned;
        }
        if ctx.kept_blobs.contains(&k) {
            return BucketKind::Kept;
        }
        if ctx.active_catalog_blobs.contains(&k) {
            return BucketKind::CachedCatalog;
        }
        if ctx.cached_blobs.contains_key(&k)
            || ctx.open_blob_bytes.contains_key(&k)
            || ctx.last_used.contains(&k)
        {
            return BucketKind::CachedLruUnindexed;
        }
    }
    if ctx.known_system_discs.contains(disc)
        || alias.is_some_and(|a| !a.starts_with("video:"))
        || is_system_scope_list(scopes)
    {
        return BucketKind::ChannelOrSystem;
    }
    BucketKind::Unclassified
}

fn estimate_known_bytes(
    ctx: &BreakdownContext<'_>,
    kind: BucketKind,
    key: Option<[u8; 32]>,
    length: u64,
) -> (Option<u64>, u64) {
    if length == 0 {
        return (Some(0), 0);
    }
    let Some(k) = key else {
        return (None, 0);
    };
    if kind == BucketKind::Owned {
        if let Some(meta) = ctx.owned_blobs.get(&k) {
            return (Some(meta.byte_length), meta.byte_length);
        }
        if let Some(&(local, signed)) = ctx.slot_bytes.get(&k) {
            return (Some(local), signed);
        }
        return (None, 0);
    }
    if let Some(&(local, signed)) = ctx.open_blob_bytes.get(&k) {
        return (Some(local), signed);
    }
    if let Some(meta) = ctx.cached_blobs.get(&k)
        && meta.length > 0
    {
        let local = if meta.blocks > 0 {
            meta.byte_length
                .min(scaled(meta.blocks, meta.length, meta.byte_length))
        } else {
            0
        };
        return (Some(local), meta.byte_length);
    }
    (None, 0)
}

struct Buckets {
    owned: CoreBucket,
    pinned: CoreBucket,
    kept: CoreBucket,
    cached_catalog: CoreBucket,
    cached_lru_unindexed: CoreBucket,
    channel_or_system: CoreBucket,
    unclassified: CoreBucket,
}

impl Buckets {
    fn new() -> Self {
        Self {
            owned: CoreBucket::new(false),
            pinned: CoreBucket::new(false),
            kept: CoreBucket::new(false),
            cached_catalog: CoreBucket::new(false),
            cached_lru_unindexed: CoreBucket::new(true),
            channel_or_system: CoreBucket::new(false),
            unclassified: CoreBucket::new(true),
        }
    }

    fn get_mut(&mut self, kind: BucketKind) -> &mut CoreBucket {
        match kind {
            BucketKind::Owned => &mut self.owned,
            BucketKind::Pinned => &mut self.pinned,
            BucketKind::Kept => &mut self.kept,
            BucketKind::CachedCatalog => &mut self.cached_catalog,
            BucketKind::CachedLruUnindexed => &mut self.cached_lru_unindexed,
            BucketKind::ChannelOrSystem => &mut self.channel_or_system,
            BucketKind::Unclassified => &mut self.unclassified,
        }
    }
}

/// What the scan knows of one core on disk.
pub(super) struct CoreRecord<'a> {
    pub kind: BucketKind,
    pub key: Option<[u8; 32]>,
    pub disc: &'a [u8; 32],
    pub alias: Option<&'a str>,
    pub length: u64,
    pub local_bytes: u64,
    pub signed_bytes: u64,
    pub unavailable: bool,
    pub writable: bool,
    pub scopes: &'a [String],
}

/// Shows `visit` one record for each core on disk: its kind, size and local bytes. Reads only,
/// and wakes no core. Returns the number of cores on disk.
pub(super) fn scan_cores(ctx: &BreakdownContext<'_>, mut visit: impl FnMut(CoreRecord<'_>)) -> u64 {
    let Ok(all_discs) = ctx.store.cores() else {
        return 0;
    };
    let info_opts = InfoOptions {
        auth: true,
        head: true,
        hints: false,
    };

    for batch in all_discs.chunks(256) {
        if ctx.closing || ctx.store.is_closed() {
            break;
        }
        let infos = ctx.store.get_infos(batch, info_opts).ok();
        for (idx, disc) in batch.iter().enumerate() {
            let info = infos
                .as_ref()
                .and_then(|v| v.get(idx))
                .and_then(|o| o.as_ref());
            let alias = info
                .and_then(|i| i.core.alias.as_ref())
                .map(|a| a.name.as_str());
            let key = info.and_then(|i| i.auth.as_ref()).map(|a| a.key);
            let length = info.and_then(|i| i.head.as_ref()).map_or(0, |h| h.length);
            let writable = info
                .and_then(|i| i.auth.as_ref())
                .is_some_and(|a| a.key_pair.is_some());
            let scopes = (ctx.scopes_for_discovery)(disc);
            let kind = classify_core(ctx, disc, alias, key, &scopes);
            let unreadable = info.is_none_or(|i| i.core.version < STORE_VERSION);

            let (mut local_bytes, mut signed_bytes, unavailable) = if unreadable {
                (0u64, 0u64, true)
            } else {
                match estimate_known_bytes(ctx, kind, key, length) {
                    (Some(local), signed) => (local, signed, false),
                    (None, _) => match read_core_stats_from_store(ctx.store, disc) {
                        Some(stats) => {
                            let local =
                                if stats.length > 0 && stats.byte_length > 0 && stats.blocks > 0 {
                                    stats.byte_length.min(scaled(
                                        stats.blocks,
                                        stats.length,
                                        stats.byte_length,
                                    ))
                                } else {
                                    0
                                };
                            (local, stats.byte_length, false)
                        }
                        None => (0, 0, true),
                    },
                }
            };
            if length == 0 && !unavailable {
                local_bytes = 0;
                signed_bytes = 0;
            }
            visit(CoreRecord {
                kind,
                key,
                disc,
                alias,
                length,
                local_bytes,
                signed_bytes,
                unavailable,
                writable,
                scopes: &scopes,
            });
        }
    }
    all_discs.len() as u64
}

fn inspect_core_buckets(
    ctx: &BreakdownContext<'_>,
    buckets: &mut Buckets,
    label_state: &mut LabelState,
) -> (u64, u64) {
    let mut unavailable_count = 0u64;
    let total_cores = scan_cores(ctx, |rec| {
        let bucket = buckets.get_mut(rec.kind);
        bucket.count += 1;
        if rec.unavailable {
            bucket.unavailable_count += 1;
            unavailable_count += 1;
        }
        if rec.local_bytes > 0 {
            bucket.non_empty_count += 1;
        }
        bucket.local_bytes = bucket.local_bytes.saturating_add(rec.local_bytes);
        bucket.signed_bytes = bucket.signed_bytes.saturating_add(rec.signed_bytes);
        let display_key = rec
            .key
            .map_or_else(|| hex_encode(rec.disc), |k| hex_encode(&k));
        bucket.push_top(TopCore {
            key: prefix12(&display_key),
            alias: sanitize_core_alias(rec.alias, label_state),
            length: rec.length,
            local_bytes: rec.local_bytes,
            signed_bytes: rec.signed_bytes,
            unavailable: rec.unavailable,
            writable: rec.writable,
            scopes: sanitize_scope_types(rec.scopes),
        });
    });
    (total_cores, unavailable_count)
}

/// Runs the full read-only storage breakdown (`storageBreakdown()`).
pub fn inspect_storage_breakdown(
    ctx: &BreakdownContext<'_>,
    opts: &StorageBreakdownOptions,
) -> Value {
    let db: DbDirScan = scan_db_dir(ctx.storage_dir);
    let mut label_state = LabelState::default();
    let mut buckets = Buckets::new();

    let (total_cores, unavailable_count) = if !ctx.closing && !ctx.store.is_closed() {
        inspect_core_buckets(ctx, &mut buckets, &mut label_state)
    } else {
        (0, 0)
    };

    let accounted_logical_bytes = buckets
        .owned
        .local_bytes
        .saturating_add(buckets.pinned.local_bytes)
        .saturating_add(buckets.kept.local_bytes)
        .saturating_add(buckets.cached_catalog.local_bytes)
        .saturating_add(buckets.cached_lru_unindexed.local_bytes);
    let corestore_disk_bytes = if db.available { db.total_bytes } else { 0 };
    let blob_file_bytes = if db.available { db.blob_file_bytes } else { 0 };

    let storage_subdirs_scan = list_direct_subdirs(ctx.storage_dir, None);
    let trackers_dirs_scan = match opts.trackers_dir.as_deref().filter(|s| !s.is_empty()) {
        Some(dir) => list_direct_subdirs(Path::new(dir), Some(ctx.storage_dir)),
        None => super::safe_dir_scan::DirectSubdirsScan {
            available: true,
            entries: Vec::new(),
        },
    };
    let cast_dir: Option<SafeDirStats> = opts
        .cast_dir
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|dir| safe_dir_stats(Path::new(dir), 8));

    let active_storage_folder =
        sanitize_active_folder(ctx.storage_dir.file_name().and_then(|s| s.to_str()));

    let storage_subdirs: Vec<Value> = storage_subdirs_scan
        .entries
        .into_iter()
        .map(|entry| {
            json!({
                "name": sanitize_storage_entry_name(&entry.name, &mut label_state),
                "active": entry.active,
                "bytes": entry.bytes,
                "files": entry.files,
            })
        })
        .collect();
    let trackers_dirs: Vec<Value> = trackers_dirs_scan
        .entries
        .into_iter()
        .map(|entry| {
            json!({
                "name": sanitize_tracker_dir_name(&entry.name, &mut label_state),
                "active": entry.active,
                "bytes": entry.bytes,
                "files": entry.files,
            })
        })
        .collect();

    json!({
        "activeStorageFolder": active_storage_folder,
        "db": db,
        "rocksdb": Value::Null,
        "summary": {
            "corestoreDiskBytes": corestore_disk_bytes,
            "blobFileBytes": blob_file_bytes,
            "rocksdbLiveBytes": Value::Null,
            "rocksdbDeadEstimateBytes": Value::Null,
            "accountedLogicalBytes": accounted_logical_bytes,
            "ownedBytes": buckets.owned.local_bytes,
            "pinnedBytes": buckets.pinned.local_bytes,
            "keptBytes": buckets.kept.local_bytes,
            "cachedCatalogBytes": buckets.cached_catalog.local_bytes,
            "cachedLruUnindexedBytes": buckets.cached_lru_unindexed.local_bytes,
            "channelOrSystemBytes": buckets.channel_or_system.local_bytes,
            "unclassifiedBytes": buckets.unclassified.local_bytes,
        },
        "cores": {
            "total": total_cores,
            "unavailableCount": unavailable_count,
            "owned": buckets.owned.to_json(),
            "pinned": buckets.pinned.to_json(),
            "kept": buckets.kept.to_json(),
            "cachedCatalog": buckets.cached_catalog.to_json(),
            "cachedLruUnindexed": buckets.cached_lru_unindexed.to_json(),
            "channelOrSystem": buckets.channel_or_system.to_json(),
            "unclassified": buckets.unclassified.to_json(),
        },
        "storageSubdirsAvailable": storage_subdirs_scan.available,
        "storageSubdirs": storage_subdirs,
        "trackersDirsAvailable": trackers_dirs_scan.available,
        "trackersDirs": trackers_dirs,
        "castDir": cast_dir,
        "orphanAdoption": ctx.orphan_adoption,
    })
}
