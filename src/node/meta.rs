//! P2P Metadata & Artwork Engine (`src/node/meta.js`).
//!
//! Uses the node's SINGLE `Corestore` (`meta:<key>` + per-writer artwork shards
//! `meta-art:<key>:<writer>:<idx>`), strictly isolated from video channels via
//! [`ScopedReplication`]. Implements 3-layer zero-gatekeeper resolution:
//! 1. Local writable metadata channels always win (even over peer-mesh LRU).
//! 2. User-chosen subscribed `peartube://meta/<key>` channels in priority order (sparse by
//!    default; full download only when `seed_full` is enabled).
//! 3. Permissionless [`MetaPeerMesh`] (`peartube/meta-query/v1`) over connected non-search-only
//!    peers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use autobee::Autobee;
use autobee::updates::Changes;
use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::future::BoxFuture;
use hyperbee::{Bee, RangeOptions, ReadOptions};
use hyperblobs::{BlobId, Blobs as Hyperblobs};
use hypercore::core::Session;
use hypercore::crypto::KeyPair;
use protomux::Mux;

use crate::meta_image::sniff_art_header;
use crate::meta_peer::{LocalArt, MetaPeerHost, MetaPeerMesh, MetaPeerStats};
use crate::meta_segments::{
    CachedSegmentsRecord, SegmentsData, SegmentsDiskCache, SegmentsQuery, segments_cache_limits,
};
use crate::meta_wire::{
    ART_BLOB_BLOCK_SIZE, META_KINDS, MetaCard, MetaDetail, MetaIndexBucket, MetaList, MetaOp,
    MetaSearchSnapshot, MetaShardEntry, art_hash_hex, art_mime_from_code, canonical_meta_id,
    decode_art_ptr, decode_card, decode_detail, decode_index_bucket, decode_list,
    decode_search_snapshot, decode_shard_entry, encode_card, encode_detail, encode_index_bucket,
    encode_list, encode_meta_op, meta_discovery_topic, shard_index_for_hash_hex,
};
use crate::node::key_order::KeyOrder;
use crate::node::meta_helpers::{
    ArtDiskCache, CacheLocalMetaInput, CacheLocalMetaResult, MAX_BUCKET_CAP, MetaApply, MetaBatch,
    MetaBatchHook, MetaCardWithSource, MetaDetailWithSource, MetaGrantResult, MetaListWithCards,
    MetaRevokeResult, MetaSearchHit, MetaSourceInfo, MetaSourceSpec, ResolvedArt, StoredArt,
    as_mime_code, bucket_hit_matches, bucket_hit_rank, bucket_prefixes, build_lists_and_buckets,
    cache_local_meta, gather_sources, is_removable_key, manifest_key_for_key_pair,
    meta_query_words, now_unix_ms, pad5, parse_hex32, parse_meta_spec,
};
use crate::node::meta_tombstones::{MetaCacheLimits, MetaCacheOptions, MetaCaches};
use crate::node::network::{ConnectionHandle, Network};
use crate::node::replication::ScopedReplication;
use crate::protocol::{ROLES, clean_text, format_meta_uri, hex_encode, is_hex64};

const READ_TIMEOUT: Duration = Duration::from_secs(10);
const APPLIED_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a metadata search waits for slower sources once one has answered with hits.
const SEARCH_GRACE: Duration = Duration::from_millis(100);
const BOOTSTRAP_GRACE: Duration = Duration::from_secs(10);

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

fn read_opts() -> ReadOptions {
    ReadOptions {
        timeout: Some(READ_TIMEOUT),
        ..ReadOptions::default()
    }
}

/// Read options for a view lookup. A local-only read uses the blocks that this device holds and
/// never waits on a peer for a missing block.
fn read_opts_for(local_only: bool) -> ReadOptions {
    if local_only {
        ReadOptions {
            wait: false,
            timeout: None,
            ..ReadOptions::default()
        }
    } else {
        read_opts()
    }
}

async fn applied(bee: &Autobee) {
    let _ = tokio::time::timeout(APPLIED_TIMEOUT, bee.update()).await;
}

/// Dependencies supplied by `CoreNode` when constructing `MetaStore`.
pub struct MetaDeps {
    pub store: Corestore,
    pub replication: Arc<ScopedReplication>,
    pub net: Arc<Network>,
    pub storage_dir: PathBuf,
    pub worklet: bool,
    pub private_routing: bool,
    pub p2p_only_metadata: bool,
    pub seed_full_metadata: bool,
    /// Explicit cache sizes from the node options.
    pub cache_options: MetaCacheOptions,
    pub owner_public_key: Arc<dyn Fn() -> String + Send + Sync>,
    /// `ctx.identity.markAccountUsed()`: before a record names the account as its owner.
    pub mark_account_used: Arc<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>,
    pub update: Arc<dyn Fn() + Send + Sync>,
    pub closing: Arc<AtomicBool>,
}

struct OwnShard {
    session: Arc<Session>,
    core_key: String,
    shard_id: u16,
}

struct OpenRemoteShard {
    session: Arc<Session>,
    refs: usize,
}

struct LandedCore {
    hex: String,
    session: Arc<Session>,
}

struct SnapCache {
    core_key: String,
    bee: Bee,
    session: Arc<Session>,
}

struct MetaSource {
    key: String,
    alias: Mutex<String>,
    seed_full: AtomicBool,
    closed: AtomicBool,
    ns: Corestore,
    bee: Arc<Autobee>,
    own_shards: Mutex<HashMap<u8, OwnShard>>,
    shard_gate: tokio::sync::Mutex<()>,
    landed_cores: Mutex<HashMap<&'static str, LandedCore>>,
    seed_cores: Mutex<HashMap<String, Arc<Session>>>,
    snap_cache: Mutex<Option<SnapCache>>,
    snap_gate: tokio::sync::Mutex<()>,
    extra_lists: Mutex<HashMap<String, MetaList>>,
    sync_start: Mutex<Option<Instant>>,
}

impl MetaSource {
    fn info(&self, global_seed_full: bool) -> MetaSourceInfo {
        let alias = lock(&self.alias).clone();
        MetaSourceInfo {
            uri: format_meta_uri(&self.key, &alias),
            key: self.key.clone(),
            alias,
            writable: self.bee.writable(),
            writer_key: hex_encode(self.bee.local.key()),
            seed_full: self.seed_full.load(Ordering::Acquire) || global_seed_full,
            active: !self.closed.load(Ordering::Acquire),
        }
    }

    fn is_seed_full(&self, global_seed_full: bool) -> bool {
        self.seed_full.load(Ordering::Acquire) || global_seed_full
    }
}

struct ShardPool {
    /// Insertion / touch order for LRU eviction.
    order: VecDeque<String>,
    entries: HashMap<String, OpenRemoteShard>,
}

impl ShardPool {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            entries: HashMap::new(),
        }
    }

    fn touch(&mut self, ck: &str) {
        if let Some(pos) = self.order.iter().position(|k| k == ck) {
            let _ = self.order.remove(pos);
        }
        self.order.push_back(ck.to_owned());
    }

    fn evict_idle(&mut self, max_open: usize) -> Vec<Arc<Session>> {
        let mut closed = Vec::new();
        let mut idx = 0;
        while self.entries.len() > max_open && idx < self.order.len() {
            let ck = self.order[idx].clone();
            if self.entries.get(&ck).is_some_and(|e| e.refs == 0) {
                self.order.remove(idx);
                if let Some(rec) = self.entries.remove(&ck) {
                    closed.push(rec.session);
                }
            } else {
                idx += 1;
            }
        }
        closed
    }

    fn drain_for_source(&mut self, meta_key: &str) -> Vec<Arc<Session>> {
        let prefix = format!("{meta_key}:");
        let mut closed = Vec::new();
        self.order.retain(|k| !k.starts_with(&prefix));
        self.entries.retain(|k, rec| {
            if k.starts_with(&prefix) {
                closed.push(Arc::clone(&rec.session));
                false
            } else {
                true
            }
        });
        closed
    }
}

struct PeerHostBridge {
    meta: Weak<MetaStore>,
    net: Arc<Network>,
    replication: Arc<ScopedReplication>,
    art_cache: Arc<ArtDiskCache>,
    segments_cache: Arc<SegmentsDiskCache>,
}

impl MetaPeerHost for PeerHostBridge {
    fn peer_connections(&self) -> Vec<ConnectionHandle> {
        self.net.connections()
    }

    fn allow_conn(&self, mux: &Mux) -> bool {
        !self.replication.is_search_only_conn(mux)
    }

    fn local_get_card(&self, id: String) -> BoxFuture<'static, Option<MetaCard>> {
        let meta = self.meta.clone();
        Box::pin(async move {
            let store = meta.upgrade()?;
            store.local_get_card(&id, false).await.map(|r| r.card)
        })
    }

    fn local_get_detail(&self, id: String) -> BoxFuture<'static, Option<MetaDetail>> {
        let meta = self.meta.clone();
        Box::pin(async move {
            let store = meta.upgrade()?;
            store.local_get_detail(&id, false).await.map(|r| r.detail)
        })
    }

    fn local_get_art(&self, hash: String) -> BoxFuture<'static, Option<LocalArt>> {
        let meta = self.meta.clone();
        Box::pin(async move {
            let store = meta.upgrade()?;
            let art = store.local_get_art(&hash, false).await.ok()??;
            Some(LocalArt {
                bytes: art.bytes,
                mime: art.mime,
                width: art.width,
                height: art.height,
            })
        })
    }

    fn cache_art(&self, hash: &str, bytes: &[u8], mime_code: u8, width: u16, height: u16) {
        self.art_cache.put(hash, bytes, mime_code, width, height);
    }

    fn local_get_segments(&self, key: String) -> BoxFuture<'static, Option<Vec<u8>>> {
        let cache = Arc::clone(&self.segments_cache);
        Box::pin(async move { cache.get_positive_wire(&key) })
    }

    fn cache_segments(&self, key: &str, payload: &[u8]) {
        let _ = self.segments_cache.put_encoded(key, payload);
    }
}

/// Manages Metadata Autobees, artwork Hyperblob shards, disk LRU cache, and the peer query mesh.
pub struct MetaStore {
    weak: Weak<Self>,
    deps: MetaDeps,
    max_open_shards: usize,
    caches: MetaCaches,
    segments_cache: Arc<SegmentsDiskCache>,
    p2p_only: AtomicBool,
    global_seed_full: AtomicBool,
    closed: AtomicBool,
    /// Ordered list of active metadata source keys (preserves subscription priority order).
    source_order: Mutex<Vec<String>>,
    sources: Mutex<HashMap<String, Arc<MetaSource>>>,
    /// Adds and removals of each channel, one after another in request order.
    order: KeyOrder,
    shard_pool: Mutex<ShardPool>,
    peer_mesh: OnceLock<Arc<MetaPeerMesh>>,
    conn_unsub: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl MetaStore {
    /// Creates and initializes a `MetaStore`, subscribing to any `initial_sources`.
    pub async fn open(
        deps: MetaDeps,
        initial_sources: &[MetaSourceSpec],
    ) -> Result<Arc<Self>, String> {
        let max_open_shards = if deps.worklet { 4 } else { 16 };
        let p2p_only = deps.p2p_only_metadata;
        let seed_full = deps.seed_full_metadata;
        let caches = MetaCaches::open(
            &deps.storage_dir,
            deps.worklet,
            deps.cache_options,
            seed_full,
        );
        let (seg_max_entries, seg_max_bytes) = segments_cache_limits(deps.worklet, seed_full);
        let segments_cache = SegmentsDiskCache::open(
            deps.storage_dir.join("meta-segments-cache"),
            seg_max_entries,
            seg_max_bytes,
        );

        let meta = Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            deps,
            max_open_shards,
            caches,
            segments_cache,
            p2p_only: AtomicBool::new(p2p_only),
            global_seed_full: AtomicBool::new(seed_full),
            closed: AtomicBool::new(false),
            source_order: Mutex::new(Vec::new()),
            sources: Mutex::new(HashMap::new()),
            order: KeyOrder::default(),
            shard_pool: Mutex::new(ShardPool::new()),
            peer_mesh: OnceLock::new(),
            conn_unsub: Mutex::new(None),
        });

        let bridge = Arc::new(PeerHostBridge {
            meta: meta.weak.clone(),
            net: Arc::clone(&meta.deps.net),
            replication: Arc::clone(&meta.deps.replication),
            art_cache: Arc::clone(&meta.caches.art),
            segments_cache: Arc::clone(&meta.segments_cache),
        });
        let mesh = MetaPeerMesh::new(bridge);
        let _ = meta.peer_mesh.set(Arc::clone(&mesh));

        let weak_conn = meta.weak.clone();
        let unsub = meta.deps.net.on_connection(Arc::new(move |conn| {
            let Some(store) = weak_conn.upgrade() else {
                return;
            };
            if store.closed.load(Ordering::Acquire) || store.deps.closing.load(Ordering::Acquire) {
                return;
            }
            if let Some(mesh) = store.peer_mesh.get() {
                mesh.attach_conn(&conn);
            }
            if store.deps.private_routing {
                let srcs = store.all_sources();
                for src in srcs {
                    tokio::spawn(async move {
                        let _ = src.bee.update().await;
                    });
                }
            }
        }));
        *lock(&meta.conn_unsub) = Some(unsub);

        for spec in initial_sources {
            let _ = meta
                .add_source_with_options(&spec.key, Some(&spec.alias), spec.seed_full)
                .await;
        }
        Ok(meta)
    }

    pub fn art_cache(&self) -> &Arc<ArtDiskCache> {
        &self.caches.art
    }

    /// The limits the metadata disk caches run with.
    pub fn cache_limits(&self) -> MetaCacheLimits {
        self.caches.limits()
    }

    /// Clears all metadata disk caches (artwork, cards, details, segments, and any legacy
    /// `art-cache` folder) and returns total bytes reclaimed on disk.
    pub fn clear_caches(&self) -> u64 {
        let mut freed = self
            .caches
            .clear_caches()
            .saturating_add(self.segments_cache.clear());
        freed = freed.saturating_add(super::safe_dir_scan::purge_dir_contents_safe(
            &self.deps.storage_dir.join("art-cache"),
            8,
        ));
        freed
    }

    pub fn segments_cache(&self) -> &Arc<SegmentsDiskCache> {
        &self.segments_cache
    }

    pub fn peer_mesh(&self) -> Option<&Arc<MetaPeerMesh>> {
        self.peer_mesh.get()
    }

    pub fn p2p_only(&self) -> bool {
        self.p2p_only.load(Ordering::Acquire)
    }

    pub fn set_p2p_only(&self, on: bool) -> bool {
        self.p2p_only.store(on, Ordering::Release);
        on
    }

    pub fn seed_full(&self) -> bool {
        self.global_seed_full.load(Ordering::Acquire)
    }

    pub fn set_seed_full(&self, on: bool) -> bool {
        self.global_seed_full.store(on, Ordering::Release);
        self.caches.apply_limits(on);
        let (seg_max_entries, seg_max_bytes) = segments_cache_limits(self.deps.worklet, on);
        self.segments_cache
            .set_limits(seg_max_entries, seg_max_bytes);
        for src in self.all_sources() {
            if src.is_seed_full(on) {
                let Some(meta) = self.weak.upgrade() else {
                    break;
                };
                tokio::spawn(async move {
                    meta.seed_meta_source(&src).await;
                });
            } else {
                let drained: Vec<Arc<Session>> =
                    lock(&src.seed_cores).drain().map(|(_, s)| s).collect();
                for session in drained {
                    session.close();
                }
            }
        }
        on
    }

    pub fn peer_stats(&self) -> MetaPeerStats {
        self.peer_mesh
            .get()
            .map_or_else(MetaPeerStats::default, |m| m.stats())
    }

    pub fn list_sources(&self) -> Vec<MetaSourceInfo> {
        let global = self.seed_full();
        self.all_sources().iter().map(|s| s.info(global)).collect()
    }

    fn all_sources(&self) -> Vec<Arc<MetaSource>> {
        let order = lock(&self.source_order).clone();
        let map = lock(&self.sources);
        order
            .into_iter()
            .filter_map(|k| map.get(&k).cloned())
            .collect()
    }

    /// Writable local channels first (Layer 1), then read-only subscribed channels (Layer 2) in order.
    fn ordered_sources(&self) -> Vec<Arc<MetaSource>> {
        let mut all = self.all_sources();
        all.sort_by_key(|s| !s.bee.writable());
        all
    }

    fn require_source(&self, channel_key: &str) -> Result<Arc<MetaSource>, String> {
        let k = channel_key.trim().to_ascii_lowercase();
        lock(&self.sources)
            .get(&k)
            .cloned()
            .ok_or_else(|| format!("Unknown metadata channel: {channel_key}"))
    }

    async fn open_meta_source(
        &self,
        key_hex: String,
        key_pair: Option<KeyPair>,
        alias: String,
        seed_full: bool,
    ) -> Result<Arc<MetaSource>, String> {
        let init_scope = format!("meta:{key_hex}");
        let ns = self.deps.store.namespace(&init_scope);
        let wakeup = self.deps.replication.wakeup_for(&init_scope);
        let target_key = match &key_pair {
            Some(_) => None,
            None => Some(
                parse_hex32(&key_hex)
                    .ok_or_else(|| format!("Invalid metadata channel key: {key_hex}"))?,
            ),
        };

        let weak_meta = self.weak.clone();
        let key_for_hook = key_hex.clone();
        let on_update = Arc::new(move |changes: Changes| {
            let Some(meta) = weak_meta.upgrade() else {
                return;
            };
            if let Some(src) = lock(&meta.sources).get(&key_for_hook).cloned() {
                meta.on_source_update(&src, changes);
            }
            (meta.deps.update)();
        });

        let weak_meta = self.weak.clone();
        let on_batch: MetaBatchHook = Arc::new(move |batch: MetaBatch| {
            if let Some(meta) = weak_meta.upgrade() {
                meta.on_source_batch(&batch);
            }
        });
        let handlers = Arc::new(
            MetaApply::new(key_hex.clone(), key_pair, Some(on_update)).with_batch_hook(on_batch),
        );
        let bee = Autobee::open_with_wakeup(&ns, target_key, handlers, wakeup)
            .await
            .map_err(|e| format!("Failed to open metadata Autobee: {e}"))?;

        let actual_key = hex_encode(&bee.key);
        let scope_id = format!("meta:{actual_key}");
        if scope_id != init_scope {
            self.deps.replication.rename_scope(&init_scope, &scope_id);
        }
        let disc = hypercore::crypto::discovery_key(&bee.key);
        let topic = meta_discovery_topic(&bee.key);
        self.deps.replication.register_topic(disc, &scope_id);
        self.deps.replication.register_topic(topic, &scope_id);
        self.deps
            .replication
            .register_bee(&scope_id, Arc::clone(&bee))
            .await;

        let src = Arc::new(MetaSource {
            key: actual_key.clone(),
            alias: Mutex::new(clean_text(Some(&alias), "")),
            seed_full: AtomicBool::new(seed_full),
            closed: AtomicBool::new(false),
            ns: ns.clone(),
            bee: Arc::clone(&bee),
            own_shards: Mutex::new(HashMap::new()),
            shard_gate: tokio::sync::Mutex::new(()),
            landed_cores: Mutex::new(HashMap::new()),
            seed_cores: Mutex::new(HashMap::new()),
            snap_cache: Mutex::new(None),
            snap_gate: tokio::sync::Mutex::new(()),
            extra_lists: Mutex::new(HashMap::new()),
            sync_start: Mutex::new(None),
        });

        self.register_known_meta_cores(&src).await;
        self.deps
            .net
            .join_overlay_topic_with_topic(&scope_id, bee.key, topic);

        if !self.deps.private_routing {
            let done = ns.finding_peers();
            let net = Arc::clone(&self.deps.net);
            tokio::spawn(async move {
                net.flush(Duration::from_secs(3)).await;
                done.release();
            });
        }

        {
            let mut map = lock(&self.sources);
            map.insert(actual_key.clone(), Arc::clone(&src));
        }
        {
            let mut order = lock(&self.source_order);
            if !order.contains(&actual_key) {
                order.push(actual_key);
            }
        }

        if src.is_seed_full(self.seed_full())
            && let Some(meta) = self.weak.upgrade()
        {
            let s = Arc::clone(&src);
            tokio::spawn(async move {
                meta.seed_meta_source(&s).await;
            });
        }
        Ok(src)
    }

    fn on_source_update(&self, src: &Arc<MetaSource>, changes: Changes) {
        if src.closed.load(Ordering::Acquire) || self.deps.closing.load(Ordering::Acquire) {
            return;
        }
        let scope_id = format!("meta:{}", src.key);
        let want_full = src.is_seed_full(self.seed_full());
        for name in ["system", "view"] {
            let Some(change) = changes.get(name) else {
                continue;
            };
            if change.incremental {
                continue;
            }
            let Some(to_key) = change.to.and_then(|to| to.key) else {
                continue;
            };
            self.deps.replication.register_key(to_key, &scope_id);
            if !want_full {
                continue;
            }
            let to_hex = hex_encode(&to_key);
            if lock(&src.landed_cores)
                .get(name)
                .is_some_and(|prev| prev.hex == to_hex)
            {
                continue;
            }
            let ns = src.ns.clone();
            let src_clone = Arc::clone(src);
            let rep = Arc::clone(&self.deps.replication);
            let scope = scope_id.clone();
            tokio::spawn(async move {
                let Ok(session) = ns.get(StoreGetOptions::key(to_key)).await else {
                    return;
                };
                let session = Arc::new(session);
                rep.register_core(session.core(), &scope);
                let prev = lock(&src_clone.landed_cores).insert(
                    name,
                    LandedCore {
                        hex: to_hex,
                        session: Arc::clone(&session),
                    },
                );
                if let Some(old) = prev {
                    old.session.close();
                }
                if !src_clone.closed.load(Ordering::Acquire) {
                    let _ = session.download(0, None, false).await;
                }
            });
        }
        let rep = Arc::clone(&self.deps.replication);
        let bee = Arc::clone(&src.bee);
        tokio::spawn(async move {
            rep.sync_bee_cores(&scope_id, &bee).await;
        });
        if want_full && let Some(meta) = self.weak.upgrade() {
            let s = Arc::clone(src);
            tokio::spawn(async move {
                meta.seed_meta_source(&s).await;
            });
        }
    }

    async fn register_known_meta_cores(&self, src: &MetaSource) {
        if self.deps.closing.load(Ordering::Acquire)
            || src.closed.load(Ordering::Acquire)
            || src.bee.view.view().head().is_none_or(|h| h.length == 0)
        {
            return;
        }
        let scope_id = format!("meta:{}", src.key);
        let short_opts = ReadOptions {
            timeout: Some(Duration::from_millis(500)),
            ..ReadOptions::default()
        };
        let range = RangeOptions {
            gte: Some(Bytes::from_static(b"shard/")),
            lt: Some(Bytes::from_static(b"shard/\xff")),
            ..RangeOptions::default()
        };
        let mut stream = src
            .bee
            .view
            .view()
            .range_with_options(range, short_opts.clone());
        while let Ok(Some(entry)) = stream.next().await {
            if self.deps.closing.load(Ordering::Acquire) || src.closed.load(Ordering::Acquire) {
                return;
            }
            if let Ok(shard) = decode_shard_entry(&entry.value)
                && let Some(key) = parse_hex32(&shard.core_key)
            {
                self.deps.replication.register_key(key, &scope_id);
            }
        }
        if let Ok(Some(snap_node)) = src
            .bee
            .view
            .view()
            .get_with_options(b"meta/searchSnapshot", short_opts)
            .await
            && let Ok(snap) = decode_search_snapshot(&snap_node.value)
            && let Some(key) = parse_hex32(&snap.core_key)
        {
            self.deps.replication.register_key(key, &scope_id);
        }
    }

    async fn seed_meta_source(&self, src: &MetaSource) {
        if self.deps.closing.load(Ordering::Acquire)
            || src.closed.load(Ordering::Acquire)
            || !src.is_seed_full(self.seed_full())
        {
            return;
        }
        let scope_id = format!("meta:{}", src.key);
        let mut core_keys = Vec::new();
        let range = RangeOptions {
            gte: Some(Bytes::from_static(b"shard/")),
            lt: Some(Bytes::from_static(b"shard/\xff")),
            ..RangeOptions::default()
        };
        let mut stream = src.bee.view.view().range_with_options(range, read_opts());
        while let Ok(Some(entry)) = stream.next().await {
            if self.deps.closing.load(Ordering::Acquire) || src.closed.load(Ordering::Acquire) {
                return;
            }
            if let Ok(shard) = decode_shard_entry(&entry.value) {
                core_keys.push(shard.core_key);
            }
        }
        if let Ok(Some(snap_node)) = src
            .bee
            .view
            .view()
            .get_with_options(b"meta/searchSnapshot", read_opts())
            .await
            && let Ok(snap) = decode_search_snapshot(&snap_node.value)
        {
            core_keys.push(snap.core_key);
        }
        for core_hex in core_keys {
            if self.deps.closing.load(Ordering::Acquire) || src.closed.load(Ordering::Acquire) {
                return;
            }
            let Some(key) = parse_hex32(&core_hex) else {
                continue;
            };
            self.deps.replication.register_key(key, &scope_id);
            if lock(&src.seed_cores).contains_key(&core_hex) {
                continue;
            }
            let Ok(session) = src.ns.get(StoreGetOptions::key(key)).await else {
                continue;
            };
            let session = Arc::new(session);
            self.deps
                .replication
                .register_core(session.core(), &scope_id);
            let dl_session = Arc::clone(&session);
            lock(&src.seed_cores).insert(core_hex, session);
            tokio::spawn(async move {
                let _ = dl_session.download(0, None, false).await;
            });
        }
    }

    async fn append_meta(&self, src: &MetaSource, op: &MetaOp) -> Result<(), String> {
        let _ = src.bee.update().await;
        if !src.bee.writable() {
            return Err("Metadata channel is not writable by this node".to_owned());
        }
        let encoded = encode_meta_op(op)?;
        src.bee
            .append(vec![Bytes::from(encoded)], false)
            .await
            .map_err(|e| format!("Metadata channel append failed: {e}"))?;
        let _ = src.bee.updated().await;
        let scope_id = format!("meta:{}", src.key);
        self.deps
            .replication
            .sync_bee_cores(&scope_id, &src.bee)
            .await;
        (self.deps.update)();
        Ok(())
    }

    /// Creates a new writable metadata channel owned by this node.
    pub async fn create_channel(&self, alias: Option<&str>) -> Result<MetaSourceInfo, String> {
        self.create_channel_with_options(alias, false).await
    }

    /// Creates a new writable metadata channel with optional `seed_full`.
    pub async fn create_channel_with_options(
        &self,
        alias: Option<&str>,
        seed_full: bool,
    ) -> Result<MetaSourceInfo, String> {
        (self.deps.mark_account_used)().await?;
        let seed: [u8; 32] = rand::random();
        let key_pair = KeyPair::from_seed(&seed);
        let key_bytes = manifest_key_for_key_pair(&key_pair, self.deps.store.manifest_version);
        let key_hex = hex_encode(&key_bytes);
        let clean_alias = clean_text(alias, "");
        let src = self
            .open_meta_source(key_hex, Some(key_pair), clean_alias.clone(), seed_full)
            .await?;
        let owner = (self.deps.owner_public_key)();
        self.append_meta(
            &src,
            &MetaOp::Init {
                owner,
                alias: clean_alias,
            },
        )
        .await?;
        Ok(src.info(self.seed_full()))
    }

    /// Subscribes to a metadata channel by `peartube://meta/<64hex>` URI or raw 64-hex key.
    pub async fn add_source(
        &self,
        key_or_uri: &str,
        alias: Option<&str>,
    ) -> Result<MetaSourceInfo, String> {
        self.add_source_with_options(key_or_uri, alias, None).await
    }

    /// Subscribes to a metadata channel with optional `seed_full` override.
    pub async fn add_source_with_options(
        &self,
        key_or_uri: &str,
        alias: Option<&str>,
        seed_full: Option<bool>,
    ) -> Result<MetaSourceInfo, String> {
        let parsed = parse_meta_spec(key_or_uri, alias, seed_full)?;
        // After the removals of this channel sent before it, topic leave and unregistering
        // included, and before those sent after it (see `KeyOrder`).
        let _turn = self.order.turn(&parsed.key).await;
        let existing = lock(&self.sources).get(&parsed.key).cloned();
        if let Some(src) = existing {
            if !parsed.alias.is_empty() {
                *lock(&src.alias) = parsed.alias;
            }
            if let Some(sf) = parsed.seed_full {
                src.seed_full.store(sf, Ordering::Release);
                if src.is_seed_full(self.seed_full())
                    && let Some(meta) = self.weak.upgrade()
                {
                    let s = Arc::clone(&src);
                    tokio::spawn(async move {
                        meta.seed_meta_source(&s).await;
                    });
                }
            }
            return Ok(src.info(self.seed_full()));
        }
        let src = self
            .open_meta_source(
                parsed.key,
                None,
                parsed.alias,
                parsed.seed_full.unwrap_or(false),
            )
            .await?;
        Ok(src.info(self.seed_full()))
    }

    async fn close_source_record(&self, src: &MetaSource) {
        // Let the resubscribe test pause here with the old wakeup still registered.
        #[cfg(test)]
        tokio::task::yield_now().await;
        src.closed.store(true, Ordering::Release);
        let scope_id = format!("meta:{}", src.key);
        let disc = hypercore::crypto::discovery_key(&src.bee.key);
        let topic = meta_discovery_topic(&src.bee.key);
        self.deps.net.leave_overlay_topic(&scope_id);
        self.deps.replication.unregister_topic(disc, &scope_id);
        self.deps.replication.unregister_topic(topic, &scope_id);

        if let Some(snap) = lock(&src.snap_cache).take() {
            snap.session.close();
        }
        for (_, shard) in lock(&src.own_shards).drain() {
            shard.session.close();
        }
        for (_, landed) in lock(&src.landed_cores).drain() {
            landed.session.close();
        }
        for (_, seed) in lock(&src.seed_cores).drain() {
            seed.close();
        }
        for session in lock(&self.shard_pool).drain_for_source(&src.key) {
            session.close();
        }
        let _ = src.bee.close().await;
        self.deps.replication.unregister_scope(&scope_id);
    }

    /// Removes and closes a subscribed metadata channel.
    pub async fn remove_source(&self, key: &str) -> Result<bool, String> {
        let k = key.trim().to_ascii_lowercase();
        // Held to the end of the close: an add of this channel sent meanwhile waits for it, and
        // this waits for an add sent before it, or it found nothing and the add then opened it.
        let turn = self.order.turn(&k).await;
        let removed = lock(&self.sources).remove(&k);
        lock(&self.source_order).retain(|entry| entry != &k);
        let Some(src) = removed else {
            return Ok(false);
        };
        self.caches.removed.clear_source(&k);
        self.close_source_record(&src).await;
        drop(turn);
        (self.deps.update)();
        Ok(true)
    }

    /// Grants a writer (`owner`, `mod`, or `writer`) on a metadata channel owned by this node.
    pub async fn grant_writer(
        &self,
        channel_key: &str,
        writer_hex: &str,
        role: &str,
        alias: &str,
        indexer: bool,
    ) -> Result<MetaGrantResult, String> {
        let src = self.require_source(channel_key)?;
        let w_hex = writer_hex.trim().to_ascii_lowercase();
        if !is_hex64(&w_hex) {
            return Err("Writer key must be 64 hex characters".to_owned());
        }
        if !ROLES.contains(&role) {
            return Err("Role must be owner, mod, or writer".to_owned());
        }
        let promote_indexer = role == "owner" && indexer;
        let clean_alias = clean_text(Some(alias), "");
        self.append_meta(
            &src,
            &MetaOp::Grant {
                writer: w_hex.clone(),
                role: role.to_owned(),
                alias: clean_alias.clone(),
                indexer: promote_indexer,
            },
        )
        .await?;
        Ok(MetaGrantResult {
            granted: true,
            writer: w_hex,
            role: role.to_owned(),
            alias: clean_alias,
            indexer: promote_indexer,
        })
    }

    /// Revokes a previously granted writer on a metadata channel.
    pub async fn revoke_writer(
        &self,
        channel_key: &str,
        writer_hex: &str,
    ) -> Result<MetaRevokeResult, String> {
        let src = self.require_source(channel_key)?;
        let w_hex = writer_hex.trim().to_ascii_lowercase();
        if !is_hex64(&w_hex) {
            return Err("Writer key must be 64 hex characters".to_owned());
        }
        if w_hex == src.key {
            return Err("Cannot revoke the metadata channel founder".to_owned());
        }
        self.append_meta(
            &src,
            &MetaOp::Revoke {
                writer: w_hex.clone(),
            },
        )
        .await?;
        Ok(MetaRevokeResult {
            revoked: true,
            writer: w_hex,
        })
    }

    async fn ensure_own_shard(
        &self,
        src: &MetaSource,
        shard_idx: u8,
    ) -> Result<(Arc<Session>, u16), String> {
        let _gate = src.shard_gate.lock().await;
        if let Some(cached) = lock(&src.own_shards).get(&shard_idx)
            && !cached.session.is_closed()
        {
            return Ok((Arc::clone(&cached.session), cached.shard_id));
        }

        let writer_hex = hex_encode(src.bee.local.key());
        let art_ns = self
            .deps
            .store
            .namespace(format!("meta-art:{}:{writer_hex}:{shard_idx}", src.key));
        let session = Arc::new(
            art_ns
                .get(StoreGetOptions::name(format!("shard-0-{shard_idx}")))
                .await
                .map_err(|e| format!("open artwork shard core: {e}"))?,
        );
        let core_key = hex_encode(session.key());
        let scope_id = format!("meta:{}", src.key);
        self.deps
            .replication
            .register_core(session.core(), &scope_id);

        for _ in 0..5 {
            let (found_id, max_id) = self
                .scan_shard_ids(src, &writer_hex, shard_idx, &core_key)
                .await;
            if let Some(shard_id) = found_id {
                lock(&src.own_shards).insert(
                    shard_idx,
                    OwnShard {
                        session: Arc::clone(&session),
                        core_key,
                        shard_id,
                    },
                );
                return Ok((session, shard_id));
            }
            let shard_id = max_id.saturating_add(1);
            self.append_meta(
                src,
                &MetaOp::PutShard {
                    shard: MetaShardEntry {
                        shard_id,
                        writer: writer_hex.clone(),
                        shard_idx,
                        generation: 0,
                        core_key: core_key.clone(),
                        retired: false,
                    },
                    raw: Vec::new(),
                },
            )
            .await?;
            let sk = format!("shard/{}", pad5(shard_id));
            if let Ok(Some(check)) = src.bee.view.view().get(sk.as_bytes()).await
                && let Ok(dec) = decode_shard_entry(&check.value)
                && dec.core_key == core_key
            {
                lock(&src.own_shards).insert(
                    shard_idx,
                    OwnShard {
                        session: Arc::clone(&session),
                        core_key,
                        shard_id,
                    },
                );
                return Ok((session, shard_id));
            }
        }
        session.close();
        Err("Could not allocate shard ID after concurrent writer retries".to_owned())
    }

    async fn scan_shard_ids(
        &self,
        src: &MetaSource,
        writer_hex: &str,
        shard_idx: u8,
        core_key: &str,
    ) -> (Option<u16>, u16) {
        let mut found_id = None;
        let mut max_id = 0u16;
        let range = RangeOptions {
            gte: Some(Bytes::from_static(b"shard/")),
            lt: Some(Bytes::from_static(b"shard/\xff")),
            ..RangeOptions::default()
        };
        let mut stream = src.bee.view.view().range(range);
        while let Ok(Some(entry)) = stream.next().await {
            if let Ok(dec) = decode_shard_entry(&entry.value) {
                if dec.shard_id > max_id {
                    max_id = dec.shard_id;
                }
                if dec.writer == writer_hex
                    && dec.shard_idx == shard_idx
                    && dec.generation == 0
                    && !dec.retired
                    && dec.core_key == core_key
                {
                    found_id = Some(dec.shard_id);
                }
            }
        }
        (found_id, max_id)
    }

    /// Stores artwork bytes into a per-writer 64 KiB Hyperblob shard, deduplicating across
    /// writers via `art/<blake2b>`.
    pub async fn put_art(
        &self,
        channel_key: &str,
        bytes: &[u8],
        mime: Option<&str>,
        width: u16,
        height: u16,
    ) -> Result<StoredArt, String> {
        let src = self.require_source(channel_key)?;
        let hash = art_hash_hex(bytes)?;
        let sniffed = sniff_art_header(bytes);
        let mime_code = match mime {
            Some(m) => as_mime_code(m)?,
            None => sniffed
                .as_ref()
                .map(|h| h.mime_code)
                .ok_or_else(|| "Unsupported or unrecognized artwork mime".to_owned())?,
        };
        let final_w = if width > 0 {
            width
        } else {
            sniffed.as_ref().map_or(0, |h| h.width)
        };
        let final_h = if height > 0 {
            height
        } else {
            sniffed.as_ref().map_or(0, |h| h.height)
        };

        let _ = src.bee.update().await;
        if !src.bee.writable() {
            return Err("Metadata channel is not writable by this node".to_owned());
        }
        if let Ok(Some(existing)) = src
            .bee
            .view
            .view()
            .get(format!("art/{hash}").as_bytes())
            .await
        {
            return Ok(StoredArt {
                hash,
                ptr: decode_art_ptr(&existing.value)?,
                deduplicated: true,
            });
        }

        let shard_idx = shard_index_for_hash_hex(&hash)?;
        let (session, shard_id) = self.ensure_own_shard(&src, shard_idx).await?;
        let blobs = Hyperblobs::new(session.core().clone(), ART_BLOB_BLOCK_SIZE);
        let blob = blobs
            .put(bytes)
            .await
            .map_err(|e| format!("Failed to write artwork blob: {e}"))?;
        let ptr = crate::meta_wire::ArtBlobPtr {
            shard_id,
            block_offset: blob.block_offset,
            block_length: u32::try_from(blob.block_length)
                .map_err(|_| "Artwork blockLength out of range".to_owned())?,
            byte_offset: u32::try_from(blob.byte_offset)
                .map_err(|_| "Artwork byteOffset out of range".to_owned())?,
            byte_length: u32::try_from(blob.byte_length)
                .map_err(|_| "Artwork byteLength out of range".to_owned())?,
            width: final_w,
            height: final_h,
            mime: mime_code,
        };
        self.append_meta(
            &src,
            &MetaOp::PutArt {
                hash: hash.clone(),
                ptr: ptr.clone(),
                raw: Vec::new(),
            },
        )
        .await?;
        Ok(StoredArt {
            hash,
            ptr,
            deduplicated: false,
        })
    }

    async fn read_remote_shard_blob(
        &self,
        src: &MetaSource,
        core_hex: &str,
        ptr: &crate::meta_wire::ArtBlobPtr,
        local_only: bool,
    ) -> Option<Vec<u8>> {
        // Fast path: check this source's own shards first.
        let own = {
            lock(&src.own_shards)
                .values()
                .find(|s| s.core_key == core_hex && !s.session.is_closed())
                .map(|s| Arc::clone(&s.session))
        };
        let blob_id = BlobId {
            block_offset: ptr.block_offset,
            block_length: u64::from(ptr.block_length),
            byte_offset: u64::from(ptr.byte_offset),
            byte_length: u64::from(ptr.byte_length),
        };
        let get_opts = hypercore::GetOptions {
            wait: !local_only,
            timeout: (!local_only).then_some(READ_TIMEOUT),
            ..Default::default()
        };
        if let Some(session) = own {
            let blobs = Hyperblobs::new(session.core().clone(), ART_BLOB_BLOCK_SIZE);
            return blobs
                .get(&blob_id, get_opts)
                .await
                .ok()?
                .map(|b| b.to_vec());
        }

        let ck = format!("{}:{core_hex}", src.key);
        let session = self.acquire_remote_shard(src, &ck, core_hex).await?;
        let blobs = Hyperblobs::new(session.core().clone(), ART_BLOB_BLOCK_SIZE);
        let data = blobs.get(&blob_id, get_opts).await.ok().flatten();
        self.release_remote_shard(&ck);
        data.map(|b| b.to_vec())
    }

    async fn acquire_remote_shard(
        &self,
        src: &MetaSource,
        ck: &str,
        core_hex: &str,
    ) -> Option<Arc<Session>> {
        {
            let mut pool = lock(&self.shard_pool);
            if let Some(rec) = pool.entries.get_mut(ck)
                && !rec.session.is_closed()
            {
                rec.refs += 1;
                let s = Arc::clone(&rec.session);
                pool.touch(ck);
                return Some(s);
            }
        }
        let key = parse_hex32(core_hex)?;
        let scope_id = format!("meta:{}", src.key);
        self.deps.replication.register_key(key, &scope_id);
        let session = Arc::new(src.ns.get(StoreGetOptions::key(key)).await.ok()?);
        if src.closed.load(Ordering::Acquire) || self.deps.closing.load(Ordering::Acquire) {
            session.close();
            return None;
        }
        self.deps
            .replication
            .register_core(session.core(), &scope_id);

        let evicted = {
            let mut pool = lock(&self.shard_pool);
            pool.entries.insert(
                ck.to_owned(),
                OpenRemoteShard {
                    session: Arc::clone(&session),
                    refs: 1,
                },
            );
            pool.touch(ck);
            pool.evict_idle(self.max_open_shards)
        };
        for old in evicted {
            old.close();
        }
        Some(session)
    }

    fn release_remote_shard(&self, ck: &str) {
        let evicted = {
            let mut pool = lock(&self.shard_pool);
            if let Some(rec) = pool.entries.get_mut(ck) {
                rec.refs = rec.refs.saturating_sub(1);
            }
            // Close idle remote shard sessions promptly (worklets cap at 0 idle once extracted
            // into ArtDiskCache, relays keep up to max_open_shards).
            let cap = if self.deps.worklet {
                0
            } else {
                self.max_open_shards
            };
            pool.evict_idle(cap)
        };
        for old in evicted {
            old.close();
        }
    }

    async fn local_get_art(
        &self,
        hash_hex: &str,
        local_only: bool,
    ) -> Result<Option<ResolvedArt>, String> {
        let hash = hash_hex.trim().to_ascii_lowercase();
        if !is_hex64(&hash) {
            return Err("Artwork hash must be 64 hex characters".to_owned());
        }
        if let Some(hit) = self.caches.art.get(&hash) {
            return Ok(Some(hit));
        }
        let mut mismatch_err: Option<String> = None;
        for src in self.ordered_sources() {
            if !local_only {
                applied(&src.bee).await;
            }
            let Ok(Some(art_node)) = src
                .bee
                .view
                .view()
                .get_with_options(format!("art/{hash}").as_bytes(), read_opts_for(local_only))
                .await
            else {
                continue;
            };
            let Ok(ptr) = decode_art_ptr(&art_node.value) else {
                continue;
            };
            let Ok(Some(shard_node)) = src
                .bee
                .view
                .view()
                .get_with_options(
                    format!("shard/{}", pad5(ptr.shard_id)).as_bytes(),
                    read_opts_for(local_only),
                )
                .await
            else {
                continue;
            };
            let Ok(shard_entry) = decode_shard_entry(&shard_node.value) else {
                continue;
            };
            let Some(bytes) = self
                .read_remote_shard_blob(&src, &shard_entry.core_key, &ptr, local_only)
                .await
            else {
                continue;
            };
            if bytes.is_empty() {
                continue;
            }
            if art_hash_hex(&bytes).ok().as_deref() != Some(hash.as_str()) {
                mismatch_err = Some(format!("Artwork hash verification failed for {hash}"));
                continue;
            }
            let Some(mime) = art_mime_from_code(ptr.mime) else {
                continue;
            };
            self.caches
                .art
                .put(&hash, &bytes, ptr.mime, ptr.width, ptr.height);
            return Ok(Some(ResolvedArt {
                bytes,
                mime: mime.to_owned(),
                width: ptr.width,
                height: ptr.height,
                hash,
                cached: false,
                source: src.key.clone(),
            }));
        }
        if let Some(err) = mismatch_err {
            return Err(err);
        }
        Ok(None)
    }

    /// Persists locally fetched downscaled artwork & metadata into disk-backed LRU caches
    /// so both local HTTP and connected P2P peers (`peartube/meta-query/v1`) can serve them.
    pub fn cache_local(
        &self,
        input: CacheLocalMetaInput,
    ) -> Result<CacheLocalMetaResult, (u16, String)> {
        let res = cache_local_meta(
            &self.caches.art,
            &self.caches.cards,
            &self.caches.details,
            input,
        )?;
        if let Some(mesh) = self.peer_mesh.get() {
            mesh.invalidate_record(&res.id);
        }
        Ok(res)
    }

    /// The record under `key` in the first subscribed source that holds it, with that source's
    /// key. Writable sources are asked first.
    async fn source_get_record<T>(
        &self,
        key: &str,
        local_only: bool,
        decode: impl Fn(&[u8]) -> Result<T, String>,
    ) -> Option<(T, String)> {
        for src in self.ordered_sources() {
            if !local_only {
                applied(&src.bee).await;
            }
            if let Ok(Some(node)) = src
                .bee
                .view
                .view()
                .get_with_options(key.as_bytes(), read_opts_for(local_only))
                .await
                && let Ok(record) = decode(&node.value)
            {
                return Some((record, src.key.clone()));
            }
        }
        None
    }

    async fn local_get_card(&self, id: &str, local_only: bool) -> Option<MetaCardWithSource> {
        let cid = canonical_meta_id(id)?;
        if let Some((card, source)) = self
            .source_get_record(&format!("card/{cid}"), local_only, decode_card)
            .await
        {
            return Some(MetaCardWithSource { card, source });
        }
        let card = self.caches.cards.get(&cid)?;
        Some(MetaCardWithSource {
            card,
            source: "local-cache".to_owned(),
        })
    }

    async fn local_get_detail(&self, id: &str, local_only: bool) -> Option<MetaDetailWithSource> {
        let cid = canonical_meta_id(id)?;
        if let Some((detail, source)) = self
            .source_get_record(&format!("detail/{cid}"), local_only, decode_detail)
            .await
        {
            return Some(MetaDetailWithSource { detail, source });
        }
        let detail = self.caches.details.get(&cid)?;
        Some(MetaDetailWithSource {
            detail,
            source: "local-cache".to_owned(),
        })
    }

    fn is_bootstrapping_source(&self) -> bool {
        let now = Instant::now();
        let has_peers = !self.deps.net.connections().is_empty();
        for src in self.all_sources() {
            if src.bee.writable() || src.bee.view.view().head().is_some_and(|h| h.length > 0) {
                continue;
            }
            if !has_peers {
                return true;
            }
            let mut started = lock(&src.sync_start);
            let start = *started.get_or_insert(now);
            if now.duration_since(start) < BOOTSTRAP_GRACE {
                return true;
            }
        }
        false
    }

    /// Whether a subscribed source removed the record under `key`.
    fn is_removed(&self, key: &str) -> bool {
        self.caches
            .removed
            .has(key, |source| lock(&self.sources).contains_key(source))
    }

    /// Records the removals of one applied batch, so that a removed record is not answered again
    /// from the peer mesh.
    fn on_source_batch(&self, batch: &MetaBatch) {
        self.caches
            .removed
            .apply_batch(&batch.source_key, &batch.puts, &batch.removes);
        let Some(mesh) = self.peer_mesh.get() else {
            return;
        };
        for key in &batch.removes {
            if let Some((prefix, id)) = key.split_once('/')
                && !prefix.is_empty()
            {
                mesh.invalidate_record(id);
            }
        }
    }

    /// Card resolution: subscribed sources, then the disk cache, then the peer mesh. A card that
    /// a subscribed source removed is not answered from the peer mesh.
    pub async fn get_card(&self, id: &str) -> Option<MetaCardWithSource> {
        if let Some(local) = self.local_get_card(id, false).await {
            return Some(local);
        }
        let cid = canonical_meta_id(id)?;
        if self.is_removed(&format!("card/{cid}")) {
            return None;
        }
        let mesh = self.peer_mesh.get()?;
        let hit = match mesh.get_cached_card(&cid) {
            Some(hit) => hit,
            None if self.is_bootstrapping_source() => return None,
            None => mesh.query_card(&cid).await?,
        };
        Some(MetaCardWithSource {
            card: hit.card,
            source: hit.source,
        })
    }

    /// Detail resolution: subscribed sources, then the disk cache, then the peer mesh. A detail
    /// that a subscribed source removed is not answered from the peer mesh.
    pub async fn get_detail(&self, id: &str) -> Option<MetaDetailWithSource> {
        if let Some(local) = self.local_get_detail(id, false).await {
            return Some(local);
        }
        let cid = canonical_meta_id(id)?;
        if self.is_removed(&format!("detail/{cid}")) {
            return None;
        }
        let mesh = self.peer_mesh.get()?;
        let hit = match mesh.get_cached_detail(&cid) {
            Some(hit) => hit,
            None if self.is_bootstrapping_source() => return None,
            None => mesh.query_detail(&cid).await?,
        };
        Some(MetaDetailWithSource {
            detail: hit.detail,
            source: hit.source,
        })
    }

    /// The card that this device already holds. It never waits on a peer.
    pub async fn get_local_card(&self, id: &str) -> Option<MetaCardWithSource> {
        self.local_get_card(id, true).await
    }

    /// The detail that this device already holds. It never waits on a peer.
    pub async fn get_local_detail(&self, id: &str) -> Option<MetaDetailWithSource> {
        self.local_get_detail(id, true).await
    }

    /// The artwork that this device already holds. It never waits on a peer.
    pub async fn get_local_art(&self, hash: &str) -> Result<Option<ResolvedArt>, String> {
        self.local_get_art(hash, true).await
    }

    /// 3-layer artwork resolution: disk LRU -> subscribed channels -> peer mesh (BLAKE2b verified).
    pub async fn get_art(&self, hash: &str) -> Option<ResolvedArt> {
        match self.local_get_art(hash, false).await {
            Ok(Some(art)) => return Some(art),
            Ok(None) => {}
            Err(_) => return None,
        }
        if self.is_bootstrapping_source() {
            return None;
        }
        let mesh = self.peer_mesh.get()?;
        let hit = mesh.query_art(hash).await?;
        Some(ResolvedArt {
            bytes: hit.bytes,
            mime: hit.mime,
            width: hit.width,
            height: hit.height,
            hash: hit.hash,
            cached: hit.cached,
            source: hit.source,
        })
    }

    /// Persists normalized IntroDB segments (positive 7d TTL or local-only negative 6h TTL)
    /// into the local disk LRU cache (`<= 4096` bytes) and invalidates any stale peer-mesh entry.
    pub fn put_segments(
        &self,
        query: &SegmentsQuery,
        data: &SegmentsData,
    ) -> Result<CachedSegmentsRecord, String> {
        let stored = self.segments_cache.put(query, data)?;
        if let Some(mesh) = self.peer_mesh.get() {
            mesh.invalidate_segments(&stored.id);
        }
        Ok(stored)
    }

    /// Reads IntroDB segments from the local disk cache without querying peers
    /// (returns positive or non-expired local negative records).
    pub fn local_get_segments(&self, query: &SegmentsQuery) -> Option<CachedSegmentsRecord> {
        self.segments_cache.get(query)
    }

    /// Queries the peer mesh (`KIND_SEGMENTS`) without reading the local disk cache.
    pub async fn query_peer_segments(&self, query: &SegmentsQuery) -> Option<CachedSegmentsRecord> {
        let mesh = self.peer_mesh.get()?;
        let key = query.cache_key();
        if let Some(cached) = mesh.get_cached_segments(&key) {
            return Some(cached.record);
        }
        mesh.query_segments(query).await.map(|hit| hit.record)
    }

    /// 2-layer P2P segments resolution: local disk cache -> peer mesh (`KIND_SEGMENTS`).
    pub async fn get_segments(&self, query: &SegmentsQuery) -> Option<CachedSegmentsRecord> {
        if let Some(local) = self.local_get_segments(query) {
            return Some(local);
        }
        self.query_peer_segments(query).await
    }

    /// Writes a `MetaCard` to a writable metadata channel.
    pub async fn put_card(
        &self,
        channel_key: &str,
        mut card: MetaCard,
    ) -> Result<MetaCard, String> {
        let src = self.require_source(channel_key)?;
        if card.updated_at == 0 {
            card.updated_at = now_unix_ms();
        }
        let encoded = encode_card(&card)?;
        self.append_meta(
            &src,
            &MetaOp::PutCard {
                card,
                raw: Vec::new(),
            },
        )
        .await?;
        decode_card(&encoded)
    }

    /// Writes a `MetaDetail` to a writable metadata channel.
    pub async fn put_detail(
        &self,
        channel_key: &str,
        mut detail: MetaDetail,
    ) -> Result<MetaDetail, String> {
        let src = self.require_source(channel_key)?;
        if detail.updated_at == 0 {
            detail.updated_at = now_unix_ms();
        }
        let encoded = encode_detail(&detail)?;
        self.append_meta(
            &src,
            &MetaOp::PutDetail {
                detail,
                raw: Vec::new(),
            },
        )
        .await?;
        decode_detail(&encoded)
    }

    /// Removes a `card/`, `detail/`, `art/`, or `shard/` key from a writable metadata channel.
    pub async fn remove_key(&self, channel_key: &str, view_key: &str) -> Result<bool, String> {
        let src = self.require_source(channel_key)?;
        let key = view_key.trim();
        if !is_removable_key(key) {
            return Err("Key must start with card/, detail/, art/, or shard/".to_owned());
        }
        self.append_meta(
            &src,
            &MetaOp::Remove {
                key: key.to_owned(),
            },
        )
        .await?;
        Ok(true)
    }

    /// Lists all cards in a specific metadata channel (used for snapshot building).
    pub async fn list_channel_cards(&self, channel_key: &str) -> Result<Vec<MetaCard>, String> {
        let src = self.require_source(channel_key)?;
        applied(&src.bee).await;
        let range = RangeOptions {
            gte: Some(Bytes::from_static(b"card/")),
            lt: Some(Bytes::from_static(b"card/\xff")),
            ..RangeOptions::default()
        };
        let mut out = Vec::new();
        let mut stream = src.bee.view.view().range_with_options(range, read_opts());
        while let Ok(Some(entry)) = stream.next().await {
            if let Ok(card) = decode_card(&entry.value) {
                out.push(card);
            }
        }
        Ok(out)
    }

    /// Lists cards across ordered sources with an optional ID prefix filter and limit.
    pub async fn list_cards(&self, prefix: Option<&str>, limit: usize) -> Vec<MetaCardWithSource> {
        let cap = if limit == 0 { 100 } else { limit.min(2000) };
        let pfx = prefix
            .map(|p| p.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let gte_key = format!("card/{pfx}");
        let lt_key = format!("card/{pfx}\u{00ff}");
        let mut seen = HashSet::new();
        let mut out = Vec::new();

        for src in self.ordered_sources() {
            applied(&src.bee).await;
            let range = RangeOptions {
                gte: Some(Bytes::from(gte_key.clone())),
                lt: Some(Bytes::from(lt_key.clone())),
                ..RangeOptions::default()
            };
            let mut stream = src.bee.view.view().range_with_options(range, read_opts());
            while let Ok(Some(entry)) = stream.next().await {
                if let Ok(card) = decode_card(&entry.value)
                    && seen.insert(card.id.clone())
                {
                    out.push(MetaCardWithSource {
                        card,
                        source: src.key.clone(),
                    });
                    if out.len() >= cap {
                        return out;
                    }
                }
            }
        }
        out
    }

    /// Stores a curated list on `channel_key` and publishes an updated immutable search snapshot.
    pub async fn put_list(&self, channel_key: &str, mut list: MetaList) -> Result<(), String> {
        let src = self.require_source(channel_key)?;
        if list.updated_at == 0 {
            list.updated_at = now_unix_ms();
        }
        let encoded = encode_list(&list)?;
        let norm = decode_list(&encoded)?;
        let map_key = format!("{}/{}", norm.kind, norm.slug);
        lock(&src.extra_lists).insert(map_key, norm);
        let _ = self.rebuild_snapshot(channel_key).await?;
        Ok(())
    }

    /// Publishes an immutable Hyperbee search/list snapshot core and atomically swaps
    /// `meta/searchSnapshot` on `channel_key`.
    pub async fn publish_search_snapshot(
        &self,
        channel_key: &str,
        lists: Vec<MetaList>,
        buckets: Vec<MetaIndexBucket>,
        title_count: u32,
    ) -> Result<MetaSearchSnapshot, String> {
        let src = self.require_source(channel_key)?;
        let _ = src.bee.update().await;
        if !src.bee.writable() {
            return Err("Metadata channel is not writable by this node".to_owned());
        }
        let prev_gen = src
            .bee
            .view
            .view()
            .get(b"meta/searchSnapshot")
            .await
            .ok()
            .flatten()
            .and_then(|n| decode_search_snapshot(&n.value).ok())
            .map_or(0, |s| s.generation);
        let generation = prev_gen.saturating_add(1);

        let snap_store = src.ns.session();
        let session = Arc::new(
            snap_store
                .get(StoreGetOptions::name(format!("search-snap-{generation}")))
                .await
                .map_err(|e| format!("open snapshot core: {e}"))?,
        );
        let core_key = hex_encode(session.key());
        let scope_id = format!("meta:{}", src.key);
        self.deps
            .replication
            .register_core(session.core(), &scope_id);

        let snap_bee = Bee::from_session(&snap_store, Arc::clone(&session))
            .await
            .map_err(|e| {
                session.close();
                format!("open snapshot bee: {e}")
            })?;
        let mut batch = snap_bee.batch();
        for l in &lists {
            let encoded = encode_list(l)?;
            let dec = decode_list(&encoded)?;
            batch.put(
                Bytes::from(format!("list/{}/{}", dec.kind, dec.slug)),
                Bytes::from(encoded),
            );
        }
        for b in &buckets {
            let encoded = encode_index_bucket(b)?;
            let dec = decode_index_bucket(&encoded)?;
            batch.put(
                Bytes::from(format!("idx/{}/{}", dec.kind, dec.prefix)),
                Bytes::from(encoded),
            );
        }
        if let Err(err) = batch.flush().await {
            session.close();
            return Err(format!("flush snapshot bee: {err}"));
        }

        let snapshot = MetaSearchSnapshot {
            core_key: core_key.clone(),
            generation,
            updated_at: now_unix_ms(),
            title_count,
        };
        if let Err(err) = self
            .append_meta(
                &src,
                &MetaOp::SetSnapshot {
                    snapshot: snapshot.clone(),
                    raw: Vec::new(),
                },
            )
            .await
        {
            session.close();
            return Err(err);
        }

        let prev = lock(&src.snap_cache).replace(SnapCache {
            core_key,
            bee: snap_bee,
            session,
        });
        if let Some(old) = prev {
            old.session.close();
        }
        Ok(snapshot)
    }

    /// Builds shelf lists + 3-char prefix search buckets from all cards in `channel_key`
    /// and publishes a fresh immutable Hyperbee snapshot.
    pub async fn rebuild_snapshot(&self, channel_key: &str) -> Result<MetaSearchSnapshot, String> {
        let src = self.require_source(channel_key)?;
        let cards = self.list_channel_cards(channel_key).await?;
        let extra_lists: Vec<MetaList> = lock(&src.extra_lists).values().cloned().collect();
        let (lists, buckets) = build_lists_and_buckets(&cards, &extra_lists, MAX_BUCKET_CAP);
        let count = u32::try_from(cards.len()).unwrap_or(u32::MAX);
        self.publish_search_snapshot(channel_key, lists, buckets, count)
            .await
    }

    async fn open_snapshot_bee(&self, src: &MetaSource) -> Option<Bee> {
        #[cfg(test)]
        if lock(&tests::SLOW_SOURCES).contains(&src.key) {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        applied(&src.bee).await;
        let node = src
            .bee
            .view
            .view()
            .get_with_options(b"meta/searchSnapshot", read_opts())
            .await
            .ok()??;
        let snap = decode_search_snapshot(&node.value).ok()?;
        let core_key_bytes = parse_hex32(&snap.core_key)?;
        let scope_id = format!("meta:{}", src.key);
        self.deps
            .replication
            .register_key(core_key_bytes, &scope_id);

        let cached_bee = {
            let guard = lock(&src.snap_cache);
            guard
                .as_ref()
                .filter(|c| c.core_key == snap.core_key)
                .map(|c| (c.bee.clone(), Arc::clone(&c.session)))
        };
        let (bee, session) = match cached_bee {
            Some(pair) => pair,
            None => {
                let _gate = src.snap_gate.lock().await;
                if let Some(pair) = lock(&src.snap_cache)
                    .as_ref()
                    .filter(|c| c.core_key == snap.core_key)
                    .map(|c| (c.bee.clone(), Arc::clone(&c.session)))
                {
                    pair
                } else {
                    let snap_store = src.ns.session();
                    let session = Arc::new(
                        snap_store
                            .get(StoreGetOptions::key(core_key_bytes))
                            .await
                            .ok()?,
                    );
                    if src.closed.load(Ordering::Acquire)
                        || self.deps.closing.load(Ordering::Acquire)
                    {
                        session.close();
                        return None;
                    }
                    self.deps
                        .replication
                        .register_core(session.core(), &scope_id);
                    let bee = Bee::from_session(&snap_store, Arc::clone(&session))
                        .await
                        .ok()?;
                    let prev = lock(&src.snap_cache).replace(SnapCache {
                        core_key: snap.core_key,
                        bee: bee.clone(),
                        session: Arc::clone(&session),
                    });
                    if let Some(old) = prev {
                        old.session.close();
                    }
                    (bee, session)
                }
            }
        };

        if session.length() == 0 {
            let _ = tokio::time::timeout(READ_TIMEOUT, session.update(Some(READ_TIMEOUT))).await;
        }
        // A bee keeps the root it opened with, so a cached bee must move when its core has grown.
        if bee.head().map_or(0, |head| head.length) != session.length() {
            bee.update().await.ok()?;
        }
        (session.length() > 0).then_some(bee)
    }

    /// Reads a curated/generated list by `slug` (accepts either `"<kind>/<slug>"` or `"<slug>"`).
    pub async fn get_list(&self, slug: &str) -> Option<MetaList> {
        let trimmed = slug.trim().to_ascii_lowercase();
        if let Some((kind, rest)) = trimmed.split_once('/')
            && META_KINDS.contains(&kind)
        {
            return self.get_list_with_cards(kind, rest).await.map(|r| r.list);
        }
        for kind in META_KINDS {
            if let Some(found) = self.get_list_with_cards(kind, &trimmed).await {
                return Some(found.list);
            }
        }
        None
    }

    /// Reads a list by `(kind, slug)` and hydrates its `MetaCardWithSource` entries.
    pub async fn get_list_with_cards(&self, kind: &str, slug: &str) -> Option<MetaListWithCards> {
        let k = kind.trim().to_ascii_lowercase();
        let s = slug.trim().to_ascii_lowercase();
        for src in self.ordered_sources() {
            let Some(snap_bee) = self.open_snapshot_bee(&src).await else {
                continue;
            };
            let Ok(Some(node)) = snap_bee
                .get_with_options(format!("list/{k}/{s}").as_bytes(), read_opts())
                .await
            else {
                continue;
            };
            let Ok(list) = decode_list(&node.value) else {
                continue;
            };
            let mut cards = Vec::with_capacity(list.ids.len());
            for id in &list.ids {
                if let Ok(Some(card_node)) = src
                    .bee
                    .view
                    .view()
                    .get_with_options(format!("card/{id}").as_bytes(), read_opts())
                    .await
                    && let Ok(card) = decode_card(&card_node.value)
                {
                    cards.push(MetaCardWithSource {
                        card,
                        source: src.key.clone(),
                    });
                }
            }
            return Some(MetaListWithCards {
                list,
                cards,
                source: src.key.clone(),
            });
        }
        None
    }

    /// Searches published metadata snapshot prefix buckets across all active metadata sources.
    pub async fn search(
        &self,
        query: &str,
        kind: Option<&str>,
        limit: usize,
    ) -> Vec<MetaSearchHit> {
        let prefixes = bucket_prefixes(query);
        if prefixes.is_empty() {
            return Vec::new();
        }
        let ws = meta_query_words(query);
        let lim = if limit == 0 { 20 } else { limit.clamp(1, 200) };
        let kind_norm = kind
            .map(|k| k.trim().to_ascii_lowercase())
            .filter(|k| !k.is_empty());
        let kinds: Vec<&str> = match kind_norm.as_deref() {
            Some(k) => vec![k],
            None => META_KINDS.to_vec(),
        };

        // Sources are read at once, each for at most `READ_TIMEOUT`, with `SEARCH_GRACE` for the
        // rest once one has hits; every bucket of a source is read at once too.
        let reads: Vec<_> = self
            .ordered_sources()
            .into_iter()
            .map(|src| {
                let (kinds, prefixes, ws) = (&kinds, &prefixes, &ws);
                async move {
                    let Some(snap_bee) = self.open_snapshot_bee(&src).await else {
                        return Vec::new();
                    };
                    let gets = kinds.iter().flat_map(|&cur_kind| {
                        let snap_bee = &snap_bee;
                        prefixes.iter().map(move |pfx| async move {
                            let node = snap_bee
                                .get_with_options(
                                    format!("idx/{cur_kind}/{pfx}").as_bytes(),
                                    read_opts(),
                                )
                                .await
                                .ok()
                                .flatten()?;
                            decode_index_bucket(&node.value).ok().map(|b| (cur_kind, b))
                        })
                    });
                    let mut out = Vec::new();
                    for (cur_kind, bucket) in futures_util::future::join_all(gets)
                        .await
                        .into_iter()
                        .flatten()
                    {
                        for hit in bucket.hits {
                            if bucket_hit_matches(&hit, ws) {
                                out.push(MetaSearchHit {
                                    hit,
                                    kind: cur_kind.to_owned(),
                                    source: src.key.clone(),
                                });
                            }
                        }
                    }
                    out
                }
            })
            .collect();
        let mut by_id: HashMap<String, (i64, MetaSearchHit)> = HashMap::new();
        for hits in gather_sources(reads, READ_TIMEOUT, SEARCH_GRACE).await {
            for hit in hits {
                if by_id.contains_key(&hit.hit.id) {
                    continue;
                }
                let rank = bucket_hit_rank(&hit.hit, &ws);
                by_id.insert(hit.hit.id.clone(), (rank, hit));
            }
        }

        let mut ranked: Vec<(i64, MetaSearchHit)> = by_id.into_values().collect();
        ranked.sort_by(|(ra, ha), (rb, hb)| {
            rb.cmp(ra)
                .then_with(|| hb.hit.score.cmp(&ha.hit.score))
                .then_with(|| ha.hit.title.cmp(&hb.hit.title))
        });
        ranked.into_iter().take(lim).map(|(_, hit)| hit).collect()
    }

    /// Closes the peer mesh, open shard sessions, and all metadata Autobees cleanly.
    pub async fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(mesh) = self.peer_mesh.get() {
            mesh.close();
        }
        if let Some(unsub) = lock(&self.conn_unsub).take() {
            unsub();
        }
        let open_shards: Vec<Arc<Session>> = {
            let mut pool = lock(&self.shard_pool);
            pool.order.clear();
            pool.entries.drain().map(|(_, r)| r.session).collect()
        };
        for session in open_shards {
            session.close();
        }
        let srcs: Vec<Arc<MetaSource>> = {
            lock(&self.source_order).clear();
            lock(&self.sources).drain().map(|(_, s)| s).collect()
        };
        for src in srcs {
            self.close_source_record(&src).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::core::create_node;
    use serde_json::json;

    /// Channel keys whose snapshot reads take 5 s, standing in for a source no peer serves fast.
    pub(super) static SLOW_SOURCES: Mutex<Vec<String>> = Mutex::new(Vec::new());

    /// A follower caches its snapshot bee at the first search, then replicates more of the
    /// snapshot core. Reads through the cached bee must see the entries that arrived later.
    #[tokio::test]
    async fn cached_snapshot_bee_reads_a_snapshot_core_that_grew() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": false
        }))
        .await
        .expect("node");
        let meta = node.meta();
        let channel = meta.create_channel(None).await.expect("meta channel");
        let list = |slug: &str| MetaList {
            kind: "movie".to_owned(),
            slug: slug.to_owned(),
            title: slug.to_owned(),
            ids: Vec::new(),
            updated_at: 0,
        };
        let snapshot = meta
            .publish_search_snapshot(&channel.key, vec![list("first")], Vec::new(), 0)
            .await
            .expect("publish snapshot");
        assert!(meta.get_list("movie/first").await.is_some(), "first list");

        // Grow the same snapshot core through a second writer on its named core.
        let src = meta.require_source(&channel.key).expect("source");
        let store = src.ns.session();
        let name = format!("search-snap-{}", snapshot.generation);
        let core = store.get(StoreGetOptions::name(name)).await;
        let session = Arc::new(core.expect("snapshot core"));
        assert_eq!(hex_encode(session.key()), snapshot.core_key);
        let writer = Bee::from_session(&store, Arc::clone(&session))
            .await
            .expect("snapshot writer");
        let mut batch = writer.batch();
        batch.put(
            Bytes::from_static(b"list/movie/later"),
            Bytes::from(encode_list(&list("later")).expect("encode list")),
        );
        batch.flush().await.expect("grow snapshot core");

        assert!(
            meta.get_list("movie/later").await.is_some(),
            "the cached snapshot bee kept the root it opened with"
        );
        session.close();
        node.close().await.expect("close node");
    }
    /// An add of a metadata channel sent while its removal still closes waits for that close.
    /// Side by side, the add opened the channel and registered its scope, and the close then
    /// unregistered it, so the channel subscribed again replicated nothing until a restart. A
    /// second removal sent after that add waits for it in turn: it found no channel, answered
    /// `false`, and the add then subscribed the channel the user removed last.
    #[tokio::test]
    async fn a_resubscribe_waits_for_the_removal_in_flight() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": false
        }))
        .await
        .expect("node");
        let meta = Arc::clone(node.meta());
        let key = meta.create_channel(None).await.expect("meta channel").key;
        let scope = format!("meta:{key}");
        let disc = hypercore::crypto::discovery_key(&parse_hex32(&key).expect("channel key"));
        let scoped = |meta: &MetaStore| {
            meta.deps
                .replication
                .scopes_for_discovery(&disc)
                .contains(&scope)
        };
        assert!(scoped(&meta), "the channel's scope is registered");

        let mut removing = std::pin::pin!(meta.remove_source(&key));
        assert!(futures_util::poll!(&mut removing).is_pending());
        assert!(meta.require_source(&key).is_err());

        // No background task runs between these polls. Opening takes the scope's wakeup
        // before its first await; it must not acquire the one about to be destroyed.
        let wakeup = meta.deps.replication.wakeup_for(&scope);
        let holders = Arc::strong_count(&wakeup);
        let mut adding = std::pin::pin!(meta.add_source(&key, None));
        assert!(futures_util::poll!(&mut adding).is_pending());
        assert_eq!(
            Arc::strong_count(&wakeup),
            holders,
            "the new subscription acquired the retiring wakeup"
        );
        let mut removing_again = std::pin::pin!(meta.remove_source(&key));
        assert!(
            futures_util::poll!(&mut removing_again).is_pending(),
            "the second removal answered before the add sent ahead of it"
        );
        assert_eq!(removing.await, Ok(true));
        adding.await.expect("the add");
        assert!(
            scoped(&meta),
            "the removal unregistered the channel subscribed again"
        );
        assert_eq!(removing_again.await, Ok(true), "the second removal");
        assert!(
            meta.require_source(&key).is_err() && !scoped(&meta),
            "the channel removed last is still subscribed"
        );
        node.close().await.expect("close node");
    }

    /// `MetaStore::search` reads its sources at once: a channel whose snapshot read takes 5 s
    /// must not hold back another channel's hit past the grace.
    #[tokio::test]
    async fn meta_search_answers_before_a_slow_source() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": false
        }))
        .await
        .expect("node");
        let meta = node.meta();
        // The slow source comes first.
        let slow = meta.create_channel(None).await.expect("slow channel");
        lock(&SLOW_SOURCES).push(slow.key.clone());
        let channel = meta.create_channel(None).await.expect("meta channel");
        let bucket = crate::meta_wire::MetaIndexBucket {
            kind: "movie".to_owned(),
            prefix: "wee".to_owned(),
            hits: vec![crate::meta_wire::MetaIndexHit {
                id: "imdb:tt0439100".to_owned(),
                title: "Weeds".to_owned(),
                subtitle: String::new(),
                year: 2005,
                score: 10,
                thumb_hash: Vec::new(),
                poster_hash: String::new(),
            }],
            updated_at: 0,
        };
        meta.publish_search_snapshot(&channel.key, Vec::new(), vec![bucket], 1)
            .await
            .expect("publish snapshot");

        let started = std::time::Instant::now();
        let hits = tokio::time::timeout(
            Duration::from_secs(30),
            meta.search("weeds", Some("movie"), 20),
        )
        .await
        .expect("search did not finish in 30 s");
        let took = started.elapsed();
        assert_eq!(
            hits.first().map(|h| h.hit.title.as_str()),
            Some("Weeds"),
            "{} hits",
            hits.len()
        );
        assert!(
            took < Duration::from_millis(900),
            "the local hit waited {took:?} for the slow source"
        );
        node.close().await.expect("close node");
    }
}
