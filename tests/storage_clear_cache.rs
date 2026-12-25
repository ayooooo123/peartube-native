//! Falsifiable regression and on-disk reclamation tests for P1 storage accounting,
//! orphan adoption, cold-boot LRU hydration, Tier 1 pins, storageBreakdown, 5 GB cap floor,
//! legacy reclaim, and Clear Cache disk compaction.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::storage::StoreOptions;
use peartube_native::app_settings::{MIN_CACHE_GB, normalize_app_settings};
use peartube_native::node::Node;
use peartube_native::node::api::{Announce, Blob, PutMeta, SearchOptions, StorageBreakdownOptions};
use peartube_native::node::blobs::{
    BlobHost, Blobs, ChannelView, Compact, ContentSwarm, SendFuture, ViewEntries,
};
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Map, Value, json};
use tokio::io::AsyncRead;

const BLOCK: usize = 512 * 1024;

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        total += if meta.is_dir() {
            dir_bytes(&entry.path())
        } else {
            meta.len()
        };
    }
    total
}

fn db_bytes(storage_dir: &Path) -> u64 {
    dir_bytes(&storage_dir.join("corestore").join("db"))
}

fn payload_block(seed: u8, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (i, b) in out.iter_mut().enumerate() {
        *b = seed.wrapping_add((i as u8).wrapping_mul(31));
    }
    out
}

/// Replicates a writable core from `writer_store` into `reader_store` over an in-memory duplex
/// stream so `reader_store` holds a genuine read-only remote core on disk (no key_pair in auth).
async fn replicate_readonly_core(
    writer_store: &Corestore,
    reader_store: &Corestore,
    name: &str,
    blocks: &[Vec<u8>],
) -> [u8; 32] {
    let w = writer_store
        .get(StoreGetOptions::name(name))
        .await
        .expect("writer core");
    w.append(blocks).await.expect("append");
    let key = *w.key();
    let r = reader_store
        .get(StoreGetOptions::key(key))
        .await
        .expect("reader core");

    let ((ar, aw), (br, bw)) = protomux::memory::duplex(256);
    let handshake = Some([7u8; 64]);
    let ma = protomux::Mux::new(
        ar,
        aw,
        protomux::StreamInfo {
            is_initiator: true,
            handshake_hash: handshake,
            remote_public_key: None,
        },
    );
    let mb = protomux::Mux::new(
        br,
        bw,
        protomux::StreamInfo {
            is_initiator: false,
            handshake_hash: handshake,
            remote_public_key: None,
        },
    );
    writer_store.replicate(&ma);
    reader_store.replicate(&mb);

    tokio::time::timeout(Duration::from_secs(15), async {
        r.update(Some(Duration::from_secs(10)))
            .await
            .expect("update replicated core");
        r.download(0, Some(blocks.len() as u64), true)
            .await
            .expect("download replicated blocks");
    })
    .await
    .expect("replication timed out");

    assert_eq!(r.count_local(0, blocks.len() as u64), blocks.len() as u64);
    r.close();
    w.close();
    reader_store.store().flush().expect("flush reader");
    key
}

#[derive(Default)]
struct DummyChannel {
    primary: [u8; 32],
    writer: [u8; 32],
}

#[derive(Debug)]
struct DummyErr(String);
impl std::fmt::Display for DummyErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for DummyErr {}

impl ChannelView for DummyChannel {
    type Error = DummyErr;
    fn local_writer(&self) -> [u8; 32] {
        self.writer
    }
    fn primary_key(&self) -> [u8; 32] {
        self.primary
    }
    fn current_epoch(&self) -> SendFuture<'_, u64> {
        Box::pin(async { 1 })
    }
    fn local_role(&self) -> SendFuture<'_, String> {
        Box::pin(async { "owner".to_owned() })
    }
    fn update(&self) -> SendFuture<'_, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
    fn entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn append(&self, _op: &Value) -> SendFuture<'_, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
    fn mark_has_entries(&self) {}
    fn sync_writer_cores(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[derive(Default)]
struct DummySwarm;
impl ContentSwarm for DummySwarm {
    fn announce(&self, _key: [u8; 32]) {}
    fn want(&self, _key: [u8; 32], _owned: bool, _holds_all: bool) {}
    fn leave(&self, _key: [u8; 32]) {}
    fn down_bps(&self) -> f64 {
        0.0
    }
    fn up_bps(&self) -> f64 {
        0.0
    }
    fn inflight_range(&self) -> Option<(u32, u32)> {
        None
    }
}

#[derive(Clone)]
struct DiskHost(Arc<DiskHostInner>);

struct DiskHostInner {
    storage_dir: PathBuf,
    store: Corestore,
    now_ms: AtomicU64,
    closing: AtomicBool,
    compactions: Mutex<Vec<Compact>>,
    announces: Mutex<HashMap<String, Announce>>,
}

impl DiskHost {
    fn new(storage_dir: PathBuf, store: Corestore, now: u64) -> Self {
        Self(Arc::new(DiskHostInner {
            storage_dir,
            store,
            now_ms: AtomicU64::new(now),
            closing: AtomicBool::new(false),
            compactions: Mutex::new(Vec::new()),
            announces: Mutex::new(HashMap::new()),
        }))
    }

    fn compactions(&self) -> Vec<Compact> {
        self.0.compactions.lock().unwrap().clone()
    }
}

impl BlobHost for DiskHost {
    fn closing(&self) -> bool {
        self.0.closing.load(Ordering::Acquire)
    }
    fn update(&self) {}
    fn now_ms(&self) -> u64 {
        self.0.now_ms.load(Ordering::Relaxed)
    }
    fn has_vault(&self) -> bool {
        false
    }
    fn epoch_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        None
    }
    fn access_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        None
    }
    fn find_announce(&self, key: &str) -> SendFuture<'_, Option<Announce>> {
        let found = self.0.announces.lock().unwrap().get(key).cloned();
        Box::pin(async move { found })
    }
    fn ephemeral_announces(&self) -> SendFuture<'_, Vec<Announce>> {
        Box::pin(async { Vec::new() })
    }
    fn refresh_catalog(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }
    fn db_disk_bytes(&self) -> u64 {
        db_bytes(&self.0.storage_dir)
    }
    fn free_bytes(&self) -> Option<u64> {
        Some(100 * 1024 * 1024 * 1024)
    }
    fn flush(&self) -> SendFuture<'_, ()> {
        let store = self.0.store.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.store().flush())
                .await
                .expect("flush task")
                .expect("flush store");
        })
    }
    fn compact(&self, policy: Compact) -> SendFuture<'_, ()> {
        self.0.compactions.lock().unwrap().push(policy);
        let relocate = policy.full && !policy.streaming && !policy.has_local_blobs;
        let store = self.0.store.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.store().compact(relocate))
                .await
                .expect("compact task")
                .expect("compact store");
        })
    }
}

struct BytesSource(Vec<u8>);
impl peartube_native::node::PutSource for BytesSource {
    type Error = std::io::Error;
    async fn open(
        &mut self,
        offset: u64,
        meta: &mut PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        meta.expected_size = Some(Some(self.0.len() as u64));
        let start = (offset as usize).min(self.0.len());
        Ok(Box::pin(std::io::Cursor::new(self.0[start..].to_vec())))
    }
    fn on_data(&mut self, _bytes: u64) {}
    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {}
}

fn open_disk_store(storage_dir: &Path) -> Corestore {
    Corestore::open_with_options(
        &storage_dir.join("corestore"),
        StoreOptions {
            wal: true,
            memory: false,
            ..Default::default()
        },
    )
    .expect("open disk corestore")
}

#[tokio::test]
async fn boot_lru_hydration_counts_and_clears_unindexed_cached_core_and_reclaims_disk_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());

    // Replicate 12 x 512 KiB = 6 MiB read-only media core into `store`, then close `store`.
    let blocks: Vec<Vec<u8>> = (0..12u8).map(|i| payload_block(i, BLOCK)).collect();
    let expected_bytes = (blocks.len() * BLOCK) as u64;
    let cached_key =
        replicate_readonly_core(&writer_store, &store, "unindexed-video", &blocks).await;
    writer_store.close().await;
    store.close().await;

    // Write `cache-lru.json` with this core's key, mimicking a cold boot after the video left
    // the active catalog or came from an unfollowed source.
    let lru_path = dir.path().join("cache-lru.json");
    std::fs::write(
        &lru_path,
        json!({ hex_encode(&cached_key): 1_000_000u64 }).to_string(),
    )
    .expect("write cache-lru.json");

    let disk_before = db_bytes(dir.path());
    assert!(
        disk_before >= expected_bytes,
        "expected >= {expected_bytes} bytes on disk before clear, got {disk_before}"
    );

    // Cold-boot Blobs on the existing store with an empty catalog.
    let store2 = open_disk_store(dir.path());
    let host = DiskHost::new(dir.path().to_path_buf(), store2.clone(), 2_000_000);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store2.clone(),
        DummyChannel::default(),
        DummySwarm,
        host.clone(),
        true,
    )
    .await
    .expect("blobs open");

    // 1. Cold-boot LRU hydration must immediately report the 6 MiB cached core without opening a session.
    assert_eq!(blobs.cached_total_bytes().await, expected_bytes);
    assert!(
        blobs.open_core(&cached_key).is_none(),
        "LRU hydration must read stats without opening a Corestore session"
    );

    // 2. Full Clear Cache must wipe the core, remove it from cache-lru.json, and shrink disk bytes!
    let cleared = blobs.clear_cache(None, None).await.expect("clear_cache");
    assert_eq!(cleared.cleared_bytes, expected_bytes);
    assert!(
        cleared.reclaimed_bytes > 0,
        "expected positive reclaimed_bytes, got {cleared:?}"
    );
    assert_eq!(blobs.cached_total_bytes().await, 0);

    let disk_after = db_bytes(dir.path());
    assert!(
        disk_after < disk_before / 2,
        "expected disk bytes to drop sharply after clear_cache: before={disk_before}, after={disk_after}"
    );
    let lru_after: Value =
        serde_json::from_str(&std::fs::read_to_string(&lru_path).expect("read lru"))
            .expect("parse lru");
    assert!(
        lru_after.get(hex_encode(&cached_key)).is_none(),
        "cleared key must be removed from cache-lru.json on disk: {lru_after}"
    );

    store2.close().await;
}

#[tokio::test]
async fn orphan_readonly_media_core_adopted_and_reclaimed_while_small_and_writable_cores_preserved()
{
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());

    // 1. Orphan read-only media core: 10 x 512 KiB = 5 MiB, NOT in cache-lru.json, NOT in catalog.
    let media_blocks: Vec<Vec<u8>> = (0..10u8).map(|i| payload_block(i + 10, BLOCK)).collect();
    let media_bytes = (media_blocks.len() * BLOCK) as u64;
    let orphan_media =
        replicate_readonly_core(&writer_store, &store, "orphan-media", &media_blocks).await;

    // 2. Small-block read-only core (index/log-like: 8 x 2 KiB = 16 KiB, avg 2 KiB < 32 KiB).
    let small_blocks: Vec<Vec<u8>> = (0..8u8).map(|i| payload_block(i + 50, 2048)).collect();
    let small_core =
        replicate_readonly_core(&writer_store, &store, "small-index", &small_blocks).await;

    // 3. Writable unnamed core authored locally (2 x 512 KiB = 1 MiB) missing from sparse catalog.
    let kp = hypercore::crypto::KeyPair::generate();
    let w_opts = StoreGetOptions {
        key_pair: Some(kp),
        ..StoreGetOptions::default()
    };
    let writable_session = store.get(w_opts).await.expect("writable unnamed");
    let writable_blocks: Vec<Vec<u8>> = (0..2u8).map(|i| payload_block(i + 90, BLOCK)).collect();
    writable_session
        .append(&writable_blocks)
        .await
        .expect("append writable");
    let writable_key = *writable_session.key();
    writable_session.close();
    store.store().flush().expect("flush");
    writer_store.close().await;
    store.close().await;

    let disk_before = db_bytes(dir.path());
    // The list of saved files is known. Without it, the writable unnamed core may be a channel
    // log that cannot be read, and cleanup deletes nothing.
    std::fs::write(dir.path().join(LIST), "[]").expect("write the list");

    let store2 = open_disk_store(dir.path());
    let host = DiskHost::new(dir.path().to_path_buf(), store2.clone(), 3_000_000);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store2.clone(),
        DummyChannel::default(),
        DummySwarm,
        host.clone(),
        true,
    )
    .await
    .expect("blobs open");

    // Clear Cache must adopt and clear the 5 MiB read-only orphan and reclaim disk space,
    // while leaving both the small-block core and the writable unnamed core untouched!
    let cleared = blobs.clear_cache(None, None).await.expect("clear_cache");
    assert_eq!(cleared.cleared_bytes, media_bytes);
    assert!(
        cleared.reclaimed_bytes > 0,
        "expected reclaimed disk bytes from orphan media core"
    );
    let disk_after = db_bytes(dir.path());
    assert!(
        disk_after + (media_bytes / 2) < disk_before,
        "expected orphan 5 MiB to leave disk: before={disk_before}, after={disk_after}"
    );

    let stats = blobs.orphan_scan_stats().expect("orphan scan stats");
    assert_eq!(stats.adopted, 1);
    assert!(stats.small_blocks >= 1, "small-block core must be skipped");
    assert!(stats.authored >= 1, "writable core must be skipped");

    // Verify exact block survival on disk for all three cores.
    let orphan_disc = hypercore::crypto::discovery_key(&orphan_media);
    let small_disc = hypercore::crypto::discovery_key(&small_core);
    let writable_disc = hypercore::crypto::discovery_key(&writable_key);
    assert_eq!(
        peartube_native::node::storage::read_core_stats_from_store(store2.store(), &orphan_disc)
            .map(|s| s.blocks),
        Some(0),
        "orphan media blocks must be cleared"
    );
    assert_eq!(
        peartube_native::node::storage::read_core_stats_from_store(store2.store(), &small_disc)
            .map(|s| s.blocks),
        Some(small_blocks.len() as u64),
        "small-block core must keep all blocks"
    );
    assert_eq!(
        peartube_native::node::storage::read_core_stats_from_store(store2.store(), &writable_disc)
            .map(|s| s.blocks),
        Some(2),
        "writable core must keep all blocks"
    );

    store2.close().await;
}

#[tokio::test]
async fn clear_cache_compacts_dead_disk_garbage_even_when_cached_bytes_is_zero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());

    // Replicate 8 x 512 KiB = 4 MiB, flush to .blob files, then clear blocks WITHOUT compacting.
    let blocks: Vec<Vec<u8>> = (0..8u8).map(|i| payload_block(i + 20, BLOCK)).collect();
    let key = replicate_readonly_core(&writer_store, &store, "tombstoned-video", &blocks).await;
    writer_store.close().await;

    let sess = store
        .get(StoreGetOptions::key(key))
        .await
        .expect("get core");
    sess.clear(0, sess.length()).await.expect("clear blocks");
    sess.close();
    store.store().flush().expect("flush tombstones");

    let disk_with_garbage = db_bytes(dir.path());
    assert!(
        disk_with_garbage >= 4 * 1024 * 1024,
        "dead .blob files should still occupy >= 4 MiB before compaction: {disk_with_garbage}"
    );

    let host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 4_000_000);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host.clone(),
        true,
    )
    .await
    .expect("blobs open");

    assert_eq!(blobs.cached_total_bytes().await, 0);
    let cleared = blobs.clear_cache(None, None).await.expect("clear_cache");
    assert_eq!(cleared.cleared_bytes, 0);
    assert!(
        !host.compactions().is_empty(),
        "clear_cache must still compact when cached_bytes == 0"
    );
    assert!(
        cleared.reclaimed_bytes > 0,
        "expected reclaimed disk bytes from tombstoned .blob files"
    );
    let disk_after = db_bytes(dir.path());
    assert!(
        disk_after < disk_with_garbage / 2,
        "expected dead .blob files to unlink: before={disk_with_garbage}, after={disk_after}"
    );

    store.close().await;
}

#[tokio::test]
async fn cold_boot_ceiling_evicts_idle_recent_cores_and_reclaims_disk_space() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());

    // Two 3 MiB cached cores (6 MiB total).
    let blocks_a: Vec<Vec<u8>> = (0..6u8).map(|i| payload_block(i + 1, BLOCK)).collect();
    let blocks_b: Vec<Vec<u8>> = (0..6u8).map(|i| payload_block(i + 40, BLOCK)).collect();
    let key_a = replicate_readonly_core(&writer_store, &store, "cold-a", &blocks_a).await;
    let key_b = replicate_readonly_core(&writer_store, &store, "cold-b", &blocks_b).await;
    writer_store.close().await;
    store.close().await;

    // Both timestamps are within 1 minute of boot (`now = 10_000_000`). On cold boot neither is open
    // in `cores.map`, so NEITHER should be falsely protected by `RECENT_WINDOW_MS`.
    let lru_path = dir.path().join("cache-lru.json");
    std::fs::write(
        &lru_path,
        json!({
            hex_encode(&key_a): 9_940_000u64,
            hex_encode(&key_b): 9_990_000u64,
        })
        .to_string(),
    )
    .expect("write lru");

    let disk_before = db_bytes(dir.path());
    let store2 = open_disk_store(dir.path());
    let host = DiskHost::new(dir.path().to_path_buf(), store2.clone(), 10_000_000);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store2.clone(),
        DummyChannel::default(),
        DummySwarm,
        host.clone(),
        true,
    )
    .await
    .expect("blobs open");

    // Set a 2 MiB budget -> target 1.8 MiB -> BOTH 3 MiB cold-boot cores must evict!
    let _ = blobs.set_cache_max_bytes((2 * 1024 * 1024) as f64);
    let res = blobs.enforce_cache_ceiling(None).await;
    assert_eq!(res.evicted, (12 * BLOCK) as u64);
    assert_eq!(res.cached_bytes, 0);
    let disk_after = db_bytes(dir.path());
    assert!(
        disk_after < disk_before / 2,
        "expected ceiling eviction + compaction to shrink disk: before={disk_before}, after={disk_after}"
    );

    store2.close().await;
}

#[tokio::test]
async fn pinned_downloads_survive_ceiling_and_clear_cache_until_unpinned() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());

    // Two 3 MiB cached cores: one will be pinned (Tier 1), one remains volunteer cache (Tier 2).
    let pinned_blocks: Vec<Vec<u8>> = (0..6u8).map(|i| payload_block(i + 5, BLOCK)).collect();
    let cache_blocks: Vec<Vec<u8>> = (0..6u8).map(|i| payload_block(i + 70, BLOCK)).collect();
    let pinned_key =
        replicate_readonly_core(&writer_store, &store, "pin-vid", &pinned_blocks).await;
    let cache_key =
        replicate_readonly_core(&writer_store, &store, "cache-vid", &cache_blocks).await;
    writer_store.close().await;

    let host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 5_000_000);
    let entry_key = "imdb:tt1111111/writer/pin";
    let size = (pinned_blocks.len() * BLOCK) as u64;
    host.0.announces.lock().unwrap().insert(
        entry_key.to_owned(),
        Announce {
            kind: "announce".into(),
            id: "imdb:tt1111111".into(),
            title: "Pinned Film".into(),
            size,
            sha256: "aa".repeat(32),
            blobs: hex_encode(&pinned_key),
            blob: Blob {
                block_offset: 0,
                block_length: pinned_blocks.len() as u64,
                byte_offset: 0,
                byte_length: size,
                extra: Map::new(),
            },
            music: None,
            epoch: None,
            wrapped_key: None,
            extra: Map::new(),
        },
    );

    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host.clone(),
        true,
    )
    .await
    .expect("blobs open");

    // Open both cores so ledger tracks them.
    blobs.blob_core(&pinned_key).await.expect("open pinned");
    blobs.blob_core(&cache_key).await.expect("open cache");
    assert_eq!(blobs.cached_total_bytes().await, 2 * size);

    // Pin the first video -> it moves from volunteer cache to Tier 1 ("Saved on device").
    let pin_res = blobs.pin(entry_key, true).await.expect("pin");
    assert!(pin_res.pinned);
    assert!(blobs.is_pinned_key(entry_key));
    assert!(blobs.is_held(&pinned_key));
    assert_eq!(blobs.held_total_bytes(), size);
    assert_eq!(blobs.cached_total_bytes().await, size);
    let pins = blobs.list_pins().await;
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].local_bytes, size);

    // Enforce tiny ceiling AND run full Clear Cache: volunteer cache goes, pinned download stays!
    let _ = blobs.set_cache_max_bytes((512 * 1024) as f64);
    let _ = blobs.enforce_cache_ceiling(None).await;
    let cleared = blobs.clear_cache(None, None).await.expect("clear_cache");
    assert_eq!(blobs.cached_total_bytes().await, 0);
    assert_eq!(blobs.held_total_bytes(), size);
    let _ = cleared;

    // Verify compaction kept `has_local_blobs == true` because the pinned copy exists!
    assert!(
        host.compactions().iter().all(|c| c.has_local_blobs),
        "compactions with a pinned copy must report has_local_blobs == true"
    );

    // Verify pinned blocks are still intact on disk, while cache blocks are gone.
    let pinned_disc = hypercore::crypto::discovery_key(&pinned_key);
    let cache_disc = hypercore::crypto::discovery_key(&cache_key);
    assert_eq!(
        peartube_native::node::storage::read_core_stats_from_store(store.store(), &pinned_disc)
            .map(|s| s.blocks),
        Some(pinned_blocks.len() as u64)
    );
    assert_eq!(
        peartube_native::node::storage::read_core_stats_from_store(store.store(), &cache_disc)
            .map(|s| s.blocks),
        Some(0)
    );

    // Unpin -> returns to volunteer cache -> Clear Cache now removes it and reclaims disk bytes!
    let disk_with_pin = db_bytes(dir.path());
    let unpin_res = blobs.pin(entry_key, false).await.expect("unpin");
    assert!(!unpin_res.pinned);
    assert_eq!(blobs.held_total_bytes(), 0);
    assert_eq!(blobs.cached_total_bytes().await, size);

    let cleared2 = blobs.clear_cache(None, None).await.expect("clear_cache 2");
    assert_eq!(cleared2.cleared_bytes, size);
    assert_eq!(blobs.cached_total_bytes().await, 0);
    let disk_after_unpin_clear = db_bytes(dir.path());
    assert!(
        disk_after_unpin_clear < disk_with_pin / 2,
        "disk must shrink after unpinning and clearing: before={disk_with_pin}, after={disk_after_unpin_clear}"
    );

    // Also verify put() owned blobs survive alongside pins.
    let _owned = blobs
        .put(
            PutMeta {
                id: "imdb:tt2222222".into(),
                title: "Owned".into(),
                private_entry: None,
                epoch: None,
                store: Some("video:owned-pin-test".into()),
                expected_size: None,
                extra: Map::new(),
            },
            BytesSource(payload_block(3, 64 * 1024)),
        )
        .await
        .expect("put owned");
    blobs.stop_all_pin_downloads();
    store.close().await;
}

#[tokio::test]
async fn storage_breakdown_classifies_buckets_redacts_names_and_ignores_symlinks() {
    let root = tempfile::tempdir().expect("root");
    let trackers_dir = root.path().join("trackers");
    let storage_dir = trackers_dir.join("default");
    let secret_outside = root.path().join("outside-secret");
    std::fs::create_dir_all(&storage_dir).expect("mkdir storage");
    std::fs::create_dir_all(&secret_outside).expect("mkdir outside");
    std::fs::write(secret_outside.join("huge.bin"), vec![0xAB; 2 * 1024 * 1024])
        .expect("write outside");

    // Put an unknown subdir (must be redacted as entry#N) and a symlink inside storage.
    let unknown_dir = storage_dir.join("private-custom-name");
    std::fs::create_dir_all(&unknown_dir).expect("mkdir custom");
    std::fs::write(unknown_dir.join("a.bin"), vec![1u8; 4096]).expect("write custom");

    #[cfg(unix)]
    std::os::unix::fs::symlink(&secret_outside, storage_dir.join("staging"))
        .expect("create symlink");

    let node = create_node(json!({
        "storage": storage_dir,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");

    // Publish one owned video so `owned` bucket is non-empty.
    let published = node
        .publish(
            PutMeta {
                id: "imdb:tt3333333".into(),
                title: "Owned Movie".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: None,
                extra: Map::new(),
            },
            peartube_native::node::core::NodeSource::bytes(payload_block(7, BLOCK)),
        )
        .await
        .expect("publish");
    let entries = node
        .search(None, SearchOptions::default())
        .await
        .expect("search");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].pinned, Some(false));
    assert!(entries[0].local);
    assert_eq!(entries[0].key, published.key);

    let status = node.status().await;
    assert_eq!(status.pinned_bytes, Some(0));

    let breakdown = node
        .storage_breakdown(StorageBreakdownOptions {
            trackers_dir: Some(trackers_dir.display().to_string()),
            cast_dir: None,
        })
        .await;

    assert_eq!(breakdown["activeStorageFolder"], "default");
    assert!(breakdown["db"]["available"].as_bool().unwrap_or(false));
    assert!(
        breakdown["summary"]["ownedBytes"].as_u64().unwrap_or(0) >= BLOCK as u64,
        "owned bucket should include published video: {breakdown}"
    );
    assert!(
        breakdown["cores"]["total"].as_u64().unwrap_or(0) >= 2,
        "expected >= 2 cores in breakdown: {breakdown}"
    );

    let subdirs = breakdown["storageSubdirs"]
        .as_array()
        .expect("storageSubdirs array");
    // Unknown folder must be redacted, never leaked verbatim.
    assert!(
        subdirs
            .iter()
            .all(|d| d["name"].as_str() != Some("private-custom-name")),
        "unknown folder name must be redacted: {subdirs:?}"
    );
    assert!(
        subdirs
            .iter()
            .any(|d| d["name"].as_str().is_some_and(|n| n.starts_with("entry#"))),
        "redacted custom folder should appear as entry#N: {subdirs:?}"
    );
    // Symlinked `staging` dir pointing outside must NOT be followed or counted!
    assert!(
        subdirs
            .iter()
            .all(|d| d["name"].as_str() != Some("staging")),
        "symlinked child directory must be skipped: {subdirs:?}"
    );

    node.close().await.expect("close node");
}

#[test]
fn app_settings_enforces_5gb_minimum_non_zero_cache_cap() {
    assert_eq!(MIN_CACHE_GB, 5.0);
    for small in [1, 2, 3, 4] {
        let s = normalize_app_settings(&json!({ "cacheMaxGb": small }), false, None)
            .expect("normalize");
        assert_eq!(s.cache_max_gb, 5.0, "cap {small} GB must clamp to 5 GB");
    }
    let zero = normalize_app_settings(&json!({ "cacheMaxGb": 0 }), false, None).expect("zero");
    assert_eq!(zero.cache_max_gb, 0.0, "0 means unlimited");
    let ten = normalize_app_settings(&json!({}), false, None).expect("default");
    assert_eq!(ten.cache_max_gb, 10.0);
    let twenty = normalize_app_settings(&json!({ "cacheMaxGb": 20 }), false, None).expect("twenty");
    assert_eq!(twenty.cache_max_gb, 20.0);
}

#[tokio::test]
async fn reclaim_legacy_storage_deletes_finished_legacy_dir_and_protects_cast_dir() {
    let root = tempfile::tempdir().expect("root");
    let active_dir = root.path().join("default");
    let legacy_dir = root.path().join("old-store");
    let cast_dir = root.path().join("cast");
    std::fs::create_dir_all(&active_dir).expect("mkdir active");
    std::fs::create_dir_all(legacy_dir.join("corestore")).expect("mkdir legacy");
    std::fs::create_dir_all(cast_dir.join("corestore")).expect("mkdir cast");
    std::fs::write(
        legacy_dir.join("corestore").join("dummy.bin"),
        vec![0x42; 65_536],
    )
    .expect("write legacy dummy");
    std::fs::write(
        cast_dir.join("corestore").join("keep.bin"),
        vec![0x24; 8192],
    )
    .expect("write cast dummy");
    // Reclaim deletes only folders of the active account: the old install held the same seed.
    let account = "33".repeat(32);
    std::fs::write(
        legacy_dir.join("identity.json"),
        json!({ "masterSeed": account }).to_string(),
    )
    .expect("write legacy identity");

    let node = create_node(json!({
        "storage": active_dir,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false,
        "masterSeed": account
    }))
    .await
    .expect("create_node");

    let primary = node.status().await.channel;
    let marker = format!(".migrated-to-{}", primary.get(..16).unwrap_or(&primary));
    // Mark both legacy_dir and cast_dir as cleanly migrated; cast_dir is protected so must survive.
    let marker_payload =
        json!({ "version": 2, "to": primary, "at": 1, "copied": 0, "locked": 0, "holdsActive": false, "unmigrated": 0 })
            .to_string();
    std::fs::write(legacy_dir.join(&marker), &marker_payload).expect("write legacy marker");
    std::fs::write(cast_dir.join(&marker), &marker_payload).expect("write cast marker");

    let res = node
        .reclaim_legacy_storage(
            vec![
                legacy_dir.display().to_string(),
                cast_dir.display().to_string(),
                active_dir.display().to_string(),
            ],
            vec![cast_dir.display().to_string()],
            None,
        )
        .await
        .expect("reclaim_legacy_storage");

    assert_eq!(res.removed, 1, "only legacy_dir should be removed: {res:?}");
    assert!(
        res.freed_bytes >= 65_536,
        "freed bytes should count legacy dir"
    );
    assert!(!legacy_dir.exists(), "legacy_dir should be deleted");
    assert!(
        cast_dir.exists(),
        "protected cast_dir must never be deleted"
    );
    assert!(active_dir.exists(), "active_dir must never be deleted");

    node.close().await.expect("close node");
}

#[tokio::test]
async fn reclaim_legacy_storage_respects_the_marker_safety_fields() {
    let root = tempfile::tempdir().expect("root");
    let active_dir = root.path().join("default");
    let valid_dir = root.path().join("valid");
    let holds_active = root.path().join("holds-active");
    let locked_dir = root.path().join("locked");
    std::fs::create_dir_all(&active_dir).expect("mkdir active");
    // Reclaim deletes only folders of the active account: each old install held the same seed.
    let account = "33".repeat(32);
    for dir in [&valid_dir, &holds_active, &locked_dir] {
        std::fs::create_dir_all(dir.join("corestore")).expect("mkdir corestore");
        std::fs::write(
            dir.join("identity.json"),
            json!({ "masterSeed": account }).to_string(),
        )
        .expect("write legacy identity");
    }

    let node = create_node(json!({
        "storage": active_dir,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false,
        "masterSeed": account
    }))
    .await
    .expect("create_node");
    let primary = node.status().await.channel;
    let marker_name = format!(".migrated-to-{}", primary.get(..16).unwrap_or(&primary));

    let base = |locked: u64, holds_active: bool| {
        json!({"version":2,"to":primary,"at":1,"copied":0,"locked":locked,"holdsActive":holds_active,"unmigrated":0})
            .to_string()
    };
    std::fs::write(valid_dir.join(&marker_name), base(0, false)).expect("valid marker");
    std::fs::write(holds_active.join(&marker_name), base(0, true)).expect("holdsActive marker");
    std::fs::write(locked_dir.join(&marker_name), base(3, false)).expect("locked marker");

    let res = node
        .reclaim_legacy_storage(
            vec![
                valid_dir.display().to_string(),
                holds_active.display().to_string(),
                locked_dir.display().to_string(),
            ],
            vec![],
            None,
        )
        .await
        .expect("reclaim_legacy_storage");

    // Only the dir whose marker proves a safe, complete scan is removed. `holdsActive` (a channel
    // still live in that dir) and `locked` (private entries left behind) both keep their dir.
    assert_eq!(
        res.removed, 1,
        "only the fully-migrated dir may be removed: {res:?}"
    );
    assert!(!valid_dir.exists(), "valid dir should be removed");
    assert!(holds_active.exists(), "holdsActive dir must survive");
    assert!(locked_dir.exists(), "locked dir must survive");

    node.close().await.expect("close node");
}

#[tokio::test]
async fn reclaim_legacy_storage_fails_closed_when_a_rescan_cannot_prove_safety() {
    let root = tempfile::tempdir().expect("root");
    let active_dir = root.path().join("default");
    let wrong_dest = root.path().join("wrong-dest");
    let old_marker = root.path().join("old-marker");
    std::fs::create_dir_all(&active_dir).expect("mkdir active");
    // Each invalid-marker dir has a corestore that is a regular file, so the fresh scan cannot
    // open the store and must fail closed instead of deleting the dir.
    for dir in [&wrong_dest, &old_marker] {
        std::fs::create_dir_all(dir).expect("mkdir dir");
        std::fs::write(dir.join("corestore"), b"not a store").expect("unreadable store");
    }

    let node = create_node(json!({
        "storage": active_dir,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");
    let primary = node.status().await.channel;
    let marker_name = format!(".migrated-to-{}", primary.get(..16).unwrap_or(&primary));

    // A version-2 marker naming a different destination must not authorize removal.
    std::fs::write(
        wrong_dest.join(&marker_name),
        json!({"version":2,"to":"cd".repeat(32),"at":1,"copied":0,"locked":0,"holdsActive":false,"unmigrated":0})
            .to_string(),
    )
    .expect("wrong-dest marker");
    // An unversioned pre-fix marker must not authorize removal either.
    std::fs::write(old_marker.join(&marker_name), "{}").expect("old marker");

    let err = node
        .reclaim_legacy_storage(
            vec![
                wrong_dest.display().to_string(),
                old_marker.display().to_string(),
            ],
            vec![],
            None,
        )
        .await
        .expect_err("an unprovable rescan must fail reclaim");

    assert!(
        err.contains("incomplete") || err.contains("could not") || err.contains("failed"),
        "reclaim error should name the failure: {err}"
    );
    assert!(wrong_dest.exists(), "wrong-dest dir must survive");
    assert!(old_marker.exists(), "old-marker dir must survive");

    node.close().await.expect("close node");
}

#[tokio::test]
async fn reclaim_legacy_storage_keeps_a_dir_whose_identity_was_quarantined() {
    let root = tempfile::tempdir().expect("root");
    let active_dir = root.path().join("default");
    let legacy = root.path().join("legacy");
    let backup = legacy.join("identity.json.corrupt-1");
    std::fs::create_dir_all(&active_dir).expect("mkdir active");
    std::fs::create_dir_all(legacy.join("corestore")).expect("mkdir corestore");
    // The live identity.json is gone; its only copy is the quarantined backup.
    std::fs::write(&backup, br#"{"founded":"ab"#).expect("backup");

    let node = create_node(json!({
        "storage": active_dir,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");

    let result = node
        .reclaim_legacy_storage(vec![legacy.display().to_string()], vec![], None)
        .await;

    assert!(legacy.exists(), "the legacy dir must survive: {result:?}");
    assert!(backup.exists(), "the quarantined identity must survive");
    let err = result.expect_err("a quarantined identity must fail reclaim");
    assert!(err.contains("quarantined"), "{err}");

    node.close().await.expect("close node");
}

#[tokio::test]
async fn staged_copies_drops_only_verified_duplicates_and_preserves_unverified_files() {
    use peartube_native::mirror::{ArtFeed, LocalMirrorFiles, MirrorHost, MirrorOptions};
    use peartube_native::node::core::NodeStreams;

    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("storage");
    let staging = storage.join("staging");
    std::fs::create_dir_all(&staging).expect("mkdir staging");

    let node = create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");

    // 1. Verified duplicate: file on disk matches published Corestore entry + SHA-256 + local blocks.
    let good_bytes = payload_block(11, 64 * 1024);
    let good_path = staging.join("verified.mp4");
    std::fs::write(&good_path, &good_bytes).expect("write good");
    let good_meta = std::fs::metadata(&good_path).expect("good stat");
    let good_mtime = good_meta
        .modified()
        .expect("mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("epoch")
        .as_millis() as u64;
    let good_pub = node
        .publish(
            PutMeta {
                id: "imdb:tt4444441".into(),
                title: "Verified Copy".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: None,
                extra: Map::new(),
            },
            peartube_native::node::core::NodeSource::bytes(good_bytes.clone()),
        )
        .await
        .expect("publish good");

    // 2. Modified file: same size and mtime recorded in ledger, but bytes changed on disk (SHA-256 mismatch!).
    let orig_bytes = payload_block(22, 64 * 1024);
    let tampered_bytes = payload_block(99, 64 * 1024);
    let tampered_path = staging.join("tampered.mp4");
    std::fs::write(&tampered_path, &tampered_bytes).expect("write tampered");
    let tampered_mtime = std::fs::metadata(&tampered_path)
        .expect("tampered stat")
        .modified()
        .expect("mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("epoch")
        .as_millis() as u64;
    let tampered_pub = node
        .publish(
            PutMeta {
                id: "imdb:tt4444442".into(),
                title: "Tampered Copy".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: None,
                extra: Map::new(),
            },
            peartube_native::node::core::NodeSource::bytes(orig_bytes),
        )
        .await
        .expect("publish tampered");

    // 3. Unindexed file: present in staging, never published to catalog.
    let unindexed_path = staging.join("only-copy.mp4");
    std::fs::write(&unindexed_path, payload_block(33, 32 * 1024)).expect("write unindexed");

    // Write `mirror-watch.json` ledger for `staging:verified.mp4` and `staging:tampered.mp4`.
    std::fs::write(
        storage.join("mirror-watch.json"),
        json!({
            "staging:verified.mp4": {
                "size": good_bytes.len(),
                "mtimeMs": good_mtime,
                "id": good_pub.announce.id,
                "sha256": good_pub.announce.sha256,
            },
            "staging:tampered.mp4": {
                "size": tampered_bytes.len(),
                "mtimeMs": tampered_mtime,
                "id": tampered_pub.announce.id,
                "sha256": tampered_pub.announce.sha256,
            },
        })
        .to_string(),
    )
    .expect("write mirror-watch.json");

    let mirror = MirrorHost::open(
        node.clone(),
        None,
        Arc::new(LocalMirrorFiles),
        Arc::new(NodeStreams),
        Arc::new(NodeStreams),
        Arc::new(ArtFeed::default()),
        Vec::new(),
        MirrorOptions {
            storage: storage.display().to_string(),
            mirror_channel: false,
            rechunk: false,
            watch_dir: None,
            feeds: Vec::new(),
            ..MirrorOptions::default()
        },
    );

    // Dry inspection (`drop: false`) counts all 3 files without deleting anything.
    let scan = mirror
        .staged_copies(false)
        .await
        .expect("staged_copies scan");
    assert_eq!(scan.files, 3);
    assert_eq!(scan.dropped_files, 0);
    assert!(good_path.exists());

    // Drop (`drop: true`) deletes ONLY `verified.mp4` and keeps `tampered.mp4` and `only-copy.mp4`!
    let dropped = mirror
        .staged_copies(true)
        .await
        .expect("staged_copies drop");
    assert_eq!(dropped.files, 3);
    assert_eq!(dropped.dropped_files, 1);
    assert_eq!(dropped.dropped_bytes, good_bytes.len() as u64);
    assert!(!good_path.exists(), "verified duplicate must be deleted");
    assert!(
        tampered_path.exists(),
        "file whose on-disk SHA-256 differs must NOT be deleted"
    );
    assert!(
        unindexed_path.exists(),
        "file missing from catalog must NOT be deleted"
    );

    mirror.close().await;
    node.close().await.expect("close node");
}

#[tokio::test]
async fn clear_cache_reclaims_meta_torrent_and_idle_aux_caches_without_touching_staging_keys_or_symlinks()
 {
    use peartube_native::external::store::TorrentConfig;
    use peartube_native::external::torrent::open_embedded_torrent_resolver;
    use peartube_native::node::meta_helpers::CacheLocalMetaInput;
    use peartube_native::node::safe_dir_scan::purge_dir_contents_safe;

    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("node");
    let outside = root.path().join("outside");
    std::fs::create_dir_all(&storage).expect("mkdir storage");
    std::fs::create_dir_all(&outside).expect("mkdir outside");
    let outside_keep = outside.join("keep.bin");
    std::fs::write(&outside_keep, payload_block(55, 16 * 1024)).expect("write outside");

    // Seed protected files that Clear Cache must never touch: staging, API keys, account identity.
    let staging_dir = storage.join("staging");
    std::fs::create_dir_all(&staging_dir).expect("mkdir staging");
    let staging_file = staging_dir.join("user-download.mkv");
    std::fs::write(&staging_file, payload_block(66, 24 * 1024)).expect("write staging");
    let api_keys_file = storage.join("external-providers.json");
    std::fs::write(&api_keys_file, r#"{"realDebrid":{"apiKey":"keep-me"}}"#)
        .expect("write external-providers.json");

    let node = create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");

    // 1. Populate Rust meta disk caches (`meta-art-cache`, `meta-card-cache`) and legacy `art-cache`.
    let valid_png_1x1: Vec<u8> = vec![
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8,
        0xcf, 0xc0, 0x00, 0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00,
        0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ];
    let meta = node.meta();
    let cached = meta
        .cache_local(CacheLocalMetaInput {
            id: "imdb:tt9912345".to_owned(),
            kind: Some("movie".to_owned()),
            title: Some("Cache Test Film".to_owned()),
            year: Some(2026),
            poster_bytes: Some(valid_png_1x1),
            ..CacheLocalMetaInput::default()
        })
        .expect("cache_local");
    assert!(!cached.poster_hash.is_empty(), "poster art must be cached");
    let art_bin = storage
        .join("meta-art-cache")
        .join(format!("{}.bin", cached.poster_hash));
    assert!(art_bin.exists(), "meta-art-cache file created");

    let legacy_art_dir = storage.join("art-cache");
    std::fs::create_dir_all(&legacy_art_dir).expect("mkdir legacy art-cache");
    let legacy_art_file = legacy_art_dir.join("legacy-poster.art");
    std::fs::write(&legacy_art_file, payload_block(12, 8 * 1024)).expect("write legacy art");

    // Full node.clear_cache(None, None) must wipe meta disk caches and report reclaimed bytes!
    let cleared = node.clear_cache(None, None).await.expect("clear_cache");
    assert!(
        cleared.reclaimed_bytes >= 8 * 1024,
        "expected meta + legacy art bytes reclaimed, got {cleared:?}"
    );
    assert!(!art_bin.exists(), "meta-art-cache file must be removed");
    assert!(
        !legacy_art_file.exists(),
        "legacy art-cache file must be removed"
    );
    assert!(staging_file.exists(), "staging file must survive");
    assert!(api_keys_file.exists(), "API keys file must survive");

    // 2. Idle torrent-cache clears without following symlinks outside storage.
    let torrent_dir = storage.join("torrent-cache");
    std::fs::create_dir_all(&torrent_dir).expect("mkdir torrent-cache");
    let piece_file = torrent_dir.join("piece-0.bin");
    std::fs::write(&piece_file, payload_block(77, 64 * 1024)).expect("write piece");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, torrent_dir.join("escape-link")).expect("symlink escape");

    let resolver = open_embedded_torrent_resolver(&storage, &TorrentConfig::default(), false)
        .await
        .expect("open_embedded_torrent_resolver");
    let torrent_reclaimed = resolver.clear_cache().await;
    assert!(
        torrent_reclaimed >= 64 * 1024,
        "expected >= 64 KiB reclaimed from idle torrent-cache, got {torrent_reclaimed}"
    );
    assert!(!piece_file.exists(), "idle torrent piece must be removed");
    assert!(
        outside_keep.exists(),
        "symlink target outside torrent-cache must remain untouched"
    );
    resolver.shutdown().await;

    // 3. purge_dir_contents_safe reclaims idle work dirs and refuses a symlinked root dir.
    let yt_work = storage.join("youtube-work");
    std::fs::create_dir_all(yt_work.join("nested")).expect("mkdir youtube-work");
    std::fs::write(
        yt_work.join("nested").join("abandoned.part"),
        payload_block(88, 32 * 1024),
    )
    .expect("write abandoned part");
    let work_reclaimed = purge_dir_contents_safe(&yt_work, 8);
    assert_eq!(work_reclaimed, 32 * 1024);
    assert!(yt_work.exists(), "root work dir itself stays in place");
    assert!(
        !yt_work.join("nested").join("abandoned.part").exists(),
        "abandoned work file must be deleted"
    );

    #[cfg(unix)]
    {
        let link_root = root.path().join("link-root");
        std::os::unix::fs::symlink(&outside, &link_root).expect("symlink root");
        assert_eq!(
            purge_dir_contents_safe(&link_root, 8),
            0,
            "symlinked root directory must be refused"
        );
        assert!(
            outside_keep.exists(),
            "outside file behind symlinked root must survive"
        );
    }

    assert!(staging_file.exists(), "staging file must still survive");
    assert!(api_keys_file.exists(), "API keys file must still survive");

    node.close().await.expect("close node");
}

// ---------------------------------------------------------------------------------------------
// Saved copies when their list is lost

const LIST: &str = "kept-copies.json";
const LIST_BACKUP: &str = "kept-copies.json.bak";
const LIST_MARKER: &str = "kept-copies.lost";
const FILE_BLOCKS: u64 = 20;
const FILE_BLOCK: usize = 64 * 1024;
const ALL: u64 = FILE_BLOCKS;
const ANOTHER_CHANNEL: [u8; 32] = [0xcc; 32];

/// The folder of a stopped device that holds these files whole.
struct Media {
    dir: tempfile::TempDir,
    /// Streamed to its end; only a cancelled save names it: cache.
    streamed: [u8; 32],
    /// Another device published it, and this one listed it in its channel: a finished save.
    copied: [u8; 32],
    /// A save took it and was cut off before it wrote the entry.
    unfinished: [u8; 32],
    /// A finished save whose entry was removed from the library again.
    removed: [u8; 32],
    /// This device published it.
    published: [u8; 32],
}

impl Media {
    async fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let writer_dir = tempfile::tempdir().expect("writer dir");
        let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
        let store = open_disk_store(dir.path());
        let file = |seed: u8| -> Vec<Vec<u8>> {
            (0..FILE_BLOCKS as u8)
                .map(|i| payload_block(seed * 40 + i, FILE_BLOCK))
                .collect()
        };
        let mut keys = Vec::new();
        for (seed, name) in [
            (0, "streamed"),
            (1, "copied"),
            (2, "unfinished"),
            (3, "removed"),
        ] {
            let key = replicate_readonly_core(&writer_store, &store, name, &file(seed)).await;
            keys.push(key);
        }
        let own = store
            .get(StoreGetOptions::name("video:published"))
            .await
            .expect("own core");
        for block in file(4) {
            own.append(&[block]).await.expect("append own");
        }
        let published = *own.key();
        own.close();
        writer_store.close().await;
        store.close().await;

        let used: Map<String, Value> = keys
            .iter()
            .map(|key| (hex_encode(key), json!(1_000)))
            .collect();
        std::fs::write(
            dir.path().join("cache-lru.json"),
            Value::Object(used).to_string(),
        )
        .expect("write lru");
        let media = Self {
            dir,
            streamed: keys[0],
            copied: keys[1],
            unfinished: keys[2],
            removed: keys[3],
            published,
        };

        let node = media.boot(None).await;
        let writer = node.status().await.writer;
        for (id, key) in [
            ("imdb:tt0000001", &media.copied),
            ("imdb:tt0000002", &media.removed),
            ("imdb:tt0000003", &media.published),
        ] {
            node.append(entry(id, key)).await.expect("announce");
        }
        let removed = format!("imdb:tt0000002/{writer}/{}:0", hex_encode(&media.removed));
        node.append(json!({ "type": "remove", "key": removed }))
            .await
            .expect("remove");
        node.close().await.expect("close node");

        let jobs = json!([
            { "jobId": "a", "status": "cancelled", "existing": entry("a", &media.streamed) },
            { "jobId": "b", "status": "announcing", "existing": entry("b", &media.unfinished) },
            { "jobId": "c", "status": "done", "announcedVerified": true,
              "announce": entry("c", &media.removed) }
        ]);
        media.write("jobs.json", &jobs.to_string());
        media.lose_list();
        media
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.dir.path().join(name), text).expect("write state file");
    }

    fn lose_list(&self) {
        for name in [LIST, LIST_BACKUP] {
            let path = self.dir.path().join(name);
            if path.exists() {
                std::fs::remove_file(path).expect("remove list");
            }
        }
    }

    fn listed(&self) -> Vec<String> {
        let text = std::fs::read_to_string(self.dir.path().join(LIST)).expect("the list exists");
        let mut keys: Vec<String> = serde_json::from_str(&text).expect("a list of keys");
        keys.sort();
        keys
    }

    /// Starts the device offline, in its own channel or as a member of another one.
    async fn boot(&self, joined: Option<[u8; 32]>) -> Arc<CoreNode> {
        let mut options = json!({
            "storage": self.dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
            "streamServer": false
        });
        if let Some(channel) = joined {
            options["tracker"] = json!(hex_encode(&channel));
            options["join"] = json!(true);
        }
        tokio::time::timeout(Duration::from_secs(60), create_node(options))
            .await
            .expect("the node starts in time")
            .expect("create_node")
    }

    /// Blocks left of streamed, copied, unfinished, removed, published.
    async fn left(&self, node: &CoreNode) -> [u64; 5] {
        let mut left = [0; 5];
        let files = [
            &self.streamed,
            &self.copied,
            &self.unfinished,
            &self.removed,
            &self.published,
        ];
        for (blocks, key) in left.iter_mut().zip(files) {
            *blocks = blocks_of(node, key).await;
        }
        left
    }
}

async fn blocks_of(node: &CoreNode, key: &[u8; 32]) -> u64 {
    node.blob_core(&hex_encode(key))
        .await
        .expect("open core")
        .count_local(0, FILE_BLOCKS)
}

fn entry(id: &str, blobs: &[u8; 32]) -> Value {
    let size = FILE_BLOCKS * FILE_BLOCK as u64;
    json!({
        "type": "announce", "id": id, "title": "Sample", "sha256": "0".repeat(64), "size": size,
        "blobs": hex_encode(blobs),
        "blob": {
            "blockOffset": 0, "blockLength": FILE_BLOCKS, "byteOffset": 0, "byteLength": size
        }
    })
}

fn list_of(keys: &[&[u8; 32]]) -> String {
    let mut keys: Vec<String> = keys.iter().map(|key| hex_encode(*key)).collect();
    keys.sort();
    json!(keys).to_string()
}

#[derive(Clone, Copy, Debug)]
enum Cleanup {
    ClearCache,
    Automatic,
}

const BOTH: [Cleanup; 2] = [Cleanup::ClearCache, Cleanup::Automatic];

/// Runs one cleanup and returns the error that Clear Cache shows.
async fn clean(node: &CoreNode, how: Cleanup) -> Option<String> {
    match how {
        Cleanup::ClearCache => node
            .clear_cache(None, None)
            .await
            .err()
            .map(|error| error.to_string()),
        Cleanup::Automatic => {
            node.set_cache_max_bytes(1.0).await;
            node.enforce_cache_ceiling(None).await.expect("ceiling");
            None
        }
    }
}

/// Damages the list, runs each cleanup after a restart, and compares what is left.
async fn cleanup_leaves(damage: impl Fn(&Media), expected: [u64; 5]) {
    for how in BOTH {
        let media = Media::new().await;
        damage(&media);
        let node = media.boot(None).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, expected, "{how:?}");
        node.close().await.expect("close node");
        assert!(
            media.listed().contains(&hex_encode(&media.copied)),
            "{how:?} leaves a list that names the saved copy"
        );
    }
}

/// What stays when this device's own log and its saves are the only evidence.
const EVIDENCE: [u64; 5] = [0, ALL, ALL, 0, ALL];

#[tokio::test]
async fn an_intact_list_keeps_its_copy_and_streamed_cache_is_cleared() {
    cleanup_leaves(
        |media| media.write(LIST, &list_of(&[&media.copied])),
        [0, ALL, 0, 0, ALL],
    )
    .await;
}

#[tokio::test]
async fn a_missing_list_keeps_saved_files_and_streamed_cache_is_cleared() {
    cleanup_leaves(|_| {}, EVIDENCE).await;
}

// App test `kept-list-lost` (#1076): a damaged list stays lost. PearTube 0.5.0 wrote the list in
// place, so a kill or a full disk left an empty or cut file. A store without any trace of a list is
// a normal first update.

/// Both cleanups must delete nothing.
async fn refuses_cleanup(media: &Media, node: &CoreNode, when: &str) {
    clean(node, Cleanup::Automatic).await;
    assert_eq!(media.left(node).await, [ALL; 5], "{when}: limit");
    let error = clean(node, Cleanup::ClearCache).await;
    assert!(
        error.is_some_and(|text| text.contains("does not free space on this device")),
        "{when}: Clear Cache is refused"
    );
    assert_eq!(media.left(node).await, [ALL; 5], "{when}: nothing goes");
}

/// Starts the device twice: a restart must not make the list complete.
async fn stays_lost(media: &Media, what: &str) {
    for start in ["first start", "second start"] {
        let node = media.boot(None).await;
        refuses_cleanup(media, &node, &format!("{what}, {start}")).await;
        node.close().await.expect("close node");
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..300 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn a_damaged_list_stops_cleanup_also_after_a_restart() {
    for (what, content) in [
        ("an empty file", String::new()),
        ("half a file", "[\"{copied}\",\"{unfinished}".to_owned()),
        ("an object", "{}".to_owned()),
        ("a list of numbers", "[1]".to_owned()),
    ] {
        let media = Media::new().await;
        let content = content
            .replace("{copied}", &hex_encode(&media.copied))
            .replace("{unfinished}", &hex_encode(&media.unfinished[..15]));
        media.write(LIST, &content);
        stays_lost(&media, what).await;
        assert!(!media.dir.path().join(LIST).exists(), "{what}: no list");
    }
}

#[tokio::test]
async fn a_second_copy_alone_stops_cleanup_also_after_a_restart() {
    let media = Media::new().await;
    media.write(LIST_BACKUP, &list_of(&[&media.streamed]));
    stays_lost(&media, "a second copy alone").await;
}

#[tokio::test]
async fn no_trace_of_a_list_frees_streamed_media_at_each_start() {
    let media = Media::new().await;
    for start in ["first start", "second start"] {
        let node = media.boot(None).await;
        assert_eq!(clean(&node, Cleanup::ClearCache).await, None, "{start}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{start}");
        node.close().await.expect("close node");
    }
    let mut saved = [hex_encode(&media.copied), hex_encode(&media.unfinished)];
    saved.sort();
    assert_eq!(media.listed(), saved);
}

fn backup_list(media: &Media) -> Vec<String> {
    let text = std::fs::read_to_string(media.dir.path().join(LIST_BACKUP)).expect("second copy");
    let mut keys: Vec<String> = serde_json::from_str(&text).expect("a list of keys");
    keys.sort();
    keys
}

fn marker(media: &Media) -> Option<String> {
    std::fs::read_to_string(media.dir.path().join(LIST_MARKER)).ok()
}

#[tokio::test]
async fn a_save_and_a_removal_while_the_list_is_lost_survive_a_restart() {
    let media = Media::new().await;
    let cut = list_of(&[&media.copied, &media.unfinished]);
    media.write(LIST, cut.trim_end_matches(']'));
    let node = media.boot(None).await;
    // The removal comes first: the damaged file and this device's log still name that copy.
    node.keep_copy(&hex_encode(&media.copied), false)
        .expect("give the copy back");
    node.keep_copy(&hex_encode(&media.streamed), true)
        .expect("save the copy");
    until("the names of the lost list", || {
        marker(&media).as_deref() == Some("true\n")
    })
    .await;
    node.close().await.expect("close node");

    let mut saved = [hex_encode(&media.streamed), hex_encode(&media.unfinished)];
    saved.sort();
    for start in ["second start", "third start"] {
        let node = media.boot(None).await;
        refuses_cleanup(&media, &node, start).await;
        node.close().await.expect("close node");
        assert!(
            !media.dir.path().join(LIST).exists(),
            "{start}: the list does not read as complete"
        );
        assert_eq!(backup_list(&media), saved, "{start}");
    }
}

/// Removes, from this device's own channel log, the block that names the saved copy, and loses
/// the list. The gap is made by hand here.
async fn gap_in_the_log(media: &Media) {
    let node = media.boot(None).await;
    let writer = node.status().await.writer;
    let key: [u8; 32] = writer
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            let pair = std::str::from_utf8(pair).expect("hex");
            u8::from_str_radix(pair, 16).expect("hex")
        })
        .collect::<Vec<u8>>()
        .try_into()
        .expect("a key");
    let log = node
        .store()
        .get(StoreGetOptions {
            key: Some(key),
            ..Default::default()
        })
        .await
        .expect("own log");
    let copied = hex_encode(&media.copied);
    let mut gap = 0;
    for index in 1..log.length() {
        let options = hypercore::GetOptions {
            wait: false,
            ..Default::default()
        };
        let block = log.get(index, options).await.expect("read the log");
        if block.is_some_and(|block| String::from_utf8_lossy(&block).contains(&copied)) {
            gap = index;
        }
    }
    assert!(
        log.writable() && gap > 0,
        "the log names the copy after its first block"
    );
    log.clear(gap, gap + 1).await.expect("clear the block");
    assert!(!log.has(gap));
    log.close();
    node.close().await.expect("close node");
    media.lose_list();
}

#[tokio::test]
async fn a_damaged_list_and_a_gap_in_the_log_stay_lost_and_changes_are_saved() {
    let media = Media::new().await;
    gap_in_the_log(&media).await;
    media.write(LIST, &format!("[\"{}\"", hex_encode(&media.unfinished)));
    let node = media.boot(None).await;
    let error = clean(&node, Cleanup::ClearCache).await;
    assert!(
        error.is_some_and(|text| text.contains("does not free space on this device")),
        "the pass that rebuilds is refused too"
    );
    refuses_cleanup(&media, &node, "first start").await;
    node.keep_copy(&hex_encode(&media.streamed), true)
        .expect("save the copy");
    node.keep_copy(&hex_encode(&media.unfinished), false)
        .expect("give the copy back");
    node.close().await.expect("close node");

    let node = media.boot(None).await;
    refuses_cleanup(&media, &node, "second start").await;
    node.close().await.expect("close node");
    assert_eq!(backup_list(&media), [hex_encode(&media.streamed)]);
}

#[tokio::test]
async fn no_trace_of_a_list_and_a_gap_in_the_log_do_not_stop_cleanup() {
    let media = Media::new().await;
    gap_in_the_log(&media).await;
    for start in ["first start", "second start"] {
        let node = media.boot(None).await;
        assert_eq!(clean(&node, Cleanup::ClearCache).await, None, "{start}");
        assert_eq!(media.left(&node).await[0], 0, "{start}");
        node.close().await.expect("close node");
    }
}

#[tokio::test]
async fn a_save_in_the_first_moments_of_a_first_update_does_not_make_a_lost_list() {
    let media = Media::new().await;
    let node = media.boot(None).await;
    // No log and no job names this copy as saved.
    node.keep_copy(&hex_encode(&media.streamed), true)
        .expect("save the copy");
    assert_eq!(marker(&media), None);
    // This engine writes the save with the list, when the other names are found.
    until("the list", || media.dir.path().join(LIST).exists()).await;
    node.close().await.expect("close node");

    let node = media.boot(None).await;
    assert_eq!(clean(&node, Cleanup::ClearCache).await, None);
    assert_eq!(media.left(&node).await, [ALL, ALL, ALL, 0, ALL]);
    node.close().await.expect("close node");
}

/// Runs a script of `tests/js` with the app's modules and returns the JSON of its last line. It
/// needs the app's installed modules beside this repository.
fn app_script(script: &str, args: &[&std::ffi::OsStr]) -> Value {
    let output = std::process::Command::new("node")
        .arg(Path::new("tests/js").join(script))
        .args(args)
        .env(
            "PEARTUBE_APP",
            std::env::var("PEARTUBE_APP").unwrap_or_else(|_| {
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../peartube")
                    .to_string_lossy()
                    .into_owned()
            }),
        )
        .output()
        .expect("run node");
    assert!(
        output.status.success(),
        "{script} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(text.trim().lines().last().unwrap_or_default()).expect("JSON output")
}

/// The app and this engine open the same folder. The app found a damaged list and wrote the
/// marker and the second copy: this engine must read them as a lost list.
#[tokio::test]
async fn a_list_that_the_app_marked_as_lost_stays_lost_here() {
    let media = Media::new().await;
    let streamed = hex_encode(&media.streamed);
    let files = app_script(
        "kept-lost.mjs",
        &[media.dir.path().as_os_str(), streamed.as_ref()],
    );
    let files: Vec<&str> = files
        .as_array()
        .expect("file names")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        files.contains(&LIST_BACKUP) && files.contains(&LIST_MARKER) && !files.contains(&LIST),
        "the app left a second copy and the marker: {files:?}"
    );
    assert_eq!(marker(&media).as_deref(), Some("true\n"));

    stays_lost(&media, "the app's marker").await;
    assert_eq!(marker(&media).as_deref(), Some("true\n"));
    assert_eq!(backup_list(&media), [streamed]);
    assert!(!media.dir.path().join(LIST).exists());
}

#[tokio::test]
async fn a_kill_during_the_write_leaves_the_old_list_in_force() {
    cleanup_leaves(
        |media| {
            media.write(LIST, &list_of(&[&media.copied]));
            media.write("kept-copies.tmp", "[\"12");
        },
        [0, ALL, 0, 0, ALL],
    )
    .await;
}

#[tokio::test]
async fn saved_files_are_known_while_the_vault_is_locked() {
    for how in BOTH {
        let media = Media::new().await;
        let node = media.boot(None).await;
        node.setup_vault(json!({ "passphrase": "vault-pass", "iterations": 10_000 }))
            .await
            .expect("vault setup");
        node.close().await.expect("close node");
        media.lose_list();
        let node = media.boot(None).await;
        assert!(node.vault_status().await.locked);
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{how:?}");
        node.close().await.expect("close node");
    }
}

#[tokio::test]
async fn saved_files_are_known_in_a_new_channel_that_has_not_loaded() {
    for how in BOTH {
        let media = Media::new().await;
        let node = media.boot(Some(ANOTHER_CHANNEL)).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{how:?}");
        node.close().await.expect("close node");
    }
}

#[tokio::test]
async fn saved_files_are_known_after_an_account_move_was_cut_off() {
    for how in BOTH {
        let media = Media::new().await;
        let node = media.boot(Some(ANOTHER_CHANNEL)).await;
        // Dropped in the middle: the channel to move into never answers.
        let move_library = node.migrate_local_library(Default::default());
        drop(tokio::time::timeout(Duration::from_millis(500), move_library).await);
        node.close().await.expect("close node");
        media.lose_list();
        let node = media.boot(Some(ANOTHER_CHANNEL)).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{how:?}");
        node.close().await.expect("close node");
    }
}

/// Three ways in which the list cannot be written, and what happens to a save made then.
#[tokio::test]
async fn a_list_that_cannot_be_written_does_not_stop_cleanup_or_lose_a_save() {
    // 1. A whole list. `kept-copies.json` cannot be written: a folder is in the place of its temp
    // file `kept-copies.tmp`. The save is refused, so the caller knows that it is not saved.
    // Cleanup goes on with the list as it is, also after a restart.
    for how in BOTH {
        let media = Media::new().await;
        media.write(LIST, &list_of(&[&media.copied]));
        std::fs::create_dir(media.dir.path().join("kept-copies.tmp")).expect("block the temp file");
        for start in ["first start", "second start"] {
            let node = media.boot(None).await;
            assert!(
                node.keep_copy(&hex_encode(&media.streamed), true).is_err(),
                "{how:?}, {start}: the save is refused"
            );
            assert_eq!(clean(&node, how).await, None, "{how:?}, {start}");
            assert_eq!(
                media.left(&node).await,
                [0, ALL, 0, 0, ALL],
                "{how:?}, {start}: the copy on the list stays"
            );
            node.close().await.expect("close node");
            assert_eq!(media.listed(), [hex_encode(&media.copied)], "{start}");
        }
    }

    // 2. No list, a first update. `kept-copies.json` cannot be written in the same way. The save
    // is refused: nothing on disk would name it. Cleanup is not stopped.
    for how in BOTH {
        let media = Media::new().await;
        std::fs::create_dir(media.dir.path().join("kept-copies.tmp")).expect("block the temp file");
        let node = media.boot(None).await;
        assert!(
            node.keep_copy(&hex_encode(&media.streamed), true).is_err(),
            "{how:?}: a save that no file names is refused"
        );
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{how:?}");
        node.close().await.expect("close node");
    }
    // The first change gives back a copy that only the rebuild finds. The next start finds it
    // again, so the caller must know that the change is not stored.
    let media = Media::new().await;
    std::fs::create_dir(media.dir.path().join("kept-copies.tmp")).expect("block the temp file");
    let node = media.boot(None).await;
    assert!(
        node.keep_copy(&hex_encode(&media.copied), false).is_err(),
        "a removal that no file records is refused"
    );
    node.close().await.expect("close node");

    // 3. A folder is in the place of `kept-copies.json` itself: it cannot be read or written.
    // That is a trace of a list, so cleanup stops. The save goes to `kept-copies.json.bak`, and
    // it is there after a restart.
    let media = Media::new().await;
    std::fs::create_dir(media.dir.path().join(LIST)).expect("a folder in place of the list");
    let node = media.boot(None).await;
    node.keep_copy(&hex_encode(&media.streamed), true)
        .expect("save the copy");
    until("the names of the lost list", || {
        marker(&media).as_deref() == Some("true\n")
    })
    .await;
    node.close().await.expect("close node");
    for start in ["second start", "third start"] {
        let node = media.boot(None).await;
        assert!(
            backup_list(&media).contains(&hex_encode(&media.streamed)),
            "{start}: the second copy names the save"
        );
        refuses_cleanup(&media, &node, start).await;
        node.close().await.expect("close node");
    }
}

#[tokio::test]
async fn a_list_that_cannot_be_read_stops_cleanup_also_after_a_restart() {
    let media = Media::new().await;
    std::fs::create_dir(media.dir.path().join(LIST)).expect("a folder in place of the list");
    stays_lost(&media, "a folder in place of the list").await;
}

#[tokio::test]
async fn an_own_log_that_cannot_be_read_stops_every_cleanup() {
    let media = Media::new().await;
    let node = media.boot(None).await;
    let log = node
        .store()
        .get(StoreGetOptions::name("damaged-log"))
        .await
        .expect("log core");
    log.append(&[vec![200u8]]).await.expect("append garbage");
    log.set_user_data("referrer", Some(&ANOTHER_CHANNEL))
        .await
        .expect("name the channel");
    log.close();
    node.close().await.expect("close node");
    media.lose_list();

    let node = media.boot(None).await;
    clean(&node, Cleanup::Automatic).await;
    let error = clean(&node, Cleanup::ClearCache).await;
    assert!(
        error.is_some_and(|text| text.contains("deleted nothing")),
        "Clear Cache says that it deleted nothing"
    );
    assert_eq!(media.left(&node).await, [ALL; 5]);

    // A save is still accepted, as in the app, and the second copy names it after a restart.
    node.keep_copy(&hex_encode(&media.streamed), true)
        .expect("save the copy");
    node.close().await.expect("close node");
    let node = media.boot(None).await;
    assert!(
        backup_list(&media).contains(&hex_encode(&media.streamed)),
        "the second copy names the save"
    );
    // The log may be readable on the next try, so the message still says to try again.
    let error = clean(&node, Cleanup::ClearCache).await;
    assert!(
        error.is_some_and(|text| text.contains("Try again in a minute")),
        "after the save: Clear Cache is refused"
    );
    assert_eq!(media.left(&node).await, [ALL; 5], "after the save");
    node.close().await.expect("close node");
}

/// This device's own log cannot be read for a moment, and a save comes in that moment. Cleanup
/// works again as soon as the log can be read.
#[tokio::test]
async fn one_failed_read_of_the_log_does_not_keep_cleanup_off_after_a_save() {
    for restart in [false, true] {
        let media = Media::new().await;
        let node = media.boot(None).await;
        let log = node
            .store()
            .get(StoreGetOptions::name("damaged-log"))
            .await
            .expect("log core");
        log.append(&[vec![200u8]]).await.expect("append garbage");
        log.set_user_data("referrer", Some(&ANOTHER_CHANNEL))
            .await
            .expect("name the channel");
        log.close();
        node.close().await.expect("close node");
        media.lose_list();

        let mut node = media.boot(None).await;
        node.keep_copy(&hex_encode(&media.streamed), true)
            .expect("save the copy");
        if restart {
            node.close().await.expect("close node");
            node = media.boot(None).await;
        }
        let error = clean(&node, Cleanup::ClearCache).await;
        assert!(
            error.is_some_and(|text| text.contains("Try again in a minute")),
            "restart {restart}: refused while the log is unread"
        );
        assert_eq!(media.left(&node).await, [ALL; 5], "restart {restart}");

        // Without the name of a channel it is no log of this device.
        let log = node
            .store()
            .get(StoreGetOptions::name("damaged-log"))
            .await
            .expect("log core");
        log.set_user_data("referrer", None)
            .await
            .expect("take the name away");
        log.close();
        let error = clean(&node, Cleanup::ClearCache).await;
        assert_eq!(error, None, "restart {restart}: the log can be read");
        assert_eq!(
            media.left(&node).await,
            [ALL, ALL, ALL, 0, ALL],
            "restart {restart}: the save stays and streamed media goes"
        );
        assert_eq!(marker(&media), None);
        node.close().await.expect("close node");
    }
}

/// A first update without a list, in its first moments: the save is on disk when the call
/// returns, and the file stays after a restart.
#[tokio::test]
async fn a_save_in_the_first_moments_of_a_first_update_is_named_at_once() {
    for how in BOTH {
        let media = Media::new().await;
        let node = media.boot(None).await;
        node.keep_copy(&hex_encode(&media.streamed), true)
            .expect("save the copy");
        let list = std::fs::read_to_string(media.dir.path().join(LIST)).unwrap_or_default();
        assert!(
            list.contains(&hex_encode(&media.streamed)),
            "{how:?}: the list names the save when the call returns: {list:?}"
        );
        node.close().await.expect("close node");
        let node = media.boot(None).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(
            media.left(&node).await,
            [ALL, ALL, ALL, 0, ALL],
            "{how:?}: the save stays after a restart"
        );
        node.close().await.expect("close node");
    }
}

// App test `former-channel-log` (#1076): the channel log of PearTube 0.4.42 does not name its
// channel, and an update does not add the name.

/// A core of this device that has no name of a channel.
#[derive(Clone, Copy, Debug)]
enum Former {
    /// The core "local" of the namespace "tracker": the log of PearTube 0.4.42.
    Local,
    /// The same core, with the mark that Autobee puts on a log it made without a key.
    LocalMarked,
    /// A core made from a key pair: the store has no name for it.
    Keyed,
}

/// One block of a channel log, as Autobee writes it.
fn log_block(value: &Value) -> Vec<u8> {
    let options = autobee::encoding::ValueOptions::default();
    autobee::encoding::encode_value(value.to_string().into_bytes().into(), &options).to_vec()
}

/// Writes the blocks to such a core while the device runs, stops the device and loses the list.
/// `blocks` gets the key of the core.
async fn write_former_core(media: &Media, how: Former, blocks: impl FnOnce(&str) -> Vec<Vec<u8>>) {
    let node = media.boot(None).await;
    let tracker = node.store().namespace("tracker");
    let options = match how {
        Former::Local | Former::LocalMarked => StoreGetOptions::name("local"),
        Former::Keyed => StoreGetOptions {
            key_pair: Some(tracker.create_key_pair("no-name")),
            ..Default::default()
        },
    };
    let core = tracker.get(options).await.expect("former core");
    let writer = hex_encode(core.key());
    core.append(&blocks(&writer)).await.expect("append blocks");
    if matches!(how, Former::LocalMarked) {
        let key = *core.key();
        core.set_user_data("autobee/local", Some(&key))
            .await
            .expect("mark the log");
    }
    core.close();
    node.close().await.expect("close node");
    media.lose_list();
}

/// The former channel listed the file that is otherwise only streamed cache.
fn former_entries(media: &Media) -> Vec<Value> {
    vec![
        json!({ "type": "init" }),
        entry("imdb:tt0000009", &media.streamed),
    ]
}

async fn stops_both_cleanups(media: &Media, what: &str) {
    let node = media.boot(None).await;
    clean(&node, Cleanup::Automatic).await;
    let error = clean(&node, Cleanup::ClearCache).await;
    assert!(
        error.is_some_and(|text| text.contains("deleted nothing")),
        "{what}: Clear Cache says that it deleted nothing"
    );
    assert_eq!(media.left(&node).await, [ALL; 5], "{what}");
    node.close().await.expect("close node");
}

/// The rebuild tells a log from media by the name that the store has for each core. A device
/// that moves from the app's engine has the names that the app wrote. This test needs the app's
/// installed modules beside this repository.
#[tokio::test]
async fn the_store_reads_the_core_names_that_the_app_wrote() {
    let dir = tempfile::tempdir().expect("tempdir");
    let made = app_script("alias-store.mjs", &[dir.path().as_os_str()]);
    let store = Corestore::open(dir.path()).expect("open the app's store");
    let names: Vec<(String, String)> = store
        .storage()
        .aliases()
        .expect("read the names")
        .into_iter()
        .map(|(alias, discovery_key)| (alias.name, hex_encode(&discovery_key)))
        .collect();
    store.close().await;
    for (name, label) in [("local", "local"), ("video:sample", "media")] {
        let key = made[label].as_str().expect("a key").to_owned();
        assert!(
            names.contains(&(name.to_owned(), key)),
            "the store names the core {name}: {names:?}"
        );
    }
}

#[tokio::test]
async fn a_former_log_without_a_channel_name_gives_the_list_back() {
    for how in BOTH {
        let media = Media::new().await;
        let entries = former_entries(&media);
        write_former_core(&media, Former::Local, |_| {
            entries.iter().map(log_block).collect()
        })
        .await;
        let node = media.boot(None).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(
            media.left(&node).await,
            [ALL, ALL, ALL, 0, ALL],
            "{how:?} keeps the file of the former channel and this device's own media"
        );
        node.close().await.expect("close node");
        assert!(
            media.listed().contains(&hex_encode(&media.streamed)),
            "{how:?} leaves a list that names the file of the former channel"
        );
    }
}

#[tokio::test]
async fn a_file_that_the_former_channel_removed_is_not_kept() {
    for how in BOTH {
        let media = Media::new().await;
        let mut entries = former_entries(&media);
        write_former_core(&media, Former::Local, |writer| {
            let key = format!("imdb:tt0000009/{writer}/{}:0", hex_encode(&media.streamed));
            entries.push(json!({ "type": "remove", "key": key }));
            entries.iter().map(log_block).collect()
        })
        .await;
        let node = media.boot(None).await;
        assert_eq!(clean(&node, how).await, None, "{how:?}");
        assert_eq!(media.left(&node).await, EVIDENCE, "{how:?}");
        node.close().await.expect("close node");
    }
}

#[tokio::test]
async fn a_former_log_that_cannot_be_read_stops_both_cleanups() {
    let media = Media::new().await;
    write_former_core(&media, Former::Local, |_| vec![vec![200u8; 200]; 2]).await;
    stops_both_cleanups(&media, "a log that cannot be read").await;
}

#[tokio::test]
async fn a_former_log_with_entries_of_an_unknown_kind_stops_both_cleanups() {
    for how in [Former::Local, Former::LocalMarked] {
        let media = Media::new().await;
        write_former_core(&media, how, |_| {
            [json!("unknown"), json!("kind")]
                .iter()
                .map(log_block)
                .collect()
        })
        .await;
        stops_both_cleanups(&media, &format!("{how:?}")).await;
    }
}

#[tokio::test]
async fn a_core_of_this_device_without_any_name_stops_both_cleanups() {
    let media = Media::new().await;
    write_former_core(&media, Former::Keyed, |_| vec![vec![200u8; 200]; 2]).await;
    stops_both_cleanups(&media, "a core without any name").await;
}

#[tokio::test]
async fn the_first_cleanup_pass_makes_a_missing_list_also_under_the_limit() {
    let media = Media::new().await;
    let node = media.boot(None).await;
    node.set_cache_max_bytes((1u64 << 40) as f64).await;
    node.enforce_cache_ceiling(None).await.expect("ceiling");
    node.close().await.expect("close node");
    let mut expected = [hex_encode(&media.copied), hex_encode(&media.unfinished)];
    expected.sort();
    assert_eq!(media.listed(), expected);
}

#[tokio::test]
async fn playback_trims_a_streamed_file_and_never_a_saved_one() {
    let media = Media::new().await;
    let node = media.boot(None).await;
    for key in [&media.streamed, &media.copied] {
        // Playback sits at the start of the file and drops what is far ahead of it.
        blocks_of(&node, key).await;
        let blob = Blob {
            block_offset: 0,
            block_length: FILE_BLOCKS,
            byte_offset: 0,
            byte_length: FILE_BLOCKS * 1024 * 1024,
            extra: Map::new(),
        };
        let ahead = json!({ "playheadByte": 0, "keepBehindBytes": 0, "keepAheadBytes": 1 });
        node.evict_behind(&hex_encode(key), blob, ahead)
            .await
            .expect("trim");
    }
    assert!(blocks_of(&node, &media.streamed).await < ALL);
    assert_eq!(blocks_of(&node, &media.copied).await, ALL);
    node.close().await.expect("close node");
}

#[tokio::test]
async fn a_new_device_starts_with_a_written_empty_list() {
    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("default");
    let node = create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");
    let list = std::fs::read_to_string(storage.join(LIST));
    node.close().await.expect("close node");
    // The app ends the file with a line feed.
    assert_eq!(list.expect("the list exists"), "[]\n");
}
