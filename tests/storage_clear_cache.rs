//! Falsifiable regression and on-disk reclamation tests for P1 storage accounting,
//! orphan adoption, cold-boot LRU hydration, Tier 1 pins, storageBreakdown, 5 GB cap floor,
//! legacy reclaim, and Clear Cache disk compaction.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::GetOptions;
use hypercore::storage::StoreOptions;
use peartube_native::app_settings::{MIN_CACHE_GB, normalize_app_settings};
use peartube_native::node::Node;
use peartube_native::node::api::{Announce, Blob, PutMeta, SearchOptions, StorageBreakdownOptions};
use peartube_native::node::blobs::{
    BlobHost, Blobs, ChannelView, Compact, ContentSwarm, SendFuture, ViewEntries,
};
use peartube_native::node::core::create_node;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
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
    let key = replicate_unflushed(writer_store, reader_store, name, blocks).await;
    reader_store.store().flush().expect("flush reader");
    key
}

/// [`replicate_readonly_core`] without the flush, so the next core's blocks land in the same
/// `.blob` file.
async fn replicate_unflushed(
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
    fn stop_announcing(&self, _key: [u8; 32]) {}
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

// RocksDB rotates its info log at each open and never deletes the old ones: a Pixel 5a held 68 of them (41 MB)
// after Clear Cache. A full clear deletes them; the live `LOG` and other files stay.
#[tokio::test]
async fn clear_cache_deletes_rotated_info_logs_of_both_stores() {
    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("node");
    let node = create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");

    let mut old_logs = Vec::new();
    for store in ["corestore", "account-store"] {
        let db = storage.join(store).join("db");
        std::fs::create_dir_all(&db).expect("mkdir db");
        for stamp in ["1700000000000001", "1700000000000002"] {
            let path = db.join(format!("LOG.old.{stamp}"));
            std::fs::write(&path, payload_block(9, 16 * 1024)).expect("write old log");
            old_logs.push(path);
        }
    }
    let keep = storage.join("corestore").join("db").join("LOG.old.notes");
    std::fs::write(&keep, b"not a log").expect("write keep");

    node.clear_cache(None, None).await.expect("clear_cache");
    for path in &old_logs {
        assert!(
            !path.exists(),
            "rotated info log {} deleted",
            path.display()
        );
    }
    assert!(keep.exists(), "a file that only looks like a log stays");

    node.close().await.expect("close node");
}

fn blob_file_bytes(storage_dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(storage_dir.join("corestore").join("db")) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().ends_with(".blob"))
        .filter_map(|e| e.metadata().ok())
        .map(|m| m.len())
        .sum()
}

fn blocks_sha256(blocks: &[Vec<u8>]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    for block in blocks {
        hasher.update(block);
    }
    hasher.finalize().to_vec()
}

// A Pixel 5a kept 213 MB of dead space in a 268 MB `.blob` file after Clear Cache: the file also held saved
// media, and with kept media on the device the clear's compaction did not copy live blobs out. Routine
// compaction here already copies out a file at least half dead, or all files once a quarter of all blob bytes
// is dead, so the film shares a file it leaves under half dead, next to older kept media.
#[tokio::test]
async fn clear_cache_frees_dead_blob_space_in_a_file_that_also_holds_kept_media() {
    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("node");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(&storage);

    // Older kept media in its own wholly live `.blob` file. It keeps the dead share of all blob bytes under
    // the engine's 25% garbage trigger, as a phone full of saved media does.
    let kept_old: Vec<Vec<u8>> = (0..32u8).map(|i| payload_block(i + 100, BLOCK)).collect();
    let kept_old_key = replicate_readonly_core(&writer_store, &store, "kept-old", &kept_old).await;
    writer_store.store().flush().expect("flush writer");
    // One flush: the cached film's blocks and a kept film's blocks share one `.blob` file, 3 of 7 MiB dead
    // after the clear.
    let cached: Vec<Vec<u8>> = (0..6u8).map(|i| payload_block(i + 40, BLOCK)).collect();
    let kept_new: Vec<Vec<u8>> = (0..8u8).map(|i| payload_block(i + 200, BLOCK)).collect();
    let cached_key = replicate_unflushed(&writer_store, &store, "cached-film", &cached).await;
    let kept_new_key = replicate_unflushed(&writer_store, &store, "kept-new", &kept_new).await;
    store.store().flush().expect("flush store");
    writer_store.close().await;
    store.close().await;
    std::fs::write(
        storage.join("cache-lru.json"),
        json!({ hex_encode(&cached_key): 1_000_000u64 }).to_string(),
    )
    .expect("write cache-lru.json");
    std::fs::write(
        storage.join("kept-copies.json"),
        json!([hex_encode(&kept_old_key), hex_encode(&kept_new_key)]).to_string(),
    )
    .expect("write kept-copies.json");
    let kept_bytes = ((kept_old.len() + kept_new.len()) * BLOCK) as u64;
    let dead_bytes = (cached.len() * BLOCK) as u64;
    let before = blob_file_bytes(&storage);
    assert!(
        before >= kept_bytes + dead_bytes,
        "all three films on disk ({before})"
    );

    let node = create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node");
    // A cast below the streaming reserve keeps no file, but cannot afford to copy live blobs.
    use peartube_native::cast::adapters::NodePeer;
    use peartube_native::cast::traits::{CastPeer, ClearCacheOptions};
    let receiver = NodePeer::new(node.clone());
    receiver.clear_cache(ClearCacheOptions::default()).await;
    let cached_core = node
        .blob_core(&hex_encode(&cached_key))
        .await
        .expect("cache");
    assert_eq!(
        cached_core.count_local(0, cached.len() as u64),
        0,
        "the cast evicted the cached blocks"
    );
    assert!(
        blob_file_bytes(&storage) >= kept_bytes + dead_bytes,
        "low-disk cast must not relocate live blobs"
    );
    drop(cached_core);
    drop(receiver);
    node.clear_cache(None, None).await.expect("clear_cache");
    node.close().await.expect("close node");

    let left = blob_file_bytes(&storage);
    assert!(
        left < kept_bytes + dead_bytes / 4,
        "Clear Cache freed the dead blob space ({left} of {before} left)"
    );

    let store = open_disk_store(&storage);
    for (key, blocks) in [(kept_old_key, &kept_old), (kept_new_key, &kept_new)] {
        let session = store
            .get(StoreGetOptions::key(key))
            .await
            .expect("open kept film");
        assert_eq!(session.length(), blocks.len() as u64, "kept film length");
        let mut read = Sha256::new();
        for index in 0..session.length() {
            let block = session
                .get(index, GetOptions::default())
                .await
                .expect("read kept block")
                .expect("kept block on disk");
            read.update(&block);
        }
        session.close();
        assert_eq!(
            read.finalize().to_vec(),
            blocks_sha256(blocks),
            "kept film {} reads back whole",
            hex_encode(&key)
        );
    }
    store.close().await;
}

/// A peer store linked to `store` over an in-memory stream; `destroy` cuts the link.
fn link(store: &Corestore, peer: &Corestore) -> (protomux::Mux, protomux::Mux) {
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(256);
    let handshake = Some([9u8; 64]);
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
    store.replicate(&ma);
    peer.replicate(&mb);
    (ma, mb)
}

fn unlink((ma, mb): (protomux::Mux, protomux::Mux)) {
    ma.destroy();
    mb.destroy();
}

async fn removal_node(storage: &Path) -> Arc<peartube_native::node::core::CoreNode> {
    create_node(json!({
        "storage": storage,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("create_node")
}

struct RemovalRow {
    name: &'static str,
    alias: bool,
    include: &'static [&'static str],
    replay_blocks: u64,
    restart: bool,
    only_copy: &'static [&'static str],
    shared: &'static [(&'static str, &'static [&'static str])],
    local: &'static [(&'static str, bool)],
    advertised: bool,
}

/// Remove all saved media frees this device only. A file it frees must not take an unticked
/// entry's only copy with it, must stop being advertised so a play finds the peers that hold it,
/// and must not come back as this device's own from a few replayed blocks after a restart.
fn removal_rows() -> [RemovalRow; 5] {
    [
        RemovalRow {
            name: "shared file, one entry ticked",
            alias: true,
            include: &["film"],
            replay_blocks: 0,
            restart: false,
            only_copy: &["Alias"],
            shared: &[("Film", &["Alias"])],
            local: &[("film", true), ("alias", true)],
            advertised: true,
        },
        RemovalRow {
            name: "shared file, both entries ticked",
            alias: true,
            include: &["film", "alias"],
            replay_blocks: 0,
            restart: false,
            only_copy: &[],
            shared: &[],
            local: &[("film", false), ("alias", false)],
            advertised: false,
        },
        RemovalRow {
            name: "removed, then a partial replay, then a restart",
            alias: false,
            include: &["film"],
            replay_blocks: 2,
            restart: true,
            only_copy: &[],
            shared: &[],
            local: &[("film", false)],
            advertised: false,
        },
        RemovalRow {
            name: "removed, then played again from a peer",
            alias: false,
            include: &["film"],
            replay_blocks: 0,
            restart: false,
            only_copy: &[],
            shared: &[],
            local: &[("film", false)],
            advertised: false,
        },
        RemovalRow {
            name: "owned only copy, not ticked",
            alias: false,
            include: &[],
            replay_blocks: 0,
            restart: false,
            only_copy: &["Film"],
            shared: &[],
            local: &[("film", true)],
            advertised: true,
        },
    ]
}

async fn removal_row(index: usize) {
    let row = removal_rows().into_iter().nth(index).expect("row");
    {
        let name = row.name;
        let root = tempfile::tempdir().expect("root");
        let storage = root.path().join("node");
        let peer = Corestore::open(&root.path().join("peer")).expect("peer store");
        let mut node = removal_node(&storage).await;

        let film_blocks: Vec<Vec<u8>> = (0..3u8).map(|i| payload_block(i + 11, BLOCK)).collect();
        let bytes = film_blocks.concat();
        let published = node
            .publish(
                PutMeta {
                    id: "imdb:tt7700021".into(),
                    title: "Film".into(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: Some(Some(bytes.len() as u64)),
                    extra: Map::new(),
                },
                peartube_native::node::core::NodeSource::bytes(bytes.clone()),
            )
            .await
            .expect("publish");
        let film = published.announce;
        let mut keys = HashMap::from([("film", published.key.clone())]);
        if row.alias {
            let mut alias = serde_json::to_value(&film).expect("announce json");
            alias["id"] = json!("imdb:tt7700022");
            alias["title"] = json!("Alias");
            let listed = node.publish_channel(alias, None).await.expect("alias");
            keys.insert("alias", listed.key);
        }
        let blob_key: [u8; 32] = node
            .blob_core(&film.blobs)
            .await
            .expect("core")
            .key()
            .to_owned();
        let end = film.blob.block_offset + film.blob.block_length;
        assert!(
            node.net().content_topics().contains(&blob_key),
            "{name}: the published file is advertised"
        );

        // The peer's whole copy.
        let pipe = link(node.store(), &peer);
        let copy = peer
            .get(StoreGetOptions::key(blob_key))
            .await
            .expect("peer core");
        tokio::time::timeout(Duration::from_secs(15), async {
            copy.update(Some(Duration::from_secs(10)))
                .await
                .expect("peer update");
            copy.download(0, Some(end), true)
                .await
                .expect("peer download");
        })
        .await
        .expect("peer copy timed out");
        assert_eq!(copy.count_local(0, end), end, "{name}: the peer holds it");
        unlink(pipe);

        let include: Vec<String> = row.include.iter().map(|k| keys[k].clone()).collect();
        let res = node.remove_saved_media(include).await.expect("remove");
        let mut only_copy: Vec<&str> = res.only_copy.iter().map(|r| r.title.as_str()).collect();
        only_copy.sort_unstable();
        assert_eq!(only_copy, row.only_copy, "{name}: kept as the only copy");

        if row.replay_blocks > 0 {
            let pipe = link(node.store(), &peer);
            let core = node
                .store()
                .get(StoreGetOptions::key(blob_key))
                .await
                .expect("core");
            tokio::time::timeout(Duration::from_secs(15), async {
                core.download(0, Some(row.replay_blocks), true)
                    .await
                    .expect("replay download");
            })
            .await
            .expect("replay timed out");
            assert_eq!(
                core.count_local(0, end),
                row.replay_blocks,
                "{name}: the replay fetched the first blocks"
            );
            core.close();
            unlink(pipe);
        }
        if row.restart {
            node.close().await.expect("close");
            node = removal_node(&storage).await;
        }

        let listed = node
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        for (entry, local) in row.local {
            let shown = listed
                .iter()
                .find(|r| r.key == keys[entry])
                .unwrap_or_else(|| panic!("{name}: {entry} is still listed"));
            assert_eq!(shown.local, *local, "{name}: {entry} saved here");
        }
        assert_eq!(
            node.net().content_topics().contains(&blob_key),
            row.advertised,
            "{name}: advertised as held here"
        );

        if row.restart {
            // The replayed blocks are cache: Clear Cache frees them.
            node.clear_cache(None, None).await.expect("clear cache");
            let core = node.blob_core(&film.blobs).await.expect("core");
            assert_eq!(
                core.count_local(0, end),
                0,
                "{name}: Clear Cache freed the replayed blocks"
            );
        } else {
            // It plays, from this device or from the peer.
            let pipe = link(node.store(), &peer);
            let core = node.blob_core(&film.blobs).await.expect("core");
            let mut read = Vec::with_capacity(bytes.len());
            tokio::time::timeout(Duration::from_secs(15), async {
                for index in film.blob.block_offset..end {
                    let block = core
                        .get(index, GetOptions::default())
                        .await
                        .expect("read block")
                        .expect("block");
                    read.extend_from_slice(&block);
                }
            })
            .await
            .expect("play timed out");
            assert_eq!(
                Sha256::digest(&read).to_vec(),
                Sha256::digest(&bytes).to_vec(),
                "{name}: the film plays whole"
            );
            if !row
                .local
                .iter()
                .any(|(entry, local)| *entry == "film" && *local)
            {
                assert!(
                    !node.net().content_topics().contains(&blob_key),
                    "{name}: a replay does not advertise it again"
                );
                let again = node
                    .search(None, SearchOptions::default())
                    .await
                    .expect("search");
                let film_row = again.iter().find(|r| r.key == keys["film"]).expect("film");
                assert!(!film_row.local, "{name}: a replay does not save it again");
            }
            unlink(pipe);
        }

        // The UI asks again about a ticked entry whose file another entry still plays from.
        let shared: Vec<(&str, Vec<&str>)> = res
            .shared
            .iter()
            .map(|r| {
                (
                    r.title.as_str(),
                    r.shared_with.iter().map(String::as_str).collect(),
                )
            })
            .collect();
        let expected: Vec<(&str, Vec<&str>)> = row
            .shared
            .iter()
            .map(|(t, with)| (*t, with.to_vec()))
            .collect();
        assert_eq!(
            shared, expected,
            "{name}: kept because another entry plays from the file"
        );
        node.close().await.expect("close");
        peer.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_shared_file_one_entry_ticked() {
    removal_row(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_shared_file_both_entries_ticked() {
    removal_row(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_partial_replay_then_restart() {
    removal_row(2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_played_again_from_a_peer() {
    removal_row(3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_owned_only_copy() {
    removal_row(4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_legacy_slot_repin_and_replay_from_peer() {
    use http_body_util::{BodyExt, Empty};
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    let root = tempfile::tempdir().unwrap();
    let node = removal_node(&root.path().join("node")).await;
    node.ensure_blob_server().await.unwrap();
    let slot = node
        .store()
        .get(StoreGetOptions::name("blobs"))
        .await
        .unwrap();
    let key = *slot.key();
    let bytes = payload_block(13, 3 * 65536);
    let retained = payload_block(28, 2 * BLOCK);
    let mut films = Vec::new();
    for (id, data, bs) in [
        ("imdb:tt0088763", &bytes, 65536),
        ("imdb:tt0133093", &retained, BLOCK),
    ] {
        let span = hyperblobs::Blobs::new(slot.core().clone(), bs)
            .put(data)
            .await
            .unwrap();
        films.push(
            node.publish_channel(
                json!({
                    "type":"announce","id":id,"title":id,"size":data.len(),
                    "sha256":hex_encode(&Sha256::digest(data)),"blobs":hex_encode(&key),
                    "blob":{"blockOffset":span.block_offset,"blockLength":span.block_length,
                    "byteOffset":span.byte_offset,"byteLength":span.byte_length}
                }),
                None,
            )
            .await
            .unwrap(),
        );
    }
    let [a, b]: [_; 2] = films.try_into().unwrap();
    let peer = Corestore::open(&root.path().join("peer")).unwrap();
    let pipe = link(node.store(), &peer);
    let copy = peer.get(StoreGetOptions::key(key)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        copy.update(Some(Duration::from_secs(5))).await.unwrap();
        copy.download(0, Some(3), true).await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(copy.count_local(0, 3), 3);
    unlink(pipe);
    let play = |url: String| async move {
        let client = Client::builder(TokioExecutor::new()).build_http::<Empty<bytes::Bytes>>();
        let response = client.get(url.parse().unwrap()).await.unwrap();
        assert!(response.status().is_success());
        response.into_body().collect().await.unwrap().to_bytes()
    };
    node.remove_saved_media(vec![a.key.clone()]).await.unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    assert_eq!(node.held_bytes(&a.announce).await, 0);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), play(b.stream_url.clone()))
            .await
            .unwrap()
            .as_ref(),
        retained.as_slice()
    );
    node.pin(&a.key, true).await.unwrap();
    assert_eq!(
        node.held_bytes(&a.announce).await,
        0,
        "pin intent is not local media"
    );
    let lookup = tokio::time::timeout(Duration::from_secs(2), async {
        while !node.net().lookup_topics().contains(&key) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        lookup.is_ok() && !node.net().content_topics().contains(&key),
        "pin looks up the missing span instead of offering the slot"
    );
    node.remove_saved_media(vec![]).await.unwrap();
    node.pin(&a.key, true).await.unwrap();
    let pipe = link(node.store(), &peer);
    tokio::time::timeout(Duration::from_secs(10), async {
        while slot.count_local(0, 3) != 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pin downloads without playback");
    unlink(pipe);
    node.remove_saved_media(vec![]).await.unwrap();
    assert_eq!(
        slot.count_local(0, 3),
        3,
        "a fully restored film needs fresh consent"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), play(a.stream_url.clone()))
            .await
            .unwrap()
            .as_ref(),
        bytes.as_slice()
    );
    node.remove_saved_media(vec![a.key.clone()]).await.unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    let pipe = link(node.store(), &peer);
    let actual = tokio::time::timeout(Duration::from_secs(10), play(a.stream_url))
        .await
        .expect("replay without a pin");
    assert_eq!(actual.as_ref(), bytes.as_slice());
    assert_eq!(slot.count_local(3, 5), 2, "retained span survives replay");
    unlink(pipe);
    node.close().await.unwrap();
    peer.close().await;
}

async fn legacy_film(
    node: &peartube_native::node::core::CoreNode,
    name: &str,
    id: &str,
    data: &[u8],
) -> peartube_native::node::api::Published {
    let core = node.store().get(StoreGetOptions::name(name)).await.unwrap();
    let blob = hyperblobs::Blobs::new(core.core().clone(), 65536)
        .put(data)
        .await
        .unwrap();
    node.publish_channel(json!({"type":"announce","id":id,"title":id,"size":data.len(),
        "sha256":hex_encode(&Sha256::digest(data)),"blobs":hex_encode(core.key()),
        "blob":{"blockOffset":blob.block_offset,"blockLength":blob.block_length,"byteOffset":blob.byte_offset,"byteLength":blob.byte_length}}),None).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_recovery_migration_only_announces_complete_slots() {
    for removed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let storage = root.path();
        let guest =
            create_node(json!({"storage":storage,"guest":true,"bootstrap":["127.0.0.1:9"]}))
                .await
                .unwrap();
        let a = legacy_film(
            &guest,
            "blobs",
            "imdb:tt0088763",
            &payload_block(13, 3 * 65536),
        )
        .await;
        let b = legacy_film(&guest, "blobs", "imdb:tt0133093", &payload_block(28, 65536)).await;
        if removed {
            guest.remove_saved_media(vec![a.key]).await.unwrap();
        }
        guest.ensure_vault().await.unwrap();
        guest.close().await.unwrap();
        drop(guest);
        let node = create_node(
            json!({"storage":storage,"guest":false,"join":false,"bootstrap":["127.0.0.1:9"]}),
        )
        .await
        .unwrap();
        let migrated = node
            .migrate_local_library(Default::default())
            .await
            .unwrap();
        assert_eq!(
            migrated.zero_copy, 2,
            "both catalog entries survive migration"
        );
        let slot = node.blob_core(&b.announce.blobs).await.unwrap();
        assert_eq!(slot.count_local(3, 4), 1);
        assert_eq!(
            node.net().content_topics().contains(slot.key()),
            !removed,
            "same-store migration must not offer a partial slot"
        );
        node.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_recovery_duplicate_checks_the_alternate_before_offering() {
    let root = tempfile::tempdir().unwrap();
    let node = removal_node(root.path()).await;
    let data = payload_block(27, 3 * 65536);
    let slot = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let other = legacy_film(&node, "listed-copy", "imdb:tt0133093", &data).await;
    let listed = node
        .store()
        .get(StoreGetOptions::name("listed-copy"))
        .await
        .unwrap();
    listed.clear(0, 2).await.unwrap();
    node.search(None, SearchOptions::default()).await.unwrap();
    let alt = node.blob_core(&slot.announce.blobs).await.unwrap();
    let served = node.resolve_media_session(*listed.key()).await.unwrap();
    assert_eq!(
        served.key(),
        alt.key(),
        "the complete identical slot is usable"
    );
    served.close();
    node.remove_saved_media(vec![slot.key]).await.unwrap();
    assert_eq!(alt.count_local(0, 3), 0);
    let served = node.resolve_media_session(*listed.key()).await.unwrap();
    assert_eq!(served.key(), listed.key());
    assert!(
        !node.net().content_topics().contains(alt.key()),
        "the missing duplicate is not a server"
    );
    assert!(
        node.net().lookup_topics().contains(alt.key()),
        "the missing duplicate gets a lookup"
    );
    assert_eq!(hex_encode(listed.key()), other.announce.blobs);
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slot_ranges_protect_restored_cut_even_after_unpin() {
    check_slot_ranges(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slot_ranges_unrelated_pin_does_not_hold_replay() {
    check_slot_ranges(false).await;
}

async fn check_slot_ranges(cut: bool) {
    let dir = tempfile::tempdir().unwrap();
    let node = removal_node(&dir.path().join("node")).await;
    let data = payload_block(13, 3 * 65536);
    let retained = payload_block(57, 65536);
    let a = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let b = legacy_film(&node, "blobs", "imdb:tt0133093", &retained).await;
    let mut selected = vec![a.key.clone()];
    let excerpt = node
        .publish_channel(
            json!({"type":"announce","id":"imdb:tt7654444","title":"Cut","blobs":a.announce.blobs,
    "blob":{"blockOffset":1,"blockLength":2,"byteOffset":65536,"byteLength":131072},"size":131072,
    "sha256":hex_encode(&Sha256::digest(&data[65536..]))}),
            None,
        )
        .await
        .unwrap();
    selected.push(excerpt.key.clone());
    let slot = node.blob_core(&a.announce.blobs).await.unwrap();
    let peer = Corestore::open(&dir.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(3), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    node.remove_saved_media(selected).await.unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    if cut {
        node.pin(&excerpt.key, true).await.unwrap();
        let pipe = link(node.store(), &peer);
        tokio::time::timeout(Duration::from_secs(8), async {
            while slot.count_local(1, 3) != 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        unlink(pipe);
        node.pin(&excerpt.key, false).await.unwrap();
    } else {
        node.pin(&b.key, true).await.unwrap();
    }
    for mode in ["global", "entry", "automatic"] {
        if !cut {
            let pipe = link(node.store(), &peer);
            tokio::time::timeout(Duration::from_secs(8), slot.download(0, Some(1), true))
                .await
                .unwrap()
                .unwrap();
            unlink(pipe);
            assert_eq!(slot.count_local(0, 3), 1);
        }
        match mode {
            "global" => {
                node.clear_cache(None, None).await.unwrap();
            }
            "entry" => {
                node.clear_cache(Some(&a.key), None).await.unwrap();
            }
            _ => {
                node.set_cache_max_bytes(1.0).await;
                node.enforce_cache_ceiling(Some(&"ff".repeat(32)))
                    .await
                    .unwrap();
            }
        }
        assert_eq!(
            slot.count_local(0, 3),
            if cut { 2 } else { 0 },
            "{mode} clears only unprotected replay blocks"
        );
        assert_eq!(
            slot.core().get_local(3).unwrap().unwrap().as_ref(),
            retained.as_slice()
        );
        if cut {
            for i in 1..3 {
                assert_eq!(
                    slot.core().get_local(i).unwrap().unwrap().as_ref(),
                    &data[i as usize * 65536..(i as usize + 1) * 65536]
                );
            }
        }
    }
    node.close().await.unwrap();
    peer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_watch_survives_unpin_restart_and_explicit_remove() {
    use peartube_native::protocol::{BlobPointer, WatchEntry, format_watch_uri};
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("node");
    let node = removal_node(&dir).await;
    let data = payload_block(13, 3 * 65536);
    let film = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    let peer = Corestore::open(&root.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(3), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    node.remove_saved_media(vec![film.key.clone()])
        .await
        .unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    let uri = format_watch_uri(
        &WatchEntry {
            id: "imdb:tt7654444".into(),
            title: "Cut".into(),
            sha256: Some(hex_encode(&Sha256::digest(&data[65536..]))),
            blobs: film.announce.blobs.clone(),
            blob: Some(BlobPointer {
                block_offset: 1,
                block_length: 2,
                byte_offset: 65536,
                byte_length: 131072,
            }),
            synthetic: false,
        },
        "",
        "channel",
    );
    let peartube_native::node::api::OpenUri::Watch { entry } =
        node.open_uri(&uri, false).await.unwrap()
    else {
        panic!("watch")
    };
    node.pin(&entry.key, true).await.unwrap();
    node.remove_saved_media(vec![]).await.unwrap();
    let pipe = link(node.store(), &peer);
    // An independent transfer proves the peer is serving this slot again.
    tokio::time::timeout(Duration::from_secs(8), slot.download(0, Some(1), true))
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        slot.count_local(1, 3),
        0,
        "a canceled preview must not fetch Cut on reconnect"
    );
    node.clear_cache(Some(&film.key), None).await.unwrap();
    node.pin(&entry.key, true).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        while slot.count_local(1, 3) != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    unlink(pipe);
    assert_eq!(slot.count_local(0, 1), 0);
    node.remove_saved_media(vec![]).await.unwrap();
    assert_eq!(
        slot.count_local(1, 3),
        2,
        "the late watch did not inherit Film consent"
    );
    drop(slot);
    node.close().await.unwrap();
    drop(node);
    let node = removal_node(&dir).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    node.clear_cache(None, None).await.unwrap();
    for i in 1..3 {
        assert_eq!(
            slot.core().get_local(i).unwrap().unwrap().as_ref(),
            &data[i as usize * 65536..(i as usize + 1) * 65536]
        );
    }
    let peartube_native::node::api::OpenUri::Watch { entry } =
        node.open_uri(&uri, false).await.unwrap()
    else {
        panic!("watch")
    };
    node.remove_saved_media(vec![film.key, entry.key])
        .await
        .unwrap();
    assert_eq!(
        slot.count_local(0, 3),
        0,
        "fresh consent for all references removes the Cut"
    );
    node.close().await.unwrap();
    peer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_clear_cancels_only_one_preview_and_allows_a_new_one() {
    let root = tempfile::tempdir().unwrap();
    let node = removal_node(&root.path().join("node")).await;
    let data = payload_block(91, 3 * 65536);
    let other = payload_block(92, 2 * 65536);
    let film = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let cut = legacy_film(&node, "blobs", "imdb:tt0133093", &other).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    let peer = Corestore::open(&root.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(5), true))
        .await
        .unwrap()
        .unwrap();
    node.remove_saved_media(vec![film.key.clone(), cut.key.clone()])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), slot.download(1, Some(2), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    assert_eq!(slot.count_local(0, 5), 1);
    let op = serde_json::to_value(&film.announce).unwrap();
    node.warm(&op).await.unwrap();
    node.warm(&serde_json::to_value(&cut.announce).unwrap())
        .await
        .unwrap();
    node.clear_cache(Some(&film.key), None).await.unwrap();
    assert_eq!(slot.count_local(0, 5), 0);
    let pipe = link(node.store(), &peer);
    tokio::time::timeout(Duration::from_secs(8), async {
        while slot.count_local(3, 5) != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Cut on the same slot still has its independent warm request");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        slot.count_local(0, 3),
        0,
        "cleared Film must not reappear on reconnect"
    );
    node.warm(&op).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        while slot.count_local(0, 3) != 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("new Film preview must not be suppressed by a stale tag");
    unlink(pipe);
    for (start, bytes) in [(0, &data), (3, &other)] {
        for (offset, chunk) in bytes.chunks(65536).enumerate() {
            assert_eq!(
                slot.core()
                    .get_local(start + offset as u64)
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                chunk
            );
        }
    }
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_skipped_post_is_not_consent() {
    late_slot_post("skip").await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_failed_post_is_not_consent() {
    late_slot_post("fail").await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_new_post_keeps_replay() {
    late_slot_post("new").await
}
async fn late_slot_post(action: &str) {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("node");
    let node = removal_node(&dir).await;
    let data = payload_block(45, 3 * 65536);
    let film = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    let peer = Corestore::open(&root.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(3), true))
        .await
        .unwrap()
        .unwrap();
    node.remove_saved_media(vec![film.key.clone()])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), slot.download(1, Some(2), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    let mut op = serde_json::to_value(&film.announce).unwrap();
    match action {
        "fail" => {
            op["synthetic"] = json!("bad");
            assert!(node.append(op).await.is_err());
        }
        "skip" => {
            node.publish_channel(op, None).await.unwrap();
        }
        "new" => {
            op["id"] = json!("imdb:tt7654444");
            node.publish_channel(op, None).await.unwrap();
        }
        _ => unreachable!(),
    }
    assert_eq!(
        slot.core().get_local(1).unwrap().unwrap().as_ref(),
        &data[65536..131072]
    );
    drop(slot);
    node.close().await.unwrap();
    drop(node);
    let node = removal_node(&dir).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    node.clear_cache(None, None).await.unwrap();
    assert_eq!(
        slot.count_local(0, 3),
        u64::from(action == "new"),
        "only a landed new reference protects a replay"
    );
    if action == "new" {
        assert_eq!(
            slot.core().get_local(1).unwrap().unwrap().as_ref(),
            &data[65536..131072]
        );
    }
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_http_removal_cancels_only_the_selected_film() {
    check_slot_http_cancellation(true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_http_entry_clear_cancels_only_the_selected_film() {
    check_slot_http_cancellation(false).await;
}
async fn check_slot_http_cancellation(remove: bool) {
    use http_body_util::{BodyExt, Empty};
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    let dir = tempfile::tempdir().unwrap();
    let node = removal_node(&dir.path().join("node")).await;
    node.ensure_blob_server().await.unwrap();
    let data = payload_block(41, 3 * 65536);
    let other = payload_block(42, 3 * 65536);
    let film = legacy_film(&node, "blobs", "imdb:tt0088763", &data).await;
    let cut = legacy_film(&node, "blobs", "imdb:tt0133093", &other).await;
    let slot = node.blob_core(&film.announce.blobs).await.unwrap();
    let peer = Corestore::open(&dir.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    let wait = Duration::from_secs(8);
    copy.update(Some(wait)).await.unwrap();
    tokio::time::timeout(wait, copy.download(0, Some(6), true))
        .await
        .unwrap()
        .unwrap();
    node.remove_saved_media(vec![film.key.clone(), cut.key.clone()])
        .await
        .unwrap();
    // Restore the boundaries so both real responses send a prefix, then block offline.
    for block in [0, 2, 3, 5] {
        tokio::time::timeout(wait, slot.download(block, Some(block + 1), true))
            .await
            .unwrap()
            .unwrap();
    }
    unlink(pipe);
    let mut repost = serde_json::to_value(&cut.announce).unwrap();
    repost["id"] = json!("imdb:tt7654444");
    node.publish_channel(repost, None).await.unwrap();
    let client = Client::builder(TokioExecutor::new()).build_http::<Empty<bytes::Bytes>>();
    let open = |url: String| {
        let client = client.clone();
        async move {
            let response = tokio::time::timeout(wait, client.get(url.parse().unwrap()))
                .await
                .unwrap()
                .unwrap();
            assert!(response.status().is_success());
            let mut body = response.into_body();
            let first = tokio::time::timeout(wait, body.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            (first, body)
        }
    };
    let (prefix, body) = open(film.stream_url.clone()).await;
    let (neighbor, other_body) = open(cut.stream_url).await;
    assert_eq!(prefix.as_ref(), &data[..prefix.len()]);
    assert_eq!(neighbor.as_ref(), &other[..neighbor.len()]);
    assert_eq!(slot.count_local(0, 6), 4);
    let mut ending = tokio::spawn(async move { body.collect().await.is_err() });
    if remove {
        node.remove_saved_media(vec![film.key]).await.unwrap();
    } else {
        node.clear_cache(Some(&film.key), None).await.unwrap();
    }
    assert_eq!(slot.count_local(0, 3), 0);
    let stopped = tokio::time::timeout(Duration::from_secs(1), &mut ending).await;
    let pipe = link(node.store(), &peer);
    let tail = tokio::time::timeout(wait, other_body.collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    assert_eq!(
        tail.as_ref(),
        &other[neighbor.len()..],
        "the original neighboring response continues"
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        slot.count_local(0, 3),
        0,
        "an old HTTP reader restored removed blocks"
    );
    assert!(
        stopped
            .expect("the removed reader must stop offline")
            .unwrap()
    );
    let (head, body) = open(film.stream_url).await;
    let tail = tokio::time::timeout(wait, body.collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    assert_eq!(head.as_ref(), &data[..head.len()]);
    assert_eq!(
        tail.as_ref(),
        &data[head.len()..],
        "a fresh request can replay"
    );
    unlink(pipe);
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_remove_cancels_only_the_selected_reader() {
    use peartube_native::ipc_schema::peartube_ipc::MediaOpenReq;
    let dir = tempfile::tempdir().unwrap();
    let node = removal_node(dir.path()).await;
    let a = legacy_film(
        &node,
        "blobs",
        "imdb:tt0088763",
        &payload_block(41, 3 * 65536),
    )
    .await;
    let data = payload_block(42, 65536);
    let b = legacy_film(&node, "blobs", "imdb:tt0133093", &data).await;
    let slot = node.blob_core(&a.announce.blobs).await.unwrap();
    let media = Arc::new(peartube_native::media_session::MediaSessionManager::new());
    media.set_node(Some(node.clone()));
    let req = |key| MediaOpenReq {
        key,
        kind: "p2p".into(),
        purpose: "play".into(),
        blobs: String::new(),
        blob_spec: bytes::Bytes::new(),
    };
    let removed = media.open(req(a.key.clone())).await.unwrap();
    let retained = media.open(req(b.key)).await.unwrap();
    assert_eq!(media.active_count(), 2);
    node.remove_saved_media(vec![a.key]).await.unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    assert!(
        !media.close(removed.handle),
        "removed film cannot leave an offline reader waiting for deleted blocks"
    );
    assert!(
        media.close(retained.handle),
        "unrelated reader on the same slot is still open"
    );
    assert_eq!(slot.core().get_local(3).unwrap().unwrap().as_ref(), &data);
    media.set_node(None);
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_slot_clear_does_not_close_the_other_film() {
    let dir = tempfile::tempdir().unwrap();
    let node = removal_node(dir.path()).await;
    use http_body_util::{BodyExt, Empty};
    use hyper_util::{client::legacy::Client, rt::TokioExecutor};
    node.ensure_blob_server().await.unwrap();
    let a = legacy_film(
        &node,
        "blobs",
        "imdb:tt0088763",
        &payload_block(41, 3 * 65536),
    )
    .await;
    let data = payload_block(42, 65536);
    let b = legacy_film(&node, "blobs", "imdb:tt0133093", &data).await;
    let slot = node.blob_core(&a.announce.blobs).await.unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let peer = Corestore::open(peer_dir.path()).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(1), true))
        .await
        .unwrap()
        .unwrap();
    node.remove_saved_media(vec![a.key.clone()]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), slot.download(0, Some(1), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    node.pin(&b.key, true).await.unwrap();
    let media = std::sync::Arc::new(peartube_native::media_session::MediaSessionManager::new());
    media.set_node(Some(node.clone()));
    let opened = media
        .open(peartube_native::ipc_schema::peartube_ipc::MediaOpenReq {
            key: b.key.clone(),
            kind: "p2p".into(),
            purpose: "play".to_owned(),
            blobs: String::new(),
            blob_spec: bytes::Bytes::new(),
        })
        .await
        .unwrap();
    node.clear_cache(Some(&a.key), None).await.unwrap();
    assert_eq!(slot.count_local(0, 3), 0);
    assert_eq!(media.active_count(), 1, "unrelated reader must survive");
    node.clear_cache(None, None).await.unwrap();
    assert_eq!(
        media.active_count(),
        1,
        "a global cache clear must keep the same pinned reader"
    );
    let client = Client::builder(TokioExecutor::new()).build_http::<Empty<bytes::Bytes>>();
    let response = client.get(b.stream_url.parse().unwrap()).await.unwrap();
    assert!(response.status().is_success());
    assert_eq!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        data.as_slice()
    );
    assert!(media.close(opened.handle));
    media.set_node(None);
    node.close().await.unwrap();
    peer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_recovery_partial_replay_obeys_clear_restart_and_ceiling() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("node");
    let node = removal_node(&dir).await;
    let a = legacy_film(
        &node,
        "blobs",
        "imdb:tt0088763",
        &payload_block(11, 3 * 65536),
    )
    .await;
    let b = legacy_film(&node, "blobs", "imdb:tt0133093", &payload_block(12, 65536)).await;
    let slot = node.blob_core(&a.announce.blobs).await.unwrap();
    let peer = Corestore::open(&root.path().join("peer")).unwrap();
    let copy = peer.get(StoreGetOptions::key(*slot.key())).await.unwrap();
    let pipe = link(node.store(), &peer);
    copy.update(Some(Duration::from_secs(5))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), copy.download(0, Some(3), true))
        .await
        .unwrap()
        .unwrap();
    node.remove_saved_media(vec![a.key.clone()]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), slot.download(1, Some(2), true))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slot.count_local(0, 3), 1);
    unlink(pipe);
    drop(slot);
    node.close().await.unwrap();
    drop(node);
    let node = removal_node(&dir).await;
    let slot = node.blob_core(&b.announce.blobs).await.unwrap();
    assert_eq!(
        node.clear_cache(Some(&b.key), None)
            .await
            .unwrap()
            .cleared_bytes,
        0
    );
    assert_eq!(slot.count_local(0, 3), 1);
    let status = node.status().await;
    assert_eq!(status.cached_bytes, 65536);
    assert_eq!(status.blob_bytes, 65536, "saved bytes exclude the replay");
    let report = node
        .storage_breakdown(StorageBreakdownOptions::default())
        .await;
    assert_eq!(report["summary"]["ownedBytes"], 65536);
    assert_eq!(report["summary"]["cachedCatalogBytes"], 65536);
    node.clear_cache(None, None).await.unwrap();
    assert_eq!(
        slot.count_local(0, 3),
        0,
        "clear after restart frees only the partial replay"
    );
    let status = node.status().await;
    assert_eq!((status.blob_bytes, status.cached_bytes), (65536, 0));
    let report = node
        .storage_breakdown(StorageBreakdownOptions::default())
        .await;
    assert_eq!(report["summary"]["ownedBytes"], 65536);
    assert_eq!(report["summary"]["cachedCatalogBytes"], 0);
    for entry_only in [true, false] {
        let pipe = link(node.store(), &peer);
        tokio::time::timeout(Duration::from_secs(8), slot.download(0, Some(1), true))
            .await
            .unwrap()
            .unwrap();
        unlink(pipe);
        assert_eq!(slot.count_local(0, 3), 1);
        if entry_only {
            node.clear_cache(Some(&a.key), None).await.unwrap();
        } else {
            node.set_cache_max_bytes(1.0).await;
            node.enforce_cache_ceiling(Some(&"ff".repeat(32)))
                .await
                .unwrap();
        }
        assert_eq!(
            slot.count_local(0, 3),
            0,
            "entry clear and automatic eviction reclaim a replay"
        );
        assert_eq!(
            slot.core().get_local(3).unwrap().unwrap().as_ref(),
            payload_block(12, 65536).as_slice()
        );
    }
    let pipe = link(node.store(), &peer);
    tokio::time::timeout(Duration::from_secs(8), slot.download(0, Some(1), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    node.publish_channel(json!({"type":"announce","id":"imdb:tt7654444","title":"Retained excerpt","blobs":a.announce.blobs,
    "blob":{"blockOffset":0,"blockLength":1,"byteOffset":0,"byteLength":65536},"size":65536,
    "sha256":hex_encode(&Sha256::digest(slot.core().get_local(0).unwrap().unwrap()))}),None).await.unwrap();
    node.clear_cache(None, None).await.unwrap();
    assert_eq!(
        slot.count_local(0, 1),
        1,
        "a later overlapping cut never inherited release consent"
    );
    let pipe = link(node.store(), &peer);
    tokio::time::timeout(Duration::from_secs(8), slot.download(1, Some(2), true))
        .await
        .unwrap()
        .unwrap();
    unlink(pipe);
    node.clear_cache(None, None).await.unwrap();
    assert_eq!(
        slot.count_local(1, 3),
        0,
        "the remaining released portion is still cache"
    );
    assert_eq!(
        slot.core().get_local(0).unwrap().unwrap().as_ref(),
        &payload_block(11, 3 * 65536)[..65536]
    );
    node.close().await.unwrap();
    peer.close().await;
}

async fn publish_film(
    node: &peartube_native::node::core::CoreNode,
    index: u8,
) -> peartube_native::node::api::Published {
    publish_sized_film(node, index, BLOCK).await
}

async fn publish_sized_film(
    node: &peartube_native::node::core::CoreNode,
    index: u8,
    size: usize,
) -> peartube_native::node::api::Published {
    let bytes = payload_block(index + 1, size);
    node.publish(
        PutMeta {
            id: format!("imdb:tt77001{index:02}"),
            title: format!("Film {index}"),
            private_entry: None,
            epoch: None,
            store: None,
            expected_size: Some(Some(bytes.len() as u64)),
            extra: Map::new(),
        },
        peartube_native::node::core::NodeSource::bytes(bytes),
    )
    .await
    .expect("publish")
}

/// An entry announced while Remove all saved media runs is never left without its file: once its
/// announce has landed while the file is still here, the file stays. The aliases go out while the
/// remove runs, for the files it reaches last first, so they land while it is freeing the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_keeps_a_file_announced_while_it_runs() {
    let root = tempfile::tempdir().expect("root");
    let node = removal_node(&root.path().join("node")).await;
    let mut films = Vec::new();
    for index in 0..24u8 {
        let published = publish_film(&node, index).await;
        let core = node
            .blob_core(&published.announce.blobs)
            .await
            .expect("core");
        films.push((published, core));
    }
    // The catalog's order, last first.
    let mut order: Vec<usize> = node
        .search(None, SearchOptions::default())
        .await
        .expect("search")
        .iter()
        .filter_map(|row| films.iter().position(|(p, _)| p.key == row.key))
        .collect();
    order.reverse();
    let include: Vec<String> = films.iter().map(|(p, _)| p.key.clone()).collect();
    let removal = tokio::spawn({
        let node = node.clone();
        async move { node.remove_saved_media(include).await }
    });

    let whole =
        |core: &Arc<hypercore::Session>| core.count_local(0, core.length()) == core.length();
    let mut announced_while_here = Vec::new();
    for index in order {
        let (published, core) = &films[index];
        let mut alias = serde_json::to_value(&published.announce).expect("announce json");
        alias["id"] = json!(format!("imdb:tt77002{index:02}"));
        alias["title"] = json!(format!("Alias {index}"));
        node.publish_channel(alias, None).await.expect("alias");
        if whole(core) {
            announced_while_here.push(index);
        }
    }
    removal.await.expect("join").expect("remove");

    for index in announced_while_here {
        assert!(
            whole(&films[index].1),
            "Film {index}: announced again while its file was here, so the file stays"
        );
    }
    node.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_requires_consent_for_each_channel_repost() {
    use peartube_native::node::api::SourceSpec;
    let root = tempfile::tempdir().expect("root");
    let node = removal_node(&root.path().join("owner")).await;
    let mirror = removal_node(&root.path().join("mirror")).await;
    let film = publish_film(&node, 0).await;
    let mut op = serde_json::to_value(&film.announce).expect("announce");
    op["title"] = json!("Repost");
    let repost = mirror.publish_channel(op, None).await.expect("repost");
    let channel = mirror.status().await.channel;
    let pipe = link(node.store(), mirror.store());
    node.add_source(SourceSpec::Uri(channel.clone()), true)
        .await
        .expect("follow mirror");
    let other = format!("channel:{channel}/{}", repost.key);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entries = node
                .search(
                    None,
                    SearchOptions {
                        source: Some(Some(channel.clone())),
                        ..Default::default()
                    },
                )
                .await
                .expect("mirror listing");
            if entries.iter().any(|entry| entry.key == other) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("repost is individually selectable");
    unlink(pipe);
    let list = node
        .search(None, SearchOptions::default())
        .await
        .expect("search");
    assert_eq!(list.len(), 1, "one global result");
    let winner = list[0].key.clone();
    let hidden = if winner == other {
        film.key.clone()
    } else {
        other
    };
    let kept = node
        .remove_saved_media(vec![winner.clone()])
        .await
        .expect("remove winner");
    assert!(
        kept.only_copy.iter().any(|row| row.key == hidden),
        "the unticked repost keeps the file"
    );
    let core = node.blob_core(&film.announce.blobs).await.expect("core");
    let bytes = core
        .get(0, GetOptions::default())
        .await
        .expect("read")
        .expect("local");
    assert_eq!(
        Sha256::digest(bytes).to_vec(),
        Sha256::digest(payload_block(1, BLOCK)).to_vec()
    );
    node.remove_saved_media(vec![winner, hidden])
        .await
        .expect("remove both");
    let core = node.blob_core(&film.announce.blobs).await.expect("reopen");
    assert_eq!(core.count_local(0, 1), 0, "both keys consented");
    node.close().await.expect("close");
    mirror.close().await.expect("close");
}

/// A relay that pinned a copy and advertised it stops advertising it once Remove all saved media
/// unpins it and Clear Cache frees it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_saved_media_stops_advertising_a_relay_copy_it_frees() {
    let root = tempfile::tempdir().expect("root");
    let publisher = removal_node(&root.path().join("publisher")).await;
    let owner = removal_node(&root.path().join("owner")).await;
    let channel = owner.status().await.channel;
    owner.close().await.expect("close owner");
    let relay = create_node(json!({
        "storage": root.path().join("relay"),
        "tracker": channel,
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false,
        "announceCache": true
    }))
    .await
    .expect("relay node");
    let published = publish_sized_film(&publisher, 0, 18 * BLOCK).await;
    let pipe = link(publisher.store(), relay.store());

    let opened = relay
        .open_uri(&published.magnet_url, false)
        .await
        .expect("open the link");
    let peartube_native::node::api::OpenUri::Watch { entry } = opened else {
        panic!("a watch link opens an entry");
    };
    relay.pin(&entry.key, true).await.expect("pin");
    let core = relay
        .blob_core(&published.announce.blobs)
        .await
        .expect("core");
    let key: [u8; 32] = *core.key();
    let end = published.announce.blob.block_offset + published.announce.blob.block_length;
    tokio::time::timeout(Duration::from_secs(30), async {
        while core.count_local(0, end) < end {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pin downloaded the copy");
    relay
        .search(None, SearchOptions::default())
        .await
        .expect("search");
    assert!(
        relay.net().content_topics().contains(&key),
        "the relay advertises the copy it holds"
    );

    assert!(!relay.status().await.writable, "the owner is offline");
    let op = serde_json::to_value(&published.announce).expect("announce");
    let mut blocked = Box::pin(relay.publish_channel(op, None));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut blocked)
            .await
            .is_err(),
        "the announce is waiting for admission"
    );
    let removed = tokio::time::timeout(
        Duration::from_secs(10),
        relay.remove_saved_media(Vec::new()),
    )
    .await;
    assert!(
        removed.is_ok(),
        "remove finishes behind the offline publisher"
    );
    removed.expect("bounded").expect("remove");
    assert!(relay.pins().await.is_empty(), "the pin is released");
    relay.set_cache_max_bytes(BLOCK as f64).await;
    let enforce = async {
        for _ in 0..2 {
            relay
                .enforce_cache_ceiling(Some(&published.announce.blobs))
                .await
                .expect("enforce");
        }
    };
    let (watch, passes) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(8),
            relay.open_uri(&published.magnet_url, false)
        ),
        tokio::time::timeout(Duration::from_secs(8), enforce)
    );
    assert!(
        matches!(watch, Ok(Ok(_))) && passes.is_ok(),
        "blocked publisher: watch opened={}, both ceiling passes finished={}",
        matches!(watch, Ok(Ok(_))),
        passes.is_ok()
    );
    relay.set_cache_max_bytes(0.0).await;
    drop(blocked);
    assert_eq!(core.count_local(0, end), end, "the busy copy stays intact");

    relay.remove_saved_media(Vec::new()).await.expect("remove");
    // Clear Cache closed the open session; a fresh one reads what is left.
    let core = relay
        .blob_core(&published.announce.blobs)
        .await
        .expect("core");
    assert_eq!(core.count_local(0, end), 0, "Clear Cache freed the copy");
    assert!(
        !relay.net().content_topics().contains(&key),
        "the freed copy is no longer advertised"
    );
    unlink(pipe);
    relay.close().await.expect("close relay");
    publisher.close().await.expect("close publisher");
}

/// Where a freed file could still show up as held here.
#[derive(Clone, Copy)]
enum FreedAsk {
    CatalogOffer,
    CatalogCachedBytes,
    SeedList,
}

/// A file freed through a short-lived session while another session of it stays open: every place
/// that tells peers the file is here reads what is left on disk, not the count the open session
/// kept from before the free.
async fn freed_while_open(ask: FreedAsk) {
    let root = tempfile::tempdir().expect("root");
    let publisher = removal_node(&root.path().join("publisher")).await;
    let relay = create_node(json!({
        "storage": root.path().join("relay"),
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false,
        "announceCache": true
    }))
    .await
    .expect("relay node");
    let published = publish_film(&publisher, 0).await;
    let pipe = link(publisher.store(), relay.store());

    let opened = relay
        .open_uri(&published.magnet_url, false)
        .await
        .expect("open the link");
    let peartube_native::node::api::OpenUri::Watch { entry } = opened else {
        panic!("a watch link opens an entry");
    };
    relay.pin(&entry.key, true).await.expect("pin");
    let open = relay
        .blob_core(&published.announce.blobs)
        .await
        .expect("core");
    let key: [u8; 32] = *open.key();
    let end = published.announce.blob.block_offset + published.announce.blob.block_length;
    tokio::time::timeout(Duration::from_secs(30), async {
        while open.count_local(0, end) < end {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pin downloaded the copy");
    unlink(pipe);
    relay
        .search(None, SearchOptions::default())
        .await
        .expect("search");
    assert!(
        relay.net().content_topics().contains(&key),
        "the relay advertises the copy it holds"
    );

    let short = relay
        .store()
        .get(StoreGetOptions::key(key))
        .await
        .expect("short-lived session");
    relay.free_blocks(&short, 0, end).await.expect("free");
    short.close();
    assert_eq!(open.count_local(0, end), 0, "the blocks are freed");

    let here = match ask {
        FreedAsk::CatalogOffer => {
            relay
                .search(None, SearchOptions::default())
                .await
                .expect("search");
            relay.net().content_topics().contains(&key)
        }
        FreedAsk::CatalogCachedBytes => relay
            .search(None, SearchOptions::default())
            .await
            .expect("search")
            .iter()
            .any(|row| row.key == entry.key && row.cached_bytes > 0),
        FreedAsk::SeedList => {
            let hex = hex_encode(&key);
            relay
                .seedable_cores_value(true)
                .await
                .iter()
                .any(|core| core.key == hex)
        }
    };
    assert!(!here, "told peers from what is left on disk");
    relay.close().await.expect("close relay");
    publisher.close().await.expect("close publisher");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freed_while_open_a_catalog_refresh_does_not_offer_it() {
    freed_while_open(FreedAsk::CatalogOffer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freed_while_open_the_catalog_does_not_list_it_as_here() {
    freed_while_open(FreedAsk::CatalogCachedBytes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freed_while_open_the_seed_list_does_not_carry_it() {
    freed_while_open(FreedAsk::SeedList).await;
}
