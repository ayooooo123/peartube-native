//! Falsifiable regression and on-disk reclamation tests for P1 storage accounting,
//! orphan adoption, cold-boot LRU hydration, Tier 1 pins, storageBreakdown, 5 GB cap floor,
//! legacy reclaim, and Clear Cache disk compaction.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bare_rpc::{
    CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, Rpc, STREAM_PAUSE,
    STREAM_RESPONSE, encode_frame,
};
use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::storage::StoreOptions;
use peartube_native::app_settings::{MIN_CACHE_GB, normalize_app_settings};
use peartube_native::ipc_schema::peartube_ipc::{MediaOpenReq, MediaReadReq};
use peartube_native::media_session::MediaSessionManager;
use peartube_native::node::Node;
use peartube_native::node::api::{Announce, Blob, PutMeta, SearchOptions, StorageBreakdownOptions};
use peartube_native::node::blobs::{
    BlobHost, BlobStreams, Blobs, ChannelView, Compact, ContentSwarm, EvictOptions, Film,
    SendFuture, ViewEntries,
};
use peartube_native::node::core::{CoreNode, create_node};
use peartube_native::node::storage::read_core_stats_from_store;
use serde_json::{Map, Value, json};
use tokio::io::AsyncRead;

const BLOCK: usize = 512 * 1024;
/// Blocks that a test's setup copies under one time limit.
const COPY_PART: usize = 32;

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

    // The limit is for each part and starts again only once the part before it is here.
    let total = blocks.len() as u64;
    for first in (0..total).step_by(COPY_PART) {
        tokio::time::timeout(Duration::from_secs(15), async {
            if first == 0 {
                r.update(Some(Duration::from_secs(10)))
                    .await
                    .expect("update replicated core");
            }
            let end = total.min(first + COPY_PART as u64);
            r.download(first, Some(end), true)
                .await
                .expect("download replicated blocks");
            assert_eq!(r.count_local(first, end), end - first);
        })
        .await
        .expect("replication timed out");
    }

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
    guest: bool,
    store: Corestore,
    now_ms: AtomicU64,
    /// Runs once, inside the next look at the clock.
    at_clock: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Bytes the fake disk has for this store and free space; 0 for a disk that is never short.
    disk: AtomicU64,
    closing: AtomicBool,
    compactions: Mutex<Vec<Compact>>,
    announces: Mutex<HashMap<String, Announce>>,
}

impl DiskHost {
    // These tests exercise reclaim on a known list, independent of list recovery.
    fn with_saved_list(storage_dir: PathBuf, store: Corestore, now: u64) -> Self {
        std::fs::write(
            storage_dir.join("kept-copies.json"),
            json!(["ef".repeat(32)]).to_string(),
        )
        .unwrap();
        Self::new(storage_dir, store, now)
    }

    fn new(storage_dir: PathBuf, store: Corestore, now: u64) -> Self {
        Self(Arc::new(DiskHostInner {
            storage_dir,
            guest: false,
            store,
            now_ms: AtomicU64::new(now),
            at_clock: Mutex::new(None),
            disk: AtomicU64::new(0),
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
    fn guest_store(&self) -> bool {
        self.0.guest
    }
    fn closing(&self) -> bool {
        self.0.closing.load(Ordering::Acquire)
    }
    fn update(&self) {}
    fn now_ms(&self) -> u64 {
        // Taken out first: what it runs may look at the clock too.
        let at_clock = self.0.at_clock.lock().unwrap().take();
        if let Some(run) = at_clock {
            run();
        }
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
        match self.0.disk.load(Ordering::Relaxed) {
            0 => Some(100 * 1024 * 1024 * 1024),
            disk => Some(disk.saturating_sub(db_bytes(&self.0.storage_dir))),
        }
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SavedList {
    Intact,
    Empty,
    Unreadable,
    SparseLog,
    TruncatedLog,
    GuestJob,
    BackupOnly,
    GuestEmpty,
    GuestUnreadableBackup,
    NoSaves,
    UnnamedLog,
    UnnamedHole,
    UnnamedLargePrefix,
    ForgedName,
    BadJobs,
    CutJobName,
    NamelessJob,
    QuarantinedJobs,
    ReplacedJobs,
    DroppedName,
    NamedHole,
    OldLibrary,
    OldLibraryNoFile,
    GuestLog,
    GuestLogOfAccount,
    TrackerLog,
    OtherLocal,
    Nameless,
}

async fn saved_list_cleanup(list: SavedList, ceiling: bool) {
    use autobee::encoding::{Oplog, OplogMessageV4, encode_oplog};

    let dir = tempfile::tempdir().unwrap();
    let writer_dir = tempfile::tempdir().unwrap();
    let writer = Corestore::open(writer_dir.path()).unwrap();
    let store = open_disk_store(dir.path());
    let blocks = [
        payload_block(1, BLOCK),
        payload_block(2, BLOCK),
        payload_block(3, BLOCK),
    ];
    let saved = replicate_readonly_core(&writer, &store, "saved", &blocks).await;
    let pending = replicate_readonly_core(&writer, &store, "pending", &blocks).await;
    let cache = replicate_readonly_core(&writer, &store, "streamed", &blocks).await;
    writer.close().await;

    // The names under which Autobee keeps a log that it opened without a channel key.
    let (space, name) = match list {
        SavedList::GuestLog | SavedList::GuestLogOfAccount => {
            (store.namespace("channel:guest"), "local")
        }
        SavedList::TrackerLog => (store.namespace("tracker"), "local"),
        SavedList::OtherLocal => (store.namespace("other"), "local"),
        _ => (store.clone(), "former-channel"),
    };
    let opts = if list == SavedList::Nameless {
        StoreGetOptions {
            key_pair: Some(hypercore::crypto::KeyPair::generate()),
            ..StoreGetOptions::default()
        }
    } else {
        StoreGetOptions::name(name)
    };
    let log = space.get(opts).await.unwrap();
    let channel = DummyChannel {
        writer: *log.key(),
        ..DummyChannel::default()
    };
    log.set_user_data("referrer", Some(&[9; 32])).await.unwrap();
    let size = 3 * BLOCK;
    let announce = json!({
        "type": "announce", "id": "film:one", "title": "One", "size": size,
        "blobs": hex_encode(&saved), "sha256": "ab".repeat(32),
        "blob": {"blockOffset": 0, "blockLength": 3, "byteOffset": 0, "byteLength": size}
    });
    let block = encode_oplog(&mut Oplog::V4(OplogMessageV4 {
        timestamp: 0,
        links: vec![],
        batch: None,
        views: None,
        trusted: None,
        witness: None,
        approvals: None,
        optimistic: false,
        value: Some(announce.to_string().into()),
        hash: None,
        weight_hint: None,
        drift: None,
    }));
    let guest = matches!(
        list,
        SavedList::GuestJob
            | SavedList::GuestEmpty
            | SavedList::GuestUnreadableBackup
            | SavedList::BackupOnly
            | SavedList::GuestLog
    );
    let streaming_only = matches!(list, SavedList::GuestEmpty | SavedList::NoSaves);
    let old_library = matches!(list, SavedList::OldLibrary | SavedList::OldLibraryNoFile);
    if list == SavedList::NoSaves {
        // Artwork, search data and relay announcements are no channel logs.
        for name in [
            "shard-0-1",
            "search-snap-3",
            "hiverelay-beacon-blobs",
            "hiverelay-beacon-0123456789abcdef",
            &format!("autobee/{}/view", "a".repeat(52)),
            &format!("autobee/{}/system", "a".repeat(52)),
        ] {
            let core = store.get(StoreGetOptions::name(name)).await.unwrap();
            core.append(&[b"x".to_vec()]).await.unwrap();
            core.close();
        }
    }
    if old_library {
        let bee = hyperbee::Bee::open(&store.namespace("channel"), None)
            .await
            .unwrap();
        let mut batch = bee.batch();
        // The value of an old release may not decode today; the key names the file too.
        let key = match list {
            SavedList::OldLibrary => format!("entry/film:one/{}:0", hex_encode(&saved)),
            _ => "entry/film:one".to_owned(),
        };
        batch.put(key.into_bytes(), b"{".to_vec());
        batch.flush().await.unwrap();
    }
    if (!guest || list == SavedList::GuestLog) && !streaming_only && !old_library {
        if list == SavedList::UnnamedLargePrefix {
            log.append(&[vec![255u8; BLOCK]]).await.unwrap();
        }
        log.append(&[block]).await.unwrap();
    }
    if matches!(
        list,
        SavedList::UnnamedLog
            | SavedList::UnnamedHole
            | SavedList::UnnamedLargePrefix
            | SavedList::GuestLog
            | SavedList::GuestLogOfAccount
            | SavedList::TrackerLog
            | SavedList::OtherLocal
            | SavedList::Nameless
    ) {
        log.set_user_data("referrer", None).await.unwrap();
        assert!(log.user_data("referrer").unwrap().is_none());
    }
    if list == SavedList::ForgedName {
        store
            .set_alias(*store.namespace_key(), "blobs-7", *log.key())
            .unwrap();
    }
    if matches!(
        list,
        SavedList::SparseLog | SavedList::UnnamedHole | SavedList::NamedHole
    ) {
        log.clear(0, 1).await.unwrap();
        assert_eq!(log.length(), 1);
        assert!(log.get_local(0).unwrap().is_none());
    } else if list == SavedList::TruncatedLog {
        log.truncate(0, None).await.unwrap();
        assert_eq!(log.length(), 0);
        assert!(log.fork() > 0);
    }
    log.close();
    store.close().await;

    let path = dir.path().join("kept-copies.json");
    match list {
        SavedList::Intact => std::fs::write(
            &path,
            json!([hex_encode(&saved), hex_encode(&pending)]).to_string(),
        )
        .unwrap(),
        SavedList::Empty | SavedList::GuestEmpty => std::fs::write(&path, "[]").unwrap(),
        SavedList::GuestLog | SavedList::GuestLogOfAccount => {
            std::fs::write(&path, "[]").unwrap();
            std::fs::write(dir.path().join("kept-copies.json.bak"), "[]").unwrap();
        }
        SavedList::DroppedName | SavedList::NamedHole | SavedList::TrackerLog => {
            std::fs::write(&path, json!(["ab".repeat(32)]).to_string()).unwrap()
        }
        SavedList::GuestUnreadableBackup => {
            std::fs::write(&path, "[]").unwrap();
            std::fs::write(dir.path().join("kept-copies.json.bak"), "{").unwrap();
        }
        SavedList::Unreadable => {
            std::fs::create_dir(&path).unwrap();
            std::fs::create_dir(dir.path().join("kept-copies.json.bak")).unwrap();
        }
        SavedList::BackupOnly => {
            std::fs::write(&path, "[]").unwrap();
            std::fs::write(
                dir.path().join("kept-copies.json.bak"),
                json!([hex_encode(&saved)]).to_string(),
            )
            .unwrap();
        }
        _ => {}
    }
    if matches!(list, SavedList::QuarantinedJobs | SavedList::ReplacedJobs) {
        std::fs::write(dir.path().join("jobs.json.corrupt-1"), "[").unwrap();
    }
    if list == SavedList::BadJobs {
        std::fs::write(dir.path().join("jobs.json"), "{").unwrap();
    } else if matches!(list, SavedList::CutJobName | SavedList::NamelessJob) {
        let job = if list == SavedList::CutJobName {
            json!({"status":"running","existing":{"blobs":hex_encode(&pending)[..63]}})
        } else {
            json!({"status":"running","existing":null,"announce":{"size":size}})
        };
        std::fs::write(dir.path().join("jobs.json"), json!([job]).to_string()).unwrap();
    } else if list == SavedList::ReplacedJobs {
        std::fs::write(dir.path().join("jobs.json"), "[]").unwrap();
    } else if !streaming_only
        && !matches!(
            list,
            SavedList::TruncatedLog | SavedList::BackupOnly | SavedList::QuarantinedJobs
        )
    {
        std::fs::write(
            dir.path().join("jobs.json"),
            json!([{"status":"running","existing":{"blobs":hex_encode(&pending)}}]).to_string(),
        )
        .unwrap();
    }
    std::fs::write(
        dir.path().join("cache-lru.json"),
        json!({hex_encode(&saved):1,hex_encode(&pending):2,hex_encode(&cache):3}).to_string(),
    )
    .unwrap();

    let store = open_disk_store(dir.path());
    let mut host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 2_000_000);
    Arc::get_mut(&mut host.0).unwrap().guest = guest;
    host.0
        .announces
        .lock()
        .unwrap()
        .insert("saved".into(), serde_json::from_value(announce).unwrap());
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        channel,
        DummySwarm,
        host,
        true,
    )
    .await
    .unwrap();
    if list == SavedList::UnnamedLog {
        assert!(blobs.clear_cache(Some("saved"), None).await.is_err());
        assert_eq!(blobs.clear_blob_hex(&saved).await, 0);
    }
    let freed = if ceiling {
        blobs.set_cache_max_bytes(1.0);
        Ok(blobs.enforce_cache_ceiling(None).await.evicted)
    } else {
        blobs.clear_cache(None, None).await.map(|c| c.cleared_bytes)
    };
    let mut held = [0; 3];
    for (count, key) in held.iter_mut().zip([saved, pending, cache]) {
        let core = store.get(StoreGetOptions::key(key)).await.unwrap();
        *count = core.count_local(0, 3);
        core.close();
    }
    let path_name = if ceiling { "ceiling" } else { "Clear Cache" };
    println!(
        "{list:?} {path_name}: [saved, pending, streamed] [3, 3, 3] -> {held:?}, bytes={freed:?}"
    );
    if streaming_only {
        assert_eq!(held, [0, 0, 0]);
        assert_eq!(freed.unwrap(), (3 * size) as u64);
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap(),
            json!([])
        );
    } else if !matches!(
        list,
        SavedList::Intact
            | SavedList::Empty
            | SavedList::Unreadable
            | SavedList::ForgedName
            | SavedList::DroppedName
            | SavedList::OldLibrary
            | SavedList::GuestLog
            | SavedList::GuestLogOfAccount
            | SavedList::TrackerLog
    ) {
        assert_eq!(held, [3, 3, 3]);
        if ceiling {
            assert_eq!(freed.unwrap(), 0);
        } else {
            assert!(freed.unwrap_err().to_string().contains("deleted nothing"));
        }
        if list == SavedList::BackupOnly {
            assert!(blobs.is_kept(&saved));
            assert_eq!(std::fs::read_to_string(path).unwrap(), "[]");
        } else if list == SavedList::GuestUnreadableBackup {
            assert_eq!(std::fs::read_to_string(path).unwrap(), "[]");
        } else if list == SavedList::NamedHole {
            assert!(
                !std::fs::read_to_string(path)
                    .unwrap()
                    .contains(&hex_encode(&saved))
            );
        } else {
            assert!(!path.exists());
        }
    } else {
        assert_eq!(held, [3, 3, 0]);
        assert_eq!(freed.unwrap(), size as u64);
        assert!(blobs.is_kept(&saved) && blobs.is_kept(&pending));
    }
    store.close().await;
}

/// An earlier release could write a list that names some saved files and not others.
#[tokio::test]
async fn saved_list_with_a_dropped_name_is_compared_with_the_logs() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::DroppedName, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_with_names_does_not_stand_in_for_a_log_with_a_hole() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::NamedHole, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_keeps_what_the_old_library_names() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::OldLibrary, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_old_library_entry_without_a_file_stops_cleanup() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::OldLibraryNoFile, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_keeps_what_a_guest_log_names() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::GuestLog, ceiling).await;
        saved_list_cleanup(SavedList::GuestLogOfAccount, ceiling).await;
    }
}

/// The log of app 0.4.42 and older, which has no channel name.
#[tokio::test]
async fn saved_list_keeps_what_an_old_tracker_log_names() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::TrackerLog, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_an_unknown_local_log_stops_cleanup() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::Nameless, ceiling).await;
        saved_list_cleanup(SavedList::OtherLocal, ceiling).await;
    }
}

/// The logs are read once per start, the save jobs before every cleanup.
#[tokio::test]
async fn saved_list_reads_the_save_jobs_again_after_the_check_of_the_logs() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let store = open_disk_store(dir.path());
    let blocks = [payload_block(1, BLOCK)];
    let film = replicate_readonly_core(&writer, &store, "film", &blocks).await;
    let other = replicate_readonly_core(&writer, &store, "other", &blocks).await;
    writer.close().await;
    let blobs = Blobs::open(
        dir.path().to_owned(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        DiskHost::with_saved_list(dir.path().to_owned(), store.clone(), 2_000_000),
        true,
    )
    .await
    .unwrap();
    blobs.enforce_cache_ceiling(None).await;
    for key in [film, other] {
        blobs.blob_core(&key).await.unwrap();
    }

    let jobs = dir.path().join("jobs.json");
    std::fs::write(&jobs, "{").unwrap();
    assert!(blobs.clear_cache(None, None).await.is_err());
    assert_eq!(local_blocks(&store, film, 1).await, 1);
    let saving = json!([{"status":"running","existing":{"blobs":hex_encode(&film)}}]);
    std::fs::write(&jobs, saving.to_string()).unwrap();
    blobs.clear_cache(None, None).await.unwrap();
    assert_eq!(local_blocks(&store, other, 1).await, 0);
    assert_eq!(
        local_blocks(&store, film, 1).await,
        1,
        "the save keeps its file"
    );
    store.close().await;
}

#[tokio::test]
async fn saved_list_empty_without_backup_ceiling() {
    saved_list_cleanup(SavedList::Empty, true).await;
}

#[tokio::test]
async fn saved_list_empty_without_backup_clear_cache() {
    saved_list_cleanup(SavedList::Empty, false).await;
}

#[tokio::test]
async fn saved_list_read_failure_ceiling() {
    saved_list_cleanup(SavedList::Unreadable, true).await;
}

#[tokio::test]
async fn saved_list_read_failure_clear_cache() {
    saved_list_cleanup(SavedList::Unreadable, false).await;
}

#[tokio::test]
async fn saved_list_incomplete_log_ceiling() {
    saved_list_cleanup(SavedList::SparseLog, true).await;
}

#[tokio::test]
async fn saved_list_incomplete_log_clear_cache() {
    saved_list_cleanup(SavedList::SparseLog, false).await;
}

#[tokio::test]
async fn saved_list_truncated_log_ceiling() {
    saved_list_cleanup(SavedList::TruncatedLog, true).await;
}

#[tokio::test]
async fn saved_list_truncated_log_clear_cache() {
    saved_list_cleanup(SavedList::TruncatedLog, false).await;
}

#[tokio::test]
async fn saved_list_delete_funnel_rejects_partial_eviction_without_job_history() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let store = open_disk_store(dir.path());
    let blocks = vec![payload_block(7, BLOCK); 40];
    let key = replicate_readonly_core(&writer, &store, "playing", &blocks).await;
    writer.close().await;
    // An unrelated job used to settle the list even when previous jobs were lost.
    std::fs::write(dir.path().join("jobs.json.corrupt-1"), "[").unwrap();
    std::fs::write(
        dir.path().join("jobs.json"),
        json!([{"existing":{"blobs":"ef".repeat(32)}}]).to_string(),
    )
    .unwrap();
    let host = DiskHost::new(dir.path().to_owned(), store.clone(), 2_000_000);
    let blobs = Blobs::open(
        dir.path().to_owned(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host,
        true,
    )
    .await
    .unwrap();
    let session = blobs.blob_core(&key).await.unwrap();
    blobs
        .evict_behind(
            &key,
            hyperblobs::BlobId {
                block_offset: 0,
                block_length: 40,
                byte_offset: 0,
                byte_length: 40 * BLOCK as u64,
            },
            peartube_native::node::blobs::EvictOptions {
                playhead_byte: 32 * BLOCK as u64,
                keep_behind_bytes: 0,
                keep_ahead_bytes: Some(0),
                max_bytes: None,
            },
        )
        .await;
    assert_eq!(session.count_local(0, 40), 40);
    assert_eq!(blobs.clear_blob_hex(&key).await, 0);
    assert_eq!(session.count_local(0, 40), 40);
    store.close().await;
}

#[tokio::test]
async fn saved_list_real_acquirer_releases_only_the_failed_sibling() {
    use peartube_native::acquire::{
        AcquireOptions, Acquirer, HyperHttp, LocalJobFiles, OsRandom, UbitPages,
    };
    use peartube_native::node::core::NodeStreams;
    use sha2::{Digest, Sha256};

    let dir = tempfile::tempdir().unwrap();
    let node = create_node(json!({
        "storage":dir.path(), "bootstrap":["127.0.0.1:9"]
    }))
    .await
    .unwrap();
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let blocks = vec![payload_block(1, BLOCK); 6];
    let key = replicate_readonly_core(&writer, node.store(), "films", &blocks).await;
    writer.close().await;
    let hex = hex_encode(&key);
    let size = 3 * BLOCK;
    let mut digest = Sha256::new();
    for block in &blocks[3..] {
        digest.update(block);
    }
    node.hold_copy(&hex).await.unwrap();
    node.append(json!({
        "type":"announce","id":"imdb:tt9900001","title":"A","size":size,
        "sha256":hex_encode(&digest.finalize()),"blobs":hex,
        "blob":{"blockOffset":3,"blockLength":3,"byteOffset":size,"byteLength":size}
    }))
    .await
    .unwrap();
    let a = node.search(None, SearchOptions::default()).await.unwrap();
    let a = &a.iter().find(|item| item.title == "A").unwrap().key;
    let jobs = dir.path().join("jobs.json");
    for case in ["restart", "queued", "running", "dismiss"] {
        let status = match case {
            "queued" => "queued",
            "dismiss" => "failed",
            _ => "copying",
        };
        // The restarted copy fails its digest check. The running cancellation
        // waits for a seventh block the offline writer cannot supply.
        let offset = if case == "running" { 4 } else { 0 };
        let job = json!({
            "jobId":"b","id":"imdb:tt9900002","title":"B","status":status,
            "existing":{"blobs":hex,"size":size,"sha256":"00".repeat(32),
                "blob":{"blockOffset":offset,"blockLength":3,"byteOffset":offset*BLOCK,"byteLength":size}}
        });
        std::fs::write(&jobs, json!([job]).to_string()).unwrap();
        let acquirer = Acquirer::new(
            node.clone(),
            Arc::new(LocalJobFiles::new(jobs.clone())),
            Arc::new(UbitPages {
                ubit: String::new(),
            }),
            Arc::new(HyperHttp {
                allow_private_urls: true,
            }),
            Arc::new(NodeStreams),
            Arc::new(OsRandom),
            AcquireOptions {
                concurrency: usize::from(case != "queued"),
                max_attempts: 1,
                ..AcquireOptions::default()
            },
        );
        if case == "running" {
            tokio::time::timeout(Duration::from_secs(10), async {
                while acquirer.get("b").unwrap()["bytes"].as_u64().unwrap_or(0) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(acquirer.get("b").unwrap()["status"], "copying");
        } else if case != "restart" {
            assert_eq!(acquirer.get("b").unwrap()["status"], status);
        }
        if case != "restart" {
            acquirer.cancel("b").unwrap().unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10), acquirer.wait_idle())
            .await
            .unwrap();
        match case {
            "dismiss" => assert!(acquirer.get("b").is_none()),
            "restart" => assert_eq!(acquirer.get("b").unwrap()["error"], "Job has no source"),
            _ => assert_eq!(acquirer.get("b").unwrap()["status"], "cancelled"),
        }
        acquirer.close();
        // Pin takes the same core gate, so the detached release has finished
        // before inspecting the saved list. Remove the pin before eviction.
        node.pin(a, true).await.unwrap();
        node.pin(a, false).await.unwrap();
        let list = std::fs::read(dir.path().join("kept-copies.json")).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&list).unwrap(),
            json!([hex]),
            "{case}"
        );
        node.clear_cache(None, None).await.unwrap();
        assert_eq!(
            node.blob_core(&hex).await.unwrap().count_local(3, 6),
            3,
            "{case}"
        );
    }
    node.close().await.unwrap();
}

#[tokio::test]
async fn saved_list_release_checks_other_films_jobs_and_pins_on_the_same_core() {
    use autobee::encoding::{Oplog, OplogMessageV4, encode_oplog};

    let dir = tempfile::tempdir().unwrap();
    let store = open_disk_store(dir.path());
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let key =
        replicate_readonly_core(&writer, &store, "pair", &vec![payload_block(1, BLOCK); 6]).await;
    writer.close().await;
    let hex = hex_encode(&key);
    let log = store.get(StoreGetOptions::name("writer")).await.unwrap();
    log.set_user_data("referrer", Some(&[9; 32])).await.unwrap();
    let encode = |op: Value| {
        encode_oplog(&mut Oplog::V4(OplogMessageV4 {
            timestamp: 0,
            links: vec![],
            batch: None,
            views: None,
            trusted: None,
            witness: None,
            approvals: None,
            optimistic: false,
            value: Some(op.to_string().into()),
            hash: None,
            weight_hint: None,
            drift: None,
        }))
    };
    let announce = |id: &str, offset: u64| {
        encode(json!({
            "type": "announce", "id":id, "title":id, "size":3*BLOCK,
            "blobs":hex, "sha256":"ab".repeat(32),
            "blob":{"blockOffset":offset,"blockLength":3,"byteOffset":offset*BLOCK as u64,"byteLength":3*BLOCK}
        }))
    };
    let author = hex_encode(log.key());
    let remove = |id: &str, offset: u64| {
        encode(json!({"type":"remove","key":format!("{id}/{author}/{hex}:{offset}")}))
    };
    log.append(&[announce("film:a", 3), announce("film:b", 0)])
        .await
        .unwrap();
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!([hex]).to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pins.json"),
        json!([{"key":"pin","blobs":hex,"blob":{"blockOffset":3,"blockLength":3}}]).to_string(),
    )
    .unwrap();
    let host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 2_000_000);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host,
        true,
    )
    .await
    .unwrap();
    let jobs = dir.path().join("jobs.json");
    for status in ["failed", "cancelled"] {
        std::fs::write(
            &jobs,
            json!([{"status":status,"existing":{"blobs":hex}}]).to_string(),
        )
        .unwrap();
        blobs.release_copy(&hex).await;
        assert!(blobs.is_kept(&key), "{status} dropped A");
    }
    log.append(&[remove("film:b", 0)]).await.unwrap();
    blobs.release_copy(&hex).await;
    assert!(blobs.is_kept(&key));
    assert_eq!(blobs.clear_blob_hex(&key).await, 0);
    assert_eq!(blobs.blob_core(&key).await.unwrap().count_local(3, 6), 3);
    log.append(&[remove("film:a", 3)]).await.unwrap();
    std::fs::write(&jobs, json!([{"existing":{"blobs":hex}}]).to_string()).unwrap();
    blobs.release_copy(&hex).await;
    assert!(blobs.is_kept(&key));
    std::fs::write(&jobs, "[").unwrap();
    blobs.release_copy(&hex).await;
    assert!(blobs.is_kept(&key));
    std::fs::write(&jobs, "[]").unwrap();
    blobs.release_copy(&hex).await;
    assert!(!blobs.is_kept(&key));
    assert!(blobs.is_held(&key));
    assert_eq!(blobs.clear_blob_hex(&key).await, 0);
    blobs.pin("pin", false).await.unwrap();
    assert_eq!(blobs.clear_blob_hex(&key).await, (6 * BLOCK) as u64);
    log.close();
    store.close().await;
}

#[tokio::test]
async fn saved_list_guest_cache_restart() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::GuestUnreadableBackup, ceiling).await;
        saved_list_cleanup(SavedList::GuestEmpty, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_complete_empty_rebuild_can_free_streams() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::NoSaves, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_former_log_lost_its_referrer() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::UnnamedLog, ceiling).await;
        saved_list_cleanup(SavedList::UnnamedHole, ceiling).await;
        saved_list_cleanup(SavedList::UnnamedLargePrefix, ceiling).await;
    }
}

/// A name can point at any core. One that did not make this log must not hide what the log saved.
#[tokio::test]
async fn saved_list_forged_media_name_does_not_hide_a_log() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::ForgedName, ceiling).await;
    }
}

/// An account as the phone makes it. Its first start streams a film and lists a saved one, and the
/// saved list stays empty. Returns the options of the next start and both films.
async fn first_account_start(dir: &Path) -> (Value, Arc<CoreNode>, [[u8; 32]; 2]) {
    const PHRASE: &str =
        "legal winner thank year wave sausage worth useful legal winner thank yellow";
    let identity = peartube_native::mnemonic::derive_identity(PHRASE).unwrap();
    let next = json!({
        "storage": dir, "bootstrap": [], "join": false, "lan": false, "worklet": true,
        "streamServer": false, "tracker": identity.channel_key.as_str()
    });
    let mut first = next.clone();
    first["mnemonic"] = json!(PHRASE);
    first["found"] = json!(true);
    let node = create_node(first).await.unwrap();
    node.claim_with_mnemonic(PHRASE, "Phone").await.unwrap();
    node.account_claim_device("Phone").await.unwrap();

    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let blocks = vec![payload_block(1, BLOCK); 3];
    let streamed = replicate_readonly_core(&writer, node.store(), "streamed", &blocks).await;
    let saved = replicate_readonly_core(&writer, node.store(), "saved", &blocks).await;
    writer.close().await;
    for key in [streamed, saved] {
        node.blob_core(&hex_encode(&key)).await.unwrap();
    }
    let size = 3 * BLOCK;
    node.append(json!({
        "type":"announce","id":"imdb:tt9900001","title":"Saved","size":size,
        "sha256":"ab".repeat(32),"blobs":hex_encode(&saved),
        "blob":{"blockOffset":0,"blockLength":3,"byteOffset":0,"byteLength":size}
    }))
    .await
    .unwrap();
    (next, node, [streamed, saved])
}

/// Blocks of the streamed and the saved film that stay after a cleanup of the second start.
async fn cleanup_after_restart(ceiling: bool, lost_log: bool) -> [u64; 2] {
    let dir = tempfile::tempdir().unwrap();
    let (next, node, films) = first_account_start(dir.path()).await;
    node.close().await.unwrap();
    drop(node);
    let list = std::fs::read(dir.path().join("kept-copies.json")).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&list).unwrap(), json!([]));
    if lost_log {
        let store = open_disk_store(dir.path());
        let log = store
            .get(StoreGetOptions::name("former-channel"))
            .await
            .unwrap();
        log.append(&[vec![0u8; 8]]).await.unwrap();
        log.close();
        store.close().await;
    }
    let node = create_node(next).await.unwrap();
    if ceiling {
        node.set_cache_max_bytes(1.0).await;
        node.enforce_cache_ceiling(None).await.unwrap();
    } else {
        let cleared = node.clear_cache(None, None).await;
        println!("Clear cache: {:?}", cleared.map(|c| c.cleared_bytes));
    }
    let mut held = [0; 2];
    for (count, key) in held.iter_mut().zip(films) {
        let core = node.store().get(StoreGetOptions::key(key)).await.unwrap();
        *count = core.count_local(0, 3);
        core.close();
    }
    node.close().await.unwrap();
    held
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_clear_cache_frees_streams_after_a_restart() {
    assert_eq!(cleanup_after_restart(false, false).await, [0, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_ceiling_frees_streams_after_a_restart() {
    assert_eq!(cleanup_after_restart(true, false).await, [0, 3]);
}

/// The log of an earlier channel that lost the channel's name can have listed any film.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_with_a_log_that_lost_its_channel_clears_nothing() {
    for ceiling in [true, false] {
        assert_eq!(cleanup_after_restart(ceiling, true).await, [3, 3]);
    }
}

/// Holds the streamed film as a save does, then releases it as the cancel of that save does.
async fn cancelled_save_is_released(node: &CoreNode, storage: &Path, film: &[u8; 32]) -> bool {
    let hex = hex_encode(film);
    // An unknown list is written to its second copy only.
    let listed = || {
        ["kept-copies.json", "kept-copies.json.bak"]
            .iter()
            .any(|name| std::fs::read_to_string(storage.join(name)).is_ok_and(|l| l.contains(&hex)))
    };
    node.hold_copy(&hex).await.unwrap();
    assert!(listed(), "the save holds its film");
    node.release_copy(&hex);
    tokio::time::timeout(Duration::from_secs(10), async {
        while listed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_releases_a_cancelled_save_on_its_first_start() {
    let dir = tempfile::tempdir().unwrap();
    let (_, node, [streamed, _]) = first_account_start(dir.path()).await;
    let released = cancelled_save_is_released(&node, dir.path(), &streamed).await;
    node.close().await.unwrap();
    assert!(released, "the cancelled save keeps its film");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_releases_a_cancelled_save_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (next, node, [streamed, _]) = first_account_start(dir.path()).await;
    node.close().await.unwrap();
    drop(node);
    let node = create_node(next).await.unwrap();
    // The first pass of a start checks the empty list.
    node.enforce_cache_ceiling(None).await.unwrap();
    let released = cancelled_save_is_released(&node, dir.path(), &streamed).await;
    node.close().await.unwrap();
    assert!(released, "the cancelled save keeps its film");
}

#[tokio::test]
async fn saved_list_missing_job_history_blocks_both_cleanup_paths() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::BadJobs, ceiling).await;
        saved_list_cleanup(SavedList::QuarantinedJobs, ceiling).await;
        saved_list_cleanup(SavedList::ReplacedJobs, ceiling).await;
    }
}

/// An unfinished save whose record does not name its file: nobody knows what must stay.
#[tokio::test]
async fn saved_list_job_without_a_whole_name_blocks_both_cleanup_paths() {
    for ceiling in [false, true] {
        saved_list_cleanup(SavedList::CutJobName, ceiling).await;
        saved_list_cleanup(SavedList::NamelessJob, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_freshness_depends_on_locked_contents_not_mkdir() {
    let dir = tempfile::tempdir().unwrap();
    let storage = dir.path();
    let options = json!({
        "storage": storage, "bootstrap": ["127.0.0.1:9"], "guest": true,
        "worklet": true, "streamServer": false
    });
    // Pre-created but empty: the opener that made this directory never wrote a core.
    std::fs::create_dir(storage.join("corestore")).unwrap();
    let node = create_node(options.clone()).await.unwrap();
    let fresh = node.clear_cache(None, None).await;
    assert!(
        fresh.is_ok(),
        "an empty locked store must allow guest cleanup: {fresh:?}"
    );
    node.close().await.unwrap();
    drop(node);
    let list = storage.join("kept-copies.json");
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&list).unwrap()).unwrap(),
        json!([])
    );
    std::fs::remove_file(list).unwrap();
    // Another opener has now written a core. Reopening cannot infer freshness.
    let other = open_disk_store(storage);
    let saved = other.get(StoreGetOptions::name("saved")).await.unwrap();
    saved.append(&[b"saved".as_slice()]).await.unwrap();
    saved.close();
    other.close().await;
    let node = create_node(options).await.unwrap();
    assert!(node.clear_cache(None, None).await.is_err());
    node.close().await.unwrap();
}

#[tokio::test]
async fn saved_list_nonempty_primary_cannot_hide_a_backup_only_save() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_disk_store(dir.path());
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let blocks = [payload_block(1, BLOCK)];
    let key = replicate_readonly_core(&writer, &store, "saved", &blocks).await;
    writer.close().await;
    for (name, saved) in [
        ("kept-copies.json", "ab".repeat(32)),
        ("kept-copies.json.bak", hex_encode(&key)),
    ] {
        std::fs::write(dir.path().join(name), json!([saved]).to_string()).unwrap();
    }
    let host = DiskHost::new(dir.path().to_owned(), store.clone(), 2_000_000);
    let blobs = Blobs::open(
        dir.path().to_owned(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host,
        true,
    )
    .await
    .unwrap();
    let core = blobs.blob_core(&key).await.unwrap();
    assert!(blobs.is_kept(&key));
    assert_eq!(blobs.clear_blob_hex(&key).await, 0);
    assert_eq!(core.count_local(0, 1), 1);
    store.close().await;
}

#[tokio::test]
async fn saved_list_existing_backup_prevents_a_fresh_guest() {
    let dir = tempfile::tempdir().unwrap();
    let storage = dir.path();
    let backup = storage.join("kept-copies.json.bak");
    let saved = json!(["ab".repeat(32)]).to_string();
    std::fs::write(&backup, &saved).unwrap();
    let node = create_node(json!({
        "storage": storage, "bootstrap": ["127.0.0.1:9"], "guest": true,
        "worklet": true, "streamServer": false
    }))
    .await
    .unwrap();
    assert!(node.clear_cache(None, None).await.is_err());
    assert_eq!(std::fs::read_to_string(backup).unwrap(), saved);
    assert!(!storage.join("kept-copies.json").exists());
    node.close().await.unwrap();
}

#[tokio::test]
async fn saved_list_only_the_store_creator_can_start_empty() {
    let dir = tempfile::tempdir().unwrap();
    let storage = dir.path().join("viewer");
    let options = json!({
        "storage": storage, "bootstrap": ["127.0.0.1:9"], "guest": true,
        "worklet": true, "streamServer": false
    });
    let first = create_node(options.clone()).await.unwrap();
    first.clear_cache(None, None).await.unwrap();
    first.close().await.unwrap();
    drop(first);
    std::fs::remove_file(storage.join("kept-copies.json")).unwrap();
    let backup = storage.join("kept-copies.json.bak");
    if backup.try_exists().unwrap() {
        std::fs::remove_file(backup).unwrap();
    }
    let reopened = create_node(options).await.unwrap();
    let err = reopened.clear_cache(None, None).await.unwrap_err();
    assert!(err.to_string().contains("deleted nothing"));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn saved_list_guest_job_and_backup_alone_cannot_authorize_deletion() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::GuestJob, ceiling).await;
        saved_list_cleanup(SavedList::BackupOnly, ceiling).await;
    }
}

#[tokio::test]
async fn saved_list_control_reclaims_only_streamed_blocks() {
    for ceiling in [true, false] {
        saved_list_cleanup(SavedList::Intact, ceiling).await;
    }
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
    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store2.clone(), 2_000_000);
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
    use autobee::encoding::{Oplog, OplogMessageV4, encode_oplog};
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

    // 3. Own channel log with large entries (2 x 512 KiB = 1 MiB) missing from sparse catalog. A writable core
    // without a name or a channel stops every cleanup.
    let kp = hypercore::crypto::KeyPair::generate();
    let w_opts = StoreGetOptions {
        key_pair: Some(kp),
        ..StoreGetOptions::default()
    };
    let writable_session = store.get(w_opts).await.expect("writable unnamed");
    writable_session
        .set_user_data("referrer", Some(&[9; 32]))
        .await
        .expect("channel name");
    let writable_blocks: Vec<_> = (0..2u8)
        .map(|i| {
            encode_oplog(&mut Oplog::V4(OplogMessageV4 {
                timestamp: 0,
                links: vec![],
                batch: None,
                views: None,
                trusted: None,
                witness: None,
                approvals: None,
                optimistic: false,
                value: Some(payload_block(i + 90, BLOCK).into()),
                hash: None,
                weight_hint: None,
                drift: None,
            }))
        })
        .collect();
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
    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store2.clone(), 3_000_000);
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

    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store.clone(), 4_000_000);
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
    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store2.clone(), 10_000_000);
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

const MIB: u64 = 1024 * 1024;

type ChangeFilms = dyn Fn(&mut Vec<Film>) + Send;

/// Players inside the app. With `close_next`, all of them close right after the next look at them.
#[derive(Default)]
struct Player {
    films: Mutex<Vec<Film>>,
    closed: Mutex<HashSet<[u8; 32]>>,
    close_next: AtomicBool,
    suspended: AtomicBool,
    /// Changes what each look at the films finds.
    change: Mutex<Option<Box<ChangeFilms>>>,
}

impl Player {
    fn of(films: impl IntoIterator<Item = Film>) -> Arc<Self> {
        Arc::new(Self {
            films: Mutex::new(films.into_iter().collect()),
            ..Self::default()
        })
    }

    fn close(&self, key: [u8; 32]) {
        self.films.lock().unwrap().retain(|film| film.key != key);
        self.closed.lock().unwrap().insert(key);
    }
}

impl BlobStreams for Player {
    fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        let keys: HashSet<_> = self.films().iter().map(|film| film.key).collect();
        if self.close_next.swap(false, Ordering::AcqRel) {
            keys.iter().for_each(|key| self.close(*key));
        }
        keys
    }
    fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        let mut progress = HashMap::new();
        for film in self.films() {
            if let Some(at) = film.position {
                let furthest = progress.entry(film.key).or_insert(at);
                *furthest = at.max(*furthest);
            }
        }
        progress
    }
    fn films(&self) -> Vec<Film> {
        let mut films = self.films.lock().unwrap().clone();
        if let Some(change) = &*self.change.lock().unwrap() {
            change(&mut films);
        }
        films
    }
    fn take_closed(&self) -> HashSet<[u8; 32]> {
        std::mem::take(&mut *self.closed.lock().unwrap())
    }
    fn suspended(&self) -> bool {
        self.suspended.load(Ordering::Acquire)
    }
    fn abort_streams(&self, _only: Option<[u8; 32]>, _except: Option<[u8; 32]>) {}
    fn link(&self, _key: &[u8; 32], _blob: &hyperblobs::BlobId, _mime: &str) -> String {
        String::new()
    }
}

/// `count` blocks of a core, from block `first`.
fn part(first: u64, count: u64) -> hyperblobs::BlobId {
    hyperblobs::BlobId {
        block_offset: first,
        block_length: count,
        byte_offset: first * BLOCK as u64,
        byte_length: count * BLOCK as u64,
    }
}

/// One player of a film of `blocks` blocks that has read `read` of them.
fn plays(handle: u64, key: [u8; 32], blocks: u64, read: u64) -> Film {
    Film {
        handle,
        key,
        blob: part(0, blocks),
        position: Some(read * BLOCK as u64),
        reading: true,
    }
}

async fn local_blocks(store: &Corestore, key: [u8; 32], end: u64) -> u64 {
    let core = store
        .get(StoreGetOptions::key(key))
        .await
        .expect("open core");
    let blocks = core.count_local(0, end);
    core.close();
    blocks
}

fn film_blocks(count: u64) -> Vec<Vec<u8>> {
    (0..count).map(|i| payload_block(i as u8, BLOCK)).collect()
}

fn parse_key(hex: &str) -> [u8; 32] {
    let mut key = [0u8; 32];
    for (byte, pair) in key.iter_mut().zip(hex.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap();
    }
    key
}

fn unfinished_save(key: &[u8; 32], blocks: u64) -> Announce {
    let size = blocks * BLOCK as u64;
    serde_json::from_value(json!({
        "type": "announce", "id": "film:unfinished", "title": "Unfinished", "size": size,
        "blobs": hex_encode(key), "sha256": "ab".repeat(32),
        "blob": {"blockOffset": 0, "blockLength": blocks, "byteOffset": 0, "byteLength": size}
    }))
    .expect("announce")
}

fn upload_meta() -> PutMeta {
    PutMeta {
        id: "film:upload".into(),
        title: "Upload".into(),
        private_entry: None,
        epoch: None,
        store: Some("video:upload".into()),
        expected_size: None,
        extra: Map::new(),
    }
}

/// Runs the host's clock past the pause after a start until `film` has under `blocks` blocks, or
/// for 15 s.
async fn play_until_trimmed(host: &DiskHost, store: &Corestore, film: [u8; 32], blocks: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while local_blocks(store, film, blocks).await == blocks
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
        host.0.now_ms.fetch_add(5_000, Ordering::Relaxed);
    }
    // The pass that cleared the blocks also shrinks the files.
    tokio::time::sleep(Duration::from_secs(2)).await;
}

/// The film waits at one byte, as a paused player does, on a nearly full disk with no cache limit:
/// the watched part leaves the disk by the rules of a cast.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_film_paused_in_the_app_is_trimmed_like_a_cast() {
    const FILM_BLOCKS: u64 = 384;
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());
    let film = replicate_readonly_core(&writer, &store, "film", &film_blocks(FILM_BLOCKS)).await;
    writer.close().await;
    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store.clone(), 5_000_000);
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
    blobs.blob_core(&film).await.expect("film core");
    let playhead = 368u64;
    blobs.register_media_streams(Some(Player::of([plays(1, film, FILM_BLOCKS, playhead)])));
    let before = db_bytes(dir.path());
    host.0.disk.store(before + 900 * MIB, Ordering::Relaxed);

    play_until_trimmed(&host, &store, film, FILM_BLOCKS).await;
    // The files shrink after the blocks are cleared, and later on a busy machine. The clock of the
    // host stands still here, so no second trim makes up for a short one.
    let blocks = local_blocks(&store, film, FILM_BLOCKS).await;
    let first = db_bytes(dir.path());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while db_bytes(dir.path()) + 100 * MIB > before && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after = db_bytes(dir.path());
    let left = local_blocks(&store, film, FILM_BLOCKS).await;
    println!("paused film: disk {before} -> {first} -> {after}, blocks {blocks} -> {left}");
    assert!(
        after + 100 * MIB <= before,
        "the watched part stayed on disk: {before} -> {after}, {left} of {FILM_BLOCKS} blocks left"
    );
    let core = store
        .get(StoreGetOptions::key(film))
        .await
        .expect("film core");
    // A skip back of 64 MiB stays local.
    assert_eq!(
        core.count_local(playhead - 128, FILM_BLOCKS),
        FILM_BLOCKS - playhead + 128
    );
    core.close();
    blobs.register_media_streams(None);
    store.close().await;
}

/// Playing a saved title, an unfinished save or an upload never trims it, beside a film that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn playing_a_saved_title_an_unfinished_save_or_an_upload_keeps_it() {
    const BLOCKS: u64 = 192;
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());
    let blocks = film_blocks(BLOCKS);
    let film = replicate_readonly_core(&writer, &store, "film", &blocks).await;
    let saved = replicate_readonly_core(&writer, &store, "saved", &blocks).await;
    let unfinished = replicate_readonly_core(&writer, &store, "unfinished", &blocks).await;
    writer.close().await;
    let half = store
        .get(StoreGetOptions::key(unfinished))
        .await
        .expect("unfinished core");
    half.clear(180, BLOCKS)
        .await
        .expect("the end of the save is missing");
    half.close();
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!([hex_encode(&saved)]).to_string(),
    )
    .expect("saved list");
    let host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 5_000_000);
    host.0
        .announces
        .lock()
        .unwrap()
        .insert("unfinished".into(), unfinished_save(&unfinished, BLOCKS));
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
    blobs.pin("unfinished", true).await.expect("pin");
    let upload = blobs
        .put(
            upload_meta(),
            BytesSource(payload_block(9, BLOCKS as usize * BLOCK)),
        )
        .await
        .expect("upload");
    let upload = parse_key(&upload.blobs);
    for key in [film, saved, unfinished, upload] {
        blobs.blob_core(&key).await.expect("open core");
    }
    blobs.register_media_streams(Some(Player::of(
        (1..)
            .zip([film, saved, unfinished, upload])
            .map(|(handle, key)| plays(handle, key, BLOCKS, BLOCKS)),
    )));
    host.0
        .disk
        .store(db_bytes(dir.path()) + 900 * MIB, Ordering::Relaxed);

    play_until_trimmed(&host, &store, film, BLOCKS).await;
    assert!(
        local_blocks(&store, film, BLOCKS).await < BLOCKS,
        "the film that is only watched is trimmed"
    );
    assert_eq!(
        local_blocks(&store, saved, BLOCKS).await,
        BLOCKS,
        "saved title"
    );
    assert_eq!(
        local_blocks(&store, unfinished, BLOCKS).await,
        180,
        "unfinished save"
    );
    assert_eq!(local_blocks(&store, upload, BLOCKS).await, BLOCKS, "upload");
    blobs.register_media_streams(None);
    blobs.stop_all_pin_downloads();
    store.close().await;
}

/// A film larger than the free disk plays inside the app. The ceiling gives the watched part back
/// until the reserve is free again; the part ahead, a saved title, an unfinished save and an upload
/// stay.
#[tokio::test]
async fn a_film_played_in_the_app_gives_the_disk_reserve_back() {
    const RESERVE: u64 = 2 * 1024 * MIB;
    const FILM_BLOCKS: u64 = 512;
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());
    let short = film_blocks(6);
    let saved = replicate_readonly_core(&writer, &store, "saved", &short).await;
    let unfinished = replicate_readonly_core(&writer, &store, "unfinished", &short).await;
    let half = store
        .get(StoreGetOptions::key(unfinished))
        .await
        .expect("unfinished core");
    half.clear(3, 6).await.expect("half of the save is missing");
    half.close();
    let film = replicate_readonly_core(&writer, &store, "film", &film_blocks(FILM_BLOCKS)).await;
    writer.close().await;

    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!([hex_encode(&saved)]).to_string(),
    )
    .expect("saved list");
    let host = DiskHost::new(dir.path().to_path_buf(), store.clone(), 5_000_000);
    host.0
        .announces
        .lock()
        .unwrap()
        .insert("unfinished".into(), unfinished_save(&unfinished, 6));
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
    blobs.pin("unfinished", true).await.expect("pin");
    let upload = blobs
        .put(upload_meta(), BytesSource(payload_block(9, 2 * BLOCK)))
        .await
        .expect("upload");

    blobs.set_cache_max_bytes(10e9);
    blobs.blob_core(&film).await.expect("film core");
    let playhead = 496u64;
    blobs.register_media_streams(Some(Player::of([plays(1, film, FILM_BLOCKS, playhead)])));

    // Half of the film went into the reserve: far more than the tenth of the cache that one pass
    // evicts beyond its limit.
    let before = db_bytes(dir.path());
    let disk = before + RESERVE - 130 * MIB;
    host.0.disk.store(disk, Ordering::Relaxed);
    // The film plays, then waits at the same byte.
    let ceiling = blobs.enforce_cache_ceiling(None).await;
    let paused = blobs.enforce_cache_ceiling(None).await;
    let after = db_bytes(dir.path());
    println!(
        "in-app play: disk {before} -> {after}, evicted {} then {}",
        ceiling.evicted, paused.evicted
    );
    assert!(
        disk - after >= RESERVE,
        "the reserve is short by {} bytes",
        RESERVE.saturating_sub(disk - after)
    );
    let core = store
        .get(StoreGetOptions::key(film))
        .await
        .expect("film core");
    assert_eq!(
        core.count_local(playhead - 8, FILM_BLOCKS),
        FILM_BLOCKS - playhead + 8,
        "the player's own part of the film stays"
    );
    core.close();
    assert_eq!(local_blocks(&store, saved, 6).await, 6, "saved title");
    assert_eq!(
        local_blocks(&store, unfinished, 6).await,
        3,
        "unfinished save"
    );
    let upload = parse_key(&upload.blobs);
    assert_eq!(local_blocks(&store, upload, 2).await, 2, "upload");
    blobs.register_media_streams(None);
    blobs.stop_all_pin_downloads();
    store.close().await;
}

/// The film a closed player leaves is plain cache after 40 s, not ten minutes later or after a
/// restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_player_gives_its_film_back_to_the_cache_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir.path());
    let saved = replicate_readonly_core(&writer, &store, "saved", &film_blocks(3)).await;
    let film = replicate_readonly_core(&writer, &store, "film", &film_blocks(24)).await;
    writer.close().await;
    store.close().await;
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!([hex_encode(&saved)]).to_string(),
    )
    .expect("saved list");

    let node = create_node(json!({
        "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
        "streamServer": false
    }))
    .await
    .expect("node");
    let media = Arc::new(MediaSessionManager::new());
    media.set_node(Some(node.clone()));
    let opened = media
        .open(MediaOpenReq {
            kind: "p2p".into(),
            key: String::new(),
            blobs: hex_encode(&film),
            // 24 blocks from 0, 12 MiB from 0, as compact uints.
            blob_spec: vec![0, 24, 0, 0xfe, 0, 0, 0xc0, 0].into(),
            purpose: "play".into(),
        })
        .await
        .expect("open the film");
    node.set_cache_max_bytes(4.0 * MIB as f64).await;
    node.enforce_cache_ceiling(None).await.expect("pass");
    assert_eq!(
        local_blocks(node.store(), film, 24).await,
        24,
        "the film stays while a player has it open"
    );

    let playing = db_bytes(dir.path());
    assert!(media.close(opened.handle));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while db_bytes(dir.path()) + 8 * MIB > playing && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let closed = db_bytes(dir.path());
    println!("closed player: disk {playing} -> {closed}");
    assert!(
        closed + 8 * MIB <= playing,
        "a closed player kept its film on disk: {playing} -> {closed}"
    );
    assert_eq!(local_blocks(node.store(), film, 24).await, 0);
    assert_eq!(local_blocks(node.store(), saved, 3).await, 3, "saved title");
    media.set_node(None);
    node.close().await.expect("close node");
}

/// A TV whose fake disk holds a replica of each film in `films` (name, blocks), all of them open.
struct Tv {
    dir: tempfile::TempDir,
    _writer_dir: tempfile::TempDir,
    store: Corestore,
    host: DiskHost,
    blobs: Blobs<DummyChannel, DummySwarm, DiskHost>,
}

impl Tv {
    async fn open<const N: usize>(films: [(&str, u64); N]) -> (Self, [[u8; 32]; N]) {
        let dir = tempfile::tempdir().expect("tempdir");
        let writer_dir = tempfile::tempdir().expect("writer dir");
        let writer = Corestore::open(writer_dir.path()).expect("writer store");
        let store = open_disk_store(dir.path());
        let mut keys = [[0; 32]; N];
        for (key, (name, blocks)) in keys.iter_mut().zip(films) {
            *key = replicate_readonly_core(&writer, &store, name, &film_blocks(blocks)).await;
        }
        writer.close().await;
        let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store.clone(), 5_000_000);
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
        for key in &keys {
            blobs.blob_core(key).await.expect("open core");
        }
        let tv = Self {
            dir,
            _writer_dir: writer_dir,
            store,
            host,
            blobs,
        };
        (tv, keys)
    }

    fn leave_free(&self, bytes: u64) {
        let disk = db_bytes(self.dir.path()) + bytes;
        self.host.0.disk.store(disk, Ordering::Relaxed);
    }

    /// The blocks of a film on disk, counted without opening it, which would touch it.
    fn on_disk(&self, film: [u8; 32]) -> u64 {
        let disc = self.blobs.blob_disc(&film);
        read_core_stats_from_store(self.store.store(), &disc).map_or(0, |core| core.blocks)
    }

    /// Closes the one player of `film` on a disk over its limit. No timer has seen the close yet.
    fn play_and_close(&self, film: [u8; 32], blocks: u64) -> Arc<Player> {
        let player = Player::of([plays(1, film, blocks, blocks)]);
        self.blobs.register_media_streams(Some(player.clone()));
        self.leave_free(1900 * MIB);
        player.close(film);
        player
    }

    async fn is_cleared(&self, film: [u8; 32]) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while self.on_disk(film) > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.on_disk(film) == 0
    }

    async fn pass_ms(&self, ms: u64) {
        self.host.0.now_ms.fetch_add(ms, Ordering::Relaxed);
        // The films are looked at once a second.
        tokio::time::sleep(Duration::from_millis(2500)).await;
    }

    /// Lets the 40 s after a close pass, then waits until the files are `bytes` smaller than
    /// `before`, for 15 s. Only the disk is watched: counting blocks opens the film, and a film
    /// that is open is not cleared.
    async fn shrinks(&self, before: u64, bytes: u64) {
        self.pass_ms(0).await;
        self.pass_ms(40_000).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while db_bytes(self.dir.path()) + bytes > before && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    async fn trim_behind_the_end(&self, film: [u8; 32], blocks: u64) {
        let opts = EvictOptions {
            playhead_byte: blocks * BLOCK as u64,
            keep_behind_bytes: 8 * MIB,
            keep_ahead_bytes: None,
            max_bytes: None,
        };
        self.blobs.evict_behind(&film, part(0, blocks), opts).await;
    }

    async fn close(self) {
        self.blobs.register_media_streams(None);
        self.store.close().await;
    }
}

/// Two players of one film can be far apart, so it is not trimmed. A handle that never read is no
/// player, and neither is a second request of one cast.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_film_that_two_players_read_is_not_trimmed() {
    const BLOCKS: u64 = 192;
    let films = [
        ("film", BLOCKS),
        ("twice", BLOCKS),
        ("cast", BLOCKS),
        ("alone", BLOCKS),
    ];
    let (tv, [film, twice, cast, alone]) = Tv::open(films).await;
    let idle = Film {
        position: None,
        reading: false,
        ..plays(2, film, BLOCKS, 0)
    };
    tv.blobs.register_media_streams(Some(Player::of([
        plays(1, film, BLOCKS, BLOCKS),
        idle,
        plays(3, twice, BLOCKS, 32),
        plays(4, twice, BLOCKS, BLOCKS),
        plays(5, cast, BLOCKS, BLOCKS),
    ])));
    let cast_read = tv.blobs.track_read(cast);
    tv.leave_free(900 * MIB);
    play_until_trimmed(&tv.host, &tv.store, film, BLOCKS).await;
    assert!(
        local_blocks(&tv.store, film, BLOCKS).await < BLOCKS,
        "the film with one player is trimmed"
    );
    for _ in 0..4 {
        tv.host.0.now_ms.fetch_add(5_000, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(
        local_blocks(&tv.store, twice, BLOCKS).await,
        BLOCKS,
        "two players in the app"
    );
    assert_eq!(
        local_blocks(&tv.store, cast, BLOCKS).await,
        BLOCKS,
        "a player in the app and a cast"
    );
    drop(cast_read);
    play_until_trimmed(&tv.host, &tv.store, cast, BLOCKS).await;
    assert!(
        local_blocks(&tv.store, cast, BLOCKS).await < BLOCKS,
        "the cast ended"
    );

    let requests = [tv.blobs.track_read(alone), tv.blobs.track_read(alone)];
    let behind_the_earlier = EvictOptions {
        playhead_byte: 160 * BLOCK as u64,
        keep_behind_bytes: 64 * MIB,
        keep_ahead_bytes: None,
        max_bytes: None,
    };
    tv.blobs
        .evict_behind(&alone, part(0, BLOCKS), behind_the_earlier)
        .await;
    drop(requests);
    assert_eq!(
        local_blocks(&tv.store, alone, BLOCKS).await,
        BLOCKS - 24,
        "one cast with two requests is trimmed behind the earlier one"
    );
    tv.close().await;
}

/// The player seeks back while the blocks behind its old place are being cleared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_back_during_a_trim_keeps_what_the_player_went_back_to() {
    const BLOCKS: u64 = 192;
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    let core = tv.blobs.blob_core(&film).await.expect("film core");
    *player.change.lock().unwrap() = Some(Box::new(move |films| {
        if core.count_local(0, BLOCKS) < BLOCKS {
            films[0].position = Some(100 * BLOCK as u64);
        }
    }));
    tv.blobs.register_media_streams(Some(player));
    tv.trim_behind_the_end(film, BLOCKS).await;
    let gone = BLOCKS - local_blocks(&tv.store, film, BLOCKS).await;
    assert!(gone > 0, "the trim began");
    assert_eq!(gone, 64, "the blocks around the new place stay");
    tv.close().await;
}

/// The player closes while the blocks behind it are being cleared: its place says nothing about
/// what a cast that goes on still needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trim_stops_when_its_player_closes() {
    const BLOCKS: u64 = 192;
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    let core = tv.blobs.blob_core(&film).await.expect("film core");
    *player.change.lock().unwrap() = Some(Box::new(move |films| {
        if core.count_local(0, BLOCKS) < BLOCKS {
            films.clear();
        }
    }));
    tv.blobs.register_media_streams(Some(player));
    tv.trim_behind_the_end(film, BLOCKS).await;
    let gone = BLOCKS - local_blocks(&tv.store, film, BLOCKS).await;
    assert_eq!(gone, 64, "only the first clear");
    tv.close().await;
}

/// The player closes while the cache limit clears another film. The cast that goes on is far
/// behind the place where the player was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cache_limit_forgets_the_place_of_a_player_that_closed() {
    const BLOCKS: u64 = 192;
    let (tv, [other, film]) = Tv::open([("other", 24), ("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    // Read from the disk: a film that is open here is not cleared.
    let (store, disc) = (tv.store.clone(), tv.blobs.blob_disc(&other));
    let on_disk = read_core_stats_from_store(store.store(), &disc).map(|core| core.blocks);
    assert_eq!(on_disk, Some(24), "the other film is on the disk");
    *player.change.lock().unwrap() = Some(Box::new(move |films| {
        if read_core_stats_from_store(store.store(), &disc).is_none_or(|core| core.blocks == 0) {
            films.clear();
        }
    }));
    tv.blobs.register_media_streams(Some(player));
    let _cast_read = tv.blobs.track_read(film);
    tv.leave_free(900 * MIB);
    tv.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(
        local_blocks(&tv.store, other, 24).await,
        0,
        "the other film goes"
    );
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        BLOCKS,
        "the blocks that the cast reads next"
    );
    tv.close().await;
}

/// A closed film is kept for 40 s: a second Play finds it, and the next film can still take its
/// place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_film_is_kept_for_a_second_play() {
    const BLOCKS: u64 = 48;

    // Play again: its link is opened at once, and its player opens the film later.
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let _player = tv.play_and_close(film, BLOCKS);
    let link = unfinished_save(&film, BLOCKS);
    tv.blobs.warm(&link).await.expect("open the link");
    tv.pass_ms(0).await;
    tv.pass_ms(25_000).await;
    assert_eq!(tv.on_disk(film), BLOCKS, "the film that Play chose");
    let opened = tv
        .blobs
        .resolve_media_blob(film, Some(part(0, BLOCKS)))
        .await;
    assert!(opened.is_some(), "the film opens");
    drop(opened);
    tv.close().await;

    // The film goes after 40 s, touched or not.
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let _player = tv.play_and_close(film, BLOCKS);
    tv.pass_ms(0).await;
    tv.pass_ms(38_000).await;
    assert_eq!(tv.on_disk(film), BLOCKS, "nothing touched it for 38 s");
    for _ in 0..3 {
        tv.blobs.blob_core(&film).await.expect("touch the film");
        tv.pass_ms(500).await;
    }
    assert_eq!(tv.on_disk(film), BLOCKS, "before the 40 s");
    tv.pass_ms(500).await;
    assert!(tv.is_cleared(film).await, "after the 40 s");
    tv.close().await;

    // The next film starts at once.
    let (tv, [film, next]) = Tv::open([("film", BLOCKS), ("next", BLOCKS)]).await;
    let player = tv.play_and_close(film, BLOCKS);
    // Later than the last touch of the closed film: the newest touch is the film that plays.
    tv.pass_ms(1_000).await;
    tv.blobs.blob_core(&next).await.expect("open the next film");
    let plays_next = plays(2, next, BLOCKS, BLOCKS);
    player.films.lock().unwrap().push(plays_next);
    tv.leave_free(1900 * MIB);
    tv.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(tv.on_disk(film), 0, "the closed film makes room");
    assert!(tv.on_disk(next) > 0, "the film that plays");
    tv.close().await;
}

/// The film opened last is the one that plays, also when both were opened in one millisecond.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_film_takes_its_place_when_both_open_in_one_millisecond() {
    const BLOCKS: u64 = 48;
    // The test clock stands still here, so both films have the same time.
    let (tv, [film, next]) = Tv::open([("film", BLOCKS), ("next", BLOCKS)]).await;
    let player = tv.play_and_close(film, BLOCKS);
    tv.blobs.blob_core(&next).await.expect("open the next film");
    let plays_next = plays(2, next, BLOCKS, BLOCKS);
    player.films.lock().unwrap().push(plays_next);
    tv.leave_free(1900 * MIB);
    tv.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(tv.on_disk(film), 0, "the closed film makes room");
    assert!(tv.on_disk(next) > 0, "the film that plays");
    tv.close().await;
}

/// A cache pass reads the clock once, while it chooses the film that plays. A film opened at that
/// moment comes too late to be chosen, and must not lose its blocks as it starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_film_opened_while_a_cache_pass_chooses_keeps_its_blocks() {
    const BLOCKS: u64 = 48;
    let (tv, [starts, plays]) = Tv::open([("starts", BLOCKS), ("plays", BLOCKS)]).await;
    tv.leave_free(1900 * MIB);
    // The first pass of a start looks for unlisted films, and that reads the clock earlier.
    tv.blobs.adopt_orphan_cores(false).await;
    let (blobs, runtime) = (tv.blobs.clone(), tokio::runtime::Handle::current());
    *tv.host.0.at_clock.lock().unwrap() = Some(Box::new(move || {
        tokio::task::block_in_place(|| runtime.block_on(blobs.blob_core(&starts)))
            .expect("open the film that starts");
    }));
    tv.blobs.enforce_cache_ceiling(None).await;
    let opened = tv.host.0.at_clock.lock().unwrap().is_none();
    assert!(opened, "the film was opened during the pass");
    // Opened any earlier, the other film would have been chosen, and this one cleared.
    assert_eq!(tv.on_disk(plays), BLOCKS, "the film the pass chose");
    assert_eq!(tv.on_disk(starts), BLOCKS, "the film that starts");
    tv.close().await;
}

/// The player closes between the two looks a cache pass takes at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_player_that_closes_during_a_cache_pass_is_not_missed() {
    const BLOCKS: u64 = 192;
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    tv.blobs.register_media_streams(Some(player.clone()));
    let playing = db_bytes(tv.dir.path());
    tv.leave_free(1900 * MIB);
    player.close_next.store(true, Ordering::Release);
    tv.shrinks(playing, 48 * MIB).await;
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        0,
        "the film of the closed player goes"
    );
    tv.close().await;
}

/// The app's player closes while the same film is still cast from this device.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_player_leaves_a_film_that_is_still_cast() {
    const BLOCKS: u64 = 64;
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    tv.blobs.register_media_streams(Some(player.clone()));
    let cast_read = tv.blobs.track_read(film);
    let playing = db_bytes(tv.dir.path());
    tv.leave_free(1900 * MIB);
    player.close(film);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        BLOCKS,
        "the cast still reads the film"
    );
    // The cast outlasts the ten minutes for which a close counts.
    tv.host.0.now_ms.fetch_add(11 * 60_000, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(cast_read);
    tv.shrinks(playing, 16 * MIB).await;
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        0,
        "the film goes once nothing reads it"
    );
    tv.close().await;
}

/// Older cores hold several films. Neither the trim nor the cache limit takes the one beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trimming_a_film_keeps_the_film_beside_it_in_the_same_core() {
    const BESIDE: u64 = 96;
    const FILM: u64 = 192;
    let (tv, [both]) = Tv::open([("both", BESIDE + FILM)]).await;
    tv.blobs.register_media_streams(Some(Player::of([Film {
        blob: part(BESIDE, FILM),
        ..plays(1, both, FILM, FILM)
    }])));
    tv.leave_free(900 * MIB);
    play_until_trimmed(&tv.host, &tv.store, both, BESIDE + FILM).await;
    let left = local_blocks(&tv.store, both, BESIDE + FILM).await;
    assert!(left < BESIDE + FILM, "the film that plays is trimmed");
    assert_eq!(
        local_blocks(&tv.store, both, BESIDE).await,
        BESIDE,
        "the film beside it"
    );
    tv.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(
        local_blocks(&tv.store, both, BESIDE).await,
        BESIDE,
        "the film beside it, after a pass of the cache limit"
    );
    assert!(
        local_blocks(&tv.store, both, BESIDE + FILM).await < left,
        "the cache limit trims the film that plays"
    );
    tv.close().await;
}

/// Two films of one core are open, and only the second one is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cache_limit_trims_the_film_that_plays_not_one_that_is_only_open() {
    const UNREAD: u64 = 96;
    const FILM: u64 = 192;
    let (tv, [both]) = Tv::open([("both", UNREAD + FILM)]).await;
    let unread = Film {
        position: None,
        reading: false,
        ..plays(1, both, UNREAD, 0)
    };
    let film = Film {
        blob: part(UNREAD, FILM),
        ..plays(2, both, FILM, FILM)
    };
    tv.blobs
        .register_media_streams(Some(Player::of([unread, film])));
    tv.leave_free(900 * MIB);
    tv.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(
        local_blocks(&tv.store, both, UNREAD).await,
        UNREAD,
        "the film that is only open"
    );
    assert!(
        local_blocks(&tv.store, both, UNREAD + FILM).await < UNREAD + FILM,
        "the film that plays is trimmed"
    );
    tv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_counts_for_ten_minutes_not_for_ever() {
    const BLOCKS: u64 = 128;
    let (tv, [old, film]) = Tv::open([("old", BLOCKS), ("film", BLOCKS)]).await;
    let player = Player::of([
        plays(1, old, BLOCKS, BLOCKS),
        plays(2, film, BLOCKS, BLOCKS),
    ]);
    tv.blobs.register_media_streams(Some(player.clone()));
    player.close(old);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    tv.host.0.now_ms.fetch_add(11 * 60_000, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Something other than a player reads the old film now.
    tv.blobs.blob_core(&old).await.expect("old film");
    let playing = db_bytes(tv.dir.path());
    tv.leave_free(1900 * MIB);
    player.close(film);
    tv.shrinks(playing, 32 * MIB).await;
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        0,
        "the film of the closed player goes"
    );
    assert_eq!(
        local_blocks(&tv.store, old, BLOCKS).await,
        BLOCKS,
        "the film that is read now stays"
    );
    tv.close().await;
}

/// A node with one 24-block film, its cache limit under the film's size, and the film open.
async fn node_playing(dir: &Path) -> (Arc<CoreNode>, Arc<MediaSessionManager>, [u8; 32], u64) {
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer = Corestore::open(writer_dir.path()).expect("writer store");
    let store = open_disk_store(dir);
    let film = replicate_readonly_core(&writer, &store, "film", &film_blocks(24)).await;
    writer.close().await;
    store.close().await;
    std::fs::write(
        dir.join("kept-copies.json"),
        json!(["ef".repeat(32)]).to_string(),
    )
    .expect("saved list");
    let node = create_node(json!({
        "storage": dir, "bootstrap": ["127.0.0.1:9"], "worklet": true, "streamServer": false
    }))
    .await
    .expect("node");
    let media = Arc::new(MediaSessionManager::new());
    media.set_node(Some(node.clone()));
    let opened = media
        .open(MediaOpenReq {
            kind: "p2p".into(),
            key: String::new(),
            blobs: hex_encode(&film),
            // 24 blocks from 0, 12 MiB from 0, as compact uints.
            blob_spec: vec![0, 24, 0, 0xfe, 0, 0, 0xc0, 0].into(),
            purpose: "play".into(),
        })
        .await
        .expect("open the film");
    node.set_cache_max_bytes(4.0 * MIB as f64).await;
    (node, media, film, opened.handle)
}

/// A suspend ends the reads of a player that is still there: it reads on after the resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspend_is_not_a_close() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (node, media, film, _) = node_playing(dir.path()).await;
    // `suspend_node` and `resume` in `app.rs`: the store first, then the streams.
    node.store().suspend().await.expect("park the store");
    node.suspend_blob_server().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    node.store().resume().await.expect("reopen the store");
    node.resume_blob_server().await;
    // Longer than a closed film is kept.
    tokio::time::sleep(Duration::from_secs(45)).await;
    assert_eq!(
        local_blocks(node.store(), film, 24).await,
        24,
        "the film waits for its player"
    );
    media.set_node(None);
    node.close().await.expect("close node");
}

/// The player keeps its handle over a suspend, but it starts again after the resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_gives_the_player_its_time_to_settle_again() {
    const BLOCKS: u64 = 192;
    let (tv, [film]) = Tv::open([("film", BLOCKS)]).await;
    let player = Player::of([plays(1, film, BLOCKS, BLOCKS)]);
    tv.blobs.register_media_streams(Some(player.clone()));
    tokio::time::sleep(Duration::from_secs(2)).await;
    tv.host.0.now_ms.fetch_add(60_000, Ordering::Relaxed);
    player.suspended.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_secs(2)).await;
    tv.leave_free(900 * MIB);
    player.suspended.store(false, Ordering::Release);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        local_blocks(&tv.store, film, BLOCKS).await,
        BLOCKS,
        "nothing goes right after the resume"
    );
    play_until_trimmed(&tv.host, &tv.store, film, BLOCKS).await;
    assert!(
        local_blocks(&tv.store, film, BLOCKS).await < BLOCKS,
        "the film is trimmed later"
    );
    tv.close().await;
}

/// A seek overlaps the read before it. The player still needs what that read did not get.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_player_is_where_its_earliest_open_read_is() {
    const READ: u64 = 1;
    const PING: u64 = 2;
    let dir = tempfile::tempdir().expect("tempdir");
    let (node, media, film, handle) = node_playing(dir.path()).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (event_tx, mut events) = tokio::sync::mpsc::unbounded_channel::<u64>();
    let mut router = CommandRouter::new();
    {
        let (media, gate) = (media.clone(), gate.clone());
        router.on_request(READ, move |req| {
            let (media, gate, event_tx) = (media.clone(), gate.clone(), event_tx.clone());
            async move {
                let first = u64::from(req.data()[0]);
                let cancel = req.cancel_signal();
                let out = req.create_response_stream().await.expect("response stream");
                event_tx.send(first).expect("the test listens");
                gate.acquire().await.expect("gate open").forget();
                let read = MediaReadReq {
                    handle,
                    offset: first * BLOCK as u64,
                    length: 0,
                };
                media.read_stream(read, out, cancel).await;
                event_tx.send(100 + first).expect("the test listens");
            }
        });
    }
    router.on_request(PING, |req| async move {
        req.reply(Bytes::new()).expect("pong");
    });
    let (to_server, server_in) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let (server_out, mut from_server) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let server = Rpc::from_channels(server_out, server_in, Arc::new(router), Options::default());
    let send = |message| to_server.send(encode_frame(&message)).expect("send");
    let request = |id, command, data: &'static [u8]| Message::Request {
        id,
        command,
        stream: 0,
        data: Some(Bytes::from_static(data)),
    };

    // The player holds back a read at block 4 before its first write.
    send(request(1, READ, &[4]));
    assert_eq!(events.recv().await, Some(4));
    send(Message::Stream {
        id: 1,
        flags: STREAM_RESPONSE | STREAM_PAUSE,
        error: None,
        data: None,
    });
    send(request(2, PING, &[]));
    let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let chunk = from_server.recv().await.expect("the server stays up");
            for message in splitter.push(&chunk).expect("a whole frame") {
                if matches!(message, Message::Response { id: 2, .. }) {
                    return;
                }
            }
        }
    })
    .await
    .expect("the pause landed");
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !media.stream_progress().contains_key(&film) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the read reached its first write");

    // Its seek to block 8 reads to the end of the film.
    send(request(3, READ, &[8]));
    assert_eq!(events.recv().await, Some(8));
    gate.add_permits(1);
    let done = tokio::time::timeout(Duration::from_secs(10), events.recv()).await;
    assert_eq!(done.expect("the seek is read"), Some(108));
    let at = media.stream_progress()[&film];
    assert!(at <= 5 * BLOCK as u64, "the player is counted at byte {at}");

    drop(server);
    media.set_node(None);
    node.close().await.expect("close node");
}

async fn downloads_store(
    dir: &Path,
    store: &Corestore,
    key: &[u8; 32],
) -> Blobs<DummyChannel, DummySwarm, DiskHost> {
    let host = DiskHost::with_saved_list(dir.to_owned(), store.clone(), 5_000_000);
    host.0
        .announces
        .lock()
        .unwrap()
        .insert("film".into(), unfinished_save(key, 1));
    Blobs::open(
        dir.to_owned(),
        store.clone(),
        DummyChannel::default(),
        DummySwarm,
        host,
        true,
    )
    .await
    .unwrap()
}

async fn over_cap_store(
    dir: &Path,
    pins: &str,
    restart: bool,
) -> (
    Corestore,
    Blobs<DummyChannel, DummySwarm, DiskHost>,
    [u8; 32],
) {
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let mut store = open_disk_store(dir);
    let film = replicate_readonly_core(&writer, &store, "download", &film_blocks(2)).await;
    writer.close().await;
    let path = dir.join("pins.json");
    std::fs::write(&path, pins).unwrap();
    if restart {
        let first = downloads_store(dir, &store, &film).await;
        assert!(first.clear_cache(None, None).await.is_err());
        drop(first);
        store.close().await;
        assert!(!path.exists());
        assert!(std::fs::read_dir(dir).unwrap().flatten().any(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("pins.json.corrupt-")
                && std::fs::read(entry.path()).unwrap() == pins.as_bytes()
        }));
        store = open_disk_store(dir);
    }
    let blobs = downloads_store(dir, &store, &film).await;
    blobs.blob_core(&film).await.unwrap();
    blobs.set_cache_max_bytes(BLOCK as f64);
    assert!(blobs.cached_total_bytes().await > blobs.cache_max_bytes());
    (store, blobs, film)
}

#[tokio::test]
async fn downloads_over_cap_plays_with_broken_list_but_honors_disk_reserve() {
    let dir = tempfile::tempdir().unwrap();
    let (store, blobs, film) = over_cap_store(dir.path(), "[", false).await;
    let next = blobs.resolve_media([0x31; 32]).await;
    assert!(next.is_some());
    next.unwrap().close();
    assert!(blobs.clear_cache(None, None).await.is_err());
    assert_eq!(local_blocks(&store, film, 2).await, 2);
    blobs.host().0.disk.store(1024 * MIB, Ordering::Relaxed);
    assert!(blobs.resolve_media([0x32; 32]).await.is_none());
    store.close().await;
}

#[tokio::test]
async fn downloads_over_cap_plays_after_quarantine_restart_without_clearing() {
    let dir = tempfile::tempdir().unwrap();
    let (store, blobs, film) = over_cap_store(dir.path(), "[", true).await;
    assert!(blobs.clear_cache(None, None).await.is_err());
    assert_eq!(local_blocks(&store, film, 2).await, 2);
    let next = blobs.resolve_media([0x31; 32]).await;
    assert!(next.is_some());
    next.unwrap().close();
    store.close().await;
}

#[tokio::test]
async fn downloads_over_cap_healthy_list_still_limits_new_films() {
    let dir = tempfile::tempdir().unwrap();
    let (store, blobs, _) = over_cap_store(dir.path(), "[]", false).await;
    assert!(blobs.resolve_media([0x31; 32]).await.is_none());
    blobs.set_cache_max_bytes(0.0);
    blobs.resolve_media([0x31; 32]).await.unwrap().close();
    store.close().await;
}

#[tokio::test]
async fn downloads_unreadable_refuses_eviction_then_recovers_pin_only_film() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let store = open_disk_store(dir.path());
    let film = replicate_readonly_core(&writer, &store, "download", &film_blocks(1)).await;
    let stream = replicate_readonly_core(&writer, &store, "stream", &film_blocks(1)).await;
    writer.close().await;
    std::fs::write(
        dir.path().join("cache-lru.json"),
        json!({hex_encode(&film):1,hex_encode(&stream):2}).to_string(),
    )
    .unwrap();
    let path = dir.path().join("pins.json");
    std::fs::create_dir(&path).unwrap();
    let blobs = downloads_store(dir.path(), &store, &film).await;
    assert!(!blobs.is_kept(&film));
    blobs.set_cache_max_bytes(1.0);
    blobs.enforce_cache_ceiling(None).await;
    assert_eq!(local_blocks(&store, film, 1).await, 1);
    assert_eq!(local_blocks(&store, stream, 1).await, 1);
    assert!(blobs.clear_cache(Some("film"), None).await.is_err());
    assert!(blobs.clear_cache(None, None).await.is_err());
    assert_eq!(blobs.clear_blob_hex(&film).await, 0);
    assert!(blobs.pin("film", false).await.is_err());
    assert!(blobs.pin("film", true).await.is_err());
    assert!(path.is_dir());

    std::fs::remove_dir(&path).unwrap();
    std::fs::write(
        path,
        json!([{"key":"film","blobs":hex_encode(&film),"blob":{"blockOffset":0,"blockLength":1}}])
            .to_string(),
    )
    .unwrap();
    // Playback consults memory only, and repeated automatic passes back off for a minute.
    assert!(blobs.cache_room_bytes().await >= BLOCK as u64);
    blobs.enforce_cache_ceiling(None).await;
    assert!(!blobs.is_pinned_blob(&film));
    assert_eq!(local_blocks(&store, stream, 1).await, 1);
    // A wall-clock correction cannot hold off automatic recovery past one minute.
    blobs.host().0.now_ms.fetch_sub(120_000, Ordering::Relaxed);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    blobs.enforce_cache_ceiling(None).await;
    assert!(blobs.is_pinned_blob(&film));
    assert!(!blobs.is_kept(&film));
    assert_eq!(local_blocks(&store, film, 1).await, 1);
    assert_eq!(local_blocks(&store, stream, 1).await, 0);
    blobs.stop_all_pin_downloads();
    store.close().await;
}

#[tokio::test]
async fn downloads_bad_json_cannot_be_replaced_by_a_new_pin() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_disk_store(dir.path());
    let path = dir.path().join("pins.json");
    let original = br#"[{"key":"old","blobs":"unfinished"#;
    std::fs::write(&path, original).unwrap();
    let blobs = downloads_store(dir.path(), &store, &[3; 32]).await;
    assert!(blobs.pin("film", true).await.is_err());
    assert!(blobs.clear_cache(None, None).await.is_err());
    assert!(
        std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .any(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                (name == "pins.json" || name.starts_with("pins.json.corrupt-"))
                    && std::fs::read(entry.path()).unwrap() == original
            })
    );
    store.close().await;
}

#[tokio::test]
async fn downloads_bad_row_survives_later_pin_and_still_prevents_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_disk_store(dir.path());
    let path = dir.path().join("pins.json");
    let good =
        json!({"key":"one","blobs":"aa".repeat(32),"blob":{"blockOffset":0,"blockLength":1}});
    let damaged = json!({"key":"two","blobs":"partial","blob":null,"unknown":[1,2]});
    std::fs::write(&path, json!([good, damaged]).to_string()).unwrap();
    let blobs = downloads_store(dir.path(), &store, &[3; 32]).await;
    assert!(blobs.is_pinned_key("one"));
    assert!(blobs.pin("film", true).await.unwrap().pinned);
    let rows: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(rows.contains(&damaged));
    assert!(rows.iter().any(|row| row["key"] == "one"));
    assert!(rows.iter().any(|row| row["key"] == "film"));
    assert!(blobs.clear_cache(None, None).await.is_err());
    blobs.stop_all_pin_downloads();
    store.close().await;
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

    let host = DiskHost::with_saved_list(dir.path().to_path_buf(), store.clone(), 5_000_000);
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
    assert!(!blobs.is_kept(&pinned_key));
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
async fn reclaim_legacy_storage_deletes_nothing_and_reports_the_bytes_that_stay() {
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
    for dir in [&legacy_dir, &cast_dir] {
        let store = peartube_native::node::migrate::read_store_stamp(dir)
            .expect("store stamp")
            .hash;
        let marker_payload = json!({
            "version": 3,
            "to": primary,
            "at": 1,
            "copied": 0,
            "locked": 0,
            "unmigrated": 0,
            "missing": [],
            "store": store,
            "titles": []
        })
        .to_string();
        std::fs::write(dir.join(&marker), &marker_payload).expect("write finished marker");
    }

    let res = node
        .reclaim_legacy_storage(
            vec![
                legacy_dir.display().to_string(),
                cast_dir.display().to_string(),
                active_dir.display().to_string(),
            ],
            None,
        )
        .await
        .expect("reclaim_legacy_storage");

    // The active store is not an old folder.
    assert_eq!(
        (res.removed, res.freed_bytes, res.kept),
        (0, 0, 2),
        "{res:?}"
    );
    assert!(res.kept_bytes >= 65_536 + 8192, "{res:?}");
    assert!(legacy_dir.join("corestore").join("dummy.bin").exists());
    assert!(cast_dir.join("corestore").join("keep.bin").exists());
    assert!(active_dir.exists());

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
    // Reclaim reads only folders of the active account: each old install held the same seed.
    let account = "33".repeat(32);
    for dir in [&valid_dir, &holds_active, &locked_dir] {
        std::fs::create_dir_all(dir.join("corestore")).expect("mkdir corestore");
        std::fs::write(
            dir.join("identity.json"),
            json!({ "masterSeed": account }).to_string(),
        )
        .expect("write legacy identity");
        std::fs::write(dir.join("corestore").join("dummy.bin"), vec![0x42; 4096])
            .expect("write legacy dummy");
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

    let mut markers = Vec::new();
    for (dir, locked, holds_active) in [
        (&valid_dir, 0, false),
        (&holds_active, 0, true),
        (&locked_dir, 3, false),
    ] {
        let store = peartube_native::node::migrate::read_store_stamp(dir)
            .expect("store stamp")
            .hash;
        let marker = json!({
            "version": 3, "to": primary, "store": store, "copied": 0, "locked": locked,
            "holdsActive": holds_active, "unmigrated": 0
        })
        .to_string();
        std::fs::write(dir.join(&marker_name), &marker).expect("finished marker");
        markers.push((dir, marker));
    }

    let res = node
        .reclaim_legacy_storage(
            vec![
                valid_dir.display().to_string(),
                holds_active.display().to_string(),
                locked_dir.display().to_string(),
            ],
            None,
        )
        .await
        .expect("reclaim_legacy_storage");

    // No folder goes, whatever its marker says: the one whose channel is still live in it
    // (`holdsActive`) and the one that left private entries behind (`locked`) survive beside the
    // finished one, and every folder's bytes stay.
    assert_eq!(
        (res.removed, res.freed_bytes, res.kept),
        (0, 0, 3),
        "{res:?}"
    );
    assert!(res.kept_bytes >= 3 * 4096, "{res:?}");
    assert!(valid_dir.exists(), "valid dir must survive");
    assert!(holds_active.exists(), "holdsActive dir must survive");
    assert!(locked_dir.exists(), "locked dir must survive");

    // Each marker proves a finished copy, so no folder is scanned again and no marker is rewritten.
    for (dir, marker) in markers {
        assert_eq!(
            std::fs::read_to_string(dir.join(&marker_name)).expect("marker stays"),
            marker,
            "{}: a finished marker is not written again",
            dir.display()
        );
    }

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
    // open the store and must fail closed.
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

    // A marker that names a different destination does not prove a copy.
    std::fs::write(
        wrong_dest.join(&marker_name),
        json!({"version":3,"to":"cd".repeat(32),"at":1,"copied":0,"locked":0,"holdsActive":false,"unmigrated":0})
            .to_string(),
    )
    .expect("wrong-dest marker");
    // An unversioned pre-fix marker does not either.
    std::fs::write(old_marker.join(&marker_name), "{}").expect("old marker");

    let err = node
        .reclaim_legacy_storage(
            vec![
                wrong_dest.display().to_string(),
                old_marker.display().to_string(),
            ],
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
        .reclaim_legacy_storage(vec![legacy.display().to_string()], None)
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
