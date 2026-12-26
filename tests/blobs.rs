//! Parity and behaviour tests for [`Blobs`].
//!
//! `fixtures/blobs-reference.json` is generated from the app's own `src/node/blobs.js` by
//! `tests/js/blobs-fixtures.mjs`, running the same scenarios against real hypercore/hyperblobs.
//! Every recorded value here must come out identical: channel ops, core keys, announce fields,
//! plain and encrypted core blocks, and the cache ceiling's decisions for a scripted sequence.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::GetOptions;
use peartube_native::node::Node;
use peartube_native::node::PutSource;
use peartube_native::node::api::{Announce, PutMeta};
use peartube_native::node::blobs::{
    BlobHost, BlobStreams, Blobs, BlobsError, ChannelView, Compact, ContentSwarm, RechunkOptions,
    SendFuture,
};
use peartube_native::node::core::{NodeSource, create_node};
use peartube_native::node::hash_state::{Sha256State, base64_decode, base64_encode};
use peartube_native::traffic::{Connection, Options as TrafficOptions, TrafficGate};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncWriteExt};

const FIXTURES: &str = include_str!("../fixtures/blobs-reference.json");
const BLOCK: usize = 512 * 1024;

fn fixtures() -> Value {
    serde_json::from_str(FIXTURES).expect("fixtures/blobs-reference.json")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex32(s: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).expect("hex");
    }
    out
}

/// Same deterministic bytes as the JS fixture generator.
fn data(size: usize) -> Vec<u8> {
    (0..size).map(|i| ((i * 31 + 7) % 251) as u8).collect()
}

// ---------------------------------------------------------------------------------------------
// Stubs

// The stubs are owned handles, not `Arc<T>`: `Arc` is not a fundamental type, so a test crate
// cannot implement this crate's traits for it.
#[derive(Default)]
struct SwarmState {
    joined: Mutex<Vec<[u8; 32]>>,
    wanted: Mutex<Vec<[u8; 32]>>,
    left: Mutex<Vec<[u8; 32]>>,
}

#[derive(Clone, Default)]
struct TestSwarm(Arc<SwarmState>);

impl TestSwarm {
    fn joined(&self) -> Vec<[u8; 32]> {
        lock(&self.0.joined).clone()
    }

    fn wanted(&self) -> Vec<[u8; 32]> {
        lock(&self.0.wanted).clone()
    }

    fn left(&self) -> Vec<[u8; 32]> {
        lock(&self.0.left).clone()
    }
}

impl ContentSwarm for TestSwarm {
    fn announce(&self, key: [u8; 32]) {
        lock(&self.0.joined).push(key);
    }
    fn want(&self, key: [u8; 32], _owned: bool, _holds_all: bool) {
        lock(&self.0.wanted).push(key);
    }
    fn leave(&self, key: [u8; 32]) {
        lock(&self.0.left).push(key);
    }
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

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
struct ChannelState {
    writer: [u8; 32],
    primary: [u8; 32],
    ops: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    has_entries: AtomicBool,
    pause_scan: AtomicBool,
}

#[derive(Clone, Default)]
struct TestChannel(Arc<ChannelState>);

impl TestChannel {
    fn new(primary: [u8; 32], writer: [u8; 32]) -> Self {
        let state = ChannelState {
            writer,
            primary,
            ..Default::default()
        };
        Self(Arc::new(state))
    }

    fn push(&self, op: &Value) {
        let kind = op.get("type").and_then(Value::as_str).unwrap_or("op");
        let id = op.get("id").and_then(Value::as_str).unwrap_or("");
        let key = format!("{kind}/{}/{id}", hex(&self.0.writer));
        lock(&self.0.ops).push((key.into_bytes(), op.to_string().into_bytes()));
    }

    fn appended(&self) -> Vec<Value> {
        lock(&self.0.ops)
            .iter()
            .map(|(_, value)| serde_json::from_slice(value).expect("op json"))
            .collect()
    }

    fn raw_ops(&self) -> Vec<String> {
        lock(&self.0.ops)
            .iter()
            .map(|(_, value)| String::from_utf8_lossy(value).into_owned())
            .collect()
    }

    fn op_count(&self) -> usize {
        lock(&self.0.ops).len()
    }

    fn writer_hex(&self) -> String {
        hex(&self.0.writer)
    }
}

impl ChannelView for TestChannel {
    type Error = std::io::Error;

    fn local_writer(&self) -> [u8; 32] {
        self.0.writer
    }
    fn primary_key(&self) -> [u8; 32] {
        self.0.primary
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
    fn entries(&self) -> SendFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>, Self::Error>> {
        let entries = lock(&self.0.ops).clone();
        Box::pin(async move {
            if self.0.pause_scan.swap(false, Ordering::AcqRel) {
                tokio::task::yield_now().await;
            }
            Ok(entries)
        })
    }
    fn append<'a>(&'a self, op: &Value) -> SendFuture<'a, Result<(), Self::Error>> {
        self.push(op);
        Box::pin(async { Ok(()) })
    }
    fn mark_has_entries(&self) {
        self.0.has_entries.store(true, Ordering::Release);
    }
    fn sync_writer_cores(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[derive(Default)]
struct HostState {
    clock: AtomicU64,
    fresh_locked: bool,
    closing: AtomicBool,
    vault: AtomicBool,
    epoch_key: Mutex<Option<[u8; 32]>>,
    announcements: Mutex<HashMap<String, Announce>>,
    db_bytes: AtomicU64,
    compactions: Mutex<Vec<Compact>>,
    flush_started: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    pause_lookup: AtomicBool,
    storage: Mutex<Option<Corestore>>,
    free_bytes: Mutex<Option<u64>>,
}

#[derive(Clone, Default)]
struct TestHost(Arc<HostState>);

impl TestHost {
    fn new(clock: u64, fresh_locked: bool) -> Self {
        let state = HostState {
            fresh_locked,
            clock: AtomicU64::new(clock),
            ..Default::default()
        };
        state.vault.store(true, Ordering::Release);
        Self(Arc::new(state))
    }

    fn tick(&self, millis: u64) -> u64 {
        self.0.clock.fetch_add(millis, Ordering::AcqRel) + millis
    }

    fn set_epoch_key(&self, key: [u8; 32]) {
        *lock(&self.0.epoch_key) = Some(key);
    }

    fn compactions(&self) -> Vec<Compact> {
        lock(&self.0.compactions).clone()
    }

    fn set_free_bytes(&self, bytes: Option<u64>) {
        *lock(&self.0.free_bytes) = bytes;
    }
}

impl BlobHost for TestHost {
    fn fresh_locked(&self) -> bool {
        self.0.fresh_locked
    }
    fn closing(&self) -> bool {
        self.0.closing.load(Ordering::Acquire)
    }
    fn update(&self) {}
    fn now_ms(&self) -> u64 {
        self.0.clock.load(Ordering::Acquire)
    }
    fn has_vault(&self) -> bool {
        self.0.vault.load(Ordering::Acquire)
    }
    fn epoch_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        *lock(&self.0.epoch_key)
    }
    fn access_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        None
    }
    fn find_announce(&self, key: &str) -> SendFuture<'_, Option<Announce>> {
        let found = lock(&self.0.announcements).get(key).cloned();
        Box::pin(async move {
            // One lookup can be held between cloning the entry and returning it, so a test can
            // finish a removal before the caller sees the clone.
            if self.0.pause_lookup.swap(false, Ordering::AcqRel) {
                tokio::task::yield_now().await;
            }
            found
        })
    }
    fn ephemeral_announces(&self) -> SendFuture<'_, Vec<Announce>> {
        Box::pin(async { Vec::new() })
    }
    fn refresh_catalog(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }
    fn db_disk_bytes(&self) -> u64 {
        self.0.db_bytes.load(Ordering::Acquire)
    }
    fn free_bytes(&self) -> Option<u64> {
        *lock(&self.0.free_bytes)
    }
    fn flush(&self) -> SendFuture<'_, ()> {
        let storage = lock(&self.0.storage).clone();
        let started = lock(&self.0.flush_started).take();
        Box::pin(async move {
            if let Some(started) = started {
                started.send(()).expect("flush observer");
                tokio::task::yield_now().await;
            }
            if let Some(store) = storage {
                tokio::task::spawn_blocking(move || store.store().flush())
                    .await
                    .unwrap()
                    .unwrap();
            }
        })
    }
    fn compact(&self, policy: Compact) -> SendFuture<'_, ()> {
        lock(&self.0.compactions).push(policy);
        let storage = lock(&self.0.storage).clone();
        Box::pin(async move {
            if let Some(store) = storage {
                tokio::task::spawn_blocking(move || store.store().compact(false))
                    .await
                    .unwrap()
                    .unwrap();
            }
        })
    }
}

/// A scripted view of the HTTP server's streams.
#[derive(Default)]
struct TestStreams {
    progress: Mutex<HashMap<[u8; 32], u64>>,
    streaming: Mutex<HashSet<[u8; 32]>>,
    aborted: Mutex<Vec<[u8; 32]>>,
}

impl BlobStreams for TestStreams {
    fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        lock(&self.streaming).clone()
    }
    fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        lock(&self.progress).clone()
    }
    fn abort_streams(&self, only: Option<[u8; 32]>, _except: Option<[u8; 32]>) {
        if let Some(key) = only {
            lock(&self.aborted).push(key);
        }
    }
    fn link(&self, key: &[u8; 32], blob: &hyperblobs::BlobId, mime: &str) -> String {
        format!(
            "http://127.0.0.1:0/?key={}&blob={}:{}:{}:{}&type={mime}",
            hex(key),
            blob.block_offset,
            blob.block_length,
            blob.byte_offset,
            blob.byte_length
        )
    }
}

/// A source that serves `data` from the requested offset.
struct BufferSource {
    data: Vec<u8>,
}

impl BufferSource {
    fn new(data: Vec<u8>) -> Self {
        Self { data }
    }
}

impl PutSource for BufferSource {
    type Error = std::io::Error;

    async fn open(
        &mut self,
        offset: u64,
        _meta: &mut PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        let rest = self.data[offset as usize..].to_vec();
        let (reader, mut writer) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let _ = writer.write_all(&rest).await;
            let _ = writer.shutdown().await;
        });
        Ok(Box::pin(reader))
    }

    fn on_data(&mut self, _bytes: u64) {}
    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {}
}

type TestBlobs = Blobs<TestChannel, TestSwarm, TestHost>;

struct Harness {
    _dir: tempfile::TempDir,
    store: Corestore,
    channel: TestChannel,
    swarm: TestSwarm,
    host: TestHost,
    blobs: TestBlobs,
}

async fn harness(primary: [u8; 32], writer: [u8; 32], clock: u64) -> Harness {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Corestore::open_with_primary_key(dir.path(), primary).expect("corestore");
    let channel = TestChannel::new(primary, writer);
    let swarm = TestSwarm::default();
    let host = TestHost::new(clock, true);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        channel.clone(),
        swarm.clone(),
        host.clone(),
        false,
    )
    .await
    .expect("blobs");
    Harness {
        _dir: dir,
        store,
        channel,
        swarm,
        host,
        blobs,
    }
}

fn primary_from(fixtures: &Value) -> [u8; 32] {
    unhex32(fixtures["primaryKey"].as_str().expect("primaryKey"))
}

fn put_meta(id: &str, title: &str, store: &str) -> PutMeta {
    PutMeta {
        id: id.into(),
        title: title.into(),
        private_entry: None,
        epoch: None,
        store: Some(store.into()),
        expected_size: None,
        extra: Map::new(),
    }
}

fn digest(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex(sha2::Sha256::digest(bytes).as_slice())
}

fn strings(values: &Value) -> Vec<String> {
    values
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().unwrap_or_default().to_owned())
        .collect()
}

async fn raw_blocks(store: &Corestore, key: &[u8; 32]) -> Vec<String> {
    let session = store
        .get(StoreGetOptions::key(*key))
        .await
        .expect("open core");
    let mut out = Vec::new();
    for index in 0..session.length() {
        let block = session
            .core()
            .get_raw_local(index)
            .expect("raw block")
            .expect("local block");
        out.push(digest(&block));
    }
    session.close();
    out
}

// ---------------------------------------------------------------------------------------------
// Ingest parity

#[tokio::test]
async fn fresh_ingest_matches_the_app() {
    let fixtures = fixtures();
    let primary = primary_from(&fixtures);
    let writer = unhex32(fixtures["localKey"].as_str().expect("localKey"));
    let fresh = &fixtures["fresh"];
    let size = fresh["size"].as_u64().expect("size") as usize;
    let expected = fresh["announce"].clone();

    let h = harness(primary, writer, 1_000_000).await;
    let address = h
        .blobs
        .start_server("127.0.0.1:0".parse().unwrap(), 96 * 1024 * 1024)
        .await
        .expect("server");
    let mut meta = put_meta(
        expected["id"].as_str().expect("id"),
        expected["title"].as_str().expect("title"),
        "video:fixture-fresh",
    );
    meta.expected_size = Some(Some(size as u64));
    let published = h
        .blobs
        .publish(meta, BufferSource::new(data(size)))
        .await
        .expect("publish");

    assert_eq!(
        serde_json::to_value(&published.announce).expect("announce json"),
        expected,
        "announce"
    );
    assert_eq!(published.key, fresh["key"].as_str().expect("key"));
    assert_eq!(
        published.channel,
        fresh["channel"].as_str().expect("channel")
    );
    assert_eq!(
        published.magnet_url,
        fresh["magnetUrl"].as_str().expect("magnetUrl")
    );
    assert!(
        published
            .stream_url
            .starts_with(&format!("http://{address}/")),
        "{}",
        published.stream_url
    );
    assert_eq!(
        published
            .stream_url
            .replacen(&format!("http://{address}/"), "", 1),
        fresh["streamUrl"].as_str().expect("streamUrl"),
        "range link"
    );

    let key = unhex32(&published.announce.blobs);
    assert_eq!(
        raw_blocks(&h.store, &key).await,
        strings(&fresh["core"]["blocks"]),
        "raw blocks"
    );
    let recorded: Vec<Value> = strings(&fresh["ops"])
        .iter()
        .map(|text| serde_json::from_str(text).expect("op"))
        .collect();
    let appended: Vec<Value> = h
        .channel
        .raw_ops()
        .iter()
        .map(|text| serde_json::from_str(text).expect("op"))
        .collect();
    assert_eq!(appended, recorded, "channel ops");
    assert!(h.blobs.is_owned_blob(&key));
    assert!(
        h.blobs.open_core(&key).is_none(),
        "the write session is closed at rest"
    );
    assert_eq!(h.swarm.joined().first(), Some(&key));
    h.blobs.stop_server().await;
}

#[tokio::test]
async fn encrypted_ingest_matches_the_app() {
    let fixtures = fixtures();
    let primary = primary_from(&fixtures);
    let writer = unhex32(fixtures["localKey"].as_str().expect("localKey"));
    let epoch_key = unhex32(fixtures["epochKey"].as_str().expect("epochKey"));
    let video_key = unhex32(fixtures["videoKey"].as_str().expect("videoKey"));
    let encrypted = &fixtures["encrypted"];
    let size = encrypted["size"].as_u64().expect("size") as usize;
    let expected = encrypted["announce"].clone();

    let h = harness(primary, writer, 1_000_000).await;
    h.host.set_epoch_key(epoch_key);
    let mut meta = put_meta(
        expected["id"].as_str().expect("id"),
        expected["title"].as_str().expect("title"),
        "video:fixture-encrypted",
    );
    meta.private_entry = Some(true);
    meta.epoch = Some(1);
    meta.extra.insert("storeKey".into(), json!(hex(&video_key)));
    h.blobs
        .start_server("127.0.0.1:0".parse().unwrap(), 96 * 1024 * 1024)
        .await
        .expect("server");
    let published = h
        .blobs
        .publish(meta, BufferSource::new(data(size)))
        .await
        .expect("publish");
    let announce = published.announce.clone();

    assert_eq!(announce.epoch, Some(1));
    let wrapped = announce.wrapped_key.clone().expect("wrapped key");
    assert_eq!(wrapped.len(), 144, "nonce || MAC || ciphertext, hex");
    assert_eq!(h.blobs.resolve_video_key(&announce), Some(video_key));
    assert_eq!(
        h.blobs
            .resolve_blob_encryption_key(&unhex32(&announce.blobs)),
        Some(video_key)
    );
    assert_eq!(
        encrypted["unwrapped"].as_str().expect("unwrapped"),
        hex(&video_key)
    );

    let mut got = serde_json::to_value(&announce).expect("json");
    let mut want = expected.clone();
    // The wrapped key carries a random nonce; everything else is byte-for-byte the app's output.
    got.as_object_mut().unwrap().remove("wrappedKey");
    want.as_object_mut().unwrap().remove("wrappedKey");
    assert_eq!(got, want, "announce");

    let key = unhex32(&announce.blobs);
    assert_eq!(
        raw_blocks(&h.store, &key).await,
        strings(&encrypted["core"]["blocks"]),
        "encrypted raw blocks"
    );
    let decrypted: Vec<String> = {
        let mut opts = StoreGetOptions::key(key);
        opts.encryption_key = Some(video_key);
        let session = h.store.get(opts).await.expect("open with key");
        let mut out = Vec::new();
        for index in 0..session.length() {
            let block = session
                .get(index, GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            out.push(digest(&block));
        }
        session.close();
        out
    };
    assert_eq!(
        decrypted,
        strings(&encrypted["core"]["plain"]),
        "decrypted blocks"
    );
    h.blobs.stop_server().await;
}

/// `put` writes a track's own name and artist into its announce as the app does: clamped, with
/// nothing else kept, `null` when what the caller gave says nothing, and absent when it gave nothing.
#[tokio::test]
async fn music_in_an_announce_matches_the_app() {
    let fixtures = fixtures();
    let primary = primary_from(&fixtures);
    let writer = unhex32(fixtures["localKey"].as_str().expect("localKey"));
    let given = fixtures["music"]["given"].as_array().expect("given");
    let expected = strings(&fixtures["music"]["announces"]);
    assert_eq!(given.len(), expected.len());

    let h = harness(primary, writer, 1_000_000).await;
    for (n, (music, expected)) in given.iter().zip(&expected).enumerate() {
        let mut meta = put_meta(
            &format!("clip:music{n}"),
            &format!("Music {n}"),
            &format!("video:fixture-music-{n}"),
        );
        meta.extra.insert("music".into(), music.clone());
        let announce = h
            .blobs
            .put(meta, BufferSource::new(data(1000 + n)))
            .await
            .expect("put");
        let announce = serde_json::to_value(&announce).expect("announce json");
        let expected: Value = serde_json::from_str(expected).expect("recorded announce");
        assert_eq!(announce, expected, "music given as {music}");
        // `music` sits where the app writes it: after the blob.
        let fields = |op: &Value| {
            op.as_object()
                .expect("op")
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(
            fields(&announce),
            fields(&expected),
            "music given as {music}"
        );
    }
}

#[tokio::test]
async fn resumed_ingest_finishes_the_core() {
    let fixtures = fixtures();
    let primary = primary_from(&fixtures);
    let writer = unhex32(fixtures["localKey"].as_str().expect("localKey"));
    let size = 3 * BLOCK + 1000;
    let payload = data(size);

    let h = harness(primary, writer, 1_000_000).await;
    let mut meta = put_meta("youtube:resumed", "Resumed", "video:fixture-resumed");
    meta.expected_size = Some(Some(size as u64));

    // A restart leaves the first block on disk and the job's expected size unchanged.
    let core = h
        .store
        .get(StoreGetOptions::name("video:fixture-resumed"))
        .await
        .expect("core");
    core.append(&[&payload[..BLOCK]]).await.expect("prefix");
    core.close();

    let announce = h
        .blobs
        .put(meta.clone(), BufferSource::new(payload.clone()))
        .await
        .expect("resumed put");
    assert_eq!(announce.size, size as u64);
    assert_eq!(announce.blob.block_offset, 0);
    assert_eq!(announce.blob.block_length, 4);
    assert_eq!(announce.blob.byte_length, size as u64);
    let key = unhex32(&announce.blobs);
    let session = h.store.get(StoreGetOptions::key(key)).await.expect("open");
    let mut joined = Vec::new();
    for index in 0..session.length() {
        let block = session
            .get(index, GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        joined.extend_from_slice(&block);
    }
    assert_eq!(joined, payload);
    session.close();

    // Nothing left to fetch: the core is already complete.
    let again = h
        .blobs
        .put(meta, BufferSource::new(Vec::new()))
        .await
        .expect("complete");
    assert_eq!(again.sha256, announce.sha256);
    assert_eq!(again.size, announce.size);
}

#[tokio::test]
async fn truncated_transfer_is_rejected() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let mut meta = put_meta("youtube:short", "Short", "video:short");
    meta.expected_size = Some(Some(5000));
    let err = h
        .blobs
        .put(meta, BufferSource::new(vec![1u8; 4000]))
        .await
        .expect_err("truncated");
    assert!(
        matches!(
            err,
            BlobsError::Truncated {
                expected: 5000,
                got: 4000,
                ..
            }
        ),
        "{err}"
    );
    // An unnamed core is purged so a half file never lies on disk.
    assert!(
        h.blobs
            .open_core_keys()
            .iter()
            .all(|k| h.blobs.slot_keys().contains(k))
    );
}

// ---------------------------------------------------------------------------------------------
// Checkpointed hashing

/// Streams a payload in chunks that straddle block boundaries, and keeps a session on the named core the ingest
/// writes so every checkpoint it reports can be compared with what the core had really committed at that moment.
/// Every checkpoint handed over: `(reported bytes, committed bytes at that moment)`.
type Checkpoints = Arc<Mutex<Vec<(u64, u64)>>>;
/// Every state handed over with the prefix it covers.
type CheckpointStates = Arc<Mutex<Vec<(Vec<u8>, u64)>>>;

struct CheckpointSource {
    data: Vec<u8>,
    store: Corestore,
    name: String,
    session: Option<hypercore::Session>,
    checks: Checkpoints,
    states: CheckpointStates,
}

impl CheckpointSource {
    fn new(data: Vec<u8>, store: Corestore, name: &str) -> Self {
        Self {
            data,
            store,
            name: name.to_owned(),
            session: None,
            checks: Arc::new(Mutex::new(Vec::new())),
            states: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

/// Hands out at most 100 000 bytes per read, so the 64 MiB checkpoint falls inside a block the writer has not
/// flushed yet (a 256 KiB read would land on a 512 KiB block boundary, where the core is always caught up).
struct ShortReader {
    data: Vec<u8>,
    at: usize,
}

impl AsyncRead for ShortReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let take = (self.data.len() - self.at)
            .min(buf.remaining())
            .min(100_000);
        buf.put_slice(&self.data[self.at..self.at + take]);
        self.at += take;
        std::task::Poll::Ready(Ok(()))
    }
}

impl PutSource for CheckpointSource {
    type Error = std::io::Error;

    async fn open(
        &mut self,
        offset: u64,
        _meta: &mut PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        self.session = Some(
            self.store
                .get(StoreGetOptions::name(self.name.as_str()))
                .await
                .expect("the ingest's core"),
        );
        Ok(Box::pin(ShortReader {
            data: self.data[offset as usize..].to_vec(),
            at: 0,
        }))
    }

    fn on_data(&mut self, _bytes: u64) {}

    fn on_hash_state(&mut self, state: &[u8], bytes: u64) {
        let committed = self.session.as_ref().map_or(0, |s| s.byte_length());
        lock(&self.checks).push((bytes, committed));
        lock(&self.states).push((state.to_vec(), bytes));
    }
}

/// A checkpoint is only handed to the job once the core has committed past it: a resume imports a state with
/// `hashBytes <= core byteLength`, so one taken ahead of the core would be discarded and re-read.
#[tokio::test]
async fn a_hash_checkpoint_never_runs_ahead_of_the_core() {
    let primary = [0x31; 32];
    let h = harness(primary, [0x32; 32], 1_000_000).await;
    let size = 80 * 1024 * 1024 + 7;
    let payload = data(size);
    let mut meta = put_meta(
        "youtube:checkpoint",
        "Checkpoint",
        "video:fixture-checkpoint",
    );
    meta.expected_size = Some(Some(size as u64));
    let source =
        CheckpointSource::new(payload.clone(), h.store.clone(), "video:fixture-checkpoint");
    let checks = source.checks.clone();
    let states = source.states.clone();
    let announce = h.blobs.put(meta, source).await.expect("put");
    assert_eq!(announce.sha256, digest(&payload));
    assert_eq!(announce.size, size as u64);

    let checks = lock(&checks).clone();
    assert!(!checks.is_empty(), "the 64 MiB checkpoint was offered");
    for (reported, committed) in &checks {
        assert!(
            reported <= committed,
            "checkpoint at {reported} bytes was handed over with only {committed} committed"
        );
    }
    // Each state covers exactly `bytes` and resumes to the film's digest over the rest.
    for (state, bytes) in lock(&states).clone() {
        let mut resumed = Sha256State::from_bytes(&state).expect("a libsodium state");
        assert_eq!(resumed.bytes(), bytes);
        resumed.update(&payload[bytes as usize..]);
        let digest: String = resumed
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(digest, announce.sha256, "state at {bytes} resumes");
    }
}

/// The checkpoint of a stream's tail crosses the threshold inside the writer's last batch, so it is released once
/// the pipeline finishes (`emitCheckpoint()` after `pipelinePromise`): a restart resumes from the whole film
/// instead of folding its tail in again.
#[tokio::test]
async fn the_final_hash_checkpoint_is_released_after_the_pipeline() {
    let h = harness([0x61; 32], [0x62; 32], 1_000_000).await;
    let size = 64 * 1024 * 1024 + 7;
    let payload = data(size);
    let mut meta = put_meta(
        "clip:finalcheckpoint",
        "Final checkpoint",
        "video:fixture-final-checkpoint",
    );
    meta.expected_size = Some(Some(size as u64));
    let source = CheckpointSource::new(
        payload.clone(),
        h.store.clone(),
        "video:fixture-final-checkpoint",
    );
    let states = source.states.clone();
    let announce = h.blobs.put(meta, source).await.expect("put");
    assert_eq!(announce.sha256, digest(&payload));
    assert_eq!(announce.size, size as u64);

    let states = lock(&states).clone();
    let (state, bytes) = states
        .last()
        .expect("the tail checkpoint is offered once the writer committed it")
        .clone();
    assert_eq!(bytes, size as u64, "it covers the whole film");
    let resumed = Sha256State::from_bytes(&state).expect("a libsodium state");
    assert_eq!(resumed.bytes(), bytes);
    let digest: String = resumed
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(digest, announce.sha256, "the whole film resumes from it");
}

/// A job whose saved state covers the committed prefix resumes from that state: the head block is gone from disk
/// (as a purge of the write-ahead cache leaves it) and only the gap between the state and the core is read.
#[tokio::test]
async fn a_saved_state_resumes_an_ingest_without_reading_its_prefix() {
    let h = harness([0x41; 32], [0x42; 32], 1_000_000).await;
    let payload = data(3 * BLOCK + 7);
    let name = "video:fixture-resumed-state";
    let core = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("core");
    core.append(&[&payload[..BLOCK], &payload[BLOCK..2 * BLOCK]])
        .await
        .expect("prefix");
    // The two committed blocks are known by length only; the first is not on this disk any more.
    core.clear(0, 1).await.expect("clear the head block");
    core.close();

    let mut state = Sha256State::new();
    state.update(&payload[..BLOCK]);
    let mut meta = put_meta("clip:resumedstate", "Resumed", name);
    meta.expected_size = Some(Some(payload.len() as u64));
    meta.extra
        .insert("hashState".into(), json!(base64_encode(&state.to_bytes())));
    meta.extra.insert("hashBytes".into(), json!(BLOCK as u64));
    let announce = h
        .blobs
        .put(meta, BufferSource::new(payload.clone()))
        .await
        .expect("resumed put");
    assert_eq!(announce.size, payload.len() as u64);
    assert_eq!(announce.sha256, digest(&payload));
}

/// A state ahead of the committed core is discarded, not trusted: the ingest folds the core's own bytes instead.
#[tokio::test]
async fn a_state_ahead_of_the_core_is_discarded() {
    let h = harness([0x51; 32], [0x52; 32], 1_000_000).await;
    let payload = data(3 * BLOCK + 7);
    let name = "video:fixture-ahead-state";
    let core = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("core");
    core.append(&[&payload[..BLOCK]]).await.expect("prefix");
    core.close();

    // The checkpoint claims two blocks; the core holds one.
    let mut state = Sha256State::new();
    state.update(&payload[..2 * BLOCK]);
    let mut meta = put_meta("clip:aheadstate", "Ahead", name);
    meta.expected_size = Some(Some(payload.len() as u64));
    meta.extra
        .insert("hashState".into(), json!(base64_encode(&state.to_bytes())));
    meta.extra
        .insert("hashBytes".into(), json!((2 * BLOCK) as u64));
    let announce = h
        .blobs
        .put(meta, BufferSource::new(payload.clone()))
        .await
        .expect("put");
    assert_eq!(announce.size, payload.len() as u64);
    assert_eq!(
        announce.sha256,
        digest(&payload),
        "the core's block was folded, not the state's extra block"
    );
}

fn app_dir() -> Option<std::path::PathBuf> {
    let app = std::env::var_os("PEARTUBE_APP").map(std::path::PathBuf::from)?;
    app.join("node_modules/sodium-native")
        .is_dir()
        .then_some(app)
}

fn run_node_script(script: &str, args: &[&str], app: &std::path::Path) -> Value {
    let output = std::process::Command::new("node")
        .arg(script)
        .args(args)
        .env("PEARTUBE_APP", app)
        .output()
        .expect("node");
    assert!(
        output.status.success(),
        "{script} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("JSON from the script")
}

/// Dropping a job's half-written core purges it (`dropStore` -> `core.purge()`), which also frees its
/// name: the next attempt at that name opens an empty core instead of failing `NotFound`.
#[tokio::test]
async fn a_dropped_named_core_can_be_ingested_again() {
    let h = harness([0x71; 32], [0x72; 32], 1_000_000).await;
    let name = "video:fixture-dropped";
    let payload = data(BLOCK + 33);
    let core = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("core");
    core.append(&[&payload[..BLOCK]]).await.expect("half");
    core.close();
    h.blobs.drop_store(name).await.expect("drop");
    let reopened = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("the name opens again");
    assert_eq!(reopened.length(), 0, "the purged blocks are gone");
    reopened.close();

    let mut meta = put_meta("clip:dropped", "Dropped", name);
    meta.expected_size = Some(Some(payload.len() as u64));
    let announce = h
        .blobs
        .put(meta, BufferSource::new(payload.clone()))
        .await
        .expect("the retry opens the same name");
    assert_eq!(announce.size, payload.len() as u64);
    assert_eq!(announce.sha256, digest(&payload));
    assert_eq!(
        announce.blob.block_length, 2,
        "both blocks came from the retry"
    );
}

/// A private core on disk whose per-job key is missing cannot be read or stitched: `put` purges it and
/// refuses, so the next attempt starts from zero under a key the job carries.
#[tokio::test]
async fn a_private_core_without_its_key_is_purged_not_resumed() {
    let h = harness([0x61; 32], [0x62; 32], 1_000_000).await;
    h.host.set_epoch_key([0x63; 32]);
    let name = "video:fixture-private-resume";
    let payload = data(BLOCK + 40);
    let core = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("core");
    core.append(&[&payload[..BLOCK]]).await.expect("half");
    core.close();

    let mut meta = put_meta("clip:privatekey", "Private", name);
    meta.private_entry = Some(true);
    meta.epoch = Some(1);
    meta.expected_size = Some(Some(payload.len() as u64));
    let err = h
        .blobs
        .put(meta.clone(), BufferSource::new(payload.clone()))
        .await
        .expect_err("a private core without its key");
    assert!(matches!(err, BlobsError::PrivateKeyMissing { .. }), "{err}");
    let purged = h
        .store
        .get(StoreGetOptions::name(name))
        .await
        .expect("the name opens again");
    assert_eq!(purged.length(), 0, "the unreadable half is gone");
    purged.close();

    meta.extra
        .insert("storeKey".into(), json!(hex(&[0x64; 32])));
    let announce = h
        .blobs
        .put(meta, BufferSource::new(payload.clone()))
        .await
        .expect("keyed put");
    assert_eq!(announce.size, payload.len() as u64);
    assert_eq!(announce.sha256, digest(&payload));
    // The whole film is under the job's key: the previous key's bytes never stitched onto them.
    let mut opts = StoreGetOptions::key(unhex32(&announce.blobs));
    opts.encryption_key = Some([0x64; 32]);
    let session = h.store.get(opts).await.expect("open with the job's key");
    let mut joined = Vec::new();
    for index in 0..session.length() {
        let block = session
            .get(index, GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        joined.extend_from_slice(&block);
    }
    session.close();
    assert_eq!(joined, payload);
}

/// The app's `sodium-native` state is the format this crate writes: a state it exports resumes here to the
/// film's digest, and a state exported here finalises there to the same digest.
#[tokio::test]
async fn a_js_sha256_state_resumes_here() {
    let Some(app) = app_dir() else {
        eprintln!("skipped: set PEARTUBE_APP to the app checkout with node_modules installed");
        return;
    };
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/js/sha256-state.mjs");
    let fixture = run_node_script(script, &[], &app);
    let size = fixture["size"].as_u64().expect("size") as usize;
    assert_eq!(size, 2 * 1024 * 1024 + 12345);
    let payload = data(size);
    let whole = digest(&payload);

    let mut rust_states = Vec::new();
    for point in fixture["points"].as_array().expect("points") {
        let bytes = point["bytes"].as_u64().expect("bytes") as usize;
        assert_eq!(point["digest"].as_str(), Some(whole.as_str()));
        let state = base64_decode(point["state"].as_str().expect("state")).expect("base64");
        let mut resumed = Sha256State::from_bytes(&state).expect("a libsodium state");
        assert_eq!(resumed.bytes(), bytes as u64);
        resumed.update(&payload[bytes..]);
        let digest: String = resumed
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(digest, whole, "the app's state at {bytes} resumes here");

        // The same prefix folded here is the same state the app exported (its `buf` tail is never read).
        let mut own = Sha256State::new();
        own.update(&payload[..bytes]);
        let own_bytes = own.to_bytes();
        assert_eq!(&own_bytes[..40], &state[..40], "words and count at {bytes}");
        assert_eq!(
            &own_bytes[40..40 + bytes % 64],
            &state[40..40 + bytes % 64],
            "partial block at {bytes}"
        );
        rust_states.push(json!({"bytes": bytes, "state": base64_encode(&own_bytes)}));
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let input = dir.path().join("rust-states.json");
    std::fs::write(
        &input,
        json!({"size": size, "states": rust_states}).to_string(),
    )
    .expect("write states");
    let digests = run_node_script(script, &[input.to_str().expect("path")], &app);
    let digests = digests.as_array().expect("digests");
    assert_eq!(
        digests.len(),
        fixture["points"].as_array().expect("points").len()
    );
    for (digest, point) in digests
        .iter()
        .zip(fixture["points"].as_array().expect("points"))
    {
        assert_eq!(digest["bytes"], point["bytes"]);
        assert_eq!(
            digest["digest"].as_str(),
            Some(whole.as_str()),
            "the state Rust exported at {} finalises there",
            point["bytes"]
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Cache ceiling

/// Copies one core into a viewer store over an in-memory replication link, so the viewer's core
/// has blocks but no secret key — the state a downloaded film is in.
async fn replicate_core(
    writer_store: &Corestore,
    viewer_store: &Corestore,
    name: &str,
    blocks: &[Vec<u8>],
) -> [u8; 32] {
    let writer = writer_store
        .get(StoreGetOptions::name(name))
        .await
        .expect("writer core");
    writer.append(blocks).await.expect("append");
    let viewer = viewer_store
        .get(StoreGetOptions::key(*writer.key()))
        .await
        .expect("viewer core");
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
    writer.core().replicate(&ma);
    viewer.core().replicate(&mb);
    tokio::time::timeout(Duration::from_secs(10), viewer.update(None))
        .await
        .expect("update")
        .expect("update ok");
    for index in 0..blocks.len() as u64 {
        tokio::time::timeout(
            Duration::from_secs(10),
            viewer.get(index, GetOptions::default()),
        )
        .await
        .expect("download")
        .expect("download ok")
        .expect("block");
    }
    assert!(!viewer.writable(), "a downloaded core stays read-only");
    let key = *viewer.key();
    viewer.close();
    writer.close();
    key
}

#[tokio::test]
async fn receiver_evicts_behind_and_drops_future_data_on_a_backward_seek() {
    for block_size in [BLOCK, 16 * 1024] {
        let blocks = (64 * BLOCK / block_size) as u64;
        let dir = tempfile::tempdir().unwrap();
        // The receiver's store: on disk, without a write-ahead log.
        let store = Corestore::open_with_options(
            dir.path(),
            hypercore::storage::StoreOptions {
                wal: false,
                ..Default::default()
            },
        )
        .unwrap();
        let writer_dir = tempfile::tempdir().unwrap();
        let writer = Corestore::open(writer_dir.path()).unwrap();
        let key = replicate_core(
            &writer,
            &store,
            "video",
            &vec![data(block_size); blocks as usize],
        )
        .await;
        let host = TestHost::new(0, true);
        *lock(&host.0.storage) = Some(store.clone());
        let blobs = Blobs::open(
            dir.path().to_owned(),
            store.clone(),
            TestChannel::new([9; 32], [8; 32]),
            TestSwarm::default(),
            host,
            false,
        )
        .await
        .unwrap();
        let session = blobs.blob_core(&key).await.unwrap();
        blobs
            .evict_behind(
                &key,
                hyperblobs::BlobId {
                    block_offset: 0,
                    block_length: blocks,
                    byte_offset: 0,
                    byte_length: 64 * BLOCK as u64,
                },
                peartube_native::node::blobs::EvictOptions {
                    playhead_byte: 48 * BLOCK as u64,
                    keep_behind_bytes: 2 * BLOCK as u64,
                    max_bytes: None,
                    keep_ahead_bytes: None,
                },
            )
            .await;
        assert!(!session.has((16 * BLOCK / block_size) as u64));
        assert!(session.has((47 * BLOCK / block_size) as u64));
        blobs
            .evict_behind(
                &key,
                hyperblobs::BlobId {
                    block_offset: 0,
                    block_length: blocks,
                    byte_offset: 0,
                    byte_length: 64 * BLOCK as u64,
                },
                peartube_native::node::blobs::EvictOptions {
                    playhead_byte: 0,
                    keep_behind_bytes: 2 * BLOCK as u64,
                    keep_ahead_bytes: Some(8 * BLOCK as u64),
                    max_bytes: None,
                },
            )
            .await;
        assert!(
            !session.has((47 * BLOCK / block_size) as u64),
            "backwards seek must discard stale future data"
        );
        assert!(session.has(blocks - 1), "retain the tail metadata guard");
        writer.close().await;
        store.close().await;
    }
}

#[tokio::test]
async fn cache_ceiling_matches_the_app() {
    let fixtures = fixtures();
    let primary = primary_from(&fixtures);
    let writer = unhex32(fixtures["localKey"].as_str().expect("localKey"));
    let trim = &fixtures["cacheTrim"];
    let budget = trim["budget"].as_u64().expect("budget");
    let names: Vec<String> = trim["cores"]
        .as_array()
        .expect("cores")
        .iter()
        .map(|c| c["name"].as_str().expect("name").to_owned())
        .collect();
    let expected_keys: Vec<[u8; 32]> = trim["cores"]
        .as_array()
        .expect("cores")
        .iter()
        .map(|c| unhex32(c["key"].as_str().expect("key")))
        .collect();

    let h = harness(primary, writer, 1_000_000).await;
    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store =
        Corestore::open_with_primary_key(writer_dir.path(), primary).expect("writer store");
    let blocks = vec![data(600 * 1024), data(600 * 1024)];
    let mut keys = Vec::new();
    for name in &names {
        keys.push(replicate_core(&writer_store, &h.store, name, &blocks).await);
    }
    writer_store.close().await;
    assert_eq!(keys, expected_keys, "core keys derive like the app's");

    for key in &keys {
        h.host.tick(1000);
        h.blobs.blob_core(key).await.expect("blob core");
        // The scripted clock decides recency, exactly as the fixture's patched Date.now does.
    }

    let streams = Arc::new(TestStreams::default());
    for pair in trim["progress"].as_array().expect("progress") {
        lock(&streams.progress).insert(
            unhex32(pair[0].as_str().unwrap()),
            pair[1].as_u64().unwrap(),
        );
    }
    for key in trim["streaming"].as_array().expect("streaming") {
        lock(&streams.streaming).insert(unhex32(key.as_str().unwrap()));
    }
    let keep = trim["keep"].as_str().map(unhex32);
    let installed: Arc<dyn BlobStreams> = streams.clone();
    h.blobs.install_streams(installed);
    h.blobs.set_cache_max_bytes(budget as f64);
    let ceiling = h.blobs.enforce_cache_ceiling(keep).await;
    assert!(ceiling.evicted > 0, "the fixture must reclaim idle media");

    assert_eq!(
        ceiling.evicted,
        trim["result"]["evicted"].as_u64().expect("evicted")
    );
    assert_eq!(
        ceiling.cached_bytes,
        trim["result"]["cachedBytes"].as_u64().expect("cachedBytes")
    );
    for (key, blocks) in trim["remaining"].as_object().expect("remaining") {
        let key32 = unhex32(key);
        let session = h
            .store
            .get(StoreGetOptions::key(key32))
            .await
            .expect("core");
        let left = if session.length() > 0 {
            (0..session.length()).filter(|i| session.has(*i)).count()
        } else {
            0
        };
        session.close();
        assert_eq!(
            left as u64,
            blocks.as_u64().expect("blocks"),
            "remaining blocks for {key}"
        );
    }
    // An evicted core leaves the swarm; the one being served stays.
    let mut left = h.swarm.left();
    left.sort();
    let mut expected_left: Vec<[u8; 32]> = trim["remaining"]
        .as_object()
        .expect("remaining")
        .iter()
        .filter(|(_, blocks)| blocks.as_u64() == Some(0))
        .map(|(key, _)| unhex32(key))
        .collect();
    expected_left.sort();
    assert_eq!(left, expected_left, "every evicted core leaves the swarm");

    // The film being served is never touched.
    let streaming = unhex32(
        trim["streaming"].as_array().expect("streaming")[0]
            .as_str()
            .expect("streaming key"),
    );
    assert!(h.blobs.open_core(&streaming).is_some());
}

// Two workers, the engine's minimum (`backend::runtime`). On one thread a debug build decrypts and
// hashes a whole request window before the runtime serves this test's socket and timers again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the JS app's installed modules; CACHE_FREEZE_BUDGET scales the 64 MiB budget"]
async fn http_stream_survives_cache_ceiling() {
    use hyperblobs::BlobId;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::process::Command;
    use tokio::time::{Instant, timeout};

    let budget = std::env::var("CACHE_FREEZE_BUDGET")
        .ok()
        .map(|n| n.parse::<u64>().expect("byte budget"))
        .unwrap_or(64 * 1024 * 1024);
    let block_size = std::env::var("CACHE_FREEZE_BLOCK_BYTES")
        .ok()
        .map(|n| n.parse::<usize>().expect("block size"))
        .unwrap_or(BLOCK);
    let h = harness([0x71; 32], [0x72; 32], 1_000_000).await;
    *lock(&h.host.0.storage) = Some(h.store.clone());
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new("node")
        .arg("tests/js/cache-ceiling.mjs")
        .arg(dir.path())
        .arg(budget.to_string())
        .arg(block_size.to_string())
        .env(
            "PEARTUBE_APP",
            std::env::var("PEARTUBE_APP").unwrap_or_else(|_| {
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../peartube")
                    .to_string_lossy()
                    .into_owned()
            }),
        )
        .env("HOME", dir.path())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let info: Value = serde_json::from_str(
        &timeout(Duration::from_secs(120), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let key = unhex32(info["cores"][1]["key"].as_str().unwrap());
    let old_key = unhex32(info["cores"][0]["key"].as_str().unwrap());
    let viewer = h.blobs.blob_core(&key).await.unwrap();
    let old = h.blobs.blob_core(&old_key).await.unwrap();
    let socket = TcpStream::connect(("127.0.0.1", info["port"].as_u64().unwrap() as u16))
        .await
        .unwrap();
    let stream = peeroxide_dht::secret_stream::SecretStream::new(
        true,
        socket,
        peeroxide_dht::noise::generate_keypair(),
    )
    .await
    .unwrap();
    let mux = protomux::Mux::from_secret_stream(stream);
    h.store.replicate(&mux);
    mux.ready();
    timeout(Duration::from_secs(10), viewer.update(None))
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(10), old.update(None))
        .await
        .unwrap()
        .unwrap();
    timeout(
        Duration::from_secs(120),
        old.download(0, Some(old.length()), true),
    )
    .await
    .expect("old cache download")
    .unwrap();
    h.blobs.sync_block_counter(&old).await;
    let length = viewer.length();
    let addr = h
        .blobs
        .start_server("127.0.0.1:0".parse().unwrap(), 96 * 1024 * 1024)
        .await
        .unwrap();
    let blob = BlobId {
        block_offset: 0,
        block_length: length,
        byte_offset: 0,
        byte_length: length * block_size as u64,
    };
    let entry: Announce = serde_json::from_value(json!({
        "type": "announce", "id": "clip:cache-freeze", "title": "Cache freeze",
        "size": blob.byte_length, "sha256": hex(&[0; 32]), "blobs": hex(&key),
        "blob": { "blockOffset": 0, "blockLength": length, "byteOffset": 0,
            "byteLength": blob.byte_length }
    }))
    .unwrap();
    let url = h.blobs.stream_url(&entry);
    let path = format!("/?{}", url.split_once("/?").unwrap().1);
    h.blobs.set_cache_max_bytes(budget as f64);
    let started = Instant::now();
    let mut socket = TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: x\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut reader = BufReader::new(socket);
    let mut head = String::new();
    timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                reader.read_line(&mut head).await.unwrap() > 0,
                "HTTP headers"
            );
            if head.ends_with("\r\n\r\n") {
                break;
            }
        }
    })
    .await
    .expect("HTTP headers stalled");
    assert!(head.starts_with("HTTP/1.1 206"), "{head}");
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let blobs = h.blobs.clone();
    let ceiler = tokio::spawn(async move {
        let mut trimmed = 0;
        loop {
            tokio::select! {
                _ = stopped.changed() => return trimmed,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
            let before = blobs.cached_total_bytes().await;
            let started = Instant::now();
            let ceiling = blobs.enforce_cache_ceiling(Some(key)).await;
            trimmed += ceiling.evicted;
            eprintln!(
                "cache-freeze: before={before} cached={} evicted={} pass_ms={}",
                ceiling.cached_bytes,
                ceiling.evicted,
                started.elapsed().as_millis()
            );
        }
    });
    let mut last_chunk = Instant::now();
    let mut max_gap = Duration::ZERO;
    let mut max_read = Duration::ZERO;
    let mut block = vec![0; block_size];
    for index in 0..length {
        let read_started = Instant::now();
        timeout(Duration::from_secs(10), reader.read_exact(&mut block))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "HTTP freeze at block {index}: cached={}, has={}, peers={}",
                    h.blobs.local_blocks(&key) * block_size as u64,
                    viewer.has(index),
                    viewer.core().peer_count()
                )
            })
            .unwrap();
        max_read = max_read.max(read_started.elapsed());
        max_gap = max_gap.max(last_chunk.elapsed());
        last_chunk = Instant::now();
        let mut x = index as u32 + 1;
        for word in block.as_chunks::<4>().0 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            assert_eq!(u32::from_le_bytes(*word), x, "wrong block {index}");
        }
        // Keep the headless consumer below 8 MiB/s so the test doesn't saturate the host.
        tokio::time::sleep(Duration::from_secs_f64(
            block_size as f64 / (8.0 * 1024.0 * 1024.0),
        ))
        .await;
    }
    stop.send(true).unwrap();
    let trimmed = timeout(Duration::from_secs(60), ceiler)
        .await
        .unwrap()
        .unwrap();
    assert!(trimmed > 0, "the run must cross the ceiling");
    let cleared = h.store.get(StoreGetOptions::key(old_key)).await.unwrap();
    assert!(
        !cleared.has(0),
        "the ceiling must evict the older cached film"
    );
    cleared.close();
    assert!(
        !viewer.has(length / 4),
        "the ceiling must also trim spent playing blocks"
    );
    eprintln!(
        "cache-freeze: exact={} trimmed={trimmed} elapsed={:?} max_gap_ms={} max_read_ms={}",
        blob.byte_length,
        started.elapsed(),
        max_gap.as_millis(),
        max_read.as_millis()
    );
    h.blobs.stop_server().await;
    viewer.close();
    old.close();
    h.store.close().await;
    drop(child.stdin.take());
    timeout(Duration::from_secs(10), child.wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn store_wakeup_does_not_pin_an_owned_blob_session() {
    let h = harness([0x31; 32], [0x32; 32], 1_000_000).await;
    let owned = h
        .blobs
        .put(
            put_meta("clip:wakeup", "Wakeup", "video:wakeup"),
            BufferSource::new(data(BLOCK)),
        )
        .await
        .expect("put");
    let session = h
        .store
        .get(StoreGetOptions::key(unhex32(&owned.blobs)))
        .await
        .expect("open owned core");
    let core = session.core().clone();
    h.blobs.on_core_wake(&core);
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    session.close();
    assert_eq!(
        core.session_count(),
        0,
        "the wake observer must not prevent core GC"
    );
}

// ---------------------------------------------------------------------------------------------
// Clearing

#[tokio::test]
async fn guarded_eviction_serializes_with_a_save_and_respects_a_saved_tail() {
    let h = harness([0x91; 32], [0x92; 32], 0).await;
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let key = replicate_core(&writer, &h.store, "shared", &vec![data(4096); 6]).await;
    writer.close().await;
    let session = h.blobs.blob_core(&key).await.unwrap();
    let name = hex(&key);
    h.blobs.hold_copy(&name).await.unwrap();
    let release = h.blobs.release_copy(&name);
    let (_, held) = tokio::join!(release, h.blobs.hold_copy(&name));
    held.unwrap();
    assert_eq!(h.blobs.clear_blob_hex(&key).await, 0);
    assert_eq!(session.count_local(3, 6), 3);
    h.blobs.release_copy(&name).await;
    assert_eq!(h.blobs.clear_blob_hex(&key).await, 6 * 4096);
    h.store.close().await;
}

#[tokio::test]
async fn exhausted_room_allows_cached_playback_but_not_an_uncached_open() {
    let h = harness([0x91; 32], [0x92; 32], 0).await;
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let key = replicate_core(&writer, &h.store, "film", &[data(4096)]).await;
    writer.close().await;
    h.blobs.hold_copy(&hex(&key)).await.unwrap();
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    assert_eq!(h.blobs.cache_room_bytes().await, 0);
    assert!(h.blobs.resolve_media([0x31; 32]).await.is_none());
    let session = h.blobs.resolve_media(key).await.unwrap();
    assert_eq!(session.count_local(0, 1), 1);
    session.close();
    h.store.close().await;
}

/// Asks the Range server for `first..=last` of a film of 4096-byte blocks: the headers and the body.
async fn http_range(
    h: &Harness,
    key: &[u8; 32],
    blocks: u64,
    first: u64,
    last: u64,
) -> (String, Vec<u8>) {
    use tokio::io::AsyncReadExt;
    let addr = h
        .blobs
        .start_server("127.0.0.1:0".parse().expect("address"), 96 * 1024 * 1024)
        .await
        .expect("server");
    let entry: Announce = serde_json::from_value(json!({
        "type": "announce", "id": "clip:full-disk", "title": "Full disk",
        "size": blocks * 4096, "sha256": hex(&[0; 32]), "blobs": hex(key),
        "blob": { "blockOffset": 0, "blockLength": blocks, "byteOffset": 0,
            "byteLength": blocks * 4096 }
    }))
    .expect("announce");
    let url = h.blobs.stream_url(&entry);
    let query = url.split_once("/?").expect("stream url").1;
    let request = format!(
        "GET /?{query} HTTP/1.1\r\nHost: x\r\nRange: bytes={first}-{last}\r\nConnection: close\r\n\r\n"
    );
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut socket = tokio::net::TcpStream::connect(addr).await.expect("connect");
        socket.write_all(request.as_bytes()).await.expect("request");
        socket.read_to_end(&mut raw).await.expect("response");
    })
    .await
    .expect("the response ends");
    h.blobs.stop_server().await;
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("headers")
        + 4;
    let body = raw.split_off(end);
    (String::from_utf8(raw).expect("header text"), body)
}

#[tokio::test]
async fn full_disk_plays_the_cached_range_of_a_partly_cached_film() {
    let h = harness([0xa1; 32], [0xa2; 32], 1).await;
    let (_dir, _store, writer) = film_writer(4).await;
    let key = *writer.key();
    let viewer = h.blobs.blob_core(&key).await.expect("viewer core");
    fetch(&writer, &viewer, &[1, 2]).await;
    counted(&h, &key, 2).await;
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    assert_eq!(h.blobs.cache_room_bytes().await, 0);

    let (head, body) = http_range(&h, &key, 4, 4096, 3 * 4096 - 1).await;
    assert!(head.starts_with("HTTP/1.1 206"), "{head}");
    assert!(body == [data(4096), data(4096)].concat(), "the right bytes");
    assert_eq!(viewer.count_local(0, 4), 2);
    h.store.close().await;
}

#[tokio::test]
async fn full_disk_refuses_a_film_with_no_local_block() {
    let h = harness([0xa3; 32], [0xa4; 32], 1).await;
    let (_dir, _store, writer) = film_writer(4).await;
    let key = *writer.key();
    let viewer = h.blobs.blob_core(&key).await.expect("viewer core");
    // The peer stays connected: only the full disk stops the download.
    let link = connect(&writer, &viewer);
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    let (head, _) = http_range(&h, &key, 4, 0, 4095).await;
    assert!(head.starts_with("HTTP/1.1 404"), "{head}");
    assert_eq!(viewer.count_local(0, 4), 0, "no block is stored");

    h.host.set_free_bytes(None);
    let (head, body) = http_range(&h, &key, 4, 0, 4095).await;
    assert!(head.starts_with("HTTP/1.1 206"), "{head}");
    assert!(body == data(4096), "the right bytes");
    link.0.destroy();
    link.1.destroy();
    h.store.close().await;
}

#[tokio::test]
async fn full_disk_plays_a_wholly_cached_film_over_http() {
    let h = harness([0xa5; 32], [0xa6; 32], 1).await;
    let (_dir, _store, writer) = film_writer(2).await;
    let key = *writer.key();
    let viewer = h.blobs.blob_core(&key).await.expect("viewer core");
    fetch(&writer, &viewer, &[0, 1]).await;
    counted(&h, &key, 2).await;
    h.host.set_free_bytes(Some(512 * 1024 * 1024));

    let (head, body) = http_range(&h, &key, 2, 0, 2 * 4096 - 1).await;
    assert!(head.starts_with("HTTP/1.1 206"), "{head}");
    assert!(body == [data(4096), data(4096)].concat(), "the right bytes");
    h.store.close().await;
}

#[tokio::test]
async fn full_disk_serves_the_listed_copy_when_the_failover_copy_is_empty() {
    use peartube_native::node::blobs::CopyMember;
    let h = harness([0xa7; 32], [0xa8; 32], 1).await;
    let (_da, _sa, a) = film_writer(4).await;
    let (_db, _sb, b) = film_writer(4).await;
    let listed = h.blobs.blob_core(a.key()).await.expect("listed core");
    let other = h.blobs.blob_core(b.key()).await.expect("other core");
    fetch(&a, &listed, &[3]).await;
    counted(&h, a.key(), 1).await;
    h.blobs.hold_copy(&hex(a.key())).await.expect("hold");
    // A listed copy that still has a peer is served without a failover.
    tokio::time::timeout(Duration::from_secs(5), async {
        while listed.core().peer_count() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the listed copy's peer leaves");
    let link = connect(&b, &other);
    let member = |key: &[u8; 32]| CopyMember {
        blobs: hex(key),
        blob: serde_json::from_value(json!({
            "blockOffset": 0, "blockLength": 4, "byteOffset": 0, "byteLength": 16384
        }))
        .expect("blob"),
    };
    h.blobs
        .set_alternates(vec![member(a.key()), member(b.key())]);
    let roomy = h.blobs.resolve_media(*a.key()).await.expect("with room");
    assert_eq!(roomy.key(), b.key(), "the copy with a peer is chosen");
    roomy.close();
    // The choice fetched the last block to compare the copies. A cleanup then empties the chosen one.
    other.clear(0, 4).await.expect("clear");
    assert_eq!(other.count_local(0, 4), 0, "the chosen copy is empty");
    assert!(other.core().peer_count() > 0, "the failover stays chosen");

    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    let full = h.blobs.resolve_media(*a.key()).await;
    assert_eq!(full.as_ref().map(|s| *s.key()), Some(*a.key()));
    assert_eq!(listed.count_local(0, 4), 1);
    assert_eq!(other.count_local(0, 4), 0);
    link.0.destroy();
    link.1.destroy();
    h.store.close().await;
}

#[tokio::test]
async fn guarded_eviction_refuses_unknown_history() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let writer = Corestore::open(source.path()).unwrap();
    let store = Corestore::open(dir.path()).unwrap();
    let key = replicate_core(&writer, &store, "shared", &vec![data(4096); 6]).await;
    writer.close().await;
    std::fs::write(dir.path().join("jobs.json.corrupt-1"), "[").unwrap();
    let blobs = Blobs::open(
        dir.path().to_owned(),
        store.clone(),
        TestChannel::new([1; 32], [2; 32]),
        TestSwarm::default(),
        TestHost::new(0, false),
        false,
    )
    .await
    .unwrap();
    let session = blobs.blob_core(&key).await.unwrap();
    assert_eq!(blobs.clear_blob_hex(&key).await, 0);
    assert_eq!(session.count_local(0, 6), 6);
    store.close().await;
}

#[tokio::test]
async fn gc_refuses_a_purge_while_the_saved_list_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let store = Corestore::open(dir.path()).unwrap();
    // An unreadable jobs list leaves the saved keys unknown until a scan rebuilds them, and this
    // scan cannot complete, so the removal must refuse rather than purge a copy that may be saved.
    // This pins the corrupt-list path only: a recoverable writer announce is not seeded here.
    std::fs::write(dir.path().join("jobs.json.corrupt-1"), "[").unwrap();
    let host = TestHost::new(0, false);
    let blobs = Blobs::open(
        dir.path().to_owned(),
        store.clone(),
        TestChannel::new([1; 32], [2; 32]),
        TestSwarm::default(),
        host.clone(),
        false,
    )
    .await
    .unwrap();
    let entry = blobs
        .put(
            put_meta("youtube:unknown", "Unknown", "video:unknown"),
            BufferSource::new(data(4096)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    assert!(blobs.is_owned_blob(&key), "the node owns the copy it put");
    assert_eq!(raw_blocks(&store, &key).await.len(), 1);
    lock(&host.0.announcements).insert(entry.id.clone(), entry.clone());
    // The scan cannot complete, so the removal refuses rather than purge a copy that may be
    // saved: the ledger entry and the local block stay.
    blobs.gc_unreferenced_slot_blob(&entry).await.expect("gc");
    assert!(
        blobs.is_owned_blob(&key),
        "an unknown saved list keeps the core"
    );
    assert_eq!(raw_blocks(&store, &key).await.len(), 1, "the block stays");
    store.close().await;
}

#[tokio::test]
async fn gc_purges_an_unheld_copy_once_the_saved_list_is_known() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let entry = h
        .blobs
        .put(
            put_meta("youtube:unheld", "Unheld", "video:unheld"),
            BufferSource::new(data(4096)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    assert_eq!(raw_blocks(&h.store, &key).await.len(), 1);
    lock(&h.host.0.announcements).insert(entry.id.clone(), entry.clone());
    // A known list with no save for this core: the unheld copy is purged as before.
    h.blobs.gc_unreferenced_slot_blob(&entry).await.expect("gc");
    assert!(!h.blobs.is_owned_blob(&key), "the unheld core is purged");
    h.store.close().await;
}

#[tokio::test]
async fn cold_clear_removes_only_the_selected_title() {
    let primary = [0x93; 32];
    let dir = tempfile::tempdir().unwrap();
    let writer_dir = tempfile::tempdir().unwrap();
    let writer = Corestore::open(writer_dir.path()).unwrap();
    let store = Corestore::open_with_primary_key(dir.path(), primary).unwrap();
    let selected = replicate_core(&writer, &store, "selected", &[data(4096)]).await;
    let other = replicate_core(&writer, &store, "other", &[data(8192)]).await;
    writer.close().await;
    store.close().await;
    drop(store);

    let store = Corestore::open_with_primary_key(dir.path(), primary).unwrap();
    // Reopened store: an intact list names neither of the two cached files.
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!(["ef".repeat(32)]).to_string(),
    )
    .unwrap();
    let host = TestHost::new(1, false);
    let entry = serde_json::from_value(json!({
        "type": "announce", "id": "clip:selected", "title": "Selected",
        "size": 4096, "sha256": hex(&[0; 32]), "blobs": hex(&selected),
        "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4096 }
    }))
    .unwrap();
    lock(&host.0.announcements).insert("selected".into(), entry);
    let blobs = Blobs::open(
        dir.path().to_path_buf(),
        store.clone(),
        TestChannel::new(primary, [0x94; 32]),
        TestSwarm::default(),
        host,
        false,
    )
    .await
    .unwrap();
    let result = blobs.clear_cache(Some("selected"), None).await.unwrap();
    let first = store.get(StoreGetOptions::key(selected)).await.unwrap();
    let second = store.get(StoreGetOptions::key(other)).await.unwrap();
    assert_eq!(
        (result.cleared_bytes, first.has(0), second.has(0)),
        (4096, false, true)
    );
}

#[tokio::test]
async fn clear_cache_wipes_cached_cores_but_keeps_owned_ones() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let owned = h
        .blobs
        .put(
            put_meta("youtube:owned", "Owned", "video:owned"),
            BufferSource::new(data(BLOCK)),
        )
        .await
        .expect("put");
    let owned_key = unhex32(&owned.blobs);
    let _ = h.blobs.set_cache_max_bytes(1024.0 * 1024.0);

    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store =
        Corestore::open_with_primary_key(writer_dir.path(), primary).expect("writer store");
    let cached = replicate_core(&writer_store, &h.store, "cached", &[data(64 * 1024)]).await;
    writer_store.close().await;
    h.blobs.blob_core(&cached).await.expect("blob core");

    let cleared = h.blobs.clear_cache(None, None).await.expect("clear");
    assert!(cleared.cleared_bytes > 0);
    assert_eq!(h.blobs.local_blocks(&cached), 0);
    assert!(h.blobs.is_owned_blob(&owned_key));
    assert!(
        !h.host.compactions().is_empty(),
        "a clear asks the engine to compact"
    );
    // The ledger forgets the cleared core and keeps reporting the owned one.
    assert_eq!(h.blobs.owned(&owned_key).map(|m| m.length), Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remove_releases_the_hold_before_the_gc() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A list that reads back names one stale key, so a release can be persisted.
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!(["ef".repeat(32)]).to_string(),
    )
    .expect("kept copies");
    let node = create_node(json!({
        "storage": dir.path(),
        "bootstrap": ["127.0.0.1:9"],
        "lanDiscovery": false,
    }))
    .await
    .expect("node");
    let published = node
        .publish(
            put_meta("youtube:removed", "Removed", "video:removed"),
            NodeSource::bytes(data(2 * BLOCK)),
        )
        .await
        .expect("publish");
    let blobs = &published.announce.blobs;
    let key = unhex32(blobs);
    assert_eq!(raw_blocks(node.store(), &key).await.len(), 2);

    node.keep_copy(blobs, &published.announce.blob)
        .await
        .expect("keep copy");
    let kept_file = dir.path().join("kept-copies.json");
    let kept = || std::fs::read_to_string(&kept_file).expect("kept copies");
    assert!(kept().contains(blobs), "the saved title is held");

    node.remove(&published.key).await.expect("remove");
    assert!(!kept().contains(blobs), "remove releases the hold");
    assert_eq!(
        raw_blocks(node.store(), &key).await,
        Vec::<String>::new(),
        "remove reclaims the unreferenced blocks"
    );
    node.close().await.expect("close");
}

#[tokio::test]
async fn gc_spares_a_pin_saved_during_the_reference_scan() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let entry = h
        .blobs
        .put(
            put_meta("youtube:pinned", "Pinned", "video:pinned"),
            BufferSource::new(data(2 * BLOCK)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    let saved = raw_blocks(&h.store, &key).await;
    assert_eq!(saved.len(), 2);
    lock(&h.host.0.announcements).insert(entry.id.clone(), entry.clone());

    // Pause the empty channel scan after GC's initial hold check, then save through the library.
    h.channel.0.pause_scan.store(true, Ordering::Release);
    let gc = h.blobs.gc_unreferenced_slot_blob(&entry);
    tokio::pin!(gc);
    assert!(futures_util::poll!(&mut gc).is_pending());
    assert!(!h.channel.0.pause_scan.load(Ordering::Acquire));
    tokio::time::timeout(Duration::from_secs(5), h.blobs.pin(&entry.id, true))
        .await
        .expect("pin during scan")
        .expect("pin");
    assert!(h.blobs.is_pinned_blob(&key));

    gc.await.expect("gc");
    assert_eq!(raw_blocks(&h.store, &key).await, saved);
}

#[tokio::test]
async fn saves_queued_behind_a_purge_do_not_report_missing_bytes_as_saved() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let entry = h
        .blobs
        .put(
            put_meta("youtube:late", "Late", "video:late"),
            BufferSource::new(data(4096)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    assert_eq!(raw_blocks(&h.store, &key).await.len(), 1);
    lock(&h.host.0.announcements).insert(entry.id.clone(), entry.clone());

    // Flush runs after deletion, with the gate still held. Poll both saves before GC resumes.
    let (started, flushing) = tokio::sync::oneshot::channel();
    *lock(&h.host.0.flush_started) = Some(started);
    let saves = async {
        flushing.await.expect("purge reached flush");
        tokio::join!(
            h.blobs.pin(&entry.id, true),
            h.blobs.keep_copy(&entry.blobs, &entry.blob)
        )
    };
    let ((pin, keep), gc) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(biased; saves, h.blobs.gc_unreferenced_slot_blob(&entry))
    })
    .await
    .expect("saves and purge finish");
    gc.expect("gc");
    assert!(raw_blocks(&h.store, &key).await.is_empty());
    assert!(pin.is_err() && keep.is_err());
    assert!(!h.blobs.is_held(&key));
}

#[tokio::test]
async fn queued_slot_pins_only_fail_for_blocks_the_purge_cleared() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let key = h.blobs.slot_keys()[0];
    let slot = h.store.get(StoreGetOptions::key(key)).await.expect("slot");
    let legacy = hyperblobs::Blobs::new(slot.core().clone(), 4096);
    let span = legacy.put(&data(4 * 4096)).await.expect("legacy put");
    assert_eq!((span.block_offset, span.block_length), (0, 4));
    let entry = |id: &str, start: u64, length: u64| -> Announce {
        serde_json::from_value(json!({
            "type": "announce", "id": id, "title": id, "size": length * 4096,
            "sha256": hex(&[0; 32]), "blobs": hex(&key),
            "blob": { "blockOffset": start, "blockLength": length,
                      "byteOffset": start * 4096, "byteLength": length * 4096 }
        }))
        .expect("entry")
    };
    let removed = entry("removed", 1, 2);
    let left = entry("left", 0, 1);
    let right = entry("right", 3, 1);
    let overlap = entry("overlap", 0, 2);
    let keep = right.blob.clone();
    let partial = overlap.blob.clone();
    for item in [left, right, overlap] {
        lock(&h.host.0.announcements).insert(item.id.clone(), item);
    }

    let (started, flushing) = tokio::sync::oneshot::channel();
    *lock(&h.host.0.flush_started) = Some(started);
    let saves = async {
        flushing.await.expect("slot clear reached flush");
        tokio::join!(
            h.blobs.pin("left", true),
            h.blobs.pin("right", true),
            h.blobs.pin("overlap", true),
            h.blobs.keep_copy(&removed.blobs, &keep),
            h.blobs.keep_copy(&removed.blobs, &partial)
        )
    };
    let (saved, gc) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(biased; saves, h.blobs.gc_unreferenced_slot_blob(&removed))
    })
    .await
    .expect("pins and slot clear finish");
    let (left, right, overlap, kept, partial) = saved;
    gc.expect("gc");
    assert!(slot.has(0) && !slot.has(1) && !slot.has(2) && slot.has(3));
    assert!(overlap.is_err() && !h.blobs.is_pinned_key("overlap"));
    assert!(
        left.is_ok() && h.blobs.is_pinned_key("left"),
        "left neighbor"
    );
    assert!(
        right.is_ok() && h.blobs.is_pinned_key("right"),
        "right neighbor"
    );
    assert!(partial.is_err());
    assert!(kept.is_ok() && h.blobs.is_kept(&key));
    slot.close();
}

#[tokio::test]
async fn gc_keeps_a_blob_the_user_saved() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let published = h
        .blobs
        .publish(
            put_meta("youtube:saved", "Saved", "video:saved"),
            BufferSource::new(data(2 * BLOCK)),
        )
        .await
        .expect("publish");
    let announce = published.announce;
    let key = unhex32(&announce.blobs);
    assert!(h.blobs.is_owned_blob(&key));
    let saved = raw_blocks(&h.store, &key).await;
    assert_eq!(saved.len(), 2);

    h.blobs
        .keep_copy(&hex(&key), &announce.blob)
        .await
        .expect("keep copy");
    assert!(h.blobs.is_held(&key));

    // The stub channel only records ops, so apply the remove to its view by hand.
    let entry_key = format!("announce/{}/{}", h.channel.writer_hex(), announce.id);
    h.channel
        .append(&json!({ "type": "remove", "key": entry_key }))
        .await
        .expect("append remove");
    lock(&h.channel.0.ops).retain(|(view_key, _)| view_key != entry_key.as_bytes());
    assert!(
        !h.blobs
            .has_live_blob_reference(&key, None)
            .await
            .expect("reference check"),
        "the catalog no longer points at the blob"
    );

    h.blobs
        .gc_unreferenced_slot_blob(&announce)
        .await
        .expect("gc");
    assert_eq!(
        raw_blocks(&h.store, &key).await,
        saved,
        "the saved blob keeps every local block"
    );
}


/// A legacy slot of four 4 KiB blocks and an announce builder that points spans at it.
async fn slot_with_legacy_blocks(h: &Harness) -> (hypercore::Session, [u8; 32]) {
    let key = h.blobs.slot_keys()[0];
    let slot = h.store.get(StoreGetOptions::key(key)).await.expect("slot");
    let legacy = hyperblobs::Blobs::new(slot.core().clone(), 4096);
    let span = legacy.put(&data(4 * 4096)).await.expect("legacy put");
    assert_eq!((span.block_offset, span.block_length), (0, 4));
    (slot, key)
}

fn slot_span_entry(key: [u8; 32], id: &str, start: u64, length: u64) -> Announce {
    serde_json::from_value(json!({
        "type": "announce", "id": id, "title": id, "size": length * 4096,
        "sha256": hex(&[0; 32]), "blobs": hex(&key),
        "blob": { "blockOffset": start, "blockLength": length,
                  "byteOffset": start * 4096, "byteLength": length * 4096 }
    }))
    .expect("entry")
}

#[tokio::test]
async fn gc_spares_a_pin_whose_lookup_resumed_after_a_slot_clear() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let (slot, key) = slot_with_legacy_blocks(&h).await;
    let removed = slot_span_entry(key, "removed", 1, 2);
    let overlap = slot_span_entry(key, "overlap", 0, 2);
    lock(&h.host.0.announcements).insert(overlap.id.clone(), overlap.clone());

    // The pin resolves its entry, then pauses. The entry leaves the library and the gc clears
    // blocks [1, 3) before the pin commits: its stale span must not be saved.
    h.host.0.pause_lookup.store(true, Ordering::Release);
    let pin = h.blobs.pin(&overlap.id, true);
    tokio::pin!(pin);
    assert!(futures_util::poll!(&mut pin).is_pending());
    assert!(!h.host.0.pause_lookup.load(Ordering::Acquire));
    lock(&h.host.0.announcements).clear();
    h.blobs
        .gc_unreferenced_slot_blob(&removed)
        .await
        .expect("gc");
    assert!(slot.has(0) && !slot.has(1) && !slot.has(2) && slot.has(3));

    let pin = pin.await;
    let keep = h.blobs.keep_copy(&overlap.blobs, &overlap.blob).await;
    assert!(pin.is_err(), "a stale span is not held");
    assert!(keep.is_err(), "the cleared block is gone");
    assert!(
        h.blobs.list_pins().await.is_empty(),
        "no pin owns a span with missing blocks"
    );
    slot.close();
}

#[tokio::test]
async fn gc_spares_a_pin_whose_lookup_resumed_after_a_purge() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let entry = h
        .blobs
        .put(
            put_meta("youtube:late", "Late", "video:late"),
            BufferSource::new(data(2 * BLOCK)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    assert_eq!(raw_blocks(&h.store, &key).await.len(), 2);
    lock(&h.host.0.announcements).insert(entry.id.clone(), entry.clone());

    h.host.0.pause_lookup.store(true, Ordering::Release);
    let pin = h.blobs.pin(&entry.id, true);
    tokio::pin!(pin);
    assert!(futures_util::poll!(&mut pin).is_pending());
    assert!(!h.host.0.pause_lookup.load(Ordering::Acquire));
    lock(&h.host.0.announcements).clear();
    h.blobs.gc_unreferenced_slot_blob(&entry).await.expect("gc");
    assert!(raw_blocks(&h.store, &key).await.is_empty());

    let pin = pin.await;
    let keep = h.blobs.keep_copy(&entry.blobs, &entry.blob).await;
    assert!(
        pin.is_err() && keep.is_err(),
        "the purged core is gone before the pin commits"
    );
    assert!(h.blobs.list_pins().await.is_empty());
}

#[tokio::test]
async fn resume_pins_keeps_a_pin_the_user_removed_while_it_waited() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let (slot, key) = slot_with_legacy_blocks(&h).await;
    let removed = slot_span_entry(key, "removed", 1, 2);
    let old = h
        .blobs
        .put(
            put_meta("youtube:first", "First", "video:first"),
            BufferSource::new(data(4096)),
        )
        .await
        .expect("put");
    let title = old.id.clone();
    lock(&h.host.0.announcements).insert(title.clone(), old);
    h.blobs.pin(&title, true).await.expect("pin");

    // The title is republished on the slot core, so the background resume retargets the pin.
    // It queues behind the slot clear; the user unpins it while it waits.
    lock(&h.host.0.announcements).insert(title.clone(), slot_span_entry(key, &title, 3, 1));
    let (started, flushing) = tokio::sync::oneshot::channel();
    *lock(&h.host.0.flush_started) = Some(started);
    let cancel = async {
        flushing.await.expect("slot clear reached flush");
        let resume = h.blobs.resume_pins();
        tokio::pin!(resume);
        assert!(futures_util::poll!(&mut resume).is_pending());
        assert!(h.blobs.is_pinned_key(&title));
        h.blobs.pin(&title, false).await.expect("unpin");
        assert!(!h.blobs.is_pinned_key(&title));
        resume.await;
    };
    let (_, gc) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(biased; cancel, h.blobs.gc_unreferenced_slot_blob(&removed))
    })
    .await
    .expect("unpin and slot clear finish");
    gc.expect("gc");
    assert!(slot.has(3));
    assert!(
        !h.blobs.is_pinned_key(&title),
        "the resume must not restore a pin the user removed"
    );
    slot.close();
}

#[tokio::test]
async fn a_declined_purge_keeps_ownership_and_bytes() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let entry = h
        .blobs
        .put(
            put_meta("youtube:late", "Late", "video:late"),
            BufferSource::new(data(4096)),
        )
        .await
        .expect("put");
    let key = unhex32(&entry.blobs);
    assert_eq!(raw_blocks(&h.store, &key).await.len(), 1);
    // A session the node still holds makes the store decline the purge: not a deletion.
    let live = h
        .store
        .get(StoreGetOptions::key(key))
        .await
        .expect("live session");
    assert!(live.has(0));
    lock(&h.host.0.announcements).insert(entry.id.clone(), entry.clone());

    h.blobs.gc_unreferenced_slot_blob(&entry).await.expect("gc");

    assert!(
        h.blobs.is_owned_blob(&key),
        "a declined purge keeps the core"
    );
    assert_eq!(
        raw_blocks(&h.store, &key).await.len(),
        1,
        "the local block stays"
    );
    assert!(live.has(0), "the live session still reads its block");
    let pin = h.blobs.pin(&entry.id, true).await;
    let keep = h.blobs.keep_copy(&entry.blobs, &entry.blob).await;
    assert!(
        pin.is_ok() && keep.is_ok(),
        "a save for intact bytes still succeeds"
    );
    live.close();
}

#[tokio::test]
async fn slot_clear_boundaries_decide_each_queued_save() {
    let h = harness([0x11; 32], [0x22; 32], 1_000_000).await;
    let (slot, key) = slot_with_legacy_blocks(&h).await;
    let removed = slot_span_entry(key, "removed", 1, 2);
    let left = slot_span_entry(key, "left", 0, 1);
    let right = slot_span_entry(key, "right", 3, 1);
    let overlap = slot_span_entry(key, "overlap", 0, 2);
    let other = slot_span_entry(key, "other", 2, 2);
    for item in [&left, &right, &overlap, &other, &removed] {
        lock(&h.host.0.announcements).insert(item.id.clone(), item.clone());
    }

    let (started, flushing) = tokio::sync::oneshot::channel();
    *lock(&h.host.0.flush_started) = Some(started);
    let saves = async {
        flushing.await.expect("slot clear reached flush");
        tokio::join!(
            h.blobs.keep_copy(&removed.blobs, &left.blob),
            h.blobs.keep_copy(&removed.blobs, &right.blob),
            h.blobs.keep_copy(&removed.blobs, &overlap.blob),
            h.blobs.keep_copy(&removed.blobs, &other.blob),
            h.blobs.keep_copy(&removed.blobs, &removed.blob),
            h.blobs.pin("left", true),
            h.blobs.pin("right", true),
            h.blobs.pin("overlap", true),
            h.blobs.pin("other", true),
            h.blobs.pin("removed", true)
        )
    };
    let ((a, b, c, d, e, f, g, i, j, k), gc) =
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(biased; saves, h.blobs.gc_unreferenced_slot_blob(&removed))
        })
        .await
        .expect("saves and slot clear finish");
    gc.expect("gc");
    assert!(slot.has(0) && !slot.has(1) && !slot.has(2) && slot.has(3));
    assert!(a.is_ok() && b.is_ok() && f.is_ok() && g.is_ok());
    for rejected in [c, d, e] {
        assert_eq!(
            rejected.unwrap_err(),
            "This copy was removed while it was being saved"
        );
    }
    for rejected in [i, j, k] {
        assert_eq!(
            rejected.err().unwrap().message,
            "This copy was removed while it was being saved"
        );
    }
    slot.close();
}
// ---------------------------------------------------------------------------------------------
// Legacy migration

#[tokio::test]
async fn rechunk_moves_a_legacy_slot_span_into_its_own_core() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let slot = h.blobs.slot_keys()[0];

    // A legacy variable-block span in the shared slot: 64 KiB blocks, so not uniform 512 KiB.
    let payload = data(3 * BLOCK);
    let slot_session = h.store.get(StoreGetOptions::key(slot)).await.expect("slot");
    let legacy = hyperblobs::Blobs::new(slot_session.core().clone(), 64 * 1024);
    slot_session.close();
    let id = legacy.put(&payload).await.expect("legacy put");
    let announce = Announce {
        kind: "announce".into(),
        id: "youtube:legacy".into(),
        title: "Legacy".into(),
        size: payload.len() as u64,
        sha256: digest(&payload),
        blobs: hex(&slot),
        blob: peartube_native::node::api::Blob {
            block_offset: id.block_offset,
            block_length: id.block_length,
            byte_offset: id.byte_offset,
            byte_length: id.byte_length,
            extra: Map::new(),
        },
        music: None,
        epoch: None,
        wrapped_key: None,
        extra: Map::new(),
    };
    h.channel
        .append(&serde_json::to_value(&announce).expect("json"))
        .await
        .expect("append");
    let before = h.channel.op_count();

    let result = h
        .blobs
        .rechunk_legacy_blobs(RechunkOptions::default())
        .await
        .expect("rechunk");
    assert_eq!(result.total, 1);
    assert_eq!(result.migrated, 1);
    assert_eq!(result.deduped, 0);
    assert_eq!(result.migrated_bytes, payload.len() as u64);
    assert_eq!(result.remaining, 0);

    let ops = h.channel.appended();
    assert_eq!(ops.len(), before + 2, "one announce, one remove");
    let moved = &ops[before];
    assert_ne!(moved["blobs"].as_str().unwrap(), hex(&slot));
    assert_eq!(moved["blob"]["blockOffset"], 0);
    assert_eq!(ops[before + 1]["type"], "remove");
    assert_eq!(
        ops[before + 1]["key"].as_str().unwrap(),
        format!("announce/{}/youtube:legacy", h.channel.writer_hex()),
        "a remove points at the channel view key"
    );

    // The new core holds the same bytes as one uniform 512 KiB block per piece.
    let key = unhex32(moved["blobs"].as_str().unwrap());
    let session = h
        .store
        .get(StoreGetOptions::key(key))
        .await
        .expect("new core");
    assert_eq!(session.length(), 3);
    let mut joined = Vec::new();
    for index in 0..session.length() {
        joined.extend_from_slice(
            &session
                .get(index, GetOptions::default())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(joined, payload);
    session.close();
    // The legacy span is spent.
    let slot_session = h.store.get(StoreGetOptions::key(slot)).await.expect("slot");
    assert!(!slot_session.has(id.block_offset));
    slot_session.close();
}

#[tokio::test]
async fn rechunk_dedupes_identical_payloads() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let slot = h.blobs.slot_keys()[0];
    let payload = data(2 * BLOCK);

    let slot_session = h.store.get(StoreGetOptions::key(slot)).await.expect("slot");
    let legacy = hyperblobs::Blobs::new(slot_session.core().clone(), 64 * 1024);
    slot_session.close();
    let mut offsets = Vec::new();
    for _ in 0..2 {
        let id = legacy.put(&payload).await.expect("legacy put");
        offsets.push(id);
    }
    let sha = digest(&payload);
    for (index, id) in offsets.iter().enumerate() {
        let announce = Announce {
            kind: "announce".into(),
            id: format!("youtube:legacy{index}"),
            title: "Legacy".into(),
            size: payload.len() as u64,
            sha256: sha.clone(),
            blobs: hex(&slot),
            blob: peartube_native::node::api::Blob {
                block_offset: id.block_offset,
                block_length: id.block_length,
                byte_offset: id.byte_offset,
                byte_length: id.byte_length,
                extra: Map::new(),
            },
            music: None,
            epoch: None,
            wrapped_key: None,
            extra: Map::new(),
        };
        h.channel
            .append(&serde_json::to_value(&announce).expect("json"))
            .await
            .expect("append");
    }
    let result = h
        .blobs
        .rechunk_legacy_blobs(RechunkOptions::default())
        .await
        .expect("rechunk");
    assert_eq!(result.total, 2);
    assert_eq!(result.migrated, 2);
    assert_eq!(result.deduped, 1, "the second span reuses the first core");
    let ops = h.channel.appended();
    let announces: Vec<&Value> = ops.iter().filter(|op| op["type"] == "announce").collect();
    let last_two: Vec<&Value> = announces.iter().rev().take(2).copied().collect();
    assert_eq!(last_two[0]["blobs"], last_two[1]["blobs"]);
}

// ---------------------------------------------------------------------------------------------
// Legacy channel migration and warm-up

#[tokio::test]
async fn sync_local_channel_backfills_a_legacy_bee() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let legacy_store = h.store.namespace("channel");
    let bee = hyperbee::Bee::open(&legacy_store, None).await.expect("bee");
    let announce = Announce {
        kind: "announce".into(),
        id: "youtube:bee".into(),
        title: "From the bee".into(),
        size: 10,
        sha256: hex(&[0x55; 32]),
        blobs: hex(&[0x66; 32]),
        blob: peartube_native::node::api::Blob {
            block_offset: 0,
            block_length: 1,
            byte_offset: 0,
            byte_length: 10,
            extra: Map::new(),
        },
        music: None,
        epoch: None,
        wrapped_key: None,
        extra: Map::new(),
    };
    let mut batch = bee.batch();
    batch.put(
        b"entry/youtube:bee".as_slice(),
        serde_json::to_vec(&announce).expect("json"),
    );
    batch.flush().await.expect("flush");

    let result = h.blobs.sync_local_channel().await.expect("sync");
    assert_eq!(result.backfilled, 1);
    assert_eq!(result.total, 1);
    assert_eq!(h.channel.appended()[0]["id"], "youtube:bee");
    // Idempotent: the second pass finds the entry already there.
    let again = h.blobs.sync_local_channel().await.expect("sync again");
    assert_eq!(again.backfilled, 0);
    assert_eq!(again.total, 1);
}

#[tokio::test]
async fn warm_joins_the_swarm_and_registers_ranges() {
    let primary = [0x11; 32];
    let h = harness(primary, [0x22; 32], 1_000_000).await;
    let announce = Announce {
        kind: "announce".into(),
        id: "youtube:warm".into(),
        title: "Warm".into(),
        size: 4 * BLOCK as u64,
        sha256: hex(&[0x55; 32]),
        blobs: hex(&unhex32(&"77".repeat(32))),
        blob: peartube_native::node::api::Blob {
            block_offset: 0,
            block_length: 4,
            byte_offset: 0,
            byte_length: 4 * BLOCK as u64,
            extra: Map::new(),
        },
        music: None,
        epoch: None,
        wrapped_key: None,
        extra: Map::new(),
    };
    h.blobs.warm(&announce).await.expect("warm");
    let key = unhex32(&announce.blobs);
    assert_eq!(h.swarm.wanted(), vec![key]);
    assert!(h.blobs.open_core(&key).is_some());
    // A second warm for the same span looks the title up again (as the JS does) and keeps one range.
    h.blobs.warm(&announce).await.expect("warm again");
    assert_eq!(h.swarm.wanted(), vec![key, key]);
}

#[test]
fn blobs_error_names_the_missing_vault() {
    let err = BlobsError::VaultRequired;
    assert!(err.to_string().contains("12-word recovery vault"));
}

// ---------------------------------------------------------------------------------------------
// Source peers

struct GateConn {
    id: u64,
    key: [u8; 32],
    mux: protomux::Mux,
}

impl Connection for GateConn {
    fn id(&self) -> u64 {
        self.id
    }
    fn raw_bytes_written(&self) -> u64 {
        0
    }
    fn pause(&self) {}
    fn resume(&self) {}
    fn destroyed(&self) -> bool {
        false
    }
    fn mux(&self) -> protomux::Mux {
        self.mux.clone()
    }
    fn remote_public_key(&self) -> Option<[u8; 32]> {
        Some(self.key)
    }
}

/// `isSourcePeer` is evidence, not a claim: a peer counts only after it has served this node a
/// verified block — the real `download` event's `from` — and only a counted peer's
/// `peartube/bulk-busy` message holds backfill.
#[tokio::test]
async fn a_busy_claim_counts_only_from_a_peer_that_served_blocks() {
    use protomux::ChannelOptions;

    let h = harness([0x71; 32], [0x72; 32], 1).await;
    let writer_dir = tempfile::tempdir().unwrap();
    let writer_store = Corestore::open(writer_dir.path()).unwrap();
    let writer = writer_store
        .get(StoreGetOptions {
            key_pair: Some(hypercore::crypto::KeyPair::from_seed(&[0x73; 32])),
            ..Default::default()
        })
        .await
        .expect("writer core");
    writer
        .append(&[vec![7u8; 4096], vec![8u8; 4096]])
        .await
        .expect("append");
    let key = *writer.key();
    let writer_peer = h.store.create_key_pair("remote-writer").public_key;
    let stranger = h.store.create_key_pair("remote-stranger").public_key;

    // The node's own blob core: opening it installs the counter that hears download events.
    let viewer = h.blobs.blob_core(&key).await.expect("viewer core");
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let handshake = Some([7u8; 64]);
    let ma = protomux::Mux::new(
        ar,
        aw,
        protomux::StreamInfo {
            is_initiator: true,
            handshake_hash: handshake,
            remote_public_key: Some(stranger),
        },
    );
    let mb = protomux::Mux::new(
        br,
        bw,
        protomux::StreamInfo {
            is_initiator: false,
            handshake_hash: handshake,
            remote_public_key: Some(writer_peer),
        },
    );
    writer.core().replicate(&ma);
    viewer.core().replicate(&mb);

    assert!(
        !h.blobs.is_source_peer(&hex(&writer_peer)),
        "nothing served this node yet"
    );
    let block = tokio::time::timeout(
        Duration::from_secs(10),
        viewer.get(0, GetOptions::default()),
    )
    .await
    .expect("download")
    .expect("download ok")
    .expect("block");
    assert_eq!(&block[..], vec![7u8; 4096].as_slice());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !h.blobs.is_source_peer(&hex(&writer_peer)) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the serving peer is recorded"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !h.blobs.is_source_peer(&hex(&stranger)),
        "a peer that served nothing is not a source"
    );

    // The gate reads that evidence, on one gate for both peers: a stranger's claim never counts,
    // and the serving peer's does until it withdraws.
    let blobs = h.blobs.clone();
    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        is_source_peer: Some(Arc::new(move |key: &str| blobs.is_source_peer(key))),
        ..TrafficOptions::default()
    });
    gate.attach(Arc::new(GateConn {
        id: 1,
        key: writer_peer,
        mux: mb.clone(),
    }));
    let ((sr, sw), (xr, xw)) = protomux::memory::duplex(64);
    let stranger_mux = protomux::Mux::new(
        xr,
        xw,
        protomux::StreamInfo {
            is_initiator: false,
            handshake_hash: handshake,
            remote_public_key: Some(stranger),
        },
    );
    let far = protomux::Mux::new(
        sr,
        sw,
        protomux::StreamInfo {
            is_initiator: true,
            handshake_hash: handshake,
            remote_public_key: Some(stranger),
        },
    );
    gate.attach(Arc::new(GateConn {
        id: 2,
        key: stranger,
        mux: stranger_mux,
    }));

    let claim = async |peer_mux: &protomux::Mux, value: u64| -> protomux::Channel {
        let mut pairs = peer_mux.pair(peartube_native::traffic::BUSY_PROTOCOL, None);
        let request = tokio::time::timeout(Duration::from_secs(5), pairs.recv())
            .await
            .expect("the gate's channel reaches the peer")
            .expect("a pair request");
        drop(request);
        let channel = peer_mux
            .open_channel(ChannelOptions::new(peartube_native::traffic::BUSY_PROTOCOL))
            .expect("peer channel");
        channel.sender().send(0, &value);
        channel
    };

    let stranger_claim = claim(&far, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!gate.peers_busy(), "a stranger's claim does not count");
    let serving_claim = claim(&ma, 1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !gate.peers_busy() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the serving peer's claim counts"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    gate.stop();
    drop(stranger_claim);
    drop(serving_claim);
    ma.destroy();
    mb.destroy();
    far.destroy();
}

/// A blob core evicted and opened again keeps counting what it downloads. The relay's Kept total
/// and every entry's `cachedBytes` read this count, and a replica relay cycles far more blob cores
/// than stay open: a count stuck on the first session left terabytes on disk reported as absent.
/// A film of 4 KiB blocks in a store of its own, for a relay to download from.
async fn film_writer(blocks: usize) -> (tempfile::TempDir, Corestore, hypercore::Session) {
    let dir = tempfile::tempdir().unwrap();
    let store = Corestore::open(dir.path()).unwrap();
    let writer = store
        .get(StoreGetOptions::name("film"))
        .await
        .expect("writer core");
    writer
        .append(&vec![data(4096); blocks][..])
        .await
        .expect("append");
    (dir, store, writer)
}

fn connect(
    writer: &hypercore::Session,
    viewer: &hypercore::Session,
) -> (protomux::Mux, protomux::Mux) {
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let info = |is_initiator| protomux::StreamInfo {
        is_initiator,
        handshake_hash: Some([7u8; 64]),
        remote_public_key: None,
    };
    let ma = protomux::Mux::new(ar, aw, info(true));
    let mb = protomux::Mux::new(br, bw, info(false));
    writer.core().replicate(&ma);
    viewer.core().replicate(&mb);
    (ma, mb)
}

async fn fetch(writer: &hypercore::Session, viewer: &hypercore::Session, blocks: &[u64]) {
    let (ma, mb) = connect(writer, viewer);
    for &index in blocks {
        tokio::time::timeout(
            Duration::from_secs(10),
            viewer.get(index, GetOptions::default()),
        )
        .await
        .expect("download")
        .expect("download ok")
        .expect("block");
    }
    ma.destroy();
    mb.destroy();
}

async fn counted(h: &Harness, key: &[u8; 32], blocks: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while h.blobs.local_blocks(key) != blocks {
        assert!(
            tokio::time::Instant::now() < deadline,
            "counted {} of {blocks} local blocks",
            h.blobs.local_blocks(key)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn a_reopened_blob_core_counts_its_downloads() {
    let h = harness([0x81; 32], [0x82; 32], 1).await;
    let (_dir, _store, writer) = film_writer(4).await;
    let key = *writer.key();
    let byte_length = writer.byte_length();

    let first = h.blobs.blob_core(&key).await.expect("viewer core");
    fetch(&writer, &first, &[0]).await;
    counted(&h, &key, 1).await;

    // More blob cores than stay open: the film's, opened first, is evicted and closed.
    for n in 0..24u8 {
        h.blobs.blob_core(&[n; 32]).await.expect("other core");
    }
    assert!(first.is_closed(), "the film's core was evicted");

    let again = h.blobs.blob_core(&key).await.expect("reopened core");
    fetch(&writer, &again, &[1, 2, 3]).await;
    counted(&h, &key, 4).await;
    assert_eq!(h.blobs.cached_total_bytes().await, byte_length);
}

#[tokio::test]
async fn concurrent_reopens_share_one_session_that_eviction_closes() {
    let h = harness([0x86; 32], [0x87; 32], 1).await;
    let key = [0x88; 32];
    let first = h.blobs.blob_core(&key).await.expect("core");
    for n in 0..24u8 {
        h.blobs.blob_core(&[n; 32]).await.expect("other core");
    }
    assert!(first.is_closed(), "the core was evicted");
    drop(first);

    // Two range requests reopen the evicted core at once.
    let (a, b) = tokio::join!(h.blobs.blob_core(&key), h.blobs.blob_core(&key));
    let (a, b) = (a.expect("reopen a"), b.expect("reopen b"));
    assert!(Arc::ptr_eq(&a, &b), "both reopens share one session");

    for n in 24..48u8 {
        h.blobs.blob_core(&[n; 32]).await.expect("other core");
    }
    assert!(a.is_closed(), "eviction closed the shared session");
    let held = Arc::downgrade(&a);
    drop((a, b));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while held.upgrade().is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a listener still holds the evicted session"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn failover_keeps_the_serving_counter_until_response_drop() {
    use peartube_native::node::blobs::CopyMember;
    let h = harness([0x95; 32], [0x96; 32], 1).await;
    let (_da, _sa, a) = film_writer(4).await;
    let (_db, _sb, b) = film_writer(4).await;
    let listed = h.blobs.blob_core(a.key()).await.unwrap();
    let serving = h.blobs.blob_core(b.key()).await.unwrap();
    fetch(&a, &listed, &[3]).await;
    fetch(&b, &serving, &[0, 1, 2, 3]).await;
    counted(&h, b.key(), 4).await;
    let member = |key: &[u8; 32]| CopyMember {
        blobs: hex(key),
        blob: serde_json::from_value(json!({
            "blockOffset": 0, "blockLength": 4, "byteOffset": 0, "byteLength": 16384
        }))
        .unwrap(),
    };
    h.blobs
        .set_alternates(vec![member(a.key()), member(b.key())]);
    let response = h.blobs.resolve_media(*a.key()).await.unwrap();
    assert_eq!(response.key(), b.key(), "failed over to B");
    // ByteStream opens its own session before the resolver's session goes away.
    let stream = response.core().session(true);
    response.close();
    stream.clear(0, 1).await.unwrap();
    h.blobs.sync_block_counter(&serving).await;
    assert_eq!(h.blobs.local_blocks(b.key()), 3);
    for n in 0..24u8 {
        h.blobs.blob_core(&[n; 32]).await.unwrap();
    }
    let (_dc, _sc, unrelated) = film_writer(1).await;
    let other = h.blobs.blob_core(unrelated.key()).await.unwrap();
    fetch(&unrelated, &other, &[0]).await;
    counted(&h, unrelated.key(), 1).await;
    h.host.tick(10 * 60 * 1000);
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    let pressure = h.blobs.enforce_cache_ceiling(Some(*a.key())).await;
    assert_eq!(
        pressure.evicted, 4096,
        "only the unrelated file was eligible"
    );
    assert_eq!(h.blobs.local_blocks(unrelated.key()), 0);
    assert_eq!(
        stream.count_local(0, 4),
        3,
        "serving copy survived pressure"
    );
    h.host.set_free_bytes(None);
    fetch(&b, &stream, &[0]).await;
    counted(&h, b.key(), 4).await;
    assert_eq!(h.blobs.cached_total_bytes().await, 5 * 4096);
    drop(stream);
    for n in 24..48u8 {
        h.blobs.blob_core(&[n; 32]).await.unwrap();
    }
    assert!(serving.is_closed(), "response drop releases B for eviction");
    assert_eq!(h.blobs.cached_total_bytes().await, 5 * 4096);
    h.host.tick(10 * 60 * 1000);
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    let after = h.blobs.enforce_cache_ceiling(Some(*a.key())).await;
    assert_eq!(after.evicted, 4 * 4096, "B is now eligible");
    assert_eq!(h.blobs.cached_total_bytes().await, 4096);
}

#[test]
fn eviction_counts_committed_downloads_before_the_listener_runs() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let listener = runtime();
    let io = runtime();
    let _context = io.enter();
    let h = io.block_on(harness([0x91; 32], [0x92; 32], 1));
    let (_dir, _store, writer) = io.block_on(film_writer(4));
    let key = *writer.key();
    // Start the underlying core's I/O tasks independently of the accounting task.
    let peer = io.block_on(h.store.get(StoreGetOptions::key(key))).unwrap();
    let viewer = listener.block_on(h.blobs.blob_core(&key)).unwrap();
    // Only the I/O runtime runs. The viewer's listener cannot drain its queued Download.
    io.block_on(async {
        fetch(&writer, &peer, &[0]).await;
        peer.close();
        assert_eq!(viewer.count_local(0, 4), 1);
        assert_eq!(h.blobs.local_blocks(&key), 0);
        for n in 0..24u8 {
            h.blobs.blob_core(&[n; 32]).await.unwrap();
        }
        assert!(viewer.is_closed());
        assert_eq!(h.blobs.cached_total_bytes().await, 4096, "closed ledger");
        h.blobs.blob_core(&key).await.unwrap();
    });
    listener.block_on(async {
        tokio::task::yield_now().await;
        assert_eq!(h.blobs.cached_total_bytes().await, 4096, "counted once");
    });
}

#[tokio::test]
async fn a_stale_status_snapshot_does_not_stop_the_count() {
    let h = harness([0x89; 32], [0x8a; 32], 1).await;
    let (_dir, _store, writer) = film_writer(4).await;
    let key = *writer.key();
    let first = h.blobs.blob_core(&key).await.expect("core");
    fetch(&writer, &first, &[0]).await;
    counted(&h, &key, 1).await;
    for n in 0..24u8 {
        h.blobs.blob_core(&[n; 32]).await.expect("other core");
    }
    assert!(first.is_closed(), "the core was evicted");
    let again = h.blobs.blob_core(&key).await.expect("reopened core");

    // A status snapshot taken before the eviction reaches the counter only now, with the evicted session.
    h.blobs.local_blocks_with(&first).await;
    fetch(&writer, &again, &[1, 2, 3]).await;
    counted(&h, &key, 4).await;
}

/// What is wrong now, if anything. Every session the test was handed is gone, or open and held
/// by the open-core map and exactly one counter listener; and every open core's count is what
/// its disk holds. Status snapshots the test keeps are not counted as holders.
fn counter_fault(
    h: &Harness,
    seen: &[std::sync::Weak<hypercore::Session>],
    snapshots: &[Arc<hypercore::Session>],
) -> Option<String> {
    for weak in seen {
        let Some(session) = weak.upgrade() else {
            continue;
        };
        let in_snapshots = snapshots
            .iter()
            .filter(|s| Arc::ptr_eq(s, &session))
            .count();
        // This upgrade is one of the references.
        let held = Arc::strong_count(&session) - 1 - in_snapshots;
        if session.is_closed() {
            if held > 0 {
                return Some(format!(
                    "a closed session is still held by {held} listener(s)"
                ));
            }
            continue;
        }
        if held != 2 {
            return Some(format!(
                "an open session is held {held} times, want the map and one listener"
            ));
        }
        let on_disk = session.count_local(0, session.length());
        let counted = h.blobs.local_blocks(session.key());
        if counted != on_disk {
            return Some(format!(
                "an open core counts {counted} blocks, {on_disk} on disk"
            ));
        }
    }
    None
}

#[tokio::test]
async fn counter_listeners_follow_the_open_session_through_any_interleaving() {
    let h = harness([0x8b; 32], [0x8c; 32], 1).await;
    let mut films = Vec::new();
    for _ in 0..6 {
        films.push(film_writer(16).await);
    }
    // Films to download into, and more empty cores than stay open, so opening any evicts others.
    let film_keys: Vec<[u8; 32]> = films.iter().map(|(_, _, w)| *w.key()).collect();
    let keys: Vec<[u8; 32]> = film_keys
        .iter()
        .copied()
        .chain((0x40..0x60u8).map(|n| [n; 32]))
        .collect();
    let mut seen = Vec::new();
    let mut snapshots: Vec<Arc<hypercore::Session>> = Vec::new();
    // xorshift64 from a fixed seed: the same interleaving every run.
    let mut state = 0x5eed_5eed_5eed_5eedu64;
    let mut next = move |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    for step in 0..1500 {
        // Opens most often, so cores cycle through the open set while snapshots age.
        let op = match next(100) {
            0..40 => "open",
            40..45 => "snapshot",
            45..60 => "replay",
            60..65 => "status",
            65..90 => "download",
            _ => "clear",
        };
        match op {
            "open" => {
                let key = keys[next(keys.len())];
                let session = h.blobs.blob_core(&key).await.expect("open");
                seen.push(Arc::downgrade(&session));
            }
            "snapshot" => {
                // A status call snapshots an open core and reaches its counter later.
                let open: Vec<_> = seen
                    .iter()
                    .filter_map(|w| w.upgrade())
                    .filter(|s| !s.is_closed())
                    .collect();
                if !open.is_empty() {
                    let session = open[next(open.len())].clone();
                    if snapshots.len() < 8 {
                        snapshots.push(session);
                    } else {
                        let slot = next(snapshots.len());
                        snapshots[slot] = session;
                    }
                }
            }
            "replay" => {
                // That later step, by which time the core may have been evicted and reopened.
                if !snapshots.is_empty() {
                    let session = snapshots[next(snapshots.len())].clone();
                    h.blobs.local_blocks_with(&session).await;
                }
            }
            "status" => {
                h.blobs.cached_total_bytes().await;
            }
            "download" => {
                // Peers keep sending into a session the relay already has open, without asking the
                // relay for it again.
                let (_, _, writer) = &films[next(films.len())];
                let open = seen
                    .iter()
                    .filter_map(|w| w.upgrade())
                    .find(|s| s.key() == writer.key() && !s.is_closed());
                let session = match open {
                    Some(session) => session,
                    None => {
                        let session = h.blobs.blob_core(writer.key()).await.expect("open film");
                        seen.push(Arc::downgrade(&session));
                        session
                    }
                };
                if let Some(index) = (0..writer.length()).find(|&i| !session.has(i)) {
                    fetch(writer, &session, &[index]).await;
                }
            }
            _ => {
                h.blobs.clear_blob_hex(&keys[next(keys.len())]).await;
            }
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while let Some(fault) = counter_fault(&h, &seen, &snapshots) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "step {step} (op {op}): {fault}"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

#[tokio::test]
async fn a_core_closed_before_its_counter_listens_is_released() {
    let h = harness([0x83; 32], [0x84; 32], 1).await;
    let key = [0x85; 32];
    let first = h.blobs.blob_core(&key).await.expect("core");
    for n in 0..24u8 {
        h.blobs.blob_core(&[n; 32]).await.expect("other core");
    }
    assert!(first.is_closed(), "the core was evicted");
    let again = h.blobs.blob_core(&key).await.expect("reopened core");
    assert!(!Arc::ptr_eq(&first, &again), "the reopen is a new session");
    // Nothing has yielded since the reopen, so its counter's listener task has not run yet. Close the core now, as
    // an eviction would, and the listener must still see it close and let the session go.
    let held = Arc::strong_count(&again);
    again.close();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while Arc::strong_count(&again) >= held {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the counter's listener still holds the closed session ({} refs)",
            Arc::strong_count(&again)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn disk_reserve_evicts_cached_cores_even_with_zero_cache_budget() {
    let primary = [0x41; 32];
    let h = harness(primary, [0x42; 32], 1_000_000).await;
    assert_eq!(h.blobs.cache_max_bytes(), 0);

    let writer_dir = tempfile::tempdir().expect("writer dir");
    let writer_store =
        Corestore::open_with_primary_key(writer_dir.path(), primary).expect("writer store");
    let cached = replicate_core(&writer_store, &h.store, "cached-enospc", &[data(BLOCK)]).await;
    writer_store.close().await;
    h.blobs.blob_core(&cached).await.expect("blob core");
    assert_eq!(h.blobs.local_blocks(&cached), 1);
    h.host.tick(10 * 60 * 1000);

    // Plenty of free space (>= 2 GiB reserve): zero cache budget leaves replica blocks untouched.
    h.host.set_free_bytes(Some(10 * 1024 * 1024 * 1024));
    let untouched = h.blobs.enforce_cache_ceiling(None).await;
    assert_eq!(untouched.evicted, 0);
    assert_eq!(h.blobs.local_blocks(&cached), 1);

    // Disk drops below the 2 GiB reserve: relay evicts un-owned cached blocks and compacts before RocksDB hits ENOSPC.
    h.host.set_free_bytes(Some(512 * 1024 * 1024));
    let emergency = h.blobs.enforce_cache_ceiling(None).await;
    assert!(emergency.evicted > 0);
    assert_eq!(h.blobs.local_blocks(&cached), 0);
    assert!(!h.host.compactions().is_empty());
}
