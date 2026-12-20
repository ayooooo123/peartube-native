//! The Rust acquirer and mirror host must reproduce the app's own calls and JSON for the same scripted sources.
//!
//! The oracles are `tests/js/acquire-mirror-acquire.mjs` and `tests/js/acquire-mirror-mirror.mjs`, which run the
//! app's own `src/acquire.js` and `src/mirror.js` (from `PEARTUBE_APP`, else the sibling `../peartube`) against a
//! scripted node, an in-memory filesystem, scripted HTTP feeds and a fake `ubit`. Here the same scenarios drive fake
//! implementations of every seam; the two traces are compared as JSON.
//!
//! `tests/js/acquire-mirror-library.mjs` runs the app's mirror host on real files instead: the import folder,
//! album folders, what the owner removed, and the Soulseek provider on a scripted network. Its sessions are in
//! `tests/js/acquire-mirror-library.json`, and its trace is compared as JSON text.

#[path = "support/files.rs"]
mod files;
#[path = "support/soulseek_network.rs"]
mod network;
#[path = "support/trace.rs"]
mod trace;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use peartube_native::acquire::{
    AcquireError, AcquireOptions, Acquirer, AddJob, HttpOpen, JobFiles, JobSource, PageDownloader,
    PageOptions, PutStreamFactory, RandomSource, SourceError, SourceRequest, SourceResponse,
    SourceSpec,
};
use peartube_native::mirror::{DirEntry, FileStat, MirrorFiles};
use peartube_native::node::admission::{AppendError, Landing, NotWritable};
use peartube_native::node::api::{Announce, Entry, PutMeta, SearchOptions, SyncResult};
use peartube_native::node::{Node, PutSource};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

/// The node's error type in these tests; `AcquireError` is already `Send + Sync + 'static`.
type TestError = AcquireError;

fn js_dir() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/js"))
}

/// Run one of the scenario harnesses and return its JSON trace.
fn js_trace(script: &str) -> Value {
    let output = std::process::Command::new("node")
        .arg(js_dir().join(script))
        .output()
        .unwrap_or_else(|error| panic!("run {script}: {error}"));
    assert!(
        output.status.success(),
        "{} failed: {}",
        script,
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{script} did not print JSON: {error}"))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// A scripted `SourceResponse` body.
type BoxReader = Box<dyn AsyncRead + Send + Unpin>;

/// One `SourceResponse` body, delivered chunk by chunk so progress reports match the app's per-chunk reports.
struct BytesReader {
    chunks: VecDeque<Vec<u8>>,
}

impl BytesReader {
    fn boxed(chunks: Vec<Vec<u8>>) -> BoxReader {
        Box::new(Self {
            chunks: chunks.into(),
        })
    }
}

impl AsyncRead for BytesReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.chunks.pop_front() {
            None => std::task::Poll::Ready(Ok(())),
            Some(chunk) => {
                let take = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..take]);
                std::task::Poll::Ready(Ok(()))
            }
        }
    }
}

// ---------------------------------------------------------------- filesystem

#[derive(Default)]
struct Files {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    dirs: Mutex<BTreeSet<String>>,
    writes: Mutex<Vec<Value>>,
    temp: Mutex<u64>,
}

impl Files {
    fn new() -> Arc<Self> {
        let files = Self::default();
        files
            .dirs
            .lock()
            .unwrap()
            .extend(["/work".to_owned(), "/data".to_owned()]);
        Arc::new(files)
    }

    fn set(&self, path: &str, text: &str) {
        self.files
            .lock()
            .unwrap()
            .insert(path.to_owned(), text.as_bytes().to_vec());
    }

    fn read(&self, path: &str) -> Option<Vec<u8>> {
        self.files.lock().unwrap().get(path).cloned()
    }

    fn writes(&self) -> Vec<Value> {
        self.writes.lock().unwrap().clone()
    }

    fn children(&self, dir: &str) -> Vec<String> {
        let prefix = format!("{}/", dir.trim_end_matches('/'));
        let mut names = BTreeSet::new();
        for key in self.files.lock().unwrap().keys() {
            if let Some(rest) = key.strip_prefix(&prefix)
                && let Some(first) = rest.split('/').next()
                && !first.is_empty()
            {
                names.insert(first.to_owned());
            }
        }
        for folder in self.dirs.lock().unwrap().iter() {
            if let Some(rest) = folder.strip_prefix(&prefix)
                && let Some(first) = rest.split('/').next()
                && !first.is_empty()
            {
                names.insert(first.to_owned());
            }
        }
        names.into_iter().collect()
    }
}

impl JobFiles for Files {
    fn read_jobs(&self) -> Option<String> {
        self.read("/work/jobs.json")
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
    }

    fn write_jobs(&self, json: &str) -> Result<(), String> {
        self.writes
            .lock()
            .unwrap()
            .push(json!(["/work/jobs.json.tmp", 384]));
        self.set("/work/jobs.json.tmp", json);
        self.files
            .lock()
            .unwrap()
            .insert("/work/jobs.json".to_owned(), json.as_bytes().to_vec());
        self.files.lock().unwrap().remove("/work/jobs.json.tmp");
        Ok(())
    }

    fn clean_temp(&self) {
        self.files
            .lock()
            .unwrap()
            .retain(|key, _| !key.starts_with("/work/ubit-dl-"));
    }

    fn make_temp_dir(&self) -> Result<String, String> {
        let mut temp = self.temp.lock().unwrap();
        *temp += 1;
        let dir = format!("/work/ubit-dl-{:06}", *temp);
        self.dirs.lock().unwrap().insert(dir.clone());
        Ok(dir)
    }

    fn remove_dir(&self, path: &str) {
        self.files
            .lock()
            .unwrap()
            .retain(|key, _| !key.starts_with(&format!("{path}/")));
        self.dirs.lock().unwrap().remove(path);
    }

    fn file_size(&self, path: &str) -> Option<u64> {
        self.read(path).map(|bytes| bytes.len() as u64)
    }

    fn open_read(&self, path: &str) -> Result<Box<dyn AsyncRead + Send + Unpin>, String> {
        match self.read(path) {
            Some(bytes) => Ok(BytesReader::boxed(vec![bytes])),
            None => Err(format!("ENOENT: {path}")),
        }
    }

    fn config_dir(&self) -> Option<String> {
        Some("/work/ubit".to_owned())
    }
}

impl MirrorFiles for Files {
    fn exists(&self, path: &str) -> bool {
        self.files.lock().unwrap().contains_key(path) || self.dirs.lock().unwrap().contains(path)
    }

    fn mkdirs(&self, path: &str) {
        self.dirs.lock().unwrap().insert(path.to_owned());
    }

    fn list_entries(&self, dir: &str) -> Vec<DirEntry> {
        let base = dir.trim_end_matches('/');
        self.children(dir)
            .into_iter()
            .map(|name| {
                let full = format!("{base}/{name}");
                let below = format!("{full}/");
                let is_dir = self.dirs.lock().unwrap().contains(&full)
                    || self
                        .files
                        .lock()
                        .unwrap()
                        .keys()
                        .any(|key| key.starts_with(&below));
                DirEntry { name, is_dir }
            })
            .collect()
    }

    fn stat(&self, path: &str) -> Option<FileStat> {
        if let Some(bytes) = self.read(path) {
            return Some(FileStat {
                is_file: true,
                size: bytes.len() as u64,
                mtime_ms: 1000.5,
            });
        }
        self.dirs
            .lock()
            .unwrap()
            .contains(path)
            .then_some(FileStat {
                is_file: false,
                size: 0,
                mtime_ms: 1000.5,
            })
    }

    fn read(&self, path: &str) -> Option<String> {
        Files::read(self, path).map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
    }

    fn read_head(&self, path: &str, max: usize) -> Option<Vec<u8>> {
        Files::read(self, path).map(|bytes| bytes[..bytes.len().min(max)].to_vec())
    }

    fn write(&self, path: &str, text: &str) -> Result<(), String> {
        self.set(path, text);
        Ok(())
    }

    fn write_atomic(&self, path: &str, text: &str) -> Result<(), String> {
        self.set(path, text);
        Ok(())
    }

    fn remove_file(&self, path: &str) -> Result<bool, String> {
        Ok(self.files.lock().unwrap().remove(path).is_some())
    }

    fn remove_dir(&self, path: &str) {
        self.dirs.lock().unwrap().remove(path);
    }

    fn open_read(&self, path: &str) -> Result<Box<dyn AsyncRead + Send + Unpin>, String> {
        JobFiles::open_read(self, path)
    }
}

// ---------------------------------------------------------------- randoms

struct Random {
    uuids: AtomicU64,
    blocks: AtomicU64,
}

impl Random {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            uuids: AtomicU64::new(0),
            blocks: AtomicU64::new(0),
        })
    }
}

impl RandomSource for Random {
    fn uuid_v4(&self) -> String {
        let n = self.uuids.fetch_add(1, Ordering::SeqCst) + 1;
        format!("00000000-0000-4000-8000-{n:012}")
    }

    fn bytes(&self, len: usize) -> Vec<u8> {
        let n = self.blocks.fetch_add(1, Ordering::SeqCst) + 1;
        (0..len).map(|i| (n * 31 + i as u64) as u8).collect()
    }
}

// ---------------------------------------------------------------- HTTP

#[derive(Clone)]
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    chunks: Vec<Vec<u8>>,
}

struct Http {
    plan: Mutex<VecDeque<Reply>>,
    calls: Arc<Mutex<Vec<Value>>>,
}

impl Http {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            plan: Mutex::new(VecDeque::new()),
            calls: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn plan(&self, replies: Vec<Reply>) {
        self.plan.lock().unwrap().extend(replies);
    }

    fn calls(&self) -> Vec<Value> {
        self.calls.lock().unwrap().clone()
    }
}

fn reply(status: u16, headers: &[(&str, &str)], chunks: &[&str]) -> Reply {
    Reply {
        status,
        headers: headers
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect(),
        chunks: chunks
            .iter()
            .map(|chunk| chunk.as_bytes().to_vec())
            .collect(),
    }
}

impl HttpOpen for Http {
    fn open(
        &self,
        request: SourceRequest,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<SourceResponse, SourceError>> + Send>>
    {
        let mut headers = Map::new();
        for (key, value) in &request.headers {
            headers.insert(key.clone(), json!(value));
        }
        self.calls
            .lock()
            .unwrap()
            .push(json!({"url": request.url, "headers": headers}));
        let plan = self.plan.lock().unwrap().pop_front().unwrap_or(Reply {
            status: 500,
            headers: Vec::new(),
            chunks: Vec::new(),
        });
        Box::pin(async move {
            Ok(SourceResponse {
                status: plan.status,
                headers: plan.headers,
                url: request.url,
                body: BytesReader::boxed(plan.chunks),
            })
        })
    }
}

// ---------------------------------------------------------------- pages

struct PagePlan {
    size: Option<i64>,
    body: String,
    progress: Vec<(f64, Option<f64>)>,
}

struct Pages {
    plan: Mutex<VecDeque<PagePlan>>,
    files: Arc<Files>,
}

impl Pages {
    fn new(files: Arc<Files>) -> Arc<Self> {
        Arc::new(Self {
            plan: Mutex::new(VecDeque::new()),
            files,
        })
    }
}

impl PageDownloader for Pages {
    fn download(
        &self,
        _url: &str,
        dir: &str,
        opts: PageOptions,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<peartube_native::identify::Downloaded, AcquireError>,
                > + Send,
        >,
    > {
        let plan = self.plan.lock().unwrap().pop_front();
        let files = self.files.clone();
        let dir = dir.to_owned();
        Box::pin(async move {
            let Some(plan) = plan else {
                return Err(AcquireError::Message("Source stalled".into()));
            };
            if let Some(mut on_progress) = opts.on_progress {
                for (bytes, total) in plan.progress {
                    on_progress(peartube_native::identify::DownloadProgress {
                        bytes: peartube_native::identify::JsNumber(bytes),
                        total: total.map(peartube_native::identify::JsNumber),
                    });
                }
            }
            let path = format!("{dir}/clip.mp4");
            files.set(&path, &plan.body);
            Ok(peartube_native::identify::Downloaded {
                path,
                size: plan.size,
            })
        })
    }
}

// ---------------------------------------------------------------- put source

enum Stream {
    Job(JobSource<TestError>),
    Plain(JobSource<TestError>),
}

struct BoxedSource(Stream);

impl PutSource for BoxedSource {
    type Error = TestError;

    async fn open(
        &mut self,
        offset: u64,
        meta: &mut PutMeta,
    ) -> Result<Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        match &mut self.0 {
            Stream::Job(job) | Stream::Plain(job) => {
                Ok(Box::into_pin(job.open(offset, meta).await?))
            }
        }
    }

    fn on_data(&mut self, bytes: u64) {
        match &mut self.0 {
            Stream::Job(job) | Stream::Plain(job) => job.on_data(bytes),
        }
    }

    fn on_hash_state(&mut self, state: &[u8], bytes: u64) {
        match &mut self.0 {
            Stream::Job(job) | Stream::Plain(job) => job.on_hash_state(state, bytes),
        }
    }
}

struct Factory;

impl PutStreamFactory<FakeNode> for Factory {
    fn resumable(&self, source: JobSource<TestError>) -> BoxedSource {
        BoxedSource(Stream::Job(source))
    }

    fn reader(&self, source: JobSource<TestError>) -> BoxedSource {
        BoxedSource(Stream::Plain(source))
    }
}

// ---------------------------------------------------------------- node

#[derive(Clone, Copy, Default)]
struct PutPlan {
    start: u64,
    hash: Option<u64>,
}

type MigrationFn = Arc<dyn Fn(&str, Value) + Send + Sync>;
type ProgressFn = Arc<dyn Fn(Value) + Send + Sync>;

#[derive(Clone)]
struct FakeRechunkOptions {
    id: Option<String>,
    foreground: bool,
    limit: Option<u64>,
    on_migrate: MigrationFn,
    on_progress: ProgressFn,
}

struct FakeNode {
    calls: Arc<Mutex<Vec<Value>>>,
    account: Mutex<String>,
    put_plan: Mutex<VecDeque<PutPlan>>,
    /// Held after the source's first response (where the job's validators are saved) so a test can read
    /// `jobs.json` mid-transfer.
    put_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    entries: Mutex<Vec<Value>>,
    backfill: Mutex<SyncResult>,
    rechunk_progress: Mutex<Vec<Value>>,
    rechunk_migrate: Mutex<Vec<Value>>,
    rechunk_result: Mutex<Value>,
    rechunk_wait: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// The ids `put` refuses once it has read the file.
    refuse: Mutex<Vec<String>>,
    /// While set, every `put` waits on it once it has read its file, so the import that asked stays
    /// under way; `parked` counts them.
    held: Mutex<Option<Arc<tokio::sync::watch::Sender<bool>>>>,
    parked: std::sync::atomic::AtomicUsize,
    writable: std::sync::atomic::AtomicBool,
    /// The messages the next `append` calls fail with, in order.
    append_errors: Mutex<VecDeque<String>>,
    /// While set, `put` and `append` wait until the test settles them.
    gate: Mutex<Option<Arc<Gate>>>,
    /// While set (with a gate), every channel write is refused for now (`CHANNEL_NOT_WRITABLE`) at once and keeps
    /// running: it lands when the test settles it on the gate.
    refuse_writes: std::sync::atomic::AtomicBool,
    /// The `keepCopy` calls: `keep <first 4 of blobs> <on>`.
    kept: Mutex<Vec<String>>,
    /// While set, `append` and the next `put` behave as its mode says (library-write-stall.test.js `stallingNode`).
    stall: Mutex<Option<Arc<Stall>>>,
    /// While true, the channel backfill (`syncLocalChannel`) waits (jobs-across-restart.test.js
    /// `slowBackfill`).
    backfill_held: tokio::sync::watch::Sender<bool>,
}

/// What a stalled `append` does (library-write-stall.test.js `ctl.mode`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StallMode {
    /// Straight through.
    Pass,
    /// Waits until the test releases or fails it, or for good.
    Hold,
    /// Fails after the limit.
    Fail,
    /// Lands after the limit.
    Slow,
    /// Fails at once.
    Reject,
    /// Fails at once, then passes.
    RejectOnce,
}

/// One held write: the op it carries, and how the test settles it (`true` lands it).
struct Held {
    op: Value,
    settle: Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
}

impl Held {
    fn release(&self) {
        if let Some(settle) = self.settle.lock().unwrap().take()
            && settle.send(true).is_err()
        {
            eprintln!("the held write was dropped before it landed");
        }
    }

    fn fail(&self) {
        if let Some(settle) = self.settle.lock().unwrap().take()
            && settle.send(false).is_err()
        {
            eprintln!("the held write was dropped before it failed");
        }
    }

    fn sha256(&self) -> String {
        self.op["sha256"].as_str().unwrap_or_default().to_owned()
    }
}

/// The node as the mirror sees it in library-write-stall.test.js: every append goes to `appends`, a write that lands
/// goes to `landed` (the library), and `held` keeps each held or late-failing write.
struct Stall {
    mode: Mutex<StallMode>,
    appends: Mutex<Vec<Value>>,
    held: Mutex<Vec<Arc<Held>>>,
    landed: Mutex<Vec<Value>>,
    /// `holdNextPut`: the next put waits until the test stops it, then fails.
    next_put: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

const VAULT_LOCKED: &str = "Vault is locked";

impl Stall {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            mode: Mutex::new(StallMode::Pass),
            appends: Mutex::new(Vec::new()),
            held: Mutex::new(Vec::new()),
            landed: Mutex::new(Vec::new()),
            next_put: Mutex::new(None),
        })
    }

    fn set(&self, mode: StallMode) {
        *self.mode.lock().unwrap() = mode;
    }

    fn appends(&self) -> Vec<Value> {
        self.appends.lock().unwrap().clone()
    }

    fn held(&self) -> Vec<Arc<Held>> {
        self.held.lock().unwrap().clone()
    }

    fn landed(&self) -> usize {
        self.landed.lock().unwrap().len()
    }

    fn in_library(&self, sha256: &str) -> bool {
        self.landed
            .lock()
            .unwrap()
            .iter()
            .any(|op| op["sha256"] == sha256)
    }

    /// `holdNextPut`: answers what stops it, as the process stops mid-import.
    fn hold_next_put(&self) -> tokio::sync::oneshot::Sender<()> {
        let (stop, gate) = tokio::sync::oneshot::channel();
        *self.next_put.lock().unwrap() = Some(gate);
        stop
    }

    fn release_all(&self) {
        for held in self.held() {
            held.release();
        }
    }

    async fn append(&self, op: Value) -> Result<(), AcquireError> {
        self.appends.lock().unwrap().push(op.clone());
        let locked = || Err(AcquireError::Message(VAULT_LOCKED.to_owned()));
        let mode = {
            let mut mode = self.mode.lock().unwrap();
            let now = *mode;
            if now == StallMode::RejectOnce {
                *mode = StallMode::Pass;
            }
            now
        };
        match mode {
            StallMode::Pass => {}
            StallMode::Reject | StallMode::RejectOnce => return locked(),
            StallMode::Slow => tokio::time::sleep(Duration::from_millis(600)).await,
            StallMode::Fail => {
                self.held.lock().unwrap().push(Arc::new(Held {
                    op,
                    settle: Mutex::new(None),
                }));
                tokio::time::sleep(Duration::from_millis(600)).await;
                return locked();
            }
            StallMode::Hold => {
                let (settle, settled) = tokio::sync::oneshot::channel();
                self.held.lock().unwrap().push(Arc::new(Held {
                    op: op.clone(),
                    settle: Mutex::new(Some(settle)),
                }));
                if settled.await != Ok(true) {
                    return locked();
                }
            }
        }
        self.landed.lock().unwrap().push(op);
        Ok(())
    }
}

/// How the test settles a gated `put` or `append`.
enum Settle {
    Land,
    Fail(String),
}

/// `put` and `append` that wait until the test settles them, so each run ends where the test says
/// (acquire-announce-retry.test.js `oneSlot`). `calls` is `put <title>` / `append <op id>` in call order.
#[derive(Default)]
struct Gate {
    calls: Mutex<Vec<String>>,
    pending: Mutex<HashMap<String, tokio::sync::oneshot::Sender<Settle>>>,
}

impl Gate {
    /// Records the call now; the future ends when the test settles `key`.
    fn start(&self, key: String) -> impl Future<Output = Settle> + Send + 'static {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.calls.lock().unwrap().push(key.clone());
        self.pending.lock().unwrap().insert(key, tx);
        async move {
            rx.await
                .unwrap_or_else(|_| Settle::Fail("the test ended".to_owned()))
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn settle(&self, key: &str, how: Settle) {
        let pending = self.pending.lock().unwrap().remove(key);
        let tx = pending.unwrap_or_else(|| panic!("{key} runs: {}", self.calls().join(", ")));
        if tx.send(how).is_err() {
            eprintln!("{key} was dropped before the test settled it");
        }
    }
}

impl FakeNode {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            account: Mutex::default(),
            put_plan: Mutex::new(VecDeque::new()),
            put_gate: Mutex::new(None),
            entries: Mutex::new(Vec::new()),
            backfill: Mutex::new(SyncResult {
                backfilled: 0,
                total: 0,
            }),
            rechunk_progress: Mutex::new(Vec::new()),
            rechunk_migrate: Mutex::new(Vec::new()),
            rechunk_result: Mutex::new(
                json!({"total": 0, "migrated": 0, "deduped": 0, "remaining": 0, "migratedBytes": 0}),
            ),
            rechunk_wait: Mutex::new(None),
            refuse: Mutex::new(Vec::new()),
            held: Mutex::new(None),
            parked: std::sync::atomic::AtomicUsize::new(0),
            writable: std::sync::atomic::AtomicBool::new(true),
            append_errors: Mutex::new(VecDeque::new()),
            gate: Mutex::new(None),
            refuse_writes: std::sync::atomic::AtomicBool::new(false),
            kept: Mutex::new(Vec::new()),
            stall: Mutex::new(None),
            backfill_held: tokio::sync::watch::channel(false).0,
        })
    }

    fn push(&self, call: Value) {
        self.calls.lock().unwrap().push(call);
    }
}

struct NoSwarm;

impl peartube_native::node::api::Swarm for NoSwarm {
    type Error = TestError;

    async fn suspend(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn resume(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn on_update(&self, _callback: Arc<dyn Fn() + Send + Sync>) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| ())
    }
}

static SWARM: NoSwarm = NoSwarm;

/// The fake has no store to suspend.
struct NoStore;

impl peartube_native::node::api::StoreSuspension for NoStore {
    fn suspend(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn resume(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn close(&self) {}
}

impl Node for FakeNode {
    type Error = TestError;
    type Store = ();
    type Core = ();
    type Channel = ();
    type Swarm = NoSwarm;
    type Dht = ();
    type Connection = ();
    type ConnectionSubscription = ();
    type Lan = ();
    type BlobServer = ();
    type PutSource = BoxedSource;
    type RechunkOptions = FakeRechunkOptions;

    fn store(&self) -> &Self::Store {
        &()
    }
    fn channel(&self) -> &Self::Channel {
        &()
    }
    fn swarm(&self) -> &Self::Swarm {
        &SWARM
    }
    fn store_suspension(&self) -> Arc<dyn peartube_native::node::api::StoreSuspension> {
        Arc::new(NoStore)
    }
    fn dht(&self) -> &Self::Dht {
        &()
    }
    fn blob_server(&self) -> &Self::BlobServer {
        &()
    }
    fn private_routing(&self) -> bool {
        false
    }
    fn bootstrap(&self) -> Option<Value> {
        None
    }
    fn relay_through(&self) -> Option<Value> {
        None
    }
    fn peer_key(&self) -> String {
        String::new()
    }
    fn account_key(&self) -> String {
        self.account.lock().unwrap().clone()
    }
    fn closing(&self) -> bool {
        false
    }
    fn peer_connections(&self) -> Vec<Self::Connection> {
        Vec::new()
    }
    fn on_connection(
        &self,
        _callback: Box<dyn Fn(Self::Connection) + Send + Sync>,
    ) -> Self::ConnectionSubscription {
    }
    fn onchange(&self) -> tokio::sync::watch::Receiver<u64> {
        tokio::sync::watch::channel(0).1
    }

    async fn find_entry(&self, _key: &str) -> Result<Option<Value>, Self::Error> {
        Ok(None)
    }

    async fn blob_core(&self, _key: &str) -> Result<Self::Core, Self::Error> {
        unimplemented!("replication is out of scope")
    }

    async fn seedable_cores(
        &self,
        _include_cached: bool,
    ) -> Result<Vec<peartube_native::node::api::SeedableCore>, Self::Error> {
        unimplemented!("hiverelay owns seeding")
    }

    async fn has_lan(&self) -> bool {
        false
    }

    async fn lan_endpoint(&self) -> Option<peartube_native::node::api::LanEndpoint> {
        None
    }

    async fn dial_lan_peer(&self, _endpoint: peartube_native::node::api::LanEndpoint) {}

    async fn join_peer(&self, _key: &str, _lan_first: bool) {}

    async fn evict_behind(
        &self,
        _blobs: &str,
        _blob: peartube_native::node::api::Blob,
        _options: Value,
    ) -> Result<u64, Self::Error> {
        Ok(0)
    }

    async fn refresh_block_count(&self, _core: &Self::Core) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn search(
        &self,
        id: Option<&str>,
        _options: SearchOptions,
    ) -> Result<Vec<Entry>, Self::Error> {
        self.push(json!({"method": "search", "id": id}));
        let entries = self.entries.lock().unwrap().clone();
        Ok(entries
            .iter()
            .filter(|entry| id.is_none_or(|id| entry.get("id").and_then(Value::as_str) == Some(id)))
            .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
            .collect())
    }

    async fn put(
        &self,
        mut meta: PutMeta,
        mut source: BoxedSource,
    ) -> Result<Announce, Self::Error> {
        let stall = self.stall.lock().unwrap().clone();
        let next_put = stall.and_then(|stall| stall.next_put.lock().unwrap().take());
        if let Some(gate) = next_put {
            if gate.await.is_err() {
                eprintln!("the stall gate was dropped without a stop");
            }
            return Err(AcquireError::Message("the process stopped".to_owned()));
        }
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate
            && let Settle::Fail(message) = gate.start(format!("put {}", meta.title)).await
        {
            return Err(AcquireError::Message(message));
        }
        let plan = self
            .put_plan
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_default();
        let is_job = matches!(source.0, Stream::Job(_));
        // The app records the put before touching the source, so an open failure still leaves the call.
        let meta_before = serde_json::to_value(&meta)
            .map_err(|error| AcquireError::Message(error.to_string()))?;
        self.push(json!({
            "method": "put",
            "meta": meta_before,
            "start": if is_job { json!(plan.start) } else { Value::Null },
            "progress": [],
        }));
        let index = self.calls.lock().unwrap().len() - 1;
        if let Some(hash) = plan.hash {
            source.on_hash_state(b"checkpoint", hash);
        }
        let mut reader = source.open(plan.start, &mut meta).await?;
        let gate = self.put_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            let _permit = gate.acquire().await;
        }
        let mut bytes = Vec::new();
        let mut progress = Vec::new();
        let mut chunk = vec![0u8; 65536];
        loop {
            let read = reader
                .read(&mut chunk)
                .await
                .map_err(|error| AcquireError::Message(error.to_string()))?;
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..read]);
            let total = bytes.len() as u64 + if is_job { plan.start } else { 0 };
            source.on_data(total);
            progress.push(json!(total));
            self.calls.lock().unwrap()[index]["progress"] = Value::Array(progress.clone());
        }
        let meta = serde_json::to_value(&meta)
            .map_err(|error| AcquireError::Message(error.to_string()))?;
        self.calls.lock().unwrap()[index]["meta"] = meta.clone();
        let hold = self
            .held
            .lock()
            .unwrap()
            .as_ref()
            .map(|free| free.subscribe());
        if let Some(mut free) = hold {
            self.parked.fetch_add(1, Ordering::SeqCst);
            let _ = free.wait_for(|free| *free).await;
            self.parked.fetch_sub(1, Ordering::SeqCst);
        }
        let id = meta["id"].as_str().unwrap_or_default();
        if self
            .refuse
            .lock()
            .unwrap()
            .iter()
            .any(|refused| refused == id)
        {
            return Err(AcquireError::Message(format!("refused {id}")));
        }
        let announce = announce_for_json(&meta, &bytes);
        serde_json::from_value(announce).map_err(|error| AcquireError::Message(error.to_string()))
    }

    async fn drop_store(&self, name: &str) -> Result<(), Self::Error> {
        self.push(json!({"method": "dropStore", "name": name}));
        Ok(())
    }

    async fn append(&self, op: Value) -> Result<(), Self::Error> {
        let stall = self.stall.lock().unwrap().clone();
        if let Some(stall) = stall {
            return stall.append(op).await;
        }
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            let key = format!("append {}", op["id"].as_str().unwrap_or_default());
            return match gate.start(key).await {
                Settle::Land => Ok(()),
                Settle::Fail(message) => Err(AcquireError::Message(message)),
            };
        }
        self.push(json!({"method": "append", "op": op}));
        match self.append_errors.lock().unwrap().pop_front() {
            Some(message) => Err(AcquireError::Message(message)),
            None => Ok(()),
        }
    }

    async fn append_within(
        &self,
        op: Value,
        _unadmitted_wait: Duration,
    ) -> Result<(), AppendError> {
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate.filter(|_| self.refuse_writes.load(Ordering::SeqCst)) {
            let landed = gate.start(format!("append {}", op["id"].as_str().unwrap_or_default()));
            let landing: Landing = async move {
                match landed.await {
                    Settle::Land => Ok(()),
                    Settle::Fail(message) => Err(message),
                }
            }
            .boxed()
            .shared();
            return Err(AppendError::NotWritable(NotWritable { landing }));
        }
        self.append(op)
            .await
            .map_err(|error| AppendError::Failed(error.to_string()))
    }

    fn keep_copy(&self, blobs: &str, on: bool) {
        let head: String = blobs.chars().take(4).collect();
        self.kept.lock().unwrap().push(format!("keep {head} {on}"));
    }

    async fn publish(
        &self,
        _meta: PutMeta,
        _source: Self::PutSource,
    ) -> Result<peartube_native::node::api::Published, Self::Error> {
        unimplemented!("the mirror host publishes through append")
    }

    async fn publish_channel(
        &self,
        _meta_or_op: Value,
        _source: Option<Self::PutSource>,
    ) -> Result<peartube_native::node::api::Published, Self::Error> {
        unimplemented!("the mirror host publishes through append")
    }

    async fn remove(&self, _key: &str) -> Result<(), Self::Error> {
        unimplemented!("the mirror host does not remove entries")
    }

    async fn publish_source(&self, source_key: &str, title: &str) -> Result<Value, Self::Error> {
        self.push(json!({"method": "publishSource", "sourceKey": source_key, "title": title}));
        Ok(json!({"type": "source", "sourceKey": source_key, "kind": "channel", "title": title}))
    }

    async fn sync_local_channel(&self) -> Result<SyncResult, Self::Error> {
        self.push(json!({"method": "syncLocalChannel"}));
        let mut held = self.backfill_held.subscribe();
        held.wait_for(|held| !*held)
            .await
            .expect("the node keeps the backfill hold");
        Ok(self.backfill.lock().unwrap().clone())
    }

    async fn rechunk_legacy_blobs(
        &self,
        options: Self::RechunkOptions,
    ) -> Result<peartube_native::node::api::RechunkResult, Self::Error> {
        self.push(json!({
            "method": "rechunk",
            "id": options.id,
            "foreground": options.foreground,
            "limit": options.limit,
        }));
        for update in self.rechunk_progress.lock().unwrap().clone() {
            (options.on_progress)(update);
        }
        for target in self.rechunk_migrate.lock().unwrap().clone() {
            let old = target
                .get("old")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            (options.on_migrate)(&old, target.get("target").cloned().unwrap_or(Value::Null));
        }
        let wait = self.rechunk_wait.lock().unwrap().clone();
        if let Some(notify) = wait {
            notify.notified().await;
        }
        serde_json::from_value(self.rechunk_result.lock().unwrap().clone())
            .map_err(|error| AcquireError::Message(error.to_string()))
    }

    async fn unpublish_source(&self, _key: &str) -> Result<Value, Self::Error> {
        unimplemented!("the mirror host does not unpublish")
    }

    async fn published_sources(
        &self,
    ) -> Result<Vec<peartube_native::node::api::PublishedSource>, Self::Error> {
        Ok(Vec::new())
    }

    async fn add_source(
        &self,
        _spec: peartube_native::node::api::SourceSpec,
        _wake: bool,
    ) -> Result<peartube_native::node::api::Source, Self::Error> {
        unimplemented!("feeding sources is the http server's job")
    }

    async fn remove_source(
        &self,
        _key: &str,
    ) -> Result<peartube_native::node::api::Removed, Self::Error> {
        unimplemented!("feeding sources is the http server's job")
    }

    async fn list_sources(&self) -> Vec<peartube_native::node::api::Source> {
        Vec::new()
    }

    async fn focus_source(&self, _key: &str) -> Result<bool, Self::Error> {
        Ok(false)
    }

    async fn set_player_active(&self, _active: bool) -> peartube_native::node::api::OkResult {
        peartube_native::node::api::OkResult { ok: true }
    }

    async fn active_source_count(&self) -> usize {
        0
    }

    async fn overlay_topic_count(&self) -> usize {
        0
    }

    async fn discovered_sources(
        &self,
    ) -> Result<Vec<peartube_native::node::api::DiscoveredSource>, Self::Error> {
        Ok(Vec::new())
    }

    async fn open_uri(
        &self,
        _uri: &str,
        _join_source: bool,
    ) -> Result<peartube_native::node::api::OpenUri, Self::Error> {
        unimplemented!("the mirror host does not play media")
    }

    async fn warm(&self, entry: &Value) -> Result<(), Self::Error> {
        self.push(json!({"method": "warm", "entry": entry}));
        Ok(())
    }

    async fn identity(
        &self,
        _reveal_mnemonic: bool,
    ) -> Result<peartube_native::node::api::Identity, Self::Error> {
        unimplemented!("the mirror host does not read identities")
    }

    async fn grant_writer(
        &self,
        _writer: &str,
        _role: &str,
        _alias: &str,
    ) -> Result<peartube_native::node::api::Grant, Self::Error> {
        unimplemented!("the mirror host does not manage writers")
    }

    async fn revoke_writer(
        &self,
        _writer: &str,
        _purge_entries: bool,
    ) -> Result<peartube_native::node::api::Revoke, Self::Error> {
        unimplemented!("the mirror host does not manage writers")
    }

    async fn claim_with_seed(
        &self,
        _master_seed: &str,
        _alias: &str,
    ) -> Result<peartube_native::node::api::Claim, Self::Error> {
        unimplemented!("the mirror host does not claim")
    }

    async fn rename_writer(
        &self,
        _writer: &str,
        _name: &str,
    ) -> Result<peartube_native::node::api::Rename, Self::Error> {
        unimplemented!("the mirror host does not manage writers")
    }

    async fn claim_with_mnemonic(
        &self,
        _mnemonic: &str,
        _alias: &str,
    ) -> Result<peartube_native::node::api::Claim, Self::Error> {
        unimplemented!("the mirror host does not claim")
    }

    async fn rotate_epoch(&self) -> Result<peartube_native::node::api::Epoch, Self::Error> {
        unimplemented!("the mirror host does not rotate epochs")
    }

    async fn set_allowed_peers(&self, _peers: Option<Vec<String>>) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn clear_cache(
        &self,
        _key: Option<&str>,
        _keep_blobs_hex: Option<&str>,
    ) -> Result<peartube_native::node::api::CacheCleared, Self::Error> {
        Ok(peartube_native::node::api::CacheCleared {
            cleared_bytes: 0,
            reclaimed_bytes: 0,
        })
    }

    async fn set_cache_max_bytes(&self, bytes: f64) -> u64 {
        bytes as u64
    }

    async fn enforce_cache_ceiling(
        &self,
        _keep_hex: Option<&str>,
    ) -> Result<peartube_native::node::api::CacheCeiling, Self::Error> {
        Ok(peartube_native::node::api::CacheCeiling {
            evicted: 0,
            cached_bytes: 0,
        })
    }

    async fn gc_storage(
        &self,
        _full: bool,
        _streaming: bool,
    ) -> Result<peartube_native::node::api::StorageGc, Self::Error> {
        self.push(json!({"method": "gcStorage"}));
        Ok(peartube_native::node::api::StorageGc {
            before_bytes: 0,
            after_bytes: 0,
            reclaimed_bytes: 0,
        })
    }

    async fn status(&self) -> peartube_native::node::api::Status {
        let route = || peartube_native::node::api::Route {
            peers: 0,
            rx_bytes: 0,
            tx_bytes: 0,
            down_bps: serde_json::Number::from(0),
            up_bps: serde_json::Number::from(0),
        };
        peartube_native::node::api::Status {
            guest: false,
            tracker: String::new(),
            channel: String::new(),
            writer: String::new(),
            writable: self.writable.load(Ordering::SeqCst),
            blobs: String::new(),
            blob_bytes: 0,
            cached_bytes: 0,
            pinned_bytes: None,
            cache_max_bytes: 0,
            peers: 0,
            lan_peers: 0,
            down_bps: serde_json::Number::from(0),
            up_bps: serde_json::Number::from(0),
            rx_bytes: 0,
            tx_bytes: 0,
            routes: peartube_native::node::api::Routes {
                private: route(),
                public: route(),
                lan: route(),
            },
            inflight_blocks: 0,
            rtt: serde_json::Number::from(0),
            retransmits: 0,
            sources: Vec::new(),
            reciprocity: peartube_native::node::api::Reciprocity {
                tier: "leecher".into(),
                seeded_bytes: 0,
                contributing_peers: 0,
                ratio: serde_json::Number::from(0),
                inflight_max: 0,
            },
        }
    }

    async fn stream_url(&self, _entry: &Announce) -> String {
        String::new()
    }

    async fn http_viewing(&self) -> bool {
        false
    }

    async fn mark_bulk_peer(&self, _key: &str, _on: bool) {}

    async fn is_source_peer(&self, _key: &str) -> bool {
        false
    }

    async fn set_lan(&self, _lan: Option<Self::Lan>) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn lan_stats(&self) -> Option<Value> {
        None
    }

    async fn close(&self) -> Result<(), Self::Error> {
        Ok(())
    }
}

fn announce_for_json(meta: &Value, bytes: &[u8]) -> Value {
    let id = meta.get("id").and_then(Value::as_str).unwrap_or_default();
    let title = meta
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let size = bytes.len() as u64;
    json!({
        "type": "announce",
        "id": id,
        "title": title,
        "size": size,
        "sha256": sha256_hex(bytes),
        "blobs": format!("blobs:{}", &sha256_hex(id.as_bytes())[..8]),
        "blob": {
            "blockOffset": 0,
            "blockLength": 1.max(size.div_ceil(65536)),
            "byteOffset": 0,
            "byteLength": size,
        },
    })
}

// ---------------------------------------------------------------- acquire scenarios

const NOW: u64 = 1_700_000_000_000;

struct Harness {
    node: Arc<FakeNode>,
    files: Arc<Files>,
    http: Arc<Http>,
    pages: Arc<Pages>,
    acquirer: Option<Acquirer<FakeNode>>,
    done: Arc<Mutex<Vec<Value>>>,
}

impl Harness {
    fn new(path: AcquirePath) -> Self {
        Self::with_jobs(path, None)
    }

    fn with_jobs(path: AcquirePath, jobs: Option<Value>) -> Self {
        Self::with_options(path, jobs, |_, _| ())
    }

    /// `with_jobs`, with the node and the options set up by `configure` before the acquirer starts.
    fn with_options(
        path: AcquirePath,
        jobs: Option<Value>,
        configure: impl FnOnce(&FakeNode, &mut AcquireOptions),
    ) -> Self {
        let node = FakeNode::new();
        let files = Files::new();
        if let Some(jobs) = jobs {
            files.set("/work/jobs.json", &jobs.to_string());
        }
        let http = Http::new();
        let random = Random::new();
        let pages = Pages::new(files.clone());
        let done = Arc::new(Mutex::new(Vec::new()));
        let done_sink = done.clone();
        let mut opts = AcquireOptions {
            concurrency: path.concurrency(),
            retry_delay: Duration::ZERO,
            ubit_config_dir: Some("/work/ubit".to_owned()),
            now_ms: Arc::new(|| NOW),
            on_done: Some(Arc::new(move |job, op| {
                done_sink
                    .lock()
                    .unwrap()
                    .push(json!({"method": "onDone", "job": job, "op": op}));
            })),
            ..AcquireOptions::default()
        };
        configure(&node, &mut opts);
        let acquirer = Acquirer::new(
            node.clone(),
            files.clone(),
            pages.clone(),
            http.clone(),
            Arc::new(Factory),
            random.clone(),
            opts,
        );
        Self {
            node,
            files,
            http,
            pages,
            acquirer: Some(acquirer),
            done,
        }
    }

    fn trace(&self) -> Value {
        let acquirer = self.acquirer.as_ref().unwrap();
        let mut calls = self.node.calls.lock().unwrap().clone();
        calls.extend(self.done.lock().unwrap().clone());
        let saved = self
            .files
            .read("/work/jobs.json")
            .map(|bytes| serde_json::from_slice::<Value>(&bytes).unwrap())
            .unwrap_or(Value::Array(Vec::new()));
        json!({
            "calls": calls,
            "list": acquirer.list(),
            "saved": saved,
            "modes": self.files.writes(),
            "http": self.http.calls(),
        })
    }
}

fn add_film(harness: &Harness, id: &str, title: &str, url: &str, headers: &[(&str, &str)]) {
    let acquirer = harness.acquirer.as_ref().unwrap();
    acquirer
        .add(AddJob {
            id: id.to_owned(),
            title: title.to_owned(),
            source: SourceSpec {
                url: url.to_owned(),
                headers: headers
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                    .collect(),
                page: false,
                audio: false,
                private: false,
            },
            channel: None,
            private: false,
            plugin: None,
            existing: None,
            music: None,
        })
        .unwrap();
}

async fn settle(harness: &Harness) {
    harness.acquirer.as_ref().unwrap().wait_idle().await;
}

#[tokio::test]
async fn acquirer_matches_the_app() {
    let oracle = js_trace("acquire-mirror-acquire.mjs");
    let mut traces = Map::new();

    {
        let harness = Harness::new(AcquirePath::Acquirer);
        harness.http.plan(vec![reply(
            200,
            &[
                ("content-length", "7"),
                ("etag", "\"strong\""),
                ("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT"),
            ],
            &["abc", "defg"],
        )]);
        harness.node.put_plan.lock().unwrap().push_back(PutPlan {
            start: 0,
            hash: Some(3),
        });
        add_film(
            &harness,
            "imdb:tt1234567",
            "Film",
            "http://source.test/film.mp4",
            &[("authorization", "Bearer secret")],
        );
        settle(&harness).await;
        traces.insert("download".into(), harness.trace());
    }

    {
        let harness = Harness::with_jobs(
            AcquirePath::Acquirer,
            Some(json!([{
                "jobId": "aaaaaaaa-0000-4000-8000-000000000001",
                "id": "imdb:tt1234567",
                "title": "Film",
                "plugin": "http-acquire",
                "channel": false,
                "private": false,
                "status": "running",
                "created": NOW,
                "store": "video:resume",
                "source": {"url": "http://source.test/film.mp4", "headers": {}, "page": false},
                "total": 10,
                "bytes": 4,
                "etag": "\"v1\"",
                "lastModified": null,
                "hashState": null,
                "hashBytes": 0
            }])),
        );
        harness.http.plan(vec![reply(
            206,
            &[("content-range", "bytes 4-9/10"), ("etag", "\"v1\"")],
            &["ghij", "kl"],
        )]);
        harness.node.put_plan.lock().unwrap().push_back(PutPlan {
            start: 4,
            hash: None,
        });
        settle(&harness).await;
        traces.insert("resume".into(), harness.trace());
    }

    {
        let harness = Harness::new(AcquirePath::Acquirer);
        harness.http.plan(vec![reply(404, &[], &[])]);
        add_film(
            &harness,
            "imdb:tt7654321",
            "Gone",
            "http://source.test/gone.mp4",
            &[],
        );
        settle(&harness).await;
        traces.insert("terminal".into(), harness.trace());
    }

    {
        let harness = Harness::new(AcquirePath::Acquirer);
        harness.http.plan(vec![
            reply(302, &[("location", "http://cdn.test/film.mp4")], &[]),
            reply(200, &[("content-length", "3")], &["xyz"]),
        ]);
        add_film(
            &harness,
            "imdb:tt1111111",
            "Moved",
            "http://source.test/film.mp4",
            &[("authorization", "Bearer secret"), ("cookie", "a=b")],
        );
        settle(&harness).await;
        traces.insert("redirect".into(), harness.trace());
    }

    {
        let harness = Harness::new(AcquirePath::Acquirer);
        harness.pages.plan.lock().unwrap().push_back(PagePlan {
            size: Some(7),
            body: "page-7".to_owned(),
            progress: vec![(3.0, Some(7.0))],
        });
        harness
            .acquirer
            .as_ref()
            .unwrap()
            .add(AddJob {
                id: "imdb:tt2222222".to_owned(),
                title: "Page".to_owned(),
                source: SourceSpec {
                    url: "http://page.test/watch/2".to_owned(),
                    headers: Vec::new(),
                    page: true,
                    audio: false,
                    private: false,
                },
                channel: None,
                private: false,
                plugin: None,
                existing: None,
                music: None,
            })
            .unwrap();
        settle(&harness).await;
        traces.insert("page".into(), harness.trace());
    }

    {
        let harness = Harness::with_jobs(
            AcquirePath::Acquirer,
            Some(json!([{
                "jobId": "bbbbbbbb-0000-4000-8000-000000000002",
                "id": "imdb:tt3333333",
                "title": "Done",
                "plugin": "http-acquire",
                "channel": false,
                "private": false,
                "status": "done",
                "created": NOW,
                "store": "video:done",
                "source": null,
                "total": 4,
                "bytes": 4,
                "announce": {"type": "announce", "id": "imdb:tt3333333", "title": "Done", "size": 4, "sha256": "a".repeat(64), "blobs": "AAAA", "blob": {"blockOffset": 5, "blockLength": 1, "byteOffset": 0, "byteLength": 4}},
                "size": 4,
                "sha256": "a".repeat(64),
                "hashState": null,
                "hashBytes": 0
            }])),
        );
        settle(&harness).await;
        let acquirer = harness.acquirer.as_ref().unwrap();
        harness.node.push(json!({
            "method": "repoint",
            "updated": acquirer.repoint_blob(
                "AAAA:5",
                &json!({"blobs": "BBBB", "blob": {"blockOffset": 7, "blockLength": 1, "byteOffset": 0, "byteLength": 4}}),
            ),
        }));
        harness.node.push(json!({
            "method": "cancel",
            "result": acquirer.cancel("bbbbbbbb-0000-4000-8000-000000000002"),
        }));
        harness
            .node
            .push(json!({"method": "cancel", "result": acquirer.cancel("nope")}));
        harness.node.push(json!({
            "method": "get",
            "result": acquirer.get("bbbbbbbb-0000-4000-8000-000000000002"),
        }));
        traces.insert("cancel".into(), harness.trace());
    }

    // A failed announce waits (15 s for a locked vault, else 3 s) and `kick` ends the wait. The saved
    // `retryAt` is from an earlier process: the reload drops it, or the job would not run at startup.
    {
        let harness = Harness::with_jobs(
            AcquirePath::Acquirer,
            Some(json!([{
                "jobId": "dddddddd-0000-4000-8000-000000000003",
                "id": "imdb:tt5555555",
                "title": "Held",
                "plugin": "http-acquire",
                "channel": false,
                "private": false,
                "status": "announcing",
                "created": NOW,
                "store": "video:held",
                "source": null,
                "total": 4,
                "bytes": 4,
                "announce": {"type": "announce", "id": "imdb:tt5555555", "title": "Held", "size": 4, "sha256": "b".repeat(64), "blobs": "CCCC", "blob": {"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4}},
                "hashState": null,
                "hashBytes": 0,
                "retryAt": NOW + 60_000
            }])),
        );
        // The acquirer started the job, but its task cannot run before this test function waits.
        harness.node.append_errors.lock().unwrap().extend([
            "Vault is locked".to_owned(),
            "Channel is not writable".to_owned(),
        ]);
        let acquirer = harness.acquirer.as_ref().unwrap();
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(10), settle(&harness))
                .await
                .expect("the failed announce ends its run");
            harness
                .node
                .push(json!({"method": "list", "result": acquirer.list()}));
            harness
                .node
                .push(json!({"method": "saved", "result": saved_jobs(&harness)}));
            acquirer.kick();
        }
        tokio::time::timeout(Duration::from_secs(10), settle(&harness))
            .await
            .expect("the announce passes after the second kick");
        traces.insert("announce-retry".into(), harness.trace());
    }

    compare(&Value::Object(traces), &oracle);
}

// ---------------------------------------------------------------- restore, durability, cancellation

async fn until(mut check: impl FnMut() -> bool) {
    for _ in 0..100_000 {
        if check() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

fn saved_jobs(harness: &Harness) -> Vec<Value> {
    harness
        .files
        .read("/work/jobs.json")
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
}

fn seeded_job(job_id: &str, status: &str, store: &str, private: bool) -> Value {
    json!({
        "jobId": job_id,
        "id": "imdb:tt4444444",
        "title": "Seeded",
        "plugin": "http-acquire",
        "channel": false,
        "private": private,
        "status": status,
        "created": NOW,
        "store": store,
        "source": {"url": "http://source.test/film.mp4", "headers": {}, "page": false},
        "total": 10,
        "bytes": 4,
        "etag": "\"v1\"",
        "lastModified": null,
        "hashState": null,
        "hashBytes": 0
    })
}

/// A job left `announcing` (its announce saved, its source dropped) re-appends and finishes instead of reading
/// through the missing source.
#[tokio::test]
async fn an_announcing_job_restores_and_finishes() {
    let announce = json!({
        "type": "announce", "id": "imdb:tt4444444", "title": "Seeded", "size": 4,
        "sha256": "a".repeat(64), "blobs": "AAAA",
        "blob": {"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4}
    });
    let mut job = seeded_job(
        "cccccccc-0000-4000-8000-000000000003",
        "announcing",
        "video:announced",
        false,
    );
    job["source"] = Value::Null;
    job["announce"] = announce.clone();
    let harness = Harness::with_jobs(AcquirePath::Acquirer, Some(json!([job])));
    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("an announcing job must not block startup");

    let trace = harness.trace();
    let calls = trace["calls"].as_array().expect("calls");
    let appends: Vec<&Value> = calls
        .iter()
        .filter(|call| call["method"] == "append")
        .collect();
    assert_eq!(appends.len(), 1, "the saved announce is appended once");
    assert_eq!(appends[0]["op"], announce);
    assert!(
        calls.iter().all(|call| call["method"] != "put"),
        "no source is read"
    );
    assert!(trace["http"].as_array().expect("http").is_empty());
    assert_eq!(trace["list"][0]["status"], "done");
    assert_eq!(trace["saved"][0]["status"], "done");
    assert_eq!(trace["saved"][0]["sha256"], "a".repeat(64));
    assert_eq!(trace["saved"][0]["hashState"], Value::Null);
    assert_eq!(trace["saved"][0]["hashBytes"], 0);
}

/// A reloaded `announcing` job starts with `retryAt` 0 (app #734). The backoff timer that wrote the old value
/// ended with its process, and the app's `next()` hides an announcing job while `retryAt` is in the future.
#[tokio::test]
async fn a_reloaded_announcing_job_drops_the_old_backoff() {
    let announce = json!({
        "type": "announce", "id": "imdb:tt4444444", "title": "Seeded", "size": 4,
        "sha256": "a".repeat(64), "blobs": "AAAA",
        "blob": {"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4}
    });
    let stale = NOW + 60_000;
    // Saved as `announcing`, its source already dropped.
    let mut announcing = seeded_job(
        "cccccccc-0000-4000-8000-000000000005",
        "announcing",
        "video:announced",
        false,
    );
    announcing["source"] = Value::Null;
    announcing["announce"] = announce.clone();
    announcing["retryAt"] = json!(stale);
    // Saved as `running` with a durable announce: the reload makes it `announcing`.
    let mut interrupted = seeded_job(
        "cccccccc-0000-4000-8000-000000000006",
        "running",
        "video:interrupted",
        false,
    );
    interrupted["announce"] = announce;
    interrupted["retryAt"] = json!(stale);
    let harness = Harness::with_jobs(
        AcquirePath::Acquirer,
        Some(json!([announcing, interrupted])),
    );

    // No await yet: this is the state the reload left, before a job ran to `done`.
    let listed = harness.acquirer.as_ref().unwrap().list();
    assert_eq!(listed.len(), 2);
    for job in &listed {
        assert_eq!(job["status"], "announcing", "{job}");
        assert_eq!(job["retryAt"], 0, "{job}");
    }
    let saved = saved_jobs(&harness);
    assert_eq!(saved.len(), 2);
    for job in &saved {
        assert_eq!(job["retryAt"], 0, "{job}");
    }

    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("both announces finish");
    let trace = harness.trace();
    assert_eq!(trace["list"][0]["status"], "done");
    assert_eq!(trace["list"][1]["status"], "done");
}

/// A job with neither an announce nor a source can never run: it fails, drops its half-written core and does
/// not leave the acquirer waiting on it.
#[tokio::test]
async fn a_job_with_no_source_and_no_announce_fails_instead_of_hanging() {
    let mut job = seeded_job(
        "cccccccc-0000-4000-8000-000000000004",
        "running",
        "video:orphan",
        false,
    );
    job["source"] = Value::Null;
    let harness = Harness::with_jobs(AcquirePath::Acquirer, Some(json!([job])));
    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("a sourceless job must not leave the acquirer busy");

    let trace = harness.trace();
    let calls = trace["calls"].as_array().expect("calls");
    assert!(
        calls
            .iter()
            .any(|call| call["method"] == "dropStore" && call["name"] == "video:orphan"),
        "the dead job's core is dropped: {calls:?}"
    );
    assert_eq!(trace["list"][0]["status"], "failed");
    assert!(trace["list"][0]["error"].is_string());
    assert!(calls.iter().all(|call| call["method"] != "put"));
}

/// The first response's size and validators are in `jobs.json` before the transfer ends, so a crash resumes
/// with the range and validators the source already answered with.
#[tokio::test]
async fn the_first_response_size_and_validators_are_durable_at_once() {
    let harness = Harness::new(AcquirePath::Acquirer);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *harness.node.put_gate.lock().unwrap() = Some(gate.clone());
    harness.http.plan(vec![reply(
        200,
        &[
            ("content-length", "7"),
            ("etag", "\"strong\""),
            ("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT"),
        ],
        &["abc", "defg"],
    )]);
    add_film(
        &harness,
        "imdb:tt5555555",
        "Film",
        "http://source.test/film.mp4",
        &[],
    );
    until(|| {
        saved_jobs(&harness)
            .first()
            .and_then(|job| job.get("etag"))
            .is_some_and(|etag| etag.as_str() == Some("\"strong\""))
    })
    .await;
    let saved = saved_jobs(&harness);
    assert_eq!(saved[0]["total"], 7, "size persisted before the body");
    assert_eq!(saved[0]["etag"], "\"strong\"");
    assert_eq!(saved[0]["lastModified"], "Wed, 01 Jan 2025 00:00:00 GMT");
    gate.add_permits(1);
    settle(&harness).await;
    assert_eq!(harness.trace()["list"][0]["status"], "done");
}

/// A private job written before per-job keys existed gets one before its first attempt, and no key or
/// checkpoint shows in the public job view.
#[tokio::test]
async fn a_legacy_private_job_gets_a_key_before_its_first_attempt() {
    let harness = Harness::with_jobs(
        AcquirePath::Acquirer,
        Some(json!([seeded_job(
            "cccccccc-0000-4000-8000-000000000005",
            "queued",
            "video:legacy-private",
            true
        )])),
    );
    harness
        .http
        .plan(vec![reply(200, &[("content-length", "3")], &["abc"])]);
    settle(&harness).await;

    let trace = harness.trace();
    let calls = trace["calls"].as_array().expect("calls");
    let put = calls
        .iter()
        .find(|call| call["method"] == "put")
        .expect("put was called");
    let key = put["meta"]["storeKey"]
        .as_str()
        .expect("the private put carries a per-job key");
    assert_eq!(key.len(), 64);
    assert!(key.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(trace["saved"][0]["storeKey"], key, "the key is durable");
    let public = &trace["list"][0];
    for field in [
        "storeKey",
        "etag",
        "lastModified",
        "hashState",
        "hashBytes",
        "source",
        "announce",
    ] {
        assert!(public.get(field).is_none(), "{field} leaks: {public}");
    }
}

/// Cancelling a job that is not running drops its half-written core; a running one drops it in its own
/// failure path.
#[tokio::test]
async fn cancelling_a_queued_job_drops_its_core() {
    let harness = Harness::new(AcquirePath::Acquirer);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *harness.node.put_gate.lock().unwrap() = Some(gate.clone());
    harness
        .http
        .plan(vec![reply(200, &[("content-length", "3")], &["abc"])]);
    add_film(
        &harness,
        "imdb:tt6666666",
        "Busy",
        "http://source.test/busy.mp4",
        &[],
    );
    until(|| {
        harness
            .node
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "put")
    })
    .await;
    let queued = harness
        .acquirer
        .as_ref()
        .unwrap()
        .add(AddJob {
            id: "imdb:tt7777777".into(),
            title: "Waiting".into(),
            source: SourceSpec {
                url: "http://source.test/waiting.mp4".into(),
                headers: Vec::new(),
                page: false,
                audio: false,
                private: false,
            },
            channel: None,
            private: false,
            plugin: None,
            existing: None,
            music: None,
        })
        .expect("add");
    let store = queued["store"].as_str().expect("store").to_owned();
    let cancelled = harness
        .acquirer
        .as_ref()
        .unwrap()
        .cancel(queued["jobId"].as_str().expect("jobId"))
        .expect("queued job");
    assert_eq!(cancelled["status"], "cancelled");
    until(|| {
        harness
            .node
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "dropStore" && call["name"] == store.as_str())
    })
    .await;
    gate.add_permits(1);
    settle(&harness).await;
}

/// A dismissed dead-lettered job takes its half-written core with it.
#[tokio::test]
async fn cancelling_a_failed_job_drops_its_core() {
    let mut job = seeded_job(
        "cccccccc-0000-4000-8000-000000000006",
        "failed",
        "video:deadtail",
        false,
    );
    job["source"] = Value::Null;
    let harness = Harness::with_jobs(AcquirePath::Acquirer, Some(json!([job])));
    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("a failed job is not run");
    let removed = harness
        .acquirer
        .as_ref()
        .unwrap()
        .cancel("cccccccc-0000-4000-8000-000000000006")
        .expect("failed job");
    assert_eq!(removed["status"], "removed");
    assert!(harness.acquirer.as_ref().unwrap().list().is_empty());
    until(|| {
        harness
            .node
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "dropStore" && call["name"] == "video:deadtail")
    })
    .await;
}

/// A strong ETag that rotated under a resumed core marks the bytes on disk as another encode, whatever the
/// range says.
#[tokio::test]
async fn a_rotated_etag_drops_the_half_written_core() {
    let harness = Harness::with_jobs(
        AcquirePath::Acquirer,
        Some(json!([seeded_job(
            "cccccccc-0000-4000-8000-000000000008",
            "running",
            "video:reencoded",
            false
        )])),
    );
    harness.node.put_plan.lock().unwrap().push_back(PutPlan {
        start: 4,
        hash: None,
    });
    harness.http.plan(vec![reply(
        206,
        &[("content-range", "bytes 4-9/10"), ("etag", "\"v2\"")],
        &["abcdefghij"],
    )]);
    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("the restart path settles");
    let trace = harness.trace();
    let calls = trace["calls"].as_array().expect("calls");
    assert!(
        calls
            .iter()
            .any(|call| call["method"] == "dropStore" && call["name"] == "video:reencoded"),
        "the other encode's core is dropped: {calls:?}"
    );
    assert_eq!(trace["list"][0]["status"], "failed");
}

/// A source that changed under a resumed core (here a Content-Range that does not start where the core ends)
/// drops the bytes of the other encode and retries from zero, rather than resuming on top of them forever.
#[tokio::test]
async fn a_changed_source_drops_the_half_written_core() {
    let harness = Harness::with_jobs(
        AcquirePath::Acquirer,
        Some(json!([seeded_job(
            "cccccccc-0000-4000-8000-000000000007",
            "running",
            "video:rotated",
            false
        )])),
    );
    harness.node.put_plan.lock().unwrap().push_back(PutPlan {
        start: 4,
        hash: None,
    });
    harness.http.plan(vec![reply(
        206,
        &[("content-range", "bytes 0-9/10"), ("etag", "\"v1\"")],
        &["abcdefghij"],
    )]);
    tokio::time::timeout(Duration::from_secs(10), settle(&harness))
        .await
        .expect("the restart path settles");
    let trace = harness.trace();
    let calls = trace["calls"].as_array().expect("calls");
    assert!(
        calls
            .iter()
            .any(|call| call["method"] == "dropStore" && call["name"] == "video:rotated"),
        "the other encode's core is dropped: {calls:?}"
    );
    assert_eq!(trace["list"][0]["status"], "failed");
    let request = &trace["http"][0]["headers"];
    assert_eq!(request["range"], "bytes=4-");
    assert_eq!(request["if-range"], "\"v1\"");
}

// ---------------------------------------------------------------- acquire-announce-retry.test.js

/// Lets every spawned task run to its next wait (the app's `setImmediate` turns).
async fn turns() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

fn done_ids(harness: &Harness) -> Vec<String> {
    harness
        .done
        .lock()
        .unwrap()
        .iter()
        .map(|call| call["job"]["jobId"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn saved_ids(harness: &Harness) -> Vec<String> {
    saved_jobs(harness)
        .iter()
        .map(|job| job["jobId"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// One acquirer with one slot over saved jobs (`oneSlot`): `put` and `append` wait until the test settles them,
/// and the clock moves only when the test ticks it, so each announce backoff ends where the test says. The
/// acquirer's own 3 s backoff timer is real time and does not fire inside a test.
struct OneSlot {
    harness: Harness,
    gate: Arc<Gate>,
    clock: Arc<AtomicU64>,
}

impl OneSlot {
    fn new(records: &[(&str, &str)]) -> Self {
        Self::with_node(records, |_| ())
    }

    fn with_node(records: &[(&str, &str)], node_setup: impl FnOnce(&FakeNode)) -> Self {
        let jobs: Vec<Value> = records
            .iter()
            .enumerate()
            .map(|(i, (job_id, status))| {
                let mut job = json!({
                    "jobId": job_id,
                    "id": format!("imdb:tt990010{i}"),
                    "title": job_id,
                    "plugin": "http-acquire",
                    "channel": true,
                    "status": status,
                    "created": 1_000_000,
                });
                if *status == "announcing" {
                    job["announce"] = json!({
                        "type": "announce",
                        "id": job_id,
                        "size": 1,
                        "sha256": "2".repeat(64),
                        "blobs": "6".repeat(64),
                        "blob": {"blockOffset": i}
                    });
                } else {
                    job["source"] = json!({"url": format!("https://example.invalid/{job_id}.mp4")});
                }
                job
            })
            .collect();
        let gate = Arc::new(Gate::default());
        let clock = Arc::new(AtomicU64::new(1_000_000));
        let harness =
            Harness::with_options(AcquirePath::Acquirer, Some(json!(jobs)), |node, opts| {
                *node.gate.lock().unwrap() = Some(gate.clone());
                node_setup(node);
                let clock = clock.clone();
                opts.now_ms = Arc::new(move || clock.load(Ordering::SeqCst));
            });
        Self {
            harness,
            gate,
            clock,
        }
    }

    fn acquirer(&self) -> &Acquirer<FakeNode> {
        self.harness.acquirer.as_ref().unwrap()
    }

    fn calls(&self) -> Vec<String> {
        self.gate.calls()
    }

    fn tick(&self, ms: u64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    /// Lands the write that waits on `key`.
    async fn land(&self, key: &str) {
        self.gate.settle(key, Settle::Land);
        turns().await;
    }

    /// Ends the run that waits on `key` with an error, then lets the acquirer pick the next job.
    async fn fail(&self, key: &str) {
        self.gate.settle(key, Settle::Fail(format!("{key} failed")));
        turns().await;
    }
}

#[tokio::test]
async fn two_stalled_announces_that_take_turns_leave_the_one_slot_to_a_queued_download() {
    let slot = OneSlot::new(&[("a", "announcing"), ("b", "announcing"), ("c", "queued")]);
    turns().await;
    assert_eq!(slot.calls(), ["append a"]);
    // Each announce attempt ends after its 3 s backoff of the other one ran out.
    slot.tick(3_100);
    slot.fail("append a").await;
    slot.tick(3_100);
    if slot.calls().last().map(String::as_str) == Some("append b") {
        slot.fail("append b").await;
    }
    let calls = slot.calls();
    assert!(
        calls.iter().any(|call| call == "put c"),
        "the queued download ran: {calls:?}"
    );
    assert_eq!(
        calls[..2],
        ["append a", "put c"],
        "right after the first announce"
    );
}

/// Two announces that never land each ended an attempt after the other's 3 s backoff ran out; the first ready
/// announce in the list got the slot every time, so a third ready announce never ran.
#[tokio::test]
async fn two_stalled_announces_that_take_turns_leave_the_one_slot_to_a_third_announce() {
    let slot = OneSlot::new(&[
        ("a", "announcing"),
        ("b", "announcing"),
        ("c", "announcing"),
    ]);
    turns().await;
    for key in ["append a", "append b"] {
        slot.tick(3_100);
        slot.fail(key).await;
    }
    assert_eq!(
        slot.calls(),
        ["append a", "append b", "append c"],
        "c goes before a gets a second turn"
    );
    slot.tick(3_100);
    slot.fail("append c").await;
    assert_eq!(
        slot.calls()[3..],
        ["append a"],
        "then the turns go round again"
    );
}

#[tokio::test]
async fn a_long_queue_of_downloads_leaves_the_one_slot_to_an_announce_whose_backoff_ran_out() {
    let slot = OneSlot::new(&[("a", "announcing"), ("q1", "queued"), ("q2", "queued")]);
    turns().await;
    slot.fail("append a").await;
    assert_eq!(
        slot.calls(),
        ["append a", "put q1"],
        "the announce waits out its backoff"
    );
    slot.tick(3_100);
    slot.fail("put q1").await;
    assert_eq!(
        slot.calls(),
        ["append a", "put q1", "append a"],
        "the announce goes before q2"
    );
}

#[tokio::test]
async fn a_job_left_announcing_with_a_future_retry_at_is_announced_at_once_after_a_restart() {
    let announce = json!({
        "type": "announce", "id": "imdb:tt9900031", "title": "Backoff", "size": 1,
        "sha256": "0".repeat(64), "blobs": "0".repeat(64)
    });
    let job = json!({
        "jobId": "backoff-job", "id": "imdb:tt9900031", "title": "Backoff", "plugin": "http-acquire",
        "channel": true, "status": "announcing", "created": NOW, "announce": announce, "source": null,
        "retryAt": NOW + 60_000
    });
    let harness = Harness::with_jobs(AcquirePath::Acquirer, Some(json!([job])));
    let acquirer = harness.acquirer.as_ref().unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        until(|| {
            acquirer
                .get("backoff-job")
                .is_some_and(|job| job["status"] == "done")
        }),
    )
    .await
    .expect("the announce runs at once, not after the dead process's backoff");
    let appended: Vec<Value> = harness
        .node
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "append")
        .map(|call| call["op"].clone())
        .collect();
    assert_eq!(appended, [announce]);
}

/// A stored file whose channel write never returned sat at "Saving" for good. Each attempt now gives up with a
/// reason, the retry joins the same write instead of appending twice, and the write finishes the job when it lands.
#[tokio::test(start_paused = true)]
async fn a_channel_write_that_never_returns_ends_each_attempt_with_a_reason_and_finishes_the_job_when_it_lands()
 {
    let announce = json!({
        "type": "announce", "id": "imdb:tt9900032", "title": "Stalled write", "size": 1,
        "sha256": "1".repeat(64), "blobs": "1".repeat(64)
    });
    let job = json!({
        "jobId": "stalled-job", "id": "imdb:tt9900032", "title": "Stalled write", "plugin": "http-acquire",
        "channel": true, "status": "announcing", "created": NOW, "announce": announce, "source": null
    });
    let gate = Arc::new(Gate::default());
    let start = tokio::time::Instant::now();
    let harness = Harness::with_options(AcquirePath::Acquirer, Some(json!([job])), |node, opts| {
        *node.gate.lock().unwrap() = Some(gate.clone());
        opts.announce_timeout = Duration::from_millis(100);
        opts.now_ms = Arc::new(move || NOW + start.elapsed().as_millis() as u64);
    });
    let acquirer = harness.acquirer.as_ref().unwrap();
    let job = || acquirer.get("stalled-job").expect("job");
    async fn within_5s(mut ok: impl FnMut() -> bool, what: &str) {
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        while !ok() && tokio::time::Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(ok(), "{what}");
    }
    within_5s(
        || job()["error"].is_string(),
        "the stalled attempt ends with a reason",
    )
    .await;
    let stalled = job();
    assert_eq!(stalled["status"], "announcing");
    let error = stalled["error"].as_str().unwrap();
    assert!(error.contains("took over 1 s"), "{error}");
    // The retry 3 s later must join the write that still runs, not append the announce again.
    tokio::time::sleep(Duration::from_millis(3_600)).await;
    assert_eq!(gate.calls(), ["append imdb:tt9900032"]);
    gate.settle("append imdb:tt9900032", Settle::Land);
    within_5s(
        || job()["status"] == "done",
        "the late write finishes the job",
    )
    .await;
    assert_eq!(job()["error"], Value::Null);
    // A retry after the late write lands neither appends again nor finishes the job a second time.
    acquirer.kick();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(done_ids(&harness), ["stalled-job"]);
    assert_eq!(gate.calls(), ["append imdb:tt9900032"]);
}

/// One saved job left `announcing` whose channel write the test lands or fails (`announcingJob`).
fn announcing_job(job_id: &str, existing: Option<Value>) -> (Harness, Arc<Gate>, String) {
    let id = format!("imdb:tt99000{}", job_id.len());
    let blobs = if existing.is_some() { "4" } else { "5" }.repeat(64);
    let mut job = json!({
        "jobId": job_id, "id": id, "title": job_id, "plugin": "http-acquire", "channel": true,
        "status": "announcing", "created": NOW, "store": format!("video:{}", "a".repeat(32)),
        "announce": {
            "type": "announce", "id": id, "title": job_id, "size": 1, "sha256": "3".repeat(64), "blobs": blobs
        },
        "source": null
    });
    if let Some(existing) = existing {
        job["existing"] = existing;
    }
    let gate = Arc::new(Gate::default());
    let harness = Harness::with_options(AcquirePath::Acquirer, Some(json!([job])), |node, _| {
        *node.gate.lock().unwrap() = Some(gate.clone());
    });
    (harness, gate, format!("append {id}"))
}

/// What the node was asked to drop or keep: nothing, for an announce the library may hold.
fn drops_and_keeps(harness: &Harness) -> Vec<String> {
    let mut out: Vec<String> = harness
        .node
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "dropStore")
        .map(|call| format!("drop {}", call["name"].as_str().unwrap_or_default()))
        .collect();
    out.extend(harness.node.kept.lock().unwrap().iter().cloned());
    out
}

/// Cancel did nothing for an announcing job: it sat in the list for good while its write hung.
#[tokio::test]
async fn cancel_removes_an_announcing_job_whose_write_hangs_and_a_late_landing_does_not_bring_it_back()
 {
    let (harness, gate, key) = announcing_job("hung", None);
    let acquirer = harness.acquirer.as_ref().unwrap();
    turns().await;
    assert_eq!(gate.calls(), [key.as_str()], "the announce runs");
    let removed = acquirer.cancel("hung").expect("cancel");
    assert_eq!(removed["status"], "removed");
    assert_eq!(removed["jobId"], "hung");
    assert!(acquirer.list().is_empty());
    assert!(saved_ids(&harness).is_empty());
    gate.settle(&key, Settle::Land);
    turns().await;
    assert!(
        acquirer.get("hung").is_none(),
        "the landed write does not bring the job back"
    );
    assert!(saved_ids(&harness).is_empty());
    assert!(done_ids(&harness).is_empty());
    assert!(
        drops_and_keeps(&harness).is_empty(),
        "a landed announce keeps its file: the library holds it"
    );
}

/// A write refused for now may still land later and the library then refers to the job's core, so a cancelled
/// announce keeps its file and its kept copy.
#[tokio::test]
async fn cancel_of_an_announcing_job_whose_write_fails_keeps_its_file_and_kept_copy_and_stays_gone()
{
    let existing = json!({
        "key": null, "size": 1, "sha256": "3".repeat(64), "blobs": "4".repeat(64), "blob": {}
    });
    let (harness, gate, key) = announcing_job("failing", Some(existing));
    let acquirer = harness.acquirer.as_ref().unwrap();
    turns().await;
    assert_eq!(
        acquirer.cancel("failing").expect("cancel")["status"],
        "removed"
    );
    gate.settle(&key, Settle::Fail("refused".to_owned()));
    turns().await;
    acquirer.kick();
    turns().await;
    assert!(drops_and_keeps(&harness).is_empty());
    assert!(acquirer.list().is_empty());
    assert!(saved_ids(&harness).is_empty());
    assert!(done_ids(&harness).is_empty());
}

/// A run can wait minutes for a cancelled job's write to settle; the slot it held went to nobody until then.
#[tokio::test]
async fn cancel_of_an_announcing_job_whose_write_hangs_gives_its_slot_to_a_queued_download_at_once()
{
    let slot = OneSlot::new(&[("a", "announcing"), ("b", "queued")]);
    turns().await;
    assert_eq!(slot.calls(), ["append a"]);
    assert_eq!(
        slot.acquirer().cancel("a").expect("cancel")["status"],
        "removed"
    );
    turns().await;
    assert_eq!(slot.calls(), ["append a", "put b"]);
}

/// A write refused for now still waits and lands once the device is granted. A retry that appended the op again
/// left copies that all landed after the grant. (The app tests `joinedWrites` directly; here the same write is
/// driven through the acquirer, which keeps its joined writes inside.)
#[tokio::test]
async fn a_retry_after_a_write_was_refused_for_now_joins_that_write_and_the_write_still_finishes_the_job()
 {
    let slot = OneSlot::with_node(&[("job", "announcing")], |node| {
        node.refuse_writes.store(true, Ordering::SeqCst);
    });
    let acquirer = slot.acquirer();
    turns().await;
    assert_eq!(slot.calls(), ["append job"]);
    let refused = acquirer.get("job").expect("job");
    assert_eq!(refused["status"], "announcing");
    assert_eq!(
        refused["retryAt"],
        1_000_000 + 15_000,
        "CHANNEL_NOT_WRITABLE waits the locked backoff"
    );
    // The retry gets the same refusal at once and does not append the op again.
    acquirer.kick();
    turns().await;
    assert_eq!(
        slot.calls(),
        ["append job"],
        "the retry did not append the op again"
    );
    let again = acquirer.get("job").expect("job");
    assert_eq!(again["status"], "announcing");
    assert_eq!(again["error"], refused["error"]);
    assert_eq!(again["retryAt"], 1_000_000 + 15_000);
    slot.land("append job").await;
    assert_eq!(acquirer.get("job").expect("job")["status"], "done");
    assert_eq!(done_ids(&slot.harness), ["job"]);
    acquirer.kick();
    turns().await;
    assert_eq!(slot.calls(), ["append job"]);
    assert_eq!(done_ids(&slot.harness), ["job"]);
}

/// `repointBlob` replaced the job while `running` kept the old one: Cancel then freed no slot, and the old job's
/// late write finished the job that Cancel had removed.
#[tokio::test]
async fn cancel_after_the_announcing_job_was_repointed_frees_its_slot_and_its_late_write_does_not_finish_it()
 {
    let slot = OneSlot::new(&[("a", "announcing"), ("b", "queued")]);
    turns().await;
    assert_eq!(slot.calls(), ["append a"]);
    let target = json!({"blobs": "7".repeat(64), "blob": {"blockOffset": 0}});
    assert_eq!(
        slot.acquirer()
            .repoint_blob(&format!("{}:0", "6".repeat(64)), &target),
        1
    );
    assert_eq!(
        slot.acquirer().cancel("a").expect("cancel")["status"],
        "removed"
    );
    turns().await;
    assert_eq!(slot.calls(), ["append a", "put b"]);
    slot.land("append a").await;
    assert!(
        done_ids(&slot.harness).is_empty(),
        "the removed job did not finish"
    );
    assert!(slot.acquirer().get("a").is_none());
}

fn compare(rust: &Value, js: &Value) {
    let rust = rust.as_object().unwrap();
    for (name, expected) in js.as_object().unwrap() {
        let actual = rust
            .get(name)
            .unwrap_or_else(|| panic!("missing scenario {name}"));
        for (field, value) in expected.as_object().unwrap() {
            assert_eq!(
                actual.get(field),
                Some(value),
                "scenario {name}.{field}\nrust: {}\njs:   {}",
                actual.get(field).unwrap_or(&Value::Null),
                value
            );
        }
    }
}

/// How a harness is driven; the mirror's own harness keeps jobs queued for its dedupe checks.
#[derive(Clone, Copy)]
enum AcquirePath {
    Acquirer,
}

impl AcquirePath {
    fn concurrency(self) -> usize {
        match self {
            Self::Acquirer => 1,
        }
    }
}

// ---------------------------------------------------------------- mirror

use peartube_native::art;
use peartube_native::mirror::{
    FeedFetch, MirrorHost, MirrorOptions, RechunkOptions, RechunkOptionsFactory,
};

struct RechunkFactory;

impl RechunkOptionsFactory<FakeNode> for RechunkFactory {
    fn make(&self, options: RechunkOptions) -> FakeRechunkOptions {
        FakeRechunkOptions {
            id: options.id,
            foreground: options.foreground,
            limit: options.limit,
            on_migrate: Arc::from(options.on_migrate),
            on_progress: Arc::from(options.on_progress),
        }
    }
}

struct Feeds {
    plan: Mutex<BTreeMap<String, Value>>,
}

impl Feeds {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            plan: Mutex::new(BTreeMap::new()),
        })
    }

    fn set(&self, url: &str, body: Value) {
        self.plan.lock().unwrap().insert(url.to_owned(), body);
    }
}

impl FeedFetch for Feeds {
    fn get(
        &self,
        url: &str,
        _headers: Vec<(String, String)>,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<art::HttpResponse, art::HttpError>> + Send>>
    {
        let body = self.plan.lock().unwrap().get(url).cloned();
        let url = url.to_owned();
        Box::pin(async move {
            let Some(body) = body else {
                return Ok(art::HttpResponse {
                    status: 404,
                    headers: Vec::new(),
                    url,
                    body: String::new(),
                });
            };
            Ok(art::HttpResponse {
                status: 200,
                headers: Vec::new(),
                url,
                body: body.to_string(),
            })
        })
    }
}

struct MirrorHarness {
    node: Arc<FakeNode>,
    files: Arc<Files>,
    acquirer: Acquirer<FakeNode>,
    host: MirrorHost<FakeNode>,
}

impl MirrorHarness {
    async fn new(seed_jobs: Value) -> Self {
        Self::with_options(seed_jobs, Feeds::new(), None).await
    }

    async fn with_watch_dir(dir: &str) -> Self {
        Self::with_options(Value::Array(Vec::new()), Feeds::new(), Some(dir.to_owned())).await
    }

    async fn with_feeds(seed_jobs: Value, feeds: Arc<Feeds>) -> Self {
        Self::with_options(seed_jobs, feeds, None).await
    }

    async fn with_options(seed_jobs: Value, feeds: Arc<Feeds>, watch_dir: Option<String>) -> Self {
        let node = FakeNode::new();
        let files = Files::new();
        files.mkdirs("/data");
        if !seed_jobs.as_array().is_none_or(Vec::is_empty) {
            files.set("/work/jobs.json", &seed_jobs.to_string());
        }
        let random = Random::new();
        let opts = AcquireOptions {
            concurrency: 0,
            retry_delay: Duration::ZERO,
            now_ms: Arc::new(|| NOW),
            ..AcquireOptions::default()
        };
        let acquirer = Acquirer::new(
            node.clone(),
            files.clone(),
            Pages::new(files.clone()),
            Http::new(),
            Arc::new(Factory),
            random,
            opts,
        );
        let host = MirrorHost::start(
            node.clone(),
            Some(acquirer.clone()),
            files.clone(),
            Arc::new(Factory),
            Arc::new(RechunkFactory),
            feeds,
            Vec::new(),
            MirrorOptions {
                storage: "/data".to_owned(),
                mirror_channel: false,
                rechunk: false,
                watch_dir,
                feeds: Vec::new(),
                plugins_dir: Some("/data/plugins".to_owned()),
                poll_interval_ms: 0,
                now_ms: Arc::new(|| NOW),
                ..MirrorOptions::default()
            },
        )
        .await;
        host.wait_idle().await;
        Self {
            node,
            files,
            acquirer,
            host,
        }
    }

    fn trace(&self) -> Value {
        let ledger = self
            .files
            .read("/data/mirror-watch.json")
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .unwrap_or(Value::Null);
        let jobs = self
            .files
            .read("/work/jobs.json")
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let list: Vec<Value> = self
            .host
            .list()
            .into_iter()
            .filter(|plugin| {
                let name = plugin
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                [
                    "http-acquire",
                    "channel-backfill",
                    "blob-rechunk",
                    "watch-dir",
                    "feed-mirror",
                    "soulseek",
                    "youtube",
                ]
                .contains(&name)
            })
            .collect();
        json!({
            "calls": self.node.calls.lock().unwrap().clone(),
            "list": list,
            "ledger": ledger,
            "jobs": jobs,
            "acquirerList": self.acquirer.list(),
        })
    }
}

fn local_entry(id: &str, title: &str) -> Value {
    json!({
        "key": format!("k:{id}"),
        "id": id,
        "title": title,
        "size": 4,
        "sha256": "c".repeat(64),
        "local": true,
        "cachedBytes": 4,
        "private": false,
        "epoch": 0,
        "locked": false,
        "source": "channel",
        "sourceKind": "channel",
        "season": null,
        "episode": null,
        "seriesKey": id,
        "baseTitle": title,
        "year": null,
        "streamUrl": "",
        "magnetUrl": ""
    })
}

#[tokio::test]
async fn mirror_host_matches_the_app() {
    let oracle = js_trace("acquire-mirror-mirror.mjs");
    let mut traces = Map::new();

    {
        let harness = MirrorHarness::new(Value::Array(Vec::new())).await;
        *harness.node.backfill.lock().unwrap() = SyncResult {
            backfilled: 2,
            total: 3,
        };
        let result = harness
            .host
            .run("channel-backfill", Value::Null)
            .await
            .unwrap();
        let mut trace = harness.trace();
        trace
            .as_object_mut()
            .unwrap()
            .insert("result".into(), result);
        traces.insert("backfill".into(), trace);
        harness.host.close().await;
    }

    {
        let feeds = Feeds::new();
        feeds.set(
            "http://feed.test/v1/entries",
            json!([
                {"id": "IMDB:TT1234567", "title": "Film", "url": "http://cdn/film.mp4"},
                {"id": "imdb:tt1234567", "title": "Dup"},
                {"id": "imdb:tt2222222", "sha256": "b".repeat(64), "source": {"url": "http://cdn/b.mp4", "headers": {"authorization": "Bearer b"}}},
                {"id": "not an id"},
                {"id": "clip:x", "url": "ftp://cdn/x.mp4"},
                {"id": "imdb:tt3333333", "url": "http://cdn/local.mp4"}
            ]),
        );
        let harness = MirrorHarness::with_feeds(Value::Array(Vec::new()), feeds).await;
        harness
            .node
            .entries
            .lock()
            .unwrap()
            .push(local_entry("imdb:tt3333333", "Local"));
        let result = harness
            .host
            .run(
                "feed-mirror",
                json!({"url": "http://feed.test/v1/entries", "headers": {"x-token": "t"}}),
            )
            .await
            .unwrap();
        let mut trace = harness.trace();
        trace
            .as_object_mut()
            .unwrap()
            .insert("result".into(), result);
        traces.insert("feed".into(), trace);
        harness.host.close().await;
    }

    {
        let harness = MirrorHarness::new(Value::Array(Vec::new())).await;
        harness
            .node
            .entries
            .lock()
            .unwrap()
            .push(local_entry("imdb:tt4444444", "Manifest Local"));
        let result = harness
            .host
            .run(
                "feed-mirror",
                json!({
                    "headers": {"x-token": "m"},
                    "items": [
                        {"id": "imdb:tt4444444", "title": "Present"},
                        {"id": "imdb:tt5555555", "title": "New", "source": {"url": "http://cdn/new.mp4", "headers": {"x-item": "i"}}},
                        {"id": "imdb:tt6666666", "title": "Bad", "source": {"url": "/relative"}},
                        "not an object"
                    ]
                }),
            )
            .await
            .unwrap();
        let mut trace = harness.trace();
        trace
            .as_object_mut()
            .unwrap()
            .insert("result".into(), result);
        traces.insert("manifest".into(), trace);
        harness.host.close().await;
    }

    {
        let harness = MirrorHarness::with_watch_dir("/data/import").await;
        harness.files.mkdirs("/data/import");
        harness.files.set("/data/import/Some.Film.2019.mkv", "film");
        harness.files.set("/data/import/Show.S01E02.mkv", "episode");
        harness
            .files
            .set("/data/import/Movie.tt1234567.S01E02.1080p.mkv", "movie");
        harness.files.set("/data/import/Clip.mkv", "clip");
        harness.files.set(
            "/data/import/Clip.mkv.json",
            &json!({"id": "imdb:tt7654321", "title": "Sidecar Title"}).to_string(),
        );
        harness.files.set("/data/import/notes.txt", "ignore me");
        harness.files.set("/data/import/empty.mp4", "");
        let first = harness
            .host
            .run("watch-dir", json!({"dir": "/data/import"}))
            .await
            .unwrap();
        let second = harness
            .host
            .run("watch-dir", json!({"dir": "/data/import"}))
            .await
            .unwrap();
        harness
            .files
            .set("/data/import/Show.S01E02.mkv", "episode, now longer");
        let third = harness
            .host
            .run("watch-dir", json!({"dir": "/data/import"}))
            .await
            .unwrap();
        let mut trace = harness.trace();
        trace
            .as_object_mut()
            .unwrap()
            .insert("runs".into(), json!([first, second, third]));
        traces.insert("watch".into(), trace);
        harness.host.close().await;
    }

    {
        let harness = MirrorHarness::new(json!([{
            "jobId": "cccccccc-0000-4000-8000-000000000003",
            "id": "imdb:tt7777777",
            "title": "Done",
            "plugin": "http-acquire",
            "channel": false,
            "private": false,
            "status": "done",
            "created": NOW,
            "store": "video:rechunk",
            "source": null,
            "total": 4,
            "bytes": 4,
            "announce": {"type": "announce", "id": "imdb:tt7777777", "title": "Done", "size": 4, "sha256": "d".repeat(64), "blobs": "AAAA", "blob": {"blockOffset": 5, "blockLength": 1, "byteOffset": 0, "byteLength": 4}},
            "size": 4,
            "sha256": "d".repeat(64),
            "hashState": null,
            "hashBytes": 0
        }]))
        .await;
        *harness.node.rechunk_progress.lock().unwrap() = vec![
            json!({"total": 2, "migrated": 0, "deduped": 0, "remaining": 2, "migratedBytes": 0, "currentId": "imdb:tt7777777", "currentTitle": "Done"}),
            json!({"total": 2, "migrated": 1, "deduped": 0, "remaining": 1, "migratedBytes": 4, "currentId": "imdb:tt8888888", "currentTitle": "Other"}),
        ];
        *harness.node.rechunk_migrate.lock().unwrap() = vec![json!({
            "old": "AAAA:5",
            "target": {"blobs": "BBBB", "blob": {"blockOffset": 7, "blockLength": 1, "byteOffset": 0, "byteLength": 4}}
        })];
        *harness.node.rechunk_result.lock().unwrap() =
            json!({"total": 2, "migrated": 1, "deduped": 1, "remaining": 1, "migratedBytes": 4});
        let result = harness
            .host
            .run(
                "blob-rechunk",
                json!({"id": "imdb:tt7777777", "foreground": true, "limit": 5}),
            )
            .await
            .unwrap();
        let mut trace = harness.trace();
        trace
            .as_object_mut()
            .unwrap()
            .insert("result".into(), result);
        traces.insert("rechunk".into(), trace);
        harness.host.close().await;
    }

    {
        let harness = MirrorHarness::new(Value::Array(Vec::new())).await;
        let error = harness
            .host
            .run("nope", Value::Null)
            .await
            .map(|_| Value::Null)
            .unwrap_or_else(|error| json!({"message": error.message, "status": error.status}));
        let mut trace = harness.trace();
        trace.as_object_mut().unwrap().insert("error".into(), error);
        traces.insert("list".into(), trace);
        harness.host.close().await;
    }

    compare(&Value::Object(traces), &oracle);
}

// ---------------------------------------------------------------- library

#[cfg(unix)]
mod library {
    use std::collections::HashMap;
    use std::future::Future;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use peartube_native::mirror::{
        Ctx, LocalMirrorFiles, MirrorConfig, MirrorError, MirrorHost, MirrorOptions, MirrorPlugin,
        MirrorProvider, ProviderFuture, SoulseekSettings,
    };
    use serde_json::{Map, Value, json};

    use super::files::{Labels, tree};
    use super::network::{FakeBackend, Network, World, flac};
    use super::{Factory, FakeNode, Feeds, NOW, RechunkFactory, js_trace};

    /// A file's modification time when a step names none, in seconds.
    const MTIME: u64 = 1_600_000_000;

    /// The ledger file's text, with the time of every file written during the run (a download) named `<now>`:
    /// only those are later than the scripted clock.
    fn steady(text: &str) -> String {
        let mark = "\"mtimeMs\": ";
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find(mark) {
            let (head, tail) = rest.split_at(at + mark.len());
            let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
            out.push_str(head);
            match tail[..digits].parse::<u64>() {
                Ok(ms) if ms >= NOW => out.push_str("\"<now>\""),
                _ => out.push_str(&tail[..digits]),
            }
            rest = &tail[digits..];
        }
        out + rest
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// A step that changes the files under `root`; false when the step is something else.
    fn file_step(root: &Path, step: &Value) -> bool {
        if let Some(path) = step.get("write").and_then(Value::as_str) {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let bytes = match step.get("flac") {
                Some(tags) => flac(
                    &serde_json::from_value::<Vec<(String, String)>>(tags.clone()).unwrap(),
                    step.get("pad").and_then(Value::as_u64).unwrap_or(0) as usize,
                ),
                None => step["text"].as_str().unwrap().as_bytes().to_vec(),
            };
            std::fs::write(&path, bytes).unwrap();
            let at = step.get("mtime").and_then(Value::as_u64).unwrap_or(MTIME);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(at))
                .unwrap();
        } else if let Some(link) = step.get("link").and_then(Value::as_str) {
            let target = root.join(step["to"].as_str().unwrap());
            std::os::unix::fs::symlink(target, root.join(link)).unwrap();
        } else if let Some(path) = step.get("remove").and_then(Value::as_str) {
            std::fs::remove_file(root.join(path)).unwrap();
        } else {
            return false;
        }
        true
    }

    fn outcome(result: Result<Value, MirrorError>) -> Value {
        match result {
            Ok(value) => json!({ "result": value }),
            Err(error) => json!({ "error": { "message": error.message, "status": error.status } }),
        }
    }

    /// The source declared in `searchPlugins`. A held search receives one permit after the
    /// deadline; its completion proves that timing out the caller did not cancel the provider.
    struct ScriptedSource {
        spec: Value,
        release: Arc<tokio::sync::Notify>,
        finished: Arc<tokio::sync::Notify>,
    }

    impl MirrorPlugin<FakeNode> for ScriptedSource {
        fn name(&self) -> &str {
            self.spec["name"].as_str().unwrap()
        }
        fn provider(&self) -> Option<&dyn MirrorProvider<FakeNode>> {
            Some(self)
        }
        fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
    }

    impl MirrorProvider<FakeNode> for ScriptedSource {
        fn search<'a>(&'a self, payload: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            Box::pin(async move {
                let plan = self.spec["queries"]
                    .get(payload["query"].as_str().unwrap())
                    .unwrap_or(&self.spec);
                if let Some(ms) = plan["delay"].as_u64() {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                if plan["hold"] == true {
                    self.release.notified().await;
                    self.finished.notify_one();
                }
                if let Some(error) = plan["error"].as_str() {
                    return Err(MirrorError {
                        message: error.repeat(plan["repeat"].as_u64().unwrap_or(1) as usize),
                        status: plan["status"].as_u64().map(|s| s as u16),
                        job: None,
                    });
                }
                Ok(if plan["args"] == true {
                    json!({ "candidates": [payload] })
                } else {
                    plan["reply"].clone()
                })
            })
        }
        fn browse<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn mirror<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn list_jobs(&self) -> Vec<Value> {
            Vec::new()
        }
        fn get_job(&self, _: &str) -> Option<Value> {
            None
        }
        fn cancel_job(&self, _: &str) -> Result<Option<Value>, MirrorError> {
            Ok(None)
        }
    }

    /// A plugin registered before the provider whose stop does not finish at once. It is in no
    /// compared output. With it, a host that stopped its plugins one after another has not reached
    /// the provider when `close` is first polled, which is what the app's own test checks "in the
    /// tick `close()` was called".
    struct SlowStop;

    impl MirrorPlugin<FakeNode> for SlowStop {
        fn name(&self) -> &str {
            "slow-stop"
        }

        fn run<'a>(
            &'a self,
            _payload: Value,
            _ctx: &'a Ctx<FakeNode>,
        ) -> Pin<Box<dyn Future<Output = Result<Value, MirrorError>> + Send + 'a>> {
            Box::pin(async { Ok(Value::Null) })
        }

        fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async { tokio::time::sleep(Duration::from_millis(20)).await })
        }
    }

    /// A plugin registered before the others whose stop is held until the test releases it.
    struct HeldStop {
        release: tokio::sync::watch::Receiver<bool>,
        finished: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl MirrorPlugin<FakeNode> for HeldStop {
        fn name(&self) -> &str {
            "held-stop"
        }
        fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                self.release.clone().wait_for(|open| *open).await.unwrap();
                self.finished.lock().unwrap().push("held-stop");
            })
        }
    }

    /// A plugin after the held one: its stop must start while the held stop still waits.
    struct LaterStop {
        started: Arc<tokio::sync::Notify>,
        finished: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl MirrorPlugin<FakeNode> for LaterStop {
        fn name(&self) -> &str {
            "later-stop"
        }
        fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                self.finished.lock().unwrap().push("later-stop");
                self.started.notify_one();
            })
        }
    }

    /// Its stop yields once, then calls `close` again and waits for it. A guard stops the stop
    /// that the second close starts from calling close a third time, so the two calls cannot wait
    /// for each other.
    struct YieldingClose {
        host: std::sync::Weak<MirrorHost<FakeNode>>,
        reentered: std::sync::atomic::AtomicBool,
        suspended: std::sync::mpsc::Sender<()>,
        finished: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MirrorPlugin<FakeNode> for YieldingClose {
        fn name(&self) -> &str {
            "yielding-close"
        }
        fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                if self.reentered.swap(true, Ordering::SeqCst) {
                    return;
                }
                // One real suspension, so the marker proves the nested close starts after it.
                let mut polled = false;
                std::future::poll_fn(|cx| {
                    if std::mem::replace(&mut polled, true) {
                        std::task::Poll::Ready(())
                    } else {
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                })
                .await;
                self.suspended.send(()).unwrap();
                self.host.upgrade().unwrap().close().await;
                self.finished.store(true, Ordering::SeqCst);
            })
        }
    }

    /// Counts how often its stop ran, so a second `close` can be told from the first.
    struct CountingStop {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MirrorPlugin<FakeNode> for CountingStop {
        fn name(&self) -> &str {
            "counting-stop"
        }
        fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
            unreachable!()
        }
        fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
            })
        }
    }

    async fn host_for_close(
        storage: &Path,
        stop_traffic: impl FnOnce() + Send + Sync + 'static,
    ) -> Arc<MirrorHost<FakeNode>> {
        Arc::new(
            MirrorHost::start(
                FakeNode::new(),
                None,
                Arc::new(LocalMirrorFiles),
                Arc::new(Factory),
                Arc::new(RechunkFactory),
                Feeds::new(),
                Vec::new(),
                MirrorOptions {
                    storage: storage.display().to_string(),
                    poll_interval_ms: 0,
                    mirror_channel: false,
                    stop_traffic: Some(Box::new(stop_traffic)),
                    ..MirrorOptions::default()
                },
            )
            .await,
        )
    }

    /// The merged host starts every plugin's stop before it awaits any (app #581,
    /// `d4d7d69ef`): a later plugin's stop must run while an earlier stop is still held.
    #[tokio::test]
    async fn close_starts_every_stop_before_it_waits_for_one() {
        let storage = tempfile::tempdir().unwrap();
        let traffic = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let host = host_for_close(storage.path(), {
            let traffic = traffic.clone();
            move || {
                traffic.fetch_add(1, Ordering::SeqCst);
            }
        })
        .await;
        let (release, held) = tokio::sync::watch::channel(false);
        let started = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(std::sync::Mutex::new(Vec::new()));
        host.register(Arc::new(HeldStop {
            release: held,
            finished: finished.clone(),
        }));
        host.register(Arc::new(LaterStop {
            started: started.clone(),
            finished: finished.clone(),
        }));
        let closing = host.close();
        tokio::pin!(closing);
        let mut close_done = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut closing => close_done = true,
                _ = started.notified() => {}
            }
        })
        .await
        .expect("the later stop starts while the held stop waits");
        assert!(!close_done, "the close waits for the held stop");
        assert_eq!(
            *finished.lock().unwrap(),
            ["later-stop"],
            "the later stop ran to its end; the held stop did not"
        );
        assert_eq!(
            traffic.load(Ordering::SeqCst),
            0,
            "the traffic gate waits for every stop"
        );
        release.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .expect("the close ends once the held stop is released");
        assert_eq!(
            *finished.lock().unwrap(),
            ["later-stop", "held-stop"],
            "both stops finish"
        );
        assert_eq!(traffic.load(Ordering::SeqCst), 1, "the gate runs once");
        host.close().await;
        assert_eq!(
            traffic.load(Ordering::SeqCst),
            1,
            "the gate was already taken; a later close does not run it again"
        );
    }

    /// A stop that calls `close` again after it suspends still finishes: the second call runs
    /// each plugin's stop anew, so it does not wait for the stop that called it. The plugin's
    /// guard stops a third call. The runtime runs on its own thread, so a close that does not
    /// settle fails by the wall clock instead of blocking the test thread.
    #[test]
    fn a_stop_that_calls_close_after_a_yield_finishes() {
        let storage = tempfile::tempdir().unwrap();
        let traffic = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (suspended, suspended_rx) = std::sync::mpsc::channel();
        let (settled, settled_rx) = std::sync::mpsc::channel();
        let path = storage.path().to_path_buf();
        let closer = {
            let traffic = traffic.clone();
            let finished = finished.clone();
            let calls = calls.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .unwrap();
                runtime.block_on(async move {
                    let host = host_for_close(&path, move || {
                        traffic.fetch_add(1, Ordering::SeqCst);
                    })
                    .await;
                    host.register(Arc::new(YieldingClose {
                        host: Arc::downgrade(&host),
                        reentered: std::sync::atomic::AtomicBool::new(false),
                        suspended,
                        finished,
                    }));
                    host.register(Arc::new(CountingStop { calls }));
                    host.close().await;
                    settled.send(()).unwrap();
                });
            })
        };
        suspended_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the plugin did not suspend before its nested close");
        settled_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("outer close did not settle after the plugin awaited host.close()");
        assert!(
            finished.load(Ordering::SeqCst),
            "the stop ran to its end after the second close"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "the second close ran every stop again"
        );
        assert_eq!(traffic.load(Ordering::SeqCst), 1, "the gate runs once");
        closer.join().unwrap();
    }

    /// Main runs the startup backfill even on a host that was closed before `startup`; the work
    /// after it checks the closed host and does not start. (`src/mirror.js` at main: the
    /// `channel-backfill` run is outside the `!closed` checks.)
    #[tokio::test]
    async fn a_host_closed_before_startup_still_backfills() {
        let storage = tempfile::tempdir().unwrap();
        let import = tempfile::tempdir().unwrap();
        std::fs::write(import.path().join("Clip.mp4"), vec![1u8; 4096]).unwrap();
        let host = MirrorHost::open(
            FakeNode::new(),
            None,
            Arc::new(LocalMirrorFiles),
            Arc::new(Factory),
            Arc::new(RechunkFactory),
            Feeds::new(),
            Vec::new(),
            MirrorOptions {
                storage: storage.path().display().to_string(),
                poll_interval_ms: 0,
                mirror_channel: true,
                rechunk: false,
                watch_dir: Some(import.path().display().to_string()),
                ..MirrorOptions::default()
            },
        );
        host.close().await;
        host.startup().await;
        let rows = host.list();
        let runs = |name: &str| {
            rows.iter()
                .find(|row| row["name"] == name)
                .map(|row| row["runs"].clone())
        };
        assert_eq!(runs("channel-backfill"), Some(json!(1)), "the backfill ran");
        assert_eq!(
            runs("watch-dir"),
            Some(json!(0)),
            "the folder import did not start on the closed host"
        );
        host.close().await;
    }

    /// A read-only peer (`!node.status().writable`) skips `channel-backfill`, `watch-dir`, and
    /// `staging/` folder scans on startup (so startup never hangs even when files sit in `staging/`
    /// or `watch_dir`), returns `{ backfilled: 0, skipped: true }` on explicit `channel-backfill`,
    /// and keeps all source search plugins (`soulseek`, `youtube`, `soundcloud`, `rumble`) ready.
    #[tokio::test]
    async fn read_only_peer_skips_backfill_and_staging_scan_and_serves_sources() {
        let storage = tempfile::tempdir().unwrap();
        let import = tempfile::tempdir().unwrap();
        let staging = storage.path().join("staging");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(import.path().join("WatchClip.mp4"), vec![1u8; 4096]).unwrap();
        std::fs::write(staging.join("StagedClip.mp4"), vec![2u8; 4096]).unwrap();

        let node = FakeNode::new();
        node.writable.store(false, Ordering::SeqCst);
        // Hold every `put` forever: if startup tried to scan `watch_dir` or `staging/`, it would hang.
        let (hold_tx, _hold_rx) = tokio::sync::watch::channel(false);
        *node.held.lock().unwrap() = Some(Arc::new(hold_tx));

        let host = tokio::time::timeout(
            Duration::from_secs(5),
            MirrorHost::start(
                node.clone(),
                None,
                Arc::new(LocalMirrorFiles),
                Arc::new(Factory),
                Arc::new(RechunkFactory),
                Feeds::new(),
                Vec::new(),
                MirrorOptions {
                    storage: storage.path().display().to_string(),
                    poll_interval_ms: 0,
                    mirror_channel: true,
                    rechunk: true,
                    watch_dir: Some(import.path().display().to_string()),
                    ..MirrorOptions::default()
                },
            ),
        )
        .await
        .expect("read-only mirror startup must not hang when watch_dir/staging have files");

        let rows = host.list();
        let runs = |name: &str| {
            rows.iter()
                .find(|row| row["name"] == name)
                .map(|row| row["runs"].clone())
        };
        assert_eq!(runs("channel-backfill"), Some(json!(0)));
        assert_eq!(runs("watch-dir"), Some(json!(0)));
        assert_eq!(runs("blob-rechunk"), Some(json!(0)));
        assert!(
            node.calls.lock().unwrap().is_empty(),
            "no syncLocalChannel/put/append calls on read-only startup: {:?}",
            node.calls.lock().unwrap()
        );

        let backfill = host
            .run("channel-backfill", Value::Null)
            .await
            .expect("channel-backfill returns skipped");
        assert_eq!(backfill, json!({ "backfilled": 0, "skipped": true }));
        assert!(
            node.calls.lock().unwrap().is_empty(),
            "channel-backfill must not call syncLocalChannel when read-only"
        );

        // All four source providers are registered and searchable on a read-only peer.
        let searchable: Vec<&str> = rows
            .iter()
            .filter(|row| row["searchable"] == json!(true))
            .filter_map(|row| row["name"].as_str())
            .collect();
        for name in ["soulseek", "youtube", "soundcloud", "rumble"] {
            assert!(
                searchable.contains(&name),
                "expected {name} in searchable plugins on read-only peer: {searchable:?}"
            );
        }

        // `search_sources` runs cleanly on the read-only peer across all four providers.
        let reply = host
            .search_sources(
                json!({
                    "query": "test",
                    "sources": ["soulseek", "youtube", "soundcloud", "rumble"],
                    "timeoutMs": 2000
                }),
                None,
            )
            .await
            .expect("search_sources works on read-only peer");
        assert_eq!(
            reply.summary.sources,
            vec!["soulseek", "youtube", "soundcloud", "rumble"]
        );

        host.close().await;
    }

    /// One session of the scenario: the mirror host on real files in a temporary folder.
    async fn run_session(network: &Arc<Network>, session: &Value) -> Value {
        let name = session["name"].as_str().unwrap();
        let root = std::env::temp_dir().join(format!(
            "pt-library-rust-{}-{}",
            std::process::id(),
            name.replace(' ', "-")
        ));
        let _ = std::fs::remove_dir_all(&root);
        let storage = root.join("storage");
        // The import folder is `import`, or the folder a session names.
        let import = root.join(session["watchDir"].as_str().unwrap_or("import"));
        let staging = storage.join("staging");
        std::fs::create_dir_all(&storage).unwrap();
        let watching = session["watchDir"] != false;
        if watching {
            std::fs::create_dir_all(&import).unwrap();
        }
        for step in session["before"].as_array().unwrap() {
            assert!(file_step(&root, step), "not a file step {step}");
        }
        let read_only = session["readOnly"] == true;
        if read_only {
            set_mode(&import, 0o555);
        }

        let node = FakeNode::new();
        let world = World::new(network.clone(), None, None);
        // The clock stands still unless a `clock` step moves it.
        let clock = Arc::new(AtomicU64::new(NOW));
        let sign_in = |key: &str| {
            session["soulseek"][key]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        };
        struct PlantedFetch404;
        impl peartube_native::providers::youtube::Fetch for PlantedFetch404 {
            fn fetch(
                &self,
                _url: &str,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<peartube_native::providers::youtube::Fetched, String>,
                        > + Send,
                >,
            > {
                Box::pin(async {
                    Ok(peartube_native::providers::youtube::Fetched {
                        status: 404,
                        content_type: None,
                        body: Vec::new(),
                    })
                })
            }
        }
        let host = MirrorHost::start(
            node.clone(),
            None,
            Arc::new(LocalMirrorFiles),
            Arc::new(Factory),
            Arc::new(RechunkFactory),
            Feeds::new(),
            vec![Arc::new(SlowStop)],
            MirrorOptions {
                storage: storage.to_string_lossy().into_owned(),
                mirror_channel: false,
                rechunk: false,
                watch_dir: watching.then(|| import.to_string_lossy().into_owned()),
                soulseek: SoulseekSettings {
                    user: sign_in("slskUser"),
                    pass: sign_in("slskPass"),
                    backend: Some(Arc::new(FakeBackend(world.clone()))),
                    random: Arc::new(Labels::default()),
                    ..SoulseekSettings::default()
                },
                youtube: peartube_native::mirror::YoutubeSettings {
                    fetch: Arc::new(PlantedFetch404),
                    ..peartube_native::mirror::YoutubeSettings::default()
                },
                plugins_dir: Some(storage.join("plugins").to_string_lossy().into_owned()),
                poll_interval_ms: 0,
                import_wait_ms: session["importWaitMs"].as_u64().unwrap_or(120_000),
                now_ms: Arc::new({
                    let clock = clock.clone();
                    move || clock.load(Ordering::SeqCst)
                }),
                ..MirrorOptions::default()
            },
        )
        .await;
        host.wait_idle().await;
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        for spec in session["searchPlugins"].as_array().into_iter().flatten() {
            host.register(Arc::new(ScriptedSource {
                spec: spec.clone(),
                release: release.clone(),
                finished: finished.clone(),
            }));
        }
        let host = Arc::new(host);
        // Calls a `begin` step started and no step has taken the outcome of yet.
        let mut pending: HashMap<String, tokio::task::JoinHandle<Value>> = HashMap::new();
        let mut closed = false;

        let ledger_file = storage.join("mirror-watch.json");
        let ledger = || std::fs::read_to_string(&ledger_file).ok();
        let mut out: Vec<Value> = Vec::new();
        let mut put = |step: Value, value: Value| {
            let calls: Vec<Value> = std::mem::take(&mut *node.calls.lock().unwrap())
                .into_iter()
                .filter(|call| matches!(call["method"].as_str(), Some("put" | "append")))
                .collect();
            out.push(json!({
                "step": step,
                "calls": calls,
                "network": world.take_log(),
                "value": value,
            }));
        };
        put(json!("start"), Value::Null);
        for (i, step) in session["steps"].as_array().unwrap().iter().enumerate() {
            let payload = || step.get("payload").cloned().unwrap_or(Value::Null);
            let value = if file_step(&root, step) {
                Value::Null
            } else if let Some(label) = step.get("begin").and_then(Value::as_str) {
                // A run or a provider call that is not waited for: a later `end` takes its outcome.
                // Its task does not start before this step is recorded.
                let (host, payload) = (host.clone(), payload());
                let text = |key: &str| step.get(key).and_then(Value::as_str).map(str::to_owned);
                let (run, call, provider) = (text("run"), text("provider"), text("name"));
                let task = tokio::spawn(async move {
                    let provider = provider.unwrap_or_default();
                    outcome(match (run, call.as_deref()) {
                        (Some(plugin), _) => host.run(&plugin, payload).await,
                        (None, Some("search")) => host.search_provider(&provider, payload).await,
                        (None, Some("browse")) => host.browse_provider(&provider, payload).await,
                        (None, Some("mirror")) => host.mirror_provider(&provider, payload).await,
                        (None, other) => panic!("unknown provider call {other:?}"),
                    })
                });
                pending.insert(label.to_owned(), task);
                json!({ "started": label })
            } else if let Some(label) = step.get("end").and_then(Value::as_str) {
                pending
                    .remove(label)
                    .expect("a call that was begun")
                    .await
                    .expect("the call ran to its end")
            } else if let Some(want) = step.get("until") {
                // Waits, in real time, until as many announces are parked on a hold or a job reads as
                // the step says. A state that never comes stops the run here, where the step is known.
                let mut reached = false;
                for _ in 0..2000 {
                    reached = match want.get("job").and_then(Value::as_u64) {
                        None => {
                            Some(node.parked.load(Ordering::SeqCst) as u64)
                                == want["parked"].as_u64()
                        }
                        Some(n) => host
                            .get_provider_job(&format!("job-{n}"))
                            .is_some_and(|job| {
                                job["status"] == want["status"]
                                    && (want.get("phase").is_none()
                                        || job["phase"] == want["phase"])
                            }),
                    };
                    if reached {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert!(reached, "session “{name}”, step {i}: never reached {want}");
                Value::Null
            } else if step.get("hold").is_some() {
                *node.held.lock().unwrap() = Some(Arc::new(tokio::sync::watch::channel(false).0));
                Value::Null
            } else if step.get("release").is_some() {
                if let Some(free) = node.held.lock().unwrap().take() {
                    free.send_replace(true);
                }
                Value::Null
            } else if let Some(ms) = step.get("clock").and_then(Value::as_u64) {
                clock.fetch_add(ms, Ordering::SeqCst);
                Value::Null
            } else if step.get("close").is_some() {
                // What every provider job reads when `close` has been polled once (every plugin's stop
                // has started and none has been waited for: the app's "tick `close()` was called in"),
                // and once the host has closed.
                let view = || -> Value {
                    host.list_provider_jobs()
                        .iter()
                        .map(|job| {
                            json!({
                                "jobId": job["jobId"],
                                "status": job["status"],
                                "phase": job["phase"],
                                "error": job["error"],
                            })
                        })
                        .collect()
                };
                let mut closing = Box::pin(host.close());
                let done = std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(closing.as_mut().poll(cx).is_ready())
                })
                .await;
                let at_once = view();
                if !done {
                    closing.await;
                }
                closed = true;
                json!({ "atOnce": at_once, "closed": view() })
            } else if let Some(ids) = step.get("refuse") {
                *node.refuse.lock().unwrap() = serde_json::from_value(ids.clone()).unwrap();
                Value::Null
            } else if let Some(plugin) = step.get("run").and_then(Value::as_str) {
                outcome(host.run(plugin, payload()).await)
            } else if let Some(plugins) = step.get("together").and_then(Value::as_array) {
                // Runs asked for while another is under way.
                let runs = plugins
                    .iter()
                    .map(|plugin| host.run(plugin.as_str().unwrap(), Value::Null));
                futures_util::future::join_all(runs)
                    .await
                    .into_iter()
                    .map(outcome)
                    .collect()
            } else if let Some(next) = step.get("configure") {
                let text = |key: &str| next.get(key).and_then(Value::as_str).map(str::to_owned);
                host.configure(MirrorConfig {
                    feeds: None,
                    slsk_user: text("slskUser"),
                    slsk_pass: text("slskPass"),
                    slsk_server: text("slskServer"),
                });
                Value::Null
            } else if let Some(query) = step.get("searchSources") {
                let mut parts = Vec::new();
                let answer = host
                    .search_sources(
                        query.clone(),
                        Some(&mut |part| {
                            parts.push(serde_json::to_value(part).unwrap());
                        }),
                    )
                    .await;
                let mut record = outcome(answer.map(|v| serde_json::to_value(v).unwrap()));
                record["parts"] = Value::Array(parts);
                record
            } else if step.get("releaseSearch").is_some() {
                release.notify_one();
                let resumed = tokio::time::timeout(Duration::from_secs(1), finished.notified())
                    .await
                    .is_ok();
                json!({ "finishedLate": usize::from(resumed) })
            } else if let Some(call) = step.get("provider").and_then(Value::as_str) {
                let provider = step["name"].as_str().unwrap();
                outcome(match call {
                    "search" => host.search_provider(provider, payload()).await,
                    "browse" => host.browse_provider(provider, payload()).await,
                    "mirror" => host.mirror_provider(provider, payload()).await,
                    other => panic!("unknown provider call {other}"),
                })
            } else if step.get("jobs").is_some() {
                Value::Array(host.list_provider_jobs())
            } else if let Some(n) = step.get("job").and_then(Value::as_u64) {
                json!(host.get_provider_job(&format!("job-{n}")))
            } else if let Some(n) = step.get("cancel").and_then(Value::as_u64) {
                json!(
                    host.cancel_provider_job(&format!("job-{n}"))
                        .expect("the list is written")
                )
            } else if let Some(wanted) = step.get("forget").and_then(Value::as_array) {
                // An announce is named by its ledger key, by its place in the ledger, or outright.
                let rows: Map<String, Value> = ledger()
                    .map(|text| serde_json::from_str(&text).unwrap())
                    .unwrap_or_default();
                let gone: Vec<(String, String)> = wanted
                    .iter()
                    .map(|want| {
                        let row = match (want.as_str(), want.get("row").and_then(Value::as_u64)) {
                            (Some(key), _) => &rows[key],
                            (None, Some(place)) => rows.values().nth(place as usize).unwrap(),
                            (None, None) => want,
                        };
                        let text = |key: &str| row[key].as_str().unwrap().to_owned();
                        (text("id"), text("sha256"))
                    })
                    .collect();
                json!(host.forget_imported(&gone).await)
            } else if step.get("list").is_some() {
                host.list()
                    .into_iter()
                    .filter(|plugin| {
                        matches!(
                            plugin["name"].as_str(),
                            Some("watch-dir" | "soulseek" | "youtube")
                        )
                    })
                    .collect()
            } else if step.get("tree").is_some() {
                json!({
                    "import": import.exists().then(|| tree(&import)),
                    "staging": staging.exists().then(|| tree(&staging)),
                })
            } else if step.get("ledger").is_some() {
                json!(ledger().map(|text| steady(&text)))
            } else {
                panic!("unknown step {step}");
            };
            put(json!(i), value);
        }
        if !closed {
            host.close().await;
        }
        if read_only {
            set_mode(&import, 0o755);
        }
        let _ = std::fs::remove_dir_all(&root);
        let text = json!({ "name": name, "trace": out }).to_string();
        let root = serde_json::to_string(&root.to_string_lossy()).unwrap();
        serde_json::from_str(&text.replace(&root[1..root.len() - 1], "<root>")).unwrap()
    }

    /// Every session runs to its end before the test fails, so one run names all that differs.
    #[tokio::test]
    async fn the_library_matches_the_app() {
        let oracle = js_trace("acquire-mirror-library.mjs");
        let scenario: Value =
            serde_json::from_str(include_str!("js/acquire-mirror-library.json")).unwrap();
        let network = Network::load();
        let sessions = scenario["sessions"].as_array().unwrap();
        let expected = oracle["sessions"].as_array().unwrap();
        assert_eq!(expected.len(), sessions.len());
        let mut records = 0;
        let mut differs: Vec<String> = Vec::new();
        for (session, expected) in sessions.iter().zip(expected) {
            let actual = run_session(&network, session).await;
            assert_eq!(actual["name"], expected["name"]);
            let (actual, expected) = (
                actual["trace"].as_array().unwrap(),
                expected["trace"].as_array().unwrap(),
            );
            for (actual, expected) in actual.iter().zip(expected) {
                if let Some(difference) = super::trace::first_difference(actual, expected, "") {
                    differs.push(format!(
                        "session “{}”, step {}: {difference}",
                        session["name"].as_str().unwrap(),
                        expected["step"]
                    ));
                }
                records += 1;
            }
            if actual.len() != expected.len() {
                differs.push(format!(
                    "session “{}”: {} records here, {} in the app",
                    session["name"].as_str().unwrap(),
                    actual.len(),
                    expected.len()
                ));
            }
        }
        assert!(
            differs.is_empty(),
            "{} records differ from the app:\n  {}",
            differs.len(),
            differs.join("\n  ")
        );
        assert!(records > 150, "{records} records compared");
    }
}

// ---- library-write-stall.test.js
//
// A save whose files were placed sat at "Saving" with a full bar for good when its library write never returned. A
// Soulseek job must show why within bounded time, must not claim "done" before the track is in the library, and must
// never download the album again. A provider that waits for its import (YouTube) must report a slow write as imported
// once it lands, not as failed.
mod write_stall {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, UNIX_EPOCH};

    use peartube_native::identify::Controller;
    use peartube_native::mirror::{
        LocalMirrorFiles, MirrorConfig, MirrorError, MirrorHost, MirrorOptions, SoulseekSettings,
        YoutubeSettings,
    };
    use peartube_native::providers::soulseek::MoveFile;
    use peartube_native::providers::soulseek::client::{
        Backend as SlskBackend, Client, ClientFuture, ClientSetup, ClientState,
        ProgressFn as SlskProgress,
    };
    use peartube_native::providers::soulseek::rank::PeerFile;
    use peartube_native::providers::staging::{ALBUM_PIN, MIRRORED_LIST};
    use peartube_native::providers::youtube;
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};

    use super::network::flac;
    use super::{Factory, FakeNode, Feeds, Gate, Held, RechunkFactory, Settle, Stall, StallMode};

    type Host = Arc<MirrorHost<FakeNode>>;
    type Downloads = Arc<Mutex<HashMap<String, u32>>>;

    /// Polls `$ok` every 25 ms for up to 10 s.
    macro_rules! until {
        ($what:expr, $ok:expr) => {{
            let mut reached = false;
            for _ in 0..400 {
                if $ok {
                    reached = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(reached, "{}", $what);
        }};
    }

    async fn sleep(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    /// `promise`, or `None` when it has not settled within `ms`.
    async fn within<T>(ms: u64, future: impl Future<Output = T>) -> Option<T> {
        tokio::time::timeout(Duration::from_millis(ms), future)
            .await
            .ok()
    }

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn sha(path: &Path) -> String {
        assert!(path.exists(), "{} is there", path.display());
        digest(&std::fs::read(path).unwrap())
    }

    fn text(path: &Path) -> String {
        assert!(path.exists(), "{} is there", path.display());
        std::fs::read_to_string(path).unwrap()
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut out: Vec<String> = std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        out.sort();
        out
    }

    fn set_mtime(path: &Path, secs: u64) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    }

    fn mtime_ms(path: &Path) -> u128 {
        std::fs::metadata(path)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
    }

    /// The tags of `@@m\Artist\<Album> (<Year>)\<NN> - <Title>.flac`, so each album lands in its own folder.
    fn tags_of(filename: &str) -> (String, Vec<(String, String)>) {
        let mut parts = filename.rsplit('\\');
        let file = parts.next().unwrap();
        let (album, year) = parts.next().unwrap().rsplit_once(" (").unwrap();
        let (track, title) = file
            .strip_suffix(".flac")
            .unwrap()
            .split_once(" - ")
            .unwrap();
        let tag = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        let tags = vec![
            tag("TRACKNUMBER", track),
            tag("TITLE", title),
            tag("ALBUM", album),
            tag("ARTIST", "Artist"),
            tag("DATE", year.trim_end_matches(')')),
        ];
        (album.to_owned(), tags)
    }

    /// The Soulseek client: a download completes with the tags its name gives. `downloads` counts them per album,
    /// across every host of a test: a second download of an album is the bug.
    struct Tagged(Downloads);

    impl SlskBackend for Tagged {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(TaggedClient(self.0.clone()))
        }
    }

    struct TaggedClient(Downloads);

    impl Client for TaggedClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 50300,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            _progress: SlskProgress,
        ) -> ClientFuture<'a, u64> {
            let (album, tags) = tags_of(filename);
            *self.0.lock().unwrap().entry(album).or_default() += 1;
            let bytes = flac(&tags, 32 * 1024);
            Box::pin(async move {
                std::fs::write(dest, &bytes).map_err(|error| error.to_string())?;
                Ok(bytes.len() as u64)
            })
        }

        fn close(&self) {}
    }

    /// Downloads that are synthetic M4A files holding their URL; `at` is the mtime (seconds) of each download, or
    /// `None` for the time of the write.
    struct Synthetic {
        at: Option<u64>,
    }

    fn m4a(body: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0, 0, 0, 24];
        bytes.extend_from_slice(b"ftypM4A ");
        bytes.extend_from_slice(body);
        bytes
    }

    impl youtube::Backend for Synthetic {
        fn info(&self, _query: &str, _timeout_ms: f64) -> youtube::BackendFuture<Value> {
            Box::pin(async { Ok(json!({ "entries": [] })) })
        }

        fn download(
            &self,
            url: &str,
            out_dir: &Path,
            _controller: Controller,
            _on_progress: youtube::ProgressFn,
        ) -> youtube::BackendFuture<PathBuf> {
            let path = out_dir.join("audio.m4a");
            let bytes = m4a(url.as_bytes());
            let at = self.at;
            Box::pin(async move {
                std::fs::write(&path, &bytes).map_err(|error| youtube::BackendError {
                    message: error.to_string(),
                    status: None,
                })?;
                if let Some(at) = at {
                    set_mtime(&path, at);
                }
                Ok(path)
            })
        }
    }

    struct NoPictures;

    impl youtube::Fetch for NoPictures {
        fn fetch(
            &self,
            _url: &str,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<youtube::Fetched, String>> + Send>>
        {
            Box::pin(async {
                Ok(youtube::Fetched {
                    status: 404,
                    content_type: None,
                    body: Vec::new(),
                })
            })
        }
    }

    #[derive(Default)]
    struct HostOpts {
        soulseek: bool,
        move_file: Option<MoveFile>,
        import_wait_ms: Option<u64>,
        announce_timeout_ms: Option<u64>,
        youtube_at: Option<u64>,
        /// Every download (Soulseek's and the save providers') runs until the save ends and counts
        /// itself here (jobs-across-restart.test.js `stallingDownload`).
        stalling: Option<Arc<AtomicUsize>>,
        /// The startup backfills the channel (`mirrorChannel`).
        mirror_channel: bool,
        /// The save providers' downloads, in place of [`Synthetic`] and [`Stalling`].
        youtube: Option<Arc<dyn youtube::Backend>>,
    }

    /// A download that never finishes: it ends when its save is aborted.
    struct Stalling(Arc<AtomicUsize>);

    impl youtube::Backend for Stalling {
        fn info(&self, _query: &str, _timeout_ms: f64) -> youtube::BackendFuture<Value> {
            Box::pin(async { Ok(json!({ "entries": [] })) })
        }

        fn download(
            &self,
            _url: &str,
            _out_dir: &Path,
            controller: Controller,
            _on_progress: youtube::ProgressFn,
        ) -> youtube::BackendFuture<PathBuf> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                controller.aborted().await;
                Err(youtube::BackendError {
                    message: "aborted".to_owned(),
                    status: None,
                })
            })
        }
    }

    impl SlskBackend for Stalling {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(StallingClient {
                downloads: self.0.clone(),
                closed: Arc::default(),
            })
        }
    }

    /// The Soulseek client of [`Stalling`]: a download ends only when it is cancelled or the
    /// client closes.
    struct StallingClient {
        downloads: Arc<AtomicUsize>,
        closed: Arc<AtomicBool>,
    }

    impl Client for StallingClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 50300,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            _filename: &'a str,
            _dest: &'a Path,
            cancel: Arc<AtomicBool>,
            _progress: SlskProgress,
        ) -> ClientFuture<'a, u64> {
            self.downloads.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                while !cancel.load(Ordering::SeqCst) && !self.closed.load(Ordering::SeqCst) {
                    sleep(10).await;
                }
                Err("client closed".to_owned())
            })
        }

        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    /// One test's folders, node and clients (`setup`).
    struct Bench {
        _root: tempfile::TempDir,
        storage: PathBuf,
        watch: PathBuf,
        node: Arc<FakeNode>,
        stall: Arc<Stall>,
        downloads: Downloads,
    }

    impl Bench {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let storage = root.path().join("storage");
            let watch = root.path().join("import");
            std::fs::create_dir_all(&storage).unwrap();
            std::fs::create_dir_all(&watch).unwrap();
            let node = FakeNode::new();
            let stall = Stall::new();
            *node.stall.lock().unwrap() = Some(stall.clone());
            Self {
                _root: root,
                storage,
                watch,
                node,
                stall,
                downloads: Arc::default(),
            }
        }

        async fn host(&self, opts: HostOpts) -> Host {
            let host = self.opened(opts);
            host.startup().await;
            host
        }

        /// The host as `createMirrorHost` has it before its startup (the backfill, the import)
        /// runs: [`MirrorHost::startup`] is the caller's.
        fn opened(&self, opts: HostOpts) -> Host {
            let defaults = MirrorOptions::default();
            let soulseek = if opts.soulseek {
                let defaults = SoulseekSettings::default();
                let backend: Arc<dyn SlskBackend> = match &opts.stalling {
                    Some(downloads) => Arc::new(Stalling(downloads.clone())),
                    None => Arc::new(Tagged(self.downloads.clone())),
                };
                SoulseekSettings {
                    user: "alice".to_owned(),
                    pass: "secret".to_owned(),
                    durable: true,
                    backend: Some(backend),
                    move_file: opts.move_file.unwrap_or(defaults.move_file.clone()),
                    ..defaults
                }
            } else {
                SoulseekSettings::default()
            };
            let backend: Arc<dyn youtube::Backend> = match (opts.youtube, &opts.stalling) {
                (Some(backend), _) => backend,
                (None, Some(downloads)) => Arc::new(Stalling(downloads.clone())),
                (None, None) => Arc::new(Synthetic {
                    at: opts.youtube_at,
                }),
            };
            Arc::new(MirrorHost::open(
                self.node.clone(),
                None,
                Arc::new(LocalMirrorFiles),
                Arc::new(Factory),
                Arc::new(RechunkFactory),
                Feeds::new(),
                Vec::new(),
                MirrorOptions {
                    storage: self.storage.to_string_lossy().into_owned(),
                    mirror_channel: opts.mirror_channel,
                    rechunk: false,
                    watch_dir: Some(self.watch.to_string_lossy().into_owned()),
                    soulseek,
                    youtube: YoutubeSettings {
                        backend: Some(backend),
                        fetch: Arc::new(NoPictures),
                        ..YoutubeSettings::default()
                    },
                    poll_interval_ms: 0,
                    import_wait_ms: opts.import_wait_ms.unwrap_or(defaults.import_wait_ms),
                    announce_timeout_ms: opts.announce_timeout_ms.unwrap_or(200),
                    ..defaults
                },
            ))
        }

        async fn slsk(&self, move_file: Option<MoveFile>) -> Host {
            self.host(HostOpts {
                soulseek: true,
                move_file,
                ..HostOpts::default()
            })
            .await
        }

        async fn youtube(&self, import_wait_ms: Option<u64>, at: Option<u64>) -> Host {
            self.host(HostOpts {
                import_wait_ms,
                youtube_at: at,
                ..HostOpts::default()
            })
            .await
        }

        fn jobs_file(&self) -> PathBuf {
            self.storage.join("soulseek-jobs.json")
        }

        fn downloads(&self, album: &str) -> u32 {
            self.downloads
                .lock()
                .unwrap()
                .get(album)
                .copied()
                .unwrap_or(0)
        }

        /// The tracks placed in the album folders whose name holds `album`, sorted.
        fn files(&self, album: &str) -> Vec<String> {
            let mut out: Vec<String> = names(&self.watch)
                .into_iter()
                .filter(|dir| dir.contains(album))
                .flat_map(|dir| names(&self.watch.join(dir)))
                .filter(|name| name.ends_with(".flac"))
                .collect();
            out.sort();
            out
        }

        /// The media files that the saves of `album` placed.
        fn media(&self, album: &str) -> Vec<String> {
            names(&self.watch)
                .into_iter()
                .filter(|dir| dir.starts_with(&format!("Late - {album}")))
                .flat_map(|dir| names(&self.watch.join(dir)))
                .filter(|name| name.ends_with(".m4a"))
                .collect()
        }

        /// The import ledger, or `{}` before its first record.
        fn ledger(&self) -> Value {
            std::fs::read_to_string(self.storage.join("mirror-watch.json"))
                .map(|text| serde_json::from_str(&text).unwrap())
                .unwrap_or_else(|_| json!({}))
        }
    }

    fn job(host: &Host, id: &str) -> Value {
        host.get_provider_job(id).expect("the job is listed")
    }

    fn error(job: &Value) -> String {
        job["error"].as_str().unwrap_or_default().to_owned()
    }

    fn note(job: &Value) -> String {
        job["note"].as_str().unwrap_or_default().to_owned()
    }

    /// No Retry is offered: a Retry would download the album a second time.
    fn no_retry(job: &Value) -> bool {
        job.get("retryable").is_none_or(Value::is_null)
    }

    async fn ingested(host: &Host) -> u64 {
        host.run("watch-dir", Value::Null)
            .await
            .expect("the import ran")["ingested"]
            .as_u64()
            .expect("ingested")
    }

    /// One import, whose outcome a caller that polls does not need: the folder may be busy.
    async fn scan(host: &Host) {
        if let Err(err) = host.run("watch-dir", Value::Null).await {
            eprintln!("watch-dir scan: {err:?}");
        }
    }

    fn slsk_files(album: &str, tracks: &[&str]) -> Value {
        tracks
            .iter()
            .map(|name| json!({ "filename": format!("@@m\\Artist\\{album} (2001)\\{name}.flac"), "size": 100 }))
            .collect()
    }

    async fn start(
        host: &Host,
        album: &str,
        wait: bool,
        tracks: &[&str],
    ) -> Result<Value, MirrorError> {
        host.mirror_provider(
            "soulseek",
            json!({ "username": "bob", "files": slsk_files(album, tracks), "wait": wait }),
        )
        .await
    }

    /// A save that waits: its job id once it answers, which a held library write must not stop.
    async fn mirror_album(host: &Host, album: &str) -> String {
        let res = within(20_000, start(host, album, true, &["01 - One"]))
            .await
            .expect("the mirror never answered: its library write holds it")
            .expect("the mirror answered");
        res["jobId"].as_str().unwrap().to_owned()
    }

    /// A save that does not wait: its job id at once.
    async fn queue(host: &Host, album: &str, tracks: &[&str]) -> String {
        let res = start(host, album, false, tracks).await.expect("queued");
        res["job"]["jobId"].as_str().unwrap().to_owned()
    }

    #[tokio::test]
    async fn a_soulseek_write_that_stalls_keeps_the_job_open_with_its_reason_until_the_late_write_lands()
     {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        bench.stall.set(StallMode::Hold);
        let first = mirror_album(&host, "First").await;
        assert_eq!(
            bench.stall.held().len(),
            1,
            "the import wrote the track once"
        );
        let open = job(&host, &first);
        assert_eq!(
            open["status"], "announcing",
            "not done while the track is not in the library"
        );
        assert_eq!(open["phase"], "importing");
        assert!(error(&open).contains("took over 1 s"), "{open}");
        sleep(1_000).await;
        let open = job(&host, &first);
        assert_eq!(
            open["status"], "announcing",
            "still open, still not done, after five times the limit"
        );
        assert!(
            no_retry(&open),
            "a Retry would download the album a second time"
        );
        assert_eq!(
            ingested(&host).await,
            0,
            "a scan while the write runs does not put it again"
        );
        assert_eq!(bench.stall.held().len(), 1);
        let held = bench.stall.held()[0].clone();
        held.release();
        until!(
            "the late write finishes the job",
            job(&host, &first)["status"] == "done"
        );
        let done = job(&host, &first);
        assert_eq!(done["error"], Value::Null);
        assert_eq!(done["sha256s"], json!([held.sha256()]));
        assert!(
            bench.stall.in_library(&held.sha256()),
            "and the track is in the library"
        );
        assert_eq!(
            host.retry_provider_job(&first).unwrap()["status"],
            "done",
            "Retry after the late write does nothing"
        );
        host.wake_provider_jobs();
        assert_eq!(
            ingested(&host).await,
            0,
            "the file is recorded: no scan imports it again"
        );
        assert_eq!(bench.downloads("First"), 1, "downloaded once");
        assert_eq!(bench.files("First").len(), 1, "placed once");
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_write_that_fails_after_the_limit_fails_the_job_and_the_next_import_adds_the_file()
     {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        bench.stall.set(StallMode::Fail);
        let second = mirror_album(&host, "Second").await;
        until!(
            "a failed late write fails the job",
            job(&host, &second)["status"] == "failed"
        );
        let failed = job(&host, &second);
        let reason = error(&failed);
        assert!(
            reason.contains("not added to the library")
                && reason.contains("next import tries it again"),
            "{reason}"
        );
        assert!(no_retry(&failed));
        assert_eq!(
            host.retry_provider_job(&second).unwrap()["status"],
            "failed",
            "Retry does not download it again"
        );
        host.wake_provider_jobs();
        bench.stall.set(StallMode::Pass);
        let import = host.run("watch-dir", Value::Null).await.unwrap();
        assert_eq!(import["ingested"], 1, "the next import adds the saved file");
        assert!(
            bench
                .stall
                .in_library(import["items"][0]["sha256"].as_str().unwrap())
        );
        assert_eq!(bench.downloads("Second"), 1, "downloaded once");
        assert_eq!(bench.files("Second").len(), 1, "placed once");
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_write_that_never_lands_before_a_close_says_so_after_the_restart() {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        bench.stall.set(StallMode::Hold);
        let third = mirror_album(&host, "Third").await;
        assert_eq!(job(&host, &third)["status"], "announcing");
        host.close().await;
        bench.stall.set(StallMode::Pass);
        let host = bench.slsk(None).await;
        let failed = job(&host, &third);
        assert_eq!(failed["status"], "failed");
        assert!(
            error(&failed).contains("closed before the file reached the library"),
            "{failed}"
        );
        assert!(no_retry(&failed));
        // The reopened host imports on start, so one run may find the folder busy or the file already added.
        let never_landed = bench.stall.held().last().unwrap().sha256();
        until!("the next import adds the file whose write never landed", {
            scan(&host).await;
            bench.stall.in_library(&never_landed)
        });
        assert_eq!(bench.downloads("Third"), 1, "downloaded once");
        assert_eq!(bench.files("Third").len(), 1, "placed once");
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_job_whose_process_stops_before_the_import_wrote_is_not_downloaded_again() {
        let bench = Bench::new();
        let stopped_host = bench.slsk(None).await;
        let stop = bench.stall.hold_next_put();
        let fourth = queue(&stopped_host, "Fourth", &["01 - One"]).await;
        until!(
            "the files are placed and the import runs",
            job(&stopped_host, &fourth)["phase"] == "importing"
        );
        let before = bench.stall.landed();
        // The stopped host stays open, as a killed process leaves its files.
        let host = bench.slsk(None).await;
        let failed = job(&host, &fourth);
        assert_eq!(failed["status"], "failed");
        assert!(
            error(&failed).contains("closed before the file reached the library"),
            "{failed}"
        );
        assert!(no_retry(&failed));
        assert_eq!(
            host.retry_provider_job(&fourth).unwrap()["status"],
            "failed"
        );
        host.wake_provider_jobs();
        until!("the next import adds the placed file", {
            scan(&host).await;
            bench.stall.landed() == before + 1
        });
        sleep(500).await;
        assert_eq!(
            bench.downloads("Fourth"),
            1,
            "the album was not downloaded again"
        );
        assert_eq!(
            bench.files("Fourth"),
            ["01 - One.flac"],
            "and no second copy was placed"
        );
        if stop.send(()).is_err() {
            eprintln!("the stopped host had already ended");
        }
        stopped_host.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_write_that_fails_at_once_fails_the_job_with_the_reason() {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        bench.stall.set(StallMode::Reject);
        let before = bench.stall.landed();
        let fifth = queue(&host, "Fifth", &["01 - One"]).await;
        until!(
            "a write that fails at once fails the job",
            job(&host, &fifth)["status"] == "failed"
        );
        let failed = job(&host, &fifth);
        let reason = error(&failed);
        assert!(
            reason.starts_with("The track was not added to the library: Vault is locked.")
                && reason.contains("next import tries it again"),
            "{reason}"
        );
        assert!(no_retry(&failed));
        assert_eq!(
            host.retry_provider_job(&fifth).unwrap()["status"],
            "failed",
            "Retry does not download it again"
        );
        host.wake_provider_jobs();
        bench.stall.set(StallMode::Pass);
        until!("the next import adds the refused track", {
            scan(&host).await;
            bench.stall.landed() == before + 1
        });
        assert_eq!(bench.downloads("Fifth"), 1);
        assert_eq!(bench.files("Fifth").len(), 1);
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_album_with_one_refused_track_of_two_fails_and_says_how_many_are_missing() {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        bench.stall.set(StallMode::RejectOnce);
        let before = bench.stall.landed();
        let sixth = queue(&host, "Sixth", &["01 - One", "02 - Two"]).await;
        until!(
            "one refused track of two fails the job",
            job(&host, &sixth)["status"] == "failed"
        );
        let reason = error(&job(&host, &sixth));
        assert!(
            reason.starts_with("1 of 2 tracks were not added to the library: Vault is locked."),
            "{reason}"
        );
        assert_eq!(
            bench.stall.landed(),
            before + 1,
            "the other track is in the library"
        );
        assert_eq!(host.retry_provider_job(&sixth).unwrap()["status"], "failed");
        host.wake_provider_jobs();
        until!("the next import adds the refused track", {
            scan(&host).await;
            bench.stall.landed() == before + 2
        });
        sleep(300).await;
        assert_eq!(
            bench.downloads("Sixth"),
            2,
            "each track was downloaded once"
        );
        assert_eq!(bench.files("Sixth"), ["01 - One.flac", "02 - Two.flac"]);
        host.close().await;
    }

    /// `crash`: the host stops right after the first file of `album` moved, and `jobs` keeps the job file as it
    /// was at that moment, as a killed process leaves it. `fail_moves`: every move stops part way and leaves a part
    /// copy in the temp folder that the plugin gives the move.
    #[derive(Default)]
    struct Crash {
        album: Option<String>,
        jobs: Option<Vec<u8>>,
        fail_moves: bool,
    }

    fn crashing_move(jobs_file: PathBuf, crash: Arc<Mutex<Crash>>) -> MoveFile {
        Arc::new(move |from, to, part_dir| {
            let mut crash = crash.lock().unwrap();
            if crash.fail_moves {
                let bytes = std::fs::read(from)?;
                std::fs::write(part_dir.join("part"), &bytes[..100])?;
                return Err(std::io::Error::other("disk is full"));
            }
            std::fs::rename(from, to)?;
            let hit = crash
                .album
                .as_deref()
                .is_some_and(|album| to.to_string_lossy().contains(album));
            if !hit || crash.jobs.is_some() {
                return Ok(());
            }
            crash.jobs = Some(std::fs::read(&jobs_file)?);
            Err(std::io::Error::other("the process stopped"))
        })
    }

    /// Starts a two-track save of `album` that stops after its first move, closes the host, and puts back the job
    /// file of that moment. Answers the job id.
    async fn stop_between_moves(bench: &Bench, crash: &Arc<Mutex<Crash>>, album: &str) -> String {
        let mover = crashing_move(bench.jobs_file(), crash.clone());
        let host = bench.slsk(Some(mover)).await;
        crash.lock().unwrap().album = Some(album.to_owned());
        let id = queue(&host, album, &["01 - One", "02 - Two"]).await;
        until!(
            "the process stopped after the first move",
            job(&host, &id)["status"] == "failed"
        );
        let jobs = crash
            .lock()
            .unwrap()
            .jobs
            .take()
            .expect("the job file of that moment");
        assert_eq!(
            bench.files(album).len(),
            1,
            "one track moved, one still in the download folder"
        );
        host.close().await;
        std::fs::write(bench.jobs_file(), jobs).unwrap();
        crash.lock().unwrap().album = None;
        id
    }

    #[tokio::test]
    async fn a_soulseek_restart_after_a_stop_between_two_moves_finishes_them_and_downloads_nothing_again()
     {
        let bench = Bench::new();
        let crash = Arc::new(Mutex::new(Crash::default()));
        let seventh = stop_between_moves(&bench, &crash, "Seventh").await;
        let before = bench.stall.landed();
        let host = bench
            .slsk(Some(crashing_move(bench.jobs_file(), crash.clone())))
            .await;
        let failed = job(&host, &seventh);
        assert_eq!(failed["status"], "failed");
        assert!(
            error(&failed).contains("closed before the file reached the library"),
            "{failed}"
        );
        assert!(no_retry(&failed));
        assert_eq!(
            bench.files("Seventh"),
            ["01 - One.flac", "02 - Two.flac"],
            "the restart moved the rest"
        );
        assert_eq!(
            host.retry_provider_job(&seventh).unwrap()["status"],
            "failed"
        );
        host.wake_provider_jobs();
        until!("the next import adds both tracks", {
            scan(&host).await;
            bench.stall.landed() == before + 2
        });
        sleep(500).await;
        assert_eq!(
            bench.downloads("Seventh"),
            2,
            "each track was downloaded once"
        );
        assert_eq!(
            bench.files("Seventh"),
            ["01 - One.flac", "02 - Two.flac"],
            "and placed once"
        );
        host.close().await;
    }

    #[tokio::test]
    async fn a_soulseek_restart_that_cannot_move_the_rest_keeps_the_download_until_a_later_restart_moves_it()
     {
        let bench = Bench::new();
        let crash = Arc::new(Mutex::new(Crash::default()));
        let eighth = stop_between_moves(&bench, &crash, "Eighth").await;
        let work_dir = bench.storage.join(format!(".slsk-job-{eighth}"));
        let left = names(&work_dir).remove(0);
        let full_size = std::fs::metadata(work_dir.join(&left)).unwrap().len();
        let before = bench.stall.landed();
        crash.lock().unwrap().fail_moves = true;
        let host = bench
            .slsk(Some(crashing_move(bench.jobs_file(), crash.clone())))
            .await;
        crash.lock().unwrap().fail_moves = false;
        let failed = job(&host, &eighth);
        assert_eq!(failed["status"], "failed");
        assert!(
            error(&failed)
                .contains("Moving the saved files into the import folder failed: disk is full"),
            "{failed}"
        );
        assert!(no_retry(&failed));
        assert_eq!(
            names(&work_dir),
            [left.as_str()],
            "the only full copy is kept"
        );
        assert_eq!(
            bench.files("Eighth").len(),
            1,
            "the part copy is not imported"
        );
        until!("the next import adds the track that was moved", {
            scan(&host).await;
            bench.stall.landed() == before + 1
        });
        host.close().await;
        let host = bench
            .slsk(Some(crashing_move(bench.jobs_file(), crash.clone())))
            .await;
        let reason = error(&job(&host, &eighth));
        assert!(
            reason.contains("closed before the file reached the library"),
            "{reason}"
        );
        assert_eq!(
            bench.files("Eighth"),
            ["01 - One.flac", "02 - Two.flac"],
            "the next restart moved it"
        );
        let moved = names(&bench.watch)
            .into_iter()
            .find(|dir| dir.contains("Eighth"))
            .unwrap();
        assert!(
            names(&bench.watch)
                .iter()
                .all(|name| !name.starts_with(".slsk-part-")),
            "the temp folder with the part copy was removed"
        );
        assert_eq!(
            std::fs::metadata(bench.watch.join(moved).join(&left))
                .unwrap()
                .len(),
            full_size,
            "the full file, not a part copy"
        );
        until!("the next import adds it", {
            scan(&host).await;
            bench.stall.landed() == before + 2
        });
        sleep(300).await;
        assert_eq!(
            bench.downloads("Eighth"),
            2,
            "each track was downloaded once"
        );
        host.close().await;
    }

    /// Polls `host.close()` once, so the close has begun (every plugin's stop has started), then runs `meanwhile`
    /// and answers whether the close ends within `ms`.
    async fn close_while(host: &Host, ms: u64, meanwhile: impl FnOnce()) -> bool {
        let mut closing = Box::pin(host.close());
        let done =
            std::future::poll_fn(|cx| std::task::Poll::Ready(closing.as_mut().poll(cx).is_ready()))
                .await;
        meanwhile();
        done || within(ms, closing).await.is_some()
    }

    #[tokio::test]
    async fn a_soulseek_album_whose_import_stops_at_a_close_after_its_first_track_is_not_done_and_the_restart_says_so()
     {
        let bench = Bench::new();
        let tracks = ["01 - One", "02 - Two"];
        let host = bench.slsk(None).await;

        // Control: with no close, the album is done with both tracks.
        let whole = within(20_000, start(&host, "Whole", true, &tracks))
            .await
            .expect("the save answered")
            .expect("the save ended well");
        let done = job(&host, whole["jobId"].as_str().unwrap());
        assert_eq!(done["status"], "done");
        let appends = bench.stall.appends();
        assert_eq!(appends.len(), 2);
        let mut shas: Vec<Value> = done["sha256s"].as_array().unwrap().clone();
        let mut written: Vec<Value> = appends.iter().map(|op| op["sha256"].clone()).collect();
        shas.sort_by_key(Value::to_string);
        written.sort_by_key(Value::to_string);
        assert_eq!(shas, written);

        // Another album's file with the name of the second track: the same import writes it first, and it is not
        // this save's.
        let other = bench.watch.join("Artist - Aaa (2001)/02 - Two.flac");
        std::fs::create_dir_all(other.parent().unwrap()).unwrap();
        let tag = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        std::fs::write(
            &other,
            flac(
                &[
                    tag("TRACKNUMBER", "2"),
                    tag("TITLE", "Other"),
                    tag("ALBUM", "Aaa"),
                    tag("ARTIST", "Artist"),
                    tag("DATE", "2001"),
                ],
                32 * 1024,
            ),
        )
        .unwrap();
        let other_sha = sha(&other);

        // The host closes while the first track's write runs; that write lands, and the import stops before the
        // second.
        bench.stall.set(StallMode::Hold);
        let halted = tokio::spawn({
            let host = host.clone();
            async move {
                within(20_000, start(&host, "Halt", true, &tracks))
                    .await
                    .is_some()
            }
        });
        let mut own: Option<Arc<Held>> = None;
        until!("the first track write started", {
            for held in bench.stall.held() {
                if held.sha256() == other_sha {
                    held.release();
                } else {
                    own = Some(held);
                }
            }
            own.is_some()
        });
        let own = own.unwrap();
        assert!(
            close_while(&host, 20_000, || own.release()).await,
            "the host stopped"
        );
        assert!(halted.await.unwrap(), "the save ended");
        assert!(
            bench.stall.in_library(&other_sha),
            "the other file landed in the same import"
        );
        assert_eq!(
            bench.stall.appends().len(),
            4,
            "the import stopped before the second track"
        );
        let saved: Value = serde_json::from_str(&text(&bench.jobs_file())).unwrap();
        let entry = saved["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|job| {
                job["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["filename"].as_str().unwrap().contains("Halt"))
            })
            .expect("the saved job")
            .clone();
        assert_ne!(entry["status"], "done", "the saved job is not done");

        // After the restart, the job says the album did not reach the library, offers no Retry that downloads
        // again, and both saved files stay; the next import adds the second track once.
        bench.stall.set(StallMode::Pass);
        let host = bench.slsk(None).await;
        let failed = job(&host, entry["id"].as_str().unwrap());
        assert_eq!(failed["status"], "failed");
        assert!(
            error(&failed).contains("closed before the file reached the library"),
            "{failed}"
        );
        assert!(no_retry(&failed));
        assert_eq!(bench.files("Halt").len(), 2);
        let halt = names(&bench.watch)
            .into_iter()
            .find(|dir| dir.contains("Halt"))
            .unwrap();
        let saved_sha = |name: &str| sha(&bench.watch.join(&halt).join(name));
        let (one, two) = (saved_sha("01 - One.flac"), saved_sha("02 - Two.flac"));
        assert_eq!(
            own.sha256(),
            one,
            "the write that landed at the close was the first track"
        );
        assert!(bench.stall.in_library(&one));
        // The reopened host imports on start, so one run may find the folder busy or the track already added.
        until!("the next import adds the second track", {
            scan(&host).await;
            bench.stall.in_library(&two)
        });
        let appends = bench.stall.appends();
        assert_eq!(appends.len(), 5);
        assert_eq!(
            appends[4]["sha256"], two,
            "the one write after the restart is the second track"
        );
        assert_eq!(ingested(&host).await, 0, "and adds it once");
        assert_eq!(bench.files("Halt").len(), 2);
        host.close().await;
    }

    /// The answer of a save that waits, or `{ error }` when it fails.
    async fn save_wait(host: &Host, name: &str, mut payload: Value) -> Value {
        payload["wait"] = json!(true);
        host.mirror_provider(name, payload)
            .await
            .unwrap_or_else(|error| json!({ "error": error.message }))
    }

    async fn save_one(host: &Host, album: &str, video_id: &str) -> Value {
        save_wait(
            host,
            "youtube",
            json!({ "artist": "Held", "album": album, "tracks": [{ "videoId": video_id, "title": album }] }),
        )
        .await
    }

    /// A save of `n` tracks for each provider that ends its save with `finishSave`. Each URL is new for each album.
    fn late_save(provider: &str, album: &str, n: usize, seed: char) -> Value {
        let encoded = album.replace(' ', "%20");
        let tracks: Vec<Value> = (1..=n)
            .map(|i| match provider {
                "youtube" => json!({
                    "videoId": format!("{}{i}", seed.to_string().repeat(10)),
                    "title": format!("Track {i}")
                }),
                "soundcloud" => json!({
                    "url": format!("https://soundcloud.com/late/{encoded}-{i}"),
                    "title": format!("Track {i}")
                }),
                _ => json!({
                    "url": format!("https://rumble.com/v{encoded}-{i}.html"),
                    "title": format!("Track {i}")
                }),
            })
            .collect();
        let mut payload = json!({ "artist": "Late", "album": album, "tracks": tracks });
        if provider == "rumble" {
            payload["audio"] = json!(true);
        }
        payload
    }

    fn absent(value: &Value, key: &str) -> bool {
        value.get(key).is_none_or(Value::is_null)
    }

    #[tokio::test]
    async fn a_youtube_save_whose_library_write_is_slow_is_imported_once_the_write_lands_not_reported_as_failed()
     {
        let bench = Bench::new();
        let host = bench.youtube(None, None).await;
        bench.stall.set(StallMode::Slow);
        let ok = save_wait(
            &host,
            "youtube",
            json!({ "artist": "Slow", "album": "Write", "tracks": [{ "videoId": "aaaaaaaaaa1", "title": "One" }] }),
        )
        .await;
        assert_eq!(ok["files"], 1, "{ok}");
        assert_eq!(ok["ingested"], 1, "the slow write counts as imported");
        assert_eq!(ok["skipped"], json!([]));
        let done = job(&host, ok["jobId"].as_str().unwrap());
        assert_eq!(done["status"], "done");
        assert!(absent(&done, "note"), "no track is reported as not saved");
        assert_eq!(done["sha256s"].as_array().unwrap().len(), 1);
        assert!(bench.stall.in_library(done["sha256s"][0].as_str().unwrap()));
        assert_eq!(bench.stall.appends().len(), 1, "written once");
        bench.stall.set(StallMode::Pass);
        assert_eq!(
            ingested(&host).await,
            0,
            "and recorded: no scan imports it again"
        );
        host.close().await;
    }

    #[tokio::test]
    async fn a_youtube_save_whose_library_write_never_lands_ends_after_its_wait_and_the_write_is_recorded_once_when_it_lands()
     {
        let bench = Bench::new();
        let host = bench.youtube(Some(1_000), None).await;
        bench.stall.set(StallMode::Hold);
        let held = within(20_000, save_one(&host, "First", "aaaaaaaaaa1"))
            .await
            .expect("the save answered while its library write still runs");
        assert_eq!(held["files"], 1, "{held}");
        assert_eq!(held["ingested"], 0, "the write has not landed");
        assert_eq!(held["pending"], 1);
        let id = held["jobId"].as_str().unwrap().to_owned();
        let open = job(&host, &id);
        assert_eq!(
            [&open["status"], &open["phase"]],
            ["announcing", "importing"],
            "not done yet"
        );
        assert!(
            note(&open).contains("1 of 1 tracks are still being added to the library"),
            "{open}"
        );
        assert_eq!(open["sha256s"], json!([]));
        assert_eq!(bench.stall.held().len(), 1);

        bench.stall.set(StallMode::Pass);
        let next = within(20_000, save_one(&host, "Second", "aaaaaaaaaa2"))
            .await
            .expect("the next save ran");
        assert_eq!(next["ingested"], 1, "{next}");
        assert!(
            bench
                .stall
                .in_library(next["items"][0]["sha256"].as_str().unwrap())
        );
        assert_eq!(ingested(&host).await, 0, "no scan puts the held file again");
        assert_eq!(bench.stall.appends().len(), 2, "one write per track");

        let first = bench.stall.held()[0].clone();
        first.release();
        until!(
            "the held write lands",
            bench.stall.in_library(&first.sha256())
        );
        until!(
            "the job is done once its write lands",
            job(&host, &id)["status"] == "done"
        );
        let done = job(&host, &id);
        assert_eq!(done["sha256s"], json!([first.sha256()]));
        assert!(
            absent(&done, "note"),
            "no track is reported as pending or not saved"
        );
        sleep(200).await;
        assert_eq!(
            ingested(&host).await,
            0,
            "the ledger records the late write"
        );
        assert_eq!(bench.stall.appends().len(), 2, "still one write per track");
        host.close().await;
    }

    #[tokio::test]
    async fn each_provider_shows_a_late_library_write_as_pending_until_it_settles_and_keeps_the_file_of_a_write_that_fails()
     {
        let bench = Bench::new();
        let host = bench.youtube(Some(1_000), None).await;
        for name in ["youtube", "soundcloud", "rumble"] {
            // One write lands late, one fails late.
            let album = format!("Split {name}");
            bench.stall.set(StallMode::Hold);
            let from = bench.stall.held().len();
            let before = bench.stall.appends().len();
            let res = within(
                20_000,
                save_wait(&host, name, late_save(name, &album, 2, 'b')),
            )
            .await
            .unwrap_or_else(|| panic!("{name}: the save answered while its writes still run"));
            assert_eq!(
                [
                    &res["error"],
                    &res["files"],
                    &res["ingested"],
                    &res["pending"]
                ],
                [&Value::Null, &json!(2), &json!(0), &json!(2)],
                "{name}: {res}"
            );
            let id = res["jobId"].as_str().unwrap().to_owned();
            let open = job(&host, &id);
            assert_eq!(
                [&open["status"], &open["phase"], &open["sha256s"]],
                [&json!("announcing"), &json!("importing"), &json!([])],
                "{name}: not done while its writes run"
            );
            let pending = note(&open);
            assert!(
                pending.starts_with("2 of 2 ")
                    && pending.contains(" are still being added to the library"),
                "{name}: {pending}"
            );
            let held = bench.stall.held();
            let (lands, fails) = (held[from].clone(), held[from + 1].clone());
            lands.release();
            until!(
                format!("{name}: the write that landed counts"),
                job(&host, &id)["sha256s"].as_array().unwrap().len() == 1
            );
            let open = job(&host, &id);
            assert_eq!(open["status"], "announcing", "{name}: one write still runs");
            let pending = note(&open);
            assert!(
                pending.starts_with("1 of 2 ")
                    && pending.contains(" are still being added to the library"),
                "{name}: {pending}"
            );
            bench.stall.set(StallMode::Pass);
            fails.fail();
            until!(
                format!("{name}: done once each write settled"),
                job(&host, &id)["status"] == "done"
            );
            let done = job(&host, &id);
            assert_eq!(done["sha256s"], json!([lands.sha256()]));
            assert!(bench.stall.in_library(&lands.sha256()));
            let skipped = done["skipped"].as_array().unwrap();
            assert_eq!(skipped.len(), 1, "{name}: {done}");
            assert!(
                skipped[0]["error"]
                    .as_str()
                    .unwrap()
                    .contains("Adding to the library failed"),
                "{name}: {done}"
            );
            let saved = note(&done);
            assert!(
                saved.contains("1 of 2 ") && saved.contains(" not saved"),
                "{name}: {saved}"
            );
            assert!(!saved.contains("still being added"), "{name}: {saved}");
            assert_eq!(bench.media(&album).len(), 2, "{name}: both files stay");
            assert_eq!(
                bench.stall.appends().len() - before,
                2,
                "{name}: one write per file"
            );
            sleep(200).await;
            assert_eq!(ingested(&host).await, 1, "{name}: the next import adds it");
            assert_eq!(ingested(&host).await, 0, "{name}: once");
            assert_eq!(
                bench.stall.appends().len() - before,
                3,
                "{name}: no second write of the landed file"
            );

            // The only write fails late: the job fails, and the file stays for the next import.
            let gone = format!("Gone {name}");
            bench.stall.set(StallMode::Hold);
            let one = within(
                20_000,
                save_wait(&host, name, late_save(name, &gone, 1, 'c')),
            )
            .await
            .unwrap_or_else(|| panic!("{name}: the second save answered"));
            assert_eq!(
                [&one["error"], &one["pending"]],
                [&Value::Null, &json!(1)],
                "{name}: {one}"
            );
            bench.stall.set(StallMode::Pass);
            bench.stall.held().last().unwrap().fail();
            let gone_id = one["jobId"].as_str().unwrap().to_owned();
            until!(
                format!("{name}: a save with no file imported fails"),
                job(&host, &gone_id)["status"] == "failed"
            );
            let reason = error(&job(&host, &gone_id));
            assert!(
                reason.contains("could not import the saved ")
                    && reason.contains("Adding to the library failed"),
                "{name}: {reason}"
            );
            assert_eq!(bench.media(&gone).len(), 1, "{name}: its file stays");
            sleep(200).await;
            assert_eq!(ingested(&host).await, 1, "{name}: the next import adds it");
        }
        bench.stall.release_all();
        host.close().await;
    }

    /// The import stops at a close before the second of two tracks; `settle` ends the held first write once the close
    /// has begun. Answers the job as the closed host shows it, and the held write.
    async fn stop_during_first_write(settle: fn(&Held)) -> (Value, Arc<Held>) {
        let bench = Bench::new();
        // Longer than the test takes to settle the write: the close waits for it, not for this limit.
        let host = bench
            .host(HostOpts {
                announce_timeout_ms: Some(5_000),
                ..HostOpts::default()
            })
            .await;
        bench.stall.set(StallMode::Hold);
        let queued = host
            .mirror_provider("youtube", late_save("youtube", "Stop", 2, 'd'))
            .await
            .expect("queued");
        until!("the first write started", bench.stall.held().len() == 1);
        let held = bench.stall.held()[0].clone();
        assert!(
            close_while(&host, 10_000, || settle(&held)).await,
            "the host stopped"
        );
        assert_eq!(
            bench.stall.appends().len(),
            1,
            "the import stopped before the second track"
        );
        assert_eq!(bench.media("Stop").len(), 2, "both files stay");
        let id = queued["job"]["jobId"].as_str().unwrap();
        (job(&host, id), held)
    }

    #[tokio::test]
    async fn a_save_whose_first_write_fails_at_a_close_does_not_count_its_second_track() {
        let (job, _) = stop_during_first_write(Held::fail).await;
        assert_ne!(job["status"], "done", "no track was imported: {job}");
        assert_eq!(
            job.get("sha256s").cloned().unwrap_or(json!([])),
            json!([]),
            "{job}"
        );
    }

    #[tokio::test]
    async fn a_save_whose_first_write_lands_at_a_close_counts_only_that_track_and_names_the_track_never_reached()
     {
        let (job, held) = stop_during_first_write(Held::release).await;
        assert_eq!(job["status"], "done", "{job}");
        assert_eq!(job["sha256s"], json!([held.sha256()]));
        assert!(note(&job).contains("1 of 2 tracks not saved"), "{job}");
        let skipped: Vec<Value> = job["skipped"]
            .as_array()
            .unwrap()
            .iter()
            .map(|skip| json!([skip["title"], skip["error"]]))
            .collect();
        assert_eq!(
            skipped,
            [json!([
                "Track 2",
                "Not imported: The import did not add this file. The next import adds it."
            ])]
        );
    }

    #[tokio::test]
    async fn a_placed_file_that_the_ledger_already_records_counts_as_imported_with_its_recorded_sha256()
     {
        let bench = Bench::new();
        let at = 1_700_000_000;
        let url = "https://www.youtube.com/watch?v=eeeeeeeeee1";
        let recorded = "e".repeat(64);
        std::fs::write(
            bench.storage.join("mirror-watch.json"),
            json!({
                "Late - Known [YouTube]/01 - Track 1.m4a": {
                    "size": 12 + url.len(), "mtimeMs": at * 1000, "id": "recorded", "sha256": recorded
                }
            })
            .to_string(),
        )
        .unwrap();
        let host = bench.youtube(None, Some(at)).await;
        let res = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Known", 1, 'e')),
        )
        .await
        .expect("the save answered");
        assert_eq!(
            [&res["error"], &res["files"], &res["ingested"]],
            [&Value::Null, &json!(1), &json!(0)],
            "nothing new to write: {res}"
        );
        assert_eq!(bench.stall.appends().len(), 0);
        let done = job(&host, res["jobId"].as_str().unwrap());
        assert_eq!(
            [&done["status"], &done["sha256s"]],
            [&json!("done"), &json!([recorded])]
        );
        assert!(absent(&done, "note"), "{done}");
        host.close().await;
    }

    #[tokio::test]
    async fn a_placed_file_that_a_held_write_still_covers_is_not_counted_and_is_written_once_after_that_write_fails()
     {
        let bench = Bench::new();
        let host = bench.youtube(Some(1_000), None).await;
        bench.stall.set(StallMode::Hold);
        let first = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Reuse", 1, 'f')),
        )
        .await
        .expect("the first save answered while its write runs");
        assert_eq!(
            [&first["error"], &first["pending"]],
            [&Value::Null, &json!(1)],
            "{first}"
        );
        // The held file moves out of the folder, so the next save of the album places its file under the same name.
        let name = bench.watch.join("Late - Reuse [YouTube]/01 - Track 1.m4a");
        let moved = bench.storage.join("moved.m4a");
        std::fs::rename(&name, &moved).unwrap();
        bench.stall.set(StallMode::Pass);
        let second = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Reuse", 1, 'g')),
        )
        .await
        .expect("the second save answered");
        assert!(
            second["error"]
                .as_str()
                .unwrap_or_default()
                .contains("could not import the saved tracks: The import did not add this file"),
            "{second}"
        );
        assert_eq!(
            ingested(&host).await,
            0,
            "no scan writes a file a held write covers"
        );
        assert_eq!(bench.stall.appends().len(), 1, "only the held write");

        bench.stall.held()[0].fail();
        let id = first["jobId"].as_str().unwrap().to_owned();
        until!(
            "the first save fails once its write fails",
            job(&host, &id)["status"] == "failed"
        );
        assert_eq!(job(&host, &id)["sha256s"], json!([]));
        sleep(200).await;
        assert_eq!(
            ingested(&host).await,
            1,
            "the next import adds the placed file"
        );
        assert_eq!(ingested(&host).await, 0, "once");
        assert_eq!(bench.stall.appends().len(), 2, "one write per file");
        assert!(name.exists() && moved.exists(), "both files stay");
        host.close().await;
    }

    #[tokio::test]
    async fn a_late_write_that_lands_after_its_file_was_replaced_records_only_an_unchanged_file() {
        let bench = Bench::new();
        let at = 1_700_000_000;
        let host = bench.youtube(Some(1_000), Some(at)).await;
        // Control: a late write that lands on its unchanged file is recorded, so no scan writes it again.
        bench.stall.set(StallMode::Hold);
        let kept = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Kept", 1, 'h')),
        )
        .await
        .expect("the control save answered");
        assert_eq!(
            [&kept["error"], &kept["pending"]],
            [&Value::Null, &json!(1)],
            "{kept}"
        );
        let control = bench.stall.held()[0].clone();
        control.release();
        until!(
            "the ledger records the unchanged file",
            bench.ledger()["Late - Kept [YouTube]/01 - Track 1.m4a"]["sha256"] == control.sha256()
        );
        assert_eq!(
            job(&host, kept["jobId"].as_str().unwrap())["status"],
            "done"
        );
        assert_eq!(ingested(&host).await, 0, "no second write of the control");

        let first = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Swap", 1, 'i')),
        )
        .await
        .expect("the first save answered while its write runs");
        assert_eq!(
            [&first["error"], &first["pending"]],
            [&Value::Null, &json!(1)],
            "{first}"
        );
        let name = bench.watch.join("Late - Swap [YouTube]/01 - Track 1.m4a");
        let original = bench.storage.join("original.m4a");
        std::fs::rename(&name, &original).unwrap();
        bench.stall.set(StallMode::Pass);
        let second = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Swap", 1, 'j')),
        )
        .await
        .expect("the second save answered");
        assert!(
            second["error"]
                .as_str()
                .unwrap_or_default()
                .contains("The import did not add this file"),
            "a held write covers it: {second}"
        );
        assert_eq!(
            std::fs::metadata(&name).unwrap().len(),
            std::fs::metadata(&original).unwrap().len(),
            "the same size"
        );
        assert_eq!(mtime_ms(&name), mtime_ms(&original), "and mtime");
        assert_ne!(sha(&name), sha(&original), "other bytes");

        let landed = bench.stall.held()[1].clone();
        landed.release();
        let id = first["jobId"].as_str().unwrap().to_owned();
        until!(
            "the first save is done once its write lands",
            job(&host, &id)["status"] == "done"
        );
        assert_eq!(landed.sha256(), sha(&original));
        assert_eq!(job(&host, &id)["sha256s"], json!([landed.sha256()]));
        let mut added = 0;
        until!("the next import adds the replacement", {
            if let Ok(run) = host.run("watch-dir", Value::Null).await {
                added += run["ingested"].as_u64().unwrap_or(0);
            }
            added > 0
        });
        assert_eq!(added, 1);
        assert!(
            bench.stall.in_library(&sha(&name)),
            "the replacement is in the library"
        );
        assert_eq!(ingested(&host).await, 0, "once");
        assert_eq!(bench.stall.appends().len(), 3, "one write per file");
        assert!(name.exists() && original.exists(), "both files stay");
        host.close().await;
    }

    #[tokio::test]
    async fn a_late_write_whose_file_got_a_new_mtime_but_kept_its_bytes_is_recorded_as_the_file_is_now()
     {
        let bench = Bench::new();
        let at = 1_700_000_000;
        let host = bench.youtube(Some(1_000), Some(at)).await;
        bench.stall.set(StallMode::Hold);
        let res = within(
            20_000,
            save_wait(&host, "youtube", late_save("youtube", "Touch", 1, 'l')),
        )
        .await
        .expect("the save answered while its write runs");
        assert_eq!(
            [&res["error"], &res["pending"]],
            [&Value::Null, &json!(1)],
            "{res}"
        );
        let rel = "Late - Touch [YouTube]/01 - Track 1.m4a";
        let name = bench.watch.join(rel);
        let bytes = sha(&name);
        set_mtime(&name, at + 60);
        bench.stall.set(StallMode::Pass);
        let held = bench.stall.held()[0].clone();
        held.release();
        let id = res["jobId"].as_str().unwrap().to_owned();
        until!(
            "the save is done once its write lands",
            job(&host, &id)["status"] == "done"
        );
        assert_eq!(job(&host, &id)["sha256s"], json!([held.sha256()]));
        assert_eq!(held.sha256(), bytes);
        until!(
            "the ledger records the file",
            bench.ledger()[rel]["sha256"] == bytes
        );
        assert_eq!(
            bench.ledger()[rel]["mtimeMs"],
            json!((at + 60) * 1000),
            "as it is now"
        );
        assert_eq!(
            ingested(&host).await,
            0,
            "no second write of the same bytes"
        );
        assert_eq!(bench.stall.appends().len(), 1);
        assert_eq!(sha(&name), bytes, "the file stays");
        host.close().await;
    }

    #[tokio::test]
    async fn a_host_stops_while_a_youtube_save_waits_for_a_library_write_that_never_lands() {
        let bench = Bench::new();
        // Far longer than the test: only the stop can end the wait.
        let host = bench.youtube(Some(600_000), None).await;
        bench.stall.set(StallMode::Hold);
        let settled = tokio::spawn({
            let host = host.clone();
            async move { save_one(&host, "Stopped", "aaaaaaaaaa3").await }
        });
        until!("the library write started", bench.stall.held().len() == 1);
        sleep(400).await;
        assert!(
            within(10_000, host.close()).await.is_some(),
            "the host stopped"
        );
        assert!(within(1_000, settled).await.is_some(), "the save answered");
        assert_eq!(bench.stall.appends().len(), 1, "written once");
    }

    /// The import adds every file in `album_dir`, then the user removes them all from the library.
    async fn import_then_remove_all(bench: &Bench, host: &Host, album_dir: &Path) {
        until!("the import adds every file", {
            scan(host).await;
            let ledger = bench.ledger();
            let keys: Vec<&String> = ledger.as_object().unwrap().keys().collect();
            names(album_dir)
                .iter()
                .filter(|name| name.ends_with(".flac"))
                .all(|name| keys.iter().any(|key| key.ends_with(&format!("/{name}"))))
        });
        let gone: Vec<(String, String)> = bench
            .ledger()
            .as_object()
            .unwrap()
            .values()
            .map(|row| {
                (
                    row["id"].as_str().unwrap().to_owned(),
                    row["sha256"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        host.forget_imported(&gone).await;
    }

    /// `release_id`: the mirror pins its album folder to that release (ALBUM_PIN) before it moves a file. `all_gone`:
    /// no download is in its folder at the restart, so the restore moves nothing. `orphans`: another program has a
    /// sidecar with no file beside it at the free name of One and at the planned name of Three. The process is still
    /// stopped at the restart, so the restore at load moves nothing, and the user then dismisses the job: the dismiss
    /// moves the files.
    async fn restart_keeps_other_files(release_id: Option<&str>, all_gone: bool, orphans: bool) {
        let bench = Bench::new();
        // `stop`: the process stops after the plan is saved, before any file moves.
        let stop = Arc::new(AtomicBool::new(false));
        let mover: MoveFile = Arc::new({
            let stop = stop.clone();
            move |from, to, _part_dir| {
                if stop.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(std::io::Error::other("the process stopped"));
                }
                std::fs::rename(from, to)
            }
        });
        let set_stop = |on: bool| stop.store(on, std::sync::atomic::Ordering::SeqCst);
        let first = bench.slsk(Some(mover.clone())).await;
        set_stop(true);
        let mut payload = json!({
            "username": "bob",
            "files": slsk_files("Owned", &["01 - One", "02 - Two", "03 - Three"]),
            "wait": true
        });
        if let Some(release) = release_id {
            payload["releaseId"] = json!(release);
        }
        if let Err(err) = first.mirror_provider("soulseek", payload).await {
            eprintln!("the first mirror ended with {err:?}");
        }
        first.close().await;
        let saved: Value = serde_json::from_str(&text(&bench.jobs_file())).unwrap();
        let entry = saved["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|job| job.get("placing").is_some_and(|placing| !placing.is_null()))
            .expect("the plan was saved before the stop")
            .clone();
        let id = entry["id"].as_str().unwrap().to_owned();
        let work_dir = bench.storage.join(format!(".slsk-job-{id}"));
        let mut planned: HashMap<String, PathBuf> = HashMap::new();
        let mut src: HashMap<String, PathBuf> = HashMap::new();
        for place in entry["placing"].as_array().unwrap() {
            let to = place["to"].as_str().unwrap();
            let track = Path::new(to)
                .file_stem()
                .unwrap()
                .to_string_lossy()
                .into_owned();
            planned.insert(track.clone(), bench.watch.join(to));
            src.insert(track, work_dir.join(place["from"].as_str().unwrap()));
        }
        let album_dir = planned["01 - One"].parent().unwrap().to_path_buf();
        assert_eq!(
            album_dir.join(ALBUM_PIN).exists(),
            release_id.is_some(),
            "the folder has a pin only when the mirror names a release"
        );

        // Before the restart, another program puts files at two planned names, each with a sidecar: a copy with the
        // same bytes as the download of One, and a different file at Two, whose download is no longer in its folder
        // (with `all_gone`, no download is).
        let ours: HashMap<String, Vec<u8>> = src
            .iter()
            .map(|(track, path)| (track.clone(), std::fs::read(path).unwrap()))
            .collect();
        let tag = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        let their_one = ours["01 - One"].clone();
        let their_two = flac(
            &[
                tag("TRACKNUMBER", "2"),
                tag("TITLE", "Theirs"),
                tag("ALBUM", "Owned"),
                tag("ARTIST", "Other"),
            ],
            32 * 1024,
        );
        let sidecar = |path: &Path| PathBuf::from(format!("{}.json", path.display()));
        std::fs::create_dir_all(&album_dir).unwrap();
        std::fs::write(&planned["01 - One"], &their_one).unwrap();
        std::fs::write(sidecar(&planned["01 - One"]), r#"{"id":"theirs-one"}"#).unwrap();
        std::fs::write(&planned["02 - Two"], &their_two).unwrap();
        std::fs::write(sidecar(&planned["02 - Two"]), r#"{"id":"theirs-two"}"#).unwrap();
        let kept = bench.storage.join("kept-download");
        std::fs::create_dir(&kept).unwrap();
        let gone: Vec<String> = if all_gone {
            let mut all: Vec<String> = src.keys().cloned().collect();
            all.sort();
            all
        } else {
            vec!["02 - Two".to_owned()]
        };
        for track in &gone {
            std::fs::rename(&src[track], kept.join(format!("{track}.flac"))).unwrap();
        }
        let orphan_sidecars: Vec<(PathBuf, &str)> = if orphans {
            vec![
                (
                    album_dir.join("01 - One (2).flac.json"),
                    r#"{"id":"theirs-one-2"}"#,
                ),
                (sidecar(&planned["03 - Three"]), r#"{"id":"theirs-three"}"#),
            ]
        } else {
            Vec::new()
        };
        for (path, body) in &orphan_sidecars {
            std::fs::write(path, body).unwrap();
        }

        set_stop(orphans);
        let second = bench.slsk(Some(mover)).await;
        let ours_at_free_name =
            album_dir.join(format!("01 - One ({}).flac", if orphans { 3 } else { 2 }));
        let ours_three = if orphans {
            album_dir.join("03 - Three (2).flac")
        } else {
            planned["03 - Three"].clone()
        };
        if orphans {
            assert!(
                second.get_provider_job(&id).is_some(),
                "the restore at load keeps the job"
            );
            assert!(
                src["03 - Three"].exists(),
                "and its download, which it did not move"
            );
            set_stop(false);
            let dismissed = second
                .cancel_provider_job(&id)
                .expect("the dismiss is kept");
            assert_eq!(
                dismissed.map(|job| job["status"].clone()),
                Some(json!("removed")),
                "the dismiss moves the files and removes the job"
            );
            assert!(second.get_provider_job(&id).is_none());
        }
        let list_file = album_dir.join(MIRRORED_LIST);
        let marked: Option<Vec<String>> = list_file.exists().then(|| {
            let mut list: Vec<String> = serde_json::from_str(&text(&list_file)).unwrap();
            list.sort();
            list
        });

        import_then_remove_all(&bench, &second, &album_dir).await;

        for (path, body) in &orphan_sidecars {
            assert_eq!(text(path), *body, "their sidecar {} stays", path.display());
        }
        assert_eq!(
            sha(&planned["01 - One"]),
            digest(&their_one),
            "their copy with the same bytes stays"
        );
        assert_eq!(
            text(&sidecar(&planned["01 - One"])),
            r#"{"id":"theirs-one"}"#,
            "with its sidecar"
        );
        assert_eq!(
            sha(&planned["02 - Two"]),
            digest(&their_two),
            "their file at a name whose download was gone stays"
        );
        assert_eq!(
            text(&sidecar(&planned["02 - Two"])),
            r#"{"id":"theirs-two"}"#,
            "with its sidecar"
        );
        let file_name = |path: &Path| path.file_name().unwrap().to_string_lossy().into_owned();
        let expected = if all_gone {
            Vec::new()
        } else {
            let mut list = vec![file_name(&ours_at_free_name), file_name(&ours_three)];
            list.sort();
            list
        };
        assert_eq!(
            marked,
            Some(expected),
            "the restart marked only the files that it moved as mirrored, in a list that exists even when it is empty"
        );
        assert!(
            !ours_at_free_name.exists(),
            "the removal deletes the files that the relay mirrored"
        );
        assert!(
            !ours_three.exists(),
            "including the file of a normal recovery"
        );
        for track in &gone {
            assert_eq!(
                sha(&kept.join(format!("{track}.flac"))),
                digest(&ours[track])
            );
        }
        second.close().await;
    }

    #[tokio::test]
    async fn a_restart_marks_only_the_files_that_it_moved_as_mirrored_so_a_removal_keeps_every_file_of_another_program()
     {
        restart_keeps_other_files(None, false, false).await;
    }

    #[tokio::test]
    async fn in_a_folder_pinned_to_a_release_a_removal_after_a_restart_also_keeps_every_file_of_another_program()
     {
        restart_keeps_other_files(Some(&format!("mb:{}", "e".repeat(32))), false, false).await;
    }

    #[tokio::test]
    async fn in_a_pinned_folder_where_the_restore_moves_nothing_a_removal_keeps_every_file_of_another_program()
     {
        restart_keeps_other_files(Some(&format!("mb:{}", "f".repeat(32))), true, false).await;
    }

    #[tokio::test]
    async fn a_restart_a_dismiss_and_a_removal_keep_every_sidecar_of_another_program_at_a_planned_or_a_numbered_name()
     {
        restart_keeps_other_files(None, false, true).await;
    }

    /// A mirror with no stop, into a folder where another program has a sidecar with no file beside it at the name of
    /// One, and a file at the name of Two with a sidecar with no file beside it at the next free name of Two.
    #[tokio::test]
    async fn a_mirror_never_pairs_a_file_with_a_sidecar_of_another_program_so_a_removal_keeps_every_sidecar()
     {
        let bench = Bench::new();
        let host = bench.slsk(None).await;
        let album_dir = bench
            .watch
            .join(peartube_native::providers::staging::format_album_dir(
                "Artist",
                "Fresh",
                Some(2001),
                "",
            ));
        std::fs::create_dir_all(&album_dir).unwrap();
        let tag = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        let their_two = flac(
            &[
                tag("TRACKNUMBER", "2"),
                tag("TITLE", "Theirs"),
                tag("ALBUM", "Fresh"),
                tag("ARTIST", "Other"),
            ],
            32 * 1024,
        );
        std::fs::write(album_dir.join("02 - Two.flac"), &their_two).unwrap();
        let orphan_sidecars = [
            (
                album_dir.join("01 - One.flac.json"),
                r#"{"id":"theirs-one"}"#,
            ),
            (
                album_dir.join("02 - Two (2).flac.json"),
                r#"{"id":"theirs-two-2"}"#,
            ),
        ];
        for (path, body) in &orphan_sidecars {
            std::fs::write(path, body).unwrap();
        }

        let res = start(&host, "Fresh", true, &["01 - One", "02 - Two"])
            .await
            .expect("the mirror answered");
        assert_eq!(job(&host, res["jobId"].as_str().unwrap())["status"], "done");
        let ours = [
            album_dir.join("01 - One (2).flac"),
            album_dir.join("02 - Two (3).flac"),
        ];
        for path in &ours {
            sha(path);
        }
        import_then_remove_all(&bench, &host, &album_dir).await;

        for (path, body) in &orphan_sidecars {
            assert_eq!(text(path), *body, "their sidecar {} stays", path.display());
        }
        assert_eq!(
            sha(&album_dir.join("02 - Two.flac")),
            digest(&their_two),
            "their file stays"
        );
        for path in &ours {
            assert!(!path.exists(), "{} is removed", path.display());
        }
        host.close().await;
    }

    // jobs-across-restart.test.js (app #936): a save that an engine restart interrupted is listed
    // during the backfill and runs after the startup scans. One row per job kind and case.

    /// One save of `kind`: one track.
    fn restart_payload(kind: &str) -> Value {
        match kind {
            "soulseek" => {
                json!({ "username": "bob", "files": slsk_files("Restart", &["01 - One"]) })
            }
            _ => late_save(kind, "Restart", 1, 'r'),
        }
    }

    fn ended(job: &Value) -> bool {
        matches!(
            job["status"].as_str(),
            Some("done" | "failed" | "cancelled")
        )
    }

    fn stalling(kind: &str, downloads: &Arc<AtomicUsize>, mirror_channel: bool) -> HostOpts {
        HostOpts {
            soulseek: kind == "soulseek",
            stalling: Some(downloads.clone()),
            mirror_channel,
            ..HostOpts::default()
        }
    }

    /// The first engine runs a save of `kind` until its download starts, then closes: the id of
    /// the save that the close interrupted.
    async fn interrupted_save(bench: &Bench, kind: &str, downloads: &Arc<AtomicUsize>) -> String {
        let host = bench.host(stalling(kind, downloads, false)).await;
        let started = host
            .mirror_provider(kind, restart_payload(kind))
            .await
            .expect("the save starts");
        let id = started["job"]["jobId"]
            .as_str()
            .or_else(|| started["jobId"].as_str())
            .unwrap_or_else(|| panic!("{kind}: no job id in {started}"))
            .to_owned();
        until!(
            format!("{kind}: the save downloads"),
            downloads.load(Ordering::SeqCst) >= 1
        );
        assert!(!ended(&job(&host, &id)), "{kind}: the save runs");
        host.close().await;
        id
    }

    /// The next engine lists the interrupted save, not ended, and downloads it again.
    async fn listed_and_run_again_after_a_restart(kind: &str) {
        let bench = Bench::new();
        let downloads = Arc::new(AtomicUsize::new(0));
        let id = interrupted_save(&bench, kind, &downloads).await;
        let before = downloads.load(Ordering::SeqCst);
        let host = bench.host(stalling(kind, &downloads, false)).await;
        let listed = host.get_provider_job(&id);
        assert!(
            listed.as_ref().is_some_and(|job| !ended(job)),
            "{kind}: the interrupted save is listed again, not ended: {listed:?}"
        );
        until!(
            format!("{kind}: the save downloads again"),
            downloads.load(Ordering::SeqCst) > before
        );
        assert!(!ended(&job(&host, &id)), "{kind}: the save runs again");
        host.close().await;
    }

    /// The interrupted job is visible while startup runs, but it does not compete with the
    /// startup scans for the import folder.
    async fn listed_during_backfill_and_run_afterwards(kind: &str) {
        let bench = Bench::new();
        let downloads = Arc::new(AtomicUsize::new(0));
        let id = interrupted_save(&bench, kind, &downloads).await;
        let before = downloads.load(Ordering::SeqCst);
        bench.node.backfill_held.send_replace(true);
        let host = bench.opened(stalling(kind, &downloads, true));
        let starting = tokio::spawn({
            let host = host.clone();
            async move { host.startup().await }
        });
        until!(
            "the startup backfill runs",
            bench
                .node
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call["method"] == "syncLocalChannel")
        );
        let listed = host.get_provider_job(&id);
        assert!(
            listed.as_ref().is_some_and(|job| !ended(job)),
            "{kind}: the interrupted save is listed during the backfill, not ended: {listed:?}"
        );
        assert_eq!(host.wake_provider_jobs(), 0, "{kind}: startup still runs");
        assert_eq!(downloads.load(Ordering::SeqCst), before, "{kind}");
        assert!(
            !starting.is_finished(),
            "the backfill still holds the startup"
        );
        bench.node.backfill_held.send_replace(false);
        tokio::time::timeout(Duration::from_secs(10), starting)
            .await
            .expect("the backfill finishes")
            .expect("the startup ends");
        until!(
            format!("{kind}: the save downloads again after startup"),
            downloads.load(Ordering::SeqCst) > before
        );
        host.close().await;
    }

    #[tokio::test]
    async fn an_interrupted_soulseek_save_is_listed_and_runs_again_after_a_restart() {
        listed_and_run_again_after_a_restart("soulseek").await;
    }

    #[tokio::test]
    async fn an_interrupted_youtube_save_is_listed_and_runs_again_after_a_restart() {
        listed_and_run_again_after_a_restart("youtube").await;
    }

    #[tokio::test]
    async fn an_interrupted_soundcloud_save_is_listed_and_runs_again_after_a_restart() {
        listed_and_run_again_after_a_restart("soundcloud").await;
    }

    #[tokio::test]
    async fn an_interrupted_rumble_save_is_listed_and_runs_again_after_a_restart() {
        listed_and_run_again_after_a_restart("rumble").await;
    }

    #[tokio::test]
    async fn an_interrupted_soulseek_save_is_listed_during_backfill_and_runs_afterwards() {
        listed_during_backfill_and_run_afterwards("soulseek").await;
    }

    #[tokio::test]
    async fn an_interrupted_youtube_save_is_listed_during_backfill_and_runs_afterwards() {
        listed_during_backfill_and_run_afterwards("youtube").await;
    }

    #[tokio::test]
    async fn an_interrupted_soundcloud_save_is_listed_during_backfill_and_runs_afterwards() {
        listed_during_backfill_and_run_afterwards("soundcloud").await;
    }

    #[tokio::test]
    async fn an_interrupted_rumble_save_is_listed_during_backfill_and_runs_afterwards() {
        listed_during_backfill_and_run_afterwards("rumble").await;
    }

    #[tokio::test]
    async fn a_resumed_soulseek_job_does_not_time_out_behind_the_startup_scan() {
        soulseek_behind_scan(false, None).await;
    }

    #[tokio::test]
    async fn a_manual_retry_queues_behind_startup_and_dispatches_once() {
        soulseek_behind_scan(true, None).await;
    }

    #[tokio::test]
    async fn changed_credentials_wait_for_the_startup_scan_before_resuming_soulseek() {
        let config = MirrorConfig {
            slsk_pass: Some("changed".into()),
            ..MirrorConfig::default()
        };
        soulseek_behind_scan(false, Some(config)).await;
    }

    async fn soulseek_behind_scan(manual: bool, config: Option<MirrorConfig>) {
        let bench = Bench::new();
        let downloads = Arc::new(AtomicUsize::new(0));
        let id = interrupted_save(&bench, "soulseek", &downloads).await;
        if manual {
            let path = bench.jobs_file();
            let mut list: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            list["jobs"][0]["status"] = json!("failed");
            list["jobs"][0]["phase"] = json!("failed");
            std::fs::write(path, list.to_string()).unwrap();
        }
        std::fs::write(bench.watch.join("First.m4a"), m4a(b"first")).unwrap();
        let gate = Arc::new(Gate::default());
        *bench.node.gate.lock().unwrap() = Some(gate.clone());
        let host = bench.opened(HostOpts {
            soulseek: true,
            import_wait_ms: Some(0),
            announce_timeout_ms: Some(10_000),
            ..HostOpts::default()
        });
        let starting = tokio::spawn({
            let host = host.clone();
            async move { host.startup().await }
        });
        until!("startup holds the folder", !gate.calls().is_empty());
        if let Some(config) = config {
            host.configure(config);
            tokio::task::yield_now().await;
        }
        if manual {
            assert_eq!(job(&host, &id)["status"], "failed");
            for _ in 0..2 {
                assert_eq!(host.retry_provider_job(&id).unwrap()["status"], "queued");
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(job(&host, &id)["status"], "queued");
        assert_eq!(host.wake_provider_jobs(), 0);
        assert_eq!(bench.downloads("Restart"), 0);
        *bench.node.gate.lock().unwrap() = None;
        gate.settle(&gate.calls()[0], Settle::Land);
        within(5_000, starting).await.expect("startup").unwrap();
        until!("the interrupted album finishes", ended(&job(&host, &id)));
        assert_eq!(job(&host, &id)["status"], "done");
        assert_eq!(bench.downloads("Restart"), 1);
        host.close().await;
    }

    const SAVERS: [&str; 3] = ["youtube", "soundcloud", "rumble"];

    /// A save that may have placed files when the engine closed never runs again (it would place
    /// a second copy): it ends failed, with the reason, and the next start lists it so.
    #[tokio::test]
    async fn a_save_that_was_importing_at_the_restart_ends_failed_with_the_reason_and_does_not_run_again()
     {
        let created = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        for kind in SAVERS {
            let bench = Bench::new();
            let entry = json!({
                "jobId": format!("{kind}-importing"),
                "plugin": kind,
                "status": "announcing",
                "phase": "importing",
                "title": "Restart",
                "created": created,
                "request": restart_payload(kind),
            });
            std::fs::write(
                bench.storage.join(format!("{kind}-jobs.json")),
                json!({ "version": 1, "jobs": [entry] }).to_string(),
            )
            .unwrap();
            let downloads = Arc::new(AtomicUsize::new(0));
            let host = bench.host(stalling(kind, &downloads, false)).await;
            let failed = job(&host, &format!("{kind}-importing"));
            assert_eq!(failed["status"], "failed", "{kind}: {failed}");
            assert!(
                error(&failed).contains("The app closed while this album was being added"),
                "{kind}: the reason: {failed}"
            );
            sleep(200).await;
            assert_eq!(
                downloads.load(Ordering::SeqCst),
                0,
                "{kind}: the save does not run again"
            );
            host.close().await;
        }
    }

    /// Synthetic downloads; from the second on, a folder holds the job list's path, so every
    /// write of the list fails. `held` keeps the list as it was before.
    struct BlocksList {
        list: PathBuf,
        downloads: AtomicUsize,
        held: Mutex<Option<Vec<u8>>>,
    }

    impl youtube::Backend for BlocksList {
        fn info(&self, _query: &str, _timeout_ms: f64) -> youtube::BackendFuture<Value> {
            Box::pin(async { Ok(json!({ "entries": [] })) })
        }

        fn download(
            &self,
            url: &str,
            out_dir: &Path,
            controller: Controller,
            on_progress: youtube::ProgressFn,
        ) -> youtube::BackendFuture<PathBuf> {
            if self.downloads.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                let held = std::fs::read(&self.list).ok();
                if held.is_some() {
                    std::fs::remove_file(&self.list).unwrap();
                }
                *self.held.lock().unwrap() = held;
                std::fs::create_dir_all(self.list.join("blocked")).unwrap();
            }
            youtube::Backend::download(
                &Synthetic { at: None },
                url,
                out_dir,
                controller,
                on_progress,
            )
        }
    }

    /// The job list cannot be saved just before the import: the save fails with the reason and
    /// moves nothing. The next start finds the list as it was before the failed writes, runs the
    /// save again, and places the album once.
    #[tokio::test]
    async fn a_failed_save_of_the_job_list_before_the_import_moves_no_file_and_the_restart_places_the_album_once()
     {
        for kind in SAVERS {
            let bench = Bench::new();
            let list = bench.storage.join(format!("{kind}-jobs.json"));
            let blocks = Arc::new(BlocksList {
                list: list.clone(),
                downloads: AtomicUsize::new(0),
                held: Mutex::new(None),
            });
            let host = bench
                .host(HostOpts {
                    youtube: Some(blocks.clone()),
                    ..HostOpts::default()
                })
                .await;
            let outcome = save_wait(&host, kind, late_save(kind, "Unsaved", 2, 'u')).await;
            let id = host
                .list_provider_jobs()
                .into_iter()
                .find(|job| job["plugin"] == kind)
                .and_then(|job| job["jobId"].as_str().map(str::to_owned))
                .unwrap_or_else(|| panic!("{kind}: the save is listed"));
            let failed = job(&host, &id);
            host.close().await;
            let held = blocks.held.lock().unwrap().take();
            assert!(
                held.is_some(),
                "{kind}: the job list was saved before its writes failed"
            );
            assert_eq!(
                bench.media("Unsaved"),
                Vec::<String>::new(),
                "{kind}: no file moved after the failed save"
            );
            assert_eq!(failed["status"], "failed", "{kind}: {failed}");
            assert!(
                outcome["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("could not be saved")),
                "{kind}: the save fails with the reason: {outcome}"
            );

            std::fs::remove_dir_all(&list).unwrap();
            std::fs::write(&list, held.unwrap_or_default()).unwrap();
            let host = bench.host(HostOpts::default()).await;
            until!(
                format!("{kind}: the save ends after the restart"),
                ended(&job(&host, &id))
            );
            assert_eq!(
                job(&host, &id)["status"],
                "done",
                "{kind}: the restart runs the save again"
            );
            assert_eq!(
                bench.media("Unsaved").len(),
                2,
                "{kind}: the album was placed once"
            );
            host.close().await;
        }
    }

    // jobs-across-restart.test.js (app #936): a job change that the job list cannot record is an
    // error, not a silent success, and the next start agrees with what this engine showed.

    /// From now on every write of the job list `list` fails (a folder holds its path). Answers the
    /// list as it was, empty when there is none, so a row fails on what it checks
    /// (`saveEnv.block`).
    fn block_list(list: &Path) -> Vec<u8> {
        let held = match std::fs::read(list) {
            Ok(held) => {
                std::fs::remove_file(list).unwrap();
                held
            }
            Err(_) => Vec::new(),
        };
        std::fs::create_dir_all(list.join("blocked")).unwrap();
        held
    }

    /// The engine stopped without another write: the next start finds the list as it was before
    /// the failed writes (`saveEnv.crash`).
    fn crash_list(list: &Path, held: &[u8]) {
        std::fs::remove_dir_all(list).unwrap();
        std::fs::write(list, held).unwrap();
    }

    /// `cancelProviderJob`: an error when the provider could not keep the change.
    fn cancel(host: &Host, id: &str) -> Result<Option<Value>, MirrorError> {
        host.cancel_provider_job(id)
    }

    fn refused(answer: &Result<Option<Value>, MirrorError>, what: &str) -> bool {
        matches!(answer, Err(error) if error.status == Some(503) && error.message.contains(what))
    }

    /// Synthetic downloads that count themselves; `before` runs ahead of each one and fails it
    /// with the error it answers.
    struct Hooked {
        downloads: AtomicUsize,
        before: Box<dyn Fn() -> Option<String> + Send + Sync>,
    }

    fn hooked(before: impl Fn() -> Option<String> + Send + Sync + 'static) -> Arc<Hooked> {
        Arc::new(Hooked {
            downloads: AtomicUsize::new(0),
            before: Box::new(before),
        })
    }

    impl youtube::Backend for Hooked {
        fn info(&self, _query: &str, _timeout_ms: f64) -> youtube::BackendFuture<Value> {
            Box::pin(async { Ok(json!({ "entries": [] })) })
        }

        fn download(
            &self,
            url: &str,
            out_dir: &Path,
            controller: Controller,
            on_progress: youtube::ProgressFn,
        ) -> youtube::BackendFuture<PathBuf> {
            self.downloads.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = (self.before)() {
                return Box::pin(async move {
                    Err(youtube::BackendError {
                        message,
                        status: None,
                    })
                });
            }
            youtube::Backend::download(
                &Synthetic { at: None },
                url,
                out_dir,
                controller,
                on_progress,
            )
        }
    }

    /// A Cancel whose write fails is an error and the job runs on, as the file still has it; a
    /// restart then runs it again. A Cancel that is written ends the job for good.
    #[tokio::test]
    async fn a_cancel_fails_when_the_job_list_cannot_be_saved_and_a_restart_agrees_with_it() {
        for kind in SAVERS {
            let bench = Bench::new();
            let list = bench.storage.join(format!("{kind}-jobs.json"));
            let downloads = Arc::new(AtomicUsize::new(0));
            let host = bench.host(stalling(kind, &downloads, false)).await;
            let started = host
                .mirror_provider(kind, restart_payload(kind))
                .await
                .expect("the save starts");
            let id = started["job"]["jobId"]
                .as_str()
                .unwrap_or_else(|| panic!("{kind}: no job id in {started}"))
                .to_owned();
            until!(
                format!("{kind}: the save downloads"),
                downloads.load(Ordering::SeqCst) >= 1
            );
            let held = block_list(&list);
            let answer = cancel(&host, &id);
            assert!(
                refused(&answer, "not cancelled"),
                "{kind}: Cancel fails when its write fails: {answer:?}"
            );
            assert_eq!(
                job(&host, &id)["status"],
                "transferring",
                "{kind}: the job runs on"
            );
            host.close().await;

            crash_list(&list, &held);
            let host = bench.host(stalling(kind, &downloads, false)).await;
            assert!(
                !ended(&job(&host, &id)),
                "{kind}: the restart lists the job to run again"
            );
            let answer = cancel(&host, &id);
            assert_eq!(
                answer
                    .clone()
                    .ok()
                    .flatten()
                    .map(|job| job["status"].clone()),
                Some(json!("cancelled")),
                "{kind}: a Cancel that is written works: {answer:?}"
            );
            host.close().await;
            let host = bench.host(stalling(kind, &downloads, false)).await;
            assert_eq!(
                host.get_provider_job(&id),
                None,
                "{kind}: a written Cancel ends the job across a restart"
            );
            host.close().await;
        }
    }

    /// The engine closes while a save waits behind another: the file keeps it queued, to run at
    /// the next start. A Cancel during the close fails and changes nothing, so it never reports a
    /// cancel that the file does not hold.
    #[tokio::test]
    async fn a_cancel_during_the_close_fails_and_the_file_still_has_the_save_queued() {
        for kind in SAVERS {
            let bench = Bench::new();
            let list = bench.storage.join(format!("{kind}-jobs.json"));
            let downloads = Arc::new(AtomicUsize::new(0));
            let host = bench.host(stalling(kind, &downloads, false)).await;
            let first = host
                .mirror_provider(kind, restart_payload(kind))
                .await
                .expect("the first save starts");
            let first = first["job"]["jobId"].as_str().unwrap().to_owned();
            let second = host
                .mirror_provider(kind, late_save(kind, "Second", 1, 's'))
                .await
                .expect("the second save starts");
            let id = second["job"]["jobId"]
                .as_str()
                .unwrap_or_else(|| panic!("{kind}: no job id in {second}"))
                .to_owned();
            until!(
                format!("{kind}: the first save downloads"),
                downloads.load(Ordering::SeqCst) >= 1
            );
            assert_eq!(
                job(&host, &id)["status"],
                "queued",
                "{kind}: the second save waits"
            );
            // Stop freezes the list and then waits for the download. Cancel before the
            // download task runs again, while the second job is still queued.
            let closing = host.close();
            tokio::pin!(closing);
            assert!(futures_util::poll!(&mut closing).is_pending());
            let answer = cancel(&host, &id);
            assert!(
                refused(&answer, "closing"),
                "{kind}: Cancel fails while the engine closes: {answer:?}"
            );
            assert!(refused(&answer, "not cancelled"), "{kind}: {answer:?}");
            tokio::time::timeout(Duration::from_secs(10), closing)
                .await
                .expect("the close finishes");
            assert!(ended(&job(&host, &first)), "{kind}: the first save stops");
            let saved: Value = serde_json::from_slice(&std::fs::read(&list).unwrap()).unwrap();
            let entry = saved["jobs"]
                .as_array()
                .and_then(|jobs| jobs.iter().find(|entry| entry["jobId"] == id.as_str()));
            assert_eq!(
                entry.map(|entry| entry["status"].clone()),
                Some(json!("queued")),
                "{kind}: the file still has it queued: {saved}"
            );

            let restarted = bench.host(HostOpts::default()).await;
            until!(
                format!("{kind}: both interrupted saves finish after the restart"),
                job(&restarted, &first)["status"] == "done"
                    && job(&restarted, &id)["status"] == "done"
            );
            assert_eq!(job(&restarted, &id)["created"], second["job"]["created"]);
            restarted.close().await;
        }
    }

    #[tokio::test]
    async fn a_frozen_list_refuses_new_saves_and_removals_across_a_restart() {
        for kind in SAVERS {
            let bench = Bench::new();
            let host = bench.host(HostOpts::default()).await;
            let done = save_wait(&host, kind, restart_payload(kind)).await;
            let id = done["jobId"].as_str().expect("the save ends");
            host.close().await;

            let removal = cancel(&host, id);
            assert!(refused(&removal, "closing"), "{kind}: {removal:?}");
            assert!(refused(&removal, "not removed"), "{kind}: {removal:?}");
            let save = host
                .mirror_provider(kind, late_save(kind, "Other", 1, 'o'))
                .await;
            assert!(
                matches!(&save, Err(error) if error.status == Some(503)
                    && error.message.contains("closing") && error.message.contains("not started")),
                "{kind}: {save:?}"
            );
            assert_eq!(host.list_provider_jobs().len(), 1);
            assert_eq!(job(&host, id)["status"], "done");

            let restarted = bench.host(HostOpts::default()).await;
            assert_eq!(restarted.list_provider_jobs().len(), 1);
            assert_eq!(job(&restarted, id)["status"], "done");
            restarted.close().await;
        }
    }

    #[tokio::test]
    async fn a_host_shutdown_before_provider_stop_preserves_waiting_saves() {
        use peartube_native::mirror::{Ctx, MirrorPlugin, ProviderFuture};
        use std::pin::Pin;

        // A synchronous stop between the host's close signal and the providers' stops.
        // Run close off the executor so the waiting workers can observe the signal.
        struct Gap(Mutex<std::sync::mpsc::Receiver<()>>);
        impl MirrorPlugin<FakeNode> for Gap {
            fn name(&self) -> &str {
                "channel-backfill"
            }

            fn run<'a>(&'a self, _: Value, _: &'a Ctx<FakeNode>) -> ProviderFuture<'a> {
                unreachable!()
            }

            fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
                self.0
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(15))
                    .expect("release the providers' stops");
                Box::pin(async {})
            }
        }

        let bench = Bench::new();
        let host = bench
            .host(HostOpts {
                announce_timeout_ms: Some(20_000),
                ..HostOpts::default()
            })
            .await;
        let (release, gap) = std::sync::mpsc::channel();
        host.register(Arc::new(Gap(Mutex::new(gap))));
        std::fs::write(bench.watch.join("First.m4a"), m4a(b"first")).unwrap();
        let gate = Arc::new(Gate::default());
        *bench.node.gate.lock().unwrap() = Some(gate.clone());
        let scanning = tokio::spawn({
            let host = host.clone();
            async move { scan(&host).await }
        });
        until!("another import holds the folder", !gate.calls().is_empty());
        let mut ids = Vec::new();
        for kind in SAVERS {
            let save = host
                .mirror_provider(kind, restart_payload(kind))
                .await
                .expect("the save queues");
            ids.push(save["job"]["jobId"].as_str().unwrap().to_owned());
        }
        until!(
            "all three saves wait without placing",
            ids.iter().all(|id| job(&host, id)["phase"] == "waiting")
        );
        let runtime = tokio::runtime::Handle::current();
        let closing = tokio::task::spawn_blocking({
            let host = host.clone();
            move || runtime.block_on(host.close())
        });
        until!(
            "workers observe host shutdown before their provider stops",
            host.is_closed() && ids.iter().all(|id| ended(&job(&host, id)))
        );
        release.send(()).unwrap();
        *bench.node.gate.lock().unwrap() = None;
        gate.settle(&gate.calls()[0], Settle::Land);
        within(5_000, scanning)
            .await
            .expect("the scan ends")
            .unwrap();
        within(5_000, closing)
            .await
            .expect("the host closes")
            .unwrap();

        let downloads = Arc::new(AtomicUsize::new(0));
        let next = bench.opened(stalling("youtube", &downloads, false));
        for id in &ids {
            assert_eq!(job(&next, id)["status"], "queued", "{id}");
        }
        next.startup().await;
        until!("all three resume", downloads.load(Ordering::SeqCst) == 3);
        next.close().await;
    }

    #[tokio::test]
    async fn a_matching_request_does_not_join_another_account() {
        let bench = Bench::new();
        let downloads = Arc::new(AtomicUsize::new(0));
        let host = bench.host(stalling("youtube", &downloads, false)).await;
        let mut request = restart_payload("youtube");
        *bench.node.account.lock().unwrap() = "first".into();
        let first = host
            .mirror_provider("youtube", request.clone())
            .await
            .unwrap();
        let id = first["job"]["jobId"].as_str().unwrap();
        *bench.node.account.lock().unwrap() = "second".into();
        let other = host
            .mirror_provider("youtube", request.clone())
            .await
            .unwrap();
        assert_ne!(other["job"]["jobId"], id);
        request["jobId"] = json!(id);
        let foreign = host.mirror_provider("youtube", request).await.unwrap_err();
        assert_eq!(foreign.status, Some(404));
        assert_eq!(foreign.job, Some(("JOB_NOT_FOUND", id.to_owned())));
        assert_eq!(host.list_provider_jobs().len(), 2);
        host.close().await;
    }

    #[tokio::test]
    async fn a_matching_retry_after_cancel_returns_the_cancelled_job() {
        for kind in SAVERS {
            let bench = Bench::new();
            let downloads = Arc::new(AtomicUsize::new(0));
            let host = bench.host(stalling(kind, &downloads, false)).await;
            let mut payload = restart_payload(kind);
            let started = host.mirror_provider(kind, payload.clone()).await.unwrap();
            let id = started["job"]["jobId"].as_str().unwrap();
            until!("download starts", downloads.load(Ordering::SeqCst) == 1);
            assert_eq!(cancel(&host, id).unwrap().unwrap()["status"], "cancelled");
            payload["jobId"] = json!(id);
            let retry = host.mirror_provider(kind, payload).await;
            assert!(
                retry.is_ok(),
                "{kind}: matching retry was rejected: {retry:?}"
            );
            let retry = retry.unwrap();
            assert_eq!(retry["queued"], false, "{kind}: {retry}");
            assert_eq!(retry["job"]["jobId"], id);
            assert_eq!(retry["job"]["status"], "cancelled");
            assert_eq!(downloads.load(Ordering::SeqCst), 1);
            host.close().await;
        }
    }

    #[tokio::test]
    async fn a_matching_wait_retry_joins_the_running_save() {
        for kind in SAVERS {
            let bench = Bench::new();
            bench.stall.set(StallMode::Hold);
            let host = bench
                .host(HostOpts {
                    announce_timeout_ms: Some(10_000),
                    ..HostOpts::default()
                })
                .await;
            let mut payload = restart_payload(kind);
            let queued = host.mirror_provider(kind, payload.clone()).await.unwrap();
            let id = queued["job"]["jobId"].as_str().unwrap();
            until!("the save is importing", bench.stall.held().len() == 1);
            let fields = payload.as_object_mut().unwrap();
            let (key, value) = fields.shift_remove_entry("artist").unwrap();
            fields.insert(key, value);
            let duplicate = host.mirror_provider(kind, payload.clone()).await.unwrap();
            assert_eq!(duplicate["job"]["jobId"], id, "{kind}");
            payload["wait"] = json!(true);
            payload["jobId"] = json!(id);
            let mut reply = std::pin::pin!(host.mirror_provider(kind, payload));
            assert!(futures_util::poll!(&mut reply).is_pending());
            bench.stall.release_all();
            let result = within(5_000, reply).await.unwrap().unwrap();
            assert_eq!(result["jobId"], id, "{kind}: {result}");
            assert_eq!(result["ingested"], 1, "{kind}: {result}");
            assert_eq!(bench.stall.appends().len(), 1);
            assert_eq!(host.list_provider_jobs().len(), 1);
            host.close().await;
        }
    }

    #[tokio::test]
    async fn a_partial_job_list_keeps_other_jobs_and_recovers_on_reopen() {
        for kind in ["soulseek", "youtube", "soundcloud", "rumble"] {
            let bench = Bench::new();
            let other = if kind == "youtube" {
                "rumble"
            } else {
                "youtube"
            };
            let options = || HostOpts {
                soulseek: true,
                ..HostOpts::default()
            };
            let first = bench.host(options()).await;
            assert_eq!(first.provider_jobs(), (Vec::new(), true));
            let saved = save_wait(&first, other, restart_payload(other)).await;
            let id = saved["jobId"].as_str().expect("completed");
            first.close().await;
            let path = bench.storage.join(format!("{kind}-jobs.json"));
            block_list(&path);
            let host = bench.opened(options());
            let (list, complete) = host.provider_jobs();
            assert!(!complete, "{kind}");
            assert_eq!(list[0]["jobId"], id);
            host.close().await;
            crash_list(&path, br#"{"version":1,"jobs":[]}"#);
            let recovered = bench.opened(options());
            let (list, complete) = recovered.provider_jobs();
            assert!(complete, "{kind}");
            assert_eq!(list[0]["jobId"], id);
            recovered.close().await;
        }
    }

    #[tokio::test]
    async fn an_explicit_save_retry_cannot_duplicate_finished_or_removed_jobs() {
        for kind in SAVERS {
            let bench = Bench::new();
            *bench.node.account.lock().unwrap() = "first".into();
            let first = bench.host(HostOpts::default()).await;
            let mut payload = restart_payload(kind);
            let saved = save_wait(&first, kind, payload.clone()).await;
            let id = saved["jobId"].as_str().expect("save finishes");
            first.close().await;
            let downloads = Arc::new(AtomicUsize::new(0));
            let next = bench.host(stalling(kind, &downloads, false)).await;
            payload["jobId"] = json!(id);
            let retry = next.mirror_provider(kind, payload.clone()).await.unwrap();
            assert_eq!(retry["queued"], false, "{kind}: {retry}");
            assert_eq!(retry["job"]["jobId"], id);
            assert_eq!(retry["job"]["status"], "done");
            assert!(retry["job"].get("accountKey").is_none());
            let mut waiting = payload.clone();
            waiting["wait"] = json!(true);
            let ended = next.mirror_provider(kind, waiting).await.unwrap_err();
            assert_eq!(ended.status, Some(409));
            assert_eq!(ended.job, Some(("JOB_FINISHED", id.to_owned())));
            *bench.node.account.lock().unwrap() = "other".into();
            let foreign = next
                .mirror_provider(kind, payload.clone())
                .await
                .unwrap_err();
            assert_eq!(foreign.status, Some(404));
            assert_eq!(foreign.job, Some(("JOB_NOT_FOUND", id.to_owned())));
            *bench.node.account.lock().unwrap() = "first".into();
            let mut wrong = payload.clone();
            wrong["album"] = json!("Another");
            let conflict = next.mirror_provider(kind, wrong).await.unwrap_err();
            assert_eq!(conflict.status, Some(409), "{kind}");
            assert_eq!(conflict.job, Some(("JOB_CONFLICT", id.to_owned())));
            assert_eq!(cancel(&next, id).unwrap().unwrap()["status"], "removed");
            let missing = next.mirror_provider(kind, payload).await.unwrap_err();
            assert_eq!(missing.status, Some(404), "{kind}");
            assert_eq!(missing.job, Some(("JOB_NOT_FOUND", id.to_owned())));
            assert!(next.list_provider_jobs().is_empty());
            assert_eq!(downloads.load(Ordering::SeqCst), 0);
            let fresh = next
                .mirror_provider(kind, restart_payload(kind))
                .await
                .expect("an intentional new save");
            assert_ne!(fresh["job"]["jobId"], id);
            until!("one new dispatch", downloads.load(Ordering::SeqCst) == 1);
            next.close().await;
        }
    }

    #[tokio::test]
    async fn a_cancel_between_resume_selection_and_admission_is_durable() {
        use peartube_native::providers::{rumble, soundcloud};

        macro_rules! check {
            ($provider:ident $(, $fetch:expr)?) => {{
                let kind = $provider::NAME;
                let bench = Bench::new();
                let downloads = Arc::new(AtomicUsize::new(0));
                let id = interrupted_save(&bench, kind, &downloads).await;
                // start() reads the time after selecting a queued job, before taking the list.
                type Hook = Box<dyn FnOnce() + Send>;
                let before_lock: Arc<Mutex<Option<Hook>>> = Arc::default();
                let clock = before_lock.clone();
                let provider = $provider::Provider::new($provider::Options::new(
                    bench.storage.to_string_lossy(),
                    Some(Arc::new(Stalling(downloads.clone()))),
                    $($fetch,)?
                    super::Random::new(),
                    Arc::new(move || {
                        let hook = clock.lock().unwrap().take();
                        if let Some(hook) = hook {
                            hook();
                        }
                        1234
                    }),
                ));
                let (sent, received) = tokio::sync::oneshot::channel();
                *before_lock.lock().unwrap() = Some(Box::new({
                    let (provider, id) = (provider.clone(), id.clone());
                    move || {
                        let answer = provider.cancel_job(&id).unwrap().unwrap();
                        sent.send(answer).expect("waiting for Cancel");
                    }
                }));
                provider.resume_persisted(None);
                let answer = within(5_000, received).await.expect("Cancel runs").unwrap();
                assert_eq!(answer["status"], "cancelled", "{kind}");
                assert_eq!(provider.get_job(&id).unwrap()["status"], "cancelled", "{kind}");
                provider.stop().await;
                let next = bench.opened(HostOpts::default());
                assert_eq!(next.get_provider_job(&id), None, "{kind}: not resurrected");
                assert_eq!(downloads.load(Ordering::SeqCst), 1, "{kind}");
                next.close().await;
            }};
        }

        check!(youtube);
        check!(soundcloud, None);
        check!(rumble, None);
    }

    #[tokio::test]
    async fn a_late_import_cannot_replace_the_next_hosts_job_list() {
        for kind in SAVERS {
            let bench = Bench::new();
            let first = bench.youtube(Some(1), None).await;
            bench.stall.set(StallMode::Hold);
            let pending = save_wait(&first, kind, restart_payload(kind)).await;
            assert_eq!(pending["pending"], 1, "{kind}: {pending}");
            let id = pending["jobId"].as_str().unwrap();
            let held = bench.stall.held()[0].clone();
            first.close().await;
            assert_eq!(job(&first, id)["phase"], "importing", "{kind}");

            let downloads = Arc::new(AtomicUsize::new(0));
            let next = bench.opened(stalling(kind, &downloads, false));
            assert_eq!(job(&next, id)["status"], "failed");
            let started = next
                .mirror_provider(kind, late_save(kind, "New", 1, 'n'))
                .await
                .expect("a save on the new host");
            let new_id = started["job"]["jobId"].as_str().unwrap();
            until!("new host downloads", downloads.load(Ordering::SeqCst) == 1);
            held.release();
            until!("old write finishes", job(&first, id)["status"] == "done");
            let disk = bench.opened(HostOpts::default());
            assert_eq!(
                disk.get_provider_job(new_id)
                    .map(|job| job["status"].clone()),
                Some(json!("queued")),
                "{kind}: the old receipt cannot erase the new save"
            );
            assert_eq!(job(&disk, id)["status"], "failed", "{kind}");
            next.close().await;
            disk.close().await;
        }
    }

    #[tokio::test]
    async fn an_import_finishing_during_stop_only_updates_its_own_list() {
        use peartube_native::providers::staging::{PlaceAndScan, Scan};

        for replacement in ["none", "opened", "restored", "different"] {
            let bench = Bench::new();
            let provider = youtube::Provider::new(youtube::Options::new(
                bench.storage.to_string_lossy(),
                Some(Arc::new(Synthetic { at: None })),
                super::Random::new(),
                MirrorOptions::default().now_ms,
            ));
            let placed = Arc::new(tokio::sync::Notify::new());
            let finish = Arc::new(tokio::sync::Notify::new());
            let import: PlaceAndScan = Arc::new({
                let (placed, finish) = (placed.clone(), finish.clone());
                move |place, _, _| {
                    let (placed, finish) = (placed.clone(), finish.clone());
                    Box::pin(async move {
                        place()?;
                        placed.notify_one();
                        within(5_000, finish.notified())
                            .await
                            .expect("release import");
                        Ok(Scan::empty())
                    })
                }
            });
            let started = provider
                .mirror(&restart_payload("youtube"), Some(import))
                .await
                .expect("save starts");
            let id = started["job"]["jobId"].as_str().unwrap();
            within(5_000, placed.notified()).await.expect("placed");
            let closing = provider.stop();
            tokio::pin!(closing);
            assert!(futures_util::poll!(&mut closing).is_pending());
            let next = (replacement == "opened").then(|| bench.opened(HostOpts::default()));
            if let Some(host) = &next {
                assert_eq!(cancel(host, id).unwrap().unwrap()["status"], "removed");
            } else if replacement != "none" {
                // A failed open of this list and a successful open of a separate list
                // must both let the original writer finish its import.
                let list = bench.storage.join("youtube-jobs.json");
                let held = block_list(&list);
                let failed = bench.opened(HostOpts::default());
                if replacement == "restored" {
                    crash_list(&list, &held);
                } else {
                    crash_list(&list, br#"{"version":1,"jobs":[]}"#);
                }
                let separate = Bench::new();
                separate.opened(HostOpts::default()).close().await;
                failed.close().await;
            }
            finish.notify_one();
            within(5_000, closing).await.expect("the save drains");
            let disk = bench.opened(HostOpts::default());
            if matches!(replacement, "opened" | "different") {
                assert_eq!(disk.get_provider_job(id), None, "the newer removal holds");
            } else {
                assert_eq!(job(&disk, id)["status"], "done", "normal drain persists");
            }
            if let Some(host) = next {
                host.close().await;
            }
            disk.close().await;
        }
    }

    #[tokio::test]
    async fn a_removal_of_a_finished_save_fails_when_the_job_list_cannot_be_saved() {
        let bench = Bench::new();
        let list = bench.storage.join("youtube-jobs.json");
        let host = bench.host(HostOpts::default()).await;
        let done = save_wait(&host, "youtube", late_save("youtube", "Done", 1, 'd')).await;
        let id = done["jobId"]
            .as_str()
            .unwrap_or_else(|| panic!("the save ends: {done}"))
            .to_owned();
        until!("the save is done", job(&host, &id)["status"] == "done");
        block_list(&list);
        let answer = cancel(&host, &id);
        assert!(
            refused(&answer, "not removed"),
            "the removal fails when its write fails: {answer:?}"
        );
        assert_eq!(
            job(&host, &id)["status"],
            "done",
            "the job stays listed, as the file has it"
        );
        host.close().await;
    }

    #[tokio::test]
    async fn a_new_save_fails_when_the_job_list_cannot_be_saved_and_nothing_starts() {
        let bench = Bench::new();
        let list = bench.storage.join("youtube-jobs.json");
        let counted = hooked(|| None);
        let host = bench
            .host(HostOpts {
                youtube: Some(counted.clone()),
                ..HostOpts::default()
            })
            .await;
        save_wait(&host, "youtube", late_save("youtube", "Done", 1, 'd')).await;
        let before = counted.downloads.load(Ordering::SeqCst);
        block_list(&list);
        let answer = host
            .mirror_provider("youtube", late_save("youtube", "Other", 1, 'o'))
            .await;
        assert!(
            matches!(&answer, Err(error) if error.status == Some(503) && error.message.contains("not started")),
            "the request fails when its job is not written: {answer:?}"
        );
        assert_eq!(
            host.list_provider_jobs().len(),
            1,
            "only the written job is listed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            counted.downloads.load(Ordering::SeqCst),
            before,
            "no download started"
        );
        host.close().await;
    }

    /// A failure that the list cannot record: the file still lists the save to run, so its error
    /// says that the next start runs it again, and the next start does.
    #[tokio::test]
    async fn a_failed_save_whose_failure_cannot_be_saved_says_that_the_next_start_runs_it_again() {
        let bench = Bench::new();
        let list = bench.storage.join("youtube-jobs.json");
        let held: Arc<Mutex<Option<Vec<u8>>>> = Arc::default();
        let failing = hooked({
            let (list, held) = (list.clone(), held.clone());
            move || {
                held.lock()
                    .unwrap()
                    .get_or_insert_with(|| block_list(&list));
                Some("gone".to_owned())
            }
        });
        let host = bench
            .host(HostOpts {
                youtube: Some(failing),
                ..HostOpts::default()
            })
            .await;
        let started = host
            .mirror_provider("youtube", restart_payload("youtube"))
            .await
            .expect("the save starts");
        let id = started["job"]["jobId"]
            .as_str()
            .unwrap_or_else(|| panic!("no job id in {started}"))
            .to_owned();
        until!("the save ends", ended(&job(&host, &id)));
        let failed = job(&host, &id);
        assert_eq!(failed["status"], "failed", "{failed}");
        assert!(
            error(&failed).contains("next start runs the save again"),
            "the error says what a restart does: {failed}"
        );
        host.close().await;

        let held = held.lock().unwrap().take().expect("the list was blocked");
        crash_list(&list, &held);
        let downloads = Arc::new(AtomicUsize::new(0));
        let host = bench.host(stalling("youtube", &downloads, false)).await;
        assert!(
            !ended(&job(&host, &id)),
            "the next start runs it again, as the error said"
        );
        host.close().await;
    }

    /// A save that placed its files but whose end cannot be recorded: the file has it importing,
    /// which the next start ends as failed. It fails now with the reason, and the next start
    /// lists it failed too.
    #[tokio::test]
    async fn a_done_save_whose_end_cannot_be_saved_fails_as_the_next_start_shows_it() {
        let bench = Bench::new();
        let list = bench.storage.join("youtube-jobs.json");
        let host = bench.host(HostOpts::default()).await;
        let gate = Arc::new(Gate::default());
        *bench.node.gate.lock().unwrap() = Some(gate.clone());
        let save = tokio::spawn({
            let host = host.clone();
            async move { save_wait(&host, "youtube", late_save("youtube", "Placed", 1, 'p')).await }
        });
        until!("the import writes", !gate.calls().is_empty());
        // The files are placed and their import runs: the list's writes fail from here on.
        let held = block_list(&list);
        let mut settled = 0;
        while !save.is_finished() {
            let calls = gate.calls();
            for key in &calls[settled..] {
                gate.settle(key, Settle::Land);
            }
            settled = calls.len();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        *bench.node.gate.lock().unwrap() = None;
        let outcome = save.await.unwrap();
        let jobs = host.list_provider_jobs();
        assert_eq!(jobs.len(), 1, "{jobs:?}");
        assert!(
            outcome["error"]
                .as_str()
                .is_some_and(|error| error.contains("files were placed")),
            "the save does not report done: {outcome}"
        );
        assert_eq!(jobs[0]["status"], "failed", "{}", jobs[0]);
        let id = jobs[0]["jobId"].as_str().unwrap().to_owned();
        host.close().await;

        crash_list(&list, &held);
        let downloads = Arc::new(AtomicUsize::new(0));
        let host = bench.host(stalling("youtube", &downloads, false)).await;
        assert_eq!(
            job(&host, &id)["status"],
            "failed",
            "the next start shows it as this engine did"
        );
        host.close().await;
    }
}
