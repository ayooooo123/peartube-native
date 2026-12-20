//! The app's `test/acquire-done-library.test.js`, on this engine's node and acquirer.
//!
//! The Android TV app decides a done save with a library search that starts after a job list showed the job
//! done (`TvSaves`). Two facts of the engine make that sound: a save shows done only after its item is in the
//! library, so such a search finds the item; and a done save stays done after the user removes its item, so a
//! done job alone does not show that the item is in the library.
//!
//! When no job list shows the job of a save, the app asks the engine for that job (`jobs.get`). Over IPC, the
//! app takes only the exact error `Job not found` to mean that the engine holds no such job
//! (`hrpcFailureStatus` in `PearTubeIpc.kt`), so the engine must answer that way for a job that the user
//! dismissed.

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bare_rpc::{CommandRouter, Rpc, RpcError};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use peartube_native::acquire::{
    AcquireOptions, Acquirer, AddJob, Cancel, HyperHttp, JobSource, LocalJobFiles, OsRandom,
    PutStreamFactory, SourceSpec, UbitPages,
};
use peartube_native::hrpc_server::{WorkerHrpcHandler, attach_hrpc};
use peartube_native::http::{self, Api, HttpError, Options};
use peartube_native::ipc_hrpc::HrpcClient;
use peartube_native::ipc_schema::peartube_ipc::ControlReq;
use peartube_native::media_session::MediaSessionManager;
use peartube_native::node::Node;
use peartube_native::node::api::{self, Entry, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeError, NodeSource, NodeStreams, create_node};
use peartube_native::peer_commands::PeerCommands;
use rand::RngCore;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;

/// The limit of one test.
const TEST_LIMIT: Duration = Duration::from_secs(120);
/// The limit of one save.
const SAVE_LIMIT: Duration = Duration::from_secs(60);
/// The message of the error that `jobs.get` answers for an id that no job has. The Android TV app takes a
/// remote error with exactly this message to mean that the engine holds no such job.
const JOB_NOT_FOUND: &str = "Job not found";
/// An id that never had a job.
const NO_SUCH_JOB: &str = "no-such-job";

/// A hold on the library write of one file: `node.append` of the file's announce.
struct Hold {
    /// The SHA-256 of the file, in hex.
    sha256: String,
    /// True once the acquirer has called the write.
    writing: AtomicBool,
    /// The write waits for a permit. `release` gives the only one.
    released: Semaphore,
}

impl Hold {
    fn writing(&self) -> bool {
        self.writing.load(Ordering::SeqCst)
    }

    fn release(&self) {
        self.released.add_permits(1);
    }
}

/// The node that the acquirer writes to: the real node, and a hold that a test can put on a library write.
/// The app's test replaces `node.append` on its node for this. Here the acquirer gets this node instead, which
/// passes each call to the real node.
struct HeldNode {
    node: Arc<CoreNode>,
    hold: Mutex<Option<Arc<Hold>>>,
}

/// What a call to the real node answers.
type Answer<T> = Result<T, NodeError>;

/// Passes each method to the real node.
macro_rules! forward {
    (
        $(fn $get:ident(&self $(, $get_arg:ident: $get_kind:ty)*) $(-> $got:ty)?;)*
        $(async fn $name:ident(&self $(, $arg:ident: $kind:ty)*) $(-> $answer:ty)?;)*
    ) => {
        $(fn $get(&self $(, $get_arg: $get_kind)*) $(-> $got)? {
            <CoreNode as Node>::$get(&self.node $(, $get_arg)*)
        })*
        $(async fn $name(&self $(, $arg: $kind)*) $(-> $answer)? {
            <CoreNode as Node>::$name(&self.node $(, $arg)*).await
        })*
    };
}

impl Node for HeldNode {
    type Error = NodeError;
    type Store = <CoreNode as Node>::Store;
    type Core = <CoreNode as Node>::Core;
    type Channel = <CoreNode as Node>::Channel;
    type Swarm = <CoreNode as Node>::Swarm;
    type Dht = <CoreNode as Node>::Dht;
    type Connection = <CoreNode as Node>::Connection;
    type ConnectionSubscription = <CoreNode as Node>::ConnectionSubscription;
    type Lan = <CoreNode as Node>::Lan;
    type BlobServer = <CoreNode as Node>::BlobServer;
    type PutSource = NodeSource;
    type RechunkOptions = <CoreNode as Node>::RechunkOptions;

    /// `node.append(op)`: the write of the held file's announce waits until the test releases the hold.
    async fn append(&self, op: Value) -> Answer<()> {
        let hold = self.hold.lock().expect("hold").clone();
        if let Some(hold) = hold
            && op["sha256"] == hold.sha256
        {
            hold.writing.store(true, Ordering::SeqCst);
            // The permit goes back to the hold when it drops, so a later write of the op does not wait.
            drop(hold.released.acquire().await.expect("the hold stays open"));
        }
        <CoreNode as Node>::append(&self.node, op).await
    }

    // The acquirer calls `keep_copy` and `copy_existing`, which the trait gives a default. The other methods
    // with a default keep it: the acquirer does not call them.
    forward! {
        fn store(&self) -> &Self::Store;
        fn channel(&self) -> &Self::Channel;
        fn swarm(&self) -> &Self::Swarm;
        fn store_suspension(&self) -> Arc<dyn api::StoreSuspension>;
        fn dht(&self) -> &Self::Dht;
        fn blob_server(&self) -> &Self::BlobServer;
        fn private_routing(&self) -> bool;
        fn bootstrap(&self) -> Option<Value>;
        fn relay_through(&self) -> Option<Value>;
        fn peer_key(&self) -> String;
        fn closing(&self) -> bool;
        fn peer_connections(&self) -> Vec<Self::Connection>;
        fn on_connection(
            &self,
            callback: Box<dyn Fn(Self::Connection) + Send + Sync>
        ) -> Self::ConnectionSubscription;
        fn onchange(&self) -> watch::Receiver<u64>;
        fn keep_copy(&self, blobs: &str, on: bool);
        async fn find_entry(&self, key: &str) -> Answer<Option<Value>>;
        async fn blob_core(&self, key: &str) -> Answer<Self::Core>;
        async fn seedable_cores(&self, include_cached: bool) -> Answer<Vec<api::SeedableCore>>;
        async fn has_lan(&self) -> bool;
        async fn lan_endpoint(&self) -> Option<api::LanEndpoint>;
        async fn dial_lan_peer(&self, endpoint: api::LanEndpoint);
        async fn join_peer(&self, key: &str, lan_first: bool);
        async fn evict_behind(&self, blobs: &str, blob: api::Blob, options: Value) -> Answer<u64>;
        async fn refresh_block_count(&self, core: &Self::Core) -> Answer<()>;
        async fn search(&self, id: Option<&str>, options: SearchOptions) -> Answer<Vec<Entry>>;
        async fn put(&self, meta: api::PutMeta, source: Self::PutSource) -> Answer<api::Announce>;
        async fn drop_store(&self, name: &str) -> Answer<()>;
        async fn publish(
            &self,
            meta: api::PutMeta,
            source: Self::PutSource
        ) -> Answer<api::Published>;
        async fn publish_channel(
            &self,
            meta_or_op: Value,
            source: Option<Self::PutSource>
        ) -> Answer<api::Published>;
        async fn remove(&self, key: &str) -> Answer<()>;
        async fn publish_source(&self, source_key: &str, title: &str) -> Answer<Value>;
        async fn sync_local_channel(&self) -> Answer<api::SyncResult>;
        async fn rechunk_legacy_blobs(
            &self,
            options: Self::RechunkOptions
        ) -> Answer<api::RechunkResult>;
        async fn unpublish_source(&self, key: &str) -> Answer<Value>;
        async fn published_sources(&self) -> Answer<Vec<api::PublishedSource>>;
        async fn add_source(&self, spec: api::SourceSpec, wake: bool) -> Answer<api::Source>;
        async fn remove_source(&self, key: &str) -> Answer<api::Removed>;
        async fn list_sources(&self) -> Vec<api::Source>;
        async fn focus_source(&self, key: &str) -> Answer<bool>;
        async fn set_player_active(&self, active: bool) -> api::OkResult;
        async fn active_source_count(&self) -> usize;
        async fn overlay_topic_count(&self) -> usize;
        async fn discovered_sources(&self) -> Answer<Vec<api::DiscoveredSource>>;
        async fn open_uri(&self, uri: &str, join_source: bool) -> Answer<api::OpenUri>;
        async fn warm(&self, entry: &Value) -> Answer<()>;
        async fn copy_existing(
            &self,
            blobs: &str,
            blob: api::Blob,
            size: u64,
            sha256: &str,
            stall: Duration,
            cancel: Arc<Cancel>,
            on_bytes: Arc<dyn Fn(u64) + Send + Sync>
        ) -> Result<bool, String>;
        async fn identity(&self, reveal_mnemonic: bool) -> Answer<api::Identity>;
        async fn grant_writer(&self, writer: &str, role: &str, alias: &str) -> Answer<api::Grant>;
        async fn revoke_writer(&self, writer: &str, purge_entries: bool) -> Answer<api::Revoke>;
        async fn claim_with_seed(&self, master_seed: &str, alias: &str) -> Answer<api::Claim>;
        async fn rename_writer(&self, writer: &str, name: &str) -> Answer<api::Rename>;
        async fn claim_with_mnemonic(&self, mnemonic: &str, alias: &str) -> Answer<api::Claim>;
        async fn rotate_epoch(&self) -> Answer<api::Epoch>;
        async fn set_allowed_peers(&self, peers: Option<Vec<String>>) -> Answer<()>;
        async fn clear_cache(
            &self,
            key: Option<&str>,
            keep_blobs_hex: Option<&str>
        ) -> Answer<api::CacheCleared>;
        async fn set_cache_max_bytes(&self, bytes: f64) -> u64;
        async fn enforce_cache_ceiling(&self, keep_hex: Option<&str>) -> Answer<api::CacheCeiling>;
        async fn gc_storage(&self, full: bool, streaming: bool) -> Answer<api::StorageGc>;
        async fn status(&self) -> api::Status;
        async fn stream_url(&self, entry: &api::Announce) -> String;
        async fn http_viewing(&self) -> bool;
        async fn mark_bulk_peer(&self, key: &str, on: bool);
        async fn is_source_peer(&self, key: &str) -> bool;
        async fn set_lan(&self, lan: Option<Self::Lan>) -> Answer<()>;
        async fn lan_stats(&self) -> Option<Value>;
        async fn close(&self) -> Answer<()>;
    }
}

/// The source of `node.put` for the acquirer: the real node's.
struct HeldStreams;

impl PutStreamFactory<HeldNode> for HeldStreams {
    fn resumable(&self, source: JobSource<NodeError>) -> NodeSource {
        <NodeStreams as PutStreamFactory<CoreNode>>::resumable(&NodeStreams, source)
    }

    fn reader(&self, source: JobSource<NodeError>) -> NodeSource {
        <NodeStreams as PutStreamFactory<CoreNode>>::reader(&NodeStreams, source)
    }
}

/// The acquirer as the engine's API holds it (`state.acquirer`). The adapter that the app uses for this is
/// private to the engine, so the test has its own. `list`, `get` and `cancel` answer as that one does.
struct ApiJobs(Acquirer<HeldNode>);

impl http::Acquirer for ApiJobs {
    fn add<'a>(&'a self, _request: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        // The tests add their saves on the acquirer.
        Box::pin(async { Err(HttpError::new(400, "the API of this test adds no save")) })
    }

    fn list(&self) -> Value {
        Value::Array(self.0.list())
    }

    fn get(&self, id: &str) -> Value {
        self.0.get(id).unwrap_or(Value::Null)
    }

    fn cancel(&self, id: &str) -> Value {
        self.0.cancel(id).unwrap_or(Value::Null)
    }
}

/// The engine's IPC to the host app: its HRPC server on the peer commands, and the client of the host.
struct Ipc {
    host: HrpcClient,
    /// The server's end. It stays open while the test calls the server.
    _worker: HrpcClient,
}

/// The server passes a call that is not a peer command to the app. `jobs.get` is a peer command.
fn app_call(method: String, _params: Value) -> BoxFuture<'static, Result<Value, String>> {
    Box::pin(async move { Err(format!("this test has no app for {method}")) })
}

fn ipc(commands: Arc<PeerCommands>) -> Ipc {
    let (to_worker, from_host) = mpsc::unbounded_channel::<Bytes>();
    let (to_host, from_worker) = mpsc::unbounded_channel::<Bytes>();
    let handler = Arc::new(WorkerHrpcHandler::new(
        Arc::new(MediaSessionManager::new()),
        commands,
        Arc::new(app_call),
        Arc::new(|_event: Value| {}),
    ));
    Ipc {
        _worker: attach_hrpc(to_host, from_host, handler),
        host: HrpcClient::new(Rpc::from_channels(
            to_worker,
            from_worker,
            Arc::new(CommandRouter::new()),
            bare_rpc::Options::default(),
        )),
    }
}

/// The `jobs.get` call of the host app.
fn jobs_get(id: &str) -> ControlReq {
    ControlReq {
        method: "jobs.get".into(),
        params_json: json!({ "id": id }).to_string(),
    }
}

/// A node with an acquirer, and a source that serves one file.
struct Engine {
    acquirer: Acquirer<HeldNode>,
    node: Arc<CoreNode>,
    /// The node that the acquirer writes to.
    held: Arc<HeldNode>,
    /// The address of the file on the source.
    url: String,
    /// The SHA-256 of the file, in hex.
    sha256: String,
    origin: JoinHandle<()>,
    /// The folder of the node and of `jobs.json`. It is removed when the test ends.
    _storage: tempfile::TempDir,
}

/// What `add` answers: the id of the job in the job list, and the id of its item.
struct Added {
    job_id: String,
    id: String,
}

/// A node with an acquirer, and a source that serves a file. `on_done` runs when a job turns done.
async fn engine(on_done: impl Fn(&Arc<CoreNode>, Value) + Send + Sync + 'static) -> Engine {
    let mut file = vec![0u8; 600 * 1024 + 13];
    rand::thread_rng().fill_bytes(&mut file);
    let sha256: String = Sha256::digest(&file)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let file = Bytes::from(file);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    let origin = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let file = file.clone();
            tokio::spawn(async move {
                let serve = service_fn(move |_request: Request<Incoming>| {
                    let file = file.clone();
                    async move { Ok::<_, Infallible>(Response::new(Full::new(file))) }
                });
                if let Err(error) = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), serve)
                    .await
                {
                    eprintln!("the source's connection ended: {error}");
                }
            });
        }
    });

    let storage = tempfile::tempdir().expect("storage");
    // The app's test puts its node on a local testnet. No other node takes part, so this node gets a bootstrap
    // address that nothing answers, as the other one-node tests here do.
    let node = create_node(json!({
        "storage": storage.path().join("node").display().to_string(),
        "bootstrap": ["127.0.0.1:9"],
    }))
    .await
    .expect("create the node");
    let held = Arc::new(HeldNode {
        node: node.clone(),
        hold: Mutex::default(),
    });
    let acquirer = Acquirer::new(
        held.clone(),
        Arc::new(LocalJobFiles::new(storage.path().join("jobs.json"))),
        Arc::new(UbitPages {
            ubit: String::new(),
        }),
        // The source is a loopback HTTP server.
        Arc::new(HyperHttp {
            allow_private_urls: true,
        }),
        Arc::new(HeldStreams),
        Arc::new(OsRandom),
        AcquireOptions {
            concurrency: 1,
            default_channel: true,
            retry_delay: Duration::ZERO,
            on_done: Some(Arc::new({
                let node = node.clone();
                move |job: Value, _announce: Value| on_done(&node, job)
            })),
            ..AcquireOptions::default()
        },
    );
    Engine {
        acquirer,
        node,
        held,
        url: format!("http://127.0.0.1:{port}/save.mp4"),
        sha256,
        origin,
        _storage: storage,
    }
}

impl Engine {
    /// `acq.add({ id, title, source: { url } })`: a save of the source's file.
    fn add(&self, id: &str, title: &str) -> Added {
        let job = self
            .acquirer
            .add(AddJob {
                id: id.to_owned(),
                title: title.to_owned(),
                source: SourceSpec {
                    url: self.url.clone(),
                    ..SourceSpec::default()
                },
                ..AddJob::default()
            })
            .expect("add the save");
        Added {
            job_id: job["jobId"].as_str().expect("jobId").to_owned(),
            id: job["id"].as_str().expect("id").to_owned(),
        }
    }

    /// Holds the library write of the saved file until the test releases the hold.
    fn hold_library_write(&self) -> Arc<Hold> {
        let hold = Arc::new(Hold {
            sha256: self.sha256.clone(),
            writing: AtomicBool::new(false),
            released: Semaphore::new(0),
        });
        *self.held.hold.lock().expect("hold") = Some(hold.clone());
        hold
    }

    /// The status that the job list (`GET /v1/jobs`) shows for the job.
    fn listed(&self, job_id: &str) -> Option<String> {
        let jobs = self.acquirer.list();
        let job = jobs.iter().find(|job| job["jobId"] == job_id)?;
        job["status"].as_str().map(str::to_owned)
    }

    /// The library: `node.search()`.
    async fn library(&self) -> Vec<Entry> {
        self.node
            .search(None, SearchOptions::default())
            .await
            .expect("search the library")
    }

    /// Polls `check` until it answers. When the limit of a save passes, the test fails and shows the job list.
    async fn until<T>(&self, label: &str, mut check: impl FnMut() -> Option<T>) -> T {
        tokio::time::timeout(SAVE_LIMIT, async {
            loop {
                if let Some(value) = check() {
                    return value;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Timed out waiting for {label}: {:?}", self.acquirer.list()))
    }

    async fn close(self) {
        self.acquirer.close();
        self.node.close().await.expect("close the node");
        self.origin.abort();
    }
}

/// What `on_done` saw: the job, and a library search that started at that moment.
struct AtDone {
    job: Value,
    entries: JoinHandle<Result<Vec<Entry>, <CoreNode as Node>::Error>>,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_save_shows_done_only_after_its_item_is_in_the_library() {
    tokio::time::timeout(TEST_LIMIT, async {
        // A library search that starts when the job turns done must find the item.
        let at_done: Arc<Mutex<Option<AtDone>>> = Arc::default();
        let engine = engine({
            let at_done = at_done.clone();
            move |node: &Arc<CoreNode>, job: Value| {
                // A future does nothing until a task polls it. The search runs as a task of its own, so it
                // starts now, as `node.search()` does in the app.
                let node = node.clone();
                let entries =
                    tokio::spawn(async move { node.search(None, SearchOptions::default()).await });
                *at_done.lock().expect("at_done") = Some(AtDone { job, entries });
            }
        })
        .await;
        // The library write of the saved file waits until the test releases it. Until then the job list must not
        // show the job done: the TV reads that list, and a library search that it starts after a done job must
        // find the item.
        let hold = engine.hold_library_write();
        let added = engine.add("imdb:tt9900201", "Done Order");
        engine
            .until("the library write of the saved file", || {
                hold.writing().then_some(())
            })
            .await;
        // A job that shows done before its item is in the library shows it within this time.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_ne!(
            engine.listed(&added.job_id).as_deref(),
            Some("done"),
            "the job list shows the save done while its library write waits"
        );
        hold.release();
        let AtDone { job, entries } = engine
            .until("the save to end", || {
                at_done.lock().expect("at_done").take()
            })
            .await;

        assert_eq!(job["jobId"], added.job_id);
        assert_eq!(
            job["sha256"], engine.sha256,
            "the job names the file that it saved"
        );
        let entries = entries.await.expect("search task").expect("search");
        let found: Vec<_> = entries
            .iter()
            .map(|entry| (&entry.id, &entry.sha256))
            .collect();
        assert!(
            found.contains(&(&added.id, &engine.sha256)),
            "a search from the done moment lists the item: {found:?}"
        );
        engine.close().await;
    })
    .await
    .expect("the test ends within its limit");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_done_save_stays_done_after_its_item_is_removed() {
    tokio::time::timeout(TEST_LIMIT, async {
        let engine = engine(|_, _| {}).await;
        let added = engine.add("imdb:tt9900202", "Done Then Removed");
        engine
            .until("the save to end", || {
                (engine.listed(&added.job_id).as_deref() == Some("done")).then_some(())
            })
            .await;
        let item = engine
            .library()
            .await
            .into_iter()
            .find(|entry| entry.id == added.id && entry.sha256 == engine.sha256)
            .expect("the library lists the saved item");

        // The relay's library delete (`POST /v1/entries/remove`) removes an item with `node.remove(key)`.
        engine.node.remove(&item.key).await.expect("remove");
        let left = engine.library().await;
        assert!(
            !left.iter().any(|entry| entry.id == added.id),
            "the library no longer lists the item"
        );
        assert_eq!(
            engine.listed(&added.job_id).as_deref(),
            Some("done"),
            "the job list still shows the save done"
        );
        engine.close().await;
    })
    .await
    .expect("the test ends within its limit");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_of_a_dismissed_job_fails_with_job_not_found() {
    tokio::time::timeout(TEST_LIMIT, async {
        let engine = engine(|_, _| {}).await;
        // The app's peer commands (`createPeerCommands`), on an API that holds this node and this acquirer.
        let commands = Arc::new(PeerCommands::new());
        commands.set_api(Some(Arc::new(Api::with_node(
            Options {
                acquirer: Some(Arc::new(ApiJobs(engine.acquirer.clone()))),
                ..Options::default()
            },
            engine.node.clone(),
        ))));
        // The app's test calls the peer commands. This one also makes each call as the host app does: over
        // the engine's HRPC server.
        let ipc = ipc(commands.clone());

        let added = engine.add("imdb:tt9900203", "Done Then Dismissed");
        engine
            .until("the save to end", || {
                (engine.listed(&added.job_id).as_deref() == Some("done")).then_some(())
            })
            .await;
        let held = commands
            .dispatch_control("jobs.get", json!({ "id": added.job_id }))
            .await
            .expect("jobs.get of the done job");
        assert_eq!(held["jobId"], added.job_id);
        assert_eq!(
            held["status"], "done",
            "the engine answers with the done job while it holds it"
        );
        let answer = ipc
            .host
            .control_call(&jobs_get(&added.job_id))
            .await
            .expect("jobs.get of the done job, over IPC");
        let held: Value = serde_json::from_str(&answer.result_json).expect("the job as JSON");
        assert_eq!(held["jobId"], added.job_id);
        assert_eq!(
            held["status"], "done",
            "the engine answers with the done job over IPC while it holds it"
        );

        // The user dismisses the done job: `acq.cancel(jobId)`.
        assert!(
            engine.acquirer.cancel(&added.job_id).is_some(),
            "the acquirer dismisses the done job"
        );

        // No job has that id now. An id that never had a job gets the same answer.
        for id in [added.job_id.as_str(), NO_SUCH_JOB] {
            let error = commands
                .dispatch_control("jobs.get", json!({ "id": id }))
                .await
                .expect_err("jobs.get of an id that no job has");
            assert_eq!(error, JOB_NOT_FOUND, "jobs.get of {id}");
            match ipc.host.control_call(&jobs_get(id)).await {
                Err(RpcError::Remote(remote)) => {
                    assert_eq!(remote.message, JOB_NOT_FOUND, "jobs.get of {id}, over IPC");
                    assert_eq!(remote.code, "", "the error has no code");
                    assert_eq!(remote.errno, 0, "the error has no errno");
                }
                Err(other) => panic!("jobs.get over IPC answers a remote error: {other:?}"),
                Ok(answer) => panic!(
                    "jobs.get of an id that no job has answers: {}",
                    answer.result_json
                ),
            }
        }

        commands.set_api(None);
        engine.close().await;
    })
    .await
    .expect("the test ends within its limit");
}
