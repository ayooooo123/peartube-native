//! The app's `test/acquire-done-library.test.js`, on this engine's node and acquirer.
//!
//! The Android TV app decides a done save with a library search that starts after a job list showed the job
//! done (`TvSaves`). Two facts of the engine make that sound: a save shows done only after its item is in the
//! library, so such a search finds the item; and a done save stays done after the user removes its item, so a
//! done job alone does not show that the item is in the library.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use peartube_native::acquire::{
    AcquireOptions, Acquirer, AddJob, HyperHttp, LocalJobFiles, OsRandom, SourceSpec, UbitPages,
};
use peartube_native::node::Node;
use peartube_native::node::api::{Entry, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeStreams, create_node};
use rand::RngCore;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// The limit of one test.
const TEST_LIMIT: Duration = Duration::from_secs(120);
/// The limit of one save.
const SAVE_LIMIT: Duration = Duration::from_secs(60);

/// A node with an acquirer, and a source that serves one file.
struct Engine {
    acquirer: Acquirer<CoreNode>,
    node: Arc<CoreNode>,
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
    let acquirer = Acquirer::new(
        node.clone(),
        Arc::new(LocalJobFiles::new(storage.path().join("jobs.json"))),
        Arc::new(UbitPages {
            ubit: String::new(),
        }),
        // The source is a loopback HTTP server.
        Arc::new(HyperHttp {
            allow_private_urls: true,
        }),
        Arc::new(NodeStreams),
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
        // The first moment that a job list can show the job done. A library search that starts here must find
        // the item.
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
        let added = engine.add("imdb:tt9900201", "Done Order");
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
