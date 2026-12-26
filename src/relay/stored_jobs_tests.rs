//! The job routes while no acquirer is installed. Before the node opens and while it reopens,
//! `GET /v1/jobs` and `GET /v1/jobs/<id>` answer the jobs that `jobs.json` holds, as the app's relay
//! answers `state.fallbackJobs()` (`bin/relay.js`, `src/http.js`). An empty list there ends every
//! save that a client follows. The stored jobs keep their public form only, and once an acquirer is
//! installed, its live list wins over the file.
//!
//! These routes are only as correct as the file. The relay answers a DELETE only after `jobs.json`
//! holds the change, so a reopen never lists a job again that a DELETE removed.

use super::Relay;
use crate::acquire::{
    AcquireOptions, Acquirer, HyperHttp, JobFiles, LocalJobFiles, OsRandom, UbitPages,
};
use crate::node::Node;
use crate::node::core::{CoreNode, NodeStreams};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const RUNNING: &str = "00000000-0000-4000-8000-000000000001";
const FAILED: &str = "00000000-0000-4000-8000-000000000002";
const DONE: &str = "00000000-0000-4000-8000-000000000003";
const STALE: &str = "00000000-0000-4000-8000-000000000004";
/// A header value that only the private source of the stored save holds.
const SECRET: &str = "Bearer stored-secret";
/// A source for a relay that never opens its node, so nothing fetches it.
const NEVER_FETCHED: &str = "http://127.0.0.1:9/private-source.mp4";
/// The fields that `jobs.json` holds and `public_job` leaves out.
const PRIVATE: [&str; 8] = [
    "source",
    "announce",
    "existing",
    "storeKey",
    "etag",
    "lastModified",
    "hashState",
    "hashBytes",
];

fn env(storage: &Path) -> HashMap<String, String> {
    let storage = storage.to_str().expect("a UTF-8 path");
    [
        ("PEARTUBE_STORAGE", storage),
        ("PEARTUBE_API_HOST", "127.0.0.1"),
        ("PEARTUBE_API_PORT", "0"),
        ("PEARTUBE_HTTPS_PORT", "0"),
        ("PEARTUBE_BOOTSTRAP", "127.0.0.1:9"),
        ("PEARTUBE_LAN", "0"),
        // The save in flight reads from a local source.
        ("PEARTUBE_ALLOW_PRIVATE_URLS", "1"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .into_iter()
    .collect()
}

/// The library item of a job: `protocol::is_id` takes `kind:name` in lowercase letters and digits.
fn item_id(job_id: &str) -> String {
    format!("video:{}", job_id.replace('-', ""))
}

/// A job as `jobs.json` holds it. A restore keeps `failed` (with no source) and `done` as they are.
fn job(job_id: &str, status: &str) -> Value {
    json!({
        "jobId": job_id,
        "id": item_id(job_id),
        "title": format!("A {status} save"),
        "status": status,
        "created": 1
    })
}

/// A save in flight, with the private fields that `jobs.json` keeps for a restart. A restore
/// queues it again.
fn saving(source: &str) -> Value {
    json!({
        "jobId": RUNNING,
        "id": item_id(RUNNING),
        "title": "A running save",
        "status": "running",
        "created": 1,
        "source": { "url": source, "headers": { "Authorization": SECRET } },
        "etag": "\"stored-etag\""
    })
}

fn write_jobs(storage: &Path, jobs: &[Value]) {
    let text = Value::Array(jobs.to_vec()).to_string();
    let file = storage.join("jobs.json");
    std::fs::write(file, text).expect("write jobs.json");
}

/// Makes each write of `jobs.json` fail, or work again. The write first creates a temp file beside
/// `jobs.json` (`write_json_state`); a read-only storage directory refuses that, and `jobs.json`
/// stays readable for the reopen window.
#[cfg(unix)]
fn block_writes(storage: &Path, blocked: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mode = if blocked { 0o500 } else { 0o700 };
    std::fs::set_permissions(storage, std::fs::Permissions::from_mode(mode))
        .expect("set the storage mode");
    if blocked {
        assert!(
            std::fs::File::create(storage.join("probe")).is_err(),
            "a read-only storage directory refuses new files (a root process writes anyway)"
        );
    }
}

/// A local HTTP source that accepts each request and never answers, so a save from it stays
/// `running`.
async fn silent_source() -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the source");
    let addr = listener.local_addr().expect("the source address");
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    format!("http://{addr}/private-source.mp4")
}

/// The status and the parsed body of one request.
async fn request(addr: SocketAddr, method: &str, path: &str) -> (u16, Value) {
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let response = tokio::time::timeout(Duration::from_secs(10), async {
        let mut client = TcpStream::connect(addr).await.expect("the API listens");
        client
            .write_all(request.as_bytes())
            .await
            .expect("send the request");
        let mut response = String::new();
        client
            .read_to_string(&mut response)
            .await
            .expect("read the answer");
        response
    })
    .await
    .expect("the relay did not answer within 10 s");
    let (head, body) = response.split_once("\r\n\r\n").expect("headers end");
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("a status code");
    (status, serde_json::from_str(body).expect("a JSON body"))
}

/// The jobs that `GET /v1/jobs` lists, in order.
async fn jobs(addr: SocketAddr) -> Vec<Value> {
    let (status, body) = request(addr, "GET", "/v1/jobs").await;
    assert_eq!(status, 200, "GET /v1/jobs: {body}");
    body["jobs"].as_array().expect("a jobs array").clone()
}

/// The job IDs that `GET /v1/jobs` lists, in order.
async fn listed(addr: SocketAddr) -> Vec<String> {
    let jobs = jobs(addr).await;
    let id = |job: &Value| job["jobId"].as_str().expect("a jobId").to_owned();
    jobs.iter().map(id).collect()
}

/// What `GET /v1/jobs/<id>` answers, or `None` when the relay answers 404.
async fn job_by_id(addr: SocketAddr, job_id: &str) -> Option<Value> {
    let (status, body) = request(addr, "GET", &format!("/v1/jobs/{job_id}")).await;
    if status == 404 {
        return None;
    }
    assert_eq!(status, 200, "GET /v1/jobs/{job_id}: {body}");
    Some(body)
}

/// The status that `GET /v1/jobs/<id>` gives the job.
async fn status_of(addr: SocketAddr, job_id: &str) -> Option<String> {
    let job = job_by_id(addr, job_id).await?;
    Some(job["status"].as_str().expect("a status").to_owned())
}

async fn wait_for_status(addr: SocketAddr, job_id: &str, status: &str) {
    let mut last = None;
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            last = job_by_id(addr, job_id).await;
            if last.as_ref().is_some_and(|job| job["status"] == status) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "{job_id} never became {status}: {last:?}");
}

/// A job answer holds none of the private fields of its stored form.
fn assert_public(job: &Value) {
    for key in PRIVATE {
        assert!(job.get(key).is_none(), "{key} in {job}");
    }
    let text = job.to_string();
    assert!(!text.contains(SECRET), "{text}");
    assert!(!text.contains("private-source"), "{text}");
}

/// `Relay::listen` serves the API; `Relay::start` installs the acquirer later, as the app's relay
/// serves before `createAcquirer` runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_job_routes_answer_the_stored_jobs_before_the_node_opens() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let seeded = [saving(NEVER_FETCHED), job(FAILED, "failed")];
    write_jobs(dir.path(), &seeded);
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    let addr = relay.addresses()[0];

    assert_eq!(listed(addr).await, [RUNNING, FAILED]);
    jobs(addr).await.iter().for_each(assert_public);
    let running = job_by_id(addr, RUNNING).await.expect("the running save");
    assert_eq!(running["status"], "running");
    assert_public(&running);
    assert_eq!(status_of(addr, FAILED).await.as_deref(), Some("failed"));
    assert_eq!(status_of(addr, STALE).await, None);
    relay.shutdown().await;
}

/// A reopen is `close_locked`, then `open_locked`. Between the two no acquirer is installed, and
/// the job routes answer what the closed acquirer saved: the save in flight stays listed, and a job
/// dismissed before the reopen stays gone. Once the new acquirer is installed, its live list wins
/// over a stale `jobs.json`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_job_routes_answer_the_stored_jobs_while_the_node_reopens() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let source = silent_source().await;
    let seeded = [saving(&source), job(FAILED, "failed"), job(DONE, "done")];
    write_jobs(dir.path(), &seeded);
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    // The restore queues the save again, and it runs against the silent source.
    wait_for_status(addr, RUNNING, "running").await;
    assert_eq!(listed(addr).await, [RUNNING, FAILED, DONE]);

    let (status, dismissed) = request(addr, "DELETE", &format!("/v1/jobs/{DONE}")).await;
    assert_eq!(
        (status, dismissed["status"].as_str()),
        (200, Some("removed"))
    );

    // Close as a reopen does, and hold the lifecycle turn so that nothing opens the node again.
    let mut open = relay.turn().await.expect("the lifecycle turn");
    relay.close_locked(&mut open, None).await;
    assert!(relay.0.acquirer.lock().expect("acquirer slot").is_none());
    assert_eq!(listed(addr).await, [RUNNING, FAILED]);
    jobs(addr).await.iter().for_each(assert_public);
    let running = job_by_id(addr, RUNNING).await.expect("the running save");
    assert_eq!(running["status"], "running");
    assert_public(&running);
    assert_eq!(status_of(addr, DONE).await, None);

    relay
        .open_locked(&mut open)
        .await
        .expect("the node opens again");
    drop(open);
    wait_for_status(addr, RUNNING, "running").await;
    // A stale file: the live list wins over its rows.
    let stale = [job(RUNNING, "failed"), job(STALE, "running")];
    write_jobs(dir.path(), &stale);
    assert_eq!(listed(addr).await, [RUNNING, FAILED]);
    assert_eq!(status_of(addr, RUNNING).await.as_deref(), Some("running"));
    assert_eq!(status_of(addr, STALE).await, None);
    relay.shutdown().await;
}

/// A control: with no `jobs.json`, the job routes answer an empty list and no job, before the node
/// opens and after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_job_routes_answer_an_empty_list_when_no_jobs_are_stored() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    let addr = relay.addresses()[0];
    assert_eq!(listed(addr).await, Vec::<String>::new());
    assert_eq!(status_of(addr, RUNNING).await, None);

    relay.start().await.expect("the node opens");
    assert_eq!(listed(addr).await, Vec::<String>::new());
    assert_eq!(status_of(addr, RUNNING).await, None);
    relay.shutdown().await;
}

/// Once an acquirer is installed, its live list wins over `jobs.json` also when the list is empty:
/// a stale file then adds no job to the list and answers no job by ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_installed_acquirer_with_no_jobs_wins_over_a_stale_file() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    // The acquirer opened with no jobs. The file is written after it opened, so it is stale.
    write_jobs(dir.path(), &[job(STALE, "failed")]);
    assert_eq!(listed(addr).await, Vec::<String>::new());
    assert_eq!(status_of(addr, STALE).await, None);
    relay.shutdown().await;
}

/// The relay answers a DELETE only after `jobs.json` holds the change: the app's acquirer saves the
/// list without the job before it drops the job (`src/acquire.js` `cancel`). When the write fails,
/// the DELETE answers the error and the job stays, in the live list and in what the job routes
/// answer while the node reopens.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dismissal_that_cannot_be_saved_keeps_the_job() {
    let dir = tempfile::tempdir().expect("a temp dir");
    write_jobs(dir.path(), &[job(FAILED, "failed"), job(DONE, "done")]);
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    assert_eq!(listed(addr).await, [FAILED, DONE]);

    block_writes(dir.path(), true);
    let (status, answer) = request(addr, "DELETE", &format!("/v1/jobs/{DONE}")).await;
    assert_eq!(status, 400, "DELETE /v1/jobs/{DONE}: {answer}");
    assert_eq!(listed(addr).await, [FAILED, DONE]);
    // The close cannot save either, and the reopen window answers the file: the job is there.
    let mut open = relay.turn().await.expect("the lifecycle turn");
    relay.close_locked(&mut open, None).await;
    assert_eq!(listed(addr).await, [FAILED, DONE]);
    assert_eq!(status_of(addr, DONE).await.as_deref(), Some("done"));

    // A control: once the write works, the same DELETE removes the job, and the file holds the
    // change when the relay answers. A close that cannot save then lists the job no more.
    block_writes(dir.path(), false);
    relay
        .open_locked(&mut open)
        .await
        .expect("the node opens again");
    let (status, dismissed) = request(addr, "DELETE", &format!("/v1/jobs/{DONE}")).await;
    assert_eq!(
        (status, dismissed["status"].as_str()),
        (200, Some("removed"))
    );
    block_writes(dir.path(), true);
    relay.close_locked(&mut open, None).await;
    assert_eq!(listed(addr).await, [FAILED]);
    assert_eq!(status_of(addr, DONE).await, None);
    drop(open);
    relay.shutdown().await;
    // The temp dir removes its files only from a writable directory.
    block_writes(dir.path(), false);
}

/// The same holds for a save in flight: when `jobs.json` cannot hold the cancel, the DELETE answers
/// the error and the save keeps running, as the app's acquirer puts the status back.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_that_cannot_be_saved_keeps_the_save_running() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let source = silent_source().await;
    write_jobs(dir.path(), &[saving(&source)]);
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    wait_for_status(addr, RUNNING, "running").await;

    block_writes(dir.path(), true);
    let (status, answer) = request(addr, "DELETE", &format!("/v1/jobs/{RUNNING}")).await;
    assert_eq!(status, 400, "DELETE /v1/jobs/{RUNNING}: {answer}");
    assert_eq!(status_of(addr, RUNNING).await.as_deref(), Some("running"));

    // A control: once the write works again, the same DELETE cancels the save.
    block_writes(dir.path(), false);
    let (status, cancelled) = request(addr, "DELETE", &format!("/v1/jobs/{RUNNING}")).await;
    assert_eq!(
        (status, cancelled["status"].as_str()),
        (200, Some("cancelled"))
    );
    relay.shutdown().await;
}

/// A DELETE takes the acquirer out of its slot and then cancels without a relay lock, so a
/// reopen can close the acquirer between the two steps. A closed acquirer writes nothing, so it
/// refuses the cancel: the job stays in `jobs.json` and in what the job routes answer while the
/// node reopens. The app runs its routes and `close` on one thread, so there a DELETE never
/// meets a closed acquirer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dismissal_that_meets_a_closed_acquirer_keeps_the_job() {
    let dir = tempfile::tempdir().expect("a temp dir");
    write_jobs(dir.path(), &[job(FAILED, "failed"), job(DONE, "done")]);
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    assert_eq!(listed(addr).await, [FAILED, DONE]);

    // The first step of the DELETE, as `AcquirerBridge::current` takes it. A reopen then closes
    // the acquirer, and only after that does the cancel of the DELETE run.
    let slot = relay.0.acquirer.lock().expect("acquirer slot").clone();
    let acquirer = slot.expect("an installed acquirer");
    let mut open = relay.turn().await.expect("the lifecycle turn");
    relay.close_locked(&mut open, None).await;
    let answer = acquirer.cancel(DONE);
    assert!(
        answer.is_err(),
        "a closed acquirer answered the cancel without a write: {answer:?}"
    );
    assert_eq!(listed(addr).await, [FAILED, DONE]);
    assert_eq!(status_of(addr, DONE).await.as_deref(), Some("done"));
    drop(open);
    relay.shutdown().await;
}

/// A job that reads the file from the copy in the core `blobs`.
fn copying(job_id: &str, status: &str, blobs: &str) -> Value {
    let mut job = job(job_id, status);
    job["existing"] = json!({
        "key": null,
        "size": 4,
        "sha256": "c".repeat(64),
        "blobs": blobs,
        "blob": { "byteOffset": 0, "blockOffset": 0, "blockLength": 1, "byteLength": 4 }
    });
    job
}

/// The cores that `kept-copies.json` holds, in order.
fn kept(storage: &Path) -> Vec<String> {
    let text = std::fs::read_to_string(storage.join("kept-copies.json")).expect("the kept copies");
    serde_json::from_str(&text).expect("a JSON list")
}

async fn wait_for_kept(storage: &Path, expected: &[&str]) {
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        while kept(storage) != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "kept {:?}, not {expected:?}",
        kept(storage)
    );
}

/// The hold on a kept copy is one flag per core, whoever took it. A DELETE of a job that once read a
/// copy must not drop the hold while a library title or another job still needs that core, or the
/// next cache clean deletes the only bytes of a saved title. The last job to need a core ends its hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_job_leaves_the_kept_copy_that_a_title_or_another_job_needs() {
    const UNAPPLIED: &str = "00000000-0000-4000-8000-000000000005";
    let dir = tempfile::tempdir().expect("a temp dir");
    let (saved, unapplied, shared) = ("a".repeat(64), "d".repeat(64), "b".repeat(64));
    let mut copier = copying(RUNNING, "running", &shared);
    copier["source"] = json!({ "url": NEVER_FETCHED });
    let seeded = [
        copying(FAILED, "failed", &saved),
        copying(UNAPPLIED, "failed", &unapplied),
        copying(STALE, "failed", &shared),
        copier,
    ];
    write_jobs(dir.path(), &seeded);
    std::fs::write(
        dir.path().join("kept-copies.json"),
        json!([saved, unapplied]).to_string(),
    )
    .expect("write kept-copies.json");
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let addr = relay.addresses()[0];
    let node = {
        let open = relay.0.open.lock().await;
        open.as_ref().expect("an open node").node.clone()
    };
    let title = |id: &str, blobs: &str| {
        json!({
            "type": "announce",
            "id": id,
            "title": "A saved title",
            "size": 4,
            "sha256": "c".repeat(64),
            "blobs": blobs,
            "blob": { "byteOffset": 0, "blockOffset": 0, "blockLength": 1, "byteLength": 4 }
        })
    };
    let write = node.append(title("imdb:tt0000001", &saved));
    tokio::time::timeout(Duration::from_secs(30), write)
        .await
        .expect("the title lands within 30 s")
        .expect("the title is saved");
    // The channel view does not show this title yet; the catalog lists it from its saved announces.
    node.catalog()
        .record_local_announce(&title("imdb:tt0000002", &unapplied));
    // The running job took its hold on the shared core.
    wait_for_kept(dir.path(), &[&saved, &unapplied, &shared]).await;

    for id in [FAILED, UNAPPLIED, STALE] {
        let (status, removed) = request(addr, "DELETE", &format!("/v1/jobs/{id}")).await;
        assert_eq!((status, removed["status"].as_str()), (200, Some("removed")));
    }
    // A release runs after the answer, so the holds must also last a while.
    for _ in 0..50 {
        assert_eq!(
            kept(dir.path()),
            [saved.as_str(), unapplied.as_str(), shared.as_str()],
            "a DELETE dropped a hold that another owner needs"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A control: the last job that needs the shared core takes its hold along.
    let (status, cancelled) = request(addr, "DELETE", &format!("/v1/jobs/{RUNNING}")).await;
    assert_eq!(
        (status, cancelled["status"].as_str()),
        (200, Some("cancelled"))
    );
    wait_for_kept(dir.path(), &[&saved, &unapplied]).await;
    drop(node);
    relay.shutdown().await;
}

/// The job files of an acquirer, with a gate between the list that a save took and its write.
struct GatedFiles {
    files: LocalJobFiles,
    /// Runs once, inside the next `write_jobs`, before the bytes land.
    gate: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The test sets it when `Acquirer::close` has returned.
    closed: AtomicBool,
    /// A write landed after `closed`.
    late: AtomicBool,
}

impl JobFiles for GatedFiles {
    fn read_jobs(&self) -> Option<String> {
        self.files.read_jobs()
    }

    fn write_jobs(&self, json: &str) -> Result<(), String> {
        let gate = self.gate.lock().expect("the gate").take();
        if let Some(gate) = gate {
            gate();
        }
        let closed = self.closed.load(Ordering::SeqCst);
        let written = self.files.write_jobs(json);
        self.late.fetch_or(closed, Ordering::SeqCst);
        written
    }

    fn clean_temp(&self) {
        self.files.clean_temp();
    }

    fn make_temp_dir(&self) -> Result<String, String> {
        self.files.make_temp_dir()
    }

    fn remove_dir(&self, path: &str) {
        self.files.remove_dir(path);
    }

    fn file_size(&self, path: &str) -> Option<u64> {
        self.files.file_size(path)
    }

    fn open_read(&self, path: &str) -> Result<Box<dyn AsyncRead + Send + Unpin>, String> {
        self.files.open_read(path)
    }
}

/// A done job whose file `repoint_blob` moves: a change that ends in a plain `save()`.
fn announced(blobs: &str) -> Value {
    let mut job = job(STALE, "done");
    job["announce"] = json!({ "blobs": blobs, "blob": { "blockOffset": 0 } });
    job
}

/// An acquirer with the jobs `announced("old")` and `DONE`, on the node of an open relay. The
/// relay's own acquirer is closed, so it writes nothing more.
async fn gated_acquirer(relay: &Relay, storage: &Path) -> (Acquirer<CoreNode>, Arc<GatedFiles>) {
    let node = {
        let open = relay.0.open.lock().await;
        let open = open.as_ref().expect("an open node");
        open.acquirer.close();
        open.node.clone()
    };
    write_jobs(storage, &[announced("old"), job(DONE, "done")]);
    let files = Arc::new(GatedFiles {
        files: LocalJobFiles::new(storage.join("jobs.json")),
        gate: Mutex::new(None),
        closed: AtomicBool::new(false),
        late: AtomicBool::new(false),
    });
    let acquirer = Acquirer::new(
        node,
        files.clone(),
        Arc::new(UbitPages {
            ubit: "ubit".into(),
        }),
        Arc::new(HyperHttp {
            allow_private_urls: false,
        }),
        Arc::new(NodeStreams),
        Arc::new(OsRandom),
        AcquireOptions::default(),
    );
    (acquirer, files)
}

/// Starts `newer` on another thread while an older save has its list and has not written it.
///
/// The gate asks for the lock before `newer` starts, so nothing depends on how fast a thread runs.
/// When the save holds the jobs lock, `newer` can only follow it: the save goes on, and `newer`
/// ends after it. When the lock is free, `newer` runs to its end first, and the older list lands
/// last.
fn race_an_older_save(
    acquirer: &Acquirer<CoreNode>,
    files: &GatedFiles,
    newer: impl FnOnce(&Acquirer<CoreNode>) + Send + 'static,
) {
    let runtime = tokio::runtime::Handle::current();
    let (waiting, waits) = mpsc::channel();
    let racer = acquirer.clone();
    *files.gate.lock().expect("the gate") = Some(Box::new(move || {
        let locked = racer.jobs_locked();
        let thread = std::thread::spawn(move || {
            let _runtime = runtime.enter();
            newer(&racer);
        });
        if locked {
            waiting.send(thread).expect("the test waits");
        } else {
            thread.join().expect("the newer change");
        }
    }));
    let target = json!({ "blobs": "new", "blob": { "blockOffset": 0 } });
    assert_eq!(acquirer.repoint_blob("old:0", &target), 1);
    assert!(
        files.gate.lock().expect("the gate").is_none(),
        "the older save reached its write"
    );
    if let Ok(thread) = waits.try_recv() {
        thread.join().expect("the newer change");
    }
}

/// A save writes its list under the jobs lock. Without the lock, a save that took its list before
/// a dismissal lands after the dismissal's write, and `jobs.json` holds the dismissed job again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_save_cannot_bring_back_a_dismissed_job() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let (acquirer, files) = gated_acquirer(&relay, dir.path()).await;

    race_an_older_save(&acquirer, &files, |acquirer| {
        let removed = acquirer.cancel(DONE).expect("a saved dismissal");
        assert_eq!(removed.expect("the done job")["status"], "removed");
    });
    let text = std::fs::read_to_string(dir.path().join("jobs.json")).expect("read jobs.json");
    let stored: Value = serde_json::from_str(&text).expect("a JSON list");
    let stored: Vec<_> = stored
        .as_array()
        .expect("a list")
        .iter()
        .map(|job| (job["jobId"].as_str(), job["announce"]["blobs"].as_str()))
        .collect();
    assert_eq!(
        stored,
        [(Some(STALE), Some("new"))],
        "an older list landed after the dismissal"
    );

    acquirer.close();
    relay.shutdown().await;
}

/// `close` waits for a save that has its list, so no write lands after it. A late write would
/// replace the file of the acquirer that a reopen installs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_save_cannot_land_after_close() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let relay = Relay::listen(env(dir.path()))
        .await
        .expect("the relay listens");
    relay.start().await.expect("the node opens");
    let (acquirer, files) = gated_acquirer(&relay, dir.path()).await;

    let marks = files.clone();
    race_an_older_save(&acquirer, &files, move |acquirer| {
        acquirer.close();
        marks.closed.store(true, Ordering::SeqCst);
    });
    assert!(files.closed.load(Ordering::SeqCst), "the acquirer closed");
    assert!(
        !files.late.load(Ordering::SeqCst),
        "a write landed after close"
    );
    relay.shutdown().await;
}
