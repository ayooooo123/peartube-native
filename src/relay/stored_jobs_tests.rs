//! The job routes while no acquirer is installed. Before the node opens and while it reopens,
//! `GET /v1/jobs` and `GET /v1/jobs/<id>` answer the jobs that `jobs.json` holds, as the app's relay
//! answers `state.fallbackJobs()` (`bin/relay.js`, `src/http.js`). An empty list there ends every
//! save that a client follows. The stored jobs keep their public form only, and once an acquirer is
//! installed, its live list wins over the file.

use super::Relay;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
