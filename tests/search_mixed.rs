//! Global search (`search`, the app's `src/search.js`) between the real JS node and this port on
//! one local HyperDHT testnet, both ways: a JS relay answers a Rust searcher, and a Rust relay
//! answers a JS searcher. Each searcher follows nothing, finds the film through the search topic,
//! and plays exact bytes from the relay that answered. The Rust searcher also finds a file the
//! relay got after a search that missed it, by asking the same search again. A Rust TV reads a
//! search hit from the JS relay the sender's search names (`joinHolder`, app #899).
//!
//! Needs `node`, the app checkout (`PEARTUBE_APP`, else the sibling `../peartube`) and its installed
//! modules; `#[ignore]` so `cargo test` stays offline.

use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use peartube_native::node::Node;
use peartube_native::node::api::OpenUri;

const HARNESS: &str = "tests/js/search-mixed.mjs";

fn app_dir() -> String {
    std::env::var("PEARTUBE_APP").unwrap_or_else(|_| {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../peartube")
            .to_string_lossy()
            .into_owned()
    })
}

fn has_app() -> bool {
    std::path::Path::new(&app_dir())
        .join("src/search.js")
        .exists()
}

struct Harness {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: Lines<BufReader<ChildStdout>>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_js(mode: &str, args: &[String]) -> Harness {
    let mut child = Command::new("node")
        .arg(HARNESS)
        .arg(mode)
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env("PEARTUBE_APP", app_dir())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("node");
    let stdin = child.stdin.take();
    let stdout = BufReader::new(child.stdout.take().expect("stdout")).lines();
    Harness {
        child,
        stdin,
        stdout,
    }
}

impl Harness {
    /// The harness's next JSON line.
    fn result(&mut self) -> Value {
        let line = self
            .stdout
            .next()
            .expect("harness printed nothing")
            .expect("read line");
        serde_json::from_str(&line).expect("harness json")
    }

    fn send(&mut self, command: &str) {
        let stdin = self.stdin.as_mut().expect("stdin");
        writeln!(stdin, "{command}").expect("write command");
        stdin.flush().expect("flush");
    }
}

fn tempdir() -> std::path::PathBuf {
    tempfile::Builder::new()
        .prefix("peartube-search-mixed-")
        .tempdir()
        .expect("tempdir")
        .keep()
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[test]
fn v2_search_discovery_vector() {
    let hex = peartube_native::private_overlay::to_hex(&*peartube_native::search::SEARCH_TOPIC);
    assert_eq!(
        hex,
        "4646a5cb08962943aef4a2e9d12a1ed5f150742b9aadf41389c8d4a894fefa6c"
    );
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime")
}

async fn rust_node(
    storage: &std::path::Path,
    bootstrap: &Value,
) -> Arc<peartube_native::node::core::CoreNode> {
    peartube_native::node::core::create_node(json!({
        "storage": storage.to_string_lossy(),
        "bootstrap": bootstrap,
    }))
    .await
    .expect("rust node")
}

/// A JS relay answers this port's search: the film, never its non-media file; the played link
/// reads exact bytes.
#[test]
#[ignore = "needs node and the PearTube app checkout"]
fn js_relay_answers_a_rust_searcher() {
    if !has_app() {
        eprintln!("skipped: set PEARTUBE_APP to an app checkout with src/search.js");
        return;
    }
    let runtime = runtime();
    let mut testnet = spawn_js("testnet", &[]);
    let bootstrap = testnet.result()["bootstrap"].clone();
    let mut relay = spawn_js("relay", &[bootstrap.to_string()]);
    let film = relay.result();

    let storage = tempdir();
    let node = runtime.block_on(rust_node(&storage, &bootstrap));
    let end = Instant::now() + Duration::from_secs(120);
    let rows = loop {
        let rows = runtime
            .block_on(node.search_global("1979 stalker", None, 20))
            .expect("search");
        if !rows.is_empty() || Instant::now() > end {
            break rows;
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    let ids: Vec<&str> = rows.iter().filter_map(|row| row["id"].as_str()).collect();
    assert_eq!(
        ids,
        vec![film["id"].as_str().unwrap()],
        "only the checked film: {rows:?}"
    );
    let magnet = rows[0]["magnetUrl"].as_str().expect("magnet");
    assert!(!magnet.contains("source="), "a hit names no channel");
    let OpenUri::Watch { entry } = runtime
        .block_on(node.open_uri(magnet, false))
        .expect("open")
    else {
        panic!("a watch link");
    };
    let mut fetch = spawn_js("fetch", std::slice::from_ref(&entry.stream_url));
    assert_eq!(
        fetch.result()["sha256"],
        film["sha256"],
        "the played hit is the exact film"
    );

    // A file the relay gets after a search that missed it shows up when the same search is
    // asked again.
    let none = runtime
        .block_on(node.search_global("solaris", None, 20))
        .expect("search");
    assert!(none.is_empty(), "nothing matches yet: {none:?}");
    relay.send("publish");
    let late_film = relay.result();
    let end = Instant::now() + Duration::from_secs(60);
    let late = loop {
        let rows = runtime
            .block_on(node.search_global("solaris", None, 20))
            .expect("search");
        if !rows.is_empty() || Instant::now() > end {
            break rows;
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    let ids: Vec<&str> = late.iter().filter_map(|row| row["id"].as_str()).collect();
    assert_eq!(
        ids,
        vec![late_film["id"].as_str().unwrap()],
        "the same search finds the file published after it: {late:?}"
    );
    runtime.block_on(node.close()).expect("close");
    let _ = std::fs::remove_dir_all(&storage);
    let _ = &mut testnet;
}

/// This port's relay answers a JS searcher, and the JS searcher plays exact bytes from it.
#[test]
#[ignore = "needs node and the PearTube app checkout"]
fn rust_relay_answers_a_js_searcher() {
    if !has_app() {
        eprintln!("skipped: set PEARTUBE_APP to an app checkout with src/search.js");
        return;
    }
    let runtime = runtime();
    let mut testnet = spawn_js("testnet", &[]);
    let bootstrap = testnet.result()["bootstrap"].clone();

    let storage = tempdir();
    let node = runtime.block_on(rust_node(&storage, &bootstrap));
    let mut film = vec![0u8; 1024 * 1024 + 13];
    for (index, byte) in film.iter_mut().enumerate() {
        *byte = (index.wrapping_mul(2_654_435_761) >> 7) as u8;
    }
    film[..4].copy_from_slice(&[0x1a, 0x45, 0xdf, 0xa3]);
    let published = runtime
        .block_on(node.publish(
            peartube_native::node::api::PutMeta {
                id: "imdb:tt0079944".into(),
                title: "Stalker (1979)".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: Some(Some(film.len() as u64)),
                extra: serde_json::Map::new(),
            },
            peartube_native::node::core::NodeSource::bytes(film.clone()),
        ))
        .expect("publish");
    let key = format!(
        "{}:{}",
        published.announce.blobs, published.announce.blob.block_offset
    );
    // The media check is the relay plugin's job (`media_check`); this test checks the wire.
    let first = runtime
        .block_on(node.first_block(
            &published.announce.blobs,
            published.announce.blob.block_offset,
        ))
        .expect("first block on disk");
    assert_eq!(peartube_native::protocol::media_format(&first), Some("mkv"));
    // Pairing and the topic join spawn on the node's runtime.
    let _enter = runtime.enter();
    node.serve_search(Some(Arc::new(move |held: &str| held == key)));

    let mut searcher = spawn_js("search", &[bootstrap.to_string(), "stalker 1979".into()]);
    let result = searcher.result();
    let rows = result["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1, "one row: {rows:?}");
    assert_eq!(rows[0]["id"], "imdb:tt0079944");
    assert_eq!(
        rows[0]["sha256"].as_str().unwrap(),
        published.announce.sha256
    );
    assert_eq!(
        result["sha256"].as_str().unwrap(),
        sha256_hex(&film),
        "the JS searcher played exact bytes"
    );
    runtime.block_on(node.close()).expect("close");
    let _ = std::fs::remove_dir_all(&storage);
    let _ = &mut testnet;
}

/// A cast of a global-search hit (app #899): the sender names the JS relay that answered its
/// search, and a second Rust node that searched nothing (the TV) reads the exact film from that
/// relay through `joinHolder`, which asks the relay for the file before it offers the core.
#[test]
#[ignore = "needs node and the PearTube app checkout"]
fn rust_tv_reads_a_search_hit_from_the_js_relay_that_answered() {
    use peartube_native::cast::adapters::NodePeer;
    use peartube_native::cast::traits::CastPeer;
    use peartube_native::protocol::{ParsedUri, parse_uri};

    if !has_app() {
        eprintln!("skipped: set PEARTUBE_APP to an app checkout with src/search.js");
        return;
    }
    let runtime = runtime();
    let mut testnet = spawn_js("testnet", &[]);
    let bootstrap = testnet.result()["bootstrap"].clone();
    let mut relay = spawn_js("relay", &[bootstrap.to_string()]);
    let film = relay.result();

    let sender_storage = tempdir();
    let sender = runtime.block_on(rust_node(&sender_storage, &bootstrap));
    let end = Instant::now() + Duration::from_secs(120);
    let rows = loop {
        let rows = runtime
            .block_on(sender.search_global("1979 stalker", None, 20))
            .expect("search");
        if !rows.is_empty() || Instant::now() > end {
            break rows;
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    let magnet = rows
        .first()
        .and_then(|row| row["magnetUrl"].as_str())
        .unwrap_or_else(|| panic!("the relay answers the search: {rows:?}"))
        .to_owned();
    let Ok(ParsedUri::Watch { entry, .. }) = parse_uri(&magnet) else {
        panic!("a watch link: {magnet}");
    };
    let file = format!("{}:{}", entry.blobs, entry.blob.block_offset);
    let holders = NodePeer::new(Arc::clone(&sender)).search_holders(&file);
    assert_eq!(holders.len(), 1, "the one relay that answered: {holders:?}");

    let tv_storage = tempdir();
    let tv = runtime.block_on(rust_node(&tv_storage, &bootstrap));
    let tv_peer = NodePeer::new(Arc::clone(&tv));
    let stop = {
        let _enter = runtime.enter();
        tv_peer.join_holder(&holders[0], &entry)
    };
    let OpenUri::Watch { entry: opened } =
        runtime.block_on(tv.open_uri(&magnet, false)).expect("open")
    else {
        panic!("a watch link");
    };
    let mut fetch = spawn_js("fetch", std::slice::from_ref(&opened.stream_url));
    assert_eq!(
        fetch.result()["sha256"],
        film["sha256"],
        "the TV plays the exact film from the relay"
    );
    stop();
    runtime.block_on(tv.close()).expect("close");
    runtime.block_on(sender.close()).expect("close");
    let _ = std::fs::remove_dir_all(&tv_storage);
    let _ = std::fs::remove_dir_all(&sender_storage);
    let _ = &mut testnet;
}

#[test]
#[ignore = "needs node and the PearTube app checkout"]
fn global_search_request_limits_match_js() {
    let dir = tempfile::tempdir().unwrap();
    let mut testnet = spawn_js("testnet", &[]);
    let bootstrap = testnet.result()["bootstrap"].clone();
    let mut catalog = spawn_js(
        "limit-catalog",
        &[bootstrap.to_string(), dir.path().display().to_string()],
    );
    let reference = catalog.result();
    let expected = json!([20, 20, 20, 4, 1, 4, 2, 28]);
    assert_eq!(reference["node"], expected);
    assert_eq!(reference["http"], expected);

    let (send, replies) = std::sync::mpsc::channel();
    let backend = peartube_native::backend::Backend::spawn(json!({ "apiPort": 0 }), move |line| {
        let _ = send.send(line);
    })
    .unwrap();
    let call = |method: &str, params: &Value| {
        backend
            .send(&json!({ "id": 1, "method": method, "params": params }).to_string())
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let line = replies
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("worker reply");
            let reply: Value = serde_json::from_str(&line).unwrap();
            if reply["id"] == 1 {
                break reply;
            }
        }
    };
    let init = call("init", &json!({ "castStorage": dir.path().join("cast") }));
    assert_eq!(init["result"]["ok"], true, "{init}");
    let start = call(
        "start",
        &json!({
            "trackersDir": dir.path().join("trackers"), "defaultFolder": "default",
            "settings": { "bootstrap": bootstrap, "lanDiscovery": false, "privateRouting": false }
        }),
    );
    let url = start["result"]["apiUrl"].as_str().expect("worker API URL");
    // Prove that both relays answered before a small count can pass as a search limit.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let reply = call(
            "searchGlobal",
            &json!({ "query": "catalogue", "limit": 80 }),
        );
        if reply["result"].as_array().expect("search results").len() == 28 {
            break;
        }
        assert!(Instant::now() < deadline, "worker did not find both relays");
        std::thread::sleep(Duration::from_millis(100));
    }
    let worker: Vec<Value> = reference["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|params| {
            let reply = call("searchGlobal", params);
            match reply["result"].as_array() {
                Some(rows) => json!(rows.len()),
                None => reply["error"].clone(),
            }
        })
        .collect();
    catalog.send(url);
    let http = catalog.result();
    backend.shutdown();
    eprintln!(
        "JS: {expected}; Rust worker: {}; Rust HTTP: {http}",
        json!(worker)
    );
    assert_eq!(
        (json!(worker), http),
        (reference["node"].clone(), reference["http"].clone())
    );
}

struct SearchLocalTestnet {
    _udx: libudx::UdxRuntime,
    tasks: Vec<tokio::task::JoinHandle<Result<(), peeroxide_dht::hyperdht::HyperDhtError>>>,
    bootstrap: Value,
}

impl SearchLocalTestnet {
    async fn start() -> Self {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let mut tasks = Vec::new();
        let mut config0 = peeroxide_dht::hyperdht::HyperDhtConfig::default();
        config0.dht.bootstrap = Vec::new();
        config0.dht.host = "127.0.0.1".to_owned();
        config0.dht.port = 0;
        config0.dht.firewalled = false;
        let (task0, handle0, _) = peeroxide_dht::hyperdht::spawn(&udx, config0)
            .await
            .expect("testnet root");
        let port0 = tokio::time::timeout(Duration::from_secs(5), handle0.local_port())
            .await
            .expect("port timeout")
            .expect("port");
        tasks.push(task0);
        let root_addr = format!("127.0.0.1:{port0}");
        let mut addrs = vec![root_addr.clone()];
        for _ in 0..2 {
            let mut cfg = peeroxide_dht::hyperdht::HyperDhtConfig::default();
            cfg.dht.bootstrap = vec![root_addr.clone()];
            cfg.dht.host = "127.0.0.1".to_owned();
            cfg.dht.port = 0;
            cfg.dht.firewalled = false;
            let (task, handle, _) = peeroxide_dht::hyperdht::spawn(&udx, cfg)
                .await
                .expect("testnet node");
            let port = tokio::time::timeout(Duration::from_secs(5), handle.local_port())
                .await
                .expect("port timeout")
                .expect("port");
            tasks.push(task);
            addrs.push(format!("127.0.0.1:{port}"));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        Self {
            _udx: udx,
            tasks,
            bootstrap: json!(addrs),
        }
    }
}

impl Drop for SearchLocalTestnet {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[tokio::test]
async fn stale_session_discovers_late_search_relay_after_refresh_cooldown() {
    let testnet = SearchLocalTestnet::start().await;
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");

    let node_b = peartube_native::node::core::create_node(json!({
        "storage": dir_b.path(),
        "bootstrap": testnet.bootstrap,
        "lanDiscovery": false,
    }))
    .await
    .expect("node_b");

    // Cold search before any relay joins opens SEARCH_TOPIC session and returns empty.
    let cold = tokio::time::timeout(
        Duration::from_secs(10),
        node_b.search_global("stalker 1979", None, 20),
    )
    .await
    .expect("cold search timeout")
    .expect("cold search");
    assert!(cold.is_empty());

    // Late relay starts, publishes film, and enables serve_search.
    let node_a = peartube_native::node::core::create_node(json!({
        "storage": dir_a.path(),
        "bootstrap": testnet.bootstrap,
        "lanDiscovery": false,
    }))
    .await
    .expect("node_a");
    let mut film = vec![0u8; 512 * 1024 + 13];
    film[..4].copy_from_slice(&[0x1a, 0x45, 0xdf, 0xa3]);
    let published = node_a
        .publish(
            peartube_native::node::api::PutMeta {
                id: "imdb:tt0079944".into(),
                title: "Stalker (1979)".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: Some(Some(film.len() as u64)),
                extra: serde_json::Map::new(),
            },
            peartube_native::node::core::NodeSource::bytes(film),
        )
        .await
        .expect("publish");
    let key = format!(
        "{}:{}",
        published.announce.blobs, published.announce.blob.block_offset
    );
    node_a.serve_search(Some(Arc::new(move |held: &str| held == key)));

    tokio::time::sleep(Duration::from_millis(2600)).await;
    let hits = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = node_b
                .search_global("stalker 1979", None, 20)
                .await
                .expect("repeat search");
            if !rows.is_empty() {
                break rows;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("stale session failed to discover late search relay");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["id"], "imdb:tt0079944");

    let _ = node_b.close().await;
    let _ = node_a.close().await;
}
