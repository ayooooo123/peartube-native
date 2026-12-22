//! Who can read a private title's bytes through `/v1/blob`, and until when: a real node on this
//! machine, a relay API with an access token, and a second client that does not have the token. The
//! same steps as the app's `test/private-blob-access.test.js`. These tests record how the engine
//! behaves: where a step shows an open door, its message starts with "today:". The vault lock case
//! states the app's behavior, which the engine now matches.

use std::net::{SocketAddr, UdpSocket};
use std::path::Path;
use std::sync::Arc;

use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper::body::Bytes;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use peartube_native::cast::chromecast::ChromecastManager;
use peartube_native::http::{Api, ApiServer, BlobAddr, Options};
use peartube_native::node::Node;
use peartube_native::node::api::PutMeta;
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use serde_json::{Map, Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const TOKEN: &str = "owner-token";
const PASSPHRASE: &str = "private-blob-passphrase";
const TITLE: &str = "Private Home Film";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const OPEN: (u16, bool) = (206, true);
const CLOSED: (u16, bool) = (404, false);

fn bytes() -> Vec<u8> {
    b"private-title-bytes."
        .iter()
        .copied()
        .cycle()
        .take(300_000)
        .collect()
}

async fn open(dir: &Path, more: Value) -> Arc<CoreNode> {
    let mut options = json!({
        "storage": dir.display().to_string(),
        "join": false,
        "bootstrap": [OFFLINE],
    });
    let all = options.as_object_mut().expect("options");
    all.extend(more.as_object().expect("options").clone());
    create_node(options).await.expect("node opens")
}

async fn publish_private(node: &CoreNode) {
    let meta = PutMeta {
        id: "imdb:tt0900001".to_owned(),
        title: TITLE.to_owned(),
        private_entry: Some(true),
        epoch: None,
        store: None,
        expected_size: None,
        extra: Map::new(),
    };
    node.publish(meta, NodeSource::bytes(bytes()))
        .await
        .expect("publish");
}

async fn serve(node: &Arc<CoreNode>, token: Option<&str>, host: [u8; 4]) -> (ApiServer, String) {
    let blob = node.ensure_blob_server().await.expect("blob server");
    let options = Options {
        api_token: token.map(str::to_owned),
        blob: Some(BlobAddr::new(blob.ip().to_string(), blob.port())),
        chromecast: Some(Arc::new(ChromecastManager::new())),
        ..Options::default()
    };
    let server = Api::with_node(options, Arc::clone(node))
        .bind(SocketAddr::from((host, 0)))
        .await
        .expect("API listens");
    let port = url::Url::parse(&server.url())
        .expect("API URL")
        .port()
        .expect("API port");
    (server, format!("http://127.0.0.1:{port}"))
}

async fn send(method: &str, url: &str, headers: &[(&str, &str)]) -> (u16, hyper::HeaderMap, Bytes) {
    let mut request = Request::builder().method(method).uri(url);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = Client::builder(TokioExecutor::new())
        .build_http::<Empty<Bytes>>()
        .request(request.body(Empty::new()).expect("request"))
        .await
        .expect("response");
    let (parts, body) = response.into_parts();
    let body = body.collect().await.expect("body").to_bytes();
    (parts.status.as_u16(), parts.headers, body)
}

/// The answer to one range read: its status, and whether it is the title's plain bytes.
async fn read(url: &str) -> (u16, bool) {
    let (status, _, body) = send("GET", url, &[("range", "bytes=1000-1999")]).await;
    (status, body[..] == bytes()[1000..2000])
}

async fn json_of(url: &str) -> Value {
    let (_, _, body) = send("GET", url, &[]).await;
    serde_json::from_slice(&body).expect("JSON")
}

/// The private title as a client without the token sees it in the open list.
async fn listed(base: &str) -> Value {
    let all = json_of(&format!("{base}/v1/entries")).await;
    all["results"]
        .as_array()
        .expect("results")
        .iter()
        .find(|entry| entry["title"] == TITLE)
        .expect("today: the open list names the private title")
        .clone()
}

fn stream_url(entry: &Value) -> String {
    entry["streamUrl"].as_str().expect("streamUrl").to_owned()
}

/// This machine's address on its network, or `None`. A connected UDP socket sends nothing.
fn lan_host() -> Option<String> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("192.0.2.1:9").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_loopback() && !ip.is_unspecified()).then(|| ip.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_without_the_token_reads_a_private_title_before_the_owner_opened_it() {
    let dir = tempfile::tempdir().expect("folder");
    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    publish_private(&node).await;
    // A new process: nothing that the owner did in the last one is in memory.
    node.close().await.expect("close");
    drop(node);
    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    let (server, base) = serve(&node, Some(TOKEN), [127, 0, 0, 1]).await;

    let (status, _, _) = send("GET", &format!("{base}/v1/settings"), &[]).await;
    assert_eq!(status, 401, "this client is not the owner");

    let entry = listed(&base).await;
    assert_eq!(entry["private"], true);
    assert_eq!(entry["locked"], false);
    let url = stream_url(&entry);
    assert_eq!(read(&url).await, OPEN, "today: a read needs no owner");
    assert_eq!(send("HEAD", &url, &[]).await.0, 200);

    // The URL has the title's public coordinates and no secret.
    let parsed = url::Url::parse(&url).expect("URL");
    let mut names: Vec<String> = parsed.query_pairs().map(|(k, _)| k.into_owned()).collect();
    names.sort();
    assert_eq!(names, ["blob", "key", "type"]);

    let by_id = json_of(&format!("{base}/v1/search?id=imdb:tt0900001")).await;
    assert_eq!(stream_url(&by_id["results"][0]), url, "today: open search");
    let (_, _, m3u) = send("GET", &format!("{base}/v1/playlist.m3u"), &[]).await;
    let m3u = String::from_utf8(m3u.to_vec()).expect("playlist");
    assert!(m3u.contains(&url), "today: open playlist");
    let addon = json_of(&format!("{base}/stream/movie/tt0900001.json")).await;
    assert_eq!(addon["streams"][0]["url"], url, "today: open add-on");
    let (status, _, _) = send("GET", &format!("{base}/v1/chromecast/status"), &[]).await;
    assert_eq!(status, 200, "today: the cast status, with its URL, is open");

    let other = [("origin", "https://other.example"), ("range", "bytes=0-9")];
    let (status, headers, _) = send("GET", &url, &other).await;
    assert_eq!(status, 206, "today: a page of another site can read it");
    assert_eq!(headers["access-control-allow-origin"], "*");

    server.close().await;
    node.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vault_lock_forgets_the_video_keys_and_an_unlock_brings_them_back() {
    let dir = tempfile::tempdir().expect("folder");
    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    publish_private(&node).await;
    let setup = node
        .setup_vault(json!({ "passphrase": PASSPHRASE, "iterations": 10_000 }))
        .await
        .expect("vault");
    let setup = serde_json::to_value(setup).expect("setup");
    let vmk = setup["vmkHex"].as_str().expect("vault key").to_owned();
    let (server, base) = serve(&node, Some(TOKEN), [127, 0, 0, 1]).await;
    let url = stream_url(&listed(&base).await);
    let query = url::Url::parse(&url)
        .expect("URL")
        .query()
        .expect("query")
        .to_owned();
    assert_eq!(read(&url).await, OPEN);

    let auth = format!("Bearer {TOKEN}");
    let lock = format!("{base}/v1/vault/lock");
    let (status, _, _) = send("POST", &lock, &[("authorization", &auth)]).await;
    assert_eq!(status, 200);
    assert!(node.vault_status().await.locked);
    // As the app: the lock forgets the video keys, so the title is closed and listed as locked.
    assert_eq!(read(&url).await, CLOSED, "a lock closes the title");
    assert_eq!(listed(&base).await["locked"], true);
    assert_eq!(
        read(&url).await,
        CLOSED,
        "a list does not bring the key back"
    );

    node.unlock_vault(json!({ "passphrase": PASSPHRASE }))
        .await
        .expect("unlock");
    assert_eq!(read(&url).await, OPEN, "an unlock reads it again");

    server.close().await;
    node.close().await.expect("close");
    drop(node);
    let node = open(dir.path(), json!({})).await;
    assert!(node.vault_status().await.locked);
    let (server, base) = serve(&node, Some(TOKEN), [127, 0, 0, 1]).await;
    let old = format!("{base}/v1/blob?{query}");
    assert!(!read(&old).await.1, "a restart with a locked vault closes");
    assert_eq!(listed(&base).await["locked"], true);
    assert!(!read(&old).await.1, "a list does not bring the key back");
    node.unlock_vault(json!({ "passphrase": PASSPHRASE }))
        .await
        .expect("unlock");
    assert_eq!(
        read(&old).await,
        OPEN,
        "after a restart and an unlock, the URL from before works again"
    );

    server.close().await;
    node.close().await.expect("close");
    drop(node);
    let node = open(dir.path(), json!({ "vaultKey": vmk })).await;
    let (server, base) = serve(&node, Some(TOKEN), [127, 0, 0, 1]).await;
    assert_eq!(
        read(&format!("{base}/v1/blob?{query}")).await,
        OPEN,
        "today: after a restart that unlocks the vault, the URL from before works"
    );
    server.close().await;
    node.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_token_a_private_address_is_the_owner() {
    let Some(lan) = lan_host() else {
        eprintln!("skipped: this machine has no address outside loopback");
        return;
    };
    let dir = tempfile::tempdir().expect("folder");
    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    publish_private(&node).await;
    let (server, base) = serve(&node, None, [0, 0, 0, 0]).await;
    let on_lan = base.replace("127.0.0.1", &lan);

    let (status, _, _) = send("GET", &format!("{on_lan}/v1/vault/status"), &[]).await;
    assert_eq!(status, 200, "today: any private address is the owner");
    assert_eq!(read(&stream_url(&listed(&on_lan).await)).await, OPEN);

    server.close().await;
    node.close().await.expect("close");
}
