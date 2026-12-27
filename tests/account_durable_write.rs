//! An account write on a device that is not a writer yet answers success only once the write is in
//! this device's log on disk, as `appendOp` in the app's `src/node/account.js`. The port answered
//! success after a few seconds while the write was only in memory, and a stop then lost it.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use peartube_native::http::{Api, Options};
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const PHRASE_OTHER: &str = "zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo wrong";
const NO_PEER: &str = "Account sync requires a connected peer to index first write";
const NOT_DURABLE: &str = "Timed out waiting for account write to index";
const KEY: &str = "watch:imdb:tt0900001";
const TOKEN: &str = "durable-tok";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(50);

macro_rules! wait_until {
    ($label:expr, $cond:expr) => {
        tokio::time::timeout(WAIT, async {
            while !$cond {
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {}", $label))
    };
}

async fn testnet(udx: &libudx::UdxRuntime) -> Value {
    let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
    config.dht.bootstrap = Vec::new();
    config.dht.host = "127.0.0.1".to_owned();
    config.dht.port = 0;
    config.dht.firewalled = false;
    let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(udx, config)
        .await
        .expect("testnet node");
    let port = handle.local_port().await.expect("testnet port");
    // The handle and task live for the test.
    std::mem::forget((task, handle));
    json!([format!("127.0.0.1:{port}")])
}

async fn open(dir: &Path, phrase: &str, bootstrap: &Value, join: bool) -> Arc<CoreNode> {
    let options = json!({
        "storage": dir.display().to_string(),
        "mnemonic": phrase,
        "join": join,
        // Words alone never make a device the creator, and only a creator admits the others.
        "found": !join,
        "bootstrap": bootstrap,
    });
    tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens")
}

async fn connected(node: &CoreNode, peer: &str) {
    node.join_peer(peer, false).await;
    wait_until!(
        "a connection",
        node.net()
            .connections()
            .iter()
            .any(|conn| conn.remote_public_key() == peer && !conn.destroyed())
    );
}

/// The position of `KEY` in the account as `node` reads it.
async fn position(node: &CoreNode, key: &str) -> Option<u64> {
    let state = node.account_state().await.ok()?;
    state
        .raw
        .get(key)?
        .get("value")?
        .get("positionMs")?
        .as_u64()
}

/// `PUT /v1/account/item`, as the UI saves an account item.
async fn put_item(addr: SocketAddr, position_ms: u64) -> (u16, Value) {
    let body = json!({ "key": KEY, "value": watch(position_ms) });
    let request = Request::builder()
        .method(Method::PUT)
        .uri(format!("http://{addr}/v1/account/item"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("request");
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let response = tokio::time::timeout(WAIT, client.request(request))
        .await
        .expect("an answer in time")
        .expect("response");
    let status = response.status().as_u16();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, serde_json::from_slice(&bytes).expect("JSON body"))
}

fn watch(position_ms: u64) -> Value {
    json!({ "id": "imdb:tt0900001", "positionMs": position_ms, "durationMs": 90_000, "updatedAt": 9_000 })
}

/// With no peer at all the write and the claim are refused before anything is queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_with_no_peer_refuses_its_first_write_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    let started = Instant::now();
    let put = device.account_put(KEY, watch(1_000)).await.map(|_| ());
    assert_eq!(put, Err(NO_PEER.to_owned()));
    let claim = device.account_claim_device("TV").await.map(|_| ());
    assert_eq!(claim, Err(NO_PEER.to_owned()));
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "the refusals took {:?}",
        started.elapsed()
    );
    device.close().await.expect("close");
}

/// The device has a peer, but none that serves the account, so its write cannot reach the log.
/// What `/v1/account/item` answers must hold after the process stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_answered_as_saved_is_there_after_a_restart() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let other_dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    let other = open(other_dir.path(), PHRASE_OTHER, &bootstrap, false).await;
    connected(&device, &other.peer_key()).await;
    let options = Options {
        api_token: Some(TOKEN.to_owned()),
        ..Options::default()
    };
    let api = Api::with_node(options, Arc::clone(&device))
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("API");

    let started = Instant::now();
    let (status, body) = put_item(api.addr(), 11_000).await;
    let waited = started.elapsed();
    api.close().await;
    device.close().await.expect("close");
    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    let saved = position(&device, KEY).await;
    device.close().await.expect("close");
    other.close().await.expect("close");

    assert_eq!(saved, None, "no peer could index the write");
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some(NOT_DURABLE)),
        "answered {body} after {waited:?}, and the item is gone after a restart"
    );
    assert!(
        (Duration::from_secs(15)..Duration::from_secs(25)).contains(&waited),
        "the app's limit is 15 s, waited {waited:?}"
    );
}

/// The user saves again after the error. The first write is still queued in memory, as in the
/// app; the item ends with the second value, once, on both devices.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_after_the_error_leaves_one_item_with_the_new_value() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let other_dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    let other = open(other_dir.path(), PHRASE_OTHER, &bootstrap, false).await;
    connected(&device, &other.peer_key()).await;
    let first = device.account_put(KEY, watch(11_000)).await.map(|_| ());
    assert_eq!(first, Err(NOT_DURABLE.to_owned()));

    let retry = tokio::spawn({
        let device = Arc::clone(&device);
        async move { device.account_put(KEY, watch(22_000)).await }
    });
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    connected(&device, &owner.peer_key()).await;
    let retried = tokio::time::timeout(WAIT, retry)
        .await
        .expect("the retry ends in time")
        .expect("the retry task");
    assert!(retried.is_ok(), "{retried:?}");
    wait_until!(
        "the retried item on the owner",
        position(&owner, KEY).await == Some(22_000)
    );
    let state = owner.account_state().await.expect("owner state");
    assert_eq!(state.watch_history.len(), 1, "{:?}", state.watch_history);
    assert_eq!(
        state.raw[KEY]["rev"], 1,
        "both writes are the first version"
    );

    device.close().await.expect("close");
    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    assert_eq!(
        position(&device, KEY).await,
        Some(22_000),
        "a write answered as saved is there after a restart"
    );
    device.close().await.expect("close");
    owner.close().await.expect("close");
    other.close().await.expect("close");
}

/// A record sealed while the vault was locked stays in the queue on disk until its write is
/// durable, as `src/node/account-flush.js`. The port removed it at the unlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_record_stays_queued_until_its_write_is_durable() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    let passphrase = json!({ "passphrase": "vault-pass", "iterations": 10_000 });
    device.setup_vault(passphrase.clone()).await.expect("vault");
    device.lock_vault().await;
    let sealed = device
        .seal_pending(json!({ "type": "put", "key": KEY, "value": watch(33_000) }))
        .await
        .expect("seal");
    assert_eq!(sealed.pending_count, 1);
    device.unlock_vault(passphrase).await.expect("unlock");
    assert_eq!(
        device.vault_status().await.pending_count,
        1,
        "no peer indexed the write, so its record must stay on disk"
    );

    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "the sealed record on the owner",
        position(&owner, KEY).await == Some(33_000)
    );
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
    );
    device.close().await.expect("close");
    owner.close().await.expect("close");
}

/// A flush whose write fails keeps the record. The only peer serves the account but is not a writer
/// either, so the flush starts and its write waits until the node closes. The record is still queued
/// after the restart, and reaches the account once when the owner is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_record_whose_flush_fails_stays_queued_and_arrives_once() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let joiner_dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    let passphrase = json!({ "passphrase": "vault-pass", "iterations": 10_000 });
    device.setup_vault(passphrase.clone()).await.expect("vault");
    device.lock_vault().await;
    device
        .seal_pending(json!({ "type": "put", "key": KEY, "value": watch(44_000) }))
        .await
        .expect("seal");
    device
        .unlock_vault(passphrase.clone())
        .await
        .expect("unlock");

    let joiner = open(joiner_dir.path(), PHRASE, &bootstrap, true).await;
    connected(&device, &joiner.peer_key()).await;
    wait_until!(
        "the account peer that starts the flush",
        device.account_sync_status().await.authenticated_peers > 0
    );
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(1) {
        assert_eq!(
            device.vault_status().await.pending_count,
            1,
            "the write still waits, so its record must stay on disk"
        );
        tokio::time::sleep(POLL).await;
    }
    device.close().await.expect("close");
    joiner.close().await.expect("close");

    // The vault holds the identity now, so the restart passes no phrase and starts locked.
    let options = json!({
        "storage": dir.path().display().to_string(),
        "join": true,
        "bootstrap": bootstrap,
    });
    let device = tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens");
    assert_eq!(
        device.vault_status().await.pending_count,
        1,
        "the write failed, so its record is still queued after a restart"
    );
    device.unlock_vault(passphrase).await.expect("unlock");
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "the sealed record on the owner",
        position(&owner, KEY).await == Some(44_000)
    );
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
    );
    let state = owner.account_state().await.expect("owner state");
    assert_eq!(state.watch_history.len(), 1, "{:?}", state.watch_history);
    assert_eq!(state.raw[KEY]["rev"], 1, "the record was written once");
    device.close().await.expect("close");
    owner.close().await.expect("close");
}
