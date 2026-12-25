//! An account write that the account cannot take yet waits in the sealed queue on disk, as in the
//! app's `src/node/account-write.js`, and the newest entry wins when it is sent. An answer never
//! says more than what is on disk.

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

fn now_ms() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    u64::try_from(now.expect("clock").as_millis()).expect("time")
}

/// The answer of a write as the app reads it, or the error text.
async fn put(node: &CoreNode, key: &str, value: Value) -> Value {
    match node.account_put(key, value).await {
        Ok(result) => serde_json::to_value(result).expect("JSON"),
        Err(err) => json!(err),
    }
}

async fn film(node: &CoreNode, id: &str, position_ms: u64, updated_at: u64) -> Value {
    let value = json!({ "id": id, "positionMs": position_ms, "durationMs": 90_000, "updatedAt": updated_at });
    put(node, &format!("watch:{id}"), value).await
}

async fn state(node: &CoreNode) -> Value {
    let state = node.account_state().await.expect("state");
    serde_json::to_value(state).expect("JSON")
}

async fn titles(node: &CoreNode) -> Vec<String> {
    let state = node.account_state().await.expect("state");
    let mut ids: Vec<String> = state.watch_history.keys().cloned().collect();
    ids.sort();
    ids
}

/// With no peer at all the write waits on disk, and the claim is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_with_no_peer_queues_its_first_write_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    let started = Instant::now();
    let answer = put(&device, KEY, watch(1_000)).await;
    assert_eq!(answer["queued"], true, "{answer}");
    assert_eq!(answer["pendingCount"], 1);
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
async fn a_write_answered_as_queued_reaches_the_account_after_a_restart() {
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

    let (status, body) = put_item(api.addr(), 11_000).await;
    api.close().await;
    device.close().await.expect("close");
    other.close().await.expect("close");
    assert_eq!((status, &body["queued"]), (200, &json!(true)), "{body}");

    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    assert_eq!(device.vault_status().await.pending_count, 1);
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "the queued item on the owner",
        position(&owner, KEY).await == Some(11_000)
    );
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
    );
    device.close().await.expect("close");
    owner.close().await.expect("close");
}

/// The user saves twice before the account can take a write: the item ends with the second value,
/// once, on both devices.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_write_leaves_one_item_with_the_new_value() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let other_dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    let other = open(other_dir.path(), PHRASE_OTHER, &bootstrap, false).await;
    connected(&device, &other.peer_key()).await;
    for position_ms in [11_000, 22_000] {
        let answer = put(&device, KEY, watch(position_ms)).await;
        assert_eq!(answer["queued"], true, "{answer}");
        assert_eq!(answer["pendingCount"], 1);
    }
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "the retried item on the owner",
        position(&owner, KEY).await == Some(22_000)
    );
    let state = owner.account_state().await.expect("owner state");
    assert_eq!(state.watch_history.len(), 1, "{:?}", state.watch_history);
    assert_eq!(state.raw[KEY]["rev"], 1, "only the last value is written");
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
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

/// Writes made while the vault is locked wait too; a clear that waits keeps its time, removes what
/// was watched before it on every device, and leaves the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_clear_that_waits_keeps_what_was_watched_after_it() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let now = now_ms();
    let follow = "discover:youtube:UC832";
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    film(&owner, "other-old", 1_000, now - 60_000).await;
    put(
        &owner,
        follow,
        json!({ "source": "youtube", "id": "UC832" }),
    )
    .await;

    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    let passphrase = json!({ "passphrase": "vault-pass", "iterations": 10_000 });
    device.setup_vault(passphrase.clone()).await.expect("vault");
    device.lock_vault().await;
    let answer = film(&device, "old", 1_000, now - 50_000).await;
    assert_eq!(answer["queued"], true, "{answer}");
    device
        .unlock_vault(passphrase.clone())
        .await
        .expect("unlock");
    let at = now - 40_000;
    let key = format!("watch-cleared:{at}");
    let answer = put(&device, &key, json!({ "at": at })).await;
    assert_eq!(answer["pendingCount"], 1, "only the clear waits: {answer}");
    let late = film(&device, "late", 1_000, now - 45_000).await;
    assert_eq!(late["reason"], "cleared", "{late}");
    film(&device, "new", 1_000, now - 30_000).await;
    let again = put(&device, &key, json!({ "at": at })).await;
    assert_eq!(again["pendingCount"], 2, "the same clear adds no row");
    let waiting = state(&device).await;
    assert_eq!(waiting["watchClearedAt"], at);
    assert_eq!(waiting["watchClearWaiting"], true);
    device.close().await.expect("close");

    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    device.unlock_vault(passphrase).await.expect("unlock");
    connected(&device, &owner.peer_key()).await;
    for node in [&owner, &device] {
        wait_until!("the clear", titles(node).await == ["new"]);
    }
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
    );
    for node in [&owner, &device] {
        let state = state(node).await;
        assert_eq!(state["watchClearedAt"], at);
        assert_eq!(state["watchClearWaiting"], false);
        assert_eq!(state["discoverCreators"].as_array().map(Vec::len), Some(1));
        assert_eq!(state["tombstones"]["watch:other-old"]["ts"], now - 60_000);
    }
    device.close().await.expect("close");
    owner.close().await.expect("close");
}

/// Two connected devices that both write: an old local copy never replaces a newer entry, and an
/// edit is never lost (the app's `test/account-stale-write.test.js`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_local_copy_does_not_replace_a_newer_entry() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "the sign-in",
        device.account_sync_status().await.authenticated_peers > 0
    );
    let now = now_ms();
    let hour = 3_600_000;
    wait_until!("a writer", device.account_sync_status().await.writable);
    film(&device, "first", 1, now).await;
    macro_rules! both_hold {
        ($id:expr, $position:expr) => {
            for node in [&owner, &device] {
                wait_until!(
                    format!("{} at {}", $id, $position),
                    position(node, &format!("watch:{}", $id)).await == Some($position)
                );
            }
        };
    }
    both_hold!("first", 1);

    film(&owner, "film", 5_000, now - hour).await;
    both_hold!("film", 5_000);
    let old = film(&device, "film", 100, now - 2 * hour).await;
    assert_eq!(old["reason"], "newer", "{old}");
    assert_eq!(old["changed"], false);
    assert_eq!(position(&device, "watch:film").await, Some(5_000));

    // The other clock is an hour ahead: a write made now still counts.
    film(&owner, "ahead", 5_000, now + hour).await;
    both_hold!("ahead", 5_000);
    film(&device, "ahead", 7_000, now_ms()).await;
    both_hold!("ahead", 7_000);

    // An edit that keeps its time counts, each time.
    for position_ms in [1_000, 2_000, 3_000] {
        film(&device, "edited", position_ms, now - hour).await;
        both_hold!("edited", position_ms);
    }

    // Both devices send their old copies, in either order.
    film(&owner, "older-first", 100, now - 2 * hour).await;
    both_hold!("older-first", 100);
    film(&device, "older-first", 5_000, now - hour).await;
    both_hold!("older-first", 5_000);
    film(&device, "newer-first", 5_000, now - hour).await;
    both_hold!("newer-first", 5_000);
    film(&owner, "newer-first", 100, now - 2 * hour).await;
    both_hold!("newer-first", 5_000);

    device.close().await.expect("close");
    owner.close().await.expect("close");
}

/// The name that `node` reads for a followed creator or channel.
async fn name(node: &CoreNode, key: &str) -> Option<String> {
    let raw = state(node).await["raw"][key]["value"].take();
    let name = raw.get("name").or_else(|| raw.get("alias"))?;
    name.as_str().map(str::to_owned)
}

fn follow(key: &str, name: &str, at: u64) -> Value {
    let id = key.rsplit(':').next().expect("id");
    if key.starts_with("source:") {
        json!({ "key": id, "kind": "channel", "alias": name, "addedAt": at })
    } else {
        json!({ "source": "youtube", "id": id, "name": name, "addedAt": at })
    }
}

/// An app sends its copies before the account's records have arrived. A copy must not replace what
/// the account holds by then, unless it is newer. A channel copy has the date 1: it fills a gap.
/// An edit made now counts against an entry from a clock that is a day ahead.
async fn copies_before_the_records(writer: bool) {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let owner = open(owner_dir.path(), PHRASE, &bootstrap, false).await;
    if writer {
        let device = open(dir.path(), PHRASE, &bootstrap, true).await;
        connected(&device, &owner.peer_key()).await;
        film(&device, "first", 1, now_ms()).await;
        wait_until!("a writer", position(&owner, "watch:first").await == Some(1));
        device.close().await.expect("close");
    }
    let (now, hour) = (now_ms(), 3_600_000);
    let old = now - 10 * hour;
    let day = 24 * hour;
    let channel = |id: &str| format!("source:{}", id.repeat(32));
    let creator = |id: &str| format!("discover:youtube:{id}");
    // The key, what the account did (`None` is an unfollow), the time of the copy, the name at the
    // end.
    type Case = (
        String,
        Vec<Option<(&'static str, u64)>>,
        u64,
        Option<&'static str>,
    );
    let account = |at: u64| vec![Some(("Account", at))];
    let unfollowed = || vec![Some(("Copy", old)), None];
    let renamed = vec![Some(("Copy", old)), Some(("Account", old))];
    let cases: Vec<Case> = vec![
        (creator("UC1"), account(old + hour), old, Some("Account")),
        (creator("UC2"), unfollowed(), old, None),
        (creator("UC3"), account(old), old + hour, Some("Copy")),
        (creator("UC4"), vec![], old, Some("Copy")),
        (channel("a1"), account(old), 1, Some("Account")),
        (channel("a2"), renamed, 1, Some("Account")),
        (channel("a3"), unfollowed(), 1, None),
        (channel("a4"), vec![], 1, Some("Copy")),
    ];
    for (key, acts, _, _) in &cases {
        for act in acts {
            match act {
                Some((title, at)) => {
                    put(&owner, key, follow(key, title, *at)).await;
                }
                None => {
                    owner.account_delete(key).await.expect("unfollow");
                }
            }
        }
    }
    if !writer {
        // This device can write only after it has the entry, so its edit waits.
        let ahead = follow(&creator("UC5"), "Account", now + day);
        put(&owner, &creator("UC5"), ahead).await;
    }

    let device = open(dir.path(), PHRASE, &json!([OFFLINE]), true).await;
    for (key, _, at, _) in &cases {
        let answer = put(&device, key, follow(key, "Copy", *at)).await;
        assert_eq!(answer["queued"] == true, !writer, "{key}: {answer}");
    }
    if !writer {
        put(&device, &creator("UC5"), follow("UC5", "Edit", now_ms())).await;
    }
    device.close().await.expect("close");

    let device = open(dir.path(), PHRASE, &bootstrap, true).await;
    connected(&device, &owner.peer_key()).await;
    wait_until!(
        "an empty queue",
        device.vault_status().await.pending_count == 0
    );
    film(&owner, "last", 1, now).await;
    wait_until!(
        "the records",
        position(&device, "watch:last").await == Some(1)
    );
    for key in [creator("UC4"), channel("a4")] {
        wait_until!(
            "the copy",
            name(&owner, &key).await.as_deref() == Some("Copy")
        );
    }
    for (key, _, at, want) in &cases {
        for node in [&owner, &device] {
            assert_eq!(name(node, key).await.as_deref(), *want, "{key}");
        }
        if *at == 1 {
            let answer = put(&device, key, follow(key, "Copy", 1)).await;
            assert_eq!(answer["reason"], "newer", "{key}: {answer}");
            assert_eq!(name(&device, key).await.as_deref(), *want, "{key}");
        }
    }
    let filled = state(&owner).await["raw"][channel("a4")]["value"]["addedAt"].take();
    assert_eq!(filled, 1);
    if !writer {
        for node in [&owner, &device] {
            assert_eq!(name(node, &creator("UC5")).await.as_deref(), Some("Edit"));
        }
    }
    device.close().await.expect("close");
    owner.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_sends_copies_before_the_records_arrive() {
    copies_before_the_records(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_device_sends_copies_before_the_records_arrive() {
    copies_before_the_records(false).await;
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
