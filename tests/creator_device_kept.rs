//! The device that made the channel cannot be removed: the node and the HTTP route refuse it before
//! anything is written, as the app's `test/creator-device-kept.test.js`. The creator, a device linked
//! with the words and a device linked with a code are real nodes on a private test network.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use peartube_native::http::{Api, Options};
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use peartube_native::node::pairing::{PairJoinOptions, PairStartOptions};
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const REFUSED: &str = "This device made the channel and cannot be removed yet.";
const TOKEN: &str = "creator-tok";
const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);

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

async fn open(dir: &Path, bootstrap: &Value, account: Value) -> Arc<CoreNode> {
    let mut options = json!({ "storage": dir.display().to_string(), "bootstrap": bootstrap });
    let fields = account.as_object().expect("account options").clone();
    options.as_object_mut().expect("options").extend(fields);
    tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens")
}

/// The keys of the devices that `node` lists, sorted.
async fn devices(node: &CoreNode) -> Vec<String> {
    let identity = node.identity(false).await.expect("identity");
    let mut keys: Vec<String> = identity.writers.into_iter().map(|w| w.key).collect();
    keys.sort();
    keys
}

/// The account item `key` as `node` reads it.
async fn item(node: &CoreNode, key: &str) -> Option<Value> {
    node.account_state().await.ok()?.raw.get(key).cloned()
}

fn watch(id: &str) -> Value {
    json!({ "id": id, "positionMs": 1_000, "durationMs": 90_000, "updatedAt": 9_000 })
}

/// `DELETE /v1/identity/writers/<key>`, as the web page removes a device.
async fn remove_over_http(node: &Arc<CoreNode>, writer: &str) -> (u16, Value) {
    let options = Options {
        api_token: Some(TOKEN.to_owned()),
        ..Options::default()
    };
    let api = Api::with_node(options, Arc::clone(node))
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("API");
    let request = Request::builder()
        .method(Method::DELETE)
        .uri(format!(
            "http://{}/v1/identity/writers/{writer}",
            api.addr()
        ))
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Full::new(Bytes::new()))
        .expect("request");
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let response = tokio::time::timeout(WAIT, client.request(request))
        .await
        .expect("an answer in time")
        .expect("response");
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.expect("body");
    let body = serde_json::from_slice(&body.to_bytes()).expect("JSON body");
    api.close().await;
    (status, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_linked_device_can_remove_the_creator_and_every_other_one_can_be_removed() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let dirs = [(); 3].map(|()| tempfile::tempdir().expect("tempdir"));

    let creator = open(dirs[0].path(), &bootstrap, json!({ "mnemonic": PHRASE })).await;
    let status = creator.status().await;
    let creator_key = status.writer;
    assert_eq!(creator_key, status.channel, "this device made the channel");

    let account = json!({ "mnemonic": PHRASE, "join": true });
    let by_words = open(dirs[1].path(), &bootstrap, account).await;
    by_words.join_peer(&creator.peer_key(), false).await;
    by_words
        .claim_with_mnemonic(PHRASE, "Phone")
        .await
        .expect("claim with the words");

    // The app joins with the code as a fresh node, then reopens its storage on the account it received.
    let fresh = open(dirs[2].path(), &bootstrap, json!({})).await;
    let started = creator
        .pair_start(PairStartOptions {
            device_name: Some("Creator".to_owned()),
            ..PairStartOptions::default()
        })
        .await
        .expect("pair start");
    let joining = tokio::spawn({
        let fresh = Arc::clone(&fresh);
        async move {
            fresh
                .pair_join(PairJoinOptions {
                    code: started.code,
                    device_name: Some("TV".to_owned()),
                    timeout_ms: Some(60_000),
                    apply_now: Some(false),
                    ..PairJoinOptions::default()
                })
                .await
        }
    });
    wait_until!(
        "the pair request",
        creator.pair_status().await.pending_request.is_some()
    );
    let request = creator.pair_status().await.pending_request;
    creator
        .pair_approve(&request.expect("request").request_id)
        .await
        .expect("approve");
    let seed = joining.await.expect("join task").expect("join").master_seed;
    fresh.close().await.expect("close the fresh node");
    drop(fresh);
    let account = json!({ "masterSeed": seed, "join": true });
    let by_code = open(dirs[2].path(), &bootstrap, account).await;
    by_code.join_peer(&creator.peer_key(), false).await;
    by_code.join_peer(&by_words.peer_key(), false).await;
    by_code
        .claim_with_seed(&seed, "TV")
        .await
        .expect("claim with the seed");

    let words_key = by_words.status().await.writer;
    let code_key = by_code.status().await.writer;
    let mut all = vec![creator_key.clone(), words_key.clone(), code_key.clone()];
    all.sort();
    for node in [&creator, &by_words, &by_code] {
        wait_until!(
            "every device to list all three",
            node.status().await.writable && devices(node).await == all
        );
    }

    // A name gives the creator a `device:` record, which a removal deletes.
    by_words
        .rename_writer(&creator_key, "Old Laptop")
        .await
        .expect("rename");
    let record_key = format!("device:{creator_key}");
    let record = item(&by_words, &record_key).await.expect("the record");
    wait_until!(
        "the record on the code device",
        item(&by_code, &record_key).await.as_ref() == Some(&record)
    );

    for (name, node) in [("words", &by_words), ("code", &by_code)] {
        let refused = node.revoke_writer(&creator_key, false).await.unwrap_err();
        assert_eq!(refused.to_string(), REFUSED, "{name}");
        let (status, body) = remove_over_http(node, &creator_key).await;
        assert_eq!((status, body["error"].as_str()), (400, Some(REFUSED)));
        assert_eq!(devices(node).await, all, "the creator is still listed");
        assert_eq!(item(node, &record_key).await.as_ref(), Some(&record));
        // The creator reads this write, so it has applied what came before it in this log too.
        let after = format!("watch:imdb:after-{name}");
        node.account_put(&after, watch(&format!("imdb:after-{name}")))
            .await
            .expect("account write");
        wait_until!(
            "the write after the refusal",
            item(&creator, &after).await.is_some()
        );
    }

    // The creator is still a writer of the account, and it still publishes.
    creator
        .account_put("watch:imdb:creator", watch("imdb:creator"))
        .await
        .expect("the creator writes to the account");
    for node in [&by_words, &by_code] {
        wait_until!(
            "the account write of the creator",
            item(node, "watch:imdb:creator").await.is_some()
        );
    }
    creator
        .grant_writer(&"12".repeat(32), "writer", "Spare")
        .await
        .expect("the creator writes to the channel");
    wait_until!(
        "the channel write of the creator",
        devices(&by_words).await.len() == 4
    );

    // Controls: a linked owner and the creator can each remove a linked device, and none removes itself.
    for (node, key) in [
        (&creator, &creator_key),
        (&by_words, &words_key),
        (&by_code, &code_key),
    ] {
        let own = node.revoke_writer(key, false).await.unwrap_err();
        assert_eq!(own.to_string(), "Cannot remove this device from itself");
    }
    assert!(
        by_words
            .revoke_writer(&code_key, false)
            .await
            .expect("remove")
            .revoked
    );
    wait_until!(
        "the code device to leave",
        !devices(&creator).await.contains(&code_key)
    );
    let (status, body) = remove_over_http(&creator, &words_key).await;
    assert_eq!((status, &body["revoked"]), (200, &json!(true)), "{body}");
    assert!(!devices(&creator).await.contains(&words_key));

    for node in [by_code, by_words, creator] {
        node.close().await.expect("close");
    }
}
