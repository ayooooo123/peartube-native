//! The app's test "a device claim goes on when its only connection drops after the append"
//! (`test/account-sync.test.js`). Hyperswarm closes one of two connections that two peers dial to
//! each other at the same time, so a device can have no peer for a moment while its claim waits.
//! That must not fail the claim.
#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use peartube_native::node::network::ConnectionHandle;
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(5);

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

async fn open(dir: &Path, bootstrap: &Value, join: bool) -> Arc<CoreNode> {
    let options = json!({
        "storage": dir.display().to_string(),
        "mnemonic": PHRASE,
        "join": join,
        "bootstrap": bootstrap,
    });
    tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens")
}

fn open_connections(node: &CoreNode) -> Vec<ConnectionHandle> {
    let mut conns = node.net().connections();
    conns.retain(|conn| !conn.destroyed());
    conns
}

async fn connected(node: &CoreNode, peer: &str) {
    node.join_peer(peer, false).await;
    tokio::time::timeout(WAIT, async {
        while open_connections(node).is_empty() {
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the nodes connect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_claim_goes_on_when_its_only_connection_drops() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let owner_dir = tempfile::tempdir().expect("tempdir");
    let device_dir = tempfile::tempdir().expect("tempdir");
    let owner = open(owner_dir.path(), &bootstrap, false).await;
    let device = open(device_dir.path(), &bootstrap, true).await;
    connected(&device, &owner.peer_key()).await;

    // Every connection of the device closes while the claim runs, so the claim waits with no peer.
    let mut dropped = 0;
    let claim = device.account_claim_device("Linked Phone");
    tokio::pin!(claim);
    let claimed = tokio::time::timeout(WAIT, async {
        loop {
            for conn in open_connections(&device) {
                conn.close();
                dropped += 1;
            }
            if let Ok(done) = tokio::time::timeout(POLL, claim.as_mut()).await {
                break done;
            }
        }
    })
    .await
    .expect("the claim ends in time");
    assert!(dropped > 0, "the connection dropped during the claim");
    assert_eq!(
        claimed.as_ref().map(|claim| claim.claimed),
        Ok(true),
        "the claim goes on after the drop"
    );

    owner.close().await.expect("close owner");
    device.close().await.expect("close device");
}
