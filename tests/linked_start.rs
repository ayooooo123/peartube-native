//! A linked device whose sync was cut short holds a channel view that is longer than the blocks it
//! has. Opening the node reads that view before its network exists, so no read there may wait for a
//! peer.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use corestore::{Corestore, GetOptions};
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const WAIT: Duration = Duration::from_secs(60);
/// Autobee's own open may take 10 s and the view read 5 s when blocks are missing.
const START: Duration = Duration::from_secs(30);
const RECORDS: u64 = 600;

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

fn announce(i: u64) -> Value {
    json!({
        "type": "announce", "id": format!("imdb:tt{i:07}"),
        "title": format!("Fixture {i}"), "size": 524_288,
        "sha256": format!("{i:064x}"), "blobs": format!("{:064x}", i + 1000),
        "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 524_288 },
    })
}

async fn open(options: Value) -> Arc<CoreNode> {
    tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens")
}

async fn close(node: Arc<CoreNode>) {
    tokio::time::timeout(WAIT, node.close())
        .await
        .expect("closes in time")
        .expect("closes");
}

fn view_length(node: &CoreNode) -> u64 {
    node.channel().view().map_or(0, |view| view.length())
}

async fn rows(node: &CoreNode) -> u64 {
    let entries = tokio::time::timeout(WAIT, node.channel().view_entries())
        .await
        .expect("the view reads in time")
        .expect("the view reads");
    entries
        .iter()
        .filter(|(_, value)| {
            serde_json::from_slice::<Value>(value).is_ok_and(|op| op["type"] == "announce")
        })
        .count() as u64
}

/// The view's length, and how many of its blocks the closed store holds.
async fn held(dir: &Path, view: [u8; 32]) -> (u64, u64) {
    let store = Corestore::open(&dir.join("corestore")).expect("store");
    let session = store.get(GetOptions::key(view)).await.expect("view core");
    let length = session.core().length();
    let held = session.core().count_local(0, length);
    session.close();
    store.close().await;
    (length, held)
}

struct Rig {
    bootstrap: Value,
    channel: String,
    owner: Arc<CoreNode>,
    tv_dir: tempfile::TempDir,
    _owner_dir: tempfile::TempDir,
    _udx: libudx::UdxRuntime,
}

impl Rig {
    async fn new() -> Self {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let bootstrap = testnet(&udx).await;
        let owner_dir = tempfile::tempdir().expect("owner dir");
        let owner = open(json!({
            "storage": owner_dir.path(), "mnemonic": PHRASE, "found": true,
            "bootstrap": bootstrap,
        }))
        .await;
        for i in 0..RECORDS {
            owner.append(announce(i)).await.expect("announce");
        }
        Self {
            channel: owner.channel().primary_key(),
            bootstrap,
            owner,
            tv_dir: tempfile::tempdir().expect("tv dir"),
            _owner_dir: owner_dir,
            _udx: udx,
        }
    }

    /// A device that joined the channel and knows the length of the owner's view.
    async fn link(&self) -> Arc<CoreNode> {
        let tv = open(json!({
            "storage": self.tv_dir.path(), "mnemonic": PHRASE, "join": true,
            "tracker": self.channel, "bootstrap": self.bootstrap, "worklet": true,
        }))
        .await;
        tv.join_peer(&self.owner.peer_key(), false).await;
        tokio::time::timeout(WAIT, async {
            while view_length(&tv) < RECORDS / 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the device lands on the owner's view");
        tv
    }

    /// Opens the device's store again with no peer. `None`: the start still waits after `START`.
    async fn restart(&self, label: &str, worklet: bool) -> Option<Arc<CoreNode>> {
        let at = Instant::now();
        let options = json!({
            "storage": self.tv_dir.path(), "tracker": self.channel,
            "bootstrap": self.bootstrap, "worklet": worklet,
        });
        let node = tokio::time::timeout(START, create_node(options)).await;
        eprintln!(
            "REPORT {label}: opened {} in {:?}",
            node.is_ok(),
            at.elapsed()
        );
        node.ok().map(|node| node.expect("node opens"))
    }
}

fn view_key(node: &CoreNode) -> [u8; 32] {
    node.channel().view().expect("open view").key()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_short_sync_does_not_hold_the_next_start() {
    let rig = Rig::new().await;
    let tv = rig.link().await;
    let view = view_key(&tv);
    close(rig.owner.clone()).await;
    close(tv).await;
    let (length, held) = held(rig.tv_dir.path(), view).await;
    assert!(held < length, "the sync was not cut short: {held}/{length}");
    for worklet in [true, false] {
        let node = rig.restart("cut short", worklet).await;
        assert!(
            node.is_some(),
            "worklet {worklet}: the start still waits for a peer after {START:?}"
        );
        let node = node.expect("checked");
        assert!(
            !node.channel().writable(),
            "a view that cannot be read must not make this device the founder"
        );
        close(node).await;
    }
}

/// The control: a device with the whole library starts every time, and shows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_copy_starts_every_time_without_a_peer() {
    let rig = Rig::new().await;
    let tv = rig.link().await;
    tokio::time::timeout(WAIT, tv.claim_with_mnemonic(PHRASE, "TV"))
        .await
        .expect("the claim lands in time")
        .expect("claimed");
    tokio::time::timeout(WAIT, async {
        while !tv.channel().writable() || rows(&tv).await < RECORDS {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the device holds the whole library");
    close(rig.owner.clone()).await;
    close(tv).await;
    for start in 2..=4 {
        let label = format!("whole copy, start {start}");
        let node = rig.restart(&label, true).await;
        assert!(node.is_some(), "{label} still waits after {START:?}");
        let node = node.expect("checked");
        assert_eq!(rows(&node).await, RECORDS, "{label}");
        close(node).await;
    }
}
