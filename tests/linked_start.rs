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
const START: Duration = Duration::from_secs(60);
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
    owner_dir: tempfile::TempDir,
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
            owner_dir,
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

/// An update can hold the system lock while it waits for a block. A peer sends that block only if
/// its core is registered, so the registration cannot wait for the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_system_lock_does_not_hold_the_registration_of_its_cores() {
    let rig = Rig::new().await;
    let tv = rig.link().await;
    let auto = tv.channel().auto().expect("open").clone();
    tokio::time::timeout(WAIT, async {
        while !tv.channel().writable() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the owner admits the device");
    // Its own entry gives the device its own system core, which names the owner's core.
    tokio::time::timeout(WAIT, tv.append(announce(RECORDS)))
        .await
        .expect("the device writes in time")
        .expect("announce");

    let (system, cores) = tokio::time::timeout(WAIT, async {
        loop {
            let system = auto.system.lock().await;
            let cores = system.bee.cores(false).await.expect("the list reads");
            let saved = auto.local.user_data("autobee/head").expect("user data");
            let saved = saved.map(|head| {
                autobee::encoding::decode_boot_record(head)
                    .expect("a boot record")
                    .key
            });
            if cores.iter().any(|key| *key != system.bee.key()) && saved == Some(system.bee.key()) {
                break (system, cores);
            }
            drop(system);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the saved system head names a second core");

    let scope = "bucket:held-lock";
    let replication = tv.replication();
    replication.register_bee(scope, auto.clone()).await;
    let registered = tokio::time::timeout(Duration::from_secs(10), async {
        while !cores.iter().chain([&system.bee.key()]).all(|key| {
            replication
                .scopes_for_discovery(&hypercore::crypto::discovery_key(key))
                .iter()
                .any(|name| name == scope)
        }) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        registered.is_ok(),
        "the registration waits for the system lock"
    );
    drop(system);
    drop(auto);
    close(tv).await;
    close(rig.owner.clone()).await;
}

/// Two muxes that are connected in memory.
fn muxes() -> (protomux::Mux, protomux::Mux) {
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let info = |is_initiator| protomux::StreamInfo {
        is_initiator,
        handshake_hash: Some([7; 64]),
        remote_public_key: None,
    };
    (
        protomux::Mux::new(ar, aw, info(true)),
        protomux::Mux::new(br, bw, info(false)),
    )
}

/// Tells the closed store in `to` the length that the closed store in `from` has for `key`, and
/// sends no block.
async fn tell_length(from: &Path, to: &Path, key: [u8; 32]) {
    let from = Corestore::open(&from.join("corestore")).expect("owner store");
    let to = Corestore::open(&to.join("corestore")).expect("device store");
    let (ma, mb) = muxes();
    let a = from.get(GetOptions::key(key)).await.expect("owner core");
    let b = to.get(GetOptions::key(key)).await.expect("device core");
    assert!(b.length() < a.length(), "the owner's core grew");
    from.replicate(&ma);
    to.replicate(&mb);
    tokio::time::timeout(WAIT, async {
        while b.length() < a.length() {
            // An update that finds no peer yet is tried again until `WAIT`.
            let _ = b.core().update(Some(Duration::from_secs(1))).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the device learns the length");
    assert!(!b.core().has(b.length() - 1), "the last block is missing");
    drop((a, b));
    ma.destroy();
    mb.destroy();
    tokio::time::timeout(WAIT, async { tokio::join!(from.close(), to.close()) })
        .await
        .expect("the stores close");
}

/// A device can hear of a new length and lose the peer before the block comes. The start must not
/// wait for that block, and the block must still come when the peer is back.
async fn a_length_without_its_block(grown: &str) {
    const NEW: u64 = 3;
    let rig = Rig::new().await;
    let tv = rig.link().await;
    let view = view_key(&tv);
    let system = {
        let auto = tv.channel().auto().expect("open").clone();
        auto.system.lock().await.bee.key()
    };
    close(rig.owner.clone()).await;
    close(tv).await;

    let owner = || {
        open(json!({
            "storage": rig.owner_dir.path(), "tracker": rig.channel, "mnemonic": PHRASE,
            "bootstrap": rig.bootstrap,
        }))
    };
    let away = owner().await;
    for i in RECORDS..RECORDS + NEW {
        tokio::time::timeout(WAIT, away.append(announce(i)))
            .await
            .expect("the owner writes in time")
            .expect("announce");
    }
    close(away).await;
    let key = if grown == "system" { system } else { view };
    tell_length(rig.owner_dir.path(), rig.tv_dir.path(), key).await;

    let node = rig.restart(&format!("{grown} length only"), true).await;
    assert!(
        node.is_some(),
        "{grown}: the start waits for a peer after {START:?}"
    );
    // What two updates do. Both must still wait for the block when the node closes.
    let node = node.expect("checked");
    let auto = node.channel().auto().expect("open").clone();
    let updates = [(); 2].map(|()| {
        let (replication, auto) = (node.replication().clone(), auto.clone());
        let scope = format!("channel:{}", rig.channel);
        tokio::spawn(async move { replication.sync_bee_cores(&scope, &auto).await })
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        updates.iter().all(|update| !update.is_finished()),
        "{grown}: no read waits, so this close proves nothing"
    );
    let free = async || {
        tokio::time::timeout(Duration::from_secs(5), auto.system.lock())
            .await
            .is_ok()
    };
    assert!(free().await, "{grown}: sync_bee_cores waits with the lock");
    // A cache clear and the storage page ask which cores belong to the channel.
    let discs = tokio::spawn({
        let node = node.clone();
        async move { node.channel().known_system_discs().await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !discs.is_finished(),
        "{grown}: the core search reads a list"
    );
    assert!(
        free().await,
        "{grown}: known_system_discs waits with the lock"
    );
    discs.abort();
    let _ = discs.await;
    drop(auto);
    eprintln!("STEP {grown}: close while reads wait");
    close(node).await;
    for update in updates {
        tokio::time::timeout(WAIT, update)
            .await
            .expect("the close ends a waiting read")
            .expect("the read does not panic");
    }
    eprintln!("STEP {grown}: open again");

    let node = rig
        .restart(&format!("{grown} length only, reopened"), true)
        .await;
    let node = node.expect("the store opens again after the close");
    eprintln!("STEP {grown}: the owner is back");
    let back = owner().await;
    node.join_peer(&back.peer_key(), false).await;
    tokio::time::timeout(WAIT, async {
        while rows(&node).await < RECORDS + NEW {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the missing records come when the owner is back");
    close(node).await;
    close(back).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_length_without_its_block_does_not_hold_the_next_start() {
    a_length_without_its_block("system").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_length_without_its_block_does_not_hold_the_next_start() {
    a_length_without_its_block("view").await;
}
