//! A linked device whose sync was cut short holds a channel view that is longer than the blocks it
//! has. Opening the node reads that view before its network exists, so no read there may wait for a
//! peer.

use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use corestore::{Corestore, GetOptions};
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(60);
/// How long one count of the titles may take.
const READ: Duration = Duration::from_secs(20);
/// Autobee's own open may take 10 s and the view read 5 s when blocks are missing.
const START: Duration = Duration::from_secs(60);
const RECORDS: u64 = 600;
/// What the owner writes while the device is away.
const NEW: u64 = 3;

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

/// The titles the node's view shows. A read that does not finish is an error, never a count of 0.
async fn titles(node: &CoreNode) -> Result<u64, String> {
    if node.channel().view().is_none() {
        return Err("no view".to_owned());
    }
    let entries = tokio::time::timeout(READ, node.channel().view_entries())
        .await
        .map_err(|_| "timeout".to_owned())?
        .map_err(|error| error.to_string())?;
    Ok(entries
        .iter()
        .filter(|(_, value)| {
            serde_json::from_slice::<Value>(value).is_ok_and(|op| op["type"] == "announce")
        })
        .count() as u64)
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
    /// New for each rig, so that no other test run can share the channel.
    words: String,
    /// The view core and the system core of the owner.
    owner_heads: ([u8; 32], [u8; 32]),
    /// The device's own log, which stores its heads.
    device_log: OnceLock<[u8; 32]>,
    bootstrap: Value,
    channel: String,
    owner: Arc<CoreNode>,
    tv_dir: tempfile::TempDir,
    owner_dir: tempfile::TempDir,
    _udx: libudx::UdxRuntime,
}

/// A failed row keeps both stores, because they show what the device did not get.
impl Drop for Rig {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.owner_dir.disable_cleanup(true);
            self.tv_dir.disable_cleanup(true);
            eprintln!(
                "KEPT owner {} device {}",
                self.owner_dir.path().display(),
                self.tv_dir.path().display()
            );
        }
    }
}

impl Rig {
    async fn new() -> Self {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let bootstrap = testnet(&udx).await;
        let words = peartube_native::mnemonic::generate_mnemonic(12);
        let owner_dir = tempfile::tempdir().expect("owner dir");
        let owner = open(json!({
            "storage": owner_dir.path(), "mnemonic": words, "found": true,
            "bootstrap": bootstrap,
        }))
        .await;
        for i in 0..RECORDS {
            owner.append(announce(i)).await.expect("announce");
        }
        Self {
            channel: owner.channel().primary_key(),
            owner_heads: (view_key(&owner), system_key(&owner).await),
            device_log: OnceLock::new(),
            words,
            bootstrap,
            owner,
            tv_dir: tempfile::tempdir().expect("tv dir"),
            owner_dir,
            _udx: udx,
        }
    }

    /// A device that joined the channel with the owner's words and landed on the owner's view. It
    /// can still miss most blocks of that view. Its claim can land at any time after that.
    async fn link(&self) -> Arc<CoreNode> {
        self.land(json!({
            "storage": self.tv_dir.path(), "mnemonic": self.words, "join": true,
            "tracker": self.channel, "bootstrap": self.bootstrap, "worklet": true,
        }))
        .await
    }

    /// The same, but the device has no words. It sends no claim, so its heads stay on the owner's
    /// cores.
    async fn link_without_claim(&self) -> Arc<CoreNode> {
        self.land(json!({
            "storage": self.tv_dir.path(), "join": true,
            "tracker": self.channel, "bootstrap": self.bootstrap, "worklet": true,
        }))
        .await
    }

    async fn land(&self, options: Value) -> Arc<CoreNode> {
        let tv = open(options).await;
        tv.join_peer(&self.owner.peer_key(), false).await;
        let landed = tokio::time::timeout(WAIT, async {
            while !names_owner(&tv, self.owner_heads.0).await {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        if landed.is_err() {
            let auto = tv.channel().auto().expect("open").clone();
            let connections = tv.net().connections();
            panic!(
                "the device does not land on the owner's view: titles {:?} of {RECORDS}, \
                 on the owner's core {}, view length {}, bootstrap length {}, own log {}, \
                 open connections {}, topics on each {:?}, error {:?}",
                titles(&tv).await,
                view_key(&tv) == self.owner_heads.0,
                view_length(&tv),
                auto.bootstrap.length(),
                auto.local.length(),
                connections.iter().filter(|conn| !conn.destroyed()).count(),
                connections
                    .iter()
                    .map(|conn| conn.topics().len())
                    .collect::<Vec<_>>(),
                auto.last_error()
            );
        }
        let log = *tv.channel().auto().expect("open").local.key();
        self.device_log.set(log).expect("one device per rig");
        tv
    }

    /// Whether the closed device's saved head is the owner's system core. Only then does the next
    /// start read the owner's blocks: a landed claim saves a head on the device's own core.
    async fn saved_on_owner(&self, label: &str) -> bool {
        let store = Corestore::open(&self.tv_dir.path().join("corestore")).expect("store");
        let log = *self.device_log.get().expect("linked");
        let log = store.get(GetOptions::key(log)).await.expect("own log");
        let head = log.user_data("autobee/head").expect("user data");
        let head = head.map(|head| {
            autobee::encoding::decode_boot_record(head)
                .expect("a boot record")
                .key
        });
        let on_owner = head == Some(self.owner_heads.1);
        eprintln!(
            "REPORT {label}: saved head on the owner's core {on_owner}, own log {}",
            log.length()
        );
        log.close();
        store.close().await;
        on_owner
    }

    async fn reopen_owner(&self) -> Arc<CoreNode> {
        open(json!({
            "storage": self.owner_dir.path(), "tracker": self.channel, "mnemonic": self.words,
            "bootstrap": self.bootstrap,
        }))
        .await
    }

    /// Opens the device's store again with no peer. `None`: the start still waits after `START`.
    async fn restart(&self, label: &str, worklet: bool) -> Option<Arc<CoreNode>> {
        let options = json!({
            "storage": self.tv_dir.path(), "tracker": self.channel,
            "bootstrap": self.bootstrap, "worklet": worklet,
        });
        self.start(label, options).await
    }

    /// The same with the owner's words, so the device sends its claim.
    async fn restart_with_words(&self, label: &str) -> Option<Arc<CoreNode>> {
        let options = json!({
            "storage": self.tv_dir.path(), "mnemonic": self.words, "join": true,
            "tracker": self.channel, "bootstrap": self.bootstrap, "worklet": true,
        });
        self.start(label, options).await
    }

    async fn start(&self, label: &str, options: Value) -> Option<Arc<CoreNode>> {
        let at = Instant::now();
        let node = tokio::time::timeout(START, create_node(options)).await;
        eprintln!(
            "REPORT {label}: opened {} in {:?}",
            node.is_ok(),
            at.elapsed()
        );
        node.ok().map(|node| node.expect("node opens"))
    }
}

/// Whether the view is the owner's view core, or a later core of the device that names it. A claim
/// moves the view to the device's own core, so the first case alone can come and go unseen. Only
/// the second case reads, and then only the newest block of the device's own core.
async fn names_owner(node: &CoreNode, owner_view: [u8; 32]) -> bool {
    let Some(view) = node.channel().view() else {
        return false;
    };
    if view.key() == owner_view {
        return view.length() >= RECORDS / 2;
    }
    matches!(
        tokio::time::timeout(READ, view.cores(false)).await,
        Ok(Ok(cores)) if cores.contains(&owner_view)
    )
}

fn view_key(node: &CoreNode) -> [u8; 32] {
    node.channel().view().expect("open view").key()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_short_sync_does_not_hold_the_next_start() {
    let rig = Rig::new().await;
    let tv = rig.link_without_claim().await;
    close(rig.owner.clone()).await;
    close(tv).await;
    let (length, held) = held(rig.tv_dir.path(), rig.owner_heads.0).await;
    assert!(held < length, "the sync was not cut short: {held}/{length}");
    for worklet in [true, false] {
        assert!(rig.saved_on_owner("cut short").await, "a wrong saved head");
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
    tokio::time::timeout(WAIT, tv.claim_with_mnemonic(&rig.words, "TV"))
        .await
        .expect("the claim lands in time")
        .expect("claimed");
    tokio::time::timeout(WAIT, async {
        while !tv.channel().writable() || titles(&tv).await != Ok(RECORDS) {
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
        assert_eq!(titles(&node).await, Ok(RECORDS), "{label}");
        close(node).await;
    }
}

/// A device that linked, closed and opens again gets what the owner wrote while it was away.
/// The titles are counted, not the view length: the device's claim moves its head to its own core,
/// which is short and points into the owner's core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_link_of_the_same_store_lands_on_the_owner() {
    let rig = Rig::new().await;
    // The controls: the count sees every title of the owner, and none on a device with no link.
    let empty = tempfile::tempdir().expect("empty dir");
    let unlinked = open(json!({
        "storage": empty.path(), "bootstrap": rig.bootstrap, "worklet": true,
    }))
    .await;
    let (full, none) = (titles(&rig.owner).await, titles(&unlinked).await);
    eprintln!("REPORT controls: owner {full:?}, unlinked device {none:?}");
    close(unlinked).await;
    assert_eq!((full, none), (Ok(RECORDS), Ok(0)), "the count is wrong");
    close(rig.link().await).await;
    let mut records = RECORDS;
    for link in 2..=3 {
        for i in records..records + NEW {
            tokio::time::timeout(WAIT, rig.owner.append(announce(i)))
                .await
                .expect("the owner writes in time")
                .expect("announce");
        }
        records += NEW;
        assert_eq!(titles(&rig.owner).await, Ok(records), "the owner's titles");
        let at = Instant::now();
        let tv = open(json!({
            "storage": rig.tv_dir.path(), "mnemonic": rig.words, "join": true,
            "tracker": rig.channel, "bootstrap": rig.bootstrap, "worklet": true,
        }))
        .await;
        eprintln!("REPORT link {link}: opened in {:?}", at.elapsed());
        tv.join_peer(&rig.owner.peer_key(), false).await;
        let landed = tokio::time::timeout(WAIT, async {
            while titles(&tv).await != Ok(records) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        let after = at.elapsed();
        let (length, shown) = (view_length(&tv), titles(&tv).await);
        eprintln!(
            "REPORT link {link}: view length {length}, titles {shown:?} of {records} after {after:?}"
        );
        landed.expect("the later link lands on the new records");
        close(tv).await;
    }
    close(rig.owner.clone()).await;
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
            let saved = saved_system(&auto);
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

/// The system core that the next start opens.
fn saved_system(auto: &autobee::Autobee) -> Option<[u8; 32]> {
    let saved = auto.local.user_data("autobee/head").expect("user data");
    saved.map(|head| {
        autobee::encoding::decode_boot_record(head)
            .expect("a boot record")
            .key
    })
}

async fn system_key(node: &CoreNode) -> [u8; 32] {
    let auto = node.channel().auto().expect("open").clone();
    auto.system.lock().await.bee.key()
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
            if let Err(error) = b.core().update(Some(Duration::from_secs(1))).await {
                eprintln!("the device's update failed: {error}");
            }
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

/// Leaves the closed store of a linked device that knows the length of the owner's `grown` core
/// but not its last block. The owner is closed too, and has `RECORDS + NEW` titles.
/// `whole`: the device holds the first `RECORDS` titles, else it closes as soon as it lands.
async fn length_only(grown: &str, whole: bool) -> Rig {
    let rig = Rig::new().await;
    let (view, system) = rig.owner_heads;
    // A claim would move both heads to cores that the owner does not grow.
    let tv = rig.link_without_claim().await;
    assert_eq!(
        (view_key(&tv), system_key(&tv).await),
        (view, system),
        "the device's heads are the owner's cores"
    );
    if whole {
        tokio::time::timeout(WAIT, async {
            while titles(&tv).await != Ok(RECORDS) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the device gets all titles");
    }
    close(rig.owner.clone()).await;
    close(tv).await;

    let away = rig.reopen_owner().await;
    for i in RECORDS..RECORDS + NEW {
        tokio::time::timeout(WAIT, away.append(announce(i)))
            .await
            .expect("the owner writes in time")
            .expect("announce");
    }
    close(away).await;
    let key = if grown == "system" { system } else { view };
    tell_length(rig.owner_dir.path(), rig.tv_dir.path(), key).await;
    rig
}

/// A device can hear of a new length and lose the peer before the block comes. The start must not
/// wait for that block, and the block must still come when the peer is back.
async fn a_length_without_its_block(grown: &str) {
    let rig = length_only(grown, false).await;
    assert!(rig.saved_on_owner(grown).await, "a wrong saved head");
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
    if let Err(error) = discs.await {
        assert!(error.is_cancelled(), "{grown}: the core search: {error}");
    }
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
    assert!(rig.saved_on_owner(grown).await, "a wrong saved head");
    let node = rig
        .restart(&format!("{grown} length only, reopened"), true)
        .await;
    let node = node.expect("the store opens again after the close");
    eprintln!("STEP {grown}: the owner is back");
    let back = rig.reopen_owner().await;
    node.join_peer(&back.peer_key(), false).await;
    tokio::time::timeout(WAIT, async {
        while titles(&node).await != Ok(RECORDS + NEW) {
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

/// A guard for a device with the words: its claim lands with no peer and without the owner's last
/// system block, and that costs it no titles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_lands_without_the_last_system_block_and_keeps_the_titles() {
    let rig = length_only("system", true).await;
    assert!(rig.saved_on_owner("claim").await, "a wrong saved head");
    let node = rig.restart_with_words("claim, system length only").await;
    let node = node.expect("the start does not wait for a peer");
    let auto = node.channel().auto().expect("open").clone();
    let at = Instant::now();
    let landed = tokio::time::timeout(WAIT, async {
        while !node.channel().writable()
            || auto.local.length() == 0
            || view_key(&node) == rig.owner_heads.0
            || saved_system(&auto) == Some(rig.owner_heads.1)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    eprintln!(
        "REPORT claim: landed {} after {:?}, own log {}, writable {}, connections {}, error {:?}",
        landed.is_ok(),
        at.elapsed(),
        auto.local.length(),
        node.channel().writable(),
        node.net().connections().len(),
        auto.last_error()
    );
    landed.expect("the claim lands without a peer");
    let shown = titles(&node).await;
    eprintln!("REPORT claim: titles {shown:?} of {RECORDS} with no peer");
    if shown != Ok(RECORDS) {
        let stores = (
            rig.tv_dir.path().to_owned(),
            rig.owner_dir.path().to_owned(),
        );
        std::mem::forget(rig);
        panic!("the claim costs the device titles: {shown:?}; stores kept in {stores:?}");
    }
    drop(auto);
    let at = Instant::now();
    close(node).await;
    eprintln!("REPORT claim: closed in {:?}", at.elapsed());

    rig.saved_on_owner("claim, closed").await;
    let node = rig.restart_with_words("claim, reopened").await;
    let node = node.expect("the store opens again after the close");
    let back = rig.reopen_owner().await;
    node.join_peer(&back.peer_key(), false).await;
    let synced = tokio::time::timeout(WAIT, async {
        while titles(&node).await != Ok(RECORDS + NEW) || !node.channel().writable() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    eprintln!(
        "REPORT claim: owner back, titles {:?}, writable {}",
        titles(&node).await,
        node.channel().writable()
    );
    synced.expect("all titles come when the owner is back");
    let record = format!("writer/{}", node.channel().local_key());
    let known = tokio::time::timeout(WAIT, async {
        while !back.channel().view_has_key_timeout(record.as_bytes()).await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    eprintln!("REPORT claim: the owner knows the writer {}", known.is_ok());
    known.expect("the owner accepts the claim");
    close(node).await;
    close(back).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_length_without_its_block_does_not_hold_the_next_start() {
    a_length_without_its_block("view").await;
}
