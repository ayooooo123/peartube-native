//! A linked device holds the same 12 words as the device that created the channel, so it can derive
//! the key of the creator's log. Writing there gives that log two histories: every peer that meets
//! both closes it, and the channel takes no more writes. Only the store can say which device created
//! the channel; the words and the settings cannot. Port of the app's
//! `test/linked-device-own-log.test.js`.

use std::fs;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use autobee::Autobee;
use autobee::apply_calls::{ApplyCalls, BoxFuture};
use autobee::apply_view::Handlers;
use autobee::types::Node as LogNode;
use autobee::updates::Changes;
use bytes::Bytes;
use corestore::{Corestore, GetOptions};
use hyperbee::Bee;
use hypercore::crypto::KeyPair;
use peartube_native::app::{AppHost, NormalizeSettingsRequest, StartRequest};
use peartube_native::mnemonic::{Identity, derive_identity};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use serde_json::{Value, json};
use tempfile::TempDir;

const PHRASE: &str = "legal winner thank year wave sausage worth useful legal winner thank yellow";
/// The app's `OTHER` in `test/create-channel-starts.test.js`: the words of the second device.
const OTHER_PHRASE: &str =
    "letter advice cage absurd amount doctor acoustic avoid letter advice cage above";
/// The linked device's own log in the `linked` store.
const LINKED_LOG: &str = "6b7b75111c88be0e3eebf641d44340c00eba639f236448770eeacdaf86d2b718";
/// The items that both stores hold: the first from the creator, the second from the linked device.
const ITEMS: [&str; 2] = ["imdb:tt0910001", "imdb:tt0910002"];
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(50);

static IDENTITY: LazyLock<Identity> =
    LazyLock::new(|| derive_identity(PHRASE).expect("the test words are valid"));
static OTHER: LazyLock<Identity> =
    LazyLock::new(|| derive_identity(OTHER_PHRASE).expect("the other words are valid"));

macro_rules! wait_until {
    ($label:expr, $cond:expr) => {
        tokio::time::timeout(WAIT, async {
            while !$cond {
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let label = $label;
            panic!("timed out waiting for {label}")
        })
    };
}

fn channel_key() -> &'static str {
    &IDENTITY.channel_key
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn key32(hex: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        let pair = hex.get(i * 2..i * 2 + 2).expect("two hex digits");
        *byte = u8::from_str_radix(pair, 16).expect("hex key");
    }
    out
}

fn empty_store() -> TempDir {
    tempfile::tempdir().expect("tempdir")
}

/// The files of one store that a real v0.5.0 engine wrote, from the app's `V050_STORES`: the
/// RocksDB log and manifest, and an `identity.json` with the test words.
struct V050 {
    wal: &'static [u8],
    manifest: &'static [u8],
    created_channel: bool,
}

/// Created the channel of the test words and published the first item.
const CREATOR: V050 = V050 {
    wal: include_bytes!("fixtures/v050-stores/creator.wal"),
    manifest: include_bytes!("fixtures/v050-stores/creator.manifest"),
    created_channel: true,
};
/// Typed the same words, was admitted, and published the second item with its own log.
const LINKED: V050 = V050 {
    wal: include_bytes!("fixtures/v050-stores/linked.wal"),
    manifest: include_bytes!("fixtures/v050-stores/linked.manifest"),
    created_channel: false,
};

fn v050_store(store: &V050) -> TempDir {
    let dir = empty_store();
    let db = dir.path().join("corestore").join("db");
    fs::create_dir_all(&db).expect("create db folder");
    fs::write(db.join("000004.log"), store.wal).expect("write log");
    fs::write(db.join("MANIFEST-000005"), store.manifest).expect("write manifest");
    fs::write(db.join("CURRENT"), "MANIFEST-000005\n").expect("write CURRENT");
    let founded = if store.created_channel {
        channel_key()
    } else {
        ""
    };
    let identity = json!({ "mnemonic": PHRASE, "founded": founded, "accessKeys": {} });
    fs::write(dir.path().join("identity.json"), identity.to_string()).expect("write identity");
    dir
}

/// The channel that `identity.json` says this device created, or "".
fn founded(storage: &Path) -> String {
    let text = fs::read(storage.join("identity.json")).expect("identity.json");
    let saved: Value = serde_json::from_slice(&text).expect("identity.json is JSON");
    saved["founded"].as_str().unwrap_or_default().to_owned()
}

async fn open_on(storage: &Path, mut options: Value, bootstrap: &Value) -> Arc<CoreNode> {
    options["storage"] = json!(storage.display().to_string());
    options["bootstrap"] = bootstrap.clone();
    tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("a node opens in time")
        .expect("node opens")
}

async fn open(storage: &Path, options: Value) -> Arc<CoreNode> {
    open_on(storage, options, &json!([OFFLINE])).await
}

async fn close(node: Arc<CoreNode>) {
    tokio::time::timeout(WAIT, node.close())
        .await
        .expect("a node closes in time")
        .expect("node closes");
}

/// One offline start: the channel and the writer that its status names.
async fn start(storage: &Path, options: Value) -> (String, String) {
    let node = open(storage, options).await;
    let status = node.status_value().await;
    close(node).await;
    (status.channel, status.writer)
}

/// The ids of every item that the node lists, one for each entry.
async fn items(node: &CoreNode) -> Vec<String> {
    let found = node
        .search(None, SearchOptions::default())
        .await
        .expect("search");
    let mut ids: Vec<String> = found.into_iter().map(|entry| entry.id).collect();
    ids.sort();
    ids
}

/// One offline start of a v0.5.0 store: it opens the channel, writes with `writer`, may write, and
/// lists the same items as before.
async fn assert_start(storage: &Path, options: Value, writer: &str, label: &str) {
    let node = open(storage, options).await;
    let status = node.status_value().await;
    assert_eq!(status.channel, channel_key(), "{label}: the channel");
    assert_eq!(status.writer, writer, "{label}: the log it writes in");
    wait_until!(
        format!("{label}: it may write"),
        node.status_value().await.writable
    );
    wait_until!(
        format!("{label}: its items"),
        items(&node).await.len() >= ITEMS.len()
    );
    assert_eq!(items(&node).await, ITEMS, "{label}: the items");
    close(node).await;
}

/// The head of the creator's log in the store: length, fork and byte length. A write in that log
/// changes one of them, so comparing heads shows that nothing was written in it.
async fn creator_log_head(storage: &Path) -> (u64, u64, u64) {
    let store = Corestore::open(&storage.join("corestore")).expect("corestore");
    let log = store
        .get(GetOptions::key(key32(channel_key())))
        .await
        .expect("the creator's log");
    let head = (log.length(), log.fork(), log.byte_length());
    log.close();
    store.close().await;
    head
}

/// How many blocks of the creator's log the store holds.
async fn creator_log_length(storage: &Path) -> u64 {
    creator_log_head(storage).await.0
}

/// Writes one block in the creator's log, as a faulty start that opened it with the creator's key
/// pair did. The log then holds a second history of this device: a possible fork.
async fn write_in_creator_log(storage: &Path, namespace: &str) {
    let creator = OpenAsCreator::open(
        &storage.join("corestore"),
        namespace,
        channel_key(),
        &IDENTITY.genesis_key_pair,
    )
    .await;
    creator
        .bee
        .append(vec![Bytes::from(r#"{"type":"own-log-probe"}"#)], false)
        .await
        .expect("write in the creator's log");
    creator.close().await;
}

/// A linked store where the device already wrote in the creator's log: that log holds two histories
/// of this device, a possible fork. The engine must say so by opening its own log, and must write
/// nothing in the creator's log, never repair it by taking it over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_that_already_wrote_in_the_creator_log_writes_nothing_there() {
    let dir = v050_store(&LINKED);
    let before = creator_log_head(dir.path()).await;
    write_in_creator_log(dir.path(), &format!("channel:{}", channel_key())).await;
    let forked = creator_log_head(dir.path()).await;
    assert!(
        forked.0 > before.0 || forked.1 != before.1,
        "the fixture wrote in the creator's log: {before:?} then {forked:?}"
    );
    for label in ["first start", "second start"] {
        let node = open(dir.path(), json!({})).await;
        let status = node.status_value().await;
        assert_eq!(status.channel, channel_key(), "{label}: the channel");
        assert_eq!(
            status.writer, LINKED_LOG,
            "{label}: it says the store did not create the channel"
        );
        close(node).await;
        assert_eq!(
            creator_log_head(dir.path()).await,
            forked,
            "{label}: it writes nothing in the creator's log"
        );
        assert_eq!(
            founded(dir.path()),
            "",
            "{label}: the linked device is not the creator"
        );
    }
}

/// Handlers that only carry a creator's key pair.
struct CreatorKey(KeyPair);

impl Handlers for CreatorKey {
    fn apply<'a, 'b>(
        &'a self,
        _nodes: &'a [LogNode],
        _view: &'a Bee,
        _host: &'a ApplyCalls<'a, 'b>,
    ) -> BoxFuture<'a, autobee::apply_calls::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn update<'a>(&'a self, _view: &'a Bee, _changes: &'a Changes) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn key_pair(&self) -> Option<KeyPair> {
        Some(self.0.clone())
    }
}

/// A log opened with the creator's key pair. This also replaces the store's record of the device's
/// own log, so a closed one is what a faulty start left behind.
struct OpenAsCreator {
    store: Corestore,
    _namespace: Corestore,
    bee: Arc<Autobee>,
}

impl OpenAsCreator {
    async fn open(dir: &Path, namespace: &str, key: &str, key_pair: &KeyPair) -> Self {
        let store = Corestore::open(dir).expect("corestore");
        let namespace = store.namespace(namespace);
        let handlers = Arc::new(CreatorKey(key_pair.clone()));
        let bee = tokio::time::timeout(WAIT, Autobee::open(&namespace, None, handlers))
            .await
            .expect("the log opens in time")
            .expect("the log opens");
        assert_eq!(
            hex(bee.local.key()),
            key,
            "the fixture opens the creator log"
        );
        Self {
            store,
            _namespace: namespace,
            bee,
        }
    }

    async fn close(self) {
        self.bee.close().await.expect("the log closes");
        self.store.close().await;
    }
}

async fn faulty_channel_start(storage: &Path, namespace: &str) {
    OpenAsCreator::open(
        &storage.join("corestore"),
        namespace,
        channel_key(),
        &IDENTITY.genesis_key_pair,
    )
    .await
    .close()
    .await;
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

async fn publish(node: &CoreNode, id: &str) {
    let meta = json!({ "id": id, "title": format!("Film {id}") });
    let meta: PutMeta = serde_json::from_value(meta).expect("PutMeta");
    tokio::time::timeout(WAIT, node.publish(meta, NodeSource::bytes(vec![7u8; 64])))
        .await
        .expect("a publish ends in time")
        .expect("both devices may publish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_started_without_settings_keeps_its_own_log() {
    // With no settings at all, then with only the words, as an app that lost the channel key.
    for options in [json!({}), json!({ "mnemonic": PHRASE })] {
        let dir = v050_store(&LINKED);
        let before = creator_log_length(dir.path()).await;
        for start in ["first start", "second start"] {
            assert_start(dir.path(), options.clone(), LINKED_LOG, start).await;
            assert_eq!(
                founded(dir.path()),
                "",
                "{start}: the linked device is not recorded as the creator"
            );
        }
        assert_eq!(
            creator_log_length(dir.path()).await,
            before,
            "nothing is written in the creator's log"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_started_with_the_channel_keeps_its_own_log() {
    let dir = v050_store(&LINKED);
    let starts = [
        json!({ "tracker": channel_key() }),
        json!({ "tracker": channel_key() }),
        json!({}), // "Save Channels" on Android cleared the channel key
        json!({ "tracker": channel_key(), "mnemonic": PHRASE }),
        json!({ "join": true }),
        json!({}),
    ];
    for (i, options) in starts.into_iter().enumerate() {
        assert_start(dir.path(), options, LINKED_LOG, &format!("start {i}")).await;
        assert_eq!(founded(dir.path()), "", "start {i}");
    }
}

/// "Save Channels" clears the saved channel, keeps the followed channels, and starts the engine
/// again in the same app.
#[test]
fn save_channels_on_a_linked_phone_keeps_its_own_log() {
    let dir = v050_store(&LINKED);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let host = AppHost::spawn(None).expect("spawn");
    let start = |settings: Value| {
        let request: StartRequest = serde_json::from_value(json!({
            "storageDir": dir.path().display().to_string(),
            "settings": settings,
        }))
        .expect("start request");
        let report = runtime
            .block_on(async {
                tokio::time::timeout(
                    WAIT,
                    host.call(move |app| Box::pin(async move { app.start(request).await })),
                )
                .await
            })
            .expect("the app starts in time")
            .expect("the app starts");
        report.status
    };

    let before = start(json!({
        "bootstrap": [OFFLINE], "lanDiscovery": false, "tracker": channel_key(),
    }));
    assert_eq!(before.channel, channel_key());
    assert_eq!(before.writer, LINKED_LOG);

    let request: NormalizeSettingsRequest = serde_json::from_value(json!({
        "settings": {
            "bootstrap": [OFFLINE],
            "lanDiscovery": false,
            "tracker": "",
            "sources": format!("peartube://channel/{}", "ab".repeat(32)),
        },
        "requireChannel": false,
    }))
    .expect("normalizeSettings request");
    let saved = runtime
        .block_on(async {
            tokio::time::timeout(
                WAIT,
                host.call(move |app| Box::pin(app.normalize_settings(request))),
            )
            .await
        })
        .expect("the settings are answered in time")
        .expect("the settings are valid");
    assert_eq!(saved.tracker, "");
    assert_eq!(saved.sources.len(), 1);

    let after = start(serde_json::to_value(&saved).expect("settings"));
    host.shutdown();
    assert_eq!(after.writer, LINKED_LOG);
    assert_eq!(after.channel, channel_key());
    assert_eq!(
        after.tracker,
        channel_key(),
        "the account still shows its own channel"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_creator_store_keeps_the_creator_log_on_every_start() {
    let dir = v050_store(&CREATOR);
    let starts = [
        json!({}),
        json!({ "tracker": channel_key() }),
        json!({}),
        json!({ "tracker": channel_key(), "mnemonic": PHRASE }),
    ];
    for (i, options) in starts.into_iter().enumerate() {
        assert_start(dir.path(), options, channel_key(), &format!("start {i}")).await;
        assert_eq!(founded(dir.path()), channel_key(), "start {i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_the_update_both_devices_publish_and_a_follower_sees_both() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let creator_dir = v050_store(&CREATOR);
    let linked_dir = v050_store(&LINKED);
    let follower_dir = empty_store();
    // The second start without the settings is where the fault began.
    start(linked_dir.path(), json!({})).await;
    let creator = open_on(creator_dir.path(), json!({}), &bootstrap).await;
    let linked = open_on(linked_dir.path(), json!({}), &bootstrap).await;
    let follower = open_on(
        follower_dir.path(),
        json!({ "tracker": channel_key() }),
        &bootstrap,
    )
    .await;
    let mut writers = Vec::new();
    for node in [&creator, &linked, &follower] {
        let status = node.status_value().await;
        assert_eq!(status.channel, channel_key());
        writers.push(status.writer);
    }
    assert_eq!(writers[0], channel_key());
    assert_eq!(writers[1], LINKED_LOG);
    assert_ne!(writers[2], channel_key());

    connected(&linked, &creator.peer_key()).await;
    connected(&follower, &creator.peer_key()).await;
    connected(&follower, &linked.peer_key()).await;
    wait_until!(
        "the follower has the v0.5.0 items",
        items(&follower).await == ITEMS
    );

    tokio::join!(
        publish(&creator, "imdb:tt0910003"),
        publish(&linked, "imdb:tt0910004")
    );
    tokio::join!(
        publish(&creator, "imdb:tt0910005"),
        publish(&linked, "imdb:tt0910006")
    );
    let all: Vec<String> = (1..=6).map(|n| format!("imdb:tt091000{n}")).collect();
    for (name, node) in [
        ("creator", &creator),
        ("linked", &linked),
        ("follower", &follower),
    ] {
        wait_until!(format!("{name} has every item"), items(node).await == all);
    }
    close(follower).await;
    close(linked).await;
    close(creator).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_that_a_faulty_start_opened_as_the_creator_goes_back_to_its_own_log() {
    // The namespace of v0.5.0, and that of the engines after it.
    for namespace in ["tracker".to_owned(), format!("channel:{}", channel_key())] {
        for options in [
            json!({}),
            json!({ "tracker": channel_key() }),
            json!({ "join": true }),
        ] {
            let dir = v050_store(&LINKED);
            let before = creator_log_length(dir.path()).await;
            faulty_channel_start(dir.path(), &namespace).await;
            assert_start(dir.path(), options, LINKED_LOG, "the repair").await;
            assert_start(dir.path(), json!({}), LINKED_LOG, "the start after it").await;
            assert_eq!(creator_log_length(dir.path()).await, before);
        }
    }
}

/// Saves the creator's key pair on the creator's log in a linked store, as a faulty start does, and
/// sets that log's record of the device's own log (`autobee/local`).
async fn save_creator_key_pair(storage: &Path, own_log: Option<[u8; 32]>) {
    let dir = storage.join("corestore");
    let store = Corestore::open(&dir).expect("corestore");
    let log = store
        .get(GetOptions {
            key_pair: Some(IDENTITY.genesis_key_pair.clone()),
            ..Default::default()
        })
        .await
        .expect("the creator's log");
    assert_eq!(hex(log.key()), channel_key());
    assert!(log.length() > 0, "the linked store already holds this log");
    log.core()
        .set_user_data("autobee/local", own_log.as_ref().map(|key| key.as_slice()))
        .await
        .expect("write the record");
    log.close();
    store.close().await;

    let store = Corestore::open(&dir).expect("corestore");
    let log = store
        .get(GetOptions::key(key32(channel_key())))
        .await
        .expect("the creator's log");
    assert!(
        log.core().writable(),
        "the store saved the creator's key pair"
    );
    let record = log.core().user_data("autobee/local").expect("the record");
    assert_eq!(record.as_deref(), own_log.as_ref().map(|key| &key[..]));
    log.close();
    store.close().await;
}

async fn assert_saved_key_pair_is_not_used(own_log: Option<[u8; 32]>) {
    let dir = v050_store(&LINKED);
    let before = creator_log_length(dir.path()).await;
    save_creator_key_pair(dir.path(), own_log).await;
    assert_start(dir.path(), json!({}), LINKED_LOG, "first start").await;
    assert_start(dir.path(), json!({}), LINKED_LOG, "second start").await;
    assert_eq!(founded(dir.path()), "");
    assert_eq!(creator_log_length(dir.path()).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saved_creator_key_pair_with_a_record_of_the_creator_log_is_not_used() {
    assert_saved_key_pair_is_not_used(Some(key32(channel_key()))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saved_creator_key_pair_without_a_record_is_not_used() {
    assert_saved_key_pair_is_not_used(None).await;
}

/// The app's fault, at the real open: the mark was saved, and a start then opened the creator log
/// with the creator's key pair and left no block and no record. A later start with the words and no
/// mark must not take that log: the store says it does not sign genesis, and that decision drives
/// the open. Mirrors "a mark a killed create left does not found the creator log on a later start" in
/// the app's `test/linked-device-own-log.test.js`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mark_a_killed_create_left_does_not_found_the_creator_log() {
    let dir = empty_store();
    // What a start killed between the mark and the store open leaves: the words and the mark, no
    // founder record, and no store.
    let identity = json!({ "mnemonic": PHRASE, "newChannel": channel_key() });
    fs::write(dir.path().join("identity.json"), identity.to_string()).expect("write identity");
    // A faulty start then opened the creator log with the creator's key pair: writable, no block.
    faulty_channel_start(dir.path(), &format!("channel:{}", channel_key())).await;
    assert_eq!(creator_log_length(dir.path()).await, 0, "no block yet");

    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    let status = node.status_value().await;
    assert_eq!(
        status.channel,
        channel_key(),
        "the words on disk are the ones this start sent"
    );
    assert_ne!(
        status.writer,
        channel_key(),
        "never writes in the log of the creator"
    );
    assert!(
        !node.channel().writable(),
        "and waits until the channel admits it"
    );
    close(node).await;
    assert_eq!(founded(dir.path()), "", "and founds nothing");
    assert_eq!(
        creator_log_length(dir.path()).await,
        0,
        "and writes no block"
    );
}

/// The device opens the channel with a log of its own, and waits until the channel admits it.
async fn assert_waits_with_its_own_log(storage: &Path, options: Value) {
    let node = open(storage, options).await;
    let status = node.status_value().await;
    assert_eq!(status.channel, channel_key());
    assert_ne!(status.writer, channel_key(), "it opens a log of its own");
    assert!(!node.channel().writable(), "it waits to be admitted");
    close(node).await;
}

/// The app's `test/create-channel-starts.test.js`: a channel this store only joined is not founded
/// again when its words come back with the mark. Another device founds the channel; this store links
/// it with no peer and no blocks, then creates a channel of its own; the linked words then return
/// with the mark. The join is the record of the person following the channel, and founding it again
/// makes this device a second writer of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_channel_this_store_joined_is_not_founded_again_when_its_words_return_with_the_mark() {
    let creator = empty_store();
    let linked = empty_store();
    // Another device founds and publishes the channel.
    let (channel, writer) = start(
        creator.path(),
        json!({ "tracker": channel_key(), "mnemonic": PHRASE, "found": true }),
    )
    .await;
    assert_eq!(channel, channel_key());
    assert_eq!(writer, channel_key(), "the first device founds the channel");

    // This device links the channel with no peer and no blocks, then creates its own.
    assert_waits_with_its_own_log(
        linked.path(),
        json!({ "tracker": channel_key(), "mnemonic": PHRASE, "join": true }),
    )
    .await;
    let (channel, writer) = start(
        linked.path(),
        json!({ "found": true, "masterSeed": OTHER.master_seed_hex(), "replaceAccount": true }),
    )
    .await;
    assert_eq!(channel, OTHER.channel_key);
    assert_eq!(
        writer, OTHER.channel_key,
        "this device founded its own channel"
    );

    // The linked words come back with the mark: they must not found the channel this store joined.
    let node = open(
        linked.path(),
        json!({
            "tracker": channel_key(),
            "found": true,
            "masterSeed": IDENTITY.master_seed_hex(),
            "replaceAccount": true,
        }),
    )
    .await;
    let status = node.status_value().await;
    assert_eq!(status.channel, channel_key());
    assert_ne!(
        status.writer,
        channel_key(),
        "never a second writer of a channel this store joined"
    );
    assert!(!status.writable);
    close(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_new_channel_mark_cannot_promote_a_joined_device() {
    let dir = empty_store();
    let (_, own) = start(dir.path(), json!({ "mnemonic": PHRASE, "join": true })).await;
    assert_ne!(own, channel_key());
    let (_, b) = start(
        dir.path(),
        json!({ "masterSeed": OTHER.master_seed_hex(), "found": true, "replaceAccount": true }),
    )
    .await;
    assert_eq!(b, OTHER.channel_key);
    // A stale copy from before Create B names A and wrongly marks it as new.
    let file = dir.path().join("identity.json");
    let saved = json!({ "masterSeed": IDENTITY.master_seed_hex(), "newChannel": channel_key() });
    fs::write(&file, saved.to_string()).expect("stale mark");
    let before = creator_log_head(dir.path()).await;
    let (_, writer) = start(dir.path(), json!({})).await;
    assert_eq!(writer, own);
    assert_eq!(creator_log_head(dir.path()).await, before);
    let saved: Value = serde_json::from_slice(&fs::read(file).expect("read")).expect("json");
    assert!(saved.get("newChannel").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_killed_before_the_referrer_survives_create_and_return() {
    let dir = empty_store();
    let file = dir.path().join("identity.json");
    let saved = json!({ "masterSeed": IDENTITY.master_seed_hex() });
    fs::write(&file, saved.to_string()).expect("save A");
    let store = Corestore::open(&dir.path().join("corestore")).expect("store");
    let own = store
        .namespace(format!("channel:{}", channel_key()))
        .get(GetOptions::name("local"))
        .await
        .expect("writer");
    let writer = hex(own.key());
    // Even a saved signer cannot overrule the pointer written before the referrer.
    let bootstrap = store
        .get(GetOptions {
            key_pair: Some(IDENTITY.genesis_key_pair.clone()),
            ..Default::default()
        })
        .await
        .expect("bootstrap");
    assert!(bootstrap.writable());
    bootstrap
        .set_user_data("autobee/local", Some(own.key()))
        .await
        .expect("record");
    assert!(own.user_data("referrer").expect("referrer").is_none());
    bootstrap.close();
    own.close();
    store.close().await;

    let create = |seed| json!({ "masterSeed": seed, "found": true, "replaceAccount": true });
    let (_, b) = start(dir.path(), create(OTHER.master_seed_hex())).await;
    assert_eq!(b, OTHER.channel_key);
    let node = open(dir.path(), create(IDENTITY.master_seed_hex())).await;
    let status = node.status_value().await;
    assert_eq!(status.channel, channel_key());
    assert_eq!(status.writer, writer);
    assert!(!status.writable);
    close(node).await;
    let saved: Value = serde_json::from_slice(&fs::read(file).expect("read")).expect("json");
    assert!(saved.get("newChannel").is_none());
    assert_eq!(creator_log_length(dir.path()).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writable_bootstrap_without_a_local_record_cannot_make_a_linked_device_creator() {
    let dir = empty_store();
    let store = Corestore::open(&dir.path().join("corestore")).expect("store");
    let bootstrap = store
        .get(GetOptions {
            key_pair: Some(IDENTITY.genesis_key_pair.clone()),
            ..Default::default()
        })
        .await
        .expect("bootstrap");
    assert!(bootstrap.writable());
    assert!(
        bootstrap
            .user_data("autobee/local")
            .expect("record")
            .is_none()
    );
    bootstrap.close();
    store.close().await;
    assert_waits_with_its_own_log(dir.path(), json!({ "mnemonic": PHRASE, "join": true })).await;
    assert_waits_with_its_own_log(dir.path(), json!({})).await;
    assert_eq!(founded(dir.path()), "");
    assert_eq!(creator_log_length(dir.path()).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_interrupted_creation_reopens_the_empty_creator() {
    let dir = empty_store();
    // Creating an account while following another channel records the decision before
    // the creator core exists. Stop the subsequent open before it records CREATED.
    let (target, _) = start(
        dir.path(),
        json!({ "tracker": OTHER.channel_key, "mnemonic": PHRASE, "found": true }),
    )
    .await;
    assert_eq!(target, OTHER.channel_key);
    let key = key32(channel_key());
    let store = Corestore::open(&dir.path().join("corestore")).expect("store");
    assert!(
        !store
            .storage()
            .has_core(&hypercore::crypto::discovery_key(&key))
            .expect("probe")
    );
    let log = store
        .namespace(format!("channel:{}", channel_key()))
        .get(GetOptions::name("local"))
        .await
        .expect("log");
    assert_eq!(
        log.user_data("peartube/founding").expect("mark").as_deref(),
        Some(&key[..])
    );
    log.close();
    store.close().await;
    let interrupted = OpenAsCreator::open(
        &dir.path().join("corestore"),
        &format!("channel:{}", channel_key()),
        channel_key(),
        &IDENTITY.genesis_key_pair,
    )
    .await;
    let local = &interrupted.bee.local;
    assert_eq!(
        local.user_data("autobee/local").expect("writer").as_deref(),
        Some(&key[..])
    );
    assert!(local.user_data("peartube/created").expect("mark").is_none());
    assert_eq!(local.length(), 0);
    interrupted.close().await;
    let (_, writer) = start(dir.path(), json!({ "mnemonic": PHRASE, "join": true })).await;
    assert_eq!(writer, channel_key());
    assert!(creator_log_length(dir.path()).await > 0);
}

/// A by-key open leaves an own log that refers to the channel. Once the Create went on, that log
/// must not take the channel from its creator on a later start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovered_creator_stays_the_creator_on_every_later_start() {
    let key = key32(channel_key());
    let dir = empty_store();
    let store = Corestore::open(&dir.path().join("corestore")).expect("store");
    let ns = store.namespace(format!("channel:{}", channel_key()));
    let own = ns.get(GetOptions::name("local")).await.expect("writer");
    for mark in ["peartube/founding", "referrer"] {
        own.set_user_data(mark, Some(&key)).await.expect("marker");
    }
    let bootstrap = store.get(GetOptions::key(key)).await.expect("by key");
    bootstrap
        .set_user_data("autobee/local", Some(own.key()))
        .await
        .expect("pointer");
    bootstrap.close();
    own.close();
    store.close().await;
    let saved = json!({ "newChannel": channel_key(), "masterSeed": IDENTITY.master_seed_hex() });
    fs::write(dir.path().join("identity.json"), saved.to_string()).expect("identity");
    for run in ["the recovery", "the next start", "the start after that"] {
        let node = open(dir.path(), json!({})).await;
        assert_eq!(node.status_value().await.writer, channel_key(), "{run}");
        assert!(node.channel().writable(), "{run}");
        close(node).await;
    }
}

/// A by-key open cannot learn its signer. Only a decision made before that open
/// permits the matching account to replace the empty bootstrap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_prior_store_decision_can_recover_an_empty_by_key_open() {
    let key = key32(channel_key());
    for (decided, self_pointer) in [(false, false), (true, false), (true, true)] {
        let dir = empty_store();
        let store = Corestore::open(&dir.path().join("corestore")).expect("store");
        let ns = store.namespace(format!("channel:{}", channel_key()));
        let own = ns.get(GetOptions::name("local")).await.expect("writer");
        if decided {
            own.set_user_data("peartube/founding", Some(&key))
                .await
                .expect("marker");
        }
        let bootstrap = store.get(GetOptions::key(key)).await.expect("by key");
        assert!(!bootstrap.writable());
        let writer = if self_pointer { &key } else { own.key() };
        bootstrap
            .set_user_data("autobee/local", Some(writer))
            .await
            .expect("pointer");
        bootstrap.close();
        own.close();
        store.close().await;
        let saved =
            json!({ "newChannel": channel_key(), "masterSeed": IDENTITY.master_seed_hex() });
        fs::write(dir.path().join("identity.json"), saved.to_string()).expect("identity");
        if self_pointer {
            // Not a recovery assertion. Both engines skip purge for a signerless
            // self-pointer with prior founding, matching words and zero blocks.
            // The writer name matches but native cannot sign and writes no init.
            let node = open(dir.path(), json!({})).await;
            assert_eq!(node.status_value().await.writer, channel_key());
            assert!(!node.channel().signs_genesis());
            close(node).await;
            assert_eq!(creator_log_length(dir.path()).await, 0);
        } else if decided {
            let (_, writer) = start(dir.path(), json!({})).await;
            assert_eq!(writer, channel_key());
            assert!(creator_log_length(dir.path()).await > 0);
        } else {
            assert_waits_with_its_own_log(dir.path(), json!({})).await;
            assert_eq!(creator_log_length(dir.path()).await, 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_legacy_tracker_referrer_survives_missing_genesis() {
    for namespace in [
        "tracker".to_owned(),
        "channel:primary".to_owned(),
        format!("channel:{}", channel_key()),
    ] {
        let dir = empty_store();
        let store = Corestore::open(&dir.path().join("corestore")).expect("store");
        let log = store
            .namespace(namespace)
            .get(GetOptions::name("local"))
            .await
            .expect("log");
        log.set_user_data("referrer", Some(&key32(channel_key())))
            .await
            .expect("referrer");
        log.close();
        store.close().await;
        let file = dir.path().join("identity.json");
        let saved =
            json!({ "newChannel": channel_key(), "masterSeed": IDENTITY.master_seed_hex() });
        fs::write(&file, saved.to_string()).expect("save");
        assert_waits_with_its_own_log(dir.path(), json!({})).await;
        let saved: Value = serde_json::from_slice(&fs::read(file).expect("read")).expect("json");
        assert!(saved.get("newChannel").is_none());
        assert_eq!(creator_log_length(dir.path()).await, 0);
    }
}

/// The app's `test/create-killed.test.js` at the state a kill leaves: "Create channel" saved its
/// words and the mark, and no store holds the channel yet. Every retry the app sends — Create again,
/// the channel alone, empty settings — still founds the channel here, because the store holds no
/// core of it and no join of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_creator_killed_before_its_store_still_founds_the_channel() {
    for options in [
        json!({ "tracker": channel_key(), "mnemonic": PHRASE, "found": true }), // "Create channel"
        json!({ "tracker": channel_key() }),                                    // the channel alone
        json!({}),                                                              // empty settings
    ] {
        let dir = empty_store();
        // What write 1 of `identity.json` leaves: the words, the new channel, no founder record.
        let identity = json!({ "mnemonic": PHRASE, "newChannel": channel_key() });
        fs::write(dir.path().join("identity.json"), identity.to_string()).expect("write identity");

        let node = open(dir.path(), options).await;
        let status = node.status_value().await;
        assert_eq!(status.channel, channel_key());
        assert_eq!(
            status.writer,
            channel_key(),
            "this device founded the channel"
        );
        wait_until!("the creator may write", node.channel().writable());
        close(node).await;
        assert_eq!(
            founded(dir.path()),
            channel_key(),
            "and keeps the founder record"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn words_alone_never_make_a_device_the_creator() {
    for first in [
        json!({ "mnemonic": PHRASE }),
        json!({ "mnemonic": PHRASE, "tracker": channel_key() }),
        json!({ "mnemonic": PHRASE, "join": true }),
    ] {
        let dir = empty_store();
        for options in [first, json!({}), json!({ "tracker": channel_key() })] {
            assert_waits_with_its_own_log(dir.path(), options).await;
            assert_eq!(founded(dir.path()), "");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_creator_that_lost_its_store_does_not_start_the_creator_log_again() {
    let dir = v050_store(&CREATOR);
    fs::remove_dir_all(dir.path().join("corestore")).expect("lose the store");
    assert_eq!(founded(dir.path()), channel_key());
    assert_waits_with_its_own_log(dir.path(), json!({})).await;
    assert_waits_with_its_own_log(dir.path(), json!({})).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_channel_stays_with_its_creator_log() {
    let first_launch = empty_store();
    let made = start(first_launch.path(), json!({})).await;
    assert_eq!(made.0, made.1, "a first launch creates its channel");
    assert_eq!(start(first_launch.path(), json!({})).await, made);

    let created = empty_store();
    let creator = (channel_key().to_owned(), channel_key().to_owned());
    for options in [
        json!({ "tracker": channel_key(), "mnemonic": PHRASE, "found": true }), // "Create channel"
        json!({}),
        json!({ "tracker": channel_key() }),
    ] {
        assert_eq!(start(created.path(), options).await, creator);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guest_that_makes_its_seed_creates_the_channel_in_the_next_start_and_only_once() {
    let dir = empty_store();
    let guest = open(dir.path(), json!({ "guest": true })).await;
    let made = guest.ensure_vault().await.expect("a new seed").channel_key;
    close(guest).await;

    let node = open(dir.path(), json!({})).await;
    let status = node.status_value().await;
    assert_eq!(status.channel, made);
    assert_eq!(status.writer, made);
    wait_until!("the creator may write", node.channel().writable());
    close(node).await;
    assert_eq!(
        start(dir.path(), json!({})).await,
        (made.clone(), made.clone())
    );

    fs::remove_dir_all(dir.path().join("corestore")).expect("lose the store");
    let (channel, writer) = start(dir.path(), json!({})).await;
    assert_eq!(channel, made);
    assert_ne!(writer, made, "the seed is not new any more");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_creator_killed_before_its_first_record_writes_it_on_the_next_start() {
    let dir = empty_store();
    // Save the real founding decision while following another channel, before opening this one.
    let (tracker, _) = start(
        dir.path(),
        json!({ "tracker": OTHER.channel_key, "mnemonic": PHRASE, "found": true }),
    )
    .await;
    assert_eq!(tracker, OTHER.channel_key);
    let killed = OpenAsCreator::open(
        &dir.path().join("corestore"),
        &format!("channel:{}", channel_key()),
        channel_key(),
        &IDENTITY.genesis_key_pair,
    )
    .await;
    // The mark that the engine stores when it creates a channel, before the first record.
    killed
        .bee
        .local
        .set_user_data("peartube/created", Some(&[1]))
        .await
        .expect("write the mark");
    killed.close().await;

    let node = open(dir.path(), json!({ "mnemonic": PHRASE })).await;
    let status = node.status_value().await;
    assert_eq!(status.channel, channel_key());
    assert_eq!(status.writer, channel_key());
    wait_until!(
        "the channel has its owner",
        node.channel().view_has_key_timeout(b"meta/owner").await
    );
    close(node).await;
}

/// `accountSyncStatus().problem`, read as JSON: engines before the rule have no such field.
async fn account_problem(node: &CoreNode) -> Option<String> {
    let status = serde_json::to_value(node.account_sync_status().await).expect("account status");
    status["problem"].as_str().map(str::to_owned)
}

async fn account_opens(node: &CoreNode) {
    wait_until!("the account opens", node.account_sync_status().await.open);
}

/// The log that a start writes the account with, from the store's own record.
async fn account_writer(storage: &Path, options: Value) -> String {
    let node = open(storage, options).await;
    account_opens(&node).await;
    close(node).await;
    let store = Corestore::open(&storage.join("account-store")).expect("account store");
    let log = store
        .get(GetOptions::key(key32(&IDENTITY.account_key)))
        .await
        .expect("the account log");
    let writer = log
        .core()
        .user_data("autobee/local")
        .expect("the record")
        .expect("the account log names this device's log");
    log.close();
    store.close().await;
    hex(&writer)
}

/// The account opened with the account creator's key pair, with or without a first record.
async fn faulty_account_start(storage: &Path, writes: bool) {
    let account = OpenAsCreator::open(
        &storage.join("account-store"),
        "account",
        &IDENTITY.account_key,
        &IDENTITY.account_key_pair,
    )
    .await;
    if writes {
        let init = json!({ "type": "init", "owner": IDENTITY.owner_public_key });
        account
            .bee
            .append(vec![Bytes::from(init.to_string())], false)
            .await
            .expect("append the first record");
        wait_until!("the first record", account.bee.local.length() > 0);
    }
    account.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_keeps_its_own_account_log() {
    let dir = v050_store(&LINKED);
    let own = account_writer(dir.path(), json!({})).await;
    assert_ne!(
        own, IDENTITY.account_key,
        "a linked device does not create the account"
    );
    assert_eq!(account_writer(dir.path(), json!({})).await, own);

    faulty_account_start(dir.path(), false).await;
    assert_eq!(
        account_writer(dir.path(), json!({})).await,
        own,
        "it goes back after a faulty start"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_store_that_wrote_in_the_account_creator_log_gets_its_own() {
    // An engine before the fix wrote there on the first start, so no own log refers to it.
    let dir = v050_store(&LINKED);
    faulty_account_start(dir.path(), true).await;
    let repaired = account_writer(dir.path(), json!({})).await;
    assert_ne!(
        repaired, IDENTITY.account_key,
        "the channel shows that this device did not create the account"
    );
    assert_eq!(account_writer(dir.path(), json!({})).await, repaired);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_device_that_created_the_channel_keeps_the_account_creator_log() {
    let creator = v050_store(&CREATOR);
    faulty_account_start(creator.path(), true).await;
    assert_eq!(
        account_writer(creator.path(), json!({})).await,
        IDENTITY.account_key
    );

    let created = empty_store();
    for options in [
        json!({ "tracker": channel_key(), "mnemonic": PHRASE, "found": true }),
        json!({}),
    ] {
        assert_eq!(
            account_writer(created.path(), options).await,
            IDENTITY.account_key
        );
    }
}

fn position(id: &str) -> Value {
    json!({ "id": id, "positionMs": 1, "durationMs": 9 })
}

async fn has_account_item(node: &CoreNode, key: &str) -> bool {
    node.account_state()
        .await
        .is_ok_and(|state| state.raw.contains_key(key))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_linked_device_waits_for_the_first_device_and_stops_waiting_without_a_restart() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let linked_dir = v050_store(&LINKED);
    let creator_dir = v050_store(&CREATOR);
    let linked = open_on(linked_dir.path(), json!({}), &bootstrap).await;
    account_opens(&linked).await;
    wait_until!(
        "the linked device waits",
        account_problem(&linked).await.as_deref() == Some("waits-for-device")
    );
    linked
        .account_put("watch:early", position("early"))
        .await
        .expect_err("a device that waits cannot save");

    let creator = open_on(creator_dir.path(), json!({}), &bootstrap).await;
    account_opens(&creator).await;
    wait_until!(
        "the creator has nothing to wait for",
        account_problem(&creator).await.as_deref() == Some("")
    );
    connected(&linked, &creator.peer_key()).await;
    wait_until!(
        "the linked device stops waiting",
        account_problem(&linked).await.as_deref() == Some("")
    );
    wait_until!(
        "the linked device can save",
        linked
            .account_put("watch:late", position("late"))
            .await
            .is_ok()
    );
    wait_until!(
        "the creator reads it",
        has_account_item(&creator, "watch:late").await
    );
    for (node, writer) in [(&linked, LINKED_LOG), (&creator, channel_key())] {
        let status = node.status_value().await;
        assert_eq!(status.channel, channel_key());
        assert_eq!(status.writer, writer);
    }
    close(linked).await;
    close(creator).await;
}

async fn assert_account_refuses(node: &CoreNode) {
    let error = tokio::time::timeout(WAIT, node.account_put("watch:after", position("after")))
        .await
        .expect("an answer in time")
        .expect_err("a damaged log takes no more entries");
    assert!(
        error.contains("Account log is damaged") || error.contains("ACCOUNT_LOG_DAMAGED"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_log_with_two_histories_takes_no_more_entries_also_after_a_restart() {
    let udx = libudx::UdxRuntime::new().expect("udx runtime");
    let bootstrap = testnet(&udx).await;
    let stores = [v050_store(&CREATOR), v050_store(&CREATOR)];
    // Each copy writes its own first block while the other is off. Hypercore compares the histories
    // of two logs only when one log is longer.
    for (i, dir) in stores.iter().enumerate() {
        let node = open(dir.path(), json!({})).await;
        account_opens(&node).await;
        wait_until!(
            "the creator may write in the account",
            node.account_sync_status().await.writable
        );
        let mut ids = vec![format!("copy{i}")];
        if i == 0 {
            ids.push("longer".to_owned());
        }
        for id in ids {
            node.account_put(&format!("watch:{id}"), position(&id))
                .await
                .expect("save offline");
        }
        assert_eq!(account_problem(&node).await.as_deref(), Some(""));
        close(node).await;
    }

    let first = open_on(stores[0].path(), json!({}), &bootstrap).await;
    let second = open_on(stores[1].path(), json!({}), &bootstrap).await;
    // The connection may end as soon as the logs disagree, so do not wait for an open one.
    first.join_peer(&second.peer_key(), false).await;
    for node in [&first, &second] {
        wait_until!(
            "the damage is seen",
            account_problem(node).await.as_deref() == Some("log-damaged")
        );
        assert_account_refuses(node).await;
    }
    close(first).await;
    close(second).await;

    for (i, dir) in stores.iter().enumerate() {
        let node = open(dir.path(), json!({})).await;
        account_opens(&node).await;
        assert_eq!(
            account_problem(&node).await.as_deref(),
            Some("log-damaged"),
            "the store remembers the damage"
        );
        assert_account_refuses(&node).await;
        assert!(
            has_account_item(&node, &format!("watch:copy{i}")).await,
            "the saved entries can still be read"
        );
        let status = node.status_value().await;
        assert_eq!(status.channel, channel_key());
        assert_eq!(status.writer, channel_key());
        close(node).await;
    }
}
