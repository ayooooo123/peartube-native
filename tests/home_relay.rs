//! App `test/home-relay-dial.test.js`: a device with a Home relay URL connects to that relay over the
//! LAN, before any search.
//!   1. with the peer key from the relay's status, and the first search has the relay's file;
//!   2. without a key (an older relay): the keys on the search topic are tried at the relay's LAN
//!      endpoint alone;
//!   3. a wrong key is refused, and so is a status that names an address other than the relay's own;
//!   4. again after the relay restarts on another port;
//!   5. a relay that is down, or that never answers, holds up neither the public search nor its result;
//!   6. with no Home relay URL set, nothing is read and nothing is dialed;
//!   7. only the URL decides that: these tests leave the switch beside it off, which says where saves
//!      go, and an empty URL closes the connection;
//!   8. an older relay costs at most 16 dials, and none after the URL is gone;
//!   9. a channel that the device follows syncs on this connection.
//!
//! mDNS reaches nobody here, as between two subnets.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use peartube_native::external::bridge::CoreExternalNode;
use peartube_native::external::{ExternalHost, ExternalNode, ExternalOptions, PlayResponse};
use peartube_native::lan::host::HostAdapter;
use peartube_native::lan::mdns::{Adapter, SelfAddressAdapter};
use peartube_native::lan::{KeyPair, LanDiscovery};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions, SourceObject, SourceSpec};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::network::{LanBinding, LanConnection};
use peartube_native::search::SEARCH_TOPIC;
use peeroxide::SwarmConfig;
use peeroxide_dht::hyperdht::HyperDhtConfig;
use peeroxide_dht::rpc::DhtConfig;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TITLE: &str = "Harbour Light";
const ID: &str = "imdb:tt0000101";
/// A bootstrap address that nothing answers: the public swarm finds nobody.
const DEAD_DHT: &str = "127.0.0.1:9";

async fn until(what: &str, limit: Duration, mut check: impl AsyncFnMut() -> bool) {
    let end = Instant::now() + limit;
    while !check().await {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Three DHT nodes on the loopback, and the bootstrap list that names them.
struct Testnet {
    bootstrap: Value,
    nodes: Vec<peeroxide::SwarmHandle>,
}

async fn testnet() -> Testnet {
    let mut bootstrap: Vec<String> = Vec::new();
    let mut nodes = Vec::new();
    for _ in 0..3 {
        let mut dht = DhtConfig::default();
        dht.bootstrap = bootstrap.clone();
        dht.host = "127.0.0.1".to_owned();
        dht.port = 0;
        dht.ephemeral = Some(false);
        dht.firewalled = false;
        dht.quick_firewall = false;
        let mut hyper = HyperDhtConfig::default();
        hyper.dht = dht;
        let mut config = SwarmConfig::default();
        config.dht = hyper;
        let (_actor, swarm, _incoming) = peeroxide::spawn(config).await.expect("testnet node");
        let port = swarm.dht().local_port().await.expect("testnet port");
        bootstrap.push(format!("127.0.0.1:{port}"));
        nodes.push(swarm);
    }
    Testnet {
        bootstrap: json!(bootstrap),
        nodes,
    }
}

async fn open_node(storage: &Path, bootstrap: &Value) -> Arc<CoreNode> {
    let node = create_node(json!({
        "storage": storage.to_string_lossy(),
        "bootstrap": bootstrap,
        "streamHost": "127.0.0.1",
        "streamPort": 0,
    }))
    .await
    .expect("node");
    let lan = open_lan(&node).await;
    node.net().set_lan(Some(lan)).await.expect("LAN binding");
    node
}

async fn open_lan(node: &CoreNode) -> Arc<LanDiscovery> {
    let silent = SelfAddressAdapter::with_adapter(
        Adapter::Host(Arc::new(HostAdapter::new(|_| {}))),
        Ipv4Addr::LOCALHOST,
    );
    LanDiscovery::open_with_adapter(silent, node.net().key_pair().clone())
        .await
        .expect("LAN DHT")
}

async fn add_film(node: &CoreNode, id: &str, title: &str) -> String {
    let channel = publish_film(node, id, title).await;
    node.serve_search(Some(Arc::new(|_| true)));
    channel
}

/// Adds the film without answering searches yet.
async fn publish_film(node: &CoreNode, id: &str, title: &str) -> String {
    let bytes: Vec<u8> = (0..300_000u32).map(|index| (index >> 3) as u8).collect();
    let published = node
        .publish(
            PutMeta {
                id: id.to_owned(),
                title: title.to_owned(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: Some(Some(bytes.len() as u64)),
                extra: serde_json::Map::new(),
            },
            NodeSource::bytes(bytes),
        )
        .await
        .expect("publish");
    published.channel
}

/// A relay's status: its LAN endpoint and, as a newer relay gives it, its peer key.
async fn status_of(node: &CoreNode, channel: &str, with_key: bool) -> Value {
    let lan = node
        .lan_endpoint()
        .await
        .expect("the relay has a LAN endpoint");
    let mut status = json!({
        "lan": { "host": lan.host, "port": lan.port },
        "channel": channel,
        "sources": [],
    });
    if with_key {
        status["peerKey"] = json!(lan.public_key);
    }
    status
}

/// The relay's HTTP API. It answers `status`, or takes the request and never answers while it is null.
struct StatusServer {
    url: String,
    count: Arc<AtomicUsize>,
    status: Arc<Mutex<Value>>,
    /// The requests as they came, in lower case.
    requests: Arc<Mutex<Vec<String>>>,
}

impl StatusServer {
    async fn open(status: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("address"));
        let count = Arc::new(AtomicUsize::new(0));
        let status = Arc::new(Mutex::new(status));
        let (seen, answer) = (count.clone(), status.clone());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let heard = requests.clone();
        tokio::spawn(async move {
            let mut unanswered = Vec::new();
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = [0u8; 4096];
                let read = socket.read(&mut request).await.unwrap_or(0);
                assert!(request[..read].starts_with(b"GET /v1/status "));
                let text = String::from_utf8_lossy(&request[..read]).to_lowercase();
                heard.lock().unwrap().push(text);
                seen.fetch_add(1, Ordering::AcqRel);
                let body = answer.lock().unwrap().clone();
                if body.is_null() {
                    unanswered.push(socket);
                    continue;
                }
                let body = body.to_string();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all((head + &body).as_bytes()).await.ok();
            }
        });
        Self {
            url,
            count,
            status,
            requests,
        }
    }

    fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }
}

struct Device {
    node: Arc<CoreNode>,
    external: Arc<ExternalHost>,
}

async fn open_device(dir: &Path, bootstrap: &Value, home_relay: Value) -> Device {
    device_on(
        open_node(&dir.join("device"), bootstrap).await,
        dir,
        home_relay,
    )
    .await
}

async fn device_on(node: Arc<CoreNode>, dir: &Path, home_relay: Value) -> Device {
    let external = ExternalHost::open(ExternalOptions {
        node: {
            let node = node.clone();
            Arc::new(
                move || Some(Arc::new(CoreExternalNode(node.clone())) as Arc<dyn ExternalNode>),
            )
        },
        allow_private_urls: true,
        ..ExternalOptions::with_defaults(dir.join("device-external"))
    });
    external
        .update_config(json!({ "homeRelay": home_relay }))
        .await
        .expect("configuration");
    external.apply_torrent_config().await;
    Device { node, external }
}

/// A device's LAN discovery that notes each `dial_once`. It waits `pause` before it answers, and
/// makes the dial only when `dials` is set.
struct Spy {
    lan: Arc<LanDiscovery>,
    dials: bool,
    pause: Duration,
    seen: Mutex<Vec<SocketAddrV4>>,
}

impl Spy {
    async fn on(node: &CoreNode, dials: bool, pause: Duration) -> Arc<Self> {
        let spy = Arc::new(Self {
            lan: open_lan(node).await,
            dials,
            pause,
            seen: Mutex::default(),
        });
        node.net()
            .set_lan(Some(spy.clone()))
            .await
            .expect("LAN binding");
        spy
    }

    fn seen(&self) -> Vec<SocketAddrV4> {
        self.seen.lock().unwrap().clone()
    }
}

impl LanBinding for Spy {
    fn join(&self, topic: [u8; 32]) {
        self.lan.join(topic);
    }
    fn leave(&self, topic: [u8; 32]) {
        self.lan.leave(topic);
    }
    fn destroy(&self) -> BoxFuture<'_, ()> {
        self.lan.destroy()
    }
    fn host(&self) -> Option<String> {
        self.lan.host()
    }
    fn port(&self) -> Option<u16> {
        self.lan.port()
    }
    fn stats(&self) -> Option<Value> {
        self.lan.stats()
    }
    fn dial_direct(&self, public_key: &str, host: &str, port: u16) {
        self.lan.dial_direct(public_key, host, port);
    }
    fn dial_once(
        &self,
        public_key: [u8; 32],
        address: SocketAddrV4,
        topics: Vec<[u8; 32]>,
    ) -> BoxFuture<'_, bool> {
        self.seen.lock().unwrap().push(address);
        Box::pin(async move {
            let open = self.dials && self.lan.dial_once(public_key, address, topics).await;
            tokio::time::sleep(self.pause).await;
            open
        })
    }
    fn on_connection(
        &self,
        callback: Arc<dyn Fn(LanConnection) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        self.lan.on_connection(callback)
    }
}

/// A device on a testnet where 20 keys announce the search topic, and an older relay's status, which
/// names no key.
async fn device_among_announcers(dir: &Path) -> (Device, Arc<Spy>, StatusServer, Testnet) {
    let net = testnet().await;
    for _ in 0..20 {
        net.nodes[0]
            .dht()
            .announce(*SEARCH_TOPIC, &KeyPair::generate(), &[])
            .await
            .expect("announce");
    }
    let http =
        StatusServer::open(json!({ "lan": { "host": "127.0.0.1", "port": 4100 }, "channel": "" }))
            .await;
    let node = open_node(&dir.join("device"), &net.bootstrap).await;
    let spy = Spy::on(&node, false, Duration::from_millis(40)).await;
    let device = device_on(node, dir, relay_at(&http.url)).await;
    (device, spy, http, net)
}

fn relay_at(url: &str) -> Value {
    json!({ "enabled": false, "url": url })
}

impl Device {
    fn lan_peers(&self) -> u64 {
        self.node.net().lan_connection_count()
    }

    async fn linked(&self, what: &str) {
        until(what, Duration::from_secs(30), async || {
            self.lan_peers() == 1
        })
        .await;
    }

    async fn first_search(&self) -> Vec<Value> {
        self.node
            .search_global(TITLE, None, 20)
            .await
            .expect("search")
    }

    async fn close(self) {
        self.external.shutdown().await;
        self.node.close().await.expect("close the device");
    }
}

fn has_film(rows: &[Value]) -> bool {
    rows.iter().any(|row| row["id"] == ID)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_peer_key_in_the_status_connects_the_relay_before_the_first_search() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let channel = add_film(&relay, ID, TITLE).await;
    let http = StatusServer::open(status_of(&relay, &channel, true).await).await;
    let device = open_device(dir.path(), &dead, relay_at(&http.url)).await;
    device.linked("the Home relay connection").await;

    let rows = device.first_search().await;
    assert!(has_film(&rows), "the first search has the file: {rows:?}");
    device.close().await;
    relay.close().await.expect("close the relay");
}

/// App `test/first-play.test.js`, on a real swarm: the relay announces itself after the lookup that
/// Play started, and before its one more lookup at 2 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_that_comes_online_during_the_first_press_plays() {
    let dir = tempfile::tempdir().expect("tempdir");
    let net = testnet().await;
    let relay = open_node(&dir.path().join("relay"), &net.bootstrap).await;
    publish_film(&relay, ID, TITLE).await;
    let device = open_device(dir.path(), &net.bootstrap, relay_at("")).await;

    let external = device.external.clone();
    let playing = tokio::spawn(async move {
        external
            .resolve_play(json!({ "id": ID, "title": TITLE }))
            .await
    });
    tokio::time::sleep(Duration::from_millis(1000)).await;
    relay.serve_search(Some(Arc::new(|_| true)));
    let played = tokio::time::timeout(Duration::from_secs(30), playing)
        .await
        .expect("Play settles")
        .expect("Play does not panic");
    let out = match played {
        Ok(PlayResponse::PearTube { entry, .. }) => entry.title,
        Ok(PlayResponse::External { provider, .. }) => provider,
        Err(error) => format!("{} {}", error.status, error.message),
    };
    assert_eq!(out, TITLE);
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_key_only_the_one_that_answers_at_the_relay_connects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let net = testnet().await;
    let relay = open_node(&dir.path().join("relay"), &net.bootstrap).await;
    let channel = add_film(&relay, ID, TITLE).await;
    let stranger = open_node(&dir.path().join("stranger"), &net.bootstrap).await;
    stranger.serve_search(Some(Arc::new(|_| true)));

    let http = StatusServer::open(status_of(&relay, &channel, false).await).await;
    let device = open_device(dir.path(), &net.bootstrap, relay_at(&http.url)).await;
    device.linked("the Home relay connection").await;
    let keys: Vec<String> = device
        .node
        .net()
        .connections()
        .iter()
        .map(|connection| connection.remote_public_key())
        .collect();
    let own = relay.lan_endpoint().await.expect("endpoint").public_key;
    assert_eq!(keys, [own], "no other announcer of the topic was connected");

    assert!(has_film(&device.first_search().await));
    device.close().await;
    stranger.close().await.expect("close the stranger");
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_key_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let mut status = status_of(&relay, "", true).await;
    status["peerKey"] = json!("ab".repeat(32));
    let http = StatusServer::open(status).await;
    let device = open_device(dir.path(), &dead, relay_at(&http.url)).await;
    until("a second try", Duration::from_secs(40), async || {
        http.count() >= 2
    })
    .await;
    assert_eq!(device.lan_peers(), 0);
    assert_eq!(relay.net().lan_connection_count(), 0);
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_host_of_the_url_is_dialed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let status = |host: &str| json!({ "lan": { "host": host, "port": 4100 }, "peerKey": "ab".repeat(32), "channel": "" });
    let http = StatusServer::open(status("127.0.0.2")).await;
    let node = open_node(&dir.path().join("device"), &json!([DEAD_DHT])).await;
    let spy = Spy::on(&node, false, Duration::ZERO).await;
    let device = device_on(node, dir.path(), relay_at(&http.url)).await;
    until("a second try", Duration::from_secs(10), async || {
        http.count() >= 2
    })
    .await;
    assert_eq!(spy.seen(), []);

    *http.status.lock().unwrap() = status("127.0.0.1");
    until("a dial", Duration::from_secs(10), async || {
        !spy.seen().is_empty()
    })
    .await;
    assert_eq!(spy.seen()[0], SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4100));
    device.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_relay_costs_at_most_sixteen_dials() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (device, spy, http, _net) = device_among_announcers(dir.path()).await;
    until("the first dial", Duration::from_secs(30), async || {
        !spy.seen().is_empty()
    })
    .await;
    // One answer only: the second try waits for its status, so the dials seen are those of the first.
    *http.status.lock().unwrap() = Value::Null;
    until(
        "the end of the first try",
        Duration::from_secs(30),
        async || http.count() >= 2,
    )
    .await;
    assert_eq!(spy.seen().len(), 16);
    device.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_url_ends_the_dials_to_an_older_relay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (device, spy, _http, _net) = device_among_announcers(dir.path()).await;
    until("the first dials", Duration::from_secs(30), async || {
        spy.seen().len() >= 2
    })
    .await;
    device
        .external
        .update_config(json!({ "homeRelay": relay_at("") }))
        .await
        .expect("configuration");
    let dialed = spy.seen().len();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(spy.seen().len(), dialed);
    device.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dial_that_opens_after_the_url_is_gone_is_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let http = StatusServer::open(status_of(&relay, "", true).await).await;
    let node = open_node(&dir.path().join("device"), &dead).await;
    let _spy = Spy::on(&node, true, Duration::from_millis(500)).await;
    let device = device_on(node, dir.path(), relay_at(&http.url)).await;
    device.linked("the open connection").await;
    device
        .external
        .update_config(json!({ "homeRelay": relay_at("") }))
        .await
        .expect("configuration");
    until(
        "the connection to close",
        Duration::from_secs(5),
        async || device.lan_peers() == 0 && relay.net().lan_connection_count() == 0,
    )
    .await;
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_password_in_the_url_is_not_sent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let http = StatusServer::open(json!({ "status": "ok" })).await;
    let url = http.url.replace("http://", "http://alice:wonderland@");
    let device = open_device(dir.path(), &json!([DEAD_DHT]), relay_at(&url)).await;
    until("a request", Duration::from_secs(10), async || {
        http.count() >= 1
    })
    .await;
    for request in http.requests.lock().unwrap().iter() {
        assert!(!request.contains("authorization"), "{request}");
        assert!(
            !request.contains("alice") && !request.contains("wonderland"),
            "{request}"
        );
    }
    assert_eq!(device.external.store().get().home_relay.url, url);
    device.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_that_restarts_on_another_port_is_connected_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let storage = dir.path().join("relay");
    let relay = open_node(&storage, &dead).await;
    let channel = add_film(&relay, ID, TITLE).await;
    let http = StatusServer::open(status_of(&relay, &channel, true).await).await;
    let device = open_device(dir.path(), &dead, relay_at(&http.url)).await;
    device.linked("the first connection").await;
    let before = relay.lan_endpoint().await.expect("endpoint").port;

    relay.close().await.expect("close the relay");
    drop(relay);
    until(
        "the connection to close",
        Duration::from_secs(60),
        async || device.lan_peers() == 0,
    )
    .await;
    let taken = std::net::UdpSocket::bind(("127.0.0.1", before));
    let relay = open_node(&storage, &dead).await;
    relay.serve_search(Some(Arc::new(|_| true)));
    let after = relay.lan_endpoint().await.expect("endpoint").port;
    assert_ne!(before, after, "the relay is on another port");
    drop(taken);
    *http.status.lock().unwrap() = status_of(&relay, &channel, true).await;

    device.linked("the connection on the new port").await;
    assert!(has_film(&device.first_search().await));
    device.close().await;
    relay.close().await.expect("close the relay");
}

/// The public search finds the film from another relay while the Home relay does not answer.
async fn public_search_with_home_relay(url: String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let net = testnet().await;
    let relay = open_node(&dir.path().join("relay"), &net.bootstrap).await;
    add_film(&relay, ID, TITLE).await;
    let device = open_device(dir.path(), &net.bootstrap, relay_at(&url)).await;

    until("the public hit", Duration::from_secs(20), async || {
        let started = Instant::now();
        let rows = device.first_search().await;
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a search waited"
        );
        has_film(&rows)
    })
    .await;
    assert_eq!(device.lan_peers(), 0);
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_relay_that_is_down_does_not_hold_up_the_public_search() {
    public_search_with_home_relay("http://127.0.0.1:9".to_owned()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_relay_that_never_answers_does_not_hold_up_the_public_search() {
    let http = StatusServer::open(Value::Null).await;
    public_search_with_home_relay(http.url.clone()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_no_home_relay_url_nothing_is_read_or_dialed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let http = StatusServer::open(status_of(&relay, "", true).await).await;
    let empty = json!({ "enabled": true, "url": "" });
    let device = open_device(dir.path(), &dead, empty).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(http.count(), 0);
    assert_eq!(device.lan_peers(), 0);
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_url_closes_the_connection_and_ends_the_retries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let http = StatusServer::open(status_of(&relay, "", true).await).await;
    let device = open_device(dir.path(), &dead, relay_at(&http.url)).await;
    device.linked("the Home relay connection").await;

    device
        .external
        .update_config(json!({ "homeRelay": relay_at("") }))
        .await
        .expect("configuration");
    until(
        "the connection to close",
        Duration::from_secs(5),
        async || device.lan_peers() == 0 && relay.net().lan_connection_count() == 0,
    )
    .await;
    let reads = http.count();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(http.count(), reads);
    assert_eq!(device.lan_peers(), 0);
    device.close().await;
    relay.close().await.expect("close the relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_channel_syncs_over_the_home_relay_connection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = json!([DEAD_DHT]);
    let relay = open_node(&dir.path().join("relay"), &dead).await;
    let channel = add_film(&relay, ID, TITLE).await;
    let http = StatusServer::open(status_of(&relay, &channel, true).await).await;
    let device = open_device(dir.path(), &dead, relay_at(&http.url)).await;
    device.linked("the Home relay connection").await;
    device
        .node
        .add_source(
            SourceSpec::Object(SourceObject {
                uri: None,
                key: Some(channel.clone()),
                kind: Some("channel".into()),
                alias: None,
            }),
            true,
        )
        .await
        .expect("follow the channel");
    until(
        "the film of the channel",
        Duration::from_secs(30),
        async || {
            let options = SearchOptions {
                source: Some(None),
                query: Some(None),
                limit: Some(50.into()),
                offset: Some(0.into()),
            };
            let found = device.node.search(Some(ID), options).await;
            found.is_ok_and(|entries| !entries.is_empty())
        },
    )
    .await;
    device.close().await;
    relay.close().await.expect("close the relay");
}
