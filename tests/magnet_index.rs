//! Integration, wire-parity, and validation tests for `peartube/magnet-index/v1` (`src/magnet_index.rs`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use peartube_native::control_channel::{ControlHandlers, MAX_FRAME, open_channel, serve_channel};
use peartube_native::control_protocol::{Body, MAGNET_INDEX, MAX_UINT, Struct};
use peartube_native::magnet_index::{
    MAGNET_INDEX_TOPIC, MagnetIndex, MagnetIndexHost, MagnetQuery, MagnetRecord, dedupe_key,
    normalize_magnet_record, validate_tracker_url, validate_wire_record,
};
use peartube_native::node::Node;
use peartube_native::node::core::create_node;
use peartube_native::node::network::ConnectionHandle;
use peartube_native::wire::peartube::{
    MagnetHits, MagnetQuery as WireMagnetQuery, MagnetRecord as WireMagnetRecord,
};
use protomux::{ChannelOptions, Event, FrameRead, FrameWrite, Mux, StreamInfo};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

const HASH_A: &str = "1111111111111111111111111111111111111111";
const HASH_B: &str = "2222222222222222222222222222222222222222";
const HASH_C: &str = "3333333333333333333333333333333333333333";
const HASH_D: &str = "4444444444444444444444444444444444444444";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_millis().min(u128::from(MAX_UINT)) as u64)
}

fn sample_record(info_hash: &str, file_idx: i64, imdb_id: &str, title: &str) -> MagnetRecord {
    MagnetRecord {
        info_hash: info_hash.to_owned(),
        file_idx,
        imdb_id: imdb_id.to_owned(),
        media_type: "movie".to_owned(),
        season: 0,
        episode: 0,
        title: title.to_owned(),
        release_name: format!("{title}.1080p.BluRay.x264"),
        size_bytes: 2_000_000_000,
        seeders: 42,
        quality: "1080p".to_owned(),
        trackers: vec!["udp://tracker.opentrackr.org:1337/announce".to_owned()],
        updated_at: now_ms(),
    }
}

fn to_wire(r: &MagnetRecord) -> WireMagnetRecord {
    WireMagnetRecord {
        info_hash: r.info_hash.clone(),
        file_idx: r.file_idx,
        imdb_id: r.imdb_id.clone(),
        media_type: r.media_type.clone(),
        season: r.season,
        episode: r.episode,
        title: r.title.clone(),
        release_name: r.release_name.clone(),
        size_bytes: r.size_bytes,
        seeders: r.seeders,
        quality: r.quality.clone(),
        trackers: r.trackers.clone(),
        updated_at: r.updated_at,
    }
}

struct LocalTestnet {
    _udx: libudx::UdxRuntime,
    tasks: Vec<tokio::task::JoinHandle<Result<(), peeroxide_dht::hyperdht::HyperDhtError>>>,
    bootstrap: Value,
}

impl LocalTestnet {
    async fn start() -> Self {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let mut tasks = Vec::new();
        let mut config0 = peeroxide_dht::hyperdht::HyperDhtConfig::default();
        config0.dht.bootstrap = Vec::new();
        config0.dht.host = "127.0.0.1".to_owned();
        config0.dht.port = 0;
        config0.dht.firewalled = false;
        let (task0, handle0, _) = peeroxide_dht::hyperdht::spawn(&udx, config0)
            .await
            .expect("testnet root");
        let port0 = timeout(Duration::from_secs(5), handle0.local_port())
            .await
            .expect("port timeout")
            .expect("port");
        tasks.push(task0);
        let root_addr = format!("127.0.0.1:{port0}");
        let mut addrs = vec![root_addr.clone()];
        for _ in 0..2 {
            let mut cfg = peeroxide_dht::hyperdht::HyperDhtConfig::default();
            cfg.dht.bootstrap = vec![root_addr.clone()];
            cfg.dht.host = "127.0.0.1".to_owned();
            cfg.dht.port = 0;
            cfg.dht.firewalled = false;
            let (task, handle, _) = peeroxide_dht::hyperdht::spawn(&udx, cfg)
                .await
                .expect("testnet node");
            let port = timeout(Duration::from_secs(5), handle.local_port())
                .await
                .expect("port timeout")
                .expect("port");
            tasks.push(task);
            addrs.push(format!("127.0.0.1:{port}"));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        Self {
            _udx: udx,
            tasks,
            bootstrap: json!(addrs),
        }
    }
}

impl Drop for LocalTestnet {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn memory_mux_pair(peer_a: [u8; 32], peer_b: [u8; 32]) -> (Mux, Mux) {
    struct ChanRead(tokio::sync::mpsc::UnboundedReceiver<Bytes>);
    struct ChanWrite(tokio::sync::mpsc::UnboundedSender<Bytes>);

    impl FrameRead for ChanRead {
        async fn read(&mut self) -> std::io::Result<Option<Bytes>> {
            Ok(self.0.recv().await)
        }
    }
    impl FrameWrite for ChanWrite {
        async fn write(&mut self, frame: Bytes) -> std::io::Result<()> {
            self.0
                .send(frame)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
        }
        async fn close(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (tx_a, rx_b) = tokio::sync::mpsc::unbounded_channel();
    let (tx_b, rx_a) = tokio::sync::mpsc::unbounded_channel();
    let a = Mux::new(
        ChanRead(rx_a),
        ChanWrite(tx_a),
        StreamInfo {
            is_initiator: true,
            handshake_hash: Some([9u8; 64]),
            remote_public_key: Some(peer_b),
        },
    );
    let b = Mux::new(
        ChanRead(rx_b),
        ChanWrite(tx_b),
        StreamInfo {
            is_initiator: false,
            handshake_hash: Some([9u8; 64]),
            remote_public_key: Some(peer_a),
        },
    );
    (a, b)
}

struct FakeHost {
    swarm: peeroxide::SwarmHandle,
    conns: Mutex<Vec<ConnectionHandle>>,
    lan_serve_joins: AtomicUsize,
    lan_topics: Mutex<HashMap<String, [u8; 32]>>,
}

impl FakeHost {
    async fn new() -> Arc<Self> {
        let mut config = peeroxide::SwarmConfig::default();
        config.eager = true;
        config.dht.dht.host = "127.0.0.1".to_owned();
        config.dht.dht.port = 0;
        config.dht.dht.bootstrap = Vec::new();
        let (_task, swarm, _) = peeroxide::spawn(config).await.expect("spawn swarm");
        Arc::new(Self {
            swarm,
            conns: Mutex::new(Vec::new()),
            lan_serve_joins: AtomicUsize::new(0),
            lan_topics: Mutex::new(HashMap::new()),
        })
    }
}

impl MagnetIndexHost for FakeHost {
    fn closing(&self) -> bool {
        false
    }
    fn private_routing(&self) -> bool {
        false
    }
    fn connections(&self) -> Vec<ConnectionHandle> {
        self.conns.lock().expect("lock").clone()
    }
    fn is_source_peer(&self, _key_hex: &str) -> bool {
        false
    }
    fn update(&self) {}
    fn join_lan_topic(&self, id: &str, topic: [u8; 32]) {
        self.lan_topics
            .lock()
            .expect("lock")
            .insert(id.to_owned(), topic);
        if id == "magnet-index:serve" {
            self.lan_serve_joins.fetch_add(1, Ordering::AcqRel);
        }
    }
    fn release_lan_topic(&self, id: &str) {
        self.lan_topics.lock().expect("lock").remove(id);
    }
    fn swarm(&self) -> peeroxide::SwarmHandle {
        self.swarm.clone()
    }
}

struct MockIndexer {
    addr: std::net::SocketAddr,
    peer_a_hits: Arc<AtomicUsize>,
    peer_b_hits: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl MockIndexer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let peer_a_hits = Arc::new(AtomicUsize::new(0));
        let peer_b_hits = Arc::new(AtomicUsize::new(0));
        let a_hits = peer_a_hits.clone();
        let b_hits = peer_b_hits.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let a = a_hits.clone();
                let b = b_hits.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("caller=peerA") {
                        a.fetch_add(1, Ordering::AcqRel);
                    }
                    if req.contains("caller=peerB") {
                        b.fetch_add(1, Ordering::AcqRel);
                    }
                    let body = if req.contains("imdb=tt0133093") {
                        json!([sample_record(HASH_A, 0, "tt0133093", "The Matrix")]).to_string()
                    } else {
                        let mut ep1 = sample_record(HASH_B, 0, "tt0903747", "Breaking Bad S01E01");
                        ep1.media_type = "series".to_owned();
                        ep1.season = 1;
                        ep1.episode = 1;
                        let mut ep2 = sample_record(HASH_C, 1, "tt0903747", "Breaking Bad S01E02");
                        ep2.media_type = "series".to_owned();
                        ep2.season = 1;
                        ep2.episode = 2;
                        json!([ep1, ep2]).to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        Self {
            addr,
            peer_a_hits,
            peer_b_hits,
            task,
        }
    }

    async fn fetch(&self, caller: &str, imdb: &str) -> Vec<MagnetRecord> {
        let mut stream = timeout(
            Duration::from_secs(5),
            tokio::net::TcpStream::connect(self.addr),
        )
        .await
        .expect("connect timeout")
        .expect("connect");
        let req = format!(
            "GET /search?caller={caller}&imdb={imdb} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.expect("write");
        let mut raw = String::new();
        timeout(Duration::from_secs(5), stream.read_to_string(&mut raw))
            .await
            .expect("read timeout")
            .expect("read");
        let (_, body) = raw.split_once("\r\n\r\n").expect("http body");
        serde_json::from_str(body).expect("json records")
    }
}

impl Drop for MockIndexer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[test]
fn wire_parity_and_codec_bounds() {
    let expected_topic = hypercore::crypto::hash(&[b"peartube/magnet-index/v1/0"]);
    assert_eq!(*MAGNET_INDEX_TOPIC, expected_topic);
    assert_eq!(MAGNET_INDEX.name, "peartube/magnet-index/v1");
    assert_eq!(Struct::MagnetHits.max_items(), Some(24));

    let query = Body::MagnetQuery(WireMagnetQuery {
        q: "matrix".to_owned(),
        imdb_id: "tt0133093".to_owned(),
        media_type: "movie".to_owned(),
        season: 0,
        episode: 0,
        limit: 24,
    });
    let encoded_q = query.encode().expect("encode query");
    assert_eq!(Struct::MagnetQuery.decode(encoded_q), Some(query));

    let bad_q = Body::MagnetQuery(WireMagnetQuery {
        q: "x".to_owned(),
        imdb_id: String::new(),
        media_type: String::new(),
        season: MAX_UINT + 1,
        episode: 0,
        limit: 1,
    });
    assert!(bad_q.encode().is_none());

    let rec = to_wire(&sample_record(HASH_A, 0, "tt0133093", "The Matrix"));
    let hits = Body::MagnetHits(MagnetHits {
        records: vec![rec.clone()],
    });
    let encoded_h = hits.encode().expect("encode hits");
    assert_eq!(Struct::MagnetHits.decode(encoded_h), Some(hits));

    let too_many = Body::MagnetHits(MagnetHits {
        records: vec![rec.clone(); 25],
    });
    assert!(too_many.encode().is_none());

    let huge = WireMagnetRecord {
        title: "x".repeat(MAX_FRAME + 10),
        ..rec
    };
    assert!(
        Body::MagnetHits(MagnetHits {
            records: vec![huge]
        })
        .encode()
        .is_none()
    );
}

#[tokio::test]
async fn validation_deduplication_and_bounded_storage() {
    assert_eq!(dedupe_key(HASH_A, -1), format!("{HASH_A}:"));
    assert_eq!(dedupe_key(HASH_A, 2), format!("{HASH_A}:2"));
    assert_eq!(
        validate_tracker_url("udp://tracker.opentrackr.org:1337/announce"),
        Some("udp://tracker.opentrackr.org:1337/announce".to_owned())
    );
    assert!(validate_tracker_url("http://user:pass@evil.org/announce").is_none());
    assert!(validate_tracker_url("https://evil.org/announce?passkey=123").is_none());
    assert!(validate_tracker_url("ftp://evil.org/announce").is_none());
    assert!(validate_tracker_url(&format!("https://evil.org/{}", "a".repeat(250))).is_none());

    let mut bad = sample_record("bad", 0, "tt0133093", "Ok");
    assert!(normalize_magnet_record(bad.clone(), true).is_err());
    bad = sample_record(HASH_A, 4096, "tt0133093", "Ok");
    assert!(normalize_magnet_record(bad.clone(), true).is_err());
    bad = sample_record(HASH_A, 0, "nm12345", "Ok");
    assert!(normalize_magnet_record(bad.clone(), true).is_err());
    bad = sample_record(HASH_A, 0, "tt0133093", "é");
    bad.title = "é".repeat(121);
    assert!(normalize_magnet_record(bad.clone(), true).is_err());
    assert!(validate_wire_record(&to_wire(&bad)).is_none());

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("magnet-index.json");
    let host = FakeHost::new().await;
    let index = MagnetIndex::open(Some(path.clone()), host.clone());

    let expired = MagnetRecord {
        updated_at: now_ms().saturating_sub(15 * 24 * 60 * 60 * 1000),
        ..sample_record(HASH_D, 0, "tt0000001", "Expired")
    };
    let mut batch = vec![expired];
    for i in 0..2005u64 {
        let h = format!("{i:040x}");
        let mut rec = sample_record(&h, 0, "", &format!("Film {i}"));
        rec.seeders = i;
        batch.push(rec);
    }
    let stats = index.publish_magnets(batch, false).await.expect("publish");
    assert_eq!(stats.accepted, 2006);
    assert_eq!(index.len(), 2000);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    index.close();

    // Inject an expired record directly into magnet-index.json and verify load_store prunes it.
    let mut disk: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("json");
    let expired_val = serde_json::to_value(MagnetRecord {
        updated_at: now_ms().saturating_sub(15 * 24 * 60 * 60 * 1000),
        ..sample_record(HASH_D, 0, "tt0000001", "Old Expired")
    })
    .expect("serialize expired");
    disk["records"]
        .as_array_mut()
        .expect("records")
        .insert(0, expired_val);
    std::fs::write(&path, serde_json::to_string(&disk).expect("dump")).expect("write");

    let reopened = MagnetIndex::open(Some(path), host);
    assert_eq!(reopened.len(), 2000, "expired record pruned on reload");
    reopened.close();
}

#[tokio::test]
async fn multi_node_p2p_discovery_and_deduplication() {
    let testnet = LocalTestnet::start().await;
    let indexer = MockIndexer::start().await;
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");
    let dir_c = tempfile::tempdir().expect("dir_c");
    let dir_d = tempfile::tempdir().expect("dir_d");

    let node_a = create_node(json!({ "storage": dir_a.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_a");
    let node_b = create_node(json!({
        "storage": dir_b.path(), "bootstrap": testnet.bootstrap, "magnetIndexIdleMs": 2000
    }))
    .await
    .expect("node_b");

    let mut records = indexer.fetch("peerA", "tt0133093").await;
    records.extend(indexer.fetch("peerA", "tt0903747").await);
    records.push(sample_record(HASH_D, 0, "", "Ёлка 2024"));
    records.push(sample_record(HASH_D, 1, "", "Οδός 2020"));
    records.push(sample_record(HASH_D, 2, "", "IŞIK 2021"));
    let pub_res = node_a
        .publish_magnets(records, false)
        .await
        .expect("publish");
    assert_eq!(pub_res.accepted, 6);

    let movie_hits = timeout(Duration::from_secs(45), async {
        loop {
            let hits = node_b
                .search_magnets(MagnetQuery {
                    imdb_id: "imdb:tt0133093".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("search");
            if !hits.is_empty() {
                break hits;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("movie discovery timeout");
    assert_eq!(movie_hits.len(), 1);
    assert_eq!(movie_hits[0].info_hash, HASH_A);
    assert_eq!(movie_hits[0].source_kind, "p2p-magnet");

    let ep_hits = node_b
        .search_magnets(MagnetQuery {
            imdb_id: "tt0903747".to_owned(),
            season: 1,
            episode: 1,
            ..MagnetQuery::default()
        })
        .await
        .expect("ep search");
    assert_eq!(ep_hits.len(), 1);
    assert_eq!(ep_hits[0].info_hash, HASH_B);

    let title_hits = node_b
        .search_magnets(MagnetQuery {
            query: "bad breaking s01e01".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .expect("title search");
    assert_eq!(title_hits.len(), 1);
    assert_eq!(title_hits[0].info_hash, HASH_B);
    assert_eq!(indexer.peer_b_hits.load(Ordering::Acquire), 0);
    assert_eq!(indexer.peer_a_hits.load(Ordering::Acquire), 2);
    assert!(
        node_b
            .search_global("matrix", None, 10)
            .await
            .expect("global")
            .is_empty()
    );

    let node_c = create_node(json!({ "storage": dir_c.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_c");
    let mut dup = sample_record(HASH_A, 0, "tt0133093", "The Matrix");
    dup.seeders = 250;
    dup.trackers = vec!["https://tracker2.example.org:443/announce".to_owned()];
    node_c
        .publish_magnets(vec![dup], false)
        .await
        .expect("pub c");

    let node_d = create_node(json!({ "storage": dir_d.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_d");
    node_d.join_peer(&node_a.peer_key(), false).await;
    node_d.join_peer(&node_c.peer_key(), false).await;
    let merged = timeout(Duration::from_secs(30), async {
        loop {
            let hits = node_d
                .search_magnets(MagnetQuery {
                    imdb_id: "tt0133093".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("merged search");
            if hits.first().is_some_and(|h| h.relays == 2) {
                break hits;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("merged timeout");
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].relays, 2);
    assert_eq!(merged[0].seeders, 250);
    assert_eq!(merged[0].trackers.len(), 2);

    let _ = node_d.close().await;
    let _ = node_c.close().await;
    let _ = node_b.close().await;
    let _ = node_a.close().await;
}

#[tokio::test]
async fn rate_limiting_bad_frames_and_private_routing() {
    let host_a = FakeHost::new().await;
    let host_b = FakeHost::new().await;
    let idx_a = MagnetIndex::open(None, host_a.clone());
    idx_a
        .publish_magnets(
            vec![sample_record(HASH_A, 0, "tt0133093", "The Matrix")],
            false,
        )
        .await
        .expect("publish");

    let (client_mux, server_mux) = memory_mux_pair([0x11u8; 32], [0x22u8; 32]);
    let conn_srv = ConnectionHandle::for_integration_test([0x11u8; 32], server_mux.clone());
    let conn_cli = ConnectionHandle::for_integration_test([0x22u8; 32], client_mux.clone());
    host_a.conns.lock().expect("lock").push(conn_srv.clone());
    host_b.conns.lock().expect("lock").push(conn_cli.clone());
    idx_a.connected(conn_srv);
    server_mux.ready();
    client_mux.ready();

    static SPEC: peartube_native::control_channel::Spec = peartube_native::control_channel::Spec {
        protocol: &MAGNET_INDEX,
        label: "Test",
        refused: "refused",
        duplicate: "dup",
        timed_out: "timeout",
    };
    let ctl = timeout(
        Duration::from_secs(5),
        open_channel(
            &client_mux,
            &SPEC,
            ControlHandlers::default(),
            Duration::from_secs(3),
        ),
    )
    .await
    .expect("open timeout")
    .expect("open channel");

    let q = WireMagnetQuery {
        q: "matrix".to_owned(),
        imdb_id: String::new(),
        media_type: String::new(),
        season: 0,
        episode: 0,
        limit: 24,
    };
    for _ in 0..4 {
        let res = ctl.call(0, q.clone().into(), Duration::from_secs(3)).await;
        assert!(res.is_ok());
    }
    let fifth = ctl.call(0, q.into(), Duration::from_secs(3)).await;
    assert_eq!(fifth.unwrap_err().message, "busy");
    ctl.close();

    // 8 bad frames close only the channel on a raw Protomux channel.
    let mut raw_ch = client_mux
        .open_channel(ChannelOptions::new(MAGNET_INDEX.name))
        .expect("raw ch");
    let opened = timeout(Duration::from_secs(5), raw_ch.opened())
        .await
        .expect("raw open timeout");
    assert!(opened.is_some());
    for _ in 0..8 {
        raw_ch.send_raw(0, &[0xff]);
    }
    let closed_ev = loop {
        let ev = timeout(Duration::from_secs(5), raw_ch.recv())
            .await
            .expect("8-strike close timeout");
        match ev {
            None => break true,
            Some(Event::Closed { .. }) => break true,
            Some(_) => continue,
        }
    };
    assert!(closed_ev);
    assert!(!conn_cli.destroyed());
    idx_a.close();

    // Hostile responder filtering + MAX_FRAME packing.
    let (c_mux, s_mux) = memory_mux_pair([0x33u8; 32], [0x44u8; 32]);
    let big_tracker = format!("udp://t.example.org:1337/{}", "a".repeat(220));
    let mut good = sample_record(HASH_A, 0, "tt7654321", "Valid");
    good.trackers = vec![big_tracker];
    let mut bad_hash = sample_record("BAD", 0, "tt7654321", "Bad");
    bad_hash.info_hash = "BAD".to_owned();
    let mut bad_tr = sample_record(HASH_B, 0, "tt7654321", "Secret");
    bad_tr.trackers = vec!["https://evil.org/announce?passkey=123".to_owned()];
    let wire_resp = MagnetHits {
        records: vec![to_wire(&bad_hash), to_wire(&good), to_wire(&bad_tr)],
    };
    let _srv = serve_channel(
        &s_mux,
        &SPEC,
        ControlHandlers {
            handled: 1,
            on_request: Some(Arc::new(move |_, _, _| {
                let resp = wire_resp.clone();
                Box::pin(async move { Ok(resp.into()) })
            })),
            ..ControlHandlers::default()
        },
    );
    s_mux.ready();
    c_mux.ready();
    let host_q = FakeHost::new().await;
    host_q
        .conns
        .lock()
        .expect("lock")
        .push(ConnectionHandle::for_integration_test([0x44u8; 32], c_mux));
    let idx_q = MagnetIndex::open(None, host_q);
    let filtered = idx_q
        .search_magnets(MagnetQuery {
            imdb_id: "tt7654321".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .expect("filtered search");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].info_hash, HASH_A);
    idx_q.close();

    // Private routing fail-closed isolation.
    let priv_dir = tempfile::tempdir().expect("priv_dir");
    let priv_node = create_node(json!({
        "storage": priv_dir.path(), "bootstrap": ["127.0.0.1:9"], "privateRouting": true
    }))
    .await
    .expect("priv node");
    let err = priv_node
        .search_magnets(MagnetQuery {
            query: "matrix".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .unwrap_err();
    assert!(err.contains("routed privately"), "{err}");
    let p_stats = priv_node
        .publish_magnets(vec![sample_record(HASH_A, 0, "tt0133093", "Secret")], false)
        .await
        .expect("priv pub");
    assert!(p_stats.disabled);
    assert!(!priv_dir.path().join("magnet-index.json").exists());
    let _ = priv_node.close().await;
}

#[tokio::test]
async fn max_frame_packing_truncates_safely() {
    let (pack_c_mux, pack_s_mux) = memory_mux_pair([0x55u8; 32], [0x66u8; 32]);
    let pack_host_s = FakeHost::new().await;
    let pack_idx_s = MagnetIndex::open(None, pack_host_s.clone());
    let big_trackers: Vec<String> = (0..8)
        .map(|i| format!("udp://t{i}.example.org:1337/{}", "a".repeat(230)))
        .collect();
    let batch: Vec<MagnetRecord> = (0..24u64)
        .map(|i| MagnetRecord {
            info_hash: format!("{i:040x}"),
            file_idx: (1000 + i) as i64,
            imdb_id: "tt1234567890".to_owned(),
            media_type: "series".to_owned(),
            season: 999,
            episode: 9999,
            title: "P".repeat(240),
            release_name: "R".repeat(300),
            size_bytes: 1u64 << 50,
            seeders: (1u64 << 50) - i,
            quality: "Q".repeat(32),
            trackers: big_trackers.clone(),
            updated_at: now_ms(),
        })
        .collect();
    assert_eq!(
        pack_idx_s
            .publish_magnets(batch, true)
            .await
            .expect("pack pub")
            .accepted,
        24
    );
    let srv_conn = ConnectionHandle::for_integration_test([0x55u8; 32], pack_s_mux.clone());
    pack_host_s
        .conns
        .lock()
        .expect("lock")
        .push(srv_conn.clone());
    pack_idx_s.connected(srv_conn);
    pack_s_mux.ready();
    pack_c_mux.ready();
    let pack_host_c = FakeHost::new().await;
    pack_host_c
        .conns
        .lock()
        .expect("lock")
        .push(ConnectionHandle::for_integration_test(
            [0x66u8; 32],
            pack_c_mux,
        ));
    let pack_idx_c = MagnetIndex::open(None, pack_host_c);
    let packed = pack_idx_c
        .search_magnets(MagnetQuery {
            imdb_id: "tt1234567890".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .expect("packed search");
    assert!(
        (20..24).contains(&packed.len()),
        "packed len {}",
        packed.len()
    );
    pack_idx_c.close();
    pack_idx_s.close();
}

#[tokio::test]
async fn hostile_responder_drops_query_mismatches_and_checks_season_exact() {
    static SPEC: peartube_native::control_channel::Spec = peartube_native::control_channel::Spec {
        protocol: &MAGNET_INDEX,
        label: "TestHostile",
        refused: "refused",
        duplicate: "dup",
        timed_out: "timeout",
    };
    let (c_mux, s_mux) = memory_mux_pair([0x71u8; 32], [0x72u8; 32]);
    let _srv = serve_channel(
        &s_mux,
        &SPEC,
        ControlHandlers {
            handled: 1,
            on_request: Some(Arc::new(|_, message, _| {
                Box::pin(async move {
                    let Body::MagnetQuery(q) = message else {
                        return Err("unexpected".to_owned());
                    };
                    if q.imdb_id == "tt0903747" && q.season == 1 && q.episode == 2 {
                        let mut bad_imdb = sample_record(HASH_A, 0, "tt9999999", "Wrong Show");
                        bad_imdb.media_type = "series".to_owned();
                        bad_imdb.season = 1;
                        bad_imdb.episode = 2;
                        bad_imdb.seeders = 9999;

                        let mut bad_season =
                            sample_record(HASH_B, 0, "tt0903747", "Breaking Bad S02E02");
                        bad_season.media_type = "series".to_owned();
                        bad_season.season = 2;
                        bad_season.episode = 2;
                        bad_season.seeders = 9999;

                        let mut bad_ep =
                            sample_record(HASH_C, 0, "tt0903747", "Breaking Bad S01E03");
                        bad_ep.media_type = "series".to_owned();
                        bad_ep.season = 1;
                        bad_ep.episode = 3;
                        bad_ep.seeders = 9999;

                        let mut bad_type =
                            sample_record(&"55".repeat(20), 0, "tt0903747", "Breaking Bad S01E02");
                        bad_type.media_type = "movie".to_owned();
                        bad_type.season = 1;
                        bad_type.episode = 2;
                        bad_type.seeders = 9999;

                        let mut good = sample_record(HASH_D, 0, "tt0903747", "Breaking Bad S01E02");
                        good.media_type = "series".to_owned();
                        good.season = 1;
                        good.episode = 2;
                        good.seeders = 40;

                        return Ok(MagnetHits {
                            records: vec![
                                to_wire(&bad_imdb),
                                to_wire(&bad_season),
                                to_wire(&bad_ep),
                                to_wire(&bad_type),
                                to_wire(&good),
                            ],
                        }
                        .into());
                    }
                    if q.imdb_id == "tt0903747" && q.season == 2 {
                        let mut wrong_season =
                            sample_record(HASH_A, 0, "tt0903747", "Breaking Bad S01E01");
                        wrong_season.media_type = "series".to_owned();
                        wrong_season.season = 1;
                        wrong_season.episode = 1;
                        wrong_season.seeders = 5000;

                        let mut right_season =
                            sample_record(HASH_B, 0, "tt0903747", "Breaking Bad S02E01");
                        right_season.media_type = "series".to_owned();
                        right_season.season = 2;
                        right_season.episode = 1;
                        right_season.seeders = 50;

                        return Ok(MagnetHits {
                            records: vec![to_wire(&wrong_season), to_wire(&right_season)],
                        }
                        .into());
                    }
                    if q.q == "dune part two" {
                        let mut wrong_words = sample_record(HASH_A, 0, "", "Matrix Reloaded");
                        wrong_words.seeders = 9000;
                        let mut partial_words = sample_record(HASH_B, 0, "", "Dune Messiah");
                        partial_words.seeders = 8000;
                        let mut match_words = sample_record(HASH_C, 0, "", "Dune: Part Two");
                        match_words.seeders = 100;
                        return Ok(MagnetHits {
                            records: vec![
                                to_wire(&wrong_words),
                                to_wire(&partial_words),
                                to_wire(&match_words),
                            ],
                        }
                        .into());
                    }
                    Ok(MagnetHits {
                        records: Vec::new(),
                    }
                    .into())
                })
            })),
            ..ControlHandlers::default()
        },
    );
    s_mux.ready();
    c_mux.ready();

    let host_q = FakeHost::new().await;
    host_q
        .conns
        .lock()
        .expect("lock")
        .push(ConnectionHandle::for_integration_test([0x72u8; 32], c_mux));
    let idx = MagnetIndex::open(None, host_q);

    let ep_hits = idx
        .search_magnets(MagnetQuery {
            imdb_id: "tt0903747".to_owned(),
            media_type: "series".to_owned(),
            season: 1,
            episode: 2,
            ..MagnetQuery::default()
        })
        .await
        .expect("ep search");
    assert_eq!(ep_hits.len(), 1);
    assert_eq!(ep_hits[0].info_hash, HASH_D);
    assert!(ep_hits[0].exact);

    let season_hits = idx
        .search_magnets(MagnetQuery {
            imdb_id: "tt0903747".to_owned(),
            season: 2,
            ..MagnetQuery::default()
        })
        .await
        .expect("season search");
    assert_eq!(season_hits.len(), 1);
    assert_eq!(season_hits[0].info_hash, HASH_B);
    assert!(season_hits[0].exact);

    let word_hits = idx
        .search_magnets(MagnetQuery {
            query: "dune part two".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .expect("word search");
    assert_eq!(word_hits.len(), 1);
    assert_eq!(word_hits[0].info_hash, HASH_C);
    assert!(!word_hits[0].exact);

    idx.close();
}

#[tokio::test]
async fn share_magnet_index_false_never_announces_or_serves_preloaded_store() {
    static SPEC: peartube_native::control_channel::Spec = peartube_native::control_channel::Spec {
        protocol: &MAGNET_INDEX,
        label: "TestSilent",
        refused: "refused",
        duplicate: "dup",
        timed_out: "timeout",
    };

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("magnet-index.json");
    let prep_host = FakeHost::new().await;
    let prep_idx = MagnetIndex::open(Some(path.clone()), prep_host);
    prep_idx
        .publish_magnets(
            vec![sample_record(HASH_A, 0, "tt0133093", "The Matrix")],
            false,
        )
        .await
        .expect("prep publish");
    prep_idx.close();

    let silent_host = FakeHost::new().await;
    let silent_idx = MagnetIndex::open_with_options(
        Some(path),
        silent_host.clone(),
        false,
        Duration::from_secs(60),
    );
    assert_eq!(silent_idx.len(), 1, "pre-populated store loaded");
    assert_eq!(
        silent_host.lan_serve_joins.load(Ordering::Acquire),
        0,
        "serve(true) never called when initial_serve=false"
    );

    let (client_mux, server_mux) = memory_mux_pair([0x81u8; 32], [0x82u8; 32]);
    let conn_srv = ConnectionHandle::for_integration_test([0x81u8; 32], server_mux.clone());
    silent_host
        .conns
        .lock()
        .expect("lock")
        .push(conn_srv.clone());
    silent_idx.connected(conn_srv);
    server_mux.ready();
    client_mux.ready();

    let open_res = timeout(
        Duration::from_secs(3),
        open_channel(
            &client_mux,
            &SPEC,
            ControlHandlers::default(),
            Duration::from_secs(2),
        ),
    )
    .await
    .expect("open channel timeout");
    assert!(
        open_res.is_err(),
        "magnet index channel refused when initial_serve=false"
    );
    silent_idx.close();

    // End-to-end node test with pre-populated magnet-index.json and shareMagnetIndex: false.
    let testnet = LocalTestnet::start().await;
    let dir_silent = tempfile::tempdir().expect("dir_silent");
    let dir_query = tempfile::tempdir().expect("dir_query");

    let node_prep = create_node(json!({
        "storage": dir_silent.path(),
        "bootstrap": testnet.bootstrap
    }))
    .await
    .expect("node_prep");
    node_prep
        .publish_magnets(
            vec![sample_record(HASH_A, 0, "tt0133093", "The Matrix")],
            false,
        )
        .await
        .expect("node_prep publish");
    let _ = node_prep.close().await;

    let node_silent = create_node(json!({
        "storage": dir_silent.path(),
        "bootstrap": testnet.bootstrap,
        "shareMagnetIndex": false
    }))
    .await
    .expect("node_silent");
    let node_query = create_node(json!({
        "storage": dir_query.path(),
        "bootstrap": testnet.bootstrap
    }))
    .await
    .expect("node_query");

    node_query.join_peer(&node_silent.peer_key(), false).await;
    let hits = node_query
        .search_magnets(MagnetQuery {
            imdb_id: "tt0133093".to_owned(),
            ..MagnetQuery::default()
        })
        .await
        .expect("query silent node");
    assert!(
        hits.is_empty(),
        "silent node with shareMagnetIndex=false must neither announce nor answer queries"
    );

    let _ = node_query.close().await;
    let _ = node_silent.close().await;
}

#[tokio::test]
async fn idle_duration_teardown_closes_topic_discovered_connections() {
    let testnet = LocalTestnet::start().await;
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");

    let node_a = create_node(json!({
        "storage": dir_a.path(),
        "bootstrap": testnet.bootstrap
    }))
    .await
    .expect("node_a");
    node_a
        .publish_magnets(
            vec![sample_record(HASH_A, 0, "tt0133093", "The Matrix")],
            false,
        )
        .await
        .expect("publish");

    let node_b = create_node(json!({
        "storage": dir_b.path(),
        "bootstrap": testnet.bootstrap,
        "magnetIndexIdleMs": 3000
    }))
    .await
    .expect("node_b");

    let key_a = node_a.peer_key();
    // The idle teardown (3 s from the last search) can close the topic connection before the
    // test first looks for it: a search that runs past the idle timer ends its session, and the
    // answer that lands after it stays in the run, so the next search returns it from the cache
    // with the connection already closed. The listener records the topic connection when the
    // network wires it, which no teardown can race.
    let saw_topic_conn = Arc::new(AtomicBool::new(false));
    let stop = node_b.net().on_connection({
        let (seen, key) = (saw_topic_conn.clone(), key_a.clone());
        Arc::new(move |conn: ConnectionHandle| {
            if conn.remote_public_key() == key && conn.has_topic(&MAGNET_INDEX_TOPIC) {
                seen.store(true, Ordering::SeqCst);
            }
        })
    });
    let hits = timeout(Duration::from_secs(45), async {
        loop {
            let found = node_b
                .search_magnets(MagnetQuery {
                    imdb_id: "tt0133093".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("search");
            if !found.is_empty() {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("topic discovery timeout");
    drop(stop);
    assert_eq!(hits.len(), 1);
    {
        struct SnapshotConn {
            destroyed: bool,
            remote_key: String,
            topics: Vec<[u8; 32]>,
        }
        impl SnapshotConn {
            fn destroyed(&self) -> bool {
                self.destroyed
            }
            fn remote_public_key(&self) -> &str {
                &self.remote_key
            }
            fn topics(&self) -> &[[u8; 32]] {
                &self.topics
            }
        }
        struct ConnectionSnapshot(Vec<SnapshotConn>);
        impl ConnectionSnapshot {
            fn peer_connections(&self) -> &[SnapshotConn] {
                &self.0
            }
        }
        // Freeze one connection snapshot so teardown cannot race between the check and the assert.
        let node_b = ConnectionSnapshot(
            node_b
                .peer_connections()
                .into_iter()
                .map(|c| SnapshotConn {
                    destroyed: c.destroyed(),
                    remote_key: c.remote_public_key(),
                    topics: c.topics(),
                })
                .collect(),
        );
        if node_b
            .peer_connections()
            .iter()
            .any(|c| !c.destroyed() && c.remote_public_key() == key_a)
        {
            assert!(
                node_b.peer_connections().iter().any(|c| !c.destroyed()
                    && c.remote_public_key() == key_a
                    && c.topics().contains(&*MAGNET_INDEX_TOPIC)),
                "node_b holds topic-discovered magnet-index connection to node_a"
            );
        } else {
            // The teardown closed it before this point: the record that the listener kept proves the
            // connection was topic-discovered.
            assert!(
                saw_topic_conn.load(Ordering::SeqCst),
                "node_b wired a topic-discovered magnet-index connection to node_a"
            );
        }
    }

    timeout(Duration::from_secs(10), async {
        loop {
            let still_open = node_b
                .peer_connections()
                .iter()
                .any(|c| !c.destroyed() && c.remote_public_key() == key_a);
            if !still_open {
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("idle_duration failed to close topic-discovered magnet-index connection");

    let _ = node_b.close().await;
    let _ = node_a.close().await;
}

#[tokio::test]
async fn refresh_discovers_new_publisher_despite_existing_topic_peers() {
    let testnet = LocalTestnet::start().await;
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");
    let dir_c = tempfile::tempdir().expect("dir_c");
    let dir_d = tempfile::tempdir().expect("dir_d");

    let node_a = create_node(json!({ "storage": dir_a.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_a");
    node_a
        .publish_magnets(vec![sample_record(HASH_A, 0, "tt1111111", "Alpha")], false)
        .await
        .expect("pub a");
    let key_a = node_a.peer_key();

    let node_c = create_node(json!({ "storage": dir_c.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_c");
    let hits_a = timeout(Duration::from_secs(30), async {
        loop {
            let found = node_c
                .search_magnets(MagnetQuery {
                    imdb_id: "tt1111111".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("search a");
            if !found.is_empty() {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("discover node_a");
    assert_eq!(hits_a[0].info_hash, HASH_A);
    assert!(
        node_c
            .peer_connections()
            .iter()
            .any(|c| !c.destroyed() && c.remote_public_key() == key_a),
        "node_c holds topic connection to node_a"
    );

    // Phase 1: node_a stops serving while keeping its TCP/UDX connection open; node_b publishes HASH_B.
    node_a.serve_magnet_index(false);
    tokio::time::sleep(Duration::from_millis(2600)).await;
    let node_b = create_node(json!({ "storage": dir_b.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_b");
    node_b
        .publish_magnets(vec![sample_record(HASH_B, 0, "tt2222222", "Beta")], false)
        .await
        .expect("pub b");

    let hits_b = timeout(Duration::from_secs(15), async {
        loop {
            let found = node_c
                .search_magnets(MagnetQuery {
                    imdb_id: "tt2222222".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("search b");
            if !found.is_empty() {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("discover node_b despite existing disabled topic peer");
    assert_eq!(hits_b[0].info_hash, HASH_B);

    // Phase 2: node_b stays serving (without HASH_C); node_d publishes HASH_C.
    tokio::time::sleep(Duration::from_millis(2600)).await;
    let node_d = create_node(json!({ "storage": dir_d.path(), "bootstrap": testnet.bootstrap }))
        .await
        .expect("node_d");
    node_d
        .publish_magnets(vec![sample_record(HASH_C, 0, "tt3333333", "Gamma")], false)
        .await
        .expect("pub d");

    let hits_c = timeout(Duration::from_secs(15), async {
        loop {
            let found = node_c
                .search_magnets(MagnetQuery {
                    imdb_id: "tt3333333".to_owned(),
                    ..MagnetQuery::default()
                })
                .await
                .expect("search c");
            if !found.is_empty() {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("discover node_d despite existing serving topic peer");
    assert_eq!(hits_c[0].info_hash, HASH_C);

    let _ = node_d.close().await;
    let _ = node_c.close().await;
    let _ = node_b.close().await;
    let _ = node_a.close().await;
}

#[tokio::test]
async fn fresh_empty_run_does_not_suppress_immediate_retry() {
    static SPEC: peartube_native::control_channel::Spec = peartube_native::control_channel::Spec {
        protocol: &MAGNET_INDEX,
        label: "TestFresh",
        refused: "refused",
        duplicate: "dup",
        timed_out: "timeout",
    };
    let (c_mux, s_mux) = memory_mux_pair([0x91u8; 32], [0x92u8; 32]);
    let store: Arc<Mutex<Vec<WireMagnetRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let store_ref = store.clone();
    let calls_ref = calls.clone();
    let _srv = serve_channel(
        &s_mux,
        &SPEC,
        ControlHandlers {
            handled: 1,
            on_request: Some(Arc::new(move |_, _, _| {
                let store_ref = store_ref.clone();
                let calls_ref = calls_ref.clone();
                Box::pin(async move {
                    calls_ref.fetch_add(1, Ordering::AcqRel);
                    let records = store_ref.lock().expect("lock").clone();
                    Ok(MagnetHits { records }.into())
                })
            })),
            ..ControlHandlers::default()
        },
    );
    s_mux.ready();
    c_mux.ready();

    let host = FakeHost::new().await;
    host.conns
        .lock()
        .expect("lock")
        .push(ConnectionHandle::for_integration_test([0x92u8; 32], c_mux));
    let idx = MagnetIndex::open_with_options(None, host, false, Duration::from_secs(60));

    let q = MagnetQuery {
        imdb_id: "tt2222222".to_owned(),
        ..MagnetQuery::default()
    };
    let first = idx.search_magnets(q.clone()).await.expect("first search");
    assert!(first.is_empty());
    assert_eq!(calls.load(Ordering::Acquire), 1);

    store
        .lock()
        .expect("lock")
        .push(to_wire(&sample_record(HASH_B, 0, "tt2222222", "Beta")));
    let second = idx.search_magnets(q.clone()).await.expect("second search");
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].info_hash, HASH_B);
    assert_eq!(calls.load(Ordering::Acquire), 2);

    let third = idx.search_magnets(q).await.expect("third search");
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].info_hash, HASH_B);
    assert_eq!(
        calls.load(Ordering::Acquire),
        2,
        "non-empty FRESH run still deduplicates repeats"
    );

    idx.close();
}

#[tokio::test]
async fn mid_await_close_serve_off_and_end_search_reconcile_cleanly() {
    static SPEC: peartube_native::control_channel::Spec = peartube_native::control_channel::Spec {
        protocol: &MAGNET_INDEX,
        label: "TestRace",
        refused: "refused",
        duplicate: "dup",
        timed_out: "timeout",
    };

    // Subcase A: close() wakes waiting search_magnets immediately and clears LAN topics.
    let host_a = FakeHost::new().await;
    let idx_a =
        MagnetIndex::open_with_options(None, host_a.clone(), false, Duration::from_secs(60));
    let idx_a_search = idx_a.clone();
    let handle = tokio::spawn(async move {
        idx_a_search
            .search_magnets(MagnetQuery {
                imdb_id: "tt4444444".to_owned(),
                ..MagnetQuery::default()
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let t0 = std::time::Instant::now();
    idx_a.close();
    let res_a = timeout(Duration::from_millis(500), handle)
        .await
        .expect("close must wake wait_for_asks immediately")
        .expect("join");
    assert!(res_a.is_err());
    assert!(t0.elapsed() < Duration::from_millis(400));
    assert!(host_a.lan_topics.lock().expect("lock").is_empty());

    // Subcase B: suspend() during search_magnets clears LAN ask topic and suppresses late asks.
    let host_b = FakeHost::new().await;
    let idx_b =
        MagnetIndex::open_with_options(None, host_b.clone(), false, Duration::from_secs(60));
    let (res_b, _) = tokio::join!(
        idx_b.search_magnets(MagnetQuery {
            imdb_id: "tt5555555".to_owned(),
            ..MagnetQuery::default()
        }),
        async {
            tokio::task::yield_now().await;
            idx_b.suspend();
        }
    );
    assert!(res_b.expect("suspend search").is_empty());
    assert!(
        !host_b
            .lan_topics
            .lock()
            .expect("lock")
            .contains_key("magnet-index:ask")
    );
    let late_calls = Arc::new(AtomicUsize::new(0));
    let late_calls_ref = late_calls.clone();
    let (c_mux, s_mux) = memory_mux_pair([0xa1u8; 32], [0xa2u8; 32]);
    let _late_srv = serve_channel(
        &s_mux,
        &SPEC,
        ControlHandlers {
            handled: 1,
            on_request: Some(Arc::new(move |_, _, _| {
                late_calls_ref.fetch_add(1, Ordering::AcqRel);
                Box::pin(async { Ok(MagnetHits { records: vec![] }.into()) })
            })),
            ..ControlHandlers::default()
        },
    );
    s_mux.ready();
    c_mux.ready();
    idx_b.connected(ConnectionHandle::for_integration_test([0xa2u8; 32], c_mux));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(late_calls.load(Ordering::Acquire), 0);
    idx_b.close();

    // Subcase C: publish_magnets vs serve(false) and serve(false) -> serve(true) reconcile cleanly.
    let host_c = FakeHost::new().await;
    let idx_c = MagnetIndex::open(None, host_c.clone());
    let (pub_res, _) = tokio::join!(
        idx_c.publish_magnets(vec![sample_record(HASH_A, 0, "tt6666666", "Race")], false,),
        async {
            tokio::task::yield_now().await;
            idx_c.serve(false);
        }
    );
    assert!(pub_res.is_ok());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !host_c
            .lan_topics
            .lock()
            .expect("lock")
            .contains_key("magnet-index:serve")
    );
    let (c1, s1) = memory_mux_pair([0xb1u8; 32], [0xb2u8; 32]);
    let srv_conn1 = ConnectionHandle::for_integration_test([0xb1u8; 32], s1.clone());
    host_c.conns.lock().expect("lock").push(srv_conn1.clone());
    idx_c.connected(srv_conn1);
    s1.ready();
    c1.ready();
    assert!(
        open_channel(
            &c1,
            &SPEC,
            ControlHandlers::default(),
            Duration::from_millis(400)
        )
        .await
        .is_err()
    );

    idx_c.serve(true);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        host_c
            .lan_topics
            .lock()
            .expect("lock")
            .contains_key("magnet-index:serve")
    );
    let (c2, s2) = memory_mux_pair([0xc1u8; 32], [0xc2u8; 32]);
    let srv_conn2 = ConnectionHandle::for_integration_test([0xc1u8; 32], s2.clone());
    host_c.conns.lock().expect("lock").push(srv_conn2.clone());
    idx_c.connected(srv_conn2);
    s2.ready();
    c2.ready();
    assert!(
        open_channel(
            &c2,
            &SPEC,
            ControlHandlers::default(),
            Duration::from_secs(2)
        )
        .await
        .is_ok()
    );
    idx_c.close();
}
