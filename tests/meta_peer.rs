//! Integration & protocol tests for `MetaPeerMesh` (`peartube/meta-query/v1`, `src/meta_peer.rs`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use compact_encoding::{Reader, Writer};
use futures_util::future::BoxFuture;
use peartube_native::meta_peer::{
    KIND_ART, KIND_CARD, KIND_DETAIL, LocalArt, MAX_REQ_BYTES, META_QUERY_PROTOCOL, META_QUERY_VER,
    MetaPeerHost, MetaPeerMesh, MetaRes, STATUS_BAD, STATUS_BUSY, STATUS_OK, decode_meta_req,
    decode_meta_res, encode_meta_req, encode_meta_res, peek_req_id,
};
use peartube_native::meta_wire::{ART_MIME_PNG, MetaCard, MetaDetail, art_hash_hex, encode_card};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions, SourceSpec};
use peartube_native::node::core::{NodeSource, create_node};
use peartube_native::node::meta_helpers::ArtDiskCache;
use peartube_native::node::network::ConnectionHandle;
use protomux::{ChannelOptions, Event, Mux, StreamInfo};
use serde_json::{Value, json};
use tokio::time::timeout;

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
        let (task0, handle0, _events0) = peeroxide_dht::hyperdht::spawn(&udx, config0)
            .await
            .expect("testnet root");
        let port0 = timeout(Duration::from_secs(5), handle0.local_port())
            .await
            .expect("testnet port timeout")
            .expect("testnet port");
        tasks.push(task0);
        let root_addr = format!("127.0.0.1:{port0}");
        let mut addrs = vec![root_addr.clone()];
        for _ in 0..2 {
            let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
            config.dht.bootstrap = vec![root_addr.clone()];
            config.dht.host = "127.0.0.1".to_owned();
            config.dht.port = 0;
            config.dht.firewalled = false;
            let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(&udx, config)
                .await
                .expect("testnet node");
            let port = timeout(Duration::from_secs(5), handle.local_port())
                .await
                .expect("testnet port timeout")
                .expect("testnet port");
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

    impl protomux::FrameRead for ChanRead {
        async fn read(&mut self) -> std::io::Result<Option<Bytes>> {
            Ok(self.0.recv().await)
        }
    }
    impl protomux::FrameWrite for ChanWrite {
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

fn wrap_ce(inner: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.buffer(inner);
    w.into_vec()
}

fn unwrap_ce(raw: Bytes) -> Vec<u8> {
    let mut r = Reader::new(raw);
    r.buffer().expect("ce buffer").to_vec()
}

fn make_png(width: u32, height: u32, payload_len: usize, salt: u8) -> Vec<u8> {
    let mut buf = vec![salt; payload_len.max(33)];
    buf[0..8].copy_from_slice(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    buf[8..12].copy_from_slice(&13u32.to_be_bytes());
    buf[12..16].copy_from_slice(b"IHDR");
    buf[16..20].copy_from_slice(&width.to_be_bytes());
    buf[20..24].copy_from_slice(&height.to_be_bytes());
    buf[24] = 8;
    buf[25] = 2;
    buf
}

fn sample_card(id: &str, title: &str, poster_hash: &str) -> MetaCard {
    MetaCard {
        id: id.to_owned(),
        kind: "movie".to_owned(),
        title: title.to_owned(),
        subtitle: "Sci-Fi".to_owned(),
        year: 1999,
        rating_x10: 87,
        genres: vec!["Sci-Fi".to_owned()],
        runtime_min: 136,
        thumb_hash: vec![5, 6, 7],
        poster_hash: poster_hash.to_owned(),
        backdrop_hash: String::new(),
        updated_at: 1_700_000_000_000,
    }
}

async fn until<F, Fut, T>(limit: Duration, label: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + limit;
    loop {
        if let Some(value) = f().await {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

#[test]
fn meta_peer_wire_codecs_roundtrip_and_bounds() {
    let req = encode_meta_req(42, KIND_CARD, "imdb:tt0133093");
    assert_eq!(peek_req_id(&req), Some(42));
    let dec_req = decode_meta_req(&req).expect("decode_meta_req");
    assert_eq!(dec_req.ver, META_QUERY_VER);
    assert_eq!(dec_req.req_id, 42);
    assert_eq!(dec_req.kind, KIND_CARD);
    assert_eq!(dec_req.key, "imdb:tt0133093");

    let art_req = encode_meta_req(43, KIND_ART, &"aa".repeat(32));
    assert_eq!(decode_meta_req(&art_req).expect("art req").kind, KIND_ART);

    // Reject oversized, truncated, wrong-version, and trailing-byte requests.
    assert!(decode_meta_req(&vec![META_QUERY_VER; MAX_REQ_BYTES + 1]).is_none());
    assert!(decode_meta_req(&req[..5]).is_none());
    let mut bad_ver = req.clone();
    bad_ver[0] = 99;
    assert!(decode_meta_req(&bad_ver).is_none());
    assert_eq!(peek_req_id(&bad_ver), None);
    let mut trailing = req.clone();
    trailing.push(0);
    assert!(decode_meta_req(&trailing).is_none());

    let res = MetaRes {
        ver: META_QUERY_VER,
        req_id: 77,
        status: STATUS_OK,
        mime: ART_MIME_PNG,
        width: 300,
        height: 450,
        payload: vec![1, 2, 3, 4, 5],
    };
    let enc_res = encode_meta_res(&res);
    let dec_res = decode_meta_res(&enc_res).expect("decode_meta_res");
    assert_eq!(dec_res, res);
    assert!(decode_meta_res(&enc_res[..8]).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_gatekeeper_meta_exchange_over_video_conn_and_layer1_override() {
    let testnet = LocalTestnet::start().await;
    let dir_seeder = tempfile::tempdir().expect("tempdir");
    let dir_client = tempfile::tempdir().expect("tempdir");

    let seeder = create_node(json!({
        "storage": dir_seeder.path(), "bootstrap": testnet.bootstrap, "worklet": false,
    }))
    .await
    .expect("seeder");
    let client = create_node(json!({
        "storage": dir_client.path(), "bootstrap": testnet.bootstrap, "worklet": true,
    }))
    .await
    .expect("client");

    // Seeder publishes a video and populates its own local metadata channel.
    seeder
        .publish(
            serde_json::from_value::<PutMeta>(json!({
                "id": "imdb:tt0133093",
                "title": "The Matrix"
            }))
            .expect("PutMeta"),
            NodeSource::bytes(vec![0x42u8; 16 * 1024]),
        )
        .await
        .expect("seeder publish");
    let seeder_video_chan = seeder.status_value().await.channel;

    let meta_ch = seeder
        .meta()
        .create_channel(Some("Seeder Meta"))
        .await
        .expect("seeder meta channel");
    let png = make_png(300, 450, 1024, 0x33);
    let stored_art = seeder
        .meta()
        .put_art(&meta_ch.key, &png, Some("image/png"), 300, 450)
        .await
        .expect("seeder put_art");
    seeder
        .meta()
        .put_card(
            &meta_ch.key,
            sample_card("imdb:tt0133093", "Peer Matrix", &stored_art.hash),
        )
        .await
        .expect("seeder put_card");
    seeder
        .meta()
        .put_detail(
            &meta_ch.key,
            MetaDetail {
                id: "imdb:tt0133093".to_owned(),
                synopsis: "Served over peartube/meta-query/v1.".to_owned(),
                cast: vec!["Laurence Fishburne".to_owned()],
                directors: Vec::new(),
                tags: Vec::new(),
                backdrop_hash: String::new(),
                items: Vec::new(),
                external_ids: Vec::new(),
                updated_at: 1_700_000_000_000,
            },
        )
        .await
        .expect("seeder put_detail");

    // Client follows ONLY seeder's video channel and has ZERO metaSources!
    assert!(client.meta().list_sources().is_empty());
    client
        .add_source(SourceSpec::Uri(seeder_video_chan), true)
        .await
        .expect("client follows video channel");
    until(
        Duration::from_secs(30),
        "client connects & syncs video",
        || async {
            let hits = client
                .search(Some("imdb:tt0133093"), SearchOptions::default())
                .await
                .ok()?;
            (!hits.is_empty() && !client.peer_connections().is_empty()).then_some(())
        },
    )
    .await;

    // Layer 3 zero-gatekeeper exchange over the existing video channel connection!
    let card = until(Duration::from_secs(20), "peer mesh card", || async {
        client.meta().get_card("imdb:tt0133093").await
    })
    .await;
    assert_eq!(card.card.title, "Peer Matrix");
    assert!(
        card.source.starts_with("peer:"),
        "expected peer:<prefix> source, got {}",
        card.source
    );
    assert!(client.meta().peer_stats().peer_hits >= 1);

    // Second card query hits the 5-minute peer-mesh LRU.
    let cached_card = client
        .meta()
        .get_card("imdb:tt0133093")
        .await
        .expect("lru card hit");
    assert_eq!(cached_card.card.title, "Peer Matrix");
    assert!(client.meta().peer_stats().cache_hits >= 1);

    // Detail + artwork also resolve over the same peer mesh connection.
    let detail = client
        .meta()
        .get_detail("imdb:tt0133093")
        .await
        .expect("peer mesh detail");
    assert_eq!(detail.detail.cast, vec!["Laurence Fishburne"]);

    let art = client
        .meta()
        .get_art(&stored_art.hash)
        .await
        .expect("peer mesh art");
    assert_eq!(art.bytes, png);
    assert_eq!(art.mime, "image/png");
    assert_eq!(art.width, 300);
    assert_eq!(art.height, 450);
    assert!(art.source.starts_with("peer:"));

    // Second get_art hits client's local flat disk cache.
    let art_again = client
        .meta()
        .get_art(&stored_art.hash)
        .await
        .expect("disk cached art");
    assert!(art_again.cached);
    assert_eq!(art_again.bytes, png);

    // Layer 1 local writable channel MUST immediately override the warm peer-mesh LRU!
    let local_ch = client
        .meta()
        .create_channel(Some("Client Local Override"))
        .await
        .expect("client local channel");
    client
        .meta()
        .put_card(
            &local_ch.key,
            sample_card("imdb:tt0133093", "Local Override Matrix", &stored_art.hash),
        )
        .await
        .expect("local override put_card");

    let overridden = client
        .meta()
        .get_card("imdb:tt0133093")
        .await
        .expect("local override card");
    assert_eq!(overridden.card.title, "Local Override Matrix");
    assert_eq!(overridden.source, local_ch.key);

    assert!(seeder.meta().peer_stats().requests_served >= 3);

    client.close().await.expect("close client");
    seeder.close().await.expect("close seeder");
}

struct MockHost {
    conns: Vec<ConnectionHandle>,
    allow: Arc<AtomicBool>,
    cards: HashMap<String, MetaCard>,
    art_cache: Arc<ArtDiskCache>,
}

impl MetaPeerHost for MockHost {
    fn peer_connections(&self) -> Vec<ConnectionHandle> {
        self.conns.clone()
    }

    fn allow_conn(&self, _mux: &Mux) -> bool {
        self.allow.load(Ordering::Acquire)
    }

    fn local_get_card(&self, id: String) -> BoxFuture<'static, Option<MetaCard>> {
        let card = self.cards.get(&id).cloned();
        Box::pin(async move { card })
    }

    fn local_get_detail(&self, _id: String) -> BoxFuture<'static, Option<MetaDetail>> {
        Box::pin(async { None })
    }

    fn local_get_art(&self, _hash: String) -> BoxFuture<'static, Option<LocalArt>> {
        Box::pin(async { None })
    }

    fn cache_art(&self, hash: &str, bytes: &[u8], mime_code: u8, width: u16, height: u16) {
        self.art_cache.put(hash, bytes, mime_code, width, height);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_peer_tampered_art_rejected_and_honest_peer_succeeds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = ArtDiskCache::open(dir.path().join("meta-art-cache"), 1024 * 1024);

    let good_png = make_png(240, 360, 512, 0x66);
    let expected_hash = art_hash_hex(&good_png).expect("hash");
    let mut bad_png = good_png.clone();
    bad_png[200] ^= 0xff;

    let (client_bad_mux, hostile_mux) = memory_mux_pair([1u8; 32], [2u8; 32]);
    let (client_good_mux, honest_mux) = memory_mux_pair([1u8; 32], [3u8; 32]);

    // Hostile peer responds immediately with tampered artwork bytes.
    let bad_payload = bad_png.clone();
    let hostile_task = tokio::spawn(async move {
        let mut pairs = hostile_mux.pair(META_QUERY_PROTOCOL, None);
        hostile_mux.ready();
        if let Some(req) = pairs.recv().await {
            let mut ch = hostile_mux
                .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
                .expect("open hostile");
            drop(req);
            while let Some(ev) = ch.recv().await {
                if let Event::Message(msg) = ev
                    && msg.kind == 0
                    && let Some(decoded) = decode_meta_req(&unwrap_ce(msg.data))
                {
                    let res = encode_meta_res(&MetaRes {
                        ver: META_QUERY_VER,
                        req_id: decoded.req_id,
                        status: STATUS_OK,
                        mime: ART_MIME_PNG,
                        width: 240,
                        height: 360,
                        payload: bad_payload.clone(),
                    });
                    ch.send_raw(1, &wrap_ce(&res));
                }
            }
        }
    });

    // Honest peer responds after a short delay with valid artwork bytes.
    let good_payload = good_png.clone();
    let honest_task = tokio::spawn(async move {
        let mut pairs = honest_mux.pair(META_QUERY_PROTOCOL, None);
        honest_mux.ready();
        if let Some(req) = pairs.recv().await {
            let mut ch = honest_mux
                .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
                .expect("open honest");
            drop(req);
            while let Some(ev) = ch.recv().await {
                if let Event::Message(msg) = ev
                    && msg.kind == 0
                    && let Some(decoded) = decode_meta_req(&unwrap_ce(msg.data))
                {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    let res = encode_meta_res(&MetaRes {
                        ver: META_QUERY_VER,
                        req_id: decoded.req_id,
                        status: STATUS_OK,
                        mime: ART_MIME_PNG,
                        width: 240,
                        height: 360,
                        payload: good_payload.clone(),
                    });
                    ch.send_raw(1, &wrap_ce(&res));
                }
            }
        }
    });

    client_bad_mux.ready();
    client_good_mux.ready();
    let conn_bad = ConnectionHandle::for_integration_test([2u8; 32], client_bad_mux.clone());
    let conn_good = ConnectionHandle::for_integration_test([3u8; 32], client_good_mux.clone());

    let host = Arc::new(MockHost {
        conns: vec![conn_bad, conn_good],
        allow: Arc::new(AtomicBool::new(true)),
        cards: HashMap::new(),
        art_cache: Arc::clone(&cache),
    });
    let mesh = MetaPeerMesh::new(host);

    let resolved = timeout(Duration::from_secs(10), mesh.query_art(&expected_hash))
        .await
        .expect("query_art timeout")
        .expect("honest peer fallback succeeds");
    assert_eq!(resolved.bytes, good_png);
    assert_eq!(resolved.mime, "image/png");
    assert_eq!(resolved.width, 240);
    assert_eq!(resolved.height, 360);
    assert!(
        mesh.stats().rejected_corrupt >= 1,
        "tampered artwork from hostile peer must increment rejected_corrupt"
    );
    assert!(
        cache.get(&expected_hash).is_some(),
        "verified honest artwork must be persisted in ArtDiskCache"
    );

    mesh.close();
    hostile_task.abort();
    honest_task.abort();
    client_bad_mux.destroy();
    client_good_mux.destroy();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_topic_exclusion_and_rate_limit_busy_bad_resilience() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = ArtDiskCache::open(dir.path().join("meta-art-cache"), 1024 * 1024);

    // 1. Search-only connection (allow_conn = false) MUST refuse peartube/meta-query/v1 opens.
    let (srv_search_mux, cli_search_mux) = memory_mux_pair([10u8; 32], [11u8; 32]);
    let search_host = Arc::new(MockHost {
        conns: vec![],
        allow: Arc::new(AtomicBool::new(false)),
        cards: HashMap::new(),
        art_cache: Arc::clone(&cache),
    });
    let search_mesh = MetaPeerMesh::new(search_host);
    search_mesh.pair_mux(srv_search_mux.clone(), "0b".repeat(32));
    srv_search_mux.ready();
    cli_search_mux.ready();
    assert_eq!(search_mesh.stats().peers, 0);

    let mut refused_ch = cli_search_mux
        .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
        .expect("open probe");
    let opened = timeout(Duration::from_millis(500), refused_ch.opened())
        .await
        .expect("refused open resolves");
    assert!(
        opened.is_none(),
        "search-only connection must refuse peartube/meta-query/v1 channel opens"
    );
    search_mesh.close();
    srv_search_mux.destroy();
    cli_search_mux.destroy();

    // 2. Allowed connection: bad payload -> STATUS_BAD, >30 reqs/10s -> STATUS_BUSY without crashing.
    let (srv_mux, cli_mux) = memory_mux_pair([20u8; 32], [21u8; 32]);
    let mut cards = HashMap::new();
    cards.insert(
        "imdb:tt0133093".to_owned(),
        sample_card("imdb:tt0133093", "Rate Test", ""),
    );
    let allow_host = Arc::new(MockHost {
        conns: vec![],
        allow: Arc::new(AtomicBool::new(true)),
        cards,
        art_cache: cache,
    });
    let srv_mesh = MetaPeerMesh::new(allow_host);
    srv_mesh.pair_mux(srv_mux.clone(), "15".repeat(32));
    srv_mux.ready();
    cli_mux.ready();
    assert_eq!(srv_mesh.stats().peers, 1);

    let mut ch = cli_mux
        .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
        .expect("open allowed");
    let hand = timeout(Duration::from_secs(5), ch.opened())
        .await
        .expect("opened timeout");
    assert!(hand.is_some());

    // Malformed request body with valid header + req_id = 9001 -> STATUS_BAD.
    let mut bad_buf = vec![META_QUERY_VER];
    bad_buf.extend_from_slice(&9001u32.to_le_bytes());
    bad_buf.push(KIND_CARD);
    bad_buf.push(0xfe); // truncated/invalid utf8 length
    ch.send_raw(0, &wrap_ce(&bad_buf));

    let bad_ev = timeout(Duration::from_secs(5), ch.recv())
        .await
        .expect("bad reply timeout")
        .expect("bad reply event");
    let Event::Message(bad_msg) = bad_ev else {
        panic!("expected Message for STATUS_BAD");
    };
    let bad_res = decode_meta_res(&unwrap_ce(bad_msg.data)).expect("decode bad_res");
    assert_eq!(bad_res.req_id, 9001);
    assert_eq!(bad_res.status, STATUS_BAD);

    // Send 32 more valid requests (total 33 in 10s window, limit is 30): later ones MUST return STATUS_BUSY.
    let expected_card_bytes =
        encode_card(&sample_card("imdb:tt0133093", "Rate Test", "")).expect("encode_card");
    let mut ok_count = 0usize;
    let mut busy_count = 0usize;
    for req_id in 1u32..=32 {
        let req = encode_meta_req(req_id, KIND_CARD, "imdb:tt0133093");
        ch.send_raw(0, &wrap_ce(&req));
    }
    for _ in 0..32 {
        let ev = timeout(Duration::from_secs(5), ch.recv())
            .await
            .expect("rate reply timeout")
            .expect("rate reply event");
        let Event::Message(msg) = ev else {
            panic!("expected Message");
        };
        let res = decode_meta_res(&unwrap_ce(msg.data)).expect("decode res");
        match res.status {
            STATUS_OK => {
                assert_eq!(res.payload, expected_card_bytes);
                ok_count += 1;
            }
            STATUS_BUSY => busy_count += 1,
            other => panic!("unexpected status {other}"),
        }
    }
    assert_eq!(
        ok_count, 29,
        "first 29 valid reqs (plus 1 bad = 30) succeed"
    );
    assert_eq!(busy_count, 3, "requests 31..33 must return STATUS_BUSY");
    assert!(
        !srv_mux.is_destroyed(),
        "rate limit and bad frames must never crash or close the mux"
    );

    let _ = KIND_DETAIL;
    srv_mesh.close();
    srv_mux.destroy();
    cli_mux.destroy();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_cache_cards_and_art_served_to_connected_peers_without_meta_channel() {
    let testnet = LocalTestnet::start().await;
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");

    let node_a = create_node(json!({
        "storage": dir_a.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("node_a");
    let node_b = create_node(json!({
        "storage": dir_b.path(), "bootstrap": testnet.bootstrap, "worklet": true,
    }))
    .await
    .expect("node_b");

    // Node A publishes a video channel (no metadata channels at all) and writes a poster/card
    // to its local write-through cache.
    node_a
        .publish(
            serde_json::from_value::<PutMeta>(json!({
                "id": "imdb:tt0468569",
                "title": "The Dark Knight"
            }))
            .expect("PutMeta"),
            NodeSource::bytes(vec![0x55u8; 8 * 1024]),
        )
        .await
        .expect("node_a publish");
    let chan_a = node_a.status_value().await.channel;

    let png = make_png(240, 360, 1024, 0x77);
    let cached = node_a
        .meta()
        .cache_local(peartube_native::node::meta_helpers::CacheLocalMetaInput {
            id: "tt0468569".to_owned(),
            kind: Some("movie".to_owned()),
            title: Some("The Dark Knight".to_owned()),
            year: Some(2008),
            rating_x10: Some(90),
            poster_bytes: Some(png.clone()),
            ..Default::default()
        })
        .expect("cache_local");
    assert_eq!(cached.id, "imdb:tt0468569");
    assert!(node_a.meta().list_sources().is_empty());

    // Node B follows ONLY Node A's video channel (zero metaSources on both peers).
    node_b
        .add_source(SourceSpec::Uri(chan_a), true)
        .await
        .expect("node_b follow");
    until(
        Duration::from_secs(30),
        "node_b connects to node_a",
        || async { (!node_b.peer_connections().is_empty()).then_some(()) },
    )
    .await;

    let peer_card = until(
        Duration::from_secs(15),
        "node_b resolves local-cache card over peartube/meta-query/v1",
        || async { node_b.meta().get_card("imdb:tt0468569").await },
    )
    .await;
    assert_eq!(peer_card.card.title, "The Dark Knight");
    assert_eq!(peer_card.card.poster_hash, cached.poster_hash);

    let peer_art = node_b
        .meta()
        .get_art(&cached.poster_hash)
        .await
        .expect("node_b resolves BLAKE2b-verified poster art over P2P");
    assert_eq!(peer_art.bytes, png);

    let _ = node_b.close().await;
    let _ = node_a.close().await;
    drop(testnet);
}
