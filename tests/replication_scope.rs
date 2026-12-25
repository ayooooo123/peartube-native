//! PR #634 integration tests: single-Corestore scoped replication isolation, strict global-search
//! isolation + upgrade-on-follow, `meta:*` scope isolation, and ACL/epoch/deletion-purge contracts.

use std::collections::HashSet;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use peartube_native::node::Node;
use peartube_native::node::api::{OpenUri, PutMeta, SearchOptions, SourceSpec};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::network::content_bucket_topic;
use peartube_native::node::replication::ScopedReplication;
use protomux::{ChannelOptions, Mux, StreamInfo};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
        let port0 = tokio::time::timeout(Duration::from_secs(5), handle0.local_port())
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
            let port = tokio::time::timeout(Duration::from_secs(5), handle.local_port())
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

fn parse_hex32(text: &str) -> [u8; 32] {
    assert_eq!(text.len(), 64);
    let mut out = [0u8; 32];
    for (idx, byte) in out.iter_mut().enumerate() {
        let pair = text.get(idx * 2..idx * 2 + 2).expect("hex pair");
        *byte = u8::from_str_radix(pair, 16).expect("hex");
    }
    out
}

fn disc_of_hex(key_hex: &str) -> [u8; 32] {
    hypercore::crypto::discovery_key(&parse_hex32(key_hex))
}

fn put_meta(id: &str, title: &str) -> PutMeta {
    serde_json::from_value(json!({ "id": id, "title": title })).expect("PutMeta")
}

async fn until<F, Fut, T>(timeout: Duration, label: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = f().await {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

/// Probes whether the remote side accepts a `hypercore/alpha` channel for `disc` on `mux`.
async fn remote_accepts_alpha(mux: &Mux, disc: [u8; 32], wait: Duration) -> bool {
    let mut opts = ChannelOptions::new("hypercore/alpha");
    opts.id = Some(&disc);
    let Some(mut ch) = mux.open_channel(opts) else {
        return true;
    };
    let accepted = matches!(tokio::time::timeout(wait, ch.opened()).await, Ok(Some(_)));
    ch.close();
    accepted
}

/// Minimal HTTP GET against a loopback `stream_url`.
async fn http_get_bytes(url: &str) -> Vec<u8> {
    let rest = url.strip_prefix("http://").expect("http url");
    let (host_port, path) = rest.split_once('/').expect("url path");
    let mut stream = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(host_port),
    )
    .await
    .expect("connect timeout")
    .expect("connect");
    let req = format!("GET /{path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
    tokio::time::timeout(Duration::from_secs(10), stream.write_all(req.as_bytes()))
        .await
        .expect("write timeout")
        .expect("write");
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), stream.read_to_end(&mut raw))
        .await
        .expect("read timeout")
        .expect("read");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http headers");
    raw[split + 4..].to_vec()
}

/// In-memory framed Protomux pair for deterministic unit-level scope isolation proofs.
fn memory_mux_pair() -> (Mux, Mux) {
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
            handshake_hash: Some([7u8; 64]),
            remote_public_key: Some([2u8; 32]),
        },
    );
    let b = Mux::new(
        ChanRead(rx_b),
        ChanWrite(tx_b),
        StreamInfo {
            is_initiator: false,
            handshake_hash: Some([7u8; 64]),
            remote_public_key: Some([1u8; 32]),
        },
    );
    (a, b)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_scope_is_strictly_isolated_from_video_channel_scopes() {
    let dir_host = tempfile::tempdir().expect("tempdir");
    let dir_meta_peer = tempfile::tempdir().expect("tempdir");
    let dir_video_peer = tempfile::tempdir().expect("tempdir");

    let host_store = Corestore::open(dir_host.path()).expect("host store");
    let closing = Arc::new(AtomicBool::new(false));
    let host_rep = ScopedReplication::new(host_store.clone(), closing.clone());

    let video_core = host_store
        .get(StoreGetOptions::name("video-channel-core"))
        .await
        .expect("video core");
    video_core
        .core()
        .append(&[b"video-payload-block".to_vec()])
        .await
        .expect("append video");
    let video_key = *video_core.key();
    let video_disc = *video_core.discovery_key();

    let video_blob_core = host_store
        .get(StoreGetOptions::name("video-blob-core"))
        .await
        .expect("video blob core");
    video_blob_core
        .core()
        .append(&[b"video-blob-bytes".to_vec()])
        .await
        .expect("append video blob");
    let video_blob_disc = *video_blob_core.discovery_key();

    let meta_core = host_store
        .get(StoreGetOptions::name("meta-channel-core"))
        .await
        .expect("meta core");
    meta_core
        .core()
        .append(&[b"meta-payload-block".to_vec()])
        .await
        .expect("append meta");
    let meta_key = *meta_core.key();
    let meta_disc = *meta_core.discovery_key();

    let meta_shard_core = host_store
        .get(StoreGetOptions::name("meta-artwork-shard"))
        .await
        .expect("meta shard");
    meta_shard_core
        .core()
        .append(&[b"meta-shard-bytes".to_vec()])
        .await
        .expect("append meta shard");
    let meta_shard_disc = *meta_shard_core.discovery_key();

    let video_scope = "channel:video-test";
    let meta_scope = "meta:meta-test";
    host_rep.register_topic(video_disc, video_scope);
    host_rep.register_scope(video_scope, &[video_disc, video_blob_disc]);
    host_rep.register_topic(meta_disc, meta_scope);
    host_rep.register_scope(meta_scope, &[meta_disc, meta_shard_disc]);

    // 1. Video peer connects ONLY on the video channel topic.
    let (host_v_mux, peer_v_mux) = memory_mux_pair();
    let peer_v_seen = Arc::new(Mutex::new(HashSet::<[u8; 32]>::new()));
    {
        let mut pairs = peer_v_mux.pair("hypercore/alpha", None);
        let seen = peer_v_seen.clone();
        tokio::spawn(async move {
            while let Ok(Some(req)) =
                tokio::time::timeout(Duration::from_secs(10), pairs.recv()).await
            {
                if let Some(id) = req.id.as_deref()
                    && let Ok(disc) = <[u8; 32]>::try_from(id)
                {
                    seen.lock().unwrap().insert(disc);
                }
            }
        });
    }
    host_rep.replicate_conn(&host_v_mux, &[video_disc]);
    host_v_mux.ready();
    peer_v_mux.ready();
    until(Duration::from_secs(5), "video peer sees video core", || {
        let seen = peer_v_seen.clone();
        async move { seen.lock().unwrap().contains(&video_disc).then_some(()) }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !peer_v_seen.lock().unwrap().contains(&meta_disc),
        "meta core discoveryKey must NEVER leak to a video-only peer"
    );
    assert!(
        !peer_v_seen.lock().unwrap().contains(&meta_shard_disc),
        "meta shard discoveryKey must NEVER leak to a video-only peer"
    );
    assert!(
        !remote_accepts_alpha(&peer_v_mux, meta_shard_disc, Duration::from_millis(350)).await,
        "host must refuse hostile meta shard probe on a video-only connection"
    );

    // 2. Meta peer connects ONLY on the meta topic and actually reads the meta block.
    let meta_peer_store = Corestore::open(dir_meta_peer.path()).expect("meta peer store");
    let peer_m_rep = ScopedReplication::new(meta_peer_store.clone(), closing.clone());
    peer_m_rep.register_topic(meta_disc, meta_scope);
    peer_m_rep.register_scope(meta_scope, &[meta_disc, meta_shard_disc]);
    let peer_m_core = meta_peer_store
        .get(StoreGetOptions::key(meta_key))
        .await
        .expect("peer meta core");
    peer_m_rep.register_core(peer_m_core.core(), meta_scope);

    let (host_m_mux, peer_m_mux) = memory_mux_pair();
    host_rep.replicate_conn(&host_m_mux, &[meta_disc]);
    peer_m_rep.replicate_conn(&peer_m_mux, &[meta_disc]);
    host_m_mux.ready();
    peer_m_mux.ready();

    let synced = tokio::time::timeout(
        Duration::from_secs(5),
        peer_m_core.get(0, hypercore::GetOptions::default()),
    )
    .await
    .expect("meta block timeout")
    .expect("meta block read")
    .expect("meta block present");
    assert_eq!(synced.as_ref(), b"meta-payload-block");
    assert!(
        !peer_m_mux.is_opened("hypercore/alpha", Some(&video_disc)),
        "video core must NEVER leak to a meta-only peer"
    );
    assert!(
        !peer_m_mux.is_opened("hypercore/alpha", Some(&video_blob_disc)),
        "video blob core must NEVER leak to a meta-only peer"
    );
    assert!(
        !remote_accepts_alpha(&peer_m_mux, video_blob_disc, Duration::from_millis(350)).await,
        "host must refuse hostile video blob probe on a strict meta-only connection"
    );

    // 3. Unregistering meta scope stops future admission on scoped connections.
    host_rep.unregister_scope(meta_scope);
    let (host_v2_mux, peer_v2_mux) = memory_mux_pair();
    let _video_peer_store = Corestore::open(dir_video_peer.path()).expect("video peer store");
    host_rep.replicate_conn(&host_v2_mux, &[video_disc]);
    host_v2_mux.ready();
    peer_v2_mux.ready();
    assert!(
        !remote_accepts_alpha(&peer_v2_mux, meta_disc, Duration::from_millis(300)).await,
        "unregistered meta scope must not admit cores"
    );
    let _ = video_key;

    host_v_mux.destroy();
    peer_v_mux.destroy();
    host_m_mux.destroy();
    peer_m_mux.destroy();
    host_v2_mux.destroy();
    peer_v2_mux.destroy();
    host_rep.close();
    peer_m_rep.close();
    video_core.close();
    video_blob_core.close();
    meta_core.close();
    meta_shard_core.close();
    peer_m_core.close();
    host_store.close().await;
    meta_peer_store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_corestore_scoped_replication_isolates_channels_and_late_blobs() {
    let testnet = LocalTestnet::start().await;
    let dir_ch2 = tempfile::tempdir().expect("tempdir");
    let dir_a = tempfile::tempdir().expect("tempdir");
    let dir_b = tempfile::tempdir().expect("tempdir");

    let ch2_owner = create_node(json!({
        "storage": dir_ch2.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("ch2_owner");
    let node_a = create_node(json!({
        "storage": dir_a.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("node_a");

    let ch1_bytes = vec![0xA5u8; 64 * 1024 + 13];
    let ch1_pub = node_a
        .publish(
            put_meta("imdb:tt0133093", "Channel 1 Movie"),
            NodeSource::bytes(ch1_bytes.clone()),
        )
        .await
        .expect("publish ch1");
    let ch2_bytes = vec![0x5Au8; 64 * 1024 + 29];
    let ch2_pub = ch2_owner
        .publish(
            put_meta("imdb:tt0903747", "Channel 2 Secret"),
            NodeSource::bytes(ch2_bytes),
        )
        .await
        .expect("publish ch2");

    let ch1_key = node_a.status_value().await.channel;
    let ch2_key = ch2_owner.status_value().await.channel;
    let ch2_disc = disc_of_hex(&ch2_key);
    let ch2_blob_disc = disc_of_hex(&ch2_pub.announce.blobs);

    node_a
        .add_source(SourceSpec::Uri(ch2_key.clone()), true)
        .await
        .expect("node_a follows ch2");
    until(Duration::from_secs(30), "node_a syncs ch2", || async {
        let hits = node_a
            .search(Some("imdb:tt0903747"), SearchOptions::default())
            .await
            .ok()?;
        (hits.len() == 1).then_some(())
    })
    .await;
    // Open Channel 2's remote video core so it is actively open in node_a's single Corestore.
    let _ch2_active = node_a
        .blob_core(&ch2_pub.announce.blobs)
        .await
        .expect("ch2 blob");

    // Peer B follows ONLY Channel 1.
    let peer_b = create_node(json!({
        "storage": dir_b.path(), "bootstrap": testnet.bootstrap, "tracker": ch1_key,
    }))
    .await
    .expect("peer_b");

    let hit = until(Duration::from_secs(30), "peer_b syncs ch1", || async {
        let hits = peer_b
            .search(Some("imdb:tt0133093"), SearchOptions::default())
            .await
            .ok()?;
        hits.into_iter().next()
    })
    .await;
    assert_eq!(hit.sha256, ch1_pub.announce.sha256);
    let streamed = http_get_bytes(&hit.stream_url).await;
    assert_eq!(streamed, ch1_bytes, "peer_b streams Channel 1 cleanly");

    // Open a late Channel 2 video core AFTER Peer B is already connected.
    let ch2_pub2 = ch2_owner
        .publish(
            put_meta("imdb:tt0903748", "Channel 2 Late"),
            NodeSource::bytes(vec![0x7Eu8; 32 * 1024]),
        )
        .await
        .expect("publish ch2 late");
    let ch2_blob2_disc = disc_of_hex(&ch2_pub2.announce.blobs);
    until(Duration::from_secs(30), "node_a syncs ch2 late", || async {
        let hits = node_a
            .search(Some("imdb:tt0903748"), SearchOptions::default())
            .await
            .ok()?;
        (hits.len() == 1).then_some(())
    })
    .await;
    let _ch2_late = node_a
        .blob_core(&ch2_pub2.announce.blobs)
        .await
        .expect("ch2 late blob");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let conns = peer_b.peer_connections();
    assert!(
        !conns.is_empty(),
        "peer_b has an active connection to node_a"
    );
    for conn in &conns {
        let mux = conn.mux();
        assert!(
            !mux.is_opened("hypercore/alpha", Some(&ch2_disc)),
            "Channel 2 discoveryKey must NOT leak over hypercore/alpha"
        );
        assert!(
            !mux.is_opened("wakeup", Some(&ch2_disc)),
            "Channel 2 discoveryKey must NOT leak over wakeup"
        );
        assert!(
            !mux.is_opened("hypercore/alpha", Some(&ch2_blob_disc)),
            "Channel 2 active video core must NOT leak"
        );
        assert!(
            !mux.is_opened("hypercore/alpha", Some(&ch2_blob2_disc)),
            "Channel 2 late video core must NOT broadcast to Channel 1 peer"
        );
    }

    peer_b.close().await.expect("close peer_b");
    node_a.close().await.expect("close node_a");
    ch2_owner.close().await.expect("close ch2_owner");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn global_search_connection_is_strictly_isolated_and_upgrades_on_follow() {
    let testnet = LocalTestnet::start().await;
    let dir_relay = tempfile::tempdir().expect("tempdir");
    let dir_searcher = tempfile::tempdir().expect("tempdir");

    let relay = create_node(json!({
        "storage": dir_relay.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("relay");
    let searcher = create_node(json!({
        "storage": dir_searcher.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("searcher");

    let pub_bytes = vec![0x33u8; 48 * 1024 + 5];
    let priv_bytes = vec![0x77u8; 48 * 1024 + 11];
    let pub_entry = relay
        .publish(
            put_meta("imdb:tt0111161", "Public Search Film"),
            NodeSource::bytes(pub_bytes.clone()),
        )
        .await
        .expect("publish public");
    let priv_entry = relay
        .publish(
            put_meta("imdb:tt0999999", "Hidden NonMedia File"),
            NodeSource::bytes(priv_bytes),
        )
        .await
        .expect("publish hidden");

    let relay_channel = relay.status_value().await.channel;
    let relay_chan_disc = disc_of_hex(&relay_channel);
    let priv_disc = disc_of_hex(&priv_entry.announce.blobs);
    let allowed_key = format!("{}:0", pub_entry.announce.blobs);
    relay.serve_search(Some(Arc::new(move |key: &str| key == allowed_key)));
    tokio::time::sleep(Duration::from_millis(200)).await;
    relay.net().flush(Duration::from_secs(3)).await;

    let hit = until(Duration::from_secs(30), "global search hit", || async {
        let out = searcher
            .search_global("Public Search Film", None, 10)
            .await
            .ok()?;
        out.into_iter().next()
    })
    .await;
    assert_eq!(
        hit["sha256"].as_str(),
        Some(pub_entry.announce.sha256.as_str())
    );

    let relay_peer_key = relay.peer_key();
    let search_conn = searcher
        .peer_connections()
        .into_iter()
        .find(|c| c.remote_public_key() == relay_peer_key)
        .expect("searcher connected to relay");
    let mux = search_conn.mux();
    assert!(
        !mux.is_opened("hypercore/alpha", Some(&relay_chan_disc)),
        "relay channel core must NOT leak onto a global search connection"
    );
    assert!(
        !mux.is_opened("wakeup", Some(&relay_chan_disc)),
        "relay channel wakeup must NOT leak onto a global search connection"
    );
    assert!(
        !mux.is_opened("hypercore/alpha", Some(&priv_disc)),
        "unoffered file must NOT leak onto a global search connection"
    );
    assert!(
        !remote_accepts_alpha(mux, priv_disc, Duration::from_millis(500)).await,
        "relay must refuse unoffered core probe on strict search connection"
    );

    // Offered search hit streams cleanly over the same connection.
    let magnet = hit["magnetUrl"].as_str().expect("magnetUrl");
    let OpenUri::Watch { entry } = searcher.open_uri(magnet, false).await.expect("open watch")
    else {
        panic!("expected watch uri");
    };
    let body = http_get_bytes(&entry.stream_url).await;
    assert_eq!(body, pub_bytes, "offered global-search hit streams cleanly");

    // Streaming the offered hit must NOT transitively unlock the relay's channel or sibling files.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!mux.is_opened("hypercore/alpha", Some(&relay_chan_disc)));
    assert!(!mux.is_opened("wakeup", Some(&relay_chan_disc)));
    assert!(
        !remote_accepts_alpha(mux, priv_disc, Duration::from_millis(400)).await,
        "opening one offered video must NOT unlock sibling unoffered cores"
    );

    // Upgrading the strict search connection by following the relay's channel syncs cleanly.
    searcher
        .add_source(SourceSpec::Uri(relay_channel), true)
        .await
        .expect("follow relay");
    until(
        Duration::from_secs(30),
        "searcher upgrades strict search conn after following relay channel",
        || async {
            let hits = searcher
                .search(Some("imdb:tt0999999"), SearchOptions::default())
                .await
                .ok()?;
            (hits.len() == 1).then_some(())
        },
    )
    .await;

    searcher.close().await.expect("close searcher");
    relay.close().await.expect("close relay");
}

/// The swarm keeps a topic for a peer only when its lookup finds the peer before any connection
/// to it exists. Here the viewer's one lookup of the bucket ends before the seeder announces it,
/// and only the viewer's explicit dial connects them, so no swarm match names the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_peer_gets_the_scope_of_a_topic_that_it_announced_after_the_lookup() {
    let testnet = LocalTestnet::start().await;
    let dir_viewer = tempfile::tempdir().expect("tempdir");
    let dir_seeder = tempfile::tempdir().expect("tempdir");
    let viewer = create_node(json!({
        "storage": dir_viewer.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("viewer");
    let seeder = create_node(json!({
        "storage": dir_seeder.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("seeder");
    let sha = "ab".repeat(32);
    let topic = content_bucket_topic(&sha).expect("bucket topic");
    let seeder_key = seeder.peer_key();

    // The viewer looks the bucket up and also announces it, so that the DHT shows when its join
    // ran. The flush then waits for that lookup, which finds nobody.
    assert!(viewer.net().join_content_bucket(&sha, true, true));
    let viewer_pub = parse_hex32(&viewer.peer_key());
    until(
        Duration::from_secs(20),
        "the viewer's announcement of the bucket",
        || announces(&seeder, topic, viewer_pub),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(20), viewer.net().swarm().flush())
        .await
        .expect("the viewer's lookup ends")
        .expect("viewer flush");
    // The seeder only announces the bucket, so it never looks it up and never finds the viewer.
    assert!(seeder.net().join_content_bucket(&sha, true, false));
    let seeder_pub = parse_hex32(&seeder_key);
    until(
        Duration::from_secs(20),
        "the seeder's announcement of the bucket",
        || announces(&viewer, topic, seeder_pub),
    )
    .await;

    viewer.join_peer(&seeder_key, false).await;
    let conn = until(
        Duration::from_secs(20),
        "the bucket scope on the viewer's explicit connection",
        || async {
            let conn = viewer
                .net()
                .connections()
                .into_iter()
                .find(|conn| conn.remote_public_key() == seeder_key)?;
            viewer
                .replication()
                .conn_has_scope(conn.mux(), "bucket:ab")
                .then_some(conn)
        },
    )
    .await;
    assert!(
        conn.has_topic(&topic),
        "the explicit connection records the bucket topic, as `peerInfo.topics` would"
    );

    viewer.close().await.expect("close viewer");
    seeder.close().await.expect("close seeder");
}

/// Whether a DHT lookup from `node` finds `peer` announcing `topic`. The lookup is the DHT's, not
/// the swarm's, so the swarm never dials what it finds.
async fn announces(node: &CoreNode, topic: [u8; 32], peer: [u8; 32]) -> Option<()> {
    let found = tokio::time::timeout(Duration::from_secs(5), node.net().dht().lookup(topic))
        .await
        .ok()?
        .ok()?;
    found
        .iter()
        .any(|result| result.peers.iter().any(|record| record.public_key == peer))
        .then_some(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acl_indexer_revoke_epoch_and_diff_sync_purge_deletions() {
    let testnet = LocalTestnet::start().await;
    let dir_owner = tempfile::tempdir().expect("tempdir");
    let dir_writer = tempfile::tempdir().expect("tempdir");
    let dir_follower = tempfile::tempdir().expect("tempdir");

    let owner: Arc<CoreNode> = create_node(json!({
        "storage": dir_owner.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("owner");
    let channel_key = owner.status_value().await.channel;

    let writer: Arc<CoreNode> = create_node(json!({
        "storage": dir_writer.path(), "bootstrap": testnet.bootstrap, "tracker": channel_key,
    }))
    .await
    .expect("writer");
    let follower: Arc<CoreNode> = create_node(json!({
        "storage": dir_follower.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("follower");

    let writer_hex = writer.status_value().await.writer;
    let grant = owner
        .grant_writer_with_options(&writer_hex, "writer", "guest", true)
        .await
        .expect("grant writer");
    assert_eq!(
        grant.indexer,
        Some(false),
        "non-owner writer must never be promoted to Autobase indexer"
    );

    let owner_pub = owner
        .publish(
            put_meta("imdb:tt0000500", "Owner Kept"),
            NodeSource::bytes(vec![1u8; 512]),
        )
        .await
        .expect("owner publish");
    let doomed_pub = owner
        .publish(
            put_meta("imdb:tt0000501", "To Be Deleted"),
            NodeSource::bytes(vec![2u8; 512]),
        )
        .await
        .expect("doomed publish");

    // Follower syncs both entries.
    follower
        .add_source(SourceSpec::Uri(channel_key.clone()), true)
        .await
        .expect("follow owner");
    until(
        Duration::from_secs(30),
        "follower syncs both titles",
        || async {
            let all = follower.search(None, SearchOptions::default()).await.ok()?;
            (all.len() == 2).then_some(())
        },
    )
    .await;

    // Owner deletes `doomed_pub`; follower must purge it cleanly with zero zombies across refresh & hibernation!
    owner.remove(&doomed_pub.key).await.expect("remove doomed");
    until(
        Duration::from_secs(30),
        "follower purges deleted title",
        || async {
            let all = follower.search(None, SearchOptions::default()).await.ok()?;
            (all.len() == 1 && all[0].id == "imdb:tt0000500").then_some(())
        },
    )
    .await;

    // Revoke writer with rotateEpoch: true -> epoch advances 1 -> 2 and returns access URI.
    assert_eq!(owner.identity(false).await.expect("id").epoch, 1);
    let rev = owner
        .revoke_writer_with_options(&writer_hex, true, true)
        .await
        .expect("revoke with rotateEpoch");
    assert!(rev.revoked);
    assert_eq!(rev.rotate_epoch, Some(true));
    assert_eq!(rev.epoch, Some(2));
    assert!(
        rev.access_uri
            .as_deref()
            .is_some_and(|uri| uri.starts_with(&format!("peartube://access/{channel_key}:2:"))),
        "revoke with rotateEpoch returns rotated epoch access URI"
    );
    assert_eq!(owner.identity(false).await.expect("id2").epoch, 2);
    assert_eq!(owner_pub.announce.id, "imdb:tt0000500");

    follower.close().await.expect("close follower");
    writer.close().await.expect("close writer");
    owner.close().await.expect("close owner");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paired_owner_renames_and_cannot_revoke_founder() {
    let testnet = LocalTestnet::start().await;
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let dir_c = tempfile::tempdir().expect("tempdir c");

    let a: Arc<CoreNode> = create_node(json!({
        "storage": dir_a.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("node a");
    let channel_key = a.status_value().await.channel;

    let b: Arc<CoreNode> = create_node(json!({
        "storage": dir_b.path(), "bootstrap": testnet.bootstrap, "tracker": channel_key,
    }))
    .await
    .expect("node b");
    let b_writer = b.status_value().await.writer;

    // Last-owner and self-removal guards.
    let self_err = a.revoke_writer(&channel_key, false).await.unwrap_err();
    assert!(self_err.to_string().contains("from itself"));

    // Grant B as equal owner indexer.
    a.grant_writer_with_options(&b_writer, "owner", "Phone", true)
        .await
        .expect("grant b owner");
    until(Duration::from_secs(30), "b becomes writable", || async {
        b.status_value().await.writable.then_some(())
    })
    .await;

    // B renames A and itself.
    let renamed = b
        .rename_writer(&channel_key, "Living Room Mac")
        .await
        .expect("rename a");
    assert!(renamed.renamed);
    assert_eq!(renamed.name, "Living Room Mac");
    let id_b = b.identity(false).await.expect("id b");
    assert_eq!(
        id_b.writers
            .iter()
            .find(|w| w.key == channel_key)
            .map(|w| w.alias.as_str()),
        Some("Living Room Mac")
    );

    // C may post but is not an owner. The channel has a second owner, B, so the last-owner guard passes.
    let c: Arc<CoreNode> = create_node(json!({
        "storage": dir_c.path(), "bootstrap": testnet.bootstrap, "tracker": channel_key,
    }))
    .await
    .expect("node c");
    let c_writer = c.status_value().await.writer;
    a.grant_writer_with_options(&c_writer, "writer", "Tablet", false)
        .await
        .expect("grant c writer");
    until(Duration::from_secs(30), "c lists every writer", || async {
        let id = c.identity(false).await.ok()?;
        (id.writers.len() == 3 && c.status_value().await.writable).then_some(())
    })
    .await;

    // Neither B nor C removes founding device A.
    for (name, node) in [("b", &b), ("c", &c)] {
        let refused = node.revoke_writer(&channel_key, false).await.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "This device made the channel and cannot be removed yet.",
            "{name}"
        );
        let id_after = node.identity(false).await.expect("id after");
        assert!(
            id_after.writers.iter().any(|w| w.key == channel_key),
            "the founder stays in the list of {name}"
        );
    }

    // Both owners still publish.
    for (node, id) in [(&a, "imdb:tt0000901"), (&b, "imdb:tt0000902")] {
        let published = node
            .publish(
                put_meta(id, "After The Refusal"),
                NodeSource::bytes(vec![9u8; 512]),
            )
            .await
            .expect("publish after the refusal");
        assert_eq!(published.announce.id, id);
    }

    // B cannot remove itself. It can remove C.
    assert!(b.revoke_writer(&b_writer, false).await.is_err());
    assert!(
        b.revoke_writer(&c_writer, false)
            .await
            .expect("b removes c")
            .revoked
    );

    c.close().await.expect("close c");
    b.close().await.expect("close b");
    a.close().await.expect("close a");
}
