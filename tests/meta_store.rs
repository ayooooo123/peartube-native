//! Integration tests for `MetaStore` (`src/node/meta.rs`), `ArtDiskCache` (`src/node/meta_helpers.rs`),
//! and `MetaMirror` (`src/meta_mirror.rs`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use peartube_native::meta_mirror::{IngestRecord, MetaMirror, MetaMirrorOptions};
use peartube_native::meta_tsv::ImdbTsvOptions;
use peartube_native::meta_wire::{
    ART_MIME_PNG, MetaCard, MetaDetail, MetaDetailItem, MetaExternalId, MetaList, art_hash_hex,
    meta_discovery_topic,
};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions, SourceSpec};
use peartube_native::node::core::{NodeSource, create_node};
use peartube_native::node::meta_helpers::ArtDiskCache;
use protomux::{ChannelOptions, Mux};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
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

fn sample_card(id: &str, title: &str, year: u16, rating_x10: u16, poster_hash: &str) -> MetaCard {
    MetaCard {
        id: id.to_owned(),
        kind: "movie".to_owned(),
        title: title.to_owned(),
        subtitle: "Sci-Fi · Action".to_owned(),
        year,
        rating_x10,
        genres: vec!["Sci-Fi".to_owned(), "Action".to_owned()],
        runtime_min: 136,
        thumb_hash: vec![1, 2, 3, 4],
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

async fn remote_accepts_alpha(mux: &Mux, disc: [u8; 32], wait: Duration) -> bool {
    let mut opts = ChannelOptions::new("hypercore/alpha");
    opts.id = Some(&disc);
    let Some(mut ch) = mux.open_channel(opts) else {
        return true;
    };
    let accepted = matches!(timeout(wait, ch.opened()).await, Ok(Some(_)));
    ch.close();
    accepted
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_writer_dedup_snapshot_search_and_sparse_follower() {
    let testnet = LocalTestnet::start().await;
    let dir_owner = tempfile::tempdir().expect("tempdir");
    let dir_writer2 = tempfile::tempdir().expect("tempdir");
    let dir_follower = tempfile::tempdir().expect("tempdir");

    let owner = create_node(json!({
        "storage": dir_owner.path(), "bootstrap": testnet.bootstrap, "worklet": false,
    }))
    .await
    .expect("owner");
    let writer2 = create_node(json!({
        "storage": dir_writer2.path(), "bootstrap": testnet.bootstrap, "worklet": false,
    }))
    .await
    .expect("writer2");
    let follower = create_node(json!({
        "storage": dir_follower.path(), "bootstrap": testnet.bootstrap, "worklet": true,
    }))
    .await
    .expect("follower");

    let channel = owner
        .meta()
        .create_channel(Some("Community Meta"))
        .await
        .expect("create meta channel");
    assert!(channel.writable);
    assert!(channel.uri.starts_with("peartube://meta/"));

    let w2_src = writer2
        .meta()
        .add_source(&channel.uri, None)
        .await
        .expect("writer2 follows meta channel");
    owner
        .meta()
        .grant_writer(&channel.key, &w2_src.writer_key, "writer", "helper", false)
        .await
        .expect("grant writer2");

    let art1 = make_png(300, 450, 2048, 0x11);
    let stored1 = owner
        .meta()
        .put_art(&channel.key, &art1, Some("image/png"), 300, 450)
        .await
        .expect("owner put_art");
    assert!(!stored1.deduplicated);

    owner
        .meta()
        .put_card(
            &channel.key,
            sample_card("imdb:tt0133093", "The Matrix", 1999, 87, &stored1.hash),
        )
        .await
        .expect("owner put_card");
    owner
        .meta()
        .put_detail(
            &channel.key,
            MetaDetail {
                id: "imdb:tt0133093".to_owned(),
                synopsis: "A computer hacker learns the truth.".to_owned(),
                cast: vec!["Keanu Reeves".to_owned()],
                directors: vec!["Lana Wachowski".to_owned()],
                tags: vec!["Sci-Fi".to_owned()],
                backdrop_hash: String::new(),
                items: vec![MetaDetailItem {
                    label: "Main Feature".to_owned(),
                    sub_id: "imdb:tt0133093".to_owned(),
                    season: 0,
                    number: 1,
                    runtime_min: 136,
                }],
                external_ids: vec![MetaExternalId {
                    key: "imdb".to_owned(),
                    value: "tt0133093".to_owned(),
                }],
                updated_at: 1_700_000_000_000,
            },
        )
        .await
        .expect("owner put_detail");

    // Wait for writer2 to become writable and see the existing artwork pointer.
    until(
        Duration::from_secs(30),
        "writer2 becomes writable",
        || async {
            let info = writer2
                .meta()
                .list_sources()
                .into_iter()
                .find(|s| s.key == channel.key)?;
            let has_card = writer2.meta().get_card("imdb:tt0133093").await.is_some();
            (info.writable && has_card).then_some(())
        },
    )
    .await;

    // Cross-writer deduplication: writer2 putting identical art1 bytes must deduplicate!
    let dedup = writer2
        .meta()
        .put_art(&channel.key, &art1, Some("image/png"), 300, 450)
        .await
        .expect("writer2 dedup put_art");
    assert!(dedup.deduplicated, "cross-writer artwork must deduplicate");
    assert_eq!(dedup.hash, stored1.hash);
    assert_eq!(dedup.ptr, stored1.ptr);

    // Writer2 writes a new artwork + card.
    let art2 = make_png(300, 450, 2048, 0x22);
    let stored2 = writer2
        .meta()
        .put_art(&channel.key, &art2, Some("image/png"), 300, 450)
        .await
        .expect("writer2 put_art art2");
    assert!(!stored2.deduplicated);
    writer2
        .meta()
        .put_card(
            &channel.key,
            sample_card("imdb:tt0816692", "Interstellar", 2014, 86, &stored2.hash),
        )
        .await
        .expect("writer2 put_card");

    // Wait for owner to see writer2's card, then add a curated list & publish immutable snapshot.
    until(
        Duration::from_secs(30),
        "owner sees writer2 card",
        || async { owner.meta().get_card("imdb:tt0816692").await.map(|_| ()) },
    )
    .await;
    owner
        .meta()
        .put_list(
            &channel.key,
            MetaList {
                kind: "movie".to_owned(),
                slug: "staff-picks".to_owned(),
                title: "Staff Picks".to_owned(),
                ids: vec!["imdb:tt0133093".to_owned(), "imdb:tt0816692".to_owned()],
                updated_at: 1_700_000_000_000,
            },
        )
        .await
        .expect("put_list");
    let snap = owner
        .meta()
        .rebuild_snapshot(&channel.key)
        .await
        .expect("rebuild_snapshot");
    assert_eq!(snap.title_count, 2);
    assert!(snap.generation >= 2);

    // Sparse worklet follower subscribes and resolves cards, details, search, list, and art.
    follower
        .meta()
        .add_source(&channel.uri, None)
        .await
        .expect("follower add_source");
    let f_card = until(Duration::from_secs(30), "follower gets card", || async {
        follower.meta().get_card("imdb:tt0816692").await
    })
    .await;
    assert_eq!(f_card.card.title, "Interstellar");
    assert_eq!(f_card.source, channel.key);

    let f_detail = until(Duration::from_secs(20), "follower gets detail", || async {
        follower.meta().get_detail("imdb:tt0133093").await
    })
    .await;
    assert_eq!(f_detail.detail.cast, vec!["Keanu Reeves"]);

    let hits = until(
        Duration::from_secs(20),
        "follower snapshot search",
        || async {
            let res = follower.meta().search("matrix", Some("movie"), 10).await;
            (!res.is_empty()).then_some(res)
        },
    )
    .await;
    assert_eq!(hits[0].hit.id, "imdb:tt0133093");

    let list = follower
        .meta()
        .get_list("movie/staff-picks")
        .await
        .expect("follower reads curated list");
    assert_eq!(list.ids.len(), 2);

    let art = until(Duration::from_secs(20), "follower gets art", || async {
        follower.meta().get_art(&stored1.hash).await
    })
    .await;
    assert_eq!(art.bytes, art1);
    assert_eq!(art.mime, "image/png");
    assert!(!art.cached);

    // Second art read must come straight from the local flat disk LRU cache.
    let cached_art = follower
        .meta()
        .get_art(&stored1.hash)
        .await
        .expect("cached art");
    assert!(cached_art.cached);
    assert_eq!(cached_art.bytes, art1);

    follower.close().await.expect("close follower");
    writer2.close().await.expect("close writer2");
    owner.close().await.expect("close owner");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_scope_and_video_channel_strict_replication_isolation() {
    let testnet = LocalTestnet::start().await;
    let dir_host = tempfile::tempdir().expect("tempdir");
    let dir_video = tempfile::tempdir().expect("tempdir");
    let dir_meta = tempfile::tempdir().expect("tempdir");

    let host = create_node(json!({
        "storage": dir_host.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("host");

    let video_pub = host
        .publish(
            serde_json::from_value::<PutMeta>(json!({
                "id": "imdb:tt0133093",
                "title": "Isolated Video"
            }))
            .expect("PutMeta"),
            NodeSource::bytes(vec![0xABu8; 32 * 1024]),
        )
        .await
        .expect("publish video");
    let video_chan_key = host.status_value().await.channel;
    let video_chan_disc = disc_of_hex(&video_chan_key);
    let video_blob_disc = disc_of_hex(&video_pub.announce.blobs);

    let meta_ch = host
        .meta()
        .create_channel(Some("Isolated Meta"))
        .await
        .expect("create meta");
    let png = make_png(120, 180, 1024, 0x55);
    let art = host
        .meta()
        .put_art(&meta_ch.key, &png, Some("image/png"), 120, 180)
        .await
        .expect("put_art");
    host.meta()
        .put_card(
            &meta_ch.key,
            sample_card("imdb:tt0133093", "Isolated Meta Card", 1999, 88, &art.hash),
        )
        .await
        .expect("put_card");
    let meta_disc = disc_of_hex(&meta_ch.key);
    let _meta_topic = meta_discovery_topic(&parse_hex32(&meta_ch.key));

    // 1. Video-only peer follows ONLY the video channel (no metaSources).
    let video_peer = create_node(json!({
        "storage": dir_video.path(), "bootstrap": testnet.bootstrap,
    }))
    .await
    .expect("video_peer");
    video_peer
        .add_source(SourceSpec::Uri(video_chan_key.clone()), true)
        .await
        .expect("video_peer follows video");
    until(
        Duration::from_secs(30),
        "video_peer syncs video",
        || async {
            let hits = video_peer
                .search(Some("imdb:tt0133093"), SearchOptions::default())
                .await
                .ok()?;
            (hits.len() == 1).then_some(())
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    for conn in video_peer.peer_connections() {
        assert!(
            !conn.mux().is_opened("hypercore/alpha", Some(&meta_disc)),
            "meta Autobee discoveryKey must NEVER leak to a video-only peer"
        );
        assert!(
            !conn.mux().is_opened("wakeup", Some(&meta_disc)),
            "meta wakeup must NEVER leak to a video-only peer"
        );
    }

    // 2. Meta-only peer subscribes ONLY to the metadata channel.
    let meta_peer = create_node(json!({
        "storage": dir_meta.path(),
        "bootstrap": testnet.bootstrap,
        "metaSources": [meta_ch.uri.clone()],
    }))
    .await
    .expect("meta_peer");
    let synced_card = until(
        Duration::from_secs(30),
        "meta_peer syncs meta card",
        || async { meta_peer.meta().get_card("imdb:tt0133093").await },
    )
    .await;
    assert_eq!(synced_card.card.title, "Isolated Meta Card");
    let synced_art = until(Duration::from_secs(20), "meta_peer syncs art", || async {
        meta_peer.meta().get_art(&art.hash).await
    })
    .await;
    assert_eq!(synced_art.bytes, png);

    let host_peer_key = host.peer_key();
    let meta_conn = meta_peer
        .peer_connections()
        .into_iter()
        .find(|c| c.remote_public_key() == host_peer_key)
        .expect("meta_peer connected to host");
    assert!(
        !meta_conn
            .mux()
            .is_opened("hypercore/alpha", Some(&video_chan_disc)),
        "video channel core must NEVER leak to a meta-only peer"
    );
    assert!(
        !meta_conn
            .mux()
            .is_opened("hypercore/alpha", Some(&video_blob_disc)),
        "video blob core must NEVER leak to a meta-only peer"
    );
    assert!(
        !remote_accepts_alpha(meta_conn.mux(), video_blob_disc, Duration::from_millis(400)).await,
        "host must refuse hostile video blob probe on a strict meta:* connection"
    );

    meta_peer.close().await.expect("close meta_peer");
    video_peer.close().await.expect("close video_peer");
    host.close().await.expect("close host");
}

#[tokio::test]
async fn corrupt_artwork_rejection_and_flat_disk_lru_eviction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache_dir = dir.path().join("meta-art-cache");
    // Cap at 2048 bytes so two 900-byte PNGs fit and a third triggers LRU eviction.
    let cache = ArtDiskCache::open(cache_dir.clone(), 2048);

    let p1 = make_png(100, 100, 900, 0x01);
    let p2 = make_png(100, 100, 900, 0x02);
    let p3 = make_png(100, 100, 900, 0x03);
    let p4 = make_png(100, 100, 900, 0x04);
    let h1 = art_hash_hex(&p1).expect("h1");
    let h2 = art_hash_hex(&p2).expect("h2");
    let h3 = art_hash_hex(&p3).expect("h3");
    let h4 = art_hash_hex(&p4).expect("h4");

    cache.put(&h1, &p1, ART_MIME_PNG, 100, 100);
    cache.put(&h2, &p2, ART_MIME_PNG, 100, 100);
    assert_eq!(cache.len(), 2);
    assert!(cache.total_bytes() <= 2048);

    // Adding p3 evicts oldest (h1).
    cache.put(&h3, &p3, ART_MIME_PNG, 100, 100);
    assert!(!cache.contains(&h1), "oldest entry h1 must be evicted");
    assert!(!cache_dir.join(format!("{h1}.bin")).exists());
    assert!(cache.contains(&h2));
    assert!(cache.contains(&h3));

    // Touch h2 so h3 becomes the oldest; adding p4 must evict h3 and keep h2!
    let got2 = cache.get(&h2).expect("hit h2");
    assert_eq!(got2.bytes, p2);
    assert!(got2.cached);
    cache.put(&h4, &p4, ART_MIME_PNG, 100, 100);
    assert!(!cache.contains(&h3), "LRU entry h3 must be evicted");
    assert!(
        cache.contains(&h2),
        "recently-read h2 must survive eviction"
    );
    assert!(cache.contains(&h4));

    // Corrupt h2 on disk: get() must reject and delete the tampered file.
    let mut tampered = p2.clone();
    tampered[500] ^= 0xff;
    std::fs::write(cache_dir.join(format!("{h2}.bin")), &tampered).expect("tamper");
    assert!(
        cache.get(&h2).is_none(),
        "corrupt artwork on disk must fail BLAKE2b verification"
    );
    assert!(
        !cache_dir.join(format!("{h2}.bin")).exists(),
        "corrupt artwork file must be removed"
    );

    // Reopening from disk preserves valid h4.
    drop(cache);
    let reopened = ArtDiskCache::open(cache_dir, 2048);
    let got4 = reopened.get(&h4).expect("h4 persists across reopen");
    assert_eq!(got4.bytes, p4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn meta_mirror_p2p_only_fail_closed_ingest_records_and_imdb_tsv() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = create_node(json!({
        "storage": dir.path(),
        "bootstrap": ["127.0.0.1:9"],
        "worklet": false,
        "p2pOnlyMetadata": true,
    }))
    .await
    .expect("node");
    let ch = node
        .meta()
        .create_channel(Some("Mirror Test"))
        .await
        .expect("create meta channel");

    // Local mock Cinemeta + poster HTTP server that counts every incoming connection.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let poster_bytes = make_png(300, 450, 512, 0x99);
    let poster_for_srv = poster_bytes.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let base_url = format!("http://{addr}");
    let base_for_srv = base_url.clone();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut req_buf = [0u8; 2048];
            let n = sock.read(&mut req_buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&req_buf[..n]);
            let first = req.lines().next().unwrap_or("");
            if first.contains("/meta/movie/tt0133093.json") {
                let body = json!({
                    "meta": {
                        "id": "tt0133093",
                        "type": "movie",
                        "name": "The Matrix",
                        "year": "1999",
                        "imdbRating": "8.7",
                        "runtime": "136 min",
                        "genres": ["Action", "Sci-Fi"],
                        "description": "Welcome to the real world.",
                        "cast": ["Keanu Reeves"],
                        "director": ["Lana Wachowski"],
                        "poster": format!("{base_for_srv}/poster.png")
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else if first.contains("/poster.png") {
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    poster_for_srv.len()
                );
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&poster_for_srv).await;
            } else {
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            }
        }
    });

    let mirror = MetaMirror::new(
        Arc::clone(node.meta()),
        &ch.key,
        MetaMirrorOptions {
            cinemeta_url: Some(base_url.clone()),
            mb_url: Some(base_url.clone()),
            caa_url: Some(base_url.clone()),
            allow_private: true,
            transcode: false,
            ffmpeg_bin: None,
            private_routing: false,
            stop: None,
        },
    )
    .expect("MetaMirror");

    // Fail-closed under p2p_only: every clearnet fetch refuses with zero HTTP requests.
    assert!(mirror.mirror_cinemeta_title("tt0133093").await.is_err());
    assert!(
        mirror
            .mirror_music_release("11111111-2222-3333-4444-555555555555")
            .await
            .is_err()
    );
    assert!(
        mirror
            .mirror_art(&format!("{base_url}/poster.png"), "poster")
            .await
            .is_err()
    );
    assert!(mirror.mirror_node_catalog(node.as_ref(), 10).await.is_err());
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "p2p_only must fail closed without opening any socket"
    );

    // Offline ingest_records works in p2p_only mode using inline artwork bytes.
    let inline_png = make_png(200, 300, 400, 0x77);
    let ingest = mirror
        .ingest_records(vec![IngestRecord {
            card: sample_card("imdb:tt0068646", "The Godfather", 1972, 92, ""),
            detail: None,
            poster_bytes: Some(inline_png.clone()),
            poster_url: Some(format!("{base_url}/poster.png")),
            backdrop_bytes: None,
            backdrop_url: None,
        }])
        .await
        .expect("ingest_records offline");
    assert_eq!(ingest.cards, 1);
    assert_eq!(ingest.art_added, 1);
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Offline IMDb TSV streaming import + snapshot rebuild.
    let basics_path = dir.path().join("title.basics.tsv");
    let ratings_path = dir.path().join("title.ratings.tsv");
    std::fs::write(
        &basics_path,
        concat!(
            "tconst\ttitleType\tprimaryTitle\toriginalTitle\tisAdult\tstartYear\tendYear\truntimeMinutes\tgenres\n",
            "tt0111161\tmovie\tThe Shawshank Redemption\tThe Shawshank Redemption\t0\t1994\t\\N\t142\tDrama\n",
            "tt0903747\ttvSeries\tBreaking Bad\tBreaking Bad\t0\t2008\t2013\t49\tCrime,Drama\n",
            "tt9999999\tmovie\tAdult Skip\tAdult Skip\t1\t2020\t\\N\t90\tDrama\n",
            "tt8888888\tmovie\tLow Votes\tLow Votes\t0\t2020\t\\N\t90\tDrama\n",
        ),
    )
    .expect("write basics");
    std::fs::write(
        &ratings_path,
        concat!(
            "tconst\taverageRating\tnumVotes\n",
            "tt0111161\t9.3\t2800000\n",
            "tt0903747\t9.5\t2100000\n",
            "tt8888888\t7.0\t50\n",
        ),
    )
    .expect("write ratings");

    let tsv = mirror
        .ingest_imdb_tsv(
            &basics_path,
            Some(&ratings_path),
            ImdbTsvOptions {
                min_votes: 1000,
                limit: 100,
                updated_at: 1_700_000_000_000,
            },
            true,
        )
        .await
        .expect("ingest_imdb_tsv");
    assert_eq!(tsv.imported, 2);
    assert_eq!(tsv.skipped, 2);
    assert!(tsv.snapshot.is_some());
    let found = node.meta().search("shawshank", Some("movie"), 10).await;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].hit.id, "imdb:tt0111161");

    // Disable p2p_only and verify live Cinemeta + poster mirror succeeds via SSRF-guarded client.
    node.meta().set_p2p_only(false);
    let mirrored = mirror
        .mirror_cinemeta_title("tt0133093")
        .await
        .expect("mirror_cinemeta_title");
    assert_eq!(mirrored.id, "imdb:tt0133093");
    assert_eq!(mirrored.card.title, "The Matrix");
    assert_eq!(mirrored.art_added, 1);
    assert!(hits.load(Ordering::SeqCst) >= 2);
    let stored_art = node
        .meta()
        .get_art(&mirrored.card.poster_hash)
        .await
        .expect("mirrored poster");
    assert_eq!(stored_art.bytes, poster_bytes);

    srv.abort();
    node.close().await.expect("close node");
}

/// A catalog scan costs a bounded number of outside requests: records that fail count toward its
/// limit, and a stop (the relay's unfollow of its own channel) ends it before its next request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalog_scan_is_bounded_by_its_limit_and_its_stop() {
    // (name, catalog records, stop at this request, requests made). Cinemeta answers 404, so each
    // record costs two requests (movie, then series) and fails.
    let cases = [
        ("records that all fail stop at the limit", 40u8, None, 50),
        (
            "a stop ends the scan before its next request",
            5,
            Some(3),
            3,
        ),
    ];
    for (name, records, stop_at, want) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": false,
        }))
        .await
        .expect("node");
        for n in 1..=records {
            let id = format!("imdb:tt{n:07}");
            node.publish(
                PutMeta {
                    id: id.clone(),
                    title: id,
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(vec![n; 16]),
            )
            .await
            .expect("publish");
        }
        let listed = node
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        assert_eq!(listed.len(), usize::from(records), "{name}: the catalog");
        let ch = node
            .meta()
            .create_channel(Some("Scan Test"))
            .await
            .expect("create meta channel");
        let stop = Arc::new(AtomicBool::new(false));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base_url = format!("http://{}", listener.local_addr().expect("addr"));
        let hits = Arc::new(AtomicUsize::new(0));
        let (hits_srv, stop_srv) = (Arc::clone(&hits), Arc::clone(&stop));
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let hit = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if Some(hit) == stop_at {
                    stop_srv.store(true, Ordering::Release);
                }
                let mut req_buf = [0u8; 2048];
                if sock.read(&mut req_buf).await.unwrap_or(0) == 0 {
                    continue;
                }
                let reply: &[u8] = if Some(hit) == stop_at {
                    b"HTTP/1.1 302 Found\r\nLocation: /target\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                } else {
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                };
                sock.write_all(reply).await.unwrap_or(());
            }
        });
        let mirror = MetaMirror::new(
            Arc::clone(node.meta()),
            &ch.key,
            MetaMirrorOptions {
                cinemeta_url: Some(base_url),
                allow_private: true,
                stop: Some(stop),
                ..Default::default()
            },
        )
        .expect("MetaMirror");
        let res = mirror
            .mirror_node_catalog(node.as_ref(), 25)
            .await
            .expect("scan");
        srv.abort();
        assert_eq!(res.mirrored, 0, "{name}: nothing mirrored");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            want,
            "{name}: outside requests"
        );
    }
}
