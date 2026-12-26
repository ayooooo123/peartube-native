use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use peartube_native::acquire::{
    AcquireOptions, Acquirer, HyperHttp, LocalJobFiles, OsRandom, UbitPages,
};
use peartube_native::external::bridge::{
    CoreExternalAcquirer, CoreExternalNode, ExternalHttpOpen, LiveExternalSettings,
};
use peartube_native::external::store::TorrentConfig;
use peartube_native::external::torrent::{
    EmbeddedTorrentResolver, NativeTorrentResolver, ResolvedTorrent, TorrentEngineStats,
    TorrentResolveOptions,
};
use peartube_native::external::{
    DefaultExternalSettings, ExternalAcquirer, ExternalError, ExternalHost, ExternalMeta,
    ExternalNode, ExternalOptions, PlayResponse,
};
use peartube_native::http::{Acquirer as HttpAcquirer, Api, BlobAddr, HttpError, Options};
use peartube_native::magnet_index::{MagnetHit, MagnetQuery, MagnetRecord, PublishStats};
use peartube_native::node::Node;
use peartube_native::node::account::AccountState;
use peartube_native::node::api::{Entry, OpenUri, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeStreams, create_node};
use peartube_torrent::engine::create_local_torrent;
use peartube_torrent::{TorrentEngine, TorrentEngineConfig};
use serde_json::{Value, json};
use tokio::net::TcpListener;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn test_engine_cfg(dir: &std::path::Path) -> TorrentEngineConfig {
    TorrentEngineConfig {
        storage_dir: dir.to_path_buf(),
        enabled: true,
        dht_enabled: false,
        lsd_enabled: false,
        trackers_enabled: false,
        listen_port: Some(0),
        seeding_enabled: false,
        prewarm_bytes: 256 * 1024,
        ..TorrentEngineConfig::default()
    }
}

fn local_peer_addr(addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        SocketAddr::from(([127, 0, 0, 1], addr.port()))
    } else {
        addr
    }
}

#[derive(Default)]
struct MockUnifiedNode {
    private_routing: AtomicBool,
    served_magnet_index: AtomicBool,
    serve_calls: AtomicUsize,
    magnet_hits: Mutex<Vec<MagnetHit>>,
    published_magnets: Mutex<Vec<MagnetRecord>>,
    magnet_search_calls: AtomicUsize,
    local_entries: Mutex<Vec<Entry>>,
}

async fn wait_for_publish(node: &MockUnifiedNode) {
    // On timeout, let the caller's assertion report the missing publish.
    tokio::time::timeout(TEST_TIMEOUT, async {
        while lock(&node.published_magnets).is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .ok();
}

impl ExternalNode for MockUnifiedNode {
    fn search<'a>(
        &'a self,
        id: Option<&'a str>,
        _options: SearchOptions,
    ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
        let entries = lock(&self.local_entries).clone();
        let filtered = match id {
            Some(target) => entries.into_iter().filter(|e| e.id == target).collect(),
            None => entries,
        };
        Box::pin(async move { Ok(filtered) })
    }

    fn search_global<'a>(
        &'a self,
        _query: &'a str,
        _id: Option<&'a str>,
        _limit: usize,
        _background: bool,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn open_uri<'a>(
        &'a self,
        _uri: &'a str,
        _join_source: bool,
    ) -> BoxFuture<'a, Result<OpenUri, String>> {
        Box::pin(async { Err("not found".to_owned()) })
    }

    fn private_routing(&self) -> bool {
        self.private_routing.load(Ordering::Acquire)
    }

    fn meta(&self) -> Option<Arc<dyn ExternalMeta>> {
        None
    }

    fn vault_locked(&self) -> BoxFuture<'static, bool> {
        Box::pin(async { false })
    }

    fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
        Box::pin(async { Ok(AccountState::default()) })
    }

    fn account_put(&self, _key: String, _value: Value) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn publish_magnets<'a>(
        &'a self,
        records: Vec<MagnetRecord>,
        _strict: bool,
    ) -> BoxFuture<'a, Result<PublishStats, String>> {
        let accepted = records.len();
        lock(&self.published_magnets).extend(records);
        Box::pin(async move {
            Ok(PublishStats {
                accepted,
                updated: 0,
                duplicates: 0,
                rejected: 0,
                total: accepted,
                disabled: false,
            })
        })
    }

    fn search_magnets<'a>(
        &'a self,
        _query: MagnetQuery,
    ) -> BoxFuture<'a, Result<Vec<MagnetHit>, String>> {
        self.magnet_search_calls.fetch_add(1, Ordering::AcqRel);
        let hits = lock(&self.magnet_hits).clone();
        Box::pin(async move { Ok(hits) })
    }

    fn serve_magnet_index(&self, enabled: bool) {
        self.serve_calls.fetch_add(1, Ordering::AcqRel);
        self.served_magnet_index.store(enabled, Ordering::Release);
    }
}

struct PeerHintResolver {
    inner: Arc<EmbeddedTorrentResolver>,
    seeder_addr: SocketAddr,
}

impl NativeTorrentResolver for PeerHintResolver {
    fn resolve_magnet<'a>(
        &'a self,
        magnet: &'a str,
        opts: TorrentResolveOptions,
    ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>> {
        let with_peer = if magnet.contains("x.pe=") {
            magnet.to_owned()
        } else {
            format!("{magnet}&x.pe={}", self.seeder_addr)
        };
        Box::pin(async move { self.inner.resolve_magnet(&with_peer, opts).await })
    }

    fn open_range_stream<'a>(
        &'a self,
        session_id: &'a str,
        start: u64,
        end_inclusive: u64,
    ) -> BoxFuture<'a, Result<Box<dyn tokio::io::AsyncRead + Send + Unpin>, ExternalError>> {
        self.inner
            .open_range_stream(session_id, start, end_inclusive)
    }

    fn stats(&self) -> TorrentEngineStats {
        self.inner.stats()
    }

    fn update_config<'a>(
        &'a self,
        config: &'a TorrentConfig,
        private_routing: bool,
    ) -> BoxFuture<'a, Result<(), ExternalError>> {
        self.inner.update_config(config, private_routing)
    }

    fn release_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        self.inner.release_session(session_id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.inner.shutdown()
    }
}

struct AcquirerHttpBridge(Acquirer<CoreNode>);

impl HttpAcquirer for AcquirerHttpBridge {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        let inner = CoreExternalAcquirer(self.0.clone());
        Box::pin(async move { inner.add(request).await.map_err(|e| HttpError::new(400, e)) })
    }

    fn list(&self) -> Value {
        Value::Array(self.0.list())
    }

    fn get(&self, id: &str) -> Value {
        self.0.get(id).unwrap_or(Value::Null)
    }

    fn cancel(&self, id: &str) -> Result<Value, HttpError> {
        match self.0.cancel(id) {
            Ok(job) => Ok(job.unwrap_or(Value::Null)),
            Err(error) => Err(HttpError::new(400, error.to_string())),
        }
    }
}

async fn start_mock_http(
    info_hash: String,
    media_bytes: Vec<u8>,
    indexer_calls: Arc<AtomicUsize>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let media = Arc::new(media_bytes);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ih = info_hash.clone();
            let media_c = Arc::clone(&media);
            let ix_calls = Arc::clone(&indexer_calls);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ih = ih.clone();
                    let media_c = Arc::clone(&media_c);
                    let ix_calls = Arc::clone(&ix_calls);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/stremio/manifest.json" {
                            let body = json!({ "id": "mock.unified", "name": "MockUnified" });
                            return Ok::<_, hyper::Error>(Response::new(Full::new(
                                bytes::Bytes::from(body.to_string()),
                            )));
                        }
                        if path.starts_with("/stremio/stream/") {
                            ix_calls.fetch_add(1, Ordering::AcqRel);
                            let body = json!({
                                "streams": [
                                    {
                                        "name": "MockUnified\n1080p",
                                        "title": "The.Matrix.1999.1080p.BluRay.x264",
                                        "infoHash": ih,
                                        "fileIdx": 0,
                                        "sources": [
                                            "tracker:https://tracker.example.org/announce?passkey=secret99",
                                            "tracker:udp://tracker.opentrackr.org:1337/announce"
                                        ],
                                        "behaviorHints": {
                                            "filename": "The.Matrix.1999.1080p.mkv",
                                            "videoSize": media_c.len()
                                        }
                                    },
                                    {
                                        "name": "MockUnified\nDirect",
                                        "title": "The.Matrix.1999.Direct.mkv",
                                        "url": format!("http://127.0.0.1:{port}/media/matrix.mkv"),
                                        "behaviorHints": {
                                            "filename": "The.Matrix.1999.Direct.mkv",
                                            "videoSize": media_c.len()
                                        }
                                    }
                                ]
                            });
                            return Ok(Response::new(Full::new(bytes::Bytes::from(
                                body.to_string(),
                            ))));
                        }
                        if path.starts_with("/rd/torrents/instantAvailability/") {
                            return Ok(Response::new(Full::new(bytes::Bytes::from_static(b"{}"))));
                        }
                        if path.starts_with("/rd/torrents/addMagnet") {
                            let mut resp = Response::new(Full::new(bytes::Bytes::from_static(
                                br#"{"error":"not cached"}"#,
                            )));
                            *resp.status_mut() = StatusCode::NOT_FOUND;
                            return Ok(resp);
                        }
                        if path == "/media/matrix.mkv" {
                            let mut resp =
                                Response::new(Full::new(bytes::Bytes::copy_from_slice(&media_c)));
                            resp.headers_mut().insert(
                                hyper::header::CONTENT_TYPE,
                                hyper::header::HeaderValue::from_static("video/x-matroska"),
                            );
                            return Ok(resp);
                        }
                        let mut resp =
                            Response::new(Full::new(bytes::Bytes::from_static(b"not found")));
                        *resp.status_mut() = StatusCode::NOT_FOUND;
                        Ok(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (port, handle)
}

async fn http_json_req(
    base: &str,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let client: Client<HttpConnector, Full<bytes::Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let payload = body
        .map(|b| bytes::Bytes::from(b.to_string()))
        .unwrap_or_default();
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("{base}{path}"));
    if !payload.is_empty() {
        builder = builder.header("content-type", "application/json");
    }
    let req = builder.body(Full::new(payload)).expect("request");
    let resp = tokio::time::timeout(TEST_TIMEOUT, client.request(req))
        .await
        .expect("http timeout")
        .expect("http response");
    let status = resp.status();
    let raw = tokio::time::timeout(TEST_TIMEOUT, resp.into_body().collect())
        .await
        .expect("body timeout")
        .expect("body bytes")
        .to_bytes();
    let json_val = serde_json::from_slice(&raw).unwrap_or(Value::Null);
    (status, json_val)
}

#[tokio::test]
async fn rust_unified_capabilities_and_private_routing_masking() {
    let dir = tempfile::tempdir().expect("tempdir");
    let eng_cfg = test_engine_cfg(&dir.path().join("tor-eng"));
    let engine = TorrentEngine::new(eng_cfg.clone()).await.expect("engine");
    let resolver = Arc::new(EmbeddedTorrentResolver::new(engine, eng_cfg));
    let node = Arc::new(MockUnifiedNode::default());
    let ix_calls = Arc::new(AtomicUsize::new(0));
    let (port, mock_handle) =
        start_mock_http("a".repeat(40), vec![1u8; 4096], Arc::clone(&ix_calls)).await;

    let host = ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        },
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    });

    let caps = host.capabilities();
    assert!(caps.torrent_available);
    assert_eq!(caps.torrent_mode, "embedded");
    assert!(caps.p2p_magnet_index);
    assert!(caps.ready);

    // Turning off shareMagnetIndex updates node.serve_magnet_index and capabilities
    let cfg_off = tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({ "shareMagnetIndex": false })),
    )
    .await
    .expect("timeout")
    .expect("update");
    assert_eq!(cfg_off["shareMagnetIndex"], false);
    assert_eq!(cfg_off["capabilities"]["p2pMagnetIndex"], false);
    assert!(!node.served_magnet_index.load(Ordering::Acquire));

    // privateRouting masks shareMagnetIndex & dhtEnabled and gates clearnet indexers
    node.private_routing.store(true, Ordering::Release);
    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "shareMagnetIndex": true,
            "torrent": { "enabled": true, "dhtEnabled": true },
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{port}/stremio"), "enabled": true }]
        })),
    )
    .await
    .expect("timeout")
    .expect("update");

    let masked = host.get_config();
    assert_eq!(masked["shareMagnetIndex"], false);
    assert_eq!(masked["torrent"]["dhtEnabled"], false);
    assert_eq!(masked["capabilities"]["p2pMagnetIndex"], false);

    let closed_search = tokio::time::timeout(
        TEST_TIMEOUT,
        host.search_streams(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await
    .expect("timeout")
    .expect("search");
    assert!(closed_search.candidates.is_empty());
    assert_eq!(ix_calls.load(Ordering::Acquire), 0);

    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({ "allowExternalOverClearnet": true })),
    )
    .await
    .expect("timeout")
    .expect("update");

    let override_search = tokio::time::timeout(
        TEST_TIMEOUT,
        host.search_streams(json!({ "q": "tt0133093", "title": "The Matrix" })),
    )
    .await
    .expect("timeout")
    .expect("search");
    assert_eq!(override_search.counts.external_indexers, 2);
    assert_eq!(override_search.counts.p2p_magnets, 0);
    assert_eq!(node.magnet_search_calls.load(Ordering::Acquire), 0);
    assert!(lock(&node.published_magnets).is_empty());

    host.shutdown().await;
    mock_handle.abort();
}

#[tokio::test]
async fn rust_unified_search_dedup_auto_publish_and_secret_stripping() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ih = "0123456789abcdef0123456789abcdef01234567".to_owned();
    let ix_calls = Arc::new(AtomicUsize::new(0));
    let (port, mock_handle) =
        start_mock_http(ih.clone(), vec![2u8; 4096], Arc::clone(&ix_calls)).await;

    let node = Arc::new(MockUnifiedNode::default());
    lock(&node.magnet_hits).push(MagnetHit {
        id: format!("p2p:{ih}:0"),
        kind: "magnet".to_owned(),
        source_kind: "p2p-magnet".to_owned(),
        provider_type: "torrent".to_owned(),
        playable: true,
        cached: false,
        info_hash: ih.clone(),
        file_idx: Some(0),
        imdb_id: "tt0133093".to_owned(),
        media_type: "movie".to_owned(),
        season: None,
        episode: None,
        title: "The.Matrix.1999.1080p.BluRay.x264".to_owned(),
        display_title: "The.Matrix.1999.1080p.BluRay.x264".to_owned(),
        release_name: "The.Matrix.1999.1080p.mkv".to_owned(),
        filename: "The.Matrix.1999.1080p.mkv".to_owned(),
        size_bytes: 4096,
        seeders: 12,
        quality: "1080p".to_owned(),
        resolution: "1080p".to_owned(),
        trackers: vec!["udp://tracker.opentrackr.org:1337/announce".to_owned()],
        magnet: format!("magnet:?xt=urn:btih:{ih}"),
        magnet_url: format!("magnet:?xt=urn:btih:{ih}"),
        updated_at: 1,
        relays: 2,
        exact: true,
        indexers: vec!["PearTube P2P".to_owned()],
    });

    let host = ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        },
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: None,
        allow_private_urls: true,
        onchange: None,
    });
    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "shareMagnetIndex": true,
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{port}/stremio"), "enabled": true }]
        })),
    )
    .await
    .expect("timeout")
    .expect("update");

    // Short (<2 char) query should never fail
    let short_res = tokio::time::timeout(TEST_TIMEOUT, host.search_streams(json!({ "q": "a" })))
        .await
        .expect("timeout")
        .expect("short search");
    assert_eq!(short_res.query, "a");

    let res = tokio::time::timeout(
        TEST_TIMEOUT,
        host.search_streams(json!({ "q": "imdb:tt0133093", "title": "The Matrix", "year": 1999 })),
    )
    .await
    .expect("timeout")
    .expect("search");
    assert_eq!(res.imdb_id, "tt0133093");
    assert_eq!(res.counts.p2p_magnets, 1);
    assert_eq!(res.counts.external_indexers, 2);

    let deduped: Vec<_> = res
        .candidates
        .iter()
        .filter(|c| c.public.info_hash == ih)
        .collect();
    assert_eq!(
        deduped.len(),
        1,
        "P2P magnet + indexer candidate deduplicated"
    );
    assert_eq!(deduped[0].relays, 2);

    // Public JSON must omit magnet/directUrl/torrentUrl/nzbUrl/headers and secret tracker params
    let raw_json = serde_json::to_value(&res).expect("serialize");
    for cand in raw_json["candidates"].as_array().expect("candidates array") {
        for forbidden in [
            "magnet",
            "magnetUrl",
            "directUrl",
            "torrentUrl",
            "nzbUrl",
            "headers",
        ] {
            assert!(
                cand.get(forbidden).is_none(),
                "secret field {forbidden} leaked"
            );
        }
        if let Some(trs) = cand.get("trackers").and_then(Value::as_array) {
            for t in trs {
                let s = t.as_str().unwrap_or("");
                assert!(!s.contains("passkey="), "passkey leaked in tracker: {s}");
            }
        }
    }

    host.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_debrid_miss_falls_back_to_embedded_torrent_prewarm_and_http_save() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed_dir = dir.path().join("seed-files");
    std::fs::create_dir_all(&seed_dir).expect("mkdir");
    let media = vec![0x42u8; 64 * 1024];
    std::fs::write(seed_dir.join("The.Matrix.1999.1080p.mkv"), &media).expect("write");

    let artifact = create_local_torrent(&seed_dir, Some(65_536))
        .await
        .expect("create torrent");
    let mut seeder_cfg = test_engine_cfg(&dir.path().join("seed-eng"));
    seeder_cfg.seeding_enabled = true;
    let seeder = TorrentEngine::new(seeder_cfg).await.expect("seeder");
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .expect("seed dir");
    let seeder_addr = local_peer_addr(seeder.listen_addr().expect("seeder addr"));

    let leech_cfg = test_engine_cfg(&dir.path().join("leech-eng"));
    let leech_eng = TorrentEngine::new(leech_cfg.clone()).await.expect("leech");
    let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(PeerHintResolver {
        inner: Arc::new(EmbeddedTorrentResolver::new(leech_eng, leech_cfg)),
        seeder_addr,
    });

    let ix_calls = Arc::new(AtomicUsize::new(0));
    let (mock_port, mock_handle) =
        start_mock_http(artifact.info_hash.clone(), media, Arc::clone(&ix_calls)).await;

    let node_dir = dir.path().join("node");
    std::fs::create_dir_all(&node_dir).expect("mkdir node");
    let node = tokio::time::timeout(
        TEST_TIMEOUT,
        create_node(json!({ "storage": node_dir.display().to_string(), "ephemeral": true })),
    )
    .await
    .expect("node timeout")
    .expect("node");

    let acquirer_slot = Arc::new(Mutex::new(None::<Acquirer<CoreNode>>));
    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = node.clone();
            Arc::new(move || Some(Arc::new(CoreExternalNode(n.clone())) as Arc<dyn ExternalNode>))
        },
        acquirer: {
            let slot = acquirer_slot.clone();
            Arc::new(move || {
                lock(&slot)
                    .clone()
                    .map(|a| Arc::new(CoreExternalAcquirer(a)) as Arc<dyn ExternalAcquirer>)
            })
        },
        settings: LiveExternalSettings::new(Arc::new(AtomicBool::new(false)), String::new()),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    }));
    let acquirer = Acquirer::new(
        node.clone(),
        Arc::new(LocalJobFiles::new(dir.path().join("jobs.json"))),
        Arc::new(UbitPages {
            ubit: String::new(),
        }),
        Arc::new(ExternalHttpOpen::new(
            Arc::downgrade(&host),
            HyperHttp {
                allow_private_urls: true,
            },
        )),
        Arc::new(NodeStreams),
        Arc::new(OsRandom),
        AcquireOptions {
            concurrency: 2,
            default_channel: true,
            ..AcquireOptions::default()
        },
    );
    *lock(&acquirer_slot) = Some(acquirer.clone());

    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "torrent": { "enabled": true, "dhtEnabled": false },
            "debrid": [{ "type": "realdebrid", "apiKey": "rd-key", "apiBase": format!("http://127.0.0.1:{mock_port}/rd"), "enabled": true }],
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}/stremio"), "enabled": true }]
        })),
    )
    .await
    .expect("timeout")
    .expect("config");

    let blob = *node.blob_server();
    let api = Arc::new(Api::with_node(
        Options {
            blob: Some(BlobAddr::new(blob.ip().to_string(), blob.port())),
            acquirer: Some(Arc::new(AcquirerHttpBridge(acquirer.clone()))),
            external: Some(Arc::clone(&host)),
            ..Options::default()
        },
        node.clone(),
    ));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve");
    let base = server.url();

    // Prewarm returns ok via embedded BitTorrent fallback after RealDebrid 404
    let (pw_st, pw_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/prewarm",
        Some(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(pw_st, StatusCode::OK);
    assert_eq!(pw_json["ok"], true);
    assert_eq!(pw_json["mode"], "external");

    // Play uses prewarmed result and exposes unified kind/streamToken/canSave + mode/token/canSaveToPearTube
    let (pl_st, pl_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/play",
        Some(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(pl_st, StatusCode::OK);
    assert_eq!(pl_json["kind"], "stream");
    assert_eq!(pl_json["mode"], "external");
    assert_eq!(pl_json["streamToken"], pl_json["token"]);
    assert_eq!(pl_json["canSave"], true);
    assert_eq!(pl_json["canSaveToPearTube"], true);
    assert!(matches!(
        host.resolve_play(json!({ "id": "imdb:tt0133093" }))
            .await
            .expect("play"),
        PlayResponse::External { .. }
    ));

    // Save works for torrent streamToken AND HTTP stream token; empty payload returns 400
    let (sv_st, sv_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/save",
        Some(json!({ "streamToken": pl_json["streamToken"], "title": "The Matrix" })),
    )
    .await;
    assert_eq!(sv_st, StatusCode::OK);
    assert_eq!(sv_json["target"], "local");

    let (sr_st, sr_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/search",
        Some(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(sr_st, StatusCode::OK);
    let direct_id = sr_json["candidates"]
        .as_array()
        .expect("cands")
        .iter()
        .find(|c| c["kind"] == "direct")
        .and_then(|c| c["id"].as_str())
        .expect("direct cand")
        .to_owned();
    let (rs_st, rs_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/resolve",
        Some(json!({ "candidateId": direct_id })),
    )
    .await;
    assert_eq!(rs_st, StatusCode::OK);
    assert_eq!(rs_json["kind"], "stream");
    let (sv2_st, _) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/save",
        Some(
            json!({ "token": rs_json["token"], "id": "clip:direct-rs", "title": "Matrix Direct" }),
        ),
    )
    .await;
    assert_eq!(sv2_st, StatusCode::OK);

    let (bad_st, _) =
        http_json_req(&base, Method::POST, "/v1/external/save", Some(json!({}))).await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    server.close().await;
    acquirer.close();
    host.shutdown().await;
    let _ = node.close().await;
    seeder.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_multi_file_stremio_and_torznab_distinct_ids_and_resolve_file_idx() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed_dir = dir.path().join("MultiFile");
    std::fs::create_dir_all(&seed_dir).expect("mkdir");
    let ep1 = vec![0x11u8; 65_536];
    let ep2 = vec![0x22u8; 73_728];
    std::fs::write(seed_dir.join("MultiFile.S01E01.mkv"), &ep1).expect("write ep1");
    std::fs::write(seed_dir.join("MultiFile.S01E02.mkv"), &ep2).expect("write ep2");

    let artifact = create_local_torrent(&seed_dir, Some(32_768))
        .await
        .expect("create multi-file torrent");
    assert_eq!(artifact.files.len(), 2);
    let ep1_idx = artifact
        .files
        .iter()
        .find(|(_, name, _)| name == "MultiFile.S01E01.mkv")
        .expect("S01E01 in torrent")
        .0;
    let ep2_idx = artifact
        .files
        .iter()
        .find(|(_, name, _)| name == "MultiFile.S01E02.mkv")
        .expect("S01E02 in torrent")
        .0;
    assert_ne!(ep1_idx, ep2_idx);

    let mut seeder_cfg = test_engine_cfg(&dir.path().join("seed-eng"));
    seeder_cfg.seeding_enabled = true;
    let seeder = TorrentEngine::new(seeder_cfg).await.expect("seeder");
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .expect("seed dir");
    let seeder_addr = local_peer_addr(seeder.listen_addr().expect("seeder addr"));

    let leech_cfg = test_engine_cfg(&dir.path().join("leech-eng"));
    let leech_eng = TorrentEngine::new(leech_cfg.clone()).await.expect("leech");
    let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(PeerHintResolver {
        inner: Arc::new(EmbeddedTorrentResolver::new(leech_eng, leech_cfg)),
        seeder_addr,
    });

    let ih = artifact.info_hash.clone();
    let ep1_len = ep1.len();
    let ep2_len = ep2.len();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let mock_port = listener.local_addr().expect("addr").port();
    let mock_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ih = ih.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ih = ih.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        if path.starts_with("/stremio/stream/") {
                            let body = json!({
                                "streams": [
                                    {
                                        "name": "MultiStremio\n1080p",
                                        "title": "MultiFile.S01E01.mkv",
                                        "infoHash": ih,
                                        "fileIdx": ep1_idx,
                                        "behaviorHints": {
                                            "filename": "MultiFile.S01E01.mkv",
                                            "videoSize": ep1_len
                                        }
                                    },
                                    {
                                        "name": "MultiStremio\n1080p",
                                        "title": "MultiFile.S01E02.mkv",
                                        "infoHash": ih,
                                        "fileIdx": ep2_idx,
                                        "behaviorHints": {
                                            "filename": "MultiFile.S01E02.mkv",
                                            "videoSize": ep2_len
                                        }
                                    }
                                ]
                            });
                            return Ok::<_, hyper::Error>(Response::new(Full::new(
                                bytes::Bytes::from(body.to_string()),
                            )));
                        }
                        if path == "/torznab" {
                            let xml = format!(
                                r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <item>
      <title>MultiFile.Complete.Season.01.1080p</title>
      <link>magnet:?xt=urn:btih:{ih}</link>
      <torznab:attr name="infohash" value="{ih}" />
      <torznab:attr name="size" value="{}" />
      <torznab:attr name="seeders" value="10" />
    </item>
  </channel>
</rss>"#,
                                ep1_len + ep2_len
                            );
                            return Ok(Response::new(Full::new(bytes::Bytes::from(xml))));
                        }
                        let mut resp =
                            Response::new(Full::new(bytes::Bytes::from_static(b"not found")));
                        *resp.status_mut() = StatusCode::NOT_FOUND;
                        Ok(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let node = Arc::new(MockUnifiedNode::default());
    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        },
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    }));

    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "shareMagnetIndex": true,
            "torrent": { "enabled": true, "dhtEnabled": false },
            "indexers": [
                { "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}/stremio"), "enabled": true },
                { "type": "torznab", "url": format!("http://127.0.0.1:{mock_port}/torznab"), "enabled": true }
            ]
        })),
    )
    .await
    .expect("timeout")
    .expect("config");

    let api = Arc::new(Api::<CoreNode>::new(Options {
        external: Some(Arc::clone(&host)),
        ..Options::default()
    }));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve");
    let base = server.url();

    let (sr_st, sr_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/search",
        Some(json!({ "id": "imdb:tt1234567:s01e01", "title": "MultiFile" })),
    )
    .await;
    assert_eq!(sr_st, StatusCode::OK);
    let same_hash: Vec<&Value> = sr_json["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .filter(|c| c["infoHash"] == artifact.info_hash)
        .collect();
    assert_eq!(
        same_hash.len(),
        3,
        "fileIdx 0, 1, and null must remain distinct candidates"
    );
    let c0 = same_hash
        .iter()
        .find(|c| c["fileIdx"] == ep1_idx)
        .expect("ep1_idx candidate");
    let c1 = same_hash
        .iter()
        .find(|c| c["fileIdx"] == ep2_idx)
        .expect("ep2_idx candidate");
    let c_null = same_hash
        .iter()
        .find(|c| c["fileIdx"].is_null())
        .expect("fileIdx null candidate");

    let id0 = c0["id"].as_str().expect("id0");
    let id1 = c1["id"].as_str().expect("id1");
    let id_null = c_null["id"].as_str().expect("id_null");
    assert_ne!(id0, id1, "fileIdx 0 and 1 must have distinct ids");
    assert_ne!(id0, id_null, "fileIdx 0 and null must have distinct ids");
    assert_ne!(id1, id_null, "fileIdx 1 and null must have distinct ids");

    let client: Client<HttpConnector, Full<bytes::Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();

    let (r0_st, r0_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/resolve",
        Some(json!({ "candidateId": id0 })),
    )
    .await;
    assert_eq!(r0_st, StatusCode::OK);
    assert_eq!(r0_json["filename"], "MultiFile.S01E01.mkv");
    assert_eq!(r0_json["sizeBytes"], ep1.len());
    let stream0_url = format!(
        "{base}{}",
        r0_json["streamUrl"].as_str().expect("streamUrl 0")
    );
    let resp0 = tokio::time::timeout(
        TEST_TIMEOUT,
        client.request(
            Request::builder()
                .method(Method::GET)
                .uri(&stream0_url)
                .body(Full::new(bytes::Bytes::new()))
                .expect("req0"),
        ),
    )
    .await
    .expect("stream0 timeout")
    .expect("stream0");
    assert_eq!(resp0.status(), StatusCode::OK);
    let bytes0 = resp0
        .into_body()
        .collect()
        .await
        .expect("bytes0")
        .to_bytes();
    assert_eq!(bytes0.as_ref(), ep1.as_slice(), "c0 must stream fileIdx 0");

    let (r1_st, r1_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/resolve",
        Some(json!({ "candidateId": id1 })),
    )
    .await;
    assert_eq!(r1_st, StatusCode::OK);
    assert_eq!(r1_json["filename"], "MultiFile.S01E02.mkv");
    assert_eq!(r1_json["sizeBytes"], ep2.len());
    let stream1_url = format!(
        "{base}{}",
        r1_json["streamUrl"].as_str().expect("streamUrl 1")
    );
    let resp1 = tokio::time::timeout(
        TEST_TIMEOUT,
        client.request(
            Request::builder()
                .method(Method::GET)
                .uri(&stream1_url)
                .body(Full::new(bytes::Bytes::new()))
                .expect("req1"),
        ),
    )
    .await
    .expect("stream1 timeout")
    .expect("stream1");
    assert_eq!(resp1.status(), StatusCode::OK);
    let bytes1 = resp1
        .into_body()
        .collect()
        .await
        .expect("bytes1")
        .to_bytes();
    assert_eq!(bytes1.as_ref(), ep2.as_slice(), "c1 must stream fileIdx 1");

    // A late publish from the initial search must not count as a publish from play.
    wait_for_publish(&node).await;
    assert!(
        !lock(&node.published_magnets).is_empty(),
        "initial search did not publish"
    );
    lock(&node.published_magnets).clear();

    // preferExternal: true skips P2P magnet search while still auto-publishing valid external magnets
    node.magnet_search_calls.store(0, Ordering::Release);
    let (pe_st, _pe_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/play",
        Some(
            json!({ "id": "imdb:tt1234567:s01e01", "title": "MultiFile", "preferExternal": true }),
        ),
    )
    .await;
    assert_eq!(pe_st, StatusCode::OK);
    wait_for_publish(&node).await;
    assert_eq!(node.magnet_search_calls.load(Ordering::Acquire), 0);
    assert!(
        !lock(&node.published_magnets).is_empty(),
        "preferExternal play should still auto-publish external magnets when shareMagnetIndex is enabled"
    );

    server.close().await;
    host.shutdown().await;
    seeder.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_stremio_negative_file_idx_normalizes_to_none_and_streams() {
    let dir = tempfile::tempdir().expect("tempdir");
    let standalone_bytes = vec![0x33u8; 65_536];
    let merged_bytes = vec![0x44u8; 73_728];
    let standalone_path = dir.path().join("NegIdx.Standalone.1080p.mkv");
    let merged_path = dir.path().join("NegIdx.Merged.1080p.mkv");
    std::fs::write(&standalone_path, &standalone_bytes).expect("write standalone");
    std::fs::write(&merged_path, &merged_bytes).expect("write merged");

    let art_standalone = create_local_torrent(&standalone_path, Some(32_768))
        .await
        .expect("create standalone torrent");
    let art_merged = create_local_torrent(&merged_path, Some(32_768))
        .await
        .expect("create merged torrent");

    let mut seeder_cfg = test_engine_cfg(&dir.path().join("seed-eng"));
    seeder_cfg.seeding_enabled = true;
    let seeder = TorrentEngine::new(seeder_cfg).await.expect("seeder");
    seeder
        .seed_local_directory(
            art_standalone.torrent_bytes.clone(),
            &art_standalone.output_folder,
        )
        .await
        .expect("seed standalone");
    seeder
        .seed_local_directory(art_merged.torrent_bytes.clone(), &art_merged.output_folder)
        .await
        .expect("seed merged");
    let seeder_addr = local_peer_addr(seeder.listen_addr().expect("seeder addr"));

    let leech_cfg = test_engine_cfg(&dir.path().join("leech-eng"));
    let leech_eng = TorrentEngine::new(leech_cfg.clone()).await.expect("leech");
    let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(PeerHintResolver {
        inner: Arc::new(EmbeddedTorrentResolver::new(leech_eng, leech_cfg)),
        seeder_addr,
    });

    let ih_s = art_standalone.info_hash.clone();
    let ih_m = art_merged.info_hash.clone();
    let len_s = standalone_bytes.len();
    let len_m = merged_bytes.len();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let mock_port = listener.local_addr().expect("addr").port();
    let mock_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ih_s = ih_s.clone();
            let ih_m = ih_m.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ih_s = ih_s.clone();
                    let ih_m = ih_m.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        if path.starts_with("/stremio/stream/") {
                            let body = json!({
                                "streams": [
                                    {
                                        "name": "NegStremio\n1080p",
                                        "title": "NegIdx.Standalone.1080p.mkv",
                                        "infoHash": ih_s.to_ascii_uppercase(),
                                        "fileIdx": -1,
                                        "behaviorHints": {
                                            "filename": "NegIdx.Standalone.1080p.mkv",
                                            "videoSize": len_s
                                        }
                                    },
                                    {
                                        "name": "NegStremio\n1080p",
                                        "title": "NegIdx.Merged.1080p.mkv",
                                        "infoHash": ih_m.to_ascii_uppercase(),
                                        "fileIdx": -1,
                                        "behaviorHints": {
                                            "filename": "NegIdx.Merged.1080p.mkv",
                                            "videoSize": len_m
                                        }
                                    }
                                ]
                            });
                            return Ok::<_, hyper::Error>(Response::new(Full::new(
                                bytes::Bytes::from(body.to_string()),
                            )));
                        }
                        if path == "/torznab" {
                            let ih_m_upper = ih_m.to_ascii_uppercase();
                            let xml = format!(
                                r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <item>
      <title>NegIdx.Merged.1080p.mkv</title>
      <link>magnet:?xt=urn:btih:{ih_m_upper}</link>
      <torznab:attr name="infohash" value="{ih_m_upper}" />
      <torznab:attr name="size" value="{len_m}" />
      <torznab:attr name="seeders" value="12" />
    </item>
  </channel>
</rss>"#
                            );
                            return Ok(Response::new(Full::new(bytes::Bytes::from(xml))));
                        }
                        let mut resp =
                            Response::new(Full::new(bytes::Bytes::from_static(b"not found")));
                        *resp.status_mut() = StatusCode::NOT_FOUND;
                        Ok(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let node = Arc::new(MockUnifiedNode::default());
    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        },
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    }));

    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "shareMagnetIndex": false,
            "torrent": { "enabled": true, "dhtEnabled": false },
            "indexers": [
                { "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}/stremio"), "enabled": true },
                { "type": "torznab", "url": format!("http://127.0.0.1:{mock_port}/torznab"), "enabled": true }
            ]
        })),
    )
    .await
    .expect("timeout")
    .expect("config");

    let api = Arc::new(Api::<CoreNode>::new(Options {
        external: Some(Arc::clone(&host)),
        ..Options::default()
    }));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve");
    let base = server.url();

    let (sr_st, sr_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/search",
        Some(json!({ "id": "imdb:tt2345678", "title": "NegIdx" })),
    )
    .await;
    assert_eq!(sr_st, StatusCode::OK);

    let cands = sr_json["candidates"].as_array().expect("candidates");
    let standalone_matches: Vec<&Value> = cands
        .iter()
        .filter(|c| c["infoHash"] == art_standalone.info_hash)
        .collect();
    assert_eq!(standalone_matches.len(), 1);
    let cand_s = standalone_matches[0];
    assert!(
        cand_s["fileIdx"].is_null(),
        "standalone Stremio fileIdx -1 must normalize to null, got {:?}",
        cand_s["fileIdx"]
    );

    let merged_matches: Vec<&Value> = cands
        .iter()
        .filter(|c| c["infoHash"] == art_merged.info_hash)
        .collect();
    assert_eq!(
        merged_matches.len(),
        1,
        "Stremio fileIdx -1 and Torznab fileIdx null must merge"
    );
    let cand_m = merged_matches[0];
    assert!(
        cand_m["fileIdx"].is_null(),
        "merged Stremio fileIdx -1 + Torznab fileIdx null must normalize to null, got {:?}",
        cand_m["fileIdx"]
    );

    let client: Client<HttpConnector, Full<bytes::Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();

    for (cand, expected, label) in [
        (cand_s, standalone_bytes.as_slice(), "standalone"),
        (cand_m, merged_bytes.as_slice(), "merged"),
    ] {
        let cid = cand["id"].as_str().expect("candidate id");
        let (r_st, r_json) = http_json_req(
            &base,
            Method::POST,
            "/v1/external/resolve",
            Some(json!({ "candidateId": cid })),
        )
        .await;
        assert_eq!(r_st, StatusCode::OK, "{label} resolve must return 200");
        assert_eq!(r_json["kind"], "stream");
        assert_eq!(r_json["sizeBytes"], expected.len());
        let stream_url = format!("{base}{}", r_json["streamUrl"].as_str().expect("streamUrl"));
        let resp = tokio::time::timeout(
            TEST_TIMEOUT,
            client.request(
                Request::builder()
                    .method(Method::GET)
                    .uri(&stream_url)
                    .body(Full::new(bytes::Bytes::new()))
                    .expect("req"),
            ),
        )
        .await
        .expect("stream timeout")
        .expect("stream");
        assert_eq!(resp.status(), StatusCode::OK);
        let got = resp.into_body().collect().await.expect("bytes").to_bytes();
        assert_eq!(got.as_ref(), expected, "{label} must stream exact bytes");
    }

    server.close().await;
    host.shutdown().await;
    seeder.shutdown().await;
    mock_handle.abort();
}

#[tokio::test]
async fn invalid_btih_and_zero_hash_magnets_are_not_indexed_to_p2p() {
    let dir = tempfile::tempdir().expect("tempdir");
    let valid_hash = "0123456789abcdef0123456789abcdef01234567";
    let bad_z = "z".repeat(40);
    let zero_hash = "0".repeat(40);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let mock_port = listener.local_addr().expect("addr").port();
    let mock_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let bad_z = bad_z.clone();
            let zero_hash = zero_hash.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |_req: Request<Incoming>| {
                    let bad_z = bad_z.clone();
                    let zero_hash = zero_hash.clone();
                    async move {
                        let xml = format!(
                            r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <item>
      <title>BadNonHex.1080p.mkv</title>
      <torznab:attr name="magneturl" value="magnet:?xt=urn:btih:{bad_z}&amp;dn=BadNonHex" />
    </item>
    <item>
      <title>ZeroHash.1080p.mkv</title>
      <torznab:attr name="infohash" value="{zero_hash}" />
    </item>
    <item>
      <title>ValidFilm.1080p.mkv</title>
      <torznab:attr name="infohash" value="{valid_hash}" />
    </item>
  </channel>
</rss>"#
                        );
                        Ok::<_, hyper::Error>(Response::new(Full::new(bytes::Bytes::from(xml))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let node = Arc::new(MockUnifiedNode::default());
    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        },
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: None,
        allow_private_urls: true,
        onchange: None,
    }));

    tokio::time::timeout(
        TEST_TIMEOUT,
        host.update_config(json!({
            "shareMagnetIndex": true,
            "indexers": [
                { "type": "torznab", "url": format!("http://127.0.0.1:{mock_port}/torznab"), "enabled": true }
            ]
        })),
    )
    .await
    .expect("timeout")
    .expect("config");

    let api = Arc::new(Api::<CoreNode>::new(Options {
        external: Some(Arc::clone(&host)),
        ..Options::default()
    }));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve");
    let base = server.url();

    let (status, body) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/search",
        Some(json!({ "id": "imdb:tt0133093", "title": "ValidFilm" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cands = body["candidates"].as_array().expect("candidates");
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0]["infoHash"], valid_hash);

    wait_for_publish(&node).await;
    let published = lock(&node.published_magnets).clone();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].info_hash, valid_hash);

    server.close().await;
    host.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn c09_debrid_miss_bt_fallback_does_not_poison_prewarm_cache() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed_dir = dir.path().join("seed-files");
    std::fs::create_dir_all(&seed_dir).expect("mkdir");
    let media = vec![0x51u8; 64 * 1024];
    std::fs::write(seed_dir.join("The.Matrix.1999.1080p.mkv"), &media).expect("write");

    let artifact = create_local_torrent(&seed_dir, Some(65_536))
        .await
        .expect("create torrent");
    let mut seeder_cfg = test_engine_cfg(&dir.path().join("seed-eng"));
    seeder_cfg.seeding_enabled = true;
    let seeder = TorrentEngine::new(seeder_cfg).await.expect("seeder");
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .expect("seed dir");
    let seeder_addr = local_peer_addr(seeder.listen_addr().expect("seeder addr"));

    let leech_cfg = test_engine_cfg(&dir.path().join("leech-eng"));
    let leech_eng = TorrentEngine::new(leech_cfg.clone()).await.expect("leech");
    let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(PeerHintResolver {
        inner: Arc::new(EmbeddedTorrentResolver::new(leech_eng, leech_cfg)),
        seeder_addr,
    });

    let rd_cached = Arc::new(AtomicBool::new(false));
    let rd_cached_srv = Arc::clone(&rd_cached);
    let ih = artifact.info_hash.clone();
    let media_srv = media.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let mock_port = listener.local_addr().expect("addr").port();
    let mock_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let rd_cached = Arc::clone(&rd_cached_srv);
            let ih = ih.clone();
            let media = media_srv.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let rd_cached = Arc::clone(&rd_cached);
                    let ih = ih.clone();
                    let media = media.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let resp = if path.starts_with("/stremio/") {
                            Response::new(Full::new(bytes::Bytes::from(
                                json!({
                                    "streams": [{
                                        "infoHash": ih,
                                        "title": "The.Matrix.1999.1080p.WEB-DL",
                                        "fileIdx": 0
                                    }]
                                })
                                .to_string(),
                            )))
                        } else if path.starts_with("/rd/torrents/instantAvailability/") {
                            if rd_cached.load(Ordering::Acquire) {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({ ih: { "rd": [{ "1": { "filename": "matrix.mkv", "filesize": media.len() } }] } }).to_string(),
                                )))
                            } else {
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(bytes::Bytes::new()))
                                    .expect("404")
                            }
                        } else if path == "/rd/torrents/addMagnet" {
                            Response::new(Full::new(bytes::Bytes::from(
                                json!({ "id": "rd-torrent-1" }).to_string(),
                            )))
                        } else if path == "/rd/torrents/selectFiles/rd-torrent-1" {
                            Response::builder()
                                .status(StatusCode::NO_CONTENT)
                                .body(Full::new(bytes::Bytes::new()))
                                .expect("204")
                        } else if path == "/rd/torrents/info/rd-torrent-1" {
                            if rd_cached.load(Ordering::Acquire) {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({
                                        "status": "downloaded",
                                        "links": ["https://rd.example/link/1"],
                                        "files": [{ "id": 1, "path": "/The.Matrix.1999.1080p.mkv", "bytes": media.len(), "selected": 1 }]
                                    })
                                    .to_string(),
                                )))
                            } else {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({
                                        "status": "queued",
                                        "links": [],
                                        "files": [{ "id": 1, "path": "/The.Matrix.1999.1080p.mkv", "bytes": media.len(), "selected": 1 }]
                                    })
                                    .to_string(),
                                )))
                            }
                        } else if path == "/rd/unrestrict/link" {
                            Response::new(Full::new(bytes::Bytes::from(
                                json!({
                                    "download": format!("http://127.0.0.1:{mock_port}/cdn/matrix.mkv"),
                                    "filename": "The.Matrix.1999.1080p.mkv",
                                    "filesize": media.len()
                                })
                                .to_string(),
                            )))
                        } else if path == "/cdn/matrix.mkv" {
                            Response::new(Full::new(bytes::Bytes::from(media)))
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(bytes::Bytes::new()))
                                .expect("404")
                        };
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: Arc::new(|| None),
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    }));
    host.update_config(json!({
        "torrent": { "enabled": true, "dhtEnabled": false },
        "debrid": [{ "type": "realdebrid", "apiKey": "rd-key", "baseUrl": format!("http://127.0.0.1:{mock_port}/rd"), "enabled": true }],
        "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}/stremio"), "enabled": true }]
    }))
    .await
    .expect("config");

    let first = host
        .resolve_play(json!({ "id": "imdb:tt0133093", "title": "The Matrix", "year": 1999 }))
        .await
        .expect("first play");
    match first {
        PlayResponse::External { provider, .. } => assert_eq!(provider, "bittorrent"),
        PlayResponse::PearTube { .. } => panic!("expected external fallback"),
    }

    rd_cached.store(true, Ordering::Release);
    let second = host
        .resolve_play(json!({ "id": "imdb:tt0133093", "title": "The Matrix", "year": 1999 }))
        .await
        .expect("second play without skipCache");
    match second {
        PlayResponse::External { provider, .. } => assert_eq!(provider, "realdebrid"),
        PlayResponse::PearTube { .. } => panic!("expected realdebrid play"),
    }

    host.shutdown().await;
    seeder.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn c14_save_torrent_to_home_relay_forwards_stream_url_when_enabled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed_dir = dir.path().join("seed-files");
    std::fs::create_dir_all(&seed_dir).expect("mkdir");
    let media = vec![0x61u8; 64 * 1024];
    std::fs::write(seed_dir.join("Matrix.1999.1080p.mkv"), &media).expect("write");

    let artifact = create_local_torrent(&seed_dir, Some(65_536))
        .await
        .expect("create torrent");
    let mut seeder_cfg = test_engine_cfg(&dir.path().join("seed-eng"));
    seeder_cfg.seeding_enabled = true;
    let seeder = TorrentEngine::new(seeder_cfg).await.expect("seeder");
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .expect("seed dir");
    let seeder_addr = local_peer_addr(seeder.listen_addr().expect("seeder addr"));

    // Home relay (Relay A)
    let node_a_dir = dir.path().join("node-a");
    std::fs::create_dir_all(&node_a_dir).expect("mkdir node-a");
    let node_a = tokio::time::timeout(
        TEST_TIMEOUT,
        create_node(json!({ "storage": node_a_dir.display().to_string(), "ephemeral": true })),
    )
    .await
    .expect("node_a timeout")
    .expect("node_a");
    let acquirer_a = Acquirer::new(
        node_a.clone(),
        Arc::new(LocalJobFiles::new(dir.path().join("jobs-a.json"))),
        Arc::new(UbitPages {
            ubit: String::new(),
        }),
        Arc::new(HyperHttp {
            allow_private_urls: true,
        }),
        Arc::new(NodeStreams),
        Arc::new(OsRandom),
        AcquireOptions {
            concurrency: 2,
            default_channel: true,
            ..AcquireOptions::default()
        },
    );
    let blob_a = *node_a.blob_server();
    let api_a = Arc::new(Api::with_node(
        Options {
            blob: Some(BlobAddr::new(blob_a.ip().to_string(), blob_a.port())),
            acquirer: Some(Arc::new(AcquirerHttpBridge(acquirer_a.clone()))),
            api_token: Some("home-tok".to_owned()),
            ..Options::default()
        },
        node_a.clone(),
    ));
    let server_a = api_a
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve a");
    let base_a = server_a.url();

    // Relay B with embedded BT
    let leech_cfg = test_engine_cfg(&dir.path().join("leech-eng"));
    let leech_eng = TorrentEngine::new(leech_cfg.clone()).await.expect("leech");
    let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(PeerHintResolver {
        inner: Arc::new(EmbeddedTorrentResolver::new(leech_eng, leech_cfg)),
        seeder_addr,
    });
    let ix_calls = Arc::new(AtomicUsize::new(0));
    let (mock_port, mock_handle) =
        start_mock_http(artifact.info_hash.clone(), media.clone(), ix_calls).await;

    let host_b = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext-b"),
        node: Arc::new(|| None),
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    }));
    let api_b = Arc::new(Api::<CoreNode>::new(Options {
        external: Some(Arc::clone(&host_b)),
        ..Options::default()
    }));
    let server_b = api_b
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve b");
    let base_b = server_b.url();

    // When homeRelay.enabled=false (even with non-empty url), target='relay' must still 400
    host_b
        .update_config(json!({
            "torrent": { "enabled": true, "dhtEnabled": false },
            "homeRelay": { "enabled": false, "url": base_a, "apiToken": "home-tok" },
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}/stremio"), "enabled": true }]
        }))
        .await
        .expect("cfg disabled");
    let (pl_st, pl_json) = http_json_req(
        &base_b,
        Method::POST,
        "/v1/external/play",
        Some(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(pl_st, StatusCode::OK);
    let tok = pl_json["token"].as_str().expect("token").to_owned();

    let (err_st, _) = http_json_req(
        &base_b,
        Method::POST,
        "/v1/external/save",
        Some(json!({ "token": tok, "target": "relay", "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(err_st, StatusCode::BAD_REQUEST);

    // Enable homeRelay -> target='relay' succeeds and Relay A completes ingestion
    host_b
        .update_config(json!({
            "homeRelay": { "enabled": true, "url": base_a, "apiToken": "home-tok" }
        }))
        .await
        .expect("cfg enabled");

    let (ok_st, ok_json) = http_json_req(
        &base_b,
        Method::POST,
        "/v1/external/save",
        Some(json!({ "token": tok, "target": "relay", "id": "imdb:tt0133093", "title": "The Matrix" })),
    )
    .await;
    assert_eq!(ok_st, StatusCode::OK, "save failed: {ok_json}");
    assert_eq!(ok_json["target"], "relay");
    let job_id = ok_json["job"]["jobId"].as_str().expect("jobId").to_owned();

    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if let Some(job) = acquirer_a.get(&job_id) {
                let st = job.get("status").and_then(Value::as_str).unwrap_or("");
                if st == "done" {
                    break;
                }
                assert_ne!(st, "error", "relay A job failed: {:?}", job.get("error"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("relay A job timeout");

    let hits = node_a
        .search(Some("imdb:tt0133093"), SearchOptions::default())
        .await
        .expect("search node_a");
    assert_eq!(hits.len(), 1);

    server_b.close().await;
    server_a.close().await;
    host_b.shutdown().await;
    acquirer_a.close();
    let _ = node_a.close().await;
    seeder.shutdown().await;
    mock_handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn prewarm_sets_prewarmed_flag_only_on_cache_hit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ix_calls = Arc::new(AtomicUsize::new(0));
    let rd_calls = Arc::new(AtomicUsize::new(0));
    let media = vec![0x55u8; 32 * 1024];
    let info_hash = "0123456789abcdef0123456789abcdef01234567".to_owned();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let mock_port = listener.local_addr().expect("addr").port();
    let ix_srv = Arc::clone(&ix_calls);
    let rd_srv = Arc::clone(&rd_calls);
    let media_srv = media.clone();
    let ih_srv = info_hash.clone();
    let mock_handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ix_c = Arc::clone(&ix_srv);
            let rd_c = Arc::clone(&rd_srv);
            let media_c = media_srv.clone();
            let ih = ih_srv.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ix_c = Arc::clone(&ix_c);
                    let rd_c = Arc::clone(&rd_c);
                    let media_c = media_c.clone();
                    let ih = ih.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let resp = if path == "/stremio/manifest.json" {
                            Response::new(Full::new(bytes::Bytes::from(
                                json!({ "id": "mock.prewarm", "name": "MockPrewarm" }).to_string(),
                            )))
                        } else if path.starts_with("/stremio/stream/") {
                            ix_c.fetch_add(1, Ordering::AcqRel);
                            Response::new(Full::new(bytes::Bytes::from(
                                json!({
                                    "streams": [{
                                        "infoHash": ih,
                                        "title": "Prewarm.Test.2024.1080p.WEB-DL",
                                        "fileIdx": 0,
                                        "behaviorHints": {
                                            "filename": "Prewarm.Test.2024.1080p.mkv",
                                            "videoSize": media_c.len()
                                        }
                                    }]
                                })
                                .to_string(),
                            )))
                        } else if path.starts_with("/rd/") {
                            rd_c.fetch_add(1, Ordering::AcqRel);
                            if path.starts_with("/rd/torrents/instantAvailability/") {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({ ih: { "rd": [{ "1": { "filename": "prewarm.mkv", "filesize": media_c.len() } }] } }).to_string(),
                                )))
                            } else if path == "/rd/torrents/addMagnet" {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({ "id": "rd-prewarm-1" }).to_string(),
                                )))
                            } else if path == "/rd/torrents/selectFiles/rd-prewarm-1" {
                                Response::builder()
                                    .status(StatusCode::NO_CONTENT)
                                    .body(Full::new(bytes::Bytes::new()))
                                    .expect("204")
                            } else if path == "/rd/torrents/info/rd-prewarm-1" {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({
                                        "status": "downloaded",
                                        "links": ["https://rd.example/link/prewarm"],
                                        "files": [{ "id": 1, "path": "/Prewarm.Test.2024.1080p.mkv", "bytes": media_c.len(), "selected": 1 }]
                                    })
                                    .to_string(),
                                )))
                            } else if path == "/rd/unrestrict/link" {
                                Response::new(Full::new(bytes::Bytes::from(
                                    json!({
                                        "download": format!("http://127.0.0.1:{mock_port}/cdn/prewarm.mkv"),
                                        "filename": "Prewarm.Test.2024.1080p.mkv",
                                        "filesize": media_c.len()
                                    })
                                    .to_string(),
                                )))
                            } else {
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(bytes::Bytes::new()))
                                    .expect("404")
                            }
                        } else if path == "/cdn/prewarm.mkv" {
                            Response::new(Full::new(bytes::Bytes::from(media_c)))
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(bytes::Bytes::new()))
                                .expect("404")
                        };
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let host = Arc::new(ExternalHost::open(ExternalOptions {
        storage: dir.path().join("ext"),
        node: Arc::new(|| None),
        acquirer: Arc::new(|| None),
        settings: Arc::new(DefaultExternalSettings),
        native_torrent_resolver: None,
        allow_private_urls: true,
        onchange: None,
    }));
    let api = Arc::new(Api::<CoreNode>::new(Options {
        external: Some(Arc::clone(&host)),
        ..Options::default()
    }));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve");
    let base = server.url();

    let (cfg_st, _) = http_json_req(
        &base,
        Method::PUT,
        "/v1/external/config",
        Some(json!({
            "torrent": { "enabled": false, "dhtEnabled": false },
            "debrid": [{
                "type": "realdebrid",
                "apiKey": "rd-key",
                "baseUrl": format!("http://127.0.0.1:{mock_port}/rd"),
                "enabled": true
            }],
            "indexers": [{
                "type": "stremio",
                "url": format!("http://127.0.0.1:{mock_port}/stremio"),
                "enabled": true
            }]
        })),
    )
    .await;
    assert_eq!(cfg_st, StatusCode::OK);

    // Non-cached play must NOT set prewarmed: true
    let (uncached_st, uncached_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/play",
        Some(json!({ "id": "imdb:tt4000001", "title": "Prewarm Uncached", "year": 2024 })),
    )
    .await;
    assert_eq!(
        uncached_st,
        StatusCode::OK,
        "uncached play: {uncached_json}"
    );
    assert_eq!(uncached_json["provider"], "realdebrid");
    assert!(
        uncached_json.get("prewarmed").is_none(),
        "uncached play should omit prewarmed, got: {uncached_json}"
    );
    assert!(ix_calls.load(Ordering::Acquire) > 0);
    assert!(rd_calls.load(Ordering::Acquire) > 0);

    // Explicit prewarm succeeds, and subsequent play returns prewarmed == true with 0 indexer/RD hits
    let (pw_st, pw_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/prewarm",
        Some(json!({ "id": "imdb:tt4000002", "title": "Prewarm Explicit", "year": 2024 })),
    )
    .await;
    assert_eq!(pw_st, StatusCode::OK, "prewarm failed: {pw_json}");
    assert_eq!(pw_json["ok"], true);
    assert_eq!(pw_json["cached"], false);

    ix_calls.store(0, Ordering::Release);
    rd_calls.store(0, Ordering::Release);

    let (warmed_st, warmed_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/play",
        Some(json!({ "id": "imdb:tt4000002", "title": "Prewarm Explicit", "year": 2024 })),
    )
    .await;
    assert_eq!(warmed_st, StatusCode::OK, "warmed play: {warmed_json}");
    assert_eq!(warmed_json["provider"], "realdebrid");
    assert_eq!(warmed_json["prewarmed"], true);
    assert_eq!(ix_calls.load(Ordering::Acquire), 0);
    assert_eq!(rd_calls.load(Ordering::Acquire), 0);

    // skipCache: true bypasses cache and must NOT set prewarmed: true
    let (skip_st, skip_json) = http_json_req(
        &base,
        Method::POST,
        "/v1/external/play",
        Some(json!({ "id": "imdb:tt4000002", "title": "Prewarm Explicit", "year": 2024, "skipCache": true })),
    )
    .await;
    assert_eq!(skip_st, StatusCode::OK, "skipCache play: {skip_json}");
    assert!(
        skip_json.get("prewarmed").is_none(),
        "skipCache play should omit prewarmed, got: {skip_json}"
    );
    assert!(ix_calls.load(Ordering::Acquire) > 0);
    assert!(rd_calls.load(Ordering::Acquire) > 0);

    server.close().await;
    host.shutdown().await;
    mock_handle.abort();
}
