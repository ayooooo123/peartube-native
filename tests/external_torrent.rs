use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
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
    ExternalAcquirer, ExternalError, ExternalHost, ExternalNode, ExternalOptions,
};
use peartube_native::http::{Acquirer as HttpAcquirer, Api, BlobAddr, HttpError, Options};
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, NodeStreams, create_node};
use peartube_torrent::engine::create_local_torrent;
use peartube_torrent::{TorrentEngine, TorrentEngineConfig};
use serde_json::{Value, json};
use tokio::net::TcpListener;

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (i, b) in out.iter_mut().enumerate() {
        let v = (i as u64)
            .wrapping_mul(6364136223846793005)
            .wrapping_add(u64::from(seed) << 24)
            .wrapping_add(1442695040888963407);
        *b = (v >> 32) as u8;
    }
    out
}

fn local_peer_addr(addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        if addr.is_ipv6() {
            SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], addr.port()))
        } else {
            SocketAddr::from(([127, 0, 0, 1], addr.port()))
        }
    } else {
        addr
    }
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
        prewarm_bytes: 512 * 1024,
        ..TorrentEngineConfig::default()
    }
}

struct PeerHintResolver {
    inner: Arc<EmbeddedTorrentResolver>,
    seeder_addr: SocketAddr,
    last_private_routing: Arc<AtomicBool>,
    last_dht_effective: Arc<AtomicBool>,
}

impl PeerHintResolver {
    fn new(inner: Arc<EmbeddedTorrentResolver>, seeder_addr: SocketAddr) -> Arc<Self> {
        Arc::new(Self {
            inner,
            seeder_addr,
            last_private_routing: Arc::new(AtomicBool::new(false)),
            last_dht_effective: Arc::new(AtomicBool::new(false)),
        })
    }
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
        cfg: &'a TorrentConfig,
        private_routing: bool,
    ) -> BoxFuture<'a, Result<(), ExternalError>> {
        self.last_private_routing
            .store(private_routing, Ordering::Release);
        self.last_dht_effective
            .store(cfg.dht_enabled && !private_routing, Ordering::Release);
        self.inner.update_config(cfg, private_routing)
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

async fn http_call(
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (u16, HashMap<String, String>, Bytes) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let mut builder = Request::builder().method(method).uri(url);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let payload = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Bytes::from(v.to_string())
        }
        None => Bytes::new(),
    };
    let req = builder.body(Full::new(payload)).expect("build request");
    let resp = tokio::time::timeout(TEST_TIMEOUT, client.request(req))
        .await
        .expect("http timeout")
        .expect("http response");
    let status = resp.status().as_u16();
    let mut hdrs = HashMap::new();
    for (k, v) in resp.headers() {
        if let Ok(s) = v.to_str() {
            hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_owned());
        }
    }
    let bytes = tokio::time::timeout(TEST_TIMEOUT, resp.into_body().collect())
        .await
        .expect("body timeout")
        .expect("body collect")
        .to_bytes();
    (status, hdrs, bytes)
}

async fn start_stremio_mock(
    info_hash: String,
    file_idx: usize,
    title: String,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let ih = info_hash.clone();
            let t = title.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let ih = ih.clone();
                    let t = t.clone();
                    async move {
                        let path = req.uri().path();
                        let resp = if path.ends_with("/manifest.json") {
                            Response::new(Full::new(Bytes::from(
                                json!({ "id": "mock.stremio", "name": "MockStremio", "version": "1.0.0" })
                                    .to_string(),
                            )))
                        } else if path.contains("/stream/") {
                            Response::new(Full::new(Bytes::from(
                                json!({
                                    "streams": [{
                                        "name": "MockStremio 1080p",
                                        "title": t,
                                        "infoHash": ih,
                                        "fileIdx": file_idx,
                                    }]
                                })
                                .to_string(),
                            )))
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("404")
                        };
                        Ok::<_, std::convert::Infallible>(resp)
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

async fn setup_stack(
    dir: &std::path::Path,
    private_routing: bool,
    cache_max_bytes_override: Option<u64>,
    seeder_addr: Option<SocketAddr>,
) -> (
    Arc<CoreNode>,
    Arc<ExternalHost>,
    Option<Arc<PeerHintResolver>>,
    peartube_native::http::ApiServer,
    Acquirer<CoreNode>,
) {
    let node_dir = dir.join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let node = tokio::time::timeout(
        TEST_TIMEOUT,
        create_node(json!({
            "storage": node_dir.display().to_string(),
            "privateRouting": private_routing,
            "ephemeral": true,
        })),
    )
    .await
    .expect("create_node timeout")
    .expect("create_node");

    let mut eng_cfg = test_engine_cfg(&dir.join("torrent-cache"));
    eng_cfg.cache_max_bytes_override = cache_max_bytes_override;
    let engine = TorrentEngine::new(eng_cfg.clone()).await.expect("engine");
    let embedded = Arc::new(EmbeddedTorrentResolver::new(engine, eng_cfg));
    let hint_resolver = seeder_addr.map(|addr| PeerHintResolver::new(embedded.clone(), addr));
    let resolver: Arc<dyn NativeTorrentResolver> = match &hint_resolver {
        Some(r) => r.clone(),
        None => embedded,
    };

    let acquirer_slot = Arc::new(std::sync::Mutex::new(None::<Acquirer<CoreNode>>));
    let external = ExternalHost::open(ExternalOptions {
        storage: dir.to_path_buf(),
        node: {
            let n = node.clone();
            Arc::new(move || Some(Arc::new(CoreExternalNode(n.clone())) as Arc<dyn ExternalNode>))
        },
        acquirer: {
            let slot = acquirer_slot.clone();
            Arc::new(move || {
                slot.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .map(|a| Arc::new(CoreExternalAcquirer(a)) as Arc<dyn ExternalAcquirer>)
            })
        },
        settings: LiveExternalSettings::new(Arc::new(AtomicBool::new(false)), String::new()),
        native_torrent_resolver: Some(resolver),
        allow_private_urls: true,
        onchange: None,
    });
    external.apply_torrent_config().await;

    let acquirer = Acquirer::new(
        node.clone(),
        Arc::new(LocalJobFiles::new(dir.join("jobs.json"))),
        Arc::new(UbitPages {
            ubit: String::new(),
        }),
        Arc::new(ExternalHttpOpen::new(
            Arc::downgrade(&external),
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
    *acquirer_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(acquirer.clone());

    let blob = *node.blob_server();
    let api = Arc::new(Api::with_node(
        Options {
            loopback_owner: true,
            blob: Some(BlobAddr::new(blob.ip().to_string(), blob.port())),
            acquirer: Some(Arc::new(AcquirerHttpBridge(acquirer.clone()))),
            external: Some(external.clone()),
            ..Options::default()
        },
        node.clone(),
    ));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve api");

    (node, external, hint_resolver, server, acquirer)
}

#[tokio::test(flavor = "multi_thread")]
async fn embedded_status_config_toggle_and_owner_guard() {
    let dir = tempfile::tempdir().unwrap();
    let (node, external, _, server, acquirer) = setup_stack(dir.path(), false, None, None).await;
    let base = server.url();

    // Non-owner host / cross-origin rejected on /v1/external/config
    let (st_bad_host, _, _) = http_call(
        Method::GET,
        &format!("{base}/v1/external/config"),
        &[("host", "evil.example")],
        None,
    )
    .await;
    assert_eq!(st_bad_host, 403);

    let (st_get, _, body_get) = http_call(
        Method::GET,
        &format!("{base}/v1/external/config"),
        &[],
        None,
    )
    .await;
    assert_eq!(st_get, 200);
    let cfg_val: Value = serde_json::from_slice(&body_get).unwrap();
    assert_eq!(cfg_val["capabilities"]["torrent"]["mode"], "embedded");
    assert_eq!(cfg_val["capabilities"]["torrent"]["available"], true);
    assert_eq!(cfg_val["capabilities"]["torrent"]["enabled"], true);

    // Disable embedded torrent
    let (st_put, _, body_put) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({ "torrent": { "enabled": false } })),
    )
    .await;
    assert_eq!(st_put, 200);
    let put_val: Value = serde_json::from_slice(&body_put).unwrap();
    assert_eq!(put_val["capabilities"]["torrent"]["mode"], "disabled");
    assert_eq!(put_val["capabilities"]["torrent"]["available"], false);

    let (st_test_off, _, _) = http_call(
        Method::POST,
        &format!("{base}/v1/external/test"),
        &[],
        Some(json!({ "kind": "torrent" })),
    )
    .await;
    assert_eq!(st_test_off, 400);

    // Re-enable
    let (st_put2, _, body_put2) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({ "torrent": { "enabled": true } })),
    )
    .await;
    assert_eq!(st_put2, 200);
    let put_val2: Value = serde_json::from_slice(&body_put2).unwrap();
    assert_eq!(put_val2["capabilities"]["torrent"]["mode"], "embedded");

    let (st_test_on, _, _) = http_call(
        Method::POST,
        &format!("{base}/v1/external/test"),
        &[],
        Some(json!({ "kind": "torrent" })),
    )
    .await;
    assert_eq!(st_test_on, 200);

    server.close().await;
    acquirer.close();
    external.shutdown().await;
    let _ = node.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn magnet_resolve_file_idx_and_http_206_ranges() {
    let seed_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();

    let ep2_bytes = deterministic_bytes(16 * 1024 * 1024, 31);
    std::fs::write(
        seed_dir.path().join("00_sample.txt"),
        deterministic_bytes(128 * 1024, 1),
    )
    .unwrap();
    std::fs::write(
        seed_dir.path().join("Show.S01E01.1080p.mkv"),
        deterministic_bytes(1024 * 1024, 2),
    )
    .unwrap();
    std::fs::write(seed_dir.path().join("Show.S01E02.1080p.mkv"), &ep2_bytes).unwrap();

    let artifact = create_local_torrent(seed_dir.path(), Some(262_144))
        .await
        .unwrap();
    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());

    let ep2_idx = artifact
        .files
        .iter()
        .find(|(_, name, _)| name == "Show.S01E02.1080p.mkv")
        .map(|(idx, _, _)| *idx)
        .unwrap();

    let (mock_port, mock_srv) = start_stremio_mock(
        artifact.info_hash.clone(),
        ep2_idx,
        "Show.S01E02.1080p.BluRay.x264.mkv".to_owned(),
    )
    .await;

    let (node, external, _, server, acquirer) =
        setup_stack(app_dir.path(), false, None, Some(seeder_addr)).await;
    let base = server.url();

    let (st_cfg, _, _) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}") }],
            "torrent": { "dhtEnabled": false },
        })),
    )
    .await;
    assert_eq!(st_cfg, 200);

    let (st_search, _, body_search) = http_call(
        Method::POST,
        &format!("{base}/v1/external/search"),
        &[],
        Some(json!({ "id": "imdb:tt0903747:s01e02", "title": "Show" })),
    )
    .await;
    assert_eq!(st_search, 200);
    let search_val: Value = serde_json::from_slice(&body_search).unwrap();
    let cid = search_val["candidates"][0]["id"]
        .as_str()
        .expect("candidate id")
        .to_owned();

    let (st_res, _, body_res) = http_call(
        Method::POST,
        &format!("{base}/v1/external/resolve"),
        &[],
        Some(json!({ "candidateId": cid })),
    )
    .await;
    assert_eq!(
        st_res,
        200,
        "resolve failed ({st_res}): {}",
        String::from_utf8_lossy(&body_res)
    );
    let res_val: Value = serde_json::from_slice(&body_res).unwrap();
    let stream_path = res_val["streamUrl"].as_str().unwrap().to_owned();
    assert_eq!(res_val["filename"], "Show.S01E02.1080p.mkv");
    assert_eq!(res_val["sizeBytes"], ep2_bytes.len() as u64);
    assert_eq!(res_val["canSaveToPearTube"], true);

    let stream_url = format!("{base}{stream_path}");

    // HEAD
    let (st_head, hdr_head, body_head) = http_call(Method::HEAD, &stream_url, &[], None).await;
    assert_eq!(st_head, 200);
    assert_eq!(
        hdr_head.get("accept-ranges").map(String::as_str),
        Some("bytes")
    );
    assert_eq!(
        hdr_head.get("content-length").map(String::as_str),
        Some(ep2_bytes.len().to_string().as_str())
    );
    assert!(body_head.is_empty());

    // Header 206
    let (st_h206, hdr_h206, bytes_h206) = http_call(
        Method::GET,
        &stream_url,
        &[("range", "bytes=0-65535")],
        None,
    )
    .await;
    assert_eq!(st_h206, 206);
    assert_eq!(
        hdr_h206.get("content-range").map(String::as_str),
        Some(format!("bytes 0-65535/{}", ep2_bytes.len()).as_str())
    );
    assert_eq!(bytes_h206.as_ref(), &ep2_bytes[..65_536]);

    // Mid-file seek 206
    let (st_mid, hdr_mid, bytes_mid) = http_call(
        Method::GET,
        &stream_url,
        &[("range", "bytes=8388608-8519679")],
        None,
    )
    .await;
    assert_eq!(st_mid, 206);
    assert_eq!(
        hdr_mid.get("content-range").map(String::as_str),
        Some(format!("bytes 8388608-8519679/{}", ep2_bytes.len()).as_str())
    );
    assert_eq!(bytes_mid.as_ref(), &ep2_bytes[8_388_608..8_519_680]);

    // Tail seek 206
    let tail_start = ep2_bytes.len() - 65_536;
    let tail_end = ep2_bytes.len() - 1;
    let (st_tail, _, bytes_tail) = http_call(
        Method::GET,
        &stream_url,
        &[("range", &format!("bytes={tail_start}-{tail_end}"))],
        None,
    )
    .await;
    assert_eq!(st_tail, 206);
    assert_eq!(bytes_tail.as_ref(), &ep2_bytes[tail_start..]);

    // Invalid range -> 416
    let (st_416, hdr_416, _) = http_call(
        Method::GET,
        &stream_url,
        &[("range", "bytes=999999999-")],
        None,
    )
    .await;
    assert_eq!(st_416, 416);
    assert_eq!(
        hdr_416.get("content-range").map(String::as_str),
        Some(format!("bytes */{}", ep2_bytes.len()).as_str())
    );

    mock_srv.abort();
    server.close().await;
    acquirer.close();
    external.shutdown().await;
    assert_eq!(external.capabilities().torrent.active_torrents, 0);
    let _ = node.close().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cache_ceiling_seeding_controls_and_clean_teardown() {
    let seed_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();

    let payload = deterministic_bytes(6 * 1024 * 1024, 66);
    std::fs::write(seed_dir.path().join("capped.mkv"), &payload).unwrap();
    let artifact = create_local_torrent(seed_dir.path(), Some(262_144))
        .await
        .unwrap();

    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());

    let (mock_port, mock_srv) =
        start_stremio_mock(artifact.info_hash.clone(), 0, "Capped.1080p.mkv".to_owned()).await;

    let cap = 2 * 1024 * 1024;
    let (node, external, _, server, acquirer) =
        setup_stack(app_dir.path(), false, Some(cap), Some(seeder_addr)).await;
    let base = server.url();

    let (st_cfg, _, _) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}") }],
            "torrent": { "dhtEnabled": false, "seedingEnabled": true, "maxUploadKbps": 32, "seedRatioLimit": 0.5 }
        })),
    )
    .await;
    assert_eq!(st_cfg, 200);
    assert!(external.capabilities().torrent.seeding_enabled);

    let (st_play, _, body_play) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt1111111", "title": "Capped" })),
    )
    .await;
    assert_eq!(st_play, 200);
    let play_val: Value = serde_json::from_slice(&body_play).unwrap();
    let stream_url = format!("{base}{}", play_val["streamUrl"].as_str().unwrap());

    for offset in [0usize, 2 * 1024 * 1024, 4 * 1024 * 1024] {
        let end = offset + 2 * 1024 * 1024 - 1;
        let (st, _, bytes) = http_call(
            Method::GET,
            &stream_url,
            &[("range", &format!("bytes={offset}-{end}"))],
            None,
        )
        .await;
        assert_eq!(st, 206);
        assert_eq!(bytes.as_ref(), &payload[offset..=end]);
        let t_stat = external.capabilities().torrent;
        assert!(
            t_stat.cache_bytes <= t_stat.cache_max_bytes,
            "cache {} exceeded max {}",
            t_stat.cache_bytes,
            t_stat.cache_max_bytes
        );
    }

    mock_srv.abort();
    server.close().await;
    acquirer.close();
    external.shutdown().await;
    assert_eq!(external.capabilities().torrent.active_torrents, 0);
    let _ = node.close().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn save_to_peartube_ingests_torrent_stream_into_core_node() {
    let seed_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();

    let payload = deterministic_bytes(1024 * 1024, 88);
    std::fs::write(seed_dir.path().join("Ingest.1080p.mp4"), &payload).unwrap();
    let artifact = create_local_torrent(seed_dir.path(), Some(131_072))
        .await
        .unwrap();

    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());

    let (mock_port, mock_srv) =
        start_stremio_mock(artifact.info_hash.clone(), 0, "Ingest.1080p.mp4".to_owned()).await;

    let (node, external, _, server, acquirer) =
        setup_stack(app_dir.path(), false, None, Some(seeder_addr)).await;
    let base = server.url();

    http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}") }],
            "homeRelay": { "enabled": false, "url": "http://127.0.0.1:9999" },
            "torrent": { "dhtEnabled": false },
        })),
    )
    .await;

    let (st_play, _, body_play) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt2222222", "title": "IngestFilm", "year": 2024 })),
    )
    .await;
    assert_eq!(st_play, 200);
    let play_val: Value = serde_json::from_slice(&body_play).unwrap();
    let token = play_val["token"].as_str().unwrap().to_owned();

    // Target "relay" must refuse local torrent stream with 400
    let (st_relay_err, _, _) = http_call(
        Method::POST,
        &format!("{base}/v1/external/save"),
        &[],
        Some(json!({ "token": token, "target": "relay" })),
    )
    .await;
    assert_eq!(st_relay_err, 400);

    // Target "local" ingests via ExternalHttpOpen -> Acquirer -> CoreNode
    let (st_save, _, body_save) = http_call(
        Method::POST,
        &format!("{base}/v1/external/save"),
        &[],
        Some(json!({ "token": token, "target": "local" })),
    )
    .await;
    assert_eq!(st_save, 200);
    let save_val: Value = serde_json::from_slice(&body_save).unwrap();
    let job_id = save_val["job"]["jobId"].as_str().unwrap().to_owned();

    // Poll /v1/jobs under explicit timeout until status == "done"
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let (st_job, _, body_job) =
                http_call(Method::GET, &format!("{base}/v1/jobs/{job_id}"), &[], None).await;
            assert_eq!(st_job, 200);
            let job: Value = serde_json::from_slice(&body_job).unwrap();
            let status = job["status"].as_str().unwrap_or("");
            assert_ne!(status, "error", "acquire job failed: {job}");
            if status == "done" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("acquire job completion timeout");

    let (st_entries, _, body_entries) =
        http_call(Method::GET, &format!("{base}/v1/entries"), &[], None).await;
    assert_eq!(st_entries, 200);
    let entries_val: Value = serde_json::from_slice(&body_entries).unwrap();
    let list = entries_val["results"].as_array().unwrap();
    let entry = list
        .iter()
        .find(|e| e["id"] == "imdb:tt2222222")
        .expect("saved entry in /v1/entries");
    let blob_url = entry["streamUrl"].as_str().unwrap();

    let (st_blob, _, got_bytes) = http_call(Method::GET, blob_url, &[], None).await;
    assert_eq!(st_blob, 200);
    assert_eq!(got_bytes.as_ref(), payload.as_slice());

    mock_srv.abort();
    server.close().await;
    acquirer.close();
    external.shutdown().await;
    let _ = node.close().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn private_routing_disables_torrent_dht_and_blocks_clearnet() {
    let dir = tempfile::tempdir().unwrap();
    let (node, external, hint_opt, server, acquirer) = setup_stack(
        dir.path(),
        true,
        None,
        Some(SocketAddr::from(([127, 0, 0, 1], 1))),
    )
    .await;
    let base = server.url();
    let hint = hint_opt.unwrap();

    // Even though default dhtEnabled is true, privateRouting forces effective DHT off
    assert!(hint.last_private_routing.load(Ordering::Acquire));
    assert!(!hint.last_dht_effective.load(Ordering::Acquire));

    let (st_block, _, body_block) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt0133093" })),
    )
    .await;
    assert_eq!(st_block, 403);
    assert!(String::from_utf8_lossy(&body_block).contains("Private Routing"));

    // Enabling allowExternalOverClearnet allows play cascade (returns 404 when no indexers, not 403),
    // while effective DHT remains forced off because privateRouting is true
    let (st_cfg, _, _) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({ "allowExternalOverClearnet": true, "torrent": { "dhtEnabled": true } })),
    )
    .await;
    assert_eq!(st_cfg, 200);
    assert!(!hint.last_dht_effective.load(Ordering::Acquire));

    let (st_unblock, _, _) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt0133093" })),
    )
    .await;
    assert_eq!(st_unblock, 404);

    server.close().await;
    acquirer.close();
    external.shutdown().await;
    let _ = node.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn external_torrent_http_performance_benchmarks() {
    let seed_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();

    let total_len = 16 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 111);
    std::fs::write(seed_dir.path().join("BenchHttp.1080p.mp4"), &payload).unwrap();
    let artifact = create_local_torrent(seed_dir.path(), Some(262_144))
        .await
        .unwrap();

    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());

    let (mock_port, mock_srv) = start_stremio_mock(
        artifact.info_hash.clone(),
        0,
        "BenchHttp.1080p.mp4".to_owned(),
    )
    .await;
    let (node, external, _, server, acquirer) =
        setup_stack(app_dir.path(), false, None, Some(seeder_addr)).await;
    let base = server.url();

    http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}") }],
            "torrent": { "dhtEnabled": false },
        })),
    )
    .await;

    // 1. First-byte startup latency (play + first 64 KiB Range 206)
    let t0 = Instant::now();
    let (st_play, _, body_play) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt3333333", "title": "BenchHttp" })),
    )
    .await;
    assert_eq!(st_play, 200);
    let play_val: Value = serde_json::from_slice(&body_play).unwrap();
    let stream_url = format!("{base}{}", play_val["streamUrl"].as_str().unwrap());

    let (st_head, _, bytes_head) = http_call(
        Method::GET,
        &stream_url,
        &[("range", "bytes=0-65535")],
        None,
    )
    .await;
    let startup_ms = t0.elapsed().as_millis();
    assert_eq!(st_head, 206);
    assert_eq!(bytes_head.as_ref(), &payload[..65_536]);

    // 2. Seek-to-playable latency (12 MiB offset, 256 KiB)
    let t_seek = Instant::now();
    let (st_seek, _, bytes_seek) = http_call(
        Method::GET,
        &stream_url,
        &[("range", "bytes=12582912-12845055")],
        None,
    )
    .await;
    let seek_ms = t_seek.elapsed().as_millis();
    assert_eq!(st_seek, 206);
    assert_eq!(bytes_seek.as_ref(), &payload[12_582_912..12_845_056]);

    // 3. Sustained sequential throughput (full 16 MiB)
    let t_seq = Instant::now();
    let (st_full, _, bytes_full) = http_call(Method::GET, &stream_url, &[], None).await;
    let seq_secs = t_seq.elapsed().as_secs_f64().max(0.000_001);
    let mib_per_sec = (total_len as f64 / (1024.0 * 1024.0)) / seq_secs;
    assert_eq!(st_full, 200);
    assert_eq!(bytes_full.as_ref(), payload.as_slice());

    let t_stat = external.capabilities().torrent;
    assert!(t_stat.cache_bytes <= t_stat.cache_max_bytes);

    // 4. preferExternal: true cold startup latency (skips PearTube P2P global search)
    let t_ext = Instant::now();
    let (st_ext_play, _, body_ext_play) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt3333334", "title": "BenchHttp", "preferExternal": true })),
    )
    .await;
    assert_eq!(st_ext_play, 200);
    let ext_play_val: Value = serde_json::from_slice(&body_ext_play).unwrap();
    let ext_stream_url = format!("{base}{}", ext_play_val["streamUrl"].as_str().unwrap());
    let (st_ext_head, _, bytes_ext_head) = http_call(
        Method::GET,
        &ext_stream_url,
        &[("range", "bytes=0-65535")],
        None,
    )
    .await;
    let prefer_ext_startup_ms = t_ext.elapsed().as_millis();
    assert_eq!(st_ext_head, 206);
    assert_eq!(bytes_ext_head.as_ref(), &payload[..65_536]);

    eprintln!(
        "BENCHMARK external_torrent HTTP: startup_ms={startup_ms}, prefer_ext_startup_ms={prefer_ext_startup_ms}, seek_ms={seek_ms}, seq_mib_s={mib_per_sec:.2}, cache_bytes={}",
        t_stat.cache_bytes
    );

    let max_startup_ms: u128 = if cfg!(debug_assertions) { 15_000 } else { 3000 };
    let max_ext_startup_ms: u128 = if cfg!(debug_assertions) { 5000 } else { 1000 };
    let max_seek_ms: u128 = if cfg!(debug_assertions) { 10_000 } else { 3000 };
    let min_mib_per_sec: f64 = if cfg!(debug_assertions) { 1.0 } else { 5.0 };
    assert!(
        startup_ms <= max_startup_ms,
        "startup_ms {startup_ms} > {max_startup_ms} ms"
    );
    assert!(
        prefer_ext_startup_ms <= max_ext_startup_ms,
        "prefer_ext_startup_ms {prefer_ext_startup_ms} > {max_ext_startup_ms} ms"
    );
    assert!(
        seek_ms <= max_seek_ms,
        "seek_ms {seek_ms} > {max_seek_ms} ms"
    );
    assert!(
        mib_per_sec >= min_mib_per_sec,
        "seq_mib_s {mib_per_sec:.2} < {min_mib_per_sec:.1} MiB/s"
    );

    mock_srv.abort();
    server.close().await;
    acquirer.close();
    external.shutdown().await;
    let _ = node.close().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_browse_supports_q_query_param() {
    let dir = tempfile::tempdir().unwrap();
    let recorded_paths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let paths_srv = Arc::clone(&recorded_paths);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mock_cinemeta = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let paths = Arc::clone(&paths_srv);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let paths = Arc::clone(&paths);
                    async move {
                        paths
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(req.uri().path().to_owned());
                        let body = json!({
                            "metas": [{
                                "id": "tt0133093",
                                "type": "movie",
                                "name": "The Matrix",
                                "releaseInfo": "1999"
                            }]
                        })
                        .to_string();
                        Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(
                            body,
                        ))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let external = ExternalHost::open(ExternalOptions {
        storage: dir.path().to_path_buf(),
        node: Arc::new(|| None),
        acquirer: Arc::new(|| None),
        settings: LiveExternalSettings::new(
            Arc::new(AtomicBool::new(false)),
            format!("http://127.0.0.1:{port}"),
        ),
        native_torrent_resolver: None,
        allow_private_urls: true,
        onchange: None,
    });
    let api = Arc::new(Api::<peartube_native::backend::MissingNode>::new(Options {
        loopback_owner: true,
        external: Some(external.clone()),
        ..Options::default()
    }));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let base = server.url();

    for param in ["q", "query", "search"] {
        let (st, _, body) = http_call(
            Method::GET,
            &format!("{base}/v1/catalog/browse?type=movie&{param}=The%20Matrix"),
            &[],
            None,
        )
        .await;
        assert_eq!(st, 200, "param={param} failed");
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["items"][0]["title"], "The Matrix");
        assert_eq!(parsed["items"][0]["imdbId"], "tt0133093");
    }

    // Empty ?q= falls through to non-empty ?query=
    let (st_empty, _, _) = http_call(
        Method::GET,
        &format!("{base}/v1/catalog/browse?type=movie&q=&query=The%20Matrix"),
        &[],
        None,
    )
    .await;
    assert_eq!(st_empty, 200);

    let paths = recorded_paths
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    assert!(
        paths
            .iter()
            .all(|p| p == "/catalog/movie/top/search=The%20Matrix.json"),
        "unexpected recorded paths: {paths:?}"
    );
    assert!(!paths.is_empty());

    mock_cinemeta.abort();
    server.close().await;
    external.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn seed_ratio_limit_pauses_finished_torrent() {
    use tokio::io::AsyncReadExt;

    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_c = tempfile::tempdir().unwrap();

    let total_len = 1024 * 1024;
    let payload = deterministic_bytes(total_len, 44);
    let file_path = fixture_dir.path().join("RatioLimit.1080p.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(131_072))
        .await
        .unwrap();
    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());
    let magnet_s0 = format!("{}&x.pe={seeder_addr}", artifact.magnet);

    // Engine A downloads full 1 MiB with seeding_enabled=true and seed_ratio_limit=0.5.
    let mut cfg_a = test_engine_cfg(dir_a.path());
    cfg_a.seeding_enabled = true;
    cfg_a.seed_ratio_limit = 0.5;
    cfg_a.prewarm_bytes = 0;
    let engine_a = TorrentEngine::new(cfg_a.clone()).await.unwrap();
    let sess_a = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_a.resolve_magnet(&magnet_s0, peartube_torrent::ResolveOpts::default()),
    )
    .await
    .expect("resolve a timeout")
    .expect("resolve a");
    let mut r_a = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_a.open_range_stream(&sess_a.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .expect("stream a timeout")
    .expect("stream a");
    let mut got_a = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, r_a.read_to_end(&mut got_a))
        .await
        .expect("read a timeout")
        .expect("read a");
    drop(r_a);
    assert_eq!(got_a, payload);

    // Stop S0 so Engine B can only download from Engine A.
    seeder.shutdown().await;
    let addr_a = local_peer_addr(engine_a.listen_addr().unwrap());
    let magnet_a = format!("{}&x.pe={addr_a}", artifact.magnet);

    let mut cfg_b = test_engine_cfg(dir_b.path());
    cfg_b.prewarm_bytes = 0;
    let engine_b = TorrentEngine::new(cfg_b).await.unwrap();
    let sess_b = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_b.resolve_magnet(&magnet_a, peartube_torrent::ResolveOpts::default()),
    )
    .await
    .expect("resolve b timeout")
    .expect("resolve b");
    let mut r_b = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_b.open_range_stream(&sess_b.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .expect("stream b timeout")
    .expect("stream b");
    let mut got_b = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, r_b.read_to_end(&mut got_b))
        .await
        .expect("read b timeout")
        .expect("read b");
    drop(r_b);
    assert_eq!(got_b, payload);
    engine_b.shutdown().await;

    // Wait for Engine A's enforce_seeding_policy to pause the finished torrent (>= 0.5 ratio).
    tokio::time::timeout(TEST_TIMEOUT, async {
        while engine_a.is_session_paused(&sess_a.session_id) != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("engine_a should pause after reaching seed_ratio_limit");

    // Engine C must fail to resolve from paused Engine A.
    let engine_c = TorrentEngine::new(test_engine_cfg(dir_c.path()))
        .await
        .unwrap();
    let c_fail = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_c.resolve_magnet(
            &magnet_a,
            peartube_torrent::ResolveOpts {
                timeout_ms: 1200,
                ..Default::default()
            },
        ),
    )
    .await
    .expect("resolve c fail timeout");
    assert!(
        c_fail.is_err(),
        "paused Engine A should not serve Engine C after hitting seed_ratio_limit"
    );

    // Toggle seedingEnabled false -> true with seedRatioLimit = 0.0 -> unpauses and serves Engine C.
    cfg_a.seeding_enabled = false;
    engine_a.update_config(cfg_a.clone()).await.unwrap();
    cfg_a.seeding_enabled = true;
    cfg_a.seed_ratio_limit = 0.0;
    engine_a.update_config(cfg_a).await.unwrap();

    let sess_c = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_c.resolve_magnet(&magnet_a, peartube_torrent::ResolveOpts::default()),
    )
    .await
    .expect("resolve c ok timeout")
    .expect("resolve c ok");
    let mut r_c = tokio::time::timeout(
        TEST_TIMEOUT,
        engine_c.open_range_stream(&sess_c.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .expect("stream c timeout")
    .expect("stream c");
    let mut got_c = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, r_c.read_to_end(&mut got_c))
        .await
        .expect("read c timeout")
        .expect("read c");
    drop(r_c);
    assert_eq!(got_c, payload);

    engine_c.shutdown().await;
    engine_a.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn save_to_peartube_over_cache_ceiling_ingests_exact_bytes() {
    let seed_dir = tempfile::tempdir().unwrap();
    let seed_state = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();

    let total_len = 4 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 73);
    std::fs::write(seed_dir.path().join("OverCapIngest.1080p.mp4"), &payload).unwrap();
    let artifact = create_local_torrent(seed_dir.path(), Some(262_144))
        .await
        .unwrap();

    let mut seeder_cfg = test_engine_cfg(seed_state.path());
    seeder_cfg.seeding_enabled = true;
    seeder_cfg.seed_ratio_limit = 0.0;
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = local_peer_addr(seeder.listen_addr().unwrap());

    let (mock_port, mock_srv) = start_stremio_mock(
        artifact.info_hash.clone(),
        0,
        "OverCapIngest.1080p.mp4".to_owned(),
    )
    .await;

    let cap = 1024 * 1024;
    let (node, external, _, server, acquirer) =
        setup_stack(app_dir.path(), false, Some(cap), Some(seeder_addr)).await;
    let base = server.url();

    let (st_cfg, _, _) = http_call(
        Method::PUT,
        &format!("{base}/v1/external/config"),
        &[],
        Some(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{mock_port}") }],
            "torrent": { "dhtEnabled": false },
        })),
    )
    .await;
    assert_eq!(st_cfg, 200);

    let (st_play, _, body_play) = http_call(
        Method::POST,
        &format!("{base}/v1/external/play"),
        &[],
        Some(json!({ "id": "imdb:tt4444444", "title": "OverCapIngest", "year": 2024 })),
    )
    .await;
    assert_eq!(st_play, 200);
    let play_val: Value = serde_json::from_slice(&body_play).unwrap();
    let token = play_val["token"].as_str().unwrap().to_owned();

    let (st_save, _, body_save) = http_call(
        Method::POST,
        &format!("{base}/v1/external/save"),
        &[],
        Some(json!({ "token": token, "target": "local" })),
    )
    .await;
    assert_eq!(st_save, 200);
    let save_val: Value = serde_json::from_slice(&body_save).unwrap();
    let job_id = save_val["job"]["jobId"].as_str().unwrap().to_owned();

    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let (st_job, _, body_job) =
                http_call(Method::GET, &format!("{base}/v1/jobs/{job_id}"), &[], None).await;
            assert_eq!(st_job, 200);
            let job: Value = serde_json::from_slice(&body_job).unwrap();
            let status = job["status"].as_str().unwrap_or("");
            assert_ne!(status, "error", "acquire job failed: {job}");
            if status == "done" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("over-cap acquire job completion timeout");

    let (st_entries, _, body_entries) =
        http_call(Method::GET, &format!("{base}/v1/entries"), &[], None).await;
    assert_eq!(st_entries, 200);
    let entries_val: Value = serde_json::from_slice(&body_entries).unwrap();
    let entry = entries_val["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["id"] == "imdb:tt4444444")
        .expect("saved entry in /v1/entries");
    let blob_url = entry["streamUrl"].as_str().unwrap();

    let (st_blob, _, got_bytes) = http_call(Method::GET, blob_url, &[], None).await;
    assert_eq!(st_blob, 200);
    assert_eq!(got_bytes.as_ref(), payload.as_slice());

    let t_stat = external.capabilities().torrent;
    assert!(
        t_stat.cache_bytes <= t_stat.cache_max_bytes,
        "cache_bytes {} > cache_max_bytes {}",
        t_stat.cache_bytes,
        t_stat.cache_max_bytes
    );

    mock_srv.abort();
    server.close().await;
    acquirer.close();
    external.shutdown().await;
    let _ = node.close().await;
    seeder.shutdown().await;
}
