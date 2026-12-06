use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::{BoxFuture, join_all};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, header};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use protomux::{ChannelOptions, Event, Mux, StreamInfo};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use peartube_native::http::{Api, ApiServer, Options};
use peartube_native::meta_peer::{
    LocalArt, META_QUERY_PROTOCOL, MetaPeerHost, MetaPeerMesh, MetaRes, STATUS_OK, decode_meta_req,
    encode_meta_res,
};
use peartube_native::meta_segments::{
    IntroDbConfig, MAX_INTRODB_RESPONSE_BYTES, MAX_SEGMENTS_CACHE_BYTES, SEGMENTS_POSITIVE_TTL_MS,
    SegmentWindow, SegmentsData, SegmentsDiskCache, encode_segments_cache_record, now_ms,
    parse_segments_query,
};
use peartube_native::meta_wire::{MetaCard, MetaDetail};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions, SourceSpec};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::network::ConnectionHandle;
use peartube_native::peer_commands::PeerCommands;
use peartube_native::settings::Settings;

const LIMIT: Duration = Duration::from_secs(15);
const MESH_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct MockReply {
    status: StatusCode,
    body: Bytes,
    location: Option<String>,
    delay: Duration,
}

impl MockReply {
    fn json(value: Value) -> Self {
        Self {
            status: StatusCode::OK,
            body: Bytes::from(serde_json::to_vec(&value).expect("serialize mock json")),
            location: None,
            delay: Duration::ZERO,
        }
    }

    fn status(status: StatusCode, body: &'static str) -> Self {
        Self {
            status,
            body: Bytes::from_static(body.as_bytes()),
            location: None,
            delay: Duration::ZERO,
        }
    }

    fn redirect(location: &str) -> Self {
        Self {
            status: StatusCode::FOUND,
            body: Bytes::new(),
            location: Some(location.to_owned()),
            delay: Duration::ZERO,
        }
    }
}

type AsyncRouteHandler = Arc<dyn Fn(String, usize) -> BoxFuture<'static, MockReply> + Send + Sync>;

struct MockIntroDbServer {
    base_url: String,
    hits: Arc<AtomicUsize>,
    seen_paths: Arc<Mutex<Vec<String>>>,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockIntroDbServer {
    async fn start(routes: HashMap<String, MockReply>) -> Self {
        let routes = Arc::new(routes);
        Self::start_with_handler(Arc::new(move |path, _| {
            let routes = Arc::clone(&routes);
            Box::pin(async move {
                routes.get(&path).cloned().unwrap_or_else(|| {
                    MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#)
                })
            })
        }))
        .await
    }

    async fn start_with_handler(handler: AsyncRouteHandler) -> Self {
        let listener = tokio::time::timeout(LIMIT, TcpListener::bind("127.0.0.1:0"))
            .await
            .expect("bind mock listener timeout")
            .expect("bind mock listener");
        let addr = listener.local_addr().expect("mock local_addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let seen_paths = Arc::new(Mutex::new(Vec::new()));
        let (tx, mut rx) = oneshot::channel();

        let task_hits = Arc::clone(&hits);
        let task_seen = Arc::clone(&seen_paths);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let handler = Arc::clone(&handler);
                        let hits = Arc::clone(&task_hits);
                        let seen = Arc::clone(&task_seen);
                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let handler = Arc::clone(&handler);
                                let hits = Arc::clone(&hits);
                                let seen = Arc::clone(&seen);
                                async move {
                                    let path_and_query = req
                                        .uri()
                                        .path_and_query()
                                        .map(|pq| pq.as_str().to_owned())
                                        .unwrap_or_default();
                                    let seq = hits.fetch_add(1, Ordering::SeqCst) + 1;
                                    seen.lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(path_and_query.clone());
                                    let reply = handler(path_and_query, seq).await;
                                    if !reply.delay.is_zero() {
                                        tokio::time::sleep(reply.delay).await;
                                    }
                                    let mut builder = Response::builder()
                                        .status(reply.status)
                                        .header(header::CONTENT_TYPE, "application/json");
                                    if let Some(loc) = reply.location {
                                        builder = builder.header(header::LOCATION, loc);
                                    }
                                    let res = builder
                                        .body(Full::new(reply.body))
                                        .expect("build mock response");
                                    Ok::<_, std::convert::Infallible>(res)
                                }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            hits,
            seen_paths,
            shutdown: Some(tx),
            task,
        }
    }

    fn config(&self, timeout: Duration) -> IntroDbConfig {
        IntroDbConfig {
            base_url: self.base_url.clone(),
            timeout,
            allow_private: true,
            transient_retry_delay: Duration::from_secs(30),
        }
    }

    fn config_with_backoff(&self, timeout: Duration, retry_delay: Duration) -> IntroDbConfig {
        IntroDbConfig {
            base_url: self.base_url.clone(),
            timeout,
            allow_private: true,
            transient_retry_delay: retry_delay,
        }
    }

    fn hit_count(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn paths(&self) -> Vec<String> {
        self.seen_paths
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    async fn close(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(LIMIT, &mut self.task).await;
    }
}

struct Resp {
    status: StatusCode,
    body: Bytes,
}

impl Resp {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("valid JSON response body")
    }
}

async fn send_get(addr: SocketAddr, path: &str) -> Resp {
    tokio::time::timeout(LIMIT, async {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("http://{addr}{path}"))
            .body(Full::new(Bytes::new()))
            .expect("build GET request");
        let res = client.request(req).await.expect("HTTP request failed");
        let status = res.status();
        let body = res
            .into_body()
            .collect()
            .await
            .expect("read body")
            .to_bytes();
        Resp { status, body }
    })
    .await
    .expect("HTTP request timed out")
}

async fn open_test_node(dir: &TempDir, private_routing: bool, p2p_only: bool) -> Arc<CoreNode> {
    tokio::time::timeout(LIMIT, async {
        create_node(json!({
            "storage": dir.path().display().to_string(),
            "bootstrap": [],
            "privateRouting": private_routing,
            "p2pOnlyMetadata": p2p_only,
        }))
        .await
        .expect("open CoreNode")
    })
    .await
    .expect("create_node timed out")
}

async fn bind_api(options: Options, node: Arc<CoreNode>) -> ApiServer {
    tokio::time::timeout(LIMIT, async {
        Api::with_node(options, node)
            .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind API server")
    })
    .await
    .expect("bind API timed out")
}

async fn bind_api_without_node(options: Options) -> ApiServer {
    tokio::time::timeout(LIMIT, async {
        Api::<CoreNode>::new(options)
            .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind no-node API server")
    })
    .await
    .expect("bind no-node API timed out")
}

async fn close_all(server: ApiServer, node: Arc<CoreNode>) {
    tokio::time::timeout(LIMIT, async {
        server.close().await;
        let _ = node.close().await;
    })
    .await
    .expect("close timed out");
}

fn pad_valid_json_to(base: &[u8], target_len: usize) -> Vec<u8> {
    assert!(base.len() <= target_len);
    let mut out = Vec::with_capacity(target_len);
    out.extend_from_slice(base);
    out.resize(target_len, b' ');
    assert!(
        serde_json::from_slice::<Value>(&out).is_ok(),
        "padded payload must remain valid JSON"
    );
    out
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
        let (task0, handle0, _events0) =
            tokio::time::timeout(LIMIT, peeroxide_dht::hyperdht::spawn(&udx, config0))
                .await
                .expect("testnet root timeout")
                .expect("testnet root");
        let port0 = tokio::time::timeout(LIMIT, handle0.local_port())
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
            let (task, handle, _events) =
                tokio::time::timeout(LIMIT, peeroxide_dht::hyperdht::spawn(&udx, config))
                    .await
                    .expect("testnet node timeout")
                    .expect("testnet node");
            let port = tokio::time::timeout(LIMIT, handle.local_port())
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

async fn wait_for<F, Fut, T>(limit: Duration, label: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + limit;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn http_param_validation_rejects_bad_queries_with_400() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false, false).await;
    let mock = MockIntroDbServer::start(HashMap::new()).await;
    let server = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node.clone(),
    )
    .await;
    let addr = server.addr();

    for bad_path in [
        "/v1/meta/segments",
        "/v1/meta/segments?imdbId=tt1234&season=1&episode=1",
        "/v1/meta/segments?imdbId=tt1234567890123&season=1&episode=1",
        "/v1/meta/segments?imdbId=nm0903747&season=1&episode=1",
        "/v1/meta/segments?imdbId=tt0903747",
        "/v1/meta/segments?imdbId=tt0903747&season=0&episode=1",
        "/v1/meta/segments?imdbId=tt0903747&season=01&episode=1",
        "/v1/meta/segments?imdbId=tt0903747&season=10000&episode=1",
        "/v1/meta/segments?imdbId=tt0903747&season=-1&episode=1",
        "/v1/meta/segments?imdbId=tt0903747&season=1.5&episode=1",
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=0",
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=abc",
        "/v1/meta/segments?imdbId=tt0903747&isMovie=maybe",
    ] {
        let res = send_get(addr, bad_path).await;
        assert_eq!(
            res.status,
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad_path}, got {} ({:?})",
            res.status,
            String::from_utf8_lossy(&res.body)
        );
    }
    assert_eq!(
        mock.hit_count(),
        0,
        "invalid params must never hit upstream"
    );

    close_all(server, node).await;
    mock.close().await;
}

#[tokio::test]
async fn introdb_fetch_normalizes_movie_sentinels_caches_all_null_locally_and_treats_404_or_malformed_as_transient()
 {
    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0903747",
            "media_type": "tv",
            "is_movie": false,
            "season": 1,
            "episode": 1,
            "intro": { "start_sec": 2.5, "end_sec": 58.0, "start_ms": 2500, "end_ms": 58000, "confidence": 0.94 },
            "recap": null,
            "outro": { "start_ms": 2700000, "end_ms": 2760000 },
            "post_credits": null,
            "no_intro": false,
            "no_recap": true,
            "no_outro": false
        })),
    );
    // Real documented IntroDB movie schema with season: 0, episode: 0 sentinels
    routes.insert(
        "/segments?imdb_id=tt0133093&is_movie=true".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0133093",
            "media_type": "movie",
            "is_movie": true,
            "season": 0,
            "episode": 0,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": { "start_ms": 7800000, "end_ms": 7890000 },
            "no_intro": true,
            "no_recap": false,
            "no_outro": false
        })),
    );
    // Documented all-null 200 miss
    routes.insert(
        "/segments?imdb_id=tt8888888&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt8888888",
            "media_type": "tv",
            "is_movie": false,
            "season": 1,
            "episode": 1,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": null,
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        })),
    );
    // Malformed span 200 (must NOT silently drop or write 6h negative)
    routes.insert(
        "/segments?imdb_id=tt7777777&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt7777777",
            "season": 1,
            "episode": 1,
            "intro": { "start_ms": 2500, "end_ms": 58000 },
            "recap": { "start_ms": 5000, "end_ms": 5000 }
        })),
    );
    // Wrong-episode 200 (must NOT cache for S1E1)
    routes.insert(
        "/segments?imdb_id=tt6666666&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt6666666",
            "season": 1,
            "episode": 2,
            "intro": { "start_ms": 1000, "end_ms": 5000 }
        })),
    );
    // Bare `{}` 200 (must NOT write 6h negative)
    routes.insert(
        "/segments?imdb_id=tt5555555&season=1&episode=1".to_owned(),
        MockReply::json(json!({})),
    );
    // Incomplete 3-null-only 200 (must NOT write 6h negative)
    routes.insert(
        "/segments?imdb_id=tt4444444&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "intro": null,
            "recap": null,
            "outro": null
        })),
    );
    // Null-identity 200 (must NOT write 6h negative)
    routes.insert(
        "/segments?imdb_id=tt3333333&season=1&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": null,
            "media_type": "tv",
            "is_movie": false,
            "season": 1,
            "episode": 1,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": null,
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        })),
    );
    let mock = MockIntroDbServer::start(routes).await;

    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false, false).await;
    let server = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node.clone(),
    )
    .await;
    let addr = server.addr();

    // 1. Valid TV response normalizes and caches positively
    let first = send_get(
        addr,
        "/v1/meta/segments?imdbId=TT0903747&season=1&episode=1",
    )
    .await;
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(
        first.json(),
        json!({
            "imdbId": "tt0903747",
            "season": 1,
            "episode": 1,
            "isMovie": false,
            "source": "introdb",
            "intro": { "startMs": 2500, "endMs": 58000 },
            "recap": null,
            "outro": { "startMs": 2700000, "endMs": 2760000 },
            "postCredits": null,
            "noIntro": false,
            "noRecap": true,
            "noOutro": false
        })
    );
    assert_eq!(mock.hit_count(), 1);

    // Second request hits disk cache -> source: "p2p"
    let second = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=1",
    )
    .await;
    assert_eq!(second.json()["source"], json!("p2p"));
    assert_eq!(mock.hit_count(), 1);

    // 2. Real IntroDB movie schema (season: 0, episode: 0) normalizes to season: null, episode: null
    let movie = send_get(addr, "/v1/meta/segments?imdb_id=tt0133093&is_movie=1").await;
    assert_eq!(movie.status, StatusCode::OK);
    assert_eq!(
        movie.json(),
        json!({
            "imdbId": "tt0133093",
            "season": null,
            "episode": null,
            "isMovie": true,
            "source": "introdb",
            "intro": null,
            "recap": null,
            "outro": null,
            "postCredits": { "startMs": 7800000, "endMs": 7890000 },
            "noIntro": true,
            "noRecap": false,
            "noOutro": false
        })
    );
    assert_eq!(mock.hit_count(), 2);

    // 3. Documented all-null 200 caches locally for 6h (never served to peers)
    let all_null_1 = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt8888888&season=1&episode=1",
    )
    .await;
    assert_eq!(all_null_1.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 3);
    let q_all_null =
        parse_segments_query(Some("tt8888888"), Some("1"), Some("1"), None).expect("q");
    assert!(
        node.meta().local_get_segments(&q_all_null).is_some(),
        "documented all-null 200 must persist locally"
    );
    assert!(
        node.meta()
            .segments_cache()
            .get_positive_wire("segments:tt8888888:s1e1")
            .is_none(),
        "local negative record must never be broadcast to peers"
    );
    let all_null_2 = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt8888888&season=1&episode=1",
    )
    .await;
    assert_eq!(all_null_2.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 3);

    // 4. Malformed 200, wrong-episode 200, bare `{}`, 3-null-only, null-identity, and 404 do NOT persist 6h negative
    for id in [
        "tt7777777",
        "tt6666666",
        "tt5555555",
        "tt4444444",
        "tt3333333",
        "tt9999999",
    ] {
        let resp = send_get(
            addr,
            &format!("/v1/meta/segments?imdbId={id}&season=1&episode=1"),
        )
        .await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(resp.json()["source"], json!("none"));
        let q = parse_segments_query(Some(id), Some("1"), Some("1"), None).expect("q");
        assert!(
            node.meta().local_get_segments(&q).is_none(),
            "{id} unexpected/incomplete/malformed response must not write 6h disk negative cache"
        );
    }

    close_all(server, node).await;

    // 5. Reopen node: positive & documented all-null negative persist across restart
    let node2 = open_test_node(&dir, false, false).await;
    let server2 = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node2.clone(),
    )
    .await;
    let hits_before_reopen = mock.hit_count();
    let persisted = send_get(
        server2.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=1",
    )
    .await;
    assert_eq!(persisted.json()["source"], json!("p2p"));
    let persisted_neg = send_get(
        server2.addr(),
        "/v1/meta/segments?imdbId=tt8888888&season=1&episode=1",
    )
    .await;
    assert_eq!(persisted_neg.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), hits_before_reopen);

    close_all(server2, node2).await;
    mock.close().await;
}

#[tokio::test]
async fn transient_upstream_404_and_503_use_short_retry_delay_and_recover() {
    let mock = MockIntroDbServer::start_with_handler(Arc::new(|path, seq| {
        Box::pin(async move {
            if path == "/segments?imdb_id=tt0903747&season=6&episode=1" {
                if seq == 1 {
                    return MockReply::status(
                        StatusCode::SERVICE_UNAVAILABLE,
                        r#"{"error":"busy"}"#,
                    );
                }
                return MockReply::json(json!({
                    "imdb_id": "tt0903747",
                    "season": 6,
                    "episode": 1,
                    "intro": { "start_ms": 4000, "end_ms": 50000 }
                }));
            }
            if path == "/segments?imdb_id=tt0903747&season=6&episode=2" {
                if seq == 3 {
                    return MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"route 404"}"#);
                }
                return MockReply::json(json!({
                    "imdb_id": "tt0903747",
                    "season": 6,
                    "episode": 2,
                    "intro": { "start_ms": 6000, "end_ms": 40000 }
                }));
            }
            MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#)
        })
    }))
    .await;

    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false, false).await;
    let server = bind_api(
        Options {
            introdb: Some(
                mock.config_with_backoff(Duration::from_secs(2), Duration::from_millis(200)),
            ),
            ..Options::default()
        },
        node.clone(),
    )
    .await;

    // 503 transient failure -> short backoff -> recovers after delay
    let first = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=1",
    )
    .await;
    assert_eq!(first.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 1);

    let suppressed = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=1",
    )
    .await;
    assert_eq!(suppressed.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 1);

    tokio::time::sleep(Duration::from_millis(260)).await;
    let recovered = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=1",
    )
    .await;
    assert_eq!(recovered.json()["source"], json!("introdb"));
    assert_eq!(mock.hit_count(), 2);

    // Unexpected 404 -> short backoff -> recovers after delay (NOT cached 6h)
    let first_404 = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=2",
    )
    .await;
    assert_eq!(first_404.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 3);
    let sup_404 = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=2",
    )
    .await;
    assert_eq!(sup_404.json()["source"], json!("none"));
    assert_eq!(mock.hit_count(), 3);

    tokio::time::sleep(Duration::from_millis(260)).await;
    let rec_404 = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=6&episode=2",
    )
    .await;
    assert_eq!(rec_404.json()["source"], json!("introdb"));
    assert_eq!(mock.hit_count(), 4);

    close_all(server, node).await;
    mock.close().await;
}

#[tokio::test]
async fn privacy_live_effective_p2p_only_checks_all_sources_on_every_hop_and_excludes_private_routing()
 {
    // 1. Persisted-true settings + stale false MetaStore (positive control vs deny probe)
    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=2&episode=1".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0903747",
            "season": 2,
            "episode": 1,
            "intro": { "start_ms": 1000, "end_ms": 42000 }
        })),
    );
    routes.insert(
        "/segments?imdb_id=tt0903747&season=2&episode=2".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0903747",
            "season": 2,
            "episode": 2,
            "intro": { "start_ms": 2000, "end_ms": 44000 }
        })),
    );
    let mock = MockIntroDbServer::start(routes).await;

    let dir_set = TempDir::new().expect("tempdir settings");
    let settings = Arc::new(tokio::sync::Mutex::new(Settings::new(
        dir_set.path(),
        HashMap::new(),
    )));
    // MetaStore starts with p2p_only = false, privateRouting = true
    let node_priv = open_test_node(&dir_set, true, false).await;
    assert!(!node_priv.meta().p2p_only());
    let server_priv = bind_api(
        Options {
            settings: Some(Arc::clone(&settings)),
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node_priv.clone(),
    )
    .await;

    // Positive control: privateRouting=true, persisted settings=false, MetaStore=false -> ALLOWED
    let allowed = send_get(
        server_priv.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=1",
    )
    .await;
    assert_eq!(allowed.status, StatusCode::OK);
    assert_eq!(allowed.json()["source"], json!("introdb"));
    assert_eq!(
        mock.hit_count(),
        1,
        "privateRouting alone must NOT block clearnet IntroDB"
    );

    // Denial probe: persisted settings flips to true while MetaStore::p2p_only() remains false -> BLOCKED
    settings
        .lock()
        .await
        .update(&json!({ "p2pOnlyMetadata": true }))
        .expect("persist p2pOnlyMetadata=true");
    assert!(
        !node_priv.meta().p2p_only(),
        "stale MetaStore flag intentionally stays false"
    );
    let blocked_by_persisted = send_get(
        server_priv.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=2",
    )
    .await;
    assert_eq!(blocked_by_persisted.status, StatusCode::OK);
    assert_eq!(blocked_by_persisted.json()["source"], json!("none"));
    assert_eq!(
        mock.hit_count(),
        1,
        "persisted p2pOnlyMetadata=true must block hop 0 even when MetaStore flag is stale false"
    );

    close_all(server_priv, node_priv).await;
    mock.close().await;

    // 2. No-node live redirect check (positive control vs live settings flip before redirect hop)
    let dir_nonode = TempDir::new().expect("tempdir no-node");
    let no_node_settings = Arc::new(tokio::sync::Mutex::new(Settings::new(
        dir_nonode.path(),
        HashMap::new(),
    )));
    let flip_settings = Arc::clone(&no_node_settings);
    let blocked_redir_hits = Arc::new(AtomicUsize::new(0));
    let blocked_redir_hits_srv = Arc::clone(&blocked_redir_hits);
    let live_flag = Arc::new(AtomicBool::new(false));
    let live_flag_opt = Arc::clone(&live_flag);

    let redir_mock = MockIntroDbServer::start_with_handler(Arc::new(move |path, _| {
        let flip_settings = Arc::clone(&flip_settings);
        let blocked_redir_hits_srv = Arc::clone(&blocked_redir_hits_srv);
        Box::pin(async move {
            match path.as_str() {
                "/segments?imdb_id=tt0903747&season=5&episode=1" => {
                    MockReply::redirect("/redirect-no-node-allowed")
                }
                "/redirect-no-node-allowed" => MockReply::json(json!({
                    "imdb_id": "tt0903747",
                    "season": 5,
                    "episode": 1,
                    "intro": { "start_ms": 2000, "end_ms": 30000 }
                })),
                "/segments?imdb_id=tt0903747&season=5&episode=2" => {
                    // Flip persisted settings live WITHOUT any attached node before redirect hop!
                    let _ = flip_settings
                        .lock()
                        .await
                        .update(&json!({ "p2pOnlyMetadata": true }));
                    MockReply::redirect("/redirect-no-node-blocked")
                }
                "/redirect-no-node-blocked" => {
                    blocked_redir_hits_srv.fetch_add(1, Ordering::SeqCst);
                    MockReply::json(json!({
                        "imdb_id": "tt0903747",
                        "season": 5,
                        "episode": 2,
                        "intro": { "start_ms": 3000, "end_ms": 40000 }
                    }))
                }
                _ => MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#),
            }
        })
    }))
    .await;

    let server_nonode = bind_api_without_node(Options {
        settings: Some(Arc::clone(&no_node_settings)),
        p2p_only_metadata: Some(Arc::new(move || live_flag_opt.load(Ordering::Acquire))),
        introdb: Some(redir_mock.config(Duration::from_secs(2))),
        ..Options::default()
    })
    .await;

    // Positive control: redirect follows cleanly when settings remain false (no node attached)
    let ok_redir = send_get(
        server_nonode.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=5&episode=1",
    )
    .await;
    assert_eq!(ok_redir.status, StatusCode::OK);
    assert_eq!(ok_redir.json()["source"], json!("introdb"));
    assert_eq!(
        ok_redir.json()["intro"],
        json!({ "startMs": 2000, "endMs": 30000 })
    );

    // Denial probe: live settings flip to true during hop 0 aborts following redirect without a node
    let blocked_redir = send_get(
        server_nonode.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=5&episode=2",
    )
    .await;
    assert_eq!(blocked_redir.status, StatusCode::OK);
    assert_eq!(blocked_redir.json()["source"], json!("none"));
    assert_eq!(
        blocked_redir_hits.load(Ordering::SeqCst),
        0,
        "no-node live settings flip must abort the redirect hop"
    );

    tokio::time::timeout(LIMIT, server_nonode.close())
        .await
        .expect("close no-node server timeout");
    redir_mock.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalescing_ahead_of_mesh_bounds_both_mesh_and_upstream_including_errors_and_no_node() {
    // Part A: Connected 2-node mesh measuring BOTH mesh request count AND upstream hit count
    let testnet = LocalTestnet::start().await;
    let dir_seeder = TempDir::new().expect("dir_seeder");
    let dir_client = TempDir::new().expect("dir_client");

    let seeder = tokio::time::timeout(
        MESH_LIMIT,
        create_node(json!({
            "storage": dir_seeder.path().display().to_string(),
            "bootstrap": testnet.bootstrap,
            "worklet": false,
        })),
    )
    .await
    .expect("seeder timeout")
    .expect("seeder");
    let client = tokio::time::timeout(
        MESH_LIMIT,
        create_node(json!({
            "storage": dir_client.path().display().to_string(),
            "bootstrap": testnet.bootstrap,
            "worklet": true,
        })),
    )
    .await
    .expect("client timeout")
    .expect("client");

    // Publish one tiny entry so client connects to seeder over peer mesh
    tokio::time::timeout(
        MESH_LIMIT,
        seeder.publish(
            serde_json::from_value::<PutMeta>(json!({
                "id": "imdb:tt0903747",
                "title": "Segments Mesh Fixture"
            }))
            .expect("PutMeta"),
            NodeSource::bytes(vec![0x42u8; 4096]),
        ),
    )
    .await
    .expect("publish timeout")
    .expect("publish");
    let seeder_chan = tokio::time::timeout(LIMIT, seeder.status_value())
        .await
        .expect("status timeout")
        .channel;
    tokio::time::timeout(
        MESH_LIMIT,
        client.add_source(SourceSpec::Uri(seeder_chan), true),
    )
    .await
    .expect("add_source timeout")
    .expect("add_source");
    wait_for(MESH_LIMIT, "mesh peers connected", || {
        let client = Arc::clone(&client);
        async move {
            let hits = client
                .search(Some("imdb:tt0903747"), SearchOptions::default())
                .await
                .ok()?;
            (!hits.is_empty() && !client.peer_connections().is_empty()).then_some(())
        }
    })
    .await;

    // Seed s8e1 on seeder (mesh HIT burst); leave s8e2 & s8e3 unseeded (mesh MISS bursts)
    let q_hit = parse_segments_query(Some("tt0903747"), Some("8"), Some("1"), None).expect("q_hit");
    seeder
        .meta()
        .put_segments(
            &q_hit,
            &SegmentsData {
                intro: Some(SegmentWindow {
                    start_ms: 1000,
                    end_ms: 35000,
                }),
                ..SegmentsData::default()
            },
        )
        .expect("seed s8e1");

    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=8&episode=2".to_owned(),
        MockReply {
            status: StatusCode::OK,
            body: Bytes::from(
                serde_json::to_vec(&json!({
                    "imdb_id": "tt0903747",
                    "season": 8,
                    "episode": 2,
                    "intro": { "start_ms": 1500, "end_ms": 45000 }
                }))
                .expect("serialize"),
            ),
            location: None,
            delay: Duration::from_millis(120),
        },
    );
    routes.insert(
        "/segments?imdb_id=tt0903747&season=8&episode=3".to_owned(),
        MockReply {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: Bytes::from_static(br#"{"error":"busy"}"#),
            location: None,
            delay: Duration::from_millis(120),
        },
    );
    let mock = MockIntroDbServer::start(routes).await;
    let client_server = bind_api(
        Options {
            introdb: Some(
                mock.config_with_backoff(Duration::from_secs(3), Duration::from_millis(250)),
            ),
            ..Options::default()
        },
        client.clone(),
    )
    .await;
    let client_mesh = client.meta().peer_mesh().expect("client mesh");

    // Burst 1: 6 concurrent cold requests for s8e1 (present on seeder) -> 1 mesh query, 0 upstream
    let mesh_before_1 = client_mesh.peer_queries_sent();
    let served_before_1 = seeder.meta().peer_stats().requests_served;
    let futs1 = (0..6).map(|_| {
        send_get(
            client_server.addr(),
            "/v1/meta/segments?imdbId=tt0903747&season=8&episode=1",
        )
    });
    let replies1 = tokio::time::timeout(LIMIT, join_all(futs1))
        .await
        .expect("burst 1 timeout");
    for r in replies1 {
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.json()["source"], json!("p2p"));
        assert_eq!(
            r.json()["intro"],
            json!({ "startMs": 1000, "endMs": 35000 })
        );
    }
    assert_eq!(
        client_mesh.peer_queries_sent() - mesh_before_1,
        1,
        "coalescing ahead of mesh must send exactly 1 mesh query for a 6-request burst"
    );
    assert_eq!(
        seeder.meta().peer_stats().requests_served - served_before_1,
        1
    );
    assert_eq!(mock.hit_count(), 0);

    // Burst 2: 6 concurrent cold requests for s8e2 (mesh miss -> delayed upstream HIT) -> 1 mesh query, 1 upstream
    let mesh_before_2 = client_mesh.peer_queries_sent();
    let futs2 = (0..6).map(|_| {
        send_get(
            client_server.addr(),
            "/v1/meta/segments?imdbId=tt0903747&season=8&episode=2",
        )
    });
    let replies2 = tokio::time::timeout(LIMIT, join_all(futs2))
        .await
        .expect("burst 2 timeout");
    for r in replies2 {
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(
            r.json()["intro"],
            json!({ "startMs": 1500, "endMs": 45000 })
        );
    }
    assert_eq!(
        client_mesh.peer_queries_sent() - mesh_before_2,
        1,
        "mesh-miss burst must send exactly 1 mesh query"
    );
    assert_eq!(
        mock.hit_count(),
        1,
        "mesh-miss burst must send exactly 1 upstream request"
    );

    // Burst 3: 6 concurrent cold requests for s8e3 (mesh miss -> delayed upstream 503) -> 1 mesh, 1 upstream
    let mesh_before_3 = client_mesh.peer_queries_sent();
    let futs3 = (0..6).map(|_| {
        send_get(
            client_server.addr(),
            "/v1/meta/segments?imdbId=tt0903747&season=8&episode=3",
        )
    });
    let replies3 = tokio::time::timeout(LIMIT, join_all(futs3))
        .await
        .expect("burst 3 timeout");
    for r in replies3 {
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.json()["source"], json!("none"));
    }
    assert_eq!(client_mesh.peer_queries_sent() - mesh_before_3, 1);
    assert_eq!(mock.hit_count(), 2);

    close_all(client_server, client).await;
    tokio::time::timeout(LIMIT, seeder.close())
        .await
        .expect("seeder close timeout")
        .expect("seeder close");
    mock.close().await;

    // Part B: No-node mode coalescing + short temporary-failure backoff
    let no_node_mock = MockIntroDbServer::start_with_handler(Arc::new(|path, seq| {
        Box::pin(async move {
            if path == "/segments?imdb_id=tt0903747&season=9&episode=1" {
                return MockReply {
                    status: StatusCode::OK,
                    body: Bytes::from(
                        serde_json::to_vec(&json!({
                            "imdb_id": "tt0903747",
                            "season": 9,
                            "episode": 1,
                            "intro": { "start_ms": 2000, "end_ms": 40000 }
                        }))
                        .expect("serialize"),
                    ),
                    location: None,
                    delay: Duration::from_millis(120),
                };
            }
            if path == "/segments?imdb_id=tt0903747&season=9&episode=2" {
                if seq <= 2 {
                    return MockReply {
                        status: StatusCode::SERVICE_UNAVAILABLE,
                        body: Bytes::from_static(br#"{"error":"busy"}"#),
                        location: None,
                        delay: Duration::from_millis(100),
                    };
                }
                return MockReply::json(json!({
                    "imdb_id": "tt0903747",
                    "season": 9,
                    "episode": 2,
                    "intro": { "start_ms": 3000, "end_ms": 41000 }
                }));
            }
            MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#)
        })
    }))
    .await;

    let server_nonode = bind_api_without_node(Options {
        introdb: Some(
            no_node_mock.config_with_backoff(Duration::from_secs(3), Duration::from_millis(200)),
        ),
        ..Options::default()
    })
    .await;

    // No-node cold HIT burst -> coalesces to 1 upstream call
    let nn_futs1 = (0..6).map(|_| {
        send_get(
            server_nonode.addr(),
            "/v1/meta/segments?imdbId=tt0903747&season=9&episode=1",
        )
    });
    let nn_res1 = tokio::time::timeout(LIMIT, join_all(nn_futs1))
        .await
        .expect("no-node burst 1 timeout");
    for r in nn_res1 {
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.json()["source"], json!("introdb"));
        assert_eq!(
            r.json()["intro"],
            json!({ "startMs": 2000, "endMs": 40000 })
        );
    }
    assert_eq!(
        no_node_mock.hit_count(),
        1,
        "no-node burst must coalesce to 1 upstream request"
    );

    // No-node temporary failure burst -> 1 upstream call, short backoff suppresses immediate retry, recovers after
    let nn_futs2 = (0..6).map(|_| {
        send_get(
            server_nonode.addr(),
            "/v1/meta/segments?imdbId=tt0903747&season=9&episode=2",
        )
    });
    let nn_res2 = tokio::time::timeout(LIMIT, join_all(nn_futs2))
        .await
        .expect("no-node burst 2 timeout");
    for r in nn_res2 {
        assert_eq!(r.json()["source"], json!("none"));
    }
    assert_eq!(no_node_mock.hit_count(), 2);

    let nn_suppressed = send_get(
        server_nonode.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=9&episode=2",
    )
    .await;
    assert_eq!(nn_suppressed.json()["source"], json!("none"));
    assert_eq!(
        no_node_mock.hit_count(),
        2,
        "no-node mode must respect short error backoff"
    );

    tokio::time::sleep(Duration::from_millis(260)).await;
    let nn_recovered = send_get(
        server_nonode.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=9&episode=2",
    )
    .await;
    assert_eq!(nn_recovered.json()["source"], json!("introdb"));
    assert_eq!(no_node_mock.hit_count(), 3);

    tokio::time::timeout(LIMIT, server_nonode.close())
        .await
        .expect("close no-node timeout");
    no_node_mock.close().await;
}

#[tokio::test]
async fn upstream_timeout_and_oversized_body_return_source_none() {
    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=3&episode=1".to_owned(),
        MockReply {
            status: StatusCode::OK,
            body: Bytes::from_static(br#"{"intro":{"start_ms":1000,"end_ms":5000}}"#),
            location: None,
            delay: Duration::from_millis(600),
        },
    );
    let huge = format!(
        r#"{{"imdb_id":"tt0903747","intro":{{"start_ms":1000,"end_ms":5000}},"pad":"{}"}}"#,
        "a".repeat(MAX_INTRODB_RESPONSE_BYTES as usize + 1024)
    );
    routes.insert(
        "/segments?imdb_id=tt0903747&season=3&episode=2".to_owned(),
        MockReply {
            status: StatusCode::OK,
            body: Bytes::from(huge),
            location: None,
            delay: Duration::ZERO,
        },
    );
    let mock = MockIntroDbServer::start(routes).await;

    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false, false).await;
    let server = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_millis(150))),
            ..Options::default()
        },
        node.clone(),
    )
    .await;

    let timed_out = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=3&episode=1",
    )
    .await;
    assert_eq!(timed_out.status, StatusCode::OK);
    assert_eq!(timed_out.json()["source"], json!("none"));

    let oversized = send_get(
        server.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=3&episode=2",
    )
    .await;
    assert_eq!(oversized.status, StatusCode::OK);
    assert_eq!(oversized.json()["source"], json!("none"));

    close_all(server, node).await;
    mock.close().await;
}

#[tokio::test]
async fn ipc_peer_command_meta_segments_dispatches_tv_movie_and_errors() {
    assert!(PeerCommands::is_peer_method("meta.segments"));

    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=4&episode=5".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0903747",
            "season": 4,
            "episode": 5,
            "intro": { "start_ms": 3000, "end_ms": 48000 }
        })),
    );
    routes.insert(
        "/segments?imdb_id=tt0133093&is_movie=true".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0133093",
            "media_type": "movie",
            "is_movie": true,
            "season": 0,
            "episode": 0,
            "post_credits": { "start_ms": 7000000, "end_ms": 7050000 }
        })),
    );
    let mock = MockIntroDbServer::start(routes).await;

    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false, false).await;
    let api = Arc::new(Api::with_node(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node.clone(),
    ));
    let peer = PeerCommands::new();
    peer.set_api(Some(api));

    let tv = tokio::time::timeout(
        LIMIT,
        peer.dispatch_control(
            "meta.segments",
            json!({ "imdbId": "tt0903747", "season": 4, "episode": 5 }),
        ),
    )
    .await
    .expect("ipc timeout")
    .expect("valid TV ipc");
    assert_eq!(tv["source"], json!("introdb"));
    assert_eq!(tv["intro"], json!({ "startMs": 3000, "endMs": 48000 }));

    let tv_cached = tokio::time::timeout(
        LIMIT,
        peer.dispatch_control(
            "meta.segments",
            json!({ "imdbId": "tt0903747", "season": 4, "episode": 5 }),
        ),
    )
    .await
    .expect("ipc cached timeout")
    .expect("cached TV ipc");
    assert_eq!(tv_cached["source"], json!("p2p"));
    assert_eq!(mock.hit_count(), 1);

    let movie = tokio::time::timeout(
        LIMIT,
        peer.dispatch_control(
            "meta.segments",
            json!({ "imdb_id": "TT0133093", "is_movie": true }),
        ),
    )
    .await
    .expect("ipc movie timeout")
    .expect("valid movie ipc");
    assert_eq!(movie["imdbId"], json!("tt0133093"));
    assert_eq!(movie["isMovie"], json!(true));
    assert_eq!(movie["season"], Value::Null);
    assert_eq!(movie["episode"], Value::Null);
    assert_eq!(
        movie["postCredits"],
        json!({ "startMs": 7000000, "endMs": 7050000 })
    );

    let err = tokio::time::timeout(
        LIMIT,
        peer.dispatch_control("meta.segments", json!({ "imdbId": "bad" })),
    )
    .await
    .expect("ipc err timeout")
    .expect_err("invalid imdbId must fail");
    assert!(err.contains("imdbId"), "unexpected error: {err}");
    assert_eq!(mock.paths().len(), 2);

    peer.set_api(None);
    tokio::time::timeout(LIMIT, node.close())
        .await
        .expect("node close timeout")
        .expect("node close");
    mock.close().await;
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

struct SegmentPeerHost {
    conns: Vec<ConnectionHandle>,
    cache: Arc<SegmentsDiskCache>,
}

impl MetaPeerHost for SegmentPeerHost {
    fn peer_connections(&self) -> Vec<ConnectionHandle> {
        self.conns.clone()
    }
    fn allow_conn(&self, _mux: &Mux) -> bool {
        true
    }
    fn local_get_card(&self, _id: String) -> BoxFuture<'static, Option<MetaCard>> {
        Box::pin(async { None })
    }
    fn local_get_detail(&self, _id: String) -> BoxFuture<'static, Option<MetaDetail>> {
        Box::pin(async { None })
    }
    fn local_get_art(&self, _hash: String) -> BoxFuture<'static, Option<LocalArt>> {
        Box::pin(async { None })
    }
    fn cache_art(&self, _hash: &str, _bytes: &[u8], _mime_code: u8, _width: u16, _height: u16) {}

    fn local_get_segments(&self, key: String) -> BoxFuture<'static, Option<Vec<u8>>> {
        let cache = Arc::clone(&self.cache);
        Box::pin(async move { cache.get_positive_wire(&key) })
    }

    fn cache_segments(&self, key: &str, payload: &[u8]) {
        let _ = self.cache.put_encoded(key, payload);
    }
}

#[tokio::test]
async fn p2p_peer_mesh_preserves_v1_expiry_across_hops_and_never_broadcasts_negative_cache() {
    let dir_a = TempDir::new().expect("dir_a");
    let dir_b = TempDir::new().expect("dir_b");
    let cache_a = SegmentsDiskCache::open(dir_a.path().to_path_buf(), 64, 1024 * 1024);
    let cache_b = SegmentsDiskCache::open(dir_b.path().to_path_buf(), 64, 1024 * 1024);

    let query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None).expect("query");
    let expected = SegmentsData {
        intro: Some(SegmentWindow {
            start_ms: 2500,
            end_ms: 58000,
        }),
        recap: None,
        outro: Some(SegmentWindow {
            start_ms: 2700000,
            end_ms: 2760000,
        }),
        post_credits: None,
        no_intro: false,
        no_recap: true,
        no_outro: false,
    };
    let now = now_ms();
    let original_expires_at = now + 3_600_000;
    let raw_v1 = encode_segments_cache_record(
        &query,
        &expected,
        Some(now.saturating_sub(1_000)),
        Some(original_expires_at),
    )
    .expect("encode v1");
    cache_a
        .put_encoded(&query.cache_key(), &raw_v1)
        .expect("seed peer A cache");

    let neg_query =
        parse_segments_query(Some("tt0133093"), None, None, Some("1")).expect("movie query");
    cache_a
        .put(&neg_query, &SegmentsData::default())
        .expect("seed negative record on peer A");

    let (mux_b, mux_a) = memory_mux_pair([0xau8; 32], [0xbu8; 32]);
    mux_b.ready();
    mux_a.ready();
    let conn_b = ConnectionHandle::for_integration_test([0xbu8; 32], mux_b.clone());
    let conn_a = ConnectionHandle::for_integration_test([0xau8; 32], mux_a.clone());

    let mesh_a = MetaPeerMesh::new(Arc::new(SegmentPeerHost {
        conns: vec![conn_a],
        cache: Arc::clone(&cache_a),
    }));
    let mesh_b = MetaPeerMesh::new(Arc::new(SegmentPeerHost {
        conns: vec![conn_b],
        cache: Arc::clone(&cache_b),
    }));

    let hit = tokio::time::timeout(LIMIT, mesh_b.query_segments(&query))
        .await
        .expect("peer query timeout")
        .expect("peer B should receive segments from peer A");
    assert_eq!(hit.record.v, 1);
    assert_eq!(hit.record.id, "segments:tt0903747:s1e1");
    assert_eq!(hit.record.data(), expected);
    assert_eq!(
        hit.record.expires_at, original_expires_at,
        "peer hop must preserve original expiresAt without renewing TTL"
    );
    assert!(hit.source.starts_with("peer:"));
    assert_eq!(mesh_a.stats().requests_served, 1);
    assert_eq!(mesh_b.stats().peer_hits, 1);

    let stored_b = cache_b
        .get(&query)
        .expect("peer B disk cache must hold written-through record");
    assert_eq!(stored_b.data(), expected);
    assert_eq!(stored_b.expires_at, original_expires_at);

    let neg_hit = tokio::time::timeout(LIMIT, mesh_b.query_segments(&neg_query))
        .await
        .expect("negative peer query timeout");
    assert!(neg_hit.is_none());
    assert!(cache_b.get(&neg_query).is_none());
    assert_eq!(mesh_b.stats().rejected_corrupt, 0);

    mesh_a.close();
    mesh_b.close();
    mux_a.destroy();
    mux_b.destroy();
}

#[tokio::test]
async fn p2p_peer_mesh_enforces_strict_v1_wire_contract_and_valid_json_4096_cap() {
    let q_exact_4096 =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None).expect("q1");
    let q_over_4097 =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("2"), None).expect("q2");
    let q_missing_cached_at =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("3"), None).expect("q3");
    let q_over_cached_ttl =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("4"), None).expect("q4");
    let q_over_now_ttl =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("5"), None).expect("q5");
    let q_bad_flag =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("6"), None).expect("q6");
    let q_missing_identity =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("7"), None).expect("q7");
    let q_empty_neg =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("8"), None).expect("q8");
    let q_fractional_span =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("9"), None).expect("q9");
    let q_snake_case_wire =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("10"), None).expect("q10");
    let q_omitted_movie_coords =
        parse_segments_query(Some("tt0133093"), None, None, Some("1")).expect("q11");

    let dir_c = TempDir::new().expect("dir_c");
    let cache_c = SegmentsDiskCache::open(dir_c.path().to_path_buf(), 64, 1024 * 1024);
    let (cli_mux, srv_mux) = memory_mux_pair([0xcu8; 32], [0xdu8; 32]);
    let srv_task = tokio::spawn(async move {
        let mut pairs = srv_mux.pair(META_QUERY_PROTOCOL, None);
        srv_mux.ready();
        if let Some(req) = pairs.recv().await {
            let mut ch = srv_mux
                .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
                .expect("open srv");
            drop(req);
            while let Some(ev) = ch.recv().await {
                if let Event::Message(msg) = ev
                    && msg.kind == 0
                {
                    let mut r = compact_encoding::Reader::new(msg.data);
                    if let Ok(inner) = r.buffer()
                        && let Some(decoded) = decode_meta_req(&inner)
                    {
                        let now = now_ms();
                        let payload = if decoded.key.ends_with(":s1e1") {
                            let base = serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e1",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 1,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize 4096 base");
                            pad_valid_json_to(&base, MAX_SEGMENTS_CACHE_BYTES)
                        } else if decoded.key.ends_with(":s1e2") {
                            let base = serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e2",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 2,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize 4097 base");
                            pad_valid_json_to(&base, MAX_SEGMENTS_CACHE_BYTES + 1)
                        } else if decoded.key.ends_with(":s1e3") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e3",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 3,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize missing cachedAt")
                        } else if decoded.key.ends_with(":s1e4") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e4",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 4,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now - SEGMENTS_POSITIVE_TTL_MS,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize over cachedAt+7d")
                        } else if decoded.key.ends_with(":s1e5") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e5",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 5,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now + 60_000,
                                "expiresAt": now + SEGMENTS_POSITIVE_TTL_MS + 60_000
                            }))
                            .expect("serialize over now+7d")
                        } else if decoded.key.ends_with(":s1e6") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e6",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 6,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": "yes",
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize bad flag")
                        } else if decoded.key.ends_with(":s1e7") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e7",
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize missing imdbId/season/episode")
                        } else if decoded.key.ends_with(":s1e8") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e8",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 8,
                                "isMovie": false,
                                "intro": null,
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize empty negative")
                        } else if decoded.key.ends_with(":s1e9") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e9",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 9,
                                "isMovie": false,
                                "intro": { "startMs": 2500.5, "endMs": 58000 },
                                "recap": null,
                                "outro": null,
                                "postCredits": null,
                                "noIntro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize fractional span")
                        } else if decoded.key.ends_with(":s1e10") {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0903747:s1e10",
                                "imdbId": "tt0903747",
                                "season": 1,
                                "episode": 10,
                                "isMovie": false,
                                "intro": { "start_ms": 1000, "end_ms": 5000 },
                                "recap": null,
                                "outro": null,
                                "post_credits": null,
                                "no_intro": false,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize snake_case wire")
                        } else {
                            serde_json::to_vec(&json!({
                                "v": 1,
                                "id": "segments:tt0133093:movie",
                                "imdbId": "tt0133093",
                                "isMovie": true,
                                "intro": null,
                                "recap": null,
                                "outro": null,
                                "postCredits": { "startMs": 7800000, "endMs": 7890000 },
                                "noIntro": true,
                                "noRecap": false,
                                "noOutro": false,
                                "cachedAt": now,
                                "expiresAt": now + 60_000
                            }))
                            .expect("serialize omitted movie coords")
                        };
                        let res_bytes = encode_meta_res(&MetaRes {
                            ver: 1,
                            req_id: decoded.req_id,
                            status: STATUS_OK,
                            mime: 0,
                            width: 0,
                            height: 0,
                            payload,
                        });
                        let mut w = compact_encoding::Writer::new();
                        w.buffer(&res_bytes);
                        ch.send_raw(1, &w.into_vec());
                    }
                }
            }
        }
    });
    cli_mux.ready();
    let conn_c = ConnectionHandle::for_integration_test([0xdu8; 32], cli_mux.clone());
    let mesh_c = MetaPeerMesh::new(Arc::new(SegmentPeerHost {
        conns: vec![conn_c],
        cache: Arc::clone(&cache_c),
    }));

    // Positive control: valid canonical JSON padded to exact 4096 bytes ACCEPTED and written through
    let ok_4096 = tokio::time::timeout(LIMIT, mesh_c.query_segments(&q_exact_4096))
        .await
        .expect("4096 query timeout")
        .expect("valid JSON at exact 4096 bytes must be accepted");
    assert_eq!(
        ok_4096.record.intro,
        Some(SegmentWindow {
            start_ms: 1000,
            end_ms: 5000
        })
    );
    assert!(cache_c.get(&q_exact_4096).is_some());

    // All 10 invalid wire cases REJECTED before disk or RAM
    for q in [
        &q_over_4097,
        &q_missing_cached_at,
        &q_over_cached_ttl,
        &q_over_now_ttl,
        &q_bad_flag,
        &q_missing_identity,
        &q_empty_neg,
        &q_fractional_span,
        &q_snake_case_wire,
        &q_omitted_movie_coords,
    ] {
        let res = tokio::time::timeout(LIMIT, mesh_c.query_segments(q))
            .await
            .expect("bad peer query timeout");
        assert!(
            res.is_none(),
            "corrupt payload for {} must be rejected",
            q.cache_key()
        );
        assert!(cache_c.get(q).is_none());
    }
    assert_eq!(mesh_c.stats().rejected_corrupt, 10);

    mesh_c.close();
    srv_task.abort();
    cli_mux.destroy();
}
