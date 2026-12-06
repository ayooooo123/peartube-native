use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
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
    IntroDbConfig, MAX_SEGMENTS_CACHE_BYTES, SegmentWindow, SegmentsData, SegmentsDiskCache,
    parse_segments_query,
};
use peartube_native::meta_wire::{MetaCard, MetaDetail};
use peartube_native::node::core::{CoreNode, create_node};
use peartube_native::node::network::ConnectionHandle;
use peartube_native::peer_commands::PeerCommands;

const LIMIT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct MockReply {
    status: StatusCode,
    body: Bytes,
    delay: Duration,
}

impl MockReply {
    fn json(value: Value) -> Self {
        Self {
            status: StatusCode::OK,
            body: Bytes::from(serde_json::to_vec(&value).expect("serialize mock json")),
            delay: Duration::ZERO,
        }
    }

    fn status(status: StatusCode, body: &'static str) -> Self {
        Self {
            status,
            body: Bytes::from_static(body.as_bytes()),
            delay: Duration::ZERO,
        }
    }
}

struct MockIntroDbServer {
    base_url: String,
    hits: Arc<AtomicUsize>,
    seen_paths: Arc<Mutex<Vec<String>>>,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockIntroDbServer {
    async fn start(routes: HashMap<String, MockReply>) -> Self {
        let listener = tokio::time::timeout(LIMIT, TcpListener::bind("127.0.0.1:0"))
            .await
            .expect("bind mock listener timeout")
            .expect("bind mock listener");
        let addr = listener.local_addr().expect("mock local_addr");
        let routes = Arc::new(routes);
        let hits = Arc::new(AtomicUsize::new(0));
        let seen_paths = Arc::new(Mutex::new(Vec::new()));
        let (tx, mut rx) = oneshot::channel();

        let task_routes = Arc::clone(&routes);
        let task_hits = Arc::clone(&hits);
        let task_seen = Arc::clone(&seen_paths);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let routes = Arc::clone(&task_routes);
                        let hits = Arc::clone(&task_hits);
                        let seen = Arc::clone(&task_seen);
                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let routes = Arc::clone(&routes);
                                let hits = Arc::clone(&hits);
                                let seen = Arc::clone(&seen);
                                async move {
                                    let path_and_query = req
                                        .uri()
                                        .path_and_query()
                                        .map(|pq| pq.as_str().to_owned())
                                        .unwrap_or_default();
                                    hits.fetch_add(1, Ordering::SeqCst);
                                    seen.lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(path_and_query.clone());
                                    let reply = routes.get(&path_and_query).cloned().unwrap_or_else(
                                        || MockReply::status(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#),
                                    );
                                    if !reply.delay.is_zero() {
                                        tokio::time::sleep(reply.delay).await;
                                    }
                                    let res = Response::builder()
                                        .status(reply.status)
                                        .header(header::CONTENT_TYPE, "application/json")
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

async fn close_all(server: ApiServer, node: Arc<CoreNode>) {
    tokio::time::timeout(LIMIT, async {
        server.close().await;
        let _ = node.close().await;
    })
    .await
    .expect("close timed out");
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
        "/v1/meta/segments?imdbId=TT0903747&season=1&episode=1",
        "/v1/meta/segments?imdbId=tt0903747",
        "/v1/meta/segments?imdbId=tt0903747&season=0&episode=1",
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
async fn introdb_fetch_normalizes_writes_through_and_reuses_disk_cache() {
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
            "recap": { "start_ms": 5000, "end_ms": 5000 },
            "outro": { "start_ms": 2700000, "end_ms": 2760000 },
            "post_credits": null,
            "no_intro": false,
            "no_recap": true,
            "no_outro": false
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
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": { "start_ms": 7800000, "end_ms": 7890000 },
            "no_intro": true,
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

    // First TV request fetches clearnet IntroDB and normalizes exact schema
    let first = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=1",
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

    // Second TV request hits write-through local cache -> source: "p2p", zero new upstream hits
    let second = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=1",
    )
    .await;
    assert_eq!(second.status, StatusCode::OK);
    assert_eq!(second.json()["source"], json!("p2p"));
    assert_eq!(
        second.json()["intro"],
        json!({ "startMs": 2500, "endMs": 58000 })
    );
    assert_eq!(mock.hit_count(), 1);

    // Movie lookup uses is_movie=true upstream and normalizes season/episode to null
    let movie = send_get(addr, "/v1/meta/segments?imdbId=tt0133093&isMovie=1").await;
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

    // 404 miss returns source: "none" and does not cache empty data
    let miss = send_get(
        addr,
        "/v1/meta/segments?imdbId=tt9999999&season=1&episode=1",
    )
    .await;
    assert_eq!(miss.status, StatusCode::OK);
    assert_eq!(
        miss.json(),
        json!({
            "imdbId": "tt9999999",
            "season": 1,
            "episode": 1,
            "isMovie": false,
            "source": "none",
            "intro": null,
            "recap": null,
            "outro": null,
            "postCredits": null,
            "noIntro": false,
            "noRecap": false,
            "noOutro": false
        })
    );
    assert_eq!(mock.hit_count(), 3);

    close_all(server, node).await;

    // Reopen node on the same storage dir: cached TV record persists and serves without clearnet hit
    let node2 = open_test_node(&dir, false, false).await;
    let server2 = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node2.clone(),
    )
    .await;
    let persisted = send_get(
        server2.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=1&episode=1",
    )
    .await;
    assert_eq!(persisted.status, StatusCode::OK);
    assert_eq!(persisted.json()["source"], json!("p2p"));
    assert_eq!(
        persisted.json()["intro"],
        json!({ "startMs": 2500, "endMs": 58000 })
    );
    assert_eq!(mock.hit_count(), 3);

    close_all(server2, node2).await;
    mock.close().await;
}

#[tokio::test]
async fn privacy_p2p_only_blocks_clearnet_while_private_routing_allows_it() {
    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=2&episode=3".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0903747",
            "intro": { "start_ms": 1000, "end_ms": 42000 },
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        })),
    );
    let mock = MockIntroDbServer::start(routes).await;

    // Case 1: p2pOnlyMetadata = true -> blocks clearnet fetch on miss, returns cached hit on p2p
    let dir_p2p = TempDir::new().expect("tempdir p2p");
    let node_p2p = open_test_node(&dir_p2p, false, true).await;
    let server_p2p = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node_p2p.clone(),
    )
    .await;

    let blocked = send_get(
        server_p2p.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=3",
    )
    .await;
    assert_eq!(blocked.status, StatusCode::OK);
    assert_eq!(blocked.json()["source"], json!("none"));
    assert_eq!(blocked.json()["intro"], Value::Null);
    assert_eq!(
        mock.hit_count(),
        0,
        "p2pOnlyMetadata must skip clearnet IntroDB fetch"
    );

    // Pre-populate local cache under p2pOnlyMetadata = true: cache hit still serves source: "p2p"
    let q = parse_segments_query(Some("tt0903747"), Some("2"), Some("3"), None).expect("query");
    node_p2p
        .meta()
        .cache_segments(
            &q,
            &SegmentsData {
                intro: Some(SegmentWindow {
                    start_ms: 1000,
                    end_ms: 42000,
                }),
                ..SegmentsData::default()
            },
        )
        .expect("cache local segments");
    let cached_hit = send_get(
        server_p2p.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=3",
    )
    .await;
    assert_eq!(cached_hit.status, StatusCode::OK);
    assert_eq!(cached_hit.json()["source"], json!("p2p"));
    assert_eq!(
        cached_hit.json()["intro"],
        json!({ "startMs": 1000, "endMs": 42000 })
    );
    assert_eq!(mock.hit_count(), 0);
    close_all(server_p2p, node_p2p).await;

    // Case 2: privateRouting = true, p2pOnlyMetadata = false -> DOES NOT block clearnet IntroDB
    let dir_priv = TempDir::new().expect("tempdir priv");
    let node_priv = open_test_node(&dir_priv, true, false).await;
    let server_priv = bind_api(
        Options {
            introdb: Some(mock.config(Duration::from_secs(2))),
            ..Options::default()
        },
        node_priv.clone(),
    )
    .await;

    let allowed = send_get(
        server_priv.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=3",
    )
    .await;
    assert_eq!(allowed.status, StatusCode::OK);
    assert_eq!(allowed.json()["source"], json!("introdb"));
    assert_eq!(
        allowed.json()["intro"],
        json!({ "startMs": 1000, "endMs": 42000 })
    );
    assert_eq!(
        mock.hit_count(),
        1,
        "privateRouting alone must NOT block clearnet IntroDB fetch"
    );

    // Subsequent read hits local write-through cache
    let cached_priv = send_get(
        server_priv.addr(),
        "/v1/meta/segments?imdbId=tt0903747&season=2&episode=3",
    )
    .await;
    assert_eq!(cached_priv.status, StatusCode::OK);
    assert_eq!(cached_priv.json()["source"], json!("p2p"));
    assert_eq!(mock.hit_count(), 1);

    close_all(server_priv, node_priv).await;
    mock.close().await;
}

#[tokio::test]
async fn upstream_timeout_and_oversized_body_return_source_none() {
    let mut routes = HashMap::new();
    routes.insert(
        "/segments?imdb_id=tt0903747&season=3&episode=1".to_owned(),
        MockReply {
            status: StatusCode::OK,
            body: Bytes::from_static(br#"{"intro":{"start_ms":1000,"end_ms":5000}}"#),
            delay: Duration::from_millis(600),
        },
    );
    let huge = format!(
        r#"{{"imdb_id":"tt0903747","intro":{{"start_ms":1000,"end_ms":5000}},"pad":"{}"}}"#,
        "a".repeat(40_000)
    );
    routes.insert(
        "/segments?imdb_id=tt0903747&season=3&episode=2".to_owned(),
        MockReply {
            status: StatusCode::OK,
            body: Bytes::from(huge),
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
            "intro": { "start_ms": 3000, "end_ms": 48000 }
        })),
    );
    routes.insert(
        "/segments?imdb_id=tt0133093&is_movie=true".to_owned(),
        MockReply::json(json!({
            "imdb_id": "tt0133093",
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
            json!({ "imdbId": "tt0133093", "isMovie": true }),
        ),
    )
    .await
    .expect("ipc movie timeout")
    .expect("valid movie ipc");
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
        Box::pin(async move { cache.get_raw(&key) })
    }

    fn cache_segments(&self, key: &str, payload: &[u8]) {
        let _ = self.cache.put_raw(key, payload);
    }
}

#[tokio::test]
async fn p2p_peer_mesh_serves_and_writes_through_segments_and_rejects_corrupt() {
    let dir_a = TempDir::new().expect("dir_a");
    let dir_b = TempDir::new().expect("dir_b");
    let cache_a = SegmentsDiskCache::open(dir_a.path().to_path_buf(), 64);
    let cache_b = SegmentsDiskCache::open(dir_b.path().to_path_buf(), 64);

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
    cache_a.put(&query, &expected).expect("seed peer A cache");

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
    assert_eq!(hit.data, expected);
    assert!(hit.source.starts_with("peer:"));
    assert_eq!(mesh_a.stats().requests_served, 1);
    assert_eq!(mesh_b.stats().peer_hits, 1);

    // Peer B wrote the validated record through into its own local disk cache
    assert_eq!(cache_b.get(&query), Some(expected));

    mesh_a.close();
    mesh_b.close();
    mux_a.destroy();
    mux_b.destroy();
}

#[tokio::test]
async fn p2p_peer_mesh_rejects_oversized_and_mismatched_segments() {
    let query_oversized =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None).expect("query");
    let query_mismatch =
        parse_segments_query(Some("tt0903747"), Some("1"), Some("2"), None).expect("query");

    let dir_c = TempDir::new().expect("dir_c");
    let cache_c = SegmentsDiskCache::open(dir_c.path().to_path_buf(), 64);
    let (cli_mux, bad_srv_mux) = memory_mux_pair([0xcu8; 32], [0xdu8; 32]);
    let srv_task = tokio::spawn(async move {
        let mut pairs = bad_srv_mux.pair(META_QUERY_PROTOCOL, None);
        bad_srv_mux.ready();
        if let Some(req) = pairs.recv().await {
            let mut ch = bad_srv_mux
                .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
                .expect("open bad srv");
            drop(req);
            while let Some(ev) = ch.recv().await {
                if let Event::Message(msg) = ev
                    && msg.kind == 0
                {
                    let mut r = compact_encoding::Reader::new(msg.data);
                    if let Ok(inner) = r.buffer()
                        && let Some(decoded) = decode_meta_req(&inner)
                    {
                        let bad_payload = if decoded.key.ends_with("s1e1") {
                            vec![b'x'; MAX_SEGMENTS_CACHE_BYTES + 16]
                        } else {
                            serde_json::to_vec(&json!({
                                "imdbId": "tt0000001",
                                "season": 1,
                                "episode": 2,
                                "isMovie": false,
                                "intro": { "startMs": 1000, "endMs": 5000 }
                            }))
                            .expect("serialize mismatched json")
                        };
                        let res_bytes = encode_meta_res(&MetaRes {
                            ver: 1,
                            req_id: decoded.req_id,
                            status: STATUS_OK,
                            mime: 0,
                            width: 0,
                            height: 0,
                            payload: bad_payload,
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

    let bad_oversized = tokio::time::timeout(LIMIT, mesh_c.query_segments(&query_oversized))
        .await
        .expect("oversized peer query timeout");
    assert!(bad_oversized.is_none());
    assert!(cache_c.get(&query_oversized).is_none());

    let bad_mismatch = tokio::time::timeout(LIMIT, mesh_c.query_segments(&query_mismatch))
        .await
        .expect("mismatch peer query timeout");
    assert!(bad_mismatch.is_none());
    assert!(cache_c.get(&query_mismatch).is_none());
    assert_eq!(mesh_c.stats().rejected_corrupt, 2);

    mesh_c.close();
    srv_task.abort();
    cli_mux.destroy();
}
