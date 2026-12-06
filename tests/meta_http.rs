use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode, header};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use tempfile::TempDir;

use peartube_native::http::{Api, ApiServer, ArtLookup, Options};
use peartube_native::meta_wire::{MetaCard, MetaDetail};
use peartube_native::node::core::{CoreNode, create_node};

const LIMIT: Duration = Duration::from_secs(15);

fn make_webp(width: u32, height: u32, salt: u8) -> Vec<u8> {
    let mut buf = vec![0u8; 32];
    buf[0..4].copy_from_slice(b"RIFF");
    buf[4..8].copy_from_slice(&(24u32).to_le_bytes());
    buf[8..12].copy_from_slice(b"WEBP");
    buf[12..16].copy_from_slice(b"VP8X");
    buf[16..20].copy_from_slice(&(10u32).to_le_bytes());
    let w = width.saturating_sub(1);
    let h = height.saturating_sub(1);
    buf[24] = (w & 0xff) as u8;
    buf[25] = ((w >> 8) & 0xff) as u8;
    buf[26] = ((w >> 16) & 0xff) as u8;
    buf[27] = (h & 0xff) as u8;
    buf[28] = ((h >> 8) & 0xff) as u8;
    buf[29] = ((h >> 16) & 0xff) as u8;
    buf[30] = salt;
    buf[31] = salt.wrapping_add(1);
    buf
}

struct Resp {
    status: StatusCode,
    headers: hyper::HeaderMap,
    body: Bytes,
}

impl Resp {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("valid JSON response body")
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

async fn send_req(
    addr: SocketAddr,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Resp {
    tokio::time::timeout(LIMIT, async {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let uri = format!("http://{addr}{path}");
        let mut builder = Request::builder().method(method).uri(uri);
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        let payload = match body {
            Some(v) => {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
                Bytes::from(serde_json::to_vec(&v).expect("serialize request JSON"))
            }
            None => Bytes::new(),
        };
        let req = builder.body(Full::new(payload)).expect("build request");
        let res = client.request(req).await.expect("HTTP request failed");
        let status = res.status();
        let headers = res.headers().clone();
        let body = res
            .into_body()
            .collect()
            .await
            .expect("read body")
            .to_bytes();
        Resp {
            status,
            headers,
            body,
        }
    })
    .await
    .expect("HTTP request timed out")
}

async fn open_test_node(dir: &TempDir, private_routing: bool) -> Arc<CoreNode> {
    tokio::time::timeout(LIMIT, async {
        create_node(json!({
            "storage": dir.path().display().to_string(),
            "bootstrap": [],
            "privateRouting": private_routing,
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
async fn meta_read_endpoints_card_detail_list_search_and_art() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let meta = node.meta().clone();

    let poster_bytes = make_webp(300, 450, 0x11);
    let backdrop_bytes = make_webp(1280, 720, 0x22);

    let (ch_key, poster_hash, backdrop_hash) = tokio::time::timeout(LIMIT, async {
        let ch = meta
            .create_channel(Some("Local Meta"))
            .await
            .expect("create metadata channel");
        let poster = meta
            .put_art(&ch.key, &poster_bytes, Some("image/webp"), 300, 450)
            .await
            .expect("put poster");
        let backdrop = meta
            .put_art(&ch.key, &backdrop_bytes, Some("image/webp"), 1280, 720)
            .await
            .expect("put backdrop");
        let card = MetaCard {
            id: "imdb:tt0133093".into(),
            kind: "movie".into(),
            title: "The Matrix".into(),
            subtitle: "Welcome to the Real World".into(),
            year: 1999,
            rating_x10: 87,
            genres: vec!["Sci-Fi".into(), "Action".into()],
            runtime_min: 136,
            thumb_hash: vec![1, 2, 3, 4],
            poster_hash: poster.hash.clone(),
            backdrop_hash: backdrop.hash.clone(),
            updated_at: 1_700_000_000_000,
        };
        meta.put_card(&ch.key, card).await.expect("put card");
        let detail = MetaDetail {
            id: "imdb:tt0133093".into(),
            synopsis: "A hacker discovers reality is a simulation.".into(),
            cast: vec!["Keanu Reeves".into()],
            directors: vec!["Lana Wachowski".into()],
            tags: vec!["cyberpunk".into()],
            backdrop_hash: backdrop.hash.clone(),
            items: Vec::new(),
            external_ids: Vec::new(),
            updated_at: 1_700_000_000_000,
        };
        meta.put_detail(&ch.key, detail).await.expect("put detail");
        meta.rebuild_snapshot(&ch.key)
            .await
            .expect("rebuild snapshot");
        (ch.key, poster.hash, backdrop.hash)
    })
    .await
    .expect("metadata setup timed out");

    let server = bind_api(Options::default(), node.clone()).await;
    let addr = server.addr();

    // Card: valid, missing, invalid
    let res = send_req(
        addr,
        Method::GET,
        "/v1/meta/card/imdb%3Att0133093",
        &[],
        None,
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    let card = res.json();
    assert_eq!(card["id"], "imdb:tt0133093");
    assert_eq!(card["title"], "The Matrix");
    assert_eq!(card["posterUrl"], format!("/v1/art/{poster_hash}"));
    assert_eq!(card["backdropUrl"], format!("/v1/art/{backdrop_hash}"));
    assert_eq!(card["thumbHash"], "AQIDBA==");
    assert_eq!(card["source"], ch_key);

    let missing_card = send_req(
        addr,
        Method::GET,
        "/v1/meta/card/imdb%3Att9999999",
        &[],
        None,
    )
    .await;
    assert_eq!(missing_card.status, StatusCode::NOT_FOUND);

    // A text that is no metadata id names no card: the app answers its route miss, not a 400.
    let bad_card = send_req(addr, Method::GET, "/v1/meta/card/not-valid-id", &[], None).await;
    assert_eq!(bad_card.status, StatusCode::NOT_FOUND);
    assert_eq!(bad_card.json(), json!({ "error": "not found" }));

    // Detail: valid & invalid
    let res = send_req(
        addr,
        Method::GET,
        "/v1/meta/detail/imdb%3Att0133093",
        &[],
        None,
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    let detail = res.json();
    assert_eq!(
        detail["synopsis"],
        "A hacker discovers reality is a simulation."
    );
    assert_eq!(detail["backdropUrl"], format!("/v1/art/{backdrop_hash}"));
    assert_eq!(detail["source"], ch_key);

    let bad_detail = send_req(addr, Method::GET, "/v1/meta/detail/bad%ZZ", &[], None).await;
    assert_eq!(bad_detail.status, StatusCode::BAD_REQUEST);
    let no_detail = send_req(addr, Method::GET, "/v1/meta/detail/not-valid-id", &[], None).await;
    assert_eq!(no_detail.status, StatusCode::NOT_FOUND);

    // List
    let res = send_req(addr, Method::GET, "/v1/meta/list/movie/popular", &[], None).await;
    assert_eq!(res.status, StatusCode::OK);
    let list = res.json();
    assert_eq!(list["slug"], "popular");
    assert_eq!(list["cards"][0]["id"], "imdb:tt0133093");
    assert_eq!(
        list["cards"][0]["posterUrl"],
        format!("/v1/art/{poster_hash}")
    );

    // Search
    let res = send_req(
        addr,
        Method::GET,
        "/v1/meta/search?kind=movie&q=matrix&limit=5",
        &[],
        None,
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    let search = res.json();
    assert_eq!(search["hits"][0]["id"], "imdb:tt0133093");
    assert_eq!(
        search["hits"][0]["posterUrl"],
        format!("/v1/art/{poster_hash}")
    );
    assert_eq!(search["source"], ch_key);

    // GET /v1/art/<hash>
    let art_path = format!("/v1/art/{poster_hash}");
    let res = send_req(addr, Method::GET, &art_path, &[], None).await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.body.as_ref(), poster_bytes.as_slice());
    assert_eq!(res.header("content-type"), Some("image/webp"));
    let expected_etag = format!("\"{poster_hash}\"");
    assert_eq!(res.header("etag"), Some(expected_etag.as_str()));
    assert_eq!(
        res.header("cache-control"),
        Some("public, max-age=31536000, immutable")
    );
    assert_eq!(res.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(res.header("access-control-allow-origin"), Some("*"));

    // HEAD /v1/art/<hash>
    let head = send_req(addr, Method::HEAD, &art_path, &[], None).await;
    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty());
    assert_eq!(
        head.header("content-length"),
        Some(poster_bytes.len().to_string().as_str())
    );
    assert_eq!(head.header("etag"), Some(expected_etag.as_str()));
    assert_eq!(head.header("x-content-type-options"), Some("nosniff"));

    // 304 Not Modified on matching If-None-Match
    let not_mod = send_req(
        addr,
        Method::GET,
        &art_path,
        &[("if-none-match", &expected_etag)],
        None,
    )
    .await;
    assert_eq!(not_mod.status, StatusCode::NOT_MODIFIED);
    assert!(not_mod.body.is_empty());
    assert_eq!(not_mod.header("etag"), Some(expected_etag.as_str()));

    // Non-hex64 -> 400; missing hex64 -> 404
    let bad_art = send_req(addr, Method::GET, "/v1/art/not-hex64", &[], None).await;
    assert_eq!(bad_art.status, StatusCode::BAD_REQUEST);
    let missing_art = send_req(
        addr,
        Method::GET,
        &format!("/v1/art/{}", "a".repeat(64)),
        &[],
        None,
    )
    .await;
    assert_eq!(missing_art.status, StatusCode::NOT_FOUND);

    close_all(server, node).await;
}

#[tokio::test]
async fn legacy_poster_and_backdrop_prefer_p2p_and_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let meta = node.meta().clone();

    let poster_bytes = make_webp(200, 300, 0x33);
    let backdrop_bytes = make_webp(1280, 720, 0x44);
    let (poster_hash, backdrop_hash) = tokio::time::timeout(LIMIT, async {
        let ch = meta
            .create_channel(Some("Art"))
            .await
            .expect("create channel");
        let poster = meta
            .put_art(&ch.key, &poster_bytes, Some("image/webp"), 200, 300)
            .await
            .expect("put poster");
        let backdrop = meta
            .put_art(&ch.key, &backdrop_bytes, Some("image/webp"), 1280, 720)
            .await
            .expect("put backdrop");
        meta.put_card(
            &ch.key,
            MetaCard {
                id: "imdb:tt0133093".into(),
                kind: "movie".into(),
                title: "The Matrix".into(),
                subtitle: String::new(),
                year: 1999,
                rating_x10: 87,
                genres: Vec::new(),
                runtime_min: 136,
                thumb_hash: Vec::new(),
                poster_hash: poster.hash.clone(),
                backdrop_hash: backdrop.hash.clone(),
                updated_at: 1_700_000_000_000,
            },
        )
        .await
        .expect("put card");
        (poster.hash, backdrop.hash)
    })
    .await
    .expect("setup timed out");

    let clearnet_hits = Arc::new(AtomicUsize::new(0));
    let poster_lookup: ArtLookup = {
        let hits = clearnet_hits.clone();
        Arc::new(move |tt: String| {
            let hits = hits.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                Some(format!(
                    "https://images.metahub.space/poster/small/{tt}/img"
                ))
            })
        })
    };
    let backdrop_lookup: ArtLookup = {
        let hits = clearnet_hits.clone();
        Arc::new(move |tt: String| {
            let hits = hits.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                Some(format!(
                    "https://images.metahub.space/background/medium/{tt}/img"
                ))
            })
        })
    };

    let options = Options {
        poster: Some(poster_lookup),
        backdrop: Some(backdrop_lookup),
        ..Options::default()
    };
    let server = bind_api(options, node.clone()).await;
    let addr = server.addr();

    // P2P hit: serves bytes directly with ETag and zero clearnet calls
    let res = send_req(addr, Method::GET, "/v1/poster/tt0133093", &[], None).await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.body.as_ref(), poster_bytes.as_slice());
    assert_eq!(
        res.header("etag"),
        Some(format!("\"{poster_hash}\"").as_str())
    );
    assert_eq!(clearnet_hits.load(Ordering::SeqCst), 0);

    let res = send_req(addr, Method::GET, "/v1/backdrop/tt0133093", &[], None).await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.body.as_ref(), backdrop_bytes.as_slice());
    assert_eq!(
        res.header("etag"),
        Some(format!("\"{backdrop_hash}\"").as_str())
    );
    assert_eq!(clearnet_hits.load(Ordering::SeqCst), 0);

    // P2P miss while clearnet allowed -> 302 redirect
    let fallback = send_req(addr, Method::GET, "/v1/poster/tt0000001", &[], None).await;
    assert_eq!(fallback.status, StatusCode::FOUND);
    assert_eq!(
        fallback.header("location"),
        Some("https://images.metahub.space/poster/small/tt0000001/img")
    );
    assert_eq!(clearnet_hits.load(Ordering::SeqCst), 1);

    // Enable p2pOnlyMetadata -> fail closed (404, zero clearnet calls)
    meta.set_p2p_only(true);
    let closed_poster = send_req(addr, Method::GET, "/v1/poster/tt0000001", &[], None).await;
    assert_eq!(closed_poster.status, StatusCode::NOT_FOUND);
    let closed_backdrop = send_req(addr, Method::GET, "/v1/backdrop/tt0000001", &[], None).await;
    assert_eq!(closed_backdrop.status, StatusCode::NOT_FOUND);
    assert_eq!(clearnet_hits.load(Ordering::SeqCst), 1);

    close_all(server, node).await;

    // Private routing node with p2pOnlyMetadata=false still fails closed (404, zero clearnet)
    let priv_dir = TempDir::new().expect("priv tempdir");
    let priv_node = open_test_node(&priv_dir, true).await;
    let priv_hits = Arc::new(AtomicUsize::new(0));
    let priv_poster: ArtLookup = {
        let hits = priv_hits.clone();
        Arc::new(move |tt: String| {
            let hits = hits.clone();
            Box::pin(async move {
                hits.fetch_add(1, Ordering::SeqCst);
                Some(format!(
                    "https://images.metahub.space/poster/small/{tt}/img"
                ))
            })
        })
    };
    let priv_server = bind_api(
        Options {
            poster: Some(priv_poster),
            ..Options::default()
        },
        priv_node.clone(),
    )
    .await;
    let priv_res = send_req(
        priv_server.addr(),
        Method::GET,
        "/v1/poster/tt0000001",
        &[],
        None,
    )
    .await;
    assert_eq!(priv_res.status, StatusCode::NOT_FOUND);
    assert_eq!(priv_hits.load(Ordering::SeqCst), 0);

    close_all(priv_server, priv_node).await;
}

#[tokio::test]
async fn meta_sources_owner_guard_crud_and_peer_mesh_stats() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let changed_calls = Arc::new(AtomicUsize::new(0));

    let options = Options {
        api_token: Some("meta-secret".to_owned()),
        on_meta_sources_changed: Some({
            let calls = changed_calls.clone();
            Arc::new(move |_list| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                })
            })
        }),
        ..Options::default()
    };
    let server = bind_api(options, node.clone()).await;
    let addr = server.addr();

    let key1 = "1".repeat(64);
    let key2 = "2".repeat(64);

    // Auth enforcement: all /v1/meta/sources* require owner token
    assert_eq!(
        send_req(addr, Method::GET, "/v1/meta/sources", &[], None)
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send_req(
            addr,
            Method::POST,
            "/v1/meta/sources",
            &[],
            Some(json!({ "key": key1 })),
        )
        .await
        .status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send_req(
            addr,
            Method::DELETE,
            &format!("/v1/meta/sources/{key1}"),
            &[],
            None,
        )
        .await
        .status,
        StatusCode::UNAUTHORIZED
    );

    let auth = [("authorization", "Bearer meta-secret")];

    // GET /v1/meta/sources with owner token
    let initial = send_req(addr, Method::GET, "/v1/meta/sources", &auth, None).await;
    assert_eq!(initial.status, StatusCode::OK);
    let body = initial.json();
    assert_eq!(body["sources"], json!([]));
    assert_eq!(body["p2pOnlyMetadata"], false);
    assert_eq!(body["seedFullMetadata"], false);
    assert_eq!(body["privateRouting"], false);
    assert_eq!(body["failClosed"], false);
    assert_eq!(
        body["peerMesh"],
        json!({
            "peers": 0,
            "requestsServed": 0,
            "cacheHits": 0,
            "peerHits": 0,
            "rejectedCorrupt": 0,
        })
    );

    // POST /v1/meta/sources adding source + toggling flags
    let added = send_req(
        addr,
        Method::POST,
        "/v1/meta/sources",
        &auth,
        Some(json!({
            "uri": format!("peartube://meta/{key1}?name=Community"),
            "p2pOnlyMetadata": true,
            "seedFullMetadata": true,
        })),
    )
    .await;
    assert_eq!(added.status, StatusCode::OK);
    let added_json = added.json();
    assert_eq!(added_json["source"]["key"], key1);
    assert_eq!(added_json["source"]["alias"], "Community");
    assert_eq!(added_json["p2pOnlyMetadata"], true);
    assert_eq!(added_json["seedFullMetadata"], true);
    assert_eq!(added_json["failClosed"], true);
    assert_eq!(added_json["sources"].as_array().map(Vec::len), Some(1));
    assert_eq!(changed_calls.load(Ordering::SeqCst), 1);

    // POST /v1/open with peartube://meta/<key2>
    let opened = send_req(
        addr,
        Method::POST,
        "/v1/open",
        &auth,
        Some(json!({ "uri": format!("peartube://meta/{key2}?name=Opened") })),
    )
    .await;
    assert_eq!(opened.status, StatusCode::OK);
    let opened_json = opened.json();
    assert_eq!(opened_json["action"], "meta");
    assert_eq!(opened_json["source"]["key"], key2);
    assert_eq!(changed_calls.load(Ordering::SeqCst), 2);

    // DELETE /v1/meta/sources/<key1>
    let deleted = send_req(
        addr,
        Method::DELETE,
        &format!("/v1/meta/sources/{key1}"),
        &auth,
        None,
    )
    .await;
    assert_eq!(deleted.status, StatusCode::OK);
    let deleted_json = deleted.json();
    assert_eq!(deleted_json["removed"], true);
    assert_eq!(deleted_json["sources"].as_array().map(Vec::len), Some(1));
    assert_eq!(deleted_json["sources"][0]["key"], key2);
    assert_eq!(deleted_json["failClosed"], true);
    assert_eq!(deleted_json["peerMesh"]["rejectedCorrupt"], 0);
    assert_eq!(changed_calls.load(Ordering::SeqCst), 3);

    close_all(server, node).await;
}

#[tokio::test]
async fn legacy_art_decodes_base64_data_urls_without_redirect() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
    let data_url = format!(
        "data:image/png;base64,{}",
        peartube_native::node::hash_state::base64_encode(png_bytes)
    );
    let poster_lookup: ArtLookup = Arc::new(move |_| {
        let url = data_url.clone();
        Box::pin(async move { Some(url) })
    });
    let server = bind_api(
        Options {
            poster: Some(poster_lookup),
            ..Options::default()
        },
        node.clone(),
    )
    .await;

    let res = send_req(
        server.addr(),
        Method::GET,
        "/v1/poster/tt0133093",
        &[],
        None,
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.header("content-type"), Some("image/png"));
    assert_eq!(res.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(res.header("location"), None);
    assert_eq!(res.body.as_ref(), png_bytes);

    close_all(server, node).await;
}

#[tokio::test]
async fn legacy_art_rejects_utf8_active_mime_and_empty_base64() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let webp_bytes = b"RIFF\x00\x00\x00\x00WEBPVP8 ".to_vec();
    let valid_webp = format!(
        "DATA:Image/WEBP;charset=utf-8;Base64,{}",
        peartube_native::node::hash_state::base64_encode(&webp_bytes)
    );
    let webp_expected = webp_bytes.clone();
    let poster_lookup: ArtLookup = Arc::new(move |tt| {
        let valid_webp = valid_webp.clone();
        Box::pin(async move {
            match tt.as_str() {
                "tt0000001" => Some("ééé".to_owned()),
                "tt0000002" => Some("ab🦀def".to_owned()),
                "tt0000003" => Some("data:é/png;base64,QQ==".to_owned()),
                "tt0000004" => {
                    Some("data:text/html;base64,PHNjcmlwdD5hbGVydCgxKTwvc2NyaXB0Pg==".to_owned())
                }
                "tt0000005" => {
                    Some("data:image/svg+xml;base64,PHN2ZyBvbmxvYWQ9ImFsZXJ0KDEpIi8+".to_owned())
                }
                "tt0000006" => Some("data:application/octet-stream;base64,AAAA".to_owned()),
                "tt0000007" => Some("data:image/png;base64,====".to_owned()),
                "tt0000008" => Some("data:image/png;base64,A".to_owned()),
                "tt0000009" => Some("data:image/png;base64,\n".to_owned()),
                "tt0000010" => Some("data:image/png;base64,QQ===".to_owned()),
                "tt0000011" => Some(valid_webp),
                "tt0000012" => {
                    Some("https://images.metahub.space/poster/small/tt0000012/img".to_owned())
                }
                "tt0000013" => Some("javascript:alert(1)".to_owned()),
                "tt0000014" => Some("https://example.com/é.jpg".to_owned()),
                "tt0000015" => Some("https://example.com/a\tb.jpg".to_owned()),
                "tt0000016" => Some("https://example.com/a🦀b.jpg".to_owned()),
                "tt0000017" => Some("https://example.com/a b.jpg".to_owned()),
                _ => None,
            }
        })
    });
    let server = bind_api(
        Options {
            poster: Some(poster_lookup),
            ..Options::default()
        },
        node.clone(),
    )
    .await;

    for tt in [
        "tt0000001",
        "tt0000002",
        "tt0000003",
        "tt0000004",
        "tt0000005",
        "tt0000006",
        "tt0000007",
        "tt0000008",
        "tt0000009",
        "tt0000010",
        "tt0000013",
    ] {
        let res = send_req(
            server.addr(),
            Method::GET,
            &format!("/v1/poster/{tt}"),
            &[],
            None,
        )
        .await;
        assert_eq!(res.status, StatusCode::NOT_FOUND, "{tt} must return 404");
        assert_eq!(res.header("location"), None, "{tt} must not redirect");
    }

    let ok_res = send_req(
        server.addr(),
        Method::GET,
        "/v1/poster/tt0000011",
        &[],
        None,
    )
    .await;
    assert_eq!(ok_res.status, StatusCode::OK);
    assert_eq!(ok_res.header("content-type"), Some("image/webp"));
    assert_eq!(ok_res.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(ok_res.header("location"), None);
    assert_eq!(ok_res.body.as_ref(), webp_expected.as_slice());

    let redir_res = send_req(
        server.addr(),
        Method::GET,
        "/v1/poster/tt0000012",
        &[],
        None,
    )
    .await;
    assert_eq!(redir_res.status, StatusCode::FOUND);
    assert_eq!(
        redir_res.header("location"),
        Some("https://images.metahub.space/poster/small/tt0000012/img")
    );

    for tt in ["tt0000014", "tt0000015", "tt0000016"] {
        let res = send_req(
            server.addr(),
            Method::GET,
            &format!("/v1/poster/{tt}"),
            &[],
            None,
        )
        .await;
        assert_eq!(res.status, StatusCode::NOT_FOUND, "{tt} must return 404");
        assert_eq!(res.header("location"), None, "{tt} must not redirect");
    }

    let space_redir_res = send_req(
        server.addr(),
        Method::GET,
        "/v1/poster/tt0000017",
        &[],
        None,
    )
    .await;
    assert_eq!(space_redir_res.status, StatusCode::FOUND);
    assert_eq!(
        space_redir_res.header("location"),
        Some("https://example.com/a b.jpg")
    );

    close_all(server, node).await;
}

#[tokio::test]
async fn post_meta_cache_persists_art_merges_card_and_serves_http() {
    let dir = TempDir::new().expect("tempdir");
    let node = open_test_node(&dir, false).await;
    let options = Options {
        api_token: Some("cache-secret".to_owned()),
        ..Options::default()
    };
    let server = bind_api(options, node.clone()).await;
    let addr = server.addr();

    let poster_bytes = make_webp(320, 480, 7);
    let backdrop_bytes = make_webp(960, 540, 19);
    let poster_b64 = peartube_native::node::hash_state::base64_encode(&poster_bytes);
    let backdrop_b64 = peartube_native::node::hash_state::base64_encode(&backdrop_bytes);

    // Owner guard rejects unauthenticated POST /v1/meta/cache.
    let unauth = send_req(
        addr,
        Method::POST,
        "/v1/meta/cache",
        &[],
        Some(json!({ "id": "tt0133093", "posterBase64": poster_b64 })),
    )
    .await;
    assert_eq!(unauth.status, StatusCode::UNAUTHORIZED);

    let auth = [("authorization", "Bearer cache-secret")];

    // 1. Write poster + card metadata.
    let put_poster = send_req(
        addr,
        Method::POST,
        "/v1/meta/cache",
        &auth,
        Some(json!({
            "id": "tt0133093",
            "kind": "movie",
            "title": "The Matrix",
            "year": 1999,
            "ratingX10": 87,
            "genres": ["Action", "Sci-Fi"],
            "posterBase64": poster_b64,
        })),
    )
    .await;
    assert_eq!(put_poster.status, StatusCode::OK);
    let poster_json = put_poster.json();
    assert_eq!(poster_json["cached"], true);
    assert_eq!(poster_json["id"], "imdb:tt0133093");
    let poster_hash = poster_json["posterHash"]
        .as_str()
        .expect("posterHash")
        .to_owned();
    assert_eq!(poster_hash.len(), 64);
    assert_eq!(poster_json["posterUrl"], format!("/v1/art/{poster_hash}"));

    // 2. Second write adding backdropBase64 merges without losing posterHash or title.
    let put_backdrop = send_req(
        addr,
        Method::POST,
        "/v1/meta/cache",
        &auth,
        Some(json!({
            "id": "imdb:tt0133093",
            "backdropBase64": backdrop_b64,
        })),
    )
    .await;
    assert_eq!(put_backdrop.status, StatusCode::OK);
    let backdrop_json = put_backdrop.json();
    let backdrop_hash = backdrop_json["backdropHash"]
        .as_str()
        .expect("backdropHash")
        .to_owned();
    assert_eq!(backdrop_hash.len(), 64);
    assert_eq!(backdrop_json["posterHash"], poster_hash);
    assert_eq!(backdrop_json["card"]["title"], "The Matrix");
    assert_eq!(backdrop_json["card"]["year"], 1999);

    // 3. Local GET /v1/meta/card and GET /v1/art serve cached card & verified bytes.
    let card_res = send_req(addr, Method::GET, "/v1/meta/card/imdb:tt0133093", &[], None).await;
    assert_eq!(card_res.status, StatusCode::OK);
    let card_json = card_res.json();
    assert_eq!(card_json["source"], "local-cache");
    assert_eq!(card_json["posterUrl"], format!("/v1/art/{poster_hash}"));
    assert_eq!(card_json["backdropUrl"], format!("/v1/art/{backdrop_hash}"));

    let art_res = send_req(
        addr,
        Method::GET,
        &format!("/v1/art/{poster_hash}"),
        &[],
        None,
    )
    .await;
    assert_eq!(art_res.status, StatusCode::OK);
    assert_eq!(art_res.header("content-type"), Some("image/webp"));
    assert_eq!(art_res.body.as_ref(), poster_bytes.as_slice());

    // 4. Rejects non-image payloads with 400.
    let bad_b64 = peartube_native::node::hash_state::base64_encode(b"not-an-image");
    let bad = send_req(
        addr,
        Method::POST,
        "/v1/meta/cache",
        &auth,
        Some(json!({ "id": "imdb:tt0133093", "posterBase64": bad_b64 })),
    )
    .await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);

    close_all(server, node).await;

    // 5. Persists across node restart on disk!
    let reopened = open_test_node(&dir, false).await;
    let meta = reopened.meta();
    let persisted = meta
        .get_card("imdb:tt0133093")
        .await
        .expect("persisted card");
    assert_eq!(persisted.source, "local-cache");
    assert_eq!(persisted.card.title, "The Matrix");
    assert_eq!(persisted.card.poster_hash, poster_hash);
    assert_eq!(persisted.card.backdrop_hash, backdrop_hash);
    let persisted_art = meta.get_art(&poster_hash).await.expect("persisted art");
    assert_eq!(persisted_art.bytes, poster_bytes);
    let _ = reopened.close().await;
}
