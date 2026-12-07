//! Replays `fixtures/catalog-title-reference.json`: what the app's API answers on
//! `GET /v1/catalog/title/<id>` for each kind of reply from the metadata source. The Rust API runs
//! against a local Cinemeta that serves the same replies. It must give the same status, the same
//! headers that matter and the same body.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use peartube_native::backend::MissingNode;
use peartube_native::external::bridge::LiveExternalSettings;
use peartube_native::external::{ExternalHost, ExternalOptions};
use peartube_native::http::{Api, ApiServer, Options};
use serde::Deserialize;
use serde_json::Value;
use tokio::net::TcpListener;

const LIMIT: Duration = Duration::from_secs(20);

/// The headers that the reference keeps.
const KEEP: [&str; 6] = [
    "content-type",
    "access-control-allow-origin",
    "access-control-allow-methods",
    "access-control-allow-headers",
    "access-control-expose-headers",
    "cross-origin-resource-policy",
];

type Http = Client<HttpConnector, Empty<Bytes>>;

#[derive(Deserialize)]
struct Reference {
    cinemeta: BTreeMap<String, SourceReply>,
    cases: Vec<Case>,
}

#[derive(Clone, Deserialize)]
struct SourceReply {
    status: u16,
    body: String,
}

#[derive(Deserialize)]
struct Case {
    path: String,
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

fn reference() -> Reference {
    serde_json::from_str(include_str!("../fixtures/catalog-title-reference.json"))
        .expect("the reference is JSON")
}

/// A local Cinemeta: the reference's reply for each path, and 404 with no body for every other
/// path. Returns its port.
async fn serve_cinemeta(replies: BTreeMap<String, SourceReply>) -> u16 {
    let replies = Arc::new(replies);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the local Cinemeta");
    let port = listener.local_addr().expect("the local address").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let replies = Arc::clone(&replies);
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let reply = replies.get(request.uri().path()).cloned();
                    async move {
                        let (status, body) = match reply {
                            Some(reply) => (
                                StatusCode::from_u16(reply.status).expect("a scripted status"),
                                reply.body,
                            ),
                            None => (StatusCode::NOT_FOUND, String::new()),
                        };
                        let mut response = Response::new(Full::new(Bytes::from(body)));
                        *response.status_mut() = status;
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    port
}

/// The API of a peer with no node, whose catalog asks the Cinemeta on `port`.
async fn serve_api(port: u16, storage: &Path) -> ApiServer {
    let external = ExternalHost::open(ExternalOptions {
        settings: LiveExternalSettings::new(
            Arc::new(AtomicBool::new(false)),
            format!("http://127.0.0.1:{port}"),
        ),
        allow_private_urls: true,
        ..ExternalOptions::with_defaults(storage)
    });
    let api = Arc::new(Api::<MissingNode>::new(Options {
        external: Some(external),
        ..Options::default()
    }));
    api.serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("serve the API")
}

/// One GET: the status, the kept headers and the body.
async fn get(http: &Http, base: &str, path: &str) -> (u16, BTreeMap<String, String>, String) {
    let request = Request::builder()
        .uri(format!("{base}{path}"))
        .body(Empty::new())
        .expect("a request");
    let response = tokio::time::timeout(LIMIT, http.request(request))
        .await
        .expect("an answer in time")
        .expect("an answer");
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .filter(|(name, _)| KEEP.contains(&name.as_str()))
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                value.to_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    let body = tokio::time::timeout(LIMIT, response.into_body().collect())
        .await
        .expect("a body in time")
        .expect("a body")
        .to_bytes();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

/// A JSON body is the same answer in any key order. Every other body compares as text.
fn same_body(ours: &str, theirs: &str) -> bool {
    let json = |text: &str| serde_json::from_str::<Value>(text).ok();
    ours == theirs
        || json(ours)
            .zip(json(theirs))
            .is_some_and(|(ours, theirs)| ours == theirs)
}

#[tokio::test]
async fn title_answers_match_the_app_for_each_source_reply() {
    let reference = reference();
    let port = serve_cinemeta(reference.cinemeta).await;
    let storage = tempfile::tempdir().expect("a directory");
    let server = serve_api(port, storage.path()).await;
    let base = server.url();
    let http: Http = Client::builder(TokioExecutor::new()).build_http();

    let mut differences = Vec::new();
    for case in &reference.cases {
        let (status, headers, body) = get(&http, &base, &case.path).await;
        if status != case.status {
            differences.push(format!(
                "{}: status {status} with body {body:?}, the app answers {} with {:?}",
                case.path, case.status, case.body
            ));
            continue;
        }
        if headers != case.headers {
            differences.push(format!(
                "{}: headers {headers:?}, the app answers {:?}",
                case.path, case.headers
            ));
        }
        if !same_body(&body, &case.body) {
            differences.push(format!(
                "{}: body {body:?}, the app answers {:?}",
                case.path, case.body
            ));
        }
    }
    server.close().await;

    assert!(
        differences.is_empty(),
        "{} differences in {} answers:\n{}",
        differences.len(),
        reference.cases.len(),
        differences.join("\n")
    );
}

/// A source that refuses the connection is a failure too, with and without `optional=1`. The
/// reference has no such case: the app's error text holds a port number and words that change
/// with the platform.
#[tokio::test]
async fn an_unreachable_source_is_a_502_and_optional_does_not_hide_it() {
    let closed = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = closed.local_addr().expect("the local address").port();
    drop(closed);
    let storage = tempfile::tempdir().expect("a directory");
    let server = serve_api(port, storage.path()).await;
    let base = server.url();
    let http: Http = Client::builder(TokioExecutor::new()).build_http();

    for path in [
        "/v1/catalog/title/tt0133093",
        "/v1/catalog/title/tt0133093?optional=1",
    ] {
        let (status, _, body) = get(&http, &base, path).await;
        assert_eq!(status, 502, "{path}: {body}");
        let answer: Value = serde_json::from_str(&body).expect("a JSON error");
        let error = answer["error"].as_str().unwrap_or_default();
        assert!(
            error.starts_with("Title metadata source failed: "),
            "{path}: {body}"
        );
    }
    server.close().await;
}
