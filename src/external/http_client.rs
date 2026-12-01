//! SSRF-guarded HTTP(S) client for external indexers, debrid APIs, catalog lookups,
//! and the local Range stream proxy (`src/external/http-client.js`).
//!
//! Every hop (initial URL and redirects up to `MAX_REDIRECTS`) checks `crate::ssrf`
//! and opens a fresh unpooled TCP/TLS connection (`send_guarded_request`). Cross-origin
//! redirects strip `Authorization` and `Cookie` headers.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request};
use serde_json::Value;
use url::Url;

use crate::ssrf::{
    GuardedRequestError, check_url_host, private_urls_allowed, send_guarded_request,
};

use super::ExternalError;

pub const DEFAULT_UA: &str = "PearTube/1.0";
pub const MAX_REDIRECTS: u8 = 6;
pub const DEFAULT_TIMEOUT_MS: u64 = 12_000;
pub const DEFAULT_MAX_BYTES: usize = 8 * 1024 * 1024;
pub const STREAM_TIMEOUT_MS: u64 = 20_000;

#[derive(Debug, Clone, Default)]
pub enum RequestBody {
    #[default]
    None,
    Text(String),
    Bytes(Bytes),
    Form(Vec<(String, String)>),
    Json(Value),
}

#[derive(Debug, Clone)]
pub struct HttpFetchOptions {
    pub method: Method,
    pub headers: Vec<(String, String)>,
    pub body: RequestBody,
    pub timeout_ms: u64,
    pub max_bytes: usize,
    pub allow_private: bool,
}

impl Default for HttpFetchOptions {
    fn default() -> Self {
        Self {
            method: Method::GET,
            headers: Vec::new(),
            body: RequestBody::None,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            max_bytes: DEFAULT_MAX_BYTES,
            allow_private: private_urls_allowed(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HttpResponse<B = String> {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub url: String,
    pub body: B,
}

impl<B> HttpResponse<B> {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct HttpJsonResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub url: String,
    pub body: String,
    pub data: Option<Value>,
}

impl HttpJsonResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub struct UpstreamStream {
    pub status: u16,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Incoming,
}

impl UpstreamStream {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub(crate) fn parse_http_url(raw_url: &str) -> Result<Url, ExternalError> {
    let parsed = Url::parse(raw_url).map_err(|_| ExternalError::bad_request("Invalid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ExternalError::bad_request("Only http(s) URLs are allowed"));
    }
    Ok(parsed)
}

fn strip_cross_origin_auth(headers: Vec<(String, String)>) -> Vec<(String, String)> {
    headers
        .into_iter()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("authorization") && !k.eq_ignore_ascii_case("cookie")
        })
        .collect()
}

fn upsert_header(headers: &mut Vec<(String, String)>, name: &str, value: String) {
    if let Some((_, existing)) = headers
        .iter_mut()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
    {
        *existing = value;
    } else {
        headers.push((name.to_ascii_lowercase(), value));
    }
}

fn has_header(headers: &[(String, String)], name: &str) -> bool {
    headers.iter().any(|(k, _)| k.eq_ignore_ascii_case(name))
}

fn encode_request_body(
    body: &RequestBody,
    base_headers: &[(String, String)],
) -> Result<(Bytes, Vec<(String, String)>), ExternalError> {
    let mut headers = base_headers.to_vec();
    match body {
        RequestBody::None => Ok((Bytes::new(), headers)),
        RequestBody::Text(s) => {
            let bytes = Bytes::from(s.as_bytes().to_vec());
            upsert_header(&mut headers, "content-length", bytes.len().to_string());
            Ok((bytes, headers))
        }
        RequestBody::Bytes(b) => {
            upsert_header(&mut headers, "content-length", b.len().to_string());
            Ok((b.clone(), headers))
        }
        RequestBody::Form(pairs) => {
            let mut ser = url::form_urlencoded::Serializer::new(String::new());
            for (k, v) in pairs {
                ser.append_pair(k, v);
            }
            let encoded = ser.finish();
            let bytes = Bytes::from(encoded.into_bytes());
            if !has_header(&headers, "content-type") {
                upsert_header(
                    &mut headers,
                    "content-type",
                    "application/x-www-form-urlencoded".to_owned(),
                );
            }
            upsert_header(&mut headers, "content-length", bytes.len().to_string());
            Ok((bytes, headers))
        }
        RequestBody::Json(val) => {
            let raw = serde_json::to_vec(val)
                .map_err(|e| ExternalError::bad_request(format!("Invalid JSON body: {e}")))?;
            let bytes = Bytes::from(raw);
            if !has_header(&headers, "content-type") {
                upsert_header(&mut headers, "content-type", "application/json".to_owned());
            }
            upsert_header(&mut headers, "content-length", bytes.len().to_string());
            Ok((bytes, headers))
        }
    }
}

fn build_request(
    url: &Url,
    method: &Method,
    headers: &[(String, String)],
    payload: Bytes,
) -> Result<Request<Full<Bytes>>, ExternalError> {
    let mut req = Request::builder()
        .method(method.clone())
        .uri(url.as_str())
        .body(Full::new(payload))
        .map_err(|e| ExternalError::bad_request(e.to_string()))?;
    let map = req.headers_mut();
    for (name, value) in headers {
        let (Ok(k), Ok(v)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        map.insert(k, v);
    }
    Ok(req)
}

fn collect_headers(map: &hyper::HeaderMap) -> Vec<(String, String)> {
    let mut collected: Vec<(String, String)> = Vec::new();
    for (name, value) in map {
        let name = name.as_str().to_ascii_lowercase();
        let value = value.to_str().unwrap_or_default().to_owned();
        match collected.iter_mut().find(|(k, _)| *k == name) {
            Some((_, seen)) => {
                seen.push_str(", ");
                seen.push_str(&value);
            }
            None => collected.push((name, value)),
        }
    }
    collected
}

fn map_guarded_error(err: GuardedRequestError) -> ExternalError {
    match err {
        GuardedRequestError::Ssrf(ssrf) => ssrf.into(),
        GuardedRequestError::Transport(msg) => ExternalError::bad_gateway(msg),
    }
}

async fn send_hop_bytes(
    url: &Url,
    method: &Method,
    caller_headers: &[(String, String)],
    body: &RequestBody,
    max_bytes: usize,
    allow_private: bool,
) -> Result<(u16, Vec<(String, String)>, Vec<u8>), ExternalError> {
    let mut merged_headers = vec![
        ("user-agent".to_owned(), DEFAULT_UA.to_owned()),
        ("accept".to_owned(), "*/*".to_owned()),
    ];
    for (k, v) in caller_headers {
        upsert_header(&mut merged_headers, k, v.clone());
    }
    let (payload, req_headers) = encode_request_body(body, &merged_headers)?;
    let req = build_request(url, method, &req_headers, payload)?;

    let response = send_guarded_request(url, req, allow_private)
        .await
        .map_err(map_guarded_error)?;
    let status = response.status().as_u16();
    let headers = collect_headers(response.headers());

    if *method == Method::HEAD || (300..400).contains(&status) {
        drop(response);
        return Ok((status, headers, Vec::new()));
    }

    let mut incoming = response.into_body();
    let mut out = Vec::new();
    while let Some(frame) = incoming.frame().await {
        let frame = frame.map_err(|e| ExternalError::bad_gateway(e.to_string()))?;
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(ExternalError::bad_gateway(format!(
                "Response exceeded {max_bytes} bytes"
            )));
        }
        out.extend_from_slice(chunk);
    }
    Ok((status, headers, out))
}

pub async fn http_fetch_bytes(
    raw_url: &str,
    opts: HttpFetchOptions,
) -> Result<HttpResponse<Vec<u8>>, ExternalError> {
    let mut current = parse_http_url(raw_url)?;
    check_url_host(&current, opts.allow_private)?;

    let mut method = opts.method;
    let mut headers = opts.headers;
    let mut body = opts.body;
    let timeout = Duration::from_millis(opts.timeout_ms);

    for redirects in 0..=MAX_REDIRECTS {
        check_url_host(&current, opts.allow_private)?;
        let (status, resp_headers, resp_body) = tokio::time::timeout(
            timeout,
            send_hop_bytes(
                &current,
                &method,
                &headers,
                &body,
                opts.max_bytes,
                opts.allow_private,
            ),
        )
        .await
        .map_err(|_| {
            ExternalError::gateway_timeout(format!(
                "Request timed out after {} ms",
                opts.timeout_ms
            ))
        })??;

        if (300..400).contains(&status)
            && redirects < MAX_REDIRECTS
            && let Some(location) = resp_headers
                .iter()
                .find(|(k, _)| k == "location")
                .map(|(_, v)| v.as_str())
        {
            let next_url = current
                .join(location)
                .map_err(|_| ExternalError::bad_request("Invalid URL"))?;
            if !matches!(next_url.scheme(), "http" | "https") {
                return Err(ExternalError::bad_request("Only http(s) URLs are allowed"));
            }
            if next_url.origin() != current.origin() {
                headers = strip_cross_origin_auth(headers);
            }
            if status != 307 && status != 308 {
                method = Method::GET;
                body = RequestBody::None;
            }
            current = next_url;
            continue;
        }

        return Ok(HttpResponse {
            status,
            headers: resp_headers,
            url: current.as_str().to_owned(),
            body: resp_body,
        });
    }

    unreachable!("redirect loop exits on MAX_REDIRECTS")
}

pub async fn http_fetch(
    raw_url: &str,
    opts: HttpFetchOptions,
) -> Result<HttpResponse<String>, ExternalError> {
    let reply = http_fetch_bytes(raw_url, opts).await?;
    let body = String::from_utf8(reply.body)
        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
    Ok(HttpResponse {
        status: reply.status,
        headers: reply.headers,
        url: reply.url,
        body,
    })
}

pub async fn http_json(
    raw_url: &str,
    mut opts: HttpFetchOptions,
) -> Result<HttpJsonResponse, ExternalError> {
    if !has_header(&opts.headers, "accept") {
        opts.headers
            .insert(0, ("accept".to_owned(), "application/json".to_owned()));
    }
    let res = http_fetch(raw_url, opts).await?;
    let data = if res.body.is_empty() {
        None
    } else {
        serde_json::from_str(&res.body).ok()
    };
    Ok(HttpJsonResponse {
        status: res.status,
        headers: res.headers,
        url: res.url,
        body: res.body,
        data,
    })
}

pub async fn open_upstream_stream(
    raw_url: &str,
    method: Method,
    mut headers: Vec<(String, String)>,
    timeout: Duration,
    allow_private: bool,
) -> Result<UpstreamStream, ExternalError> {
    let mut current = parse_http_url(raw_url)?;
    check_url_host(&current, allow_private)?;

    let connect_and_redirects = async {
        for redirects in 0..=MAX_REDIRECTS {
            check_url_host(&current, allow_private)?;
            let mut merged_headers = vec![
                ("user-agent".to_owned(), DEFAULT_UA.to_owned()),
                ("accept".to_owned(), "*/*".to_owned()),
                ("accept-encoding".to_owned(), "identity".to_owned()),
            ];
            for (k, v) in &headers {
                upsert_header(&mut merged_headers, k, v.clone());
            }
            let req = build_request(&current, &method, &merged_headers, Bytes::new())?;
            let response = send_guarded_request(&current, req, allow_private)
                .await
                .map_err(map_guarded_error)?;
            let status = response.status().as_u16();
            let resp_headers = collect_headers(response.headers());

            if (300..400).contains(&status)
                && redirects < MAX_REDIRECTS
                && let Some(location) = resp_headers
                    .iter()
                    .find(|(k, _)| k == "location")
                    .map(|(_, v)| v.as_str())
            {
                drop(response);
                let next_url = current
                    .join(location)
                    .map_err(|_| ExternalError::bad_request("Invalid URL"))?;
                if !matches!(next_url.scheme(), "http" | "https") {
                    return Err(ExternalError::bad_request("Only http(s) URLs are allowed"));
                }
                if next_url.origin() != current.origin() {
                    headers = strip_cross_origin_auth(headers);
                }
                current = next_url;
                continue;
            }

            return Ok(UpstreamStream {
                status,
                url: current.as_str().to_owned(),
                headers: resp_headers,
                body: response.into_body(),
            });
        }
        Err(ExternalError::bad_gateway("Too many redirects"))
    };

    tokio::time::timeout(timeout, connect_and_redirects)
        .await
        .map_err(|_| ExternalError::gateway_timeout("Upstream stream timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    async fn spawn_http_server<F, Fut>(handler: F) -> (u16, tokio::task::JoinHandle<()>)
    where
        F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local test listener");
        let port = listener.local_addr().expect("local_addr").port();
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let h = Arc::clone(&handler);
                        async move { Ok::<_, std::convert::Infallible>(h(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, handle)
    }

    #[tokio::test]
    async fn rejects_invalid_and_ssrf_urls() {
        let err = http_fetch("not a url", HttpFetchOptions::default())
            .await
            .expect_err("invalid url should fail");
        assert_eq!(err.status, 400);

        let err = http_fetch("ftp://example.com/file.mkv", HttpFetchOptions::default())
            .await
            .expect_err("ftp should fail");
        assert_eq!(err.status, 400);

        let err = http_fetch(
            "http://127.0.0.1:8080/test",
            HttpFetchOptions {
                allow_private: false,
                ..Default::default()
            },
        )
        .await
        .expect_err("loopback should be blocked");
        assert_eq!(err.status, 403);
        assert_eq!(err.code, Some("ERR_SSRF"));

        let err = http_fetch(
            "http://169.254.169.254/latest/meta-data",
            HttpFetchOptions {
                allow_private: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("link-local must always be blocked");
        assert_eq!(err.status, 403);
        assert_eq!(err.code, Some("ERR_SSRF"));
    }

    #[tokio::test]
    async fn cross_origin_redirect_strips_auth_and_cookie() {
        type SeenAuth = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;
        let seen_b: SeenAuth = Arc::new(Mutex::new(Vec::new()));
        let seen_b_srv = Arc::clone(&seen_b);
        let (port_b, handle_b) = spawn_http_server(move |req| {
            let seen = Arc::clone(&seen_b_srv);
            async move {
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let cookie = req
                    .headers()
                    .get("cookie")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                seen.lock().expect("lock").push((auth, cookie));
                Response::new(Full::new(Bytes::from_static(b"ok-b")))
            }
        })
        .await;

        let seen_same: SeenAuth = Arc::new(Mutex::new(Vec::new()));
        let seen_same_srv = Arc::clone(&seen_same);
        let (port_a, handle_a) = spawn_http_server(move |req| {
            let seen = Arc::clone(&seen_same_srv);
            async move {
                let path = req.uri().path().to_owned();
                if path == "/same" {
                    return Response::builder()
                        .status(StatusCode::FOUND)
                        .header("location", "/final")
                        .body(Full::new(Bytes::new()))
                        .expect("response");
                }
                if path == "/cross" {
                    return Response::builder()
                        .status(StatusCode::FOUND)
                        .header("location", format!("http://127.0.0.1:{port_b}/target"))
                        .body(Full::new(Bytes::new()))
                        .expect("response");
                }
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let cookie = req
                    .headers()
                    .get("cookie")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                seen.lock().expect("lock").push((auth, cookie));
                Response::new(Full::new(Bytes::from_static(b"ok-a")))
            }
        })
        .await;

        let opts = || HttpFetchOptions {
            headers: vec![
                ("Authorization".to_owned(), "Bearer secret".to_owned()),
                ("Cookie".to_owned(), "sid=abc".to_owned()),
            ],
            allow_private: true,
            ..Default::default()
        };

        let res_same = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(&format!("http://127.0.0.1:{port_a}/same"), opts()),
        )
        .await
        .expect("same origin timeout")
        .expect("same origin fetch");
        assert_eq!(res_same.body, "ok-a");
        assert_eq!(
            seen_same.lock().expect("lock").as_slice(),
            &[(Some("Bearer secret".to_owned()), Some("sid=abc".to_owned()))]
        );

        let res_cross = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(&format!("http://127.0.0.1:{port_a}/cross"), opts()),
        )
        .await
        .expect("cross origin timeout")
        .expect("cross origin fetch");
        assert_eq!(res_cross.body, "ok-b");
        assert_eq!(seen_b.lock().expect("lock").as_slice(), &[(None, None)]);

        handle_a.abort();
        handle_b.abort();
    }

    #[tokio::test]
    async fn redirect_307_preserves_post_body_while_302_switches_to_get() {
        let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen);
        let (port, handle) = spawn_http_server(move |req| {
            let seen = Arc::clone(&seen_srv);
            async move {
                let path = req.uri().path().to_owned();
                if path == "/r307" {
                    return Response::builder()
                        .status(StatusCode::TEMPORARY_REDIRECT)
                        .header("location", "/dest")
                        .body(Full::new(Bytes::new()))
                        .expect("response");
                }
                if path == "/r302" {
                    return Response::builder()
                        .status(StatusCode::FOUND)
                        .header("location", "/dest")
                        .body(Full::new(Bytes::new()))
                        .expect("response");
                }
                let method = req.method().as_str().to_owned();
                let bytes = req.into_body().collect().await.expect("collect").to_bytes();
                let body = String::from_utf8_lossy(&bytes).into_owned();
                seen.lock().expect("lock").push((method, body));
                Response::new(Full::new(Bytes::from_static(b"done")))
            }
        })
        .await;

        let post_opts = || HttpFetchOptions {
            method: Method::POST,
            body: RequestBody::Json(serde_json::json!({"ok": true})),
            allow_private: true,
            ..Default::default()
        };

        let _ = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(&format!("http://127.0.0.1:{port}/r307"), post_opts()),
        )
        .await
        .expect("307 timeout")
        .expect("307 fetch");

        let _ = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(&format!("http://127.0.0.1:{port}/r302"), post_opts()),
        )
        .await
        .expect("302 timeout")
        .expect("302 fetch");

        assert_eq!(
            seen.lock().expect("lock").as_slice(),
            &[
                ("POST".to_owned(), r#"{"ok":true}"#.to_owned()),
                ("GET".to_owned(), String::new()),
            ]
        );
        handle.abort();
    }

    #[tokio::test]
    async fn enforces_max_redirects_max_bytes_and_timeout() {
        let (port, handle) = spawn_http_server(move |req| async move {
            match req.uri().path() {
                p if p.starts_with("/loop/") => {
                    let n: u32 = p.trim_start_matches("/loop/").parse().unwrap_or(0);
                    Response::builder()
                        .status(StatusCode::FOUND)
                        .header("location", format!("/loop/{}", n + 1))
                        .body(Full::new(Bytes::new()))
                        .expect("response")
                }
                "/big" => Response::new(Full::new(Bytes::from(vec![b'a'; 64]))),
                "/slow" => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    Response::new(Full::new(Bytes::from_static(b"late")))
                }
                _ => Response::new(Full::new(Bytes::from_static(b"ok"))),
            }
        })
        .await;

        let res_redir = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(
                &format!("http://127.0.0.1:{port}/loop/0"),
                HttpFetchOptions {
                    allow_private: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("loop timeout")
        .expect("loop stops returning 302 after MAX_REDIRECTS");
        assert_eq!(res_redir.status, 302);
        assert!(res_redir.url.ends_with("/loop/6"));

        let err_big = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(
                &format!("http://127.0.0.1:{port}/big"),
                HttpFetchOptions {
                    max_bytes: 32,
                    allow_private: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("big timeout")
        .expect_err("should fail max_bytes");
        assert_eq!(err_big.status, 502);

        let err_slow = tokio::time::timeout(
            TEST_TIMEOUT,
            http_fetch(
                &format!("http://127.0.0.1:{port}/slow"),
                HttpFetchOptions {
                    timeout_ms: 40,
                    allow_private: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("slow wrapper timeout")
        .expect_err("should time out");
        assert_eq!(err_slow.status, 504);

        handle.abort();
    }

    #[tokio::test]
    async fn open_upstream_stream_streams_chunks_and_strips_cross_origin_auth() {
        let seen_auth: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let seen_auth_srv = Arc::clone(&seen_auth);
        let (port_b, handle_b) = spawn_http_server(move |req| {
            let seen = Arc::clone(&seen_auth_srv);
            async move {
                *seen.lock().expect("lock") = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header("content-range", "bytes 0-5/10")
                    .body(Full::new(Bytes::from_static(b"stream")))
                    .expect("response")
            }
        })
        .await;

        let (port_a, handle_a) = spawn_http_server(move |_req| async move {
            Response::builder()
                .status(StatusCode::FOUND)
                .header("location", format!("http://127.0.0.1:{port_b}/media"))
                .body(Full::new(Bytes::new()))
                .expect("response")
        })
        .await;

        let stream = tokio::time::timeout(
            TEST_TIMEOUT,
            open_upstream_stream(
                &format!("http://127.0.0.1:{port_a}/start"),
                Method::GET,
                vec![("Authorization".to_owned(), "Bearer tok".to_owned())],
                Duration::from_secs(5),
                true,
            ),
        )
        .await
        .expect("stream timeout")
        .expect("open upstream stream");

        assert_eq!(stream.status, 206);
        assert_eq!(stream.header("content-range"), Some("bytes 0-5/10"));
        assert!(seen_auth.lock().expect("lock").is_none());

        let collected = tokio::time::timeout(TEST_TIMEOUT, stream.body.collect())
            .await
            .expect("collect timeout")
            .expect("collect")
            .to_bytes();
        assert_eq!(collected.as_ref(), b"stream");

        handle_a.abort();
        handle_b.abort();
    }
}
