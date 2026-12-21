//! SSRF-guarded HTTP(S) client for external indexers, debrid APIs, catalog lookups,
//! and the local Range stream proxy (`src/external/http-client.js`).
//!
//! Every hop (initial URL and redirects up to `MAX_REDIRECTS`) checks `crate::ssrf`. A hop opens
//! a fresh unpooled TCP/TLS connection (`send_guarded_request`), or uses the caller's guarded
//! keep-alive pool (the reference's `agent`). Cross-origin redirects strip `Authorization` and
//! `Cookie` headers.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request};
use serde_json::Value;
use url::Url;

use crate::protocol::js_trim;
use crate::ssrf::{
    GuardedRequestError, PrivatePolicy, check_url_host, check_url_host_with_policy,
    private_urls_allowed, send_guarded_request, send_guarded_request_with_policy,
};
use crate::virtual_webm::{GuardedHttpPool, PoolRecycle, PoolSendError, VirtualWebmError};

use super::ExternalError;

/// The app's desktop-browser user agent (`BROWSER_UA`), shared by the discovery, art and external fetches so
/// that an external host sees ordinary traffic.
pub const BROWSER_UA: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
pub const DEFAULT_UA: &str = BROWSER_UA;
pub const MAX_REDIRECTS: u8 = 6;
pub const DEFAULT_TIMEOUT_MS: u64 = 12_000;
pub const DEFAULT_MAX_BYTES: usize = 8 * 1024 * 1024;
pub const STREAM_TIMEOUT_MS: u64 = 20_000;
const ALLOWED_PROXY_HEADERS: [&str; 5] = [
    "referer",
    "origin",
    "user-agent",
    "accept",
    "accept-language",
];
const MAX_PROXY_HEADER_LEN: usize = 2048;

/// `REDIRECT_CODES`: the only statuses a fetch follows. Any other 3xx is an ordinary response.
pub(crate) fn is_redirect_code(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

/// `sanitizeProxyHeaders` over name and value pairs: only the allowed request headers pass, with a lower-case
/// trimmed name and a trimmed value that is not empty, has no control character and is at most 2048 UTF-16
/// units long. A later pair with the same name replaces the value and keeps the first position.
pub fn sanitize_proxy_header_pairs<'a>(
    pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (name, value) in pairs {
        if value.chars().any(|c| c <= '\u{1f}' || c == '\u{7f}') {
            continue;
        }
        let key = js_trim(name).to_lowercase();
        if !ALLOWED_PROXY_HEADERS.contains(&key.as_str()) {
            continue;
        }
        let val = js_trim(value);
        if val.is_empty() || val.encode_utf16().count() > MAX_PROXY_HEADER_LEN {
            continue;
        }
        match out.iter_mut().find(|(seen, _)| *seen == key) {
            Some((_, seen)) => *seen = val.to_owned(),
            None => out.push((key, val.to_owned())),
        }
    }
    out
}

/// `sanitizeProxyHeaders(raw)` for a JSON value: anything but an object gives no headers, and a value that is
/// not a string is dropped.
pub fn sanitize_proxy_headers(raw: Option<&Value>) -> Vec<(String, String)> {
    let Some(Value::Object(map)) = raw else {
        return Vec::new();
    };
    sanitize_proxy_header_pairs(
        map.iter()
            .filter_map(|(name, value)| Some((name.as_str(), value.as_str()?))),
    )
}

/// A caller's policy for follow-up dispatches (`allowHop`). It is asked with the next URL before each redirect
/// hop, and with the request URL before the stale-socket retry. `false` fails the request instead of sending
/// again, for example when a privacy switch turned on while the request ran.
pub type HopPolicy = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// What a fetch may carry beyond its request: the reference's `allowHop` and `agent` options.
#[derive(Clone, Default)]
pub(crate) struct FetchExtras {
    pub(crate) allow_hop: Option<HopPolicy>,
    /// A guarded keep-alive pool. Without one, each hop opens a fresh socket.
    pub(crate) pool: Option<Arc<GuardedHttpPool>>,
}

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
    pub allow_lan: bool,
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
            allow_lan: false,
        }
    }
}

impl HttpFetchOptions {
    pub fn private_policy(&self) -> PrivatePolicy {
        PrivatePolicy::from_flags(self.allow_private, self.allow_lan)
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
    pub(crate) recycle: Option<PoolRecycle>,
}

struct RecycledBody {
    body: Option<Incoming>,
    recycle: Option<PoolRecycle>,
}

impl Drop for RecycledBody {
    fn drop(&mut self) {
        let clean = self.body.as_ref().is_none_or(Body::is_end_stream);
        self.body = None;
        if clean && let Some(recycle) = self.recycle.take() {
            recycle.checkin_if_open();
        }
    }
}

impl Body for RecycledBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        let Some(body) = this.body.as_mut() else {
            return Poll::Ready(None);
        };
        match Pin::new(&mut *body).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if body.is_end_stream() {
                    this.body = None;
                    if let Some(recycle) = this.recycle.take() {
                        recycle.checkin_if_open();
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) => {
                this.body = None;
                if let Some(recycle) = this.recycle.take() {
                    recycle.checkin_if_open();
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.body = None;
                this.recycle = None;
                Poll::Ready(Some(Err(io::Error::other(err))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.body
            .as_ref()
            .map(Body::size_hint)
            .unwrap_or_else(|| SizeHint::with_exact(0))
    }
}

impl UpstreamStream {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub(crate) async fn finish_if_clean(self) {
        if let Some(recycle) = self.recycle {
            recycle.finish_if_clean(self.body).await;
        }
    }

    pub(crate) fn into_boxed_body(self) -> UnsyncBoxBody<Bytes, io::Error> {
        match self.recycle {
            Some(recycle) => RecycledBody {
                body: Some(self.body),
                recycle: Some(recycle),
            }
            .boxed_unsync(),
            None => self.body.map_err(io::Error::other).boxed_unsync(),
        }
    }
}

pub(crate) fn parse_http_url(raw_url: &str) -> Result<Url, ExternalError> {
    let parsed = Url::parse(raw_url).map_err(|_| ExternalError::bad_request("Invalid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ExternalError::bad_request("Only http(s) URLs are allowed"));
    }
    Ok(parsed)
}

/// `resolveRedirectUrl`: a `location` that does not resolve is the upstream's fault (502).
fn invalid_redirect(err: url::ParseError) -> ExternalError {
    ExternalError::new(502, format!("Invalid redirect URL: {err}"))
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

/// One hop of a fetch.
struct Hop<'a> {
    url: &'a Url,
    method: &'a Method,
    headers: &'a [(String, String)],
    body: &'a RequestBody,
    max_bytes: usize,
    policy: PrivatePolicy,
    /// Whether a redirect status with a `location` is followed (`redirects < MAX_REDIRECTS`).
    follow: bool,
}

struct HopReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// The `location` of a redirect that the fetch follows. The body of such a reply is not read.
    redirect: Option<String>,
}

struct Dispatched {
    status: u16,
    headers: Vec<(String, String)>,
    body: Incoming,
    /// The pooled socket, to return to its pool when the body ended cleanly.
    recycle: Option<PoolRecycle>,
}

/// The pool reports SSRF refusals as its only 403, so the code is restored here.
fn map_pool_error(err: VirtualWebmError) -> ExternalError {
    if err.status == 403 {
        return ExternalError::with_code(403, "ERR_SSRF", err.message);
    }
    ExternalError::new(err.status, err.message)
}

/// Sends one request: on a fresh guarded socket, or on the caller's keep-alive pool. On the pool, a GET or HEAD
/// that hit a dead kept-alive socket is sent again once, when the caller's policy allows it.
async fn dispatch(
    hop: &Hop<'_>,
    extras: &FetchExtras,
    headers: &[(String, String)],
    payload: Bytes,
) -> Result<Dispatched, ExternalError> {
    let Some(pool) = extras.pool.as_ref() else {
        let req = build_request(hop.url, hop.method, headers, payload)?;
        let response = send_guarded_request_with_policy(hop.url, req, hop.policy)
            .await
            .map_err(map_guarded_error)?;
        return Ok(Dispatched {
            status: response.status().as_u16(),
            headers: collect_headers(response.headers()),
            body: response.into_body(),
            recycle: None,
        });
    };
    let repeatable = *hop.method == Method::GET || *hop.method == Method::HEAD;
    let mut retried = false;
    loop {
        match pool
            .send_with_body(hop.method, hop.url, headers, payload.clone())
            .await
        {
            Ok(up) => {
                return Ok(Dispatched {
                    status: up.status,
                    headers: up.headers,
                    body: up.body,
                    recycle: Some(up.recycle),
                });
            }
            Err(PoolSendError::Stale(_)) if repeatable && !retried => {
                if let Some(allow) = extras.allow_hop.as_ref()
                    && !allow(hop.url.as_str())
                {
                    return Err(ExternalError::new(451, "Retry blocked by request policy"));
                }
                retried = true;
            }
            Err(PoolSendError::Stale(err) | PoolSendError::Failed(err)) => {
                return Err(map_pool_error(err));
            }
        }
    }
}

async fn send_hop_bytes(hop: &Hop<'_>, extras: &FetchExtras) -> Result<HopReply, ExternalError> {
    let mut merged_headers = vec![
        ("user-agent".to_owned(), DEFAULT_UA.to_owned()),
        ("accept".to_owned(), "*/*".to_owned()),
    ];
    for (k, v) in hop.headers {
        upsert_header(&mut merged_headers, k, v.clone());
    }
    let (payload, req_headers) = encode_request_body(hop.body, &merged_headers)?;
    let Dispatched {
        status,
        headers,
        body: mut incoming,
        recycle,
    } = dispatch(hop, extras, &req_headers, payload).await?;

    let redirect = (hop.follow && is_redirect_code(status))
        .then(|| {
            headers
                .iter()
                .find(|(k, v)| k == "location" && !v.is_empty())
                .map(|(_, v)| v.clone())
        })
        .flatten();
    let mut out = Vec::new();
    if *hop.method != Method::HEAD && redirect.is_none() {
        while let Some(frame) = incoming.frame().await {
            let frame = frame.map_err(|e| ExternalError::bad_gateway(e.to_string()))?;
            let Some(chunk) = frame.data_ref() else {
                continue;
            };
            if out.len().saturating_add(chunk.len()) > hop.max_bytes {
                return Err(ExternalError::bad_gateway(format!(
                    "Response exceeded {} bytes",
                    hop.max_bytes
                )));
            }
            out.extend_from_slice(chunk);
        }
    }
    if let Some(recycle) = recycle {
        recycle.finish_if_clean(incoming).await;
    }
    Ok(HopReply {
        status,
        headers,
        body: out,
        redirect,
    })
}

async fn follow_redirects(
    mut current: Url,
    opts: HttpFetchOptions,
    extras: &FetchExtras,
) -> Result<HttpResponse<Vec<u8>>, ExternalError> {
    let policy = opts.private_policy();
    let mut method = opts.method;
    let mut headers = opts.headers;
    let mut body = opts.body;
    let mut redirects = 0u8;
    loop {
        check_url_host_with_policy(&current, policy)?;
        let hop = Hop {
            url: &current,
            method: &method,
            headers: &headers,
            body: &body,
            max_bytes: opts.max_bytes,
            policy,
            follow: redirects < MAX_REDIRECTS,
        };
        let reply = send_hop_bytes(&hop, extras).await?;
        let Some(location) = reply.redirect else {
            return Ok(HttpResponse {
                status: reply.status,
                headers: reply.headers,
                url: current.as_str().to_owned(),
                body: reply.body,
            });
        };
        let next_url = current.join(&location).map_err(invalid_redirect)?;
        if let Some(allow) = extras.allow_hop.as_ref()
            && !allow(next_url.as_str())
        {
            return Err(ExternalError::new(
                451,
                "Redirect blocked by request policy",
            ));
        }
        if !matches!(next_url.scheme(), "http" | "https") {
            return Err(ExternalError::bad_request("Only http(s) URLs are allowed"));
        }
        if next_url.origin() != current.origin() {
            headers = strip_cross_origin_auth(headers);
        }
        if reply.status != 307 && reply.status != 308 {
            method = Method::GET;
            body = RequestBody::None;
        }
        current = next_url;
        redirects += 1;
    }
}

pub async fn http_fetch_bytes(
    raw_url: &str,
    opts: HttpFetchOptions,
) -> Result<HttpResponse<Vec<u8>>, ExternalError> {
    http_fetch_bytes_with(raw_url, opts, &FetchExtras::default()).await
}

/// `httpFetch` with the reference's `allowHop` and `agent` options. One deadline covers the whole redirect
/// chain: each hop gets only the time that is left.
pub(crate) async fn http_fetch_bytes_with(
    raw_url: &str,
    opts: HttpFetchOptions,
    extras: &FetchExtras,
) -> Result<HttpResponse<Vec<u8>>, ExternalError> {
    let start = parse_http_url(raw_url)?;
    check_url_host_with_policy(&start, opts.private_policy())?;
    let timeout_ms = opts.timeout_ms;
    tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        follow_redirects(start, opts, extras),
    )
    .await
    .map_err(|_| {
        ExternalError::gateway_timeout(format!("Request timed out after {timeout_ms} ms"))
    })?
}

pub async fn http_fetch(
    raw_url: &str,
    opts: HttpFetchOptions,
) -> Result<HttpResponse<String>, ExternalError> {
    http_fetch_with(raw_url, opts, &FetchExtras::default()).await
}

pub(crate) async fn http_fetch_with(
    raw_url: &str,
    opts: HttpFetchOptions,
    extras: &FetchExtras,
) -> Result<HttpResponse<String>, ExternalError> {
    let reply = http_fetch_bytes_with(raw_url, opts, extras).await?;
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
    opts: HttpFetchOptions,
) -> Result<HttpJsonResponse, ExternalError> {
    http_json_with(raw_url, opts, &FetchExtras::default()).await
}

pub(crate) async fn http_json_with(
    raw_url: &str,
    mut opts: HttpFetchOptions,
    extras: &FetchExtras,
) -> Result<HttpJsonResponse, ExternalError> {
    if !has_header(&opts.headers, "accept") {
        opts.headers
            .insert(0, ("accept".to_owned(), "application/json".to_owned()));
    }
    let res = http_fetch_with(raw_url, opts, extras).await?;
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

async fn dispatch_stream_hop(
    current: &Url,
    method: &Method,
    headers: &[(String, String)],
    allow_private: bool,
    pool: Option<&Arc<GuardedHttpPool>>,
) -> Result<Dispatched, ExternalError> {
    let Some(pool) = pool else {
        let req = build_request(current, method, headers, Bytes::new())?;
        let response = send_guarded_request(current, req, allow_private)
            .await
            .map_err(map_guarded_error)?;
        return Ok(Dispatched {
            status: response.status().as_u16(),
            headers: collect_headers(response.headers()),
            body: response.into_body(),
            recycle: None,
        });
    };
    let repeatable = *method == Method::GET || *method == Method::HEAD;
    let mut retried = false;
    loop {
        match pool
            .send_with_body(method, current, headers, Bytes::new())
            .await
        {
            Ok(up) => {
                return Ok(Dispatched {
                    status: up.status,
                    headers: up.headers,
                    body: up.body,
                    recycle: Some(up.recycle),
                });
            }
            Err(PoolSendError::Stale(_)) if repeatable && !retried => {
                retried = true;
            }
            Err(PoolSendError::Stale(err) | PoolSendError::Failed(err)) => {
                return Err(map_pool_error(err));
            }
        }
    }
}

pub async fn open_upstream_stream(
    raw_url: &str,
    method: Method,
    headers: Vec<(String, String)>,
    timeout: Duration,
    allow_private: bool,
) -> Result<UpstreamStream, ExternalError> {
    open_upstream_stream_with_pool(raw_url, method, headers, timeout, allow_private, None).await
}

pub(crate) async fn open_upstream_stream_with_pool(
    raw_url: &str,
    method: Method,
    mut headers: Vec<(String, String)>,
    timeout: Duration,
    allow_private: bool,
    pool: Option<&Arc<GuardedHttpPool>>,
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
            let Dispatched {
                status,
                headers: resp_headers,
                body,
                recycle,
            } = dispatch_stream_hop(&current, &method, &merged_headers, allow_private, pool)
                .await?;

            if is_redirect_code(status)
                && redirects < MAX_REDIRECTS
                && let Some(location) = resp_headers
                    .iter()
                    .find(|(k, v)| k == "location" && !v.is_empty())
                    .map(|(_, v)| v.as_str())
            {
                if body.is_end_stream() {
                    drop(body);
                    if let Some(recycle) = recycle {
                        recycle.checkin_if_open();
                    }
                } else {
                    drop(body);
                    drop(recycle);
                }
                let next_url = current.join(location).map_err(invalid_redirect)?;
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
                body,
                recycle,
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

    /// `resolveRedirectUrl`: an upstream that redirects to a `location` that does not resolve
    /// gets 502 from both the fetch and the stream, never the 400 of a bad caller URL.
    #[tokio::test]
    async fn an_unresolvable_redirect_is_a_502() {
        let (port, handle) = spawn_http_server(|_req| async {
            Response::builder()
                .status(StatusCode::FOUND)
                .header("location", "http://[::1")
                .body(Full::new(Bytes::new()))
                .expect("response")
        })
        .await;
        let url = format!("http://127.0.0.1:{port}/start");
        let opts = HttpFetchOptions {
            allow_private: true,
            ..Default::default()
        };
        let err = tokio::time::timeout(TEST_TIMEOUT, http_fetch(&url, opts))
            .await
            .expect("fetch timeout")
            .expect_err("a bad redirect fails");
        assert_eq!(err.status, 502);
        assert!(err.message.starts_with("Invalid redirect URL"));
        let err = tokio::time::timeout(
            TEST_TIMEOUT,
            open_upstream_stream(&url, Method::GET, Vec::new(), Duration::from_secs(5), true),
        )
        .await
        .expect("stream timeout")
        .err()
        .expect("a bad redirect fails");
        assert_eq!(err.status, 502);
        handle.abort();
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

        let err = http_fetch(
            "http://127.0.0.1:8080/test",
            HttpFetchOptions {
                allow_private: false,
                allow_lan: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("loopback must still be blocked under allow_lan");
        assert_eq!(err.status, 403);
        assert_eq!(err.code, Some("ERR_SSRF"));

        let err = http_fetch(
            "http://169.254.169.254/latest/meta-data",
            HttpFetchOptions {
                allow_private: false,
                allow_lan: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("link-local must still be blocked under allow_lan");
        assert_eq!(err.status, 403);
        assert_eq!(err.code, Some("ERR_SSRF"));

        let err = http_fetch(
            "http://10.0.40.100:8174/v1/status",
            HttpFetchOptions {
                allow_private: false,
                allow_lan: false,
                ..Default::default()
            },
        )
        .await
        .expect_err("LAN private IP must be blocked when allow_lan is false");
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

    #[tokio::test]
    async fn open_upstream_stream_with_pool_reuses_sockets_and_retries_stale_socket() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn read_http_request_head(
            stream: &mut tokio::net::TcpStream,
            pending: &mut Vec<u8>,
        ) -> Option<String> {
            let mut chunk = [0u8; 512];
            loop {
                if let Some(pos) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&pending[..pos + 4]).into_owned();
                    pending.drain(..pos + 4);
                    return Some(head);
                }
                let n = stream.read(&mut chunk).await.ok()?;
                if n == 0 {
                    return None;
                }
                pending.extend_from_slice(&chunk[..n]);
            }
        }

        fn header_value(head: &str, name: &str) -> Option<String> {
            head.lines().skip(1).find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case(name)
                    .then(|| v.trim().to_owned())
            })
        }

        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);
        let reused_req_seen = Arc::new(AtomicUsize::new(0));
        let reused_req_seen_srv = Arc::clone(&reused_req_seen);
        let observed_ranges = Arc::new(Mutex::new(Vec::<(usize, Option<String>)>::new()));
        let observed_ranges_srv = Arc::clone(&observed_ranges);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();

        // Connection 1 frames full HTTP headers through `\r\n\r\n`, serves response 1, stays open
        // until the complete header block of request 2 arrives on that reused socket, and then
        // drops the connection with no response headers so the caller MUST retry on a fresh socket
        // (Connection 2). Connection 2 frames and serves requests 2 and 3 over one keep-alive socket.
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_no = accepts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let reused_req_seen = Arc::clone(&reused_req_seen_srv);
                let observed_ranges = Arc::clone(&observed_ranges_srv);
                tokio::spawn(async move {
                    let mut pending = Vec::new();
                    if conn_no == 1 {
                        let Some(req1) = read_http_request_head(&mut stream, &mut pending).await
                        else {
                            return;
                        };
                        observed_ranges
                            .lock()
                            .expect("lock observed ranges")
                            .push((1, header_value(&req1, "range")));
                        if stream
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/12\r\n\r\nabcd",
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                        // Wait for request 2's full header block on this reused kept-alive socket,
                        // then close without writing headers so `send_request` fails as stale.
                        if let Some(req2) = read_http_request_head(&mut stream, &mut pending).await
                        {
                            let range2 = header_value(&req2, "range");
                            observed_ranges
                                .lock()
                                .expect("lock observed ranges")
                                .push((1, range2.clone()));
                            if range2.as_deref() == Some("bytes=4-7") {
                                reused_req_seen.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        drop(stream);
                        return;
                    }
                    for body in [b"efgh", b"ijkl"] {
                        let Some(req) = read_http_request_head(&mut stream, &mut pending).await
                        else {
                            break;
                        };
                        observed_ranges
                            .lock()
                            .expect("lock observed ranges")
                            .push((conn_no, header_value(&req, "range")));
                        let resp = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\n\r\n",
                            body.len()
                        );
                        if stream.write_all(resp.as_bytes()).await.is_err()
                            || stream.write_all(body).await.is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });

        let pool = GuardedHttpPool::with_limits(true, 8, Duration::from_secs(15));
        let url = format!("http://127.0.0.1:{port}/video.mkv");

        let first = tokio::time::timeout(
            TEST_TIMEOUT,
            open_upstream_stream_with_pool(
                &url,
                Method::GET,
                vec![("range".to_owned(), "bytes=0-3".to_owned())],
                Duration::from_secs(5),
                true,
                Some(&pool),
            ),
        )
        .await
        .expect("first timeout")
        .expect("first stream");
        let bytes1 = tokio::time::timeout(TEST_TIMEOUT, first.into_boxed_body().collect())
            .await
            .expect("collect1 timeout")
            .expect("collect1")
            .to_bytes();
        assert_eq!(bytes1.as_ref(), b"abcd");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        let second = tokio::time::timeout(
            TEST_TIMEOUT,
            open_upstream_stream_with_pool(
                &url,
                Method::GET,
                vec![("range".to_owned(), "bytes=4-7".to_owned())],
                Duration::from_secs(5),
                true,
                Some(&pool),
            ),
        )
        .await
        .expect("second timeout")
        .expect("second stream must recover from stale socket");
        let bytes2 = tokio::time::timeout(TEST_TIMEOUT, second.into_boxed_body().collect())
            .await
            .expect("collect2 timeout")
            .expect("collect2")
            .to_bytes();
        assert_eq!(bytes2.as_ref(), b"efgh");
        assert_eq!(
            reused_req_seen.load(Ordering::SeqCst),
            1,
            "second request must actually attempt reuse of connection 1 before retrying"
        );
        assert_eq!(accepts.load(Ordering::SeqCst), 2);

        let third = tokio::time::timeout(
            TEST_TIMEOUT,
            open_upstream_stream_with_pool(
                &url,
                Method::GET,
                vec![("range".to_owned(), "bytes=8-11".to_owned())],
                Duration::from_secs(5),
                true,
                Some(&pool),
            ),
        )
        .await
        .expect("third timeout")
        .expect("third stream must reuse kept-alive socket");
        let bytes3 = tokio::time::timeout(TEST_TIMEOUT, third.into_boxed_body().collect())
            .await
            .expect("collect3 timeout")
            .expect("collect3")
            .to_bytes();
        assert_eq!(bytes3.as_ref(), b"ijkl");
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            2,
            "third Range request must reuse connection 2 instead of dialing a third TCP connection"
        );
        assert_eq!(
            *observed_ranges.lock().expect("lock observed ranges"),
            vec![
                (1, Some("bytes=0-3".to_owned())),
                (1, Some("bytes=4-7".to_owned())),
                (2, Some("bytes=4-7".to_owned())),
                (2, Some("bytes=8-11".to_owned())),
            ],
            "server must frame full HTTP headers for req1 on conn1, reused req2 on conn1, retried req2 on conn2, and reused req3 on conn2"
        );

        handle.abort();
    }
}
