//! Ephemeral Range-capable HTTP, HLS, embedded BitTorrent, and NNTP/yEnc stream proxy
//! (`src/external/proxy.js`).
//!
//! Keeps upstream debrid tokens and raw URLs private from players while supporting full HTTP
//! `Range`, `HEAD`, and clean upstream teardown on client disconnect.

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use hyper::Method;
use hyper::body::Frame;
use serde_json::json;
use tokio::io::AsyncReadExt;
use url::Url;

use crate::discover_video::HlsTsSession;
use crate::protocol::js_trim;
use crate::virtual_webm::GuardedHttpPool;

use super::http_client::{open_upstream_stream_with_pool, sanitize_proxy_header_pairs};
use super::release_parser::Candidate;
use super::store::UsenetServerConfig;
use super::torrent::NativeTorrentResolver;
use super::usenet::{MAX_USENET_SPAN, NzbFile, ResolvedUsenet, nntp_range_stream, nntp_yenc_sizes};
use super::{ExternalError, INTERNAL_STREAM_PREFIX};

/// `getProxyHttpsAgent` (`src/external/http-proxy.js`): idle sockets kept per host and keep-alive
/// idle lifetime for external Range passthrough.
const PROXY_POOL_MAX_IDLE_PER_HOST: usize = 8;
const PROXY_POOL_IDLE_TTL: Duration = Duration::from_secs(15);

/// Shared SSRF-guarded keep-alive pools keyed by `allow_private` so consecutive external Range
/// streams reuse TCP+TLS sessions without crossing private-address policy boundaries.
static PROXY_POOLS: LazyLock<[Arc<GuardedHttpPool>; 2]> = LazyLock::new(|| {
    [false, true].map(|allow_private| {
        GuardedHttpPool::with_limits(
            allow_private,
            PROXY_POOL_MAX_IDLE_PER_HOST,
            PROXY_POOL_IDLE_TTL,
        )
    })
});

fn proxy_pool(allow_private: bool) -> Arc<GuardedHttpPool> {
    Arc::clone(&PROXY_POOLS[usize::from(allow_private)])
}

/// The lazily created HLS session of one resolved stream. Every clone of the resolved stream shares it, as the
/// reference keys its sessions by the resolved object.
#[derive(Default)]
pub struct HlsSessionSlot {
    /// Set permanently by `release`. Queued or later work on this slot never opens a new session
    /// and answers `404 Stream session expired`.
    released: AtomicBool,
    session: tokio::sync::Mutex<Option<Arc<HlsTsSession>>>,
}

impl fmt::Debug for HlsSessionSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HlsSessionSlot").finish_non_exhaustive()
    }
}

impl HlsSessionSlot {
    /// Marks the slot permanently released and drops any cached session. A creation in progress
    /// and any request queued behind it answer `Stream session expired`, while a response that is
    /// already streaming keeps its own handle until it ends.
    fn release(&self) {
        self.released.store(true, Ordering::Release);
        if let Ok(mut session) = self.session.try_lock() {
            session.take();
        }
    }
}

#[derive(Debug, Clone)]
pub enum ResolvedStream {
    Http {
        url: String,
        /// Sanitized request headers that the upstream needs.
        headers: Vec<(String, String)>,
        filename: String,
        size_bytes: u64,
        provider: String,
    },
    /// An HLS playlist served as one virtual MPEG-TS file.
    HlsTs {
        playlist_url: String,
        headers: Vec<(String, String)>,
        filename: String,
        size_bytes: u64,
        provider: String,
        session: Arc<HlsSessionSlot>,
    },
    Nntp {
        server: UsenetServerConfig,
        file: NzbFile,
        filename: String,
        size_bytes: u64,
        provider: String,
    },
    Torrent {
        session_id: String,
        filename: String,
        size_bytes: u64,
        provider: String,
    },
}

impl ResolvedStream {
    pub fn from_usenet(u: ResolvedUsenet) -> Self {
        match u {
            ResolvedUsenet::Http {
                url,
                filename,
                size_bytes,
                provider,
            } => Self::Http {
                url,
                headers: Vec::new(),
                filename,
                size_bytes,
                provider,
            },
            ResolvedUsenet::Nntp {
                server,
                file,
                filename,
                size_bytes,
                provider,
            } => Self::Nntp {
                server,
                file,
                filename,
                size_bytes,
                provider,
            },
        }
    }

    /// The link the stream comes from; empty for a torrent and for Usenet.
    pub(crate) fn link(&self) -> &str {
        match self {
            Self::Http { url, .. } => url,
            Self::HlsTs { playlist_url, .. } => playlist_url,
            Self::Nntp { .. } | Self::Torrent { .. } => "",
        }
    }

    pub fn filename(&self) -> &str {
        match self {
            Self::Http { filename, .. }
            | Self::HlsTs { filename, .. }
            | Self::Nntp { filename, .. }
            | Self::Torrent { filename, .. } => filename,
        }
    }

    pub fn size_bytes(&self) -> u64 {
        match self {
            Self::Http { size_bytes, .. }
            | Self::HlsTs { size_bytes, .. }
            | Self::Nntp { size_bytes, .. }
            | Self::Torrent { size_bytes, .. } => *size_bytes,
        }
    }

    pub fn provider(&self) -> &str {
        match self {
            Self::Http { provider, .. }
            | Self::HlsTs { provider, .. }
            | Self::Nntp { provider, .. }
            | Self::Torrent { provider, .. } => provider,
        }
    }

    pub fn http_url(&self) -> Option<&str> {
        match self {
            Self::Http { url, .. } if !url.is_empty() => Some(url.as_str()),
            _ => None,
        }
    }

    pub fn torrent_session_id(&self) -> Option<&str> {
        match self {
            Self::Torrent { session_id, .. } if !session_id.is_empty() => Some(session_id.as_str()),
            _ => None,
        }
    }
}

/// `/\.m3u8(?:$|[<stops>])/i`: `.m3u8` at the end of `text` or directly before one of `stops`.
fn has_m3u8_token(text: &str, stops: &[u8]) -> bool {
    let bytes = text.as_bytes();
    bytes.windows(5).enumerate().any(|(at, window)| {
        window.eq_ignore_ascii_case(b".m3u8")
            && bytes.get(at + 5).is_none_or(|next| stops.contains(next))
    })
}

/// `text` without `suffix` when it ends with it. ASCII letters match without regard to case.
fn strip_ascii_suffix<'a>(text: &'a str, suffix: &str) -> Option<&'a str> {
    let cut = text.len().checked_sub(suffix.len())?;
    let head = text.get(..cut)?;
    text.get(cut..)?
        .eq_ignore_ascii_case(suffix)
        .then_some(head)
}

/// `isHlsPlaylistUrl(rawUrl)`: the path, or the path and query, of the URL names an `.m3u8` playlist.
pub fn is_hls_playlist_url(raw_url: &str) -> bool {
    if raw_url.is_empty() {
        return false;
    }
    if let Ok(url) = Url::parse(raw_url) {
        let mut target = url.path().to_owned();
        if let Some(query) = url.query().filter(|q| !q.is_empty()) {
            target.push('?');
            target.push_str(query);
        }
        if has_m3u8_token(&target, b"/?#&") {
            return true;
        }
    }
    has_m3u8_token(raw_url, b"?#&")
}

/// `sanitizeProxyHeaders` over a stored header list.
fn sanitized(headers: &[(String, String)]) -> Vec<(String, String)> {
    sanitize_proxy_header_pairs(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
    )
}

/// `resolveDirectCandidate(candidate)`: a direct candidate plays as it is, and an HLS playlist plays as one
/// MPEG-TS file.
pub fn resolve_direct_candidate(candidate: &Candidate) -> ResolvedStream {
    let headers = sanitized(&candidate.headers);
    let provider = candidate
        .indexers
        .first()
        .filter(|name| !name.is_empty())
        .cloned()
        .unwrap_or_else(|| "direct".to_owned());
    let title = if candidate.title.is_empty() {
        "stream"
    } else {
        &candidate.title
    };
    if is_hls_playlist_url(&candidate.direct_url) {
        let name = if candidate.filename.is_empty() {
            title
        } else {
            &candidate.filename
        };
        let base = strip_ascii_suffix(name, ".m3u8").unwrap_or(name);
        return ResolvedStream::HlsTs {
            playlist_url: candidate.direct_url.clone(),
            headers,
            filename: if strip_ascii_suffix(base, ".ts").is_some() {
                base.to_owned()
            } else {
                format!("{base}.ts")
            },
            size_bytes: candidate.size_bytes,
            provider,
            session: Arc::default(),
        };
    }
    ResolvedStream::Http {
        url: candidate.direct_url.clone(),
        headers,
        filename: if candidate.filename.is_empty() {
            format!("{title}.mkv")
        } else {
            candidate.filename.clone()
        },
        size_bytes: candidate.size_bytes,
        provider,
    }
}

/// `directPlayUrlFor(resolved)`: the upstream URL that a player can open itself. It is empty when the stream
/// is not plain HTTP, or when the upstream needs request headers that only the proxy sends.
pub fn direct_play_url_for(resolved: &ResolvedStream) -> &str {
    match resolved {
        ResolvedStream::Http { url, headers, .. } if headers.is_empty() => url,
        _ => "",
    }
}

/// `resolveSaveUpstreamUrl({ resolved, target, requestOrigin, token })`: the URL that an ingest job reads the
/// stream from.
pub fn resolve_save_upstream_url(
    resolved: &ResolvedStream,
    target: &str,
    request_origin: &str,
    token: &str,
) -> Result<String, ExternalError> {
    match resolved {
        ResolvedStream::HlsTs { .. } => Err(hls_save_error()),
        ResolvedStream::Http { url, .. } if is_hls_playlist_url(url) => Err(hls_save_error()),
        ResolvedStream::Torrent { session_id, .. } if !session_id.is_empty() => {
            if target != "relay" {
                return Ok(format!("{INTERNAL_STREAM_PREFIX}{token}"));
            }
            if request_origin.is_empty() {
                return Err(ExternalError::bad_request(
                    "Local torrent streams cannot be forwarded by URL to a remote home relay; save locally instead",
                ));
            }
            Ok(format!(
                "{}/v1/external/stream/{token}",
                request_origin.trim_end_matches('/')
            ))
        }
        ResolvedStream::Http { url, .. } if !url.is_empty() => Ok(url.clone()),
        _ => Err(ExternalError::bad_request(
            "Only HTTP or embedded BitTorrent streams can be ingested directly right now",
        )),
    }
}

fn hls_save_error() -> ExternalError {
    ExternalError::bad_request("HLS playlist streams cannot be saved directly to PearTube")
}

/// `releaseProxiedStreamSession(resolved)`: closes the HLS session of a stream whose token went away.
pub fn release_proxied_stream_session(resolved: &ResolvedStream) {
    if let ResolvedStream::HlsTs { session, .. } = resolved {
        session.release();
    }
}

/// `serveHlsTsStream`: serves the playlist as one MPEG-TS file through the session of the resolved stream.
/// The first request makes the session, and requests that arrive meanwhile wait for it.
async fn serve_hls_ts_stream(
    playlist_url: &str,
    headers: &[(String, String)],
    slot: &HlsSessionSlot,
    method: &Method,
    range_header: Option<&str>,
    allow_private_urls: bool,
) -> StreamProxyResponse {
    if playlist_url.is_empty() {
        return StreamProxyResponse::json_error(400, "Missing HLS playlist URL");
    }
    if slot.released.load(Ordering::Acquire) {
        return StreamProxyResponse::json_error(404, "Stream session expired");
    }
    let session = {
        let mut stored = slot.session.lock().await;
        if slot.released.load(Ordering::Acquire) {
            stored.take();
            return StreamProxyResponse::json_error(404, "Stream session expired");
        }
        if let Some(existing) = stored.as_ref() {
            Arc::clone(existing)
        } else {
            let created = HlsTsSession::create(
                playlist_url.to_owned(),
                None,
                sanitized(headers),
                allow_private_urls,
            )
            .await;
            match created {
                Ok(_) if slot.released.load(Ordering::Acquire) => {
                    stored.take();
                    return StreamProxyResponse::json_error(404, "Stream session expired");
                }
                Ok(session) => {
                    *stored = Some(Arc::clone(&session));
                    session
                }
                Err(err) => {
                    let status = if err.status() > 0 { err.status() } else { 502 };
                    return StreamProxyResponse::json_error(status, err.message());
                }
            }
        }
    };
    session.serve(method, range_header)
}

pub enum ProxyBody {
    Empty,
    Bytes(Bytes),
    Stream(UnsyncBoxBody<Bytes, io::Error>),
}

impl ProxyBody {
    pub fn into_http_body(self) -> crate::http::Body {
        match self {
            Self::Empty => Empty::new().map_err(|never| match never {}).boxed_unsync(),
            Self::Bytes(b) => Full::new(b).map_err(|never| match never {}).boxed_unsync(),
            Self::Stream(s) => s,
        }
    }
}

pub struct StreamProxyResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: ProxyBody,
}

impl StreamProxyResponse {
    pub fn json_error(status: u16, message: &str) -> Self {
        Self {
            status,
            headers: vec![("content-type".to_owned(), "application/json".to_owned())],
            body: ProxyBody::Bytes(Bytes::from(json!({ "error": message }).to_string())),
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub fn guess_content_type(filename: &str) -> &'static str {
    let low = filename.to_ascii_lowercase();
    if low.ends_with(".mp4") || low.ends_with(".m4v") {
        "video/mp4"
    } else if low.ends_with(".webm") {
        "video/webm"
    } else if low.ends_with(".mov") {
        "video/quicktime"
    } else if low.ends_with(".avi") {
        "video/x-msvideo"
    } else if low.ends_with(".ts") || low.ends_with(".m2ts") {
        "video/mp2t"
    } else {
        "video/x-matroska"
    }
}

pub fn parse_byte_range(header: &str, total_size: u64) -> Option<(u64, u64)> {
    if total_size == 0 {
        return None;
    }
    let trimmed = js_trim(header);
    let prefix_ok = trimmed
        .as_bytes()
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"bytes="));
    if !prefix_ok {
        return None;
    }
    let spec = trimmed.get(6..)?;
    let (start_str, end_str) = spec.split_once('-')?;
    if !start_str.bytes().all(|b| b.is_ascii_digit())
        || !end_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    if start_str.is_empty() && end_str.is_empty() {
        return None;
    }
    if start_str.is_empty() {
        let suffix = end_str.parse::<u64>().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_size.saturating_sub(suffix);
        return Some((start, total_size - 1));
    }
    let start = start_str.parse::<u64>().ok()?;
    if start >= total_size {
        return None;
    }
    let end = if end_str.is_empty() {
        total_size - 1
    } else {
        end_str.parse::<u64>().ok()?.min(total_size - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

fn upsert_header(headers: &mut Vec<(String, String)>, name: &str, value: String) {
    if let Some((_, v)) = headers
        .iter_mut()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
    {
        *v = value;
    } else {
        headers.push((name.to_ascii_lowercase(), value));
    }
}

async fn serve_nntp_range(
    server: &UsenetServerConfig,
    file: &NzbFile,
    content_type: &'static str,
    method: &Method,
    range_header: Option<&str>,
    allow_private_urls: bool,
) -> StreamProxyResponse {
    let timeout = Duration::from_secs(15);
    // The true decoded size and part size come from the first article's yEnc headers, for HEAD and
    // GET alike, so the reported length always matches the bytes a GET stream emits. The NZB
    // `<segment bytes>` value (`size_bytes`) sizes the posted article and can differ from the
    // decoded length; it must not be used as the HEAD content-length.
    let (total, part_size) = match nntp_yenc_sizes(server, file, allow_private_urls, timeout).await
    {
        Ok(sizes) => sizes,
        Err(err) => return StreamProxyResponse::json_error(502, &err.message),
    };
    let parsed_range = match range_header {
        Some(h) => parse_byte_range(h, total),
        None if total > 0 => Some((0, total - 1)),
        None => None,
    };
    let Some((start, end)) = parsed_range.filter(|_| total > 0) else {
        return StreamProxyResponse {
            status: 416,
            headers: vec![("content-range".to_owned(), format!("bytes */{total}"))],
            body: ProxyBody::Empty,
        };
    };

    // Cap one explicit Range response at 8 MiB; the player requests the next range after that 206.
    // A non-Range GET must stream the whole file as 200 rather than silently truncating to a 206.
    let (end, partial) = if range_header.is_some() {
        (end.min(start.saturating_add(MAX_USENET_SPAN - 1)), true)
    } else {
        (end, false)
    };
    let len = end - start + 1;
    let status = if partial { 206 } else { 200 };
    let mut headers = vec![
        ("content-type".to_owned(), content_type.to_owned()),
        ("accept-ranges".to_owned(), "bytes".to_owned()),
        ("content-length".to_owned(), len.to_string()),
    ];
    if partial {
        headers.push((
            "content-range".to_owned(),
            format!("bytes {start}-{end}/{total}"),
        ));
    }

    if *method == Method::HEAD {
        return StreamProxyResponse {
            status,
            headers,
            body: ProxyBody::Empty,
        };
    }

    let stream = nntp_range_stream(
        server.clone(),
        file.clone(),
        start,
        end,
        allow_private_urls,
        timeout,
        part_size,
    )
    .map(|result| match result {
        Ok(bytes) => Ok::<_, io::Error>(Frame::data(bytes)),
        Err(err) => Err(io::Error::other(err.message)),
    });
    StreamProxyResponse {
        status,
        headers,
        body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
    }
}

async fn serve_torrent_range(
    resolver: Option<&Arc<dyn NativeTorrentResolver>>,
    session_id: &str,
    total: u64,
    content_type: &'static str,
    method: &Method,
    range_header: Option<&str>,
) -> StreamProxyResponse {
    let Some(resolver) = resolver else {
        return StreamProxyResponse::json_error(503, "Embedded BitTorrent engine unavailable");
    };
    if total == 0 && *method == Method::HEAD && range_header.is_none() {
        return StreamProxyResponse {
            status: 200,
            headers: vec![
                ("content-type".to_owned(), content_type.to_owned()),
                ("accept-ranges".to_owned(), "bytes".to_owned()),
                ("content-length".to_owned(), "0".to_owned()),
            ],
            body: ProxyBody::Empty,
        };
    }
    if total == 0 {
        return StreamProxyResponse {
            status: 416,
            headers: vec![("content-range".to_owned(), "bytes */0".to_owned())],
            body: ProxyBody::Empty,
        };
    }
    let parsed_range = match range_header {
        Some(h) => parse_byte_range(h, total),
        None => Some((0, total - 1)),
    };
    let Some((start, end)) = parsed_range else {
        return StreamProxyResponse {
            status: 416,
            headers: vec![("content-range".to_owned(), format!("bytes */{total}"))],
            body: ProxyBody::Empty,
        };
    };

    let len = end - start + 1;
    let status = if range_header.is_some() { 206 } else { 200 };
    let mut headers = vec![
        ("content-type".to_owned(), content_type.to_owned()),
        ("accept-ranges".to_owned(), "bytes".to_owned()),
        ("content-length".to_owned(), len.to_string()),
    ];
    if status == 206 {
        headers.push((
            "content-range".to_owned(),
            format!("bytes {start}-{end}/{total}"),
        ));
    }

    if *method == Method::HEAD {
        return StreamProxyResponse {
            status,
            headers,
            body: ProxyBody::Empty,
        };
    }

    match resolver.open_range_stream(session_id, start, end).await {
        Ok(reader) => {
            let stream = futures_util::stream::unfold(Some(reader), |state| async move {
                let mut r = state?;
                let mut buf = vec![0u8; 64 * 1024];
                match r.read(&mut buf).await {
                    Ok(0) => None,
                    Ok(n) => {
                        buf.truncate(n);
                        Some((Ok::<_, io::Error>(Frame::data(Bytes::from(buf))), Some(r)))
                    }
                    Err(e) => Some((Err(e), None)),
                }
            });
            StreamProxyResponse {
                status,
                headers,
                body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
            }
        }
        Err(err) => {
            let st = if err.status > 0 { err.status } else { 502 };
            StreamProxyResponse::json_error(st, &err.message)
        }
    }
}

pub async fn serve_proxied_stream(
    resolved: &ResolvedStream,
    method: &Method,
    range_header: Option<&str>,
    allow_private_urls: bool,
) -> StreamProxyResponse {
    serve_proxied_stream_with_torrent(resolved, method, range_header, allow_private_urls, None)
        .await
}

pub async fn serve_proxied_stream_with_torrent(
    resolved: &ResolvedStream,
    method: &Method,
    range_header: Option<&str>,
    allow_private_urls: bool,
    torrent_resolver: Option<&Arc<dyn NativeTorrentResolver>>,
) -> StreamProxyResponse {
    let content_type = guess_content_type(resolved.filename());
    match resolved {
        ResolvedStream::Torrent {
            session_id,
            size_bytes,
            ..
        } => {
            serve_torrent_range(
                torrent_resolver,
                session_id,
                *size_bytes,
                content_type,
                method,
                range_header,
            )
            .await
        }
        ResolvedStream::Nntp { server, file, .. } => {
            serve_nntp_range(
                server,
                file,
                content_type,
                method,
                range_header,
                allow_private_urls,
            )
            .await
        }
        ResolvedStream::HlsTs {
            playlist_url,
            headers,
            session,
            ..
        } => {
            serve_hls_ts_stream(
                playlist_url,
                headers,
                session,
                method,
                range_header,
                allow_private_urls,
            )
            .await
        }
        ResolvedStream::Http { url, headers, .. } => {
            let pool = proxy_pool(allow_private_urls);
            let mut up_headers = sanitized(headers);
            if let Some(r) = range_header {
                up_headers.push(("range".to_owned(), r.to_owned()));
            }
            let mut upstream = match open_upstream_stream_with_pool(
                url,
                method.clone(),
                up_headers.clone(),
                Duration::from_secs(20),
                allow_private_urls,
                Some(&pool),
            )
            .await
            {
                Ok(u) => u,
                Err(err) => {
                    let st = if err.status > 0 { err.status } else { 502 };
                    return StreamProxyResponse::json_error(st, &err.message);
                }
            };

            let mut synthetic_head = false;
            if *method == Method::HEAD && matches!(upstream.status, 403 | 405 | 501) {
                upstream.finish_if_clean().await;
                let mut probe_headers = up_headers;
                if range_header.is_none() {
                    probe_headers.push(("range".to_owned(), "bytes=0-0".to_owned()));
                }
                match open_upstream_stream_with_pool(
                    url,
                    Method::GET,
                    probe_headers,
                    Duration::from_secs(20),
                    allow_private_urls,
                    Some(&pool),
                )
                .await
                {
                    Ok(u) => {
                        upstream = u;
                        synthetic_head = range_header.is_none();
                    }
                    Err(err) => {
                        let st = if err.status > 0 { err.status } else { 502 };
                        return StreamProxyResponse::json_error(st, &err.message);
                    }
                }
            }

            let mut status = if upstream.status > 0 {
                upstream.status
            } else {
                200
            };
            if status >= 400 {
                let mut err_headers =
                    vec![("content-type".to_owned(), "application/json".to_owned())];
                if status == 416
                    && let Some(cr) = upstream.header("content-range")
                {
                    err_headers.push(("content-range".to_owned(), cr.to_owned()));
                }
                drop(upstream);
                return StreamProxyResponse {
                    status,
                    headers: err_headers,
                    body: ProxyBody::Bytes(Bytes::from(
                        json!({ "error": format!("Upstream answered HTTP {status}") }).to_string(),
                    )),
                };
            }

            let mut out_headers = vec![("accept-ranges".to_owned(), "bytes".to_owned())];
            for name in [
                "content-type",
                "content-length",
                "content-range",
                "accept-ranges",
                "etag",
                "last-modified",
            ] {
                if let Some(val) = upstream.header(name) {
                    upsert_header(&mut out_headers, name, val.to_owned());
                }
            }
            let current_ct = out_headers
                .iter()
                .find(|(k, _)| k == "content-type")
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            if current_ct.is_empty() || current_ct == "application/octet-stream" {
                upsert_header(&mut out_headers, "content-type", content_type.to_owned());
            }

            if *method == Method::HEAD
                && synthetic_head
                && status == 206
                && let Some(total_len) = out_headers
                    .iter()
                    .find(|(k, _)| k == "content-range")
                    .and_then(|(_, v)| v.rsplit_once('/'))
                    .map(|(_, total)| total.trim().to_owned())
                    .filter(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()))
            {
                status = 200;
                upsert_header(&mut out_headers, "content-length", total_len);
                out_headers.retain(|(k, _)| k != "content-range");
            }

            if *method == Method::HEAD {
                upstream.finish_if_clean().await;
                return StreamProxyResponse {
                    status,
                    headers: out_headers,
                    body: ProxyBody::Empty,
                };
            }

            StreamProxyResponse {
                status,
                headers: out_headers,
                body: ProxyBody::Stream(upstream.into_boxed_body()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::usenet::NzbSegment;
    use super::*;
    use http_body_util::BodyExt;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    #[test]
    fn parse_byte_range_and_content_type_cases() {
        assert_eq!(parse_byte_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_byte_range("BYTES=10-", 100), Some((10, 99)));
        assert_eq!(parse_byte_range("bytes=-5", 100), Some((95, 99)));
        assert_eq!(parse_byte_range("bytes=-500", 100), Some((0, 99)));
        assert_eq!(parse_byte_range("bytes=-0", 100), None);
        assert_eq!(parse_byte_range("bytes=-", 100), None);
        assert_eq!(parse_byte_range("bytes=100-50", 100), None);
        assert_eq!(parse_byte_range("bytes=500-", 100), None);
        assert_eq!(parse_byte_range("bytes=0-1", 0), None);

        assert_eq!(guess_content_type("film.mp4"), "video/mp4");
        assert_eq!(guess_content_type("film.M4V"), "video/mp4");
        assert_eq!(guess_content_type("clip.webm"), "video/webm");
        assert_eq!(guess_content_type("clip.mov"), "video/quicktime");
        assert_eq!(guess_content_type("clip.avi"), "video/x-msvideo");
        assert_eq!(guess_content_type("clip.m2ts"), "video/mp2t");
        assert_eq!(guess_content_type("movie.mkv"), "video/x-matroska");
    }

    #[tokio::test]
    async fn http_proxy_serves_head_200_206_and_upstream_error() {
        let payload = b"0123456789abcdefghij";
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind http cdn mock");
        let port = listener.local_addr().expect("addr").port();

        let conn_handles = Arc::new(std::sync::Mutex::new(Vec::new()));
        let conn_handles_srv = Arc::clone(&conn_handles);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn = tokio::spawn(async move {
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        if req.uri().path() != "/video.mp4" {
                            return Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp"),
                            );
                        }
                        if req.method() == Method::HEAD {
                            return Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-length", payload.len().to_string())
                                .header("content-type", "application/octet-stream")
                                .body(Full::new(Bytes::new()))
                                .expect("resp"));
                        }
                        if let Some(r) = req.headers().get("range").and_then(|v| v.to_str().ok())
                            && let Some((s, e)) = parse_byte_range(r, payload.len() as u64)
                        {
                            let slice = payload[s as usize..=e as usize].to_vec();
                            return Ok(Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header("content-range", format!("bytes {s}-{e}/{}", payload.len()))
                                .header("content-length", slice.len().to_string())
                                .body(Full::new(Bytes::from(slice)))
                                .expect("resp"));
                        }
                        Ok(Response::builder()
                            .status(StatusCode::OK)
                            .header("content-length", payload.len().to_string())
                            .body(Full::new(Bytes::from_static(payload)))
                            .expect("resp"))
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
                conn_handles_srv
                    .lock()
                    .expect("lock conn handles")
                    .push(conn);
            }
        });

        let stream_res = ResolvedStream::Http {
            url: format!("http://127.0.0.1:{port}/video.mp4"),
            headers: Vec::new(),
            filename: "video.mp4".to_owned(),
            size_bytes: payload.len() as u64,
            provider: "mock-cdn".to_owned(),
        };

        let head = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&stream_res, &Method::HEAD, None, true),
        )
        .await
        .expect("head timeout");
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-length"), Some("20"));
        assert_eq!(head.header("content-type"), Some("video/mp4"));
        assert!(matches!(head.body, ProxyBody::Empty));

        let partial = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&stream_res, &Method::GET, Some("bytes=5-14"), true),
        )
        .await
        .expect("range timeout");
        assert_eq!(partial.status, 206);
        assert_eq!(partial.header("content-range"), Some("bytes 5-14/20"));
        let body_bytes =
            tokio::time::timeout(TEST_TIMEOUT, partial.body.into_http_body().collect())
                .await
                .expect("collect timeout")
                .expect("collect")
                .to_bytes();
        assert_eq!(body_bytes.as_ref(), b"56789abcde");

        handle.abort();
        for conn in conn_handles.lock().expect("lock conn handles").drain(..) {
            conn.abort();
        }

        // Connection refused -> JSON 502
        let err_resp = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&stream_res, &Method::GET, None, true),
        )
        .await
        .expect("err timeout");
        assert_eq!(err_resp.status, 502);
        assert_eq!(err_resp.header("content-type"), Some("application/json"));
    }

    #[tokio::test]
    async fn nntp_proxy_serves_head_206_and_416() {
        let connections = Arc::new(AtomicUsize::new(0));
        let conn_srv = Arc::clone(&connections);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind nntp mock");
        let port = listener.local_addr().expect("addr").port();

        let payload = b"0123456789abcdefghij";
        let mut yenc = Vec::new();
        yenc.extend_from_slice(b"=ybegin part=1 line=128 size=20 name=nntp.mkv\r\n");
        yenc.extend_from_slice(b"=ypart begin=1 end=20\r\n");
        for &b in payload {
            let e = b.wrapping_add(42);
            if matches!(e, 0x00 | 0x0a | 0x0d | b'=') {
                yenc.push(b'=');
                yenc.push(e.wrapping_add(64));
            } else {
                yenc.push(e);
            }
        }
        yenc.extend_from_slice(b"\r\n=yend size=20 part=1\r\n");

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                conn_srv.fetch_add(1, Ordering::Relaxed);
                let y = yenc.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    reader.get_mut().write_all(b"200 Ready\r\n").await.ok();
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let cmd = line.trim_end();
                        if cmd == "BODY <seg1>" {
                            let _ = reader.get_mut().write_all(b"222 body\r\n").await;
                            let _ = reader.get_mut().write_all(&y).await;
                            let _ = reader.get_mut().write_all(b"\r\n.\r\n").await;
                        } else if cmd == "QUIT" {
                            let _ = reader.get_mut().write_all(b"205 bye\r\n").await;
                            break;
                        }
                    }
                });
            }
        });

        let resolved = ResolvedStream::Nntp {
            server: UsenetServerConfig {
                id: "u1".to_owned(),
                name: "NNTP".to_owned(),
                enabled: true,
                host: "127.0.0.1".to_owned(),
                port,
                tls: false,
                username: String::new(),
                password: String::new(),
                connections: 1,
            },
            file: NzbFile {
                subject: "movie".to_owned(),
                filename: "movie.mkv".to_owned(),
                segments: vec![NzbSegment {
                    // The NZB <segment bytes> size the *posted* (encoded) article, which is larger
                    // than the 20 decoded bytes; HEAD must not report this encoded size.
                    bytes: 100,
                    number: 1,
                    message_id: "seg1".to_owned(),
                }],
                total_bytes: 100,
            },
            filename: "movie.mkv".to_owned(),
            size_bytes: 100,
            provider: "nntp:NNTP".to_owned(),
        };

        // HEAD reports the decoded size (20), matching what a GET stream emits — not the encoded
        // NZB size (100). It opens one connection to read the yEnc header.
        assert_eq!(connections.load(Ordering::Relaxed), 0);
        let head = serve_proxied_stream(&resolved, &Method::HEAD, None, true).await;
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-length"), Some("20"));
        assert_eq!(connections.load(Ordering::Relaxed), 1);

        let bad_range =
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=100-200"), true).await;
        assert_eq!(bad_range.status, 416);
        assert_eq!(bad_range.header("content-range"), Some("bytes */20"));

        let partial = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=5-14"), true),
        )
        .await
        .expect("nntp range timeout");
        assert_eq!(partial.status, 206);
        assert_eq!(partial.header("content-range"), Some("bytes 5-14/20"));
        let bytes = partial
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect")
            .to_bytes();
        assert_eq!(bytes.as_ref(), b"56789abcde");

        // A non-Range GET returns the whole file as 200, never a truncated 206.
        let whole = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, None, true),
        )
        .await
        .expect("nntp whole timeout");
        assert_eq!(whole.status, 200);
        assert_eq!(whole.header("content-length"), Some("20"));
        assert!(whole.header("content-range").is_none());
        let whole_bytes = whole
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect whole")
            .to_bytes();
        assert_eq!(whole_bytes.as_ref(), b"0123456789abcdefghij");

        handle.abort();
    }

    /// One part of a multi-part yEnc post, wrapped at 128 bytes. The payload must hold only bytes
    /// that encode without an escape (the tests use `a..=z`).
    fn yenc_part(part: u32, begin: u64, payload: &[u8], total: u64) -> Vec<u8> {
        let end = begin + payload.len() as u64 - 1;
        let mut out = format!(
            "=ybegin part={part} line=128 size={total} name=big.mkv\r\n=ypart begin={begin} end={end}\r\n"
        )
        .into_bytes();
        for line in payload.chunks(128) {
            out.extend(line.iter().map(|b| b.wrapping_add(42)));
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(format!("=yend size={} part={part}\r\n", payload.len()).as_bytes());
        out
    }

    #[tokio::test]
    async fn nntp_proxy_streams_a_whole_file_past_8_mib_as_200() {
        // Two articles: 8 MiB, then 16 bytes. A GET without Range streams every decoded byte as 200;
        // only an explicit Range stops at one 8 MiB span. The NZB sizes the posted articles larger
        // than the decoded bytes, so HEAD must not answer from the NZB.
        let first_len = MAX_USENET_SPAN;
        let total = first_len + 16;
        let payload: Vec<u8> = (0..total).map(|i| b'a' + (i % 26) as u8).collect();
        let articles = Arc::new([
            yenc_part(1, 1, &payload[..first_len as usize], total),
            yenc_part(2, first_len + 1, &payload[first_len as usize..], total),
        ]);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind nntp mock");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let articles = Arc::clone(&articles);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    if reader.get_mut().write_all(b"200 Ready\r\n").await.is_err() {
                        return;
                    }
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let (reply, close): (Vec<&[u8]>, bool) = match line.trim_end() {
                            "BODY <seg1>" => (
                                vec![
                                    b"222 body\r\n".as_slice(),
                                    articles[0].as_slice(),
                                    b".\r\n".as_slice(),
                                ],
                                false,
                            ),
                            "BODY <seg2>" => (
                                vec![
                                    b"222 body\r\n".as_slice(),
                                    articles[1].as_slice(),
                                    b".\r\n".as_slice(),
                                ],
                                false,
                            ),
                            "QUIT" => (vec![b"205 bye\r\n".as_slice()], true),
                            _ => continue,
                        };
                        // A failed write means the client is gone, so the handler ends.
                        for part in reply {
                            if reader.get_mut().write_all(part).await.is_err() {
                                return;
                            }
                        }
                        if close {
                            break;
                        }
                    }
                });
            }
        });

        let posted = [first_len + 4096, 128];
        let resolved = ResolvedStream::Nntp {
            server: UsenetServerConfig {
                id: "u1".to_owned(),
                name: "NNTP".to_owned(),
                enabled: true,
                host: "127.0.0.1".to_owned(),
                port,
                tls: false,
                username: String::new(),
                password: String::new(),
                connections: 1,
            },
            file: NzbFile {
                subject: "big".to_owned(),
                filename: "big.mkv".to_owned(),
                segments: vec![
                    NzbSegment {
                        bytes: posted[0],
                        number: 1,
                        message_id: "seg1".to_owned(),
                    },
                    NzbSegment {
                        bytes: posted[1],
                        number: 2,
                        message_id: "seg2".to_owned(),
                    },
                ],
                total_bytes: posted[0] + posted[1],
            },
            filename: "big.mkv".to_owned(),
            size_bytes: posted[0] + posted[1],
            provider: "nntp:NNTP".to_owned(),
        };
        let total_str = total.to_string();

        let head = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::HEAD, None, true),
        )
        .await
        .expect("nntp head timeout");
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-length"), Some(total_str.as_str()));
        assert!(head.header("content-range").is_none());

        let whole = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, None, true),
        )
        .await
        .expect("nntp whole timeout");
        assert_eq!(whole.status, 200);
        assert_eq!(whole.header("content-length"), Some(total_str.as_str()));
        assert!(whole.header("content-range").is_none());
        let whole_bytes = tokio::time::timeout(TEST_TIMEOUT, whole.body.into_http_body().collect())
            .await
            .expect("nntp whole body timeout")
            .expect("collect whole")
            .to_bytes();
        assert_eq!(
            whole_bytes.len() as u64,
            total,
            "every decoded byte arrives"
        );
        assert!(whole_bytes.as_ref() == payload.as_slice());

        // Control: an explicit open Range is still one 8 MiB span.
        let span = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=0-"), true),
        )
        .await
        .expect("nntp span timeout");
        assert_eq!(span.status, 206);
        assert_eq!(
            span.header("content-length"),
            Some(first_len.to_string().as_str())
        );
        let range = format!("bytes 0-{}/{total}", first_len - 1);
        assert_eq!(span.header("content-range"), Some(range.as_str()));

        handle.abort();
    }

    #[tokio::test]
    async fn torrent_proxy_zero_byte_get_416_head_200_and_range_416() {
        use super::super::torrent::{ResolvedTorrent, TorrentResolveOptions};
        use futures_util::future::BoxFuture;

        struct ZeroResolver;
        impl NativeTorrentResolver for ZeroResolver {
            fn resolve_magnet<'a>(
                &'a self,
                _magnet: &'a str,
                _opts: TorrentResolveOptions,
            ) -> BoxFuture<'a, Result<ResolvedTorrent, super::super::ExternalError>> {
                Box::pin(async {
                    Ok(ResolvedTorrent {
                        url: String::new(),
                        session_id: Some("zero".to_owned()),
                        filename: "empty.mp4".to_owned(),
                        size_bytes: 0,
                        provider: "mock".to_owned(),
                    })
                })
            }
        }

        let resolver: Arc<dyn NativeTorrentResolver> = Arc::new(ZeroResolver);
        let resolved = ResolvedStream::Torrent {
            session_id: "zero".to_owned(),
            filename: "empty.mp4".to_owned(),
            size_bytes: 0,
            provider: "mock".to_owned(),
        };

        let head = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream_with_torrent(
                &resolved,
                &Method::HEAD,
                None,
                true,
                Some(&resolver),
            ),
        )
        .await
        .expect("head timeout");
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-length"), Some("0"));

        let get = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream_with_torrent(&resolved, &Method::GET, None, true, Some(&resolver)),
        )
        .await
        .expect("get timeout");
        assert_eq!(get.status, 416);
        assert_eq!(get.header("content-range"), Some("bytes */0"));

        let range = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream_with_torrent(
                &resolved,
                &Method::GET,
                Some("bytes=0-0"),
                true,
                Some(&resolver),
            ),
        )
        .await
        .expect("range timeout");
        assert_eq!(range.status, 416);
        assert_eq!(range.header("content-range"), Some("bytes */0"));
    }

    #[tokio::test]
    async fn http_proxy_falls_back_from_head_403_and_wraps_upstream_502_as_json() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock cdn");
        let port = listener.local_addr().expect("addr").port();

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        let resp = match (req.method(), req.uri().path()) {
                            (&Method::HEAD, "/no-head.mkv") => Response::builder()
                                .status(StatusCode::FORBIDDEN)
                                .body(Full::new(Bytes::from("<html>forbidden</html>")))
                                .expect("resp"),
                            (&Method::GET, "/no-head.mkv") => Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header("content-range", "bytes 0-0/4096")
                                .header("content-length", "1")
                                .body(Full::new(Bytes::from_static(b"x")))
                                .expect("resp"),
                            (_, "/broken.mkv") => Response::builder()
                                .status(StatusCode::BAD_GATEWAY)
                                .header("content-type", "text/html")
                                .body(Full::new(Bytes::from("<html>502 bad gateway</html>")))
                                .expect("resp"),
                            _ => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"),
                        };
                        Ok::<_, std::convert::Infallible>(resp)
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let head_res = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(
                &ResolvedStream::Http {
                    url: format!("http://127.0.0.1:{port}/no-head.mkv"),
                    headers: Vec::new(),
                    filename: "no-head.mkv".to_owned(),
                    size_bytes: 4096,
                    provider: "torbox".to_owned(),
                },
                &Method::HEAD,
                None,
                true,
            ),
        )
        .await
        .expect("head timeout");
        assert_eq!(head_res.status, 200);
        assert_eq!(head_res.header("content-length"), Some("4096"));
        assert_eq!(head_res.header("content-range"), None);

        let err_res = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(
                &ResolvedStream::Http {
                    url: format!("http://127.0.0.1:{port}/broken.mkv"),
                    headers: Vec::new(),
                    filename: "broken.mkv".to_owned(),
                    size_bytes: 4096,
                    provider: "torbox".to_owned(),
                },
                &Method::GET,
                Some("bytes=0-10"),
                true,
            ),
        )
        .await
        .expect("err timeout");
        assert_eq!(err_res.status, 502);
        assert_eq!(err_res.header("content-type"), Some("application/json"));
        let err_body = err_res
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect")
            .to_bytes();
        let err_text = String::from_utf8_lossy(&err_body);
        assert!(err_text.contains("Upstream answered HTTP 502"));

        handle.abort();
    }

    #[tokio::test]
    async fn hls_release_during_blocked_playlist_fetch_returns_404_for_overlapping_requests() {
        let playlist_requests = Arc::new(AtomicUsize::new(0));
        let playlist_started = Arc::new(tokio::sync::Notify::new());
        let (allow_playlist_tx, allow_playlist_rx) = tokio::sync::watch::channel(false);
        let ts_payload = vec![0x47u8; 188];

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock hls server");
        let port = listener.local_addr().expect("addr").port();

        let handle = {
            let playlist_requests = Arc::clone(&playlist_requests);
            let playlist_started = Arc::clone(&playlist_started);
            let ts_payload = ts_payload.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let playlist_requests = Arc::clone(&playlist_requests);
                    let playlist_started = Arc::clone(&playlist_started);
                    let allow_playlist_rx = allow_playlist_rx.clone();
                    let ts_payload = ts_payload.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let playlist_requests = Arc::clone(&playlist_requests);
                            let playlist_started = Arc::clone(&playlist_started);
                            let mut allow_playlist_rx = allow_playlist_rx.clone();
                            let ts_payload = ts_payload.clone();
                            async move {
                                let resp = match req.uri().path() {
                                    "/blocked.m3u8" => {
                                        playlist_requests.fetch_add(1, Ordering::SeqCst);
                                        playlist_started.notify_one();
                                        let _ = tokio::time::timeout(
                                            TEST_TIMEOUT,
                                            allow_playlist_rx.wait_for(|&allowed| allowed),
                                        )
                                        .await;
                                        let m3u8 = format!(
                                            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4.0,\nhttp://127.0.0.1:{port}/seg0.ts\n#EXT-X-ENDLIST\n"
                                        );
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/vnd.apple.mpegurl")
                                            .body(Full::new(Bytes::from(m3u8)))
                                            .expect("resp")
                                    }
                                    "/live.m3u8" => {
                                        let m3u8 = format!(
                                            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4.0,\nhttp://127.0.0.1:{port}/seg0.ts\n#EXT-X-ENDLIST\n"
                                        );
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/vnd.apple.mpegurl")
                                            .body(Full::new(Bytes::from(m3u8)))
                                            .expect("resp")
                                    }
                                    "/seg0.ts" => Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "video/mp2t")
                                        .header("content-length", ts_payload.len().to_string())
                                        .body(Full::new(Bytes::from(ts_payload)))
                                        .expect("resp"),
                                    _ => Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::new()))
                                        .expect("resp"),
                                };
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            })
        };

        let resolved = ResolvedStream::HlsTs {
            playlist_url: format!("http://127.0.0.1:{port}/blocked.m3u8"),
            headers: Vec::new(),
            filename: "stream.ts".to_owned(),
            size_bytes: 0,
            provider: "direct".to_owned(),
            session: Arc::new(HlsSessionSlot::default()),
        };

        let r1 = resolved.clone();
        let t1 =
            tokio::spawn(async move { serve_proxied_stream(&r1, &Method::GET, None, true).await });
        tokio::time::timeout(TEST_TIMEOUT, playlist_started.notified())
            .await
            .expect("first playlist request must start");

        // Drive the second request explicitly so it passes the pre-lock `released` check and
        // parks on `slot.session.lock()` before `release_proxied_stream_session` runs.
        let mut req2 = Box::pin(serve_proxied_stream(&resolved, &Method::GET, None, true));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            req2.as_mut().poll(&mut cx).is_pending(),
            "second request must park on the slot lock while the first playlist fetch is blocked"
        );

        release_proxied_stream_session(&resolved);
        let _ = allow_playlist_tx.send(true);

        let res1 = tokio::time::timeout(TEST_TIMEOUT, t1)
            .await
            .expect("req1 timeout")
            .expect("req1 join");
        let res2 = tokio::time::timeout(TEST_TIMEOUT, req2)
            .await
            .expect("req2 timeout");
        assert_eq!(res1.status, 404);
        assert_eq!(res2.status, 404);
        assert_eq!(
            playlist_requests.load(Ordering::SeqCst),
            1,
            "release must prevent queued waiters from starting a second playlist fetch"
        );

        let res3 = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, None, true),
        )
        .await
        .expect("req3 timeout");
        assert_eq!(res3.status, 404);
        assert_eq!(playlist_requests.load(Ordering::SeqCst), 1);

        // Positive control: an already-streaming response keeps its own session handle after
        // release, while subsequent work on that released slot answers 404.
        let streaming = ResolvedStream::HlsTs {
            playlist_url: format!("http://127.0.0.1:{port}/live.m3u8"),
            headers: Vec::new(),
            filename: "live.ts".to_owned(),
            size_bytes: 0,
            provider: "direct".to_owned(),
            session: Arc::new(HlsSessionSlot::default()),
        };
        let active = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&streaming, &Method::GET, None, true),
        )
        .await
        .expect("active stream timeout");
        assert_eq!(active.status, 200);
        release_proxied_stream_session(&streaming);
        let streamed_bytes =
            tokio::time::timeout(TEST_TIMEOUT, active.body.into_http_body().collect())
                .await
                .expect("body collect timeout")
                .expect("body collect ok")
                .to_bytes();
        assert_eq!(streamed_bytes.as_ref(), ts_payload.as_slice());
        let after_release = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&streaming, &Method::GET, None, true),
        )
        .await
        .expect("after release timeout");
        assert_eq!(after_release.status, 404);

        handle.abort();
    }

    #[tokio::test]
    async fn http_proxy_reuses_keep_alive_connection_across_range_requests_and_rejects_private_ssrf()
     {
        let tcp_accepts = Arc::new(AtomicUsize::new(0));
        let http_requests = Arc::new(AtomicUsize::new(0));
        let payload = Bytes::from_static(b"0123456789abcdef");

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind keep-alive range server");
        let port = listener.local_addr().expect("addr").port();

        let handle = {
            let tcp_accepts = Arc::clone(&tcp_accepts);
            let http_requests = Arc::clone(&http_requests);
            let payload = payload.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    tcp_accepts.fetch_add(1, Ordering::SeqCst);
                    let http_requests = Arc::clone(&http_requests);
                    let payload = payload.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let http_requests = Arc::clone(&http_requests);
                            let payload = payload.clone();
                            async move {
                                http_requests.fetch_add(1, Ordering::SeqCst);
                                let total = payload.len();
                                let resp = if req.method() == Method::HEAD {
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "video/x-matroska")
                                        .header("content-length", total.to_string())
                                        .header("accept-ranges", "bytes")
                                        .body(Full::new(Bytes::new()))
                                        .expect("head resp")
                                } else if let Some(spec) = req
                                    .headers()
                                    .get("range")
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|v| v.strip_prefix("bytes="))
                                {
                                    let (s, e) = spec.split_once('-').expect("range pair");
                                    let start: usize = s.parse().expect("range start");
                                    let end: usize = e.parse().expect("range end");
                                    let slice = payload.slice(start..=end);
                                    Response::builder()
                                        .status(StatusCode::PARTIAL_CONTENT)
                                        .header("content-type", "video/x-matroska")
                                        .header("content-length", slice.len().to_string())
                                        .header(
                                            "content-range",
                                            format!("bytes {start}-{end}/{total}"),
                                        )
                                        .body(Full::new(slice))
                                        .expect("range resp")
                                } else {
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-length", total.to_string())
                                        .body(Full::new(payload))
                                        .expect("full resp")
                                };
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        });
                        let _ = http1::Builder::new()
                            .keep_alive(true)
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            })
        };

        let resolved = ResolvedStream::Http {
            url: format!("http://127.0.0.1:{port}/movie.mkv"),
            headers: Vec::new(),
            filename: "movie.mkv".to_owned(),
            size_bytes: payload.len() as u64,
            provider: "torbox".to_owned(),
        };

        // Positive control + connection reuse: HEAD followed by two consecutive Range GETs.
        let head = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::HEAD, None, true),
        )
        .await
        .expect("head timeout");
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-length"), Some("16"));

        let range1 = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=0-3"), true),
        )
        .await
        .expect("range1 timeout");
        assert_eq!(range1.status, 206);
        let bytes1 = tokio::time::timeout(TEST_TIMEOUT, range1.body.into_http_body().collect())
            .await
            .expect("collect1 timeout")
            .expect("collect1")
            .to_bytes();
        assert_eq!(bytes1.as_ref(), b"0123");

        let range2 = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=4-9"), true),
        )
        .await
        .expect("range2 timeout");
        assert_eq!(range2.status, 206);
        let bytes2 = tokio::time::timeout(TEST_TIMEOUT, range2.body.into_http_body().collect())
            .await
            .expect("collect2 timeout")
            .expect("collect2")
            .to_bytes();
        assert_eq!(bytes2.as_ref(), b"456789");

        assert_eq!(http_requests.load(Ordering::SeqCst), 3);
        assert_eq!(
            tcp_accepts.load(Ordering::SeqCst),
            1,
            "consecutive HEAD and Range proxy requests must reuse one kept-alive TCP connection"
        );

        // SSRF check: private loopback URL must still be rejected with 403 when allow_private_urls is false
        // and must never borrow an idle socket from the allow_private=true pool.
        let blocked = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::GET, Some("bytes=0-3"), false),
        )
        .await
        .expect("ssrf timeout");
        assert_eq!(blocked.status, 403);
        assert_eq!(blocked.header("content-type"), Some("application/json"));
        assert_eq!(
            http_requests.load(Ordering::SeqCst),
            3,
            "SSRF-blocked request must never reach the private server"
        );
        assert_eq!(tcp_accepts.load(Ordering::SeqCst), 1);

        handle.abort();
    }

    #[tokio::test]
    async fn proxy_pools_are_isolated_by_allow_private_policy() {
        let public_pool = proxy_pool(false);
        let private_pool = proxy_pool(true);
        assert!(
            !Arc::ptr_eq(&public_pool, &private_pool),
            "allow_private=false and allow_private=true must never share a pool"
        );
        assert!(!public_pool.allow_private());
        assert!(private_pool.allow_private());

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind pool isolation server");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(|_req: Request<Incoming>| async move {
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-length", "0")
                                .body(Full::new(Bytes::new()))
                                .expect("resp"),
                        )
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let raw_url = format!("http://127.0.0.1:{port}/isolated.mkv");
        let parsed = Url::parse(&raw_url).expect("parse url");
        let resolved = ResolvedStream::Http {
            url: raw_url,
            headers: Vec::new(),
            filename: "isolated.mkv".to_owned(),
            size_bytes: 0,
            provider: "torbox".to_owned(),
        };
        let head = tokio::time::timeout(
            TEST_TIMEOUT,
            serve_proxied_stream(&resolved, &Method::HEAD, None, true),
        )
        .await
        .expect("head timeout");
        assert_eq!(head.status, 200);
        assert!(
            private_pool.has_idle_for(&parsed),
            "allow_private=true HEAD must check an idle socket into proxy_pool(true)"
        );
        assert!(
            !public_pool.has_idle_for(&parsed),
            "idle socket checked into proxy_pool(true) must never appear in proxy_pool(false)"
        );

        let direct_err = match tokio::time::timeout(
            TEST_TIMEOUT,
            public_pool.send_with_body(&Method::GET, &parsed, &[], Bytes::new()),
        )
        .await
        .expect("direct public pool timeout")
        .err()
        .expect("proxy_pool(false) must reject private loopback URL")
        {
            crate::virtual_webm::PoolSendError::Stale(err)
            | crate::virtual_webm::PoolSendError::Failed(err) => err,
        };
        assert_eq!(direct_err.status, 403);

        handle.abort();
    }
}
