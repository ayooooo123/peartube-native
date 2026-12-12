//! Usenet NZB parser, yEnc decoder, SSRF-guarded NNTP reader, and HTTP bridge adapter
//! (`src/external/usenet.js`).

use std::borrow::Cow;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{Stream, unfold};
use hyper::Method;
use hyper_rustls::ConfigBuilderExt;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::ssrf::{SsrfError, resolve_guarded};

use super::http_client::{HttpFetchOptions, RequestBody, http_fetch, http_json};
use super::indexers::{decode_xml, extract_xml_attr, find_xml_elements};
use super::release_parser::Candidate;
use super::store::{UsenetConfig, UsenetServerConfig};
use super::{ExternalError, TestResult};

const VIDEO_EXTS: [&str; 8] = [
    ".mkv", ".mp4", ".m4v", ".mov", ".avi", ".webm", ".ts", ".m2ts",
];

/// One streamed response is capped at 8 MiB (as `virtual_webm` does); the player requests the
/// next range after each 206, so a whole-file request never buffers the file in memory.
pub const MAX_USENET_SPAN: u64 = 8 * 1024 * 1024;

/// NNTP lines are CRLF-terminated and, per the yEnc spec, at most a few hundred octets. A fixed
/// cap bounds the per-line allocation so a malformed or single-line yEnc article cannot grow the
/// read buffer to the size of the whole article/file.
const MAX_NNTP_LINE: usize = 64 * 1024;

static NNTP_TLS_CONFIG: LazyLock<Arc<tokio_rustls::rustls::ClientConfig>> = LazyLock::new(|| {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    Arc::new(
        tokio_rustls::rustls::ClientConfig::builder()
            .with_webpki_roots()
            .with_no_client_auth(),
    )
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbSegment {
    pub bytes: u64,
    pub number: u32,
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbFile {
    pub subject: String,
    pub filename: String,
    pub segments: Vec<NzbSegment>,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YencDecoded {
    pub bytes: Vec<u8>,
    pub begin: u64,
    pub end: u64,
    pub total_size: u64,
}

#[derive(Debug, Clone)]
pub enum ResolvedUsenet {
    Http {
        url: String,
        filename: String,
        size_bytes: u64,
        provider: String,
    },
    Nntp {
        server: UsenetServerConfig,
        file: NzbFile,
        filename: String,
        size_bytes: u64,
        provider: String,
    },
}

fn is_video_ext(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    VIDEO_EXTS.iter().any(|ext| lower.ends_with(ext))
}

fn extract_filename_from_subject(subject: &str) -> String {
    let mut rest = subject;
    while let Some(open) = rest.find('"') {
        let after_open = rest.get(open + 1..).unwrap_or("");
        let Some(close) = after_open.find('"') else {
            break;
        };
        let cand = after_open.get(..close).unwrap_or("");
        if let Some((_, ext)) = cand.rsplit_once('.')
            && (2..=5).contains(&ext.len())
            && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return cand.to_owned();
        }
        rest = after_open.get(close + 1..).unwrap_or("");
    }
    subject.to_owned()
}

pub fn parse_nzb(xml: &str) -> Vec<NzbFile> {
    let mut files = Vec::new();
    for (attrs, body) in find_xml_elements(xml, "file") {
        let subject = extract_xml_attr(attrs, "subject");
        let filename = extract_filename_from_subject(&subject);
        let mut segments = Vec::new();
        for (seg_attrs, seg_inner) in find_xml_elements(body, "segment") {
            let bytes = extract_xml_attr(seg_attrs, "bytes")
                .parse::<u64>()
                .unwrap_or(0);
            let number = extract_xml_attr(seg_attrs, "number")
                .parse::<u32>()
                .unwrap_or(0);
            let message_id = decode_xml(seg_inner);
            if message_id.is_empty() {
                continue;
            }
            segments.push(NzbSegment {
                bytes,
                number,
                message_id,
            });
        }
        segments.sort_by_key(|s| s.number);
        let total_bytes = segments.iter().map(|s| s.bytes).sum();
        if !segments.is_empty() {
            files.push(NzbFile {
                subject,
                filename,
                segments,
                total_bytes,
            });
        }
    }
    files
}

fn parse_yenc_param(line: &[u8], key: &[u8]) -> Option<u64> {
    for token in line.split(|&b| b == b' ' || b == b'\t') {
        if let Some(rest) = token.strip_prefix(key)
            && let Some(val_bytes) = rest.strip_prefix(b"=")
            && !val_bytes.is_empty()
            && val_bytes.iter().all(|b| b.is_ascii_digit())
            && let Ok(s) = std::str::from_utf8(val_bytes)
            && let Ok(v) = s.parse::<u64>()
        {
            return Some(v);
        }
    }
    None
}

pub fn decode_yenc(raw: &[u8]) -> YencDecoded {
    let mut in_body = false;
    let mut saw_part = false;
    let mut begin: u64 = 0;
    let mut end: u64 = 0;
    let mut total_size: u64 = 0;
    let mut out = Vec::new();

    for raw_line in raw.split(|&b| b == b'\n') {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.starts_with(b"=ybegin ") {
            in_body = true;
            if let Some(sz) = parse_yenc_param(line, b"size") {
                total_size = sz;
            }
            continue;
        }
        if line.starts_with(b"=ypart ") {
            saw_part = true;
            if let Some(b) = parse_yenc_param(line, b"begin") {
                begin = b.saturating_sub(1);
            }
            if let Some(e) = parse_yenc_param(line, b"end") {
                end = e;
            }
            continue;
        }
        if line.starts_with(b"=yend ") {
            break;
        }
        if !in_body {
            continue;
        }
        let mut escaped = false;
        for &b in line {
            if escaped {
                out.push(b.wrapping_sub(64).wrapping_sub(42));
                escaped = false;
            } else if b == b'=' {
                escaped = true;
            } else {
                out.push(b.wrapping_sub(42));
            }
        }
    }

    // A valid single-part yEnc file may omit `=ypart` entirely. Without it the decoder would leave
    // `end=0` and the range stream would skip the article; infer the span from the decoded length.
    if !saw_part {
        begin = 0;
        end = out.len() as u64;
    }

    YencDecoded {
        bytes: out,
        begin,
        end,
        total_size,
    }
}

/// NNTP dot-unstuffing: a body line sent as `..foo` is the literal line `.foo`. The `.` terminator
/// itself is handled by the caller before unstuffing.
fn un_dot_stuff(line: &[u8]) -> Cow<'_, [u8]> {
    if let Some(rest) = line.strip_prefix(b"..") {
        let mut v = Vec::with_capacity(rest.len() + 1);
        v.push(b'.');
        v.extend_from_slice(rest);
        Cow::Owned(v)
    } else {
        Cow::Borrowed(line)
    }
}

/// Streaming yEnc decoder: fed one un-dot-stuffed article line at a time, it emits the decoded
/// bytes of data lines and tracks the `=ybegin`/`=ypart` header values. Memory stays bounded by a
/// single line; decoded chunks are bounded by `MAX_NNTP_LINE`.
#[derive(Debug)]
struct YencStreamDecoder {
    in_body: bool,
    saw_part: bool,
    begin: u64,
    end: u64,
    total_size: u64,
    /// Decoded bytes fed for this article so far (0-based, article-relative).
    decoded_len: u64,
}

impl YencStreamDecoder {
    fn new() -> Self {
        Self {
            in_body: false,
            saw_part: false,
            begin: 0,
            end: 0,
            total_size: 0,
            decoded_len: 0,
        }
    }

    /// Feeds one body line. Returns the decoded bytes of that line (empty for header/terminator
    /// lines). Escape state resets per line, matching `decode_yenc`.
    fn feed_line(&mut self, line: &[u8]) -> Vec<u8> {
        if line.starts_with(b"=ybegin ") {
            self.in_body = true;
            if let Some(sz) = parse_yenc_param(line, b"size") {
                self.total_size = sz;
            }
            return Vec::new();
        }
        if line.starts_with(b"=ypart ") {
            self.saw_part = true;
            if let Some(b) = parse_yenc_param(line, b"begin") {
                self.begin = b.saturating_sub(1);
            }
            if let Some(e) = parse_yenc_param(line, b"end") {
                self.end = e;
            }
            return Vec::new();
        }
        if line.starts_with(b"=yend ") {
            return Vec::new();
        }
        if !self.in_body {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(line.len());
        let mut escaped = false;
        for &b in line {
            if escaped {
                out.push(b.wrapping_sub(64).wrapping_sub(42));
                escaped = false;
            } else if b == b'=' {
                escaped = true;
            } else {
                out.push(b.wrapping_sub(42));
            }
        }
        self.decoded_len += out.len() as u64;
        out
    }

    /// After the `.` terminator, fills in the span for a single-part article that omitted `=ypart`.
    fn finalize(&mut self) {
        if !self.saw_part {
            self.begin = 0;
            self.end = self.decoded_len;
        }
    }
}

enum NntpStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for NntpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(&mut **s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for NntpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(&mut **s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(&mut **s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(&mut **s).poll_shutdown(cx),
        }
    }
}

async fn open_nntp_socket(
    server: &UsenetServerConfig,
    allow_private: bool,
    timeout: Duration,
) -> Result<BufReader<NntpStream>, ExternalError> {
    if server.host.trim().is_empty() || server.port == 0 {
        return Err(ExternalError::bad_request(
            "Usenet server host and port are required",
        ));
    }
    let addrs = tokio::time::timeout(
        timeout,
        resolve_guarded(&server.host, server.port, allow_private),
    )
    .await
    .map_err(|_| ExternalError::gateway_timeout("NNTP DNS resolution timed out"))?
    .map_err(|err| {
        if let Some(ssrf) = err.get_ref().and_then(|e| e.downcast_ref::<SsrfError>()) {
            ExternalError::from(ssrf.clone())
        } else {
            ExternalError::bad_gateway(err.to_string())
        }
    })?;

    let mut tcp = None;
    let mut last_err = None;
    for addr in addrs {
        match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
            Ok(Ok(sock)) => {
                let _ = sock.set_nodelay(true);
                tcp = Some(sock);
                break;
            }
            Ok(Err(e)) => last_err = Some(ExternalError::bad_gateway(e.to_string())),
            Err(_) => {
                last_err = Some(ExternalError::gateway_timeout("NNTP connect timed out"));
            }
        }
    }
    let tcp = tcp.ok_or_else(|| {
        last_err.unwrap_or_else(|| ExternalError::bad_gateway("NNTP connect failed"))
    })?;

    let stream = if server.tls {
        let clean = server
            .host
            .trim()
            .strip_prefix('[')
            .unwrap_or(server.host.trim())
            .strip_suffix(']')
            .unwrap_or(server.host.trim())
            .to_owned();
        let sni = ServerName::try_from(clean)
            .map_err(|e| ExternalError::bad_request(format!("Invalid NNTP host: {e}")))?;
        let tls = tokio::time::timeout(
            timeout,
            TlsConnector::from(NNTP_TLS_CONFIG.clone()).connect(sni, tcp),
        )
        .await
        .map_err(|_| ExternalError::gateway_timeout("NNTP TLS connect timed out"))?
        .map_err(|e| ExternalError::bad_gateway(format!("NNTP TLS failed: {e}")))?;
        NntpStream::Tls(Box::new(tls))
    } else {
        NntpStream::Plain(tcp)
    };

    Ok(BufReader::new(stream))
}

async fn read_nntp_line(
    reader: &mut BufReader<NntpStream>,
    timeout: Duration,
) -> Result<Vec<u8>, ExternalError> {
    let mut line = Vec::with_capacity(256);
    let eof = tokio::time::timeout(timeout, async {
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return Ok::<_, io::Error>(true);
            }
            if let Some(i) = available.iter().position(|&b| b == b'\n') {
                line.extend_from_slice(&available[..i]);
                reader.consume(i + 1);
                return Ok(false);
            }
            line.extend_from_slice(available);
            let n = available.len();
            reader.consume(n);
            if line.len() > MAX_NNTP_LINE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "NNTP line exceeds the maximum supported length",
                ));
            }
        }
    })
    .await
    .map_err(|_| ExternalError::gateway_timeout("NNTP read timed out"))?
    .map_err(|e| ExternalError::bad_gateway(format!("NNTP read failed: {e}")))?;
    if eof && line.is_empty() {
        return Err(ExternalError::bad_gateway("NNTP connection closed"));
    }
    if line.ends_with(b"\r") {
        line.pop();
    }
    Ok(line)
}

async fn write_nntp_cmd(
    reader: &mut BufReader<NntpStream>,
    cmd: &[u8],
    timeout: Duration,
) -> Result<(), ExternalError> {
    tokio::time::timeout(timeout, async {
        reader.get_mut().write_all(cmd).await?;
        reader.get_mut().flush().await
    })
    .await
    .map_err(|_| ExternalError::gateway_timeout("NNTP write timed out"))?
    .map_err(|e| ExternalError::bad_gateway(format!("NNTP write failed: {e}")))
}

fn check_no_crlf(val: &str, field: &str) -> Result<(), ExternalError> {
    if val.contains('\r') || val.contains('\n') {
        return Err(ExternalError::bad_request(format!(
            "{field} contains invalid control characters"
        )));
    }
    Ok(())
}

async fn nntp_connect_and_auth(
    server: &UsenetServerConfig,
    allow_private: bool,
    timeout: Duration,
) -> Result<(BufReader<NntpStream>, String), ExternalError> {
    check_no_crlf(&server.username, "username")?;
    check_no_crlf(&server.password, "password")?;

    let mut reader = open_nntp_socket(server, allow_private, timeout).await?;
    let greeting_bytes = read_nntp_line(&mut reader, timeout).await?;
    let greeting = String::from_utf8_lossy(&greeting_bytes).into_owned();
    if !greeting_bytes.starts_with(b"200") && !greeting_bytes.starts_with(b"201") {
        return Err(ExternalError::bad_gateway(format!(
            "NNTP refused connection: {greeting}"
        )));
    }

    if !server.username.is_empty() {
        let user_cmd = format!("AUTHINFO USER {}\r\n", server.username);
        write_nntp_cmd(&mut reader, user_cmd.as_bytes(), timeout).await?;
        let u_res = read_nntp_line(&mut reader, timeout).await?;
        if u_res.starts_with(b"381") {
            let pass_cmd = format!("AUTHINFO PASS {}\r\n", server.password);
            write_nntp_cmd(&mut reader, pass_cmd.as_bytes(), timeout).await?;
            let p_res = read_nntp_line(&mut reader, timeout).await?;
            if !p_res.starts_with(b"281") {
                return Err(ExternalError::bad_gateway(format!(
                    "NNTP auth failed: {}",
                    String::from_utf8_lossy(&p_res)
                )));
            }
        } else if !u_res.starts_with(b"281") {
            return Err(ExternalError::bad_gateway(format!(
                "NNTP auth failed: {}",
                String::from_utf8_lossy(&u_res)
            )));
        }
    }

    Ok((reader, greeting))
}

pub async fn test_nntp_server(
    server: &UsenetServerConfig,
    allow_private: bool,
    timeout: Duration,
) -> Result<TestResult, ExternalError> {
    let (mut reader, greeting) = nntp_connect_and_auth(server, allow_private, timeout).await?;
    let _ = write_nntp_cmd(&mut reader, b"QUIT\r\n", Duration::from_secs(2)).await;
    let _ = reader.get_mut().shutdown().await;
    Ok(TestResult {
        ok: true,
        detail: greeting.chars().take(120).collect(),
    })
}

pub async fn fetch_nntp_article(
    server: &UsenetServerConfig,
    message_id: &str,
    allow_private: bool,
    timeout: Duration,
) -> Result<Vec<u8>, ExternalError> {
    check_no_crlf(message_id, "messageId")?;
    let (mut reader, _) = nntp_connect_and_auth(server, allow_private, timeout).await?;
    let id = if message_id.starts_with('<') {
        message_id.to_owned()
    } else {
        format!("<{message_id}>")
    };
    let cmd = format!("BODY {id}\r\n");
    write_nntp_cmd(&mut reader, cmd.as_bytes(), timeout).await?;
    let status = read_nntp_line(&mut reader, timeout).await?;
    if !status.starts_with(b"222") {
        return Err(ExternalError::bad_gateway(format!(
            "NNTP BODY failed: {}",
            String::from_utf8_lossy(&status)
        )));
    }

    let mut body = Vec::new();
    let mut first = true;
    loop {
        let line = read_nntp_line(&mut reader, timeout).await?;
        if line == b"." {
            break;
        }
        if !first {
            body.push(b'\n');
        }
        first = false;
        body.extend_from_slice(&un_dot_stuff(&line));
    }

    let _ = write_nntp_cmd(&mut reader, b"QUIT\r\n", Duration::from_secs(2)).await;
    let _ = reader.get_mut().shutdown().await;
    Ok(body)
}

/// An open NNTP socket whose `BODY` response is being decoded line by line. The socket is singly
/// owned: dropping `ArticleReader` closes it on error, cancellation, or EOF.
struct ArticleReader {
    reader: BufReader<NntpStream>,
    decoder: YencStreamDecoder,
}

/// Best-effort graceful teardown of one article socket; drop still closes it if this is skipped.
async fn close_nntp_article(reader: &mut BufReader<NntpStream>) {
    let _ = write_nntp_cmd(reader, b"QUIT\r\n", Duration::from_secs(2)).await;
    let _ = reader.get_mut().shutdown().await;
}

/// Connects, authenticates, and issues `BODY <id>`, returning the reader positioned at the first
/// body line.
async fn open_nntp_article(
    server: &UsenetServerConfig,
    message_id: &str,
    allow_private: bool,
    timeout: Duration,
) -> Result<ArticleReader, ExternalError> {
    check_no_crlf(message_id, "messageId")?;
    let (mut reader, _) = nntp_connect_and_auth(server, allow_private, timeout).await?;
    let id = if message_id.starts_with('<') {
        message_id.to_owned()
    } else {
        format!("<{message_id}>")
    };
    let cmd = format!("BODY {id}\r\n");
    write_nntp_cmd(&mut reader, cmd.as_bytes(), timeout).await?;
    let status = read_nntp_line(&mut reader, timeout).await?;
    if !status.starts_with(b"222") {
        return Err(ExternalError::bad_gateway(format!(
            "NNTP BODY failed: {}",
            String::from_utf8_lossy(&status)
        )));
    }
    Ok(ArticleReader {
        reader,
        decoder: YencStreamDecoder::new(),
    })
}

/// Reads the `=ybegin`/`=ypart` headers, returning the decoded span once known, without buffering
/// the body. The reader is left positioned at the first data line. For a single-part article that
/// omits `=ypart`, the first data line has already been decoded (so `decoder.decoded_len > 0`) and
/// `seg_end_known` is `false`. Returns `None` when the article terminates before any body data.
async fn read_article_span(
    art: &mut ArticleReader,
    timeout: Duration,
) -> Result<Option<(u64, u64, bool)>, ExternalError> {
    loop {
        let line = read_nntp_line(&mut art.reader, timeout).await?;
        if line == b"." {
            return Ok(None);
        }
        let unstuffed = un_dot_stuff(&line);
        let before = art.decoder.decoded_len;
        art.decoder.feed_line(&unstuffed);
        if art.decoder.saw_part {
            return Ok(Some((art.decoder.begin, art.decoder.end, true)));
        }
        if art.decoder.decoded_len > before {
            // The first data line: a single-part article without `=ypart`.
            return Ok(Some((0, 0, false)));
        }
    }
}

/// An article located by `locate_start_article`, open and ready to stream.
struct LocatedArticle {
    art: ArticleReader,
    seg_start: u64,
    seg_end: u64,
    seg_end_known: bool,
    next_index: usize,
}

/// Opens the article whose decoded span contains `start`, reading only yEnc headers (never the
/// body). Walks monotonically backward from the `start / part_size` estimate when it overshoots,
/// then monotonically forward to the covering article; a part that starts past `start` (a gap) is
/// an incomplete range. Returns `None` when `start` is past the end of the file.
async fn locate_start_article(
    server: &UsenetServerConfig,
    segments: &[NzbSegment],
    start: u64,
    part_size: u64,
    allow_private: bool,
    timeout: Duration,
) -> Result<Option<LocatedArticle>, ExternalError> {
    let len = segments.len();
    if len == 0 {
        return Err(ExternalError::bad_gateway("NZB contained no segments"));
    }
    if len == 1 {
        // A single part needs no seek. The streaming loop itself reads `=ybegin` (and an optional
        // `=ypart`) before the data, so a ypart-less article is decoded without losing its first
        // line. Start with the span unknown; the loop infers it from the headers or the terminator.
        let art =
            open_nntp_article(server, &segments[0].message_id, allow_private, timeout).await?;
        return Ok(Some(LocatedArticle {
            art,
            seg_start: 0,
            seg_end: 0,
            seg_end_known: false,
            next_index: 1,
        }));
    }

    let mut idx = usize::try_from(start / part_size.max(1))
        .unwrap_or(usize::MAX)
        .min(len - 1);
    let mut art =
        open_nntp_article(server, &segments[idx].message_id, allow_private, timeout).await?;
    let mut span = read_article_span(&mut art, timeout)
        .await?
        .ok_or_else(|| ExternalError::bad_gateway("NNTP multipart contains an empty part"))?;
    if !span.2 {
        close_nntp_article(&mut art.reader).await;
        return Err(ExternalError::bad_gateway(
            "NNTP multipart part is missing =ypart",
        ));
    }
    let (mut s, mut e) = (span.0, span.1);

    // Walk backward while this article starts after `start` (the estimate overshot).
    while s > start && idx > 0 {
        close_nntp_article(&mut art.reader).await;
        idx -= 1;
        art = open_nntp_article(server, &segments[idx].message_id, allow_private, timeout).await?;
        span = read_article_span(&mut art, timeout)
            .await?
            .ok_or_else(|| ExternalError::bad_gateway("NNTP multipart contains an empty part"))?;
        if !span.2 {
            close_nntp_article(&mut art.reader).await;
            return Err(ExternalError::bad_gateway(
                "NNTP multipart part is missing =ypart",
            ));
        }
        s = span.0;
        e = span.1;
    }
    if s > start {
        close_nntp_article(&mut art.reader).await;
        return Err(ExternalError::bad_gateway(
            "NNTP range starts before the first part",
        ));
    }

    // Walk forward while this article ends at or before `start`.
    while e <= start {
        close_nntp_article(&mut art.reader).await;
        idx += 1;
        if idx >= len {
            return Ok(None);
        }
        art = open_nntp_article(server, &segments[idx].message_id, allow_private, timeout).await?;
        span = read_article_span(&mut art, timeout)
            .await?
            .ok_or_else(|| ExternalError::bad_gateway("NNTP multipart contains an empty part"))?;
        if !span.2 {
            close_nntp_article(&mut art.reader).await;
            return Err(ExternalError::bad_gateway(
                "NNTP multipart part is missing =ypart",
            ));
        }
        s = span.0;
        e = span.1;
        if s > start {
            close_nntp_article(&mut art.reader).await;
            return Err(ExternalError::bad_gateway(
                "NNTP range falls in a gap between parts",
            ));
        }
    }

    Ok(Some(LocatedArticle {
        art,
        seg_start: s,
        seg_end: e,
        seg_end_known: true,
        next_index: idx + 1,
    }))
}

pub async fn resolve_usenet_candidate(
    cfg: &UsenetConfig,
    candidate: &Candidate,
    allow_private: bool,
    timeout: Duration,
) -> Result<ResolvedUsenet, ExternalError> {
    let timeout_ms = timeout.as_millis().min(u128::from(u64::MAX)) as u64;
    if cfg.bridge.enabled && !cfg.bridge.url.is_empty() {
        let base = cfg.bridge.url.trim_end_matches('/');
        let headers = if cfg.bridge.api_key.is_empty() {
            Vec::new()
        } else {
            vec![
                (
                    "authorization".to_owned(),
                    format!("Bearer {}", cfg.bridge.api_key),
                ),
                ("x-api-key".to_owned(), cfg.bridge.api_key.clone()),
            ]
        };
        if let Ok(res) = http_json(
            &format!("{base}/api/resolve"),
            HttpFetchOptions {
                method: Method::POST,
                headers,
                body: RequestBody::Json(json!({
                    "nzbUrl": candidate.nzb_url,
                    "title": candidate.title,
                })),
                timeout_ms,
                allow_private,
                ..Default::default()
            },
        )
        .await
            && (200..300).contains(&res.status)
            && let Some(url) = res
                .data
                .as_ref()
                .and_then(|d| d.get("url"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        {
            let filename = res
                .data
                .as_ref()
                .and_then(|d| d.get("filename"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{}.mkv", candidate.title));
            let size_bytes = res
                .data
                .as_ref()
                .and_then(|d| d.get("sizeBytes"))
                .and_then(Value::as_u64)
                .filter(|&n| n > 0)
                .unwrap_or(candidate.size_bytes);
            let btype = if cfg.bridge.bridge_type.is_empty() {
                "bridge"
            } else {
                cfg.bridge.bridge_type.as_str()
            };
            return Ok(ResolvedUsenet::Http {
                url: url.to_owned(),
                filename,
                size_bytes,
                provider: format!("usenet-{btype}"),
            });
        }
    }

    let servers: Vec<&UsenetServerConfig> = cfg
        .servers
        .iter()
        .filter(|s| s.enabled && !s.host.is_empty())
        .collect();
    let Some(server) = servers.first().copied() else {
        return Err(ExternalError::bad_request(
            "No Usenet NNTP server or HTTP bridge configured",
        ));
    };

    let nzb_res = http_fetch(
        &candidate.nzb_url,
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            ..Default::default()
        },
    )
    .await?;
    if !(200..300).contains(&nzb_res.status) {
        return Err(ExternalError::bad_gateway(format!(
            "Failed to download NZB (HTTP {})",
            nzb_res.status
        )));
    }
    let files = parse_nzb(&nzb_res.body);
    if files.is_empty() {
        return Err(ExternalError::bad_gateway(
            "NZB contained no downloadable files",
        ));
    }
    let videos: Vec<&NzbFile> = files.iter().filter(|f| is_video_ext(&f.filename)).collect();
    let mut pool: Vec<&NzbFile> = if !videos.is_empty() {
        videos
    } else {
        files.iter().collect()
    };
    pool.sort_by_key(|b| std::cmp::Reverse(b.total_bytes));
    let chosen = (*pool
        .first()
        .ok_or_else(|| ExternalError::bad_gateway("NZB contained no downloadable files"))?)
    .clone();
    let filename = if chosen.filename.is_empty() {
        format!("{}.mkv", candidate.title)
    } else {
        chosen.filename.clone()
    };
    let size_bytes = chosen.total_bytes;
    let label = if server.name.is_empty() {
        &server.host
    } else {
        &server.name
    };

    Ok(ResolvedUsenet::Nntp {
        server: server.clone(),
        file: chosen,
        filename,
        size_bytes,
        provider: format!("nntp:{label}"),
    })
}

/// Reads the true decoded size from `=ybegin size=` and the part size from `=ypart begin/end`
/// using only the first article's header lines (never buffering its body). The NZB `<segment
/// bytes>` values size the posted articles, not the decoded bytes, so framing and seeking must use
/// these instead.
pub async fn nntp_yenc_sizes(
    server: &UsenetServerConfig,
    file: &NzbFile,
    allow_private: bool,
    timeout: Duration,
) -> Result<(u64, u64), ExternalError> {
    let first = file
        .segments
        .first()
        .ok_or_else(|| ExternalError::bad_gateway("NZB contained no segments"))?;
    let mut art = open_nntp_article(server, &first.message_id, allow_private, timeout).await?;
    let span = read_article_span(&mut art, timeout).await?;
    let total_size = art.decoder.total_size;
    let part_size = match span {
        // `=ypart end` is the 1-based last byte, so `end - begin` is the decoded part length.
        Some((begin, end, true)) => end.saturating_sub(begin).max(1),
        // A single-part article without `=ypart`: the part is the whole file.
        Some((_, _, false)) => total_size.max(1),
        // Empty first article: fall through to the encoded sum as the only available size.
        None => 0,
    };
    close_nntp_article(&mut art.reader).await;
    let total_size = if total_size > 0 {
        total_size
    } else {
        // Defensive fallback when a poster omits `=ybegin size=`: still streamable, framed from
        // the encoded sum rather than failing the request outright.
        file.total_bytes
    };
    Ok((total_size, part_size))
}

struct NntpStreamState {
    server: UsenetServerConfig,
    segments: Vec<NzbSegment>,
    allow_private: bool,
    timeout: Duration,
    part_size: u64,
    /// The next byte offset still owed, from `start` upward (0-based, whole-file).
    pos: u64,
    /// Inclusive end of the requested range.
    end: u64,
    /// Index of the next segment to open once the current article finishes.
    next_index: usize,
    /// True once `locate_start_article` has run for this range.
    located: bool,
    /// The open article being streamed, if any.
    art: Option<ArticleReader>,
    /// Decoded span of the open article (whole-file coords); `seg_end` is valid only when
    /// `seg_end_known` is true (a ypart-less single part infers it at the `.` terminator).
    seg_start: u64,
    seg_end: u64,
    seg_end_known: bool,
}

/// Streams the decoded bytes of `[start, end]`. Each article is decoded incrementally and its
/// overlap with the range is emitted in bounded per-line chunks, so memory stays bounded by a
/// single line, not by an article or the whole range. Seeks start at `start / part_size` and
/// correct drift against each article's `=ypart begin`.
pub fn nntp_range_stream(
    server: UsenetServerConfig,
    file: NzbFile,
    start: u64,
    end: u64,
    allow_private: bool,
    timeout: Duration,
    part_size: u64,
) -> impl Stream<Item = Result<Bytes, ExternalError>> + Send {
    let segments = file.segments;
    let state = NntpStreamState {
        server,
        segments,
        allow_private,
        timeout,
        part_size,
        pos: start,
        end,
        next_index: 0,
        located: false,
        art: None,
        seg_start: 0,
        seg_end: 0,
        seg_end_known: false,
    };
    unfold(state, move |mut st| async move {
        loop {
            if !st.located {
                st.located = true;
                match locate_start_article(
                    &st.server,
                    &st.segments,
                    st.pos,
                    st.part_size,
                    st.allow_private,
                    st.timeout,
                )
                .await
                {
                    Ok(Some(loc)) => {
                        st.next_index = loc.next_index;
                        st.seg_start = loc.seg_start;
                        st.seg_end = loc.seg_end;
                        st.seg_end_known = loc.seg_end_known;
                        st.art = Some(loc.art);
                    }
                    Ok(None) => return None,
                    Err(err) => return Some((Err(err), st)),
                }
                continue;
            }

            if st.art.is_none() {
                if st.pos > st.end {
                    return None;
                }
                let seg = st.segments.get(st.next_index).cloned()?;
                match open_nntp_article(&st.server, &seg.message_id, st.allow_private, st.timeout)
                    .await
                {
                    Ok(mut art) => match read_article_span(&mut art, st.timeout).await {
                        Ok(Some((s, e, known))) => {
                            if !known {
                                close_nntp_article(&mut art.reader).await;
                                return Some((
                                    Err(ExternalError::bad_gateway(
                                        "NNTP multipart part is missing =ypart",
                                    )),
                                    st,
                                ));
                            }
                            if e <= st.pos {
                                // Entirely before what is still owed (defensive; ordered parts
                                // never do this).
                                close_nntp_article(&mut art.reader).await;
                                st.next_index += 1;
                                continue;
                            }
                            if s > st.pos {
                                // A hole between the previous part and this one: the range cannot
                                // be filled contiguously.
                                close_nntp_article(&mut art.reader).await;
                                return Some((
                                    Err(ExternalError::bad_gateway(
                                        "NNTP range falls in a gap between parts",
                                    )),
                                    st,
                                ));
                            }
                            st.seg_start = s;
                            st.seg_end = e;
                            st.seg_end_known = known;
                            st.art = Some(art);
                            st.next_index += 1;
                        }
                        Ok(None) => {
                            close_nntp_article(&mut art.reader).await;
                            st.next_index += 1;
                        }
                        Err(err) => {
                            close_nntp_article(&mut art.reader).await;
                            return Some((Err(err), st));
                        }
                    },
                    Err(err) => return Some((Err(err), st)),
                }
                continue;
            }

            // Read one body line and decode it into a bounded chunk.
            let line = {
                let art = st.art.as_mut().expect("art present");
                match read_nntp_line(&mut art.reader, st.timeout).await {
                    Ok(line) => line,
                    Err(err) => {
                        st.art = None;
                        return Some((Err(err), st));
                    }
                }
            };
            if line == b"." {
                let mut art = st.art.take().expect("art present");
                art.decoder.finalize();
                let decoded_len = art.decoder.decoded_len;
                if !st.seg_end_known {
                    st.seg_end = art.decoder.end;
                    st.seg_end_known = true;
                }
                let declared = st.seg_end.saturating_sub(st.seg_start);
                close_nntp_article(&mut art.reader).await;
                if decoded_len < declared {
                    return Some((
                        Err(ExternalError::bad_gateway(
                            "NNTP article is shorter than its yEnc part header declares",
                        )),
                        st,
                    ));
                }
                continue;
            }

            let art = st.art.as_mut().expect("art present");
            let unstuffed = un_dot_stuff(&line);
            let c0 = art.decoder.decoded_len;
            let chunk = art.decoder.feed_line(&unstuffed);
            let c1 = art.decoder.decoded_len;
            if art.decoder.saw_part && !st.seg_end_known {
                st.seg_start = art.decoder.begin;
                st.seg_end = art.decoder.end;
                st.seg_end_known = true;
            }
            if chunk.is_empty() {
                continue;
            }

            // Whole-file span of this chunk is `[seg_start + c0, seg_start + c1)`; emit its
            // overlap with the owed range. The slice indices are in-bounds because
            // `pos <= emit_from <= emit_to <= seg_start + c1`.
            let base = st.seg_start + c0;
            let emit_from = base.max(st.pos);
            let emit_to = (st.seg_start + c1).min(st.end.saturating_add(1));
            if emit_from < emit_to {
                let slice = &chunk[(emit_from - base) as usize..(emit_to - base) as usize];
                st.pos = emit_to;
                if emit_to > st.end {
                    // Range fully delivered: close this article; the next step ends the stream.
                    let mut art = st.art.take().expect("art present");
                    close_nntp_article(&mut art.reader).await;
                }
                return Some((Ok(Bytes::copy_from_slice(slice)), st));
            }
            // The chunk is entirely before the owed offset; keep decoding this article.
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::StreamExt;
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn encode_yenc_test(payload: &[u8], begin_1based: u64, total_size: u64) -> Vec<u8> {
        let mut out = Vec::new();
        let end = begin_1based + payload.len() as u64 - 1;
        out.extend_from_slice(
            format!("=ybegin part=1 line=128 size={total_size} name=test.bin\r\n").as_bytes(),
        );
        out.extend_from_slice(format!("=ypart begin={begin_1based} end={end}\r\n").as_bytes());
        for &b in payload {
            let encoded = b.wrapping_add(42);
            if matches!(encoded, 0x00 | 0x0a | 0x0d | b'=') {
                out.push(b'=');
                out.push(encoded.wrapping_add(64));
            } else {
                out.push(encoded);
            }
        }
        out.extend_from_slice(format!("\r\n=yend size={} part=1\r\n", payload.len()).as_bytes());
        out
    }

    /// A single-part yEnc article that omits `=ypart` entirely (a valid poster behavior).
    fn encode_yenc_single(payload: &[u8], total_size: u64) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(
            format!("=ybegin part=1 line=128 size={total_size} name=test.bin\r\n").as_bytes(),
        );
        for &b in payload {
            let encoded = b.wrapping_add(42);
            if matches!(encoded, 0x00 | 0x0a | 0x0d | b'=') {
                out.push(b'=');
                out.push(encoded.wrapping_add(64));
            } else {
                out.push(encoded);
            }
        }
        out.extend_from_slice(format!("\r\n=yend size={} part=1\r\n", payload.len()).as_bytes());
        out
    }

    #[test]
    fn parse_nzb_extracts_sorted_segments_and_entities() {
        let nzb = r#"<?xml version="1.0" encoding="utf-8"?>
        <nzb>
          <file subject='Movie &amp; More "Movie.2024.par2" yEnc (1/1)'>
            <segments>
              <segment number="1" bytes="500">par2@test</segment>
            </segments>
          </file>
          <file subject='Movie &amp; More &quot;Movie.2024.1080p.mkv&quot; yEnc (1/2)'>
            <segments>
              <segment number="2" bytes="200">seg2@test</segment>
              <segment bytes="100" number="1">seg1@test</segment>
            </segments>
          </file>
        </nzb>"#;

        let files = parse_nzb(nzb);
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].filename, "Movie.2024.par2");
        assert_eq!(
            files[1].subject,
            r#"Movie & More "Movie.2024.1080p.mkv" yEnc (1/2)"#
        );
        assert_eq!(files[1].filename, "Movie.2024.1080p.mkv");
        assert_eq!(files[1].total_bytes, 300);
        assert_eq!(files[1].segments[0].number, 1);
        assert_eq!(files[1].segments[0].message_id, "seg1@test");
        assert_eq!(files[1].segments[1].number, 2);
        assert_eq!(files[1].segments[1].bytes, 200);
    }

    #[test]
    fn yenc_round_trip_with_escapes_and_ypart() {
        let payload: Vec<u8> = vec![0x00, 0x0a, 0x0d, b'=', b'.', 0xff, 0x80, b'A', b'Z'];
        let encoded = encode_yenc_test(&payload, 11, 100);
        let decoded = decode_yenc(&encoded);
        assert_eq!(decoded.bytes, payload);
        assert_eq!(decoded.begin, 10);
        assert_eq!(decoded.end, 19);
        assert_eq!(decoded.total_size, 100);
    }

    #[tokio::test]
    async fn nntp_mock_server_auth_body_and_byte_range() {
        let seg1_data = b"0123456789";
        let seg2_data = b"ABCDEFGHIJ";
        let seg1_yenc = encode_yenc_test(seg1_data, 1, 20);
        let seg2_yenc = encode_yenc_test(seg2_data, 11, 20);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind nntp mock");
        let port = listener.local_addr().expect("addr").port();

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let s1 = seg1_yenc.clone();
                let s2 = seg2_yenc.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    let _ = reader.get_mut().write_all(b"200 Mock NNTP Ready\r\n").await;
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
                        if cmd == "AUTHINFO USER alice" {
                            let _ = reader.get_mut().write_all(b"381 Pass required\r\n").await;
                        } else if cmd == "AUTHINFO PASS secret" {
                            let _ = reader.get_mut().write_all(b"281 Auth ok\r\n").await;
                        } else if cmd == "BODY <seg1@test>" {
                            let _ = reader.get_mut().write_all(b"222 body\r\n").await;
                            // Also inject a dot-stuffed line at start of an ignored header-less body?
                            // Better: send yEnc lines, dot-stuffing any line starting with '.'
                            for raw_l in s1.split(|&b| b == b'\n') {
                                let l = raw_l.strip_suffix(b"\r").unwrap_or(raw_l);
                                if l.starts_with(b".") {
                                    let _ = reader.get_mut().write_all(b".").await;
                                }
                                let _ = reader.get_mut().write_all(l).await;
                                let _ = reader.get_mut().write_all(b"\r\n").await;
                            }
                            let _ = reader.get_mut().write_all(b"..\r\n").await;
                            let _ = reader.get_mut().write_all(b".\r\n").await;
                        } else if cmd == "BODY <seg2@test>" {
                            let _ = reader.get_mut().write_all(b"222 body\r\n").await;
                            for raw_l in s2.split(|&b| b == b'\n') {
                                let l = raw_l.strip_suffix(b"\r").unwrap_or(raw_l);
                                let _ = reader.get_mut().write_all(l).await;
                                let _ = reader.get_mut().write_all(b"\r\n").await;
                            }
                            let _ = reader.get_mut().write_all(b".\r\n").await;
                        } else if cmd == "QUIT" {
                            let _ = reader.get_mut().write_all(b"205 Bye\r\n").await;
                            break;
                        } else {
                            let _ = reader.get_mut().write_all(b"500 Unknown\r\n").await;
                        }
                    }
                });
            }
        });

        let server = UsenetServerConfig {
            id: "u1".to_owned(),
            name: "LocalNNTP".to_owned(),
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port,
            tls: false,
            username: "alice".to_owned(),
            password: "secret".to_owned(),
            connections: 2,
        };

        let tested = tokio::time::timeout(
            TEST_TIMEOUT,
            test_nntp_server(&server, true, Duration::from_secs(3)),
        )
        .await
        .expect("test timeout")
        .expect("test nntp");
        assert!(tested.ok);
        assert!(tested.detail.contains("200 Mock NNTP Ready"));

        let article = tokio::time::timeout(
            TEST_TIMEOUT,
            fetch_nntp_article(&server, "seg1@test", true, Duration::from_secs(3)),
        )
        .await
        .expect("fetch timeout")
        .expect("fetch article");
        // Verify dot-unstuffing preserved trailing "." line after =yend
        assert!(article.ends_with(b"\n."));

        // The NZB <segment bytes> are the *encoded* article sizes (larger than the decoded
        // parts), so they must not frame the stream. The decoded size comes from =ybegin size=.
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: vec![
                NzbSegment {
                    bytes: 400,
                    number: 1,
                    message_id: "seg1@test".to_owned(),
                },
                NzbSegment {
                    bytes: 400,
                    number: 2,
                    message_id: "seg2@test".to_owned(),
                },
            ],
            total_bytes: 800,
        };
        let (total, part_size) = tokio::time::timeout(
            TEST_TIMEOUT,
            nntp_yenc_sizes(&server, &file, true, Duration::from_secs(3)),
        )
        .await
        .expect("sizes timeout")
        .expect("yenc sizes");
        assert_eq!(total, 20, "decoded size comes from =ybegin size=");
        assert_eq!(part_size, 10);

        // Stream a mid-file range; part-based seeking skips ahead without decoding the whole file.
        let stream = nntp_range_stream(
            server.clone(),
            file.clone(),
            6,
            13,
            true,
            Duration::from_secs(3),
            part_size,
        );
        futures_util::pin_mut!(stream);
        let mut slice = Vec::new();
        while let Some(chunk) = stream.next().await {
            slice.extend_from_slice(&chunk.expect("stream chunk"));
        }
        assert_eq!(slice, b"6789ABCD");

        handle.abort();
    }

    #[tokio::test]
    async fn nntp_ssrf_blocks_loopback_when_private_disallowed() {
        let server = UsenetServerConfig {
            id: "u1".to_owned(),
            name: "Loopback".to_owned(),
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port: 119,
            tls: false,
            username: String::new(),
            password: String::new(),
            connections: 1,
        };
        let err = tokio::time::timeout(
            TEST_TIMEOUT,
            test_nntp_server(&server, false, Duration::from_secs(3)),
        )
        .await
        .expect("ssrf timeout")
        .expect_err("loopback should be blocked");
        assert_eq!(err.status, 403);
        assert_eq!(err.code, Some("ERR_SSRF"));
    }

    #[tokio::test]
    async fn resolve_usenet_prefers_http_bridge_then_falls_back_to_nzb() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind http mock");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        let resp = match req.uri().path() {
                            "/bridge/api/resolve" => Response::new(Full::new(Bytes::from(
                                json!({
                                    "url": "http://cdn.test/from-bridge.mkv",
                                    "filename": "from-bridge.mkv",
                                    "sizeBytes": 4242
                                })
                                .to_string(),
                            ))),
                            "/test.nzb" => Response::new(Full::new(Bytes::from(
                                r#"<nzb>
                                    <file subject='"sample.par2"'><segments><segment number="1" bytes="9999">s0</segment></segments></file>
                                    <file subject='"feature.mkv"'><segments><segment number="1" bytes="1234">s1</segment></segments></file>
                                </nzb>"#,
                            ))),
                            _ => Response::new(Full::new(Bytes::new())),
                        };
                        Ok::<_, std::convert::Infallible>(resp)
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let cand = Candidate {
            id: "nzb1".to_owned(),
            kind: "nzb".to_owned(),
            title: "Movie.2024".to_owned(),
            nzb_url: format!("http://127.0.0.1:{port}/test.nzb"),
            ..Default::default()
        };

        let mut cfg = UsenetConfig {
            servers: vec![UsenetServerConfig {
                id: "s1".to_owned(),
                name: "Server1".to_owned(),
                enabled: true,
                host: "127.0.0.1".to_owned(),
                port: 119,
                tls: false,
                username: String::new(),
                password: String::new(),
                connections: 4,
            }],
            bridge: super::super::store::UsenetBridgeConfig {
                enabled: true,
                bridge_type: "nzbdav".to_owned(),
                url: format!("http://127.0.0.1:{port}/bridge"),
                api_key: "bkey".to_owned(),
            },
        };

        let via_bridge = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_usenet_candidate(&cfg, &cand, true, Duration::from_secs(3)),
        )
        .await
        .expect("bridge timeout")
        .expect("bridge resolve");
        match via_bridge {
            ResolvedUsenet::Http { url, provider, .. } => {
                assert_eq!(url, "http://cdn.test/from-bridge.mkv");
                assert_eq!(provider, "usenet-nzbdav");
            }
            ResolvedUsenet::Nntp { .. } => {
                unreachable!("expected bridge http resolution");
            }
        }

        cfg.bridge.enabled = false;
        let via_nntp = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_usenet_candidate(&cfg, &cand, true, Duration::from_secs(3)),
        )
        .await
        .expect("nzb timeout")
        .expect("nzb resolve");
        match via_nntp {
            ResolvedUsenet::Nntp {
                filename,
                size_bytes,
                provider,
                ..
            } => {
                assert_eq!(filename, "feature.mkv");
                assert_eq!(size_bytes, 1234);
                assert_eq!(provider, "nntp:Server1");
            }
            ResolvedUsenet::Http { .. } => {
                unreachable!("expected nntp resolution");
            }
        }

        handle.abort();
    }

    /// Configuration for the loopback NNTP mock used by the streaming tests.
    struct NntpMock {
        /// `(message_id, raw body)` served after `222 body\r\n`. The body must already include the
        /// `\r\n.\r\n` terminator (or omit it when `close_after_body` simulates a truncated/aborted
        /// response).
        articles: Vec<(String, Vec<u8>)>,
        conns: Arc<AtomicUsize>,
        /// Close the socket immediately after writing a body instead of waiting for `QUIT`.
        close_after_body: bool,
        /// Signalled once per handler when its connection finishes.
        done: Option<mpsc::Sender<()>>,
    }

    async fn spawn_nntp_mock(mock: NntpMock) -> u16 {
        let NntpMock {
            articles,
            conns,
            close_after_body,
            done,
        } = mock;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind nntp mock");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                conns.fetch_add(1, Ordering::Relaxed);
                let articles = articles.clone();
                let done = done.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    let _ = reader.get_mut().write_all(b"200 Mock NNTP Ready\r\n").await;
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
                        if cmd == "AUTHINFO USER alice" {
                            let _ = reader.get_mut().write_all(b"381 Pass required\r\n").await;
                        } else if cmd == "AUTHINFO PASS secret" {
                            let _ = reader.get_mut().write_all(b"281 Auth ok\r\n").await;
                        } else if let Some(id) =
                            cmd.strip_prefix("BODY <").and_then(|s| s.strip_suffix('>'))
                        {
                            match articles.iter().find(|(mid, _)| mid == id) {
                                Some((_, body)) => {
                                    let _ = reader.get_mut().write_all(b"222 body\r\n").await;
                                    let _ = reader.get_mut().write_all(body).await;
                                    if close_after_body {
                                        break;
                                    }
                                }
                                None => {
                                    let _ = reader
                                        .get_mut()
                                        .write_all(b"430 no such article\r\n")
                                        .await;
                                }
                            }
                        } else if cmd == "QUIT" {
                            let _ = reader.get_mut().write_all(b"205 Bye\r\n").await;
                            break;
                        } else {
                            let _ = reader.get_mut().write_all(b"500 Unknown\r\n").await;
                        }
                    }
                    if let Some(tx) = done {
                        let _ = tx.send(()).await;
                    }
                });
            }
        });
        port
    }

    fn local_server(port: u16) -> UsenetServerConfig {
        UsenetServerConfig {
            id: "u1".to_owned(),
            name: "LocalNNTP".to_owned(),
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port,
            tls: false,
            username: "alice".to_owned(),
            password: "secret".to_owned(),
            connections: 2,
        }
    }

    /// Collects every item of the range stream into `Vec<Result<Bytes, ExternalError>>`.
    async fn collect_range(
        server: UsenetServerConfig,
        file: NzbFile,
        start: u64,
        end: u64,
        part_size: u64,
    ) -> Vec<Result<Bytes, ExternalError>> {
        let mut stream = Box::pin(nntp_range_stream(
            server,
            file,
            start,
            end,
            true,
            Duration::from_secs(3),
            part_size,
        ));
        let mut out = Vec::new();
        while let Some(item) = stream.as_mut().next().await {
            out.push(item);
        }
        out
    }

    #[test]
    fn decode_yenc_single_part_without_ypart_infers_span() {
        let payload = b"0123456789";
        let encoded = encode_yenc_single(payload, 10);
        let decoded = decode_yenc(&encoded);
        assert_eq!(decoded.bytes, payload);
        assert_eq!(decoded.begin, 0);
        assert_eq!(decoded.end, 10);
        assert_eq!(decoded.total_size, 10);
    }

    #[tokio::test]
    async fn nntp_range_stream_single_part_without_ypart() {
        let payload = b"0123456789abcdefghij";
        let mut body = encode_yenc_single(payload, 20);
        body.extend_from_slice(b".\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles: vec![("seg1".to_owned(), body)],
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: vec![NzbSegment {
                bytes: 400,
                number: 1,
                message_id: "seg1".to_owned(),
            }],
            total_bytes: 400,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 5, 14, 1),
        )
        .await
        .expect("stream timeout");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"56789abcde");
    }

    #[tokio::test]
    async fn nntp_range_stream_seek_skips_parts() {
        let parts: [&[u8]; 4] = [b"0123456789", b"abcdefghij", b"ABCDEFGHIJ", b"KLMNOPQRST"];
        let mut articles = Vec::new();
        for (i, data) in parts.iter().enumerate() {
            let begin = (i * 10 + 1) as u64;
            let mut body = encode_yenc_test(data, begin, 40);
            body.extend_from_slice(b".\r\n");
            articles.push((format!("seg{i}"), body));
        }
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles,
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: (0..4)
                .map(|i| NzbSegment {
                    bytes: 400,
                    number: i + 1,
                    message_id: format!("seg{i}"),
                })
                .collect(),
            total_bytes: 1600,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 25, 28, 10),
        )
        .await
        .expect("stream timeout");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"FGHI");
        // The seek lands directly on part 3 without opening parts 0-2.
        assert_eq!(conns.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn nntp_range_stream_gap_yields_error() {
        // Part 1 spans [0,10), part 2 spans [15,25): bytes 10..14 are missing.
        let mut body1 = encode_yenc_test(b"0123456789", 1, 25);
        body1.extend_from_slice(b".\r\n");
        let mut body2 = encode_yenc_test(b"ABCDEFGHIJ", 16, 25);
        body2.extend_from_slice(b".\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles: vec![("seg0".to_owned(), body1), ("seg1".to_owned(), body2)],
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: (0..2)
                .map(|i| NzbSegment {
                    bytes: 400,
                    number: i + 1,
                    message_id: format!("seg{i}"),
                })
                .collect(),
            total_bytes: 800,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 5, 20, 10),
        )
        .await
        .expect("stream timeout");
        assert_eq!(items.len(), 2, "one chunk then a gap error: {items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"56789");
        let err = items[1].as_ref().expect_err("gap should error");
        assert!(
            err.message.contains("gap"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_short_read_yields_error() {
        // The part header declares 20 bytes, but only 10 are posted.
        let mut body =
            b"=ybegin part=1 line=128 size=20 name=test.bin\r\n=ypart begin=1 end=20\r\n".to_vec();
        for &b in b"0123456789" {
            let encoded = b.wrapping_add(42);
            if matches!(encoded, 0x00 | 0x0a | 0x0d | b'=') {
                body.push(b'=');
                body.push(encoded.wrapping_add(64));
            } else {
                body.push(encoded);
            }
        }
        body.extend_from_slice(b"\r\n=yend size=20 part=1\r\n.\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles: vec![("seg0".to_owned(), body)],
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: vec![NzbSegment {
                bytes: 400,
                number: 1,
                message_id: "seg0".to_owned(),
            }],
            total_bytes: 400,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 0, 19, 20),
        )
        .await
        .expect("stream timeout");
        assert_eq!(
            items.len(),
            2,
            "one chunk then a short-read error: {items:?}"
        );
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"0123456789");
        let err = items[1].as_ref().expect_err("short read should error");
        assert!(
            err.message.contains("shorter"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_body_failure_yields_error() {
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles: Vec::new(), // no matching article -> 430
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: vec![NzbSegment {
                bytes: 10,
                number: 1,
                message_id: "missing".to_owned(),
            }],
            total_bytes: 10,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 0, 9, 10),
        )
        .await
        .expect("stream timeout");
        assert_eq!(items.len(), 1);
        let err = items[0].as_ref().expect_err("BODY failure should error");
        assert!(err.message.contains("BODY"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_remote_eof_yields_error() {
        // The server declares 20 bytes, sends one 10-byte data line, then closes without a
        // terminator: the stream emits the partial chunk, then errors on the truncated read.
        let mut body =
            b"=ybegin part=1 line=128 size=20 name=test.bin\r\n=ypart begin=1 end=20\r\n".to_vec();
        for &b in b"0123456789" {
            let encoded = b.wrapping_add(42);
            if matches!(encoded, 0x00 | 0x0a | 0x0d | b'=') {
                body.push(b'=');
                body.push(encoded.wrapping_add(64));
            } else {
                body.push(encoded);
            }
        }
        body.extend_from_slice(b"\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(NntpMock {
            articles: vec![("seg0".to_owned(), body)],
            conns: Arc::clone(&conns),
            close_after_body: true, // drop the socket instead of waiting for QUIT
            done: None,
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: vec![NzbSegment {
                bytes: 10,
                number: 1,
                message_id: "seg0".to_owned(),
            }],
            total_bytes: 10,
        };
        let items = tokio::time::timeout(
            TEST_TIMEOUT,
            collect_range(local_server(port), file, 0, 19, 20),
        )
        .await
        .expect("stream timeout");
        assert_eq!(items.len(), 2, "one chunk then an EOF error: {items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"0123456789");
        let err = items[1].as_ref().expect_err("EOF should error");
        assert!(
            err.message.contains("closed"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_drop_closes_socket() {
        // Two parts so the range is not satisfied by the first chunk: the first `next()` leaves the
        // first article's socket open, and dropping the stream must close it (no QUIT).
        let mut body0 = encode_yenc_test(b"0123456789", 1, 20);
        body0.extend_from_slice(b".\r\n");
        let mut body1 = encode_yenc_test(b"abcdefghij", 11, 20);
        body1.extend_from_slice(b".\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = mpsc::channel::<()>(1);
        let port = spawn_nntp_mock(NntpMock {
            articles: vec![("seg0".to_owned(), body0), ("seg1".to_owned(), body1)],
            conns: Arc::clone(&conns),
            close_after_body: false,
            done: Some(tx),
        })
        .await;
        let file = NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: (0..2)
                .map(|i| NzbSegment {
                    bytes: 400,
                    number: i + 1,
                    message_id: format!("seg{i}"),
                })
                .collect(),
            total_bytes: 800,
        };
        let mut stream = Box::pin(nntp_range_stream(
            local_server(port),
            file,
            0,
            19,
            true,
            Duration::from_secs(3),
            10,
        ));
        let first = stream
            .as_mut()
            .next()
            .await
            .expect("first item")
            .expect("chunk ok");
        assert_eq!(first.as_ref(), b"0123456789");
        // Drop the stream mid-session without consuming the terminator: the socket must close and
        // the server handler must observe the disconnect.
        drop(stream);
        tokio::time::timeout(TEST_TIMEOUT, rx.recv())
            .await
            .expect("handler did not observe the disconnect in time")
            .expect("handler channel closed");
    }
}
