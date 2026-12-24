//! Usenet NZB parser, yEnc decoder, SSRF-guarded NNTP reader, and HTTP bridge adapter
//! (`src/external/usenet.js`).

use std::io;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{Stream, try_unfold};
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
        let total_bytes = segments
            .iter()
            .fold(0u64, |sum, s| sum.saturating_add(s.bytes));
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

/// `pcrc32=`/`crc32=` on a `=yend` line: 8 hex digits.
fn parse_yenc_crc(line: &[u8], key: &[u8]) -> Option<u32> {
    line.split(|&b| b == b' ' || b == b'\t')
        .find_map(|token| token.strip_prefix(key)?.strip_prefix(b"="))
        .filter(|hex| hex.len() == 8)
        .and_then(|hex| u32::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok())
}

/// CRC-32 (IEEE 802.3), the checksum yEnc puts in `pcrc32`/`crc32`.
fn crc32(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            table[i] = c;
            i += 1;
        }
        table
    };
    !data.iter().fold(!0u32, |c, &b| {
        TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8)
    })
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
fn un_dot_stuff(line: &[u8]) -> &[u8] {
    if line.starts_with(b"..") {
        &line[1..]
    } else {
        line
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
        if line.starts_with(b"=yend ") {
            self.in_body = false;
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

    fn part_header(&mut self, line: &[u8]) -> Result<(), ExternalError> {
        let start = parse_yenc_param(line, b"begin").and_then(|b| b.checked_sub(1));
        let end = parse_yenc_param(line, b"end");
        if let (Some(start), Some(end)) = (start, end)
            && !self.saw_part
            && self.decoded_len == 0
            && start < end
            && end <= self.total_size
        {
            self.saw_part = true;
            self.begin = start;
            self.end = end;
            return Ok(());
        }
        Err(ExternalError::bad_gateway("Invalid yEnc part span"))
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
    tokio::time::timeout(timeout, async {
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "NNTP connection closed",
                ));
            }
            let newline = available.iter().position(|&b| b == b'\n');
            let n = newline.unwrap_or(available.len());
            if n > MAX_NNTP_LINE - line.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "NNTP line exceeds the maximum supported length",
                ));
            }
            line.extend_from_slice(&available[..n]);
            reader.consume(n + usize::from(newline.is_some()));
            if newline.is_some() {
                return Ok(());
            }
        }
    })
    .await
    .map_err(|_| ExternalError::gateway_timeout("NNTP read timed out"))?
    .map_err(|e| ExternalError::bad_gateway(format!("NNTP read failed: {e}")))?;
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
    close_nntp_article(&mut reader).await;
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
    let mut reader = open_nntp_article(server, message_id, allow_private, timeout)
        .await?
        .reader;
    let mut body = Vec::new();
    let mut first = true;
    loop {
        let line = read_nntp_line(&mut reader, timeout).await?;
        if line == b"." {
            break;
        }
        let data = un_dot_stuff(&line);
        if body.len() + usize::from(!first) + data.len() > MAX_USENET_SPAN as usize {
            return Err(ExternalError::bad_gateway(
                "NNTP article exceeds the buffer limit",
            ));
        }
        if !first {
            body.push(b'\n');
        }
        first = false;
        body.extend_from_slice(data);
    }
    close_nntp_article(&mut reader).await;
    Ok(body)
}

/// An open NNTP socket whose `BODY` response is being decoded line by line. The socket is singly
/// owned: dropping `ArticleReader` closes it on error, cancellation, or EOF.
struct ArticleReader {
    reader: BufReader<NntpStream>,
    decoder: YencStreamDecoder,
    /// The decoded bytes of this part until its end (`=yend` or `.`) shows it filled its span
    /// exactly and passed its CRC. yEnc lines carry no offsets, so a missing or duplicated line
    /// would place later lines wrong: the part goes out whole or not at all. Its span is capped
    /// at `MAX_USENET_SPAN`.
    part: Vec<u8>,
    /// The part's end was read; the next `chunk` reports the end of the article.
    ended: bool,
}

/// Best-effort graceful teardown of one article socket; drop still closes it if this is skipped.
async fn close_nntp_article(reader: &mut BufReader<NntpStream>) {
    let limit = Duration::from_secs(2);
    if write_nntp_cmd(reader, b"QUIT\r\n", limit).await.is_ok() {
        drop(tokio::time::timeout(limit, reader.get_mut().shutdown()).await);
    }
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
        part: Vec::new(),
        ended: false,
    })
}

impl ArticleReader {
    /// A single segment can omit `=ypart`. Do not wait for its first data line to answer HEAD.
    async fn headers(&mut self, multipart: bool, timeout: Duration) -> Result<(), ExternalError> {
        loop {
            let line = read_nntp_line(&mut self.reader, timeout).await?;
            if line == b"." {
                return Err(ExternalError::bad_gateway("Missing yEnc header"));
            }
            if line.starts_with(b"=ybegin ") {
                self.decoder.feed_line(&line);
                if self.decoder.total_size == 0 {
                    return Err(ExternalError::bad_gateway("Missing yEnc decoded size"));
                }
                self.decoder.end = self.decoder.total_size;
                break;
            }
        }
        if multipart {
            let line = read_nntp_line(&mut self.reader, timeout).await?;
            if !line.starts_with(b"=ypart ") {
                return Err(ExternalError::bad_gateway(
                    "NNTP multipart part is missing =ypart",
                ));
            }
            self.decoder.part_header(&line)?;
        }
        Ok(())
    }

    async fn chunk(&mut self, timeout: Duration) -> Result<Option<(u64, Bytes)>, ExternalError> {
        loop {
            if self.ended {
                return Ok(None);
            }
            let span = self.decoder.end - self.decoder.begin;
            if span > MAX_USENET_SPAN {
                return Err(ExternalError::bad_gateway(
                    "NNTP part span is over the 8 MiB limit",
                ));
            }
            let line = read_nntp_line(&mut self.reader, timeout).await?;
            let decoder = &mut self.decoder;
            if line == b"." || line.starts_with(b"=yend ") {
                if decoder.decoded_len != span {
                    return Err(ExternalError::bad_gateway(
                        "NNTP article is shorter than its =ypart span",
                    ));
                }
                // `pcrc32` covers this part; a single-part article's `crc32` covers the same bytes.
                let expected = parse_yenc_crc(&line, b"pcrc32").or_else(|| {
                    if decoder.saw_part {
                        None
                    } else {
                        parse_yenc_crc(&line, b"crc32")
                    }
                });
                if expected.is_some_and(|crc| crc != crc32(&self.part)) {
                    return Err(ExternalError::bad_gateway("NNTP part fails its yEnc CRC"));
                }
                self.ended = true;
                if self.part.is_empty() {
                    return Ok(None);
                }
                let part = Bytes::from(std::mem::take(&mut self.part));
                return Ok(Some((decoder.begin, part)));
            }
            if line.starts_with(b"=ypart ") {
                decoder.part_header(&line)?;
                continue;
            }
            if line.starts_with(b"=ybegin ") {
                return Err(ExternalError::bad_gateway("Duplicate yEnc header"));
            }
            let data = decoder.feed_line(un_dot_stuff(&line));
            if decoder.decoded_len > decoder.end - decoder.begin {
                return Err(ExternalError::bad_gateway(
                    "NNTP data exceeds its yEnc span",
                ));
            }
            self.part.extend_from_slice(&data);
        }
    }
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
    art.headers(file.segments.len() > 1, timeout).await?;
    close_nntp_article(&mut art.reader).await;
    Ok((art.decoder.total_size, art.decoder.end - art.decoder.begin))
}

struct NntpStreamState {
    server: UsenetServerConfig,
    segments: Vec<NzbSegment>,
    allow_private: bool,
    timeout: Duration,
    pos: u64,
    end: u64,
    next_index: usize,
    seeking_back: bool,
    art: Option<ArticleReader>,
}

impl NntpStreamState {
    async fn open_next(&mut self) -> Result<ArticleReader, ExternalError> {
        loop {
            let segment = self.segments.get(self.next_index).ok_or_else(|| {
                ExternalError::bad_gateway("NNTP segments end before the requested range")
            })?;
            let mut art = open_nntp_article(
                &self.server,
                &segment.message_id,
                self.allow_private,
                self.timeout,
            )
            .await?;
            art.headers(self.segments.len() > 1, self.timeout).await?;
            if art.decoder.begin > self.pos {
                if self.seeking_back && self.next_index > 0 {
                    self.next_index -= 1;
                    continue;
                }
                return Err(ExternalError::bad_gateway(
                    "NNTP range falls in a gap between parts",
                ));
            }
            // Once we move forward, an overshoot is a gap, never a reason to seek back again.
            self.seeking_back = false;
            self.next_index += 1;
            if art.decoder.end > self.pos {
                return Ok(art);
            }
        }
    }
}

/// Streams the decoded bytes of `[start, end]`. Each article is decoded line by line, and its
/// overlap with the range goes out once the part's end shows it filled its span exactly and
/// passed its CRC, so a short, overlong, gapped or corrupt part sends no bytes. Memory stays
/// bounded by one part (at most `MAX_USENET_SPAN`), not by the whole range. Seeks start at
/// `start / part_size` and correct drift against each article's `=ypart begin`.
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
    let next_index = usize::try_from(start / part_size.max(1))
        .unwrap_or(usize::MAX)
        .min(segments.len().saturating_sub(1));
    let state = NntpStreamState {
        server,
        segments,
        allow_private,
        timeout,
        pos: start,
        end,
        next_index,
        seeking_back: true,
        art: None,
    };
    // `try_unfold` drops the socket and terminates on the first error, even if polled again.
    try_unfold(state, |mut st| async move {
        while st.pos <= st.end {
            let mut art = match st.art.take() {
                Some(art) => art,
                None => st.open_next().await?,
            };
            while let Some((base, data)) = art.chunk(st.timeout).await? {
                if base > st.pos {
                    return Err(ExternalError::bad_gateway(
                        "NNTP range falls in a gap between parts",
                    ));
                }
                let from = st.pos - base;
                if from >= data.len() as u64 {
                    continue;
                }
                let len = (data.len() as u64 - from).min(st.end.saturating_add(1) - st.pos);
                if len == 0 {
                    return Err(ExternalError::bad_gateway("Invalid NNTP range end"));
                }
                let chunk = data.slice(from as usize..(from + len) as usize);
                st.pos += len;
                if st.pos <= st.end {
                    st.art = Some(art);
                } else {
                    close_nntp_article(&mut art.reader).await;
                }
                return Ok(Some((chunk, st)));
            }
            close_nntp_article(&mut art.reader).await;
        }
        Ok(None)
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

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

    /// Serves `(message_id, body)` articles; each body must end with the `.\r\n` terminator. An
    /// unknown id answers `430`. `conns` counts accepted connections.
    async fn spawn_nntp_mock(articles: Vec<(String, Vec<u8>)>, conns: Arc<AtomicUsize>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind nntp mock");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                conns.fetch_add(1, Ordering::Relaxed);
                let articles = articles.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    if reader
                        .get_mut()
                        .write_all(b"200 Mock NNTP Ready\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let mut line = String::new();
                    loop {
                        line.clear();
                        match reader.read_line(&mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let cmd = line.trim_end();
                        let (reply, close): (Vec<&[u8]>, bool) = if cmd == "AUTHINFO USER alice" {
                            (vec![b"381 Pass required\r\n".as_slice()], false)
                        } else if cmd == "AUTHINFO PASS secret" {
                            (vec![b"281 Auth ok\r\n".as_slice()], false)
                        } else if let Some(id) =
                            cmd.strip_prefix("BODY <").and_then(|s| s.strip_suffix('>'))
                        {
                            match articles.iter().find(|(mid, _)| mid == id) {
                                Some((_, body)) => {
                                    (vec![b"222 body\r\n".as_slice(), body.as_slice()], false)
                                }
                                None => (vec![b"430 no such article\r\n".as_slice()], false),
                            }
                        } else if cmd == "QUIT" {
                            (vec![b"205 Bye\r\n".as_slice()], true)
                        } else {
                            (vec![b"500 Unknown\r\n".as_slice()], false)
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

    /// One NZB file whose segment `i` has message id `seg{i}`.
    fn nzb_file(parts: usize) -> NzbFile {
        NzbFile {
            subject: "test".to_owned(),
            filename: "test.mkv".to_owned(),
            segments: (0..parts)
                .map(|i| NzbSegment {
                    bytes: 400,
                    number: i as u32 + 1,
                    message_id: format!("seg{i}"),
                })
                .collect(),
            total_bytes: 400 * parts as u64,
        }
    }

    /// `(message_id, body)` for a yEnc part with a 1-based `begin`, terminator included.
    fn article(id: usize, payload: &[u8], begin_1based: u64, total: u64) -> (String, Vec<u8>) {
        let mut body = encode_yenc_test(payload, begin_1based, total);
        body.extend_from_slice(b".\r\n");
        (format!("seg{id}"), body)
    }

    /// Collects every item of the range stream. The timeout turns a stream that never ends into a
    /// test failure instead of a hang.
    async fn collect_range(
        port: u16,
        file: NzbFile,
        start: u64,
        end: u64,
        part_size: u64,
    ) -> Vec<Result<Bytes, ExternalError>> {
        let stream = nntp_range_stream(
            local_server(port),
            file,
            start,
            end,
            true,
            Duration::from_secs(3),
            part_size,
        );
        tokio::time::timeout(TEST_TIMEOUT, stream.collect::<Vec<_>>())
            .await
            .expect("the range stream must end")
    }

    /// Four contiguous 10-byte parts: `[0,10) [10,20) [20,30) [30,40)`.
    fn four_parts() -> Vec<(String, Vec<u8>)> {
        let parts: [&[u8]; 4] = [b"0123456789", b"abcdefghij", b"ABCDEFGHIJ", b"KLMNOPQRST"];
        parts
            .iter()
            .enumerate()
            .map(|(i, data)| article(i, data, (i * 10 + 1) as u64, 40))
            .collect()
    }

    #[test]
    fn decode_yenc_single_part_without_ypart_infers_span() {
        let payload = b"0123456789";
        let decoded = decode_yenc(&encode_yenc_single(payload, 10));
        assert_eq!(decoded.bytes, payload);
        assert_eq!(
            (decoded.begin, decoded.end, decoded.total_size),
            (0, 10, 10)
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_single_part_without_ypart() {
        let mut body = encode_yenc_single(b"0123456789abcdefghij", 20);
        body.extend_from_slice(b".\r\n");
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], conns).await;
        let items = collect_range(port, nzb_file(1), 5, 14, 1).await;
        assert_eq!(items.len(), 1, "{items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"56789abcde");
    }

    #[tokio::test]
    async fn nntp_range_stream_seek_skips_parts() {
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(four_parts(), Arc::clone(&conns)).await;
        let items = collect_range(port, nzb_file(4), 25, 28, 10).await;
        assert_eq!(items.len(), 1, "{items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"FGHI");
        // The seek lands directly on part 3 without opening parts 0-2.
        assert_eq!(conns.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn nntp_range_stream_overshot_seek_steps_back_once_and_continues() {
        // A part-size estimate of 5 points `start=25` at index 5 (clamped to 3, which begins at
        // 30). The stream steps back to part 2 and then reads forward through part 3.
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(four_parts(), Arc::clone(&conns)).await;
        let items = collect_range(port, nzb_file(4), 25, 33, 5).await;
        let body: Vec<u8> = items
            .iter()
            .flat_map(|item| item.as_ref().expect("chunk ok").to_vec())
            .collect();
        assert_eq!(body, b"FGHIJKLMN");
        assert_eq!(conns.load(Ordering::Relaxed), 3, "parts 3, 2, then 3");
    }

    #[tokio::test]
    async fn nntp_range_stream_gap_yields_error() {
        // Part 1 spans [0,10), part 2 spans [15,25): bytes 10..14 are missing.
        let articles = vec![
            article(0, b"0123456789", 1, 25),
            article(1, b"ABCDEFGHIJ", 16, 25),
        ];
        let port = spawn_nntp_mock(articles, Arc::new(AtomicUsize::new(0))).await;
        let items = collect_range(port, nzb_file(2), 5, 20, 10).await;
        assert_eq!(items.len(), 2, "one chunk then a gap error: {items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"56789");
        let err = items[1].as_ref().expect_err("gap should error");
        assert!(err.message.contains("gap"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_gap_before_the_first_part_yields_error() {
        // The only part spans [10,20); bytes 5..9 do not exist and must not be filled from 10..
        let port = spawn_nntp_mock(
            vec![article(0, b"ABCDEFGHIJ", 11, 20)],
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let items = collect_range(port, nzb_file(1), 5, 14, 10).await;
        assert_eq!(
            items.len(),
            1,
            "no shifted bytes before the error: {items:?}"
        );
        let err = items[0].as_ref().expect_err("gap should error");
        assert!(err.message.contains("gap"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_short_part_yields_error() {
        // The part header declares 20 bytes, but only 10 are posted.
        let mut body =
            b"=ybegin part=1 line=128 size=20 name=test.bin\r\n=ypart begin=1 end=20\r\n".to_vec();
        body.extend(b"0123456789".iter().map(|b| b + 42));
        body.extend_from_slice(b"\r\n=yend size=20 part=1\r\n.\r\n");
        let port = spawn_nntp_mock(
            vec![("seg0".to_owned(), body)],
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let items = collect_range(port, nzb_file(1), 0, 19, 20).await;
        assert_eq!(items.len(), 1, "a span error, not a panic: {items:?}");
        let err = items[0].as_ref().expect_err("short part should error");
        assert!(err.message.contains("span"), "unexpected: {}", err.message);
    }

    /// One 40-byte part posted as the 10-byte lines of `lines`, so a test can drop a line.
    fn part_of_lines(lines: &[&[u8; 10]]) -> Vec<u8> {
        let mut body =
            b"=ybegin part=1 line=10 size=40 name=test.bin\r\n=ypart begin=1 end=40\r\n".to_vec();
        for line in lines {
            body.extend(line.iter().map(|b| b + 42));
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(b"=yend size=40 part=1\r\n.\r\n");
        body
    }

    #[tokio::test]
    async fn nntp_range_stream_short_part_of_several_lines_sends_no_bytes() {
        let body = part_of_lines(&[b"0123456789", b"abcdefghij"]);
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 39, 40).await;
        assert_eq!(items.len(), 1, "only the span error: {items:?}");
        let err = items[0].as_ref().expect_err("short part should error");
        assert!(err.message.contains("span"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_part_missing_a_middle_line_sends_no_shifted_bytes() {
        // Line 2 is missing: yEnc lines carry no offsets, so lines 3 and 4 would land 10 bytes early.
        let body = part_of_lines(&[b"0123456789", b"ABCDEFGHIJ", b"KLMNOPQRST"]);
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 39, 40).await;
        assert_eq!(items.len(), 1, "only the span error: {items:?}");
        let err = items[0].as_ref().expect_err("short part should error");
        assert!(err.message.contains("span"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_complete_part_of_several_lines_sends_every_byte() {
        let body = part_of_lines(&[b"0123456789", b"abcdefghij", b"ABCDEFGHIJ", b"KLMNOPQRST"]);
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 5, 34, 40).await;
        let bytes: Vec<u8> = items
            .iter()
            .flat_map(|item| item.as_ref().expect("chunk ok").to_vec())
            .collect();
        assert_eq!(bytes, b"56789abcdefghijABCDEFGHIJKLMNO");
    }

    #[tokio::test]
    async fn nntp_range_stream_part_with_a_duplicated_line_sends_no_bytes() {
        // Line 2 is posted twice: the part reaches its 40-byte span one line early, with line 2
        // where line 3 belongs. Only the part's end shows that it ran over.
        let body = part_of_lines(&[
            b"0123456789",
            b"abcdefghij",
            b"abcdefghij",
            b"ABCDEFGHIJ",
            b"KLMNOPQRST",
        ]);
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 39, 40).await;
        assert_eq!(items.len(), 1, "only the overrun error: {items:?}");
        let err = items[0]
            .as_ref()
            .expect_err("an overlong part should error");
        assert!(
            err.message.contains("exceeds"),
            "unexpected: {}",
            err.message
        );
    }

    /// `part_of_lines`, with the part's CRC32 on its `=yend` line.
    fn part_of_lines_with_pcrc32(lines: &[&[u8; 10]], pcrc32: &str) -> Vec<u8> {
        let mut body = part_of_lines(lines);
        body.truncate(body.len() - b"=yend size=40 part=1\r\n.\r\n".len());
        body.extend_from_slice(format!("=yend size=40 part=1 pcrc32={pcrc32}\r\n.\r\n").as_bytes());
        body
    }

    /// CRC32 of `0123456789abcdefghijABCDEFGHIJKLMNOPQRST`.
    const GOOD_PCRC32: &str = "6690472f";

    #[tokio::test]
    async fn nntp_range_stream_overlong_part_fails_before_its_end_arrives() {
        // A 10-byte span, then data lines that never end: the server sends no `=yend` and no `.`
        // and keeps the socket open. The reader must refuse at the first byte past the span, or
        // a hostile server could grow the held part without limit until the read timeout.
        let mut body =
            b"=ybegin part=1 line=10 size=10 name=test.bin\r\n=ypart begin=1 end=10\r\n".to_vec();
        for line in [b"0123456789", b"abcdefghij", b"ABCDEFGHIJ"] {
            body.extend(line.iter().map(|b| b + 42));
            body.extend_from_slice(b"\r\n");
        }
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 9, 10).await;
        assert_eq!(items.len(), 1, "only the overlong error: {items:?}");
        let err = items[0]
            .as_ref()
            .expect_err("an overlong part should error");
        assert!(
            err.message.contains("exceeds"),
            "unexpected: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_part_failing_its_pcrc32_sends_no_bytes() {
        // Line 2 is posted twice and line 4 is missing: the length matches the span, so only the
        // part's CRC shows the bytes are wrong.
        let body = part_of_lines_with_pcrc32(
            &[b"0123456789", b"abcdefghij", b"abcdefghij", b"ABCDEFGHIJ"],
            GOOD_PCRC32,
        );
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 39, 40).await;
        assert_eq!(items.len(), 1, "only the CRC error: {items:?}");
        let err = items[0]
            .as_ref()
            .expect_err("a part failing its CRC should error");
        assert!(err.message.contains("CRC"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_part_passing_its_pcrc32_sends_every_byte() {
        let body = part_of_lines_with_pcrc32(
            &[b"0123456789", b"abcdefghij", b"ABCDEFGHIJ", b"KLMNOPQRST"],
            &GOOD_PCRC32.to_uppercase(),
        );
        let port = spawn_nntp_mock(vec![("seg0".to_owned(), body)], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 39, 40).await;
        let bytes: Vec<u8> = items
            .iter()
            .flat_map(|item| item.as_ref().expect("chunk ok").to_vec())
            .collect();
        assert_eq!(bytes, b"0123456789abcdefghijABCDEFGHIJKLMNOPQRST");
    }

    #[tokio::test]
    async fn nntp_range_stream_refuses_a_part_span_over_the_limit() {
        let end = MAX_USENET_SPAN + 1;
        let body = format!(
            "=ybegin part=1 line=128 size={end} name=test.bin\r\n=ypart begin=1 end={end}\r\nZZ\r\n.\r\n"
        );
        let port =
            spawn_nntp_mock(vec![("seg0".to_owned(), body.into_bytes())], Arc::default()).await;
        let items = collect_range(port, nzb_file(1), 0, 9, end).await;
        assert_eq!(items.len(), 1, "only the limit error: {items:?}");
        let err = items[0]
            .as_ref()
            .expect_err("an oversized part should error");
        assert!(err.message.contains("limit"), "unexpected: {}", err.message);
    }

    #[tokio::test]
    async fn nntp_range_stream_segments_ending_early_yield_error() {
        // The file declares 20 bytes, but the NZB lists only the part for [0,10).
        let port = spawn_nntp_mock(
            vec![article(0, b"0123456789", 1, 20)],
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let items = collect_range(port, nzb_file(1), 0, 19, 10).await;
        assert_eq!(items.len(), 2, "one chunk then an error: {items:?}");
        assert_eq!(items[0].as_ref().expect("chunk ok").as_ref(), b"0123456789");
        let err = items[1].as_ref().expect_err("a short file should error");
        assert!(
            err.message.contains("end before"),
            "unexpected: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_range_stream_body_failure_ends_the_stream() {
        let conns = Arc::new(AtomicUsize::new(0));
        let port = spawn_nntp_mock(Vec::new(), Arc::clone(&conns)).await;
        let items = collect_range(port, nzb_file(1), 0, 9, 10).await;
        assert_eq!(items.len(), 1, "one error, then the stream ends: {items:?}");
        let err = items[0].as_ref().expect_err("BODY failure should error");
        assert!(err.message.contains("BODY"), "unexpected: {}", err.message);
        assert_eq!(
            conns.load(Ordering::Relaxed),
            1,
            "no refetch after the error"
        );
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
}

#[cfg(test)]
mod bounded_stream_tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::StreamExt;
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
                    let _ = reader
                        .get_mut()
                        .write_all(b"200 Mock NNTP Ready\r\n")
                        .await
                        .ok();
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
                            let _ = reader
                                .get_mut()
                                .write_all(b"381 Pass required\r\n")
                                .await
                                .ok();
                        } else if cmd == "AUTHINFO PASS secret" {
                            let _ = reader.get_mut().write_all(b"281 Auth ok\r\n").await.ok();
                        } else if let Some(id) =
                            cmd.strip_prefix("BODY <").and_then(|s| s.strip_suffix('>'))
                        {
                            match articles.iter().find(|(mid, _)| mid == id) {
                                Some((_, body)) => {
                                    let _ = reader.get_mut().write_all(b"222 body\r\n").await.ok();
                                    let _ = reader.get_mut().write_all(body).await.ok();
                                    if close_after_body {
                                        break;
                                    }
                                }
                                None => {
                                    if reader
                                        .get_mut()
                                        .write_all(b"430 no such article\r\n")
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                            }
                        } else if cmd == "QUIT" {
                            let _ = reader.get_mut().write_all(b"205 Bye\r\n").await.ok();
                            break;
                        } else {
                            let _ = reader.get_mut().write_all(b"500 Unknown\r\n").await.ok();
                        }
                    }
                    if let Some(tx) = done {
                        let _ = tx.send(()).await.ok();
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
        let mut stream = std::pin::pin!(nntp_range_stream(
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
        // The part stays held until its span is complete, so no partial bytes go out.
        assert_eq!(items.len(), 1, "only a short-read error: {items:?}");
        let err = items[0].as_ref().expect_err("short read should error");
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
        // terminator: the held partial part never goes out, and the stream errors on the read.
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
        assert_eq!(items.len(), 1, "only an EOF error: {items:?}");
        let err = items[0].as_ref().expect_err("EOF should error");
        assert!(
            err.message.contains("closed"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn nntp_terminal_errors_and_success_release_the_socket() {
        let mut long = b"=ybegin size=10 name=test\r\n".to_vec();
        long.resize(long.len() + MAX_NNTP_LINE + 1, b'X');
        long.extend_from_slice(b"\r\n.\r\n");
        let bad_span = b"=ybegin size=10 name=test\r\n=ypart begin=18446744073709551615 end=18446744073709551615\r\nXX\r\n.\r\n".to_vec();
        let mut short = encode_yenc_single(b"01234", 10);
        short.extend_from_slice(b".\r\n");
        let mut good = encode_yenc_single(b"0123456789", 10);
        good.extend_from_slice(b".\r\n");
        for (body, expected) in [
            (long, "maximum"),
            (bad_span, "span"),
            (short, "shorter"),
            (good, ""),
        ] {
            let (tx, mut rx) = mpsc::channel(1);
            let conns = Arc::new(AtomicUsize::new(0));
            let port = spawn_nntp_mock(NntpMock {
                articles: vec![("part".to_owned(), body)],
                conns: conns.clone(),
                close_after_body: false,
                done: Some(tx),
            })
            .await;
            let file = NzbFile {
                subject: "test".to_owned(),
                filename: "test.mkv".to_owned(),
                segments: vec![NzbSegment {
                    bytes: 100,
                    number: 1,
                    message_id: "part".to_owned(),
                }],
                total_bytes: 100,
            };
            let items = tokio::time::timeout(
                TEST_TIMEOUT,
                collect_range(local_server(port), file, 0, 9, 10),
            )
            .await
            .expect("terminal result");
            if expected.is_empty() {
                assert_eq!(items, vec![Ok(Bytes::from_static(b"0123456789"))]);
            } else {
                let error = items
                    .last()
                    .expect("item")
                    .as_ref()
                    .expect_err("terminal error");
                assert!(error.message.contains(expected), "{error:?}");
            }
            tokio::time::timeout(TEST_TIMEOUT, rx.recv())
                .await
                .expect("socket not released")
                .expect("handler");
            assert_eq!(conns.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn nntp_range_stream_drop_closes_socket() {
        // Two parts so the range is not satisfied by the first chunk: the first `next()` leaves the
        // first article's socket open, and dropping the stream must close it (no QUIT).
        // The first part goes out whole at its `=yend`, before the article's `.` and before the
        // second article is asked for.
        let body0 = encode_yenc_test(b"0123456789", 1, 20);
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
        let first = tokio::time::timeout(TEST_TIMEOUT, stream.as_mut().next())
            .await
            .expect("first bytes must arrive before BODY finishes")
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
