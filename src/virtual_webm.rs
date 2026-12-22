//! Zero-ffmpeg Virtual Interleaved WebM/Matroska HTTP Range Muxer (`src/virtual-webm.js`).
//!
//! Combines separate video-only WebM (VP9 720p-4K) and audio-only WebM (Opus) into one
//! seekable Matroska/WebM HTTP byte stream with:
//! - Up-front `SeekHead`, `Info`, `Tracks` (video track 1, audio track 2), optional native
//!   Matroska `Chapters`, and `Cues` (auto-parsed from EBML when `index_end == 0`)
//! - Interleaved cluster layout (audio before video at equal timestamps)
//! - 8 MiB partial-range cap (`MAX_VIDEO_SPAN`) for `206 Partial Content`, full stream (`200 OK`)
//!   for non-Range requests, and exact `HEAD` sizing
//! - 64-cluster deduplicated patched audio cache and 12-cluster / 48 MiB deduplicated video cache
//! - Per-session SSRF-guarded HTTP/1.1 keep-alive connection pool with 60s guarded DNS cache and
//!   immediate upstream cancellation on downstream drop (rapid seeking)
//! - PiP-resilient upstream reads: exponential backoff retries, immediate mid-slice exact
//!   byte-offset resume on dropped connections, and single-flight URL refresh on `401/403/404/410`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body as _, Frame, Incoming};
use hyper::client::conn::http1;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request};
use hyper_rustls::{
    ConfigBuilderExt, DefaultServerNameResolver, MaybeHttpsStream, ResolveServerName,
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize, Serializer};
use tokio::net::TcpStream;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio_rustls::TlsConnector;
use url::Url;

use crate::external::http_client::{DEFAULT_UA, is_redirect_code};
use crate::external::proxy::{ProxyBody, StreamProxyResponse};
use crate::ssrf::{SsrfError, check_url_host, refused_ip, resolve_guarded};

const ID_EBML: u32 = 0x1a45_dfa3;
const ID_SEGMENT: u32 = 0x1853_8067;
const ID_SEEK_HEAD: u32 = 0x114d_9b74;
const ID_SEEK: u32 = 0x4dbb;
const ID_SEEK_ID: u32 = 0x53ab;
const ID_SEEK_POS: u32 = 0x53ac;
const ID_INFO: u32 = 0x1549_a966;
const ID_TRACKS: u32 = 0x1654_ae6b;
const ID_TRACK_ENTRY: u32 = 0xae;
const ID_TRACK_NUMBER: u32 = 0xd7;
const ID_TRACK_UID: u32 = 0x73c5;
const ID_CUES: u32 = 0x1c53_bb6b;
const ID_CUE_POINT: u32 = 0xbb;
const ID_CUE_TIME: u32 = 0xb3;
const ID_CUE_TRACK_POS: u32 = 0xb7;
const ID_CUE_TRACK: u32 = 0xf7;
const ID_CUE_CLUSTER_POS: u32 = 0xf1;
const ID_CHAPTERS: u32 = 0x1043_a770;
const ID_EDITION_ENTRY: u32 = 0x45b9;
const ID_CHAPTER_ATOM: u32 = 0xb6;
const ID_CHAPTER_UID: u32 = 0x73c4;
const ID_CHAPTER_TIME_START: u32 = 0x91;
const ID_CHAPTER_TIME_END: u32 = 0x92;
const ID_CHAPTER_DISPLAY: u32 = 0x80;
const ID_CHAP_STRING: u32 = 0x85;
const ID_CHAP_LANG: u32 = 0x437c;
const ID_CLUSTER: u32 = 0x1f43_b675;
const ID_BLOCK_GROUP: u32 = 0xa0;
const ID_BLOCK: u32 = 0xa1;
const ID_SIMPLE_BLOCK: u32 = 0xa3;

pub const MAX_VIDEO_SPAN: u64 = 8 * 1024 * 1024;
pub const AUDIO_CLUSTER_CACHE_MAX: usize = 64;
const VIDEO_CLUSTER_CACHE_MAX: usize = 12;
const VIDEO_CLUSTER_CACHE_MAX_BYTES: usize = 48 * 1024 * 1024;
const VIDEO_CLUSTER_SEG_CAP: u64 = 16 * 1024 * 1024;
const PREFETCH_AHEAD_CLUSTERS: usize = 3;
const AUDIO_LEAD_SKEW_MS: u64 = 500;
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_RETRY_DELAYS_MS: &[u64] = &[150, 450, 1000];
const HEADER_PROBE_END: u64 = 65_535;
const POOL_MAX_IDLE_PER_HOST: usize = 6;
const POOL_IDLE_TTL: Duration = Duration::from_secs(90);
const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
const DNS_CACHE_MAX: usize = 64;
const MAX_REDIRECTS: u8 = 6;

static POOL_TLS_CONFIG: LazyLock<Arc<tokio_rustls::rustls::ClientConfig>> = LazyLock::new(|| {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    Arc::new(
        tokio_rustls::rustls::ClientConfig::builder()
            .with_webpki_roots()
            .with_no_client_auth(),
    )
});

fn is_refresh_status(status: u16) -> bool {
    matches!(status, 401 | 403 | 404 | 410)
}

fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

/// The status for a range whose upstream fails before its first byte: the upstream's error status
/// when the failure carries one (a [`VirtualWebmError`] inside the `io::Error`), else 502.
fn failed_range_status(err: &io::Error) -> u16 {
    err.get_ref()
        .and_then(|inner| inner.downcast_ref::<VirtualWebmError>())
        .map(|inner| inner.status)
        .filter(|status| (400..=599).contains(status))
        .unwrap_or(502)
}

fn serialize_js_num<S: Serializer>(val: &f64, s: S) -> Result<S::Ok, S::Error> {
    if val.is_finite() && val.fract() == 0.0 && val.abs() <= 9_007_199_254_740_991.0 {
        s.serialize_i64(*val as i64)
    } else {
        s.serialize_f64(*val)
    }
}

fn serialize_opt_js_num<S: Serializer>(val: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
    match val {
        Some(v) => serialize_js_num(v, s),
        None => s.serialize_none(),
    }
}

/// A chapter marker embedded into the virtual Matroska container and returned in watch metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Chapter {
    pub title: String,
    #[serde(serialize_with = "serialize_js_num")]
    pub start_sec: f64,
    #[serde(default, serialize_with = "serialize_opt_js_num")]
    pub end_sec: Option<f64>,
}

/// Error returned while initializing or refreshing a [`VirtualWebmSession`].
#[derive(Debug, Clone)]
pub struct VirtualWebmError {
    pub status: u16,
    pub message: String,
}

impl VirtualWebmError {
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

impl fmt::Display for VirtualWebmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for VirtualWebmError {}

/// Fresh video/audio URLs returned by the session's `on_refresh` callback.
#[derive(Debug, Clone, Default)]
pub struct RefreshedUrls {
    pub video_url: Option<String>,
    pub audio_url: Option<String>,
}

/// Async callback invoked (single-flight) when upstream answers `401/403/404/410`.
pub type RefreshUrlsFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<RefreshedUrls, VirtualWebmError>> + Send + Sync>;

/// Read an EBML element ID (1..=4 bytes) at `pos`, returning `(id, byte_len)`.
pub fn read_ebml_id(buf: &[u8], pos: usize) -> Option<(u32, usize)> {
    let first = *buf.get(pos)?;
    if first == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 4 && (first & mask) == 0 {
        len += 1;
        mask >>= 1;
    }
    if len > 4 || pos + len > buf.len() {
        return None;
    }
    let mut id = 0u32;
    for &b in &buf[pos..pos + len] {
        id = (id << 8) | u32::from(b);
    }
    Some((id, len))
}

/// Read an EBML VINT data size (1..=8 bytes) at `pos`, returning `(size, byte_len)`.
/// `None` size represents EBML's unknown/all-ones size (`-1` in JS).
pub fn read_ebml_size(buf: &[u8], pos: usize) -> Option<(Option<u64>, usize)> {
    let first = *buf.get(pos)?;
    if first == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 8 && (first & mask) == 0 {
        len += 1;
        mask >>= 1;
    }
    if len > 8 || pos + len > buf.len() {
        return None;
    }
    let lead = first & (mask - 1);
    let mut value = u64::from(lead);
    let mut all_ones = lead == (mask - 1);
    for &b in &buf[pos + 1..pos + len] {
        if b != 0xff {
            all_ones = false;
        }
        value = (value << 8) | u64::from(b);
    }
    Some((if all_ones { None } else { Some(value) }, len))
}

pub fn encode_id(id: u32) -> Vec<u8> {
    if id <= 0xff {
        vec![id as u8]
    } else if id <= 0xffff {
        vec![((id >> 8) & 0xff) as u8, (id & 0xff) as u8]
    } else if id <= 0xff_ffff {
        vec![
            ((id >> 16) & 0xff) as u8,
            ((id >> 8) & 0xff) as u8,
            (id & 0xff) as u8,
        ]
    } else {
        vec![
            ((id >> 24) & 0xff) as u8,
            ((id >> 16) & 0xff) as u8,
            ((id >> 8) & 0xff) as u8,
            (id & 0xff) as u8,
        ]
    }
}

pub fn encode_vint_size(value: u64, fixed_len: Option<usize>) -> Vec<u8> {
    let mut len = fixed_len.unwrap_or(1).clamp(1, 8);
    if fixed_len.is_none() {
        while len < 8 && value >= (1u64 << (7 * len)) - 1 {
            len += 1;
        }
    }
    let mut out = vec![0u8; len];
    let mut v = value;
    for b in out.iter_mut().rev() {
        *b = (v & 0xff) as u8;
        v >>= 8;
    }
    out[0] |= 0x80u8 >> (len - 1);
    out
}

pub fn encode_uint(value: u64) -> Vec<u8> {
    if value == 0 {
        return vec![0];
    }
    let mut bytes = Vec::with_capacity(8);
    let mut v = value;
    while v > 0 {
        bytes.push((v & 0xff) as u8);
        v >>= 8;
    }
    bytes.reverse();
    bytes
}

fn read_uint(buf: &[u8], start: usize, end: usize) -> u64 {
    let mut v = 0u64;
    for &b in &buf[start..end] {
        v = v.wrapping_shl(8) | u64::from(b);
    }
    v
}

fn make_elem(id: u32, payload: &[u8], fixed_size_len: Option<usize>) -> Vec<u8> {
    let id_bytes = encode_id(id);
    let sz_bytes = encode_vint_size(payload.len() as u64, fixed_size_len);
    let mut out = Vec::with_capacity(id_bytes.len() + sz_bytes.len() + payload.len());
    out.extend_from_slice(&id_bytes);
    out.extend_from_slice(&sz_bytes);
    out.extend_from_slice(payload);
    out
}

struct ChildElem {
    id: u32,
    start: usize,
    data_start: usize,
    data_end: usize,
    total_end: usize,
}

fn iter_children(buf: &[u8], start: usize, end: usize) -> Vec<ChildElem> {
    let mut out = Vec::new();
    let mut pos = start;
    while pos < end {
        let Some((id, id_len)) = read_ebml_id(buf, pos) else {
            break;
        };
        let Some((Some(sz), sz_len)) = read_ebml_size(buf, pos + id_len) else {
            break;
        };
        let data_start = pos + id_len + sz_len;
        let data_end = end.min(data_start.saturating_add(sz as usize));
        out.push(ChildElem {
            id,
            start: pos,
            data_start,
            data_end,
            total_end: data_end,
        });
        pos = data_end;
    }
    out
}

fn extract_cue_pos(cues_payload: &[u8], start: usize, end: usize) -> Option<u64> {
    for tp in iter_children(cues_payload, start, end) {
        if tp.id == ID_CUE_CLUSTER_POS {
            return Some(read_uint(cues_payload, tp.data_start, tp.data_end));
        }
    }
    None
}

fn parse_cues_points(cues_payload: &[u8], segment_data_start: u64) -> Vec<(u64, u64)> {
    let mut cues = Vec::new();
    for cp in iter_children(cues_payload, 0, cues_payload.len()) {
        if cp.id != ID_CUE_POINT {
            continue;
        }
        let mut time = 0u64;
        let mut rel_pos = None;
        for child in iter_children(cues_payload, cp.data_start, cp.data_end) {
            if child.id == ID_CUE_TIME {
                time = read_uint(cues_payload, child.data_start, child.data_end);
            } else if child.id == ID_CUE_TRACK_POS {
                rel_pos = extract_cue_pos(cues_payload, child.data_start, child.data_end);
            }
        }
        if let Some(rel) = rel_pos {
            cues.push((time, segment_data_start.saturating_add(rel)));
        }
    }
    cues
}

#[derive(Debug, Clone)]
pub struct WebmCluster {
    pub time: u64,
    pub start: u64,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct ParsedWebm {
    pub segment_data_start: u64,
    pub info_payload: Vec<u8>,
    pub track_entry: Vec<u8>,
    pub clusters: Vec<WebmCluster>,
}

pub fn parse_webm_init_and_cues(
    buf: &[u8],
    total_bytes: u64,
) -> Result<ParsedWebm, VirtualWebmError> {
    let mut pos = 0usize;
    let mut segment_data_start: Option<u64> = None;
    let mut info_payload: Option<Vec<u8>> = None;
    let mut track_entries: Vec<Vec<u8>> = Vec::new();
    let mut cues_payload: Option<Vec<u8>> = None;

    while pos < buf.len() {
        let Some((id, id_len)) = read_ebml_id(buf, pos) else {
            break;
        };
        let Some((sz_opt, sz_len)) = read_ebml_size(buf, pos + id_len) else {
            break;
        };
        let data_start = pos + id_len + sz_len;
        if id == ID_SEGMENT {
            segment_data_start = Some(data_start as u64);
            let seg_end = match sz_opt {
                Some(sz) => buf.len().min(data_start.saturating_add(sz as usize)),
                None => buf.len(),
            };
            for ch in iter_children(buf, data_start, seg_end) {
                if ch.id == ID_INFO {
                    info_payload = Some(buf[ch.data_start..ch.data_end].to_vec());
                } else if ch.id == ID_TRACKS {
                    track_entries = iter_children(buf, ch.data_start, ch.data_end)
                        .into_iter()
                        .filter(|t| t.id == ID_TRACK_ENTRY)
                        .map(|t| buf[t.data_start..t.data_end].to_vec())
                        .collect();
                } else if ch.id == ID_CUES {
                    cues_payload = Some(buf[ch.data_start..ch.data_end].to_vec());
                }
            }
            break;
        }
        let Some(sz) = sz_opt else {
            break;
        };
        pos = data_start.saturating_add(sz as usize);
    }

    let (Some(seg_start), Some(info), Some(track_entry), Some(cues_raw)) = (
        segment_data_start,
        info_payload,
        track_entries.into_iter().next(),
        cues_payload,
    ) else {
        return Err(VirtualWebmError::new(
            502,
            "Missing EBML Segment, Info, Tracks, or Cues in WebM header",
        ));
    };

    let cues = parse_cues_points(&cues_raw, seg_start);
    if cues.is_empty() {
        return Err(VirtualWebmError::new(
            502,
            "No CuePoints found in WebM Cues",
        ));
    }

    let mut clusters = Vec::with_capacity(cues.len());
    for i in 0..cues.len() {
        let (time, start) = cues[i];
        let end = if i + 1 < cues.len() {
            cues[i + 1].1
        } else {
            total_bytes
        };
        if end > start {
            clusters.push(WebmCluster {
                time,
                start,
                size: end - start,
            });
        }
    }

    Ok(ParsedWebm {
        segment_data_start: seg_start,
        info_payload: info,
        track_entry,
        clusters,
    })
}

fn patch_track_entry_number(entry_payload: &[u8], track_num: u64, uid_bump: u64) -> Vec<u8> {
    let mut rebuilt: Vec<Vec<u8>> = Vec::new();
    let mut saw_num = false;
    for ch in iter_children(entry_payload, 0, entry_payload.len()) {
        if ch.id == ID_TRACK_NUMBER {
            rebuilt.push(make_elem(ID_TRACK_NUMBER, &encode_uint(track_num), None));
            saw_num = true;
        } else if ch.id == ID_TRACK_UID && uid_bump > 0 {
            let uid = read_uint(entry_payload, ch.data_start, ch.data_end).wrapping_add(uid_bump);
            rebuilt.push(make_elem(ID_TRACK_UID, &encode_uint(uid), None));
        } else {
            rebuilt.push(entry_payload[ch.start..ch.total_end].to_vec());
        }
    }
    if !saw_num {
        rebuilt.insert(0, make_elem(ID_TRACK_NUMBER, &encode_uint(track_num), None));
    }
    let flat: Vec<u8> = rebuilt.into_iter().flatten().collect();
    make_elem(ID_TRACK_ENTRY, &flat, None)
}

fn build_ebml_header(doc_type: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&make_elem(0x4286, &encode_uint(1), None));
    body.extend_from_slice(&make_elem(0x42f7, &encode_uint(1), None));
    body.extend_from_slice(&make_elem(0x42f2, &encode_uint(4), None));
    body.extend_from_slice(&make_elem(0x42f3, &encode_uint(8), None));
    body.extend_from_slice(&make_elem(0x4282, doc_type.as_bytes(), None));
    body.extend_from_slice(&make_elem(0x4287, &encode_uint(4), None));
    body.extend_from_slice(&make_elem(0x4285, &encode_uint(2), None));
    make_elem(ID_EBML, &body, None)
}

fn build_chapters_element(chapters: &[Chapter]) -> Option<Vec<u8>> {
    if chapters.is_empty() {
        return None;
    }
    let mut atoms = Vec::new();
    for (i, ch) in chapters.iter().enumerate() {
        let title = ch.title.trim();
        if title.is_empty() || !ch.start_sec.is_finite() || ch.start_sec < 0.0 {
            continue;
        }
        let mut parts = Vec::new();
        parts.extend_from_slice(&make_elem(
            ID_CHAPTER_UID,
            &encode_uint((i + 1) as u64),
            None,
        ));
        let start_ns = (ch.start_sec * 1_000_000_000.0).round() as u64;
        parts.extend_from_slice(&make_elem(
            ID_CHAPTER_TIME_START,
            &encode_uint(start_ns),
            None,
        ));
        if let Some(end_sec) = ch.end_sec
            && end_sec.is_finite()
            && end_sec > ch.start_sec
        {
            let end_ns = (end_sec * 1_000_000_000.0).round() as u64;
            parts.extend_from_slice(&make_elem(ID_CHAPTER_TIME_END, &encode_uint(end_ns), None));
        }
        let mut display = Vec::new();
        display.extend_from_slice(&make_elem(ID_CHAP_STRING, title.as_bytes(), None));
        display.extend_from_slice(&make_elem(ID_CHAP_LANG, b"und", None));
        parts.extend_from_slice(&make_elem(ID_CHAPTER_DISPLAY, &display, None));
        atoms.extend_from_slice(&make_elem(ID_CHAPTER_ATOM, &parts, None));
    }
    if atoms.is_empty() {
        None
    } else {
        let edition = make_elem(ID_EDITION_ENTRY, &atoms, None);
        Some(make_elem(ID_CHAPTERS, &edition, None))
    }
}

fn build_cues_element(video_cues: &[(u64, u64)]) -> Vec<u8> {
    let mut body = Vec::new();
    for &(time, rel_pos) in video_cues {
        let mut tp = Vec::new();
        tp.extend_from_slice(&make_elem(ID_CUE_TRACK, &encode_uint(1), None));
        tp.extend_from_slice(&make_elem(ID_CUE_CLUSTER_POS, &encode_uint(rel_pos), None));
        let mut cp = Vec::new();
        cp.extend_from_slice(&make_elem(ID_CUE_TIME, &encode_uint(time), None));
        cp.extend_from_slice(&make_elem(ID_CUE_TRACK_POS, &tp, None));
        body.extend_from_slice(&make_elem(ID_CUE_POINT, &cp, None));
    }
    make_elem(ID_CUES, &body, None)
}

fn build_seek_head(entries: &[(u32, u64)]) -> Vec<u8> {
    let mut body = Vec::new();
    for &(id, pos) in entries {
        let mut seek = Vec::new();
        seek.extend_from_slice(&make_elem(ID_SEEK_ID, &encode_id(id), None));
        seek.extend_from_slice(&make_elem(ID_SEEK_POS, &encode_uint(pos), None));
        body.extend_from_slice(&make_elem(ID_SEEK, &seek, None));
    }
    make_elem(ID_SEEK_HEAD, &body, None)
}

/// Rewrites every track-1 (`0x81`) `SimpleBlock` and `BlockGroup/Block` inside a WebM `Cluster`
/// to `target_track_byte` (default track 2 = `0x82`).
pub fn patch_audio_cluster_track_number(cluster_buf: &[u8], target_track_byte: u8) -> Vec<u8> {
    let mut out = cluster_buf.to_vec();
    let Some((top_id, top_id_len)) = read_ebml_id(&out, 0) else {
        return out;
    };
    if top_id != ID_CLUSTER {
        return out;
    }
    let Some((top_sz_opt, top_sz_len)) = read_ebml_size(&out, top_id_len) else {
        return out;
    };
    let mut pos = top_id_len + top_sz_len;
    let end = match top_sz_opt {
        Some(sz) => out.len().min(pos.saturating_add(sz as usize)),
        None => out.len(),
    };
    while pos < end {
        let Some((id, id_len)) = read_ebml_id(&out, pos) else {
            break;
        };
        let Some((Some(sz), sz_len)) = read_ebml_size(&out, pos + id_len) else {
            break;
        };
        let data_start = pos + id_len + sz_len;
        let data_end = end.min(data_start.saturating_add(sz as usize));
        if id == ID_SIMPLE_BLOCK && data_start < data_end && out[data_start] == 0x81 {
            out[data_start] = target_track_byte;
        } else if id == ID_BLOCK_GROUP {
            for ch in iter_children(&out, data_start, data_end) {
                if ch.id == ID_BLOCK && ch.data_start < ch.data_end && out[ch.data_start] == 0x81 {
                    out[ch.data_start] = target_track_byte;
                }
            }
        }
        pos = data_end;
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind {
    Audio,
    Video,
}

#[derive(Debug, Clone)]
pub struct VirtualSegment {
    pub kind: SegmentKind,
    pub time: u64,
    pub upstream_start: u64,
    pub size: u64,
    pub virt_start: u64,
    pub virt_end: u64,
}

#[derive(Debug, Clone)]
pub struct VirtualWebmLayout {
    pub content_type: &'static str,
    pub header_buf: Bytes,
    pub segments: Vec<VirtualSegment>,
    pub total_bytes: u64,
}

pub fn build_virtual_webm_layout(
    video_parsed: &ParsedWebm,
    audio_parsed: &ParsedWebm,
    chapters: &[Chapter],
) -> Result<VirtualWebmLayout, VirtualWebmError> {
    struct RawChunk {
        kind: SegmentKind,
        time: u64,
        upstream_start: u64,
        size: u64,
    }

    let mut video_chunks: Vec<RawChunk> = video_parsed
        .clusters
        .iter()
        .map(|c| RawChunk {
            kind: SegmentKind::Video,
            time: c.time,
            upstream_start: c.start,
            size: c.size,
        })
        .collect();
    let mut audio_chunks: Vec<RawChunk> = audio_parsed
        .clusters
        .iter()
        .map(|c| RawChunk {
            kind: SegmentKind::Audio,
            time: c.time,
            upstream_start: c.start,
            size: c.size,
        })
        .collect();
    video_chunks.sort_by_key(|c| c.time);
    audio_chunks.sort_by_key(|c| c.time);

    // Interleave ascending by timestamp, placing every audio cluster with
    // `audio.time <= video.time + 500 ms` BEFORE that video cluster so minor
    // mux skew (e.g. Video@10000 vs Audio@10001) never puts a multi-MB video
    // cluster ahead of its audio or pushes `video_cues` 10 s backward.
    let mut chunks = Vec::with_capacity(video_chunks.len() + audio_chunks.len());
    let mut vi = 0usize;
    let mut ai = 0usize;
    while vi < video_chunks.len() && ai < audio_chunks.len() {
        if audio_chunks[ai].time <= video_chunks[vi].time.saturating_add(AUDIO_LEAD_SKEW_MS) {
            chunks.push(RawChunk {
                kind: SegmentKind::Audio,
                time: audio_chunks[ai].time,
                upstream_start: audio_chunks[ai].upstream_start,
                size: audio_chunks[ai].size,
            });
            ai += 1;
        } else {
            chunks.push(RawChunk {
                kind: SegmentKind::Video,
                time: video_chunks[vi].time,
                upstream_start: video_chunks[vi].upstream_start,
                size: video_chunks[vi].size,
            });
            vi += 1;
        }
    }
    for a in &audio_chunks[ai..] {
        chunks.push(RawChunk {
            kind: SegmentKind::Audio,
            time: a.time,
            upstream_start: a.upstream_start,
            size: a.size,
        });
    }
    for v in &video_chunks[vi..] {
        chunks.push(RawChunk {
            kind: SegmentKind::Video,
            time: v.time,
            upstream_start: v.upstream_start,
            size: v.size,
        });
    }

    let chapters_el = build_chapters_element(chapters);
    let ebml_el = build_ebml_header(if chapters_el.is_some() {
        "matroska"
    } else {
        "webm"
    });
    let info_el = make_elem(ID_INFO, &video_parsed.info_payload, None);
    let mut tracks_payload = patch_track_entry_number(&video_parsed.track_entry, 1, 0);
    tracks_payload.extend_from_slice(&patch_track_entry_number(&audio_parsed.track_entry, 2, 17));
    let tracks_el = make_elem(ID_TRACKS, &tracks_payload, None);
    let clusters_total_bytes: u64 = chunks.iter().map(|c| c.size).sum();
    let seg_id_buf = encode_id(ID_SEGMENT);

    let mut seek_head_len: u64 = 96;
    let mut cues_len: u64 = (video_parsed.clusters.len() as u64 * 16).max(64);
    let mut header_buf: Option<Vec<u8>> = None;
    let mut segments: Vec<VirtualSegment> = Vec::new();

    for _ in 0..5 {
        let info_rel = seek_head_len;
        let tracks_rel = info_rel + info_el.len() as u64;
        let chapters_rel = tracks_rel + tracks_el.len() as u64;
        let cues_rel = chapters_rel + chapters_el.as_ref().map_or(0, |c| c.len() as u64);
        let clusters_rel = cues_rel + cues_len;

        let mut seek_entries = vec![
            (ID_INFO, info_rel),
            (ID_TRACKS, tracks_rel),
            (ID_CUES, cues_rel),
        ];
        if chapters_el.is_some() {
            seek_entries.push((ID_CHAPTERS, chapters_rel));
        }
        let seek_head_el = build_seek_head(&seek_entries);

        let mut rel_cursor = clusters_rel;
        let mut last_audio_rel_pos: Option<u64> = None;
        let mut video_cues = Vec::with_capacity(video_parsed.clusters.len());
        let mut next_segments = Vec::with_capacity(chunks.len());
        let seg_data_offset = ebml_el.len() as u64 + seg_id_buf.len() as u64 + 8;

        for c in &chunks {
            if c.kind == SegmentKind::Audio {
                last_audio_rel_pos = Some(rel_cursor);
            } else {
                video_cues.push((c.time, last_audio_rel_pos.unwrap_or(rel_cursor)));
            }
            let virt_start = seg_data_offset + rel_cursor;
            next_segments.push(VirtualSegment {
                kind: c.kind,
                time: c.time,
                upstream_start: c.upstream_start,
                size: c.size,
                virt_start,
                virt_end: virt_start + c.size - 1,
            });
            rel_cursor += c.size;
        }

        let cues_el = build_cues_element(&video_cues);
        if seek_head_el.len() as u64 == seek_head_len && cues_el.len() as u64 == cues_len {
            let seg_size_buf = encode_vint_size(clusters_rel + clusters_total_bytes, Some(8));
            let mut parts = Vec::with_capacity(
                ebml_el.len()
                    + seg_id_buf.len()
                    + seg_size_buf.len()
                    + seek_head_el.len()
                    + info_el.len()
                    + tracks_el.len()
                    + chapters_el.as_ref().map_or(0, Vec::len)
                    + cues_el.len(),
            );
            parts.extend_from_slice(&ebml_el);
            parts.extend_from_slice(&seg_id_buf);
            parts.extend_from_slice(&seg_size_buf);
            parts.extend_from_slice(&seek_head_el);
            parts.extend_from_slice(&info_el);
            parts.extend_from_slice(&tracks_el);
            if let Some(ch) = &chapters_el {
                parts.extend_from_slice(ch);
            }
            parts.extend_from_slice(&cues_el);
            header_buf = Some(parts);
            segments = next_segments;
            break;
        }
        seek_head_len = seek_head_el.len() as u64;
        cues_len = cues_el.len() as u64;
    }

    let Some(hdr) = header_buf else {
        return Err(VirtualWebmError::new(
            502,
            "Virtual WebM layout did not converge",
        ));
    };
    let total_bytes = hdr.len() as u64 + clusters_total_bytes;
    Ok(VirtualWebmLayout {
        content_type: if chapters_el.is_some() {
            "video/x-matroska"
        } else {
            "video/webm"
        },
        header_buf: Bytes::from(hdr),
        segments,
        total_bytes,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedRange {
    start: u64,
    end: u64,
    partial: bool,
}

fn parse_range_header(raw_header: Option<&str>, total: u64) -> Option<ParsedRange> {
    if total == 0 {
        return None;
    }
    let Some(raw) = raw_header else {
        return Some(ParsedRange {
            start: 0,
            end: total - 1,
            partial: false,
        });
    };
    let trimmed = raw.trim();
    let (prefix, spec) = trimmed.split_at_checked(6)?;
    if !prefix.eq_ignore_ascii_case("bytes=") {
        return None;
    }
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
        let suffix: u64 = end_str.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        return Some(ParsedRange {
            start: total.saturating_sub(suffix),
            end: total - 1,
            partial: true,
        });
    }
    let start: u64 = start_str.parse().ok()?;
    if start >= total {
        return None;
    }
    let cap_end = (total - 1).min(start.saturating_add(MAX_VIDEO_SPAN - 1));
    let end = if end_str.is_empty() {
        cap_end
    } else {
        let req_end: u64 = end_str.parse().ok()?;
        if req_end < start {
            return None;
        }
        req_end.min(cap_end)
    };
    Some(ParsedRange {
        start,
        end,
        partial: true,
    })
}

/// Configuration for creating a [`VirtualWebmSession`].
pub struct VirtualWebmOptions {
    pub video_url: String,
    pub video_size: u64,
    pub video_index_end: u64,
    pub audio_url: String,
    pub audio_size: u64,
    pub audio_index_end: u64,
    pub chapters: Vec<Chapter>,
    pub headers: Vec<(String, String)>,
    pub allow_private: bool,
    pub on_refresh: Option<RefreshUrlsFn>,
}

type PoolKey = (String, String, u16);

struct PooledConn {
    sender: http1::SendRequest<Full<Bytes>>,
    idle_since: Instant,
}

/// Per-session SSRF-guarded HTTP/1.1 keep-alive connection pool with a 60s guarded DNS cache.
///
/// Every hop checks `crate::ssrf::check_url_host`, and every fresh socket resolves DNS
/// through `crate::ssrf::resolve_guarded` (re-validating cached IPs via `refused_ip` before
/// use). Because each pool has a fixed `allow_private` flag, it can never share sockets with
/// unguarded requests or cross `allow_private` boundaries.
type DnsCacheKey = (String, u16);
type DnsCacheEntry = (Vec<SocketAddr>, Instant);

struct IdlePoolState {
    queues: HashMap<PoolKey, VecDeque<PooledConn>>,
    reaper_active: bool,
}

pub(crate) struct GuardedHttpPool {
    allow_private: bool,
    /// Idle sockets kept per host (`maxFreeSockets`).
    max_idle_per_host: usize,
    /// How long an idle socket stays usable (the agent's socket `timeout`).
    idle_ttl: Duration,
    idle: Mutex<IdlePoolState>,
    reaper_notify: Arc<Notify>,
    dns_cache: Mutex<HashMap<DnsCacheKey, DnsCacheEntry>>,
}

impl Drop for GuardedHttpPool {
    fn drop(&mut self) {
        self.reaper_notify.notify_one();
    }
}

struct ReaperGuard {
    weak: Weak<GuardedHttpPool>,
    completed_normally: bool,
}

impl Drop for ReaperGuard {
    fn drop(&mut self) {
        if self.completed_normally {
            return;
        }
        let Some(pool) = self.weak.upgrade() else {
            return;
        };
        let drained: Vec<VecDeque<PooledConn>> = {
            let mut state = pool.idle.lock().unwrap_or_else(|e| e.into_inner());
            state.reaper_active = false;
            state.queues.drain().map(|(_, queue)| queue).collect()
        };
        drop(drained);
    }
}

async fn reap_idle_loop(mut guard: ReaperGuard, notify: Arc<Notify>) {
    loop {
        let wait = {
            let Some(pool) = guard.weak.upgrade() else {
                guard.completed_normally = true;
                return;
            };
            match pool.prune_and_next_deadline() {
                Some(wait) => wait,
                None => {
                    guard.completed_normally = true;
                    return;
                }
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = notify.notified() => {}
        }
    }
}

/// Why a request on the pool failed before a response arrived.
pub(crate) enum PoolSendError {
    /// A kept-alive socket was already dead (`isStaleSocketError` on a reused socket). Nothing came back, so the
    /// caller decides whether the request may be sent again.
    Stale(VirtualWebmError),
    Failed(VirtualWebmError),
}

/// `isStaleSocketError`: the peer closed the kept-alive socket before any response.
fn is_stale_socket_error(err: &hyper::Error) -> bool {
    if err.is_canceled() || err.is_closed() || err.is_incomplete_message() {
        return true;
    }
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<io::Error>() {
            return matches!(
                io.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
                    | io::ErrorKind::UnexpectedEof
            );
        }
        source = cause.source();
    }
    false
}

fn pool_key(url: &Url) -> PoolKey {
    let https = url.scheme() == "https";
    let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    let port = url.port().unwrap_or(if https { 443 } else { 80 });
    (url.scheme().to_owned(), host, port)
}

pub(crate) struct PoolRecycle {
    pool: Arc<GuardedHttpPool>,
    key: PoolKey,
    sender: http1::SendRequest<Full<Bytes>>,
    keep_alive: bool,
}

impl PoolRecycle {
    pub(crate) fn checkin_if_open(self) {
        if !self.keep_alive || self.sender.is_closed() {
            return;
        }
        self.pool.checkin(self.key, self.sender);
    }

    pub(crate) async fn finish_if_clean(self, mut body: Incoming) {
        if !self.keep_alive || self.sender.is_closed() {
            return;
        }
        if body.is_end_stream() {
            drop(body);
            self.pool.checkin(self.key, self.sender);
            return;
        }
        if let Ok(None) = tokio::time::timeout(Duration::from_millis(5), body.frame()).await {
            drop(body);
            self.pool.checkin(self.key, self.sender);
        }
    }
}

pub(crate) struct PooledUpstream {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Incoming,
    pub(crate) recycle: PoolRecycle,
}

impl PooledUpstream {
    fn from_response(
        pool: Arc<GuardedHttpPool>,
        key: PoolKey,
        sender: http1::SendRequest<Full<Bytes>>,
        resp: hyper::Response<Incoming>,
    ) -> Self {
        let status = resp.status().as_u16();
        let headers = collect_resp_headers(resp.headers());
        let conn_close = headers
            .iter()
            .any(|(k, v)| k == "connection" && v.to_ascii_lowercase().contains("close"));
        let keep_alive = !conn_close && resp.version() == hyper::Version::HTTP_11;
        Self {
            status,
            headers,
            body: resp.into_body(),
            recycle: PoolRecycle {
                pool,
                key,
                sender,
                keep_alive,
            },
        }
    }

    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Port of JS `buildRangeRequestTarget` (`src/hls-ts.js:235-246`):
/// for `.googlevideo.com` `/videoplayback` URLs, rewrites byte ranges onto the `&range=start-end`
/// query parameter instead of sending an HTTP `Range:` header (which YouTube CDN throttles in bursts).
pub fn build_range_request_target(raw_url: &str, start: u64, end: u64) -> (String, bool) {
    if let Ok(mut parsed) = Url::parse(raw_url)
        && parsed
            .host_str()
            .is_some_and(|h| h.to_ascii_lowercase().ends_with(".googlevideo.com"))
        && parsed.path().contains("/videoplayback")
    {
        let mut pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .filter(|(k, _)| k != "range")
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        pairs.push(("range".to_owned(), format!("{start}-{end}")));
        {
            let mut qp = parsed.query_pairs_mut();
            qp.clear();
            for (k, v) in &pairs {
                qp.append_pair(k, v);
            }
        }
        return (parsed.to_string(), true);
    }
    (raw_url.to_owned(), false)
}

fn parse_http_url(raw_url: &str) -> Result<Url, VirtualWebmError> {
    let parsed = Url::parse(raw_url).map_err(|_| VirtualWebmError::new(400, "Invalid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(VirtualWebmError::new(400, "Only http(s) URLs are allowed"));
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

fn remove_header(headers: &mut Vec<(String, String)>, name: &str) {
    headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
}

fn collect_resp_headers(map: &hyper::HeaderMap) -> Vec<(String, String)> {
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

fn build_http1_request(
    method: &Method,
    url: &Url,
    headers: &[(String, String)],
    payload: Bytes,
) -> Result<Request<Full<Bytes>>, VirtualWebmError> {
    let target = match url.query() {
        Some(q) => format!("{}?{q}", url.path()),
        None => url.path().to_owned(),
    };
    let uri: hyper::Uri = target
        .parse()
        .unwrap_or_else(|_| hyper::Uri::from_static("/"));
    let mut req = Request::builder()
        .method(method.clone())
        .uri(uri)
        .body(Full::new(payload))
        .map_err(|e| VirtualWebmError::new(400, e.to_string()))?;
    let map = req.headers_mut();
    for (name, value) in headers {
        if let (Ok(k), Ok(v)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            map.insert(k, v);
        }
    }
    if !map.contains_key(hyper::header::HOST) {
        let host = url.host_str().unwrap_or_default();
        let host_header = match url.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.to_owned(),
        };
        if let Ok(hv) = HeaderValue::from_str(&host_header) {
            map.insert(hyper::header::HOST, hv);
        }
    }
    if !map.contains_key(hyper::header::CONNECTION) {
        map.insert(
            hyper::header::CONNECTION,
            HeaderValue::from_static("keep-alive"),
        );
    }
    Ok(req)
}

impl GuardedHttpPool {
    pub(crate) fn new(allow_private: bool) -> Arc<Self> {
        Self::with_limits(allow_private, POOL_MAX_IDLE_PER_HOST, POOL_IDLE_TTL)
    }

    /// A pool with the caller's own idle limits (the agent options `maxFreeSockets` and `timeout`).
    pub(crate) fn with_limits(
        allow_private: bool,
        max_idle_per_host: usize,
        idle_ttl: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            allow_private,
            max_idle_per_host,
            idle_ttl,
            idle: Mutex::new(IdlePoolState {
                queues: HashMap::new(),
                reaper_active: false,
            }),
            reaper_notify: Arc::new(Notify::new()),
            dns_cache: Mutex::new(HashMap::new()),
        })
    }

    #[cfg(test)]
    pub(crate) fn allow_private(&self) -> bool {
        self.allow_private
    }

    #[cfg(test)]
    pub(crate) fn idle_origin_count(&self) -> usize {
        self.idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queues
            .len()
    }

    #[cfg(test)]
    pub(crate) fn has_idle_for(&self, url: &Url) -> bool {
        let key = pool_key(url);
        self.idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queues
            .get(&key)
            .is_some_and(|queue| !queue.is_empty())
    }

    fn checkout(&self, key: &PoolKey) -> Option<http1::SendRequest<Full<Bytes>>> {
        let mut evicted = Vec::new();
        let (found, became_empty) = {
            let mut state = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            let mut found = None;
            if let Some(queue) = state.queues.get_mut(key) {
                while let Some(conn) = queue.pop_back() {
                    if conn.idle_since.elapsed() <= self.idle_ttl && !conn.sender.is_closed() {
                        found = Some(conn.sender);
                        break;
                    }
                    evicted.push(conn);
                }
                if queue.is_empty() {
                    state.queues.remove(key);
                }
            }
            (found, state.queues.is_empty())
        };
        drop(evicted);
        if became_empty {
            self.reaper_notify.notify_one();
        }
        found
    }

    fn checkin(self: &Arc<Self>, key: PoolKey, sender: http1::SendRequest<Full<Bytes>>) {
        if sender.is_closed() {
            return;
        }
        let mut evicted = Vec::new();
        let spawn_reaper = {
            let mut state = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            let queue = state.queues.entry(key).or_default();
            let idle_ttl = self.idle_ttl;
            let mut idx = 0;
            while idx < queue.len() {
                if queue[idx].idle_since.elapsed() > idle_ttl || queue[idx].sender.is_closed() {
                    if let Some(conn) = queue.remove(idx) {
                        evicted.push(conn);
                    }
                } else {
                    idx += 1;
                }
            }
            queue.push_back(PooledConn {
                sender,
                idle_since: Instant::now(),
            });
            while queue.len() > self.max_idle_per_host {
                if let Some(conn) = queue.pop_front() {
                    evicted.push(conn);
                }
            }
            if state.reaper_active {
                false
            } else {
                state.reaper_active = true;
                true
            }
        };
        drop(evicted);
        if spawn_reaper {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let guard = ReaperGuard {
                    weak: Arc::downgrade(self),
                    completed_normally: false,
                };
                let notify = Arc::clone(&self.reaper_notify);
                handle.spawn(async move {
                    reap_idle_loop(guard, notify).await;
                });
            } else {
                let mut state = self.idle.lock().unwrap_or_else(|e| e.into_inner());
                state.reaper_active = false;
            }
        } else {
            self.reaper_notify.notify_one();
        }
    }

    fn prune_and_next_deadline(&self) -> Option<Duration> {
        let now = Instant::now();
        let mut evicted = Vec::new();
        let next_wait = {
            let mut state = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            let idle_ttl = self.idle_ttl;
            let mut earliest: Option<Instant> = None;
            state.queues.retain(|_, queue| {
                let mut idx = 0;
                while idx < queue.len() {
                    let expired = now.saturating_duration_since(queue[idx].idle_since) >= idle_ttl
                        || queue[idx].sender.is_closed();
                    if expired {
                        if let Some(conn) = queue.remove(idx) {
                            evicted.push(conn);
                        }
                    } else {
                        if let Some(deadline) = queue[idx].idle_since.checked_add(idle_ttl) {
                            earliest = Some(match earliest {
                                Some(cur) => cur.min(deadline),
                                None => deadline,
                            });
                        }
                        idx += 1;
                    }
                }
                !queue.is_empty()
            });
            if state.queues.is_empty() {
                state.reaper_active = false;
                None
            } else {
                let wait = earliest
                    .and_then(|deadline| deadline.checked_duration_since(now))
                    .unwrap_or(Duration::from_millis(1));
                Some(wait.max(Duration::from_millis(1)))
            }
        };
        drop(evicted);
        next_wait
    }

    async fn resolve_cached(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, VirtualWebmError> {
        let cache_key = (host.to_ascii_lowercase(), port);
        let cached = {
            let mut guard = self.dns_cache.lock().unwrap_or_else(|e| e.into_inner());
            match guard.get(&cache_key) {
                Some((addrs, at)) if at.elapsed() <= DNS_CACHE_TTL => Some(addrs.clone()),
                Some(_) => {
                    guard.remove(&cache_key);
                    None
                }
                None => None,
            }
        };
        if let Some(addrs) = cached {
            for addr in &addrs {
                if let Some(reason) = refused_ip(addr.ip(), self.allow_private) {
                    let mut guard = self.dns_cache.lock().unwrap_or_else(|e| e.into_inner());
                    guard.remove(&cache_key);
                    let err = SsrfError::refusal(host, reason);
                    return Err(VirtualWebmError::new(err.status, err.message));
                }
            }
            return Ok(addrs);
        }

        let mut addrs = resolve_guarded(host, port, self.allow_private)
            .await
            .map_err(|err| {
                if let Some(ssrf) = err.get_ref().and_then(|e| e.downcast_ref::<SsrfError>()) {
                    VirtualWebmError::new(ssrf.status, ssrf.message.clone())
                } else {
                    VirtualWebmError::new(502, err.to_string())
                }
            })?;
        addrs.sort_by_key(|a| a.is_ipv6());
        {
            let mut guard = self.dns_cache.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= DNS_CACHE_MAX {
                guard.clear();
            }
            guard.insert(cache_key, (addrs.clone(), Instant::now()));
        }
        Ok(addrs)
    }

    fn evict_dns(&self, host: &str, port: u16) {
        let mut guard = self.dns_cache.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&(host.to_ascii_lowercase(), port));
    }

    async fn connect_fresh(
        &self,
        url: &Url,
    ) -> Result<http1::SendRequest<Full<Bytes>>, VirtualWebmError> {
        check_url_host(url, self.allow_private)
            .map_err(|e| VirtualWebmError::new(e.status, e.message))?;
        let https = url.scheme() == "https";
        let host = url.host_str().unwrap_or_default();
        let port = url.port().unwrap_or(if https { 443 } else { 80 });
        let addrs = self.resolve_cached(host, port).await?;
        let mut last_err: Option<io::Error> = None;
        let mut connected: Option<TcpStream> = None;
        for addr in addrs {
            match tokio::time::timeout(Duration::from_secs(4), TcpStream::connect(addr)).await {
                Ok(Ok(sock)) => {
                    let _ = sock.set_nodelay(true);
                    connected = Some(sock);
                    break;
                }
                Ok(Err(err)) => last_err = Some(err),
                Err(_) => {
                    last_err = Some(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("Connect timed out for {addr}"),
                    ));
                }
            }
        }
        let tcp = match connected {
            Some(sock) => TokioIo::new(sock),
            None => {
                self.evict_dns(host, port);
                let msg = last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| format!("Failed to connect to {host}:{port}"));
                return Err(VirtualWebmError::new(502, msg));
            }
        };
        let io: MaybeHttpsStream<TokioIo<TcpStream>> = if https {
            let uri: hyper::Uri =
                url.as_str()
                    .parse()
                    .map_err(|e: hyper::http::uri::InvalidUri| {
                        VirtualWebmError::new(502, e.to_string())
                    })?;
            let server_name = DefaultServerNameResolver::default()
                .resolve(&uri)
                .map_err(|e| VirtualWebmError::new(502, e.to_string()))?;
            let tls = TlsConnector::from(POOL_TLS_CONFIG.clone())
                .connect(server_name, TokioIo::new(tcp))
                .await
                .map_err(|e| VirtualWebmError::new(502, e.to_string()))?;
            MaybeHttpsStream::Https(TokioIo::new(tls))
        } else {
            MaybeHttpsStream::Http(tcp)
        };
        let (sender, conn) = http1::handshake(io)
            .await
            .map_err(|e| VirtualWebmError::new(502, e.to_string()))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(sender)
    }

    async fn send_hop(
        self: &Arc<Self>,
        method: &Method,
        url: &Url,
        headers: &[(String, String)],
    ) -> Result<PooledUpstream, VirtualWebmError> {
        check_url_host(url, self.allow_private)
            .map_err(|e| VirtualWebmError::new(e.status, e.message))?;
        let key = pool_key(url);

        while let Some(mut sender) = self.checkout(&key) {
            if sender.ready().await.is_err() {
                continue;
            }
            let req = build_http1_request(method, url, headers, Bytes::new())?;
            if let Ok(resp) = sender.send_request(req).await {
                return Ok(PooledUpstream::from_response(
                    Arc::clone(self),
                    key,
                    sender,
                    resp,
                ));
            }
        }

        let mut sender = self.connect_fresh(url).await?;
        let req = build_http1_request(method, url, headers, Bytes::new())?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| VirtualWebmError::new(502, e.to_string()))?;
        Ok(PooledUpstream::from_response(
            Arc::clone(self),
            key,
            sender,
            resp,
        ))
    }

    /// One request that may carry a body, on a kept-alive socket when one is idle, else on a fresh guarded socket.
    /// A dead kept-alive socket is `Stale`: the request is not sent again here, because only the caller knows
    /// whether its method may be repeated.
    pub(crate) async fn send_with_body(
        self: &Arc<Self>,
        method: &Method,
        url: &Url,
        headers: &[(String, String)],
        payload: Bytes,
    ) -> Result<PooledUpstream, PoolSendError> {
        check_url_host(url, self.allow_private)
            .map_err(|e| PoolSendError::Failed(VirtualWebmError::new(e.status, e.message)))?;
        let key = pool_key(url);
        let failed = |e: hyper::Error| VirtualWebmError::new(502, e.to_string());

        while let Some(mut sender) = self.checkout(&key) {
            if sender.ready().await.is_err() {
                continue;
            }
            let req = build_http1_request(method, url, headers, payload.clone())
                .map_err(PoolSendError::Failed)?;
            return match sender.send_request(req).await {
                Ok(resp) => Ok(PooledUpstream::from_response(
                    Arc::clone(self),
                    key,
                    sender,
                    resp,
                )),
                Err(err) if is_stale_socket_error(&err) => Err(PoolSendError::Stale(failed(err))),
                Err(err) => Err(PoolSendError::Failed(failed(err))),
            };
        }

        let mut sender = self
            .connect_fresh(url)
            .await
            .map_err(PoolSendError::Failed)?;
        let req =
            build_http1_request(method, url, headers, payload).map_err(PoolSendError::Failed)?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| PoolSendError::Failed(failed(e)))?;
        Ok(PooledUpstream::from_response(
            Arc::clone(self),
            key,
            sender,
            resp,
        ))
    }

    pub(crate) async fn open_stream(
        self: &Arc<Self>,
        raw_url: &str,
        headers: Vec<(String, String)>,
        timeout: Duration,
    ) -> Result<PooledUpstream, VirtualWebmError> {
        self.open_request(Method::GET, raw_url, headers, timeout)
            .await
    }

    pub(crate) async fn open_request(
        self: &Arc<Self>,
        method: Method,
        raw_url: &str,
        mut headers: Vec<(String, String)>,
        timeout: Duration,
    ) -> Result<PooledUpstream, VirtualWebmError> {
        let mut current = parse_http_url(raw_url)?;
        check_url_host(&current, self.allow_private)
            .map_err(|e| VirtualWebmError::new(e.status, e.message))?;

        let connect_and_redirects = async {
            for redirects in 0..=MAX_REDIRECTS {
                let mut merged_headers = vec![
                    ("user-agent".to_owned(), DEFAULT_UA.to_owned()),
                    ("accept".to_owned(), "*/*".to_owned()),
                    ("accept-encoding".to_owned(), "identity".to_owned()),
                ];
                for (k, v) in &headers {
                    upsert_header(&mut merged_headers, k, v.clone());
                }
                let up = self.send_hop(&method, &current, &merged_headers).await?;
                if is_redirect_code(up.status)
                    && redirects < MAX_REDIRECTS
                    && let Some(location) = up
                        .header("location")
                        .filter(|location| !location.is_empty())
                        .map(str::to_owned)
                {
                    drop(up);
                    let next_url = current
                        .join(&location)
                        .map_err(|_| VirtualWebmError::new(400, "Invalid URL"))?;
                    if !matches!(next_url.scheme(), "http" | "https") {
                        return Err(VirtualWebmError::new(400, "Only http(s) URLs are allowed"));
                    }
                    if next_url.origin() != current.origin() {
                        headers = strip_cross_origin_auth(headers);
                    }
                    current = next_url;
                    continue;
                }
                return Ok(up);
            }
            Err(VirtualWebmError::new(502, "Too many redirects"))
        };

        tokio::time::timeout(timeout, connect_and_redirects)
            .await
            .map_err(|_| VirtualWebmError::new(504, "Upstream stream timed out"))?
    }
}

fn scan_webm_cues_end(buf: &[u8], max_byte: u64, default_end: u64) -> u64 {
    let mut pos = 0usize;
    while pos < buf.len() {
        let Some((id, id_len)) = read_ebml_id(buf, pos) else {
            break;
        };
        let Some((sz_opt, sz_len)) = read_ebml_size(buf, pos + id_len) else {
            break;
        };
        let data_start = pos + id_len + sz_len;
        if id == ID_SEGMENT {
            let mut p = data_start;
            while p < buf.len() {
                let Some((cid, cid_len)) = read_ebml_id(buf, p) else {
                    break;
                };
                let Some((Some(csz), csz_len)) = read_ebml_size(buf, p + cid_len) else {
                    break;
                };
                if cid == ID_CLUSTER {
                    break;
                }
                let next_p = (p as u64)
                    .saturating_add((cid_len + csz_len) as u64)
                    .saturating_add(csz);
                if cid == ID_CUES {
                    return max_byte.min(next_p.saturating_sub(1));
                }
                let Ok(next_idx) = usize::try_from(next_p) else {
                    break;
                };
                p = next_idx;
            }
            break;
        }
        let Some(sz) = sz_opt else {
            break;
        };
        let Ok(sz_usize) = usize::try_from(sz) else {
            break;
        };
        pos = data_start.saturating_add(sz_usize);
    }
    default_end
}

struct SharedUrls {
    video: String,
    audio: String,
}

/// Shared upstream state (URLs, refresh single-flight, and per-session keep-alive HTTP pool)
/// used both during header auto-detection in `create` and for live cluster streaming.
struct UpstreamState {
    urls: Mutex<SharedUrls>,
    headers: Vec<(String, String)>,
    on_refresh: Option<RefreshUrlsFn>,
    refresh_lock: tokio::sync::Mutex<()>,
    refresh_gen: AtomicU64,
    retry_delays_ms: Vec<u64>,
    pool: Arc<GuardedHttpPool>,
    /// Upstream positions per track (`[audio, video]`) whose refusal already refreshed the
    /// URLs. A position refreshes once until the track serves bytes there, so a player that
    /// retries a range the fresh URL also refuses gets the refusal at once, not a new mint.
    refused: Mutex<[HashSet<u64>; 2]>,
}

impl UpstreamState {
    /// True when a refresh-status answer at `pos` should refresh the URLs: the first refusal
    /// of that position on this track since bytes were last served there.
    fn claim_refresh(&self, is_video: bool, pos: u64) -> bool {
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        refused[usize::from(is_video)].insert(pos)
    }

    /// Forgets the refusals at upstream positions in `[from, to)`: the track served bytes there.
    fn served(&self, is_video: bool, from: u64, to: u64) {
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        let set = &mut refused[usize::from(is_video)];
        if !set.is_empty() {
            set.retain(|pos| !(from..to).contains(pos));
        }
    }
    fn current_url(&self, is_video: bool) -> String {
        let guard = self.urls.lock().unwrap_or_else(|e| e.into_inner());
        if is_video {
            guard.video.clone()
        } else {
            guard.audio.clone()
        }
    }

    async fn refresh_single_flight(&self) -> Result<(), VirtualWebmError> {
        let Some(ref cb) = self.on_refresh else {
            return Err(VirtualWebmError::new(502, "No URL refresh handler"));
        };
        let gen_before = self.refresh_gen.load(Ordering::Acquire);
        let _guard = self.refresh_lock.lock().await;
        if self.refresh_gen.load(Ordering::Acquire) != gen_before {
            return Ok(());
        }
        let next = cb().await?;
        {
            let mut urls = self.urls.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(v) = next.video_url.filter(|s| !s.is_empty()) {
                urls.video = v;
            }
            if let Some(a) = next.audio_url.filter(|s| !s.is_empty()) {
                urls.audio = a;
            }
        }
        self.refresh_gen.fetch_add(1, Ordering::Release);
        Ok(())
    }

    async fn fetch_range_bytes(
        &self,
        is_video: bool,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>, VirtualWebmError> {
        let expected = (end - start + 1) as usize;
        let mut out = Vec::with_capacity(expected);
        let mut cursor = start;
        let mut attempt = 0usize;
        let mut refreshed = false;

        while cursor <= end {
            let url = self.current_url(is_video);
            let (target_url, use_query_range) = build_range_request_target(&url, cursor, end);
            let mut req_headers = self.headers.clone();
            if use_query_range {
                remove_header(&mut req_headers, "range");
            } else {
                upsert_header(&mut req_headers, "range", format!("bytes={cursor}-{end}"));
            }

            let up = match self
                .pool
                .open_stream(&target_url, req_headers, UPSTREAM_TIMEOUT)
                .await
            {
                Ok(u) => u,
                Err(err) => {
                    if err.status != 400
                        && err.status != 403
                        && attempt < self.retry_delays_ms.len()
                    {
                        tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt]))
                            .await;
                        attempt += 1;
                        continue;
                    }
                    return Err(err);
                }
            };

            if is_refresh_status(up.status)
                && self.on_refresh.is_some()
                && !refreshed
                && self.claim_refresh(is_video, cursor)
            {
                drop(up);
                refreshed = true;
                self.refresh_single_flight().await?;
                continue;
            }
            if is_retryable_status(up.status) && attempt < self.retry_delays_ms.len() {
                drop(up);
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                attempt += 1;
                continue;
            }
            let unexpected_full_200 = cursor > 0 && !use_query_range && up.status == 200;
            if !(200..300).contains(&up.status) || unexpected_full_200 {
                let st = up.status;
                drop(up);
                if unexpected_full_200 && attempt < self.retry_delays_ms.len() {
                    tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                    attempt += 1;
                    continue;
                }
                return Err(VirtualWebmError::new(
                    st,
                    format!("Upstream answered HTTP {st}"),
                ));
            }

            let up_status = up.status;
            let PooledUpstream {
                mut body, recycle, ..
            } = up;
            let mut skip = if up_status == 200 && !use_query_range && cursor > 0 {
                cursor
            } else {
                0
            };
            let need = (end - cursor + 1) as usize;
            let mut got = 0usize;
            let mut stream_err: Option<String> = None;
            while got < need {
                match tokio::time::timeout(UPSTREAM_TIMEOUT, body.frame()).await {
                    Ok(Some(Ok(frame))) => {
                        if let Some(mut chunk) = frame.data_ref().map(|b| b.as_ref()) {
                            if chunk.is_empty() {
                                continue;
                            }
                            if skip > 0 {
                                if (chunk.len() as u64) <= skip {
                                    skip -= chunk.len() as u64;
                                    continue;
                                }
                                chunk = &chunk[skip as usize..];
                                skip = 0;
                            }
                            let take = chunk.len().min(need - got);
                            if take > 0 {
                                out.extend_from_slice(&chunk[..take]);
                                got += take;
                            }
                        }
                    }
                    Ok(Some(Err(e))) => {
                        stream_err = Some(e.to_string());
                        break;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        stream_err = Some("Upstream stream timed out".to_owned());
                        break;
                    }
                }
            }
            if stream_err.is_none() && got == need {
                recycle.finish_if_clean(body).await;
            } else {
                drop(body);
                drop(recycle);
            }
            cursor += got as u64;
            if cursor > end {
                break;
            }
            if got > 0 {
                attempt = 0;
                continue;
            }
            if attempt < self.retry_delays_ms.len() {
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                attempt += 1;
                continue;
            }
            return Err(VirtualWebmError::new(
                502,
                stream_err.unwrap_or_else(|| {
                    format!("Upstream truncated ({}/{expected} bytes)", cursor - start)
                }),
            ));
        }

        Ok(out)
    }

    async fn fetch_webm_header_auto(
        &self,
        is_video: bool,
        total_size: u64,
        index_end: u64,
    ) -> Result<Vec<u8>, VirtualWebmError> {
        if total_size == 0 {
            return Err(VirtualWebmError::new(502, "Empty WebM stream"));
        }
        let max_byte = total_size - 1;
        if index_end > 0 {
            return self
                .fetch_range_bytes(is_video, 0, max_byte.min(index_end))
                .await;
        }
        let end0 = max_byte.min(HEADER_PROBE_END);
        let mut buf = self.fetch_range_bytes(is_video, 0, end0).await?;
        let need_end = scan_webm_cues_end(&buf, max_byte, end0);
        if need_end > end0 {
            let tail = self.fetch_range_bytes(is_video, end0 + 1, need_end).await?;
            buf.extend_from_slice(&tail);
        }
        Ok(buf)
    }
}

#[derive(Default)]
struct AudioClusterCache {
    entries: VecDeque<(u64, Bytes)>,
    inflight: HashMap<u64, broadcast::Sender<Result<Bytes, VirtualWebmError>>>,
}

struct AudioInflightGuard<'a> {
    cache: &'a Mutex<AudioClusterCache>,
    key: u64,
    armed: bool,
}

impl Drop for AudioInflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.inflight.remove(&self.key);
        }
    }
}

#[derive(Default)]
struct VideoClusterCache {
    entries: VecDeque<(u64, Bytes)>,
    total_bytes: usize,
    inflight: HashMap<u64, broadcast::Sender<Result<Bytes, VirtualWebmError>>>,
}

impl VideoClusterCache {
    fn insert(&mut self, key: u64, bytes: Bytes) {
        if self.entries.iter().any(|(k, _)| *k == key) {
            return;
        }
        let len = bytes.len();
        self.entries.push_back((key, bytes));
        self.total_bytes = self.total_bytes.saturating_add(len);
        while self.entries.len() > VIDEO_CLUSTER_CACHE_MAX
            || self.total_bytes > VIDEO_CLUSTER_CACHE_MAX_BYTES
        {
            let Some((_, ev)) = self.entries.pop_front() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(ev.len());
        }
    }
}

struct VideoInflightGuard<'a> {
    cache: &'a Mutex<VideoClusterCache>,
    key: u64,
    armed: bool,
}

impl Drop for VideoInflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.inflight.remove(&self.key);
        }
    }
}

struct VideoInflightGuardOwned {
    session: Arc<VirtualWebmSession>,
    key: u64,
    armed: bool,
}

impl Drop for VideoInflightGuardOwned {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self
                .session
                .video_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.inflight.remove(&self.key);
        }
    }
}

/// Live virtual WebM/Matroska muxing session supporting concurrent Range requests,
/// deduplicated audio and video cluster caching with lookahead prefetch, mid-slice resume,
/// immediate upstream cancellation on downstream drop, and single-flight upstream URL refresh.
pub struct VirtualWebmSession {
    pub layout: VirtualWebmLayout,
    upstream: UpstreamState,
    audio_cache: Mutex<AudioClusterCache>,
    video_cache: Mutex<VideoClusterCache>,
}

impl VirtualWebmSession {
    pub async fn create(opts: VirtualWebmOptions) -> Result<Arc<Self>, VirtualWebmError> {
        Self::create_with_delays(opts, DEFAULT_RETRY_DELAYS_MS.to_vec()).await
    }

    async fn create_with_delays(
        opts: VirtualWebmOptions,
        retry_delays_ms: Vec<u64>,
    ) -> Result<Arc<Self>, VirtualWebmError> {
        let upstream = UpstreamState {
            urls: Mutex::new(SharedUrls {
                video: opts.video_url,
                audio: opts.audio_url,
            }),
            headers: opts.headers,
            on_refresh: opts.on_refresh,
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_gen: AtomicU64::new(0),
            retry_delays_ms,
            pool: GuardedHttpPool::new(opts.allow_private),
            refused: Mutex::new([HashSet::new(), HashSet::new()]),
        };

        let (v_hdr, a_hdr) = tokio::try_join!(
            upstream.fetch_webm_header_auto(true, opts.video_size, opts.video_index_end),
            upstream.fetch_webm_header_auto(false, opts.audio_size, opts.audio_index_end),
        )?;

        let video_parsed = parse_webm_init_and_cues(&v_hdr, opts.video_size)?;
        let audio_parsed = parse_webm_init_and_cues(&a_hdr, opts.audio_size)?;
        let layout = build_virtual_webm_layout(&video_parsed, &audio_parsed, &opts.chapters)?;

        Ok(Arc::new(Self {
            layout,
            upstream,
            audio_cache: Mutex::new(AudioClusterCache::default()),
            video_cache: Mutex::new(VideoClusterCache::default()),
        }))
    }

    fn find_segment_index(&self, virt_offset: u64) -> Option<usize> {
        let segs = &self.layout.segments;
        if segs.is_empty() {
            return None;
        }
        let mut lo = 0usize;
        let mut hi = segs.len() - 1;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            if virt_offset < segs[mid].virt_start {
                if mid == 0 {
                    return None;
                }
                hi = mid - 1;
            } else if virt_offset > segs[mid].virt_end {
                lo = mid + 1;
            } else {
                return Some(mid);
            }
        }
        None
    }

    fn prefetch_upcoming(self: &Arc<Self>, from_idx: usize) {
        let segs = &self.layout.segments;
        let mut audio_n = 0usize;
        let mut video_n = 0usize;
        for seg in segs.iter().skip(from_idx + 1) {
            if audio_n >= PREFETCH_AHEAD_CLUSTERS && video_n >= PREFETCH_AHEAD_CLUSTERS {
                break;
            }
            match seg.kind {
                SegmentKind::Audio if audio_n < PREFETCH_AHEAD_CLUSTERS => {
                    audio_n += 1;
                    let key = seg.upstream_start;
                    let size = seg.size;
                    let already = {
                        let guard = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
                        guard.entries.iter().any(|(k, _)| *k == key)
                            || guard.inflight.contains_key(&key)
                    };
                    if !already {
                        let sess = Arc::clone(self);
                        tokio::spawn(async move {
                            let _ = sess.read_patched_audio_cluster(key, size).await;
                        });
                    }
                }
                SegmentKind::Video
                    if video_n < PREFETCH_AHEAD_CLUSTERS && seg.size <= VIDEO_CLUSTER_SEG_CAP =>
                {
                    video_n += 1;
                    let key = seg.upstream_start;
                    let size = seg.size;
                    let already = {
                        let guard = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
                        guard.entries.iter().any(|(k, _)| *k == key)
                            || guard.inflight.contains_key(&key)
                    };
                    if !already {
                        let sess = Arc::clone(self);
                        tokio::spawn(async move {
                            let _ = sess.read_video_cluster(key, size).await;
                        });
                    }
                }
                _ => {}
            }
        }
    }

    async fn read_video_cluster(
        &self,
        upstream_start: u64,
        size: u64,
    ) -> Result<Bytes, VirtualWebmError> {
        enum WaitMode {
            Hit(Bytes),
            Wait(broadcast::Receiver<Result<Bytes, VirtualWebmError>>),
            Fetch(broadcast::Sender<Result<Bytes, VirtualWebmError>>),
        }

        loop {
            let mode = {
                let mut cache = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pos) = cache.entries.iter().position(|(k, _)| *k == upstream_start) {
                    let (k, hit) = cache.entries.remove(pos).expect("valid pos");
                    let out = hit.clone();
                    cache.entries.push_back((k, hit));
                    WaitMode::Hit(out)
                } else if let Some(tx) = cache.inflight.get(&upstream_start) {
                    WaitMode::Wait(tx.subscribe())
                } else {
                    let (tx, _) = broadcast::channel(1);
                    cache.inflight.insert(upstream_start, tx.clone());
                    WaitMode::Fetch(tx)
                }
            };

            match mode {
                WaitMode::Hit(bytes) => return Ok(bytes),
                WaitMode::Wait(mut rx) => match rx.recv().await {
                    Ok(res) => return res,
                    Err(
                        broadcast::error::RecvError::Closed
                        | broadcast::error::RecvError::Lagged(_),
                    ) => {
                        continue;
                    }
                },
                WaitMode::Fetch(tx) => {
                    // Declared after `tx` so if this future is dropped on cancel, `guard`
                    // removes `upstream_start` from `inflight` before `tx` drops and wakes waiters.
                    let mut guard = VideoInflightGuard {
                        cache: &self.video_cache,
                        key: upstream_start,
                        armed: true,
                    };
                    let end = upstream_start.saturating_add(size).saturating_sub(1);
                    let res = self
                        .upstream
                        .fetch_range_bytes(true, upstream_start, end)
                        .await
                        .map(Bytes::from);
                    if res.is_ok() {
                        self.upstream.served(true, upstream_start, end + 1);
                    }
                    {
                        let mut cache = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
                        cache.inflight.remove(&upstream_start);
                        guard.armed = false;
                        if let Ok(ref bytes) = res {
                            cache.insert(upstream_start, bytes.clone());
                        }
                    }
                    let _ = tx.send(res.clone());
                    return res;
                }
            }
        }
    }

    /// Serves a video cluster `<= VIDEO_CLUSTER_SEG_CAP` through `VideoClusterCache`:
    /// - Cache hits and inflight prefetches/concurrent reads are served via `read_video_cluster`
    ///   (eliminating duplicate fetches and decoupling upstream sockets from downstream pause).
    /// - Cold misses register in `video_cache.inflight`, tee-stream `[local_start..=local_end]`
    ///   immediately to `tx` (preserving instant first-byte latency and immediate upstream cancel
    ///   on downstream drop), and populate `video_cache.entries` (draining any remaining cluster
    ///   tail in a background task on mid-cluster Range splits so the next Range hits RAM).
    async fn stream_video_cluster(
        self: &Arc<Self>,
        upstream_start: u64,
        size: u64,
        local_start: u64,
        local_end: u64,
        tx: &mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
    ) -> Result<(), io::Error> {
        enum Mode {
            Hit(Bytes),
            Inflight,
            ColdFetch(broadcast::Sender<Result<Bytes, VirtualWebmError>>),
        }

        let mode = {
            let mut cache = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = cache.entries.iter().position(|(k, _)| *k == upstream_start) {
                let (k, hit) = cache.entries.remove(pos).expect("valid pos");
                let out = hit.clone();
                cache.entries.push_back((k, hit));
                Mode::Hit(out)
            } else if let std::collections::hash_map::Entry::Vacant(e) =
                cache.inflight.entry(upstream_start)
            {
                let (bcast_tx, _) = broadcast::channel(1);
                e.insert(bcast_tx.clone());
                Mode::ColdFetch(bcast_tx)
            } else {
                Mode::Inflight
            }
        };

        match mode {
            Mode::Hit(cluster) => {
                let s = (local_start as usize).min(cluster.len());
                let e = ((local_end as usize) + 1).min(cluster.len());
                if s < e && tx.send(Ok(Frame::data(cluster.slice(s..e)))).await.is_err() {
                    return Ok(());
                }
                Ok(())
            }
            Mode::Inflight => {
                let cluster = self
                    .read_video_cluster(upstream_start, size)
                    .await
                    .map_err(io::Error::other)?;
                let s = (local_start as usize).min(cluster.len());
                let e = ((local_end as usize) + 1).min(cluster.len());
                if s < e && tx.send(Ok(Frame::data(cluster.slice(s..e)))).await.is_err() {
                    return Ok(());
                }
                Ok(())
            }
            Mode::ColdFetch(bcast_tx) => {
                // Declared after `bcast_tx` so dropping on downstream cancel removes the key
                // from `inflight` before `bcast_tx` drops and wakes any concurrent waiters.
                let mut guard = VideoInflightGuardOwned {
                    session: Arc::clone(self),
                    key: upstream_start,
                    armed: true,
                };
                let slice_end = upstream_start.saturating_add(size).saturating_sub(1);
                let mut full_buf = Vec::with_capacity(size as usize);
                let mut cursor = 0u64;
                let mut attempt = 0usize;
                let mut refreshed = false;

                while cursor < size && !tx.is_closed() {
                    let up_cursor = upstream_start + cursor;
                    let url = self.upstream.current_url(true);
                    let (target_url, use_query_range) =
                        build_range_request_target(&url, up_cursor, slice_end);
                    let mut req_headers = self.upstream.headers.clone();
                    if use_query_range {
                        remove_header(&mut req_headers, "range");
                    } else {
                        upsert_header(
                            &mut req_headers,
                            "range",
                            format!("bytes={up_cursor}-{slice_end}"),
                        );
                    }

                    let up = match self
                        .upstream
                        .pool
                        .open_stream(&target_url, req_headers, UPSTREAM_TIMEOUT)
                        .await
                    {
                        Ok(u) => u,
                        Err(err) => {
                            if err.status != 400
                                && err.status != 403
                                && attempt < self.upstream.retry_delays_ms.len()
                                && !tx.is_closed()
                            {
                                tokio::time::sleep(Duration::from_millis(
                                    self.upstream.retry_delays_ms[attempt],
                                ))
                                .await;
                                attempt += 1;
                                continue;
                            }
                            self.finish_video_inflight(&mut guard, &bcast_tx, Err(err.clone()));
                            return Err(io::Error::other(err));
                        }
                    };

                    if is_refresh_status(up.status)
                        && self.upstream.on_refresh.is_some()
                        && !refreshed
                        && self.upstream.claim_refresh(true, up_cursor)
                    {
                        drop(up);
                        refreshed = true;
                        if let Err(err) = self.upstream.refresh_single_flight().await {
                            self.finish_video_inflight(&mut guard, &bcast_tx, Err(err.clone()));
                            return Err(io::Error::other(err));
                        }
                        continue;
                    }
                    if is_retryable_status(up.status)
                        && attempt < self.upstream.retry_delays_ms.len()
                    {
                        drop(up);
                        tokio::time::sleep(Duration::from_millis(
                            self.upstream.retry_delays_ms[attempt],
                        ))
                        .await;
                        attempt += 1;
                        continue;
                    }
                    if !(200..300).contains(&up.status) {
                        let st = up.status;
                        drop(up);
                        let err =
                            VirtualWebmError::new(st, format!("Video upstream answered HTTP {st}"));
                        self.finish_video_inflight(&mut guard, &bcast_tx, Err(err.clone()));
                        return Err(io::Error::other(err));
                    }

                    let up_status = up.status;
                    let PooledUpstream {
                        mut body, recycle, ..
                    } = up;
                    let mut skip = if up_status == 200 && !use_query_range && up_cursor > 0 {
                        up_cursor
                    } else {
                        0
                    };
                    let mut written = 0u64;
                    let mut stream_err: Option<String> = None;

                    while cursor < size && !tx.is_closed() {
                        match tokio::time::timeout(UPSTREAM_TIMEOUT, body.frame()).await {
                            Ok(Some(Ok(frame))) => {
                                let Ok(mut chunk) = frame.into_data() else {
                                    continue;
                                };
                                if chunk.is_empty() {
                                    continue;
                                }
                                if skip > 0 {
                                    if (chunk.len() as u64) <= skip {
                                        skip -= chunk.len() as u64;
                                        continue;
                                    }
                                    chunk = chunk.slice(skip as usize..);
                                    skip = 0;
                                }
                                let rem = (size - cursor) as usize;
                                if chunk.len() > rem {
                                    chunk = chunk.slice(..rem);
                                }
                                let chunk_start = cursor;
                                let chunk_len = chunk.len() as u64;
                                let chunk_end = chunk_start + chunk_len - 1;
                                full_buf.extend_from_slice(&chunk);
                                cursor += chunk_len;
                                written += chunk_len;
                                self.upstream.served(
                                    true,
                                    upstream_start + chunk_start,
                                    upstream_start + cursor,
                                );

                                if chunk_start <= local_end && chunk_end >= local_start {
                                    let s = local_start.saturating_sub(chunk_start) as usize;
                                    let e = (local_end.min(chunk_end) - chunk_start + 1) as usize;
                                    let out_chunk = if s == 0 && e == chunk.len() {
                                        chunk
                                    } else {
                                        chunk.slice(s..e)
                                    };
                                    if tx.send(Ok(Frame::data(out_chunk))).await.is_err() {
                                        return Ok(());
                                    }
                                }

                                // Mid-cluster Range split: we already delivered all requested bytes;
                                // drain the remaining tail in the background so the complete cluster
                                // lands in RAM for the immediately following Range request.
                                if cursor > local_end && cursor < size {
                                    let sess = Arc::clone(self);
                                    tokio::spawn(async move {
                                        let mut guard = guard;
                                        let mut cur = cursor;
                                        let mut tail_err = false;
                                        while cur < size {
                                            match tokio::time::timeout(
                                                UPSTREAM_TIMEOUT,
                                                body.frame(),
                                            )
                                            .await
                                            {
                                                Ok(Some(Ok(f))) => {
                                                    if let Some(d) = f.data_ref() {
                                                        let rem = (size - cur) as usize;
                                                        let take = d.len().min(rem);
                                                        if take > 0 {
                                                            full_buf.extend_from_slice(&d[..take]);
                                                            cur += take as u64;
                                                        }
                                                    }
                                                }
                                                _ => {
                                                    tail_err = true;
                                                    break;
                                                }
                                            }
                                        }
                                        if !tail_err && cur == size {
                                            recycle.finish_if_clean(body).await;
                                        } else {
                                            drop(body);
                                            drop(recycle);
                                            if cur < size {
                                                match sess
                                                    .upstream
                                                    .fetch_range_bytes(
                                                        true,
                                                        upstream_start + cur,
                                                        slice_end,
                                                    )
                                                    .await
                                                {
                                                    Ok(rest) => {
                                                        full_buf.extend_from_slice(&rest);
                                                        cur = full_buf.len() as u64;
                                                    }
                                                    Err(err) => {
                                                        sess.finish_video_inflight(
                                                            &mut guard,
                                                            &bcast_tx,
                                                            Err(err),
                                                        );
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        if cur == size {
                                            // The track served the tail too, on this answer
                                            // or on the range read that completed it.
                                            sess.upstream.served(
                                                true,
                                                upstream_start + cursor,
                                                upstream_start + size,
                                            );
                                            sess.finish_video_inflight(
                                                &mut guard,
                                                &bcast_tx,
                                                Ok(Bytes::from(full_buf)),
                                            );
                                        } else {
                                            sess.finish_video_inflight(
                                                &mut guard,
                                                &bcast_tx,
                                                Err(VirtualWebmError::new(
                                                    502,
                                                    "Video cluster tail truncated",
                                                )),
                                            );
                                        }
                                    });
                                    return Ok(());
                                }
                            }
                            Ok(Some(Err(e))) => {
                                stream_err = Some(e.to_string());
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                stream_err = Some("Video upstream timed out".to_owned());
                                break;
                            }
                        }
                    }

                    if stream_err.is_none() && cursor == size && !tx.is_closed() {
                        recycle.finish_if_clean(body).await;
                    } else {
                        drop(body);
                        drop(recycle);
                    }

                    if tx.is_closed() {
                        return Ok(());
                    }
                    if cursor >= size {
                        self.finish_video_inflight(
                            &mut guard,
                            &bcast_tx,
                            Ok(Bytes::from(full_buf)),
                        );
                        return Ok(());
                    }
                    if written > 0 {
                        attempt = 0;
                        continue;
                    }
                    if attempt < self.upstream.retry_delays_ms.len() {
                        tokio::time::sleep(Duration::from_millis(
                            self.upstream.retry_delays_ms[attempt],
                        ))
                        .await;
                        attempt += 1;
                        continue;
                    }
                    let msg = stream_err.unwrap_or_else(|| {
                        format!(
                            "Video upstream truncated at {}/{}",
                            upstream_start + cursor,
                            slice_end
                        )
                    });
                    let err = VirtualWebmError::new(502, msg.clone());
                    self.finish_video_inflight(&mut guard, &bcast_tx, Err(err));
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, msg));
                }

                Ok(())
            }
        }
    }

    fn finish_video_inflight(
        &self,
        guard: &mut VideoInflightGuardOwned,
        bcast_tx: &broadcast::Sender<Result<Bytes, VirtualWebmError>>,
        res: Result<Bytes, VirtualWebmError>,
    ) {
        {
            let mut cache = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.inflight.remove(&guard.key);
            guard.armed = false;
            if let Ok(ref bytes) = res {
                cache.insert(guard.key, bytes.clone());
            }
        }
        let _ = bcast_tx.send(res);
    }

    async fn read_patched_audio_cluster(
        &self,
        upstream_start: u64,
        size: u64,
    ) -> Result<Bytes, VirtualWebmError> {
        enum WaitMode {
            Hit(Bytes),
            Wait(broadcast::Receiver<Result<Bytes, VirtualWebmError>>),
            Fetch(broadcast::Sender<Result<Bytes, VirtualWebmError>>),
        }

        loop {
            let mode = {
                let mut cache = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((_, hit)) = cache.entries.iter().find(|(k, _)| *k == upstream_start) {
                    WaitMode::Hit(hit.clone())
                } else if let Some(tx) = cache.inflight.get(&upstream_start) {
                    WaitMode::Wait(tx.subscribe())
                } else {
                    let (tx, _) = broadcast::channel(1);
                    cache.inflight.insert(upstream_start, tx.clone());
                    WaitMode::Fetch(tx)
                }
            };

            match mode {
                WaitMode::Hit(bytes) => return Ok(bytes),
                WaitMode::Wait(mut rx) => match rx.recv().await {
                    Ok(res) => return res,
                    Err(
                        broadcast::error::RecvError::Closed
                        | broadcast::error::RecvError::Lagged(_),
                    ) => {
                        continue;
                    }
                },
                WaitMode::Fetch(tx) => {
                    // Declared after `tx` so if this future is dropped on cancel, `guard`
                    // removes `upstream_start` from `inflight` before `tx` drops and wakes waiters.
                    let mut guard = AudioInflightGuard {
                        cache: &self.audio_cache,
                        key: upstream_start,
                        armed: true,
                    };
                    let end = upstream_start.saturating_add(size).saturating_sub(1);
                    let fetched = self
                        .upstream
                        .fetch_range_bytes(false, upstream_start, end)
                        .await;
                    if fetched.is_ok() {
                        self.upstream.served(false, upstream_start, end + 1);
                    }
                    let res = fetched
                        .map(|raw| Bytes::from(patch_audio_cluster_track_number(&raw, 0x82)));
                    {
                        let mut cache = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
                        cache.inflight.remove(&upstream_start);
                        guard.armed = false;
                        if let Ok(ref patched) = res
                            && !cache.entries.iter().any(|(k, _)| *k == upstream_start)
                        {
                            cache.entries.push_back((upstream_start, patched.clone()));
                            while cache.entries.len() > AUDIO_CLUSTER_CACHE_MAX {
                                cache.entries.pop_front();
                            }
                        }
                    }
                    let _ = tx.send(res.clone());
                    return res;
                }
            }
        }
    }

    async fn pipe_video_slice(
        &self,
        slice_start: u64,
        slice_end: u64,
        tx: &mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
    ) -> Result<(), io::Error> {
        let mut cursor = slice_start;
        let mut attempt = 0usize;
        let mut refreshed = false;

        while cursor <= slice_end && !tx.is_closed() {
            let url = self.upstream.current_url(true);
            let (target_url, use_query_range) = build_range_request_target(&url, cursor, slice_end);
            let mut req_headers = self.upstream.headers.clone();
            if use_query_range {
                remove_header(&mut req_headers, "range");
            } else {
                upsert_header(
                    &mut req_headers,
                    "range",
                    format!("bytes={cursor}-{slice_end}"),
                );
            }

            let up = match self
                .upstream
                .pool
                .open_stream(&target_url, req_headers, UPSTREAM_TIMEOUT)
                .await
            {
                Ok(u) => u,
                Err(err) => {
                    if err.status != 400
                        && err.status != 403
                        && attempt < self.upstream.retry_delays_ms.len()
                        && !tx.is_closed()
                    {
                        tokio::time::sleep(Duration::from_millis(
                            self.upstream.retry_delays_ms[attempt],
                        ))
                        .await;
                        attempt += 1;
                        continue;
                    }
                    return Err(io::Error::other(err));
                }
            };

            if is_refresh_status(up.status)
                && self.upstream.on_refresh.is_some()
                && !refreshed
                && self.upstream.claim_refresh(true, cursor)
            {
                drop(up);
                refreshed = true;
                self.upstream
                    .refresh_single_flight()
                    .await
                    .map_err(io::Error::other)?;
                continue;
            }
            if is_retryable_status(up.status) && attempt < self.upstream.retry_delays_ms.len() {
                drop(up);
                tokio::time::sleep(Duration::from_millis(
                    self.upstream.retry_delays_ms[attempt],
                ))
                .await;
                attempt += 1;
                continue;
            }
            let unexpected_full_200 = cursor > 0 && !use_query_range && up.status == 200;
            if !(200..300).contains(&up.status) || unexpected_full_200 {
                let st = up.status;
                drop(up);
                return Err(io::Error::other(VirtualWebmError::new(
                    st,
                    format!("Video upstream answered HTTP {st}"),
                )));
            }

            let up_status = up.status;
            let PooledUpstream {
                mut body, recycle, ..
            } = up;
            let mut skip = if up_status == 200 && !use_query_range && cursor > 0 {
                cursor
            } else {
                0
            };
            let need = slice_end - cursor + 1;
            let mut written = 0u64;
            let mut stream_err: Option<io::Error> = None;

            while written < need && !tx.is_closed() {
                match tokio::time::timeout(UPSTREAM_TIMEOUT, body.frame()).await {
                    Ok(Some(Ok(frame))) => {
                        if let Ok(mut chunk) = frame.into_data() {
                            if chunk.is_empty() {
                                continue;
                            }
                            if skip > 0 {
                                if (chunk.len() as u64) <= skip {
                                    skip -= chunk.len() as u64;
                                    continue;
                                }
                                chunk = chunk.slice(skip as usize..);
                                skip = 0;
                            }
                            let rem = (need - written) as usize;
                            let send_chunk = if chunk.len() > rem {
                                chunk.slice(..rem)
                            } else {
                                chunk
                            };
                            written += send_chunk.len() as u64;
                            if tx.send(Ok(Frame::data(send_chunk))).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                    Ok(Some(Err(e))) => {
                        stream_err = Some(io::Error::other(e.to_string()));
                        break;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        stream_err = Some(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Video upstream timed out",
                        ));
                        break;
                    }
                }
            }

            if stream_err.is_none() && written == need && !tx.is_closed() {
                recycle.finish_if_clean(body).await;
            } else {
                drop(body);
                drop(recycle);
            }

            self.upstream.served(true, cursor, cursor + written);
            cursor += written;
            if cursor > slice_end || tx.is_closed() {
                return Ok(());
            }
            if written > 0 {
                attempt = 0;
                continue;
            }
            if attempt < self.upstream.retry_delays_ms.len() {
                tokio::time::sleep(Duration::from_millis(
                    self.upstream.retry_delays_ms[attempt],
                ))
                .await;
                attempt += 1;
                continue;
            }
            return Err(stream_err.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("Video upstream truncated at {cursor}/{slice_end}"),
                )
            }));
        }

        Ok(())
    }

    fn prefetch_range_audio(self: &Arc<Self>, start_cursor: u64, range_end: u64) {
        let mut pref_cursor = start_cursor;
        let mut pref_count = 0usize;
        while pref_cursor <= range_end && pref_count < 3 {
            let Some(p_idx) = self.find_segment_index(pref_cursor) else {
                break;
            };
            let p_seg = &self.layout.segments[p_idx];
            if p_seg.kind == SegmentKind::Audio {
                let key = p_seg.upstream_start;
                let size = p_seg.size;
                let already = {
                    let guard = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
                    guard.entries.iter().any(|(k, _)| *k == key)
                        || guard.inflight.contains_key(&key)
                };
                if !already {
                    let sess = Arc::clone(self);
                    tokio::spawn(async move {
                        let _ = sess.read_patched_audio_cluster(key, size).await;
                    });
                }
                pref_count += 1;
            }
            pref_cursor = p_seg.virt_end + 1;
        }
    }

    async fn stream_range(
        self: &Arc<Self>,
        range: ParsedRange,
        tx: &mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
    ) {
        let mut cursor = range.start;
        let hdr_len = self.layout.header_buf.len() as u64;
        if cursor < hdr_len {
            let hdr_end = (range.end + 1).min(hdr_len);
            let slice = self
                .layout
                .header_buf
                .slice(cursor as usize..hdr_end as usize);
            if tx.send(Ok(Frame::data(slice))).await.is_err() {
                return;
            }
            cursor = hdr_end;
        }

        // Prefetch up to 3 audio clusters touched by this range so video streaming overlaps with audio fetches.
        self.prefetch_range_audio(cursor, range.end);

        while cursor <= range.end && !tx.is_closed() {
            let Some(idx) = self.find_segment_index(cursor) else {
                break;
            };
            self.prefetch_upcoming(idx);
            let seg = &self.layout.segments[idx];
            let seg_end = range.end.min(seg.virt_end);
            let local_start = cursor - seg.virt_start;
            let local_end = seg_end - seg.virt_start;

            match seg.kind {
                SegmentKind::Audio => {
                    match self
                        .read_patched_audio_cluster(seg.upstream_start, seg.size)
                        .await
                    {
                        Ok(cluster) => {
                            let slice = cluster.slice(local_start as usize..=local_end as usize);
                            if tx.send(Ok(Frame::data(slice))).await.is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(io::Error::other(err))).await;
                            return;
                        }
                    }
                }
                SegmentKind::Video => {
                    if seg.size <= VIDEO_CLUSTER_SEG_CAP {
                        if let Err(err) = self
                            .stream_video_cluster(
                                seg.upstream_start,
                                seg.size,
                                local_start,
                                local_end,
                                tx,
                            )
                            .await
                        {
                            let _ = tx.send(Err(err)).await;
                            return;
                        }
                    } else if let Err(err) = self
                        .pipe_video_slice(
                            seg.upstream_start + local_start,
                            seg.upstream_start + local_end,
                            tx,
                        )
                        .await
                    {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                }
            }
            cursor = seg_end + 1;
        }
    }

    /// Serves a `HEAD` or `GET` (full or `Range`) request against the virtual WebM/Matroska stream.
    pub async fn serve(
        self: Arc<Self>,
        method: &Method,
        range_header: Option<&str>,
    ) -> StreamProxyResponse {
        let total = self.layout.total_bytes;
        if *method == Method::HEAD {
            return StreamProxyResponse {
                status: 200,
                headers: vec![
                    (
                        "content-type".to_owned(),
                        self.layout.content_type.to_owned(),
                    ),
                    ("accept-ranges".to_owned(), "bytes".to_owned()),
                    ("content-length".to_owned(), total.to_string()),
                ],
                body: ProxyBody::Empty,
            };
        }

        let Some(range) = parse_range_header(range_header, total) else {
            return StreamProxyResponse {
                status: 416,
                headers: vec![("content-range".to_owned(), format!("bytes */{total}"))],
                body: ProxyBody::Empty,
            };
        };

        let status = if range.partial { 206 } else { 200 };
        let content_len = range.end - range.start + 1;
        let mut headers = vec![
            (
                "content-type".to_owned(),
                self.layout.content_type.to_owned(),
            ),
            ("accept-ranges".to_owned(), "bytes".to_owned()),
            ("content-length".to_owned(), content_len.to_string()),
        ];
        if status == 206 {
            headers.push((
                "content-range".to_owned(),
                format!("bytes {}-{}/{total}", range.start, range.end),
            ));
        }

        let (tx, mut rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(64);
        let session = Arc::clone(&self);
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = tx.closed() => {}
                _ = session.stream_range(range, &tx) => {}
            }
        });

        // The head waits for the first byte, so a range whose upstream fails before then can still
        // answer with a status. A connection closed without one reads as a dead peer to the player.
        let first = rx.recv().await;
        if let Some(Err(err)) = &first {
            return StreamProxyResponse::json_error(failed_range_status(err), &err.to_string());
        }
        let stream = futures_util::stream::unfold((first, rx), |(first, mut rx)| async move {
            let item = match first {
                Some(item) => item,
                None => rx.recv().await?,
            };
            Some((item, (None, rx)))
        });
        StreamProxyResponse {
            status,
            headers,
            body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn make_cluster(
        timecode: u64,
        payload_byte: u8,
        payload_len: usize,
        use_block_group: bool,
    ) -> Vec<u8> {
        let mut body = Vec::new();
        // Timecode element 0xe7
        body.extend_from_slice(&make_elem(0xe7, &encode_uint(timecode), None));
        let mut blk = vec![0x81, 0x00, 0x00, 0x80]; // track 1, rel time 0, keyframe
        blk.extend(std::iter::repeat_n(payload_byte, payload_len));
        if use_block_group {
            let block_el = make_elem(ID_BLOCK, &blk, None);
            body.extend_from_slice(&make_elem(ID_BLOCK_GROUP, &block_el, None));
        } else {
            body.extend_from_slice(&make_elem(ID_SIMPLE_BLOCK, &blk, None));
        }
        make_elem(ID_CLUSTER, &body, None)
    }

    fn make_synthetic_webm(track_uid: u64, clusters: &[(u64, Vec<u8>)]) -> (Vec<u8>, u64) {
        let ebml = build_ebml_header("webm");
        let info = make_elem(
            ID_INFO,
            &make_elem(0x2ad7b1, &encode_uint(1_000_000), None),
            None,
        );
        let mut track_entry_body = Vec::new();
        track_entry_body.extend_from_slice(&make_elem(ID_TRACK_NUMBER, &encode_uint(1), None));
        track_entry_body.extend_from_slice(&make_elem(ID_TRACK_UID, &encode_uint(track_uid), None));
        let tracks = make_elem(
            ID_TRACKS,
            &make_elem(ID_TRACK_ENTRY, &track_entry_body, None),
            None,
        );

        // Compute cues with 2-pass convergence
        let mut cues_len = 64u64;
        let cues = loop {
            let mut rel = info.len() as u64 + tracks.len() as u64 + cues_len;
            let mut pts = Vec::new();
            for (t, bytes) in clusters {
                pts.push((*t, rel));
                rel += bytes.len() as u64;
            }
            let c = build_cues_element(&pts);
            if c.len() as u64 == cues_len {
                break c;
            }
            cues_len = c.len() as u64;
        };

        let mut seg_body = Vec::new();
        seg_body.extend_from_slice(&info);
        seg_body.extend_from_slice(&tracks);
        seg_body.extend_from_slice(&cues);
        let index_end = (ebml.len() + encode_id(ID_SEGMENT).len() + 8 + seg_body.len() - 1) as u64;
        for (_, c) in clusters {
            seg_body.extend_from_slice(c);
        }

        let mut file = Vec::new();
        file.extend_from_slice(&ebml);
        file.extend_from_slice(&encode_id(ID_SEGMENT));
        file.extend_from_slice(&encode_vint_size(seg_body.len() as u64, Some(8)));
        file.extend_from_slice(&seg_body);
        (file, index_end)
    }

    #[test]
    fn patch_audio_cluster_rewrites_simple_block_and_block_group() {
        let c_simple = make_cluster(0, 0xaa, 8, false);
        let patched_simple = patch_audio_cluster_track_number(&c_simple, 0x82);
        assert_ne!(c_simple, patched_simple);
        assert!(
            patched_simple
                .windows(4)
                .any(|w| w == [0x82, 0x00, 0x00, 0x80])
        );
        assert!(
            !patched_simple
                .windows(4)
                .any(|w| w == [0x81, 0x00, 0x00, 0x80])
        );

        let c_group = make_cluster(1000, 0xbb, 8, true);
        let patched_group = patch_audio_cluster_track_number(&c_group, 0x82);
        assert!(
            patched_group
                .windows(4)
                .any(|w| w == [0x82, 0x00, 0x00, 0x80])
        );
        assert!(
            !patched_group
                .windows(4)
                .any(|w| w == [0x81, 0x00, 0x00, 0x80])
        );
    }

    #[tokio::test]
    async fn layout_interleaves_audio_before_video_and_serves_head_200_206_416() {
        let v_c0 = make_cluster(0, 0x11, 32, false);
        let v_c1 = make_cluster(5000, 0x22, 32, false);
        let a_c0 = make_cluster(0, 0xaa, 24, false);
        let a_c1 = make_cluster(5000, 0xbb, 24, true);

        let (v_file, v_idx_end) =
            make_synthetic_webm(100, &[(0, v_c0.clone()), (5000, v_c1.clone())]);
        let (a_file, a_idx_end) =
            make_synthetic_webm(200, &[(0, a_c0.clone()), (5000, a_c1.clone())]);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let vb = Arc::clone(&vb);
                        let ab = Arc::clone(&ab);
                        async move {
                            let data = if req.uri().path() == "/video" {
                                &vb
                            } else {
                                &ab
                            };
                            let range_hdr = req
                                .headers()
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            if let Some(r) = parse_range_header(Some(range_hdr), data.len() as u64)
                            {
                                let slice = data[r.start as usize..=r.end as usize].to_vec();
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::PARTIAL_CONTENT)
                                        .header(
                                            "content-range",
                                            format!("bytes {}-{}/{}", r.start, r.end, data.len()),
                                        )
                                        .header("content-length", slice.len().to_string())
                                        .body(Full::new(Bytes::from(slice)))
                                        .expect("resp"),
                                );
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(data.as_ref().clone())))
                                .expect("resp"))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let chapters = vec![
            Chapter {
                title: "Intro".to_owned(),
                start_sec: 0.0,
                end_sec: Some(5.0),
            },
            Chapter {
                title: "Main".to_owned(),
                start_sec: 5.0,
                end_sec: Some(10.0),
            },
        ];

        let session = VirtualWebmSession::create_with_delays(
            VirtualWebmOptions {
                video_url: format!("http://127.0.0.1:{port}/video"),
                video_size: v_bytes.len() as u64,
                video_index_end: v_idx_end,
                audio_url: format!("http://127.0.0.1:{port}/audio"),
                audio_size: a_bytes.len() as u64,
                audio_index_end: a_idx_end,
                chapters,
                headers: Vec::new(),
                allow_private: true,
                on_refresh: None,
            },
            vec![10, 20],
        )
        .await
        .expect("create session");

        // Chapters -> matroska content type; audio precedes video at timestamp 0 & 5000.
        assert_eq!(session.layout.content_type, "video/x-matroska");
        assert_eq!(session.layout.segments.len(), 4);
        assert_eq!(session.layout.segments[0].kind, SegmentKind::Audio);
        assert_eq!(session.layout.segments[1].kind, SegmentKind::Video);
        assert_eq!(session.layout.segments[2].kind, SegmentKind::Audio);
        assert_eq!(session.layout.segments[3].kind, SegmentKind::Video);

        let total = session.layout.total_bytes;

        // HEAD returns 200 with exact total length.
        let head = Arc::clone(&session).serve(&Method::HEAD, None).await;
        assert_eq!(head.status, 200);
        assert_eq!(
            head.header("content-length"),
            Some(total.to_string().as_str())
        );
        assert_eq!(head.header("content-type"), Some("video/x-matroska"));
        assert_eq!(head.header("accept-ranges"), Some("bytes"));

        // Invalid range -> 416
        let bad = Arc::clone(&session)
            .serve(&Method::GET, Some("bytes=9999999-"))
            .await;
        assert_eq!(bad.status, 416);

        // Non-range GET -> 200 full stream with patched audio track 2 (0x82) and exact video bytes.
        let full_resp = Arc::clone(&session).serve(&Method::GET, None).await;
        assert_eq!(full_resp.status, 200);
        let full_bytes = full_resp
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect full")
            .to_bytes();
        assert_eq!(full_bytes.len() as u64, total);

        let expected_a0 = patch_audio_cluster_track_number(&a_c0, 0x82);
        let expected_a1 = patch_audio_cluster_track_number(&a_c1, 0x82);
        let mut expected_all = Vec::new();
        expected_all.extend_from_slice(&session.layout.header_buf);
        expected_all.extend_from_slice(&expected_a0);
        expected_all.extend_from_slice(&v_c0);
        expected_all.extend_from_slice(&expected_a1);
        expected_all.extend_from_slice(&v_c1);
        assert_eq!(full_bytes.as_ref(), expected_all.as_slice());

        // Partial Range across header + audio + video boundary -> 206 exact slice.
        let start = session.layout.header_buf.len() as u64 - 8;
        let end = session.layout.segments[1].virt_start + 12;
        let range_hdr = format!("bytes={start}-{end}");
        let partial = Arc::clone(&session)
            .serve(&Method::GET, Some(&range_hdr))
            .await;
        assert_eq!(partial.status, 206);
        assert_eq!(
            partial.header("content-range"),
            Some(format!("bytes {start}-{end}/{total}").as_str())
        );
        let slice_bytes = partial
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect range")
            .to_bytes();
        assert_eq!(
            slice_bytes.as_ref(),
            &expected_all[start as usize..=end as usize]
        );

        srv.abort();
    }

    #[tokio::test]
    async fn recovers_from_mid_slice_upstream_drop_and_403_url_refresh() {
        let v_c0 = make_cluster(0, 0x5a, 256, false);
        let a_c0 = make_cluster(0, 0x3c, 64, false);
        let (v_file, v_idx_end) = make_synthetic_webm(10, &[(0, v_c0.clone())]);
        let (a_file, a_idx_end) = make_synthetic_webm(20, &[(0, a_c0.clone())]);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);

        // Raw TCP mock server that:
        // - Returns 206 for /video-old on header reads (start == 0)
        // - Returns 403 Forbidden on /video-old for cluster reads (start > v_idx_end)
        // - On /video-fresh first cluster request, sends headers claiming full length but drops
        //   the TCP socket after only 40 bytes (simulating mid-slice truncation!)
        // - On /video-fresh second request (resumed at exact byte offset cursor = start + 40),
        //   delivers the remaining bytes cleanly.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind raw mock");
        let port = listener.local_addr().expect("addr").port();
        let fresh_hits = Arc::new(AtomicUsize::new(0));
        let fresh_hits_srv = Arc::clone(&fresh_hits);
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                let fresh_hits = Arc::clone(&fresh_hits_srv);
                tokio::spawn(async move {
                    let mut req_buf = vec![0u8; 4096];
                    let Ok(n) = sock.read(&mut req_buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let text = String::from_utf8_lossy(&req_buf[..n]);
                    let first_line = text.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("/");
                    let range_val = text
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("range:"))
                        .and_then(|l| l.split_once(':'))
                        .map(|(_, v)| v.trim())
                        .unwrap_or("");

                    let data = if path.starts_with("/audio") { &ab } else { &vb };
                    let (start, end) = parse_range_header(Some(range_val), data.len() as u64)
                        .map(|r| (r.start, r.end))
                        .unwrap_or((0, data.len() as u64 - 1));

                    if path == "/video-old" && start > v_idx_end {
                        let _ = sock
                            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                        return;
                    }

                    let slice = &data[start as usize..=end as usize];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len(),
                        slice.len()
                    );
                    let _ = sock.write_all(header.as_bytes()).await;

                    if path == "/video-fresh" && start > v_idx_end {
                        let hit = fresh_hits.fetch_add(1, Ordering::SeqCst);
                        if hit == 0 && slice.len() > 40 {
                            // Truncate mid-slice and close connection abruptly!
                            let _ = sock.write_all(&slice[..40]).await;
                            let _ = sock.shutdown().await;
                            return;
                        }
                    }

                    let _ = sock.write_all(slice).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let refresh_calls_cb = Arc::clone(&refresh_calls);
        let fresh_video_url = format!("http://127.0.0.1:{port}/video-fresh");
        let on_refresh: RefreshUrlsFn = Arc::new(move || {
            let calls = Arc::clone(&refresh_calls_cb);
            let url = fresh_video_url.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(RefreshedUrls {
                    video_url: Some(url),
                    audio_url: None,
                })
            })
        });

        let session = VirtualWebmSession::create_with_delays(
            VirtualWebmOptions {
                video_url: format!("http://127.0.0.1:{port}/video-old"),
                video_size: v_bytes.len() as u64,
                video_index_end: v_idx_end,
                audio_url: format!("http://127.0.0.1:{port}/audio"),
                audio_size: a_bytes.len() as u64,
                audio_index_end: a_idx_end,
                chapters: Vec::new(),
                headers: Vec::new(),
                allow_private: true,
                on_refresh: Some(on_refresh),
            },
            vec![10, 20, 40],
        )
        .await
        .expect("create session");

        let v_seg = &session.layout.segments[1];
        assert_eq!(v_seg.kind, SegmentKind::Video);
        let range_hdr = format!("bytes={}-{}", v_seg.virt_start, v_seg.virt_end);
        let resp = Arc::clone(&session)
            .serve(&Method::GET, Some(&range_hdr))
            .await;
        assert_eq!(resp.status, 206);
        let got = resp
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect recovered slice")
            .to_bytes();

        assert_eq!(got.as_ref(), v_c0.as_slice());
        assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fresh_hits.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn auto_detects_webm_init_and_cues_including_beyond_64k() {
        assert_eq!(MAX_VIDEO_SPAN, 8 * 1024 * 1024);
        assert_eq!(AUDIO_CLUSTER_CACHE_MAX, 64);

        // Build a video WebM with ~4500 tiny clusters so Cues starts before 64 KiB
        // and extends well past 65,536 bytes, exercising the second auto-probe fetch.
        let mut v_clusters = Vec::with_capacity(4500);
        for i in 0..4500u64 {
            v_clusters.push((i * 1000, make_cluster(i * 1000, (i % 251) as u8, 4, false)));
        }
        let (v_file, v_idx_end) = make_synthetic_webm(101, &v_clusters);
        assert!(
            v_idx_end > HEADER_PROBE_END,
            "expected synthetic video Cues ({v_idx_end}) to exceed 64 KiB"
        );
        let a_c0 = make_cluster(0, 0xaa, 16, false);
        let (a_file, a_idx_end) = make_synthetic_webm(202, &[(0, a_c0.clone())]);
        assert!(a_idx_end < HEADER_PROBE_END);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let vb = Arc::clone(&vb);
                        let ab = Arc::clone(&ab);
                        async move {
                            let data = if req.uri().path() == "/video" {
                                &vb
                            } else {
                                &ab
                            };
                            let range_hdr = req
                                .headers()
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let r = parse_range_header(Some(range_hdr), data.len() as u64)
                                .expect("valid range");
                            let slice = data[r.start as usize..=r.end as usize].to_vec();
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {}-{}/{}", r.start, r.end, data.len()),
                                    )
                                    .header("content-length", slice.len().to_string())
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("resp"),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let session = tokio::time::timeout(
            Duration::from_secs(5),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: format!("http://127.0.0.1:{port}/video"),
                    video_size: v_bytes.len() as u64,
                    video_index_end: 0,
                    audio_url: format!("http://127.0.0.1:{port}/audio"),
                    audio_size: a_bytes.len() as u64,
                    audio_index_end: 0,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: true,
                    on_refresh: None,
                },
                vec![10],
            ),
        )
        .await
        .expect("create timeout")
        .expect("create with auto-detected cues");

        assert_eq!(session.layout.segments.len(), 4501);
        assert_eq!(session.layout.segments[0].kind, SegmentKind::Audio);
        assert_eq!(session.layout.segments[1].kind, SegmentKind::Video);

        let seg_audio = &session.layout.segments[0];
        let seg_video = &session.layout.segments[1];
        let range_hdr = format!("bytes={}-{}", seg_audio.virt_start, seg_video.virt_end);
        let resp = Arc::clone(&session)
            .serve(&Method::GET, Some(&range_hdr))
            .await;
        assert_eq!(resp.status, 206);
        let got =
            tokio::time::timeout(Duration::from_secs(5), resp.body.into_http_body().collect())
                .await
                .expect("collect timeout")
                .expect("collect body")
                .to_bytes();

        let mut expected = patch_audio_cluster_track_number(&a_c0, 0x82);
        expected.extend_from_slice(&v_clusters[0].1);
        assert_eq!(got.as_ref(), expected.as_slice());

        srv.abort();
    }

    #[tokio::test]
    async fn deduplicates_inflight_audio_fetches_and_reuses_keepalive_pool() {
        let v_c0 = make_cluster(0, 0x11, 32, false);
        let v_c1 = make_cluster(5000, 0x22, 32, false);
        let a_c0 = make_cluster(0, 0xaa, 24, false);
        let a_c1 = make_cluster(5000, 0xbb, 24, false);

        let (v_file, v_idx_end) =
            make_synthetic_webm(10, &[(0, v_c0.clone()), (5000, v_c1.clone())]);
        let (a_file, a_idx_end) =
            make_synthetic_webm(20, &[(0, a_c0.clone()), (5000, a_c1.clone())]);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);
        let tcp_conns = Arc::new(AtomicUsize::new(0));
        let audio_cluster0_hits = Arc::new(AtomicUsize::new(0));
        let total_reqs = Arc::new(AtomicUsize::new(0));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let tcp_conns_srv = Arc::clone(&tcp_conns);
        let audio_hits_srv = Arc::clone(&audio_cluster0_hits);
        let total_reqs_srv = Arc::clone(&total_reqs);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tcp_conns_srv.fetch_add(1, Ordering::SeqCst);
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                let audio_hits = Arc::clone(&audio_hits_srv);
                let total_reqs = Arc::clone(&total_reqs_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let vb = Arc::clone(&vb);
                        let ab = Arc::clone(&ab);
                        let audio_hits = Arc::clone(&audio_hits);
                        let total_reqs = Arc::clone(&total_reqs);
                        async move {
                            total_reqs.fetch_add(1, Ordering::SeqCst);
                            let is_audio = req.uri().path() == "/audio";
                            let data = if is_audio { &ab } else { &vb };
                            let range_hdr = req
                                .headers()
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let r = parse_range_header(Some(range_hdr), data.len() as u64)
                                .expect("valid range");
                            if is_audio && r.start == a_idx_end + 1 {
                                audio_hits.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(80)).await;
                            }
                            let slice = data[r.start as usize..=r.end as usize].to_vec();
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {}-{}/{}", r.start, r.end, data.len()),
                                    )
                                    .header("content-length", slice.len().to_string())
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("resp"),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let session = tokio::time::timeout(
            Duration::from_secs(5),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: format!("http://127.0.0.1:{port}/video"),
                    video_size: v_bytes.len() as u64,
                    video_index_end: v_idx_end,
                    audio_url: format!("http://127.0.0.1:{port}/audio"),
                    audio_size: a_bytes.len() as u64,
                    audio_index_end: a_idx_end,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: true,
                    on_refresh: None,
                },
                vec![10],
            ),
        )
        .await
        .expect("create timeout")
        .expect("create session");

        // Fire two concurrent Range requests for audio cluster 0 while it takes 80ms upstream.
        let a0_seg = &session.layout.segments[0];
        let a0_range = format!("bytes={}-{}", a0_seg.virt_start, a0_seg.virt_end);
        let (b1, b2) = tokio::time::timeout(Duration::from_secs(5), async {
            let (r1, r2) = tokio::join!(
                Arc::clone(&session).serve(&Method::GET, Some(&a0_range)),
                Arc::clone(&session).serve(&Method::GET, Some(&a0_range)),
            );
            tokio::join!(
                r1.body.into_http_body().collect(),
                r2.body.into_http_body().collect(),
            )
        })
        .await
        .expect("concurrent audio timeout");
        let expected_a0 = patch_audio_cluster_track_number(&a_c0, 0x82);
        assert_eq!(b1.expect("b1").to_bytes().as_ref(), expected_a0.as_slice());
        assert_eq!(b2.expect("b2").to_bytes().as_ref(), expected_a0.as_slice());
        assert_eq!(
            audio_cluster0_hits.load(Ordering::SeqCst),
            1,
            "concurrent requests for the same audio cluster must deduplicate to 1 upstream fetch"
        );

        // Fetch sequential video slices and confirm keep-alive sockets are reused across requests.
        for seg_idx in [1usize, 3usize] {
            let seg = &session.layout.segments[seg_idx];
            let range = format!("bytes={}-{}", seg.virt_start, seg.virt_end);
            let resp = Arc::clone(&session).serve(&Method::GET, Some(&range)).await;
            let _ =
                tokio::time::timeout(Duration::from_secs(5), resp.body.into_http_body().collect())
                    .await
                    .expect("video timeout")
                    .expect("video collect");
        }

        let conns = tcp_conns.load(Ordering::SeqCst);
        let reqs = total_reqs.load(Ordering::SeqCst);
        assert!(
            reqs >= 5 && conns < reqs,
            "expected keep-alive pool reuse (tcp_conns={conns}, total_reqs={reqs})"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn cancels_upstream_range_fetch_immediately_on_downstream_drop() {
        let v_c0 = make_cluster(0, 0x77, 1024, false);
        let a_c0 = make_cluster(0, 0x44, 32, false);
        let (v_file, v_idx_end) = make_synthetic_webm(10, &[(0, v_c0.clone())]);
        let (a_file, a_idx_end) = make_synthetic_webm(20, &[(0, a_c0.clone())]);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);
        let upstream_closed = Arc::new(tokio::sync::Notify::new());
        let upstream_closed_srv = Arc::clone(&upstream_closed);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                let upstream_closed = Arc::clone(&upstream_closed_srv);
                tokio::spawn(async move {
                    let mut req_buf = vec![0u8; 4096];
                    let Ok(n) = sock.read(&mut req_buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let text = String::from_utf8_lossy(&req_buf[..n]);
                    let path = text
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let range_val = text
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("range:"))
                        .and_then(|l| l.split_once(':'))
                        .map(|(_, v)| v.trim())
                        .unwrap_or("");
                    let data = if path == "/audio" { &ab } else { &vb };
                    let (start, end) = parse_range_header(Some(range_val), data.len() as u64)
                        .map(|r| (r.start, r.end))
                        .unwrap_or((0, data.len() as u64 - 1));
                    let slice = &data[start as usize..=end as usize];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len(),
                        slice.len()
                    );
                    let _ = sock.write_all(header.as_bytes()).await;

                    if path == "/video" && start > v_idx_end {
                        // Send first 16 bytes then stall indefinitely until peer drops the socket.
                        let _ = sock.write_all(&slice[..16.min(slice.len())]).await;
                        let mut drain = [0u8; 64];
                        let _ = sock.read(&mut drain).await;
                        upstream_closed.notify_one();
                        return;
                    }
                    let _ = sock.write_all(slice).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let session = tokio::time::timeout(
            Duration::from_secs(5),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: format!("http://127.0.0.1:{port}/video"),
                    video_size: v_bytes.len() as u64,
                    video_index_end: v_idx_end,
                    audio_url: format!("http://127.0.0.1:{port}/audio"),
                    audio_size: a_bytes.len() as u64,
                    audio_index_end: a_idx_end,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: true,
                    on_refresh: None,
                },
                vec![10],
            ),
        )
        .await
        .expect("create timeout")
        .expect("create session");

        let v_seg = &session.layout.segments[1];
        let range_hdr = format!("bytes={}-{}", v_seg.virt_start, v_seg.virt_end);
        let resp = Arc::clone(&session)
            .serve(&Method::GET, Some(&range_hdr))
            .await;
        assert_eq!(resp.status, 206);
        let mut body = resp.body.into_http_body();

        // Read the first chunk, then immediately drop the response body (simulating rapid scrub).
        let first = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first frame timeout");
        assert!(first.is_some());
        drop(body);

        // Upstream stalled socket must be cancelled promptly (well below 15s UPSTREAM_TIMEOUT).
        tokio::time::timeout(Duration::from_secs(2), upstream_closed.notified())
            .await
            .expect("upstream socket was not cancelled promptly on downstream drop");

        srv.abort();
    }

    /// How the upstream below answers a video media range (one that starts past the cues).
    #[derive(Clone, Copy)]
    enum MediaFailure {
        /// Answers 403, as googlevideo does for a range past about one minute of media.
        Refuse,
        /// Closes the connection without an answer.
        Reset,
        /// Ignores `Range` and answers 200 with the whole file.
        IgnoreRange,
    }

    /// Serves both synthetic files by `Range`, except video media ranges, which fail as `failure` says.
    async fn start_failing_media_upstream(
        video: Arc<Vec<u8>>,
        audio: Arc<Vec<u8>>,
        video_index_end: u64,
        failure: MediaFailure,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        const FORBIDDEN: &[u8] =
            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let video = Arc::clone(&video);
                let audio = Arc::clone(&audio);
                tokio::spawn(async move {
                    let mut req_buf = vec![0u8; 4096];
                    let n = match sock.read(&mut req_buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let text = String::from_utf8_lossy(&req_buf[..n]);
                    let path = text
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let range_val = text
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("range:"))
                        .and_then(|l| l.split_once(':'))
                        .map(|(_, v)| v.trim())
                        .unwrap_or("");
                    let data = if path == "/audio" { &audio } else { &video };
                    let (start, end) = parse_range_header(Some(range_val), data.len() as u64)
                        .map(|r| (r.start, r.end))
                        .unwrap_or((0, data.len() as u64 - 1));
                    let answer = if path == "/video" && start > video_index_end {
                        match failure {
                            MediaFailure::Refuse => FORBIDDEN.to_vec(),
                            MediaFailure::Reset => return,
                            MediaFailure::IgnoreRange => {
                                let mut answer = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    data.len()
                                )
                                .into_bytes();
                                answer.extend_from_slice(&data[..]);
                                answer
                            }
                        }
                    } else {
                        let slice = &data[start as usize..=end as usize];
                        let mut answer = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            data.len(),
                            slice.len()
                        )
                        .into_bytes();
                        answer.extend_from_slice(slice);
                        answer
                    };
                    if let Err(err) = sock.write_all(&answer).await {
                        eprintln!("test upstream write failed: {err}");
                    }
                });
            }
        });
        (port, srv)
    }

    #[tokio::test]
    async fn range_whose_upstream_fails_before_its_first_byte_answers_with_a_status() {
        let (a_file, a_idx_end) = make_synthetic_webm(
            2002,
            &[
                (0, make_cluster(0, 0xcc, 32, false)),
                (5000, make_cluster(5000, 0xdd, 32, false)),
            ],
        );
        let audio = Arc::new(a_file);
        // A refusal keeps the upstream's status. A connection that keeps failing has none, so 502.
        // A full 200 answer is no error status, so 502 too. The cold fetch of a small first
        // cluster skips a full 200 to the range, so the case uses a cluster above
        // `VIDEO_CLUSTER_SEG_CAP`: `pipe_video_slice` serves it and refuses the full 200.
        for (failure, first_cluster_len, expected, names) in [
            (MediaFailure::Refuse, 64, 403, Some("HTTP 403")),
            (MediaFailure::Reset, 64, 502, None),
            (
                MediaFailure::IgnoreRange,
                VIDEO_CLUSTER_SEG_CAP as usize,
                502,
                Some("HTTP 200"),
            ),
        ] {
            let (v_file, v_idx_end) = make_synthetic_webm(
                2001,
                &[
                    (0, make_cluster(0, 0x33, first_cluster_len, false)),
                    (5000, make_cluster(5000, 0x44, 64, false)),
                ],
            );
            let video = Arc::new(v_file);
            let (port, srv) = start_failing_media_upstream(
                Arc::clone(&video),
                Arc::clone(&audio),
                v_idx_end,
                failure,
            )
            .await;
            let session = tokio::time::timeout(
                Duration::from_secs(5),
                VirtualWebmSession::create_with_delays(
                    VirtualWebmOptions {
                        video_url: format!("http://127.0.0.1:{port}/video"),
                        video_size: video.len() as u64,
                        video_index_end: v_idx_end,
                        audio_url: format!("http://127.0.0.1:{port}/audio"),
                        audio_size: audio.len() as u64,
                        audio_index_end: a_idx_end,
                        chapters: Vec::new(),
                        headers: Vec::new(),
                        allow_private: true,
                        on_refresh: None,
                    },
                    vec![10, 20],
                ),
            )
            .await
            .expect("create timeout")
            .expect("create session");
            let first_video = session
                .layout
                .segments
                .iter()
                .find(|seg| seg.kind == SegmentKind::Video)
                .expect("video segment");
            let range_hdr = format!("bytes={}-", first_video.virt_start);
            let resp = tokio::time::timeout(
                Duration::from_secs(5),
                Arc::clone(&session).serve(&Method::GET, Some(&range_hdr)),
            )
            .await
            .expect("serve timeout");
            assert_eq!(
                resp.status, expected,
                "a range that failed before its first byte answers with a status, not a 206 head"
            );
            assert_eq!(resp.header("content-type"), Some("application/json"));
            // The body says why the range failed, with the upstream status when there is one.
            let body =
                tokio::time::timeout(Duration::from_secs(5), resp.body.into_http_body().collect())
                    .await
                    .expect("error body timeout")
                    .expect("collect error body")
                    .to_bytes();
            let body: serde_json::Value =
                serde_json::from_slice(&body).expect("error body is JSON");
            let error = body["error"].as_str().unwrap_or_default();
            assert!(
                !error.is_empty(),
                "the JSON error says why the range failed"
            );
            if let Some(names) = names {
                assert!(
                    error.contains(names),
                    "the error names the upstream answer: {error}"
                );
            }
            srv.abort();
        }
    }

    /// Whether the upstream refuses (403) a range: `(track, start, path and query)`.
    type Refuse = Arc<dyn Fn(&str, u64, &str) -> bool + Send + Sync>;

    /// Both tracks, each with a cluster at 0 s and a late cluster at 90 s, behind an upstream
    /// that answers `Range` requests with 206, except where `refuse` says 403.
    struct RefusingUpstream {
        base: String,
        video: Vec<u8>,
        video_index_end: u64,
        audio: Vec<u8>,
        audio_index_end: u64,
        srv: tokio::task::JoinHandle<()>,
    }

    impl Drop for RefusingUpstream {
        fn drop(&mut self) {
            self.srv.abort();
        }
    }

    /// One track with a cluster at 0 s and a late cluster at 90 s, and its index end.
    fn late_cluster_track(uid: u64, byte: u8) -> (Vec<u8>, u64) {
        make_synthetic_webm(
            uid,
            &[
                (0, make_cluster(0, byte, 64, false)),
                (90_000, make_cluster(90_000, byte + 1, 64, false)),
            ],
        )
    }

    async fn start_refusing_upstream(refuse: Refuse) -> RefusingUpstream {
        let (video, video_index_end) = late_cluster_track(3001, 0x31);
        let (audio, audio_index_end) = late_cluster_track(3002, 0xc1);
        let files = Arc::new((video.clone(), audio.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!(
            "http://127.0.0.1:{}",
            listener.local_addr().expect("addr").port()
        );
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let files = Arc::clone(&files);
                let refuse = Arc::clone(&refuse);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let is_video = req.uri().path().starts_with("/video");
                        let file = if is_video { &files.0 } else { &files.1 };
                        let len = file.len() as u64;
                        let (start, end) = req
                            .headers()
                            .get("range")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.strip_prefix("bytes="))
                            .and_then(|v| v.split_once('-'))
                            .and_then(|(s, e)| {
                                Some((s.parse::<u64>().ok()?, e.parse::<u64>().ok()?))
                            })
                            .unwrap_or((0, len - 1));
                        let end = end.min(len - 1);
                        let full = req.uri().path_and_query().map_or("", |p| p.as_str());
                        let track = if is_video { "video" } else { "audio" };
                        let answer = if refuse(track, start, full) {
                            Response::builder()
                                .status(StatusCode::FORBIDDEN)
                                .body(Full::new(Bytes::new()))
                        } else {
                            Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header("content-type", "video/webm")
                                .header("content-range", format!("bytes {start}-{end}/{len}"))
                                .body(Full::new(Bytes::copy_from_slice(
                                    &file[start as usize..=end as usize],
                                )))
                        };
                        async move { Ok::<_, std::convert::Infallible>(answer.expect("resp")) }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("refusing upstream connection: {err}");
                    }
                });
            }
        });
        RefusingUpstream {
            base,
            video,
            video_index_end,
            audio,
            audio_index_end,
            srv,
        }
    }

    /// Bytes of a cut answer that reach the client before its connection closes.
    const CUT_AFTER: usize = 40;

    /// The tracks of [`start_refusing_upstream`] over raw sockets, so that an answer can end
    /// early: the answer to a video range that starts at `cut_at` promises its whole length
    /// and closes the connection after `CUT_AFTER` bytes. Every other range answers 206, or
    /// 403 where `refuse` says so.
    async fn start_cutting_upstream(refuse: Refuse, cut_at: Arc<AtomicU64>) -> RefusingUpstream {
        let (video, video_index_end) = late_cluster_track(3001, 0x31);
        let (audio, audio_index_end) = late_cluster_track(3002, 0xc1);
        let files = Arc::new((video.clone(), audio.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!(
            "http://127.0.0.1:{}",
            listener.local_addr().expect("addr").port()
        );
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let files = Arc::clone(&files);
                let refuse = Arc::clone(&refuse);
                let cut_at = Arc::clone(&cut_at);
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            // The client closed before it sent a whole request.
                            Ok(0) => return,
                            Ok(n) => head.extend_from_slice(&buf[..n]),
                            Err(err) => {
                                eprintln!("cutting upstream request: {err}");
                                return;
                            }
                        }
                    }
                    let head = String::from_utf8_lossy(&head);
                    let target = head.split_whitespace().nth(1).unwrap_or("/");
                    let is_video = target.starts_with("/video");
                    let file = if is_video { &files.0 } else { &files.1 };
                    let len = file.len() as u64;
                    let range = head.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("range").then_some(value)
                    });
                    let (start, end) =
                        parse_range_header(range, len).map_or((0, len - 1), |r| (r.start, r.end));
                    let track = if is_video { "video" } else { "audio" };
                    let answer = if refuse(track, start, target) {
                        b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .to_vec()
                    } else {
                        let body = &file[start as usize..=end as usize];
                        let sent = if is_video && start == cut_at.load(Ordering::SeqCst) {
                            CUT_AFTER.min(body.len())
                        } else {
                            body.len()
                        };
                        let mut answer = format!(
                            "HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\n\
                             content-range: bytes {start}-{end}/{len}\r\n\
                             connection: close\r\n\r\n",
                            body.len()
                        )
                        .into_bytes();
                        answer.extend_from_slice(&body[..sent]);
                        answer
                    };
                    if let Err(err) = sock.write_all(&answer).await {
                        eprintln!("cutting upstream answer: {err}");
                        return;
                    }
                    if let Err(err) = sock.shutdown().await {
                        eprintln!("cutting upstream close: {err}");
                    }
                });
            }
        });
        RefusingUpstream {
            base,
            video,
            video_index_end,
            audio,
            audio_index_end,
            srv,
        }
    }

    async fn refusing_session(
        up: &RefusingUpstream,
        on_refresh: RefreshUrlsFn,
    ) -> Arc<VirtualWebmSession> {
        tokio::time::timeout(
            Duration::from_secs(5),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: format!("{}/video.webm", up.base),
                    video_size: up.video.len() as u64,
                    video_index_end: up.video_index_end,
                    audio_url: format!("{}/audio.webm", up.base),
                    audio_size: up.audio.len() as u64,
                    audio_index_end: up.audio_index_end,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: true,
                    on_refresh: Some(on_refresh),
                },
                vec![1, 1, 1],
            ),
        )
        .await
        .expect("create in time")
        .expect("create session")
    }

    fn late_segment(session: &VirtualWebmSession, kind: SegmentKind) -> VirtualSegment {
        session
            .layout
            .segments
            .iter()
            .find(|s| s.kind == kind && s.time == 90_000)
            .cloned()
            .expect("late segment")
    }

    /// Reads one segment of the virtual file as the player does; `None` when the read fails.
    async fn read_segment(
        session: &Arc<VirtualWebmSession>,
        seg: &VirtualSegment,
    ) -> Option<Bytes> {
        let range = format!("bytes={}-{}", seg.virt_start, seg.virt_end);
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            Arc::clone(session).serve(&Method::GET, Some(&range)),
        )
        .await
        .expect("serve in time");
        if resp.status != 206 {
            return None;
        }
        tokio::time::timeout(Duration::from_secs(5), resp.body.into_http_body().collect())
            .await
            .expect("body in time")
            .ok()
            .map(http_body_util::Collected::to_bytes)
    }

    // Vectors from app test/virtual-webm-refresh-once.test.js.
    #[tokio::test]
    async fn a_range_the_fresh_url_also_refuses_refreshes_once_per_track_not_per_retry() {
        let cut_video = Arc::new(AtomicU64::new(u64::MAX));
        let cut_audio = Arc::new(AtomicU64::new(u64::MAX));
        let (cv, ca) = (Arc::clone(&cut_video), Arc::clone(&cut_audio));
        let up = start_refusing_upstream(Arc::new(move |track, start, _| {
            let cut = if track == "video" { &cv } else { &ca };
            start >= cut.load(Ordering::SeqCst)
        }))
        .await;
        let refreshes = Arc::new(AtomicUsize::new(0));
        let (calls, base) = (Arc::clone(&refreshes), up.base.clone());
        let session = refusing_session(
            &up,
            Arc::new(move || {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let base = base.clone();
                Box::pin(async move {
                    Ok(RefreshedUrls {
                        video_url: Some(format!("{base}/video.webm?fresh={n}")),
                        audio_url: Some(format!("{base}/audio.webm?fresh={n}")),
                    })
                })
            }),
        )
        .await;
        let late_video = late_segment(&session, SegmentKind::Video);
        let late_audio = late_segment(&session, SegmentKind::Audio);
        cut_video.store(late_video.upstream_start, Ordering::SeqCst);
        cut_audio.store(late_audio.upstream_start, Ordering::SeqCst);
        // The player retries each refused range for its whole retry budget.
        for _ in 0..5 {
            assert!(read_segment(&session, &late_video).await.is_none());
        }
        for _ in 0..5 {
            assert!(read_segment(&session, &late_audio).await.is_none());
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_position_served_after_a_refusal_refreshes_again_when_its_url_expires_there_later() {
        let min_gen = Arc::new(AtomicU64::new(0));
        let floor = Arc::clone(&min_gen);
        let up = start_refusing_upstream(Arc::new(move |track, _, full| {
            let generation = Url::parse(&format!("http://up{full}"))
                .ok()
                .and_then(|u| {
                    u.query_pairs()
                        .find(|(k, _)| k == "gen")
                        .and_then(|(_, v)| v.parse::<u64>().ok())
                })
                .unwrap_or(0);
            track == "video" && generation < floor.load(Ordering::SeqCst)
        }))
        .await;
        let refreshes = Arc::new(AtomicUsize::new(0));
        let (calls, base) = (Arc::clone(&refreshes), up.base.clone());
        let session = refusing_session(
            &up,
            Arc::new(move || {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let base = base.clone();
                Box::pin(async move {
                    Ok(RefreshedUrls {
                        video_url: Some(format!("{base}/video.webm?gen={n}")),
                        audio_url: None,
                    })
                })
            }),
        )
        .await;
        let seg = late_segment(&session, SegmentKind::Video);
        let start = seg.upstream_start as usize;
        let want = &up.video[start..start + seg.size as usize];
        for generation in [1, 2] {
            min_gen.store(generation, Ordering::SeqCst);
            // The cluster leaves the cache, as eviction does, so the read goes upstream again.
            session
                .video_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
            let got = read_segment(&session, &seg).await;
            assert_eq!(got.as_deref(), Some(want));
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
        // The URL expires there again and the fresh URL refuses too: one refresh, not one per
        // player retry.
        min_gen.store(4, Ordering::SeqCst);
        for _ in 0..2 {
            session
                .video_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
            read_segment(&session, &seg).await;
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 3);
    }

    // Native only: the app has no cluster cache, so it reads no cluster tail in the background.
    #[tokio::test]
    async fn a_position_served_by_a_cluster_tail_read_refreshes_again_when_its_url_expires() {
        let min_gen = Arc::new(AtomicU64::new(0));
        let cut_at = Arc::new(AtomicU64::new(u64::MAX));
        let (floor, cut) = (Arc::clone(&min_gen), Arc::clone(&cut_at));
        // A stale URL refuses the video ranges that start past the cut.
        let up = start_cutting_upstream(
            Arc::new(move |track, start, full| {
                let generation = full
                    .rsplit_once("gen=")
                    .and_then(|(_, v)| v.parse::<u64>().ok())
                    .unwrap_or(0);
                track == "video"
                    && start > cut.load(Ordering::SeqCst)
                    && generation < floor.load(Ordering::SeqCst)
            }),
            Arc::clone(&cut_at),
        )
        .await;
        let refreshes = Arc::new(AtomicUsize::new(0));
        let (calls, base) = (Arc::clone(&refreshes), up.base.clone());
        let session = refusing_session(
            &up,
            Arc::new(move || {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let base = base.clone();
                Box::pin(async move {
                    Ok(RefreshedUrls {
                        video_url: Some(format!("{base}/video.webm?gen={n}")),
                        audio_url: None,
                    })
                })
            }),
        )
        .await;
        let seg = late_segment(&session, SegmentKind::Video);
        assert!(
            seg.size > CUT_AFTER as u64,
            "the cut falls inside the cluster"
        );
        cut_at.store(seg.upstream_start, Ordering::SeqCst);
        let start = seg.upstream_start as usize;
        let want = &up.video[start..start + seg.size as usize];
        // The player asks for the first 16 bytes of the cluster, so the session reads the
        // tail in the background.
        let head = VirtualSegment {
            virt_end: seg.virt_start + 15,
            ..seg.clone()
        };
        for generation in [1, 2] {
            min_gen.store(generation, Ordering::SeqCst);
            // The cluster leaves the cache, as eviction does, so the read goes upstream again.
            session
                .video_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
            // The answer ends after `CUT_AFTER` bytes. The tail read asks again from there,
            // where the URL has expired; it refreshes and completes the cluster.
            let got = read_segment(&session, &head).await;
            assert_eq!(got.as_deref(), Some(&want[..16]));
            let got = read_segment(&session, &seg).await;
            assert_eq!(got.as_deref(), Some(want));
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
        // The URL expires at the tail again and the fresh URL refuses too: one refresh for
        // that position, not one per player retry.
        min_gen.store(u64::MAX, Ordering::SeqCst);
        session
            .video_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .clear();
        let got = read_segment(&session, &head).await;
        assert_eq!(got.as_deref(), Some(&want[..16]));
        for _ in 0..3 {
            assert!(read_segment(&session, &seg).await.is_none());
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn pooled_client_preserves_ssrf_guards() {
        let err_loopback = tokio::time::timeout(
            Duration::from_secs(2),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: "http://127.0.0.1:9/video".to_owned(),
                    video_size: 1000,
                    video_index_end: 100,
                    audio_url: "http://127.0.0.1:9/audio".to_owned(),
                    audio_size: 1000,
                    audio_index_end: 100,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: false,
                    on_refresh: None,
                },
                vec![10],
            ),
        )
        .await
        .expect("ssrf loopback timeout")
        .err()
        .expect("loopback must be refused when allow_private is false");
        assert_eq!(err_loopback.status, 403);

        let err_link_local = tokio::time::timeout(
            Duration::from_secs(2),
            VirtualWebmSession::create_with_delays(
                VirtualWebmOptions {
                    video_url: "http://169.254.169.254/latest/meta-data".to_owned(),
                    video_size: 1000,
                    video_index_end: 100,
                    audio_url: "http://169.254.169.254/latest/meta-data".to_owned(),
                    audio_size: 1000,
                    audio_index_end: 100,
                    chapters: Vec::new(),
                    headers: Vec::new(),
                    allow_private: true,
                    on_refresh: None,
                },
                vec![10],
            ),
        )
        .await
        .expect("ssrf link-local timeout")
        .err()
        .expect("link-local must always be refused");
        assert_eq!(err_link_local.status, 403);
    }

    #[test]
    fn build_layout_aligns_cues_to_covering_audio_and_builds_googlevideo_range_target() {
        let v_c0 = make_cluster(0, 0x11, 24, false);
        let v_c5 = make_cluster(5_000, 0x22, 24, false);
        let v_c10 = make_cluster(10_000, 0x33, 24, false);
        let v_c15 = make_cluster(15_000, 0x44, 24, false);
        let a_c0 = make_cluster(0, 0xaa, 16, false);
        let a_c10 = make_cluster(10_000, 0xbb, 16, false);

        let (v_file, v_idx_end) = make_synthetic_webm(
            3001,
            &[(0, v_c0), (5_000, v_c5), (10_000, v_c10), (15_000, v_c15)],
        );
        let (a_file, a_idx_end) = make_synthetic_webm(3002, &[(0, a_c0), (10_000, a_c10)]);

        let v_parsed =
            parse_webm_init_and_cues(&v_file[..=v_idx_end as usize], v_file.len() as u64)
                .expect("parse video");
        let a_parsed =
            parse_webm_init_and_cues(&a_file[..=a_idx_end as usize], a_file.len() as u64)
                .expect("parse audio");
        let layout = build_virtual_webm_layout(&v_parsed, &a_parsed, &[]).expect("build layout");

        let parsed_out =
            parse_webm_init_and_cues(&layout.header_buf, layout.total_bytes).expect("parse output");
        let audio0 = layout
            .segments
            .iter()
            .find(|s| s.kind == SegmentKind::Audio && s.time == 0)
            .expect("audio@0");
        let audio10 = layout
            .segments
            .iter()
            .find(|s| s.kind == SegmentKind::Audio && s.time == 10_000)
            .expect("audio@10000");

        // Cues at 0 and 5000 both land on audio@0; cues at 10000 and 15000 land on audio@10000.
        assert_eq!(parsed_out.clusters.len(), 2);
        assert_eq!(parsed_out.clusters[0].start, audio0.virt_start);
        assert_eq!(parsed_out.clusters[1].start, audio10.virt_start);

        let (gv_url, gv_query) = build_range_request_target(
            "https://rr3---sn-ab5l6nzy.googlevideo.com/videoplayback?expire=999&itag=248&range=0-100",
            1024,
            4095,
        );
        assert!(gv_query);
        assert!(gv_url.contains("range=1024-4095"));
        assert_eq!(
            gv_url.matches("range=").count(),
            1,
            "existing range query param must be replaced cleanly"
        );

        let (local_url, local_query) =
            build_range_request_target("http://127.0.0.1:8174/video.webm", 1024, 4095);
        assert!(!local_query);
        assert_eq!(local_url, "http://127.0.0.1:8174/video.webm");
    }

    #[test]
    fn video_cues_point_to_covering_audio_cluster_for_clean_seeks() {
        let v_c0 = make_cluster(0, 0x11, 32, false);
        let v_c1 = make_cluster(5000, 0x22, 32, false);
        let a_c0 = make_cluster(0, 0xaa, 24, false);
        let a_c1 = make_cluster(4500, 0xbb, 24, false);
        let (v_file, _) = make_synthetic_webm(1, &[(0, v_c0), (5000, v_c1)]);
        let (a_file, _) = make_synthetic_webm(2, &[(0, a_c0), (4500, a_c1)]);
        let v_parsed = parse_webm_init_and_cues(&v_file, v_file.len() as u64).expect("v");
        let a_parsed = parse_webm_init_and_cues(&a_file, a_file.len() as u64).expect("a");
        let layout = build_virtual_webm_layout(&v_parsed, &a_parsed, &[]).expect("layout");
        let parsed = parse_webm_init_and_cues(&layout.header_buf, layout.total_bytes)
            .expect("parse virtual header");
        // Segments: [0]=A(0), [1]=V(0), [2]=A(4500), [3]=V(5000).
        // Each video CuePoint must land on the covering audio cluster so seeks keep audio.
        assert_eq!(parsed.clusters.len(), 2);
        assert_eq!(parsed.clusters[0].start, layout.segments[0].virt_start);
        assert_eq!(parsed.clusters[1].start, layout.segments[2].virt_start);
    }

    #[test]
    fn googlevideo_range_rewrite_uses_query_param_and_leaves_other_urls_unchanged() {
        let gv = "https://rr3---sn-ab5l6nzy.googlevideo.com/videoplayback?expire=1700000000&itag=248&clen=5000000";
        let (rewritten, used_query) = build_range_request_target(gv, 0, 65_535);
        assert!(used_query);
        let parsed = Url::parse(&rewritten).expect("valid rewritten url");
        let range_vals: Vec<String> = parsed
            .query_pairs()
            .filter(|(k, _)| k == "range")
            .map(|(_, v)| v.into_owned())
            .collect();
        assert_eq!(range_vals, vec!["0-65535"]);

        // Rewriting a URL that already carries `&range=` replaces it rather than duplicating it.
        let (replaced, used_query2) = build_range_request_target(&rewritten, 65_536, 131_071);
        assert!(used_query2);
        let parsed2 = Url::parse(&replaced).expect("valid replaced url");
        let range_vals2: Vec<String> = parsed2
            .query_pairs()
            .filter(|(k, _)| k == "range")
            .map(|(_, v)| v.into_owned())
            .collect();
        assert_eq!(range_vals2, vec!["65536-131071"]);

        // Non-videoplayback path on googlevideo.com and non-googlevideo hosts stay untouched.
        let other_path = "https://rr1---sn-test.googlevideo.com/initcwndbps?id=1";
        assert_eq!(
            build_range_request_target(other_path, 0, 100),
            (other_path.to_owned(), false)
        );
        let other_host = "https://cdn.example.com/videoplayback?id=1";
        assert_eq!(
            build_range_request_target(other_host, 0, 100),
            (other_host.to_owned(), false)
        );
    }

    #[test]
    fn timestamp_skew_interleaving_places_audio_within_500ms_before_video() {
        let v_c0 = make_cluster(0, 0x11, 32, false);
        let v_c1 = make_cluster(10_000, 0x22, 32, false);
        let v_c2 = make_cluster(20_000, 0x33, 32, false);
        let v_c3 = make_cluster(30_000, 0x44, 32, false);

        let a_c0 = make_cluster(0, 0xa0, 24, false);
        let a_c1 = make_cluster(10_001, 0xa1, 24, false); // +1 ms skew
        let a_c2 = make_cluster(20_500, 0xa2, 24, false); // +500 ms boundary
        let a_c3 = make_cluster(29_000, 0xa3, 24, false); // covering audio before 30000
        let a_c4 = make_cluster(30_501, 0xa4, 24, false); // +501 ms -> stays after video

        let (v_file, _) = make_synthetic_webm(
            1,
            &[(0, v_c0), (10_000, v_c1), (20_000, v_c2), (30_000, v_c3)],
        );
        let (a_file, _) = make_synthetic_webm(
            2,
            &[
                (0, a_c0),
                (10_001, a_c1),
                (20_500, a_c2),
                (29_000, a_c3),
                (30_501, a_c4),
            ],
        );
        let v_parsed = parse_webm_init_and_cues(&v_file, v_file.len() as u64).expect("v");
        let a_parsed = parse_webm_init_and_cues(&a_file, a_file.len() as u64).expect("a");
        let layout = build_virtual_webm_layout(&v_parsed, &a_parsed, &[]).expect("layout");

        let order: Vec<(SegmentKind, u64)> =
            layout.segments.iter().map(|s| (s.kind, s.time)).collect();
        assert_eq!(
            order,
            vec![
                (SegmentKind::Audio, 0),
                (SegmentKind::Video, 0),
                (SegmentKind::Audio, 10_001),
                (SegmentKind::Video, 10_000),
                (SegmentKind::Audio, 20_500),
                (SegmentKind::Video, 20_000),
                (SegmentKind::Audio, 29_000),
                (SegmentKind::Video, 30_000),
                (SegmentKind::Audio, 30_501),
            ]
        );

        let parsed = parse_webm_init_and_cues(&layout.header_buf, layout.total_bytes)
            .expect("parse virtual header");
        assert_eq!(parsed.clusters.len(), 4);
        // Video@10000 cue must point to Audio@10001 (index 2), NOT Audio@0 (10s backward).
        assert_eq!(parsed.clusters[0].start, layout.segments[0].virt_start);
        assert_eq!(parsed.clusters[1].start, layout.segments[2].virt_start);
        assert_eq!(parsed.clusters[2].start, layout.segments[4].virt_start);
        assert_eq!(parsed.clusters[3].start, layout.segments[6].virt_start);
    }

    #[tokio::test]
    async fn video_cluster_cache_deduplicates_concurrent_and_mid_cluster_splits() {
        let v_c0 = make_cluster(0, 0x55, 256, false);
        let a_c0 = make_cluster(0, 0xaa, 32, false);
        let (v_file, v_idx_end) = make_synthetic_webm(10, &[(0, v_c0.clone())]);
        let (a_file, a_idx_end) = make_synthetic_webm(20, &[(0, a_c0.clone())]);

        let v_bytes = Arc::new(v_file);
        let a_bytes = Arc::new(a_file);
        let video_cluster0_hits = Arc::new(AtomicUsize::new(0));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let vb = Arc::clone(&v_bytes);
        let ab = Arc::clone(&a_bytes);
        let v_hits_srv = Arc::clone(&video_cluster0_hits);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                let v_hits = Arc::clone(&v_hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let vb = Arc::clone(&vb);
                        let ab = Arc::clone(&ab);
                        let v_hits = Arc::clone(&v_hits);
                        async move {
                            let is_video = req.uri().path() == "/video";
                            let data = if is_video { &vb } else { &ab };
                            let range_hdr = req
                                .headers()
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let r = parse_range_header(Some(range_hdr), data.len() as u64)
                                .expect("valid range");
                            if is_video && r.start > v_idx_end {
                                v_hits.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(60)).await;
                            }
                            let slice = data[r.start as usize..=r.end as usize].to_vec();
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {}-{}/{}", r.start, r.end, data.len()),
                                    )
                                    .header("content-length", slice.len().to_string())
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("resp"),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let session = VirtualWebmSession::create_with_delays(
            VirtualWebmOptions {
                video_url: format!("http://127.0.0.1:{port}/video"),
                video_size: v_bytes.len() as u64,
                video_index_end: v_idx_end,
                audio_url: format!("http://127.0.0.1:{port}/audio"),
                audio_size: a_bytes.len() as u64,
                audio_index_end: a_idx_end,
                chapters: Vec::new(),
                headers: Vec::new(),
                allow_private: true,
                on_refresh: None,
            },
            vec![10],
        )
        .await
        .expect("create session");

        let v_seg = &session.layout.segments[1];
        assert_eq!(v_seg.kind, SegmentKind::Video);
        let mid = v_seg.virt_start + (v_seg.size / 2);
        let first_half = format!("bytes={}-{}", v_seg.virt_start, mid - 1);
        let second_half = format!("bytes={}-{}", mid, v_seg.virt_end);
        let full_range = format!("bytes={}-{}", v_seg.virt_start, v_seg.virt_end);

        // Fire concurrent requests across the same video cluster (full + both halves).
        let (ba, bb, bc) = tokio::time::timeout(Duration::from_secs(5), async {
            let (r_a, r_b, r_c) = tokio::join!(
                Arc::clone(&session).serve(&Method::GET, Some(&first_half)),
                Arc::clone(&session).serve(&Method::GET, Some(&second_half)),
                Arc::clone(&session).serve(&Method::GET, Some(&full_range)),
            );
            tokio::join!(
                r_a.body.into_http_body().collect(),
                r_b.body.into_http_body().collect(),
                r_c.body.into_http_body().collect(),
            )
        })
        .await
        .expect("concurrent video timeout");

        let mut combined = ba.expect("ba").to_bytes().to_vec();
        combined.extend_from_slice(&bb.expect("bb").to_bytes());
        assert_eq!(combined, v_c0);
        assert_eq!(bc.expect("bc").to_bytes().as_ref(), v_c0.as_slice());
        assert_eq!(
            video_cluster0_hits.load(Ordering::SeqCst),
            1,
            "concurrent & split requests for the same video cluster must deduplicate to 1 upstream fetch"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn guarded_http_pool_expires_idle_sockets_without_follow_up_requests() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (eof_tx, eof_rx) = tokio::sync::oneshot::channel::<()>();

        let srv = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 2048];
            let Ok(n) = stream.read(&mut buf).await else {
                return;
            };
            if n == 0 {
                return;
            }
            if stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                )
                .await
                .is_err()
            {
                return;
            }
            // Hold the keep-alive socket open until the client's idle reaper closes it.
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        let _ = eof_tx.send(());
                        return;
                    }
                    Ok(_) => {}
                }
            }
        });

        let pool = GuardedHttpPool::with_limits(true, 8, Duration::from_millis(50));
        let url = Url::parse(&format!("http://127.0.0.1:{port}/one-off")).expect("url");
        let up = tokio::time::timeout(
            Duration::from_secs(5),
            pool.send_with_body(&Method::GET, &url, &[], Bytes::new()),
        )
        .await
        .expect("request timeout")
        .ok()
        .expect("pooled response");
        assert_eq!(up.status, 200);
        let body_bytes = tokio::time::timeout(Duration::from_secs(5), up.body.collect())
            .await
            .expect("collect timeout")
            .expect("collect")
            .to_bytes();
        assert_eq!(body_bytes.as_ref(), b"ok");
        up.recycle.checkin_if_open();
        assert_eq!(pool.idle_origin_count(), 1);

        // Without sending any second request, the reaper must close the idle TCP connection and
        // evict the origin bucket from the pool map.
        tokio::time::timeout(Duration::from_secs(5), eof_rx)
            .await
            .expect("idle socket was not closed after idle_ttl without a second request")
            .expect("server eof signal");

        let deadline = Instant::now()
            .checked_add(Duration::from_secs(5))
            .expect("deadline");
        while pool.idle_origin_count() != 0 {
            assert!(
                Instant::now() < deadline,
                "idle origin bucket remained in pool map after idle_ttl expiry"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        srv.abort();
    }

    #[test]
    fn guarded_http_pool_reaper_recovers_after_tokio_runtime_shutdown() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind std listener");
        let port = listener.local_addr().expect("addr").port();
        let (eof1_tx, eof1_rx) = tokio::sync::oneshot::channel::<()>();
        let (eof2_tx, eof2_rx) = tokio::sync::oneshot::channel::<()>();

        // Independent OS-thread upstream server that serves two sequential keep-alive connections
        // and signals EOF as soon as each client connection closes.
        let srv_thread = std::thread::spawn(move || {
            for eof_tx in [eof1_tx, eof2_tx] {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                let mut req_buf = Vec::new();
                let mut chunk = [0u8; 512];
                while !req_buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => req_buf.extend_from_slice(&chunk[..n]),
                    }
                }
                if stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                    )
                    .is_err()
                {
                    return;
                }
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => {
                            let _ = eof_tx.send(());
                            break;
                        }
                        Ok(_) => {}
                    }
                }
            }
        });

        let pool = GuardedHttpPool::with_limits(true, 8, Duration::from_millis(60));
        let url1 = Url::parse(&format!("http://127.0.0.1:{port}/rt1")).expect("url1");
        let url2 = Url::parse(&format!("http://127.0.0.1:{port}/rt2")).expect("url2");

        // Runtime 1 checks in an idle socket, then shuts down while its reaper is still sleeping.
        let rt1 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build rt1");
        rt1.block_on(async {
            let up = tokio::time::timeout(
                Duration::from_secs(5),
                pool.send_with_body(&Method::GET, &url1, &[], Bytes::new()),
            )
            .await
            .expect("rt1 request timeout")
            .ok()
            .expect("rt1 pooled response");
            assert_eq!(up.status, 200);
            let body = tokio::time::timeout(Duration::from_secs(5), up.body.collect())
                .await
                .expect("rt1 collect timeout")
                .expect("rt1 collect")
                .to_bytes();
            assert_eq!(body.as_ref(), b"ok");
            up.recycle.checkin_if_open();
            assert_eq!(pool.idle_origin_count(), 1);
        });
        drop(rt1);

        // Cancellation of Runtime 1's reaper must release reaper ownership and drain stale Runtime 1
        // idle sockets immediately.
        assert_eq!(
            pool.idle_origin_count(),
            0,
            "runtime shutdown must clear idle buckets via ReaperGuard"
        );

        // Runtime 2 reuses the same process-wide pool and checks in a new idle socket; a fresh
        // reaper on Runtime 2 must close it after idle_ttl with no follow-up request.
        let rt2 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build rt2");
        rt2.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), eof1_rx)
                .await
                .expect("rt1 idle socket did not close on runtime shutdown")
                .expect("rt1 eof signal");

            let up = tokio::time::timeout(
                Duration::from_secs(5),
                pool.send_with_body(&Method::GET, &url2, &[], Bytes::new()),
            )
            .await
            .expect("rt2 request timeout")
            .ok()
            .expect("rt2 pooled response");
            assert_eq!(up.status, 200);
            let body = tokio::time::timeout(Duration::from_secs(5), up.body.collect())
                .await
                .expect("rt2 collect timeout")
                .expect("rt2 collect")
                .to_bytes();
            assert_eq!(body.as_ref(), b"ok");
            up.recycle.checkin_if_open();
            assert_eq!(pool.idle_origin_count(), 1);

            tokio::time::timeout(Duration::from_secs(5), eof2_rx)
                .await
                .expect("rt2 idle socket was not closed after idle_ttl following runtime restart")
                .expect("rt2 eof signal");

            let deadline = Instant::now()
                .checked_add(Duration::from_secs(5))
                .expect("deadline");
            while pool.idle_origin_count() != 0 {
                assert!(
                    Instant::now() < deadline,
                    "rt2 idle origin bucket remained in pool map after idle_ttl expiry"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        drop(rt2);
        let _ = srv_thread.join();
    }
}
