//! Zero-ffmpeg Virtual Interleaved WebM/Matroska HTTP Range Muxer (`src/virtual-webm.js`).
//!
//! Combines separate video-only WebM (VP9 720p-4K) and audio-only WebM (Opus) into one
//! seekable Matroska/WebM HTTP byte stream with:
//! - Up-front `SeekHead`, `Info`, `Tracks` (video track 1, audio track 2), optional native
//!   Matroska `Chapters`, and `Cues`
//! - Interleaved cluster layout (audio before video at equal timestamps)
//! - 1 MiB partial-range cap (`MAX_VIDEO_SPAN`) for `206 Partial Content`, full stream (`200 OK`)
//!   for non-Range requests, and exact `HEAD` sizing
//! - 16-cluster patched audio cache
//! - PiP-resilient upstream reads: exponential backoff retries, mid-slice exact byte-offset
//!   resume on dropped connections, and single-flight URL refresh on `401/403/404/410`.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, StreamBody};
use hyper::Method;
use hyper::body::Frame;
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::mpsc;

use crate::external::http_client::open_upstream_stream;
use crate::external::proxy::{ProxyBody, StreamProxyResponse};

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

pub const MAX_VIDEO_SPAN: u64 = 4 * 1024 * 1024;
pub const AUDIO_CLUSTER_CACHE_MAX: usize = 32;
const VIDEO_CLUSTER_CACHE_MAX: usize = 6;
const VIDEO_CLUSTER_CACHE_MAX_BYTES: usize = 24 * 1024 * 1024;
const VIDEO_CLUSTER_SEG_CAP: u64 = 6 * 1024 * 1024;
const PREFETCH_AHEAD_CLUSTERS: usize = 2;
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(20);
const DEFAULT_RETRY_DELAYS_MS: &[u64] = &[200, 600, 1400];

fn is_refresh_status(status: u16) -> bool {
    matches!(status, 401 | 403 | 404 | 410)
}

fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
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

    let mut chunks = Vec::with_capacity(video_parsed.clusters.len() + audio_parsed.clusters.len());
    for c in &video_parsed.clusters {
        chunks.push(RawChunk {
            kind: SegmentKind::Video,
            time: c.time,
            upstream_start: c.start,
            size: c.size,
        });
    }
    for c in &audio_parsed.clusters {
        chunks.push(RawChunk {
            kind: SegmentKind::Audio,
            time: c.time,
            upstream_start: c.start,
            size: c.size,
        });
    }
    // Sort by timestamp ascending; audio comes before video on equal timestamps.
    chunks.sort_by(|a, b| {
        a.time.cmp(&b.time).then_with(|| match (a.kind, b.kind) {
            (SegmentKind::Audio, SegmentKind::Video) => std::cmp::Ordering::Less,
            (SegmentKind::Video, SegmentKind::Audio) => std::cmp::Ordering::Greater,
            _ => std::cmp::Ordering::Equal,
        })
    });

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
        let mut video_cues = Vec::with_capacity(video_parsed.clusters.len());
        let mut next_segments = Vec::with_capacity(chunks.len());
        let seg_data_offset = ebml_el.len() as u64 + seg_id_buf.len() as u64 + 8;

        for c in &chunks {
            if c.kind == SegmentKind::Video {
                video_cues.push((c.time, rel_cursor));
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

struct SharedUrls {
    video: String,
    audio: String,
}

#[derive(Default)]
struct VideoClusterCache {
    entries: VecDeque<(u64, Bytes)>,
    total_bytes: usize,
    inflight: std::collections::HashSet<u64>,
}

/// Live virtual WebM/Matroska muxing session supporting concurrent Range requests,
/// audio and video cluster caching with lookahead prefetch, mid-slice resume,
/// and single-flight upstream URL refresh.
pub struct VirtualWebmSession {
    pub layout: VirtualWebmLayout,
    urls: Mutex<SharedUrls>,
    headers: Vec<(String, String)>,
    allow_private: bool,
    on_refresh: Option<RefreshUrlsFn>,
    refresh_lock: tokio::sync::Mutex<()>,
    refresh_gen: AtomicU64,
    audio_cache: Mutex<VecDeque<(u64, Bytes)>>,
    video_cache: Mutex<VideoClusterCache>,
    retry_delays_ms: Vec<u64>,
}

impl VirtualWebmSession {
    pub async fn create(opts: VirtualWebmOptions) -> Result<Arc<Self>, VirtualWebmError> {
        Self::create_with_delays(opts, DEFAULT_RETRY_DELAYS_MS.to_vec()).await
    }

    async fn create_with_delays(
        opts: VirtualWebmOptions,
        retry_delays_ms: Vec<u64>,
    ) -> Result<Arc<Self>, VirtualWebmError> {
        let state = Arc::new(UrlState {
            urls: Mutex::new(SharedUrls {
                video: opts.video_url,
                audio: opts.audio_url,
            }),
            headers: opts.headers.clone(),
            allow_private: opts.allow_private,
            on_refresh: opts.on_refresh.clone(),
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_gen: AtomicU64::new(0),
            retry_delays_ms: retry_delays_ms.clone(),
        });

        let (v_hdr, a_hdr) = tokio::try_join!(
            state.fetch_range_bytes(true, 0, opts.video_index_end),
            state.fetch_range_bytes(false, 0, opts.audio_index_end),
        )?;

        let video_parsed = parse_webm_init_and_cues(&v_hdr, opts.video_size)?;
        let audio_parsed = parse_webm_init_and_cues(&a_hdr, opts.audio_size)?;
        let layout = build_virtual_webm_layout(&video_parsed, &audio_parsed, &opts.chapters)?;

        let (video_url, audio_url) = {
            let guard = state.urls.lock().unwrap_or_else(|e| e.into_inner());
            (guard.video.clone(), guard.audio.clone())
        };

        Ok(Arc::new(Self {
            layout,
            urls: Mutex::new(SharedUrls {
                video: video_url,
                audio: audio_url,
            }),
            headers: opts.headers,
            allow_private: opts.allow_private,
            on_refresh: opts.on_refresh,
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_gen: AtomicU64::new(state.refresh_gen.load(Ordering::Acquire)),
            audio_cache: Mutex::new(VecDeque::with_capacity(AUDIO_CLUSTER_CACHE_MAX)),
            video_cache: Mutex::new(VideoClusterCache::default()),
            retry_delays_ms,
        }))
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
            let mut req_headers = self.headers.clone();
            req_headers.push(("range".to_owned(), format!("bytes={cursor}-{end}")));

            let up = match open_upstream_stream(
                &url,
                Method::GET,
                req_headers,
                UPSTREAM_TIMEOUT,
                self.allow_private,
            )
            .await
            {
                Ok(u) => u,
                Err(err) => {
                    if attempt < self.retry_delays_ms.len() {
                        tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt]))
                            .await;
                        attempt += 1;
                        continue;
                    }
                    return Err(VirtualWebmError::new(
                        if err.status > 0 { err.status } else { 502 },
                        err.message,
                    ));
                }
            };

            if is_refresh_status(up.status) && self.on_refresh.is_some() && !refreshed {
                drop(up.body);
                refreshed = true;
                self.refresh_single_flight().await?;
                continue;
            }
            if is_retryable_status(up.status) && attempt < self.retry_delays_ms.len() {
                drop(up.body);
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                attempt += 1;
                continue;
            }
            if !(200..300).contains(&up.status) {
                drop(up.body);
                return Err(VirtualWebmError::new(
                    up.status,
                    format!("Upstream answered HTTP {}", up.status),
                ));
            }

            let need = (end - cursor + 1) as usize;
            let mut got = 0usize;
            let mut stream_err: Option<String> = None;
            let mut body = up.body;
            while got < need {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Some(chunk) = frame.data_ref() {
                            let take = chunk.len().min(need - got);
                            if take > 0 {
                                out.extend_from_slice(&chunk[..take]);
                                got += take;
                            }
                        }
                    }
                    Some(Err(e)) => {
                        stream_err = Some(e.to_string());
                        break;
                    }
                    None => break,
                }
            }
            cursor += got as u64;
            if cursor > end {
                break;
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
                    let already = self
                        .audio_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .any(|(k, _)| *k == key);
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
                    let should_fetch = {
                        let mut guard = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
                        if guard.entries.iter().any(|(k, _)| *k == key)
                            || guard.inflight.contains(&key)
                        {
                            false
                        } else {
                            guard.inflight.insert(key);
                            true
                        }
                    };
                    if should_fetch {
                        let sess = Arc::clone(self);
                        tokio::spawn(async move {
                            let res = sess
                                .fetch_range_bytes(true, key, key + size.saturating_sub(1))
                                .await;
                            let mut guard =
                                sess.video_cache.lock().unwrap_or_else(|e| e.into_inner());
                            guard.inflight.remove(&key);
                            if let Ok(raw) = res {
                                let bytes = Bytes::from(raw);
                                let len = bytes.len();
                                if !guard.entries.iter().any(|(k, _)| *k == key) {
                                    guard.entries.push_back((key, bytes));
                                    guard.total_bytes = guard.total_bytes.saturating_add(len);
                                    while guard.entries.len() > VIDEO_CLUSTER_CACHE_MAX
                                        || guard.total_bytes > VIDEO_CLUSTER_CACHE_MAX_BYTES
                                    {
                                        let Some((_, ev)) = guard.entries.pop_front() else {
                                            break;
                                        };
                                        guard.total_bytes =
                                            guard.total_bytes.saturating_sub(ev.len());
                                    }
                                }
                            }
                        });
                    }
                }
                _ => {}
            }
        }
    }

    fn cached_video_cluster(&self, upstream_start: u64) -> Option<Bytes> {
        let guard = self.video_cache.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entries
            .iter()
            .find(|(k, _)| *k == upstream_start)
            .map(|(_, b)| b.clone())
    }

    async fn read_patched_audio_cluster(
        &self,
        upstream_start: u64,
        size: u64,
    ) -> Result<Bytes, VirtualWebmError> {
        {
            let cache = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((_, hit)) = cache.iter().find(|(k, _)| *k == upstream_start) {
                return Ok(hit.clone());
            }
        }
        let raw = self
            .fetch_range_bytes(false, upstream_start, upstream_start + size - 1)
            .await?;
        let patched = Bytes::from(patch_audio_cluster_track_number(&raw, 0x82));
        {
            let mut cache = self.audio_cache.lock().unwrap_or_else(|e| e.into_inner());
            if !cache.iter().any(|(k, _)| *k == upstream_start) {
                cache.push_back((upstream_start, patched.clone()));
                while cache.len() > AUDIO_CLUSTER_CACHE_MAX {
                    cache.pop_front();
                }
            }
        }
        Ok(patched)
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
            let url = self.current_url(true);
            let mut req_headers = self.headers.clone();
            req_headers.push(("range".to_owned(), format!("bytes={cursor}-{slice_end}")));

            let up = match open_upstream_stream(
                &url,
                Method::GET,
                req_headers,
                UPSTREAM_TIMEOUT,
                self.allow_private,
            )
            .await
            {
                Ok(u) => u,
                Err(err) => {
                    if attempt < self.retry_delays_ms.len() && !tx.is_closed() {
                        tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt]))
                            .await;
                        attempt += 1;
                        continue;
                    }
                    return Err(io::Error::other(err.message));
                }
            };

            if is_refresh_status(up.status) && self.on_refresh.is_some() && !refreshed {
                drop(up.body);
                refreshed = true;
                self.refresh_single_flight()
                    .await
                    .map_err(|e| io::Error::other(e.message))?;
                continue;
            }
            if is_retryable_status(up.status) && attempt < self.retry_delays_ms.len() {
                drop(up.body);
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                attempt += 1;
                continue;
            }
            if !(200..300).contains(&up.status) {
                drop(up.body);
                return Err(io::Error::other(format!(
                    "Video upstream answered HTTP {}",
                    up.status
                )));
            }

            let need = slice_end - cursor + 1;
            let mut written = 0u64;
            let mut stream_err: Option<io::Error> = None;
            let mut body = up.body;

            while written < need && !tx.is_closed() {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Ok(chunk) = frame.into_data() {
                            if chunk.is_empty() {
                                continue;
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
                    Some(Err(e)) => {
                        stream_err = Some(io::Error::other(e.to_string()));
                        break;
                    }
                    None => break,
                }
            }

            cursor += written;
            if cursor > slice_end || tx.is_closed() {
                return Ok(());
            }
            if attempt < self.retry_delays_ms.len() {
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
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

    /// Serves a `HEAD` or `GET` (full or `Range`) request against the virtual WebM/Matroska stream.
    pub fn serve(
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

        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(8);
        let session = Arc::clone(&self);
        tokio::spawn(async move {
            let mut cursor = range.start;
            let hdr_len = session.layout.header_buf.len() as u64;
            if cursor < hdr_len {
                let hdr_end = (range.end + 1).min(hdr_len);
                let slice = session
                    .layout
                    .header_buf
                    .slice(cursor as usize..hdr_end as usize);
                if tx.send(Ok(Frame::data(slice))).await.is_err() {
                    return;
                }
                cursor = hdr_end;
            }

            while cursor <= range.end && !tx.is_closed() {
                let Some(idx) = session.find_segment_index(cursor) else {
                    break;
                };
                let seg = &session.layout.segments[idx];
                let seg_end = range.end.min(seg.virt_end);
                let local_start = cursor - seg.virt_start;
                let local_end = seg_end - seg.virt_start;

                session.prefetch_upcoming(idx);
                match seg.kind {
                    SegmentKind::Audio => {
                        match session
                            .read_patched_audio_cluster(seg.upstream_start, seg.size)
                            .await
                        {
                            Ok(cluster) => {
                                let slice =
                                    cluster.slice(local_start as usize..=local_end as usize);
                                if tx.send(Ok(Frame::data(slice))).await.is_err() {
                                    return;
                                }
                            }
                            Err(err) => {
                                let _ = tx.send(Err(io::Error::other(err.message))).await;
                                return;
                            }
                        }
                    }
                    SegmentKind::Video => {
                        if let Some(cluster) = session.cached_video_cluster(seg.upstream_start) {
                            let s = (local_start as usize).min(cluster.len());
                            let e = ((local_end as usize) + 1).min(cluster.len());
                            if s < e && tx.send(Ok(Frame::data(cluster.slice(s..e)))).await.is_err()
                            {
                                return;
                            }
                        } else if let Err(err) = session
                            .pipe_video_slice(
                                seg.upstream_start + local_start,
                                seg.upstream_start + local_end,
                                &tx,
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
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        StreamProxyResponse {
            status,
            headers,
            body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
        }
    }
}

/// Internal bootstrap helper used during `VirtualWebmSession::create` before the layout exists.
struct UrlState {
    urls: Mutex<SharedUrls>,
    headers: Vec<(String, String)>,
    allow_private: bool,
    on_refresh: Option<RefreshUrlsFn>,
    refresh_lock: tokio::sync::Mutex<()>,
    refresh_gen: AtomicU64,
    retry_delays_ms: Vec<u64>,
}

impl UrlState {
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
            let mut req_headers = self.headers.clone();
            req_headers.push(("range".to_owned(), format!("bytes={cursor}-{end}")));

            let up = match open_upstream_stream(
                &url,
                Method::GET,
                req_headers,
                UPSTREAM_TIMEOUT,
                self.allow_private,
            )
            .await
            {
                Ok(u) => u,
                Err(err) => {
                    if attempt < self.retry_delays_ms.len() {
                        tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt]))
                            .await;
                        attempt += 1;
                        continue;
                    }
                    return Err(VirtualWebmError::new(
                        if err.status > 0 { err.status } else { 502 },
                        err.message,
                    ));
                }
            };

            if is_refresh_status(up.status) && self.on_refresh.is_some() && !refreshed {
                drop(up.body);
                refreshed = true;
                self.refresh_single_flight().await?;
                continue;
            }
            if is_retryable_status(up.status) && attempt < self.retry_delays_ms.len() {
                drop(up.body);
                tokio::time::sleep(Duration::from_millis(self.retry_delays_ms[attempt])).await;
                attempt += 1;
                continue;
            }
            if !(200..300).contains(&up.status) {
                drop(up.body);
                return Err(VirtualWebmError::new(
                    up.status,
                    format!("Upstream answered HTTP {}", up.status),
                ));
            }

            let need = (end - cursor + 1) as usize;
            let mut got = 0usize;
            let mut stream_err: Option<String> = None;
            let mut body = up.body;
            while got < need {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Some(chunk) = frame.data_ref() {
                            let take = chunk.len().min(need - got);
                            if take > 0 {
                                out.extend_from_slice(&chunk[..take]);
                                got += take;
                            }
                        }
                    }
                    Some(Err(e)) => {
                        stream_err = Some(e.to_string());
                        break;
                    }
                    None => break,
                }
            }
            cursor += got as u64;
            if cursor > end {
                break;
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
        let head = Arc::clone(&session).serve(&Method::HEAD, None);
        assert_eq!(head.status, 200);
        assert_eq!(
            head.header("content-length"),
            Some(total.to_string().as_str())
        );
        assert_eq!(head.header("content-type"), Some("video/x-matroska"));
        assert_eq!(head.header("accept-ranges"), Some("bytes"));

        // Invalid range -> 416
        let bad = Arc::clone(&session).serve(&Method::GET, Some("bytes=9999999-"));
        assert_eq!(bad.status, 416);

        // Non-range GET -> 200 full stream with patched audio track 2 (0x82) and exact video bytes.
        let full_resp = Arc::clone(&session).serve(&Method::GET, None);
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
        let partial = Arc::clone(&session).serve(&Method::GET, Some(&range_hdr));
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
        let resp = Arc::clone(&session).serve(&Method::GET, Some(&range_hdr));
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
}
