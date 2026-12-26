//! Grayjay-style External Video Watch, Channel & Stream Controller (`src/discover-video.js`).
//!
//! Powers instant video playback (YouTube HD/4K via [`VirtualWebmSession`], plus Odysee,
//! PeerTube, Rumble, SoundCloud, and any `ubit`-supported URL), quality switching, chapters,
//! captions, creator channels, and Up Next related videos.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, StreamBody};
use hyper::Method;
use hyper::body::Frame;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use url::Url;

use crate::app_settings::js_truthy;
use crate::discover::normalize_creator_avatar_url;
use crate::discover_channels::{
    DEFAULT_RUMBLE_SITE, extract_rumble_embed_id, fetch_rumble_oembed,
    fetch_youtube_channel_page_with_opts, parse_rumble_channel_url, resolve_rumble_video,
};
use crate::discover_platforms::{
    DEFAULT_ODYSEE_API_BASE, DEFAULT_ODYSEE_SITE, DEFAULT_YT_API_BASE, DirectVideoResolution,
    PlatformCreator, YT_ANDROID_UA, YoutubePlayerOptions, acquire_id_for,
    extract_chapters_from_description, extract_youtube_video_id, fetch_odysee_channel_page,
    fetch_peertube_channel_page, fetch_youtube_innertube_player_accepting,
    fetch_youtube_innertube_player_with_opts, fetch_youtube_next_meta, has_audio, has_watch_stream,
    parse_iso_ms, parse_peertube_channel_path, parse_peertube_video_path, resolve_odysee_creator,
    resolve_odysee_video, resolve_peertube_creator, resolve_peertube_video,
};
use crate::discover_storyboard::{Storyboard, YoutubeStoryboards};
use crate::external::http_client::{
    HttpFetchOptions, RequestBody, http_fetch_bytes, sanitize_proxy_headers,
};
use crate::external::proxy::{ProxyBody, StreamProxyResponse};
use crate::http::HttpError;
use crate::identify::ubit_info;
use crate::ts_rebase::TsRebaser;
use crate::virtual_webm::{
    Chapter, GuardedHttpPool, PooledUpstream, RefreshUrlsFn, RefreshedUrls, VirtualWebmError,
    VirtualWebmOptions, VirtualWebmSession, build_range_request_target,
};

const TOKEN_TTL_MS: u64 = 4 * 60 * 60 * 1000;
const YT_DIRECT_BYPASS_MS: u64 = 5 * 60 * 1000;
const MAX_STREAM_TOKENS: usize = 128;
const MAX_SUB_TOKENS: usize = 128;
const WEBM_VIDEO_ITAGS: &[u32] = &[315, 313, 308, 271, 303, 248, 302, 247, 244, 243, 242, 278];
const WEBM_AUDIO_ITAGS: &[u32] = &[251, 250, 249];
const HTTP_RETRY_DELAYS_MS: &[u64] = &[200, 600, 1400];

/// Captions are optional clearnet egress: while a privacy mode is on, a watch reply offers none.
pub fn without_subtitles(mut reply: Value) -> Value {
    if let Some(subtitles) = reply.get_mut("subtitles") {
        let offered = match subtitles {
            Value::Array(items) => !items.is_empty(),
            Value::String(s) => !s.is_empty(),
            _ => false,
        };
        if offered {
            *subtitles = Value::Array(Vec::new());
        }
    }
    reply
}

/// An upstream `Retry-After` the relay passes on with a caption 429: delta-seconds (1-6 digits) or
/// an HTTP date (`Sun, 06 Nov 1994 08:49:37 GMT`).
fn is_valid_retry_after(value: &str) -> bool {
    let b = value.as_bytes();
    if (1..=6).contains(&b.len()) && b.iter().all(u8::is_ascii_digit) {
        return true;
    }
    const SHAPE: &[u8] = b"aaa, dd aaa dddd dd:dd:dd GMT";
    b.len() == SHAPE.len()
        && b[..SHAPE.len() - 3]
            .iter()
            .zip(SHAPE)
            .all(|(&c, &want)| match want {
                b'a' => c.is_ascii_alphabetic(),
                b'd' => c.is_ascii_digit(),
                _ => c == want,
            })
        && b.ends_with(b"GMT")
}

/// Snapshot of a followed creator exposed by the host to [`DiscoverVideo`].
#[derive(Debug, Clone)]
pub struct FollowedCreatorInfo {
    pub id: String,
    pub source: String,
    pub handle: String,
    pub name: String,
    pub url: String,
    pub channel_id: String,
    pub avatar_url: String,
}

/// Host callbacks supplied at call time (avoids `Arc` reference cycles with `DiscoverHost`).
pub trait DiscoverCreatorOps: Send + Sync {
    fn register_thumb(&self, raw_url: &str) -> String;
    /// Registers a YouTube storyboard sprite-sheet URL so the host's live URL registry and picture
    /// cache keep its privacy classification coupled to the entry lifetime.
    fn register_storyboard_sheet(&self, raw_url: &str) -> String {
        self.register_thumb(raw_url)
    }
    fn followed_creators(&self) -> Vec<FollowedCreatorInfo>;
    fn library_matcher<'a>(&'a self) -> BoxFuture<'a, (HashSet<String>, HashSet<String>)>;
    fn resolve_creator<'a>(
        &'a self,
        source: &'a str,
        url: &'a str,
        fallback_name: &'a str,
    ) -> BoxFuture<'a, Result<PlatformCreator, HttpError>>;
    fn fetch_creator_items<'a>(
        &'a self,
        creator: &'a PlatformCreator,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>>;
}

/// Configuration for [`DiscoverVideo`].
#[derive(Debug, Clone)]
pub struct DiscoverVideoConfig {
    pub youtube_api_base: String,
    pub odysee_api_base: String,
    pub odysee_site: String,
    pub rumble_site_origin: String,
    pub allow_private_urls: bool,
    pub ubit_config_dir: String,
    pub ubit_bin: String,
    pub storage_dir: Option<std::path::PathBuf>,
}

impl DiscoverVideoConfig {
    pub fn new(allow_private_urls: bool) -> Self {
        Self {
            youtube_api_base: DEFAULT_YT_API_BASE.to_owned(),
            odysee_api_base: DEFAULT_ODYSEE_API_BASE.to_owned(),
            odysee_site: DEFAULT_ODYSEE_SITE.to_owned(),
            rumble_site_origin: DEFAULT_RUMBLE_SITE.to_owned(),
            allow_private_urls,
            ubit_config_dir: String::new(),
            ubit_bin: std::env::var("UBIT_BIN").unwrap_or_default(),
            storage_dir: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct QualityItem {
    id: String,
    label: String,
    height: u32,
    codec: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    direct_url: Option<String>,
    stream_url: String,
}

#[derive(Clone)]
enum StreamKind {
    VirtualWebm {
        video_id: String,
        video_itag: u32,
        audio_itag: u32,
        video_url: String,
        video_size: u64,
        video_index_end: u64,
        audio_url: String,
        audio_size: u64,
        audio_index_end: u64,
        chapters: Vec<Chapter>,
        headers: Vec<(String, String)>,
        refresh_url: String,
        from_ubit: bool,
        session: Arc<tokio::sync::Mutex<Option<Arc<VirtualWebmSession>>>>,
    },
    Http {
        url: String,
        content_type: String,
        headers: Vec<(String, String)>,
        size_bytes: u64,
    },
    HlsTs {
        playlist_url: String,
        audio_playlist_url: Option<String>,
        headers: Vec<(String, String)>,
        session: Arc<tokio::sync::Mutex<Option<Arc<HlsTsSession>>>>,
    },
}

const HLS_MAX_PARTIAL_BYTES: u64 = 4 * 1024 * 1024;
const HLS_BLOCK_SIZE: u64 = 256 * 1024;
const HLS_MAX_CACHE_BLOCKS: usize = 32;
const DIRECT_HTTP_MAX_PARTIAL_BYTES: u64 = 4 * 1024 * 1024;
const STREAM_FRAME_TIMEOUT: Duration = Duration::from_secs(15);
const HLS_CACHE_MAX_SEGMENTS: usize = 6;
const HLS_CACHE_MAX_BYTES: usize = 48 * 1024 * 1024;
const HLS_CACHE_SEG_CAP: u64 = 24 * 1024 * 1024;
const HLS_PREFETCH_AHEAD: usize = 3;

const HLS_LIVE_EDGE_SEGMENTS: usize = 3;
const HLS_LIVE_CHUNK_BYTES: usize = 256 * 1024;
const HLS_LIVE_MAX_POLL_ERRORS: usize = 6;
const HLS_MAX_PLAYLIST_BYTES: usize = 16 * 1024 * 1024;
const HLS_LIVE_SNAPSHOT_STALE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
struct HlsTsSegment {
    url: String,
    offset: u64,
    size: u64,
    upstream_offset: u64,
}

#[derive(Default)]
struct HlsBlockCache {
    entries: VecDeque<(u64, Bytes)>,
    inflight: HashMap<u64, tokio::sync::broadcast::Sender<Result<Bytes, String>>>,
}

struct HlsBlockInflightGuard<'a> {
    cache: &'a Mutex<HlsBlockCache>,
    block_idx: u64,
    armed: bool,
}

impl Drop for HlsBlockInflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.inflight.remove(&self.block_idx);
        }
    }
}

#[derive(Default)]
struct HlsSegCache {
    entries: VecDeque<(usize, Bytes)>,
    total_bytes: usize,
    inflight: HashMap<usize, tokio::sync::broadcast::Sender<Result<Bytes, String>>>,
}

struct HlsInflightGuard<'a> {
    cache: &'a Mutex<HlsSegCache>,
    idx: usize,
    armed: bool,
}

impl Drop for HlsInflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.inflight.remove(&self.idx);
        }
    }
}

struct LivePlaylistSnapshot {
    playlist: ubit::stream::HlsTsPlaylist,
    discontinuity_seqs: HashSet<u64>,
    fetched_at: Instant,
    used_once: bool,
}

pub(crate) struct HlsTsSession {
    active_playlist_url: String,
    audio_playlist_url: Option<String>,
    segments: Vec<HlsTsSegment>,
    total_size: u64,
    is_live: bool,
    live_state: Mutex<LivePlaylistSnapshot>,
    headers: Vec<(String, String)>,
    pool: Arc<GuardedHttpPool>,
    cache: Mutex<HlsBlockCache>,
    seg_cache: Mutex<HlsSegCache>,
}

fn parse_hls_discontinuity_sequences(body: &str) -> HashSet<u64> {
    let mut out = HashSet::new();
    let mut media_sequence = 0u64;
    let mut seg_idx = 0u64;
    let mut pending_discontinuity = false;
    for raw in body.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if line == "#EXT-X-DISCONTINUITY" {
            pending_discontinuity = true;
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            if let Ok(seq) = rest.trim().parse::<u64>() {
                media_sequence = seq;
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        if pending_discontinuity {
            out.insert(media_sequence.saturating_add(seg_idx));
            pending_discontinuity = false;
        }
        seg_idx = seg_idx.saturating_add(1);
    }
    out
}

fn is_m3u8_url(url: &str) -> bool {
    let low = url.to_ascii_lowercase();
    let path = low.split('?').next().unwrap_or(&low);
    path.ends_with(".m3u8")
        || low.contains(".m3u8?")
        || low.contains(".m3u8&")
        || low.ends_with(".m3u8")
}

fn hls_segments_from_ubit(pl: &ubit::stream::HlsTsPlaylist) -> Vec<HlsTsSegment> {
    pl.segments
        .iter()
        .map(|s| HlsTsSegment {
            url: s.url.clone(),
            offset: s.offset,
            size: s.size,
            upstream_offset: s.upstream_offset,
        })
        .collect()
}

fn parse_hls_master_best_variant_and_audio(
    playlist_url: &str,
    body: &str,
) -> Option<(String, Option<String>)> {
    let mut best: Option<(u64, String, Option<String>)> = None;
    for v in ubit::stream::parse_master_variants(playlist_url, body) {
        if best.as_ref().is_none_or(|(b, _, _)| v.bandwidth >= *b) {
            best = Some((v.bandwidth, v.url, v.audio_url));
        }
    }
    best.map(|(_, u, a)| (u, a))
}

async fn fetch_hls_playlist_text(
    pool: &Arc<GuardedHttpPool>,
    url: &str,
    headers: &[(String, String)],
) -> Result<String, HttpError> {
    let up = pool
        .open_stream(url, headers.to_vec(), Duration::from_secs(15))
        .await
        .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;
    if !(200..300).contains(&up.status) {
        return Err(HttpError::new(
            502,
            format!("HLS playlist returned HTTP {}", up.status),
        ));
    }
    let PooledUpstream {
        body: mut up_body,
        recycle,
        ..
    } = up;
    let mut raw = Vec::new();
    let max_bytes = HLS_MAX_PLAYLIST_BYTES;
    loop {
        match tokio::time::timeout(STREAM_FRAME_TIMEOUT, up_body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(chunk) = frame.data_ref() {
                    if raw.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(HttpError::new(502, "HLS playlist too large"));
                    }
                    raw.extend_from_slice(chunk);
                }
            }
            Ok(Some(Err(e))) => {
                return Err(HttpError::new(502, e.to_string()));
            }
            Ok(None) => break,
            Err(_) => {
                return Err(HttpError::new(504, "HLS playlist read timed out"));
            }
        }
    }
    recycle.finish_if_clean(up_body).await;
    Ok(String::from_utf8_lossy(&raw).into_owned())
}

fn parse_client_byte_range(header: &str, total: u64) -> Option<(u64, u64)> {
    let spec = header
        .trim()
        .strip_prefix("bytes=")?
        .split(',')
        .next()?
        .trim();
    let (s_str, e_str) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    if s_str.is_empty() {
        let suffix = e_str.trim().parse::<u64>().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        return Some((start, total - 1));
    }
    let start = s_str.trim().parse::<u64>().ok()?;
    if start >= total {
        return None;
    }
    let end = if e_str.trim().is_empty() {
        total - 1
    } else {
        e_str.trim().parse::<u64>().ok()?.min(total - 1)
    };
    (end >= start).then_some((start, end))
}

impl HlsTsSession {
    pub(crate) async fn create(
        playlist_url: String,
        mut audio_playlist_url: Option<String>,
        headers: Vec<(String, String)>,
        allow_private: bool,
    ) -> Result<Arc<Self>, HttpError> {
        let pool = GuardedHttpPool::new(allow_private);
        let mut active_url = playlist_url;
        let mut body = String::new();
        for hop in 0..2 {
            body = fetch_hls_playlist_text(&pool, &active_url, &headers).await?;
            if hop == 0
                && body.contains("#EXT-X-STREAM-INF:")
                && let Some((variant, maybe_audio)) =
                    parse_hls_master_best_variant_and_audio(&active_url, &body)
            {
                active_url = variant;
                if audio_playlist_url.is_none() {
                    audio_playlist_url = maybe_audio;
                }
                continue;
            }
            break;
        }
        let parsed = ubit::stream::parse_hls_ts_segments(&active_url, &body)
            .map_err(|e| HttpError::new(e.status, e.message))?;
        let discontinuity_seqs = parse_hls_discontinuity_sequences(&body);
        let segments = hls_segments_from_ubit(&parsed);
        let total_size = parsed.total_size;
        let is_live = parsed.is_live;
        let session = Arc::new(Self {
            active_playlist_url: active_url,
            audio_playlist_url,
            segments,
            total_size,
            is_live,
            live_state: Mutex::new(LivePlaylistSnapshot {
                playlist: parsed,
                discontinuity_seqs,
                fetched_at: Instant::now(),
                used_once: false,
            }),
            headers,
            pool,
            cache: Mutex::new(HlsBlockCache::default()),
            seg_cache: Mutex::new(HlsSegCache::default()),
        });
        Ok(session)
    }

    fn find_segment_index(&self, offset: u64) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.segments.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let seg = &self.segments[mid];
            if offset < seg.offset {
                hi = mid;
            } else if offset >= seg.offset.saturating_add(seg.size) {
                lo = mid + 1;
            } else {
                return Some(mid);
            }
        }
        None
    }

    fn prefetch_block(self: &Arc<Self>, block_idx: u64) {
        if block_idx.saturating_mul(HLS_BLOCK_SIZE) >= self.total_size {
            return;
        }
        {
            let guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if guard.entries.iter().any(|(b, _)| *b == block_idx)
                || guard.inflight.contains_key(&block_idx)
            {
                return;
            }
        }
        let sess = Arc::clone(self);
        tokio::spawn(async move {
            let _ = sess.get_block(block_idx).await;
        });
    }

    async fn get_block(self: &Arc<Self>, block_idx: u64) -> Result<Bytes, io::Error> {
        let b_start = block_idx.saturating_mul(HLS_BLOCK_SIZE);
        if b_start >= self.total_size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "HLS block out of range",
            ));
        }
        let b_end = self
            .total_size
            .saturating_sub(1)
            .min(b_start.saturating_add(HLS_BLOCK_SIZE).saturating_sub(1));

        enum WaitMode {
            Hit(Bytes),
            Wait(tokio::sync::broadcast::Receiver<Result<Bytes, String>>),
            Fetch(tokio::sync::broadcast::Sender<Result<Bytes, String>>),
        }

        loop {
            let mode = {
                let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pos) = guard.entries.iter().position(|(b, _)| *b == block_idx) {
                    if let Some((k, data)) = guard.entries.remove(pos) {
                        let out = data.clone();
                        guard.entries.push_back((k, data));
                        WaitMode::Hit(out)
                    } else {
                        let (tx, _) = tokio::sync::broadcast::channel(1);
                        guard.inflight.insert(block_idx, tx.clone());
                        WaitMode::Fetch(tx)
                    }
                } else if let Some(tx) = guard.inflight.get(&block_idx) {
                    WaitMode::Wait(tx.subscribe())
                } else {
                    let (tx, _) = tokio::sync::broadcast::channel(1);
                    guard.inflight.insert(block_idx, tx.clone());
                    WaitMode::Fetch(tx)
                }
            };

            match mode {
                WaitMode::Hit(bytes) => return Ok(bytes),
                WaitMode::Wait(mut rx) => match rx.recv().await {
                    Ok(Ok(bytes)) => return Ok(bytes),
                    Ok(Err(msg)) => return Err(io::Error::other(msg)),
                    Err(
                        tokio::sync::broadcast::error::RecvError::Closed
                        | tokio::sync::broadcast::error::RecvError::Lagged(_),
                    ) => continue,
                },
                WaitMode::Fetch(tx) => {
                    let mut inflight_guard = HlsBlockInflightGuard {
                        cache: &self.cache,
                        block_idx,
                        armed: true,
                    };
                    let res = self.fetch_virtual_range(b_start, b_end).await;
                    let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                    guard.inflight.remove(&block_idx);
                    inflight_guard.armed = false;
                    match res {
                        Ok(bytes) => {
                            if !guard.entries.iter().any(|(b, _)| *b == block_idx) {
                                guard.entries.push_back((block_idx, bytes.clone()));
                                while guard.entries.len() > HLS_MAX_CACHE_BLOCKS {
                                    guard.entries.pop_front();
                                }
                            }
                            drop(guard);
                            let _ = tx.send(Ok(bytes.clone()));
                            return Ok(bytes);
                        }
                        Err(err) => {
                            let msg = err.to_string();
                            drop(guard);
                            let _ = tx.send(Err(msg));
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    async fn fetch_virtual_range(&self, v_start: u64, v_end: u64) -> Result<Bytes, io::Error> {
        let Some(mut idx) = self.find_segment_index(v_start) else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "HLS virtual range out of bounds",
            ));
        };
        let expected = (v_end - v_start + 1) as usize;
        let mut out = Vec::with_capacity(expected);
        while idx < self.segments.len() {
            let seg = &self.segments[idx];
            if seg.offset > v_end {
                break;
            }
            let seg_start = v_start.saturating_sub(seg.offset);
            let seg_end = v_end.min(seg.offset + seg.size - 1) - seg.offset;
            self.fetch_segment_range_into(seg, seg_start, seg_end, &mut out)
                .await?;
            idx += 1;
        }
        Ok(Bytes::from(out))
    }

    async fn fetch_segment_range_into(
        &self,
        seg: &HlsTsSegment,
        seg_start: u64,
        seg_end: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), io::Error> {
        let mut cursor = seg_start;
        let mut retry_idx = 0usize;
        while cursor <= seg_end {
            let up_start = seg.upstream_offset + cursor;
            let up_end = seg.upstream_offset + seg_end;
            let mut up_headers = self.headers.clone();
            upsert_header(
                &mut up_headers,
                "range",
                format!("bytes={up_start}-{up_end}"),
            );
            let mut failed_err: Option<io::Error> = None;
            let mut got = 0u64;
            match self
                .pool
                .open_stream(&seg.url, up_headers, Duration::from_secs(20))
                .await
            {
                Ok(up) if up.status == 206 || up.status == 200 => {
                    let up_status = up.status;
                    let PooledUpstream {
                        mut body, recycle, ..
                    } = up;
                    let mut skip = if up_status == 200 { up_start } else { 0 };
                    while cursor <= seg_end {
                        match tokio::time::timeout(STREAM_FRAME_TIMEOUT, body.frame()).await {
                            Ok(Some(Ok(frame))) => {
                                let Some(mut chunk) = frame.data_ref().map(Bytes::as_ref) else {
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
                                    chunk = &chunk[skip as usize..];
                                    skip = 0;
                                }
                                let want = (seg_end - cursor + 1) as usize;
                                if chunk.len() > want {
                                    chunk = &chunk[..want];
                                }
                                out.extend_from_slice(chunk);
                                let n = chunk.len() as u64;
                                cursor += n;
                                got += n;
                            }
                            Ok(Some(Err(e))) => {
                                failed_err = Some(io::Error::other(e.to_string()));
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                failed_err = Some(io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "HLS segment read timed out",
                                ));
                                break;
                            }
                        }
                    }
                    if failed_err.is_none() && cursor > seg_end {
                        recycle.finish_if_clean(body).await;
                    } else {
                        drop(body);
                        drop(recycle);
                    }
                }
                Ok(up) => {
                    failed_err = Some(io::Error::other(format!(
                        "HLS segment returned HTTP {}",
                        up.status
                    )));
                }
                Err(e) => {
                    failed_err = Some(io::Error::other(e.message));
                }
            }
            if cursor > seg_end {
                return Ok(());
            }
            if got > 0 {
                retry_idx = 0;
                continue;
            }
            if retry_idx >= HTTP_RETRY_DELAYS_MS.len() {
                return Err(failed_err.unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "HLS segment truncated")
                }));
            }
            tokio::time::sleep(Duration::from_millis(HTTP_RETRY_DELAYS_MS[retry_idx])).await;
            retry_idx += 1;
        }
        Ok(())
    }

    fn prefetch_segment(self: &Arc<Self>, idx: usize) {
        let Some(seg) = self.segments.get(idx) else {
            return;
        };
        if seg.size > HLS_CACHE_SEG_CAP {
            return;
        }
        {
            let guard = self.seg_cache.lock().unwrap_or_else(|e| e.into_inner());
            if guard.entries.iter().any(|(i, _)| *i == idx) || guard.inflight.contains_key(&idx) {
                return;
            }
        }
        let sess = Arc::clone(self);
        tokio::spawn(async move {
            let _ = sess.fetch_segment_cached(idx).await;
        });
    }

    async fn fetch_segment_cached(self: &Arc<Self>, idx: usize) -> Result<Bytes, io::Error> {
        let seg = self
            .segments
            .get(idx)
            .ok_or_else(|| io::Error::other("HLS segment out of range"))?;
        enum WaitMode {
            Hit(Bytes),
            Wait(tokio::sync::broadcast::Receiver<Result<Bytes, String>>),
            Fetch(tokio::sync::broadcast::Sender<Result<Bytes, String>>),
        }
        loop {
            let mode = {
                let mut guard = self.seg_cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(pos) = guard.entries.iter().position(|(i, _)| *i == idx) {
                    if let Some((k, data)) = guard.entries.remove(pos) {
                        let out = data.clone();
                        guard.entries.push_back((k, data));
                        WaitMode::Hit(out)
                    } else {
                        let (tx, _) = tokio::sync::broadcast::channel(1);
                        guard.inflight.insert(idx, tx.clone());
                        WaitMode::Fetch(tx)
                    }
                } else if let Some(tx) = guard.inflight.get(&idx) {
                    WaitMode::Wait(tx.subscribe())
                } else {
                    let (tx, _) = tokio::sync::broadcast::channel(1);
                    guard.inflight.insert(idx, tx.clone());
                    WaitMode::Fetch(tx)
                }
            };
            match mode {
                WaitMode::Hit(bytes) => return Ok(bytes),
                WaitMode::Wait(mut rx) => match rx.recv().await {
                    Ok(Ok(bytes)) => return Ok(bytes),
                    Ok(Err(msg)) => return Err(io::Error::other(msg)),
                    Err(
                        tokio::sync::broadcast::error::RecvError::Closed
                        | tokio::sync::broadcast::error::RecvError::Lagged(_),
                    ) => continue,
                },
                WaitMode::Fetch(tx) => {
                    // Declared after `tx` so dropping on cancel removes `idx` from `inflight`
                    // before `tx` drops and wakes waiters to retry cleanly.
                    let mut inflight_guard = HlsInflightGuard {
                        cache: &self.seg_cache,
                        idx,
                        armed: true,
                    };
                    let res = self.download_full_segment(seg).await;
                    let mut guard = self.seg_cache.lock().unwrap_or_else(|e| e.into_inner());
                    guard.inflight.remove(&idx);
                    inflight_guard.armed = false;
                    match res {
                        Ok(bytes) => {
                            let len = bytes.len();
                            if !guard.entries.iter().any(|(i, _)| *i == idx) {
                                guard.entries.push_back((idx, bytes.clone()));
                                guard.total_bytes = guard.total_bytes.saturating_add(len);
                                while guard.entries.len() > HLS_CACHE_MAX_SEGMENTS
                                    || guard.total_bytes > HLS_CACHE_MAX_BYTES
                                {
                                    let Some((_, evicted)) = guard.entries.pop_front() else {
                                        break;
                                    };
                                    guard.total_bytes =
                                        guard.total_bytes.saturating_sub(evicted.len());
                                }
                            }
                            drop(guard);
                            let _ = tx.send(Ok(bytes.clone()));
                            return Ok(bytes);
                        }
                        Err(err) => {
                            let msg = err.to_string();
                            drop(guard);
                            let _ = tx.send(Err(msg));
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    async fn download_full_segment(&self, seg: &HlsTsSegment) -> Result<Bytes, io::Error> {
        let max_bytes = (HLS_CACHE_SEG_CAP as usize).saturating_add(64 * 1024);
        let mut last_err = io::Error::other("HLS segment fetch failed");

        let mut out = Vec::new();
        let mut retry_idx = 0usize;
        loop {
            let mut up_headers = self.headers.clone();
            let resume_at = out.len() as u64;
            if resume_at > 0 {
                upsert_header(&mut up_headers, "range", format!("bytes={resume_at}-"));
            }
            match self
                .pool
                .open_stream(&seg.url, up_headers, Duration::from_secs(20))
                .await
            {
                Ok(up) if up.status == 206 || up.status == 200 => {
                    let up_status = up.status;
                    let PooledUpstream {
                        mut body, recycle, ..
                    } = up;
                    let mut skip = if up_status == 200 { resume_at } else { 0 };
                    let mut got = 0usize;
                    let mut failed = false;
                    loop {
                        match tokio::time::timeout(STREAM_FRAME_TIMEOUT, body.frame()).await {
                            Ok(Some(Ok(frame))) => {
                                let Some(mut chunk) = frame.data_ref().map(|b| b.as_ref()) else {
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
                                    chunk = &chunk[skip as usize..];
                                    skip = 0;
                                }
                                if out.len().saturating_add(chunk.len()) > max_bytes {
                                    return Err(io::Error::other("HLS segment exceeds cap"));
                                }
                                out.extend_from_slice(chunk);
                                got += chunk.len();
                            }
                            Ok(Some(Err(e))) => {
                                last_err = io::Error::other(e.to_string());
                                failed = true;
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                last_err = io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "HLS segment read timed out",
                                );
                                failed = true;
                                break;
                            }
                        }
                    }
                    if !failed {
                        recycle.finish_if_clean(body).await;
                        return Ok(Bytes::from(out));
                    }
                    drop(body);
                    drop(recycle);
                    if got > 0 {
                        retry_idx = 0;
                        continue;
                    }
                }
                Ok(up) => {
                    last_err = io::Error::other(format!("HLS segment returned HTTP {}", up.status));
                }
                Err(e) => {
                    last_err = io::Error::other(e.message);
                }
            }
            if let Some(&delay_ms) = HTTP_RETRY_DELAYS_MS.get(retry_idx) {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                retry_idx += 1;
                continue;
            }
            return Err(last_err);
        }
    }

    async fn download_url_bytes(&self, url: &str) -> Result<Bytes, io::Error> {
        let seg = HlsTsSegment {
            url: url.to_owned(),
            offset: 0,
            size: 0,
            upstream_offset: 0,
        };
        self.download_full_segment(&seg).await
    }

    async fn stream_url_to_tx(
        &self,
        url: &str,
        tx: &mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
        mut rebaser: Option<&mut TsRebaser>,
    ) -> bool {
        let mut sent = 0u64;
        let mut retry_idx = 0usize;
        loop {
            if tx.is_closed() {
                return false;
            }
            let mut up_headers = self.headers.clone();
            if sent > 0 {
                upsert_header(&mut up_headers, "range", format!("bytes={sent}-"));
            }
            let mut failed_err: Option<io::Error> = None;
            let mut got = 0u64;
            match self
                .pool
                .open_stream(url, up_headers, Duration::from_secs(20))
                .await
            {
                Ok(up) if (200..300).contains(&up.status) => {
                    let up_status = up.status;
                    let PooledUpstream {
                        mut body, recycle, ..
                    } = up;
                    let mut skip = if up_status == 200 { sent } else { 0 };
                    while !tx.is_closed() {
                        match tokio::time::timeout(STREAM_FRAME_TIMEOUT, body.frame()).await {
                            Ok(Some(Ok(f))) => {
                                let Ok(mut data) = f.into_data() else {
                                    continue;
                                };
                                if data.is_empty() {
                                    continue;
                                }
                                if skip > 0 {
                                    if (data.len() as u64) <= skip {
                                        skip -= data.len() as u64;
                                        continue;
                                    }
                                    data = data.slice(skip as usize..);
                                    skip = 0;
                                }
                                let n = data.len() as u64;
                                let out = if let Some(ref mut rb) = rebaser {
                                    let rebased = rb.push(&data);
                                    if rebased.is_empty() {
                                        sent += n;
                                        got += n;
                                        continue;
                                    }
                                    Bytes::from(rebased)
                                } else {
                                    data
                                };
                                if tx.send(Ok(Frame::data(out))).await.is_err() {
                                    return false;
                                }
                                sent += n;
                                got += n;
                            }
                            Ok(Some(Err(e))) => {
                                failed_err = Some(io::Error::other(e.to_string()));
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                failed_err = Some(io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "HLS segment read timed out",
                                ));
                                break;
                            }
                        }
                    }
                    if failed_err.is_none() && !tx.is_closed() {
                        recycle.finish_if_clean(body).await;
                        return true;
                    }
                    drop(body);
                    drop(recycle);
                }
                Ok(up) => {
                    failed_err = Some(io::Error::other(format!("HLS segment HTTP {}", up.status)));
                }
                Err(e) => {
                    failed_err = Some(io::Error::other(e.message));
                }
            }
            if tx.is_closed() {
                return false;
            }
            if got > 0 {
                retry_idx = 0;
                continue;
            }
            if retry_idx >= HTTP_RETRY_DELAYS_MS.len() {
                let _ = tx
                    .send(Err(failed_err.unwrap_or_else(|| {
                        io::Error::other("HLS segment fetch failed")
                    })))
                    .await;
                return false;
            }
            tokio::time::sleep(Duration::from_millis(HTTP_RETRY_DELAYS_MS[retry_idx])).await;
            retry_idx += 1;
        }
    }

    async fn serve_live_loop(self: Arc<Self>, tx: mpsc::Sender<Result<Frame<Bytes>, io::Error>>) {
        let (mut current_pl, mut discontinuity_seqs, stale) = {
            let mut guard = self.live_state.lock().unwrap_or_else(|e| e.into_inner());
            let stale = guard.used_once || guard.fetched_at.elapsed() > HLS_LIVE_SNAPSHOT_STALE;
            guard.used_once = true;
            (
                guard.playlist.clone(),
                guard.discontinuity_seqs.clone(),
                stale,
            )
        };
        if stale
            && let Ok(body) =
                fetch_hls_playlist_text(&self.pool, &self.active_playlist_url, &self.headers).await
            && let Ok(pl) = ubit::stream::parse_hls_ts_segments(&self.active_playlist_url, &body)
        {
            let disc = parse_hls_discontinuity_sequences(&body);
            {
                let mut guard = self.live_state.lock().unwrap_or_else(|e| e.into_inner());
                guard.playlist = pl.clone();
                guard.discontinuity_seqs = disc.clone();
                guard.fetched_at = Instant::now();
            }
            current_pl = pl;
            discontinuity_seqs = disc;
        }

        let mut cached_audio_pl: Option<ubit::stream::HlsTsPlaylist> = None;
        let mut last_emitted_seq: Option<u64> = None;
        let mut mux_state = ubit::stream::LiveTsMuxState::new();
        let mut rebaser = TsRebaser::new();
        let mut first_iter = true;
        let mut poll_errors = 0usize;

        loop {
            if tx.is_closed() {
                return;
            }
            if !first_iter {
                let wait = Duration::from_millis(current_pl.live_poll_interval_ms());
                tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
                match fetch_hls_playlist_text(&self.pool, &self.active_playlist_url, &self.headers)
                    .await
                    .and_then(|body| {
                        let disc = parse_hls_discontinuity_sequences(&body);
                        ubit::stream::parse_hls_ts_segments(&self.active_playlist_url, &body)
                            .map(|pl| (pl, disc))
                            .map_err(|e| HttpError::new(e.status, e.message))
                    }) {
                    Ok((pl, disc)) => {
                        poll_errors = 0;
                        {
                            let mut guard =
                                self.live_state.lock().unwrap_or_else(|e| e.into_inner());
                            guard.playlist = pl.clone();
                            guard.discontinuity_seqs = disc.clone();
                            guard.fetched_at = Instant::now();
                        }
                        current_pl = pl;
                        discontinuity_seqs = disc;
                    }
                    Err(err) => {
                        poll_errors += 1;
                        if poll_errors >= HLS_LIVE_MAX_POLL_ERRORS {
                            let _ = tx.send(Err(io::Error::other(err.message()))).await;
                            return;
                        }
                        continue;
                    }
                }
            }
            first_iter = false;

            let next_segs: Vec<ubit::stream::HlsTsSegment> = current_pl
                .next_live_segments(last_emitted_seq, HLS_LIVE_EDGE_SEGMENTS)
                .to_vec();

            if !next_segs.is_empty()
                && let Some(ref aud_pl_url) = self.audio_playlist_url
            {
                let max_needed_seq = next_segs.last().map(|s| s.media_sequence).unwrap_or(0);
                let audio_needs_refresh = cached_audio_pl
                    .as_ref()
                    .and_then(|ap| ap.segments.last())
                    .is_none_or(|last| last.media_sequence < max_needed_seq);
                if audio_needs_refresh
                    && let Ok(body) =
                        fetch_hls_playlist_text(&self.pool, aud_pl_url, &self.headers).await
                    && let Ok(parsed_aud) = ubit::stream::parse_hls_ts_segments(aud_pl_url, &body)
                {
                    cached_audio_pl = Some(parsed_aud);
                }
            }

            for seg in next_segs {
                if tx.is_closed() {
                    return;
                }
                if last_emitted_seq.is_some() && discontinuity_seqs.contains(&seg.media_sequence) {
                    rebaser.mark_discontinuity();
                }
                if self.audio_playlist_url.is_some() {
                    let aud_url = cached_audio_pl.as_ref().and_then(|ap| {
                        ap.segments
                            .iter()
                            .find(|a| a.media_sequence == seg.media_sequence)
                            .or_else(|| {
                                ap.segments
                                    .iter()
                                    .min_by_key(|a| a.media_sequence.abs_diff(seg.media_sequence))
                            })
                            .map(|a| a.url.clone())
                    });
                    let (vid_res, aud_bytes) = if let Some(aurl) = aud_url {
                        let (vr, ar) = tokio::join!(
                            self.download_url_bytes(&seg.url),
                            self.download_url_bytes(&aurl)
                        );
                        (vr, ar.unwrap_or_default())
                    } else {
                        (self.download_url_bytes(&seg.url).await, Bytes::new())
                    };
                    let vid_bytes = match vid_res {
                        Ok(b) => b,
                        Err(_) => {
                            // Skip a transient vanished edge segment instead of killing the broadcast.
                            last_emitted_seq = Some(seg.media_sequence);
                            continue;
                        }
                    };
                    let merged = if aud_bytes.is_empty() {
                        vid_bytes.to_vec()
                    } else {
                        ubit::stream::merge_ts_video_and_audio(
                            &vid_bytes,
                            &aud_bytes,
                            &mut mux_state,
                        )
                    };
                    let mut rebased = rebaser.push(&merged);
                    let pending = rebaser.flush_pending();
                    if !pending.is_empty() {
                        rebased.extend_from_slice(&pending);
                    }
                    let merged_bytes = Bytes::from(rebased);
                    let mut off = 0usize;
                    while off < merged_bytes.len() {
                        let end = (off + HLS_LIVE_CHUNK_BYTES).min(merged_bytes.len());
                        if tx
                            .send(Ok(Frame::data(merged_bytes.slice(off..end))))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        off = end;
                    }
                } else {
                    if !self
                        .stream_url_to_tx(&seg.url, &tx, Some(&mut rebaser))
                        .await
                    {
                        return;
                    }
                    let pending = rebaser.flush_pending();
                    if !pending.is_empty()
                        && tx
                            .send(Ok(Frame::data(Bytes::from(pending))))
                            .await
                            .is_err()
                    {
                        return;
                    }
                }
                last_emitted_seq = Some(seg.media_sequence);
            }

            if !current_pl.is_live {
                let tail = rebaser.flush();
                if !tail.is_empty() && tx.send(Ok(Frame::data(Bytes::from(tail)))).await.is_err() {
                    return;
                }
                return;
            }
        }
    }

    pub(crate) fn serve(
        self: Arc<Self>,
        method: &Method,
        range_header: Option<&str>,
    ) -> StreamProxyResponse {
        if self.is_live {
            let live_headers = vec![
                ("content-type".to_owned(), "video/mp2t".to_owned()),
                ("cache-control".to_owned(), "no-store".to_owned()),
            ];
            if *method == Method::HEAD {
                return StreamProxyResponse {
                    status: 200,
                    headers: live_headers,
                    body: ProxyBody::Empty,
                };
            }
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(64);
            let sess = Arc::clone(&self);
            tokio::spawn(async move {
                let closed = tx.clone();
                tokio::select! {
                    biased;
                    _ = closed.closed() => {}
                    _ = sess.serve_live_loop(tx) => {}
                }
            });
            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            return StreamProxyResponse {
                status: 200,
                headers: live_headers,
                body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
            };
        }
        if self.total_size == 0 {
            if *method == Method::HEAD {
                return StreamProxyResponse {
                    status: 200,
                    headers: vec![("content-type".to_owned(), "video/mp2t".to_owned())],
                    body: ProxyBody::Empty,
                };
            }
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(64);
            let sess = Arc::clone(&self);
            tokio::spawn(async move {
                let work = async {
                    for (seg_idx, seg) in sess.segments.iter().enumerate() {
                        if tx.is_closed() {
                            return;
                        }
                        for ahead in 1..=HLS_PREFETCH_AHEAD {
                            if seg_idx + ahead < sess.segments.len() {
                                sess.prefetch_segment(seg_idx + ahead);
                            }
                        }
                        let cached_or_inflight = {
                            let guard = sess.seg_cache.lock().unwrap_or_else(|e| e.into_inner());
                            guard.entries.iter().any(|(i, _)| *i == seg_idx)
                                || guard.inflight.contains_key(&seg_idx)
                        };
                        if cached_or_inflight
                            && let Ok(bytes) = sess.fetch_segment_cached(seg_idx).await
                        {
                            if !bytes.is_empty() && tx.send(Ok(Frame::data(bytes))).await.is_err() {
                                return;
                            }
                            continue;
                        }
                        if !sess.stream_url_to_tx(&seg.url, &tx, None).await {
                            return;
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = tx.closed() => {}
                    _ = work => {}
                }
            });
            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            return StreamProxyResponse {
                status: 200,
                headers: vec![("content-type".to_owned(), "video/mp2t".to_owned())],
                body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
            };
        }

        let total = self.total_size;
        let (status, start, end) = if let Some(raw_range) = range_header {
            let Some((s, req_end)) = parse_client_byte_range(raw_range, total) else {
                let mut err = StreamProxyResponse::json_error(416, "Range Not Satisfiable");
                err.headers
                    .push(("content-range".to_owned(), format!("bytes */{total}")));
                return err;
            };
            let capped_end = req_end
                .min(s.saturating_add(HLS_MAX_PARTIAL_BYTES - 1))
                .min(total - 1);
            (206u16, s, capped_end)
        } else {
            (200u16, 0, total - 1)
        };
        let len = end - start + 1;
        let mut out_headers = vec![
            ("content-type".to_owned(), "video/mp2t".to_owned()),
            ("accept-ranges".to_owned(), "bytes".to_owned()),
            ("content-length".to_owned(), len.to_string()),
        ];
        if status == 206 {
            out_headers.push((
                "content-range".to_owned(),
                format!("bytes {start}-{end}/{total}"),
            ));
        }
        if *method == Method::HEAD {
            return StreamProxyResponse {
                status,
                headers: out_headers,
                body: ProxyBody::Empty,
            };
        }

        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(64);
        let sess = Arc::clone(&self);
        tokio::spawn(async move {
            let work = async {
                let req_len = end - start + 1;
                let mut cursor = start;
                while cursor <= end && !tx.is_closed() {
                    let blk_idx = cursor / HLS_BLOCK_SIZE;
                    let blk_start = blk_idx * HLS_BLOCK_SIZE;
                    let next_start = (blk_idx + 1).saturating_mul(HLS_BLOCK_SIZE);
                    if next_start < total && req_len >= HLS_BLOCK_SIZE {
                        sess.prefetch_block(blk_idx + 1);
                    }
                    let blk = match sess.get_block(blk_idx).await {
                        Ok(b) => b,
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            return;
                        }
                    };
                    if tx.is_closed() {
                        return;
                    }
                    let slice_start = (cursor - blk_start) as usize;
                    let slice_end =
                        (end - blk_start).min(blk.len().saturating_sub(1) as u64) as usize;
                    if slice_start >= blk.len() || slice_end < slice_start {
                        let _ = tx
                            .send(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "HLS block truncated",
                            )))
                            .await;
                        return;
                    }
                    let chunk = if slice_start == 0 && slice_end + 1 == blk.len() {
                        blk
                    } else {
                        blk.slice(slice_start..=slice_end)
                    };
                    cursor += chunk.len() as u64;
                    if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                        return;
                    }
                }
            };
            tokio::select! {
                biased;
                _ = tx.closed() => {}
                _ = work => {}
            }
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        StreamProxyResponse {
            status,
            headers: out_headers,
            body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamTokenMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub stream_url: String,
    pub container: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio: Option<String>,
    pub height: u32,
    pub hls: bool,
    pub content_type: String,
    pub kind: String,
    pub title: String,
    pub source: String,
}

#[derive(Clone, Default)]
struct StreamMeta {
    height: u32,
    title: String,
    source: String,
}

#[derive(Clone)]
struct StreamTokenEntry {
    token: String,
    at: u64,
    kind: StreamKind,
    meta: StreamMeta,
}

fn describe_stream_entry(entry: &StreamTokenEntry) -> StreamTokenMetadata {
    let stream_url = format!("/v1/discover/stream/{}", entry.token);
    let title = entry.meta.title.clone();
    let source = entry.meta.source.clone();
    let height = entry.meta.height;
    match &entry.kind {
        StreamKind::VirtualWebm { .. } => StreamTokenMetadata {
            url: None,
            stream_url,
            container: "webm".to_owned(),
            video: Some("vp9".to_owned()),
            audio: Some("opus".to_owned()),
            height,
            hls: false,
            content_type: "video/webm".to_owned(),
            kind: "virtual-webm".to_owned(),
            title,
            source,
        },
        StreamKind::HlsTs {
            playlist_url,
            headers,
            ..
        } => StreamTokenMetadata {
            url: (!playlist_url.is_empty() && headers_allow_direct_passthrough(headers))
                .then(|| playlist_url.clone()),
            stream_url,
            container: "ts".to_owned(),
            video: Some("h264".to_owned()),
            audio: Some("aac".to_owned()),
            height,
            hls: true,
            content_type: "application/x-mpegURL".to_owned(),
            kind: "hls-ts".to_owned(),
            title,
            source,
        },
        StreamKind::Http {
            url,
            content_type,
            headers,
            ..
        } => {
            let ct_raw = if content_type.is_empty() {
                "video/mp4"
            } else {
                content_type.as_str()
            };
            let ct = ct_raw.to_ascii_lowercase();
            let is_audio = ct.starts_with("audio/");
            let is_webm = ct.contains("webm");
            let video = if is_audio {
                None
            } else if is_webm {
                Some("vp9".to_owned())
            } else {
                Some("h264".to_owned())
            };
            StreamTokenMetadata {
                url: (!url.is_empty() && headers_allow_direct_passthrough(headers))
                    .then(|| url.clone()),
                stream_url,
                container: if is_webm { "webm" } else { "mp4" }.to_owned(),
                video,
                audio: Some(if is_webm { "opus" } else { "aac" }.to_owned()),
                height,
                hls: false,
                content_type: ct_raw.to_owned(),
                kind: "http".to_owned(),
                title,
                source,
            }
        }
    }
}

#[derive(Clone)]
struct SubTokenEntry {
    token: String,
    at: u64,
    url: String,
}

#[derive(Default)]
struct TokenStore {
    streams: VecDeque<StreamTokenEntry>,
    subs: VecDeque<SubTokenEntry>,
}

pub struct DiscoverVideo {
    config: DiscoverVideoConfig,
    tokens: Mutex<TokenStore>,
    yt_direct_failed_at: Arc<AtomicU64>,
    http_pool: Arc<GuardedHttpPool>,
    storyboards: YoutubeStoryboards,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn random_token_hex48() -> String {
    let bytes: [u8; 24] = rand::random();
    let mut out = String::with_capacity(48);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn is_token_hex48(s: &str) -> bool {
    s.len() == 48 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn sha256_hex(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn norm_text(s: &str) -> String {
    let mut out = String::new();
    let mut prev_space = true;
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_space = false;
        } else if !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }
    out.trim().to_owned()
}

pub(crate) fn value_as_u64(v: Option<&Value>) -> Option<u64> {
    match v? {
        Value::Number(n) => n.as_u64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite() && *f >= 0.0)
                .map(|f| f.round() as u64)
        }),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f.round() as u64),
        _ => None,
    }
}

fn value_as_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn is_peertube_video_url(raw_url: &str) -> bool {
    let Ok(u) = Url::parse(raw_url) else {
        return false;
    };
    let Some(id) = parse_peertube_video_path(u.path()) else {
        return false;
    };
    (6..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_peertube_channel_url(raw_url: &str) -> bool {
    let Ok(u) = Url::parse(raw_url) else {
        return false;
    };
    let host = u.host_str().unwrap_or("").to_ascii_lowercase();
    if host.contains("youtube.com")
        || host.contains("rumble.com")
        || host.contains("odysee.com")
        || host.contains("soundcloud.com")
    {
        return false;
    }
    parse_peertube_channel_path(u.path()).is_some()
}

fn is_odysee_url(raw_url: &str) -> bool {
    let low = raw_url.to_ascii_lowercase();
    low.contains("odysee.com") || low.contains("lbry.tv")
}

fn detect_watch_source(raw_url: &str) -> Option<&'static str> {
    let trimmed = raw_url.trim();
    if trimmed.starts_with('@') && !trimmed.chars().any(char::is_whitespace) {
        return Some("youtube");
    }
    if trimmed.len() == 24 && trimmed.starts_with("UC") {
        return Some("youtube");
    }
    let parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let host = host.strip_prefix("www.").unwrap_or(&host);
    let host = host.strip_prefix("m.").unwrap_or(host);
    match host {
        "youtube.com" | "youtu.be" | "music.youtube.com" => Some("youtube"),
        "soundcloud.com" | "on.soundcloud.com" => Some("soundcloud"),
        "rumble.com" => Some("rumble"),
        "odysee.com" | "lbry.tv" => Some("odysee"),
        _ if parse_peertube_channel_path(parsed.path()).is_some()
            || parse_peertube_video_path(parsed.path()).is_some() =>
        {
            Some("peertube")
        }
        _ => None,
    }
}

fn has_ascii_word(hay: &str, word: &str) -> bool {
    let hb = hay.as_bytes();
    let wb = word.as_bytes();
    if wb.is_empty() || wb.len() > hb.len() {
        return false;
    }
    for (idx, win) in hb.windows(wb.len()).enumerate() {
        if win == wb {
            let end = idx + wb.len();
            let left_ok = idx == 0 || !hb[idx - 1].is_ascii_alphanumeric();
            let right_ok = end == hb.len() || !hb[end].is_ascii_alphanumeric();
            if left_ok && right_ok {
                return true;
            }
        }
    }
    false
}

fn starts_with_en_lang(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0] == b'e' && b[1] == b'n' && (b.len() == 2 || !b[2].is_ascii_alphanumeric())
}

pub(crate) fn audio_track_score(f: &Value) -> i32 {
    let mut score: i32 = 0;
    let track = f.get("audioTrack").filter(|v| v.is_object());
    let track_id = track
        .and_then(|t| t.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let display = track
        .and_then(|t| t.get("displayName"))
        .and_then(Value::as_str)
        .or_else(|| f.get("formatNote").and_then(Value::as_str))
        .or_else(|| f.get("note").and_then(Value::as_str))
        .unwrap_or("")
        .to_ascii_lowercase();
    let lang = f
        .get("lang")
        .or_else(|| f.get("language"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_default = track
        .and_then(|t| t.get("audioIsDefault"))
        .and_then(Value::as_bool)
        .or_else(|| f.get("isDefault").and_then(Value::as_bool));
    let is_auto_dubbed = track
        .and_then(|t| t.get("isAutoDubbed"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let is_original = has_ascii_word(&display, "original")
        || has_ascii_word(&display, "orig")
        || lang.contains("orig")
        || track_id.ends_with(".4");
    let is_dubbed = is_auto_dubbed
        || track_id.ends_with(".10")
        || has_ascii_word(&display, "dubbed")
        || has_ascii_word(&display, "descriptive");

    if is_default == Some(true) {
        score += 1000;
    }
    if is_original {
        score += 500;
    }
    if is_dubbed {
        score -= 400;
    } else if is_default == Some(false) && !is_original {
        score -= 250;
    }
    if track.is_none() && lang.is_empty() && is_default.is_none() {
        score += 200;
    }
    if starts_with_en_lang(&lang)
        || starts_with_en_lang(&track_id)
        || has_ascii_word(&display, "english")
    {
        score += 100;
    }
    let xtags_low = f
        .get("xtags")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let url_str = f.get("url").and_then(Value::as_str).unwrap_or("");
    let is_drc = f.get("isDrc").and_then(Value::as_bool).unwrap_or(false)
        || xtags_low.contains("drc")
        || url_str.contains("drc=1")
        || url_str.contains("drc%3D1");
    if is_drc {
        score -= 20;
    }
    score
}

fn audio_format_bitrate(f: &Value) -> u64 {
    value_as_u64(f.get("averageBitrate"))
        .or_else(|| value_as_u64(f.get("bitrate")))
        .or_else(|| value_as_u64(f.get("tbr")))
        .or_else(|| value_as_u64(f.get("filesize")))
        .or_else(|| value_as_u64(f.get("contentLength")))
        .unwrap_or(0)
}

pub(crate) fn pick_preferred_audio<'a>(formats: &[&'a Value]) -> Option<&'a Value> {
    formats.iter().copied().max_by(|a, b| {
        audio_track_score(a)
            .cmp(&audio_track_score(b))
            .then_with(|| audio_format_bitrate(a).cmp(&audio_format_bitrate(b)))
    })
}

fn pick_preferred_quality<'a>(
    qualities: &'a [QualityItem],
    requested_quality: &str,
    audio_only: bool,
) -> Option<&'a QualityItem> {
    if qualities.is_empty() {
        return None;
    }
    if audio_only || requested_quality.eq_ignore_ascii_case("audio") {
        return qualities
            .iter()
            .find(|q| q.id == "audio")
            .or_else(|| qualities.last());
    }
    if !requested_quality.is_empty()
        && let Some(exact) = qualities
            .iter()
            .find(|q| q.id.eq_ignore_ascii_case(requested_quality))
    {
        return Some(exact);
    }
    let video_only: Vec<&QualityItem> = qualities.iter().filter(|q| q.height > 0).collect();
    video_only
        .iter()
        .copied()
        .find(|q| q.height <= 1080)
        .or_else(|| video_only.first().copied())
        .or_else(|| qualities.first())
}

fn quality_label_for(height: u32, fps: u32, extra: &str) -> String {
    if height == 0 {
        return if extra.is_empty() {
            "Audio only".to_owned()
        } else {
            extra.to_owned()
        };
    }
    let fps_tag = if fps >= 50 {
        fps.to_string()
    } else {
        String::new()
    };
    let tier = if height >= 2160 {
        format!("{height}p{fps_tag} (4K)")
    } else {
        format!("{height}p{fps_tag}")
    };
    if extra.is_empty() {
        tier
    } else {
        format!("{tier} · {extra}")
    }
}

fn is_in_library(
    lib_ids: &HashSet<String>,
    lib_titles: &HashSet<String>,
    acquire_id: &str,
    title: &str,
) -> bool {
    if !acquire_id.is_empty() && lib_ids.contains(&acquire_id.to_ascii_lowercase()) {
        return true;
    }
    let t = norm_text(title);
    !t.is_empty() && lib_titles.contains(&t)
}

fn mark_items_in_library(
    items: &mut [Value],
    lib_ids: &HashSet<String>,
    lib_titles: &HashSet<String>,
) {
    for item in items {
        let acq = item.get("acquireId").and_then(Value::as_str).unwrap_or("");
        let title = item.get("title").and_then(Value::as_str).unwrap_or("");
        let hit = is_in_library(lib_ids, lib_titles, acq, title);
        item["inLibrary"] = Value::Bool(hit);
    }
}

fn is_followed(followed: &[FollowedCreatorInfo], source: &str, url: &str, id: &str) -> bool {
    let low_url = url.to_ascii_lowercase();
    followed.iter().any(|c| {
        (!id.is_empty() && c.id == id)
            || (!low_url.is_empty() && c.url.to_ascii_lowercase() == low_url)
            || (c.source == source
                && !id.is_empty()
                && !c.channel_id.is_empty()
                && id.ends_with(&c.channel_id))
    })
}

fn parse_content_range_bounds(header: &str) -> Option<(u64, u64)> {
    // e.g. "bytes 0-999/5000" -> Some((0, 999))
    let rest = header.trim().strip_prefix("bytes ")?;
    let range_part = rest.split('/').next()?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end = end_s.trim().parse::<u64>().ok()?;
    (end >= start).then_some((start, end))
}

fn parse_content_range_total(header: &str) -> Option<u64> {
    let total_s = header.trim().rsplit_once('/')?.1.trim();
    total_s.parse::<u64>().ok()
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

fn remove_header(headers: &mut Vec<(String, String)>, name: &str) {
    headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
}

/// A ubit format's request headers, cut down to the proxy allowlist (`sanitizeProxyHeaders(f.headers)`).
fn parse_format_headers(f: &Value) -> Vec<(String, String)> {
    sanitize_proxy_headers(f.get("headers"))
}

fn extract_clen_from_url(raw_url: &str) -> Option<u64> {
    let parsed = Url::parse(raw_url).ok()?;
    for (k, v) in parsed.query_pairs() {
        if k == "clen"
            && let Ok(n) = v.trim().parse::<u64>()
            && n > 0
        {
            return Some(n);
        }
    }
    None
}

enum ParsedClientRange {
    OpenEnded(u64),
    Bounded(u64, u64),
    Raw(String),
}

fn parse_raw_client_range(header: &str) -> ParsedClientRange {
    let trimmed = header.trim();
    let Some(rest) = trimmed
        .get(..6)
        .filter(|p| p.eq_ignore_ascii_case("bytes="))
        .and_then(|_| trimmed.get(6..))
    else {
        return ParsedClientRange::Raw(trimmed.to_owned());
    };
    let first = rest.split(',').next().unwrap_or("").trim();
    let Some((s_str, e_str)) = first.split_once('-') else {
        return ParsedClientRange::Raw(trimmed.to_owned());
    };
    let s_trim = s_str.trim();
    let e_trim = e_str.trim();
    if s_trim.is_empty() {
        return ParsedClientRange::Raw(trimmed.to_owned());
    }
    let Ok(start) = s_trim.parse::<u64>() else {
        return ParsedClientRange::Raw(trimmed.to_owned());
    };
    if e_trim.is_empty() {
        return ParsedClientRange::OpenEnded(start);
    }
    let Ok(end) = e_trim.parse::<u64>() else {
        return ParsedClientRange::Raw(trimmed.to_owned());
    };
    if end < start {
        return ParsedClientRange::Raw(trimmed.to_owned());
    }
    ParsedClientRange::Bounded(start, end)
}

fn is_retryable_http_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

async fn serve_direct_http_stream(
    url: String,
    content_type: String,
    base_headers: Vec<(String, String)>,
    size_hint: u64,
    method: &Method,
    range_header: Option<&str>,
    pool: Arc<GuardedHttpPool>,
) -> StreamProxyResponse {
    let known_total = (size_hint > 0)
        .then_some(size_hint)
        .or_else(|| extract_clen_from_url(&url));

    // Cap open-ended `Range: bytes=N-` to 4 MiB (prevents YouTube's >9.4 MiB throttle and
    // avoids long zero-window stalls when the player's ring buffer is full) and rewrite
    // `.googlevideo.com/videoplayback` ranges to `&range=start-end` when total length is known.
    let mut initial_url = url.clone();
    let mut initial_range_hdr: Option<String> = range_header.map(str::to_owned);
    let mut synthesized_query_range: Option<(u64, u64, u64)> = None;

    if *method == Method::GET
        && let Some(raw_r) = range_header
    {
        match parse_raw_client_range(raw_r) {
            ParsedClientRange::OpenEnded(start) => {
                if let Some(tot) = known_total
                    && start >= tot
                {
                    let mut err = StreamProxyResponse::json_error(416, "Range Not Satisfiable");
                    err.headers
                        .push(("content-range".to_owned(), format!("bytes */{tot}")));
                    return err;
                }
                let mut req_end = start.saturating_add(DIRECT_HTTP_MAX_PARTIAL_BYTES - 1);
                if let Some(tot) = known_total {
                    req_end = req_end.min(tot - 1);
                }
                let (target, use_query_range) = build_range_request_target(&url, start, req_end);
                if use_query_range && let Some(tot) = known_total {
                    initial_url = target;
                    initial_range_hdr = None;
                    synthesized_query_range = Some((start, req_end, tot));
                } else {
                    initial_range_hdr = Some(format!("bytes={start}-{req_end}"));
                }
            }
            ParsedClientRange::Bounded(start, end) => {
                if let Some(tot) = known_total
                    && start >= tot
                {
                    let mut err = StreamProxyResponse::json_error(416, "Range Not Satisfiable");
                    err.headers
                        .push(("content-range".to_owned(), format!("bytes */{tot}")));
                    return err;
                }
                let req_end = match known_total {
                    Some(tot) => end.min(tot - 1),
                    None => end,
                };
                let (target, use_query_range) = build_range_request_target(&url, start, req_end);
                if use_query_range && let Some(tot) = known_total {
                    initial_url = target;
                    initial_range_hdr = None;
                    synthesized_query_range = Some((start, req_end, tot));
                } else {
                    initial_range_hdr = Some(format!("bytes={start}-{req_end}"));
                }
            }
            ParsedClientRange::Raw(raw) => {
                initial_range_hdr = Some(raw);
            }
        }
    }

    let mut attempt = 0usize;
    let upstream = loop {
        let mut up_headers = base_headers.clone();
        if let Some(ref r) = initial_range_hdr {
            upsert_header(&mut up_headers, "range", r.clone());
        } else {
            remove_header(&mut up_headers, "range");
        }
        match pool
            .open_request(
                method.clone(),
                &initial_url,
                up_headers,
                Duration::from_secs(20),
            )
            .await
        {
            Ok(u) => {
                if is_retryable_http_status(u.status) && attempt < HTTP_RETRY_DELAYS_MS.len() {
                    drop(u);
                    tokio::time::sleep(Duration::from_millis(HTTP_RETRY_DELAYS_MS[attempt])).await;
                    attempt += 1;
                    continue;
                }
                break u;
            }
            Err(err) => {
                if err.status != 400 && err.status != 403 && attempt < HTTP_RETRY_DELAYS_MS.len() {
                    tokio::time::sleep(Duration::from_millis(HTTP_RETRY_DELAYS_MS[attempt])).await;
                    attempt += 1;
                    continue;
                }
                let st = if err.status > 0 { err.status } else { 502 };
                return StreamProxyResponse::json_error(st, &err.message);
            }
        }
    };

    let mut upstream = upstream;
    let mut synthetic_head = false;
    if *method == Method::HEAD && matches!(upstream.status, 403 | 405 | 501) {
        // CDNs like googlevideo.com reject HTTP HEAD with 403 while accepting a 1-byte Range GET.
        drop(upstream);
        let mut probe_headers = base_headers.clone();
        upsert_header(
            &mut probe_headers,
            "range",
            range_header.unwrap_or("bytes=0-0").to_owned(),
        );
        if let Ok(probed) = pool
            .open_request(Method::GET, &url, probe_headers, Duration::from_secs(20))
            .await
        {
            upstream = probed;
            synthetic_head = range_header.is_none();
        } else {
            return StreamProxyResponse::json_error(
                403,
                "Upstream rejected HTTP HEAD and 1-byte probe failed",
            );
        }
    }

    let mut code = if upstream.status > 0 {
        upstream.status
    } else {
        200
    };
    if code >= 400 {
        let content_range = upstream.header("content-range").map(str::to_owned);
        drop(upstream);
        let mut err =
            StreamProxyResponse::json_error(code, &format!("Upstream answered HTTP {code}"));
        if code == 416
            && let Some(cr) = content_range
        {
            err.headers.push(("content-range".to_owned(), cr));
        }
        return err;
    }

    let mut out_headers = vec![("accept-ranges".to_owned(), "bytes".to_owned())];
    for name in [
        "content-type",
        "content-length",
        "content-range",
        "accept-ranges",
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
        upsert_header(&mut out_headers, "content-type", content_type);
    }

    // When we used `&range=start-req_end` on `.googlevideo.com`, YouTube answers HTTP 200
    // with only the requested slice and no Content-Range header; synthesize exact 206 headers.
    let mut synthesized_bounds: Option<(u64, u64)> = None;
    if code == 200
        && let Some((start, req_end, total)) = synthesized_query_range
    {
        let upstream_len = upstream
            .header("content-length")
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&n| n > 0);
        let slice_len = upstream_len.unwrap_or(req_end - start + 1);
        let actual_end = start
            .saturating_add(slice_len)
            .saturating_sub(1)
            .min(total - 1);
        let actual_len = actual_end - start + 1;
        code = 206;
        upsert_header(&mut out_headers, "content-length", actual_len.to_string());
        upsert_header(
            &mut out_headers,
            "content-range",
            format!("bytes {start}-{actual_end}/{total}"),
        );
        synthesized_bounds = Some((start, actual_end));
    }

    if *method == Method::HEAD {
        let mut head_status = code;
        if synthetic_head
            && code == 206
            && let Some(total) = upstream
                .header("content-range")
                .and_then(parse_content_range_total)
        {
            head_status = 200;
            upsert_header(&mut out_headers, "content-length", total.to_string());
            out_headers.retain(|(k, _)| !k.eq_ignore_ascii_case("content-range"));
        }
        drop(upstream);
        return StreamProxyResponse {
            status: head_status,
            headers: out_headers,
            body: ProxyBody::Empty,
        };
    }

    // Determine exact byte bounds if available so mid-stream upstream drops can resume seamlessly.
    let resume_bounds: Option<(u64, u64)> = synthesized_bounds
        .or_else(|| {
            upstream
                .header("content-range")
                .and_then(parse_content_range_bounds)
        })
        .or_else(|| {
            if code == 200
                && upstream
                    .header("accept-ranges")
                    .is_some_and(|v| v.eq_ignore_ascii_case("bytes"))
            {
                let len = upstream.header("content-length")?.parse::<u64>().ok()?;
                (len > 0).then_some((0, len - 1))
            } else {
                None
            }
        });

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(64);
    tokio::spawn(async move {
        let work = async {
            let PooledUpstream {
                mut body, recycle, ..
            } = upstream;
            let mut written = 0u64;
            let expected_len = resume_bounds.map(|(s, e)| e - s + 1);
            let mut last_err: Option<io::Error> = None;

            // First drain the already-opened upstream response.
            while !tx.is_closed() {
                match tokio::time::timeout(STREAM_FRAME_TIMEOUT, body.frame()).await {
                    Ok(Some(Ok(frame))) => {
                        if let Ok(chunk) = frame.into_data() {
                            if chunk.is_empty() {
                                continue;
                            }
                            let send_chunk = if let Some(exp) = expected_len {
                                let rem = exp.saturating_sub(written) as usize;
                                if rem == 0 {
                                    break;
                                }
                                if chunk.len() > rem {
                                    chunk.slice(..rem)
                                } else {
                                    chunk
                                }
                            } else {
                                chunk
                            };
                            written += send_chunk.len() as u64;
                            if tx.send(Ok(Frame::data(send_chunk))).await.is_err() {
                                return;
                            }
                            if expected_len.is_some_and(|exp| written >= exp) {
                                break;
                            }
                        }
                    }
                    Ok(Some(Err(e))) => {
                        last_err = Some(io::Error::other(e.to_string()));
                        break;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        last_err = Some(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Upstream stream timed out",
                        ));
                        break;
                    }
                }
            }
            if last_err.is_none()
                && expected_len.is_none_or(|exp| written >= exp)
                && !tx.is_closed()
            {
                recycle.finish_if_clean(body).await;
            } else {
                drop(body);
                drop(recycle);
            }

            // If we know the byte range and upstream closed early, resume from exact offset.
            if let Some((start, end)) = resume_bounds {
                let mut cursor = start.saturating_add(written);
                let mut retry_idx = 0usize;
                let mut made_progress = written > 0;
                while cursor <= end && !tx.is_closed() {
                    if !made_progress {
                        if retry_idx >= HTTP_RETRY_DELAYS_MS.len() {
                            let _ = tx
                                .send(Err(last_err.unwrap_or_else(|| {
                                    io::Error::new(
                                        io::ErrorKind::UnexpectedEof,
                                        format!("Upstream truncated at {cursor}/{end}"),
                                    )
                                })))
                                .await;
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(HTTP_RETRY_DELAYS_MS[retry_idx]))
                            .await;
                        retry_idx += 1;
                    }
                    made_progress = false;

                    let (resume_url, use_query_range) =
                        build_range_request_target(&url, cursor, end);
                    let mut req_headers = base_headers.clone();
                    if use_query_range {
                        remove_header(&mut req_headers, "range");
                    } else {
                        upsert_header(&mut req_headers, "range", format!("bytes={cursor}-{end}"));
                    }
                    let up = match pool
                        .open_request(
                            Method::GET,
                            &resume_url,
                            req_headers,
                            Duration::from_secs(20),
                        )
                        .await
                    {
                        Ok(u) if (200..300).contains(&u.status) => u,
                        Ok(u) => {
                            last_err = Some(io::Error::other(format!(
                                "Upstream resume answered HTTP {}",
                                u.status
                            )));
                            continue;
                        }
                        Err(e) => {
                            last_err = Some(io::Error::other(e.message));
                            continue;
                        }
                    };

                    let up_status = up.status;
                    let PooledUpstream {
                        body: mut resumed_body,
                        recycle: resumed_recycle,
                        ..
                    } = up;
                    let mut skip = if up_status == 200 && !use_query_range && cursor > 0 {
                        cursor
                    } else {
                        0
                    };
                    let need = end - cursor + 1;
                    let mut got = 0u64;
                    let mut resume_err: Option<io::Error> = None;
                    while got < need && !tx.is_closed() {
                        match tokio::time::timeout(STREAM_FRAME_TIMEOUT, resumed_body.frame()).await
                        {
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
                                    let rem = (need - got) as usize;
                                    let send_chunk = if chunk.len() > rem {
                                        chunk.slice(..rem)
                                    } else {
                                        chunk
                                    };
                                    got += send_chunk.len() as u64;
                                    if tx.send(Ok(Frame::data(send_chunk))).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Ok(Some(Err(e))) => {
                                resume_err = Some(io::Error::other(e.to_string()));
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                resume_err = Some(io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "Upstream resume timed out",
                                ));
                                break;
                            }
                        }
                    }
                    if resume_err.is_none() && got == need && !tx.is_closed() {
                        resumed_recycle.finish_if_clean(resumed_body).await;
                    } else {
                        drop(resumed_body);
                        drop(resumed_recycle);
                    }
                    if let Some(err) = resume_err {
                        last_err = Some(err);
                    }
                    cursor = cursor.saturating_add(got);
                    if got > 0 {
                        retry_idx = 0;
                        made_progress = true;
                    }
                }
            } else if let Some(err) = last_err
                && !tx.is_closed()
            {
                let _ = tx.send(Err(err)).await;
            }
        };
        tokio::select! {
            biased;
            _ = tx.closed() => {}
            _ = work => {}
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    StreamProxyResponse {
        status: code,
        headers: out_headers,
        body: ProxyBody::Stream(StreamBody::new(stream).boxed_unsync()),
    }
}

fn headers_allow_direct_passthrough(headers: &[(String, String)]) -> bool {
    !headers.iter().any(|(k, v)| {
        if v.trim().is_empty() {
            return false;
        }
        let low = k.trim().to_ascii_lowercase();
        matches!(
            low.as_str(),
            "authorization" | "cookie" | "referer" | "origin" | "proxy-authorization"
        ) || low.starts_with("x-")
    })
}

fn absolutize_home_relay_url(raw: &str, base: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('/') {
        format!("{base}{trimmed}")
    } else {
        trimmed.to_owned()
    }
}

fn rewrite_home_relay_watch_urls(data: &mut Value, base: &str) {
    let Some(obj) = data.as_object_mut() else {
        return;
    };
    for field in ["streamUrl", "thumbnail"] {
        if let Some(raw) = obj.get(field).and_then(Value::as_str).map(str::to_owned)
            && raw.trim().starts_with('/')
        {
            obj.insert(
                field.to_owned(),
                Value::String(absolutize_home_relay_url(&raw, base)),
            );
        }
    }
    if let Some(qualities) = obj.get_mut("qualities").and_then(Value::as_array_mut) {
        for q in qualities {
            if let Some(qobj) = q.as_object_mut() {
                // `directUrl` is bound to the relay's WAN IP; always stream via the relay proxy URL.
                qobj.remove("directUrl");
                if let Some(raw) = qobj
                    .get("streamUrl")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    && raw.trim().starts_with('/')
                {
                    qobj.insert(
                        "streamUrl".to_owned(),
                        Value::String(absolutize_home_relay_url(&raw, base)),
                    );
                }
            }
        }
    }
    if let Some(subs) = obj.get_mut("subtitles").and_then(Value::as_array_mut) {
        for sub in subs {
            if let Some(sobj) = sub.as_object_mut()
                && let Some(raw) = sobj.get("url").and_then(Value::as_str).map(str::to_owned)
                && raw.trim().starts_with('/')
            {
                sobj.insert(
                    "url".to_owned(),
                    Value::String(absolutize_home_relay_url(&raw, base)),
                );
            }
        }
    }
}

impl DiscoverVideo {
    pub fn new(config: DiscoverVideoConfig) -> Self {
        let http_pool = GuardedHttpPool::new(config.allow_private_urls);
        Self {
            config,
            tokens: Mutex::new(TokenStore::default()),
            yt_direct_failed_at: Arc::new(AtomicU64::new(0)),
            http_pool,
            storyboards: YoutubeStoryboards::default(),
        }
    }

    pub(crate) fn config(&self) -> &DiscoverVideoConfig {
        &self.config
    }

    fn youtube_ubit_fallback_enabled(&self) -> bool {
        self.config.youtube_api_base == DEFAULT_YT_API_BASE || !self.config.ubit_bin.is_empty()
    }

    /// True for the thumb token of a storyboard sheet that a watch of this instance gave to a
    /// client. A sheet is optional clearnet egress, so the HTTP API and the IPC commands refuse
    /// it while a privacy mode is on.
    pub fn is_storyboard_sheet_token(&self, token: &str) -> bool {
        self.storyboards.is_sheet_token(token)
    }

    #[cfg(test)]
    pub(crate) fn storyboards(&self) -> &YoutubeStoryboards {
        &self.storyboards
    }

    /// The storyboard of a YouTube URL, from one InnerTube player request per video in ten
    /// minutes. `None` when the URL has no video id or the video has no usable storyboard.
    async fn youtube_storyboard(
        &self,
        raw_url: &str,
        ops: &dyn DiscoverCreatorOps,
    ) -> Option<Arc<Storyboard>> {
        let video_id = extract_youtube_video_id(raw_url)?;
        let register_sheet = |u: &str| ops.register_storyboard_sheet(u);
        let player = fetch_youtube_innertube_player_with_opts(
            &video_id,
            &self.config.youtube_api_base,
            self.config.allow_private_urls,
            YoutubePlayerOptions {
                force_refresh: false,
                require_streams: false,
                prefer_seekable: false,
            },
        );
        self.storyboards
            .lookup(&video_id, player, &register_sheet)
            .await
    }

    fn lock_tokens(&self) -> std::sync::MutexGuard<'_, TokenStore> {
        self.tokens
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn register_stream(&self, kind: StreamKind, meta: StreamMeta) -> String {
        let now = now_ms();
        let token = random_token_hex48();
        let mut store = self.lock_tokens();
        store
            .streams
            .retain(|e| now.saturating_sub(e.at) <= TOKEN_TTL_MS);
        let low_water = (MAX_STREAM_TOKENS * 4) / 5;
        if store.streams.len() >= MAX_STREAM_TOKENS {
            while store.streams.len() >= low_water {
                store.streams.pop_front();
            }
        }
        store.streams.push_back(StreamTokenEntry {
            token: token.clone(),
            at: now,
            kind,
            meta,
        });
        format!("/v1/discover/stream/{token}")
    }

    /// Return rich codec/container/HLS/title/source metadata for an active `/v1/discover/stream/<token>`.
    pub fn describe_stream_token(&self, token: &str) -> Option<StreamTokenMetadata> {
        if !is_token_hex48(token) {
            return None;
        }
        let now = now_ms();
        let store = self.lock_tokens();
        let entry = store
            .streams
            .iter()
            .find(|e| e.token == token && now.saturating_sub(e.at) <= TOKEN_TTL_MS)?;
        Some(describe_stream_entry(entry))
    }

    /// Look up an upstream HTTP(S) or HLS URL for an active discover stream token when no custom
    /// auth/session/referer headers are required (so a Cast receiver can fetch it directly).
    pub fn direct_stream_info(&self, token: &str) -> Option<(String, String, bool)> {
        let now = now_ms();
        let store = self.lock_tokens();
        let entry = store
            .streams
            .iter()
            .find(|e| e.token == token && now.saturating_sub(e.at) <= TOKEN_TTL_MS)?;
        match &entry.kind {
            StreamKind::Http {
                url,
                content_type,
                headers,
                ..
            } if !url.is_empty() && headers_allow_direct_passthrough(headers) => {
                Some((url.clone(), content_type.clone(), false))
            }
            StreamKind::HlsTs {
                playlist_url,
                headers,
                ..
            } if !playlist_url.is_empty() && headers_allow_direct_passthrough(headers) => Some((
                playlist_url.clone(),
                "application/x-mpegURL".to_owned(),
                true,
            )),
            _ => None,
        }
    }

    fn register_sub(&self, url: &str) -> String {
        let trimmed = url.trim();
        if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
            return String::new();
        }
        let now = now_ms();
        let token = random_token_hex48();
        let mut store = self.lock_tokens();
        store
            .subs
            .retain(|e| now.saturating_sub(e.at) <= TOKEN_TTL_MS);
        let low_water = (MAX_SUB_TOKENS * 4) / 5;
        if store.subs.len() >= MAX_SUB_TOKENS {
            while store.subs.len() >= low_water {
                store.subs.pop_front();
            }
        }
        store.subs.push_back(SubTokenEntry {
            token: token.clone(),
            at: now,
            url: trimmed.to_owned(),
        });
        format!("/v1/discover/sub/{token}")
    }

    fn build_youtube_qualities(
        &self,
        player_data: &Value,
        chapters: &[Chapter],
        video_id: &str,
    ) -> Vec<QualityItem> {
        let sd = player_data.get("streamingData");
        let title = player_data
            .pointer("/videoDetails/title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let adaptive = sd
            .and_then(|s| s.get("adaptiveFormats"))
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let muxed = sd
            .and_then(|s| s.get("formats"))
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let yt_ua = player_data
            .get("_ytUserAgent")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(YT_ANDROID_UA);
        let headers = vec![("user-agent".to_owned(), yt_ua.to_owned())];

        let best_audio_webm = WEBM_AUDIO_ITAGS.iter().find_map(|&itag| {
            let cands: Vec<&Value> = adaptive
                .iter()
                .filter(|f| {
                    value_as_u64(f.get("itag")) == Some(u64::from(itag))
                        && f.get("url")
                            .and_then(Value::as_str)
                            .is_some_and(|u| !u.is_empty())
                        && value_as_u64(f.pointer("/indexRange/end")).is_some()
                        && value_as_u64(f.get("contentLength")).unwrap_or(0) > 0
                })
                .collect();
            pick_preferred_audio(&cands)
        });

        let m4a_140: Vec<&Value> = adaptive
            .iter()
            .filter(|f| {
                value_as_u64(f.get("itag")) == Some(140)
                    && f.get("url")
                        .and_then(Value::as_str)
                        .is_some_and(|u| !u.is_empty())
            })
            .collect();
        let best_audio_m4a = pick_preferred_audio(&m4a_140).or_else(|| {
            let m4a_any: Vec<&Value> = adaptive
                .iter()
                .filter(|f| {
                    f.get("mimeType")
                        .and_then(Value::as_str)
                        .is_some_and(|m| m.to_ascii_lowercase().starts_with("audio/mp4"))
                        && f.get("url")
                            .and_then(Value::as_str)
                            .is_some_and(|u| !u.is_empty())
                })
                .collect();
            pick_preferred_audio(&m4a_any)
        });

        let mut qualities = Vec::new();
        let mut seen_heights = HashSet::new();
        let mut seen_mp4_heights = HashSet::new();

        if let Some(af) = best_audio_webm {
            let audio_itag = value_as_u64(af.get("itag")).unwrap_or(251) as u32;
            let audio_url = af
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let audio_size = value_as_u64(af.get("contentLength")).unwrap_or(0);
            let audio_index_end = value_as_u64(af.pointer("/indexRange/end")).unwrap_or(0);

            let mut webm_videos: Vec<&Value> = adaptive
                .iter()
                .filter(|f| {
                    let itag = value_as_u64(f.get("itag")).unwrap_or(0) as u32;
                    WEBM_VIDEO_ITAGS.contains(&itag)
                        && f.get("url")
                            .and_then(Value::as_str)
                            .is_some_and(|u| !u.is_empty())
                        && value_as_u64(f.pointer("/indexRange/end")).is_some()
                        && value_as_u64(f.get("contentLength")).unwrap_or(0) > 0
                })
                .collect();
            webm_videos.sort_by(|a, b| {
                let ha = value_as_u64(a.get("height")).unwrap_or(0);
                let hb = value_as_u64(b.get("height")).unwrap_or(0);
                let fa = value_as_u64(a.get("fps")).unwrap_or(0);
                let fb = value_as_u64(b.get("fps")).unwrap_or(0);
                hb.cmp(&ha).then_with(|| fb.cmp(&fa))
            });

            for vf in webm_videos {
                let h = value_as_u64(vf.get("height")).unwrap_or(0) as u32;
                if h == 0 || !seen_heights.insert(h) {
                    continue;
                }
                let fps = value_as_u64(vf.get("fps")).unwrap_or(0) as u32;
                let video_itag = value_as_u64(vf.get("itag")).unwrap_or(0) as u32;
                let video_url = vf
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let video_size = value_as_u64(vf.get("contentLength")).unwrap_or(0);
                let video_index_end = value_as_u64(vf.pointer("/indexRange/end")).unwrap_or(0);

                qualities.push(QualityItem {
                    id: format!("{h}p"),
                    label: quality_label_for(h, fps, ""),
                    height: h,
                    codec: "vp9+opus".to_owned(),
                    direct_url: None,
                    stream_url: self.register_stream(
                        StreamKind::VirtualWebm {
                            video_id: video_id.to_owned(),
                            video_itag,
                            audio_itag,
                            video_url,
                            video_size,
                            video_index_end,
                            audio_url: audio_url.clone(),
                            audio_size,
                            audio_index_end,
                            chapters: chapters.to_vec(),
                            headers: headers.clone(),
                            refresh_url: String::new(),
                            from_ubit: false,
                            session: Arc::new(tokio::sync::Mutex::new(None)),
                        },
                        StreamMeta {
                            height: h,
                            title: title.clone(),
                            source: "youtube".to_owned(),
                        },
                    ),
                });
            }
        }

        for mf in muxed {
            let Some(url) = mf
                .get("url")
                .and_then(Value::as_str)
                .filter(|u| !u.is_empty())
            else {
                continue;
            };
            let h = value_as_u64(mf.get("height")).unwrap_or(360) as u32;
            let h = if h == 0 { 360 } else { h };
            if !seen_mp4_heights.insert(h) {
                continue;
            }
            let first_at_height = seen_heights.insert(h);
            let fps = value_as_u64(mf.get("fps")).unwrap_or(0) as u32;
            let size_bytes = value_as_u64(mf.get("contentLength")).unwrap_or(0);
            qualities.push(QualityItem {
                id: if first_at_height {
                    format!("{h}p")
                } else {
                    format!("{h}p-mp4")
                },
                label: quality_label_for(h, fps, "MP4"),
                height: h,
                codec: "h264+aac".to_owned(),
                direct_url: Some(url.to_owned()),
                stream_url: self.register_stream(
                    StreamKind::Http {
                        url: url.to_owned(),
                        content_type: "video/mp4".to_owned(),
                        headers: headers.clone(),
                        size_bytes,
                    },
                    StreamMeta {
                        height: h,
                        title: title.clone(),
                        source: "youtube".to_owned(),
                    },
                ),
            });
        }

        if let Some(audio_pick) = best_audio_m4a.or(best_audio_webm)
            && let Some(url) = audio_pick
                .get("url")
                .and_then(Value::as_str)
                .filter(|u| !u.is_empty())
        {
            let is_webm = audio_pick
                .get("mimeType")
                .and_then(Value::as_str)
                .is_some_and(|m| m.to_ascii_lowercase().contains("webm"));
            let size_bytes = value_as_u64(audio_pick.get("contentLength")).unwrap_or(0);
            qualities.push(QualityItem {
                id: "audio".to_owned(),
                label: "Audio only".to_owned(),
                height: 0,
                codec: if is_webm { "opus" } else { "aac" }.to_owned(),
                direct_url: Some(url.to_owned()),
                stream_url: self.register_stream(
                    StreamKind::Http {
                        url: url.to_owned(),
                        content_type: if is_webm { "audio/webm" } else { "audio/mp4" }.to_owned(),
                        headers,
                        size_bytes,
                    },
                    StreamMeta {
                        height: 0,
                        title,
                        source: "youtube".to_owned(),
                    },
                ),
            });
        }

        qualities
    }

    fn build_ubit_qualities(&self, info: &Value, webpage_url: &str) -> Vec<QualityItem> {
        let raw_formats = info
            .get("formats")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let is_timeline_strip = |f: &Value| -> bool {
            f.get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| id.to_ascii_lowercase().starts_with("timeline-"))
        };
        let is_hls_url = |f: &Value| -> bool {
            let Some(u) = f
                .get("url")
                .and_then(Value::as_str)
                .filter(|u| !u.is_empty())
            else {
                return false;
            };
            if f.get("proto").and_then(Value::as_str) == Some("hls") {
                return true;
            }
            let low = u.to_ascii_lowercase();
            let path = low.split('?').next().unwrap_or(&low);
            path.ends_with(".m3u8") || low.contains(".m3u8")
        };
        let is_direct_url = |f: &Value| -> bool {
            f.get("url")
                .and_then(Value::as_str)
                .is_some_and(|u| !u.is_empty())
                && !is_hls_url(f)
        };

        let mut direct_muxed: Vec<&Value> = raw_formats
            .iter()
            .filter(|f| {
                !is_timeline_strip(f)
                    && is_direct_url(f)
                    && f.get("vcodec").and_then(Value::as_str) != Some("none")
                    && f.get("acodec").and_then(Value::as_str) != Some("none")
            })
            .collect();
        direct_muxed.sort_by(|a, b| {
            value_as_u64(b.get("height"))
                .unwrap_or(0)
                .cmp(&value_as_u64(a.get("height")).unwrap_or(0))
        });

        let mut hls_muxed: Vec<&Value> = raw_formats
            .iter()
            .filter(|f| {
                !is_timeline_strip(f)
                    && is_hls_url(f)
                    && f.get("vcodec").and_then(Value::as_str) != Some("none")
                    && f.get("acodec").and_then(Value::as_str) != Some("none")
            })
            .collect();
        hls_muxed.sort_by(|a, b| {
            value_as_u64(b.get("height"))
                .unwrap_or(0)
                .cmp(&value_as_u64(a.get("height")).unwrap_or(0))
        });

        let mut audio_fmts: Vec<&Value> = raw_formats
            .iter()
            .filter(|f| {
                !is_timeline_strip(f)
                    && is_direct_url(f)
                    && f.get("vcodec").and_then(Value::as_str) == Some("none")
                    && f.get("acodec").and_then(Value::as_str) != Some("none")
            })
            .collect();
        audio_fmts.sort_by(|a, b| {
            audio_track_score(b)
                .cmp(&audio_track_score(a))
                .then_with(|| audio_format_bitrate(b).cmp(&audio_format_bitrate(a)))
        });

        let webm_audio_list: Vec<&Value> = audio_fmts
            .iter()
            .copied()
            .filter(|f| {
                f.get("ext")
                    .and_then(Value::as_str)
                    .is_some_and(|e| e.eq_ignore_ascii_case("webm"))
                    && value_as_u64(f.get("filesize")).unwrap_or(0) > 0
            })
            .collect();
        let webm_audio = pick_preferred_audio(&webm_audio_list);
        let mut webm_videos: Vec<&Value> = if webm_audio.is_some() {
            raw_formats
                .iter()
                .filter(|f| {
                    !is_timeline_strip(f)
                        && is_direct_url(f)
                        && f.get("ext")
                            .and_then(Value::as_str)
                            .is_some_and(|e| e.eq_ignore_ascii_case("webm"))
                        && f.get("vcodec").and_then(Value::as_str) != Some("none")
                        && f.get("acodec").and_then(Value::as_str) == Some("none")
                        && value_as_u64(f.get("filesize")).unwrap_or(0) > 0
                        && value_as_u64(f.get("height")).unwrap_or(0) > 0
                })
                .collect()
        } else {
            Vec::new()
        };
        webm_videos.sort_by(|a, b| {
            value_as_u64(b.get("height"))
                .unwrap_or(0)
                .cmp(&value_as_u64(a.get("height")).unwrap_or(0))
                .then_with(|| {
                    value_as_u64(b.get("fps"))
                        .unwrap_or(0)
                        .cmp(&value_as_u64(a.get("fps")).unwrap_or(0))
                })
        });

        let info_id = info.get("id").and_then(Value::as_str).unwrap_or("");
        let title = info
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let source = info
            .get("site")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| {
                if webpage_url.contains("youtube.com") || webpage_url.contains("youtu.be") {
                    "youtube".to_owned()
                } else if webpage_url.contains("rumble.com") {
                    "rumble".to_owned()
                } else {
                    "web".to_owned()
                }
            });
        let mut seen = HashSet::new();
        let mut qualities = Vec::new();

        if let Some(wa) = webm_audio {
            let audio_itag = value_as_u64(wa.get("id")).unwrap_or(0) as u32;
            let audio_url = wa
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let audio_size = value_as_u64(wa.get("filesize")).unwrap_or(0);
            let audio_index_end = value_as_u64(wa.pointer("/indexRange/end")).unwrap_or(0);
            let audio_headers = parse_format_headers(wa);
            for f in webm_videos {
                let h = value_as_u64(f.get("height")).unwrap_or(0) as u32;
                if h == 0 || !seen.insert(h) {
                    continue;
                }
                let fps = value_as_u64(f.get("fps")).unwrap_or(0) as u32;
                let video_itag = value_as_u64(f.get("id")).unwrap_or(0) as u32;
                let video_url = f
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let video_size = value_as_u64(f.get("filesize")).unwrap_or(0);
                let video_index_end = value_as_u64(f.pointer("/indexRange/end")).unwrap_or(0);
                let mut headers = audio_headers.clone();
                for (k, v) in parse_format_headers(f) {
                    upsert_header(&mut headers, &k, v);
                }
                qualities.push(QualityItem {
                    id: format!("{h}p"),
                    label: quality_label_for(h, fps, ""),
                    height: h,
                    codec: "vp9+opus".to_owned(),
                    direct_url: None,
                    stream_url: self.register_stream(
                        StreamKind::VirtualWebm {
                            video_id: info_id.to_owned(),
                            video_itag,
                            audio_itag,
                            video_url,
                            video_size,
                            video_index_end,
                            audio_url: audio_url.clone(),
                            audio_size,
                            audio_index_end,
                            chapters: Vec::new(),
                            headers,
                            refresh_url: webpage_url.to_owned(),
                            from_ubit: true,
                            session: Arc::new(tokio::sync::Mutex::new(None)),
                        },
                        StreamMeta {
                            height: h,
                            title: title.clone(),
                            source: source.clone(),
                        },
                    ),
                });
            }
        }

        let mut seen_mp4_muxed = HashSet::new();
        for f in direct_muxed {
            let h = value_as_u64(f.get("height")).unwrap_or(720) as u32;
            let h = if h == 0 { 720 } else { h };
            let ext = if f
                .get("ext")
                .and_then(Value::as_str)
                .is_some_and(|e| e.eq_ignore_ascii_case("webm"))
            {
                "webm"
            } else {
                "mp4"
            };
            let first_at_height = seen.insert(h);
            // Always preserve one muxed MP4 rendition per height (e.g. YouTube itag 18 360p)
            // even when a VirtualWebm entry already occupies that height, so 2nd-gen Chromecast
            // can pick a directly playable H.264/AAC MP4 stream.
            let is_new_mp4 = ext == "mp4" && seen_mp4_muxed.insert(h);
            if !first_at_height && !is_new_mp4 {
                continue;
            }
            let ct = if ext == "webm" {
                "video/webm"
            } else {
                "video/mp4"
            };
            let fps = value_as_u64(f.get("fps")).unwrap_or(0) as u32;
            let url = f
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let size_bytes = value_as_u64(f.get("filesize")).unwrap_or(0);
            let headers = parse_format_headers(f);
            qualities.push(QualityItem {
                id: if first_at_height {
                    format!("{h}p")
                } else {
                    format!("{h}p-mp4")
                },
                label: if first_at_height {
                    quality_label_for(h, fps, "")
                } else {
                    quality_label_for(h, fps, "MP4")
                },
                height: h,
                codec: ext.to_owned(),
                direct_url: (!url.is_empty()).then(|| url.clone()),
                stream_url: self.register_stream(
                    StreamKind::Http {
                        url,
                        content_type: ct.to_owned(),
                        headers,
                        size_bytes,
                    },
                    StreamMeta {
                        height: h,
                        title: title.clone(),
                        source: source.clone(),
                    },
                ),
            });
        }

        let mut hls_sorted = hls_muxed;
        hls_sorted.sort_by(|a, b| {
            let hb = value_as_u64(b.get("height")).unwrap_or(0);
            let ha = value_as_u64(a.get("height")).unwrap_or(0);
            hb.cmp(&ha).then_with(|| {
                let bb = value_as_u64(b.get("bitrate")).unwrap_or(0);
                let ba = value_as_u64(a.get("bitrate")).unwrap_or(0);
                bb.cmp(&ba)
            })
        });
        let mut seen_hls = HashSet::new();
        for f in hls_sorted {
            let h = value_as_u64(f.get("height")).unwrap_or(720) as u32;
            let h = if h == 0 { 720 } else { h };
            if !seen_hls.insert(h) {
                continue;
            }
            let first_at_height = seen.insert(h);
            let fps = value_as_u64(f.get("fps")).unwrap_or(0) as u32;
            let url = f
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let audio_playlist_url = f
                .get("audioTrackURL")
                .or_else(|| f.get("audio_track_url"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let headers = parse_format_headers(f);
            qualities.push(QualityItem {
                id: if first_at_height {
                    format!("{h}p")
                } else {
                    format!("{h}p-hls")
                },
                label: quality_label_for(h, fps, ""),
                height: h,
                codec: "mpegts".to_owned(),
                direct_url: None,
                stream_url: self.register_stream(
                    StreamKind::HlsTs {
                        playlist_url: url,
                        audio_playlist_url,
                        headers,
                        session: Arc::new(tokio::sync::Mutex::new(None)),
                    },
                    StreamMeta {
                        height: h,
                        title: title.clone(),
                        source: source.clone(),
                    },
                ),
            });
        }

        qualities.sort_by_key(|b| std::cmp::Reverse(b.height));

        if let Some(first_audio) = audio_fmts.first().copied() {
            let m4a_hi_list: Vec<&Value> = audio_fmts
                .iter()
                .copied()
                .filter(|f| {
                    f.get("ext").and_then(Value::as_str).is_some_and(|e| {
                        e.eq_ignore_ascii_case("m4a") || e.eq_ignore_ascii_case("mp4")
                    }) && value_as_u64(f.get("bitrate")).unwrap_or(0) >= 96_000
                })
                .collect();
            let af = pick_preferred_audio(&m4a_hi_list).unwrap_or(first_audio);
            let ext = af
                .get("ext")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("m4a")
                .to_ascii_lowercase();
            let ct = if ext == "webm" {
                "audio/webm"
            } else {
                "audio/mp4"
            };
            let url = af
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let size_bytes = value_as_u64(af.get("filesize")).unwrap_or(0);
            let headers = parse_format_headers(af);
            qualities.push(QualityItem {
                id: "audio".to_owned(),
                label: "Audio only".to_owned(),
                height: 0,
                codec: ext,
                direct_url: (!url.is_empty()).then(|| url.clone()),
                stream_url: self.register_stream(
                    StreamKind::Http {
                        url,
                        content_type: ct.to_owned(),
                        headers,
                        size_bytes,
                    },
                    StreamMeta {
                        height: 0,
                        title,
                        source,
                    },
                ),
            });
        }

        qualities
    }

    async fn watch_youtube(
        &self,
        raw_url: &str,
        quality: &str,
        audio_only: bool,
        ops: &dyn DiscoverCreatorOps,
    ) -> Result<Value, HttpError> {
        let video_id = extract_youtube_video_id(raw_url)
            .ok_or_else(|| HttpError::new(400, "Could not find a YouTube video ID in that link"))?;
        let register_thumb = |u: &str| ops.register_thumb(u);
        let accept_streams: fn(&Value) -> bool = if audio_only || quality == "audio" {
            has_audio
        } else {
            has_watch_stream
        };
        let (player_res, mut next_meta) = tokio::join!(
            fetch_youtube_innertube_player_accepting(
                &video_id,
                &self.config.youtube_api_base,
                self.config.allow_private_urls,
                YoutubePlayerOptions {
                    force_refresh: false,
                    require_streams: true,
                    prefer_seekable: true,
                },
                accept_streams
            ),
            fetch_youtube_next_meta(
                &video_id,
                &self.config.youtube_api_base,
                self.config.allow_private_urls,
                &register_thumb
            )
        );
        let player_data = player_res?;
        let vd = player_data.get("videoDetails");
        let duration = value_as_u64(vd.and_then(|v| v.get("lengthSeconds"))).filter(|&d| d > 0);
        let description = truncate_chars(
            vd.and_then(|v| v.get("shortDescription"))
                .and_then(Value::as_str)
                .unwrap_or(""),
            8000,
        );
        let chapters = extract_chapters_from_description(&description, duration.unwrap_or(0));
        let qualities = self.build_youtube_qualities(&player_data, &chapters, &video_id);
        let register_sheet = |u: &str| ops.register_storyboard_sheet(u);
        let storyboard = self.storyboards.for_player(
            &player_data,
            duration.unwrap_or(0) as f64,
            &register_sheet,
        );
        let picked = pick_preferred_quality(&qualities, quality, audio_only)
            .ok_or_else(|| {
                HttpError::new(
                    502,
                    "No playable stream formats found for this YouTube video",
                )
            })?
            .clone();

        let raw_caps = player_data
            .pointer("/captions/playerCaptionsTracklistRenderer/captionTracks")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut subtitles = Vec::new();
        for c in raw_caps.iter().take(12) {
            let base_url = c
                .get("baseUrl")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if base_url.is_empty() {
                continue;
            }
            let vtt_url = if base_url.contains("fmt=") {
                base_url.to_owned()
            } else if base_url.contains('?') {
                format!("{base_url}&fmt=vtt")
            } else {
                format!("{base_url}?fmt=vtt")
            };
            let sub_url = self.register_sub(&vtt_url);
            if sub_url.is_empty() {
                continue;
            }
            let lang = c
                .get("languageCode")
                .and_then(Value::as_str)
                .unwrap_or("und");
            let name = c
                .pointer("/name/simpleText")
                .or_else(|| c.pointer("/name/runs/0/text"))
                .and_then(Value::as_str)
                .unwrap_or(lang);
            let auto = c.get("kind").and_then(Value::as_str) == Some("asr");
            subtitles.push(json!({
                "lang": lang,
                "name": name,
                "auto": auto,
                "url": sub_url,
            }));
        }

        let raw_thumb = vd
            .and_then(|v| v.pointer("/thumbnail/thumbnails"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|t| t.get("url"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| format!("https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"));
        let chan_id = vd
            .and_then(|v| v.get("channelId"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let chan_url = if chan_id.is_empty() {
            String::new()
        } else {
            format!("https://www.youtube.com/channel/{chan_id}")
        };
        let webpage_url = format!("https://www.youtube.com/watch?v={video_id}");
        let creator_id = if chan_id.is_empty() {
            String::new()
        } else {
            format!("youtube:{chan_id}")
        };
        let title = truncate_chars(
            vd.and_then(|v| v.get("title"))
                .and_then(Value::as_str)
                .unwrap_or(&video_id),
            300,
        );
        let author = truncate_chars(
            vd.and_then(|v| v.get("author"))
                .and_then(Value::as_str)
                .unwrap_or("YouTube"),
            120,
        );
        let upload_date = player_data
            .pointer("/microformat/playerMicroformatRenderer/publishDate")
            .and_then(Value::as_str)
            .unwrap_or("");
        let view_count = value_as_u64(vd.and_then(|v| v.get("viewCount")));
        let is_live = vd
            .and_then(|v| v.get("isLiveContent"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
            && duration.is_none();

        let (lib_ids, lib_titles) = ops.library_matcher().await;
        mark_items_in_library(&mut next_meta.related, &lib_ids, &lib_titles);
        let acquire_id = acquire_id_for("youtube", &webpage_url);
        let in_lib = is_in_library(&lib_ids, &lib_titles, &acquire_id, &title);
        let followed = ops.followed_creators();
        let creator_followed = is_followed(&followed, "youtube", &chan_url, &creator_id);
        let avatar_url = normalize_creator_avatar_url(&next_meta.avatar_url);
        let avatar = if avatar_url.is_empty() {
            String::new()
        } else {
            ops.register_thumb(&avatar_url)
        };

        self.prewarm_stream_token(&picked.stream_url);

        let mut resp = json!({
            "id": format!("youtube:{video_id}"),
            "source": "youtube",
            "title": title,
            "description": description,
            "duration": duration,
            "uploadDate": upload_date,
            "viewCount": view_count,
            "isLive": is_live,
            "thumbnail": ops.register_thumb(&raw_thumb),
            "webpageUrl": webpage_url,
            "creator": {
                "id": creator_id,
                "source": "youtube",
                "name": author,
                "handle": "",
                "url": chan_url,
                "channelId": chan_id,
                "avatar": avatar,
                "avatarUrl": avatar_url,
                "subscriberText": next_meta.subscriber_text,
                "followed": creator_followed,
            },
            "selectedQuality": picked.id,
            "streamUrl": picked.stream_url,
            "qualities": qualities,
            "chapters": chapters,
            "subtitles": subtitles,
            "related": next_meta.related,
            "acquireId": acquire_id,
            "inLibrary": in_lib,
        });
        if let Some(ref direct_url) = picked.direct_url {
            resp["directUrl"] = Value::String(direct_url.clone());
        }
        if let Some(storyboard) = storyboard {
            resp["storyboard"] = storyboard.to_json();
        }
        Ok(resp)
    }

    async fn watch_via_ubit(
        &self,
        raw_url: &str,
        source_hint: &str,
        quality: &str,
        audio_only: bool,
        ops: &dyn DiscoverCreatorOps,
    ) -> Result<Value, HttpError> {
        let want_rumble_oembed = source_hint.eq_ignore_ascii_case("rumble")
            || raw_url.to_ascii_lowercase().contains("rumble.com");
        let rumble_oembed = if want_rumble_oembed {
            fetch_rumble_oembed(
                raw_url,
                &self.config.rumble_site_origin,
                self.config.allow_private_urls,
            )
            .await
        } else {
            None
        };
        let canonical_rumble_embed = if want_rumble_oembed {
            extract_rumble_embed_id(raw_url).or_else(|| {
                rumble_oembed
                    .as_ref()
                    .and_then(|o| o.get("html"))
                    .and_then(Value::as_str)
                    .and_then(extract_rumble_embed_id)
            })
        } else {
            None
        };
        let info = if let Some(ref eid) = canonical_rumble_embed {
            let embed_url = format!("https://rumble.com/embed/{eid}");
            match ubit_info(
                &self.config.ubit_bin,
                &embed_url,
                &self.config.ubit_config_dir,
                Duration::from_secs(25),
            )
            .await
            {
                Ok(v) => v,
                Err(_) => ubit_info(
                    &self.config.ubit_bin,
                    raw_url,
                    &self.config.ubit_config_dir,
                    Duration::from_secs(25),
                )
                .await
                .map_err(|e| HttpError::new(e.status().unwrap_or(502), e.message()))?,
            }
        } else {
            ubit_info(
                &self.config.ubit_bin,
                raw_url,
                &self.config.ubit_config_dir,
                Duration::from_secs(25),
            )
            .await
            .map_err(|e| HttpError::new(e.status().unwrap_or(502), e.message()))?
        };

        let webpage_url = info
            .get("webpageURL")
            .and_then(Value::as_str)
            .filter(|s| !(s.is_empty() || (want_rumble_oembed && s.contains("/embed/"))))
            .unwrap_or(raw_url)
            .to_owned();
        let qualities = self.build_ubit_qualities(&info, &webpage_url);

        let site = info.get("site").and_then(Value::as_str).unwrap_or("");
        // A YouTube audio request takes an audio track or nothing: music must not get a video.
        let needs_audio = source_hint == "youtube" && (audio_only || quality == "audio");
        let picked = pick_preferred_quality(&qualities, quality, audio_only)
            .filter(|picked| !needs_audio || picked.id == "audio")
            .ok_or_else(|| {
                HttpError::new(
                    502,
                    format!(
                        "No direct playable video streams found for {}",
                        if site.is_empty() { "this page" } else { site }
                    ),
                )
            })?
            .clone();

        let src = if !source_hint.is_empty() {
            source_hint.to_owned()
        } else if !site.is_empty() {
            site.to_ascii_lowercase()
        } else {
            "web".to_owned()
        };
        let acquire_id = acquire_id_for(&src, &webpage_url);
        let duration = value_as_u64(info.get("duration")).filter(|&d| d > 0);
        let description = truncate_chars(
            info.get("description")
                .and_then(Value::as_str)
                .unwrap_or(""),
            8000,
        );
        let chapters: Vec<Chapter> = if let Some(arr) = info
            .get("chapters")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            arr.iter()
                .map(|c| Chapter {
                    title: c
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    start_sec: value_as_f64(c.get("startTime").or_else(|| c.get("start_time")))
                        .unwrap_or(0.0),
                    end_sec: value_as_f64(c.get("endTime").or_else(|| c.get("end_time")))
                        .filter(|&e| e > 0.0),
                })
                .collect()
        } else {
            extract_chapters_from_description(&description, duration.unwrap_or(0))
        };

        let mut subtitles = Vec::new();
        if let Some(raw_subs) = info.get("subtitles").and_then(Value::as_array) {
            for s in raw_subs.iter().take(12) {
                let raw_sub_url = s.get("url").and_then(Value::as_str).unwrap_or("");
                let sub_url = self.register_sub(raw_sub_url);
                if sub_url.is_empty() {
                    continue;
                }
                let lang = s.get("lang").and_then(Value::as_str).unwrap_or("und");
                let name = s.get("name").and_then(Value::as_str).unwrap_or(lang);
                let auto = s
                    .get("isAutoGenerated")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                subtitles.push(json!({
                    "lang": lang,
                    "name": name,
                    "auto": auto,
                    "url": sub_url,
                }));
            }
        }

        let item_id = info
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let h = sha256_hex(&webpage_url);
                h[..12].to_owned()
            });
        let title = truncate_chars(
            info.get("title")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(&webpage_url),
            300,
        );
        let raw_thumb = info
            .get("thumbnail")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                rumble_oembed
                    .as_ref()
                    .and_then(|oe| oe.get("thumbnail_url"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let thumb = raw_thumb.map(|u| ops.register_thumb(u)).unwrap_or_default();
        let mut author = truncate_chars(
            info.get("author")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| (!site.is_empty()).then_some(site))
                .unwrap_or(&src),
            120,
        );
        let mut creator_id = String::new();
        let mut creator_handle = String::new();
        let mut creator_url = String::new();
        let mut creator_channel_id = String::new();
        let creator_avatar = String::new();
        let creator_subscriber_text = String::new();
        let creator_verified = false;
        let mut related: Vec<Value> = Vec::new();
        if src == "rumble"
            && let Some(oe) = rumble_oembed.as_ref()
        {
            if let Some(oe_name) = oe
                .get("author_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && (author.eq_ignore_ascii_case("rumble") || author.is_empty())
            {
                author = truncate_chars(oe_name, 120);
            }
            if let Some(oe_url) = oe.get("author_url").and_then(Value::as_str)
                && let Some((kind, slug, canonical)) = parse_rumble_channel_url(oe_url)
            {
                creator_id = format!("rumble:{kind}/{}", slug.to_ascii_lowercase());
                creator_handle = slug.clone();
                creator_url = canonical;
                creator_channel_id = format!("{kind}/{slug}");
            }
        }

        let (lib_ids, lib_titles) = ops.library_matcher().await;
        let in_lib = is_in_library(&lib_ids, &lib_titles, &acquire_id, &title);
        mark_items_in_library(&mut related, &lib_ids, &lib_titles);
        let followed = ops.followed_creators();
        let creator_followed =
            !creator_url.is_empty() && is_followed(&followed, &src, &creator_url, &creator_id);

        self.prewarm_stream_token(&picked.stream_url);

        let mut resp = json!({
            "id": format!("{src}:{item_id}"),
            "source": src,
            "title": title,
            "description": description,
            "duration": duration,
            "uploadDate": info.get("uploadDate").and_then(Value::as_str).unwrap_or(""),
            "viewCount": value_as_u64(info.get("viewCount")).filter(|&v| v > 0),
            "isLive": info.get("isLive").and_then(Value::as_bool).unwrap_or(false),
            "thumbnail": thumb,
            "webpageUrl": webpage_url,
            "creator": {
                "id": creator_id,
                "source": src,
                "name": author,
                "handle": creator_handle,
                "url": creator_url,
                "channelId": creator_channel_id,
                "avatar": creator_avatar,
                "subscriberText": creator_subscriber_text,
                "verified": creator_verified,
                "followed": creator_followed,
            },
            "selectedQuality": picked.id,
            "streamUrl": picked.stream_url,
            "qualities": qualities,
            "chapters": chapters,
            "subtitles": subtitles,
            "related": related,
            "acquireId": acquire_id,
            "inLibrary": in_lib,
        });
        if let Some(ref direct_url) = picked.direct_url {
            resp["directUrl"] = Value::String(direct_url.clone());
        }
        Ok(resp)
    }

    async fn finalize_direct_watch(
        &self,
        mut raw: DirectVideoResolution,
        quality: &str,
        audio_only: bool,
        ops: &dyn DiscoverCreatorOps,
    ) -> Result<Value, HttpError> {
        let qualities: Vec<QualityItem> = raw
            .streams
            .into_iter()
            .map(|s| {
                let direct_url = (!s.url.is_empty()).then(|| s.url.clone());
                let height = s.height;
                let is_hls = s.hls || is_m3u8_url(&s.url);
                let kind = if is_hls {
                    StreamKind::HlsTs {
                        playlist_url: s.url,
                        audio_playlist_url: None,
                        headers: Vec::new(),
                        session: Arc::new(tokio::sync::Mutex::new(None)),
                    }
                } else {
                    StreamKind::Http {
                        url: s.url,
                        content_type: "video/mp4".to_owned(),
                        headers: Vec::new(),
                        size_bytes: s.size_bytes,
                    }
                };
                QualityItem {
                    id: s.id,
                    label: s.label,
                    height,
                    codec: s.codec,
                    direct_url,
                    stream_url: self.register_stream(
                        kind,
                        StreamMeta {
                            height,
                            title: raw.title.clone(),
                            source: raw.source.clone(),
                        },
                    ),
                }
            })
            .collect();
        let picked = pick_preferred_quality(&qualities, quality, audio_only)
            .ok_or_else(|| HttpError::new(502, "No playable streams available for this video"))?
            .clone();

        let (lib_ids, lib_titles) = ops.library_matcher().await;
        mark_items_in_library(&mut raw.related, &lib_ids, &lib_titles);
        let acquire_id = acquire_id_for(&raw.source, &raw.webpage_url);
        let in_lib = is_in_library(&lib_ids, &lib_titles, &acquire_id, &raw.title);
        let followed = ops.followed_creators();
        let creator_followed =
            is_followed(&followed, &raw.source, &raw.creator.url, &raw.creator.id);
        let subtitles: Vec<Value> = raw
            .subtitles
            .into_iter()
            .filter_map(|s| {
                let u = self.register_sub(&s.url);
                (!u.is_empty()).then(|| {
                    json!({
                        "lang": s.lang,
                        "name": s.name,
                        "auto": s.auto,
                        "url": u,
                    })
                })
            })
            .collect();

        let mut resp = json!({
            "id": raw.id,
            "source": raw.source,
            "title": raw.title,
            "description": raw.description,
            "duration": raw.duration,
            "uploadDate": raw.upload_date,
            "viewCount": raw.view_count,
            "isLive": raw.is_live,
            "thumbnail": if raw.thumbnail_url.is_empty() { String::new() } else { ops.register_thumb(&raw.thumbnail_url) },
            "webpageUrl": raw.webpage_url,
            "creator": {
                "id": raw.creator.id,
                "source": raw.creator.source,
                "name": raw.creator.name,
                "handle": raw.creator.handle,
                "url": raw.creator.url,
                "channelId": raw.creator.channel_id,
                "avatar": if raw.creator.avatar_url.is_empty() { String::new() } else { ops.register_thumb(&raw.creator.avatar_url) },
                "subscriberText": raw.creator.subscriber_text,
                "followed": creator_followed,
            },
            "selectedQuality": picked.id,
            "streamUrl": picked.stream_url,
            "qualities": qualities,
            "chapters": raw.chapters,
            "subtitles": subtitles,
            "related": raw.related,
            "acquireId": acquire_id,
            "inLibrary": in_lib,
        });
        if let Some(ref direct_url) = picked.direct_url {
            resp["directUrl"] = Value::String(direct_url.clone());
        }
        Ok(resp)
    }

    pub(crate) async fn watch_via_home_relay(
        &self,
        raw_url: &str,
        quality: &str,
        audio_only: bool,
    ) -> Result<Value, HttpError> {
        let Some(storage_dir) = &self.config.storage_dir else {
            return Err(HttpError::new(503, "Home relay unavailable"));
        };
        let home_relay = crate::external::store::ExternalStore::open(storage_dir)
            .get()
            .home_relay;
        let base = home_relay.url.trim().trim_end_matches('/');
        if !home_relay.enabled || base.is_empty() {
            return Err(HttpError::new(503, "Home relay not enabled"));
        }
        let endpoint = format!("{base}/v1/discover/watch");
        let mut headers = vec![("content-type".to_owned(), "application/json".to_owned())];
        let token = home_relay.api_token.trim();
        if !token.is_empty() {
            headers.push(("authorization".to_owned(), format!("Bearer {token}")));
        }
        let res = http_fetch_bytes(
            &endpoint,
            HttpFetchOptions {
                method: Method::POST,
                headers,
                body: RequestBody::Json(json!({
                    "url": raw_url,
                    "source": "youtube",
                    "quality": quality,
                    "audioOnly": audio_only,
                })),
                timeout_ms: 15_000,
                max_bytes: 2 * 1024 * 1024,
                allow_private: self.config.allow_private_urls,
                allow_lan: true,
            },
        )
        .await
        .map_err(|e| HttpError::new(e.status, e.to_string()))?;
        if !(200..300).contains(&res.status) {
            return Err(HttpError::new(
                res.status,
                format!("Home relay watch answered {}", res.status),
            ));
        }
        let mut data: Value = serde_json::from_slice(&res.body)
            .map_err(|_| HttpError::new(502, "Home relay returned invalid JSON"))?;
        rewrite_home_relay_watch_urls(&mut data, base);
        let has_stream = data
            .get("streamUrl")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
            || data
                .get("qualities")
                .and_then(Value::as_array)
                .is_some_and(|list| {
                    list.iter().any(|q| {
                        q.get("streamUrl")
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.trim().is_empty())
                    })
                });
        if !has_stream {
            return Err(HttpError::new(
                502,
                "Home relay watch returned no playable stream",
            ));
        }
        Ok(data)
    }

    pub async fn watch(
        &self,
        payload: Value,
        ops: &dyn DiscoverCreatorOps,
    ) -> Result<Value, HttpError> {
        let raw_url = payload
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        if raw_url.is_empty() {
            return Err(HttpError::new(400, "url is required"));
        }
        let quality = payload
            .get("quality")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let audio_only = payload
            .get("audioOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let prefer_home_relay = payload
            .get("preferHomeRelay")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let explicit_source = payload
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let source = if !explicit_source.is_empty() {
            explicit_source
        } else {
            detect_watch_source(&raw_url).unwrap_or("").to_owned()
        };

        if source == "youtube" || extract_youtube_video_id(&raw_url).is_some() {
            // Chapter frames come in a separate, later request, so the watch reply never waits
            // for them.
            if payload.get("storyboardOnly").is_some_and(js_truthy) {
                let storyboard = self.youtube_storyboard(&raw_url, ops).await;
                return Ok(json!({ "storyboard": storyboard.map(|s| s.to_json()) }));
            }
            if prefer_home_relay {
                if let Ok(watched) = self
                    .watch_via_home_relay(&raw_url, &quality, audio_only)
                    .await
                {
                    return Ok(watched);
                }
                return Err(HttpError::new(
                    403,
                    "Direct YouTube is bot-checked on this network and Home Relay is unavailable",
                ));
            }
            let can_ubit_fallback = self.youtube_ubit_fallback_enabled();
            if can_ubit_fallback {
                let failed_at = self.yt_direct_failed_at.load(Ordering::Acquire);
                if failed_at > 0 && now_ms().saturating_sub(failed_at) < YT_DIRECT_BYPASS_MS {
                    if let Ok(watched) = self
                        .watch_via_ubit(&raw_url, "youtube", &quality, audio_only, ops)
                        .await
                    {
                        return Ok(watched);
                    }
                    // Clear stale bypass when ubit fails so direct InnerTube can recover.
                    self.yt_direct_failed_at.store(0, Ordering::Release);
                }
            }
            return match self
                .watch_youtube(&raw_url, &quality, audio_only, ops)
                .await
            {
                Ok(watched) => Ok(watched),
                Err(err) => {
                    if can_ubit_fallback && err.status() != 400 {
                        match self
                            .watch_via_ubit(&raw_url, "youtube", &quality, audio_only, ops)
                            .await
                        {
                            Ok(watched) => {
                                self.yt_direct_failed_at.store(now_ms(), Ordering::Release);
                                return Ok(watched);
                            }
                            Err(_) => {
                                self.yt_direct_failed_at.store(0, Ordering::Release);
                            }
                        }
                    }
                    if err.status() != 400
                        && let Ok(watched) = self
                            .watch_via_home_relay(&raw_url, &quality, audio_only)
                            .await
                    {
                        return Ok(watched);
                    }
                    Err(err)
                }
            };
        }
        if source == "rumble" || raw_url.to_ascii_lowercase().contains("rumble.com") {
            let custom_origin = self.config.rumble_site_origin != DEFAULT_RUMBLE_SITE;
            if !custom_origin
                && let Ok(watched) = self
                    .watch_via_ubit(&raw_url, "rumble", &quality, audio_only, ops)
                    .await
            {
                return Ok(watched);
            }
            match resolve_rumble_video(
                &raw_url,
                &self.config.rumble_site_origin,
                self.config.allow_private_urls,
            )
            .await
            {
                Ok(raw) => {
                    return self
                        .finalize_direct_watch(raw, &quality, audio_only, ops)
                        .await;
                }
                Err(err) => {
                    if custom_origin {
                        return self
                            .watch_via_ubit(&raw_url, "rumble", &quality, audio_only, ops)
                            .await;
                    }
                    return Err(err);
                }
            }
        }
        if source == "odysee" || is_odysee_url(&raw_url) {
            let reg = |u: &str| ops.register_thumb(u);
            let raw = resolve_odysee_video(
                &raw_url,
                &self.config.odysee_api_base,
                &self.config.odysee_site,
                self.config.allow_private_urls,
                &reg,
            )
            .await?;
            return self
                .finalize_direct_watch(raw, &quality, audio_only, ops)
                .await;
        }
        if source == "peertube" || is_peertube_video_url(&raw_url) {
            let reg = |u: &str| ops.register_thumb(u);
            let raw =
                resolve_peertube_video(&raw_url, self.config.allow_private_urls, &reg).await?;
            return self
                .finalize_direct_watch(raw, &quality, audio_only, ops)
                .await;
        }
        let hint = if source.is_empty() { "web" } else { &source };
        self.watch_via_ubit(&raw_url, hint, &quality, audio_only, ops)
            .await
    }

    pub async fn channel(
        &self,
        payload: Value,
        ops: &dyn DiscoverCreatorOps,
    ) -> Result<Value, HttpError> {
        let raw_url = payload
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let explicit_source = payload
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let cid = payload
            .get("creatorId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let fallback_name = payload
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let cursor = payload
            .get("cursor")
            .and_then(|v| match v {
                Value::String(s) => Some(s.trim().to_owned()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .filter(|s| !s.is_empty());
        let tab = payload
            .get("tab")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let followed = ops.followed_creators();
        let existing = if cid.is_empty() {
            None
        } else {
            followed.iter().find(|c| c.id == cid).cloned()
        };
        let target_url = if !raw_url.is_empty() {
            raw_url
        } else if let Some(ref ex) = existing {
            ex.url.clone()
        } else if let Some(uc) = cid.strip_prefix("youtube:")
            && uc.starts_with("UC")
        {
            format!("https://www.youtube.com/channel/{uc}")
        } else if let Some(rmb_path) = cid.strip_prefix("rumble:")
            && (rmb_path.starts_with("c/") || rmb_path.starts_with("user/"))
        {
            format!("https://rumble.com/{rmb_path}")
        } else {
            String::new()
        };
        if target_url.is_empty() {
            return Err(HttpError::new(400, "channel url or creatorId is required"));
        }

        let detected = detect_watch_source(&target_url);
        let src = if !explicit_source.is_empty() {
            explicit_source
        } else if let Some(ref ex) = existing {
            ex.source.clone()
        } else if let Some(d) = detected {
            d.to_owned()
        } else if is_peertube_channel_url(&target_url) {
            "peertube".to_owned()
        } else {
            String::new()
        };

        if src == "youtube" {
            let mut refs: Vec<&str> = Vec::new();
            if let Some(ex) = existing.as_ref() {
                for cand in [ex.channel_id.as_str(), ex.url.as_str(), ex.handle.as_str()] {
                    let clean = cand.trim();
                    if !clean.is_empty() && !refs.contains(&clean) {
                        refs.push(clean);
                    }
                }
            }
            let clean_target = target_url.trim();
            if !clean_target.is_empty() && !refs.contains(&clean_target) {
                refs.push(clean_target);
            }
            let reg = |u: &str| ops.register_thumb(u);
            for input_ref in refs {
                if let Ok(mut yt) = fetch_youtube_channel_page_with_opts(
                    input_ref,
                    tab.as_deref(),
                    cursor.as_deref(),
                    30,
                    &self.config.youtube_api_base,
                    self.config.allow_private_urls,
                    &reg,
                )
                .await
                    && (!yt.items.is_empty() || cursor.is_some() || tab.is_some())
                {
                    let (lib_ids, lib_titles) = ops.library_matcher().await;
                    mark_items_in_library(&mut yt.items, &lib_ids, &lib_titles);
                    let creator_followed =
                        is_followed(&followed, "youtube", &yt.creator.url, &yt.creator.id);
                    let has_more = yt.next_cursor.is_some();
                    return Ok(json!({
                        "creator": {
                            "id": yt.creator.id,
                            "source": yt.creator.source,
                            "handle": yt.creator.handle,
                            "name": yt.creator.name,
                            "url": yt.creator.url,
                            "channelId": yt.creator.channel_id,
                            "avatar": if yt.creator.avatar_url.is_empty() { String::new() } else { ops.register_thumb(&yt.creator.avatar_url) },
                            "avatarUrl": normalize_creator_avatar_url(&yt.creator.avatar_url),
                            "banner": if yt.creator.banner_url.is_empty() { String::new() } else { ops.register_thumb(&yt.creator.banner_url) },
                            "description": yt.creator.description,
                            "subscriberText": yt.creator.subscriber_text,
                            "verified": yt.verified,
                            "followed": creator_followed,
                        },
                        "items": yt.items,
                        "nextCursor": yt.next_cursor,
                        "hasMore": has_more,
                        "totalItems": Value::Null,
                        "tabs": ["videos", "streams", "shorts"],
                        "errors": [],
                    }));
                }
            }
        }

        if src == "rumble"
            && let Some((kind, slug, canonical)) = parse_rumble_channel_url(&target_url)
        {
            let page_num = cursor
                .as_deref()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n >= 1)
                .unwrap_or(1);
            let tab_seg = match tab.as_deref() {
                Some("streams" | "live" | "livestreams") => "livestreams",
                Some("shorts") => "shorts",
                _ => "videos",
            };
            let fetch_url = if page_num > 1 {
                format!("{canonical}/{tab_seg}?page={page_num}")
            } else {
                format!("{canonical}/{tab_seg}")
            };
            if let Ok(info) = ubit_info(
                &self.config.ubit_bin,
                &fetch_url,
                &self.config.ubit_config_dir,
                Duration::from_secs(20),
            )
            .await
            {
                let creator_id = format!("rumble:{kind}/{}", slug.to_ascii_lowercase());
                let ch_name = truncate_chars(
                    info.get("author")
                        .or_else(|| info.get("title"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("rumble channel"))
                        .or_else(|| {
                            existing
                                .as_ref()
                                .map(|e| e.name.as_str())
                                .filter(|s| !s.is_empty())
                        })
                        .or_else(|| (!fallback_name.is_empty()).then_some(fallback_name.as_str()))
                        .unwrap_or(&slug),
                    120,
                );
                let raw_avatar = info
                    .get("thumbnail")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        existing
                            .as_ref()
                            .map(|e| e.avatar_url.as_str())
                            .filter(|s| !s.is_empty())
                    })
                    .unwrap_or("");
                let avatar = if raw_avatar.is_empty() {
                    String::new()
                } else {
                    ops.register_thumb(raw_avatar)
                };
                let verified = info
                    .get("verified")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let subscriber_text = info
                    .get("subscriberText")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let next_page = value_as_u64(info.get("nextPage")).filter(|&n| n > page_num as u64);
                let total_pages = value_as_u64(info.get("totalPages")).filter(|&n| n > 0);
                let mut items = Vec::new();
                if let Some(entries) = info.get("entries").and_then(Value::as_array) {
                    for entry in entries.iter().take(48) {
                        let rmb_id = entry
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim()
                            .to_ascii_lowercase();
                        let url = entry
                            .get("url")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim()
                            .to_owned();
                        if rmb_id.is_empty() || url.is_empty() {
                            continue;
                        }
                        let title = truncate_chars(
                            entry
                                .get("title")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or(&rmb_id),
                            300,
                        );
                        let author = truncate_chars(
                            entry
                                .get("author")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or(&ch_name),
                            120,
                        );
                        let thumb = entry
                            .get("thumbnail")
                            .and_then(Value::as_str)
                            .map(|u| ops.register_thumb(u))
                            .unwrap_or_default();
                        let duration = value_as_u64(entry.get("duration")).filter(|&d| d > 0);
                        let upload_date = entry
                            .get("uploadDate")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim();
                        let published_at = if upload_date.is_empty() {
                            0
                        } else {
                            parse_iso_ms(upload_date)
                        };
                        let view_count = value_as_u64(entry.get("viewCount")).filter(|&v| v > 0);
                        let like_count = value_as_u64(entry.get("likeCount")).filter(|&v| v > 0);
                        let comment_count =
                            value_as_u64(entry.get("commentCount")).filter(|&v| v > 0);
                        let height = value_as_u64(entry.get("height")).filter(|&h| h > 0);
                        let is_live = entry
                            .get("isLive")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let watching_now =
                            value_as_u64(entry.get("watchingNow")).filter(|&w| w > 0);
                        let acq = acquire_id_for("rumble", &url);
                        items.push(json!({
                            "id": format!("rumble:{rmb_id}"),
                            "source": "rumble",
                            "kind": "video",
                            "itemId": rmb_id,
                            "title": title,
                            "creatorId": creator_id,
                            "creatorName": author,
                            "creatorUrl": canonical,
                            "url": url,
                            "thumbnail": thumb,
                            "duration": duration,
                            "publishedAt": published_at,
                            "viewCount": view_count,
                            "likeCount": like_count,
                            "commentCount": comment_count,
                            "height": height,
                            "isLive": is_live,
                            "watchingNow": watching_now,
                            "acquireId": acq,
                            "audioOnly": false,
                            "music": Value::Null,
                            "inLibrary": false,
                        }));
                    }
                }
                let per_page = items.len().max(24) as u64;
                let total_items = total_pages.map(|tp| tp.saturating_mul(per_page));
                let (lib_ids, lib_titles) = ops.library_matcher().await;
                mark_items_in_library(&mut items, &lib_ids, &lib_titles);
                let creator_followed = is_followed(&followed, "rumble", &canonical, &creator_id);
                let next_cursor = next_page.map(|n| n.to_string());
                let has_more = next_cursor.is_some();
                return Ok(json!({
                    "creator": {
                        "id": creator_id,
                        "source": "rumble",
                        "handle": format!("@{slug}"),
                        "name": ch_name,
                        "url": canonical,
                        "channelId": format!("{kind}/{slug}"),
                        "avatar": avatar,
                        "avatarUrl": normalize_creator_avatar_url(raw_avatar),
                        "banner": "",
                        "description": "",
                        "subscriberText": subscriber_text,
                        "verified": verified,
                        "followed": creator_followed,
                    },
                    "items": items,
                    "nextCursor": next_cursor,
                    "hasMore": has_more,
                    "totalItems": total_items,
                    "tabs": ["videos", "streams", "shorts"],
                    "errors": [],
                }));
            }
        }

        let record = if let Some(ex) = existing {
            PlatformCreator {
                id: ex.id,
                source: ex.source,
                handle: ex.handle,
                name: ex.name,
                url: ex.url,
                channel_id: ex.channel_id,
                avatar_url: ex.avatar_url,
                banner_url: String::new(),
                description: String::new(),
                subscriber_text: String::new(),
            }
        } else if src == "odysee" {
            resolve_odysee_creator(
                &target_url,
                &self.config.odysee_api_base,
                &self.config.odysee_site,
                self.config.allow_private_urls,
            )
            .await?
        } else if src == "peertube" {
            resolve_peertube_creator(&target_url, self.config.allow_private_urls).await?
        } else if matches!(src.as_str(), "youtube" | "rumble" | "soundcloud") {
            ops.resolve_creator(&src, &target_url, &fallback_name)
                .await?
        } else {
            return Err(HttpError::new(400, "Unsupported channel URL"));
        };

        let mut errors = Vec::new();
        let reg = |u: &str| ops.register_thumb(u);
        let mut next_cursor: Option<String> = None;
        let mut total_items: Option<u64> = None;
        let items_res = if record.source == "odysee" {
            let page_num = cursor
                .as_deref()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n >= 1)
                .unwrap_or(1);
            match fetch_odysee_channel_page(
                &record.channel_id,
                page_num,
                25,
                &self.config.odysee_api_base,
                &self.config.odysee_site,
                self.config.allow_private_urls,
                &reg,
            )
            .await
            {
                Ok(page) => {
                    next_cursor = page.next_cursor;
                    total_items = page.total_items;
                    Ok(page.items)
                }
                Err(e) => Err(e.message().to_owned()),
            }
        } else if record.source == "peertube" {
            let start = cursor
                .as_deref()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            match fetch_peertube_channel_page(
                &record.url,
                &record.channel_id,
                &record.handle,
                start,
                25,
                self.config.allow_private_urls,
                &reg,
            )
            .await
            {
                Ok(page) => {
                    next_cursor = page.next_cursor;
                    total_items = page.total_items;
                    Ok(page.items)
                }
                Err(e) => Err(e.message().to_owned()),
            }
        } else {
            ops.fetch_creator_items(&record).await
        };

        let mut items = match items_res {
            Ok(list) => list,
            Err(msg) => {
                errors.push(json!({
                    "creatorId": record.id,
                    "source": record.source,
                    "name": record.name,
                    "message": truncate_chars(&msg, 200),
                }));
                Vec::new()
            }
        };

        let (lib_ids, lib_titles) = ops.library_matcher().await;
        mark_items_in_library(&mut items, &lib_ids, &lib_titles);
        let creator_followed = is_followed(&followed, &record.source, &record.url, &record.id);
        let display_name = if !record.name.is_empty() {
            record.name.clone()
        } else if !record.handle.is_empty() {
            record.handle.clone()
        } else {
            record.id.clone()
        };
        let has_more = next_cursor.is_some();

        Ok(json!({
            "creator": {
                "id": record.id,
                "source": record.source,
                "handle": record.handle,
                "name": display_name,
                "url": record.url,
                "channelId": record.channel_id,
                "avatar": if record.avatar_url.is_empty() { String::new() } else { ops.register_thumb(&record.avatar_url) },
                "avatarUrl": normalize_creator_avatar_url(&record.avatar_url),
                "banner": if record.banner_url.is_empty() { String::new() } else { ops.register_thumb(&record.banner_url) },
                "description": record.description,
                "subscriberText": record.subscriber_text,
                "verified": false,
                "followed": creator_followed,
            },
            "items": items,
            "nextCursor": next_cursor,
            "hasMore": has_more,
            "totalItems": total_items,
            "tabs": ["videos"],
            "errors": errors,
        }))
    }

    fn build_virtual_webm_refresh_fn(
        &self,
        video_id: &str,
        video_itag: u32,
        audio_itag: u32,
        refresh_url: &str,
        from_ubit: bool,
    ) -> Option<RefreshUrlsFn> {
        if video_id.is_empty() {
            return None;
        }
        let vid = video_id.to_owned();
        let api_base = self.config.youtube_api_base.clone();
        let allow_priv = self.config.allow_private_urls;
        let ubit_bin = self.config.ubit_bin.clone();
        let ubit_cfg = self.config.ubit_config_dir.clone();
        let can_ubit_fallback = self.youtube_ubit_fallback_enabled();
        let yt_failed_at = Arc::clone(&self.yt_direct_failed_at);
        let ubit_target = if !refresh_url.is_empty() {
            refresh_url.to_owned()
        } else {
            format!("https://www.youtube.com/watch?v={vid}")
        };
        Some(Arc::new(move || {
            let vid = vid.clone();
            let api_base = api_base.clone();
            let ubit_bin = ubit_bin.clone();
            let ubit_cfg = ubit_cfg.clone();
            let yt_failed_at = Arc::clone(&yt_failed_at);
            let ubit_target = ubit_target.clone();
            Box::pin(async move {
                let failed_at = yt_failed_at.load(Ordering::Acquire);
                let use_ubit = from_ubit
                    || (can_ubit_fallback
                        && failed_at > 0
                        && now_ms().saturating_sub(failed_at) < YT_DIRECT_BYPASS_MS);
                let fmts_owned: Vec<Value> = if use_ubit {
                    let info =
                        ubit_info(&ubit_bin, &ubit_target, &ubit_cfg, Duration::from_secs(25))
                            .await
                            .map_err(|e| {
                                VirtualWebmError::new(e.status().unwrap_or(502), e.message())
                            })?;
                    info.get("formats")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default()
                } else {
                    let data = fetch_youtube_innertube_player_with_opts(
                        &vid,
                        &api_base,
                        allow_priv,
                        YoutubePlayerOptions {
                            force_refresh: true,
                            require_streams: true,
                            prefer_seekable: true,
                        },
                    )
                    .await
                    .map_err(|e| VirtualWebmError::new(e.status(), e.message()))?;
                    data.pointer("/streamingData/adaptiveFormats")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default()
                };
                let find_video_url = |itag: u32| -> Option<String> {
                    fmts_owned
                        .iter()
                        .find(|f| {
                            value_as_u64(f.get("itag").or_else(|| f.get("id")))
                                == Some(u64::from(itag))
                                && f.get("url")
                                    .and_then(Value::as_str)
                                    .is_some_and(|u| !u.is_empty())
                        })
                        .and_then(|f| f.get("url"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                };
                let find_audio_url = |itag: u32| -> Option<String> {
                    let cands: Vec<&Value> = fmts_owned
                        .iter()
                        .filter(|f| {
                            value_as_u64(f.get("itag").or_else(|| f.get("id")))
                                == Some(u64::from(itag))
                                && f.get("url")
                                    .and_then(Value::as_str)
                                    .is_some_and(|u| !u.is_empty())
                        })
                        .collect();
                    pick_preferred_audio(&cands)
                        .and_then(|f| f.get("url"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                };
                Ok(RefreshedUrls {
                    video_url: find_video_url(video_itag),
                    audio_url: find_audio_url(audio_itag),
                })
            })
        }))
    }

    fn prewarm_stream_token(&self, stream_url: &str) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(token) = stream_url.strip_prefix("/v1/discover/stream/") else {
            return;
        };
        let kind = {
            let store = self.lock_tokens();
            store
                .streams
                .iter()
                .find(|e| e.token == token)
                .map(|e| e.kind.clone())
        };
        let Some(kind) = kind else {
            return;
        };
        let allow_private = self.config.allow_private_urls;
        match kind {
            StreamKind::VirtualWebm {
                video_id,
                video_itag,
                audio_itag,
                video_url,
                video_size,
                video_index_end,
                audio_url,
                audio_size,
                audio_index_end,
                chapters,
                headers,
                refresh_url,
                from_ubit,
                session: session_cell,
            } => {
                let on_refresh = self.build_virtual_webm_refresh_fn(
                    &video_id,
                    video_itag,
                    audio_itag,
                    &refresh_url,
                    from_ubit,
                );
                handle.spawn(async move {
                    let mut guard = session_cell.lock().await;
                    if guard.is_some() {
                        return;
                    }
                    if let Ok(created) = VirtualWebmSession::create(VirtualWebmOptions {
                        video_url,
                        video_size,
                        video_index_end,
                        audio_url,
                        audio_size,
                        audio_index_end,
                        chapters,
                        headers,
                        allow_private,
                        on_refresh,
                    })
                    .await
                    {
                        *guard = Some(created);
                    }
                });
            }
            StreamKind::HlsTs {
                playlist_url,
                audio_playlist_url,
                headers,
                session: session_cell,
            } => {
                handle.spawn(async move {
                    let mut guard = session_cell.lock().await;
                    if guard.is_some() {
                        return;
                    }
                    if let Ok(created) = HlsTsSession::create(
                        playlist_url,
                        audio_playlist_url,
                        headers,
                        allow_private,
                    )
                    .await
                    {
                        *guard = Some(created);
                    }
                });
            }
            StreamKind::Http { .. } => {}
        }
    }

    pub async fn serve_stream(
        &self,
        method: &Method,
        token: &str,
        range_header: Option<&str>,
    ) -> StreamProxyResponse {
        if !is_token_hex48(token) {
            return StreamProxyResponse::json_error(404, "Stream not found");
        }
        let now = now_ms();
        let entry_kind = {
            let mut store = self.lock_tokens();
            if let Some(pos) = store.streams.iter().position(|e| e.token == token) {
                if now.saturating_sub(store.streams[pos].at) > TOKEN_TTL_MS {
                    store.streams.remove(pos);
                    return StreamProxyResponse::json_error(404, "Stream expired");
                }
                store.streams[pos].at = now;
                store.streams[pos].kind.clone()
            } else {
                return StreamProxyResponse::json_error(404, "Stream expired");
            }
        };

        match entry_kind {
            StreamKind::VirtualWebm {
                video_id,
                video_itag,
                audio_itag,
                video_url,
                video_size,
                video_index_end,
                audio_url,
                audio_size,
                audio_index_end,
                chapters,
                headers,
                refresh_url,
                from_ubit,
                session: session_cell,
            } => {
                let sess = {
                    let mut guard = session_cell.lock().await;
                    if let Some(existing) = guard.as_ref() {
                        Arc::clone(existing)
                    } else {
                        let on_refresh = self.build_virtual_webm_refresh_fn(
                            &video_id,
                            video_itag,
                            audio_itag,
                            &refresh_url,
                            from_ubit,
                        );
                        match VirtualWebmSession::create(VirtualWebmOptions {
                            video_url,
                            video_size,
                            video_index_end,
                            audio_url,
                            audio_size,
                            audio_index_end,
                            chapters,
                            headers,
                            allow_private: self.config.allow_private_urls,
                            on_refresh,
                        })
                        .await
                        {
                            Ok(created) => {
                                *guard = Some(Arc::clone(&created));
                                created
                            }
                            Err(err) => {
                                let st = if err.status > 0 { err.status } else { 502 };
                                return StreamProxyResponse::json_error(st, &err.message);
                            }
                        }
                    }
                };
                sess.serve(method, range_header).await
            }
            StreamKind::Http {
                url,
                content_type,
                headers,
                size_bytes,
            } => {
                serve_direct_http_stream(
                    url,
                    content_type,
                    headers,
                    size_bytes,
                    method,
                    range_header,
                    Arc::clone(&self.http_pool),
                )
                .await
            }
            StreamKind::HlsTs {
                playlist_url,
                audio_playlist_url,
                headers,
                session: session_cell,
            } => {
                let sess = {
                    let mut guard = session_cell.lock().await;
                    if let Some(existing) = guard.as_ref() {
                        Arc::clone(existing)
                    } else {
                        match HlsTsSession::create(
                            playlist_url,
                            audio_playlist_url,
                            headers,
                            self.config.allow_private_urls,
                        )
                        .await
                        {
                            Ok(created) => {
                                *guard = Some(Arc::clone(&created));
                                created
                            }
                            Err(err) => {
                                return StreamProxyResponse::json_error(
                                    err.status(),
                                    err.message(),
                                );
                            }
                        }
                    }
                };
                sess.serve(method, range_header)
            }
        }
    }

    pub async fn serve_subtitle(&self, method: &Method, token: &str) -> StreamProxyResponse {
        let empty = |status: u16| StreamProxyResponse {
            status,
            headers: Vec::new(),
            body: ProxyBody::Empty,
        };
        if !is_token_hex48(token) {
            return empty(404);
        }
        let now = now_ms();
        let url = {
            let mut store = self.lock_tokens();
            if let Some(pos) = store.subs.iter().position(|e| e.token == token) {
                if now.saturating_sub(store.subs[pos].at) > TOKEN_TTL_MS {
                    store.subs.remove(pos);
                    return empty(404);
                }
                store.subs[pos].url.clone()
            } else {
                return empty(404);
            }
        };

        let Ok(reply) = http_fetch_bytes(
            &url,
            HttpFetchOptions {
                method: Method::GET,
                headers: Vec::new(),
                body: RequestBody::None,
                timeout_ms: 10_000,
                max_bytes: 2 * 1024 * 1024,
                allow_private: self.config.allow_private_urls,
                allow_lan: false,
            },
        )
        .await
        else {
            return empty(502);
        };
        // A rate limit is not a missing track: the player keeps playing and asks again later.
        if reply.status == 429 {
            let retry_after = reply.header("retry-after").unwrap_or("").trim();
            return StreamProxyResponse {
                status: 429,
                headers: if is_valid_retry_after(retry_after) {
                    vec![("retry-after".to_owned(), retry_after.to_owned())]
                } else {
                    Vec::new()
                },
                body: ProxyBody::Empty,
            };
        }
        if !(200..300).contains(&reply.status) {
            return empty(502);
        }
        StreamProxyResponse {
            status: 200,
            headers: vec![
                (
                    "content-type".to_owned(),
                    "text/vtt; charset=utf-8".to_owned(),
                ),
                (
                    "cache-control".to_owned(),
                    "private, max-age=3600".to_owned(),
                ),
            ],
            body: if *method == Method::HEAD {
                ProxyBody::Empty
            } else {
                ProxyBody::Bytes(Bytes::from(reply.body))
            },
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
    use tokio::net::TcpListener;

    struct DummyOps;
    impl DiscoverCreatorOps for DummyOps {
        fn register_thumb(&self, raw_url: &str) -> String {
            if raw_url.is_empty() {
                String::new()
            } else {
                format!("/v1/discover/thumb/{}", &sha256_hex(raw_url)[..20])
            }
        }
        fn followed_creators(&self) -> Vec<FollowedCreatorInfo> {
            Vec::new()
        }
        fn library_matcher<'a>(&'a self) -> BoxFuture<'a, (HashSet<String>, HashSet<String>)> {
            Box::pin(async { (HashSet::new(), HashSet::new()) })
        }
        fn resolve_creator<'a>(
            &'a self,
            _source: &'a str,
            _url: &'a str,
            _fallback_name: &'a str,
        ) -> BoxFuture<'a, Result<PlatformCreator, HttpError>> {
            Box::pin(async { Err(HttpError::new(400, "unused")) })
        }
        fn fetch_creator_items<'a>(
            &'a self,
            _creator: &'a PlatformCreator,
        ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    #[tokio::test]
    async fn watch_youtube_and_serve_subtitle_and_direct_stream() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let base_srv = base.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let base_srv = base_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let base_srv = base_srv.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            if path == "/youtubei/v1/player" {
                                let payload = json!({
                                    "playabilityStatus": { "status": "OK" },
                                    "videoDetails": {
                                        "videoId": "dQw4w9WgXcQ",
                                        "title": "Test Video",
                                        "author": "Test Creator",
                                        "channelId": "UC1234567890123456789012",
                                        "lengthSeconds": "212",
                                        "viewCount": "999",
                                        "shortDescription": "0:00 Intro\n1:00 Chorus"
                                    },
                                    "microformat": {
                                        "playerMicroformatRenderer": { "publishDate": "2025-01-01" }
                                    },
                                    "captions": {
                                        "playerCaptionsTracklistRenderer": {
                                            "captionTracks": [{
                                                "baseUrl": format!("{base_srv}/subs.vtt"),
                                                "languageCode": "en",
                                                "name": { "simpleText": "English" }
                                            }]
                                        }
                                    },
                                    "streamingData": {
                                        "formats": [{
                                            "itag": 18,
                                            "height": 360,
                                            "fps": 30,
                                            "contentLength": "10",
                                            "url": format!("{base_srv}/video.mp4")
                                        }]
                                    }
                                });
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(payload.to_string())))
                                        .expect("resp"),
                                );
                            }
                            if path == "/youtubei/v1/next" {
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from_static(b"{}")))
                                    .expect("resp"));
                            }
                            if path == "/subs.vtt" {
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(
                                        b"WEBVTT\n\n00:00.000 --> 00:01.000\nHi\n",
                                    )))
                                    .expect("resp"));
                            }
                            if path == "/video.mp4" {
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-length", "10")
                                    .header("accept-ranges", "bytes")
                                    .body(Full::new(Bytes::from_static(b"0123456789")))
                                    .expect("resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.youtube_api_base = base;
        let dv = DiscoverVideo::new(cfg);

        let watched = dv
            .watch(
                json!({ "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ" }),
                &DummyOps,
            )
            .await
            .expect("watch");

        assert_eq!(watched["id"], "youtube:dQw4w9WgXcQ");
        assert_eq!(watched["title"], "Test Video");
        assert_eq!(watched["selectedQuality"], "360p");
        assert_eq!(watched["chapters"].as_array().map(Vec::len), Some(2));
        assert_eq!(watched["subtitles"].as_array().map(Vec::len), Some(1));

        let stream_path = watched["streamUrl"].as_str().expect("streamUrl");
        let stream_tok = stream_path
            .strip_prefix("/v1/discover/stream/")
            .expect("stream prefix");
        let stream_res = dv.serve_stream(&Method::GET, stream_tok, None).await;
        assert_eq!(stream_res.status, 200);
        let video_bytes = stream_res
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect stream")
            .to_bytes();
        assert_eq!(video_bytes.as_ref(), b"0123456789");

        let sub_path = watched["subtitles"][0]["url"].as_str().expect("subUrl");
        let sub_tok = sub_path
            .strip_prefix("/v1/discover/sub/")
            .expect("sub prefix");
        let sub_res = dv.serve_subtitle(&Method::GET, sub_tok).await;
        assert_eq!(sub_res.status, 200);
        assert_eq!(
            sub_res.header("content-type"),
            Some("text/vtt; charset=utf-8")
        );
        let sub_bytes = sub_res
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect sub")
            .to_bytes();
        assert!(
            std::str::from_utf8(&sub_bytes)
                .unwrap()
                .starts_with("WEBVTT")
        );

        srv.abort();
    }

    #[tokio::test]
    async fn channel_youtube_by_creator_id_and_watch_rumble_native() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let base_srv = base.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let base_srv = base_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let base_srv = base_srv.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            if path == "/youtubei/v1/browse" {
                                let body = json!({
                                    "metadata": {
                                        "channelMetadataRenderer": {
                                            "title": "Test Channel",
                                            "description": "Channel bio",
                                            "avatar": { "thumbnails": [{ "url": "https://img/av.jpg" }] }
                                        }
                                    },
                                    "header": {
                                        "pageHeaderRenderer": {
                                            "content": {
                                                "pageHeaderViewModel": {
                                                    "banner": { "imageBannerViewModel": { "image": { "sources": [{ "url": "https://img/banner.jpg" }] } } },
                                                    "metadata": {
                                                        "contentMetadataViewModel": {
                                                            "metadataRows": [
                                                                { "metadataParts": [{ "text": { "content": "@testchan" } }, { "text": { "content": "50K subscribers" } }] }
                                                            ]
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    },
                                    "contents": {
                                        "twoColumnBrowseResultsRenderer": {
                                            "tabs": [{
                                                "tabRenderer": {
                                                    "content": {
                                                        "richGridRenderer": {
                                                            "contents": [{
                                                                "richItemRenderer": {
                                                                    "content": {
                                                                        "lockupViewModel": {
                                                                            "contentType": "LOCKUP_CONTENT_TYPE_VIDEO",
                                                                            "contentId": "abcdefghijk",
                                                                            "metadata": { "lockupMetadataViewModel": { "title": { "content": "Latest Upload" } } }
                                                                        }
                                                                    }
                                                                }
                                                            }]
                                                        }
                                                    }
                                                }
                                            }]
                                        }
                                    }
                                });
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body.to_string())))
                                        .expect("resp"),
                                );
                            }
                            if path == "/api/Media/oembed.json" {
                                let body = json!({
                                    "title": "Rumble Clip",
                                    "html": format!("<iframe src=\"{base_srv}/embed/v9xyz/\"></iframe>")
                                });
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .expect("resp"));
                            }
                            if path == "/embedJS/u3/" {
                                let body = json!({
                                    "title": "Rumble Direct",
                                    "duration": 90,
                                    "ua": { "mp4": { "720": { "url": format!("{base_srv}/rmb.mp4"), "meta": { "h": 720, "size": 4 } } } }
                                });
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .expect("resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.youtube_api_base = base.clone();
        cfg.rumble_site_origin = base;
        let dv = DiscoverVideo::new(cfg);

        // YouTube channel by creatorId alone (blank url)
        let ch = dv
            .channel(
                json!({ "creatorId": "youtube:UC1234567890123456789012" }),
                &DummyOps,
            )
            .await
            .expect("yt channel");
        assert_eq!(ch["creator"]["handle"], "@testchan");
        assert_eq!(ch["creator"]["subscriberText"], "50K subscribers");
        assert!(!ch["creator"]["banner"].as_str().unwrap_or("").is_empty());
        assert_eq!(ch["items"].as_array().map(Vec::len), Some(1));
        assert_eq!(ch["items"][0]["id"], "youtube:abcdefghijk");

        // Rumble native watch via oEmbed + embedJS
        let rmb = dv
            .watch(
                json!({ "url": "https://rumble.com/v9xyz-clip.html" }),
                &DummyOps,
            )
            .await
            .expect("rumble watch");
        assert_eq!(rmb["id"], "rumble:v9xyz");
        assert_eq!(rmb["title"], "Rumble Direct");
        assert_eq!(rmb["selectedQuality"], "720p");

        srv.abort();
    }

    #[tokio::test]
    async fn hls_ts_session_serves_exact_byte_ranges_across_segments() {
        let seg0: Vec<u8> = (0u8..188u8).collect();
        let seg1: Vec<u8> = (188u8..255u8).chain(0u8..121u8).collect();
        assert_eq!(seg0.len(), 188);
        assert_eq!(seg1.len(), 188);
        let seg0_srv = seg0.clone();
        let seg1_srv = seg1.clone();

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let s0 = seg0_srv.clone();
                let s1 = seg1_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let s0 = s0.clone();
                        let s1 = s1.clone();
                        async move {
                            let uri = req.uri().to_string();
                            if uri.contains("chunklist.m3u8") {
                                let m3u8 = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-PLAYLIST-TYPE:VOD\n\
                                    #EXTINF:10.0,\n\
                                    video.tar?r_file=media-0.ts&r_range=512-699\n\
                                    #EXTINF:10.0,\n\
                                    video.tar?r_file=media-1.ts&r_range=700-887\n";
                                return Ok::<_, hyper::Error>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/vnd.apple.mpegurl")
                                        .body(Full::new(Bytes::from(m3u8)))
                                        .expect("m3u8 response"),
                                );
                            }
                            let data = if uri.contains("media-0.ts") { &s0 } else { &s1 };
                            if let Some(r) =
                                req.headers().get("range").and_then(|v| v.to_str().ok())
                                && let Some((start, end)) =
                                    parse_client_byte_range(r, data.len() as u64)
                            {
                                let slice = data[start as usize..=end as usize].to_vec();
                                return Ok(Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {start}-{end}/{}", data.len()),
                                    )
                                    .header("content-type", "video/mp2t")
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("partial response"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "video/mp2t")
                                .body(Full::new(Bytes::from(data.clone())))
                                .expect("ok response"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let sess = HlsTsSession::create(
            format!("{base}/video.tar?r_file=chunklist.m3u8"),
            None,
            Vec::new(),
            true,
        )
        .await
        .expect("hls session");
        assert_eq!(sess.total_size, 376);

        let head = Arc::clone(&sess).serve(&Method::HEAD, None);
        assert_eq!(head.status, 200);
        assert!(
            head.headers
                .iter()
                .any(|(k, v)| k == "content-length" && v == "376")
        );
        assert!(
            head.headers
                .iter()
                .any(|(k, v)| k == "content-type" && v == "video/mp2t")
        );

        // Read across the segment 0 (0..188) -> segment 1 (188..376) boundary.
        let partial = Arc::clone(&sess).serve(&Method::GET, Some("bytes=180-199"));
        assert_eq!(partial.status, 206);
        assert!(
            partial
                .headers
                .iter()
                .any(|(k, v)| k == "content-range" && v == "bytes 180-199/376")
        );
        let mut out = Vec::new();
        if let ProxyBody::Stream(mut body) = partial.body {
            while let Some(item) = body.frame().await {
                let frame = item.expect("frame");
                if let Ok(bytes) = frame.into_data() {
                    out.extend_from_slice(&bytes);
                }
            }
        }
        let mut expected = Vec::new();
        expected.extend_from_slice(&seg0[180..188]);
        expected.extend_from_slice(&seg1[0..12]);
        assert_eq!(out, expected);

        srv.abort();
    }

    fn make_test_webm_elem(id: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = crate::virtual_webm::encode_id(id);
        out.extend_from_slice(&crate::virtual_webm::encode_vint_size(
            payload.len() as u64,
            None,
        ));
        out.extend_from_slice(payload);
        out
    }

    fn make_mini_test_webm(codec_id: &str, track_uid: u64, payload_byte: u8) -> Vec<u8> {
        let mut ebml_body = Vec::new();
        ebml_body.extend_from_slice(&make_test_webm_elem(
            0x4286,
            &crate::virtual_webm::encode_uint(1),
        ));
        ebml_body.extend_from_slice(&make_test_webm_elem(0x4282, b"webm"));
        let ebml = make_test_webm_elem(0x1a45_dfa3, &ebml_body);

        let info = make_test_webm_elem(
            0x1549_a966,
            &make_test_webm_elem(0x2ad7b1, &crate::virtual_webm::encode_uint(1_000_000)),
        );
        let mut te_body = Vec::new();
        te_body.extend_from_slice(&make_test_webm_elem(
            0xd7,
            &crate::virtual_webm::encode_uint(1),
        ));
        te_body.extend_from_slice(&make_test_webm_elem(
            0x73c5,
            &crate::virtual_webm::encode_uint(track_uid),
        ));
        te_body.extend_from_slice(&make_test_webm_elem(0x86, codec_id.as_bytes()));
        let tracks = make_test_webm_elem(0x1654_ae6b, &make_test_webm_elem(0xae, &te_body));

        let mut cl_body = Vec::new();
        cl_body.extend_from_slice(&make_test_webm_elem(
            0xe7,
            &crate::virtual_webm::encode_uint(0),
        ));
        cl_body.extend_from_slice(&make_test_webm_elem(
            0xa3,
            &[0x81, 0x00, 0x00, 0x80, payload_byte, payload_byte],
        ));
        let cluster = make_test_webm_elem(0x1f43_b675, &cl_body);

        let mut cues_len = 24u64;
        let cues = loop {
            let rel = info.len() as u64 + tracks.len() as u64 + cues_len;
            let mut tp = Vec::new();
            tp.extend_from_slice(&make_test_webm_elem(
                0xf7,
                &crate::virtual_webm::encode_uint(1),
            ));
            tp.extend_from_slice(&make_test_webm_elem(
                0xf1,
                &crate::virtual_webm::encode_uint(rel),
            ));
            let mut cp = Vec::new();
            cp.extend_from_slice(&make_test_webm_elem(
                0xb3,
                &crate::virtual_webm::encode_uint(0),
            ));
            cp.extend_from_slice(&make_test_webm_elem(0xb7, &tp));
            let next = make_test_webm_elem(0x1c53_bb6b, &make_test_webm_elem(0xbb, &cp));
            if next.len() as u64 == cues_len {
                break next;
            }
            cues_len = next.len() as u64;
        };

        let mut seg_body = Vec::new();
        seg_body.extend_from_slice(&info);
        seg_body.extend_from_slice(&tracks);
        seg_body.extend_from_slice(&cues);
        seg_body.extend_from_slice(&cluster);

        let mut file = Vec::new();
        file.extend_from_slice(&ebml);
        file.extend_from_slice(&crate::virtual_webm::encode_id(0x1853_8067));
        file.extend_from_slice(&crate::virtual_webm::encode_vint_size(
            seg_body.len() as u64,
            Some(8),
        ));
        file.extend_from_slice(&seg_body);
        file
    }

    #[test]
    fn build_ubit_qualities_prioritizes_m4a_96kbps_and_attaches_direct_url() {
        let dv = DiscoverVideo::new(DiscoverVideoConfig::new(true));

        // m4a >= 96 kbps beats higher-bitrate opus/webm for audio-only playback.
        let info_hi = json!({
            "id": "abc12345678",
            "formats": [
                { "id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus", "bitrate": 140000, "filesize": 1000, "url": "https://cdn.example/a251.webm" },
                { "id": "140", "ext": "m4a", "vcodec": "none", "acodec": "mp4a", "bitrate": 96000, "filesize": 900, "url": "https://cdn.example/a140.m4a" },
                { "id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none", "height": 1080, "fps": 30, "filesize": 5000, "url": "https://cdn.example/v1080.webm" },
                { "id": "18", "ext": "mp4", "vcodec": "avc1", "acodec": "mp4a", "height": 360, "fps": 30, "filesize": 2000, "url": "https://cdn.example/m360.mp4" },
                { "id": "hls-720", "ext": "mp4", "proto": "hls", "vcodec": "avc1", "acodec": "mp4a", "height": 720, "url": "https://cdn.example/720.m3u8" }
            ]
        });
        let qs = dv.build_ubit_qualities(&info_hi, "https://www.youtube.com/watch?v=abc12345678");
        let ids: Vec<&str> = qs.iter().map(|q| q.id.as_str()).collect();
        assert_eq!(ids, vec!["1080p", "720p", "360p", "audio"]);
        assert_eq!(qs[0].codec, "vp9+opus");
        assert_eq!(qs[0].direct_url, None);
        assert_eq!(qs[1].codec, "mpegts");
        assert_eq!(qs[1].direct_url, None);
        assert_eq!(qs[2].codec, "mp4");
        assert_eq!(
            qs[2].direct_url.as_deref(),
            Some("https://cdn.example/m360.mp4")
        );
        assert_eq!(qs[3].codec, "m4a");
        assert_eq!(
            qs[3].direct_url.as_deref(),
            Some("https://cdn.example/a140.m4a")
        );

        // When m4a is below 96 kbps, fall back to the highest-bitrate audio format (webm).
        let info_lo = json!({
            "id": "abc12345678",
            "formats": [
                { "id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus", "bitrate": 128000, "filesize": 1000, "url": "https://cdn.example/a251.webm" },
                { "id": "139", "ext": "m4a", "vcodec": "none", "acodec": "mp4a", "bitrate": 48000, "filesize": 500, "url": "https://cdn.example/a139.m4a" }
            ]
        });
        let qs_lo =
            dv.build_ubit_qualities(&info_lo, "https://www.youtube.com/watch?v=abc12345678");
        assert_eq!(qs_lo.len(), 1);
        assert_eq!(qs_lo[0].id, "audio");
        assert_eq!(qs_lo[0].codec, "webm");
        assert_eq!(
            qs_lo[0].direct_url.as_deref(),
            Some("https://cdn.example/a251.webm")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn youtube_innertube_failure_falls_back_to_ubit_bypasses_30min_and_streams_virtual_webm()
    {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::AtomicUsize;

        let v_webm = Arc::new(make_mini_test_webm("V_VP9", 11, 0x33));
        let a_webm = Arc::new(make_mini_test_webm("A_OPUS", 22, 0x44));
        let innertube_hits = Arc::new(AtomicUsize::new(0));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let vb = Arc::clone(&v_webm);
        let ab = Arc::clone(&a_webm);
        let hits_srv = Arc::clone(&innertube_hits);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let vb = Arc::clone(&vb);
                let ab = Arc::clone(&ab);
                let hits = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let vb = Arc::clone(&vb);
                        let ab = Arc::clone(&ab);
                        let hits = Arc::clone(&hits);
                        async move {
                            let path = req.uri().path().to_owned();
                            if path == "/youtubei/v1/player" {
                                hits.fetch_add(1, Ordering::SeqCst);
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::FORBIDDEN)
                                        .body(Full::new(Bytes::from_static(b"bot gate")))
                                        .expect("resp"),
                                );
                            }
                            if path == "/youtubei/v1/next" {
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from_static(b"{}")))
                                    .expect("resp"));
                            }
                            let data: &[u8] = if path == "/v1080.webm" {
                                &vb
                            } else if path == "/a251.webm" {
                                &ab
                            } else {
                                b"0123456789"
                            };
                            if let Some(r) =
                                req.headers().get("range").and_then(|v| v.to_str().ok())
                                && let Some((s, e)) = parse_client_byte_range(r, data.len() as u64)
                            {
                                let slice = data[s as usize..=e as usize].to_vec();
                                return Ok(Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {s}-{e}/{}", data.len()),
                                    )
                                    .header("content-length", slice.len().to_string())
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-length", data.len().to_string())
                                .body(Full::new(Bytes::from(data.to_vec())))
                                .expect("resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let tmp = tempfile::tempdir().expect("tempdir");
        let payload_path = tmp.path().join("ubit-info.json");
        let ubit_json = json!({
            "id": "dQw4w9WgXcQ",
            "site": "YouTube",
            "title": "Ubit Fallback Video",
            "author": "Fallback Creator",
            "duration": 212,
            "webpageURL": "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
            "formats": [
                {
                    "id": "248",
                    "ext": "webm",
                    "height": 1080,
                    "fps": 30,
                    "vcodec": "vp9",
                    "acodec": "none",
                    "filesize": v_webm.len(),
                    "url": format!("{base}/v1080.webm")
                },
                {
                    "id": "18",
                    "ext": "mp4",
                    "height": 360,
                    "fps": 30,
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "filesize": 10,
                    "url": format!("{base}/mux360.mp4")
                },
                {
                    "id": "251",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "bitrate": 135000,
                    "filesize": a_webm.len(),
                    "url": format!("{base}/a251.webm")
                },
                {
                    "id": "140",
                    "ext": "m4a",
                    "vcodec": "none",
                    "acodec": "mp4a",
                    "bitrate": 128000,
                    "filesize": 10,
                    "url": format!("{base}/a140.m4a")
                }
            ]
        });
        std::fs::write(&payload_path, ubit_json.to_string()).expect("write ubit json");
        let script_path = tmp.path().join("mock-ubit.sh");
        std::fs::write(
            &script_path,
            format!("#!/bin/sh\ncat '{}'\n", payload_path.display()),
        )
        .expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.youtube_api_base = base.clone();
        cfg.ubit_bin = script_path.to_string_lossy().into_owned();
        let dv = DiscoverVideo::new(cfg);

        // 1st watch: InnerTube fails with 403 -> falls back to ubit and sets yt_direct_failed_at.
        let w1 = tokio::time::timeout(
            Duration::from_secs(5),
            dv.watch(
                json!({ "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ" }),
                &DummyOps,
            ),
        )
        .await
        .expect("w1 timeout")
        .expect("w1 fallback watch");

        assert_eq!(innertube_hits.load(Ordering::SeqCst), 1);
        assert_eq!(w1["title"], "Ubit Fallback Video");
        assert_eq!(w1["selectedQuality"], "1080p");
        assert!(
            w1.get("directUrl").is_none(),
            "virtual-webm quality must not set top-level directUrl"
        );

        // Stream the virtual-webm 1080p quality (auto-detecting EBML Init + Cues since indexEnd=0).
        let tok = w1["streamUrl"]
            .as_str()
            .and_then(|s| s.strip_prefix("/v1/discover/stream/"))
            .expect("stream token");
        let head = tokio::time::timeout(
            Duration::from_secs(5),
            dv.serve_stream(&Method::HEAD, tok, None),
        )
        .await
        .expect("head timeout");
        assert_eq!(head.status, 200);
        assert_eq!(head.header("content-type"), Some("video/webm"));
        let stream_resp = tokio::time::timeout(
            Duration::from_secs(5),
            dv.serve_stream(&Method::GET, tok, None),
        )
        .await
        .expect("get timeout");
        assert_eq!(stream_resp.status, 200);
        let muxed = tokio::time::timeout(
            Duration::from_secs(5),
            stream_resp.body.into_http_body().collect(),
        )
        .await
        .expect("collect timeout")
        .expect("collect muxed")
        .to_bytes();
        assert!(muxed.windows(5).any(|w| w == b"V_VP9"));
        assert!(muxed.windows(6).any(|w| w == b"A_OPUS"));
        assert!(
            muxed
                .windows(6)
                .any(|w| w == [0x82, 0x00, 0x00, 0x80, 0x44, 0x44])
        );

        // 2nd watch (audioOnly): bypasses InnerTube completely (still 1 hit) and exposes directUrl.
        let w2 = tokio::time::timeout(
            Duration::from_secs(5),
            dv.watch(
                json!({ "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ", "audioOnly": true }),
                &DummyOps,
            ),
        )
        .await
        .expect("w2 timeout")
        .expect("w2 audio watch");
        assert_eq!(
            innertube_hits.load(Ordering::SeqCst),
            1,
            "30-minute bypass must skip InnerTube on subsequent YouTube watch"
        );
        assert_eq!(w2["selectedQuality"], "audio");
        assert_eq!(w2["directUrl"], format!("{base}/a140.m4a"));

        // 3rd watch (360p direct muxed mp4): bypasses InnerTube and exposes top-level directUrl.
        let w3 = tokio::time::timeout(
            Duration::from_secs(5),
            dv.watch(
                json!({ "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ", "quality": "360p" }),
                &DummyOps,
            ),
        )
        .await
        .expect("w3 timeout")
        .expect("w3 360p watch");
        assert_eq!(innertube_hits.load(Ordering::SeqCst), 1);
        assert_eq!(w3["selectedQuality"], "360p");
        assert_eq!(w3["directUrl"], format!("{base}/mux360.mp4"));

        srv.abort();
    }

    #[tokio::test]
    async fn hls_ts_block_cache_hits_prefetches_and_evicts_lru() {
        let seg_size = HLS_BLOCK_SIZE as usize;
        let seg_count = HLS_MAX_CACHE_BLOCKS + 3; // 35 segments -> exceeds 32-block LRU cap
        let hits: Arc<Mutex<HashMap<usize, usize>>> = Arc::new(Mutex::new(HashMap::new()));

        let mut playlist = String::from("#EXTM3U\n#EXT-X-VERSION:4\n#EXT-X-TARGETDURATION:4\n");
        for i in 0..seg_count {
            playlist.push_str(&format!(
                "#EXTINF:4.0,\nseg-{i}.ts?r_range=0-{}\n",
                seg_size - 1
            ));
        }
        playlist.push_str("#EXT-X-ENDLIST\n");
        let playlist = Arc::new(playlist);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let pl_srv = Arc::clone(&playlist);
        let hits_srv = Arc::clone(&hits);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let pl = Arc::clone(&pl_srv);
                let hits = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let pl = Arc::clone(&pl);
                        let hits = Arc::clone(&hits);
                        async move {
                            let path = req.uri().path().to_owned();
                            if path.ends_with(".m3u8") {
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/vnd.apple.mpegurl")
                                        .body(Full::new(Bytes::from(pl.as_bytes().to_vec())))
                                        .expect("m3u8 resp"),
                                );
                            }
                            let idx = path
                                .strip_prefix("/seg-")
                                .and_then(|s| s.strip_suffix(".ts"))
                                .and_then(|s| s.parse::<usize>().ok())
                                .unwrap_or(0);
                            *hits
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .entry(idx)
                                .or_insert(0) += 1;
                            let fill = ((idx % 251) as u8).wrapping_add(1);
                            let data = vec![fill; seg_size];
                            if let Some(r) =
                                req.headers().get("range").and_then(|v| v.to_str().ok())
                                && let Some((s, e)) = parse_client_byte_range(r, data.len() as u64)
                            {
                                let slice = data[s as usize..=e as usize].to_vec();
                                return Ok(Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {s}-{e}/{}", data.len()),
                                    )
                                    .header("content-type", "video/mp2t")
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("206 resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "video/mp2t")
                                .body(Full::new(Bytes::from(data)))
                                .expect("200 resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let sess = tokio::time::timeout(
            Duration::from_secs(5),
            HlsTsSession::create(format!("{base}/playlist.m3u8"), None, Vec::new(), true),
        )
        .await
        .expect("create timeout")
        .expect("hls session");
        assert_eq!(sess.total_size, (seg_count * seg_size) as u64);

        let read_range = |s: Arc<HlsTsSession>, start: u64, end: u64| async move {
            let hdr = format!("bytes={start}-{end}");
            let resp = s.serve(&Method::GET, Some(&hdr));
            assert_eq!(resp.status, 206);
            tokio::time::timeout(Duration::from_secs(5), resp.body.into_http_body().collect())
                .await
                .expect("range timeout")
                .expect("range collect")
                .to_bytes()
        };

        // 1. Small seek probe inside block 0 fetches block 0 once and does not prefetch block 1.
        let p1 = read_range(Arc::clone(&sess), 1024, 4095).await;
        assert_eq!(p1.len(), 3072);
        assert!(p1.iter().all(|&b| b == 1));
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&0)
                .copied(),
            Some(1)
        );
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&1)
                .copied(),
            None
        );

        // 2. Second seek inside block 0 is a pure LRU cache hit (still 1 upstream hit).
        let p2 = read_range(Arc::clone(&sess), 8192, 12287).await;
        assert_eq!(p2.len(), 4096);
        assert!(p2.iter().all(|&b| b == 1));
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&0)
                .copied(),
            Some(1)
        );

        // 3. Streaming read (>= 256 KiB) of block 2 triggers 1-block forward prefetch of block 3.
        let b2_start = 2 * HLS_BLOCK_SIZE;
        let b2_end = 3 * HLS_BLOCK_SIZE - 1;
        let b2 = read_range(Arc::clone(&sess), b2_start, b2_end).await;
        assert_eq!(b2.len(), seg_size);
        assert!(b2.iter().all(|&b| b == 3));

        // Poll until prefetched block 3 lands in the cache.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let cached = sess
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .iter()
                .any(|(b, _)| *b == 3);
            if cached {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "block 3 should be prefetched after streaming block 2"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&3)
                .copied(),
            Some(1)
        );
        // Reading block 3 now hits cache without a second upstream fetch.
        let b3 = read_range(
            Arc::clone(&sess),
            3 * HLS_BLOCK_SIZE,
            3 * HLS_BLOCK_SIZE + 511,
        )
        .await;
        assert!(b3.iter().all(|&b| b == 4));
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&3)
                .copied(),
            Some(1)
        );

        // 4. Fill 32 newer blocks (4..35) so block 0 is evicted from the 32-block LRU cache.
        for blk in 4..seg_count {
            let off = (blk as u64) * HLS_BLOCK_SIZE;
            let _ = read_range(Arc::clone(&sess), off, off + 63).await;
        }
        assert_eq!(
            sess.cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .len(),
            HLS_MAX_CACHE_BLOCKS
        );
        // Reading block 0 again must miss and refetch from upstream (hits == 2).
        let _ = read_range(Arc::clone(&sess), 0, 63).await;
        assert_eq!(
            hits.lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&0)
                .copied(),
            Some(2)
        );

        srv.abort();
    }

    #[test]
    fn youtube_prefers_default_original_audio_retains_overlapping_mp4_and_describes_tokens() {
        let dub = json!({
            "itag": 251,
            "url": "https://cdn.example/dub-fr.webm",
            "mimeType": "audio/webm; codecs=\"opus\"",
            "averageBitrate": 140000,
            "contentLength": "5000",
            "indexRange": { "start": "0", "end": "500" },
            "audioTrack": { "id": "fr.10", "displayName": "French (dubbed)", "audioIsDefault": false }
        });
        let orig = json!({
            "itag": 251,
            "url": "https://cdn.example/orig-en.webm",
            "mimeType": "audio/webm; codecs=\"opus\"",
            "averageBitrate": 128000,
            "contentLength": "5000",
            "indexRange": { "start": "0", "end": "500" },
            "audioTrack": { "id": "en.4", "displayName": "English original", "audioIsDefault": true }
        });
        assert!(audio_track_score(&orig) > audio_track_score(&dub));
        let picked_a = pick_preferred_audio(&[&dub, &orig]).expect("pick audio");
        assert_eq!(picked_a["url"], "https://cdn.example/orig-en.webm");

        let dot4 = json!({
            "itag": 140,
            "url": "https://cdn.example/orig-dot4.m4a",
            "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
            "bitrate": 128000,
            "audioTrack": { "id": "ja.4", "displayName": "Japanese" }
        });
        let non_def = json!({
            "itag": 140,
            "url": "https://cdn.example/dub-es.m4a",
            "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
            "bitrate": 160000,
            "audioTrack": { "id": "es.10", "displayName": "Spanish", "audioIsDefault": false }
        });
        assert_eq!(
            pick_preferred_audio(&[&non_def, &dot4]).expect("pick .4")["url"],
            "https://cdn.example/orig-dot4.m4a"
        );

        let dv = DiscoverVideo::new(DiscoverVideoConfig::new(true));
        let player_data = json!({
            "videoDetails": { "videoId": "dQw4w9WgXcQ", "title": "Multi-Lang Clip" },
            "streamingData": {
                "formats": [
                    {
                        "itag": 18,
                        "url": "https://cdn.example/muxed-360p.mp4",
                        "height": 360,
                        "fps": 30,
                        "contentLength": "10000"
                    }
                ],
                "adaptiveFormats": [
                    {
                        "itag": 243,
                        "url": "https://cdn.example/v360.webm",
                        "height": 360,
                        "fps": 30,
                        "contentLength": "9000",
                        "indexRange": { "start": "0", "end": "400" }
                    },
                    dub,
                    orig,
                    non_def,
                    dot4
                ]
            }
        });

        let qs = dv.build_youtube_qualities(&player_data, &[], "dQw4w9WgXcQ");
        let q360_webm = qs.iter().find(|q| q.id == "360p").expect("360p webm");
        let q360_mp4 = qs
            .iter()
            .find(|q| q.id == "360p-mp4")
            .expect("360p-mp4 retained at overlapping height");
        let q_audio = qs.iter().find(|q| q.id == "audio").expect("audio");
        assert_eq!(q360_mp4.codec, "h264+aac");
        assert_eq!(
            q360_mp4.direct_url.as_deref(),
            Some("https://cdn.example/muxed-360p.mp4")
        );
        assert_eq!(
            q_audio.direct_url.as_deref(),
            Some("https://cdn.example/orig-dot4.m4a")
        );

        // Verify describe_stream_token returns full metadata for virtual-webm and http MP4 tokens.
        let webm_tok = q360_webm
            .stream_url
            .strip_prefix("/v1/discover/stream/")
            .expect("webm token");
        let webm_meta = dv
            .describe_stream_token(webm_tok)
            .expect("webm token metadata");
        assert_eq!(webm_meta.kind, "virtual-webm");
        assert_eq!(webm_meta.content_type, "video/webm");
        assert_eq!(webm_meta.container, "webm");
        assert_eq!(webm_meta.video.as_deref(), Some("vp9"));
        assert_eq!(webm_meta.audio.as_deref(), Some("opus"));
        assert_eq!(webm_meta.height, 360);
        assert!(!webm_meta.hls);
        assert_eq!(webm_meta.title, "Multi-Lang Clip");
        assert_eq!(webm_meta.source, "youtube");
        assert!(webm_meta.url.is_none());

        let mp4_tok = q360_mp4
            .stream_url
            .strip_prefix("/v1/discover/stream/")
            .expect("mp4 token");
        let mp4_meta = dv
            .describe_stream_token(mp4_tok)
            .expect("mp4 token metadata");
        assert_eq!(mp4_meta.kind, "http");
        assert_eq!(mp4_meta.content_type, "video/mp4");
        assert_eq!(mp4_meta.container, "mp4");
        assert_eq!(mp4_meta.video.as_deref(), Some("h264"));
        assert_eq!(mp4_meta.audio.as_deref(), Some("aac"));
        assert_eq!(mp4_meta.height, 360);
        assert!(!mp4_meta.hls);
        assert_eq!(mp4_meta.title, "Multi-Lang Clip");
        assert_eq!(mp4_meta.source, "youtube");
        assert_eq!(
            mp4_meta.url.as_deref(),
            Some("https://cdn.example/muxed-360p.mp4")
        );
    }

    #[test]
    fn picks_original_default_audio_over_auto_dubs_and_supports_60fps_vp9() {
        let dv = DiscoverVideo::new(DiscoverVideoConfig::new(true));
        let player_data = json!({
            "streamingData": {
                "adaptiveFormats": [
                    {
                        "itag": 303,
                        "width": 1920,
                        "height": 1080,
                        "fps": 60,
                        "mimeType": "video/webm; codecs=\"vp9\"",
                        "contentLength": "20000000",
                        "indexRange": { "start": "100", "end": "900" },
                        "url": "https://example.com/v303.webm"
                    },
                    {
                        "itag": 244,
                        "width": 854,
                        "height": 480,
                        "fps": 30,
                        "mimeType": "video/webm; codecs=\"vp9\"",
                        "contentLength": "8000000",
                        "indexRange": { "start": "100", "end": "900" },
                        "url": "https://example.com/v244.webm"
                    },
                    {
                        "itag": 251,
                        "bitrate": 160000,
                        "mimeType": "audio/webm; codecs=\"opus\"",
                        "contentLength": "5000000",
                        "indexRange": { "start": "100", "end": "900" },
                        "audioTrack": { "id": "ar.10", "displayName": "Arabic", "audioIsDefault": false, "isAutoDubbed": true },
                        "url": "https://example.com/a-ar.webm"
                    },
                    {
                        "itag": 251,
                        "bitrate": 146362,
                        "mimeType": "audio/webm; codecs=\"opus\"",
                        "contentLength": "5000000",
                        "indexRange": { "start": "100", "end": "900" },
                        "audioTrack": { "id": "en-US.4", "displayName": "English (US) original", "audioIsDefault": true },
                        "isDrc": true,
                        "url": "https://example.com/a-en-drc.webm"
                    },
                    {
                        "itag": 251,
                        "bitrate": 146357,
                        "mimeType": "audio/webm; codecs=\"opus\"",
                        "contentLength": "5000000",
                        "indexRange": { "start": "100", "end": "900" },
                        "audioTrack": { "id": "en-US.4", "displayName": "English (US) original", "audioIsDefault": true },
                        "url": "https://example.com/a-en.webm"
                    }
                ]
            }
        });
        let qualities = dv.build_youtube_qualities(&player_data, &[], "zZpzJ1TN5z8");
        assert_eq!(qualities[0].id, "1080p");
        assert_eq!(qualities[0].label, "1080p60");
        let tok = qualities[0]
            .stream_url
            .strip_prefix("/v1/discover/stream/")
            .expect("stream token");
        let store = dv.lock_tokens();
        let entry = store
            .streams
            .iter()
            .find(|e| e.token == tok)
            .expect("stream entry");
        assert!(matches!(&entry.kind, StreamKind::VirtualWebm { .. }));
        if let StreamKind::VirtualWebm {
            audio_url,
            video_itag,
            ..
        } = &entry.kind
        {
            assert_eq!(*video_itag, 303);
            assert_eq!(audio_url, "https://example.com/a-en.webm");
        }
        drop(store);

        let ubit_info = json!({
            "id": "JeGbHLHXx6g",
            "formats": [
                {
                    "id": "248",
                    "ext": "webm",
                    "height": 1080,
                    "fps": 30,
                    "vcodec": "vp9",
                    "acodec": "none",
                    "filesize": 12000000,
                    "url": "https://example.com/v248.webm"
                },
                {
                    "id": "251",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "bitrate": 165000,
                    "filesize": 5000000,
                    "audioTrack": { "id": "de-DE.10", "displayName": "German (DE)", "audioIsDefault": false, "isAutoDubbed": true },
                    "url": "https://example.com/a-de.webm"
                },
                {
                    "id": "251",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "bitrate": 135000,
                    "filesize": 5000000,
                    "audioTrack": { "id": "en-US.4", "displayName": "English (US) original", "audioIsDefault": true },
                    "url": "https://example.com/a-en-ubit.webm"
                }
            ]
        });
        let ubit_q =
            dv.build_ubit_qualities(&ubit_info, "https://www.youtube.com/watch?v=JeGbHLHXx6g");
        let utok = ubit_q[0]
            .stream_url
            .strip_prefix("/v1/discover/stream/")
            .expect("ubit token");
        let store = dv.lock_tokens();
        let uentry = store
            .streams
            .iter()
            .find(|e| e.token == utok)
            .expect("ubit entry");
        assert!(matches!(&uentry.kind, StreamKind::VirtualWebm { .. }));
        if let StreamKind::VirtualWebm { audio_url, .. } = &uentry.kind {
            assert_eq!(audio_url, "https://example.com/a-en-ubit.webm");
        }
    }

    #[test]
    fn build_ubit_qualities_forwards_format_headers_to_all_stream_kinds() {
        let dv = DiscoverVideo::new(DiscoverVideoConfig::new(true));
        let info = json!({
            "id": "hdrTest12345",
            "formats": [
                {
                    "id": "248",
                    "ext": "webm",
                    "vcodec": "vp9",
                    "acodec": "none",
                    "height": 1080,
                    "filesize": 12000,
                    "headers": {
                        "User-Agent": "com.google.ios.youtube/19.29.1",
                        "X-Test": "video-hdr"
                    },
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=248"
                },
                {
                    "id": "251",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "bitrate": 140000,
                    "filesize": 4000,
                    "headers": {
                        "User-Agent": "com.google.ios.youtube/19.29.1",
                        "Origin": "https://www.youtube.com"
                    },
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=251"
                },
                {
                    "id": "mp4-360",
                    "ext": "mp4",
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "height": 360,
                    "filesize": 6000,
                    "headers": {
                        "Referer": "https://rumble.com/v123.html",
                        "User-Agent": "RumbleDirect/1.0"
                    },
                    "url": "https://cdn.rumble.com/360.mp4"
                },
                {
                    "id": "hls-720",
                    "ext": "mp4",
                    "proto": "hls",
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "height": 720,
                    "headers": {
                        "Referer": "https://rumble.com/embed/v123"
                    },
                    "url": "https://cdn.rumble.com/720.m3u8"
                },
                {
                    "id": "140",
                    "ext": "m4a",
                    "vcodec": "none",
                    "acodec": "mp4a",
                    "bitrate": 128000,
                    "filesize": 3000,
                    "headers": {
                        "User-Agent": "AudioAgent/2.0"
                    },
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=140"
                }
            ]
        });

        let qs = dv.build_ubit_qualities(&info, "https://www.youtube.com/watch?v=hdrTest12345");
        let store = dv.lock_tokens();
        let find_kind = |id: &str| -> StreamKind {
            let q = qs.iter().find(|q| q.id == id).expect("quality id");
            let tok = q
                .stream_url
                .strip_prefix("/v1/discover/stream/")
                .expect("stream prefix");
            store
                .streams
                .iter()
                .find(|e| e.token == tok)
                .expect("token entry")
                .kind
                .clone()
        };

        let k1080 = find_kind("1080p");
        assert!(matches!(k1080, StreamKind::VirtualWebm { .. }));
        if let StreamKind::VirtualWebm { headers, .. } = k1080 {
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "user-agent" && v == "com.google.ios.youtube/19.29.1")
            );
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "origin" && v == "https://www.youtube.com")
            );
            // Only the allowed request headers are forwarded, so `X-Test` stops here.
            assert!(!headers.iter().any(|(k, _)| k == "x-test"));
            assert_eq!(
                headers,
                vec![
                    (
                        "user-agent".to_owned(),
                        "com.google.ios.youtube/19.29.1".to_owned()
                    ),
                    ("origin".to_owned(), "https://www.youtube.com".to_owned()),
                ]
            );
        }
        let k720 = find_kind("720p");
        assert!(matches!(k720, StreamKind::HlsTs { .. }));
        if let StreamKind::HlsTs { headers, .. } = k720 {
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "referer" && v == "https://rumble.com/embed/v123")
            );
        }
        let k360 = find_kind("360p");
        assert!(matches!(k360, StreamKind::Http { .. }));
        if let StreamKind::Http { headers, .. } = k360 {
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "referer" && v == "https://rumble.com/v123.html")
            );
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "user-agent" && v == "RumbleDirect/1.0")
            );
        }
        let kaudio = find_kind("audio");
        assert!(matches!(kaudio, StreamKind::Http { .. }));
        if let StreamKind::Http { headers, .. } = kaudio {
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "user-agent" && v == "AudioAgent/2.0")
            );
        }
    }

    #[tokio::test]
    async fn serve_direct_http_stream_caps_open_ended_range_to_4mib() {
        let total = 5 * 1024 * 1024usize;
        let payload = Arc::new(vec![0xab_u8; total]);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let data_srv = Arc::clone(&payload);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let data = Arc::clone(&data_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let data = Arc::clone(&data);
                        async move {
                            let r_hdr = req
                                .headers()
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let (s, e) = parse_client_byte_range(r_hdr, data.len() as u64)
                                .expect("valid range");
                            let slice = data[s as usize..=e as usize].to_vec();
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(
                                        "content-range",
                                        format!("bytes {s}-{e}/{}", data.len()),
                                    )
                                    .header("content-length", slice.len().to_string())
                                    .body(Full::new(Bytes::from(slice)))
                                    .expect("resp"),
                            )
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let pool = GuardedHttpPool::new(true);
        let resp = serve_direct_http_stream(
            format!("http://127.0.0.1:{port}/clip.mp4"),
            "video/mp4".to_owned(),
            Vec::new(),
            0,
            &Method::GET,
            Some("bytes=0-"),
            pool,
        )
        .await;

        assert_eq!(resp.status, 206);
        assert_eq!(
            resp.header("content-length"),
            Some((4 * 1024 * 1024).to_string().as_str())
        );
        assert_eq!(
            resp.header("content-range"),
            Some(format!("bytes 0-{}/{total}", 4 * 1024 * 1024 - 1).as_str())
        );
        let body = resp
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect")
            .to_bytes();
        assert_eq!(body.len(), 4 * 1024 * 1024);

        srv.abort();
    }

    #[tokio::test]
    async fn hls_live_session_tails_sliding_window_and_merges_packed_audio() {
        use http_body_util::Full;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use std::sync::atomic::AtomicUsize;

        // Build a minimal valid 3-packet H.264-only MPEG-TS segment (PAT + PMT + 1 video PES).
        let make_vid_seg = |pts: u64| -> Vec<u8> {
            let mut pat_sec = vec![
                0x00, 0xB0, 0x0D, 0x00, 0x01, 0xC1, 0x00, 0x00, 0x00, 0x01, 0xF0, 0x00,
            ];
            let pat_crc = ubit::stream::mpeg2_crc32(&pat_sec);
            pat_sec.extend_from_slice(&pat_crc.to_be_bytes());
            let mut pat = [0xFFu8; 188];
            pat[0] = 0x47;
            pat[1] = 0x40;
            pat[2] = 0x00;
            pat[3] = 0x10;
            pat[4] = 0x00;
            pat[5..5 + pat_sec.len()].copy_from_slice(&pat_sec);

            let mut pmt_sec = vec![
                0x02, 0xB0, 0x12, 0x00, 0x01, 0xC1, 0x00, 0x00, 0xE1, 0x00, 0xF0, 0x00, 0x1B, 0xE1,
                0x00, 0xF0, 0x00,
            ];
            let pmt_crc = ubit::stream::mpeg2_crc32(&pmt_sec);
            pmt_sec.extend_from_slice(&pmt_crc.to_be_bytes());
            let mut pmt = [0xFFu8; 188];
            pmt[0] = 0x47;
            pmt[1] = 0x50;
            pmt[2] = 0x00;
            pmt[3] = 0x10;
            pmt[4] = 0x00;
            pmt[5..5 + pmt_sec.len()].copy_from_slice(&pmt_sec);

            let mut vpkt = [0xFFu8; 188];
            vpkt[0] = 0x47;
            vpkt[1] = 0x41;
            vpkt[2] = 0x00;
            vpkt[3] = 0x10;
            let p = pts & 0x1_FFFF_FFFF;
            let pes = [
                0x00,
                0x00,
                0x01,
                0xE0,
                0x00,
                0x00,
                0x80,
                0x80,
                0x05,
                0x20 | ((((p >> 30) & 0x07) as u8) << 1) | 0x01,
                ((p >> 22) & 0xFF) as u8,
                ((((p >> 15) & 0x7F) as u8) << 1) | 0x01,
                ((p >> 7) & 0xFF) as u8,
                (((p & 0x7F) as u8) << 1) | 0x01,
                0x00,
                0x00,
                0x00,
                0x01,
                0x65,
            ];
            vpkt[4..4 + pes.len()].copy_from_slice(&pes);

            let mut out = Vec::with_capacity(188 * 3);
            out.extend_from_slice(&pat);
            out.extend_from_slice(&pmt);
            out.extend_from_slice(&vpkt);
            out
        };

        // Build RFC 8216 §3.4 Packed Audio (ID3 transportStreamTimestamp + ADTS AAC frame).
        let make_aud_seg = |pts: u64| -> Vec<u8> {
            const OWNER: &[u8] = b"com.apple.streaming.transportStreamTimestamp\0";
            let fbody = OWNER.len() + 8;
            let tlen = 10 + fbody;
            let mut out = Vec::new();
            out.extend_from_slice(b"ID3");
            out.extend_from_slice(&[3, 0, 0]);
            out.push(((tlen >> 21) & 0x7F) as u8);
            out.push(((tlen >> 14) & 0x7F) as u8);
            out.push(((tlen >> 7) & 0x7F) as u8);
            out.push((tlen & 0x7F) as u8);
            out.extend_from_slice(b"PRIV");
            out.extend_from_slice(&(fbody as u32).to_be_bytes());
            out.extend_from_slice(&[0, 0]);
            out.extend_from_slice(OWNER);
            out.extend_from_slice(&pts.to_be_bytes());
            let total = 23usize;
            let mut adts = vec![0xAAu8; total];
            adts[0] = 0xFF;
            adts[1] = 0xF1;
            adts[2] = 0x50;
            adts[3] = 0x80 | (((total >> 11) & 0x03) as u8);
            adts[4] = ((total >> 3) & 0xFF) as u8;
            adts[5] = (((total & 0x07) as u8) << 5) | 0x1F;
            adts[6] = 0xFC;
            out.extend_from_slice(&adts);
            out
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let vid_polls = Arc::new(AtomicUsize::new(0));
        let requested_vids = Arc::new(Mutex::new(Vec::<String>::new()));

        let vid_polls_srv = Arc::clone(&vid_polls);
        let req_vids_srv = Arc::clone(&requested_vids);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let vid_polls = Arc::clone(&vid_polls_srv);
                let req_vids = Arc::clone(&req_vids_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let vid_polls = Arc::clone(&vid_polls);
                        let req_vids = Arc::clone(&req_vids);
                        let path = req.uri().path().to_owned();
                        async move {
                            let body: Vec<u8> = if path == "/video.m3u8" {
                                let n = vid_polls.fetch_add(1, Ordering::SeqCst);
                                if n == 0 {
                                    // 6-segment DVR live window (100..=105), no ENDLIST.
                                    "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:100\n\
                                     #EXTINF:1.0,\n/v/100.ts\n#EXTINF:1.0,\n/v/101.ts\n#EXTINF:1.0,\n/v/102.ts\n\
                                     #EXTINF:1.0,\n/v/103.ts\n#EXTINF:1.0,\n/v/104.ts\n#EXTINF:1.0,\n/v/105.ts\n"
                                        .as_bytes()
                                        .to_vec()
                                } else {
                                    // Second poll adds seq 106 and closes broadcast with ENDLIST.
                                    "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:100\n\
                                     #EXTINF:1.0,\n/v/100.ts\n#EXTINF:1.0,\n/v/101.ts\n#EXTINF:1.0,\n/v/102.ts\n\
                                     #EXTINF:1.0,\n/v/103.ts\n#EXTINF:1.0,\n/v/104.ts\n#EXTINF:1.0,\n/v/105.ts\n\
                                     #EXTINF:1.0,\n/v/106.ts\n#EXT-X-ENDLIST\n"
                                        .as_bytes()
                                        .to_vec()
                                }
                            } else if path == "/audio.m3u8" {
                                "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:100\n\
                                 #EXTINF:1.0,\n/a/100.aac\n#EXTINF:1.0,\n/a/101.aac\n#EXTINF:1.0,\n/a/102.aac\n\
                                 #EXTINF:1.0,\n/a/103.aac\n#EXTINF:1.0,\n/a/104.aac\n#EXTINF:1.0,\n/a/105.aac\n\
                                 #EXTINF:1.0,\n/a/106.aac\n"
                                    .as_bytes()
                                    .to_vec()
                            } else if let Some(rest) = path.strip_prefix("/v/") {
                                req_vids.lock().expect("lock").push(rest.to_owned());
                                let seq: u64 = rest.trim_end_matches(".ts").parse().unwrap_or(100);
                                make_vid_seg(seq * 90_000)
                            } else if let Some(rest) = path.strip_prefix("/a/") {
                                let seq: u64 = rest.trim_end_matches(".aac").parse().unwrap_or(100);
                                make_aud_seg(seq * 90_000)
                            } else {
                                Vec::new()
                            };
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(200)
                                    .header("content-length", body.len().to_string())
                                    .body(Full::new(Bytes::from(body)))
                                    .expect("resp"),
                            )
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let sess = HlsTsSession::create(
            format!("{base}/video.m3u8"),
            Some(format!("{base}/audio.m3u8")),
            Vec::new(),
            true,
        )
        .await
        .expect("live hls session");
        assert!(sess.is_live);
        assert_eq!(sess.total_size, 0);

        let resp = Arc::clone(&sess).serve(&Method::GET, None);
        assert_eq!(resp.status, 200);
        let bytes =
            tokio::time::timeout(Duration::from_secs(6), resp.body.into_http_body().collect())
                .await
                .expect("live stream endlist timeout")
                .expect("collect")
                .to_bytes();

        // Started at live edge (103, 104, 105) — skipped old DVR (100, 101, 102) — then polled 106!
        let fetched = requested_vids.lock().expect("lock").clone();
        assert_eq!(fetched, vec!["103.ts", "104.ts", "105.ts", "106.ts"]);

        // Output is valid 188-byte MPEG-TS carrying BOTH video PID 0x0100 and merged audio PID 0x0101.
        assert!(!bytes.is_empty());
        assert_eq!(bytes.len() % 188, 0);
        let vid_pkts = bytes
            .as_chunks::<188>()
            .0
            .iter()
            .filter(|p| ((((p[1] & 0x1F) as u16) << 8) | p[2] as u16) == 0x0100)
            .count();
        let aud_pkts = bytes
            .as_chunks::<188>()
            .0
            .iter()
            .filter(|p| ((((p[1] & 0x1F) as u16) << 8) | p[2] as u16) == 0x0101)
            .count();
        assert_eq!(vid_pkts, 4);
        assert_eq!(aud_pkts, 4);

        // Both muxed video and audio PES timestamps are rebased from 103*90_000 down to 0..270_000.
        let vid_pts: Vec<u64> = bytes
            .as_chunks::<188>()
            .0
            .iter()
            .filter(|p| {
                ((((p[1] & 0x1F) as u16) << 8) | p[2] as u16) == 0x0100
                    && (p[1] & 0x40) != 0
                    && p[4..7] == [0x00, 0x00, 0x01]
            })
            .map(|p| crate::ts_rebase::read_pts33(p, 13))
            .collect();
        assert_eq!(vid_pts, vec![0, 90_000, 180_000, 270_000]);

        srv.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn youtube_watch_does_not_latch_bypass_when_ubit_also_fails() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        let allow_ok = Arc::new(AtomicBool::new(false));
        let innertube_hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let ok_srv = Arc::clone(&allow_ok);
        let hits_srv = Arc::clone(&innertube_hits);
        let base_srv = base.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let ok_conn = Arc::clone(&ok_srv);
                let hits_conn = Arc::clone(&hits_srv);
                let base_conn = base_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let ok_req = Arc::clone(&ok_conn);
                        let hits_req = Arc::clone(&hits_conn);
                        let base_req = base_conn.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            if path == "/youtubei/v1/player" {
                                hits_req.fetch_add(1, Ordering::SeqCst);
                                if !ok_req.load(Ordering::SeqCst) {
                                    return Ok::<_, std::convert::Infallible>(
                                        Response::builder()
                                            .status(StatusCode::FORBIDDEN)
                                            .body(Full::new(Bytes::from_static(b"bot gate")))
                                            .expect("resp"),
                                    );
                                }
                                let body = json!({
                                    "playabilityStatus": { "status": "OK" },
                                    "videoDetails": {
                                        "videoId": "recov123456",
                                        "title": "Recovered Video",
                                        "author": "Test Creator",
                                        "lengthSeconds": "120"
                                    },
                                    "streamingData": {
                                        "formats": [{
                                            "itag": 18,
                                            "qualityLabel": "360p",
                                            "height": 360,
                                            "mimeType": "video/mp4; codecs=\"avc1.42001E, mp4a.40.2\"",
                                            "url": format!("{base_req}/mux360.mp4")
                                        }]
                                    }
                                });
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .expect("resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from_static(b"{}")))
                                .expect("resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let tmp = tempfile::tempdir().expect("tempdir");
        let fail_ubit = tmp.path().join("fail-ubit.sh");
        std::fs::write(&fail_ubit, "#!/bin/sh\necho 'bot check' >&2\nexit 1\n")
            .expect("write script");
        std::fs::set_permissions(&fail_ubit, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.youtube_api_base = base.clone();
        cfg.ubit_bin = fail_ubit.to_string_lossy().into_owned();
        let dv = DiscoverVideo::new(cfg);

        // Both InnerTube and ubit fail -> must NOT poison yt_direct_failed_at.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            dv.watch(
                json!({ "url": "https://www.youtube.com/watch?v=recov123456" }),
                &DummyOps,
            ),
        )
        .await
        .expect("w1 timeout");
        assert!(err.is_err());
        assert_eq!(dv.yt_direct_failed_at.load(Ordering::Acquire), 0);

        // Next call recovers directly via InnerTube without waiting for a cooldown.
        allow_ok.store(true, Ordering::SeqCst);
        let ok = tokio::time::timeout(
            Duration::from_secs(5),
            dv.watch(
                json!({ "url": "https://www.youtube.com/watch?v=recov123456" }),
                &DummyOps,
            ),
        )
        .await
        .expect("w2 timeout")
        .expect("watch should recover");
        assert_eq!(ok["title"], "Recovered Video");
        assert_eq!(innertube_hits.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn hls_live_session_refreshes_on_reconnect_rebases_timestamps_and_sets_no_store() {
        use std::sync::atomic::AtomicUsize;

        fn make_ts_pes_pkt(pid: u16, stream_id: u8, pts: u64, cc: u8) -> Vec<u8> {
            let mut pkt = vec![0xFFu8; 188];
            pkt[0] = 0x47;
            pkt[1] = 0x40 | (((pid >> 8) as u8) & 0x1F);
            pkt[2] = (pid & 0xFF) as u8;
            pkt[3] = 0x10 | (cc & 0x0F);
            pkt[4] = 0x00;
            pkt[5] = 0x00;
            pkt[6] = 0x01;
            pkt[7] = stream_id;
            pkt[8] = 0x00;
            pkt[9] = 0x00;
            pkt[10] = 0x80;
            pkt[11] = 0x80; // PTS only
            pkt[12] = 5;
            let v = pts & ((1u64 << 33) - 1);
            pkt[13] = 0x20 | ((((v >> 30) & 0x07) as u8) << 1) | 0x01;
            pkt[14] = ((v >> 22) & 0xFF) as u8;
            pkt[15] = ((((v >> 15) & 0x7F) as u8) << 1) | 0x01;
            pkt[16] = ((v >> 7) & 0xFF) as u8;
            pkt[17] = (((v & 0x7F) as u8) << 1) | 0x01;
            pkt
        }

        fn read_pes_pts(pkt: &[u8]) -> Option<u64> {
            if pkt.len() < 18 || pkt[0] != 0x47 || (pkt[1] & 0x40) == 0 {
                return None;
            }
            if pkt[4..7] != [0x00, 0x00, 0x01] || (pkt[11] & 0x80) == 0 {
                return None;
            }
            Some(
                ((((pkt[13] >> 1) & 0x07) as u64) << 30)
                    | ((pkt[14] as u64) << 22)
                    | ((((pkt[15] >> 1) & 0x7F) as u64) << 15)
                    | ((pkt[16] as u64) << 7)
                    | (((pkt[17] >> 1) & 0x7F) as u64),
            )
        }

        fn make_av_seg(v_pts: u64, a_pts: u64, cc: u8) -> Vec<u8> {
            let mut out = make_ts_pes_pkt(0x0100, 0xE0, v_pts, cc);
            out.extend_from_slice(&make_ts_pes_pkt(0x0101, 0xC0, a_pts, cc));
            out
        }

        // Simulate Rumble live DVR ~13h 56m in (raw broadcast PTS ~ 4,515,120,180).
        const BASE_RAW: u64 = 4_515_119_910;
        let poll_count = Arc::new(AtomicUsize::new(0));
        let requested_segs = Arc::new(Mutex::new(Vec::<String>::new()));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");

        let polls_srv = Arc::clone(&poll_count);
        let segs_srv = Arc::clone(&requested_segs);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let polls = Arc::clone(&polls_srv);
                let segs = Arc::clone(&segs_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let polls = Arc::clone(&polls);
                        let segs = Arc::clone(&segs);
                        let path = req.uri().path().to_owned();
                        async move {
                            let body: Vec<u8> = if path == "/chunklist_i0_DVR.m3u8" {
                                let n = polls.fetch_add(1, Ordering::SeqCst);
                                if n == 0 {
                                    // Initial snapshot (seq 10..=13), live (no ENDLIST).
                                    "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:10\n\
                                     #EXTINF:1.0,\n/s/10.ts\n#EXTINF:1.0,\n/s/11.ts\n#EXTINF:1.0,\n/s/12.ts\n#EXTINF:1.0,\n/s/13.ts\n"
                                        .as_bytes()
                                        .to_vec()
                                } else if n == 1 {
                                    // Poll during first GET: adds seq 14 with DISCONTINUITY + ENDLIST so first GET finishes.
                                    "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:10\n\
                                     #EXTINF:1.0,\n/s/10.ts\n#EXTINF:1.0,\n/s/11.ts\n#EXTINF:1.0,\n/s/12.ts\n#EXTINF:1.0,\n/s/13.ts\n\
                                     #EXT-X-DISCONTINUITY\n#EXTINF:1.0,\n/s/14.ts\n#EXT-X-ENDLIST\n"
                                        .as_bytes()
                                        .to_vec()
                                } else {
                                    // Second GET (reconnect) MUST refresh playlist and see new live edge 20..=22!
                                    "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:20\n\
                                     #EXTINF:1.0,\n/s/20.ts\n#EXTINF:1.0,\n/s/21.ts\n#EXTINF:1.0,\n/s/22.ts\n#EXT-X-ENDLIST\n"
                                        .as_bytes()
                                        .to_vec()
                                }
                            } else if let Some(rest) = path.strip_prefix("/s/") {
                                segs.lock().expect("lock").push(rest.to_owned());
                                let seq: u64 = rest.trim_end_matches(".ts").parse().unwrap_or(10);
                                if seq == 14 {
                                    // Upstream encoder reset to ~0.2s on discontinuity!
                                    make_av_seg(18_000, 18_900, (seq % 16) as u8)
                                } else {
                                    let v = BASE_RAW + (seq - 10) * 90_000;
                                    make_av_seg(v, v + 270, (seq % 16) as u8)
                                }
                            } else {
                                Vec::new()
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-length", body.len().to_string())
                                    .body(Full::new(Bytes::from(body)))
                                    .expect("resp"),
                            )
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let sess = HlsTsSession::create(
            format!("{base}/chunklist_i0_DVR.m3u8"),
            None,
            Vec::new(),
            true,
        )
        .await
        .expect("live session");
        assert!(sess.is_live);

        // HEAD includes cache-control: no-store.
        let head_resp = Arc::clone(&sess).serve(&Method::HEAD, None);
        assert_eq!(head_resp.status, 200);
        assert!(
            head_resp
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("cache-control") && v == "no-store"),
            "live HEAD must set cache-control: no-store, got {:?}",
            head_resp.headers
        );

        // First GET: rebases raw 4,515,119,910+ timestamps to start at 0, preserves 270-tick A/V delta,
        // and re-anchors cleanly across #EXT-X-DISCONTINUITY on seg 14!
        let resp1 = Arc::clone(&sess).serve(&Method::GET, None);
        assert_eq!(resp1.status, 200);
        assert!(
            resp1
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("cache-control") && v == "no-store"),
            "live GET must set cache-control: no-store"
        );
        let bytes1 = tokio::time::timeout(
            Duration::from_secs(6),
            resp1.body.into_http_body().collect(),
        )
        .await
        .expect("first GET timeout")
        .expect("collect1")
        .to_bytes();

        let pts1: Vec<u64> = bytes1
            .as_chunks::<188>()
            .0
            .iter()
            .filter_map(|p| read_pes_pts(p))
            .collect();
        // Live edge started at seq 11, 12, 13 (3 edge segments) + polled seq 14 (discontinuity) = 8 packets.
        assert_eq!(pts1.len(), 8);
        assert_eq!(
            pts1[0], 0,
            "first video PTS must be rebased to 0, got {}",
            pts1[0]
        );
        assert_eq!(
            pts1[1], 270,
            "audio PTS must preserve exact +270 A/V offset"
        );
        assert_eq!(pts1[2], 90_000);
        assert_eq!(pts1[3], 90_270);
        assert_eq!(pts1[4], 180_000);
        assert_eq!(pts1[5], 180_270);
        // Seg 14 had discontinuity reset to 18_000 / 18_900 -> re-anchored at last_output_ts (180_270) + 3_000 = 183_270!
        assert_eq!(pts1[6], 183_270);
        assert_eq!(pts1[7], 184_170);

        // Second GET (reconnect): MUST refresh playlist instead of serving stale initial snapshot (11..13)!
        requested_segs.lock().expect("lock").clear();
        let resp2 = Arc::clone(&sess).serve(&Method::GET, None);
        let bytes2 = tokio::time::timeout(
            Duration::from_secs(6),
            resp2.body.into_http_body().collect(),
        )
        .await
        .expect("second GET timeout")
        .expect("collect2")
        .to_bytes();

        let segs2 = requested_segs.lock().expect("lock").clone();
        assert_eq!(
            segs2,
            vec!["20.ts", "21.ts", "22.ts"],
            "reconnect GET must refresh to new live edge instead of stale initial playlist"
        );
        let pts2: Vec<u64> = bytes2
            .as_chunks::<188>()
            .0
            .iter()
            .filter_map(|p| read_pes_pts(p))
            .collect();
        assert_eq!(
            pts2[0], 0,
            "reconnected live GET must also rebase timestamps to 0"
        );
        assert_eq!(pts2[1], 270);

        srv.abort();
    }

    #[tokio::test]
    async fn watch_rumble_live_hls_registers_hls_ts_stream_kind() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let base_srv = base.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let base_srv = base_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let base_srv = base_srv.clone();
                        async move {
                            let path = req.uri().path();
                            if path == "/embedJS/u3/" {
                                let body = json!({
                                    "title": "Live Rumble Stream",
                                    "duration": 0,
                                    "live": 2,
                                    "h": 720,
                                    "ua": {
                                        "mp4": [],
                                        "hls": {
                                            "720": {
                                                "url": format!("{base_srv}/live/720/chunklist_i0_DVR.m3u8"),
                                                "meta": { "h": 720 }
                                            }
                                        }
                                    }
                                });
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body.to_string())))
                                        .expect("resp"),
                                );
                            }
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.rumble_site_origin = base;
        let dv = DiscoverVideo::new(cfg);

        let rmb = dv
            .watch(
                json!({ "url": "https://rumble.com/embed/vlive777/" }),
                &DummyOps,
            )
            .await
            .expect("rumble live watch");
        assert_eq!(rmb["isLive"], true);
        let stream_url = rmb["streamUrl"].as_str().expect("streamUrl");
        let token = stream_url.rsplit('/').next().expect("token in streamUrl");
        let meta = dv
            .describe_stream_token(token)
            .expect("stream token metadata");
        assert_eq!(
            meta.kind, "hls-ts",
            "HLS stream must register as hls-ts, not http"
        );
        assert!(meta.hls);

        srv.abort();
    }

    // Vectors from app test/discover-youtube-fallback.test.js ("audio requests skip cached
    // video and keep trying until an audio quality is available").
    #[tokio::test]
    async fn youtube_audio_watch_skips_cached_video_until_audio_is_available() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!(
            "http://127.0.0.1:{}",
            listener.local_addr().expect("addr").port()
        );
        let audio_url = format!("{base}/audio.m4a");
        let video = json!({ "formats": [{ "height": 360, "url": format!("{base}/video.mp4") }] });
        let audio = json!({ "adaptiveFormats": [{ "itag": 140, "url": audio_url }] });
        let webm_url = format!("{base}/audio.webm");
        let incomplete = json!({ "adaptiveFormats": [{ "itag": 251, "url": webm_url }] });
        let replies = Arc::new(Mutex::new(VecDeque::from([
            video.clone(),
            video,
            incomplete,
            audio,
        ])));
        let replies_srv = Arc::clone(&replies);
        let srv = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let replies_conn = Arc::clone(&replies_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let body = if req.uri().path() == "/youtubei/v1/player" {
                            let reply = replies_conn.lock().expect("lock").pop_front();
                            json!({ "streamingData": reply })
                        } else {
                            json!({})
                        };
                        async move {
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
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

        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.youtube_api_base = base;
        let dv = DiscoverVideo::new(cfg);
        let url = "https://www.youtube.com/watch?v=audFall1234";

        let watch = dv
            .watch(json!({ "url": url }), &DummyOps)
            .await
            .expect("watch");
        assert_eq!(watch["selectedQuality"], "360p");

        let track = dv
            .watch(json!({ "url": url, "audioOnly": true }), &DummyOps)
            .await
            .expect("audio-only watch");
        assert_eq!(track["selectedQuality"], "audio");
        assert_eq!(track["directUrl"], audio_url);

        let again = dv
            .watch(json!({ "url": url, "quality": "audio" }), &DummyOps)
            .await
            .expect("audio quality watch");
        assert_eq!(again["directUrl"], audio_url);
        assert!(replies.lock().expect("lock").is_empty());

        srv.abort();
    }

    // Vectors from app test/discover-youtube-late-probe.test.js.
    #[tokio::test]
    async fn youtube_audio_only_and_mp4_watches_mint_again_when_cut_after_one_minute() {
        use crate::discover_platforms::fake_youtube::{Streams, start};
        let watch_of = |base: &str, payload: Value| {
            let mut cfg = DiscoverVideoConfig::new(true);
            cfg.youtube_api_base = base.to_owned();
            async move {
                tokio::time::timeout(
                    Duration::from_secs(20),
                    DiscoverVideo::new(cfg).watch(payload, &DummyOps),
                )
                .await
                .expect("the watch answers in time")
                .expect("the watch succeeds")
            }
        };

        let music = start(|vis| vis == "VIS_1", Streams::Adaptive).await;
        let track = watch_of(
            &music.base,
            json!({ "url": "https://www.youtube.com/watch?v=audCut12345", "audioOnly": true }),
        )
        .await;
        assert_eq!(track["selectedQuality"], "audio");
        let direct = track["directUrl"].as_str().unwrap_or_default();
        assert!(direct.ends_with("itag=251&vis=VIS_2"), "{direct}");

        let mp4 = start(|vis| vis == "VIS_1", Streams::Muxed).await;
        let watch = watch_of(
            &mp4.base,
            json!({ "url": "https://www.youtube.com/watch?v=mp4Cut12345" }),
        )
        .await;
        let direct = watch["directUrl"].as_str().unwrap_or_default();
        assert!(direct.ends_with("itag=18&vis=VIS_2"), "{direct}");
    }

    // test/discover-captions.test.js: a rate-limited caption track answers 429 with Retry-After,
    // then loads on a later request.
    #[tokio::test]
    async fn a_rate_limited_caption_track_answers_429_then_loads() {
        const VTT: &str = "WEBVTT\n\n00:00:01.000 --> 00:00:03.000\nHello\n";
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let served = calls.clone();
        let srv = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let served = served.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let n = served.fetch_add(1, Ordering::SeqCst);
                        async move {
                            let reply = match n {
                                0 => Response::builder().status(429).header("retry-after", "30"),
                                1 => Response::builder()
                                    .status(429)
                                    .header("retry-after", "soon<script>"),
                                _ => Response::builder().status(StatusCode::OK),
                            };
                            let body = if n < 2 {
                                Bytes::new()
                            } else {
                                Bytes::from_static(VTT.as_bytes())
                            };
                            Ok::<_, std::convert::Infallible>(
                                reply.body(Full::new(body)).expect("resp"),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let dv = DiscoverVideo::new(DiscoverVideoConfig::new(true));
        let path = dv.register_sub(&format!("{base}/api/timedtext?v=AbCdEfGh123&lang=en"));
        let token = path.strip_prefix("/v1/discover/sub/").expect("sub path");

        let limited = dv.serve_subtitle(&Method::GET, token).await;
        assert_eq!(
            limited.status, 429,
            "the player can tell a rate limit from a missing track"
        );
        assert_eq!(limited.header("retry-after"), Some("30"));
        let odd = dv.serve_subtitle(&Method::GET, token).await;
        assert_eq!(odd.status, 429);
        assert_eq!(
            odd.header("retry-after"),
            None,
            "an invalid Retry-After is not passed on"
        );
        let loaded = dv.serve_subtitle(&Method::GET, token).await;
        assert_eq!(
            loaded.status, 200,
            "the same track loads once the limit ends"
        );
        let body = loaded
            .body
            .into_http_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        assert_eq!(&body[..], VTT.as_bytes());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        srv.abort();
    }

    #[test]
    fn retry_after_accepts_seconds_and_http_dates_only() {
        for ok in ["30", "0", "123456", "Sun, 06 Nov 1994 08:49:37 GMT"] {
            assert!(is_valid_retry_after(ok), "{ok}");
        }
        for bad in [
            "",
            "1234567",
            "soon<script>",
            "-1",
            "Sun, 06 Nov 1994 08:49:37 UTC",
            "Sun, 6 Nov 1994 08:49:37 GMT",
            "30\r\nx: y",
        ] {
            assert!(!is_valid_retry_after(bad), "{bad}");
        }
    }

    // test/discover-captions.test.js: privacy modes offer no caption tracks.
    #[test]
    fn without_subtitles_empties_offered_tracks_only() {
        let reply =
            json!({ "title": "Captioned", "subtitles": [{ "lang": "en" }, { "lang": "de" }] });
        assert_eq!(
            without_subtitles(reply),
            json!({ "title": "Captioned", "subtitles": [] })
        );
        let bare = json!({ "title": "Silent" });
        assert_eq!(without_subtitles(bare.clone()), bare);
        assert_eq!(without_subtitles(Value::Null), Value::Null);
    }

    // test/discover-youtube-fallback.test.js: a YouTube audio request never returns video.
    #[tokio::test]
    async fn youtube_audio_from_ubit_requires_an_audio_track() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().expect("tempdir");
        let payload = tmp.path().join("video.json");
        std::fs::write(
            &payload,
            json!({
                "title": "Video only",
                "formats": [{ "id": "18", "ext": "mp4", "height": 360, "url": "https://cdn.example/video.mp4" }]
            })
            .to_string(),
        )
        .expect("write payload");
        let script = tmp.path().join("ubit.sh");
        std::fs::write(&script, format!("#!/bin/sh\ncat '{}'\n", payload.display()))
            .expect("write script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let mut cfg = DiscoverVideoConfig::new(true);
        cfg.ubit_bin = script.to_string_lossy().into_owned();
        let dv = DiscoverVideo::new(cfg);
        let url = "https://www.youtube.com/watch?v=hlsOnly1234";

        let video = dv
            .watch_via_ubit(url, "youtube", "", false, &DummyOps)
            .await
            .expect("video watch");
        assert_eq!(video["selectedQuality"], "360p");
        for (quality, audio_only) in [("audio", false), ("", true)] {
            let err = dv
                .watch_via_ubit(url, "youtube", quality, audio_only, &DummyOps)
                .await
                .expect_err("an audio request must not get the video");
            assert_eq!(err.status(), 502);
            assert!(
                err.message()
                    .starts_with("No direct playable video streams found")
            );
        }
        // Other sites keep the old fallback to the last quality.
        let other = dv
            .watch_via_ubit("https://vimeo.com/1", "vimeo", "audio", false, &DummyOps)
            .await
            .expect("other site");
        assert_eq!(other["selectedQuality"], "360p");
    }
}
