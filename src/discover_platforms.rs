//! Multi-platform video extractors & search helpers (`src/discover-platforms.js`):
//! - YouTube InnerTube `ANDROID` player & `WEB` `next` (both `compactVideoRenderer` and
//!   `lockupViewModel`) + description chapter extraction
//! - Odysee (Lighthouse search, LBRY JSON-RPC resolve & channel `claim_search`, direct MP4)
//! - PeerTube (SepiaSearch federated search, instance video & channel APIs, multi-quality MP4)

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper::Method;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::external::http_client::{BROWSER_UA, HttpFetchOptions, RequestBody, http_fetch_bytes};
use crate::http::HttpError;
use crate::virtual_webm::Chapter;

pub const YT_ANDROID_UA: &str = "com.google.android.youtube/20.10.38 (Linux; U; Android 15) gzip";
pub const YT_IOS_UA: &str =
    "com.google.ios.youtube/20.10.4 (iPhone16,2; U; CPU iOS 18_3_2 like Mac OS X;)";
pub const YT_VISIONOS_UA: &str =
    "com.google.visionos.youtube/1.04(RealityDevice17,1; U; CPU visionOS 26_6_0 like Mac OS X; US)";
const YT_VISIONOS_GAPIS_BASE: &str = "https://youtubei.googleapis.com";
const YT_WEB_UA: &str = BROWSER_UA;
const TIMEOUT_MS: u64 = 20_000;
const YT_VISITOR_TIMEOUT_MS: u64 = 8_000;
const YT_VISITOR_TTL: Duration = Duration::from_secs(6 * 3600);
const YT_PLAYER_CACHE_TTL: Duration = Duration::from_secs(60);
const YT_PLAYER_CACHE_MAX: usize = 32;
const YT_VISITOR_CACHE_MAX: usize = 16;

struct YtVisitorEntry {
    value: String,
    at: Instant,
}

struct YtPlayerCacheEntry {
    data: Value,
    at: Instant,
    seekable: bool,
}

static YT_VISITOR_CACHE: LazyLock<Mutex<HashMap<String, YtVisitorEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static YT_PLAYER_CACHE: LazyLock<Mutex<HashMap<String, YtPlayerCacheEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Debug, Clone, Copy)]
pub struct YoutubePlayerOptions {
    pub force_refresh: bool,
    pub require_streams: bool,
    /// When true, prefer `VISIONOS` (ID 101) with a seeded `visitorData` so long adaptive
    /// streams allow full byte-range seeking without YouTube's ~9 MB Android/iOS GVS 403 gate.
    pub prefer_seekable: bool,
}

impl Default for YoutubePlayerOptions {
    fn default() -> Self {
        Self {
            force_refresh: false,
            require_streams: true,
            prefer_seekable: false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum YtClientKind {
    VisionOs,
    Android,
    Ios,
}

#[derive(Clone, Copy)]
struct YtInnerTubeClient {
    name_id: &'static str,
    name: &'static str,
    version: &'static str,
    ua: &'static str,
    kind: YtClientKind,
}

const YT_VISIONOS_CLIENT: YtInnerTubeClient = YtInnerTubeClient {
    name_id: "101",
    name: "VISIONOS",
    version: "1.04",
    ua: YT_VISIONOS_UA,
    kind: YtClientKind::VisionOs,
};

const YT_ANDROID_CLIENT: YtInnerTubeClient = YtInnerTubeClient {
    name_id: "3",
    name: "ANDROID",
    version: "20.10.38",
    ua: YT_ANDROID_UA,
    kind: YtClientKind::Android,
};

const YT_IOS_CLIENT: YtInnerTubeClient = YtInnerTubeClient {
    name_id: "5",
    name: "IOS",
    version: "20.10.4",
    ua: YT_IOS_UA,
    kind: YtClientKind::Ios,
};

const YT_INNERTUBE_CLIENTS: [YtInnerTubeClient; 2] = [YT_ANDROID_CLIENT, YT_IOS_CLIENT];
const YT_SEEKABLE_CLIENTS: [YtInnerTubeClient; 3] =
    [YT_VISIONOS_CLIENT, YT_ANDROID_CLIENT, YT_IOS_CLIENT];

fn build_yt_client_context(profile: YtInnerTubeClient, visitor_data: &str) -> Value {
    let mut client = match profile.kind {
        YtClientKind::VisionOs => json!({
            "clientName": profile.name,
            "clientVersion": profile.version,
            "clientScreen": "WATCH",
            "platform": "MOBILE",
            "deviceMake": "Apple",
            "deviceModel": "RealityDevice17,1",
            "osName": "visionOS",
            "osVersion": "26.6.0.23O770",
            "hl": "en",
            "gl": "US",
            "utcOffsetMinutes": 0
        }),
        YtClientKind::Ios => json!({
            "clientName": profile.name,
            "clientVersion": profile.version,
            "deviceMake": "Apple",
            "deviceModel": "iPhone16,2",
            "osName": "iPhone",
            "osVersion": "18.3.2.22D82",
            "hl": "en",
            "gl": "US"
        }),
        YtClientKind::Android => json!({
            "clientName": profile.name,
            "clientVersion": profile.version,
            "androidSdkVersion": 35,
            "hl": "en",
            "gl": "US"
        }),
    };
    if !visitor_data.is_empty()
        && let Some(obj) = client.as_object_mut()
    {
        obj.insert(
            "visitorData".to_owned(),
            Value::String(visitor_data.to_owned()),
        );
    }
    client
}

static YT_NONCE_SEQ: AtomicU64 = AtomicU64::new(1);

fn generate_yt_nonce(len: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(len);
    let mut acc = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| d.as_nanos() as u64);
    while out.len() < len {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(acc);
        h.write_u64(YT_NONCE_SEQ.fetch_add(1, Ordering::Relaxed));
        acc = h.finish();
        for shift in (0..60).step_by(6) {
            if out.len() >= len {
                break;
            }
            let idx = ((acc >> shift) & 0x3f) as usize;
            out.push(ALPHABET[idx] as char);
        }
    }
    out
}

pub fn append_cpn_to_url(raw_url: &str, cpn: &str) -> String {
    if cpn.is_empty() || raw_url.contains("?cpn=") || raw_url.contains("&cpn=") {
        return raw_url.to_owned();
    }
    let Ok(parsed) = Url::parse(raw_url) else {
        return raw_url.to_owned();
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return raw_url.to_owned();
    }
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return raw_url.to_owned();
    };
    let is_googlevideo = host == "googlevideo.com" || host.ends_with(".googlevideo.com");
    let is_youtube_playback = (host == "youtube.com"
        || host.ends_with(".youtube.com")
        || host == "youtube-nocookie.com"
        || host.ends_with(".youtube-nocookie.com"))
        && parsed
            .path()
            .to_ascii_lowercase()
            .contains("/videoplayback");
    if !is_googlevideo && !is_youtube_playback {
        return raw_url.to_owned();
    }
    if parsed.query_pairs().any(|(k, _)| k == "cpn") {
        return raw_url.to_owned();
    }
    let sep = if raw_url.contains('?') {
        "&cpn="
    } else {
        "?cpn="
    };
    format!("{raw_url}{sep}{cpn}")
}

fn append_cpn_to_streaming_data(data: &mut Value, cpn: &str) {
    if cpn.is_empty() {
        return;
    }
    let Some(sd) = data.get_mut("streamingData").and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["formats", "adaptiveFormats"] {
        if let Some(arr) = sd.get_mut(key).and_then(Value::as_array_mut) {
            for item in arr {
                if let Some(url_val) = item.get("url").and_then(Value::as_str)
                    && !url_val.is_empty()
                {
                    let updated = append_cpn_to_url(url_val, cpn);
                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("url".to_owned(), Value::String(updated));
                    }
                }
            }
        }
    }
}

fn visionos_player_base(clean_base: &str) -> &str {
    if clean_base.eq_ignore_ascii_case(DEFAULT_YT_API_BASE) {
        YT_VISIONOS_GAPIS_BASE
    } else {
        clean_base
    }
}

fn store_yt_visitor(clean_base: &str, visitor: &str) {
    let trimmed = visitor.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Ok(mut guard) = YT_VISITOR_CACHE.lock() {
        if guard.len() >= YT_VISITOR_CACHE_MAX && !guard.contains_key(clean_base) {
            guard.clear();
        }
        guard.insert(
            clean_base.to_owned(),
            YtVisitorEntry {
                value: trimmed.to_owned(),
                at: Instant::now(),
            },
        );
    }
}

fn load_yt_visitor(clean_base: &str) -> String {
    YT_VISITOR_CACHE
        .lock()
        .ok()
        .and_then(|guard| {
            guard.get(clean_base).and_then(|entry| {
                if entry.at.elapsed() < YT_VISITOR_TTL {
                    Some(entry.value.clone())
                } else {
                    None
                }
            })
        })
        .unwrap_or_default()
}

async fn fetch_youtube_visitor_id(clean_base: &str, allow_private: bool) -> Option<String> {
    let url = format!("{clean_base}/youtubei/v1/visitor_id?prettyPrint=false");
    let payload = json!({
        "context": {
            "client": build_yt_client_context(YT_VISIONOS_CLIENT, ""),
            "request": {
                "internalExperimentFlags": [],
                "useSsl": true
            },
            "user": {
                "lockedSafetyMode": false
            }
        }
    });
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), YT_VISIONOS_CLIENT.ua.to_owned()),
                ("x-goog-api-format-version".to_owned(), "2".to_owned()),
            ],
            body: RequestBody::Json(payload),
            timeout_ms: YT_VISITOR_TIMEOUT_MS,
            max_bytes: 256 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .ok()?;
    if !(200..300).contains(&res.status) {
        return None;
    }
    let data: Value = serde_json::from_slice(&res.body).ok()?;
    let visitor = data
        .pointer("/responseContext/visitorData")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_owned();
    Some(visitor)
}

pub fn clear_youtube_player_cache() {
    if let Ok(mut guard) = YT_VISITOR_CACHE.lock() {
        guard.clear();
    }
    if let Ok(mut guard) = YT_PLAYER_CACHE.lock() {
        guard.clear();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum YoutubeStreamRequirement {
    DirectAny,
    AudioAnyOrHls,
    AudioNoWebmOrHls,
}

fn has_playable_youtube_url(data: &Value, req: YoutubeStreamRequirement) -> bool {
    let Some(sd) = data.get("streamingData") else {
        return false;
    };
    match req {
        YoutubeStreamRequirement::AudioAnyOrHls | YoutubeStreamRequirement::AudioNoWebmOrHls => {
            let allow_webm = req == YoutubeStreamRequirement::AudioAnyOrHls;
            let has_audio = sd
                .get("adaptiveFormats")
                .and_then(Value::as_array)
                .is_some_and(|list| {
                    list.iter().any(|f| {
                        let has_url = f
                            .get("url")
                            .and_then(Value::as_str)
                            .is_some_and(|u| !u.trim().is_empty());
                        let mime = f
                            .get("mimeType")
                            .and_then(Value::as_str)
                            .map(|m| m.trim().to_ascii_lowercase())
                            .unwrap_or_default();
                        let ct = mime.split(';').next().unwrap_or("").trim();
                        let is_playable_audio =
                            ct.starts_with("audio/") && (allow_webm || ct != "audio/webm");
                        has_url && is_playable_audio
                    })
                });
            let has_hls = sd
                .get("hlsManifestUrl")
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|u| u.starts_with("https://") || u.starts_with("http://"));
            has_audio || has_hls
        }
        YoutubeStreamRequirement::DirectAny => {
            let has_direct = |key: &str| {
                sd.get(key).and_then(Value::as_array).is_some_and(|list| {
                    list.iter().any(|f| {
                        f.get("url")
                            .and_then(Value::as_str)
                            .is_some_and(|u| !u.is_empty())
                    })
                })
            };
            has_direct("adaptiveFormats") || has_direct("formats")
        }
    }
}

pub const DEFAULT_YT_API_BASE: &str = "https://www.youtube.com";
pub const DEFAULT_ODYSEE_SEARCH_BASE: &str = "https://lighthouse.odysee.tv/search";
pub const DEFAULT_ODYSEE_API_BASE: &str = "https://api.na-backend.odysee.com/api/v1/proxy";
pub const DEFAULT_ODYSEE_SITE: &str = "https://odysee.com";
pub const DEFAULT_SEPIA_SEARCH_BASE: &str = "https://sepiasearch.org/api/v1/search/videos";
pub const DEFAULT_SEPIA_CHANNEL_SEARCH_BASE: &str =
    "https://sepiasearch.org/api/v1/search/video-channels";

#[derive(Debug, Clone, Default)]
pub struct YoutubeNextMeta {
    pub avatar_url: String,
    pub subscriber_text: String,
    pub related: Vec<Value>,
}

#[derive(Debug, Clone, Default)]
pub struct PlatformCreator {
    pub id: String,
    pub source: String,
    pub handle: String,
    pub name: String,
    pub url: String,
    pub channel_id: String,
    pub avatar_url: String,
    pub banner_url: String,
    pub description: String,
    pub subscriber_text: String,
}

#[derive(Debug, Clone)]
pub struct DirectStream {
    pub id: String,
    pub label: String,
    pub height: u32,
    pub codec: String,
    pub url: String,
    pub filename: String,
    pub size_bytes: u64,
    pub hls: bool,
}

#[derive(Debug, Clone)]
pub struct DirectSubtitle {
    pub lang: String,
    pub name: String,
    pub auto: bool,
    pub url: String,
}

#[derive(Debug, Clone)]
pub struct DirectVideoResolution {
    pub id: String,
    pub source: String,
    pub title: String,
    pub description: String,
    pub duration: Option<u64>,
    pub upload_date: String,
    pub view_count: Option<u64>,
    pub is_live: bool,
    pub thumbnail_url: String,
    pub webpage_url: String,
    pub creator: PlatformCreator,
    pub streams: Vec<DirectStream>,
    pub chapters: Vec<Chapter>,
    pub subtitles: Vec<DirectSubtitle>,
    pub related: Vec<Value>,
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

pub(crate) fn acquire_id_for(source: &str, url: &str) -> String {
    let hex = sha256_hex(url);
    if source == "soundcloud" {
        format!("sc:{}:s01e01", hex.get(..12).unwrap_or(&hex))
    } else {
        format!("clip:{}", hex.get(..16).unwrap_or(&hex))
    }
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn is_yt_id_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

pub fn is_youtube_video_id(s: &str) -> bool {
    s.len() == 11 && s.bytes().all(is_yt_id_char)
}

/// Extracts an 11-character YouTube video ID from a raw ID or YouTube URL.
pub fn extract_youtube_video_id(raw_url: &str) -> Option<String> {
    let s = raw_url.trim();
    if is_youtube_video_id(s) {
        return Some(s.to_owned());
    }
    let low = s.to_ascii_lowercase();
    for needle in [
        "?v=",
        "&v=",
        "youtu.be/",
        "youtube.com/shorts/",
        "youtube.com/embed/",
        "youtube.com/live/",
    ] {
        if let Some(pos) = low.find(needle) {
            let start = pos + needle.len();
            if let Some(cand) = s.get(start..start + 11)
                && is_youtube_video_id(cand)
            {
                return Some(cand.to_owned());
            }
        }
    }
    None
}

/// Parses timestamped chapter lines (`0:00 Intro`, `[01:02:03] - Finale`) from a video description.
pub fn extract_chapters_from_description(description: &str, duration_sec: u64) -> Vec<Chapter> {
    let mut raw: Vec<(u64, String)> = Vec::new();
    for line in description.lines() {
        let mut s = line.trim_start();
        if let Some(rest) = s.strip_prefix('[') {
            s = rest;
        }
        // Parse 2 or 3 colon-separated numeric fields: (H:)?M:SS
        let bytes = s.as_bytes();
        let mut i = 0usize;
        let mut nums: [u64; 3] = [0; 3];
        let mut lens: [usize; 3] = [0; 3];
        let mut count = 0usize;

        while count < 3 {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() && (i - start) < 2 {
                i += 1;
            }
            let dlen = i - start;
            if dlen == 0 {
                break;
            }
            let Ok(val) = s.get(start..i).unwrap_or("").parse::<u64>() else {
                break;
            };
            nums[count] = val;
            lens[count] = dlen;
            count += 1;
            if i < bytes.len() && bytes[i] == b':' && count < 3 {
                i += 1;
            } else {
                break;
            }
        }

        if count < 2 || lens[count - 1] != 2 {
            continue;
        }
        let (hrs, mins, secs) = if count == 3 {
            (nums[0], nums[1], nums[2])
        } else {
            (0, nums[0], nums[1])
        };
        if mins >= 60 || secs >= 60 {
            continue;
        }
        let mut rest = s.get(i..).unwrap_or("");
        if let Some(after_bracket) = rest.strip_prefix(']') {
            rest = after_bracket;
        }
        let sep_trimmed = rest.trim_start_matches(|c: char| {
            c.is_whitespace() || matches!(c, '-' | '\u{2013}' | '\u{2014}' | '|' | ':')
        });
        // Must have consumed at least one separator character between timestamp and title.
        if sep_trimmed.len() == rest.len() {
            continue;
        }
        let title_raw = sep_trimmed.trim();
        if title_raw.is_empty() || title_raw.chars().count() > 120 {
            continue;
        }
        let title = truncate_chars(title_raw, 100);
        if !title.is_empty() {
            raw.push((hrs * 3600 + mins * 60 + secs, title));
        }
    }

    if raw.len() < 2 {
        return Vec::new();
    }
    raw.sort_by_key(|(start, _)| *start);
    let mut dedup: Vec<(u64, String)> = Vec::with_capacity(raw.len());
    for (start, title) in raw {
        if dedup.last().is_none_or(|(prev, _)| start > *prev) {
            dedup.push((start, title));
        }
    }
    if dedup.len() < 2 {
        return Vec::new();
    }

    dedup
        .iter()
        .enumerate()
        .map(|(idx, (start, title))| {
            let end_sec = if idx + 1 < dedup.len() {
                Some(dedup[idx + 1].0 as f64)
            } else if duration_sec > *start {
                Some(duration_sec as f64)
            } else {
                None
            };
            Chapter {
                title: title.clone(),
                start_sec: *start as f64,
                end_sec,
            }
        })
        .collect()
}

fn text_runs(node: Option<&Value>) -> String {
    let Some(node) = node else {
        return String::new();
    };
    if let Some(s) = node.get("simpleText").and_then(Value::as_str) {
        return s.to_owned();
    }
    if let Some(runs) = node.get("runs").and_then(Value::as_array) {
        let mut out = String::new();
        for r in runs {
            if let Some(t) = r.get("text").and_then(Value::as_str) {
                out.push_str(t);
            }
        }
        return out;
    }
    String::new()
}

fn parse_clock_to_sec(raw: &str) -> Option<u64> {
    let parts: Vec<u64> = raw
        .trim()
        .split(':')
        .map(|p| p.parse::<u64>().ok())
        .collect::<Option<Vec<_>>>()?;
    if parts.len() < 2 || parts.len() > 3 {
        return None;
    }
    Some(parts.into_iter().fold(0u64, |acc, n| acc * 60 + n))
}

fn is_clock_text(s: &str) -> bool {
    let parts: Vec<&str> = s.split(':').collect();
    match parts.as_slice() {
        [m, sec] => {
            (1..=2).contains(&m.len())
                && m.bytes().all(|b| b.is_ascii_digit())
                && sec.len() == 2
                && sec.bytes().all(|b| b.is_ascii_digit())
        }
        [h, m, sec] => {
            (1..=2).contains(&h.len())
                && h.bytes().all(|b| b.is_ascii_digit())
                && m.len() == 2
                && m.bytes().all(|b| b.is_ascii_digit())
                && sec.len() == 2
                && sec.bytes().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

pub(crate) fn parse_compact_video_renderer(
    v: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Option<Value> {
    let v = v?;
    let video_id = v.get("videoId").and_then(Value::as_str)?.trim();
    if !is_youtube_video_id(video_id) {
        return None;
    }
    let title_raw = text_runs(v.get("title"));
    let title = truncate_chars(title_raw.trim(), 300);
    let title = if title.is_empty() {
        video_id.to_owned()
    } else {
        title
    };
    let author_raw = {
        let long = text_runs(v.get("longBylineText"));
        if !long.trim().is_empty() {
            long
        } else {
            let short = text_runs(v.get("shortBylineText"));
            if !short.trim().is_empty() {
                short
            } else {
                "YouTube".to_owned()
            }
        }
    };
    let author = truncate_chars(author_raw.trim(), 120);
    let browse_id = v
        .pointer("/longBylineText/runs/0/navigationEndpoint/browseEndpoint/browseId")
        .or_else(|| v.pointer("/shortBylineText/runs/0/navigationEndpoint/browseEndpoint/browseId"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let raw_thumb = v
        .pointer("/thumbnail/thumbnails")
        .and_then(Value::as_array)
        .and_then(|arr| arr.last())
        .and_then(|t| t.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"));
    let url = format!("https://www.youtube.com/watch?v={video_id}");
    let duration = parse_clock_to_sec(&text_runs(v.get("lengthText")));
    Some(json!({
        "id": format!("youtube:{video_id}"),
        "source": "youtube",
        "kind": "video",
        "itemId": video_id,
        "title": title,
        "creatorId": if browse_id.is_empty() { String::new() } else { format!("youtube:{browse_id}") },
        "creatorName": author,
        "creatorUrl": if browse_id.is_empty() { url.clone() } else { format!("https://www.youtube.com/channel/{browse_id}") },
        "url": url,
        "thumbnail": register_thumb(&raw_thumb),
        "duration": duration,
        "publishedAt": 0,
        "acquireId": acquire_id_for("youtube", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

pub(crate) fn parse_lockup_view_model(
    lm: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Option<Value> {
    let lm = lm?;
    if let Some(ct) = lm.get("contentType").and_then(Value::as_str)
        && ct != "LOCKUP_CONTENT_TYPE_VIDEO"
    {
        return None;
    }
    let video_id = lm.get("contentId").and_then(Value::as_str)?.trim();
    if !is_youtube_video_id(video_id) {
        return None;
    }
    let meta = lm.pointer("/metadata/lockupMetadataViewModel");
    let title_raw = meta
        .and_then(|m| m.pointer("/title/content"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title = if title_raw.is_empty() {
        video_id.to_owned()
    } else {
        truncate_chars(title_raw, 300)
    };
    let author = truncate_chars(
        meta.and_then(|m| {
            m.pointer(
                "/metadata/contentMetadataViewModel/metadataRows/0/metadataParts/0/text/content",
            )
        })
        .and_then(Value::as_str)
        .unwrap_or("YouTube")
        .trim(),
        120,
    );
    let raw_thumb = lm
        .pointer("/contentImage/thumbnailViewModel/image/sources")
        .and_then(Value::as_array)
        .and_then(|arr| arr.last())
        .and_then(|s| s.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"));

    let mut dur_text = String::new();
    if let Some(overlays) = lm
        .pointer("/contentImage/thumbnailViewModel/overlays")
        .and_then(Value::as_array)
    {
        'outer: for ov in overlays {
            let badges = ov
                .pointer("/thumbnailBottomOverlayViewModel/badges")
                .or_else(|| ov.pointer("/thumbnailOverlayBadgeViewModel/thumbnailBadges"))
                .and_then(Value::as_array);
            if let Some(badges) = badges {
                for b in badges {
                    let t = b
                        .pointer("/thumbnailBadgeViewModel/text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if is_clock_text(t) {
                        dur_text = t.to_owned();
                        break 'outer;
                    }
                }
            }
        }
    }
    let url = format!("https://www.youtube.com/watch?v={video_id}");
    Some(json!({
        "id": format!("youtube:{video_id}"),
        "source": "youtube",
        "kind": "video",
        "itemId": video_id,
        "title": title,
        "creatorId": "",
        "creatorName": author,
        "creatorUrl": url,
        "url": url,
        "thumbnail": register_thumb(&raw_thumb),
        "duration": parse_clock_to_sec(&dur_text),
        "publishedAt": 0,
        "acquireId": acquire_id_for("youtube", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

pub async fn fetch_youtube_innertube_player(
    video_id: &str,
    api_base: &str,
    allow_private: bool,
) -> Result<Value, HttpError> {
    fetch_youtube_innertube_player_with_opts(
        video_id,
        api_base,
        allow_private,
        YoutubePlayerOptions::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn try_youtube_player_ladder(
    video_id: &str,
    clean_base: &str,
    clients: &[YtInnerTubeClient],
    initial_visitor: &str,
    allow_private: bool,
    require_streams: bool,
    stream_req: YoutubeStreamRequirement,
    abort_on_bot_check: bool,
) -> Result<(Value, String), HttpError> {
    let mut active_visitor = initial_visitor.to_owned();
    let mut last_err: Option<HttpError> = None;
    let mut seen_incompatible = false;

    for &profile in clients {
        let is_visionos = profile.kind == YtClientKind::VisionOs;
        let cpn = if is_visionos {
            generate_yt_nonce(16)
        } else {
            String::new()
        };
        let client = build_yt_client_context(profile, &active_visitor);
        let (req_url, payload, headers) = if is_visionos {
            let t_param = generate_yt_nonce(12);
            let target_base = visionos_player_base(clean_base);
            let req_url = format!(
                "{target_base}/youtubei/v1/player?prettyPrint=false&t={t_param}&id={video_id}"
            );
            let payload = json!({
                "videoId": video_id,
                "cpn": cpn,
                "contentCheckOk": true,
                "racyCheckOk": true,
                "context": {
                    "client": client,
                    "request": {
                        "internalExperimentFlags": [],
                        "useSsl": true
                    },
                    "user": {
                        "lockedSafetyMode": false
                    }
                }
            });
            let headers = vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), profile.ua.to_owned()),
                ("x-goog-api-format-version".to_owned(), "2".to_owned()),
            ];
            (req_url, payload, headers)
        } else {
            let req_url = format!("{clean_base}/youtubei/v1/player?prettyPrint=false");
            let payload = json!({
                "videoId": video_id,
                "contentCheckOk": true,
                "racyCheckOk": true,
                "context": {
                    "client": client
                }
            });
            let mut headers = vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), profile.ua.to_owned()),
                (
                    "x-youtube-client-name".to_owned(),
                    profile.name_id.to_owned(),
                ),
                (
                    "x-youtube-client-version".to_owned(),
                    profile.version.to_owned(),
                ),
            ];
            if !active_visitor.is_empty() {
                headers.push(("x-goog-visitor-id".to_owned(), active_visitor.clone()));
            }
            (req_url, payload, headers)
        };

        let res = match http_fetch_bytes(
            &req_url,
            HttpFetchOptions {
                method: Method::POST,
                headers,
                body: RequestBody::Json(payload),
                timeout_ms: TIMEOUT_MS,
                max_bytes: 4 * 1024 * 1024,
                allow_private,
                allow_lan: false,
            },
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                last_err = Some(HttpError::new(
                    if e.status > 0 { e.status } else { 502 },
                    e.message,
                ));
                continue;
            }
        };

        if !(200..300).contains(&res.status) {
            let err = HttpError::new(502, format!("YouTube player answered {}", res.status));
            if res.status == 403 && serde_json::from_slice::<Value>(&res.body).is_err() {
                if seen_incompatible {
                    return Err(HttpError::new(
                        415,
                        "No compatible non-WebM YouTube audio format found for this video",
                    ));
                }
                return Err(err);
            }
            last_err = Some(err);
            continue;
        }
        let mut data: Value = match serde_json::from_slice(&res.body) {
            Ok(v) => v,
            Err(_) => {
                last_err = Some(HttpError::new(502, "YouTube returned invalid JSON"));
                continue;
            }
        };
        if let Some(next_visitor) = data
            .pointer("/responseContext/visitorData")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            active_visitor = next_visitor.to_owned();
        }
        if let Some(p_status) = data
            .pointer("/playabilityStatus/status")
            .and_then(Value::as_str)
            && p_status != "OK"
        {
            let reason = data
                .pointer("/playabilityStatus/reason")
                .and_then(Value::as_str)
                .unwrap_or(p_status);
            let err = HttpError::new(
                403,
                format!("YouTube video unavailable: {}", truncate_chars(reason, 180)),
            );
            if abort_on_bot_check
                && p_status == "LOGIN_REQUIRED"
                && reason.to_ascii_lowercase().contains("not a bot")
            {
                if seen_incompatible {
                    return Err(HttpError::new(
                        415,
                        "No compatible YouTube audio format found for this video",
                    ));
                }
                return Err(err);
            }
            last_err = Some(err);
            continue;
        }
        if require_streams && !has_playable_youtube_url(&data, stream_req) {
            // Distinguish caller format incompatibility (e.g. WebM-only reply when preferWebm=false,
            // or muxed-only video response without adaptive audio/HLS) from provider outages so
            // incompatible tracks do not trip the shared YouTube cooldown.
            let incompatible_only =
                matches!(
                    stream_req,
                    YoutubeStreamRequirement::AudioAnyOrHls
                        | YoutubeStreamRequirement::AudioNoWebmOrHls
                ) && has_playable_youtube_url(&data, YoutubeStreamRequirement::DirectAny);
            if incompatible_only {
                seen_incompatible = true;
            }
            last_err = Some(if incompatible_only {
                HttpError::new(
                    415,
                    "No compatible YouTube audio format found for this video",
                )
            } else {
                HttpError::new(
                    502,
                    "No playable stream formats found for this YouTube video",
                )
            });
            continue;
        }
        if !cpn.is_empty() {
            append_cpn_to_streaming_data(&mut data, &cpn);
        }
        if let Some(obj) = data.as_object_mut() {
            obj.insert(
                "_ytUserAgent".to_owned(),
                Value::String(profile.ua.to_owned()),
            );
            if !cpn.is_empty() {
                obj.insert("_ytCpn".to_owned(), Value::String(cpn));
            }
        }
        return Ok((data, active_visitor));
    }

    if seen_incompatible {
        return Err(HttpError::new(
            415,
            "No compatible YouTube audio format found for this video",
        ));
    }
    Err(last_err.unwrap_or_else(|| HttpError::new(502, "YouTube player unavailable")))
}

pub async fn fetch_youtube_innertube_player_with_opts(
    video_id: &str,
    api_base: &str,
    allow_private: bool,
    opts: YoutubePlayerOptions,
) -> Result<Value, HttpError> {
    fetch_youtube_innertube_player_inner(
        video_id,
        api_base,
        allow_private,
        opts,
        YoutubeStreamRequirement::DirectAny,
    )
    .await
}

pub async fn fetch_youtube_innertube_player_for_audio(
    video_id: &str,
    api_base: &str,
    allow_private: bool,
    opts: YoutubePlayerOptions,
    prefer_webm: bool,
) -> Result<Value, HttpError> {
    let req = if prefer_webm {
        YoutubeStreamRequirement::AudioAnyOrHls
    } else {
        YoutubeStreamRequirement::AudioNoWebmOrHls
    };
    fetch_youtube_innertube_player_inner(video_id, api_base, allow_private, opts, req).await
}

async fn fetch_youtube_innertube_player_inner(
    video_id: &str,
    api_base: &str,
    allow_private: bool,
    opts: YoutubePlayerOptions,
    stream_req: YoutubeStreamRequirement,
) -> Result<Value, HttpError> {
    let clean_base = api_base.trim_end_matches('/');
    let cache_key = format!("{clean_base}|{video_id}");
    if !opts.force_refresh {
        let cached = YT_PLAYER_CACHE.lock().ok().and_then(|guard| {
            guard.get(&cache_key).and_then(|entry| {
                if entry.at.elapsed() < YT_PLAYER_CACHE_TTL
                    && (!opts.require_streams || has_playable_youtube_url(&entry.data, stream_req))
                    && (!opts.prefer_seekable || entry.seekable)
                {
                    Some(entry.data.clone())
                } else {
                    None
                }
            })
        });
        if let Some(hit) = cached {
            return Ok(hit);
        }
    }

    let clients: &[YtInnerTubeClient] = if opts.prefer_seekable {
        &YT_SEEKABLE_CLIENTS
    } else {
        &YT_INNERTUBE_CLIENTS
    };

    let saved_visitor = load_yt_visitor(clean_base);
    let initial_visitor = if opts.prefer_seekable && saved_visitor.is_empty() {
        fetch_youtube_visitor_id(clean_base, allow_private)
            .await
            .unwrap_or_default()
    } else {
        saved_visitor.clone()
    };

    let outcome = match try_youtube_player_ladder(
        video_id,
        clean_base,
        clients,
        &initial_visitor,
        allow_private,
        opts.require_streams,
        stream_req,
        opts.prefer_seekable,
    )
    .await
    {
        Ok(ok) => Ok(ok),
        Err(first_err)
            if first_err.status() != 415 && opts.prefer_seekable && !saved_visitor.is_empty() =>
        {
            // Hold the fresh visitor in memory only; persist it only if the retry succeeds,
            // otherwise keep the cached visitor and restore the first error.
            if let Some(fresh_visitor) = fetch_youtube_visitor_id(clean_base, allow_private).await {
                match try_youtube_player_ladder(
                    video_id,
                    clean_base,
                    clients,
                    &fresh_visitor,
                    allow_private,
                    opts.require_streams,
                    stream_req,
                    opts.prefer_seekable,
                )
                .await
                {
                    Ok(ok) => Ok(ok),
                    Err(retry_err) if retry_err.status() == 415 => Err(retry_err),
                    Err(_) => Err(first_err),
                }
            } else {
                Err(first_err)
            }
        }
        Err(err) => Err(err),
    };

    let (data, working_visitor) = outcome?;
    if !working_visitor.is_empty() {
        store_yt_visitor(clean_base, &working_visitor);
    }
    if has_playable_youtube_url(&data, stream_req)
        && let Ok(mut guard) = YT_PLAYER_CACHE.lock()
    {
        if guard.len() >= YT_PLAYER_CACHE_MAX && !guard.contains_key(&cache_key) {
            guard.retain(|_, v| v.at.elapsed() < YT_PLAYER_CACHE_TTL);
            if guard.len() >= YT_PLAYER_CACHE_MAX {
                guard.clear();
            }
        }
        guard.insert(
            cache_key,
            YtPlayerCacheEntry {
                data: data.clone(),
                at: Instant::now(),
                seekable: opts.prefer_seekable,
            },
        );
    }
    Ok(data)
}

pub async fn fetch_youtube_next_meta(
    video_id: &str,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> YoutubeNextMeta {
    let mut out = YoutubeNextMeta::default();
    let url = format!(
        "{}/youtubei/v1/next?prettyPrint=false",
        api_base.trim_end_matches('/')
    );
    let payload = json!({
        "videoId": video_id,
        "context": {
            "client": {
                "clientName": "WEB",
                "clientVersion": "2.20250101.00.00",
                "hl": "en",
                "gl": "US"
            }
        }
    });
    let Ok(res) = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), YT_WEB_UA.to_owned()),
                ("origin".to_owned(), "https://www.youtube.com".to_owned()),
            ],
            body: RequestBody::Json(payload),
            timeout_ms: 8_000,
            max_bytes: 4 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    else {
        return out;
    };
    if !(200..300).contains(&res.status) {
        return out;
    }
    let Ok(data) = serde_json::from_slice::<Value>(&res.body) else {
        return out;
    };
    parse_youtube_next_json(&data, video_id, register_thumb, &mut out);
    out
}

pub(crate) fn parse_youtube_next_json(
    data: &Value,
    video_id: &str,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    out: &mut YoutubeNextMeta,
) {
    let two_col = data.pointer("/contents/twoColumnWatchNextResults");
    if let Some(prim_list) = two_col
        .and_then(|c| c.pointer("/results/results/contents"))
        .and_then(Value::as_array)
    {
        for block in prim_list {
            let Some(owner) = block.pointer("/videoSecondaryInfoRenderer/owner/videoOwnerRenderer")
            else {
                continue;
            };
            let raw_avatar = owner
                .pointer("/thumbnail/thumbnails")
                .and_then(Value::as_array)
                .and_then(|arr| arr.last())
                .and_then(|t| t.get("url"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            out.avatar_url = if raw_avatar.starts_with("//") {
                format!("https:{raw_avatar}")
            } else {
                raw_avatar.to_owned()
            };
            out.subscriber_text = text_runs(owner.get("subscriberCountText"))
                .trim()
                .to_owned();
            break;
        }
    }

    if let Some(sec_list) = two_col
        .and_then(|c| c.pointer("/secondaryResults/secondaryResults/results"))
        .and_then(Value::as_array)
    {
        let mut seen = HashSet::new();
        seen.insert(video_id.to_owned());
        for entry in sec_list {
            let item =
                parse_compact_video_renderer(entry.get("compactVideoRenderer"), register_thumb)
                    .or_else(|| {
                        parse_lockup_view_model(entry.get("lockupViewModel"), register_thumb)
                    });
            let Some(item) = item else {
                continue;
            };
            let item_id = item
                .get("itemId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if item_id.is_empty() || !seen.insert(item_id) {
                continue;
            }
            out.related.push(item);
            if out.related.len() >= 16 {
                break;
            }
        }
    }
}

// --- Odysee (LBRY) ---

fn epoch_secs_to_iso_date(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    // Howard Hinnant's civil_from_days algorithm (inverse of days_from_civil).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

fn value_as_u64(v: Option<&Value>) -> Option<u64> {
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

async fn odysee_rpc(
    method: &str,
    params: Value,
    api_base: &str,
    allow_private: bool,
) -> Result<Value, HttpError> {
    let url = format!("{api_base}?m={}", percent_encode(method));
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params
    });
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("accept".to_owned(), "application/json".to_owned()),
            ],
            body: RequestBody::Json(body),
            timeout_ms: TIMEOUT_MS,
            max_bytes: 3 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("Odysee API answered {}", res.status),
        ));
    }
    let data: Value =
        serde_json::from_slice(&res.body).map_err(|_| HttpError::new(502, "Odysee API error"))?;
    if let Some(err) = data.get("error").filter(|v| !v.is_null()) {
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Odysee API error");
        return Err(HttpError::new(502, msg));
    }
    Ok(data.get("result").cloned().unwrap_or(Value::Null))
}

fn odysee_claim_to_item(
    claim: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    site_origin: &str,
) -> Option<Value> {
    let claim = claim?;
    let claim_id = claim.get("claim_id").and_then(Value::as_str)?.trim();
    let name = claim.get("name").and_then(Value::as_str)?.trim();
    if claim_id.is_empty() || name.is_empty() {
        return None;
    }
    let val = claim.get("value");
    let ch = claim.get("signing_channel");
    let ch_name = truncate_chars(
        ch.and_then(|c| c.pointer("/value/title").or_else(|| c.get("name")))
            .and_then(Value::as_str)
            .unwrap_or("Odysee")
            .trim(),
        120,
    );
    let ch_handle = ch
        .and_then(|c| c.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let ch_id = ch
        .and_then(|c| c.get("claim_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let site = site_origin.trim_end_matches('/');
    let url = if !ch_handle.is_empty() && !ch_id.is_empty() {
        let ch_slug = format!("{ch_handle}:{ch_id}");
        format!(
            "{site}/{}/{}:{}",
            percent_encode(&ch_slug),
            percent_encode(name),
            claim_id
        )
    } else {
        format!("{site}/{}:{}", percent_encode(name), claim_id)
    };
    let creator_url = if !ch_handle.is_empty() && !ch_id.is_empty() {
        format!("{site}/{}:{ch_id}", percent_encode(ch_handle))
    } else {
        String::new()
    };
    let raw_thumb = val
        .and_then(|v| v.pointer("/thumbnail/url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let dur = value_as_u64(val.and_then(|v| {
        v.pointer("/video/duration")
            .or_else(|| v.pointer("/audio/duration"))
    }))
    .filter(|&d| d > 0);
    let rel_sec = value_as_u64(
        val.and_then(|v| v.get("release_time"))
            .or_else(|| claim.get("timestamp")),
    )
    .unwrap_or(0);
    let title = truncate_chars(
        val.and_then(|v| v.get("title"))
            .and_then(Value::as_str)
            .unwrap_or(name)
            .trim(),
        300,
    );
    let height = value_as_u64(val.and_then(|v| v.pointer("/video/height"))).filter(|&h| h > 0);
    let description = truncate_chars(
        val.and_then(|v| v.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
        280,
    );
    Some(json!({
        "id": format!("odysee:{claim_id}"),
        "source": "odysee",
        "kind": "video",
        "itemId": claim_id,
        "title": title,
        "description": description,
        "creatorId": if ch_id.is_empty() { String::new() } else { format!("odysee:{ch_id}") },
        "creatorName": ch_name,
        "creatorUrl": creator_url,
        "url": url,
        "thumbnail": if raw_thumb.is_empty() { String::new() } else { register_thumb(raw_thumb) },
        "duration": dur,
        "height": height,
        "publishedAt": rel_sec.saturating_mul(1000),
        "acquireId": acquire_id_for("odysee", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

pub fn odysee_url_to_lbry_uri(raw_url: &str) -> Option<String> {
    let u = Url::parse(raw_url).ok()?;
    let decoded = percent_decode(u.path());
    let path = decoded.trim_matches('/').replace(':', "#");
    if path.is_empty() {
        None
    } else {
        Some(format!("lbry://{path}"))
    }
}

pub async fn search_odysee(
    query: &str,
    limit: usize,
    search_base: &str,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    let url = format!(
        "{search_base}?s={}&size={}&from=0&claimType=file&mediaType=video",
        percent_encode(query),
        limit.clamp(1, 20)
    );
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("Odysee search answered {}", res.status),
        ));
    }
    let Ok(Value::Array(hits)) = serde_json::from_slice::<Value>(&res.body) else {
        return Ok(Vec::new());
    };
    let uris: Vec<String> = hits
        .iter()
        .filter_map(|h| {
            let name = h.get("name").and_then(Value::as_str)?;
            let cid = h.get("claimId").and_then(Value::as_str)?;
            if name.is_empty() || cid.is_empty() {
                return None;
            }
            Some(format!("lbry://{name}#{cid}"))
        })
        .collect();
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let resolved = odysee_rpc("resolve", json!({ "urls": uris }), api_base, allow_private).await?;
    let mut items = Vec::new();
    for uri in &uris {
        if let Some(item) =
            odysee_claim_to_item(resolved.get(uri), register_thumb, DEFAULT_ODYSEE_SITE)
        {
            items.push(item);
        }
    }
    Ok(items)
}

pub async fn search_odysee_creators(
    query: &str,
    limit: usize,
    search_base: &str,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    let url = format!(
        "{search_base}?s={}&size={}&from=0&claimType=channel",
        percent_encode(query),
        limit.clamp(1, 10)
    );
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 512 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("Odysee channel search answered {}", res.status),
        ));
    }
    let Ok(Value::Array(hits)) = serde_json::from_slice::<Value>(&res.body) else {
        return Ok(Vec::new());
    };
    let uris: Vec<String> = hits
        .iter()
        .filter_map(|h| {
            let name = h.get("name").and_then(Value::as_str)?;
            let cid = h.get("claimId").and_then(Value::as_str)?;
            if name.is_empty() || cid.is_empty() {
                return None;
            }
            Some(format!("lbry://{name}#{cid}"))
        })
        .collect();
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let resolved = odysee_rpc("resolve", json!({ "urls": uris }), api_base, allow_private).await?;
    let mut creators = Vec::new();
    let mut seen = HashSet::new();
    for uri in &uris {
        let Some(ch) = resolved.get(uri) else {
            continue;
        };
        let claim_id = ch
            .get("claim_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        if claim_id.is_empty() || !seen.insert(claim_id.to_owned()) {
            continue;
        }
        let handle = ch
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let val = ch.get("value");
        let display = val
            .and_then(|v| v.get("title"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| (!handle.is_empty()).then_some(handle.as_str()))
            .unwrap_or(claim_id);
        let raw_avatar = val
            .and_then(|v| v.pointer("/thumbnail/url"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let clean_handle = if handle.starts_with('@') || handle.is_empty() {
            handle.clone()
        } else {
            format!("@{handle}")
        };
        let url_seg = if handle.is_empty() {
            claim_id.to_owned()
        } else {
            format!("{}:{claim_id}", percent_encode(&handle))
        };
        creators.push(json!({
            "id": format!("odysee:{claim_id}"),
            "source": "odysee",
            "handle": clean_handle,
            "name": truncate_chars(display, 120),
            "url": format!("{}/{url_seg}", DEFAULT_ODYSEE_SITE.trim_end_matches('/')),
            "channelId": claim_id,
            "avatar": if raw_avatar.is_empty() { String::new() } else { register_thumb(raw_avatar) },
            "subscriberText": "",
            "verified": false,
            "followedAt": 0,
            "followed": false,
        }));
    }
    Ok(creators)
}

pub async fn resolve_odysee_creator(
    raw_url: &str,
    api_base: &str,
    site_origin: &str,
    allow_private: bool,
) -> Result<PlatformCreator, HttpError> {
    let lbry_uri = odysee_url_to_lbry_uri(raw_url)
        .ok_or_else(|| HttpError::new(400, "Invalid Odysee channel URL"))?;
    let resolved = odysee_rpc(
        "resolve",
        json!({ "urls": [lbry_uri] }),
        api_base,
        allow_private,
    )
    .await?;
    let first = resolved
        .as_object()
        .and_then(|m| m.values().next())
        .ok_or_else(|| HttpError::new(400, "Could not resolve Odysee channel"))?;
    let ch = if first.get("value_type").and_then(Value::as_str) == Some("channel") {
        first
    } else {
        first
            .get("signing_channel")
            .ok_or_else(|| HttpError::new(400, "Could not resolve Odysee channel"))?
    };
    let claim_id = ch
        .get("claim_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::new(400, "Could not resolve Odysee channel"))?;
    let handle = ch
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let val = ch.get("value");
    let display = val
        .and_then(|v| v.get("title"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| (!handle.is_empty()).then_some(handle.as_str()))
        .unwrap_or(claim_id);
    Ok(PlatformCreator {
        id: format!("odysee:{claim_id}"),
        source: "odysee".to_owned(),
        handle: handle.clone(),
        name: truncate_chars(display, 120),
        url: format!(
            "{}/{}:{claim_id}",
            site_origin.trim_end_matches('/'),
            percent_encode(&handle)
        ),
        channel_id: claim_id.to_owned(),
        avatar_url: val
            .and_then(|v| v.pointer("/thumbnail/url"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        banner_url: val
            .and_then(|v| v.pointer("/cover/url"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        description: truncate_chars(
            val.and_then(|v| v.get("description"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim(),
            2000,
        ),
        subscriber_text: String::new(),
    })
}

#[derive(Debug, Clone)]
pub struct ChannelItemsPage {
    pub items: Vec<Value>,
    pub next_cursor: Option<String>,
    pub total_items: Option<u64>,
}

pub async fn fetch_odysee_channel_page(
    channel_id: &str,
    page: usize,
    limit: usize,
    api_base: &str,
    site_origin: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<ChannelItemsPage, HttpError> {
    let page_num = page.max(1);
    let res = odysee_rpc(
        "claim_search",
        json!({
            "channel_ids": [channel_id],
            "claim_type": ["stream"],
            "stream_types": ["video"],
            "order_by": ["release_time"],
            "page_size": limit.clamp(1, 25),
            "page": page_num
        }),
        api_base,
        allow_private,
    )
    .await?;
    let list = res
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let total_pages = value_as_u64(res.get("total_pages")).unwrap_or(0) as usize;
    let total_items = value_as_u64(res.get("total_items")).filter(|&n| n > 0);
    let items: Vec<Value> = list
        .iter()
        .filter_map(|c| odysee_claim_to_item(Some(c), register_thumb, site_origin))
        .collect();
    let next_cursor = if page_num < total_pages && !items.is_empty() {
        Some((page_num + 1).to_string())
    } else {
        None
    };
    Ok(ChannelItemsPage {
        items,
        next_cursor,
        total_items,
    })
}

pub async fn fetch_odysee_channel_items(
    channel_id: &str,
    limit: usize,
    api_base: &str,
    site_origin: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    Ok(fetch_odysee_channel_page(
        channel_id,
        1,
        limit,
        api_base,
        site_origin,
        allow_private,
        register_thumb,
    )
    .await?
    .items)
}

pub async fn resolve_odysee_video(
    raw_url: &str,
    api_base: &str,
    site_origin: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<DirectVideoResolution, HttpError> {
    let lbry_uri = odysee_url_to_lbry_uri(raw_url)
        .ok_or_else(|| HttpError::new(400, "Invalid Odysee video URL"))?;
    let resolved = odysee_rpc(
        "resolve",
        json!({ "urls": [lbry_uri] }),
        api_base,
        allow_private,
    )
    .await?;
    let claim = resolved
        .as_object()
        .and_then(|m| m.values().next())
        .ok_or_else(|| HttpError::new(404, "Odysee video not found"))?;
    let claim_id = claim
        .get("claim_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::new(404, "Odysee video not found"))?;
    let name = claim
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::new(404, "Odysee video not found"))?;
    let val = claim.get("value");
    let ch = claim.get("signing_channel");
    let ch_id = ch
        .and_then(|c| c.get("claim_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let ch_handle = ch
        .and_then(|c| c.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let ch_name = truncate_chars(
        ch.and_then(|c| c.pointer("/value/title").or_else(|| c.get("name")))
            .and_then(Value::as_str)
            .unwrap_or("Odysee")
            .trim(),
        120,
    );
    let dur = value_as_u64(val.and_then(|v| {
        v.pointer("/video/duration")
            .or_else(|| v.pointer("/audio/duration"))
    }))
    .filter(|&d| d > 0);
    let rel_sec = value_as_u64(
        val.and_then(|v| v.get("release_time"))
            .or_else(|| claim.get("timestamp")),
    )
    .unwrap_or(0);
    let height = value_as_u64(val.and_then(|v| v.pointer("/video/height"))).unwrap_or(0) as u32;
    let size_bytes = value_as_u64(val.and_then(|v| v.pointer("/source/size"))).unwrap_or(0);
    let description = truncate_chars(
        val.and_then(|v| v.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
        8000,
    );
    let stream_url = format!(
        "https://player.odycdn.com/api/v3/streams/free/{}/{claim_id}/stream.mp4",
        percent_encode(name)
    );
    let related = if ch_id.is_empty() {
        Vec::new()
    } else {
        fetch_odysee_channel_items(
            &ch_id,
            10,
            api_base,
            site_origin,
            allow_private,
            register_thumb,
        )
        .await
        .unwrap_or_default()
    };

    Ok(DirectVideoResolution {
        id: format!("odysee:{claim_id}"),
        source: "odysee".to_owned(),
        title: truncate_chars(
            val.and_then(|v| v.get("title"))
                .and_then(Value::as_str)
                .unwrap_or(name)
                .trim(),
            300,
        ),
        chapters: extract_chapters_from_description(&description, dur.unwrap_or(0)),
        description,
        duration: dur,
        upload_date: if rel_sec > 0 {
            epoch_secs_to_iso_date(rel_sec)
        } else {
            String::new()
        },
        view_count: None,
        is_live: false,
        thumbnail_url: val
            .and_then(|v| v.pointer("/thumbnail/url"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        webpage_url: raw_url.to_owned(),
        creator: PlatformCreator {
            id: if ch_id.is_empty() {
                String::new()
            } else {
                format!("odysee:{ch_id}")
            },
            source: "odysee".to_owned(),
            name: ch_name,
            handle: ch_handle.clone(),
            url: if !ch_id.is_empty() && !ch_handle.is_empty() {
                format!(
                    "{}/{}:{ch_id}",
                    site_origin.trim_end_matches('/'),
                    percent_encode(&ch_handle)
                )
            } else {
                String::new()
            },
            channel_id: ch_id,
            avatar_url: ch
                .and_then(|c| c.pointer("/value/thumbnail/url"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned(),
            banner_url: String::new(),
            description: String::new(),
            subscriber_text: String::new(),
        },
        streams: vec![DirectStream {
            id: "direct".to_owned(),
            label: if height > 0 {
                format!("{height}p")
            } else {
                "Original MP4".to_owned()
            },
            height: if height > 0 { height } else { 720 },
            codec: "mp4".to_owned(),
            url: stream_url,
            filename: format!("{claim_id}.mp4"),
            size_bytes,
            hls: false,
        }],
        subtitles: Vec::new(),
        related,
    })
}

// --- PeerTube (Federated + SepiaSearch) ---

fn url_origin(u: &Url) -> String {
    let scheme = u.scheme();
    let host = u.host_str().unwrap_or("");
    match u.port() {
        Some(p) => format!("{scheme}://{host}:{p}"),
        None => format!("{scheme}://{host}"),
    }
}

fn url_host_with_port(u: &Url) -> String {
    let host = u.host_str().unwrap_or("");
    match u.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    }
}

pub(crate) fn parse_iso_ms(raw: &str) -> u64 {
    let s = raw.trim();
    if s.len() < 19 {
        return 0;
    }
    let (Ok(y), Ok(m), Ok(d), Ok(hh), Ok(mm), Ok(ss)) = (
        s.get(0..4).unwrap_or("").parse::<i64>(),
        s.get(5..7).unwrap_or("").parse::<i64>(),
        s.get(8..10).unwrap_or("").parse::<i64>(),
        s.get(11..13).unwrap_or("").parse::<i64>(),
        s.get(14..16).unwrap_or("").parse::<i64>(),
        s.get(17..19).unwrap_or("").parse::<i64>(),
    ) else {
        return 0;
    };
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 60 {
        return 0;
    }
    let y_adj = y - i64::from(m <= 2);
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400);
    let mp = m + if m > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hh * 3_600 + mm * 60 + ss;
    u64::try_from(secs).unwrap_or(0).saturating_mul(1000)
}

fn peertube_video_to_item(
    v: &Value,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    fallback_origin: &str,
) -> Option<Value> {
    let uuid = v
        .get("uuid")
        .or_else(|| v.get("shortUUID"))
        .and_then(Value::as_str)?
        .trim();
    let raw_url = v.get("url").and_then(Value::as_str)?.trim();
    if uuid.is_empty() || !(raw_url.starts_with("http://") || raw_url.starts_with("https://")) {
        return None;
    }
    let parsed_origin = Url::parse(raw_url)
        .ok()
        .map(|u| (url_origin(&u), url_host_with_port(&u)));
    let origin = parsed_origin
        .as_ref()
        .map(|(o, _)| o.as_str())
        .unwrap_or(fallback_origin);
    let fallback_host = parsed_origin
        .as_ref()
        .map(|(_, h)| h.as_str())
        .unwrap_or("");
    let ch = v.get("channel").or_else(|| v.get("account"));
    let ch_raw_name = ch
        .and_then(|c| c.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let ch_name = truncate_chars(
        ch.and_then(|c| c.get("displayName").or_else(|| c.get("name")))
            .and_then(Value::as_str)
            .unwrap_or("PeerTube")
            .trim(),
        120,
    );
    let ch_url = ch
        .and_then(|c| c.get("url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if !origin.is_empty() && !ch_raw_name.is_empty() {
                format!("{origin}/c/{ch_raw_name}")
            } else {
                String::new()
            }
        });
    let ch_host = ch
        .and_then(|c| c.get("host"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_host);
    let thumb_raw = v
        .get("thumbnailUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            let p = v
                .get("thumbnailPath")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if !origin.is_empty() && !p.is_empty() {
                format!("{origin}{p}")
            } else {
                String::new()
            }
        });
    let pub_ms = v
        .get("publishedAt")
        .and_then(Value::as_str)
        .map(parse_iso_ms)
        .unwrap_or(0);
    let dur = value_as_u64(v.get("duration")).filter(|&d| d > 0);
    let host_tag = if ch_host.is_empty() {
        let h = sha256_hex(origin);
        h[..8].to_owned()
    } else {
        ch_host.to_owned()
    };
    let view_count = value_as_u64(v.get("views"));
    let like_count = value_as_u64(v.get("likes"));
    let is_live = v.get("isLive").and_then(Value::as_bool).unwrap_or(false);
    let description = truncate_chars(
        v.get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
        280,
    );
    Some(json!({
        "id": format!("peertube:{host_tag}:{uuid}"),
        "source": "peertube",
        "kind": "video",
        "itemId": uuid,
        "title": truncate_chars(v.get("name").and_then(Value::as_str).unwrap_or(uuid).trim(), 300),
        "description": description,
        "creatorId": if !ch_host.is_empty() && !ch_raw_name.is_empty() { format!("peertube:{ch_host}/{ch_raw_name}") } else { String::new() },
        "creatorName": ch_name,
        "creatorUrl": ch_url,
        "url": raw_url,
        "thumbnail": if thumb_raw.is_empty() { String::new() } else { register_thumb(&thumb_raw) },
        "duration": dur,
        "publishedAt": pub_ms,
        "viewCount": view_count,
        "likeCount": like_count,
        "isLive": is_live,
        "acquireId": acquire_id_for("peertube", raw_url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

pub async fn search_peertube(
    query: &str,
    limit: usize,
    search_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    let url = format!(
        "{search_base}?search={}&count={}&sort=-match",
        percent_encode(query),
        limit.clamp(1, 20)
    );
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("PeerTube search answered {}", res.status),
        ));
    }
    let data: Value = serde_json::from_slice(&res.body).unwrap_or(Value::Null);
    let rows = data
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    Ok(rows
        .iter()
        .filter_map(|v| peertube_video_to_item(v, register_thumb, ""))
        .collect())
}

pub async fn search_peertube_creators(
    query: &str,
    limit: usize,
    search_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    let url = format!(
        "{search_base}?search={}&count={}&sort=-match",
        percent_encode(query),
        limit.clamp(1, 10)
    );
    let res = http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("PeerTube channel search answered {}", res.status),
        ));
    }
    let data: Value = serde_json::from_slice(&res.body).unwrap_or(Value::Null);
    let rows = data
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut creators = Vec::new();
    let mut seen = HashSet::new();
    for ch in rows {
        let name_slug = ch.get("name").and_then(Value::as_str).unwrap_or("").trim();
        let host = ch
            .get("host")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let ch_url = ch.get("url").and_then(Value::as_str).unwrap_or("").trim();
        if name_slug.is_empty() || host.is_empty() || ch_url.is_empty() {
            continue;
        }
        let cid = format!("{host}/{name_slug}");
        if !seen.insert(cid.to_ascii_lowercase()) {
            continue;
        }
        let display = ch
            .get("displayName")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(name_slug);
        let raw_avatar = ch
            .pointer("/avatar/url")
            .or_else(|| ch.pointer("/avatars/0/url"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let followers = ch
            .get("followersCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let subscriber_text = if followers > 0 {
            format!("{followers} followers")
        } else {
            String::new()
        };
        creators.push(json!({
            "id": format!("peertube:{cid}"),
            "source": "peertube",
            "handle": format!("@{name_slug}@{host}"),
            "name": truncate_chars(display, 120),
            "url": ch_url,
            "channelId": cid,
            "avatar": if raw_avatar.is_empty() { String::new() } else { register_thumb(raw_avatar) },
            "subscriberText": subscriber_text,
            "verified": false,
            "followedAt": 0,
            "followed": false,
        }));
    }
    Ok(creators)
}

pub fn parse_peertube_channel_path(path: &str) -> Option<(&'static str, String)> {
    let mut segs = path.split('/').filter(|s| !s.is_empty());
    let first = segs.next()?.to_ascii_lowercase();
    let slug = segs.next()?;
    if slug.is_empty() {
        return None;
    }
    match first.as_str() {
        "c" | "video-channels" => Some(("video-channels", slug.to_owned())),
        "a" | "accounts" => Some(("accounts", slug.to_owned())),
        _ => None,
    }
}

pub fn parse_peertube_video_path(path: &str) -> Option<String> {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segs.as_slice() {
        [first, id, ..] if first.eq_ignore_ascii_case("w") && !id.is_empty() => {
            Some((*id).to_owned())
        }
        [first, second, id, ..]
            if first.eq_ignore_ascii_case("videos")
                && (second.eq_ignore_ascii_case("watch")
                    || second.eq_ignore_ascii_case("embed"))
                && !id.is_empty() =>
        {
            Some((*id).to_owned())
        }
        _ => None,
    }
}

pub async fn resolve_peertube_creator(
    raw_url: &str,
    allow_private: bool,
) -> Result<PlatformCreator, HttpError> {
    let u = Url::parse(raw_url).map_err(|_| {
        HttpError::new(
            400,
            "Use a PeerTube channel link like https://instance.example/c/<channel>",
        )
    })?;
    let origin = url_origin(&u);
    let host = url_host_with_port(&u);
    let (kind, slug) = parse_peertube_channel_path(u.path()).ok_or_else(|| {
        HttpError::new(
            400,
            "Use a PeerTube channel link like https://instance.example/c/<channel>",
        )
    })?;
    let api_url = format!("{origin}/api/v1/{kind}/{}", percent_encode(&slug));
    let res = http_fetch_bytes(
        &api_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("PeerTube instance answered {}", res.status),
        ));
    }
    let data: Value = serde_json::from_slice(&res.body)
        .map_err(|_| HttpError::new(404, "PeerTube channel not found"))?;
    let name_slug = data
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::new(404, "PeerTube channel not found"))?;
    let avatar_path = data
        .pointer("/avatars/0/path")
        .or_else(|| data.pointer("/avatar/path"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let banner_path = data
        .pointer("/banners/0/path")
        .and_then(Value::as_str)
        .unwrap_or("");
    let followers = value_as_u64(data.get("followersCount")).unwrap_or(0);
    let short_kind = if kind == "accounts" { "a" } else { "c" };
    Ok(PlatformCreator {
        id: format!("peertube:{host}/{name_slug}"),
        source: "peertube".to_owned(),
        handle: name_slug.to_owned(),
        name: truncate_chars(
            data.get("displayName")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(name_slug)
                .trim(),
            120,
        ),
        url: data
            .get("url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{origin}/{short_kind}/{name_slug}")),
        channel_id: format!("{host}/{kind}/{name_slug}"),
        avatar_url: if avatar_path.is_empty() {
            String::new()
        } else {
            format!("{origin}{avatar_path}")
        },
        banner_url: if banner_path.is_empty() {
            String::new()
        } else {
            format!("{origin}{banner_path}")
        },
        description: truncate_chars(
            data.get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim(),
            2000,
        ),
        subscriber_text: if followers > 0 {
            format!("{followers} followers")
        } else {
            String::new()
        },
    })
}

pub async fn fetch_peertube_channel_page(
    creator_url: &str,
    channel_id: &str,
    handle: &str,
    start: usize,
    limit: usize,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<ChannelItemsPage, HttpError> {
    let u =
        Url::parse(creator_url).map_err(|_| HttpError::new(400, "Invalid PeerTube channel URL"))?;
    let origin = url_origin(&u);
    let parts: Vec<&str> = channel_id.split('/').collect();
    let kind = if parts.len() >= 3 {
        parts[1]
    } else {
        "video-channels"
    };
    let slug = if parts.len() >= 3 {
        parts[2..].join("/")
    } else if !handle.is_empty() {
        handle.to_owned()
    } else {
        u.path()
            .split('/')
            .rfind(|s| !s.is_empty())
            .unwrap_or("")
            .to_owned()
    };
    let page_count = limit.clamp(1, 25);
    let api_url = format!(
        "{origin}/api/v1/{kind}/{}/videos?start={start}&count={page_count}&sort=-publishedAt",
        percent_encode(&slug),
    );
    let res = http_fetch_bytes(
        &api_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("PeerTube channel feed answered {}", res.status),
        ));
    }
    let data: Value = serde_json::from_slice(&res.body).unwrap_or(Value::Null);
    let total_items = value_as_u64(data.get("total")).filter(|&n| n > 0);
    let rows = data
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let items: Vec<Value> = rows
        .iter()
        .filter_map(|v| peertube_video_to_item(v, register_thumb, &origin))
        .collect();
    let next_start = start.saturating_add(items.len());
    let next_cursor = if !items.is_empty() && total_items.is_some_and(|t| (next_start as u64) < t) {
        Some(next_start.to_string())
    } else {
        None
    };
    Ok(ChannelItemsPage {
        items,
        next_cursor,
        total_items,
    })
}

pub async fn fetch_peertube_channel_items(
    creator_url: &str,
    channel_id: &str,
    handle: &str,
    limit: usize,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<Vec<Value>, HttpError> {
    Ok(fetch_peertube_channel_page(
        creator_url,
        channel_id,
        handle,
        0,
        limit,
        allow_private,
        register_thumb,
    )
    .await?
    .items)
}

pub async fn resolve_peertube_video(
    raw_url: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<DirectVideoResolution, HttpError> {
    let u = Url::parse(raw_url).map_err(|_| HttpError::new(400, "Invalid PeerTube video URL"))?;
    let origin = url_origin(&u);
    let host = url_host_with_port(&u);
    let video_id = parse_peertube_video_path(u.path())
        .ok_or_else(|| HttpError::new(400, "Invalid PeerTube video URL"))?;
    let api_url = format!("{origin}/api/v1/videos/{}", percent_encode(&video_id));
    let res = http_fetch_bytes(
        &api_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("PeerTube video answered {}", res.status),
        ));
    }
    let v: Value = serde_json::from_slice(&res.body)
        .map_err(|_| HttpError::new(404, "PeerTube video not found"))?;
    let uuid = v
        .get("uuid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::new(404, "PeerTube video not found"))?;

    let mut all_files: Vec<&Value> = Vec::new();
    if let Some(files) = v.get("files").and_then(Value::as_array) {
        all_files.extend(files.iter());
    }
    if let Some(playlists) = v.get("streamingPlaylists").and_then(Value::as_array) {
        for p in playlists {
            if let Some(files) = p.get("files").and_then(Value::as_array) {
                all_files.extend(files.iter());
            }
        }
    }

    let mut seen_res = HashSet::new();
    let mut streams = Vec::new();
    for f in all_files {
        let file_url = f
            .get("fileDownloadUrl")
            .or_else(|| f.get("fileUrl"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !(file_url.starts_with("http://") || file_url.starts_with("https://")) {
            continue;
        }
        let height = value_as_u64(f.pointer("/resolution/id")).unwrap_or(0) as u32;
        let dedup_key = if height > 0 {
            height.to_string()
        } else {
            file_url.to_owned()
        };
        if !seen_res.insert(dedup_key) {
            continue;
        }
        let label = f
            .pointer("/resolution/label")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if height > 0 {
                    format!("{height}p")
                } else {
                    "Video".to_owned()
                }
            });
        streams.push(DirectStream {
            id: if height > 0 {
                format!("{height}p")
            } else {
                format!("f{}", streams.len())
            },
            label,
            height,
            codec: "mp4".to_owned(),
            url: file_url.to_owned(),
            filename: format!("{uuid}.mp4"),
            size_bytes: value_as_u64(f.get("size")).unwrap_or(0),
            hls: false,
        });
    }
    streams.sort_by_key(|b| std::cmp::Reverse(b.height));

    let ch = v.get("channel").or_else(|| v.get("account"));
    let ch_raw_name = ch
        .and_then(|c| c.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let av_path = ch
        .and_then(|c| {
            c.pointer("/avatars/0/path")
                .or_else(|| c.pointer("/avatar/path"))
        })
        .and_then(Value::as_str)
        .unwrap_or("");
    let ch_url = ch
        .and_then(|c| c.get("url"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if ch_raw_name.is_empty() {
                String::new()
            } else {
                format!("{origin}/c/{ch_raw_name}")
            }
        });
    let ch_id = if ch_raw_name.is_empty() {
        String::new()
    } else {
        format!("{host}/video-channels/{ch_raw_name}")
    };
    let dur = value_as_u64(v.get("duration")).filter(|&d| d > 0);
    let description = truncate_chars(
        v.get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
        8000,
    );
    let related = if ch_url.is_empty() {
        Vec::new()
    } else {
        fetch_peertube_channel_items(
            &ch_url,
            &ch_id,
            ch_raw_name,
            10,
            allow_private,
            register_thumb,
        )
        .await
        .unwrap_or_default()
    };

    Ok(DirectVideoResolution {
        id: format!("peertube:{host}:{uuid}"),
        source: "peertube".to_owned(),
        title: truncate_chars(
            v.get("name").and_then(Value::as_str).unwrap_or(uuid).trim(),
            300,
        ),
        chapters: extract_chapters_from_description(&description, dur.unwrap_or(0)),
        description,
        duration: dur,
        upload_date: v
            .get("publishedAt")
            .and_then(Value::as_str)
            .map(|s| s.chars().take(10).collect())
            .unwrap_or_default(),
        view_count: value_as_u64(v.get("views")),
        is_live: v.get("isLive").and_then(Value::as_bool).unwrap_or(false),
        thumbnail_url: v
            .get("thumbnailPath")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|p| format!("{origin}{p}"))
            .unwrap_or_default(),
        webpage_url: v
            .get("url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(raw_url)
            .to_owned(),
        creator: PlatformCreator {
            id: if ch_raw_name.is_empty() {
                String::new()
            } else {
                format!("peertube:{host}/{ch_raw_name}")
            },
            source: "peertube".to_owned(),
            name: truncate_chars(
                ch.and_then(|c| c.get("displayName").or_else(|| c.get("name")))
                    .and_then(Value::as_str)
                    .unwrap_or("PeerTube")
                    .trim(),
                120,
            ),
            handle: ch_raw_name.to_owned(),
            url: ch_url,
            channel_id: ch_id,
            avatar_url: if av_path.is_empty() {
                String::new()
            } else {
                format!("{origin}{av_path}")
            },
            banner_url: String::new(),
            description: String::new(),
            subscriber_text: String::new(),
        },
        streams,
        subtitles: Vec::new(),
        related,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_youtube_video_ids_from_all_url_shapes() {
        assert_eq!(
            extract_youtube_video_id("dQw4w9WgXcQ").as_deref(),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42").as_deref(),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(
            extract_youtube_video_id("https://youtu.be/dQw4w9WgXcQ?si=xyz").as_deref(),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/shorts/dQw4w9WgXcQ").as_deref(),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/embed/dQw4w9WgXcQ").as_deref(),
            Some("dQw4w9WgXcQ")
        );
        assert_eq!(extract_youtube_video_id("https://example.com/foo"), None);
    }

    #[test]
    fn extracts_chapters_from_description() {
        let desc = "Check out the video!\n0:00 Intro\n[02:15] - Deep Dive\n1:05:30 — Outro\n";
        let chapters = extract_chapters_from_description(desc, 4200);
        assert_eq!(chapters.len(), 3);
        assert_eq!(chapters[0].title, "Intro");
        assert_eq!(chapters[0].start_sec, 0.0);
        assert_eq!(chapters[0].end_sec, Some(135.0));
        assert_eq!(chapters[1].title, "Deep Dive");
        assert_eq!(chapters[1].start_sec, 135.0);
        assert_eq!(chapters[1].end_sec, Some(3930.0));
        assert_eq!(chapters[2].title, "Outro");
        assert_eq!(chapters[2].start_sec, 3930.0);
        assert_eq!(chapters[2].end_sec, Some(4200.0));

        // Single timestamp is not treated as chapters
        assert!(extract_chapters_from_description("0:00 Only one", 60).is_empty());
    }

    #[test]
    fn parses_youtube_next_compact_and_lockup_renderers() {
        let payload = json!({
            "contents": {
                "twoColumnWatchNextResults": {
                    "results": {
                        "results": {
                            "contents": [{
                                "videoSecondaryInfoRenderer": {
                                    "owner": {
                                        "videoOwnerRenderer": {
                                            "thumbnail": { "thumbnails": [{ "url": "https://img/av.jpg" }] },
                                            "subscriberCountText": { "simpleText": "1.2M subscribers" }
                                        }
                                    }
                                }
                            }]
                        }
                    },
                    "secondaryResults": {
                        "secondaryResults": {
                            "results": [
                                {
                                    "compactVideoRenderer": {
                                        "videoId": "aaaaaaaaaaa",
                                        "title": { "simpleText": "Compact Video" },
                                        "longBylineText": {
                                            "runs": [{
                                                "text": "Creator A",
                                                "navigationEndpoint": {
                                                    "browseEndpoint": { "browseId": "UC1234567890123456789012" }
                                                }
                                            }]
                                        },
                                        "lengthText": { "simpleText": "12:34" }
                                    }
                                },
                                {
                                    "lockupViewModel": {
                                        "contentType": "LOCKUP_CONTENT_TYPE_VIDEO",
                                        "contentId": "bbbbbbbbbbb",
                                        "metadata": {
                                            "lockupMetadataViewModel": {
                                                "title": { "content": "Lockup Video" },
                                                "metadata": {
                                                    "contentMetadataViewModel": {
                                                        "metadataRows": [{
                                                            "metadataParts": [{ "text": { "content": "Creator B" } }]
                                                        }]
                                                    }
                                                }
                                            }
                                        },
                                        "contentImage": {
                                            "thumbnailViewModel": {
                                                "image": { "sources": [{ "url": "https://img/b.jpg" }] },
                                                "overlays": [{
                                                    "thumbnailOverlayBadgeViewModel": {
                                                        "thumbnailBadges": [{
                                                            "thumbnailBadgeViewModel": { "text": "04:20" }
                                                        }]
                                                    }
                                                }]
                                            }
                                        }
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        });
        let mut out = YoutubeNextMeta::default();
        parse_youtube_next_json(
            &payload,
            "self1234567",
            &|u| format!("/thumb/{}", u.len()),
            &mut out,
        );
        assert_eq!(out.avatar_url, "https://img/av.jpg");
        assert_eq!(out.subscriber_text, "1.2M subscribers");
        assert_eq!(out.related.len(), 2);
        assert_eq!(out.related[0]["id"], "youtube:aaaaaaaaaaa");
        assert_eq!(out.related[0]["title"], "Compact Video");
        assert_eq!(out.related[0]["duration"], 754);
        assert_eq!(out.related[1]["id"], "youtube:bbbbbbbbbbb");
        assert_eq!(out.related[1]["title"], "Lockup Video");
        assert_eq!(out.related[1]["creatorName"], "Creator B");
        assert_eq!(out.related[1]["duration"], 260);
    }

    #[test]
    fn odysee_lbry_uri_and_date_conversion() {
        assert_eq!(
            odysee_url_to_lbry_uri("https://odysee.com/@veritasium:f/some-video:3").as_deref(),
            Some("lbry://@veritasium#f/some-video#3")
        );
        assert_eq!(epoch_secs_to_iso_date(1_700_000_000), "2023-11-14");
    }

    #[tokio::test]
    async fn youtube_innertube_falls_back_to_ios_reuses_visitor_and_caches() {
        use std::sync::Arc;

        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        struct CallRecord {
            client: String,
            header_visitor: Option<String>,
            body_visitor: Option<String>,
        }
        let calls: Arc<Mutex<Vec<CallRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let calls_srv = Arc::clone(&calls);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls_conn = Arc::clone(&calls_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let calls_req = Arc::clone(&calls_conn);
                        async move {
                            let visitor_hdr = req
                                .headers()
                                .get("x-goog-visitor-id")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let body_bytes = req
                                .into_body()
                                .collect()
                                .await
                                .map(|b| b.to_bytes())
                                .unwrap_or_default();
                            let parsed: Value =
                                serde_json::from_slice(&body_bytes).unwrap_or_default();
                            let client_name = parsed
                                .pointer("/context/client/clientName")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let visitor_body = parsed
                                .pointer("/context/client/visitorData")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            calls_req.lock().expect("lock").push(CallRecord {
                                client: client_name.clone(),
                                header_visitor: visitor_hdr,
                                body_visitor: visitor_body,
                            });
                            let resp_json = if client_name == "ANDROID" {
                                json!({
                                    "responseContext": { "visitorData": "CgtdemoVisitor1" },
                                    "playabilityStatus": {
                                        "status": "LOGIN_REQUIRED",
                                        "reason": "Sign in to confirm you're not a bot"
                                    }
                                })
                            } else {
                                json!({
                                    "responseContext": { "visitorData": "CgtdemoVisitor1" },
                                    "playabilityStatus": { "status": "OK" },
                                    "videoDetails": { "videoId": "vidA1234567", "title": "IOS Fallback" },
                                    "streamingData": {
                                        "formats": [{
                                            "itag": 18,
                                            "url": "https://cdn.example/video.mp4"
                                        }]
                                    }
                                })
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(resp_json.to_string())))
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

        let first = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player("vidA1234567", &base, true),
        )
        .await
        .expect("first timeout")
        .expect("ios fallback should succeed");
        assert_eq!(first["_ytUserAgent"], YT_IOS_UA);

        {
            let recorded = calls.lock().expect("lock");
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[0].client, "ANDROID");
            assert_eq!(recorded[1].client, "IOS");
            assert_eq!(
                recorded[1].header_visitor.as_deref(),
                Some("CgtdemoVisitor1")
            );
            assert_eq!(recorded[1].body_visitor.as_deref(), Some("CgtdemoVisitor1"));
        }

        // Second call within TTL uses cache (no new HTTP requests).
        let cached = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player("vidA1234567", &base, true),
        )
        .await
        .expect("cached timeout")
        .expect("cached player");
        assert_eq!(cached["_ytUserAgent"], YT_IOS_UA);
        assert_eq!(calls.lock().expect("lock").len(), 2);

        // force_refresh bypasses the cache and sends cached visitorData on ANDROID too.
        let refreshed = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_with_opts(
                "vidA1234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: true,
                    require_streams: true,
                    prefer_seekable: false,
                },
            ),
        )
        .await
        .expect("refresh timeout")
        .expect("refreshed player");
        assert_eq!(refreshed["_ytUserAgent"], YT_IOS_UA);
        {
            let recorded = calls.lock().expect("lock");
            assert_eq!(recorded.len(), 4);
            assert_eq!(recorded[2].client, "ANDROID");
            assert_eq!(
                recorded[2].header_visitor.as_deref(),
                Some("CgtdemoVisitor1")
            );
            assert_eq!(recorded[2].body_visitor.as_deref(), Some("CgtdemoVisitor1"));
        }

        srv.abort();
    }

    #[tokio::test]
    async fn youtube_innertube_prefer_seekable_seeds_visitor_and_uses_visionos() {
        use std::sync::Arc;

        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        struct ReqRecord {
            path: String,
            query: String,
            client: String,
            client_version: String,
            client_screen: Option<String>,
            platform: Option<String>,
            os_version: Option<String>,
            cpn: Option<String>,
            api_format_hdr: Option<String>,
            client_id_hdr: Option<String>,
            visitor_body: Option<String>,
        }
        let calls: Arc<Mutex<Vec<ReqRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let calls_srv = Arc::clone(&calls);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls_conn = Arc::clone(&calls_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let calls_req = Arc::clone(&calls_conn);
                        async move {
                            let path = req.uri().path().to_owned();
                            let query = req.uri().query().unwrap_or("").to_owned();
                            let api_format_hdr = req
                                .headers()
                                .get("x-goog-api-format-version")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let client_id_hdr = req
                                .headers()
                                .get("x-youtube-client-name")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let body_bytes = req
                                .into_body()
                                .collect()
                                .await
                                .map(|b| b.to_bytes())
                                .unwrap_or_default();
                            let parsed: Value =
                                serde_json::from_slice(&body_bytes).unwrap_or_default();
                            let client = parsed
                                .pointer("/context/client/clientName")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let client_version = parsed
                                .pointer("/context/client/clientVersion")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let client_screen = parsed
                                .pointer("/context/client/clientScreen")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let platform = parsed
                                .pointer("/context/client/platform")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let os_version = parsed
                                .pointer("/context/client/osVersion")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let cpn = parsed.get("cpn").and_then(Value::as_str).map(str::to_owned);
                            let visitor_body = parsed
                                .pointer("/context/client/visitorData")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            calls_req.lock().expect("lock").push(ReqRecord {
                                path: path.clone(),
                                query: query.clone(),
                                client: client.clone(),
                                client_version,
                                client_screen,
                                platform,
                                os_version,
                                cpn: cpn.clone(),
                                api_format_hdr: api_format_hdr.clone(),
                                client_id_hdr,
                                visitor_body: visitor_body.clone(),
                            });
                            let resp_json = if path == "/youtubei/v1/visitor_id" {
                                json!({
                                    "responseContext": { "visitorData": "CgtvisionSeed99" }
                                })
                            } else if client == "VISIONOS"
                                && api_format_hdr.as_deref() == Some("2")
                                && visitor_body.as_deref() == Some("CgtvisionSeed99")
                                && cpn.as_deref().is_some_and(|c| c.len() == 16)
                            {
                                json!({
                                    "responseContext": { "visitorData": "CgtvisionSeed99" },
                                    "playabilityStatus": { "status": "OK" },
                                    "videoDetails": { "videoId": "vidV1234567", "title": "VisionOS Seekable" },
                                    "streamingData": {
                                        "adaptiveFormats": [{
                                            "itag": 248,
                                            "url": "https://rr1.googlevideo.com/videoplayback?itag=248"
                                        }]
                                    }
                                })
                            } else {
                                json!({
                                    "playabilityStatus": {
                                        "status": "LOGIN_REQUIRED",
                                        "reason": "Sign in to confirm you're not a bot"
                                    }
                                })
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(resp_json.to_string())))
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

        let data = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_with_opts(
                "vidV1234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: false,
                    require_streams: true,
                    prefer_seekable: true,
                },
            ),
        )
        .await
        .expect("visionos timeout")
        .expect("visionos should succeed");
        assert_eq!(data["_ytUserAgent"], YT_VISIONOS_UA);
        let cpn = data["_ytCpn"].as_str().expect("visionos cpn");
        assert_eq!(cpn.len(), 16);
        assert_eq!(
            data.pointer("/streamingData/adaptiveFormats/0/url")
                .and_then(Value::as_str),
            Some(format!("https://rr1.googlevideo.com/videoplayback?itag=248&cpn={cpn}").as_str())
        );
        assert_eq!(
            visionos_player_base(DEFAULT_YT_API_BASE),
            YT_VISIONOS_GAPIS_BASE
        );

        let recorded = calls.lock().expect("lock");
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].path, "/youtubei/v1/visitor_id");
        assert_eq!(recorded[0].client, "VISIONOS");
        assert_eq!(recorded[0].client_version, "1.04");
        assert_eq!(recorded[0].client_screen.as_deref(), Some("WATCH"));
        assert_eq!(recorded[0].platform.as_deref(), Some("MOBILE"));
        assert_eq!(recorded[0].os_version.as_deref(), Some("26.6.0.23O770"));
        assert_eq!(recorded[0].api_format_hdr.as_deref(), Some("2"));
        assert_eq!(recorded[0].client_id_hdr, None);
        assert_eq!(recorded[1].path, "/youtubei/v1/player");
        assert!(recorded[1].query.contains("prettyPrint=false"));
        let t_val = recorded[1]
            .query
            .split('&')
            .find_map(|pair| pair.strip_prefix("t="))
            .expect("missing t query param");
        assert_eq!(t_val.len(), 12);
        assert!(
            t_val
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
        assert!(recorded[1].query.contains("&id=vidV1234567"));
        assert_eq!(recorded[1].client, "VISIONOS");
        assert_eq!(recorded[1].client_version, "1.04");
        assert_eq!(recorded[1].client_screen.as_deref(), Some("WATCH"));
        assert_eq!(recorded[1].platform.as_deref(), Some("MOBILE"));
        assert_eq!(recorded[1].os_version.as_deref(), Some("26.6.0.23O770"));
        assert_eq!(recorded[1].api_format_hdr.as_deref(), Some("2"));
        assert_eq!(recorded[1].client_id_hdr, None);
        assert_eq!(recorded[1].visitor_body.as_deref(), Some("CgtvisionSeed99"));
        assert_eq!(recorded[1].cpn.as_deref(), Some(cpn));

        // CPN injection must be restricted to YouTube playback hosts and idempotent.
        assert_eq!(
            append_cpn_to_url("https://cdn.example/videoplayback?itag=248", cpn),
            "https://cdn.example/videoplayback?itag=248"
        );
        assert_eq!(
            append_cpn_to_url("http://127.0.0.1:8080/yt-360.mp4", cpn),
            "http://127.0.0.1:8080/yt-360.mp4"
        );
        assert_eq!(
            append_cpn_to_url(
                "https://rr1.googlevideo.com/videoplayback?itag=248&cpn=existing",
                cpn
            ),
            "https://rr1.googlevideo.com/videoplayback?itag=248&cpn=existing"
        );

        // Audio path requires an audio/* adaptive stream playable by the caller (or HTTP(S) HLS);
        // video-only responses and WebM-only replies for non-WebM callers must fall through.
        let hls_only = json!({
            "streamingData": {
                "adaptiveFormats": [],
                "hlsManifestUrl": "https://manifest.googlevideo.com/api/manifest/hls_variant/id/vidV1234567/file/index.m3u8"
            }
        });
        assert!(!has_playable_youtube_url(
            &hls_only,
            YoutubeStreamRequirement::DirectAny
        ));
        assert!(has_playable_youtube_url(
            &hls_only,
            YoutubeStreamRequirement::AudioAnyOrHls
        ));
        assert!(has_playable_youtube_url(
            &hls_only,
            YoutubeStreamRequirement::AudioNoWebmOrHls
        ));
        let video_only = json!({
            "streamingData": {
                "adaptiveFormats": [{
                    "itag": 248,
                    "mimeType": "video/webm; codecs=\"vp9\"",
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=248"
                }]
            }
        });
        assert!(has_playable_youtube_url(
            &video_only,
            YoutubeStreamRequirement::DirectAny
        ));
        assert!(!has_playable_youtube_url(
            &video_only,
            YoutubeStreamRequirement::AudioAnyOrHls
        ));
        assert!(!has_playable_youtube_url(
            &video_only,
            YoutubeStreamRequirement::AudioNoWebmOrHls
        ));
        let webm_audio_only = json!({
            "streamingData": {
                "adaptiveFormats": [{
                    "itag": 251,
                    "mimeType": "audio/webm; codecs=\"opus\"",
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=251"
                }]
            }
        });
        assert!(has_playable_youtube_url(
            &webm_audio_only,
            YoutubeStreamRequirement::AudioAnyOrHls
        ));
        assert!(!has_playable_youtube_url(
            &webm_audio_only,
            YoutubeStreamRequirement::AudioNoWebmOrHls
        ));
        let aac_audio = json!({
            "streamingData": {
                "adaptiveFormats": [{
                    "itag": 140,
                    "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
                    "url": "https://rr1.googlevideo.com/videoplayback?itag=140"
                }]
            }
        });
        assert!(has_playable_youtube_url(
            &aac_audio,
            YoutubeStreamRequirement::AudioNoWebmOrHls
        ));

        srv.abort();
    }

    #[tokio::test]
    async fn youtube_innertube_failed_retry_restores_cached_visitor_and_first_error() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        let accept_fresh = Arc::new(AtomicBool::new(false));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let accept_srv = Arc::clone(&accept_fresh);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let accept_conn = Arc::clone(&accept_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let accept_req = Arc::clone(&accept_conn);
                        async move {
                            let path = req.uri().path().to_owned();
                            let visitor_hdr = req
                                .headers()
                                .get("x-goog-visitor-id")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let body_bytes = req
                                .into_body()
                                .collect()
                                .await
                                .map(|b| b.to_bytes())
                                .unwrap_or_default();
                            let parsed: Value =
                                serde_json::from_slice(&body_bytes).unwrap_or_default();
                            let visitor = visitor_hdr.or_else(|| {
                                parsed
                                    .pointer("/context/client/visitorData")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned)
                            });
                            let resp_json = if path == "/youtubei/v1/visitor_id" {
                                let v = if accept_req.load(Ordering::SeqCst) {
                                    "CgtfreshGood3"
                                } else {
                                    "CgtfreshBad2"
                                };
                                json!({ "responseContext": { "visitorData": v } })
                            } else if visitor.as_deref() == Some("CgtcachedGood1") {
                                json!({
                                    "playabilityStatus": {
                                        "status": "LOGIN_REQUIRED",
                                        "reason": "Initial bot gate"
                                    }
                                })
                            } else if visitor.as_deref() == Some("CgtfreshGood3")
                                && accept_req.load(Ordering::SeqCst)
                            {
                                json!({
                                    "responseContext": { "visitorData": "CgtfreshGood3" },
                                    "playabilityStatus": { "status": "OK" },
                                    "videoDetails": { "videoId": "vidR1234567", "title": "Recovered" },
                                    "streamingData": {
                                        "adaptiveFormats": [{
                                            "itag": 248,
                                            "url": "https://rr1.googlevideo.com/videoplayback?itag=248"
                                        }]
                                    }
                                })
                            } else {
                                json!({
                                    "playabilityStatus": {
                                        "status": "UNPLAYABLE",
                                        "reason": "Retry failure"
                                    }
                                })
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(resp_json.to_string())))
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

        store_yt_visitor(&base, "CgtcachedGood1");

        // Retry with CgtfreshBad2 fails -> cached visitor and first error are both restored.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_with_opts(
                "vidR1234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: true,
                    require_streams: true,
                    prefer_seekable: true,
                },
            ),
        )
        .await
        .expect("retry fail timeout")
        .expect_err("retry should fail");
        assert!(
            err.message().contains("Initial bot gate"),
            "expected first error, got: {}",
            err.message()
        );
        assert_eq!(load_yt_visitor(&base), "CgtcachedGood1");

        // Once retry with CgtfreshGood3 succeeds, the fresh visitor is persisted.
        accept_fresh.store(true, Ordering::SeqCst);
        let ok = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_with_opts(
                "vidR1234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: true,
                    require_streams: true,
                    prefer_seekable: true,
                },
            ),
        )
        .await
        .expect("retry ok timeout")
        .expect("retry should succeed");
        assert_eq!(ok["_ytUserAgent"], YT_VISIONOS_UA);
        assert_eq!(load_yt_visitor(&base), "CgtfreshGood3");

        srv.abort();
    }

    #[tokio::test]
    async fn youtube_audio_ladder_preserves_415_across_403_and_visitor_retry() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        let visitor_hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let base = format!("http://127.0.0.1:{port}");
        let visitor_srv = Arc::clone(&visitor_hits);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let visitor_conn = Arc::clone(&visitor_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let visitor_req = Arc::clone(&visitor_conn);
                        async move {
                            let path = req.uri().path().to_owned();
                            let body_bytes = req
                                .into_body()
                                .collect()
                                .await
                                .map(|b| b.to_bytes())
                                .unwrap_or_default();
                            let parsed: Value =
                                serde_json::from_slice(&body_bytes).unwrap_or_default();
                            let client = parsed
                                .pointer("/context/client/clientName")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let visitor = parsed
                                .pointer("/context/client/visitorData")
                                .and_then(Value::as_str)
                                .unwrap_or("");

                            if path == "/youtubei/v1/visitor_id" {
                                visitor_req.fetch_add(1, Ordering::SeqCst);
                                let body = json!({
                                    "responseContext": { "visitorData": "CgtfreshWebm415" }
                                })
                                .to_string();
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body)))
                                        .expect("resp"),
                                );
                            }

                            if visitor == "CgtcachedBot403" {
                                let body = json!({
                                    "playabilityStatus": {
                                        "status": "LOGIN_REQUIRED",
                                        "reason": "Sign in to confirm you're not a bot"
                                    }
                                })
                                .to_string();
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body)))
                                        .expect("resp"),
                                );
                            }

                            if client == "VISIONOS" {
                                let body = json!({
                                    "playabilityStatus": { "status": "OK" },
                                    "streamingData": {
                                        "adaptiveFormats": [{
                                            "itag": 251,
                                            "mimeType": "audio/webm; codecs=\"opus\"",
                                            "url": "https://rr1.googlevideo.com/videoplayback?itag=251"
                                        }]
                                    }
                                })
                                .to_string();
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body)))
                                        .expect("resp"),
                                );
                            }

                            // ANDROID / IOS return non-JSON HTTP 403.
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::FORBIDDEN)
                                    .header("content-type", "text/html")
                                    .body(Full::new(Bytes::from("<html>forbidden</html>")))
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

        // Case 1: WebM-only VISIONOS followed by non-JSON HTTP 403 on ANDROID must return 415
        // and must NOT trigger a fresh visitor retry.
        store_yt_visitor(&base, "CgtcachedWebm1");
        let err1 = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_for_audio(
                "vidW1234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: true,
                    require_streams: true,
                    prefer_seekable: true,
                },
                false,
            ),
        )
        .await
        .expect("case1 timeout")
        .expect_err("case1 must return 415");
        assert_eq!(err1.status(), 415);
        assert_eq!(visitor_hits.load(Ordering::SeqCst), 0);

        // Case 2: Cached visitor hits bot-check 403, then fresh visitor gets WebM-only 415:
        // must return 415 (not restore the stale 403 bot error).
        store_yt_visitor(&base, "CgtcachedBot403");
        let err2 = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_youtube_innertube_player_for_audio(
                "vidW2234567",
                &base,
                true,
                YoutubePlayerOptions {
                    force_refresh: true,
                    require_streams: true,
                    prefer_seekable: true,
                },
                false,
            ),
        )
        .await
        .expect("case2 timeout")
        .expect_err("case2 must return 415");
        assert_eq!(err2.status(), 415);
        assert_eq!(visitor_hits.load(Ordering::SeqCst), 1);

        srv.abort();
    }
}
