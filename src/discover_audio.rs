//! Unified, `ubit`-backed multi-source audio resolver with parallel source racing and
//! per-provider circuit breaking (`POST /v1/discover/audio` / HRPC `discover.audio`).
//!
//! Organizes external music streaming inside `peartube-native` so Android, TV, Desktop, Web,
//! and Home Relay share one fast, resilient streaming engine:
//! - YouTube InnerTube (with immediate `"not a bot"` circuit-breaker cooldown)
//! - Home Relay proxy (`watch_via_home_relay`)
//! - Bandcamp (`autocomplete_elastic` + in-process `ubit` extraction, album `data-tralbum` fallback)
//! - SoundCloud (`api-v2` search + in-process `ubit` extraction, progressive MP3 & HLS AAC/MP3)
//! - Audius (direct `audio/mpeg` Range streams)
//! - Odysee (verified direct MP4 streams)

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::stream::{FuturesUnordered, StreamExt};
use hyper::Method;
use serde_json::{Value, json};

use crate::discover_platforms::{
    YoutubePlayerOptions, fetch_youtube_innertube_player_with_opts, is_youtube_video_id,
};
use crate::discover_video::{DiscoverVideo, pick_preferred_audio, value_as_u64};
use crate::external::http_client::{HttpFetchOptions, RequestBody, http_fetch_bytes};
use crate::http::HttpError;
use crate::identify::ubit_info;

const BROWSER_UA: &str = "Mozilla/5.0 (Linux; Android 15; Pixel 9 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36";
const YT_BOT_COOLDOWN_MS: u64 = 5 * 60_000;
const HOME_RELAY_COOLDOWN_MS: u64 = 2 * 60_000;
const BASE_FAIL_COOLDOWN_MS: u64 = 30_000;
const MAX_FAIL_COOLDOWN_MS: u64 = 5 * 60_000;
const STREAM_CACHE_TTL: Duration = Duration::from_secs(25 * 60);
const STREAM_CACHE_MAX: usize = 128;
const SC_CLIENT_ID_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioSource {
    YouTube,
    HomeRelay,
    Bandcamp,
    SoundCloud,
    Audius,
    Odysee,
}

impl AudioSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::YouTube => "youtube",
            Self::HomeRelay => "home_relay",
            Self::Bandcamp => "bandcamp",
            Self::SoundCloud => "soundcloud",
            Self::Audius => "audius",
            Self::Odysee => "odysee",
        }
    }

    pub fn from_str_id(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "youtube" | "yt" | "ytm" => Some(Self::YouTube),
            "home_relay" | "homerelay" => Some(Self::HomeRelay),
            "bandcamp" => Some(Self::Bandcamp),
            "soundcloud" => Some(Self::SoundCloud),
            "audius" => Some(Self::Audius),
            "odysee" => Some(Self::Odysee),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedAudio {
    pub source: AudioSource,
    pub stream_url: String,
    pub watch_url: String,
    pub video_id: String,
    pub duration_ms: u64,
    pub user_agent: String,
    pub content_type: String,
    pub content_length: Option<u64>,
    pub is_hls: bool,
}

impl ResolvedAudio {
    fn to_json(&self) -> Value {
        json!({
            "source": self.source.as_str(),
            "streamUrl": self.stream_url,
            "watchUrl": self.watch_url,
            "videoId": self.video_id,
            "durationMs": self.duration_ms,
            "userAgent": self.user_agent,
            "contentType": self.content_type,
            "contentLength": self.content_length,
            "isHls": self.is_hls,
            "networkBlocked": false,
            "error": Value::Null,
        })
    }
}

#[derive(Debug, Default, Clone)]
struct SourceHealth {
    cooldown_until_ms: u64,
    consecutive_failures: u32,
    success_count: u64,
    bot_blocked: bool,
}

#[derive(Debug, Clone)]
struct CachedAudio {
    at: Instant,
    audio: ResolvedAudio,
}

static HEALTH: LazyLock<Mutex<HashMap<AudioSource, SourceHealth>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static AUDIO_CACHE: LazyLock<Mutex<HashMap<String, CachedAudio>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static SC_CLIENT_ID_CACHE: LazyLock<Mutex<Option<(Instant, String)>>> =
    LazyLock::new(|| Mutex::new(None));

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_source_available(source: AudioSource, now: u64) -> bool {
    HEALTH
        .lock()
        .ok()
        .and_then(|g| g.get(&source).map(|h| now >= h.cooldown_until_ms))
        .unwrap_or(true)
}

fn is_youtube_bot_blocked(now: u64) -> bool {
    HEALTH
        .lock()
        .ok()
        .and_then(|g| {
            g.get(&AudioSource::YouTube)
                .map(|h| h.bot_blocked && now < h.cooldown_until_ms)
        })
        .unwrap_or(false)
}

fn record_success(source: AudioSource) {
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.cooldown_until_ms = 0;
        entry.consecutive_failures = 0;
        entry.success_count = entry.success_count.saturating_add(1);
        entry.bot_blocked = false;
    }
}

fn record_bot_blocked(source: AudioSource) {
    let now = now_ms();
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.cooldown_until_ms = now.saturating_add(YT_BOT_COOLDOWN_MS);
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        entry.bot_blocked = true;
    }
}

fn record_failure(source: AudioSource) {
    let now = now_ms();
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        if source == AudioSource::HomeRelay {
            entry.cooldown_until_ms = now.saturating_add(HOME_RELAY_COOLDOWN_MS);
        } else if entry.consecutive_failures >= 2 {
            let shift = (entry.consecutive_failures - 2).min(4);
            let dur = (BASE_FAIL_COOLDOWN_MS << shift).min(MAX_FAIL_COOLDOWN_MS);
            entry.cooldown_until_ms = now.saturating_add(dur);
        }
    }
}

fn lookup_cache(key: &str, exclude: &HashSet<AudioSource>) -> Option<ResolvedAudio> {
    let g = AUDIO_CACHE.lock().ok()?;
    let entry = g.get(key)?;
    if entry.at.elapsed() < STREAM_CACHE_TTL && !exclude.contains(&entry.audio.source) {
        Some(entry.audio.clone())
    } else {
        None
    }
}

fn store_cache(key: &str, audio: &ResolvedAudio) {
    if let Ok(mut g) = AUDIO_CACHE.lock() {
        if g.len() >= STREAM_CACHE_MAX && !g.contains_key(key) {
            g.retain(|_, v| v.at.elapsed() < STREAM_CACHE_TTL);
            if g.len() >= STREAM_CACHE_MAX {
                g.clear();
            }
        }
        g.insert(
            key.to_owned(),
            CachedAudio {
                at: Instant::now(),
                audio: audio.clone(),
            },
        );
    }
}

fn url_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 16);
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push_str("%20"),
            other => {
                out.push('%');
                out.push(
                    char::from_digit((other >> 4) as u32, 16)
                        .unwrap_or('0')
                        .to_ascii_uppercase(),
                );
                out.push(
                    char::from_digit((other & 0x0f) as u32, 16)
                        .unwrap_or('0')
                        .to_ascii_uppercase(),
                );
            }
        }
    }
    out
}

fn strip_edition_parens(raw: &str) -> String {
    const NOISE: &[&str] = &[
        "official", "audio", "video", "lyric", "remaster", "explicit", "clean", "hd", "hq", "4k",
        "feat", "ft.",
    ];
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let open = chars[i];
        if open == '(' || open == '[' {
            let close = if open == '(' { ')' } else { ']' };
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close) {
                let inner: String = chars[i + 1..i + 1 + rel_end].iter().collect();
                let low = inner.to_ascii_lowercase();
                if NOISE.iter().any(|k| low.contains(k)) {
                    out.push(' ');
                    i += rel_end + 2;
                    continue;
                }
            }
        }
        out.push(open);
        i += 1;
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn extract_primary_artist(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let low = trimmed.to_ascii_lowercase();
    for sep in [
        " feat.",
        " feat ",
        " ft.",
        " ft ",
        " featuring ",
        " & ",
        " x ",
        ", ",
    ] {
        if let Some(idx) = low.find(sep)
            && idx >= 2
            && let Some(head) = trimmed.get(..idx)
        {
            return head.trim().to_owned();
        }
    }
    trimmed.to_owned()
}

fn meaningful_tokens(raw: &str) -> Vec<String> {
    const STOP: &[&str] = &[
        "the",
        "and",
        "for",
        "with",
        "feat",
        "ft",
        "featuring",
        "official",
        "audio",
        "video",
        "music",
        "lyric",
        "lyrics",
        "hd",
        "hq",
        "4k",
        "remaster",
        "remastered",
        "version",
        "edit",
        "explicit",
        "clean",
        "topic",
        "vevo",
        "records",
        "album",
    ];
    let cleaned = strip_edition_parens(raw).to_ascii_lowercase();
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for tok in cleaned.split(|c: char| !c.is_ascii_alphanumeric()) {
        if tok.is_empty() || STOP.contains(&tok) {
            continue;
        }
        if tok.len() >= 2 || tok.bytes().all(|b| b.is_ascii_digit()) {
            let owned = tok.to_owned();
            if seen.insert(owned.clone()) {
                out.push(owned);
            }
        }
    }
    out
}

pub fn is_strong_track_match(
    target_artist: &str,
    target_title: &str,
    cand_artist: &str,
    cand_title: &str,
    cand_duration_sec: u64,
    expected_duration_sec: u64,
) -> bool {
    const UNWANTED: &[&str] = &[
        "drum solo",
        "drum cover",
        "guitar cover",
        "bass cover",
        "piano cover",
        "vocal cover",
        "karaoke",
        "instrumental",
        "tutorial",
        "how to play",
        "lesson",
        "reaction",
        "nightcore",
        "sped up",
        "slowed",
        "8d audio",
        "remix",
        "mashup",
        "tribute",
        "full album",
        "live @",
        "live at ",
        "concert",
        "unplugged",
        "acoustic cover",
    ];
    let c_title = cand_title.trim();
    if c_title.is_empty() {
        return false;
    }
    if cand_duration_sec > 0 {
        let min_dur = if (1..=60).contains(&expected_duration_sec) {
            15
        } else {
            45
        };
        if cand_duration_sec < min_dur {
            return false;
        }
        if expected_duration_sec > 0 {
            let max_dur = (expected_duration_sec * 2 + 60).max(expected_duration_sec + 300);
            if cand_duration_sec > max_dur {
                return false;
            }
        } else if cand_duration_sec > 900 {
            return false;
        }
    }

    let target_low =
        format!("{} {}", target_artist.trim(), target_title.trim()).to_ascii_lowercase();
    let cand_low = format!("{} {}", cand_artist.trim(), c_title).to_ascii_lowercase();
    for marker in UNWANTED {
        if cand_low.contains(marker) && !target_low.contains(marker) {
            return false;
        }
    }

    let cand_all: HashSet<String> = meaningful_tokens(&cand_low).into_iter().collect();
    if cand_all.is_empty() {
        return false;
    }

    let title_tokens = meaningful_tokens(target_title);
    if !title_tokens.is_empty() {
        for tok in &title_tokens {
            if tok.len() >= 2 && tok.bytes().all(|b| b.is_ascii_digit()) && !cand_all.contains(tok)
            {
                return false;
            }
        }
        let hits = title_tokens
            .iter()
            .filter(|t| cand_all.contains(*t))
            .count();
        let required = match title_tokens.len() {
            0..=2 => title_tokens.len(),
            3 => 2,
            n => (n * 3).div_ceil(4),
        };
        if hits < required {
            return false;
        }
    }

    let primary_artist = extract_primary_artist(target_artist);
    let artist_tokens = meaningful_tokens(if primary_artist.is_empty() {
        target_artist
    } else {
        &primary_artist
    });
    if !artist_tokens.is_empty() {
        let hits = artist_tokens
            .iter()
            .filter(|t| cand_all.contains(*t))
            .count();
        let required = if artist_tokens.len() <= 2 {
            artist_tokens.len()
        } else {
            artist_tokens.len().div_ceil(2)
        };
        if hits < required {
            return false;
        }
    }

    true
}

fn unescape_html_entities(raw: &str) -> String {
    if !raw.contains('&') {
        return raw.to_owned();
    }
    raw.replace("&quot;", "\"")
        .replace("&#34;", "\"")
        .replace("&apos;", "'")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

/// Runs a set of candidate resolver futures concurrently and returns the first `Some(ResolvedAudio)`.
async fn race_first_some(
    futs: Vec<Pin<Box<dyn Future<Output = Option<ResolvedAudio>> + Send + '_>>>,
) -> Option<ResolvedAudio> {
    if futs.is_empty() {
        return None;
    }
    let mut pool = FuturesUnordered::new();
    for f in futs {
        pool.push(f);
    }
    while let Some(res) = pool.next().await {
        if let Some(audio) = res {
            return Some(audio);
        }
    }
    None
}

async fn verify_range_reachable(url: &str, allow_private: bool) -> bool {
    let Ok(res) = http_fetch_bytes(
        url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("accept-encoding".to_owned(), "identity".to_owned()),
                ("range".to_owned(), "bytes=0-0".to_owned()),
            ],
            body: RequestBody::None,
            timeout_ms: 5_000,
            max_bytes: 16 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    else {
        return false;
    };
    res.status == 206 || (res.status == 200 && !res.body.is_empty())
}

fn pick_ubit_audio_format(
    info: &Value,
    source: AudioSource,
    watch_url: &str,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let formats = info.get("formats").and_then(Value::as_array)?;
    let dur_ms = info
        .get("duration")
        .and_then(Value::as_f64)
        .filter(|d| *d > 0.0)
        .map(|d| (d * 1000.0) as u64)
        .unwrap_or(0);

    #[derive(Clone)]
    struct Cand {
        url: String,
        is_hls: bool,
        content_type: String,
        priority: u8,
        bitrate: u64,
    }
    let mut cands = Vec::new();
    for f in formats {
        let raw_url = f.get("url").and_then(Value::as_str).unwrap_or("").trim();
        if raw_url.is_empty() {
            continue;
        }
        let url = if raw_url.starts_with("//") {
            format!("https:{raw_url}")
        } else if raw_url.starts_with("https://") || raw_url.starts_with("http://") {
            raw_url.to_owned()
        } else {
            continue;
        };
        let ext = f
            .get("ext")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let acodec = f
            .get("acodec")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let vcodec = f
            .get("vcodec")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let protocol = f
            .get("protocol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let fid = f
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        if acodec == "none" {
            continue;
        }
        let is_hls = protocol.contains("m3u8")
            || protocol.contains("hls")
            || ext == "m3u8"
            || url.contains(".m3u8")
            || fid.contains("hls");
        let audio_only = vcodec.is_empty() || vcodec == "none";
        let bitrate = f
            .get("bitrate")
            .or_else(|| f.get("abr"))
            .and_then(Value::as_f64)
            .map(|v| v.max(0.0) as u64)
            .unwrap_or(0);
        let content_type = match ext.as_str() {
            "mp3" => "audio/mpeg",
            "m4a" | "mp4" => "audio/mp4",
            "ogg" | "opus" => "audio/ogg",
            "webm" => "audio/webm",
            _ if fid.contains("aac") || acodec.contains("mp4a") || acodec.contains("aac") => {
                "audio/mp4"
            }
            _ => "audio/mpeg",
        }
        .to_owned();
        let priority = match (audio_only, is_hls) {
            (true, false) => 0,
            (true, true) => 1,
            (false, false) => 2,
            (false, true) => 3,
        };
        cands.push(Cand {
            url,
            is_hls,
            content_type,
            priority,
            bitrate,
        });
    }
    cands.sort_by(|a, b| {
        a.priority
            .cmp(&b.priority)
            .then_with(|| b.bitrate.cmp(&a.bitrate))
    });
    let best = cands.into_iter().next()?;
    let final_watch = info
        .get("webpageURL")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(watch_url)
        .to_owned();
    Some(ResolvedAudio {
        source,
        stream_url: best.url,
        watch_url: final_watch,
        video_id: fallback_video_id.to_owned(),
        duration_ms: dur_ms,
        user_agent: BROWSER_UA.to_owned(),
        content_type: best.content_type,
        content_length: None,
        is_hls: best.is_hls,
    })
}

fn parse_bandcamp_tralbum_stream(
    html: &str,
    target_artist: &str,
    target_title: &str,
    expected_duration_sec: u64,
    page_url: &str,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let (_, after_marker) = html.split_once("data-tralbum=\"")?;
    let (raw_attr, _) = after_marker.split_once('"')?;
    let decoded = unescape_html_entities(raw_attr);
    let root: Value = serde_json::from_str(&decoded).ok()?;
    let artist_name = root
        .get("artist")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let trackinfo = root.get("trackinfo").and_then(Value::as_array)?;

    for item in trackinfo {
        let title = item
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let dur_sec = item
            .get("duration")
            .and_then(Value::as_f64)
            .map(|d| d.max(0.0) as u64)
            .unwrap_or(0);
        let Some(file_obj) = item.get("file").and_then(Value::as_object) else {
            continue;
        };
        let raw_url = file_obj
            .get("mp3-128")
            .and_then(Value::as_str)
            .or_else(|| file_obj.values().find_map(Value::as_str))
            .unwrap_or("")
            .trim();
        if raw_url.is_empty() {
            continue;
        }
        if !is_strong_track_match(
            target_artist,
            target_title,
            if artist_name.is_empty() {
                target_artist
            } else {
                artist_name
            },
            title,
            dur_sec,
            expected_duration_sec,
        ) {
            continue;
        }
        let stream_url = if raw_url.starts_with("//") {
            format!("https:{raw_url}")
        } else if raw_url.starts_with("https://") {
            raw_url.to_owned()
        } else {
            continue;
        };
        let dur_ms = item
            .get("duration")
            .and_then(Value::as_f64)
            .map(|d| (d.max(0.0) * 1000.0) as u64)
            .unwrap_or(0);
        return Some(ResolvedAudio {
            source: AudioSource::Bandcamp,
            stream_url,
            watch_url: page_url.to_owned(),
            video_id: fallback_video_id.to_owned(),
            duration_ms: dur_ms,
            user_agent: BROWSER_UA.to_owned(),
            content_type: "audio/mpeg".to_owned(),
            content_length: None,
            is_hls: false,
        });
    }
    None
}

async fn resolve_bandcamp(
    video: &DiscoverVideo,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let cleaned_title = strip_edition_parens(title);
    let query = [artist.trim(), cleaned_title.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.len() < 2 {
        return None;
    }

    let cfg = video.config();
    let res = match http_fetch_bytes(
        "https://bandcamp.com/api/bcsearch_public_api/1/autocomplete_elastic",
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("accept".to_owned(), "application/json".to_owned()),
            ],
            body: RequestBody::Json(json!({
                "search_text": query,
                "search_filter": "",
                "full_page": false,
                "fan_id": Value::Null,
            })),
            timeout_ms: 5_000,
            max_bytes: 512 * 1024,
            allow_private: cfg.allow_private_urls,
            allow_lan: false,
        },
    )
    .await
    {
        Ok(r) if (200..300).contains(&r.status) => r,
        _ => {
            record_failure(AudioSource::Bandcamp);
            return None;
        }
    };

    let root: Value = serde_json::from_slice(&res.body).ok()?;
    let results = root.pointer("/auto/results").and_then(Value::as_array)?;
    let mut track_urls = Vec::new();
    let mut album_urls = Vec::new();

    let primary_artist = extract_primary_artist(artist);
    let artist_tokens = meaningful_tokens(if primary_artist.is_empty() {
        artist
    } else {
        &primary_artist
    });

    for item in results {
        let typ = item.get("type").and_then(Value::as_str).unwrap_or("");
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let band = item
            .get("band_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let url = item
            .get("item_url_path")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| item.get("item_url_root").and_then(Value::as_str))
            .unwrap_or("")
            .trim();
        if !url.starts_with("https://") {
            continue;
        }
        if typ == "t" {
            if is_strong_track_match(artist, title, band, name, 0, expected_duration_sec) {
                track_urls.push(url.to_owned());
            }
        } else if typ == "a" && !artist_tokens.is_empty() {
            let band_tokens: HashSet<String> = meaningful_tokens(band).into_iter().collect();
            if artist_tokens.iter().all(|t| band_tokens.contains(t)) {
                album_urls.push(url.to_owned());
            }
        }
    }

    // Track URLs go straight through `ubit` in-process extractor for clean, unified extraction.
    for page_url in track_urls.iter().take(2) {
        if let Ok(info) = ubit_info(
            &cfg.ubit_bin,
            page_url,
            &cfg.ubit_config_dir,
            Duration::from_secs(10),
        )
        .await
            && let Some(resolved) =
                pick_ubit_audio_format(&info, AudioSource::Bandcamp, page_url, fallback_video_id)
        {
            return Some(resolved);
        }
    }

    // Album pages (multi-track `data-tralbum`) select the exact matching track in `trackinfo[]`.
    for page_url in track_urls.iter().chain(album_urls.iter()).take(3) {
        let Ok(page) = http_fetch_bytes(
            page_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![("user-agent".to_owned(), BROWSER_UA.to_owned())],
                body: RequestBody::None,
                timeout_ms: 6_000,
                max_bytes: 2 * 1024 * 1024,
                allow_private: cfg.allow_private_urls,
                allow_lan: false,
            },
        )
        .await
        else {
            continue;
        };
        if !(200..300).contains(&page.status) {
            continue;
        }
        let html = String::from_utf8_lossy(&page.body);
        if let Some(resolved) = parse_bandcamp_tralbum_stream(
            &html,
            artist,
            title,
            expected_duration_sec,
            page_url,
            fallback_video_id,
        ) {
            return Some(resolved);
        }
    }

    None
}

fn extract_sc_client_id_from_text(text: &str) -> Option<String> {
    let mut search = text;
    while let Some((_, tail)) = search.split_once("client_id") {
        let trimmed =
            tail.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ':' || c == '=');
        if let Some(q) = trimmed.chars().next().filter(|&c| c == '"' || c == '\'')
            && let Some(after_q) = trimmed.strip_prefix(q)
            && let Some((cand, _)) = after_q.split_once(q)
            && (20..=40).contains(&cand.len())
            && cand.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return Some(cand.to_owned());
        }
        search = tail;
    }
    None
}

async fn fetch_soundcloud_client_id(allow_private: bool, force_fresh: bool) -> Option<String> {
    if !force_fresh
        && let Ok(g) = SC_CLIENT_ID_CACHE.lock()
        && let Some((at, cid)) = g.as_ref()
        && at.elapsed() < SC_CLIENT_ID_TTL
    {
        return Some(cid.clone());
    }
    let home = http_fetch_bytes(
        "https://soundcloud.com",
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("user-agent".to_owned(), BROWSER_UA.to_owned())],
            body: RequestBody::None,
            timeout_ms: 5_000,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .ok()?;
    let html = String::from_utf8_lossy(&home.body);
    if let Some(cid) = extract_sc_client_id_from_text(&html) {
        if let Ok(mut g) = SC_CLIENT_ID_CACHE.lock() {
            *g = Some((Instant::now(), cid.clone()));
        }
        return Some(cid);
    }
    let mut scripts = Vec::new();
    let mut rest = html.as_ref();
    while let Some(pos) = rest.find("https://a-v2.sndcdn.com/assets/") {
        let after = &rest[pos..];
        let end = after
            .find(|c: char| c == '"' || c == '\'' || c.is_ascii_whitespace())
            .unwrap_or(after.len());
        let url = &after[..end];
        if url.ends_with(".js") && !scripts.iter().any(|s| s == url) {
            scripts.push(url.to_owned());
            if scripts.len() >= 10 {
                break;
            }
        }
        rest = &after[end..];
    }
    for script_url in scripts {
        let Ok(js_res) = http_fetch_bytes(
            &script_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![("user-agent".to_owned(), BROWSER_UA.to_owned())],
                body: RequestBody::None,
                timeout_ms: 5_000,
                max_bytes: 2 * 1024 * 1024,
                allow_private,
                allow_lan: false,
            },
        )
        .await
        else {
            continue;
        };
        let js = String::from_utf8_lossy(&js_res.body);
        if let Some(cid) = extract_sc_client_id_from_text(&js) {
            if let Ok(mut g) = SC_CLIENT_ID_CACHE.lock() {
                *g = Some((Instant::now(), cid.clone()));
            }
            return Some(cid);
        }
    }
    None
}

async fn resolve_soundcloud(
    video: &DiscoverVideo,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let cfg = video.config();
    let cleaned_title = strip_edition_parens(title);
    let query = [artist.trim(), cleaned_title.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.len() < 2 {
        return None;
    }

    let mut cid = match fetch_soundcloud_client_id(cfg.allow_private_urls, false).await {
        Some(c) => c,
        None => {
            record_failure(AudioSource::SoundCloud);
            return None;
        }
    };
    let encoded = url_encode_component(&query);
    let search_url = |c: &str| {
        format!("https://api-v2.soundcloud.com/search/tracks?q={encoded}&limit=10&client_id={c}")
    };
    let mut res = http_fetch_bytes(
        &search_url(&cid),
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("accept".to_owned(), "application/json".to_owned()),
            ],
            body: RequestBody::None,
            timeout_ms: 5_000,
            max_bytes: 1024 * 1024,
            allow_private: cfg.allow_private_urls,
            allow_lan: false,
        },
    )
    .await
    .ok();

    if res.as_ref().is_none_or(|r| !(200..300).contains(&r.status))
        && let Some(fresh_cid) = fetch_soundcloud_client_id(cfg.allow_private_urls, true).await
        && fresh_cid != cid
    {
        cid = fresh_cid;
        res = http_fetch_bytes(
            &search_url(&cid),
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![
                    ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                    ("accept".to_owned(), "application/json".to_owned()),
                ],
                body: RequestBody::None,
                timeout_ms: 5_000,
                max_bytes: 1024 * 1024,
                allow_private: cfg.allow_private_urls,
                allow_lan: false,
            },
        )
        .await
        .ok();
    }

    let Some(res) = res.filter(|r| (200..300).contains(&r.status)) else {
        record_failure(AudioSource::SoundCloud);
        return None;
    };
    let root: Value = serde_json::from_slice(&res.body).ok()?;
    let collection = root.get("collection").and_then(Value::as_array)?;

    for item in collection {
        let policy = item.get("policy").and_then(Value::as_str).unwrap_or("");
        if !policy.is_empty() && !policy.eq_ignore_ascii_case("ALLOW") {
            continue;
        }
        let cand_title = item
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let cand_artist = item
            .pointer("/user/username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let dur_ms = item.get("duration").and_then(Value::as_u64).unwrap_or(0);
        if !is_strong_track_match(
            artist,
            title,
            cand_artist,
            cand_title,
            dur_ms / 1000,
            expected_duration_sec,
        ) {
            continue;
        }
        let permalink = item
            .get("permalink_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();

        // Try unified in-process `ubit` extraction first when we have a canonical permalink.
        if permalink.starts_with("https://")
            && let Ok(info) = ubit_info(
                &cfg.ubit_bin,
                permalink,
                &cfg.ubit_config_dir,
                Duration::from_secs(10),
            )
            .await
            && let Some(resolved) =
                pick_ubit_audio_format(&info, AudioSource::SoundCloud, permalink, fallback_video_id)
        {
            return Some(resolved);
        }

        // Direct transcoding fallback with `track_authorization` (covers HLS aac_160k tracks).
        let Some(transcodings) = item
            .pointer("/media/transcodings")
            .and_then(Value::as_array)
        else {
            continue;
        };
        let track_auth = item
            .get("track_authorization")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let mut cands: Vec<(u8, String, bool, &'static str)> = Vec::new();
        for tr in transcodings {
            let tr_url = tr.get("url").and_then(Value::as_str).unwrap_or("").trim();
            if tr_url.is_empty() {
                continue;
            }
            let proto = tr
                .pointer("/format/protocol")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let mime = tr
                .pointer("/format/mime_type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let preset = tr
                .get("preset")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            match (proto.as_str(), mime.as_str()) {
                ("progressive", m) if m.contains("mpeg") => {
                    cands.push((0, tr_url.to_owned(), false, "audio/mpeg"));
                }
                ("progressive", m) if m.contains("mp4") => {
                    cands.push((1, tr_url.to_owned(), false, "audio/mp4"));
                }
                ("hls", m) if m.contains("mp4") && preset.contains("160") => {
                    cands.push((2, tr_url.to_owned(), true, "audio/mp4"));
                }
                ("hls", m) if m.contains("mp4") => {
                    cands.push((3, tr_url.to_owned(), true, "audio/mp4"));
                }
                ("hls", m) if m.contains("mpeg") && !m.contains("mpegurl") => {
                    cands.push((4, tr_url.to_owned(), true, "audio/mpeg"));
                }
                _ => {}
            }
        }
        cands.sort_by_key(|c| c.0);
        for (_, tr_url, is_hls, ct) in cands {
            let sep = if tr_url.contains('?') { '&' } else { '?' };
            let full = if track_auth.is_empty() {
                format!("{tr_url}{sep}client_id={cid}")
            } else {
                format!(
                    "{tr_url}{sep}client_id={cid}&track_authorization={}",
                    url_encode_component(track_auth)
                )
            };
            let Ok(r) = http_fetch_bytes(
                &full,
                HttpFetchOptions {
                    method: Method::GET,
                    headers: vec![
                        ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                        ("accept".to_owned(), "application/json".to_owned()),
                    ],
                    body: RequestBody::None,
                    timeout_ms: 5_000,
                    max_bytes: 64 * 1024,
                    allow_private: cfg.allow_private_urls,
                    allow_lan: false,
                },
            )
            .await
            else {
                continue;
            };
            if !(200..300).contains(&r.status) {
                continue;
            }
            let Ok(v) = serde_json::from_slice::<Value>(&r.body) else {
                continue;
            };
            let media_url = v.get("url").and_then(Value::as_str).unwrap_or("").trim();
            if media_url.starts_with("https://") {
                return Some(ResolvedAudio {
                    source: AudioSource::SoundCloud,
                    stream_url: media_url.to_owned(),
                    watch_url: permalink.to_owned(),
                    video_id: fallback_video_id.to_owned(),
                    duration_ms: dur_ms,
                    user_agent: BROWSER_UA.to_owned(),
                    content_type: ct.to_owned(),
                    content_length: None,
                    is_hls,
                });
            }
        }
    }
    None
}

async fn resolve_audius(
    video: &DiscoverVideo,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let cfg = video.config();
    let cleaned_title = strip_edition_parens(title);
    let query = [artist.trim(), cleaned_title.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.len() < 2 {
        return None;
    }
    let url = format!(
        "https://discoveryprovider.audius.co/v1/tracks/search?query={}&app_name=PearTube",
        url_encode_component(&query)
    );
    let res = match http_fetch_bytes(
        &url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("accept".to_owned(), "application/json".to_owned()),
            ],
            body: RequestBody::None,
            timeout_ms: 5_000,
            max_bytes: 1024 * 1024,
            allow_private: cfg.allow_private_urls,
            allow_lan: false,
        },
    )
    .await
    {
        Ok(r) if (200..300).contains(&r.status) => r,
        _ => {
            record_failure(AudioSource::Audius);
            return None;
        }
    };
    let root: Value = serde_json::from_slice(&res.body).ok()?;
    let data = root.get("data").and_then(Value::as_array)?;
    for item in data.iter().take(10) {
        if item.get("is_streamable").and_then(Value::as_bool) == Some(false) {
            continue;
        }
        let tid = item.get("id").and_then(Value::as_str).unwrap_or("").trim();
        if tid.is_empty() {
            continue;
        }
        let cand_title = item
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let cand_artist = item
            .pointer("/user/name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let dur_sec = item.get("duration").and_then(Value::as_u64).unwrap_or(0);
        if !is_strong_track_match(
            artist,
            title,
            cand_artist,
            cand_title,
            dur_sec,
            expected_duration_sec,
        ) {
            continue;
        }
        let stream_url =
            format!("https://discoveryprovider.audius.co/v1/tracks/{tid}/stream?app_name=PearTube");
        if !verify_range_reachable(&stream_url, cfg.allow_private_urls).await {
            continue;
        }
        let permalink = item
            .get("permalink")
            .and_then(Value::as_str)
            .map(|p| {
                if p.starts_with('/') {
                    format!("https://audius.co{p}")
                } else {
                    p.to_owned()
                }
            })
            .unwrap_or_default();
        return Some(ResolvedAudio {
            source: AudioSource::Audius,
            stream_url,
            watch_url: permalink,
            video_id: fallback_video_id.to_owned(),
            duration_ms: dur_sec * 1000,
            user_agent: BROWSER_UA.to_owned(),
            content_type: "audio/mpeg".to_owned(),
            content_length: None,
            is_hls: false,
        });
    }
    None
}

async fn resolve_odysee(
    video: &DiscoverVideo,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
    fallback_video_id: &str,
) -> Option<ResolvedAudio> {
    let cfg = video.config();
    let cleaned_title = strip_edition_parens(title);
    let query = [artist.trim(), cleaned_title.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.len() < 2 {
        return None;
    }
    let search_url = format!(
        "https://lighthouse.odysee.tv/search?s={}&size=6",
        url_encode_component(&query)
    );
    let res = match http_fetch_bytes(
        &search_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("accept".to_owned(), "application/json".to_owned()),
            ],
            body: RequestBody::None,
            timeout_ms: 5_000,
            max_bytes: 256 * 1024,
            allow_private: cfg.allow_private_urls,
            allow_lan: false,
        },
    )
    .await
    {
        Ok(r) if (200..300).contains(&r.status) => r,
        _ => {
            record_failure(AudioSource::Odysee);
            return None;
        }
    };
    let hits: Vec<Value> = serde_json::from_slice(&res.body).ok()?;
    for item in hits.iter().take(6) {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let claim_id = item
            .get("claimId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if name.is_empty() || claim_id.is_empty() {
            continue;
        }
        let human_name = name.replace('-', " ");
        if !is_strong_track_match(artist, title, "", &human_name, 0, expected_duration_sec) {
            continue;
        }
        let Ok(get_res) = http_fetch_bytes(
            "https://api.na-backend.odysee.com/api/v1/proxy",
            HttpFetchOptions {
                method: Method::POST,
                headers: vec![
                    ("content-type".to_owned(), "application/json".to_owned()),
                    ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ],
                body: RequestBody::Json(json!({
                    "method": "get",
                    "params": { "uri": format!("lbry://{name}#{claim_id}") }
                })),
                timeout_ms: 5_000,
                max_bytes: 256 * 1024,
                allow_private: cfg.allow_private_urls,
                allow_lan: false,
            },
        )
        .await
        else {
            continue;
        };
        if !(200..300).contains(&get_res.status) {
            continue;
        }
        let Ok(v) = serde_json::from_slice::<Value>(&get_res.body) else {
            continue;
        };
        let stream_url = v
            .pointer("/result/streaming_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !stream_url.starts_with("https://") {
            continue;
        }
        if !verify_range_reachable(stream_url, cfg.allow_private_urls).await {
            continue;
        }
        return Some(ResolvedAudio {
            source: AudioSource::Odysee,
            stream_url: stream_url.to_owned(),
            watch_url: format!("https://odysee.com/{name}:{claim_id}"),
            video_id: fallback_video_id.to_owned(),
            duration_ms: expected_duration_sec * 1000,
            user_agent: BROWSER_UA.to_owned(),
            content_type: "video/mp4".to_owned(),
            content_length: None,
            is_hls: false,
        });
    }
    None
}

async fn find_ytm_video_id(
    allow_private: bool,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
) -> Option<String> {
    let cleaned = strip_edition_parens(title);
    let query = [artist.trim(), cleaned.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.len() < 2 {
        return None;
    }
    let res = http_fetch_bytes(
        "https://music.youtube.com/youtubei/v1/search?prettyPrint=false",
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("origin".to_owned(), "https://music.youtube.com".to_owned()),
            ],
            body: RequestBody::Json(json!({
                "query": query,
                "params": "EgWKAQIIAWoMEAMQBBAJEAoQBRAV",
                "context": {
                    "client": {
                        "clientName": "WEB_REMIX",
                        "clientVersion": "1.20250401.01.00",
                        "hl": "en",
                        "gl": "US"
                    }
                }
            })),
            timeout_ms: 5_000,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .ok()?;
    if !(200..300).contains(&res.status) {
        return None;
    }
    let root: Value = serde_json::from_slice(&res.body).ok()?;
    let mut stack = vec![&root];
    while let Some(node) = stack.pop() {
        if let Some(obj) = node.as_object() {
            if let Some(item) = obj.get("musicResponsiveListItemRenderer") {
                let vid = item
                    .pointer("/playlistItemData/videoId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if is_youtube_video_id(vid) {
                    let cols = item.get("flexColumns").and_then(Value::as_array);
                    let cand_title = cols
                        .and_then(|c| c.first())
                        .and_then(|c| {
                            c.pointer("/musicResponsiveListItemFlexColumnRenderer/text/runs/0/text")
                        })
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let cand_artist = cols
                        .and_then(|c| c.get(1))
                        .and_then(|c| {
                            c.pointer("/musicResponsiveListItemFlexColumnRenderer/text/runs")
                        })
                        .and_then(Value::as_array)
                        .map(|runs| {
                            runs.iter()
                                .filter_map(|r| r.get("text").and_then(Value::as_str))
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .unwrap_or_default();
                    if is_strong_track_match(
                        artist,
                        title,
                        &cand_artist,
                        cand_title,
                        0,
                        expected_duration_sec,
                    ) {
                        return Some(vid.to_owned());
                    }
                }
            }
            for v in obj.values() {
                stack.push(v);
            }
        } else if let Some(arr) = node.as_array() {
            for v in arr {
                stack.push(v);
            }
        }
    }
    None
}

/// Pick the best YouTube adaptive audio format.
///
/// By default (`prefer_webm = false`), `audio/mp4` (AAC) wins so AVFoundation / Safari clients
/// never receive an unplayable WebM container. Clients whose player supports fast-start WebM Opus
/// (`oxideav-mkv` + `oxideav-opus`, e.g. Android) opt in with `preferWebm: true` so `audio/webm`
/// (itag 251) wins over fragmented `audio/mp4` (itag 140). Within each MIME tier, selection
/// delegates to `discover_video::pick_preferred_audio` to preserve original-language preference
/// and DRC deprioritization before comparing bitrate.
fn pick_best_youtube_audio_format(
    formats: &[Value],
    prefer_webm: bool,
) -> Option<(String, u64, String, Option<u64>)> {
    let mut webm: Vec<&Value> = Vec::new();
    let mut mp4: Vec<&Value> = Vec::new();
    let mut other: Vec<&Value> = Vec::new();
    for f in formats {
        let url = f.get("url").and_then(Value::as_str).unwrap_or("").trim();
        let mime = f
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let lower_mime = mime.to_ascii_lowercase();
        if url.is_empty() || !lower_mime.starts_with("audio/") {
            continue;
        }
        let ct = lower_mime.split(';').next().unwrap_or("").trim();
        match ct {
            "audio/webm" => webm.push(f),
            "audio/mp4" => mp4.push(f),
            _ => other.push(f),
        }
    }
    let tiers: [&[&Value]; 3] = if prefer_webm {
        [&webm, &mp4, &other]
    } else {
        [&mp4, &webm, &other]
    };
    let picked = tiers
        .into_iter()
        .find_map(|tier| pick_preferred_audio(tier))?;
    let url = picked.get("url").and_then(Value::as_str)?.trim().to_owned();
    let ct = picked
        .get("mimeType")
        .and_then(Value::as_str)
        .unwrap_or("audio/mp4")
        .to_ascii_lowercase()
        .split(';')
        .next()
        .unwrap_or("audio/mp4")
        .trim()
        .to_owned();
    let dur_ms = value_as_u64(picked.get("approxDurationMs")).unwrap_or(0);
    let content_length = value_as_u64(picked.get("contentLength")).filter(|&len| len > 0);
    Some((url, dur_ms, ct, content_length))
}

async fn resolve_youtube_direct(
    video: &DiscoverVideo,
    video_id: &str,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
    prefer_webm: bool,
) -> Option<ResolvedAudio> {
    let cfg = video.config();
    let vid = if is_youtube_video_id(video_id) {
        video_id.to_owned()
    } else {
        find_ytm_video_id(cfg.allow_private_urls, artist, title, expected_duration_sec).await?
    };

    match fetch_youtube_innertube_player_with_opts(
        &vid,
        &cfg.youtube_api_base,
        cfg.allow_private_urls,
        YoutubePlayerOptions {
            force_refresh: false,
            require_streams: true,
            prefer_seekable: true,
        },
    )
    .await
    {
        Ok(player_data) => {
            let ua = player_data
                .get("_ytUserAgent")
                .and_then(Value::as_str)
                .unwrap_or(BROWSER_UA)
                .to_owned();
            let formats = player_data
                .pointer("/streamingData/adaptiveFormats")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if let Some((stream_url, dur_ms, content_type, content_length)) =
                pick_best_youtube_audio_format(formats, prefer_webm)
            {
                record_success(AudioSource::YouTube);
                return Some(ResolvedAudio {
                    source: AudioSource::YouTube,
                    stream_url,
                    watch_url: format!("https://www.youtube.com/watch?v={vid}"),
                    video_id: vid,
                    duration_ms: dur_ms,
                    user_agent: ua,
                    content_type,
                    content_length,
                    is_hls: false,
                });
            }
            None
        }
        Err(err) => {
            if err.message().to_ascii_lowercase().contains("not a bot") {
                record_bot_blocked(AudioSource::YouTube);
            } else {
                record_failure(AudioSource::YouTube);
            }
            None
        }
    }
}

async fn resolve_home_relay(video: &DiscoverVideo, video_id: &str) -> Option<ResolvedAudio> {
    if !is_youtube_video_id(video_id) {
        return None;
    }
    let watch_url = format!("https://www.youtube.com/watch?v={video_id}");
    match video.watch_via_home_relay(&watch_url, "audio", true).await {
        Ok(data) => {
            let audio_q_url = data
                .get("qualities")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().find_map(|q| {
                        let id = q.get("id").and_then(Value::as_str).unwrap_or("");
                        if id.eq_ignore_ascii_case("audio") {
                            q.get("streamUrl")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                        } else {
                            None
                        }
                    })
                });
            let stream_url = audio_q_url
                .or_else(|| {
                    data.get("streamUrl")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })?
                .to_owned();
            if !stream_url.starts_with("http://") && !stream_url.starts_with("https://") {
                return None;
            }
            let dur_ms = data
                .get("duration")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .saturating_mul(1000);
            record_success(AudioSource::HomeRelay);
            Some(ResolvedAudio {
                source: AudioSource::HomeRelay,
                stream_url,
                watch_url,
                video_id: video_id.to_owned(),
                duration_ms: dur_ms,
                user_agent: String::new(),
                content_type: "audio/mp4".to_owned(),
                content_length: None,
                is_hls: false,
            })
        }
        Err(_) => {
            record_failure(AudioSource::HomeRelay);
            None
        }
    }
}

/// Resolves the best playable audio stream across YouTube, Home Relay, Bandcamp, SoundCloud,
/// Audius, and Odysee with parallel source racing and per-provider circuit breaking.
pub async fn resolve_audio(video: &DiscoverVideo, payload: Value) -> Result<Value, HttpError> {
    let video_id = payload
        .get("videoId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let artist = payload
        .get("artist")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let title = payload
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let duration_sec = payload
        .get("durationSec")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let prefer_webm = payload
        .get("preferWebm")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut exclude: HashSet<AudioSource> = HashSet::new();
    if let Some(arr) = payload.get("excludeSources").and_then(Value::as_array) {
        for v in arr {
            if let Some(s) = v.as_str().and_then(AudioSource::from_str_id) {
                exclude.insert(s);
            }
        }
    }
    if video_id.is_empty() && artist.is_empty() && title.is_empty() {
        return Err(HttpError::new(400, "videoId, artist, or title is required"));
    }

    let base_cache_key = if !video_id.is_empty() {
        video_id.clone()
    } else {
        format!(
            "{}|{}",
            artist.to_ascii_lowercase(),
            title.to_ascii_lowercase()
        )
    };
    let cache_key = if prefer_webm {
        format!("{base_cache_key}|webm")
    } else {
        base_cache_key
    };
    if let Some(hit) = lookup_cache(&cache_key, &exclude) {
        return Ok(hit.to_json());
    }

    let now = now_ms();
    let has_meta = !artist.is_empty() || !title.is_empty();
    let yt_ok =
        !exclude.contains(&AudioSource::YouTube) && is_source_available(AudioSource::YouTube, now);
    let relay_ok = !exclude.contains(&AudioSource::HomeRelay)
        && is_source_available(AudioSource::HomeRelay, now);
    let bc_ok = has_meta
        && !exclude.contains(&AudioSource::Bandcamp)
        && is_source_available(AudioSource::Bandcamp, now);
    let sc_ok = has_meta
        && !exclude.contains(&AudioSource::SoundCloud)
        && is_source_available(AudioSource::SoundCloud, now);
    let audius_ok = has_meta
        && !exclude.contains(&AudioSource::Audius)
        && is_source_available(AudioSource::Audius, now);
    let odysee_ok = has_meta
        && !exclude.contains(&AudioSource::Odysee)
        && is_source_available(AudioSource::Odysee, now);

    let mut winner: Option<ResolvedAudio> = None;

    if is_youtube_video_id(&video_id) {
        // Explicit YouTube videoId: try fast YouTube direct first if healthy, then immediately
        // race Home Relay + Bandcamp + SoundCloud concurrently on bot-check or refusal.
        if yt_ok {
            winner = resolve_youtube_direct(
                video,
                &video_id,
                &artist,
                &title,
                duration_sec,
                prefer_webm,
            )
            .await;
        }
        if winner.is_none() {
            let mut primary: Vec<Pin<Box<dyn Future<Output = Option<ResolvedAudio>> + Send + '_>>> =
                Vec::new();
            if relay_ok {
                primary.push(Box::pin(resolve_home_relay(video, &video_id)));
            }
            if bc_ok {
                primary.push(Box::pin(resolve_bandcamp(
                    video,
                    &artist,
                    &title,
                    duration_sec,
                    &video_id,
                )));
            }
            if sc_ok {
                primary.push(Box::pin(resolve_soundcloud(
                    video,
                    &artist,
                    &title,
                    duration_sec,
                    &video_id,
                )));
            }
            winner = race_first_some(primary).await;
        }
    } else {
        // No YouTube videoId (e.g. iTunes album track like Mike Linden - Paper Planes II: 1903):
        // race Bandcamp + YouTube + SoundCloud in parallel so the fastest matching provider wins
        // in ~400ms instead of waiting sequentially on YouTube misses.
        let mut primary: Vec<Pin<Box<dyn Future<Output = Option<ResolvedAudio>> + Send + '_>>> =
            Vec::new();
        if bc_ok {
            primary.push(Box::pin(resolve_bandcamp(
                video,
                &artist,
                &title,
                duration_sec,
                "",
            )));
        }
        if yt_ok {
            primary.push(Box::pin(resolve_youtube_direct(
                video,
                "",
                &artist,
                &title,
                duration_sec,
                prefer_webm,
            )));
        }
        if sc_ok {
            primary.push(Box::pin(resolve_soundcloud(
                video,
                &artist,
                &title,
                duration_sec,
                "",
            )));
        }
        winner = race_first_some(primary).await;
    }

    // Secondary parallel race: Audius + Odysee.
    if winner.is_none() {
        let mut secondary: Vec<Pin<Box<dyn Future<Output = Option<ResolvedAudio>> + Send + '_>>> =
            Vec::new();
        if audius_ok {
            secondary.push(Box::pin(resolve_audius(
                video,
                &artist,
                &title,
                duration_sec,
                &video_id,
            )));
        }
        if odysee_ok {
            secondary.push(Box::pin(resolve_odysee(
                video,
                &artist,
                &title,
                duration_sec,
                &video_id,
            )));
        }
        winner = race_first_some(secondary).await;
    }

    if let Some(audio) = winner {
        record_success(audio.source);
        store_cache(&cache_key, &audio);
        return Ok(audio.to_json());
    }

    let bot_blocked = is_youtube_bot_blocked(now_ms());
    let msg = if bot_blocked {
        "YouTube is bot-checking this network and no fallback source matched this track — try Find Lossless on Soulseek."
    } else {
        "Not available to stream right now — try Find Lossless on Soulseek."
    };
    Ok(json!({
        "source": Value::Null,
        "streamUrl": "",
        "watchUrl": "",
        "videoId": video_id,
        "durationMs": 0,
        "userAgent": "",
        "contentType": "",
        "contentLength": Value::Null,
        "isHls": false,
        "networkBlocked": bot_blocked,
        "error": msg,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_audio_format_respects_prefer_webm_over_bitrate() {
        let formats = vec![
            json!({
                "mimeType": "video/mp4; codecs=\"avc1.640028\"",
                "bitrate": 2_500_000,
                "url": "https://rr1.googlevideo.com/video",
            }),
            json!({
                "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
                "bitrate": 131_072,
                "approxDurationMs": "245120",
                "contentLength": "5818745",
                "url": "https://rr1.googlevideo.com/aac128",
            }),
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 128_000,
                "approxDurationMs": "245000",
                "contentLength": "5956710",
                "url": "https://rr1.googlevideo.com/opus128",
            }),
        ];
        // Opt-in WebM beats higher-bitrate fragmented MP4.
        let webm = pick_best_youtube_audio_format(&formats, true).expect("expected webm candidate");
        assert_eq!(webm.0, "https://rr1.googlevideo.com/opus128");
        assert_eq!(webm.1, 245_000);
        assert_eq!(webm.2, "audio/webm");
        assert_eq!(webm.3, Some(5_956_710));

        // Default (prefer_webm = false) keeps MP4 for AVFoundation/Safari clients.
        let mp4 = pick_best_youtube_audio_format(&formats, false).expect("expected mp4 candidate");
        assert_eq!(mp4.0, "https://rr1.googlevideo.com/aac128");
        assert_eq!(mp4.1, 245_120);
        assert_eq!(mp4.2, "audio/mp4");
        assert_eq!(mp4.3, Some(5_818_745));
    }

    #[test]
    fn youtube_audio_format_prefers_non_drc_original_and_falls_back_cleanly() {
        let formats = vec![
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 160_000,
                "isDrc": true,
                "approxDurationMs": "245000",
                "contentLength": 5_956_710u64,
                "url": "https://rr1.googlevideo.com/opus160-drc",
            }),
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 140_000,
                "approxDurationMs": "245000",
                "contentLength": 5_100_000u64,
                "url": "https://rr1.googlevideo.com/opus140-orig",
            }),
        ];
        let picked = pick_best_youtube_audio_format(&formats, true).expect("expected non-drc webm");
        assert_eq!(picked.0, "https://rr1.googlevideo.com/opus140-orig");
        assert_eq!(picked.3, Some(5_100_000));

        // Other audio/* fallback + uppercase MIME normalization + invalid/zero/missing contentLength.
        let fallback_formats = vec![
            json!({
                "mimeType": "AUDIO/OGG; codecs=\"vorbis\"",
                "bitrate": 96_000,
                "contentLength": "0",
                "url": "https://rr1.googlevideo.com/ogg96",
            }),
            json!({
                "mimeType": "AUDIO/OGG; codecs=\"vorbis\"",
                "bitrate": 128_000,
                "contentLength": "not-a-number",
                "url": "https://rr1.googlevideo.com/ogg128",
            }),
        ];
        let picked_other =
            pick_best_youtube_audio_format(&fallback_formats, true).expect("expected ogg fallback");
        assert_eq!(picked_other.0, "https://rr1.googlevideo.com/ogg128");
        assert_eq!(picked_other.2, "audio/ogg");
        assert_eq!(picked_other.3, None);

        // Zero (string or numeric) and missing contentLength must each yield None.
        let zero_str = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "contentLength": "0",
            "url": "https://rr1.googlevideo.com/zero-str",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&zero_str, true)
                .expect("expected zero-str")
                .3,
            None
        );

        let zero_num = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "contentLength": 0u64,
            "url": "https://rr1.googlevideo.com/zero-num",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&zero_num, true)
                .expect("expected zero-num")
                .3,
            None
        );

        let missing_len = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "url": "https://rr1.googlevideo.com/no-len",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&missing_len, true)
                .expect("expected missing-len")
                .3,
            None
        );
    }

    #[test]
    fn resolved_audio_json_includes_content_length_and_null_when_absent() {
        let resolved = ResolvedAudio {
            source: AudioSource::YouTube,
            stream_url: "https://rr1.googlevideo.com/opus160".to_owned(),
            watch_url: "https://www.youtube.com/watch?v=abc123XYZ89".to_owned(),
            video_id: "abc123XYZ89".to_owned(),
            duration_ms: 245_000,
            user_agent: "UA".to_owned(),
            content_type: "audio/webm".to_owned(),
            content_length: Some(5_956_710),
            is_hls: false,
        };
        let payload = resolved.to_json();
        assert_eq!(payload["contentType"], "audio/webm");
        assert_eq!(payload["contentLength"], 5_956_710);

        let no_len = ResolvedAudio {
            content_length: None,
            ..resolved
        };
        assert!(no_len.to_json()["contentLength"].is_null());
    }
}
