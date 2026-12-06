//! IntroDB segment lookup, normalization, and bounded local disk LRU cache.
//!
//! Fetches skip-segment timestamps (`intro`, `recap`, `outro`, `postCredits`) and
//! community absence flags (`noIntro`, `noRecap`, `noOutro`) from `api.introdb.app`
//! (data licensed under ODbL 1.0) and caches normalized JSON payloads (`<= 4096` bytes)
//! under `<storage>/meta-segments-cache/` for local reuse and P2P peer mesh sharing.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::art::{SendOptions, send};
use crate::meta_wire::{MAX_SAFE_UINT, art_hash_hex};
use crate::protocol::is_hex64;

/// Default clearnet IntroDB API origin (keyless).
pub const DEFAULT_INTRODB_BASE_URL: &str = "https://api.introdb.app";

/// Hard timeout for clearnet IntroDB lookups (5 seconds).
pub const INTRODB_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum byte size of a cached or peer-exchanged normalized segments JSON payload.
pub const MAX_SEGMENTS_CACHE_BYTES: usize = 4096;

/// Maximum byte size accepted from an upstream IntroDB HTTP response body.
pub const MAX_INTRODB_RESPONSE_BYTES: u64 = 32 * 1024;

/// Default local disk LRU entry cap for worklet / mobile nodes.
pub const DEFAULT_WORKLET_SEGMENTS_CACHE_MAX: usize = 2_000;

/// Default local disk LRU entry cap for relay / desktop nodes.
pub const DEFAULT_RELAY_SEGMENTS_CACHE_MAX: usize = 8_000;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

/// Configuration for upstream IntroDB HTTP requests (injectable in tests).
#[derive(Debug, Clone)]
pub struct IntroDbConfig {
    pub base_url: String,
    pub timeout: Duration,
    pub allow_private: bool,
}

impl Default for IntroDbConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_INTRODB_BASE_URL.to_owned(),
            timeout: INTRODB_TIMEOUT,
            allow_private: crate::ssrf::private_urls_allowed(),
        }
    }
}

/// Validated lookup query for IntroDB segments.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SegmentsQuery {
    pub imdb_id: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub is_movie: bool,
}

impl SegmentsQuery {
    /// Canonical P2P cache key: `segments:<imdbId>:s<season>e<episode>` or `segments:<imdbId>:movie`.
    pub fn cache_key(&self) -> String {
        if self.is_movie {
            format!("segments:{}:movie", self.imdb_id)
        } else {
            let s = self.season.unwrap_or(0);
            let e = self.episode.unwrap_or(0);
            format!("segments:{}:s{s}e{e}", self.imdb_id)
        }
    }

    /// Upstream IntroDB GET URL under `base_url`.
    pub fn upstream_url(&self, base_url: &str) -> String {
        let base = base_url.trim_end_matches('/');
        if self.is_movie {
            format!("{base}/segments?imdb_id={}&is_movie=true", self.imdb_id)
        } else {
            let s = self.season.unwrap_or(0);
            let e = self.episode.unwrap_or(0);
            format!(
                "{base}/segments?imdb_id={}&season={s}&episode={e}",
                self.imdb_id
            )
        }
    }
}

/// Single millisecond time window (`0 <= start_ms < end_ms`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentWindow {
    pub start_ms: u64,
    pub end_ms: u64,
}

/// Normalized segment windows and community absence flags.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentsData {
    pub intro: Option<SegmentWindow>,
    pub recap: Option<SegmentWindow>,
    pub outro: Option<SegmentWindow>,
    pub post_credits: Option<SegmentWindow>,
    #[serde(default)]
    pub no_intro: bool,
    #[serde(default)]
    pub no_recap: bool,
    #[serde(default)]
    pub no_outro: bool,
}

impl SegmentsData {
    /// Returns `true` when at least one segment window or explicit absence flag is present.
    pub fn has_any_data(&self) -> bool {
        self.intro.is_some()
            || self.recap.is_some()
            || self.outro.is_some()
            || self.post_credits.is_some()
            || self.no_intro
            || self.no_recap
            || self.no_outro
    }
}

/// Origin of a normalized segments answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SegmentsSource {
    P2p,
    Introdb,
    None,
}

/// Normalized HTTP / IPC JSON response for `/v1/meta/segments` and `meta.segments`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentsResponse {
    pub imdb_id: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub is_movie: bool,
    pub source: SegmentsSource,
    pub intro: Option<SegmentWindow>,
    pub recap: Option<SegmentWindow>,
    pub outro: Option<SegmentWindow>,
    pub post_credits: Option<SegmentWindow>,
    pub no_intro: bool,
    pub no_recap: bool,
    pub no_outro: bool,
}

impl SegmentsResponse {
    pub fn from_data(query: &SegmentsQuery, source: SegmentsSource, data: SegmentsData) -> Self {
        Self {
            imdb_id: query.imdb_id.clone(),
            season: query.season,
            episode: query.episode,
            is_movie: query.is_movie,
            source,
            intro: data.intro,
            recap: data.recap,
            outro: data.outro,
            post_credits: data.post_credits,
            no_intro: data.no_intro,
            no_recap: data.no_recap,
            no_outro: data.no_outro,
        }
    }

    pub fn empty(query: &SegmentsQuery) -> Self {
        Self::from_data(query, SegmentsSource::None, SegmentsData::default())
    }
}

/// Stored / peer-exchanged canonical JSON payload (`<= 4096` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedSegmentsRecord {
    imdb_id: String,
    season: Option<u32>,
    episode: Option<u32>,
    is_movie: bool,
    intro: Option<SegmentWindow>,
    recap: Option<SegmentWindow>,
    outro: Option<SegmentWindow>,
    post_credits: Option<SegmentWindow>,
    no_intro: bool,
    no_recap: bool,
    no_outro: bool,
}

/// Validates an IMDb ID against `^tt[0-9]{5,12}$`.
pub fn is_valid_imdb_id(raw: &str) -> bool {
    raw.strip_prefix("tt").is_some_and(|digits| {
        (5..=12).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

fn parse_positive_u32(raw: &str, label: &str) -> Result<u32, String> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{label} must be a positive integer"));
    }
    let value = raw
        .parse::<u32>()
        .map_err(|_| format!("{label} must be a positive integer"))?;
    if value == 0 {
        return Err(format!("{label} must be a positive integer"));
    }
    Ok(value)
}

fn is_canonical_positive_u32(raw: &str) -> bool {
    if raw.is_empty() || raw.starts_with('0') || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    raw.parse::<u32>().is_ok_and(|v| v > 0)
}

/// Validates a canonical segment cache key:
/// `segments:<imdbId>:s<season>e<episode>` or `segments:<imdbId>:movie`.
pub fn is_valid_segments_key(key: &str) -> bool {
    let Some(rest) = key.strip_prefix("segments:") else {
        return false;
    };
    let Some((imdb_id, suffix)) = rest.split_once(':') else {
        return false;
    };
    if !is_valid_imdb_id(imdb_id) {
        return false;
    }
    if suffix == "movie" {
        return true;
    }
    let Some(after_s) = suffix.strip_prefix('s') else {
        return false;
    };
    let Some((season, episode)) = after_s.split_once('e') else {
        return false;
    };
    is_canonical_positive_u32(season) && is_canonical_positive_u32(episode)
}

fn parse_is_movie(raw: Option<&str>) -> Result<bool, String> {
    let Some(val) = raw else {
        return Ok(false);
    };
    if val.is_empty() || val == "0" || val.eq_ignore_ascii_case("false") {
        return Ok(false);
    }
    if val == "1" || val.eq_ignore_ascii_case("true") {
        return Ok(true);
    }
    Err("Invalid isMovie parameter".to_owned())
}

/// Validates HTTP/IPC parameters for `/v1/meta/segments` and `meta.segments`.
pub fn parse_segments_query(
    imdb_id: Option<&str>,
    season: Option<&str>,
    episode: Option<&str>,
    is_movie: Option<&str>,
) -> Result<SegmentsQuery, String> {
    let raw_id = imdb_id.unwrap_or_default();
    if !is_valid_imdb_id(raw_id) {
        return Err("Invalid imdbId: expected tt followed by 5 to 12 digits".to_owned());
    }
    let movie = parse_is_movie(is_movie)?;
    if movie {
        return Ok(SegmentsQuery {
            imdb_id: raw_id.to_owned(),
            season: None,
            episode: None,
            is_movie: true,
        });
    }
    let s = parse_positive_u32(season.unwrap_or_default(), "season")?;
    let e = parse_positive_u32(episode.unwrap_or_default(), "episode")?;
    Ok(SegmentsQuery {
        imdb_id: raw_id.to_owned(),
        season: Some(s),
        episode: Some(e),
        is_movie: false,
    })
}

fn parse_ms_value(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        return (u <= MAX_SAFE_UINT).then_some(u);
    }
    let f = val.as_f64()?;
    if !f.is_finite() || f < 0.0 || f.fract() != 0.0 || f > MAX_SAFE_UINT as f64 {
        return None;
    }
    Some(f as u64)
}

fn parse_window(val: &Value, start_key: &str, end_key: &str) -> Option<SegmentWindow> {
    let obj = val.as_object()?;
    let start_ms = parse_ms_value(obj.get(start_key)?)?;
    let end_ms = parse_ms_value(obj.get(end_key)?)?;
    if start_ms >= end_ms {
        return None;
    }
    Some(SegmentWindow { start_ms, end_ms })
}

fn parse_strict_cached_window(
    obj: &Map<String, Value>,
    camel_key: &str,
    snake_key: &str,
) -> Result<Option<SegmentWindow>, ()> {
    let Some(val) = obj.get(camel_key).or_else(|| obj.get(snake_key)) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    parse_window(val, "startMs", "endMs")
        .or_else(|| parse_window(val, "start_ms", "end_ms"))
        .map(Some)
        .ok_or(())
}

fn parse_strict_cached_bool(
    obj: &Map<String, Value>,
    camel_key: &str,
    snake_key: &str,
) -> Result<bool, ()> {
    let Some(val) = obj.get(camel_key).or_else(|| obj.get(snake_key)) else {
        return Ok(false);
    };
    if val.is_null() {
        return Ok(false);
    }
    val.as_bool().ok_or(())
}

/// Parses and strictly validates an upstream IntroDB JSON response body.
///
/// Invalid individual segment entries (`start_ms < 0`, `start_ms >= end_ms`, non-numeric)
/// are discarded rather than accepted. Returns `None` when the body is oversized, not a JSON
/// object, disagrees on `imdb_id`, or contains no valid segments or absence flags.
pub fn parse_introdb_response(body: &[u8], query: &SegmentsQuery) -> Option<SegmentsData> {
    if body.is_empty() || (body.len() as u64) > MAX_INTRODB_RESPONSE_BYTES {
        return None;
    }
    let root: Value = serde_json::from_slice(body).ok()?;
    let obj = root.as_object()?;

    if let Some(resp_id) = obj.get("imdb_id").and_then(Value::as_str)
        && !resp_id.is_empty()
        && !resp_id.eq_ignore_ascii_case(&query.imdb_id)
    {
        return None;
    }

    let data = SegmentsData {
        intro: obj
            .get("intro")
            .and_then(|v| parse_window(v, "start_ms", "end_ms")),
        recap: obj
            .get("recap")
            .and_then(|v| parse_window(v, "start_ms", "end_ms")),
        outro: obj
            .get("outro")
            .and_then(|v| parse_window(v, "start_ms", "end_ms")),
        post_credits: obj
            .get("post_credits")
            .and_then(|v| parse_window(v, "start_ms", "end_ms")),
        no_intro: obj
            .get("no_intro")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        no_recap: obj
            .get("no_recap")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        no_outro: obj
            .get("no_outro")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    data.has_any_data().then_some(data)
}

/// Encodes normalized segments into canonical compact JSON bounded to `<= 4096` bytes.
pub fn encode_cached_segments(
    query: &SegmentsQuery,
    data: &SegmentsData,
) -> Result<Vec<u8>, String> {
    if !is_valid_imdb_id(&query.imdb_id) {
        return Err("Invalid imdbId".to_owned());
    }
    if !data.has_any_data() {
        return Err("Segments payload has no data to cache".to_owned());
    }
    let valid_window = |w: Option<SegmentWindow>| {
        w.is_none_or(|seg| seg.start_ms < seg.end_ms && seg.end_ms <= MAX_SAFE_UINT)
    };
    if !valid_window(data.intro)
        || !valid_window(data.recap)
        || !valid_window(data.outro)
        || !valid_window(data.post_credits)
    {
        return Err("Invalid segment timestamps".to_owned());
    }
    let rec = CachedSegmentsRecord {
        imdb_id: query.imdb_id.clone(),
        season: query.season,
        episode: query.episode,
        is_movie: query.is_movie,
        intro: data.intro,
        recap: data.recap,
        outro: data.outro,
        post_credits: data.post_credits,
        no_intro: data.no_intro,
        no_recap: data.no_recap,
        no_outro: data.no_outro,
    };
    let raw = serde_json::to_vec(&rec).map_err(|e| format!("encode segments cache: {e}"))?;
    if raw.len() > MAX_SEGMENTS_CACHE_BYTES {
        return Err(format!(
            "Segments cache payload exceeds {MAX_SEGMENTS_CACHE_BYTES} bytes"
        ));
    }
    Ok(raw)
}

fn check_cached_identity(obj: &Map<String, Value>, query: &SegmentsQuery) -> bool {
    if let Some(id_val) = obj.get("imdbId").or_else(|| obj.get("imdb_id")) {
        let Some(id_str) = id_val.as_str() else {
            return false;
        };
        if id_str != query.imdb_id {
            return false;
        }
    }
    if let Some(movie_val) = obj.get("isMovie").or_else(|| obj.get("is_movie"))
        && movie_val.as_bool() != Some(query.is_movie)
    {
        return false;
    }
    if query.is_movie {
        if let Some(s) = obj.get("season")
            && !s.is_null()
        {
            return false;
        }
        if let Some(e) = obj.get("episode")
            && !e.is_null()
        {
            return false;
        }
    } else {
        if let Some(s) = obj.get("season")
            && s.as_u64() != query.season.map(u64::from)
        {
            return false;
        }
        if let Some(e) = obj.get("episode")
            && e.as_u64() != query.episode.map(u64::from)
        {
            return false;
        }
    }
    true
}

/// Strictly decodes and validates a cached or peer-supplied segments JSON payload (`<= 4096` bytes).
pub fn decode_cached_segments_for_query(raw: &[u8], query: &SegmentsQuery) -> Option<SegmentsData> {
    if raw.is_empty() || raw.len() > MAX_SEGMENTS_CACHE_BYTES {
        return None;
    }
    let root: Value = serde_json::from_slice(raw).ok()?;
    let obj = root.as_object()?;
    if !check_cached_identity(obj, query) {
        return None;
    }
    let data = SegmentsData {
        intro: parse_strict_cached_window(obj, "intro", "intro").ok()?,
        recap: parse_strict_cached_window(obj, "recap", "recap").ok()?,
        outro: parse_strict_cached_window(obj, "outro", "outro").ok()?,
        post_credits: parse_strict_cached_window(obj, "postCredits", "post_credits").ok()?,
        no_intro: parse_strict_cached_bool(obj, "noIntro", "no_intro").ok()?,
        no_recap: parse_strict_cached_bool(obj, "noRecap", "no_recap").ok()?,
        no_outro: parse_strict_cached_bool(obj, "noOutro", "no_outro").ok()?,
    };
    data.has_any_data().then_some(data)
}

/// Fetches segments from clearnet IntroDB (`GET <base>/segments?...`) with a bounded 5s timeout
/// and bounded payload size. Returns `None` on HTTP errors, timeouts, or invalid responses.
pub async fn fetch_introdb_segments(
    query: &SegmentsQuery,
    config: &IntroDbConfig,
) -> Option<SegmentsData> {
    if config.base_url.trim().is_empty() {
        return None;
    }
    let url = query.upstream_url(&config.base_url);
    let reply = send(
        &url,
        SendOptions {
            timeout: config.timeout,
            max_bytes: Some(MAX_INTRODB_RESPONSE_BYTES),
            allow_private: config.allow_private,
            ..Default::default()
        },
    )
    .await
    .ok()?;
    if reply.status != 200 {
        return None;
    }
    parse_introdb_response(reply.body.as_bytes(), query)
}

fn write_private_file(path: &Path, data: &[u8]) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| format!("open {}: {e}", path.display()))?;
        f.write_all(data)
            .map_err(|e| format!("write {}: {e}", path.display()))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::write(path, data).map_err(|e| format!("write {}: {e}", path.display()))
    }
}

/// Flat bounded disk LRU cache under `<storage>/meta-segments-cache/` (`<blake2b(key)>.json`).
///
/// Mirrors `CardDiskCache`: stores compact normalized JSON payloads (`<= 4096` bytes) on disk
/// with only 64-hex key hashes tracked in RAM, surviving restarts and serving P2P peers over
/// `peartube/meta-query/v1`.
pub struct SegmentsDiskCache {
    dir: PathBuf,
    max_entries: usize,
    tmp_seq: AtomicU64,
    order: Mutex<VecDeque<String>>,
}

impl SegmentsDiskCache {
    pub fn open(dir: PathBuf, max_entries: usize) -> Arc<Self> {
        let cache = Arc::new(Self {
            dir,
            max_entries: max_entries.max(16),
            tmp_seq: AtomicU64::new(0),
            order: Mutex::new(VecDeque::new()),
        });
        cache.load_existing();
        cache
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn len(&self) -> usize {
        lock(&self.order).len()
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.order).is_empty()
    }

    fn key_hash(cache_key: &str) -> Option<String> {
        art_hash_hex(cache_key.as_bytes()).ok()
    }

    fn entry_path(&self, hash: &str) -> PathBuf {
        self.dir.join(format!("{hash}.json"))
    }

    fn touch_locked(order: &mut VecDeque<String>, hash: &str) {
        if let Some(pos) = order.iter().position(|h| h == hash) {
            let _ = order.remove(pos);
        }
        order.push_back(hash.to_owned());
    }

    fn evict_locked(&self, order: &mut VecDeque<String>) -> Vec<String> {
        let mut evicted = Vec::new();
        while order.len() > self.max_entries {
            if let Some(oldest) = order.pop_front() {
                evicted.push(oldest);
            }
        }
        evicted
    }

    fn purge_hash(&self, hash: &str) {
        {
            let mut order = lock(&self.order);
            if let Some(pos) = order.iter().position(|h| h == hash) {
                let _ = order.remove(pos);
            }
        }
        let _ = fs::remove_file(self.entry_path(hash));
    }

    fn load_existing(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut items: Vec<(String, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.contains(".tmp.") || name_str.ends_with(".tmp") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(stem) = name_str.strip_suffix(".json") else {
                continue;
            };
            let lower = stem.to_ascii_lowercase();
            if !is_hex64(&lower) {
                continue;
            }
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                if meta.len() == 0 || (meta.len() as usize) > MAX_SEGMENTS_CACHE_BYTES {
                    let _ = fs::remove_file(entry.path());
                    continue;
                }
                let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
                items.push((lower, mtime));
            }
        }
        items.sort_by_key(|(_, mtime)| *mtime);
        let evicted = {
            let mut order = lock(&self.order);
            for (h, _) in items {
                order.push_back(h);
            }
            self.evict_locked(&mut order)
        };
        for h in evicted {
            let _ = fs::remove_file(self.entry_path(&h));
        }
    }

    /// Reads and validates a cached segments payload for `query`. Corrupt files are purged.
    pub fn get(&self, query: &SegmentsQuery) -> Option<SegmentsData> {
        let key = query.cache_key();
        let hash = Self::key_hash(&key)?;
        let raw = fs::read(self.entry_path(&hash)).ok()?;
        match decode_cached_segments_for_query(&raw, query) {
            Some(data) => {
                let mut order = lock(&self.order);
                Self::touch_locked(&mut order, &hash);
                Some(data)
            }
            None => {
                self.purge_hash(&hash);
                None
            }
        }
    }

    /// Reads raw validated cached JSON bytes by canonical cache key (for P2P peer serving).
    pub fn get_raw(&self, cache_key: &str) -> Option<Vec<u8>> {
        if !is_valid_segments_key(cache_key) {
            return None;
        }
        let hash = Self::key_hash(cache_key)?;
        let raw = fs::read(self.entry_path(&hash)).ok()?;
        if raw.is_empty() || raw.len() > MAX_SEGMENTS_CACHE_BYTES {
            self.purge_hash(&hash);
            return None;
        }
        let mut order = lock(&self.order);
        Self::touch_locked(&mut order, &hash);
        Some(raw)
    }

    /// Atomically persists validated normalized segments for `query` (`<= 4096` bytes).
    pub fn put(&self, query: &SegmentsQuery, data: &SegmentsData) -> Result<Vec<u8>, String> {
        let encoded = encode_cached_segments(query, data)?;
        self.put_raw(&query.cache_key(), &encoded)?;
        Ok(encoded)
    }

    /// Atomically persists pre-validated raw JSON bytes under `cache_key` (`<= 4096` bytes).
    pub fn put_raw(&self, cache_key: &str, raw: &[u8]) -> Result<(), String> {
        if !is_valid_segments_key(cache_key) {
            return Err("Invalid segments cache key".to_owned());
        }
        if raw.is_empty() || raw.len() > MAX_SEGMENTS_CACHE_BYTES {
            return Err(format!(
                "Segments cache payload must be 1..={MAX_SEGMENTS_CACHE_BYTES} bytes"
            ));
        }
        let hash = Self::key_hash(cache_key)
            .ok_or_else(|| "Failed to hash segments cache key".to_owned())?;
        fs::create_dir_all(&self.dir).map_err(|e| format!("create segments cache dir: {e}"))?;
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let tmp = self
            .dir
            .join(format!("{hash}.tmp.{}.{seq}", std::process::id()));
        if let Err(err) = write_private_file(&tmp, raw) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = fs::rename(&tmp, self.entry_path(&hash)) {
            let _ = fs::remove_file(&tmp);
            return Err(format!("rename segments cache file: {err}"));
        }
        let evicted = {
            let mut order = lock(&self.order);
            Self::touch_locked(&mut order, &hash);
            self.evict_locked(&mut order)
        };
        for h in evicted {
            let _ = fs::remove_file(self.entry_path(&h));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;

    #[test]
    fn validates_imdb_ids_and_segments_keys() {
        assert!(is_valid_imdb_id("tt0903747"));
        assert!(is_valid_imdb_id("tt12345"));
        assert!(is_valid_imdb_id("tt123456789012"));
        assert!(!is_valid_imdb_id(""));
        assert!(!is_valid_imdb_id("tt1234"));
        assert!(!is_valid_imdb_id("tt1234567890123"));
        assert!(!is_valid_imdb_id("TT0903747"));
        assert!(!is_valid_imdb_id("nm0903747"));
        assert!(!is_valid_imdb_id("tt0903747 "));

        assert!(is_valid_segments_key("segments:tt0903747:s1e1"));
        assert!(is_valid_segments_key("segments:tt0133093:movie"));
        assert!(!is_valid_segments_key("segments:tt0903747:s0e1"));
        assert!(!is_valid_segments_key("segments:tt0903747:s01e1"));
        assert!(!is_valid_segments_key("segments:tt0903747:s1e0"));
        assert!(!is_valid_segments_key("segments:bad:movie"));
        assert!(!is_valid_segments_key("segments:tt0903747:s1e1:extra"));
    }

    #[test]
    fn parses_tv_and_movie_queries_and_rejects_invalid_params() {
        let tv = parse_segments_query(Some("tt0903747"), Some("1"), Some("2"), None)
            .expect("valid TV query");
        assert_eq!(tv.cache_key(), "segments:tt0903747:s1e2");
        assert_eq!(
            tv.upstream_url("https://api.introdb.app/"),
            "https://api.introdb.app/segments?imdb_id=tt0903747&season=1&episode=2"
        );

        let movie = parse_segments_query(Some("tt0133093"), None, None, Some("1"))
            .expect("valid movie query");
        assert!(movie.is_movie);
        assert_eq!(movie.season, None);
        assert_eq!(movie.episode, None);
        assert_eq!(movie.cache_key(), "segments:tt0133093:movie");
        assert_eq!(
            movie.upstream_url("https://api.introdb.app"),
            "https://api.introdb.app/segments?imdb_id=tt0133093&is_movie=true"
        );

        assert!(parse_segments_query(Some("tt1234"), Some("1"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("0"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("-1"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("1.5"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("1"), None, None).is_err());
        assert!(
            parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), Some("yes")).is_err()
        );
    }

    #[test]
    fn normalizes_introdb_json_and_rejects_bad_windows() {
        let query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None)
            .expect("valid query");
        let raw = json!({
            "imdb_id": "tt0903747",
            "season": 1,
            "episode": 1,
            "intro": { "start_ms": 2500, "end_ms": 58000, "confidence": 0.95 },
            "recap": { "start_ms": 5000, "end_ms": 5000 },
            "outro": { "start_ms": -10, "end_ms": 1000 },
            "post_credits": { "start_ms": 0, "end_ms": 12000 },
            "no_intro": false,
            "no_recap": true,
            "no_outro": false
        });
        let bytes = serde_json::to_vec(&raw).expect("serialize");
        let data = parse_introdb_response(&bytes, &query).expect("valid IntroDB response");
        assert_eq!(
            data.intro,
            Some(SegmentWindow {
                start_ms: 2500,
                end_ms: 58000
            })
        );
        assert_eq!(data.recap, None);
        assert_eq!(data.outro, None);
        assert_eq!(
            data.post_credits,
            Some(SegmentWindow {
                start_ms: 0,
                end_ms: 12000
            })
        );
        assert!(!data.no_intro);
        assert!(data.no_recap);
        assert!(!data.no_outro);

        // Mismatched imdb_id rejected
        let wrong_id = serde_json::to_vec(&json!({
            "imdb_id": "tt0000001",
            "intro": { "start_ms": 1000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_response(&wrong_id, &query).is_none());

        // Empty data (all null / false) returns None
        let empty = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": null,
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        }))
        .expect("serialize");
        assert!(parse_introdb_response(&empty, &query).is_none());
    }

    #[test]
    fn disk_cache_roundtrip_persistence_and_size_bound() {
        let dir = TempDir::new().expect("tempdir");
        let query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None)
            .expect("valid query");
        let data = SegmentsData {
            intro: Some(SegmentWindow {
                start_ms: 2500,
                end_ms: 58000,
            }),
            recap: None,
            outro: None,
            post_credits: None,
            no_intro: false,
            no_recap: false,
            no_outro: true,
        };

        let cache = SegmentsDiskCache::open(dir.path().to_path_buf(), 32);
        let encoded = cache.put(&query, &data).expect("put segments");
        assert!(encoded.len() <= MAX_SEGMENTS_CACHE_BYTES);
        assert_eq!(cache.get(&query), Some(data.clone()));

        // Oversized payload is refused
        let huge = vec![b' '; MAX_SEGMENTS_CACHE_BYTES + 1];
        assert!(cache.put_raw(&query.cache_key(), &huge).is_err());

        // Persists across cache reopen
        let reopened = SegmentsDiskCache::open(dir.path().to_path_buf(), 32);
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.get(&query), Some(data));
    }
}
