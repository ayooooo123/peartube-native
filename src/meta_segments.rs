//! IntroDB segment lookup, normalization, coalescing, and bounded local disk LRU cache.
//!
//! Fetches skip-segment timestamps (`intro`, `recap`, `outro`, `postCredits`) and
//! community absence flags (`noIntro`, `noRecap`, `noOutro`) from `api.introdb.app`
//! (data licensed under ODbL 1.0) and caches normalized v1 JSON records (`<= 4096` bytes)
//! under `<storage>/meta-segments-cache/` for local reuse and P2P peer mesh sharing.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::watch;
use url::Url;

use crate::art::{SendOptions, send};
use crate::meta_wire::{MAX_SAFE_UINT, art_hash_hex};
use crate::protocol::is_hex64;

/// Default clearnet IntroDB API origin (keyless).
pub const DEFAULT_INTRODB_BASE_URL: &str = "https://api.introdb.app";

/// Hard timeout for clearnet IntroDB lookups (5 seconds).
pub const INTRODB_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum byte size of a cached or peer-exchanged normalized segments JSON record.
pub const MAX_SEGMENTS_CACHE_BYTES: usize = 4096;

/// Maximum byte size accepted from an upstream IntroDB HTTP response body (64 KiB).
pub const MAX_INTRODB_RESPONSE_BYTES: u64 = 64 * 1024;

/// Positive segment cache TTL (7 days in milliseconds).
pub const SEGMENTS_POSITIVE_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Negative (documented all-null 200) local-only segment cache TTL (6 hours in milliseconds).
pub const SEGMENTS_NEGATIVE_TTL_MS: u64 = 6 * 60 * 60 * 1000;

/// Short bounded in-memory retry delay after transient upstream failures (404/5xx/timeout/malformed).
pub const SEGMENTS_TRANSIENT_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Maximum number of transient failure backoff entries kept in RAM.
const MAX_TRANSIENT_BACKOFF_ENTRIES: usize = 512;

/// Maximum HTTP redirects followed for an IntroDB lookup.
const MAX_INTRODB_REDIRECTS: u8 = 5;

/// Upper bound on any segment timestamp (24 hours in milliseconds).
pub const MAX_SEGMENT_MS: u64 = 24 * 60 * 60 * 1000;

/// Maximum allowed season / episode index (matches `^[1-9]\d{0,3}$`).
pub const MAX_SEASON_OR_EPISODE: u32 = 9_999;

/// Default local disk LRU entry cap for worklet / mobile nodes.
pub const DEFAULT_WORKLET_SEGMENTS_CACHE_MAX: usize = 2_000;

/// Expanded local disk LRU entry cap for worklet / mobile nodes with `seedFullMetadata`.
pub const SEED_WORKLET_SEGMENTS_CACHE_MAX: usize = 10_000;

/// Default local disk LRU entry cap for relay / desktop nodes.
pub const DEFAULT_RELAY_SEGMENTS_CACHE_MAX: usize = 8_000;

/// Expanded local disk LRU entry cap for relay / desktop nodes with `seedFullMetadata`.
pub const SEED_RELAY_SEGMENTS_CACHE_MAX: usize = 32_000;

/// Default local disk LRU byte cap for worklet / mobile nodes (4 MiB).
pub const DEFAULT_WORKLET_SEGMENTS_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// Expanded local disk LRU byte cap for worklet / mobile nodes with `seedFullMetadata` (16 MiB).
pub const SEED_WORKLET_SEGMENTS_CACHE_BYTES: usize = 16 * 1024 * 1024;

/// Default local disk LRU byte cap for relay / desktop nodes (16 MiB).
pub const DEFAULT_RELAY_SEGMENTS_CACHE_BYTES: usize = 16 * 1024 * 1024;

/// Expanded local disk LRU byte cap for relay / desktop nodes with `seedFullMetadata` (64 MiB).
pub const SEED_RELAY_SEGMENTS_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Computes the `(max_entries, max_bytes)` disk cache limits matching JS `createMetaCaches`.
pub const fn segments_cache_limits(worklet: bool, seed_full: bool) -> (usize, usize) {
    match (worklet, seed_full) {
        (true, false) => (
            DEFAULT_WORKLET_SEGMENTS_CACHE_MAX,
            DEFAULT_WORKLET_SEGMENTS_CACHE_BYTES,
        ),
        (true, true) => (
            SEED_WORKLET_SEGMENTS_CACHE_MAX,
            SEED_WORKLET_SEGMENTS_CACHE_BYTES,
        ),
        (false, false) => (
            DEFAULT_RELAY_SEGMENTS_CACHE_MAX,
            DEFAULT_RELAY_SEGMENTS_CACHE_BYTES,
        ),
        (false, true) => (
            SEED_RELAY_SEGMENTS_CACHE_MAX,
            SEED_RELAY_SEGMENTS_CACHE_BYTES,
        ),
    }
}

/// Current wall-clock time in Unix epoch milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

fn env_introdb_base_url() -> Option<String> {
    std::env::var("PEARTUBE_INTRODB_URL")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// Configuration for upstream IntroDB HTTP requests (injectable in tests).
#[derive(Debug, Clone)]
pub struct IntroDbConfig {
    pub base_url: String,
    pub timeout: Duration,
    pub allow_private: bool,
    pub transient_retry_delay: Duration,
}

impl Default for IntroDbConfig {
    fn default() -> Self {
        Self {
            base_url: env_introdb_base_url().unwrap_or_else(|| DEFAULT_INTRODB_BASE_URL.to_owned()),
            timeout: INTRODB_TIMEOUT,
            allow_private: crate::ssrf::private_urls_allowed(),
            transient_retry_delay: SEGMENTS_TRANSIENT_RETRY_DELAY,
        }
    }
}

impl IntroDbConfig {
    /// Resolves the effective IntroDB base URL (`base_url` -> `PEARTUBE_INTRODB_URL` -> default),
    /// trimming whitespace and trailing slashes.
    pub fn effective_base_url(&self) -> String {
        let raw = if !self.base_url.trim().is_empty() {
            self.base_url.trim().to_owned()
        } else {
            env_introdb_base_url().unwrap_or_else(|| DEFAULT_INTRODB_BASE_URL.to_owned())
        };
        raw.trim_end_matches('/').to_owned()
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
        let base = base_url.trim().trim_end_matches('/');
        if base.is_empty() {
            return String::new();
        }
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

/// Single millisecond time window (`0 <= start_ms < end_ms <= MAX_SEGMENT_MS`).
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
            season: if query.is_movie { None } else { query.season },
            episode: if query.is_movie { None } else { query.episode },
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

/// Wire and disk cached segments record (`v: 1`, `<= 4096` bytes), matching JS `encodeSegmentsCacheRecord`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedSegmentsRecord {
    pub v: u8,
    pub id: String,
    pub imdb_id: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub is_movie: bool,
    pub intro: Option<SegmentWindow>,
    pub recap: Option<SegmentWindow>,
    pub outro: Option<SegmentWindow>,
    pub post_credits: Option<SegmentWindow>,
    pub no_intro: bool,
    pub no_recap: bool,
    pub no_outro: bool,
    pub cached_at: u64,
    pub expires_at: u64,
}

impl CachedSegmentsRecord {
    pub fn query(&self) -> SegmentsQuery {
        SegmentsQuery {
            imdb_id: self.imdb_id.clone(),
            season: if self.is_movie { None } else { self.season },
            episode: if self.is_movie { None } else { self.episode },
            is_movie: self.is_movie,
        }
    }

    pub fn data(&self) -> SegmentsData {
        SegmentsData {
            intro: self.intro,
            recap: self.recap,
            outro: self.outro,
            post_credits: self.post_credits,
            no_intro: self.no_intro,
            no_recap: self.no_recap,
            no_outro: self.no_outro,
        }
    }

    pub fn has_any_data(&self) -> bool {
        self.data().has_any_data()
    }
}

/// Structured result of an upstream IntroDB lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntroDbFetchOutcome {
    pub ok: bool,
    pub found: bool,
    pub cache_negative: bool,
    pub blocked_by_privacy: bool,
    pub data: SegmentsData,
}

impl IntroDbFetchOutcome {
    fn transient_error() -> Self {
        Self {
            ok: false,
            found: false,
            cache_negative: false,
            blocked_by_privacy: false,
            data: SegmentsData::default(),
        }
    }

    fn blocked() -> Self {
        Self {
            ok: false,
            found: false,
            cache_negative: false,
            blocked_by_privacy: true,
            data: SegmentsData::default(),
        }
    }
}

/// Shared outcome delivered to coalesced concurrent callers waiting on the same cold key.
#[derive(Debug, Clone)]
pub struct CoalescedSegments {
    pub source: SegmentsSource,
    pub data: SegmentsData,
}

struct FlightEntry {
    id: u64,
    rx: watch::Receiver<Option<CoalescedSegments>>,
}

/// Leader guard for a single-flight cold segment lookup.
///
/// Removes its own flight entry at most once (guarded by both `removed` and monotonic `id`)
/// so a finished or dropped leader can never delete a successor's active flight.
pub struct FlightLeader {
    coord: Arc<SegmentsCoordinator>,
    key: String,
    id: u64,
    tx: Option<watch::Sender<Option<CoalescedSegments>>>,
    removed: bool,
}

impl FlightLeader {
    fn remove_self(&mut self) {
        if self.removed {
            return;
        }
        self.removed = true;
        let mut map = lock(&self.coord.inflight);
        if map.get(&self.key).is_some_and(|entry| entry.id == self.id) {
            map.remove(&self.key);
        }
    }

    pub fn finish(mut self, outcome: CoalescedSegments) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
        self.remove_self();
    }
}

impl Drop for FlightLeader {
    fn drop(&mut self) {
        self.remove_self();
    }
}

/// Result of joining the per-key single-flight table.
pub enum FlightSlot {
    Leader(FlightLeader),
    Waiter(watch::Receiver<Option<CoalescedSegments>>),
}

/// Coordinates per-key cold-lookup coalescing and short bounded transient failure backoff.
pub struct SegmentsCoordinator {
    next_id: AtomicU64,
    inflight: Mutex<HashMap<String, FlightEntry>>,
    transient_backoff: Mutex<VecDeque<(String, Instant)>>,
}

impl SegmentsCoordinator {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU64::new(1),
            inflight: Mutex::new(HashMap::new()),
            transient_backoff: Mutex::new(VecDeque::new()),
        })
    }

    /// Returns `true` while `key` is within a short retry delay after a transient upstream error.
    pub fn is_in_transient_backoff(&self, key: &str) -> bool {
        let mut q = lock(&self.transient_backoff);
        let Some(pos) = q.iter().position(|(k, _)| k == key) else {
            return false;
        };
        let now = Instant::now();
        if q[pos].1 > now {
            return true;
        }
        let _ = q.remove(pos);
        false
    }

    /// Records a short bounded retry delay for `key` after a 404 / 5xx / timeout / malformed response.
    pub fn record_transient_failure(&self, key: &str, delay: Duration) {
        if delay.is_zero() {
            return;
        }
        let Some(until) = Instant::now().checked_add(delay) else {
            return;
        };
        let mut q = lock(&self.transient_backoff);
        if let Some(pos) = q.iter().position(|(k, _)| k == key) {
            let _ = q.remove(pos);
        }
        while q.len() >= MAX_TRANSIENT_BACKOFF_ENTRIES {
            let _ = q.pop_front();
        }
        q.push_back((key.to_owned(), until));
    }

    /// Clears any transient backoff for `key` once an authoritative response arrives.
    pub fn clear_transient_failure(&self, key: &str) {
        let mut q = lock(&self.transient_backoff);
        if let Some(pos) = q.iter().position(|(k, _)| k == key) {
            let _ = q.remove(pos);
        }
    }

    /// Claims leadership for `key` or attaches a waiter to the active in-flight lookup.
    pub fn begin_or_join(self: &Arc<Self>, key: &str) -> FlightSlot {
        let mut map = lock(&self.inflight);
        if let Some(entry) = map.get(key) {
            return FlightSlot::Waiter(entry.rx.clone());
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(None);
        map.insert(key.to_owned(), FlightEntry { id, rx });
        FlightSlot::Leader(FlightLeader {
            coord: Arc::clone(self),
            key: key.to_owned(),
            id,
            tx: Some(tx),
            removed: false,
        })
    }
}

/// Waits for a coalesced in-flight result with a hard timeout; fails open to `None`.
pub async fn await_coalesced(
    mut rx: watch::Receiver<Option<CoalescedSegments>>,
    limit: Duration,
) -> Option<CoalescedSegments> {
    if let Some(res) = rx.borrow().clone() {
        return Some(res);
    }
    let _ = tokio::time::timeout(limit, rx.changed()).await;
    rx.borrow().clone()
}

/// Validates a canonical lowercase IMDb ID against `^tt[0-9]{5,12}$`.
pub fn is_valid_imdb_id(raw: &str) -> bool {
    raw.strip_prefix("tt").is_some_and(|digits| {
        (5..=12).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

fn parse_pos_int_str(raw: &str) -> Option<u32> {
    let clean = raw.trim();
    if clean.is_empty()
        || clean.len() > 4
        || clean.starts_with('0')
        || !clean.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let val = clean.parse::<u32>().ok()?;
    (1..=MAX_SEASON_OR_EPISODE).contains(&val).then_some(val)
}

/// Parses and canonicalizes a segment cache key (`segments:<imdbId>:s<season>e<episode>`
/// or `segments:<imdbId>:movie`), matching JS `parseSegmentsKey`.
pub fn parse_segments_key(raw_key: &str) -> Option<SegmentsQuery> {
    let clean = raw_key.trim().to_ascii_lowercase();
    let rest = clean.strip_prefix("segments:")?;
    let (imdb_id, suffix) = rest.split_once(':')?;
    if !is_valid_imdb_id(imdb_id) {
        return None;
    }
    if suffix == "movie" {
        return Some(SegmentsQuery {
            imdb_id: imdb_id.to_owned(),
            season: None,
            episode: None,
            is_movie: true,
        });
    }
    let after_s = suffix.strip_prefix('s')?;
    let (season_str, episode_str) = after_s.split_once('e')?;
    let season = parse_pos_int_str(season_str)?;
    let episode = parse_pos_int_str(episode_str)?;
    Some(SegmentsQuery {
        imdb_id: imdb_id.to_owned(),
        season: Some(season),
        episode: Some(episode),
        is_movie: false,
    })
}

/// Validates a segment cache key (trim + lowercase canonical check).
pub fn is_valid_segments_key(key: &str) -> bool {
    parse_segments_key(key).is_some()
}

/// Parses a boolean query flag matching JS `parseBoolFlag` (`"1"` or `"true"`, case-insensitive).
pub fn parse_bool_flag_str(raw: Option<&str>) -> bool {
    raw.is_some_and(|val| {
        let clean = val.trim();
        clean == "1" || clean.eq_ignore_ascii_case("true")
    })
}

/// Validates HTTP query parameters for `/v1/meta/segments`, matching JS `parseSegmentsRequest`.
pub fn parse_segments_query(
    imdb_id: Option<&str>,
    season: Option<&str>,
    episode: Option<&str>,
    is_movie: Option<&str>,
) -> Result<SegmentsQuery, String> {
    let clean_id = imdb_id.unwrap_or_default().trim().to_ascii_lowercase();
    if !is_valid_imdb_id(&clean_id) {
        return Err("Invalid imdbId (expected tt followed by 5-12 digits)".to_owned());
    }
    if parse_bool_flag_str(is_movie) {
        return Ok(SegmentsQuery {
            imdb_id: clean_id,
            season: None,
            episode: None,
            is_movie: true,
        });
    }
    let Some(s) = season.and_then(parse_pos_int_str) else {
        return Err(
            "season and episode must be positive integers for TV segment lookups".to_owned(),
        );
    };
    let Some(e) = episode.and_then(parse_pos_int_str) else {
        return Err(
            "season and episode must be positive integers for TV segment lookups".to_owned(),
        );
    };
    Ok(SegmentsQuery {
        imdb_id: clean_id,
        season: Some(s),
        episode: Some(e),
        is_movie: false,
    })
}

fn json_bool_flag(val: Option<&Value>) -> bool {
    match val {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_u64() == Some(1) || n.as_f64() == Some(1.0),
        Some(Value::String(s)) => parse_bool_flag_str(Some(s)),
        _ => false,
    }
}

fn json_pos_int(val: Option<&Value>) -> Option<u32> {
    match val? {
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                let v = u32::try_from(u).ok()?;
                return (1..=MAX_SEASON_OR_EPISODE).contains(&v).then_some(v);
            }
            let f = n.as_f64()?;
            if !f.is_finite() || f.fract() != 0.0 || f < 1.0 || f > MAX_SEASON_OR_EPISODE as f64 {
                return None;
            }
            Some(f as u32)
        }
        Value::String(s) => parse_pos_int_str(s),
        _ => None,
    }
}

/// Validates JSON IPC parameters for `meta.segments`, accepting both camelCase and snake_case keys.
pub fn parse_segments_json(params: &Value) -> Result<SegmentsQuery, String> {
    let raw_id = params
        .get("imdbId")
        .or_else(|| params.get("imdb_id"))
        .and_then(|v| match v {
            Value::String(s) => Some(s.trim().to_ascii_lowercase()),
            _ => None,
        })
        .unwrap_or_default();
    if !is_valid_imdb_id(&raw_id) {
        return Err("Invalid imdbId (expected tt followed by 5-12 digits)".to_owned());
    }
    if json_bool_flag(params.get("isMovie").or_else(|| params.get("is_movie"))) {
        return Ok(SegmentsQuery {
            imdb_id: raw_id,
            season: None,
            episode: None,
            is_movie: true,
        });
    }
    let Some(s) = json_pos_int(params.get("season")) else {
        return Err(
            "season and episode must be positive integers for TV segment lookups".to_owned(),
        );
    };
    let Some(e) = json_pos_int(params.get("episode")) else {
        return Err(
            "season and episode must be positive integers for TV segment lookups".to_owned(),
        );
    };
    Ok(SegmentsQuery {
        imdb_id: raw_id,
        season: Some(s),
        episode: Some(e),
        is_movie: false,
    })
}

fn parse_strict_safe_uint(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        return (u <= MAX_SAFE_UINT).then_some(u);
    }
    let f = val.as_f64()?;
    if !f.is_finite() || f.fract() != 0.0 || f < 0.0 || f > MAX_SAFE_UINT as f64 {
        return None;
    }
    Some(f as u64)
}

fn parse_non_contradictory_alias<T, F>(
    obj: &Map<String, Value>,
    primary: &str,
    alias: &str,
    parse: F,
) -> Result<Option<T>, ()>
where
    T: PartialEq,
    F: Fn(&Value) -> Result<T, ()>,
{
    match (obj.get(primary), obj.get(alias)) {
        (None, None) => Ok(None),
        (Some(v), None) | (None, Some(v)) => parse(v).map(Some),
        (Some(v1), Some(v2)) => {
            let a = parse(v1)?;
            let b = parse(v2)?;
            if a == b { Ok(Some(a)) } else { Err(()) }
        }
    }
}

fn parse_upstream_span_value(val: &Value) -> Result<Option<SegmentWindow>, ()> {
    if val.is_null() {
        return Ok(None);
    }
    normalize_segment_span(val).map(Some).ok_or(())
}

fn parse_strict_wire_span_field(
    obj: &Map<String, Value>,
    key: &str,
) -> Result<Option<SegmentWindow>, ()> {
    let val = obj.get(key).ok_or(())?;
    if val.is_null() {
        return Ok(None);
    }
    let span = val.as_object().ok_or(())?;
    let start_ms = span
        .get("startMs")
        .and_then(parse_strict_safe_uint)
        .ok_or(())?;
    let end_ms = span
        .get("endMs")
        .and_then(parse_strict_safe_uint)
        .ok_or(())?;
    if start_ms >= end_ms || end_ms > MAX_SEGMENT_MS {
        return Err(());
    }
    Ok(Some(SegmentWindow { start_ms, end_ms }))
}

fn parse_required_wire_bool(obj: &Map<String, Value>, key: &str) -> Result<bool, ()> {
    obj.get(key).and_then(Value::as_bool).ok_or(())
}

fn parse_upstream_ms_bound(val: &Value) -> Result<u64, ()> {
    let f = val.as_f64().ok_or(())?;
    if !f.is_finite() || f < 0.0 || f > MAX_SEGMENT_MS as f64 {
        return Err(());
    }
    let rounded = f.round() as u64;
    if rounded > MAX_SEGMENT_MS {
        return Err(());
    }
    Ok(rounded)
}

/// Normalizes a single `{ startMs/start_ms, endMs/end_ms }` upstream span matching JS `normalizeSegmentSpan`.
pub fn normalize_segment_span(raw: &Value) -> Option<SegmentWindow> {
    let obj = raw.as_object()?;
    let start_ms =
        parse_non_contradictory_alias(obj, "startMs", "start_ms", parse_upstream_ms_bound)
            .ok()??;
    let end_ms =
        parse_non_contradictory_alias(obj, "endMs", "end_ms", parse_upstream_ms_bound).ok()??;
    if start_ms >= end_ms || end_ms > MAX_SEGMENT_MS {
        return None;
    }
    Some(SegmentWindow { start_ms, end_ms })
}

struct UpstreamIdentityPresence {
    has_imdb: bool,
    has_media_type: bool,
    has_is_movie: bool,
    has_int_coords: bool,
}

fn check_upstream_identity(
    obj: &Map<String, Value>,
    query: &SegmentsQuery,
) -> Option<UpstreamIdentityPresence> {
    let imdb = parse_non_contradictory_alias(obj, "imdb_id", "imdbId", |v| {
        let s = v.as_str().ok_or(())?;
        let clean = s.trim().to_ascii_lowercase();
        if clean.is_empty() || clean != query.imdb_id {
            return Err(());
        }
        Ok(clean)
    })
    .ok()?;

    let media_type = parse_non_contradictory_alias(obj, "media_type", "mediaType", |v| {
        let s = v.as_str().ok_or(())?;
        let clean = s.trim().to_ascii_lowercase();
        let valid = if query.is_movie {
            clean == "movie"
        } else {
            matches!(clean.as_str(), "tv" | "series" | "episode")
        };
        if !valid {
            return Err(());
        }
        Ok(clean)
    })
    .ok()?;

    let is_movie = parse_non_contradictory_alias(obj, "is_movie", "isMovie", |v| {
        let b = v.as_bool().ok_or(())?;
        if b != query.is_movie {
            return Err(());
        }
        Ok(b)
    })
    .ok()?;

    let has_int_coords = check_upstream_season_episode(obj, query)?;
    Some(UpstreamIdentityPresence {
        has_imdb: imdb.is_some(),
        has_media_type: media_type.is_some(),
        has_is_movie: is_movie.is_some(),
        has_int_coords,
    })
}

fn check_upstream_season_episode(obj: &Map<String, Value>, query: &SegmentsQuery) -> Option<bool> {
    if query.is_movie {
        // IntroDB's documented GET /segments response emits integer season: 0, episode: 0 for movies;
        // accept null or 0 (normalized to None in our internal envelope) and reject non-zero values.
        let season_int = match obj.get("season") {
            None => false,
            Some(v) if v.is_null() => false,
            Some(v) if parse_strict_safe_uint(v) == Some(0) => true,
            Some(_) => return None,
        };
        let ep_int = match obj.get("episode") {
            None => false,
            Some(v) if v.is_null() => false,
            Some(v) if parse_strict_safe_uint(v) == Some(0) => true,
            Some(_) => return None,
        };
        return Some(season_int && ep_int);
    }
    // TV coordinates, when supplied, must be strict integers matching query (never null or strings).
    let expected_s = query.season.map(u64::from);
    let expected_e = query.episode.map(u64::from);
    let season_present = match obj.get("season") {
        None => false,
        Some(v) if parse_strict_safe_uint(v) == expected_s => true,
        Some(_) => return None,
    };
    let ep_present = match obj.get("episode") {
        None => false,
        Some(v) if parse_strict_safe_uint(v) == expected_e => true,
        Some(_) => return None,
    };
    Some(season_present && ep_present)
}

/// Strictly parses an upstream IntroDB HTTP 200 JSON body into `(SegmentsData, is_confirmed_all_null)`.
///
/// Rejects oversized bodies, non-objects, null/mismatched identity fields, non-integer/null TV
/// coordinates, contradictory aliases, malformed spans, and non-boolean (including `null`) absence
/// flags. Accepts IntroDB's documented movie zero sentinels (`season: 0, episode: 0`) normalized to
/// `None`. Sets `is_confirmed_all_null = true` ONLY when the full documented IntroDB schema is present.
pub fn parse_introdb_body(body: &[u8], query: &SegmentsQuery) -> Option<(SegmentsData, bool)> {
    if body.is_empty() || (body.len() as u64) > MAX_INTRODB_RESPONSE_BYTES {
        return None;
    }
    let root: Value = serde_json::from_slice(body).ok()?;
    let obj = root.as_object()?;
    let identity = check_upstream_identity(obj, query)?;

    let intro = obj
        .get("intro")
        .map(parse_upstream_span_value)
        .transpose()
        .ok()?
        .flatten();
    let recap = obj
        .get("recap")
        .map(parse_upstream_span_value)
        .transpose()
        .ok()?
        .flatten();
    let outro = obj
        .get("outro")
        .map(parse_upstream_span_value)
        .transpose()
        .ok()?
        .flatten();
    let post_credits_opt = parse_non_contradictory_alias(
        obj,
        "postCredits",
        "post_credits",
        parse_upstream_span_value,
    )
    .ok()?;
    let no_intro_opt =
        parse_non_contradictory_alias(obj, "noIntro", "no_intro", |v| v.as_bool().ok_or(()))
            .ok()?;
    let no_recap_opt =
        parse_non_contradictory_alias(obj, "noRecap", "no_recap", |v| v.as_bool().ok_or(()))
            .ok()?;
    let no_outro_opt =
        parse_non_contradictory_alias(obj, "noOutro", "no_outro", |v| v.as_bool().ok_or(()))
            .ok()?;

    let data = SegmentsData {
        intro,
        recap,
        outro,
        post_credits: post_credits_opt.flatten(),
        no_intro: no_intro_opt.unwrap_or(false),
        no_recap: no_recap_opt.unwrap_or(false),
        no_outro: no_outro_opt.unwrap_or(false),
    };

    let full_documented_schema = identity.has_imdb
        && identity.has_media_type
        && identity.has_is_movie
        && identity.has_int_coords
        && obj.get("intro").is_some_and(Value::is_null)
        && obj.get("recap").is_some_and(Value::is_null)
        && obj.get("outro").is_some_and(Value::is_null)
        && post_credits_opt == Some(None)
        && no_intro_opt == Some(false)
        && no_recap_opt == Some(false)
        && no_outro_opt == Some(false);

    let confirmed_all_null = !data.has_any_data() && full_documented_schema;
    Some((data, confirmed_all_null))
}

fn validate_window_bounds(w: Option<SegmentWindow>) -> bool {
    w.is_none_or(|seg| seg.start_ms < seg.end_ms && seg.end_ms <= MAX_SEGMENT_MS)
}

/// Encodes normalized segments (positive or negative) into the canonical v1 cache/wire JSON
/// record (`<= 4096` bytes), clamping outgoing `expiresAt` to at most `cachedAt + 7d`.
pub fn encode_segments_cache_record(
    query: &SegmentsQuery,
    data: &SegmentsData,
    cached_at: Option<u64>,
    expires_at: Option<u64>,
) -> Result<Vec<u8>, String> {
    if !is_valid_imdb_id(&query.imdb_id) {
        return Err("Invalid imdbId (expected tt followed by 5-12 digits)".to_owned());
    }
    if !query.is_movie {
        let valid_pair = query
            .season
            .is_some_and(|s| (1..=MAX_SEASON_OR_EPISODE).contains(&s))
            && query
                .episode
                .is_some_and(|e| (1..=MAX_SEASON_OR_EPISODE).contains(&e));
        if !valid_pair {
            return Err(
                "season and episode must be positive integers for TV segment lookups".to_owned(),
            );
        }
    }
    if !validate_window_bounds(data.intro)
        || !validate_window_bounds(data.recap)
        || !validate_window_bounds(data.outro)
        || !validate_window_bounds(data.post_credits)
    {
        return Err("Invalid segment timestamps".to_owned());
    }
    let now = cached_at.unwrap_or_else(now_ms);
    let default_ttl = if data.has_any_data() {
        SEGMENTS_POSITIVE_TTL_MS
    } else {
        SEGMENTS_NEGATIVE_TTL_MS
    };
    let max_exp = now.saturating_add(SEGMENTS_POSITIVE_TTL_MS);
    let exp = expires_at
        .unwrap_or_else(|| now.saturating_add(default_ttl))
        .min(max_exp);
    if exp <= now {
        return Err("Segments expiresAt must be greater than cachedAt".to_owned());
    }
    let rec = CachedSegmentsRecord {
        v: 1,
        id: query.cache_key(),
        imdb_id: query.imdb_id.clone(),
        season: if query.is_movie { None } else { query.season },
        episode: if query.is_movie { None } else { query.episode },
        is_movie: query.is_movie,
        intro: data.intro,
        recap: data.recap,
        outro: data.outro,
        post_credits: data.post_credits,
        no_intro: data.no_intro,
        no_recap: data.no_recap,
        no_outro: data.no_outro,
        cached_at: now,
        expires_at: exp,
    };
    let raw = serde_json::to_vec(&rec).map_err(|e| format!("encode segments cache: {e}"))?;
    if raw.len() > MAX_SEGMENTS_CACHE_BYTES {
        return Err(format!(
            "Segments cache record exceeds {MAX_SEGMENTS_CACHE_BYTES} bytes"
        ));
    }
    Ok(raw)
}

fn check_strict_v1_identity(obj: &Map<String, Value>, key_info: &SegmentsQuery) -> bool {
    let Some(imdb_str) = obj.get("imdbId").and_then(Value::as_str) else {
        return false;
    };
    if imdb_str != key_info.imdb_id {
        return false;
    }
    if obj.get("isMovie").and_then(Value::as_bool) != Some(key_info.is_movie) {
        return false;
    }
    if key_info.is_movie {
        // v1 wire contract requires explicit `season: null, episode: null` for movies (reject omitted).
        let season_ok = obj.get("season").is_some_and(Value::is_null);
        let ep_ok = obj.get("episode").is_some_and(Value::is_null);
        return season_ok && ep_ok;
    }
    let season_ok = obj
        .get("season")
        .and_then(parse_strict_safe_uint)
        .is_some_and(|v| Some(v) == key_info.season.map(u64::from));
    let ep_ok = obj
        .get("episode")
        .and_then(parse_strict_safe_uint)
        .is_some_and(|v| Some(v) == key_info.episode.map(u64::from));
    season_ok && ep_ok
}

/// Strictly decodes and validates a cached or peer-supplied v1 segments JSON record
/// (`<= 4096` bytes) matching JS `decodeSegmentsCacheRecord` byte-for-byte:
/// - `v == 1` and exact canonical `id` matching `expected_key`
/// - explicit exact canonical `imdbId`, explicit `isMovie`, explicit `season: null, episode: null`
///   for movies and explicit integer `season`/`episode` for TV
/// - all four canonical camelCase span fields (`intro`, `recap`, `outro`, `postCredits`) present as
///   object or `null`, with strict integer `startMs`/`endMs` (no fractional rounding, no snake_case)
/// - all three required canonical camelCase boolean flags (`noIntro`, `noRecap`, `noOutro`)
/// - explicit integer `cachedAt` and `expiresAt` satisfying both 7-day bounds:
///   `expiresAt > cachedAt`, `expiresAt - cachedAt <= 7d`, `expiresAt > now`, `expiresAt <= now + 7d`
/// - non-empty data when `require_data` is `true` (P2P peer answers)
pub fn decode_segments_cache_record(
    raw: &[u8],
    now: u64,
    expected_key: Option<&str>,
    require_data: bool,
) -> Option<CachedSegmentsRecord> {
    if raw.is_empty() || raw.len() > MAX_SEGMENTS_CACHE_BYTES {
        return None;
    }
    let root: Value = serde_json::from_slice(raw).ok()?;
    let obj = root.as_object()?;
    if obj.get("v").and_then(parse_strict_safe_uint) != Some(1) {
        return None;
    }
    let id_str = obj.get("id")?.as_str()?;
    let key_info = parse_segments_key(id_str)?;
    let canonical_key = key_info.cache_key();
    if id_str != canonical_key {
        return None;
    }
    if let Some(expected) = expected_key
        && canonical_key != expected
    {
        return None;
    }
    if !check_strict_v1_identity(obj, &key_info) {
        return None;
    }
    let cached_at = obj.get("cachedAt").and_then(parse_strict_safe_uint)?;
    let expires_at = obj.get("expiresAt").and_then(parse_strict_safe_uint)?;
    if expires_at <= cached_at || expires_at - cached_at > SEGMENTS_POSITIVE_TTL_MS {
        return None;
    }
    if expires_at <= now || expires_at > now.saturating_add(SEGMENTS_POSITIVE_TTL_MS) {
        return None;
    }
    let data = SegmentsData {
        intro: parse_strict_wire_span_field(obj, "intro").ok()?,
        recap: parse_strict_wire_span_field(obj, "recap").ok()?,
        outro: parse_strict_wire_span_field(obj, "outro").ok()?,
        post_credits: parse_strict_wire_span_field(obj, "postCredits").ok()?,
        no_intro: parse_required_wire_bool(obj, "noIntro").ok()?,
        no_recap: parse_required_wire_bool(obj, "noRecap").ok()?,
        no_outro: parse_required_wire_bool(obj, "noOutro").ok()?,
    };
    if require_data && !data.has_any_data() {
        return None;
    }
    Some(CachedSegmentsRecord {
        v: 1,
        id: canonical_key,
        imdb_id: key_info.imdb_id,
        season: key_info.season,
        episode: key_info.episode,
        is_movie: key_info.is_movie,
        intro: data.intro,
        recap: data.recap,
        outro: data.outro,
        post_credits: data.post_credits,
        no_intro: data.no_intro,
        no_recap: data.no_recap,
        no_outro: data.no_outro,
        cached_at,
        expires_at,
    })
}

/// Fetches segments from clearnet IntroDB (`GET <base>/segments?...`) with a bounded 5s total
/// deadline, 64 KiB body cap, and live async `is_blocked()` check before hop 0 and before every redirect.
pub async fn fetch_introdb_segments<F, Fut>(
    query: &SegmentsQuery,
    config: &IntroDbConfig,
    mut is_blocked: F,
) -> IntroDbFetchOutcome
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    if is_blocked().await {
        return IntroDbFetchOutcome::blocked();
    }
    let base = config.effective_base_url();
    let initial_url = query.upstream_url(&base);
    if initial_url.is_empty() {
        return IntroDbFetchOutcome::transient_error();
    }
    let Ok(mut current) = Url::parse(&initial_url) else {
        return IntroDbFetchOutcome::transient_error();
    };
    let Some(deadline) = Instant::now().checked_add(config.timeout) else {
        return IntroDbFetchOutcome::transient_error();
    };
    let mut hops = 0u8;

    loop {
        if is_blocked().await {
            return IntroDbFetchOutcome::blocked();
        }
        if !matches!(current.scheme(), "http" | "https") {
            return IntroDbFetchOutcome::transient_error();
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return IntroDbFetchOutcome::transient_error();
        }
        let Ok(reply) = send(
            current.as_str(),
            SendOptions {
                timeout: remaining,
                max_bytes: Some(MAX_INTRODB_RESPONSE_BYTES),
                // Perform a single hop so we re-check effective p2pOnlyMetadata on every redirect.
                redirects: MAX_INTRODB_REDIRECTS,
                allow_private: config.allow_private,
                ..Default::default()
            },
        )
        .await
        else {
            return IntroDbFetchOutcome::transient_error();
        };

        if (300..400).contains(&reply.status)
            && hops < MAX_INTRODB_REDIRECTS
            && let Some(location) = reply.header("location")
        {
            if is_blocked().await {
                return IntroDbFetchOutcome::blocked();
            }
            let Ok(next) = current.join(location) else {
                return IntroDbFetchOutcome::transient_error();
            };
            current = next;
            hops += 1;
            continue;
        }
        return classify_introdb_reply(reply.status, reply.body.as_bytes(), query);
    }
}

fn classify_introdb_reply(status: u16, body: &[u8], query: &SegmentsQuery) -> IntroDbFetchOutcome {
    // Per IntroDB API contract, /segments never returns 404 for missing data; a normal miss
    // is HTTP 200 with well-formed all-null segment fields. Unexpected 404s, 5xx, and malformed
    // 200 bodies are treated as transient errors (short retry delay, not 6h negative cache).
    if status == 200
        && let Some((data, confirmed_all_null)) = parse_introdb_body(body, query)
    {
        if data.has_any_data() {
            return IntroDbFetchOutcome {
                ok: true,
                found: true,
                cache_negative: false,
                blocked_by_privacy: false,
                data,
            };
        }
        if confirmed_all_null {
            return IntroDbFetchOutcome {
                ok: true,
                found: false,
                cache_negative: true,
                blocked_by_privacy: false,
                data: SegmentsData::default(),
            };
        }
    }
    IntroDbFetchOutcome::transient_error()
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

struct DiskCacheState {
    max_entries: usize,
    max_bytes: usize,
    total_bytes: usize,
    /// `(key_hash, byte_len)` in LRU order (oldest first).
    order: VecDeque<(String, usize)>,
}

impl DiskCacheState {
    fn touch(&mut self, hash: &str, byte_len: usize) {
        if let Some(pos) = self.order.iter().position(|(h, _)| h == hash)
            && let Some((_, old_sz)) = self.order.remove(pos)
        {
            self.total_bytes = self.total_bytes.saturating_sub(old_sz);
        }
        self.order.push_back((hash.to_owned(), byte_len));
        self.total_bytes = self.total_bytes.saturating_add(byte_len);
    }

    fn remove(&mut self, hash: &str) {
        if let Some(pos) = self.order.iter().position(|(h, _)| h == hash)
            && let Some((_, old_sz)) = self.order.remove(pos)
        {
            self.total_bytes = self.total_bytes.saturating_sub(old_sz);
        }
    }

    fn evict(&mut self) -> Vec<String> {
        let mut evicted = Vec::new();
        while self.order.len() > self.max_entries
            || (self.max_bytes > 0 && self.total_bytes > self.max_bytes && !self.order.is_empty())
        {
            if let Some((oldest, sz)) = self.order.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(sz);
                evicted.push(oldest);
            }
        }
        evicted
    }
}

/// Flat bounded disk LRU cache under `<storage>/meta-segments-cache/` (`<blake2b(key)>.seg`).
///
/// Matches JS `createSegmentsDiskCache`: stores compact v1 JSON records (`<= 4096` bytes)
/// bounded by both entry count and total byte size, surviving restarts and serving positive
/// non-expired records to P2P peers over `peartube/meta-query/v1`.
pub struct SegmentsDiskCache {
    dir: PathBuf,
    tmp_seq: AtomicU64,
    state: Mutex<DiskCacheState>,
}

impl SegmentsDiskCache {
    pub fn open(dir: PathBuf, max_entries: usize, max_bytes: usize) -> Arc<Self> {
        let cache = Arc::new(Self {
            dir,
            tmp_seq: AtomicU64::new(0),
            state: Mutex::new(DiskCacheState {
                max_entries: max_entries.max(1),
                max_bytes: if max_bytes > 0 { max_bytes.max(512) } else { 0 },
                total_bytes: 0,
                order: VecDeque::new(),
            }),
        });
        cache.load_existing();
        cache
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn len(&self) -> usize {
        lock(&self.state).order.len()
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.state).order.is_empty()
    }

    pub fn max_entries(&self) -> usize {
        lock(&self.state).max_entries
    }

    pub fn max_bytes(&self) -> usize {
        lock(&self.state).max_bytes
    }

    pub fn total_bytes(&self) -> usize {
        lock(&self.state).total_bytes
    }

    /// Updates both entry and byte caps and evicts oldest records as needed.
    pub fn set_limits(&self, max_entries: usize, max_bytes: usize) {
        let evicted = {
            let mut st = lock(&self.state);
            st.max_entries = max_entries.max(1);
            st.max_bytes = if max_bytes > 0 { max_bytes.max(512) } else { 0 };
            st.evict()
        };
        for h in evicted {
            let _ = fs::remove_file(self.entry_path(&h));
        }
    }

    /// Deletes every cached segments record file and resets the LRU index, returning bytes freed.
    pub fn clear(&self) -> u64 {
        let items: Vec<(String, usize)> = {
            let mut st = lock(&self.state);
            st.total_bytes = 0;
            st.order.drain(..).collect()
        };
        let mut freed = 0u64;
        for (hash, size) in items {
            if fs::remove_file(self.entry_path(&hash)).is_ok() {
                freed = freed.saturating_add(size as u64);
            }
        }
        freed
    }

    fn key_hash(cache_key: &str) -> Option<String> {
        art_hash_hex(cache_key.as_bytes()).ok()
    }

    fn entry_path(&self, hash: &str) -> PathBuf {
        self.dir.join(format!("{hash}.seg"))
    }

    fn purge_hash(&self, hash: &str) {
        lock(&self.state).remove(hash);
        let _ = fs::remove_file(self.entry_path(hash));
    }

    fn load_existing(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut items: Vec<(String, usize, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str.contains(".tmp.") || name_str.ends_with(".tmp") {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(stem) = name_str.strip_suffix(".seg") else {
                continue;
            };
            let lower = stem.to_ascii_lowercase();
            if !is_hex64(&lower) {
                continue;
            }
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                let sz = meta.len() as usize;
                if sz == 0 || sz > MAX_SEGMENTS_CACHE_BYTES {
                    let _ = fs::remove_file(entry.path());
                    continue;
                }
                let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
                items.push((lower, sz, mtime));
            }
        }
        items.sort_by_key(|(_, _, mtime)| *mtime);
        let evicted = {
            let mut st = lock(&self.state);
            for (h, sz, _) in items {
                st.order.push_back((h, sz));
                st.total_bytes = st.total_bytes.saturating_add(sz);
            }
            st.evict()
        };
        for h in evicted {
            let _ = fs::remove_file(self.entry_path(&h));
        }
    }

    /// Reads and validates a cached segments record (positive or negative) by canonical key.
    /// Expired or corrupt files are purged.
    pub fn get_by_key(&self, raw_key: &str) -> Option<CachedSegmentsRecord> {
        self.get_by_key_at(raw_key, now_ms())
    }

    /// Reads and validates a cached segments record at an explicit wall-clock timestamp (for tests).
    pub fn get_by_key_at(&self, raw_key: &str, now: u64) -> Option<CachedSegmentsRecord> {
        let key_info = parse_segments_key(raw_key)?;
        let key = key_info.cache_key();
        let hash = Self::key_hash(&key)?;
        let raw = fs::read(self.entry_path(&hash)).ok()?;
        match decode_segments_cache_record(&raw, now, Some(&key), false) {
            Some(rec) => {
                lock(&self.state).touch(&hash, raw.len());
                Some(rec)
            }
            None => {
                self.purge_hash(&hash);
                None
            }
        }
    }

    /// Reads and validates a cached segments record for `query` (including non-expired negative cache hits).
    pub fn get(&self, query: &SegmentsQuery) -> Option<CachedSegmentsRecord> {
        self.get_by_key(&query.cache_key())
    }

    /// Reads a non-expired positive record (`has_any_data() == true`) encoded in canonical v1 wire format
    /// for P2P peer serving. Never serves negative or expired cache entries.
    pub fn get_positive_wire(&self, raw_key: &str) -> Option<Vec<u8>> {
        let now = now_ms();
        let rec = self.get_by_key_at(raw_key, now)?;
        if !rec.has_any_data() {
            return None;
        }
        let clamped_exp = rec
            .expires_at
            .min(now.saturating_add(SEGMENTS_POSITIVE_TTL_MS));
        encode_segments_cache_record(
            &rec.query(),
            &rec.data(),
            Some(rec.cached_at),
            Some(clamped_exp),
        )
        .ok()
    }

    /// Atomically persists validated segments (positive -> 7d TTL, negative -> 6h TTL).
    pub fn put(
        &self,
        query: &SegmentsQuery,
        data: &SegmentsData,
    ) -> Result<CachedSegmentsRecord, String> {
        let encoded = encode_segments_cache_record(query, data, None, None)?;
        self.put_encoded(&query.cache_key(), &encoded)
    }

    /// Atomically persists a [`CachedSegmentsRecord`], preserving its `cached_at` and `expires_at`.
    pub fn put_record(&self, rec: &CachedSegmentsRecord) -> Result<CachedSegmentsRecord, String> {
        let query = rec.query();
        let encoded = encode_segments_cache_record(
            &query,
            &rec.data(),
            Some(rec.cached_at),
            Some(rec.expires_at),
        )?;
        self.put_encoded(&query.cache_key(), &encoded)
    }

    /// Atomically persists pre-encoded v1 bytes after verifying wire validity and byte bounds.
    pub fn put_encoded(&self, raw_key: &str, raw: &[u8]) -> Result<CachedSegmentsRecord, String> {
        let key_info =
            parse_segments_key(raw_key).ok_or_else(|| "Invalid segments cache key".to_owned())?;
        let cache_key = key_info.cache_key();
        if raw.is_empty() || raw.len() > MAX_SEGMENTS_CACHE_BYTES {
            return Err(format!(
                "Segments cache record exceeds {MAX_SEGMENTS_CACHE_BYTES} bytes"
            ));
        }
        let decoded = decode_segments_cache_record(raw, now_ms(), Some(&cache_key), false)
            .ok_or_else(|| "Invalid or expired segments cache record".to_owned())?;
        let max_bytes = lock(&self.state).max_bytes;
        if max_bytes > 0 && raw.len() > max_bytes {
            return Ok(decoded);
        }
        let hash = Self::key_hash(&cache_key)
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
            let mut st = lock(&self.state);
            st.touch(&hash, raw.len());
            st.evict()
        };
        for h in evicted {
            let _ = fs::remove_file(self.entry_path(&h));
        }
        Ok(decoded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;

    fn pad_valid_json_to(base: &[u8], target_len: usize) -> Vec<u8> {
        assert!(base.len() <= target_len);
        let mut out = Vec::with_capacity(target_len);
        out.extend_from_slice(base);
        out.resize(target_len, b' ');
        assert!(serde_json::from_slice::<Value>(&out).is_ok());
        out
    }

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
        assert!(is_valid_segments_key("segments:TT0903747:s1e2"));
        assert!(is_valid_segments_key("segments:tt0133093:movie"));
        assert!(!is_valid_segments_key("segments:tt0903747:s0e1"));
        assert!(!is_valid_segments_key("segments:tt0903747:s01e1"));
        assert!(!is_valid_segments_key("segments:tt0903747:s1e0"));
        assert!(!is_valid_segments_key("segments:tt0903747:s10000e1"));
        assert!(!is_valid_segments_key("segments:bad:movie"));
        assert!(!is_valid_segments_key("segments:tt0903747:s1e1:extra"));
    }

    #[test]
    fn parses_tv_and_movie_queries_and_rejects_invalid_params() {
        let tv = parse_segments_query(Some(" TT0903747 "), Some("1"), Some("2"), None)
            .expect("valid TV query with uppercase/whitespace");
        assert_eq!(tv.imdb_id, "tt0903747");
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

        let json_movie = parse_segments_json(&json!({ "imdb_id": "TT0133093", "is_movie": 1 }))
            .expect("snake_case movie");
        assert_eq!(json_movie, movie);

        assert!(parse_segments_query(Some("tt1234"), Some("1"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("0"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("01"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("10000"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("-1"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("1.5"), Some("1"), None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), Some("1"), None, None).is_err());
        assert!(parse_segments_query(Some("tt0903747"), None, None, Some("maybe")).is_err());
    }

    #[test]
    fn upstream_parser_validates_identity_movie_sentinels_strict_types_and_all_null_shape() {
        let tv_query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None)
            .expect("valid TV query");
        let movie_query =
            parse_segments_query(Some("tt0133093"), None, None, Some("1")).expect("movie query");

        // Valid TV response with documented fields
        let valid_tv = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "media_type": "tv",
            "is_movie": false,
            "season": 1,
            "episode": 1,
            "intro": { "start_ms": 2500, "end_ms": 58000, "confidence": 0.95 },
            "recap": null,
            "outro": null,
            "post_credits": { "start_ms": 0, "end_ms": 12000 },
            "no_intro": false,
            "no_recap": true,
            "no_outro": false
        }))
        .expect("serialize");
        let (data, confirmed_null) =
            parse_introdb_body(&valid_tv, &tv_query).expect("valid TV response");
        assert!(!confirmed_null);
        assert_eq!(
            data.intro,
            Some(SegmentWindow {
                start_ms: 2500,
                end_ms: 58000
            })
        );
        assert_eq!(
            data.post_credits,
            Some(SegmentWindow {
                start_ms: 0,
                end_ms: 12000
            })
        );
        assert!(data.no_recap);

        // Conforming IntroDB movie response with season: 0, episode: 0 sentinels
        let valid_movie = serde_json::to_vec(&json!({
            "imdb_id": "tt0133093",
            "media_type": "movie",
            "is_movie": true,
            "season": 0,
            "episode": 0,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": { "start_ms": 7800000, "end_ms": 7890000 },
            "no_intro": true,
            "no_recap": false,
            "no_outro": false
        }))
        .expect("serialize");
        let (mdata, mnull) =
            parse_introdb_body(&valid_movie, &movie_query).expect("valid movie response");
        assert!(!mnull);
        assert_eq!(
            mdata.post_credits,
            Some(SegmentWindow {
                start_ms: 7800000,
                end_ms: 7890000
            })
        );
        assert!(mdata.no_intro);

        // Movie with non-zero season/episode rejected
        let bad_movie_season = serde_json::to_vec(&json!({
            "imdb_id": "tt0133093",
            "media_type": "movie",
            "is_movie": true,
            "season": 1,
            "episode": 0,
            "post_credits": { "start_ms": 1000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&bad_movie_season, &movie_query).is_none());

        // Wrong-episode TV response rejected
        let wrong_ep = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "season": 1,
            "episode": 2,
            "intro": { "start_ms": 1000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&wrong_ep, &tv_query).is_none());

        // Mismatched imdb_id and media_type rejected
        let wrong_id = serde_json::to_vec(&json!({
            "imdb_id": "tt0000001",
            "intro": { "start_ms": 1000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&wrong_id, &tv_query).is_none());
        let wrong_media_type = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "media_type": "movie",
            "intro": { "start_ms": 1000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&wrong_media_type, &tv_query).is_none());

        // Malformed span rejected strictly (not silently dropped)
        let bad_span = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "season": 1,
            "episode": 1,
            "intro": { "start_ms": 2500, "end_ms": 58000 },
            "recap": { "start_ms": 5000, "end_ms": 5000 }
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&bad_span, &tv_query).is_none());

        // Null or non-boolean absence flag rejected strictly
        let null_flag = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "intro": null,
            "recap": null,
            "outro": null,
            "no_intro": null
        }))
        .expect("serialize");
        assert!(parse_introdb_body(&null_flag, &tv_query).is_none());

        // Full documented all-null TV 200 -> confirmed_all_null == true -> cache_negative == true
        let all_null_tv = serde_json::to_vec(&json!({
            "imdb_id": "tt0903747",
            "media_type": "tv",
            "is_movie": false,
            "season": 1,
            "episode": 1,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": null,
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        }))
        .expect("serialize");
        let (empty_tv, tv_confirmed) =
            parse_introdb_body(&all_null_tv, &tv_query).expect("documented all-null TV 200");
        assert!(!empty_tv.has_any_data());
        assert!(tv_confirmed);
        let tv_miss_reply = classify_introdb_reply(200, &all_null_tv, &tv_query);
        assert!(tv_miss_reply.ok && !tv_miss_reply.found && tv_miss_reply.cache_negative);

        // Full documented all-null movie 200 (season: 0, episode: 0) -> cache_negative == true
        let all_null_movie = serde_json::to_vec(&json!({
            "imdb_id": "tt0133093",
            "media_type": "movie",
            "is_movie": true,
            "season": 0,
            "episode": 0,
            "intro": null,
            "recap": null,
            "outro": null,
            "post_credits": null,
            "no_intro": false,
            "no_recap": false,
            "no_outro": false
        }))
        .expect("serialize");
        let movie_miss_reply = classify_introdb_reply(200, &all_null_movie, &movie_query);
        assert!(movie_miss_reply.ok && !movie_miss_reply.found && movie_miss_reply.cache_negative);

        // Incomplete 3-null-only body must NOT be cached as 6h negative (transient instead)
        let three_null_only = br#"{"intro":null,"recap":null,"outro":null}"#;
        let three_null_reply = classify_introdb_reply(200, three_null_only, &tv_query);
        assert!(
            !three_null_reply.ok && !three_null_reply.found && !three_null_reply.cache_negative
        );

        // Null identity fields (imdb_id: null, media_type: null, is_movie: null), null/string TV
        // coordinates, and contradictory aliases are rejected strictly (transient)
        for bad_upstream in [
            json!({
                "imdb_id": null, "media_type": "tv", "is_movie": false, "season": 1, "episode": 1,
                "intro": null, "recap": null, "outro": null, "post_credits": null,
                "no_intro": false, "no_recap": false, "no_outro": false
            }),
            json!({
                "imdb_id": "tt0903747", "media_type": null, "is_movie": false, "season": 1, "episode": 1,
                "intro": null, "recap": null, "outro": null, "post_credits": null,
                "no_intro": false, "no_recap": false, "no_outro": false
            }),
            json!({
                "imdb_id": "tt0903747", "media_type": "tv", "is_movie": null, "season": 1, "episode": 1,
                "intro": null, "recap": null, "outro": null, "post_credits": null,
                "no_intro": false, "no_recap": false, "no_outro": false
            }),
            json!({
                "imdb_id": "tt0903747", "media_type": "tv", "is_movie": false, "season": null, "episode": 1,
                "intro": { "start_ms": 1000, "end_ms": 5000 }
            }),
            json!({
                "imdb_id": "tt0903747", "media_type": "tv", "is_movie": false, "season": "1", "episode": 1,
                "intro": { "start_ms": 1000, "end_ms": 5000 }
            }),
            json!({
                "imdb_id": "tt0903747", "imdbId": "tt0000001", "season": 1, "episode": 1,
                "intro": { "start_ms": 1000, "end_ms": 5000 }
            }),
            json!({
                "imdb_id": "tt0903747", "season": 1, "episode": 1,
                "no_intro": false, "noIntro": true
            }),
            json!({
                "imdb_id": "tt0903747", "season": 1, "episode": 1,
                "intro": { "start_ms": 1000, "startMs": 2000, "end_ms": 5000 }
            }),
        ] {
            let bytes = serde_json::to_vec(&bad_upstream).expect("serialize bad upstream");
            assert!(
                parse_introdb_body(&bytes, &tv_query).is_none(),
                "invalid upstream body must be rejected: {bad_upstream}"
            );
            let out = classify_introdb_reply(200, &bytes, &tv_query);
            assert!(!out.ok && !out.found && !out.cache_negative);
        }

        // Empty `{}` or unrelated JSON object is NOT confirmed all-null (treated as transient)
        let bare_obj = classify_introdb_reply(200, br#"{}"#, &tv_query);
        assert!(!bare_obj.ok && !bare_obj.found && !bare_obj.cache_negative);
        let unrelated = classify_introdb_reply(200, br#"{"status":"ok"}"#, &tv_query);
        assert!(!unrelated.ok && !unrelated.found && !unrelated.cache_negative);

        // Unexpected 404 is treated as transient (NOT 6h negative)
        let err_404 = classify_introdb_reply(404, br#"{"error":"not found"}"#, &tv_query);
        assert!(!err_404.ok && !err_404.found && !err_404.cache_negative);
    }

    #[test]
    fn wire_record_enforces_strict_v1_fields_both_7d_bounds_and_valid_json_4096_cap() {
        let query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None)
            .expect("valid query");
        let movie_query =
            parse_segments_query(Some("tt0133093"), None, None, Some("1")).expect("movie query");
        let data = SegmentsData {
            intro: Some(SegmentWindow {
                start_ms: 2500,
                end_ms: 58000,
            }),
            no_recap: true,
            ..SegmentsData::default()
        };
        let now = 1_700_000_000_000u64;
        let encoded = encode_segments_cache_record(&query, &data, Some(now), Some(now + 60_000))
            .expect("encode");
        assert!(encoded.len() <= MAX_SEGMENTS_CACHE_BYTES);

        // Exact byte-for-byte comparison with JS PR #742 `encodeSegmentsCacheRecord` canonical JSON
        let expected_tv_bytes = br#"{"v":1,"id":"segments:tt0903747:s1e1","imdbId":"tt0903747","season":1,"episode":1,"isMovie":false,"intro":{"startMs":2500,"endMs":58000},"recap":null,"outro":null,"postCredits":null,"noIntro":false,"noRecap":true,"noOutro":false,"cachedAt":1700000000000,"expiresAt":1700000060000}"#;
        assert_eq!(encoded.as_slice(), expected_tv_bytes);

        let movie_data = SegmentsData {
            post_credits: Some(SegmentWindow {
                start_ms: 7_800_000,
                end_ms: 7_890_000,
            }),
            no_intro: true,
            ..SegmentsData::default()
        };
        let encoded_movie =
            encode_segments_cache_record(&movie_query, &movie_data, Some(now), None)
                .expect("encode movie");
        let expected_movie_bytes = br#"{"v":1,"id":"segments:tt0133093:movie","imdbId":"tt0133093","season":null,"episode":null,"isMovie":true,"intro":null,"recap":null,"outro":null,"postCredits":{"startMs":7800000,"endMs":7890000},"noIntro":true,"noRecap":false,"noOutro":false,"cachedAt":1700000000000,"expiresAt":1700604800000}"#;
        assert_eq!(encoded_movie.as_slice(), expected_movie_bytes);
        assert!(
            decode_segments_cache_record(
                &encoded_movie,
                now,
                Some("segments:tt0133093:movie"),
                true
            )
            .is_some()
        );

        let encoded_neg =
            encode_segments_cache_record(&query, &SegmentsData::default(), Some(now), None)
                .expect("encode negative");
        let expected_neg_bytes = br#"{"v":1,"id":"segments:tt0903747:s1e1","imdbId":"tt0903747","season":1,"episode":1,"isMovie":false,"intro":null,"recap":null,"outro":null,"postCredits":null,"noIntro":false,"noRecap":false,"noOutro":false,"cachedAt":1700000000000,"expiresAt":1700021600000}"#;
        assert_eq!(encoded_neg.as_slice(), expected_neg_bytes);

        // Outgoing encoder clamps expiresAt to cachedAt + 7d
        let clamped_raw = encode_segments_cache_record(
            &query,
            &data,
            Some(now),
            Some(now + SEGMENTS_POSITIVE_TTL_MS + 3_600_000),
        )
        .expect("clamp outgoing ttl");
        let clamped_val: Value = serde_json::from_slice(&clamped_raw).expect("valid json");
        assert_eq!(
            clamped_val["expiresAt"],
            json!(now + SEGMENTS_POSITIVE_TTL_MS)
        );

        // Valid JSON padded with spaces to exact 4096 bytes ACCEPTED; 4097 bytes REJECTED
        let valid_4096 = pad_valid_json_to(&encoded, MAX_SEGMENTS_CACHE_BYTES);
        let valid_4097 = pad_valid_json_to(&encoded, MAX_SEGMENTS_CACHE_BYTES + 1);
        assert!(
            decode_segments_cache_record(&valid_4096, now, Some("segments:tt0903747:s1e1"), true)
                .is_some(),
            "valid JSON at exact 4096 bytes must be accepted"
        );
        assert!(
            decode_segments_cache_record(&valid_4097, now, Some("segments:tt0903747:s1e1"), true)
                .is_none(),
            "valid JSON at 4097 bytes must be rejected"
        );

        // Strict v1 rejection cases (each isolates one invalid wire condition against canonical base)
        let bad_tv_cases = [
            // Fractional startMs (2500.5) must be rejected — NO rounding on v1 wire
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 2500.5, "endMs": 58000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // snake_case wire keys rejected (`post_credits`, `no_intro`, `start_ms`/`end_ms`)
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "start_ms": 2500, "end_ms": 58000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 2500, "endMs": 58000 },
                "recap": null, "outro": null, "post_credits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 2500, "endMs": 58000 },
                "recap": null, "outro": null, "postCredits": null,
                "no_intro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Omitted span field (`postCredits`)
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 2500, "endMs": 58000 },
                "recap": null, "outro": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Omitted boolean flag (`noOutro`)
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 2500, "endMs": 58000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Missing imdbId
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "season": 1, "episode": 1,
                "isMovie": false, "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Missing isMovie
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Missing TV season/episode
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "isMovie": false, "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Missing cachedAt (must never synthesize from receiver clock)
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "expiresAt": now + 60_000
            }),
            // expiresAt <= cachedAt
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now + 120_000, "expiresAt": now + 60_000
            }),
            // expiresAt - cachedAt > 7d (even though expiresAt <= now + 7d!)
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now - SEGMENTS_POSITIVE_TTL_MS, "expiresAt": now + 60_000
            }),
            // expiresAt > now + 7d
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now + 60_000, "expiresAt": now + SEGMENTS_POSITIVE_TTL_MS + 1
            }),
            // Non-canonical uppercase id
            json!({
                "v": 1, "id": "segments:TT0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": false, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
            // Null absence flag
            json!({
                "v": 1, "id": "segments:tt0903747:s1e1", "imdbId": "tt0903747",
                "season": 1, "episode": 1, "isMovie": false,
                "intro": { "startMs": 1000, "endMs": 5000 },
                "recap": null, "outro": null, "postCredits": null,
                "noIntro": null, "noRecap": false, "noOutro": false,
                "cachedAt": now, "expiresAt": now + 60_000
            }),
        ];
        for (idx, bad) in bad_tv_cases.iter().enumerate() {
            let bytes = serde_json::to_vec(bad).expect("serialize bad case");
            assert!(
                decode_segments_cache_record(&bytes, now, Some("segments:tt0903747:s1e1"), true)
                    .is_none(),
                "bad v1 TV wire case #{idx} must be rejected: {bad}"
            );
        }

        // Omitted movie coordinates (season/episode omitted instead of explicit null) must be rejected
        let omitted_movie_coords = serde_json::to_vec(&json!({
            "v": 1,
            "id": "segments:tt0133093:movie",
            "imdbId": "tt0133093",
            "isMovie": true,
            "intro": null,
            "recap": null,
            "outro": null,
            "postCredits": { "startMs": 7800000, "endMs": 7890000 },
            "noIntro": true,
            "noRecap": false,
            "noOutro": false,
            "cachedAt": now,
            "expiresAt": now + 60_000
        }))
        .expect("serialize omitted movie coords");
        assert!(
            decode_segments_cache_record(
                &omitted_movie_coords,
                now,
                Some("segments:tt0133093:movie"),
                true
            )
            .is_none(),
            "v1 movie wire record with omitted season/episode must be rejected"
        );
    }

    #[test]
    fn coordinator_leader_finish_and_drop_never_removes_successor_flight() {
        let coord = SegmentsCoordinator::new();
        let leader1 = match coord.begin_or_join("full:segments:tt0903747:s1e1") {
            FlightSlot::Leader(l) => Some(l),
            FlightSlot::Waiter(_) => None,
        }
        .expect("first caller must be leader");
        leader1.finish(CoalescedSegments {
            source: SegmentsSource::None,
            data: SegmentsData::default(),
        });

        let leader2 = match coord.begin_or_join("full:segments:tt0903747:s1e1") {
            FlightSlot::Leader(l) => Some(l),
            FlightSlot::Waiter(_) => None,
        }
        .expect("second caller after finish must be new leader");
        assert!(
            matches!(
                coord.begin_or_join("full:segments:tt0903747:s1e1"),
                FlightSlot::Waiter(_)
            ),
            "third caller while leader2 is active must attach as waiter"
        );
        drop(leader2);
        assert!(
            matches!(
                coord.begin_or_join("full:segments:tt0903747:s1e1"),
                FlightSlot::Leader(_)
            ),
            "after leader2 drops, key must be cleared"
        );
    }

    #[test]
    fn disk_cache_roundtrip_persistence_negative_ttl_and_valid_json_4096_bound() {
        let dir = TempDir::new().expect("tempdir");
        let query = parse_segments_query(Some("tt0903747"), Some("1"), Some("1"), None)
            .expect("valid query");
        let data = SegmentsData {
            intro: Some(SegmentWindow {
                start_ms: 2500,
                end_ms: 58000,
            }),
            no_outro: true,
            ..SegmentsData::default()
        };

        let cache = SegmentsDiskCache::open(dir.path().to_path_buf(), 32, 64 * 1024);
        let stored = cache.put(&query, &data).expect("put segments");
        assert_eq!(stored.data(), data);
        assert_eq!(cache.get(&query).map(|r| r.data()), Some(data.clone()));
        assert!(cache.get_positive_wire(&query.cache_key()).is_some());

        // Valid JSON padded to 4096 accepted; 4097 rejected
        let base = encode_segments_cache_record(&query, &data, None, None).expect("encode");
        let valid_4096 = pad_valid_json_to(&base, MAX_SEGMENTS_CACHE_BYTES);
        let valid_4097 = pad_valid_json_to(&base, MAX_SEGMENTS_CACHE_BYTES + 1);
        assert!(cache.put_encoded(&query.cache_key(), &valid_4096).is_ok());
        assert!(cache.put_encoded(&query.cache_key(), &valid_4097).is_err());

        // Negative record is cached locally but never served by get_positive_wire
        let miss_query =
            parse_segments_query(Some("tt0133093"), None, None, Some("1")).expect("movie query");
        let neg = cache
            .put(&miss_query, &SegmentsData::default())
            .expect("put negative");
        assert!(!neg.has_any_data());
        assert!(cache.get(&miss_query).is_some());
        assert!(cache.get_positive_wire(&miss_query.cache_key()).is_none());

        // Persists across cache reopen
        let reopened = SegmentsDiskCache::open(dir.path().to_path_buf(), 32, 64 * 1024);
        assert_eq!(reopened.len(), 2);
        assert_eq!(reopened.get(&query).map(|r| r.data()), Some(data));
        assert!(reopened.get(&miss_query).is_some());
    }
}
