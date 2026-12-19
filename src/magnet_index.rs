//! P2P public magnet index (`peartube/magnet-index/v1`): share and query normalized torrent
//! magnet records across PearTube peers without querying external indexers from every client.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{OnceCell, mpsc, oneshot, watch};

use crate::control_channel::{
    Control, ControlHandlers, MAX_FRAME, RequestHandler, ServeHandle, Spec, open_channel,
    serve_channel,
};
use crate::control_protocol::{Body, MAX_UINT};
use crate::external::release_parser::{build_magnet, extract_info_hash, parse_release};
use crate::external::store::{load_json_state, write_json_state};
use crate::node::network::ConnectionHandle;
use crate::private_overlay::diversity_bucket_for_address;
use crate::protocol::hex_encode;
use crate::search::{fold, words};
use crate::traffic::Connection as _;
use crate::wire::peartube::{
    MagnetHits, MagnetQuery as WireMagnetQuery, MagnetRecord as WireMagnetRecord,
};

/// `MAGNET_INDEX_TOPIC`: `hash('peartube/magnet-index/v1/0')`.
pub static MAGNET_INDEX_TOPIC: LazyLock<[u8; 32]> =
    LazyLock::new(|| hypercore::crypto::hash(&[b"peartube/magnet-index/v1/0"]));

static MAGNET_INDEX_SPEC: Spec = Spec {
    protocol: &crate::control_protocol::MAGNET_INDEX,
    label: "MagnetRelay",
    refused: "This peer does not serve magnet index",
    duplicate: "A magnet index channel is already open with this peer",
    timed_out: "Timed out opening the magnet index channel",
};

const MAX_RECORDS: usize = 24;
const MAX_TITLE_BYTES: usize = 240;
const MAX_RELEASE_BYTES: usize = 300;
const MAX_QUALITY_BYTES: usize = 32;
const MAX_TRACKER_BYTES: usize = 256;
const MAX_TRACKERS: usize = 8;
const MAX_FILE_IDX: i64 = 4095;
const MAX_SEASON: u64 = 999;
const MAX_EPISODE: u64 = 9999;
const MAX_STORED: usize = 2000;
const RECORD_TTL_MS: u64 = 14 * 24 * 60 * 60 * 1000;
const ASK_CONNECTED: usize = 16;
const ASK_TOPIC: usize = 4;
const PER_BUCKET: usize = 2;
const COLLECT: Duration = Duration::from_millis(2000);
const ASK_TIMEOUT: Duration = Duration::from_secs(3);
const ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(3);
const REFRESH_COOLDOWN: Duration = Duration::from_millis(2500);
const REFUSED_TTL: Duration = Duration::from_secs(10);
const MAX_REFUSED: usize = 256;
pub const IDLE: Duration = Duration::from_secs(60);
const KEEP_RUNS: usize = 8;
const FRESH: Duration = Duration::from_secs(10);
const SERVE_CHANNELS: usize = 64;
const WINDOW: Duration = Duration::from_secs(10);
const PER_CHANNEL: usize = 4;
const PER_NODE: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MagnetRecord {
    pub info_hash: String,
    #[serde(default = "default_file_idx")]
    pub file_idx: i64,
    #[serde(default)]
    pub imdb_id: String,
    #[serde(default)]
    pub media_type: String,
    #[serde(default)]
    pub season: u64,
    #[serde(default)]
    pub episode: u64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub release_name: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub seeders: u64,
    #[serde(default)]
    pub quality: String,
    #[serde(default)]
    pub trackers: Vec<String>,
    #[serde(default)]
    pub updated_at: u64,
}

fn default_file_idx() -> i64 {
    -1
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MagnetQuery {
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub imdb_id: String,
    #[serde(default)]
    pub media_type: String,
    #[serde(default)]
    pub season: u64,
    #[serde(default)]
    pub episode: u64,
    #[serde(default)]
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MagnetHit {
    pub id: String,
    pub kind: String,
    pub source_kind: String,
    pub provider_type: String,
    pub playable: bool,
    pub cached: bool,
    pub info_hash: String,
    pub file_idx: Option<i64>,
    pub imdb_id: String,
    pub media_type: String,
    pub season: Option<u64>,
    pub episode: Option<u64>,
    pub title: String,
    pub display_title: String,
    pub release_name: String,
    pub filename: String,
    pub size_bytes: u64,
    pub seeders: u64,
    pub quality: String,
    pub resolution: String,
    pub trackers: Vec<String>,
    pub magnet: String,
    pub magnet_url: String,
    pub updated_at: u64,
    pub relays: usize,
    pub exact: bool,
    pub indexers: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishStats {
    pub accepted: usize,
    pub updated: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub total: usize,
    pub disabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredIndex {
    #[serde(default)]
    version: u32,
    records: Vec<MagnetRecord>,
}

/// Host callbacks required by [`MagnetIndex`].
pub trait MagnetIndexHost: Send + Sync + 'static {
    fn closing(&self) -> bool;
    fn private_routing(&self) -> bool;
    fn connections(&self) -> Vec<ConnectionHandle>;
    fn is_source_peer(&self, key_hex: &str) -> bool;
    fn update(&self);
    fn join_lan_topic(&self, _id: &str, _topic: [u8; 32]) {}
    fn release_lan_topic(&self, _id: &str) {}
    fn on_index_conn(&self, _conn: &ConnectionHandle) {}
    fn swarm(&self) -> peeroxide::SwarmHandle;
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_millis().min(u128::from(MAX_UINT)) as u64)
}

pub fn dedupe_key(info_hash: &str, file_idx: i64) -> String {
    if file_idx >= 0 {
        format!("{info_hash}:{file_idx}")
    } else {
        format!("{info_hash}:")
    }
}

fn is_hex40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn has_bad_text(s: &str) -> bool {
    s.chars().any(|c| {
        let code = c as u32;
        c == '\u{FFFD}' || code < 0x20 || code == 0x7f
    })
}

fn clip_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut out = String::with_capacity(max_bytes);
    for ch in s.chars() {
        if out.len() + ch.len_utf8() > max_bytes {
            break;
        }
        out.push(ch);
    }
    out
}

pub fn validate_tracker_url(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty()
        || has_bad_text(s)
        || s.chars().any(char::is_whitespace)
        || s.len() > MAX_TRACKER_BYTES
        || s.contains('@')
        || s.contains('?')
        || s.contains('#')
    {
        return None;
    }
    let parsed = url::Url::parse(s).ok()?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" && scheme != "udp" {
        return None;
    }
    if !parsed.has_host()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    let href = parsed.to_string();
    (href.len() <= MAX_TRACKER_BYTES).then_some(href)
}

fn is_exact_tt(s: &str) -> bool {
    s.strip_prefix("tt").is_some_and(|digits| {
        (5..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

fn parse_s_e(rest: &str) -> Option<(u64, u64)> {
    let after_s = rest.strip_prefix('s')?;
    let (s_part, e_part) = after_s.split_once('e')?;
    if !(1..=3).contains(&s_part.len()) || !(1..=4).contains(&e_part.len()) {
        return None;
    }
    if !s_part.bytes().all(|b| b.is_ascii_digit()) || !e_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let season = s_part.parse::<u64>().ok()?;
    let episode = e_part.parse::<u64>().ok()?;
    Some((season, episode))
}

fn parse_imdb_fields(
    raw_imdb: &str,
    raw_type: &str,
    raw_season: u64,
    raw_episode: u64,
) -> Result<(String, String, u64, u64), String> {
    let mut imdb_id = String::new();
    let mut season = raw_season;
    let mut episode = raw_episode;
    let mut media_type = match raw_type.trim().to_ascii_lowercase().as_str() {
        "show" | "tv" => "series".to_owned(),
        other => other.to_owned(),
    };
    let trimmed = raw_imdb.trim();
    if !trimmed.is_empty() {
        let lower = trimmed.to_ascii_lowercase();
        let body = lower.strip_prefix("imdb:").unwrap_or(&lower);
        if let Some((tt, rest)) = body.split_once(':') {
            if !is_exact_tt(tt) {
                return Err("Invalid IMDb ID".to_owned());
            }
            let (s, e) = parse_s_e(rest).ok_or_else(|| "Invalid episode suffix".to_owned())?;
            imdb_id = tt.to_owned();
            if season == 0 {
                season = s;
            }
            if episode == 0 {
                episode = e;
            }
            if media_type.is_empty() {
                media_type = "series".to_owned();
            }
        } else {
            if !is_exact_tt(body) {
                return Err("Invalid IMDb ID".to_owned());
            }
            imdb_id = body.to_owned();
        }
    }
    if !media_type.is_empty() && media_type != "movie" && media_type != "series" {
        return Err("Invalid mediaType".to_owned());
    }
    if season > MAX_SEASON || episode > MAX_EPISODE {
        return Err("Season or episode out of range".to_owned());
    }
    Ok((imdb_id, media_type, season, episode))
}

fn normalize_trackers(raw: &[String], strict: bool) -> Result<Vec<String>, String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in raw {
        let Some(valid) = validate_tracker_url(item) else {
            if strict {
                return Err("Invalid tracker URL".to_owned());
            }
            continue;
        };
        if !seen.insert(valid.clone()) {
            continue;
        }
        if out.len() >= MAX_TRACKERS {
            if strict {
                return Err("Too many trackers".to_owned());
            }
            break;
        }
        out.push(valid);
    }
    Ok(out)
}

/// Validates and normalizes a [`MagnetRecord`] before publishing.
pub fn normalize_magnet_record(rec: MagnetRecord, strict: bool) -> Result<MagnetRecord, String> {
    let info_hash = if strict {
        if !is_hex40(&rec.info_hash) {
            return Err("Invalid infoHash".to_owned());
        }
        rec.info_hash
    } else {
        let h = extract_info_hash(&rec.info_hash);
        if !is_hex40(&h) {
            return Err("Invalid infoHash".to_owned());
        }
        h
    };
    if rec.file_idx < -1 || rec.file_idx > MAX_FILE_IDX {
        return Err("fileIdx out of range".to_owned());
    }
    let (imdb_id, media_type, mut season, mut episode) =
        parse_imdb_fields(&rec.imdb_id, &rec.media_type, rec.season, rec.episode)?;
    if has_bad_text(&rec.title) || has_bad_text(&rec.release_name) || has_bad_text(&rec.quality) {
        return Err("Malformed UTF-8 or control characters".to_owned());
    }
    let trimmed_title = rec.title.trim();
    let trimmed_release = rec.release_name.trim();
    if trimmed_title.is_empty() && trimmed_release.is_empty() {
        return Err("Title or releaseName is required".to_owned());
    }
    let parsed_src = if trimmed_release.is_empty() {
        trimmed_title
    } else {
        trimmed_release
    };
    let parsed = parse_release(parsed_src, "");
    let quality_raw = if rec.quality.trim().is_empty() && !strict {
        parsed.resolution.as_str()
    } else {
        rec.quality.trim()
    };
    if strict
        && (trimmed_title.len() > MAX_TITLE_BYTES
            || trimmed_release.len() > MAX_RELEASE_BYTES
            || quality_raw.len() > MAX_QUALITY_BYTES)
    {
        return Err("Record text exceeds maximum byte limit".to_owned());
    }
    if rec.size_bytes > MAX_UINT || rec.seeders > MAX_UINT || rec.updated_at > MAX_UINT {
        return Err("Numeric field exceeds safe integer range".to_owned());
    }
    let trackers = normalize_trackers(&rec.trackers, strict)?;
    if !strict && season == 0 && episode == 0 && parsed.episode.is_some() {
        season = u64::from(parsed.season.unwrap_or(0)).min(MAX_SEASON);
        episode = u64::from(parsed.episode.unwrap_or(0)).min(MAX_EPISODE);
    }
    let title = clip_utf8(
        if trimmed_title.is_empty() {
            trimmed_release
        } else {
            trimmed_title
        },
        MAX_TITLE_BYTES,
    );
    let release_name = clip_utf8(
        if trimmed_release.is_empty() {
            trimmed_title
        } else {
            trimmed_release
        },
        MAX_RELEASE_BYTES,
    );
    let updated_at = if rec.updated_at == 0 {
        now_ms()
    } else {
        rec.updated_at
    };
    Ok(MagnetRecord {
        info_hash,
        file_idx: rec.file_idx,
        imdb_id,
        media_type,
        season,
        episode,
        title,
        release_name,
        size_bytes: rec.size_bytes,
        seeders: rec.seeders,
        quality: clip_utf8(quality_raw, MAX_QUALITY_BYTES),
        trackers,
        updated_at,
    })
}

/// Strictly validates a record decoded from the wire (`MagnetHits`).
pub fn validate_wire_record(rec: &WireMagnetRecord) -> Option<MagnetRecord> {
    if !is_hex40(&rec.info_hash) || rec.file_idx < -1 || rec.file_idx > MAX_FILE_IDX {
        return None;
    }
    if !rec.imdb_id.is_empty() && !is_exact_tt(&rec.imdb_id) {
        return None;
    }
    if !rec.media_type.is_empty() && rec.media_type != "movie" && rec.media_type != "series" {
        return None;
    }
    if rec.season > MAX_SEASON || rec.episode > MAX_EPISODE {
        return None;
    }
    if has_bad_text(&rec.title) || has_bad_text(&rec.release_name) || has_bad_text(&rec.quality) {
        return None;
    }
    if rec.title.trim().is_empty() && rec.release_name.trim().is_empty() {
        return None;
    }
    if rec.title.len() > MAX_TITLE_BYTES
        || rec.release_name.len() > MAX_RELEASE_BYTES
        || rec.quality.len() > MAX_QUALITY_BYTES
    {
        return None;
    }
    if rec.size_bytes > MAX_UINT
        || rec.seeders > MAX_UINT
        || rec.updated_at == 0
        || rec.updated_at > MAX_UINT
    {
        return None;
    }
    if rec.trackers.len() > MAX_TRACKERS {
        return None;
    }
    let trackers = normalize_trackers(&rec.trackers, true).ok()?;
    Some(MagnetRecord {
        info_hash: rec.info_hash.clone(),
        file_idx: rec.file_idx,
        imdb_id: rec.imdb_id.clone(),
        media_type: rec.media_type.clone(),
        season: rec.season,
        episode: rec.episode,
        title: rec.title.clone(),
        release_name: rec.release_name.clone(),
        size_bytes: rec.size_bytes,
        seeders: rec.seeders,
        quality: rec.quality.clone(),
        trackers,
        updated_at: rec.updated_at,
    })
}

fn to_wire_record(rec: &MagnetRecord) -> WireMagnetRecord {
    WireMagnetRecord {
        info_hash: rec.info_hash.clone(),
        file_idx: rec.file_idx,
        imdb_id: rec.imdb_id.clone(),
        media_type: rec.media_type.clone(),
        season: rec.season,
        episode: rec.episode,
        title: rec.title.clone(),
        release_name: rec.release_name.clone(),
        size_bytes: rec.size_bytes,
        seeders: rec.seeders,
        quality: rec.quality.clone(),
        trackers: rec.trackers.clone(),
        updated_at: rec.updated_at,
    }
}

fn merge_records(prev: &MagnetRecord, next: &MagnetRecord) -> MagnetRecord {
    let mut combined = prev.trackers.clone();
    combined.extend(next.trackers.iter().cloned());
    let trackers = normalize_trackers(&combined, false).unwrap_or_default();
    MagnetRecord {
        info_hash: prev.info_hash.clone(),
        file_idx: prev.file_idx,
        imdb_id: if next.imdb_id.is_empty() {
            prev.imdb_id.clone()
        } else {
            next.imdb_id.clone()
        },
        media_type: if next.media_type.is_empty() {
            prev.media_type.clone()
        } else {
            next.media_type.clone()
        },
        season: if next.season > 0 {
            next.season
        } else {
            prev.season
        },
        episode: if next.episode > 0 {
            next.episode
        } else {
            prev.episode
        },
        title: if next.title.is_empty() {
            prev.title.clone()
        } else {
            next.title.clone()
        },
        release_name: if next.release_name.len() >= prev.release_name.len() {
            next.release_name.clone()
        } else {
            prev.release_name.clone()
        },
        size_bytes: if next.size_bytes > 0 {
            next.size_bytes
        } else {
            prev.size_bytes
        },
        seeders: prev.seeders.max(next.seeders),
        quality: if next.quality.is_empty() {
            prev.quality.clone()
        } else {
            next.quality.clone()
        },
        trackers,
        updated_at: prev.updated_at.max(next.updated_at),
    }
}

fn pack_records(candidates: &[&MagnetRecord], limit: usize) -> Vec<WireMagnetRecord> {
    let mut records = Vec::new();
    for rec in candidates.iter().take(limit) {
        records.push(to_wire_record(rec));
        let hits = MagnetHits {
            records: records.clone(),
        };
        let encoded_len = compact_encoding::Codec::encoded_len(&hits);
        if encoded_len + 16 > MAX_FRAME {
            records.pop();
            break;
        }
    }
    records
}

fn matches_query(
    rec: &MagnetRecord,
    imdb_id: &str,
    media_type: &str,
    season: u64,
    episode: u64,
    ws: &[String],
) -> bool {
    if !imdb_id.is_empty() && rec.imdb_id != imdb_id {
        return false;
    }
    if !media_type.is_empty() && rec.media_type != media_type {
        return false;
    }
    if season > 0 && rec.season != season {
        return false;
    }
    if episode > 0 && rec.episode != episode {
        return false;
    }
    if !ws.is_empty() {
        let hay = fold(&format!(
            "{} {} {}",
            rec.title, rec.release_name, rec.imdb_id
        ));
        if !ws.iter().all(|w| hay.contains(w.as_str())) {
            return false;
        }
    }
    true
}

fn format_hit(rec: &MagnetRecord, relays: usize, exact: bool) -> MagnetHit {
    let key = dedupe_key(&rec.info_hash, rec.file_idx);
    let mut hasher = Sha256::new();
    hasher.update(format!("p2p-magnet:{key}").as_bytes());
    let digest = hex_encode(&hasher.finalize());
    let id: String = digest.chars().take(16).collect();
    let display_name = if rec.release_name.is_empty() {
        rec.title.as_str()
    } else {
        rec.release_name.as_str()
    };
    let magnet = build_magnet(&rec.info_hash, display_name, &rec.trackers);
    let resolution = if rec.quality.is_empty() {
        parse_release(display_name, "").resolution
    } else {
        rec.quality.clone()
    };
    MagnetHit {
        id,
        kind: "magnet".to_owned(),
        source_kind: "p2p-magnet".to_owned(),
        provider_type: "torrent".to_owned(),
        playable: true,
        cached: false,
        info_hash: rec.info_hash.clone(),
        file_idx: (rec.file_idx >= 0).then_some(rec.file_idx),
        imdb_id: rec.imdb_id.clone(),
        media_type: rec.media_type.clone(),
        season: (rec.season > 0).then_some(rec.season),
        episode: (rec.episode > 0).then_some(rec.episode),
        title: display_name.to_owned(),
        display_title: rec.title.clone(),
        release_name: rec.release_name.clone(),
        filename: rec.release_name.clone(),
        size_bytes: rec.size_bytes,
        seeders: rec.seeders,
        quality: rec.quality.clone(),
        resolution,
        trackers: rec.trackers.clone(),
        magnet: magnet.clone(),
        magnet_url: magnet,
        updated_at: rec.updated_at,
        relays,
        exact,
        indexers: vec!["PearTube P2P".to_owned()],
    }
}

struct Row {
    rec: MagnetRecord,
    relays: HashSet<String>,
    exact: bool,
}

struct Run {
    q: String,
    ws: Vec<String>,
    imdb_id: String,
    media_type: String,
    season: u64,
    episode: u64,
    rows: HashMap<String, Row>,
    asked: HashSet<String>,
    buckets: HashMap<String, usize>,
    topic_asked: usize,
    topic_budget: usize,
    non_topic_asked: usize,
    answered: usize,
    delivered: bool,
    at: Instant,
    pending: usize,
    wake_tx: watch::Sender<u64>,
    wake_rx: watch::Receiver<u64>,
}

struct RunSpec {
    key: String,
    q: String,
    ws: Vec<String>,
    imdb_id: String,
    media_type: String,
    season: u64,
    episode: u64,
}

enum TopicOp {
    Sync {
        refresh: bool,
        done: Option<oneshot::Sender<()>>,
    },
}

#[derive(Default)]
struct State {
    closed: bool,
    serving: bool,
    session: bool,
    announcing: bool,
    lan_serving: bool,
    lan_asking: bool,
    last_refresh: Option<Instant>,
    idle: Option<tokio::task::JoinHandle<()>>,
    current: Option<Arc<Mutex<Run>>>,
    runs: Vec<(String, Arc<Mutex<Run>>)>,
    controls: HashMap<u64, Arc<OnceCell<Option<Control>>>>,
    refused_conns: HashMap<u64, Instant>,
    served: Vec<(u64, Control)>,
    peer_hits: Vec<([u8; 32], VecDeque<Instant>)>,
    anon_hits: VecDeque<Instant>,
    unpairs: HashMap<u64, ServeHandle>,
    node_hits: VecDeque<Instant>,
    store: Vec<MagnetRecord>,
}

struct PreparedRun {
    run: Arc<Mutex<Run>>,
    join: bool,
    refresh: bool,
    topic_conns: Vec<ConnectionHandle>,
    topic_rx: Option<oneshot::Receiver<()>>,
}

struct Inner {
    storage_file: Option<PathBuf>,
    idle_duration: Duration,
    host: Arc<dyn MagnetIndexHost>,
    state: Mutex<State>,
    topic_tx: mpsc::UnboundedSender<TopicOp>,
    state_tx: watch::Sender<u64>,
    state_rx: watch::Receiver<u64>,
    weak: Weak<Inner>,
}

/// P2P public magnet index (`peartube/magnet-index/v1`).
#[derive(Clone)]
pub struct MagnetIndex {
    inner: Arc<Inner>,
}

fn over_limit(stamps: &mut VecDeque<Instant>, max: usize, now: Instant) -> bool {
    while stamps
        .front()
        .is_some_and(|at| now.duration_since(*at) > WINDOW)
    {
        stamps.pop_front();
    }
    if stamps.len() >= max {
        return true;
    }
    stamps.push_back(now);
    false
}

fn hex_key(conn: &ConnectionHandle) -> String {
    conn.remote_public_key()
}

fn prune_refused(refused: &mut HashMap<u64, Instant>, now: Instant) {
    refused.retain(|_, until| *until > now);
}

fn mark_refused(refused: &mut HashMap<u64, Instant>, conn_id: u64, now: Instant) {
    prune_refused(refused, now);
    if refused.len() >= MAX_REFUSED
        && !refused.contains_key(&conn_id)
        && let Some(oldest_id) = refused
            .iter()
            .min_by_key(|(_, until)| *until)
            .map(|(id, _)| *id)
    {
        refused.remove(&oldest_id);
    }
    refused.insert(conn_id, now + REFUSED_TTL);
}

fn is_refused(refused: &HashMap<u64, Instant>, conn_id: u64, now: Instant) -> bool {
    refused.get(&conn_id).is_some_and(|until| *until > now)
}

fn desired_topic_flags(inner: &Inner) -> (bool, bool) {
    let state = lock(&inner.state);
    if state.closed || inner.host.private_routing() || inner.host.closing() {
        (false, false)
    } else {
        (state.announcing, state.session)
    }
}

async fn topic_worker(weak: Weak<Inner>, mut rx: mpsc::UnboundedReceiver<TopicOp>) {
    let (mut cur_server, mut cur_client) = (false, false);
    while let Some(TopicOp::Sync { mut refresh, done }) = rx.recv().await {
        let Some(inner) = weak.upgrade() else {
            break;
        };
        let swarm = inner.host.swarm();
        loop {
            let (want_server, want_client) = desired_topic_flags(&inner);
            if !want_server && !want_client {
                if cur_server || cur_client {
                    let _ = swarm.leave(*MAGNET_INDEX_TOPIC).await;
                    cur_server = false;
                    cur_client = false;
                }
            } else if (refresh && (cur_server || cur_client))
                || (cur_server && !want_server)
                || (cur_client && !want_client)
            {
                if cur_server || cur_client {
                    let _ = swarm.leave(*MAGNET_INDEX_TOPIC).await;
                    cur_server = false;
                    cur_client = false;
                }
                let (next_server, next_client) = desired_topic_flags(&inner);
                if next_server || next_client {
                    let mut opts = peeroxide::JoinOpts::default();
                    opts.server = next_server;
                    opts.client = next_client;
                    let _ = swarm.join(*MAGNET_INDEX_TOPIC, opts).await;
                    cur_server = next_server;
                    cur_client = next_client;
                }
            } else if (want_server, want_client) != (cur_server, cur_client) {
                let mut opts = peeroxide::JoinOpts::default();
                opts.server = want_server;
                opts.client = want_client;
                let _ = swarm.join(*MAGNET_INDEX_TOPIC, opts).await;
                cur_server = want_server;
                cur_client = want_client;
            }
            refresh = false;
            if desired_topic_flags(&inner) == (cur_server, cur_client) {
                break;
            }
        }
        if let Some(tx) = done {
            let _ = tx.send(());
        }
    }
}

async fn wait_for_asks(run: &Arc<Mutex<Run>>, inner: &Inner, wait_for_hits: bool) {
    let mut state_rx = inner.state_rx.clone();
    let mut run_rx = lock(run).wake_rx.clone();
    let _ = tokio::time::timeout(COLLECT, async {
        loop {
            state_rx.borrow_and_update();
            {
                let state = lock(&inner.state);
                if state.closed || !state.session || inner.host.closing() {
                    return;
                }
            }
            run_rx.borrow_and_update();
            {
                let r = lock(run);
                if r.pending == 0 && r.answered > 0 && (!wait_for_hits || !r.rows.is_empty()) {
                    return;
                }
            }
            tokio::select! {
                _ = state_rx.changed() => {}
                _ = run_rx.changed() => {}
            }
        }
    })
    .await;
}

impl MagnetIndex {
    pub fn open(storage_file: Option<PathBuf>, host: Arc<dyn MagnetIndexHost>) -> Self {
        Self::open_with_options(storage_file, host, true, IDLE)
    }

    pub fn open_with_idle(
        storage_file: Option<PathBuf>,
        host: Arc<dyn MagnetIndexHost>,
        idle_duration: Duration,
    ) -> Self {
        Self::open_with_options(storage_file, host, true, idle_duration)
    }

    pub fn open_with_options(
        storage_file: Option<PathBuf>,
        host: Arc<dyn MagnetIndexHost>,
        initial_serve: bool,
        idle_duration: Duration,
    ) -> Self {
        let initial_serving = initial_serve && !host.private_routing();
        let (topic_tx, topic_rx) = mpsc::unbounded_channel();
        let (state_tx, state_rx) = watch::channel(0u64);
        let inner = Arc::new_cyclic(|weak| {
            let mut state = State {
                serving: initial_serving,
                ..State::default()
            };
            if let Some(path) = &storage_file {
                state.store = load_store(path);
            }
            Inner {
                storage_file,
                idle_duration,
                host,
                state: Mutex::new(state),
                topic_tx,
                state_tx,
                state_rx,
                weak: weak.clone(),
            }
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(topic_worker(Arc::downgrade(&inner), topic_rx));
        }
        let index = Self { inner };
        if initial_serving {
            index.serve(true);
        }
        index
    }

    pub fn len(&self) -> usize {
        lock(&self.inner.state).store.len()
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.inner.state).store.is_empty()
    }

    pub fn connected(&self, conn: ConnectionHandle) {
        self.inner.pair(&conn);
        let (current, from_topic) = {
            let mut state = lock(&self.inner.state);
            let now = Instant::now();
            prune_refused(&mut state.refused_conns, now);
            let from_topic = conn.has_topic(&MAGNET_INDEX_TOPIC);
            if state.closed
                || !state.session
                || (!from_topic && !conn.is_lan())
                || is_refused(&state.refused_conns, conn.id(), now)
            {
                return;
            }
            (state.current.clone(), from_topic)
        };
        if let Some(run) = current {
            self.inner.spawn_ask(run, conn, from_topic);
        }
    }

    pub fn serve(&self, enabled: bool) {
        let inner = &self.inner;
        let mut state = lock(&inner.state);
        if state.closed {
            return;
        }
        if enabled && !inner.host.private_routing() {
            state.serving = true;
            if !state.store.is_empty() && !state.announcing {
                state.announcing = true;
                let _ = inner.sync_lan_and_queue(&mut state, false, false);
            }
            drop(state);
            for conn in inner.host.connections() {
                inner.pair(&conn);
            }
            return;
        }
        state.serving = false;
        let unpairs = std::mem::take(&mut state.unpairs);
        let served = std::mem::take(&mut state.served);
        state.peer_hits.clear();
        state.anon_hits.clear();
        let was = std::mem::replace(&mut state.announcing, false);
        if was || state.lan_serving {
            let _ = inner.sync_lan_and_queue(&mut state, false, false);
        }
        drop(state);
        drop(unpairs);
        for (_, control) in served {
            control.close();
        }
    }

    pub async fn publish_magnets(
        &self,
        records: Vec<MagnetRecord>,
        strict: bool,
    ) -> Result<PublishStats, String> {
        let inner = &self.inner;
        if lock(&inner.state).closed || inner.host.closing() {
            return Err("Node is closing".to_owned());
        }
        if inner.host.private_routing() {
            return Ok(PublishStats {
                total: lock(&inner.state).store.len(),
                disabled: true,
                ..PublishStats::default()
            });
        }
        let mut stats = PublishStats::default();
        let (snapshot, storage_file) = {
            let mut state = lock(&inner.state);
            if state.closed || inner.host.closing() {
                return Err("Node is closing".to_owned());
            }
            let now = now_ms();
            state
                .store
                .retain(|r| now.saturating_sub(r.updated_at) <= RECORD_TTL_MS);
            for item in records {
                let Ok(rec) = normalize_magnet_record(item, strict) else {
                    stats.rejected += 1;
                    continue;
                };
                let key = dedupe_key(&rec.info_hash, rec.file_idx);
                if let Some(pos) = state
                    .store
                    .iter()
                    .position(|r| dedupe_key(&r.info_hash, r.file_idx) == key)
                {
                    let prev = state.store.remove(pos);
                    let merged = merge_records(&prev, &rec);
                    if merged != prev {
                        stats.updated += 1;
                    }
                    stats.duplicates += 1;
                    state.store.push(merged);
                } else {
                    stats.accepted += 1;
                    state.store.push(rec);
                }
            }
            while state.store.len() > MAX_STORED {
                state.store.remove(0);
            }
            stats.total = state.store.len();
            let snapshot = if stats.accepted > 0 || stats.updated > 0 {
                Some(state.store.clone())
            } else {
                None
            };
            (snapshot, inner.storage_file.clone())
        };
        if let (Some(records), Some(path)) = (snapshot, storage_file) {
            let mut payload = serde_json::to_vec(&StoredIndex {
                version: 1,
                records,
            })
            .map_err(|e| e.to_string())?;
            payload.push(b'\n');
            write_json_state(&path, &payload).map_err(|err| {
                eprintln!("magnet-index.json save failed: {}", err.message());
                "Failed to save magnet index".to_owned()
            })?;
        }
        let rx = {
            let mut state = lock(&inner.state);
            if state.closed || inner.host.closing() {
                return Err("Node is closing".to_owned());
            }
            if state.serving
                && !state.store.is_empty()
                && !state.announcing
                && !inner.host.private_routing()
            {
                state.announcing = true;
                inner.sync_lan_and_queue(&mut state, false, true)
            } else {
                None
            }
        };
        if let Some(rx) = rx {
            let _ = rx.await;
            let should_flush = {
                let state = lock(&inner.state);
                if state.closed || inner.host.closing() {
                    return Err("Node is closing".to_owned());
                }
                state.announcing && !inner.host.private_routing()
            };
            if should_flush {
                let swarm = inner.host.swarm();
                let _ = tokio::time::timeout(ANNOUNCE_TIMEOUT, swarm.flush()).await;
            }
        }
        Ok(stats)
    }

    pub async fn search_magnets(&self, query: MagnetQuery) -> Result<Vec<MagnetHit>, String> {
        let inner = &self.inner;
        if lock(&inner.state).closed || inner.host.closing() {
            return Err("Node is closing".to_owned());
        }
        if inner.host.private_routing() {
            return Err("Magnet index search is off while traffic is routed privately".to_owned());
        }
        let (imdb_id, media_type, season, episode) = parse_imdb_fields(
            &query.imdb_id,
            &query.media_type,
            query.season,
            query.episode,
        )?;
        let ws = words(&query.query);
        if ws.is_empty() && imdb_id.is_empty() {
            return Err("Type at least 2 letters or an IMDb ID".to_owned());
        }
        let q = ws.join(" ");
        let run_key = format!("{q}\n{imdb_id}\n{media_type}\n{season}\n{episode}");
        let PreparedRun {
            run,
            join,
            refresh,
            topic_conns,
            topic_rx,
        } = inner.prepare_run(RunSpec {
            key: run_key,
            q,
            ws,
            imdb_id,
            media_type,
            season,
            episode,
        })?;
        if let Some(rx) = topic_rx {
            let _ = rx.await;
        }
        if !inner.check_search_active()? {
            return Ok(Vec::new());
        }
        inner.ask_current_peers(&run, &topic_conns);
        let wait_for_hits = join || refresh;
        let should_wait = {
            let r = lock(&run);
            r.answered == 0 || (wait_for_hits && r.rows.is_empty())
        };
        if should_wait {
            wait_for_asks(&run, inner, wait_for_hits).await;
        }
        if !inner.check_search_active()? {
            return Ok(Vec::new());
        }
        if !wait_for_hits && lock(&run).rows.is_empty() && !inner.fallback_refresh(&run).await? {
            return Ok(Vec::new());
        }
        let mut r = lock(&run);
        r.delivered = true;
        let limit = if query.limit == 0 {
            MAX_RECORDS
        } else {
            query.limit.min(MAX_RECORDS * ASK_TOPIC)
        };
        Ok(collect_hits(&r, limit))
    }

    pub fn suspend(&self) {
        self.inner.end_search();
    }

    pub fn close(&self) {
        let inner = &self.inner;
        let (unpairs, served, runs_to_wake) = {
            let mut state = lock(&inner.state);
            state.closed = true;
            if let Some(idle) = state.idle.take() {
                idle.abort();
            }
            state.serving = false;
            state.announcing = false;
            state.session = false;
            state.last_refresh = None;
            let current = state.current.take();
            let mut runs_to_wake: Vec<Arc<Mutex<Run>>> =
                state.runs.drain(..).map(|(_, run)| run).collect();
            if let Some(cur) = current {
                runs_to_wake.push(cur);
            }
            let unpairs = std::mem::take(&mut state.unpairs);
            let served = std::mem::take(&mut state.served);
            state.peer_hits.clear();
            state.anon_hits.clear();
            state.controls.clear();
            state.refused_conns.clear();
            let _ = inner.sync_lan_and_queue(&mut state, false, false);
            (unpairs, served, runs_to_wake)
        };
        inner.state_tx.send_modify(|n| *n = n.wrapping_add(1));
        for run in runs_to_wake {
            lock(&run).wake_tx.send_modify(|n| *n = n.wrapping_add(1));
        }
        drop(unpairs);
        for (_, control) in served {
            control.close();
        }
        inner.close_topic_only_conns();
    }
}

fn load_store(path: &Path) -> Vec<MagnetRecord> {
    let records = load_json_state(path, Vec::new, |bytes| {
        if !bytes.trim_ascii_start().starts_with(b"{") {
            return Err("Expected a magnet index object".to_owned());
        }
        serde_json::from_slice::<StoredIndex>(bytes)
            .map(|index| index.records)
            .map_err(|err| err.to_string())
    })
    .unwrap_or_else(|err| {
        eprintln!("magnet-index.json load failed: {}", err.message());
        Vec::new()
    });
    let now = now_ms();
    let mut out: Vec<MagnetRecord> = Vec::new();
    for item in records {
        let wire = to_wire_record(&item);
        let Some(rec) = validate_wire_record(&wire) else {
            continue;
        };
        if now.saturating_sub(rec.updated_at) > RECORD_TTL_MS {
            continue;
        }
        let key = dedupe_key(&rec.info_hash, rec.file_idx);
        if let Some(pos) = out
            .iter()
            .position(|r| dedupe_key(&r.info_hash, r.file_idx) == key)
        {
            let prev = out.remove(pos);
            out.push(merge_records(&prev, &rec));
        } else {
            out.push(rec);
        }
    }
    while out.len() > MAX_STORED {
        out.remove(0);
    }
    out
}

fn collect_hits(run: &Run, limit: usize) -> Vec<MagnetHit> {
    let mut rows: Vec<&Row> = run.rows.values().collect();
    rows.sort_by(|a, b| {
        b.exact
            .cmp(&a.exact)
            .then(b.relays.len().cmp(&a.relays.len()))
            .then(b.rec.seeders.cmp(&a.rec.seeders))
            .then(a.rec.info_hash.cmp(&b.rec.info_hash))
    });
    rows.into_iter()
        .take(limit)
        .map(|row| format_hit(&row.rec, row.relays.len(), row.exact))
        .collect()
}

impl Inner {
    fn sync_lan_and_queue(
        &self,
        state: &mut State,
        refresh: bool,
        wait: bool,
    ) -> Option<oneshot::Receiver<()>> {
        let private = self.host.private_routing();
        let want_serve = state.announcing && !state.closed && !private;
        let want_ask = state.session && !state.closed && !private;
        if want_serve != state.lan_serving {
            state.lan_serving = want_serve;
            if want_serve {
                self.host
                    .join_lan_topic("magnet-index:serve", *MAGNET_INDEX_TOPIC);
            } else {
                self.host.release_lan_topic("magnet-index:serve");
            }
        }
        if want_ask != state.lan_asking {
            state.lan_asking = want_ask;
            if want_ask {
                self.host
                    .join_lan_topic("magnet-index:ask", *MAGNET_INDEX_TOPIC);
            } else {
                self.host.release_lan_topic("magnet-index:ask");
            }
        }
        let (done, rx) = if wait {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let _ = self.topic_tx.send(TopicOp::Sync { refresh, done });
        rx
    }

    fn check_search_active(&self) -> Result<bool, String> {
        let state = lock(&self.state);
        if state.closed || self.host.closing() {
            return Err("Node is closing".to_owned());
        }
        Ok(state.session)
    }

    fn ask_current_peers(&self, run: &Arc<Mutex<Run>>, topic_conns: &[ConnectionHandle]) {
        let refused_snapshot: HashSet<u64> = {
            let mut state = lock(&self.state);
            let now = Instant::now();
            prune_refused(&mut state.refused_conns, now);
            state.refused_conns.keys().copied().collect()
        };
        for conn in topic_conns {
            if !refused_snapshot.contains(&conn.id()) {
                self.spawn_ask(run.clone(), conn.clone(), true);
            }
        }
        let topic_ids: HashSet<u64> = topic_conns.iter().map(ConnectionHandle::id).collect();
        for conn in self.host.connections() {
            if !topic_ids.contains(&conn.id()) && !refused_snapshot.contains(&conn.id()) {
                self.spawn_ask(run.clone(), conn, false);
            }
        }
    }

    fn eligible_topic_conns(&self, state: &mut State, now: Instant) -> Vec<ConnectionHandle> {
        prune_refused(&mut state.refused_conns, now);
        self.host
            .connections()
            .into_iter()
            .filter(|conn| {
                conn.has_topic(&MAGNET_INDEX_TOPIC)
                    && !is_refused(&state.refused_conns, conn.id(), now)
            })
            .collect()
    }

    async fn fallback_refresh(&self, run: &Arc<Mutex<Run>>) -> Result<bool, String> {
        let fallback_rx = {
            let mut state = lock(&self.state);
            let now = Instant::now();
            let can_refresh = !state.closed
                && state.session
                && !self.host.closing()
                && state
                    .last_refresh
                    .is_none_or(|at| now.duration_since(at) >= REFRESH_COOLDOWN);
            if can_refresh {
                state.last_refresh = Some(now);
                self.sync_lan_and_queue(&mut state, true, true)
            } else {
                None
            }
        };
        let Some(rx) = fallback_rx else {
            return Ok(true);
        };
        lock(run).topic_budget += ASK_TOPIC;
        let _ = rx.await;
        if !self.check_search_active()? {
            return Ok(false);
        }
        if lock(run).rows.is_empty() {
            let topic_conns = {
                let mut state = lock(&self.state);
                self.eligible_topic_conns(&mut state, Instant::now())
            };
            self.ask_current_peers(run, &topic_conns);
            wait_for_asks(run, self, true).await;
        }
        self.check_search_active()
    }

    fn close_topic_only_conns(&self) {
        for conn in self.host.connections() {
            if !conn.is_lan() && !self.host.is_source_peer(&hex_key(&conn)) {
                conn.close_if_only_topic(&MAGNET_INDEX_TOPIC);
            }
        }
    }

    fn prepare_run(&self, spec: RunSpec) -> Result<PreparedRun, String> {
        let mut state = lock(&self.state);
        if state.closed || self.host.closing() {
            return Err("Node is closing".to_owned());
        }
        let reuse = state
            .runs
            .iter()
            .position(|(key, _)| key == &spec.key)
            .map(|idx| state.runs.remove(idx).1)
            .filter(|run| {
                let r = lock(run);
                r.at.elapsed() <= FRESH && !r.rows.is_empty()
            });
        let run = reuse.unwrap_or_else(|| {
            let (wake_tx, wake_rx) = watch::channel(0u64);
            Arc::new(Mutex::new(Run {
                q: spec.q,
                ws: spec.ws,
                imdb_id: spec.imdb_id,
                media_type: spec.media_type,
                season: spec.season,
                episode: spec.episode,
                rows: HashMap::new(),
                asked: HashSet::new(),
                buckets: HashMap::new(),
                topic_asked: 0,
                topic_budget: ASK_TOPIC,
                non_topic_asked: 0,
                answered: 0,
                delivered: false,
                at: Instant::now(),
                pending: 0,
                wake_tx,
                wake_rx,
            }))
        });
        state.runs.push((spec.key, run.clone()));
        while state.runs.len() > KEEP_RUNS {
            state.runs.remove(0);
        }
        state.current = Some(run.clone());
        let now = Instant::now();
        let topic_conns = self.eligible_topic_conns(&mut state, now);
        let eligible_topic_count = topic_conns.len();
        let join = !state.session;
        let refresh = !join
            && eligible_topic_count < ASK_TOPIC
            && state
                .last_refresh
                .is_none_or(|at| now.duration_since(at) >= REFRESH_COOLDOWN);
        if join || refresh {
            state.last_refresh = Some(now);
        }
        state.session = true;
        if let Some(idle) = state.idle.take() {
            idle.abort();
        }
        let weak = self.weak.clone();
        let idle_dur = self.idle_duration;
        state.idle = Some(tokio::spawn(async move {
            tokio::time::sleep(idle_dur).await;
            if let Some(inner) = weak.upgrade() {
                inner.end_search();
            }
        }));
        let topic_rx = if join || refresh {
            self.sync_lan_and_queue(&mut state, refresh, true)
        } else {
            None
        };
        Ok(PreparedRun {
            run,
            join,
            refresh,
            topic_conns,
            topic_rx,
        })
    }

    fn answer_handler(&self) -> RequestHandler {
        let weak = self.weak.clone();
        Arc::new(move |_, message, control| {
            let weak = weak.clone();
            Box::pin(async move {
                let Some(inner) = weak.upgrade() else {
                    return Err("off".to_owned());
                };
                let Body::MagnetQuery(query) = message else {
                    return Err("unknown request".to_owned());
                };
                inner.answer(query, control).await.map(Into::into)
            })
        })
    }

    async fn answer(&self, query: WireMagnetQuery, control: Control) -> Result<MagnetHits, String> {
        let (ws, imdb_id, media_type, season, episode, limit) = {
            let mut state = lock(&self.state);
            if !state.serving || state.closed || self.host.private_routing() {
                return Err("off".to_owned());
            }
            let now = Instant::now();
            let id = control.id();
            if let Some(pos) = state.served.iter().position(|(held, _)| *held == id) {
                let rec = state.served.remove(pos);
                state.served.push(rec);
            }
            let busy = check_rate_limit(&mut state, &control, now);
            if busy || over_limit(&mut state.node_hits, PER_NODE, now) {
                return Err("busy".to_owned());
            }
            let (imdb_id, media_type, season, episode) = parse_imdb_fields(
                &query.imdb_id,
                &query.media_type,
                query.season,
                query.episode,
            )
            .map_err(|_| "bad query".to_owned())?;
            let ws = words(&query.q);
            if ws.is_empty() && imdb_id.is_empty() {
                return Err("bad query".to_owned());
            }
            let limit = if query.limit == 0 {
                MAX_RECORDS
            } else {
                (query.limit as usize).min(MAX_RECORDS)
            };
            (ws, imdb_id, media_type, season, episode, limit)
        };
        let mut state = lock(&self.state);
        let now_epoch = now_ms();
        state
            .store
            .retain(|r| now_epoch.saturating_sub(r.updated_at) <= RECORD_TTL_MS);
        let mut matched: Vec<&MagnetRecord> = state
            .store
            .iter()
            .filter(|rec| matches_query(rec, &imdb_id, &media_type, season, episode, &ws))
            .collect();
        matched.sort_by(|a, b| {
            b.seeders
                .cmp(&a.seeders)
                .then(b.updated_at.cmp(&a.updated_at))
                .then(a.info_hash.cmp(&b.info_hash))
        });
        Ok(MagnetHits {
            records: pack_records(&matched, limit),
        })
    }

    fn track(&self, control: Control) {
        let mut state = lock(&self.state);
        let id = control.id();
        state.served.retain(|(held, _)| *held != id);
        state.served.push((id, control));
        while state.served.len() > SERVE_CHANNELS {
            let (_, old) = state.served.remove(0);
            old.close();
        }
    }

    fn pair(&self, conn: &ConnectionHandle) {
        let mut state = lock(&self.state);
        if !state.serving
            || state.closed
            || conn.destroyed()
            || state.unpairs.contains_key(&conn.id())
        {
            return;
        }
        let conn_id = conn.id();
        let conn_for_open = conn.clone();
        let on_open = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(inner) = weak.upgrade() {
                    inner.host.on_index_conn(&conn_for_open);
                    inner.track(control.clone());
                    let cell = Arc::new(OnceCell::new_with(Some(Some(control))));
                    let mut state = lock(&inner.state);
                    state.controls.insert(conn_id, cell);
                    state.refused_conns.remove(&conn_id);
                }
            })
        };
        let on_close = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(inner) = weak.upgrade() {
                    let mut state = lock(&inner.state);
                    let cid = control.id();
                    state.served.retain(|(held, _)| *held != cid);
                    state.controls.remove(&conn_id);
                }
            })
        };
        let handle = serve_channel(
            conn.mux(),
            &MAGNET_INDEX_SPEC,
            ControlHandlers {
                handled: 1,
                on_request: Some(self.answer_handler()),
                on_event: None,
                on_open: Some(on_open),
                on_close: Some(on_close),
            },
        );
        state.unpairs.insert(conn_id, handle);
        drop(state);
        let weak = self.weak.clone();
        let mux = conn.mux().clone();
        tokio::spawn(async move {
            mux.closed().await;
            if let Some(inner) = weak.upgrade() {
                let mut state = lock(&inner.state);
                state.unpairs.remove(&conn_id);
                state.controls.remove(&conn_id);
                state.refused_conns.remove(&conn_id);
            }
        });
    }

    async fn control(&self, conn: &ConnectionHandle) -> Option<Control> {
        let id = conn.id();
        let cell = lock(&self.state)
            .controls
            .entry(id)
            .or_insert_with(|| Arc::new(OnceCell::new()))
            .clone();
        let handlers = ControlHandlers {
            handled: 1,
            on_request: Some(self.answer_handler()),
            on_event: None,
            on_open: None,
            on_close: {
                let weak = self.weak.clone();
                Some(Arc::new(move |control: Control| {
                    if let Some(inner) = weak.upgrade() {
                        let mut state = lock(&inner.state);
                        let cid = control.id();
                        state.served.retain(|(held, _)| *held != cid);
                        state.controls.remove(&id);
                    }
                }))
            },
        };
        let mux = conn.mux().clone();
        let control = cell
            .get_or_init(|| async move {
                open_channel(&mux, &MAGNET_INDEX_SPEC, handlers, ASK_TIMEOUT)
                    .await
                    .ok()
            })
            .await
            .clone();
        if control.is_none() {
            let mut state = lock(&self.state);
            if state
                .controls
                .get(&id)
                .is_some_and(|held| Arc::ptr_eq(held, &cell))
            {
                state.controls.remove(&id);
            }
        }
        control
    }

    fn spawn_ask(&self, run: Arc<Mutex<Run>>, conn: ConnectionHandle, from_topic: bool) {
        let _ = self.spawn_ask_handle(run, conn, from_topic);
    }

    fn spawn_ask_handle(
        &self,
        run: Arc<Mutex<Run>>,
        conn: ConnectionHandle,
        from_topic: bool,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let inner = self.weak.upgrade()?;
        lock(&run).pending += 1;
        let guard = PendingAskGuard { run: run.clone() };
        Some(tokio::spawn(async move {
            let _guard = guard;
            inner.ask(run, conn, from_topic).await;
        }))
    }

    async fn ask(&self, run: Arc<Mutex<Run>>, conn: ConnectionHandle, from_topic: bool) {
        let hex = hex_key(&conn);
        let Some((query, bucket)) = claim_ask(&run, &conn, &hex, from_topic) else {
            return;
        };
        let Some(control) = self.control(&conn).await else {
            rollback_ask(&run, from_topic, bucket.as_deref());
            mark_refused(
                &mut lock(&self.state).refused_conns,
                conn.id(),
                Instant::now(),
            );
            return;
        };
        let Ok(Body::MagnetHits(result)) = control.call(0, query.into(), ASK_TIMEOUT).await else {
            rollback_ask(&run, from_topic, bucket.as_deref());
            mark_refused(
                &mut lock(&self.state).refused_conns,
                conn.id(),
                Instant::now(),
            );
            return;
        };
        let mut added = false;
        let delivered = {
            let mut r = lock(&run);
            r.answered += 1;
            for raw_rec in result.records.iter().take(MAX_RECORDS) {
                let Some(rec) = validate_wire_record(raw_rec) else {
                    continue;
                };
                if !matches_query(&rec, &r.imdb_id, &r.media_type, r.season, r.episode, &r.ws) {
                    continue;
                }
                let key = dedupe_key(&rec.info_hash, rec.file_idx);
                let exact = !r.imdb_id.is_empty()
                    && rec.imdb_id == r.imdb_id
                    && (r.season == 0 || rec.season == r.season)
                    && (r.episode == 0 || rec.episode == r.episode);
                if let Some(row) = r.rows.get_mut(&key) {
                    row.rec = merge_records(&row.rec, &rec);
                    if row.relays.insert(hex.clone()) {
                        added = true;
                    }
                } else {
                    let mut relays = HashSet::new();
                    relays.insert(hex.clone());
                    r.rows.insert(key, Row { rec, relays, exact });
                    added = true;
                }
            }
            r.delivered
        };
        if added && delivered {
            self.host.update();
        }
    }

    fn end_search(&self) {
        let (session, current_run) = {
            let mut state = lock(&self.state);
            if let Some(idle) = state.idle.take() {
                idle.abort();
            }
            let current_run = state.current.take();
            state.last_refresh = None;
            let session = std::mem::replace(&mut state.session, false);
            if session || state.lan_asking {
                let _ = self.sync_lan_and_queue(&mut state, false, false);
            }
            (session, current_run)
        };
        self.state_tx.send_modify(|n| *n = n.wrapping_add(1));
        if let Some(run) = current_run {
            lock(&run).wake_tx.send_modify(|n| *n = n.wrapping_add(1));
        }
        if !session {
            return;
        }
        self.close_topic_only_conns();
    }
}

struct PendingAskGuard {
    run: Arc<Mutex<Run>>,
}

impl Drop for PendingAskGuard {
    fn drop(&mut self) {
        let mut r = lock(&self.run);
        r.pending = r.pending.saturating_sub(1);
        r.wake_tx.send_modify(|n| *n = n.wrapping_add(1));
    }
}

fn check_rate_limit(state: &mut State, control: &Control, now: Instant) -> bool {
    match control.mux().stream_info().remote_public_key {
        Some(peer) => {
            if let Some((_, stamps)) = state.peer_hits.iter_mut().find(|(k, _)| *k == peer) {
                over_limit(stamps, PER_CHANNEL, now)
            } else {
                if state.peer_hits.len() >= 256 {
                    state.peer_hits.remove(0);
                }
                let mut stamps = VecDeque::new();
                let over = over_limit(&mut stamps, PER_CHANNEL, now);
                state.peer_hits.push((peer, stamps));
                over
            }
        }
        None => over_limit(&mut state.anon_hits, PER_CHANNEL, now),
    }
}

fn rollback_ask(run: &Arc<Mutex<Run>>, from_topic: bool, bucket: Option<&str>) {
    let mut r = lock(run);
    if from_topic {
        r.topic_asked = r.topic_asked.saturating_sub(1);
        if let Some(bucket) = bucket
            && let Some(count) = r.buckets.get_mut(bucket)
        {
            if *count <= 1 {
                r.buckets.remove(bucket);
            } else {
                *count -= 1;
            }
        }
    } else {
        r.non_topic_asked = r.non_topic_asked.saturating_sub(1);
    }
}

fn claim_ask(
    run: &Arc<Mutex<Run>>,
    conn: &ConnectionHandle,
    hex: &str,
    from_topic: bool,
) -> Option<(WireMagnetQuery, Option<String>)> {
    let mut r = lock(run);
    if hex.is_empty() || conn.destroyed() || r.asked.contains(hex) {
        return None;
    }
    let bucket = if from_topic {
        if r.topic_asked >= r.topic_budget {
            return None;
        }
        let bucket = conn
            .remote_addr()
            .and_then(|addr| {
                diversity_bucket_for_address(
                    &addr.ip().to_string(),
                    Some(u32::from(addr.port())),
                    true,
                )
            })
            .unwrap_or_else(|| hex.to_owned());
        let count = r.buckets.get(&bucket).copied().unwrap_or(0);
        if count >= PER_BUCKET {
            return None;
        }
        r.buckets.insert(bucket.clone(), count + 1);
        r.topic_asked += 1;
        Some(bucket)
    } else {
        if r.non_topic_asked >= ASK_CONNECTED {
            return None;
        }
        r.non_topic_asked += 1;
        None
    };
    r.asked.insert(hex.to_owned());
    Some((
        WireMagnetQuery {
            q: r.q.clone(),
            imdb_id: r.imdb_id.clone(),
            media_type: r.media_type.clone(),
            season: r.season,
            episode: r.episode,
            limit: MAX_RECORDS as u64,
        },
        bucket,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use protomux::{FrameRead, FrameWrite, Mux, StreamInfo};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    struct UnitHost {
        swarm: peeroxide::SwarmHandle,
        conns: Mutex<Vec<ConnectionHandle>>,
    }

    impl UnitHost {
        async fn new() -> Arc<Self> {
            let mut config = peeroxide::SwarmConfig::default();
            config.eager = true;
            config.dht.dht.host = "127.0.0.1".to_owned();
            config.dht.dht.port = 0;
            config.dht.dht.bootstrap = Vec::new();
            let (_task, swarm, _) = peeroxide::spawn(config).await.expect("spawn swarm");
            Arc::new(Self {
                swarm,
                conns: Mutex::new(Vec::new()),
            })
        }
    }

    impl MagnetIndexHost for UnitHost {
        fn closing(&self) -> bool {
            false
        }
        fn private_routing(&self) -> bool {
            false
        }
        fn connections(&self) -> Vec<ConnectionHandle> {
            lock(&self.conns).clone()
        }
        fn is_source_peer(&self, _key_hex: &str) -> bool {
            false
        }
        fn update(&self) {}
        fn swarm(&self) -> peeroxide::SwarmHandle {
            self.swarm.clone()
        }
    }

    fn unit_mux_pair(peer_a: [u8; 32], peer_b: [u8; 32]) -> (Mux, Mux) {
        struct ChanRead(mpsc::UnboundedReceiver<Bytes>);
        struct ChanWrite(mpsc::UnboundedSender<Bytes>);

        impl FrameRead for ChanRead {
            async fn read(&mut self) -> std::io::Result<Option<Bytes>> {
                Ok(self.0.recv().await)
            }
        }
        impl FrameWrite for ChanWrite {
            async fn write(&mut self, frame: Bytes) -> std::io::Result<()> {
                self.0
                    .send(frame)
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
            }
            async fn close(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (tx_a, rx_b) = mpsc::unbounded_channel();
        let (tx_b, rx_a) = mpsc::unbounded_channel();
        let a = Mux::new(
            ChanRead(rx_a),
            ChanWrite(tx_a),
            StreamInfo {
                is_initiator: true,
                handshake_hash: Some([7u8; 64]),
                remote_public_key: Some(peer_b),
            },
        );
        let b = Mux::new(
            ChanRead(rx_b),
            ChanWrite(tx_b),
            StreamInfo {
                is_initiator: false,
                handshake_hash: Some([7u8; 64]),
                remote_public_key: Some(peer_a),
            },
        );
        (a, b)
    }

    fn sample_wire_record(info_hash: &str, imdb_id: &str, title: &str) -> WireMagnetRecord {
        WireMagnetRecord {
            info_hash: info_hash.to_owned(),
            file_idx: 0,
            imdb_id: imdb_id.to_owned(),
            media_type: "movie".to_owned(),
            season: 0,
            episode: 0,
            title: title.to_owned(),
            release_name: format!("{title}.1080p"),
            size_bytes: 1_000_000,
            seeders: 50,
            quality: "1080p".to_owned(),
            trackers: Vec::new(),
            updated_at: now_ms(),
        }
    }

    fn state_record(hash: &str) -> MagnetRecord {
        validate_wire_record(&sample_wire_record(hash, "tt0133093", "Film")).expect("record")
    }

    #[tokio::test]
    async fn magnet_blocks_bad_state_and_stale_writes() {
        let host = UnitHost::new().await;
        crate::state_quarantine_tests::assert_write_blocked(
            "magnet-index.json",
            &[br#"{"version":1,"records":{}}"#, b"[1,[]]"],
            br#"{"version":1,"records":[]}"#,
            |path| MagnetIndex::open_with_options(Some(path.to_owned()), host.clone(), false, IDLE),
            async |index| {
                let result = index
                    .publish_magnets(vec![state_record(&"1".repeat(40))], true)
                    .await;
                index.close();
                assert_eq!(
                    result.expect_err("blocked publish"),
                    "Failed to save magnet index"
                );
            },
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), host.swarm.destroy())
            .await
            .expect("shutdown deadline")
            .expect("shutdown");
    }

    #[tokio::test]
    async fn magnet_preserves_legacy_records_on_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("magnet-index.json");
        let host = UnitHost::new().await;
        let open = || MagnetIndex::open_with_options(Some(path.clone()), host.clone(), false, IDLE);
        let old_hash = "1".repeat(40);
        let legacy = serde_json::json!({"records": [state_record(&old_hash)]});
        std::fs::write(&path, legacy.to_string()).expect("legacy index");
        let index = open();
        index
            .publish_magnets(vec![state_record(&"2".repeat(40))], true)
            .await
            .expect("publish");
        index.close();
        let reopened = open();
        assert_eq!(reopened.len(), 2);
        assert!(
            lock(&reopened.inner.state)
                .store
                .iter()
                .any(|record| record.info_hash == old_hash)
        );
        reopened.close();
        tokio::time::timeout(Duration::from_secs(5), host.swarm.destroy())
            .await
            .expect("shutdown deadline")
            .expect("shutdown");
    }

    #[tokio::test]
    async fn fallback_refresh_asks_skipped_over_budget_topic_peers_once() {
        let host = UnitHost::new().await;
        let index = MagnetIndex::open(None, host.clone());
        let hash_a = "1111111111111111111111111111111111111111";
        let mut servers = Vec::new();
        let mut counts = Vec::new();
        let mut handles = Vec::new();

        for i in 1u8..=6u8 {
            let (client_mux, server_mux) = unit_mux_pair([0u8; 32], [i; 32]);
            let count = Arc::new(AtomicUsize::new(0));
            let count_cb = count.clone();
            let handler: RequestHandler = Arc::new(move |_, _, _| {
                let count_cb = count_cb.clone();
                Box::pin(async move {
                    count_cb.fetch_add(1, AtomicOrdering::AcqRel);
                    let records = if i == 5 {
                        vec![sample_wire_record(hash_a, "tt0133093", "The Matrix")]
                    } else {
                        Vec::new()
                    };
                    Ok(MagnetHits { records }.into())
                })
            });
            let serve = serve_channel(
                &server_mux,
                &MAGNET_INDEX_SPEC,
                ControlHandlers {
                    handled: 1,
                    on_request: Some(handler),
                    on_event: None,
                    on_open: None,
                    on_close: None,
                },
            );
            let conn =
                ConnectionHandle::for_test([i; 32], client_mux, false, vec![*MAGNET_INDEX_TOPIC]);
            handles.push(conn);
            counts.push(count);
            servers.push((server_mux, serve));
        }
        *lock(&host.conns) = handles;
        {
            let mut state = lock(&index.inner.state);
            state.session = true;
            state.last_refresh = None;
        }

        let hits = index
            .search_magnets(MagnetQuery {
                imdb_id: "tt0133093".to_owned(),
                ..Default::default()
            })
            .await
            .expect("search_magnets");

        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].info_hash, hash_a);
        for (idx, count) in counts.iter().take(ASK_TOPIC).enumerate() {
            assert_eq!(
                count.load(AtomicOrdering::Acquire),
                1,
                "initial topic peer {} must be queried exactly once",
                idx + 1
            );
        }
        assert_eq!(
            counts[4].load(AtomicOrdering::Acquire),
            1,
            "skipped topic peer 5 must be queried once by fallback_refresh"
        );

        drop(servers);
        index.close();
    }

    #[tokio::test]
    async fn pending_ask_guard_clears_pending_on_abort_and_panic() {
        let host = UnitHost::new().await;
        let index = MagnetIndex::open(None, host.clone());
        let (wake_tx, mut wake_rx) = watch::channel(0u64);
        let run = Arc::new(Mutex::new(Run {
            q: String::new(),
            ws: Vec::new(),
            imdb_id: "tt0133093".to_owned(),
            media_type: String::new(),
            season: 0,
            episode: 0,
            rows: HashMap::new(),
            asked: HashSet::new(),
            buckets: HashMap::new(),
            topic_asked: 0,
            topic_budget: ASK_TOPIC,
            non_topic_asked: 0,
            answered: 0,
            delivered: false,
            at: Instant::now(),
            pending: 0,
            wake_tx,
            wake_rx: wake_rx.clone(),
        }));

        let (client_mux, _server_mux) = unit_mux_pair([0u8; 32], [9u8; 32]);
        let conn =
            ConnectionHandle::for_test([9u8; 32], client_mux, false, vec![*MAGNET_INDEX_TOPIC]);
        let task = index
            .inner
            .spawn_ask_handle(run.clone(), conn, true)
            .expect("spawn_ask_handle");
        assert_eq!(lock(&run).pending, 1);
        task.abort();
        let _ = task.await;
        assert_eq!(lock(&run).pending, 0);
        assert!(*wake_rx.borrow_and_update() >= 1);

        lock(&run).pending = 1;
        let guard_run = run.clone();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = PendingAskGuard { run: guard_run };
            // ast-grep-ignore: no-prod-unwrap -- test exercises PendingAskGuard Drop on unwind
            panic!("simulated ask panic");
        }));
        assert!(panicked.is_err());
        assert_eq!(lock(&run).pending, 0);
        assert!(*wake_rx.borrow_and_update() >= 2);

        index.close();
    }
}
