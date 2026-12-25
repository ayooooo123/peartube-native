//! Embedded MediaStorm & External Streaming Engine (`src/external/*`).
//!
//! Coordinates PearTube-first Play Cascade (`library` -> `global` -> `external`),
//! `0600` provider configuration persistence, encrypted `external:config` Account Sync,
//! Range-capable stream proxying, and directed Save to PearTube (local or home relay).

pub mod bridge;
pub mod catalog;
pub mod debrid;
pub mod home_relay;
pub mod http_client;
pub mod indexers;
pub mod proxy;
pub mod release_parser;
pub mod search_job;
pub mod similar;
pub mod similar_jobs;
pub mod similar_score;
pub mod similar_series;
pub mod store;
pub mod torrent;
pub mod unified;
pub mod usenet;

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::future::BoxFuture;
use hyper::Method;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::acquire::{SourceError, SourceResponse};
use crate::magnet_index::{MagnetHit, MagnetQuery, MagnetRecord, PublishStats};
use crate::node::account::AccountState;
use crate::node::api::{Entry, OpenUri, SearchOptions};
use crate::node::meta::MetaStore;
use crate::node::meta_helpers::{
    CacheLocalMetaInput, CacheLocalMetaResult, MetaCardWithSource, MetaDetailWithSource,
    MetaSearchHit,
};
use crate::node::network::HomeRelayEndpoint;
use crate::protocol::{hex_encode, is_id, js_trim};
use crate::save_title::{save_title, without_links};
use crate::settings::CINEMETA_URL;
use crate::ssrf::{SsrfError, private_urls_allowed};

use self::catalog::{
    CatalogBrowseQuery, CatalogBrowseResponse, CatalogService, TitleDetailResponse,
};
use self::debrid::{DebridSelection, resolve_with_debrid};
use self::home_relay::{HomeRelayConnection, HomeRelayLink, auth_headers, home_relay_acquire};
use self::http_client::{HttpFetchOptions, http_json};
use self::indexers::{IndexerError, test_indexer};
use self::proxy::{
    ResolvedStream, StreamProxyResponse, direct_play_url_for, parse_byte_range,
    release_proxied_stream_session, resolve_direct_candidate, resolve_save_upstream_url,
    serve_proxied_stream_with_torrent,
};
use self::release_parser::{Candidate, RankedCandidate};
use self::similar::{SimilarEngine, SimilarQuery, SimilarResponse};
use self::store::{
    DebridProviderConfig, ExternalStore, IndexerConfig, KEEP_SECRET, UsenetServerConfig,
};
use self::torrent::{NativeTorrentResolver, TorrentAdapter, TorrentResolveOptions, TorrentStatus};
use self::unified::{
    SearchCounts, UnifiedPublicCandidate, has_magnet_query, prepare_search_request,
};
use self::usenet::{resolve_usenet_candidate, test_nntp_server};

const CANDIDATE_TTL: Duration = Duration::from_secs(30 * 60);
const STREAM_TOKEN_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const PREWARM_TTL: Duration = Duration::from_secs(10 * 60);
const REFRESH_COOLDOWN: Duration = Duration::from_secs(5);
const MAX_CACHED_CANDIDATES: usize = 512;
const MAX_ACTIVE_TOKENS: usize = 128;
const MAX_PREWARM_ENTRIES: usize = 32;
const MAX_RESOLVE_PLAY_ATTEMPTS: usize = 8;
const INTERNAL_STREAM_PREFIX: &str = "http://peartube.internal/external/stream/";

pub(crate) fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u128::from(u64::MAX)) as u64)
}

pub(crate) fn random_uuid() -> String {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

pub(crate) mod js_float {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if !value.is_finite() {
            return serializer.serialize_none();
        }
        if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_992.0 {
            return serializer.serialize_i64(*value as i64);
        }
        serializer.serialize_f64(*value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        f64::deserialize(deserializer)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalError {
    pub status: u16,
    pub code: Option<&'static str>,
    pub message: String,
}

impl ExternalError {
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            code: None,
            message: message.into(),
        }
    }

    pub fn with_code(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code: Some(code),
            message: message.into(),
        }
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(400, msg)
    }

    pub fn forbidden(code: Option<&'static str>, msg: impl Into<String>) -> Self {
        Self {
            status: 403,
            code,
            message: msg.into(),
        }
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::new(404, msg)
    }

    pub fn not_implemented(msg: impl Into<String>) -> Self {
        Self::new(501, msg)
    }

    pub fn bad_gateway(msg: impl Into<String>) -> Self {
        Self::new(502, msg)
    }

    pub fn gateway_timeout(msg: impl Into<String>) -> Self {
        Self::new(504, msg)
    }
}

impl fmt::Display for ExternalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ExternalError {}

impl From<SsrfError> for ExternalError {
    fn from(err: SsrfError) -> Self {
        Self::with_code(err.status, err.code, err.message)
    }
}

impl From<ExternalError> for crate::http::HttpError {
    fn from(err: ExternalError) -> Self {
        Self::new(err.status, err.message)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestResult {
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalCapabilities {
    pub debrid_count: usize,
    pub indexer_count: usize,
    pub usenet_ready: bool,
    pub torrent: TorrentStatus,
    pub torrent_available: bool,
    pub torrent_mode: String,
    pub p2p_magnet_index: bool,
    pub home_relay_configured: bool,
    pub ready: bool,
}

pub trait ExternalMeta: Send + Sync {
    fn p2p_only(&self) -> bool;
    fn get_card<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaCardWithSource>>;
    fn get_detail<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaDetailWithSource>>;
    /// `meta.search`: hits of one kind from the search snapshots of all active metadata
    /// sources, best match first.
    fn search<'a>(
        &'a self,
        query: &'a str,
        kind: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Vec<MetaSearchHit>>;
    /// `cacheLocal`: keeps metadata that this device made from a clearnet source in the node's
    /// own caches, so peers can get it over P2P.
    fn cache_local(
        &self,
        input: CacheLocalMetaInput,
    ) -> Result<CacheLocalMetaResult, (u16, String)>;
}

impl ExternalMeta for MetaStore {
    fn p2p_only(&self) -> bool {
        Self::p2p_only(self)
    }

    fn get_card<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaCardWithSource>> {
        Box::pin(Self::get_card(self, id))
    }

    fn get_detail<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaDetailWithSource>> {
        Box::pin(Self::get_detail(self, id))
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        kind: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Vec<MetaSearchHit>> {
        Box::pin(Self::search(self, query, Some(kind), limit))
    }

    fn cache_local(
        &self,
        input: CacheLocalMetaInput,
    ) -> Result<CacheLocalMetaResult, (u16, String)> {
        Self::cache_local(self, input)
    }
}

pub trait ExternalNode: Send + Sync {
    fn search<'a>(
        &'a self,
        id: Option<&'a str>,
        options: SearchOptions,
    ) -> BoxFuture<'a, Result<Vec<Entry>, String>>;
    fn search_global<'a>(
        &'a self,
        query: &'a str,
        id: Option<&'a str>,
        limit: usize,
        background: bool,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>>;
    fn open_uri<'a>(
        &'a self,
        uri: &'a str,
        join_source: bool,
    ) -> BoxFuture<'a, Result<OpenUri, String>>;
    fn private_routing(&self) -> bool;
    fn meta(&self) -> Option<Arc<dyn ExternalMeta>>;
    fn vault_locked(&self) -> BoxFuture<'static, bool>;
    /// Monotonic generation of the active committed Account Sync session, or `None` while
    /// verifying an uncommitted candidate pairing session.
    fn committed_account_generation(&self) -> Option<u64> {
        Some(0)
    }
    fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>>;
    fn account_state_committed(
        &self,
        expected_generation: u64,
    ) -> BoxFuture<'static, Result<AccountState, String>> {
        if self.committed_account_generation() != Some(expected_generation) {
            return Box::pin(async {
                Err("Account sync session is provisional or changed".to_owned())
            });
        }
        self.account_state()
    }
    fn account_put(&self, key: String, value: Value) -> BoxFuture<'static, Result<(), String>>;
    fn account_put_committed(
        &self,
        expected_generation: u64,
        key: String,
        value: Value,
    ) -> BoxFuture<'static, Result<(), String>> {
        if self.committed_account_generation() != Some(expected_generation) {
            return Box::pin(async {
                Err("Account sync session is provisional or changed".to_owned())
            });
        }
        self.account_put(key, value)
    }
    fn publish_magnets<'a>(
        &'a self,
        _records: Vec<MagnetRecord>,
        _strict: bool,
    ) -> BoxFuture<'a, Result<PublishStats, String>> {
        Box::pin(async { Ok(PublishStats::default()) })
    }
    fn search_magnets<'a>(
        &'a self,
        _query: MagnetQuery,
    ) -> BoxFuture<'a, Result<Vec<MagnetHit>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn serve_magnet_index(&self, _enabled: bool) {}
    /// This node's own LAN endpoint, when LAN discovery runs.
    fn lan_address(&self) -> Option<(String, u16)> {
        None
    }
    /// `connectHomeRelay`: the open LAN connection to the Home relay, or `None`. Nothing more is
    /// looked up or dialed once `link` has lost its sender.
    fn connect_home_relay(
        &self,
        _relay: HomeRelayEndpoint,
        _link: tokio::sync::watch::Receiver<()>,
    ) -> BoxFuture<'_, Option<HomeRelayConnection>> {
        Box::pin(async { None })
    }
    /// Stable identity of the underlying node across fresh wrapper allocations.
    fn identity(&self) -> usize {
        std::ptr::from_ref(self).cast::<()>() as usize
    }
}

pub trait ExternalAcquirer: Send + Sync {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, String>>;
}

pub trait ExternalSettings: Send + Sync {
    fn cinemeta_url(&self) -> String;
    fn p2p_only_metadata(&self) -> bool;
}

#[derive(Debug, Clone, Default)]
pub struct DefaultExternalSettings;

impl ExternalSettings for DefaultExternalSettings {
    fn cinemeta_url(&self) -> String {
        CINEMETA_URL.to_owned()
    }

    fn p2p_only_metadata(&self) -> bool {
        false
    }
}

pub type NodeGetter = Arc<dyn Fn() -> Option<Arc<dyn ExternalNode>> + Send + Sync>;
pub type AcquirerGetter = Arc<dyn Fn() -> Option<Arc<dyn ExternalAcquirer>> + Send + Sync>;

pub struct ExternalOptions {
    pub storage: PathBuf,
    pub node: NodeGetter,
    pub acquirer: AcquirerGetter,
    pub settings: Arc<dyn ExternalSettings>,
    pub native_torrent_resolver: Option<Arc<dyn NativeTorrentResolver>>,
    pub allow_private_urls: bool,
    pub onchange: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl ExternalOptions {
    pub fn with_defaults(storage: impl Into<PathBuf>) -> Self {
        Self {
            storage: storage.into(),
            node: Arc::new(|| None),
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: private_urls_allowed(),
            onchange: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CanonicalId {
    pub id: String,
    pub imdb_id: String,
    pub media_type: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PearTubeSearchHits {
    pub library: Vec<Entry>,
    pub global: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchStreamsResponse {
    pub id: String,
    pub imdb_id: String,
    #[serde(rename = "type")]
    pub media_type: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub query: String,
    pub peartube: PearTubeSearchHits,
    pub peartube_hits: Vec<Value>,
    pub candidates: Vec<UnifiedPublicCandidate>,
    pub counts: SearchCounts,
    pub errors: Vec<IndexerError>,
    pub warnings: Vec<String>,
    pub home_relay_configured: bool,
    /// Sources still answering; a `partial` search's caller asks again until `complete`.
    #[serde(default)]
    pub pending: Vec<String>,
    #[serde(default)]
    pub complete: bool,
    #[serde(default)]
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateSummary {
    pub id: String,
    pub title: String,
    pub kind: String,
    pub badges: Vec<String>,
    pub cached: bool,
    pub size_bytes: u64,
    pub indexers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveResponse {
    pub mode: String,
    pub kind: String,
    pub token: String,
    pub stream_token: String,
    pub stream_url: String,
    #[serde(default)]
    pub direct_url: String,
    pub filename: String,
    pub size_bytes: u64,
    pub provider: String,
    pub cached: bool,
    pub candidate: CandidateSummary,
    #[serde(rename = "canSaveToPearTube")]
    pub can_save_to_peartube: bool,
    pub can_save: bool,
    pub home_relay_configured: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefreshStreamResponse {
    pub ok: bool,
    pub refreshed: bool,
    pub token: String,
    pub stream_url: String,
    pub direct_url: String,
    pub provider: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
#[allow(clippy::large_enum_variant)]
pub enum PlayResponse {
    PearTube {
        mode: String,
        kind: String,
        source: String,
        entry: Entry,
        #[serde(rename = "streamUrl")]
        stream_url: String,
        #[serde(rename = "canSaveToPearTube")]
        can_save_to_peartube: bool,
        #[serde(rename = "canSave")]
        can_save: bool,
        candidates: Vec<UnifiedPublicCandidate>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prewarmed: Option<bool>,
    },
    External {
        mode: String,
        kind: String,
        token: String,
        #[serde(rename = "streamToken")]
        stream_token: String,
        #[serde(rename = "streamUrl")]
        stream_url: String,
        #[serde(rename = "directUrl", default)]
        direct_url: String,
        filename: String,
        #[serde(rename = "sizeBytes")]
        size_bytes: u64,
        provider: String,
        cached: bool,
        candidate: CandidateSummary,
        #[serde(rename = "canSaveToPearTube")]
        can_save_to_peartube: bool,
        #[serde(rename = "canSave")]
        can_save: bool,
        #[serde(rename = "homeRelayConfigured")]
        home_relay_configured: bool,
        #[serde(default)]
        candidates: Vec<UnifiedPublicCandidate>,
        #[serde(default)]
        errors: Vec<IndexerError>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prewarmed: Option<bool>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveResponse {
    pub target: String,
    pub job: Value,
    pub id: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrewarmResponse {
    pub ok: bool,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    pub cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone)]
struct CachedMeta {
    id: String,
    imdb_id: String,
    media_type: String,
    season: Option<u32>,
    episode: Option<u32>,
    title: String,
    year: Option<u32>,
}

#[derive(Clone)]
struct CachedCandidateEntry {
    candidate: Candidate,
    meta: CachedMeta,
    at: Instant,
}

#[derive(Clone)]
struct ActiveTokenEntry {
    resolved: ResolvedStream,
    meta: CachedMeta,
    candidate: Option<Candidate>,
    provider_id: String,
    last_refreshed_at: Option<Instant>,
    at: Instant,
}

#[derive(Clone)]
struct CachedPrewarmEntry {
    result: PlayResponse,
    at: Instant,
}

fn opt_u32(val: Option<&Value>) -> Option<u32> {
    match val? {
        Value::Number(n) => n.as_u64().and_then(|u| u32::try_from(u).ok()),
        Value::String(s) => {
            let t = js_trim(s);
            if t.is_empty() {
                None
            } else {
                t.parse::<u32>().ok()
            }
        }
        _ => None,
    }
}

fn opt_year(val: Option<&Value>) -> Option<u32> {
    opt_u32(val).filter(|&y| y > 0)
}

fn is_tt_id(s: &str) -> bool {
    s.strip_prefix("tt")
        .or_else(|| s.strip_prefix("TT"))
        .is_some_and(|digits| {
            (5..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
        })
}

pub fn parse_canonical_id(req: &Value) -> CanonicalId {
    let raw = js_trim(
        req.get("id")
            .or_else(|| req.get("imdbId"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let media_type_req = if req.get("type").and_then(Value::as_str) == Some("series") {
        "series"
    } else {
        "movie"
    };

    let without_imdb = if raw
        .as_bytes()
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"imdb:"))
    {
        raw.get(5..).unwrap_or("")
    } else {
        raw
    };

    if let Some((tt, rest)) = without_imdb.split_once(':') {
        if is_tt_id(tt) {
            let rest_lower = rest.to_ascii_lowercase();
            // Case 1: sNNeNNN
            if let Some(after_s) = rest_lower.strip_prefix('s')
                && let Some((s_str, e_str)) = after_s.split_once('e')
                && (1..=2).contains(&s_str.len())
                && (1..=3).contains(&e_str.len())
                && s_str.bytes().all(|b| b.is_ascii_digit())
                && e_str.bytes().all(|b| b.is_ascii_digit())
                && let (Ok(season), Ok(episode)) = (s_str.parse::<u32>(), e_str.parse::<u32>())
            {
                return CanonicalId {
                    id: format!("imdb:{tt}:s{season:02}e{episode:02}"),
                    imdb_id: tt.to_owned(),
                    media_type: "series".to_owned(),
                    season: Some(season),
                    episode: Some(episode),
                };
            }
            // Case 2: S:E
            if let Some((s_str, e_str)) = rest.split_once(':')
                && (1..=2).contains(&s_str.len())
                && (1..=3).contains(&e_str.len())
                && s_str.bytes().all(|b| b.is_ascii_digit())
                && e_str.bytes().all(|b| b.is_ascii_digit())
                && let (Ok(season), Ok(episode)) = (s_str.parse::<u32>(), e_str.parse::<u32>())
            {
                return CanonicalId {
                    id: format!("imdb:{tt}:s{season:02}e{episode:02}"),
                    imdb_id: tt.to_owned(),
                    media_type: "series".to_owned(),
                    season: Some(season),
                    episode: Some(episode),
                };
            }
        }
    } else if is_tt_id(without_imdb) {
        let imdb_id = without_imdb.to_owned();
        let season = opt_u32(req.get("season"));
        let episode = opt_u32(req.get("episode"));
        if let (Some(s), Some(e)) = (season, episode) {
            return CanonicalId {
                id: format!("imdb:{imdb_id}:s{s:02}e{e:02}"),
                imdb_id,
                media_type: "series".to_owned(),
                season: Some(s),
                episode: Some(e),
            };
        }
        return CanonicalId {
            id: format!("imdb:{imdb_id}"),
            imdb_id,
            media_type: media_type_req.to_owned(),
            season: None,
            episode: None,
        };
    }

    CanonicalId {
        id: raw.to_owned(),
        imdb_id: String::new(),
        media_type: media_type_req.to_owned(),
        season: opt_u32(req.get("season")),
        episode: opt_u32(req.get("episode")),
    }
}

/// `searchPearTube`: this node's library for the id, and global search for the words or id.
async fn search_peartube(
    node: Option<Arc<dyn ExternalNode>>,
    parsed: &CanonicalId,
    query_text: &str,
    background: bool,
) -> PearTubeSearchHits {
    let Some(node) = node else {
        return PearTubeSearchHits {
            library: Vec::new(),
            global: Vec::new(),
        };
    };
    let library = if !parsed.id.is_empty() {
        node.search(Some(&parsed.id), SearchOptions::default())
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let global = if !node.private_routing() && (!parsed.id.is_empty() || !query_text.is_empty()) {
        let id_arg = (!parsed.id.is_empty()).then_some(parsed.id.as_str());
        node.search_global(query_text, id_arg, 24, background)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    PearTubeSearchHits { library, global }
}

/// The shared P2P magnet index's hits for the search.
async fn query_p2p_magnets(
    node: Option<Arc<dyn ExternalNode>>,
    parsed: &CanonicalId,
    req_meta: &unified::SearchRequestMeta,
) -> Vec<MagnetHit> {
    let Some(node) = node else {
        return Vec::new();
    };
    if !has_magnet_query(parsed, &req_meta.query) {
        return Vec::new();
    }
    let media_type = if !req_meta.explicit_type.is_empty() {
        req_meta.explicit_type.clone()
    } else if parsed.season.is_some() {
        "series".to_owned()
    } else {
        String::new()
    };
    let magnet_q = if !req_meta.query.is_empty() {
        req_meta.query.clone()
    } else {
        req_meta.title.clone()
    };
    let q = MagnetQuery {
        query: magnet_q,
        imdb_id: parsed.imdb_id.clone(),
        media_type,
        season: u64::from(parsed.season.unwrap_or(0)),
        episode: u64::from(parsed.episode.unwrap_or(0)),
        limit: 40,
    };
    node.search_magnets(q).await.unwrap_or_default()
}

fn format_acquire_title(title: &str, year: Option<u32>, parsed: &CanonicalId) -> String {
    let base_raw = js_trim(title);
    let base = if !base_raw.is_empty() {
        base_raw
    } else if !parsed.imdb_id.is_empty() {
        parsed.imdb_id.as_str()
    } else {
        "Video"
    };
    if let (Some(s), Some(e)) = (parsed.season, parsed.episode) {
        let tag = format!("S{s:02}E{e:02}");
        if base
            .to_ascii_lowercase()
            .contains(&tag.to_ascii_lowercase())
        {
            return base.to_owned();
        }
        return format!("{base} {tag}");
    }
    if let Some(y) = year
        && !base.contains(&y.to_string())
    {
        return format!("{base} {y}");
    }
    base.to_owned()
}

fn ranked_to_candidate(r: RankedCandidate) -> Candidate {
    Candidate {
        id: r.id,
        kind: r.kind,
        title: r.title,
        filename: r.filename,
        release_name: r.release_name,
        info_hash: r.info_hash,
        magnet: r.magnet,
        direct_url: r.direct_url,
        torrent_url: r.torrent_url,
        nzb_url: r.nzb_url,
        file_idx: r.file_idx,
        size_bytes: r.size_bytes,
        seeders: r.seeders,
        cached: r.cached,
        cached_hint: r.cached_hint,
        cached_providers: r.cached_providers,
        indexers: r.indexers,
        provider_hint: r.provider_hint,
        headers: r.headers,
    }
}

pub struct ExternalHost {
    store: ExternalStore,
    node: NodeGetter,
    acquirer: AcquirerGetter,
    settings: Arc<dyn ExternalSettings>,
    torrent: TorrentAdapter,
    catalog: CatalogService,
    similar: SimilarEngine,
    home_relay: HomeRelayLink,
    allow_private_urls: bool,
    onchange: Option<Arc<dyn Fn() + Send + Sync>>,
    candidate_cache: Mutex<HashMap<String, CachedCandidateEntry>>,
    stream_tokens: Mutex<HashMap<String, ActiveTokenEntry>>,
    prewarm_cache: Mutex<HashMap<String, CachedPrewarmEntry>>,
    search_jobs: search_job::SearchJobs,
}

impl ExternalHost {
    pub fn open(options: ExternalOptions) -> Arc<Self> {
        let store = ExternalStore::open(&options.storage);
        Self::open_with_store(options, store)
    }

    pub fn open_with_store(options: ExternalOptions, store: ExternalStore) -> Arc<Self> {
        let torrent =
            TorrentAdapter::new(options.native_torrent_resolver, options.allow_private_urls);
        let catalog = CatalogService::new(options.allow_private_urls)
            .with_node_getter(Arc::clone(&options.node));
        let similar = {
            let node = Arc::clone(&options.node);
            let settings = Arc::clone(&options.settings);
            SimilarEngine::http(
                Arc::new(move || catalog::clearnet_blocked(node().as_deref(), settings.as_ref())),
                options.allow_private_urls,
            )
        };
        if let Some(node) = (options.node)() {
            node.serve_magnet_index(store.get().share_magnet_index && !node.private_routing());
        }
        Arc::new(Self {
            store,
            node: options.node,
            acquirer: options.acquirer,
            settings: options.settings,
            torrent,
            catalog,
            similar,
            home_relay: HomeRelayLink::default(),
            allow_private_urls: options.allow_private_urls,
            onchange: options.onchange,
            candidate_cache: Mutex::new(HashMap::new()),
            stream_tokens: Mutex::new(HashMap::new()),
            prewarm_cache: Mutex::new(HashMap::new()),
            search_jobs: search_job::SearchJobs::default(),
        })
    }

    pub fn store(&self) -> &ExternalStore {
        &self.store
    }

    fn notify_change(&self) {
        if let Some(cb) = &self.onchange {
            cb();
        }
    }

    fn assert_external_allowed(&self) -> Result<(), ExternalError> {
        let node = (self.node)();
        if node.is_some_and(|n| n.private_routing())
            && !self.store.get().allow_external_over_clearnet
        {
            return Err(ExternalError::forbidden(
                Some("ERR_PRIVATE_ROUTING"),
                "External providers are blocked while Private Routing is on (enable allowExternalOverClearnet in External Providers settings to override)",
            ));
        }
        Ok(())
    }

    fn remember_candidate(&self, candidate: Candidate, badges: Vec<String>, meta: CachedMeta) {
        let _ = badges;
        let mut guard = lock(&self.candidate_cache);
        if guard.len() >= MAX_CACHED_CANDIDATES {
            guard.retain(|_, v| v.at.elapsed() <= CANDIDATE_TTL);
            if guard.len() >= MAX_CACHED_CANDIDATES {
                let target = (MAX_CACHED_CANDIDATES * 4) / 5;
                let mut entries: Vec<(String, Instant)> =
                    guard.iter().map(|(k, v)| (k.clone(), v.at)).collect();
                entries.sort_by_key(|(_, at)| *at);
                for (k, _) in entries {
                    if guard.len() < target {
                        break;
                    }
                    guard.remove(&k);
                }
            }
        }
        let id = candidate.id.clone();
        guard.insert(
            id,
            CachedCandidateEntry {
                candidate,
                meta,
                at: Instant::now(),
            },
        );
    }

    fn get_cached_candidate(&self, candidate_id: &str) -> Option<(Candidate, CachedMeta)> {
        let mut guard = lock(&self.candidate_cache);
        let entry = guard.get(candidate_id)?;
        if entry.at.elapsed() > CANDIDATE_TTL {
            guard.remove(candidate_id);
            return None;
        }
        Some((entry.candidate.clone(), entry.meta.clone()))
    }

    fn get_cached_candidates_for_id(&self, media_id: &str) -> Vec<Candidate> {
        if media_id.is_empty() {
            return Vec::new();
        }
        let guard = lock(&self.candidate_cache);
        guard
            .values()
            .filter(|e| e.at.elapsed() <= CANDIDATE_TTL && e.meta.id == media_id)
            .map(|e| e.candidate.clone())
            .collect()
    }

    /// The session store's `onRelease(entry)`: a dropped token ends its HLS session and its torrent session.
    fn release_stream_sessions(&self, evicted: Vec<ActiveTokenEntry>) {
        let mut sids = Vec::new();
        for entry in &evicted {
            release_proxied_stream_session(&entry.resolved);
            if let Some(sid) = entry.resolved.torrent_session_id() {
                sids.push(sid.to_owned());
            }
        }
        if sids.is_empty() {
            return;
        }
        let Some(resolver) = self.torrent.resolver().cloned() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                for sid in sids {
                    resolver.release_session(&sid).await;
                }
            });
        }
    }

    #[cfg(test)]
    fn register_stream_token(&self, resolved: ResolvedStream, meta: CachedMeta) -> String {
        self.register_stream_token_with_candidate(resolved, meta, None, String::new())
    }

    fn register_stream_token_with_candidate(
        &self,
        resolved: ResolvedStream,
        meta: CachedMeta,
        candidate: Option<Candidate>,
        provider_id: String,
    ) -> String {
        let mut evicted = Vec::new();
        let token = {
            let mut guard = lock(&self.stream_tokens);
            if guard.len() >= MAX_ACTIVE_TOKENS {
                let expired_keys: Vec<String> = guard
                    .iter()
                    .filter(|(_, v)| v.at.elapsed() > STREAM_TOKEN_TTL)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in expired_keys {
                    if let Some(entry) = guard.remove(&k) {
                        evicted.push(entry);
                    }
                }
                if guard.len() >= MAX_ACTIVE_TOKENS {
                    let target = (MAX_ACTIVE_TOKENS * 4) / 5;
                    let mut entries: Vec<(String, Instant)> =
                        guard.iter().map(|(k, v)| (k.clone(), v.at)).collect();
                    entries.sort_by_key(|(_, at)| *at);
                    for (k, _) in entries {
                        if guard.len() < target {
                            break;
                        }
                        if let Some(entry) = guard.remove(&k) {
                            evicted.push(entry);
                        }
                    }
                }
            }
            let mut bytes = [0u8; 24];
            rand::rngs::OsRng.fill_bytes(&mut bytes);
            let token = hex_encode(&bytes);
            guard.insert(
                token.clone(),
                ActiveTokenEntry {
                    resolved,
                    meta,
                    candidate,
                    provider_id,
                    last_refreshed_at: None,
                    at: Instant::now(),
                },
            );
            token
        };
        self.release_stream_sessions(evicted);
        token
    }

    fn get_active_token(&self, token: &str) -> Option<ActiveTokenEntry> {
        let mut removed = None;
        let active = {
            let mut guard = lock(&self.stream_tokens);
            let expired = guard
                .get(token)
                .is_some_and(|e| e.at.elapsed() > STREAM_TOKEN_TTL);
            if expired {
                removed = guard.remove(token);
                None
            } else if let Some(entry) = guard.get_mut(token) {
                entry.at = Instant::now();
                Some(entry.clone())
            } else {
                None
            }
        };
        if let Some(entry) = removed {
            self.release_stream_sessions(vec![entry]);
        }
        active
    }

    /// Look up the upstream HTTP(S) URL, filename and size that a cast device can play without this node,
    /// for an active external/debrid stream token. `None` for an NNTP, torrent or HLS stream, for a stream
    /// that needs request headers, and for an expired token.
    pub fn direct_stream_info(&self, token: &str) -> Option<(String, String, u64)> {
        let entry = self.get_active_token(token)?;
        let url = direct_play_url_for(&entry.resolved);
        if url.is_empty() {
            return None;
        }
        Some((
            url.to_owned(),
            entry.resolved.filename().to_owned(),
            entry.resolved.size_bytes(),
        ))
    }

    /// `applyNodeState()`: the node opened, or the configuration changed.
    pub async fn apply_torrent_config(&self) {
        let cfg = self.store.get();
        self.home_relay
            .update(&cfg.home_relay.url, &self.node, self.allow_private_urls);
        let node = (self.node)();
        let private_routing = node.as_ref().is_some_and(|n| n.private_routing());
        if let Some(n) = node {
            n.serve_magnet_index(cfg.share_magnet_index && !private_routing);
        }
        let _ = self
            .torrent
            .sync_config(&cfg.torrent, private_routing)
            .await;
    }

    /// Clears prewarmed external stream entries and idle embedded torrent cache files.
    pub async fn clear_cache(&self) -> u64 {
        lock(&self.prewarm_cache).clear();
        self.torrent.clear_cache().await
    }

    pub async fn shutdown(&self) {
        self.home_relay.close();
        lock(&self.prewarm_cache).clear();
        let drained: Vec<ActiveTokenEntry> = {
            let mut guard = lock(&self.stream_tokens);
            guard.drain().map(|(_, v)| v).collect()
        };
        for entry in drained {
            release_proxied_stream_session(&entry.resolved);
            if let Some(sid) = entry.resolved.torrent_session_id() {
                self.torrent.release_session(sid).await;
            }
        }
        self.torrent.shutdown().await;
    }

    async fn push_config_to_account_sync(&self) {
        let Some(node) = (self.node)() else {
            return;
        };
        let Some(generation) = node.committed_account_generation() else {
            return;
        };
        if node.vault_locked().await {
            return;
        }
        if node.committed_account_generation() != Some(generation) {
            return;
        }
        let Ok(payload) = serde_json::to_value(self.store.export_for_sync()) else {
            return;
        };
        let _ = node
            .account_put_committed(generation, "external:config".to_owned(), payload)
            .await;
    }

    pub async fn sync_from_account(&self) -> bool {
        let Some(node) = (self.node)() else {
            return false;
        };
        let Some(generation) = node.committed_account_generation() else {
            return false;
        };
        if node.vault_locked().await {
            return false;
        }
        let Ok(acc) = node.account_state_committed(generation).await else {
            return false;
        };
        let Some(remote) = acc.raw.get("external:config").and_then(|v| v.get("value")) else {
            return false;
        };
        if node.committed_account_generation() != Some(generation) {
            return false;
        }
        let changed = self.store.import_from_sync(remote);
        if changed {
            lock(&self.prewarm_cache).clear();
            self.apply_torrent_config().await;
            self.notify_change();
        }
        changed
    }

    pub async fn recover_from_legacy_storage(
        &self,
        dirs: &[PathBuf],
    ) -> Result<bool, ExternalError> {
        let recovered = self.store.recover_legacy_storage(dirs)?;
        if recovered {
            lock(&self.prewarm_cache).clear();
            self.apply_torrent_config().await;
            self.push_config_to_account_sync().await;
            self.notify_change();
        }
        Ok(recovered)
    }

    pub fn capabilities(&self) -> ExternalCapabilities {
        let cfg = self.store.get();
        let active_debrid = cfg
            .debrid
            .iter()
            .filter(|d| d.enabled && !d.api_key.is_empty())
            .count();
        let active_indexers: Vec<&IndexerConfig> =
            cfg.indexers.iter().filter(|i| i.enabled).collect();
        let indexer_count = active_indexers.len();
        let usenet_ready = cfg
            .usenet
            .servers
            .iter()
            .any(|s| s.enabled && !s.host.is_empty())
            || (cfg.usenet.bridge.enabled && !cfg.usenet.bridge.url.is_empty());
        let torrent = self.torrent.status(&cfg.torrent);
        let private_routing = (self.node)().is_some_and(|n| n.private_routing());
        let torrent_available = torrent.available;
        let torrent_mode = torrent.mode.clone();
        let p2p_magnet_index = cfg.share_magnet_index && !private_routing;
        let home_relay_configured = cfg.home_relay.enabled && !cfg.home_relay.url.is_empty();
        let ready = torrent_available || active_debrid > 0 || usenet_ready || indexer_count > 0;

        ExternalCapabilities {
            debrid_count: active_debrid,
            indexer_count,
            usenet_ready,
            torrent,
            torrent_available,
            torrent_mode,
            p2p_magnet_index,
            home_relay_configured,
            ready,
        }
    }

    fn mask_view(&self, val: &mut Value) {
        if !(self.node)().is_some_and(|n| n.private_routing()) {
            return;
        }
        if let Some(obj) = val.as_object_mut() {
            obj.insert("shareMagnetIndex".to_owned(), Value::Bool(false));
            if let Some(t_obj) = obj.get_mut("torrent").and_then(Value::as_object_mut) {
                t_obj.insert("dhtEnabled".to_owned(), Value::Bool(false));
            }
        }
    }

    pub fn get_config(&self) -> Value {
        let mut val = serde_json::to_value(self.store.view()).unwrap_or_else(|_| json!({}));
        self.mask_view(&mut val);
        if let Some(obj) = val.as_object_mut() {
            obj.insert(
                "capabilities".to_owned(),
                serde_json::to_value(self.capabilities()).unwrap_or(Value::Null),
            );
        }
        val
    }

    pub async fn update_config(&self, patch: Value) -> Result<Value, ExternalError> {
        let view = self.store.update(&patch)?;
        lock(&self.prewarm_cache).clear();
        self.apply_torrent_config().await;
        self.push_config_to_account_sync().await;
        self.notify_change();
        let mut val = serde_json::to_value(view).unwrap_or_else(|_| json!({}));
        self.mask_view(&mut val);
        if let Some(obj) = val.as_object_mut() {
            obj.insert(
                "capabilities".to_owned(),
                serde_json::to_value(self.capabilities()).unwrap_or(Value::Null),
            );
        }
        Ok(val)
    }

    pub async fn test_target(&self, req: Value) -> Result<TestResult, ExternalError> {
        self.assert_external_allowed()?;
        let kind = req.get("kind").and_then(Value::as_str).unwrap_or("");
        let id = req.get("id").and_then(Value::as_str).unwrap_or("");
        let item = req.get("config").cloned().unwrap_or_else(|| json!({}));
        let saved = self.store.get();

        match kind {
            "debrid" => {
                let existing = if id.is_empty() {
                    None
                } else {
                    saved.debrid.iter().find(|d| d.id == id)
                };
                let raw_key = item
                    .get("apiKey")
                    .and_then(Value::as_str)
                    .map(js_trim)
                    .unwrap_or("");
                let api_key = if !raw_key.is_empty() && raw_key != KEEP_SECRET {
                    raw_key.to_owned()
                } else {
                    existing.map(|e| e.api_key.clone()).unwrap_or_default()
                };
                let merged = DebridProviderConfig {
                    id: id.to_owned(),
                    provider_type: item
                        .get("type")
                        .and_then(Value::as_str)
                        .map(|s| s.to_ascii_lowercase())
                        .or_else(|| existing.map(|e| e.provider_type.clone()))
                        .unwrap_or_default(),
                    name: item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| existing.map(|e| e.name.clone()))
                        .unwrap_or_default(),
                    enabled: item
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .or_else(|| existing.map(|e| e.enabled))
                        .unwrap_or(true),
                    priority: existing.map_or(0, |e| e.priority),
                    api_key,
                    base_url: item
                        .get("baseUrl")
                        .and_then(Value::as_str)
                        .map(|s| s.trim_end_matches('/').to_owned())
                        .or_else(|| existing.map(|e| e.base_url.clone()))
                        .unwrap_or_default(),
                    auto_clear_queue: existing.is_some_and(|e| e.auto_clear_queue),
                };
                debrid::test_debrid_account(&merged, 10_000, self.allow_private_urls).await
            }
            "indexer" => {
                let existing = if id.is_empty() {
                    None
                } else {
                    saved.indexers.iter().find(|i| i.id == id)
                };
                let raw_key = item
                    .get("apiKey")
                    .and_then(Value::as_str)
                    .map(js_trim)
                    .unwrap_or("");
                let api_key = if !raw_key.is_empty() && raw_key != KEEP_SECRET {
                    raw_key.to_owned()
                } else {
                    existing.map(|e| e.api_key.clone()).unwrap_or_default()
                };
                let merged = IndexerConfig {
                    id: id.to_owned(),
                    indexer_type: item
                        .get("type")
                        .and_then(Value::as_str)
                        .map(|s| s.to_ascii_lowercase())
                        .or_else(|| existing.map(|e| e.indexer_type.clone()))
                        .unwrap_or_default(),
                    preset: item
                        .get("preset")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| existing.map(|e| e.preset.clone()))
                        .unwrap_or_default(),
                    name: item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| existing.map(|e| e.name.clone()))
                        .unwrap_or_default(),
                    enabled: true,
                    priority: 0,
                    url: item
                        .get("url")
                        .and_then(Value::as_str)
                        .map(|s| s.trim_end_matches('/').to_owned())
                        .or_else(|| existing.map(|e| e.url.clone()))
                        .unwrap_or_default(),
                    api_key,
                    categories: item
                        .get("categories")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| existing.map(|e| e.categories.clone()))
                        .unwrap_or_default(),
                };
                test_indexer(&merged, 10_000, self.allow_private_urls).await
            }
            "usenet" => {
                let existing = if id.is_empty() {
                    None
                } else {
                    saved.usenet.servers.iter().find(|s| s.id == id)
                };
                let raw_pw = item.get("password").and_then(Value::as_str).unwrap_or("");
                let password = if !raw_pw.is_empty() && raw_pw != KEEP_SECRET {
                    raw_pw.to_owned()
                } else {
                    existing.map(|e| e.password.clone()).unwrap_or_default()
                };
                let tls = item
                    .get("tls")
                    .and_then(Value::as_bool)
                    .or_else(|| existing.map(|e| e.tls))
                    .unwrap_or(true);
                let port = item
                    .get("port")
                    .and_then(Value::as_u64)
                    .and_then(|p| u16::try_from(p).ok())
                    .filter(|&p| p > 0)
                    .or_else(|| existing.map(|e| e.port))
                    .unwrap_or(if tls { 563 } else { 119 });
                let merged = UsenetServerConfig {
                    id: id.to_owned(),
                    name: item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .or_else(|| existing.map(|e| e.name.clone()))
                        .unwrap_or_default(),
                    enabled: true,
                    host: item
                        .get("host")
                        .and_then(Value::as_str)
                        .map(|s| js_trim(s).to_owned())
                        .or_else(|| existing.map(|e| e.host.clone()))
                        .unwrap_or_default(),
                    port,
                    tls,
                    username: item
                        .get("username")
                        .and_then(Value::as_str)
                        .map(|s| js_trim(s).to_owned())
                        .or_else(|| existing.map(|e| e.username.clone()))
                        .unwrap_or_default(),
                    password,
                    connections: existing.map_or(4, |e| e.connections),
                };
                test_nntp_server(&merged, self.allow_private_urls, Duration::from_secs(10)).await
            }
            "torrent" => {
                let engine_url = item
                    .get("engineUrl")
                    .and_then(Value::as_str)
                    .map(|s| s.trim_end_matches('/').to_owned())
                    .filter(|s| !s.is_empty());
                if let Some(url) = engine_url {
                    let cfg = store::TorrentConfig {
                        enabled: true,
                        engine_url: url,
                        ..store::TorrentConfig::default()
                    };
                    self.torrent.test_connection(&cfg).await
                } else {
                    self.torrent.test_connection(&saved.torrent).await
                }
            }
            "homeRelay" => {
                let url = item
                    .get("url")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&saved.home_relay.url)
                    .trim_end_matches('/');
                if url.is_empty() {
                    return Err(ExternalError::bad_request("Home relay URL is required"));
                }
                let raw_tok = item
                    .get("apiToken")
                    .and_then(Value::as_str)
                    .map(js_trim)
                    .unwrap_or("");
                let token = if !raw_tok.is_empty() && raw_tok != KEEP_SECRET {
                    raw_tok
                } else {
                    saved.home_relay.api_token.as_str()
                };
                let res = http_json(
                    &format!("{url}/v1/status"),
                    HttpFetchOptions {
                        headers: auth_headers(token),
                        timeout_ms: 8_000,
                        allow_private: self.allow_private_urls,
                        allow_lan: true,
                        ..Default::default()
                    },
                )
                .await?;
                let tracker = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("tracker"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let Some(tracker) = tracker.filter(|_| res.status == 200) else {
                    return Err(ExternalError::bad_gateway(format!(
                        "Home relay answered HTTP {}",
                        res.status
                    )));
                };
                let preview: String = tracker.chars().take(12).collect();
                Ok(TestResult {
                    ok: true,
                    detail: format!("Relay ready (channel {preview}…)"),
                })
            }
            other => Err(ExternalError::bad_request(format!(
                "Unknown test target: {other}"
            ))),
        }
    }

    async fn query_p2p_magnets(
        &self,
        parsed: &CanonicalId,
        req_meta: &unified::SearchRequestMeta,
        can_use_p2p: bool,
    ) -> Vec<MagnetHit> {
        if !can_use_p2p {
            return Vec::new();
        }
        query_p2p_magnets((self.node)(), parsed, req_meta).await
    }

    fn cache_ranked_candidates(
        &self,
        ranked: &[RankedCandidate],
        parsed: &CanonicalId,
        meta_title: &str,
        year: Option<u32>,
    ) {
        let meta = CachedMeta {
            id: parsed.id.clone(),
            imdb_id: parsed.imdb_id.clone(),
            media_type: parsed.media_type.clone(),
            season: parsed.season,
            episode: parsed.episode,
            title: meta_title.to_owned(),
            year,
        };
        for r in ranked {
            self.remember_candidate(
                ranked_to_candidate(r.clone()),
                r.badges.clone(),
                meta.clone(),
            );
        }
    }

    /// Starts every source of a release search at once (`startUnifiedSearch`).
    fn start_search(
        &self,
        req: &Value,
        include_peartube: bool,
        include_p2p_magnets: bool,
        prefetched_p2p: Option<Vec<MagnetHit>>,
    ) -> search_job::UnifiedSearch {
        let (parsed, meta) = prepare_search_request(req);
        search_job::UnifiedSearch::start(search_job::SearchInput {
            parsed,
            meta,
            cfg: self.store.get(),
            node: (self.node)(),
            include_peartube,
            include_p2p: include_p2p_magnets,
            prefetched_p2p,
            prewarm: req["_prewarm"] == true,
            allow_private_urls: self.allow_private_urls,
            timeouts: search_job::SEARCH_TIMEOUTS,
        })
    }

    /// The ranking of what `job` has, with every candidate kept playable.
    fn answer_search(
        &self,
        job: &search_job::UnifiedSearch,
        remember: bool,
    ) -> search_job::Snapshot {
        let parsed_id = job.parsed_id();
        let snap = job.snapshot(self.get_cached_candidates_for_id(&parsed_id));
        if remember {
            let (parsed, meta) = job.cache_meta();
            self.cache_ranked_candidates(&snap.ranked, &parsed, &meta.0, meta.1);
        }
        snap
    }

    async fn search_streams_with_p2p(
        &self,
        req: &Value,
        include_peartube: bool,
        include_p2p_magnets: bool,
        prefetched_p2p: Option<Vec<MagnetHit>>,
    ) -> (SearchStreamsResponse, Vec<RankedCandidate>) {
        let job = self.start_search(req, include_peartube, include_p2p_magnets, prefetched_p2p);
        job.done().await;
        let snap = self.answer_search(&job, true);
        (snap.response, snap.ranked)
    }

    /// `searchStreams` (`createSearchJobs().search`): with `partial: true` it answers once any
    /// source has results, with `searchId`, `version` and the `pending` sources; asking again
    /// with that `searchId` and `version` waits for the next source and answers the merged
    /// ranking, until `complete`. Without either it answers once every source has.
    pub async fn search_streams(
        &self,
        mut req: Value,
    ) -> Result<SearchStreamsResponse, ExternalError> {
        let ask = search_job::take_job_ask(&mut req);
        if let Some(id) = ask.search_id.as_deref()
            && let Some(job) = self.search_jobs.get(id)
        {
            job.wait_for(ask.version, ask.wait).await;
            return Ok(self.answer_job(id, &job));
        }
        if !ask.partial {
            return Ok(self.search_streams_with_p2p(&req, true, true, None).await.0);
        }
        let job = self.start_search(&req, true, true, None);
        let id = self.search_jobs.add(job.clone());
        job.first_results(|| self.get_cached_candidates_for_id(&job.parsed_id()))
            .await;
        Ok(self.answer_job(&id, &job))
    }

    fn answer_job(&self, id: &str, job: &search_job::UnifiedSearch) -> SearchStreamsResponse {
        let remember = self.search_jobs.should_remember(id, job.version());
        let mut res = self.answer_search(job, remember).response;
        res.search_id = Some(id.to_owned());
        res
    }

    async fn resolve_via_torrent(
        &self,
        torrent_cfg: &store::TorrentConfig,
        candidate: &Candidate,
        meta: &CachedMeta,
    ) -> Result<ResolvedStream, ExternalError> {
        let t = self
            .torrent
            .resolve_magnet(
                torrent_cfg,
                candidate,
                TorrentResolveOptions {
                    file_idx: candidate.file_idx.and_then(|i| usize::try_from(i).ok()),
                    title: candidate.title.clone(),
                    season: meta.season,
                    episode: meta.episode,
                },
            )
            .await?;
        Ok(if let Some(session_id) = t.session_id {
            ResolvedStream::Torrent {
                session_id,
                filename: t.filename,
                size_bytes: t.size_bytes,
                provider: t.provider,
            }
        } else {
            ResolvedStream::Http {
                url: t.url,
                headers: Vec::new(),
                filename: t.filename,
                size_bytes: t.size_bytes,
                provider: t.provider,
            }
        })
    }

    async fn resolve_candidate_object(
        &self,
        candidate: &Candidate,
        badges: Vec<String>,
        meta: &CachedMeta,
        avoid_provider: Option<&str>,
    ) -> Result<ResolveResponse, ExternalError> {
        self.assert_external_allowed()?;
        let cfg = self.store.get();

        let (resolved, provider_id): (ResolvedStream, String) = if candidate.kind == "direct"
            && !candidate.direct_url.is_empty()
        {
            (resolve_direct_candidate(candidate), String::new())
        } else if candidate.kind == "nzb" {
            let u = resolve_usenet_candidate(
                &cfg.usenet,
                candidate,
                self.allow_private_urls,
                Duration::from_secs(15),
            )
            .await?;
            (ResolvedStream::from_usenet(u), String::new())
        } else if cfg
            .debrid
            .iter()
            .any(|d| d.enabled && !d.api_key.is_empty())
        {
            match resolve_with_debrid(
                &cfg.debrid,
                candidate,
                &DebridSelection {
                    file_idx: candidate.file_idx,
                    season: meta.season,
                    episode: meta.episode,
                    avoid_provider: avoid_provider
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    ..Default::default()
                },
                15_000,
                self.allow_private_urls,
            )
            .await
            {
                Ok(d) => (
                    ResolvedStream::Http {
                        url: d.url,
                        headers: Vec::new(),
                        filename: d.filename,
                        size_bytes: d.size_bytes,
                        provider: d.provider,
                    },
                    d.provider_id,
                ),
                Err(debrid_err) => {
                    if cfg.torrent.enabled
                        && matches!(candidate.kind.as_str(), "magnet" | "torrent")
                    {
                        (
                            self.resolve_via_torrent(&cfg.torrent, candidate, meta)
                                .await?,
                            String::new(),
                        )
                    } else {
                        return Err(debrid_err);
                    }
                }
            }
        } else if cfg.torrent.enabled {
            (
                self.resolve_via_torrent(&cfg.torrent, candidate, meta)
                    .await?,
                String::new(),
            )
        } else {
            return Err(ExternalError::bad_request(
                "Configure a debrid provider, Usenet server, or direct BitTorrent engine to stream this release",
            ));
        };

        let can_save = resolved.http_url().is_some() || resolved.torrent_session_id().is_some();
        let direct_url = direct_play_url_for(&resolved).to_owned();
        let filename = resolved.filename().to_owned();
        let size_bytes = resolved.size_bytes();
        let provider = resolved.provider().to_owned();
        let token = self.register_stream_token_with_candidate(
            resolved,
            meta.clone(),
            Some(candidate.clone()),
            provider_id,
        );

        Ok(ResolveResponse {
            mode: "external".to_owned(),
            kind: "stream".to_owned(),
            stream_token: token.clone(),
            stream_url: format!("/v1/external/stream/{token}"),
            direct_url,
            token,
            filename,
            size_bytes,
            provider,
            cached: candidate.cached,
            candidate: CandidateSummary {
                id: candidate.id.clone(),
                title: candidate.title.clone(),
                kind: candidate.kind.clone(),
                badges,
                cached: candidate.cached,
                size_bytes: if candidate.size_bytes > 0 {
                    candidate.size_bytes
                } else {
                    size_bytes
                },
                indexers: candidate.indexers.clone(),
            },
            can_save_to_peartube: can_save,
            can_save,
            home_relay_configured: cfg.home_relay.enabled && !cfg.home_relay.url.is_empty(),
        })
    }

    pub async fn resolve_candidate(
        &self,
        candidate_id: &str,
    ) -> Result<ResolveResponse, ExternalError> {
        self.resolve_candidate_with_options(candidate_id, None)
            .await
    }

    pub async fn resolve_candidate_with_options(
        &self,
        candidate_id: &str,
        avoid_provider: Option<&str>,
    ) -> Result<ResolveResponse, ExternalError> {
        let (candidate, meta) = self
            .get_cached_candidate(candidate_id)
            .ok_or_else(|| ExternalError::not_found("Release expired; search again"))?;
        let parsed = release_parser::parse_release(&candidate.title, &candidate.filename);
        self.resolve_candidate_object(&candidate, parsed.badges, &meta, avoid_provider)
            .await
    }

    fn get_prewarmed(&self, cache_key: &str) -> Option<PlayResponse> {
        if cache_key.is_empty() {
            return None;
        }
        let hit = {
            let mut guard = lock(&self.prewarm_cache);
            let expired = guard
                .get(cache_key)
                .is_some_and(|e| e.at.elapsed() > PREWARM_TTL);
            if expired {
                guard.remove(cache_key);
                None
            } else {
                guard.get(cache_key).cloned()
            }
        }?;
        if let PlayResponse::External { ref token, .. } = hit.result
            && !token.is_empty()
            && self.get_active_token(token).is_none()
        {
            lock(&self.prewarm_cache).remove(cache_key);
            return None;
        }
        Some(hit.result)
    }

    fn remember_prewarmed(&self, cache_key: &str, result: PlayResponse) {
        if cache_key.is_empty() {
            return;
        }
        let mut guard = lock(&self.prewarm_cache);
        if guard.len() >= MAX_PREWARM_ENTRIES {
            guard.retain(|_, v| v.at.elapsed() <= PREWARM_TTL);
            if guard.len() >= MAX_PREWARM_ENTRIES {
                let oldest = guard
                    .iter()
                    .min_by_key(|(_, v)| v.at)
                    .map(|(k, _)| k.clone());
                if let Some(k) = oldest {
                    guard.remove(&k);
                }
            }
        }
        guard.insert(
            cache_key.to_owned(),
            CachedPrewarmEntry {
                result,
                at: Instant::now(),
            },
        );
    }

    async fn try_play_peartube_local(&self, parsed: &CanonicalId) -> Option<PlayResponse> {
        let node = (self.node)()?;
        if parsed.id.is_empty() {
            return None;
        }
        let local_hits = node
            .search(Some(&parsed.id), SearchOptions::default())
            .await
            .ok()?;
        let preferred = local_hits
            .iter()
            .find(|e| e.local || (e.size > 0 && e.cached_bytes >= e.size))
            .or_else(|| local_hits.first())
            .cloned()?;
        let stream_url = preferred.stream_url.clone();
        Some(PlayResponse::PearTube {
            mode: "peartube".to_owned(),
            kind: "peartube".to_owned(),
            source: "library".to_owned(),
            entry: preferred,
            stream_url,
            can_save_to_peartube: false,
            can_save: false,
            candidates: Vec::new(),
            prewarmed: None,
        })
    }

    async fn try_play_peartube_global(
        &self,
        req: &Value,
        parsed: &CanonicalId,
    ) -> Option<PlayResponse> {
        let node = (self.node)()?;
        if parsed.id.is_empty() || node.private_routing() {
            return None;
        }
        let title_q = js_trim(
            req.get("title")
                .or_else(|| req.get("query"))
                .or_else(|| req.get("q"))
                .and_then(Value::as_str)
                .unwrap_or(""),
        );
        let hits = node
            .search_global(title_q, Some(&parsed.id), 24, req["_prewarm"] == true)
            .await
            .ok()?;
        let magnet_url = hits.iter().find_map(|h| {
            let id_match = h.get("id").and_then(Value::as_str) == Some(parsed.id.as_str());
            let mag = h
                .get("magnetUrl")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            if id_match { mag } else { None }
        })?;
        let OpenUri::Watch { entry } = node.open_uri(magnet_url, false).await.ok()? else {
            return None;
        };
        let stream_url = entry.stream_url.clone();
        Some(PlayResponse::PearTube {
            mode: "peartube".to_owned(),
            kind: "peartube".to_owned(),
            source: "global".to_owned(),
            entry,
            stream_url,
            can_save_to_peartube: false,
            can_save: false,
            candidates: Vec::new(),
            prewarmed: None,
        })
    }

    pub async fn resolve_play(&self, req: Value) -> Result<PlayResponse, ExternalError> {
        if let Some(cid) = req
            .get("candidateId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let avoid = req
                .get("avoidProvider")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let r = self.resolve_candidate_with_options(cid, avoid).await?;
            return Ok(PlayResponse::External {
                mode: r.mode,
                kind: r.kind,
                token: r.token,
                stream_token: r.stream_token,
                stream_url: r.stream_url,
                direct_url: r.direct_url,
                filename: r.filename,
                size_bytes: r.size_bytes,
                provider: r.provider,
                cached: r.cached,
                candidate: r.candidate,
                can_save_to_peartube: r.can_save_to_peartube,
                can_save: r.can_save,
                home_relay_configured: r.home_relay_configured,
                candidates: Vec::new(),
                errors: Vec::new(),
                prewarmed: None,
            });
        }

        let (parsed, req_meta) = prepare_search_request(&req);
        let prefer_external = req
            .get("preferExternal")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let skip_cache = req
            .get("skipCache")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        if !prefer_external && let Some(hit) = self.try_play_peartube_local(&parsed).await {
            return Ok(hit);
        }

        let cache_key = if !parsed.id.is_empty() {
            if prefer_external {
                format!("ext:{}", parsed.id)
            } else {
                parsed.id.clone()
            }
        } else {
            String::new()
        };
        if !skip_cache && let Some(mut warmed) = self.get_prewarmed(&cache_key) {
            match &mut warmed {
                PlayResponse::PearTube { prewarmed, .. }
                | PlayResponse::External { prewarmed, .. } => {
                    *prewarmed = Some(true);
                }
            }
            return Ok(warmed);
        }

        let prefetched_p2p = if !prefer_external {
            let cfg = self.store.get();
            let private_routing = (self.node)().is_some_and(|n| n.private_routing());
            let can_use_p2p = !private_routing && cfg.share_magnet_index && (self.node)().is_some();
            let (global_hit, p2p_hits) = tokio::join!(
                self.try_play_peartube_global(&req, &parsed),
                self.query_p2p_magnets(&parsed, &req_meta, can_use_p2p)
            );
            if let Some(hit) = global_hit {
                return Ok(hit);
            }
            Some(p2p_hits)
        } else {
            None
        };

        self.assert_external_allowed()?;
        if parsed.id.is_empty() && req_meta.query.is_empty() && req_meta.title.is_empty() {
            return Err(ExternalError::bad_request("Missing media id or query"));
        }
        let (search_res, ranked_list) = self
            .search_streams_with_p2p(&req, false, !prefer_external, prefetched_p2p)
            .await;
        let playable: Vec<&RankedCandidate> = ranked_list.iter().filter(|c| !c.rejected).collect();
        if playable.is_empty() {
            return Err(ExternalError::not_found(
                "No streams found on PearTube or configured external indexers",
            ));
        }

        let meta_title = if !req_meta.title.is_empty() {
            req_meta.title
        } else {
            req_meta.query
        };
        let meta = CachedMeta {
            id: parsed.id.clone(),
            imdb_id: parsed.imdb_id.clone(),
            media_type: parsed.media_type.clone(),
            season: parsed.season,
            episode: parsed.episode,
            title: meta_title,
            year: req_meta.year,
        };

        let mut attempts = Vec::new();
        for item in playable.into_iter().take(MAX_RESOLVE_PLAY_ATTEMPTS) {
            let cand = ranked_to_candidate(item.clone());
            match self
                .resolve_candidate_object(&cand, item.badges.clone(), &meta, None)
                .await
            {
                Ok(r) => {
                    let is_bt = r.provider == "bittorrent";
                    let resp = PlayResponse::External {
                        mode: r.mode,
                        kind: r.kind,
                        token: r.token,
                        stream_token: r.stream_token,
                        stream_url: r.stream_url,
                        direct_url: r.direct_url,
                        filename: r.filename,
                        size_bytes: r.size_bytes,
                        provider: r.provider,
                        cached: r.cached,
                        candidate: r.candidate,
                        can_save_to_peartube: r.can_save_to_peartube,
                        can_save: r.can_save,
                        home_relay_configured: r.home_relay_configured,
                        candidates: search_res.candidates,
                        errors: search_res.errors,
                        prewarmed: None,
                    };
                    let has_debrid = self
                        .store
                        .get()
                        .debrid
                        .iter()
                        .any(|d| d.enabled && !d.api_key.is_empty());
                    if !(has_debrid && is_bt) {
                        self.remember_prewarmed(&cache_key, resp.clone());
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    let short_title: String = item.title.chars().take(48).collect();
                    attempts.push(format!("{short_title}: {}", err.message));
                }
            }
        }

        Err(ExternalError::bad_gateway(format!(
            "Could not resolve a playable stream: {}",
            attempts.join(" | ")
        )))
    }

    pub async fn prewarm_play(&self, mut req: Value) -> PrewarmResponse {
        let (parsed, _) = prepare_search_request(&req);
        if parsed.id.is_empty() {
            return PrewarmResponse {
                ok: false,
                id: String::new(),
                mode: None,
                cached: false,
                reason: Some("Missing canonical media id".to_owned()),
            };
        }
        let prefer_external = req
            .get("preferExternal")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let cache_key = if prefer_external {
            format!("ext:{}", parsed.id)
        } else {
            parsed.id.clone()
        };
        if let Some(existing) = self.get_prewarmed(&cache_key) {
            let mode = match &existing {
                PlayResponse::PearTube { mode, .. } | PlayResponse::External { mode, .. } => {
                    mode.clone()
                }
            };
            return PrewarmResponse {
                ok: true,
                id: parsed.id,
                mode: Some(mode),
                cached: true,
                reason: None,
            };
        }
        req["_prewarm"] = Value::Bool(true);
        match self.resolve_play(req).await {
            Ok(res) => {
                let mode = match &res {
                    PlayResponse::PearTube { mode, .. } | PlayResponse::External { mode, .. } => {
                        mode.clone()
                    }
                };
                self.remember_prewarmed(&cache_key, res);
                PrewarmResponse {
                    ok: true,
                    id: parsed.id,
                    mode: Some(mode),
                    cached: false,
                    reason: None,
                }
            }
            Err(err) => PrewarmResponse {
                ok: false,
                id: parsed.id,
                mode: None,
                cached: false,
                reason: Some(err.message),
            },
        }
    }

    pub async fn save_to_peartube(&self, req: Value) -> Result<SaveResponse, ExternalError> {
        self.save_to_peartube_with_origin(req, None).await
    }

    pub async fn save_to_peartube_with_origin(
        &self,
        req: Value,
        request_origin: Option<&str>,
    ) -> Result<SaveResponse, ExternalError> {
        let cfg = self.store.get();
        let mut parsed = parse_canonical_id(&req);
        let req_title = req.get("title").and_then(Value::as_str).unwrap_or("");
        let is_private = req.get("private").and_then(Value::as_bool).unwrap_or(false);
        let mut fallback_year = opt_year(req.get("year"));

        let req_token = ["token", "streamToken"].into_iter().find_map(|key| {
            req.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        });
        let (tok, active) = if let Some(tok) = req_token {
            let active = self
                .get_active_token(tok)
                .ok_or_else(|| ExternalError::not_found("Stream session expired"))?;
            (tok.to_owned(), Some(active))
        } else if let Some(cid) = req
            .get("candidateId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let resolved = self.resolve_candidate(cid).await?;
            let active = self.get_active_token(&resolved.token);
            (resolved.token, active)
        } else {
            // A Discover video has no stream token: the home relay saves its page URL itself.
            // The relay refuses a URL that is not http(s).
            let page_url = req.get("url").and_then(Value::as_str).map(js_trim);
            if let Some(page_url) = page_url.filter(|url| {
                !url.is_empty() && req.get("target").and_then(Value::as_str) == Some("relay")
            }) {
                let mut body = json!({
                    "title": save_title(req_title, page_url, is_private, now_ms()),
                    "source": { "url": page_url, "page": true, "audio": false },
                    "private": is_private,
                });
                if let Some(id) = req.get("id").and_then(Value::as_str).filter(|id| is_id(id)) {
                    body["id"] = json!(id);
                }
                return home_relay_acquire(&cfg.home_relay, body, self.allow_private_urls).await;
            }
            (String::new(), None)
        };
        let Some(active) = active else {
            return Err(ExternalError::bad_request(
                "No stream token or candidateId provided",
            ));
        };
        if parsed.id.is_empty() && !active.meta.id.is_empty() {
            parsed = CanonicalId {
                id: active.meta.id.clone(),
                imdb_id: active.meta.imdb_id.clone(),
                media_type: active.meta.media_type.clone(),
                season: active.meta.season,
                episode: active.meta.episode,
            };
        }
        let link = active.resolved.link();
        let mut name = without_links(req_title, link);
        // Everybody can read the title of a private save: a name that the person did not see never becomes one.
        if name.is_empty() && !is_private {
            name = without_links(&active.meta.title, link);
            if name.is_empty() {
                name = without_links(active.resolved.filename(), link);
            }
        }
        if fallback_year.is_none() {
            fallback_year = active.meta.year;
        }

        let target = req
            .get("target")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(
                if cfg.home_relay.enabled && !cfg.home_relay.url.is_empty() {
                    "relay"
                } else {
                    "local"
                },
            );
        if target != "local" && target != "relay" {
            return Err(ExternalError::bad_request(format!(
                "Unsupported save target: {target}"
            )));
        }
        if target == "relay" && (!cfg.home_relay.enabled || cfg.home_relay.url.is_empty()) {
            return Err(ExternalError::bad_request(
                "Home relay is not enabled or configured",
            ));
        }
        let upstream_url = resolve_save_upstream_url(
            &active.resolved,
            target,
            request_origin.unwrap_or(""),
            &tok,
        )?;

        let media_id = if !parsed.id.is_empty() {
            parsed.id.clone()
        } else {
            let digest = Sha256::digest(format!("{name}:{}", now_ms()).as_bytes());
            let hex = hex_encode(&digest);
            format!("clip:{}", hex.get(..16).unwrap_or(&hex))
        };
        {
            let mut cache = lock(&self.prewarm_cache);
            cache.remove(&media_id);
            cache.remove(&format!("ext:{media_id}"));
        }
        let title = if !name.is_empty() || (!parsed.imdb_id.is_empty() && !is_private) {
            format_acquire_title(&name, fallback_year, &parsed)
        } else {
            save_title(req_title, link, is_private, now_ms())
        };

        if target == "relay" {
            let body = json!({
                "id": media_id,
                "title": title,
                "source": { "url": upstream_url },
                "private": is_private,
            });
            return home_relay_acquire(&cfg.home_relay, body, self.allow_private_urls).await;
        }

        let acquirer = (self.acquirer)()
            .ok_or_else(|| ExternalError::not_found("Local acquirer is unavailable"))?;
        let job_req = json!({
            "id": media_id,
            "title": title,
            "source": { "url": upstream_url },
            "channel": req.get("channel").cloned().unwrap_or(Value::Null),
            "private": is_private,
        });
        let job = acquirer
            .add(job_req)
            .await
            .map_err(ExternalError::bad_request)?;
        self.notify_change();

        Ok(SaveResponse {
            target: "local".to_owned(),
            job,
            id: media_id,
            title,
        })
    }

    pub fn is_internal_stream_url(url: &str) -> bool {
        url.starts_with(INTERNAL_STREAM_PREFIX)
    }

    pub async fn open_acquire_stream(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<SourceResponse, SourceError> {
        let Some(token) = url.strip_prefix(INTERNAL_STREAM_PREFIX) else {
            return Err(SourceError::new("Invalid internal stream URL"));
        };
        let Some(active) = self.get_active_token(token) else {
            return Err(SourceError {
                message: "Stream session expired".to_owned(),
                status: Some(404),
                retry_after: None,
            });
        };
        let Some(session_id) = active.resolved.torrent_session_id() else {
            return Err(SourceError {
                message: "Internal stream token does not reference a torrent session".to_owned(),
                status: Some(400),
                retry_after: None,
            });
        };
        let Some(resolver) = self.torrent.resolver() else {
            return Err(SourceError {
                message: "Embedded BitTorrent engine unavailable".to_owned(),
                status: Some(503),
                retry_after: None,
            });
        };
        let total = active.resolved.size_bytes();
        let range_hdr = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("range"))
            .map(|(_, v)| v.as_str());
        let range = match range_hdr {
            Some(h) => parse_byte_range(h, total),
            None if total > 0 => Some((0, total - 1)),
            None => None,
        };
        let Some((start, end)) = range.filter(|_| total > 0) else {
            return Err(SourceError {
                message: "Range not satisfiable".to_owned(),
                status: Some(416),
                retry_after: None,
            });
        };
        let len = end - start + 1;
        let reader = resolver
            .open_range_stream(session_id, start, end)
            .await
            .map_err(|e| SourceError {
                message: e.message,
                status: Some(e.status),
                retry_after: None,
            })?;
        let mut resp_headers = vec![
            (
                "content-type".to_owned(),
                proxy::guess_content_type(active.resolved.filename()).to_owned(),
            ),
            ("accept-ranges".to_owned(), "bytes".to_owned()),
            ("content-length".to_owned(), len.to_string()),
        ];
        let status = if range_hdr.is_some() {
            resp_headers.push((
                "content-range".to_owned(),
                format!("bytes {start}-{end}/{total}"),
            ));
            206
        } else {
            200
        };
        Ok(SourceResponse {
            status,
            headers: resp_headers,
            url: url.to_owned(),
            body: reader,
        })
    }

    fn invalidate_prewarm_for_token(&self, token: &str) {
        if token.is_empty() {
            return;
        }
        let mut guard = lock(&self.prewarm_cache);
        guard.retain(|_, entry| {
            !matches!(
                &entry.result,
                PlayResponse::External { token: t, .. } if t == token
            )
        });
    }

    pub async fn refresh_stream(
        &self,
        token: &str,
        force: bool,
    ) -> Result<RefreshStreamResponse, ExternalError> {
        self.assert_external_allowed()?;
        let active = self
            .get_active_token(token)
            .ok_or_else(|| ExternalError::not_found("Stream session expired"))?;
        self.invalidate_prewarm_for_token(token);

        let cur_direct = direct_play_url_for(&active.resolved).to_owned();
        let cur_provider = active.resolved.provider().to_owned();
        let make_resp =
            |refreshed: bool, direct_url: String, provider: String| RefreshStreamResponse {
                ok: true,
                refreshed,
                token: token.to_owned(),
                stream_url: format!("/v1/external/stream/{token}"),
                direct_url,
                provider,
            };

        if !matches!(active.resolved, ResolvedStream::Http { .. }) {
            return Ok(make_resp(false, cur_direct, cur_provider));
        }
        let Some(candidate) = active
            .candidate
            .as_ref()
            .filter(|c| c.kind != "direct" && c.kind != "nzb")
        else {
            return Ok(make_resp(false, cur_direct, cur_provider));
        };
        if !force
            && active
                .last_refreshed_at
                .is_some_and(|at| at.elapsed() < REFRESH_COOLDOWN)
        {
            return Ok(make_resp(false, cur_direct, cur_provider));
        }

        let cfg = self.store.get();
        let mut ordered: Vec<DebridProviderConfig> = cfg
            .debrid
            .iter()
            .filter(|d| d.enabled && !d.api_key.is_empty())
            .cloned()
            .collect();
        if ordered.is_empty() {
            return Ok(make_resp(false, cur_direct, cur_provider));
        }
        if !active.provider_id.is_empty() {
            ordered.sort_by_key(|d| if d.id == active.provider_id { 0 } else { 1 });
        }

        let sel = DebridSelection {
            file_idx: candidate.file_idx,
            season: active.meta.season,
            episode: active.meta.episode,
            ..Default::default()
        };
        match resolve_with_debrid(&ordered, candidate, &sel, 15_000, self.allow_private_urls).await
        {
            Ok(fresh) if !fresh.url.is_empty() => {
                let prev_size = active.resolved.size_bytes();
                let next_size = fresh.size_bytes;
                if prev_size > 0 && next_size > 0 && prev_size != next_size {
                    let mut guard = lock(&self.stream_tokens);
                    if let Some(entry) = guard.get_mut(token) {
                        entry.last_refreshed_at = Some(Instant::now());
                    }
                    return Ok(make_resp(false, cur_direct, cur_provider));
                }
                let next_url = fresh.url.clone();
                let next_provider = if fresh.provider.is_empty() {
                    cur_provider
                } else {
                    fresh.provider.clone()
                };
                {
                    let mut guard = lock(&self.stream_tokens);
                    if let Some(entry) = guard.get_mut(token) {
                        if let ResolvedStream::Http {
                            ref mut url,
                            ref mut provider,
                            ref mut size_bytes,
                            ..
                        } = entry.resolved
                        {
                            *url = fresh.url;
                            if !fresh.provider.is_empty() {
                                *provider = fresh.provider;
                            }
                            if *size_bytes == 0 && next_size > 0 {
                                *size_bytes = next_size;
                            }
                        }
                        if !fresh.provider_id.is_empty() {
                            entry.provider_id = fresh.provider_id;
                        }
                        entry.last_refreshed_at = Some(Instant::now());
                        entry.at = Instant::now();
                    }
                }
                Ok(make_resp(true, next_url, next_provider))
            }
            Ok(_) | Err(_) => {
                let mut guard = lock(&self.stream_tokens);
                if let Some(entry) = guard.get_mut(token) {
                    entry.last_refreshed_at = Some(Instant::now());
                }
                Ok(make_resp(false, cur_direct, cur_provider))
            }
        }
    }

    pub async fn proxy_stream(
        &self,
        token: &str,
        method: &Method,
        range_header: Option<&str>,
    ) -> StreamProxyResponse {
        let Some(active) = self.get_active_token(token) else {
            return StreamProxyResponse::json_error(404, "Stream session expired");
        };
        let is_http = matches!(active.resolved, ResolvedStream::Http { .. });
        let first = serve_proxied_stream_with_torrent(
            &active.resolved,
            method,
            range_header,
            self.allow_private_urls,
            self.torrent.resolver(),
        )
        .await;
        let retryable_upstream = matches!(
            first.status,
            401 | 403 | 404 | 410 | 429 | 500 | 502 | 503 | 504
        );
        if is_http
            && retryable_upstream
            && let Ok(refreshed) = self.refresh_stream(token, false).await
            && refreshed.refreshed
            && let Some(updated) = self.get_active_token(token)
        {
            return serve_proxied_stream_with_torrent(
                &updated.resolved,
                method,
                range_header,
                self.allow_private_urls,
                self.torrent.resolver(),
            )
            .await;
        }
        first
    }

    pub async fn browse_catalog(&self, query: CatalogBrowseQuery) -> CatalogBrowseResponse {
        let node = (self.node)();
        self.catalog
            .browse(query, node.as_deref(), self.settings.as_ref())
            .await
    }

    pub async fn title_detail(
        &self,
        raw_id: &str,
        type_hint: &str,
    ) -> Result<TitleDetailResponse, ExternalError> {
        let node = (self.node)();
        self.catalog
            .title_detail(raw_id, type_hint, node.as_deref(), self.settings.as_ref())
            .await
    }

    /// `catalog.similar`: titles like `raw_id`, with the library marks of this node.
    pub async fn similar_catalog(
        &self,
        raw_id: &str,
        query: SimilarQuery,
    ) -> Result<SimilarResponse, ExternalError> {
        let mut res = self
            .similar
            .similar(
                raw_id,
                query,
                &self.settings.cinemeta_url(),
                &self.store.get().tmdb_api_key,
            )
            .await?;
        if !res.items.is_empty() {
            let node = (self.node)();
            res.items = self
                .catalog
                .annotate(std::mem::take(&mut res.items), node.as_deref())
                .await;
        }
        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A ranked (and cached) P2P candidate keeps its release name, so it still ranks by it
    /// when read back (`releaseName` travels with the app's candidate object).
    #[test]
    fn a_ranked_p2p_candidate_keeps_its_release_name() {
        let c = Candidate {
            id: "p2p-1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Garden Hour".to_owned(),
            release_name: "Weeds.S01E01.720p.WEB-DL".to_owned(),
            ..Candidate::default()
        };
        let ranked = release_parser::rank_candidates(
            vec![c],
            &release_parser::RankingConfig::default(),
            None,
        );
        let back = ranked_to_candidate(ranked.into_iter().next().expect("ranked"));
        assert_eq!(back.release_name, "Weeds.S01E01.720p.WEB-DL");
    }
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    pub(super) struct MockNodeState {
        /// This node's own LAN endpoint.
        pub(super) lan: Option<(String, u16)>,
        local_entries: Mutex<Vec<Entry>>,
        global_hits: Mutex<Vec<Value>>,
        global_search_calls: AtomicUsize,
        /// The `background` flag of each global search.
        global_search_background: Mutex<Vec<bool>>,
        open_uri_entry: Mutex<Option<Entry>>,
        private_routing: AtomicBool,
        vault_locked: AtomicBool,
        account_puts: Mutex<Vec<(String, Value)>>,
        remote_account_state: Mutex<AccountState>,
    }

    impl Default for MockNodeState {
        fn default() -> Self {
            Self {
                lan: None,
                local_entries: Mutex::new(Vec::new()),
                global_hits: Mutex::new(Vec::new()),
                global_search_calls: AtomicUsize::new(0),
                global_search_background: Mutex::new(Vec::new()),
                open_uri_entry: Mutex::new(None),
                private_routing: AtomicBool::new(false),
                vault_locked: AtomicBool::new(false),
                account_puts: Mutex::new(Vec::new()),
                remote_account_state: Mutex::new(AccountState::default()),
            }
        }
    }

    impl ExternalNode for MockNodeState {
        fn lan_address(&self) -> Option<(String, u16)> {
            self.lan.clone()
        }

        fn search<'a>(
            &'a self,
            id: Option<&'a str>,
            _options: SearchOptions,
        ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
            let entries = lock(&self.local_entries).clone();
            let filtered = match id {
                Some(target) => entries.into_iter().filter(|e| e.id == target).collect(),
                None => entries,
            };
            Box::pin(async move { Ok(filtered) })
        }

        fn search_global<'a>(
            &'a self,
            _query: &'a str,
            _id: Option<&'a str>,
            _limit: usize,
            background: bool,
        ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
            self.global_search_calls.fetch_add(1, Ordering::AcqRel);
            lock(&self.global_search_background).push(background);
            let hits = lock(&self.global_hits).clone();
            Box::pin(async move { Ok(hits) })
        }

        fn open_uri<'a>(
            &'a self,
            _uri: &'a str,
            _join_source: bool,
        ) -> BoxFuture<'a, Result<OpenUri, String>> {
            let entry = lock(&self.open_uri_entry).clone();
            Box::pin(async move {
                entry
                    .map(|entry| OpenUri::Watch { entry })
                    .ok_or_else(|| "not found".to_owned())
            })
        }

        fn private_routing(&self) -> bool {
            self.private_routing.load(Ordering::Acquire)
        }

        fn meta(&self) -> Option<Arc<dyn ExternalMeta>> {
            None
        }

        fn vault_locked(&self) -> BoxFuture<'static, bool> {
            let locked = self.vault_locked.load(Ordering::Acquire);
            Box::pin(async move { locked })
        }

        fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
            let st = lock(&self.remote_account_state).clone();
            Box::pin(async move { Ok(st) })
        }

        fn account_put(&self, key: String, value: Value) -> BoxFuture<'static, Result<(), String>> {
            lock(&self.account_puts).push((key, value));
            Box::pin(async { Ok(()) })
        }
    }

    struct MockAcquirer {
        calls: Mutex<Vec<Value>>,
    }

    impl MockAcquirer {
        fn new() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl ExternalAcquirer for MockAcquirer {
        fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, String>> {
            lock(&self.calls).push(request.clone());
            Box::pin(
                async move { Ok(json!({ "id": "job-1", "status": "queued", "req": request })) },
            )
        }
    }

    fn mk_entry(id: &str, stream_url: &str) -> Entry {
        Entry {
            availability: None,
            key: "k1".to_owned(),
            id: id.to_owned(),
            title: "The Matrix".to_owned(),
            size: 1000,
            sha256: String::new(),
            local: true,
            pinned: None,
            cached_bytes: 1000,
            copy_bytes: 0,
            listed_bytes: None,
            private_entry: false,
            epoch: 0,
            locked: false,
            source: String::new(),
            source_kind: String::new(),
            music: None,
            season: None,
            episode: None,
            series_key: String::new(),
            base_title: String::new(),
            year: None,
            stream_url: stream_url.to_owned(),
            magnet_url: String::new(),
        }
    }

    #[test]
    fn canonical_id_and_acquire_title_formatting() {
        let p1 = parse_canonical_id(&json!({ "id": "tt0133093" }));
        assert_eq!(p1.id, "imdb:tt0133093");
        assert_eq!(p1.imdb_id, "tt0133093");
        assert_eq!(p1.media_type, "movie");

        let p2 = parse_canonical_id(&json!({ "id": "imdb:tt0903747:s01e02" }));
        assert_eq!(p2.id, "imdb:tt0903747:s01e02");
        assert_eq!(p2.media_type, "series");
        assert_eq!(p2.season, Some(1));
        assert_eq!(p2.episode, Some(2));

        let p3 = parse_canonical_id(&json!({ "id": "tt0903747:1:2" }));
        assert_eq!(p3.id, "imdb:tt0903747:s01e02");

        let p4 = parse_canonical_id(&json!({ "imdbId": "tt0903747", "season": 3, "episode": 4 }));
        assert_eq!(p4.id, "imdb:tt0903747:s03e04");

        assert_eq!(
            format_acquire_title("The Matrix", Some(1999), &p1),
            "The Matrix 1999"
        );
        assert_eq!(
            format_acquire_title("The Matrix 1999", Some(1999), &p1),
            "The Matrix 1999"
        );
        assert_eq!(
            format_acquire_title("Breaking Bad", None, &p2),
            "Breaking Bad S01E02"
        );
        assert_eq!(
            format_acquire_title("Breaking Bad S01E02", None, &p2),
            "Breaking Bad S01E02"
        );
    }

    #[tokio::test]
    async fn play_cascade_peartube_library_then_global_then_external() {
        let dir = tempfile::tempdir().expect("tempdir");
        let indexer_hits = Arc::new(AtomicUsize::new(0));
        let ih_hits = Arc::clone(&indexer_hits);
        let ih1 = "1111111111111111111111111111111111111111";
        let ih2 = "2222222222222222222222222222222222222222";

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&ih_hits);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let hits = Arc::clone(&hits);
                        async move {
                            let path = req.uri().path().to_owned();
                            let body_bytes =
                                req.into_body().collect().await.expect("body").to_bytes();
                            let body_str = String::from_utf8_lossy(&body_bytes);
                            let resp = match path.as_str() {
                                "/stremio/stream/movie/tt0133093.json" => {
                                    hits.fetch_add(1, Ordering::Relaxed);
                                    Response::new(Full::new(Bytes::from(
                                        json!({
                                            "streams": [
                                                { "title": "First.2160p.BluRay", "infoHash": ih1 },
                                                { "title": "Second.1080p.WEB-DL", "infoHash": ih2 }
                                            ]
                                        })
                                        .to_string(),
                                    )))
                                }
                                "/rd/torrents/addMagnet" => {
                                    if body_str.contains(ih1) {
                                        Response::new(Full::new(Bytes::from(json!({"id": "fail1"}).to_string())))
                                    } else {
                                        Response::new(Full::new(Bytes::from(json!({"id": "ok2"}).to_string())))
                                    }
                                }
                                "/rd/torrents/info/fail1" => Response::new(Full::new(Bytes::from(
                                    json!({"status": "queued", "files": [], "links": []}).to_string(),
                                ))),
                                "/rd/torrents/selectFiles/fail1" => Response::new(Full::new(Bytes::from("{}"))),
                                "/rd/torrents/info/ok2" => Response::new(Full::new(Bytes::from(
                                    json!({"status": "downloaded", "files": [{"id": 1, "path": "/ok.mkv", "bytes": 900}], "links": ["https://rd/l2"]}).to_string(),
                                ))),
                                "/rd/torrents/selectFiles/ok2" => Response::new(Full::new(Bytes::from("{}"))),
                                "/rd/unrestrict/link" => Response::new(Full::new(Bytes::from(
                                    json!({"download": format!("http://127.0.0.1:{port}/cdn/ok.mkv"), "filename": "ok.mkv", "filesize": 900}).to_string(),
                                ))),
                                "/cdn/ok.mkv" => Response::new(Full::new(Bytes::from("video-data"))),
                                _ => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp"),
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let node = Arc::new(MockNodeState::default());
        let acquirer = Arc::new(MockAcquirer::new());
        let node_getter: NodeGetter = {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        };
        let acq_getter: AcquirerGetter = {
            let a = Arc::clone(&acquirer);
            Arc::new(move || Some(Arc::clone(&a) as Arc<dyn ExternalAcquirer>))
        };

        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: node_getter,
            acquirer: acq_getter,
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });

        host.update_config(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{port}/stremio") }],
            "debrid": [{ "type": "realdebrid", "apiKey": "rdkey", "baseUrl": format!("http://127.0.0.1:{port}/rd") }]
        }))
        .await
        .expect("config");

        // 1. Local library hit returns peartube/library without touching indexers
        lock(&node.local_entries).push(mk_entry("imdb:tt0133093", "http://127.0.0.1:8175/blob/1"));
        let p_lib = tokio::time::timeout(
            TEST_TIMEOUT,
            host.resolve_play(json!({ "id": "imdb:tt0133093" })),
        )
        .await
        .expect("lib timeout")
        .expect("lib play");
        assert!(matches!(p_lib, PlayResponse::PearTube { ref source, .. } if source == "library"));
        assert_eq!(indexer_hits.load(Ordering::Relaxed), 0);

        // 2. Global P2P hit
        lock(&node.local_entries).clear();
        lock(&node.global_hits).push(json!({
            "id": "imdb:tt0133093",
            "magnetUrl": "peartube://watch/abc"
        }));
        *lock(&node.open_uri_entry) =
            Some(mk_entry("imdb:tt0133093", "http://127.0.0.1:8175/blob/2"));
        let p_glob = tokio::time::timeout(
            TEST_TIMEOUT,
            host.resolve_play(json!({ "id": "imdb:tt0133093" })),
        )
        .await
        .expect("global timeout")
        .expect("global play");
        assert!(matches!(p_glob, PlayResponse::PearTube { ref source, .. } if source == "global"));
        assert_eq!(indexer_hits.load(Ordering::Relaxed), 0);

        // 3. External fallback (preferExternal or no global hit): first candidate fails, second succeeds
        lock(&node.global_hits).clear();
        let p_ext = tokio::time::timeout(
            TEST_TIMEOUT,
            host.resolve_play(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
        )
        .await
        .expect("ext timeout")
        .expect("ext play");
        match p_ext {
            PlayResponse::External {
                token,
                filename,
                provider,
                candidates,
                ..
            } => {
                assert_eq!(token.len(), 48);
                assert_eq!(filename, "ok.mkv");
                assert_eq!(provider, "realdebrid");
                assert_eq!(candidates.len(), 2);
                let proxied = host.proxy_stream(&token, &Method::GET, None).await;
                assert_eq!(proxied.status, 200);
                let bytes = proxied
                    .body
                    .into_http_body()
                    .collect()
                    .await
                    .expect("collect")
                    .to_bytes();
                assert_eq!(bytes.as_ref(), b"video-data");
            }
            PlayResponse::PearTube { .. } => {
                unreachable!("expected external play");
            }
        }
        assert!(lock(&acquirer.calls).is_empty());

        handle.abort();
    }

    #[tokio::test]
    async fn save_to_peartube_local_and_home_relay_handoff() {
        type RelayCalls = Arc<Mutex<Vec<(Option<String>, Value)>>>;
        let dir = tempfile::tempdir().expect("tempdir");
        let relay_calls: RelayCalls = Arc::new(Mutex::new(Vec::new()));
        let rc_srv = Arc::clone(&relay_calls);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let rc = Arc::clone(&rc_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let rc = Arc::clone(&rc);
                        async move {
                            let path = req.uri().path().to_owned();
                            let auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let body = req.into_body().collect().await.expect("body").to_bytes();
                            let resp = match path.as_str() {
                                "/v1/acquire" => {
                                    let val: Value =
                                        serde_json::from_slice(&body).unwrap_or(Value::Null);
                                    lock(&rc).push((auth, val));
                                    Response::new(Full::new(Bytes::from(
                                        json!({"id": "relay-job-1"}).to_string(),
                                    )))
                                }
                                _ => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp"),
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let acquirer = Arc::new(MockAcquirer::new());
        let acq_getter: AcquirerGetter = {
            let a = Arc::clone(&acquirer);
            Arc::new(move || Some(Arc::clone(&a) as Arc<dyn ExternalAcquirer>))
        };
        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: Arc::new(|| None),
            acquirer: acq_getter,
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });

        host.update_config(json!({
            "homeRelay": { "enabled": true, "url": format!("http://127.0.0.1:{port}"), "apiToken": "relay-secret" }
        }))
        .await
        .expect("config");

        let meta = CachedMeta {
            id: "imdb:tt0133093".to_owned(),
            imdb_id: "tt0133093".to_owned(),
            media_type: "movie".to_owned(),
            season: None,
            episode: None,
            title: "The Matrix".to_owned(),
            year: Some(1999),
        };
        let http_tok = host.register_stream_token(
            ResolvedStream::Http {
                url: "http://cdn.test/matrix.mkv".to_owned(),
                headers: Vec::new(),
                filename: "matrix.mkv".to_owned(),
                size_bytes: 100,
                provider: "direct".to_owned(),
            },
            meta.clone(),
        );

        let local_res = tokio::time::timeout(
            TEST_TIMEOUT,
            host.save_to_peartube(json!({ "token": http_tok, "target": "local", "private": true })),
        )
        .await
        .expect("local save timeout")
        .expect("local save");
        assert_eq!(local_res.target, "local");
        assert_eq!(local_res.id, "imdb:tt0133093");
        // Nobody gave a title, and the title of a private save is public.
        assert_eq!(local_res.title, "Private video");
        assert_eq!(lock(&acquirer.calls).len(), 1);
        assert_eq!(
            lock(&acquirer.calls)[0]["source"]["url"],
            "http://cdn.test/matrix.mkv"
        );

        let relay_res = tokio::time::timeout(
            TEST_TIMEOUT,
            host.save_to_peartube(json!({ "token": http_tok, "target": "relay" })),
        )
        .await
        .expect("relay save timeout")
        .expect("relay save");
        assert_eq!(relay_res.target, "relay");
        {
            let calls = lock(&relay_calls);
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0.as_deref(), Some("Bearer relay-secret"));
            assert_eq!(calls[0].1["source"]["url"], "http://cdn.test/matrix.mkv");
        }

        // Without a target the switch decides, and a change of the switch alone keeps the URL.
        for (enabled, target) in [(true, "relay"), (false, "local")] {
            let view = host
                .update_config(json!({ "homeRelay": { "enabled": enabled } }))
                .await
                .expect("switch");
            assert_eq!(view["homeRelay"]["url"], format!("http://127.0.0.1:{port}"));
            let saved = host
                .save_to_peartube(json!({ "token": http_tok }))
                .await
                .expect("save");
            assert_eq!(saved.target, target);
        }

        // NNTP stream token cannot be saved directly
        let nntp_tok = host.register_stream_token(
            ResolvedStream::Nntp {
                server: UsenetServerConfig {
                    id: "u1".to_owned(),
                    name: "nntp".to_owned(),
                    enabled: true,
                    host: "news.test".to_owned(),
                    port: 563,
                    tls: true,
                    username: String::new(),
                    password: String::new(),
                    connections: 1,
                },
                file: usenet::NzbFile {
                    subject: "s".to_owned(),
                    filename: "f.mkv".to_owned(),
                    segments: Vec::new(),
                    total_bytes: 100,
                },
                filename: "f.mkv".to_owned(),
                size_bytes: 100,
                provider: "nntp".to_owned(),
            },
            meta,
        );
        let nntp_err = host
            .save_to_peartube(json!({ "token": nntp_tok }))
            .await
            .expect_err("nntp save rejected");
        assert_eq!(nntp_err.status, 400);

        handle.abort();
    }

    type AcquirePosts = Arc<Mutex<Vec<(Option<String>, Value)>>>;

    /// A home relay that records each `POST /v1/acquire` (authorization, body) and queues a job.
    async fn fake_home_relay() -> (u16, AcquirePosts, tokio::task::JoinHandle<()>) {
        let posts: AcquirePosts = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv_posts = Arc::clone(&posts);
        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let posts = Arc::clone(&srv_posts);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let posts = Arc::clone(&posts);
                        async move {
                            let acquire =
                                req.method() == Method::POST && req.uri().path() == "/v1/acquire";
                            let auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let body = req.into_body().collect().await.expect("body").to_bytes();
                            let resp = if acquire {
                                let val = serde_json::from_slice(&body).unwrap_or(Value::Null);
                                lock(&posts).push((auth, val));
                                Response::new(Full::new(Bytes::from(
                                    json!({"jobId": "relay-job-1", "status": "queued"}).to_string(),
                                )))
                            } else {
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp")
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    // A client that hangs up early ends its connection; the test reads only the posts.
                    http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                        .ok();
                });
            }
        });
        (port, posts, handle)
    }

    async fn host_with_relay(
        dir: &std::path::Path,
        port: u16,
        enabled: bool,
    ) -> (Arc<ExternalHost>, Arc<MockAcquirer>) {
        let acquirer = Arc::new(MockAcquirer::new());
        let acq_getter: AcquirerGetter = {
            let a = Arc::clone(&acquirer);
            Arc::new(move || Some(Arc::clone(&a) as Arc<dyn ExternalAcquirer>))
        };
        let host = ExternalHost::open(ExternalOptions {
            storage: dir.to_path_buf(),
            node: Arc::new(|| None),
            acquirer: acq_getter,
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });
        host.update_config(json!({
            "homeRelay": {
                "enabled": enabled,
                "url": format!("http://127.0.0.1:{port}"),
                "apiToken": "relay-tok"
            }
        }))
        .await
        .expect("config");
        (host, acquirer)
    }

    const DISCOVER_PAGE: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";
    const DISCOVER_CLIP: &str = "clip:0123456789abcdef";

    #[tokio::test]
    async fn a_save_never_takes_its_link_or_an_unseen_private_file_name_as_title() {
        let page = "https://video.example.com/watch/tok3nZq81?sig=tok3nZq81";
        let link = "https://cdn.example.com/dl/tok3nZq81/movie.mkv?sig=tok3nZq81";
        let dir = tempfile::tempdir().expect("tempdir");
        let (port, posts, handle) = fake_home_relay().await;
        let (host, acquirer) = host_with_relay(dir.path(), port, true).await;
        for (title, private) in [("", false), (page, false), (page, true)] {
            host.save_to_peartube(json!({
                "url": page, "id": DISCOVER_CLIP, "title": title, "target": "relay", "private": private,
            }))
            .await
            .expect("relay save");
        }
        let token = host.register_stream_token(
            ResolvedStream::Http {
                url: link.to_owned(),
                headers: Vec::new(),
                filename: "Holiday.mkv".to_owned(),
                size_bytes: 100,
                provider: "direct".to_owned(),
            },
            CachedMeta {
                id: String::new(),
                imdb_id: String::new(),
                media_type: "movie".to_owned(),
                season: None,
                episode: None,
                title: String::new(),
                year: None,
            },
        );
        for (title, private) in [("", false), (link, false), ("", true), ("Seen", true)] {
            host.save_to_peartube(json!({
                "token": token, "title": title, "target": "local", "private": private,
            }))
            .await
            .expect("local save");
        }
        handle.abort();
        let title_of = |body: &Value| body["title"].as_str().unwrap_or_default().to_owned();
        let relay: Vec<String> = lock(&posts)
            .iter()
            .map(|(_, body)| title_of(body))
            .collect();
        let local: Vec<String> = lock(&acquirer.calls).iter().map(title_of).collect();
        for title in &relay[..2] {
            assert!(title.starts_with("video.example.com 20"), "{title}");
        }
        assert_eq!(relay[2], "Private video");
        assert_eq!(
            local,
            ["Holiday.mkv", "Holiday.mkv", "Private video", "Seen"]
        );
    }

    #[tokio::test]
    async fn relay_save_of_a_page_url_with_no_token_posts_the_page_to_the_home_relay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (port, posts, handle) = fake_home_relay().await;
        let (host, acquirer) = host_with_relay(dir.path(), port, true).await;
        let out = tokio::time::timeout(
            TEST_TIMEOUT,
            host.save_to_peartube(json!({
                "url": DISCOVER_PAGE, "id": DISCOVER_CLIP, "title": "A video", "target": "relay"
            })),
        )
        .await
        .expect("save timeout");
        {
            let posts = lock(&posts);
            assert_eq!(posts.len(), 1, "one POST /v1/acquire");
            assert_eq!(
                posts[0].1,
                json!({
                    "id": DISCOVER_CLIP,
                    "title": "A video",
                    "source": { "url": DISCOVER_PAGE, "page": true, "audio": false },
                    "private": false
                })
            );
            assert_eq!(posts[0].0.as_deref(), Some("Bearer relay-tok"));
        }
        let out = out.expect("relay save");
        assert_eq!(out.target, "relay");
        assert_eq!(out.job["jobId"], "relay-job-1");
        assert!(lock(&acquirer.calls).is_empty());
        handle.abort();
    }

    #[tokio::test]
    async fn relay_save_of_a_page_url_with_the_relay_switched_off_is_refused_before_any_post() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (port, posts, handle) = fake_home_relay().await;
        let (host, acquirer) = host_with_relay(dir.path(), port, false).await;
        let err = host
            .save_to_peartube(json!({
                "url": DISCOVER_PAGE, "id": DISCOVER_CLIP, "title": "A video", "target": "relay"
            }))
            .await
            .expect_err("switched-off relay refuses");
        assert_eq!(
            (err.status, err.message.as_str()),
            (400, "Home relay is not enabled or configured")
        );
        assert!(lock(&posts).is_empty());
        assert!(lock(&acquirer.calls).is_empty());
        handle.abort();
    }

    #[tokio::test]
    async fn local_save_with_no_token_still_needs_a_stream_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (port, posts, handle) = fake_home_relay().await;
        let (host, acquirer) = host_with_relay(dir.path(), port, true).await;
        let err = host
            .save_to_peartube(json!({
                "url": DISCOVER_PAGE, "id": DISCOVER_CLIP, "title": "A video", "target": "local"
            }))
            .await
            .expect_err("no token");
        assert_eq!(
            (err.status, err.message.as_str()),
            (400, "No stream token or candidateId provided")
        );
        assert!(lock(&posts).is_empty());
        assert!(lock(&acquirer.calls).is_empty());
        handle.abort();
    }

    #[tokio::test]
    async fn relay_save_with_a_stream_token_posts_the_stream_url_as_before() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (port, posts, handle) = fake_home_relay().await;
        let (host, _) = host_with_relay(dir.path(), port, true).await;
        let token = host.register_stream_token(
            ResolvedStream::Http {
                url: "https://cdn.example.com/movie.mkv".to_owned(),
                headers: Vec::new(),
                filename: "movie.mkv".to_owned(),
                size_bytes: 100,
                provider: "direct".to_owned(),
            },
            CachedMeta {
                id: "imdb:tt0133093".to_owned(),
                imdb_id: "tt0133093".to_owned(),
                media_type: "movie".to_owned(),
                season: None,
                episode: None,
                title: "Matrix".to_owned(),
                year: None,
            },
        );
        let out = host
            .save_to_peartube(json!({
                "token": token, "url": DISCOVER_PAGE, "id": "imdb:tt0133093",
                "title": "Matrix", "target": "relay"
            }))
            .await
            .expect("relay save");
        {
            let posts = lock(&posts);
            assert_eq!(posts.len(), 1);
            assert_eq!(
                posts[0].1,
                json!({
                    "id": "imdb:tt0133093",
                    "title": "Matrix",
                    "source": { "url": "https://cdn.example.com/movie.mkv" },
                    "private": false
                })
            );
            assert_eq!(posts[0].0.as_deref(), Some("Bearer relay-tok"));
        }
        assert_eq!(out.target, "relay");
        assert_eq!(out.job["jobId"], "relay-job-1");
        handle.abort();
    }

    #[tokio::test]
    async fn private_routing_fail_closed_and_override() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = Arc::new(MockNodeState::default());
        node.private_routing.store(true, Ordering::Release);
        let node_getter: NodeGetter = {
            let n = Arc::clone(&node);
            Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
        };
        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: node_getter,
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });

        let err1 = host
            .test_target(json!({ "kind": "torrent" }))
            .await
            .expect_err("private routing blocks test_target");
        assert_eq!(err1.status, 403);
        assert_eq!(err1.code, Some("ERR_PRIVATE_ROUTING"));

        let err2 = host
            .resolve_play(json!({ "id": "imdb:tt0133093" }))
            .await
            .expect_err("private routing blocks resolve_play");
        assert_eq!(err2.status, 403);
        assert_eq!(err2.code, Some("ERR_PRIVATE_ROUTING"));

        let search = host
            .search_streams(json!({ "id": "imdb:tt0133093" }))
            .await
            .expect("search_streams succeeds with empty external");
        assert!(search.candidates.is_empty());

        host.update_config(json!({ "allowExternalOverClearnet": true }))
            .await
            .expect("override");
        let err3 = host
            .test_target(json!({ "kind": "torrent" }))
            .await
            .expect_err("now reaches torrent check instead of 403");
        assert_eq!(err3.status, 400);
    }

    #[tokio::test]
    async fn account_sync_push_and_pull_roundtrip() {
        let dir1 = tempfile::tempdir().expect("dir1");
        let dir2 = tempfile::tempdir().expect("dir2");
        let node1 = Arc::new(MockNodeState::default());
        let node2 = Arc::new(MockNodeState::default());

        let host1 = ExternalHost::open(ExternalOptions {
            storage: dir1.path().to_path_buf(),
            node: {
                let n = Arc::clone(&node1);
                Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
            },
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });

        host1
            .update_config(json!({
                "tmdbApiKey": "synced-tmdb-key",
                "updatedAt": 5000
            }))
            .await
            .expect("update_config");

        let puts = lock(&node1.account_puts).clone();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].0, "external:config");

        let mut acc = AccountState::default();
        acc.raw.insert(
            "external:config".to_owned(),
            json!({ "value": puts[0].1, "rev": 1, "ts": 5000, "writer": "w1" }),
        );
        *lock(&node2.remote_account_state) = acc;

        let host2 = ExternalHost::open(ExternalOptions {
            storage: dir2.path().to_path_buf(),
            node: {
                let n = Arc::clone(&node2);
                Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
            },
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });

        assert!(host2.sync_from_account().await);
        assert_eq!(host2.store().get().tmdb_api_key, "synced-tmdb-key");
        let reopened = ExternalStore::open(dir2.path());
        assert_eq!(reopened.get().tmdb_api_key, "synced-tmdb-key");
    }

    #[tokio::test]
    async fn account_sync_deletion_intent_and_late_legacy_recovery_roundtrip() {
        let dir1 = tempfile::tempdir().expect("dir1");
        let dir2 = tempfile::tempdir().expect("dir2");
        let usb_legacy = tempfile::tempdir().expect("usb_legacy");
        let node1 = Arc::new(MockNodeState::default());
        let node2 = Arc::new(MockNodeState::default());

        let mk_host = |dir: &std::path::Path, node: &Arc<MockNodeState>| {
            ExternalHost::open(ExternalOptions {
                storage: dir.to_path_buf(),
                node: {
                    let n = Arc::clone(node);
                    Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
                },
                acquirer: Arc::new(|| None),
                settings: Arc::new(DefaultExternalSettings),
                native_torrent_resolver: None,
                allow_private_urls: true,
                onchange: None,
            })
        };
        let deliver_latest = |from: &Arc<MockNodeState>, to: &Arc<MockNodeState>, rev: u64| {
            let puts = lock(&from.account_puts).clone();
            let last = puts.last().expect("expected pushed external:config");
            assert_eq!(last.0, "external:config");
            let mut acc = AccountState::default();
            acc.raw.insert(
                "external:config".to_owned(),
                json!({ "value": last.1, "rev": rev, "ts": rev * 1000, "writer": "w" }),
            );
            *lock(&to.remote_account_state) = acc;
        };

        let host1 = mk_host(dir1.path(), &node1);
        let host2 = mk_host(dir2.path(), &node2);

        // Host 1 adds TorBox + indexer and pushes to Account Sync; Host 2 pulls both.
        host1
            .update_config(json!({
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-host1" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://ix.host1.test",
                    "apiKey": "ix-host1"
                }],
                "updatedAt": 1000
            }))
            .await
            .expect("host1 seed");
        deliver_latest(&node1, &node2, 1);
        assert!(host2.sync_from_account().await);
        assert_eq!(host2.store().get().debrid[0].api_key, "tb-host1");
        assert_eq!(host2.store().get().indexers[0].api_key, "ix-host1");

        // Host 1 deletes its last debrid provider, then saves an unrelated ranking setting.
        host1
            .update_config(json!({ "debrid": [], "updatedAt": 2000 }))
            .await
            .expect("host1 delete last debrid");
        host1
            .update_config(json!({ "ranking": { "preferRemux": true }, "updatedAt": 2500 }))
            .await
            .expect("host1 unrelated ranking save");
        deliver_latest(&node1, &node2, 2);
        assert!(host2.sync_from_account().await);
        assert!(host2.store().get().debrid.is_empty());
        assert!(host2.store().get().debrid_cleared);
        assert_eq!(host2.store().get().indexers[0].api_key, "ix-host1");
        assert!(host2.store().get().ranking.prefer_remux);

        // Host 2 deletes its last indexer and pushes back to Host 1.
        host2
            .update_config(json!({ "indexers": [], "updatedAt": 3000 }))
            .await
            .expect("host2 delete last indexer");
        deliver_latest(&node2, &node1, 3);
        assert!(host1.sync_from_account().await);
        assert!(host1.store().get().indexers.is_empty());
        assert!(host1.store().get().indexers_cleared);

        // Late USB mount on a fresh host recovers legacy keys and pushes them to Account Sync.
        let dir3 = tempfile::tempdir().expect("dir3");
        let node3 = Arc::new(MockNodeState::default());
        let host3 = mk_host(dir3.path(), &node3);
        host3
            .update_config(json!({ "ranking": { "maxResolution": "1080p" }, "updatedAt": 1000 }))
            .await
            .expect("host3 ranking save before usb");
        ExternalStore::open(usb_legacy.path())
            .update(&json!({
                "debrid": [{ "id": "tb-usb", "type": "torbox", "apiKey": "tb-recovered-usb" }],
                "updatedAt": 500
            }))
            .expect("seed usb legacy");
        assert!(
            host3
                .recover_from_legacy_storage(&[usb_legacy.path().to_path_buf()])
                .await
                .expect("recover from late usb")
        );
        assert_eq!(host3.store().get().debrid[0].api_key, "tb-recovered-usb");
        assert_eq!(host3.store().get().ranking.max_resolution, "1080p");
        let puts3 = lock(&node3.account_puts).clone();
        assert!(puts3.len() >= 2);
        assert_eq!(
            puts3.last().expect("pushed recovered").1["debrid"][0]["apiKey"],
            "tb-recovered-usb"
        );
    }

    #[test]
    fn token_and_candidate_eviction_and_ttl() {
        let dir = tempfile::tempdir().expect("tempdir");
        let host = ExternalHost::open(ExternalOptions::with_defaults(dir.path()));
        let meta = CachedMeta {
            id: "imdb:tt0133093".to_owned(),
            imdb_id: "tt0133093".to_owned(),
            media_type: "movie".to_owned(),
            season: None,
            episode: None,
            title: "Matrix".to_owned(),
            year: Some(1999),
        };

        let mut first_token = String::new();
        for i in 0..140 {
            let tok = host.register_stream_token(
                ResolvedStream::Http {
                    url: format!("http://cdn.test/{i}.mkv"),
                    headers: Vec::new(),
                    filename: format!("{i}.mkv"),
                    size_bytes: 100,
                    provider: "direct".to_owned(),
                },
                meta.clone(),
            );
            assert_eq!(tok.len(), 48);
            assert!(tok.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
            if i == 0 {
                first_token = tok;
            }
        }
        assert!(lock(&host.stream_tokens).len() <= MAX_ACTIVE_TOKENS);
        assert!(host.get_active_token(&first_token).is_none());

        for i in 0..530 {
            host.remember_candidate(
                Candidate {
                    id: format!("c-{i}"),
                    kind: "magnet".to_owned(),
                    title: format!("Movie {i}"),
                    ..Default::default()
                },
                Vec::new(),
                meta.clone(),
            );
        }
        assert!(lock(&host.candidate_cache).len() <= MAX_CACHED_CANDIDATES);
    }

    /// A prewarm asks relays in the background, so it does not replace the search on screen; a
    /// play and a search of the user ask in the foreground.
    #[tokio::test]
    async fn only_a_prewarm_searches_relays_in_the_background() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = Arc::new(MockNodeState::default());
        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: {
                let n = Arc::clone(&node);
                Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
            },
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });
        let asked = || std::mem::take(&mut *lock(&node.global_search_background));

        let warmed = host
            .prewarm_play(json!({ "id": "imdb:tt0000101", "title": "Harbour Light" }))
            .await;
        assert!(!warmed.ok, "no relay and no provider holds it");
        assert_eq!(asked(), [true], "prewarm");

        let played = host
            .resolve_play(json!({ "id": "imdb:tt0000101", "title": "Harbour Light" }))
            .await;
        assert!(played.is_err());
        assert_eq!(asked(), [false], "play");

        for prewarm in [false, true] {
            host.search_streams(json!({
                "id": "imdb:tt0000101",
                "title": "Harbour Light",
                "_prewarm": prewarm
            }))
            .await
            .expect("search ok");
            assert_eq!(asked(), [prewarm], "unified search");
        }
    }

    /// Owner case `Weeds S01E01`: a fast indexer's exact episode comes back at once and ranks
    /// first, above a cached-quality near-match, while a stalled indexer is still pending.
    #[tokio::test]
    async fn release_search_answers_fast_sources_first_with_the_exact_title_on_top() {
        let dir = tempfile::tempdir().expect("tempdir");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        if req.uri().path() == "/slow" {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        let xml = r#"<rss><channel>
                            <item><title>Weed.Nation.S01E01.2160p.WEB-DL.DDP5.1.x265</title>
                              <torznab:attr name="infohash" value="5555555555555555555555555555555555555555"/>
                              <torznab:attr name="seeders" value="1100"/></item>
                            <item><title>Weeds.S01E01.720p.WEB-DL.AAC2.0.H.264</title>
                              <torznab:attr name="infohash" value="4444444444444444444444444444444444444444"/>
                              <torznab:attr name="seeders" value="12"/></item>
                            </channel></rss>"#;
                        Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(
                            xml,
                        ))))
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: Arc::new(|| None),
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });
        host.update_config(json!({ "indexers": [
            { "type": "torznab", "name": "fast", "url": format!("http://127.0.0.1:{port}/fast") },
            { "type": "torznab", "name": "slow", "url": format!("http://127.0.0.1:{port}/slow") }
        ] }))
        .await
        .expect("config");
        let started = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(20),
            host.search_streams(json!({ "query": "Weeds S01E01", "partial": true })),
        )
        .await
        .expect("search timeout")
        .expect("search ok");
        let took = started.elapsed();
        assert!(
            res.candidates
                .first()
                .is_some_and(|c| c.public.title.starts_with("Weeds.S01E01")),
            "first was {:?}",
            res.candidates.first().map(|c| &c.public.title)
        );
        assert!(took < Duration::from_secs(3), "fast source waited {took:?}");
    }

    #[tokio::test]
    async fn resolve_play_does_not_duplicate_global_search() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = Arc::new(MockNodeState::default());
        lock(&node.global_hits).push(json!({
            "id": "imdb:tt0133093",
            "title": "The Matrix",
            "magnetUrl": "peartube://watch/mock"
        }));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let resp = match req.uri().path() {
                            "/stremio/stream/movie/tt0133093.json" => {
                                Response::new(Full::new(Bytes::from(
                                    json!({
                                        "streams": [
                                            { "title": "Direct.1080p", "url": format!("http://127.0.0.1:{port}/cdn/m.mkv") }
                                        ]
                                    })
                                    .to_string(),
                                )))
                            }
                            _ => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"),
                        };
                        Ok::<_, std::convert::Infallible>(resp)
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let host = ExternalHost::open(ExternalOptions {
            storage: dir.path().to_path_buf(),
            node: {
                let n = Arc::clone(&node);
                Arc::new(move || Some(Arc::clone(&n) as Arc<dyn ExternalNode>))
            },
            acquirer: Arc::new(|| None),
            settings: Arc::new(DefaultExternalSettings),
            native_torrent_resolver: None,
            allow_private_urls: true,
            onchange: None,
        });
        host.update_config(json!({
            "indexers": [{ "type": "stremio", "url": format!("http://127.0.0.1:{port}/stremio") }]
        }))
        .await
        .expect("config");

        // Cold external fallback (open_uri returns Err -> falls back to external): search_global runs ONCE.
        let p_default = tokio::time::timeout(
            TEST_TIMEOUT,
            host.resolve_play(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
        )
        .await
        .expect("play timeout")
        .expect("play ok");
        assert!(matches!(p_default, PlayResponse::External { .. }));
        assert_eq!(node.global_search_calls.load(Ordering::Acquire), 1);

        // preferExternal: true skips search_global completely (0 additional calls).
        let p_ext = tokio::time::timeout(
            TEST_TIMEOUT,
            host.resolve_play(json!({
                "id": "imdb:tt0133093",
                "title": "The Matrix",
                "preferExternal": true
            })),
        )
        .await
        .expect("preferExternal timeout")
        .expect("preferExternal ok");
        assert!(matches!(p_ext, PlayResponse::External { .. }));
        assert_eq!(node.global_search_calls.load(Ordering::Acquire), 1);

        // search_streams still includes peartube.global (1 additional call).
        let s = tokio::time::timeout(
            TEST_TIMEOUT,
            host.search_streams(json!({ "id": "imdb:tt0133093", "title": "The Matrix" })),
        )
        .await
        .expect("search timeout")
        .expect("search ok");
        assert_eq!(s.peartube.global.len(), 1);
        assert_eq!(node.global_search_calls.load(Ordering::Acquire), 2);

        handle.abort();
    }

    #[tokio::test]
    async fn refresh_stream_and_proxy_transparently_recover_expired_torbox_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ih = "1122334455667788990011223344556677889900";
        let dl_calls = Arc::new(AtomicUsize::new(0));
        let dl_calls_srv = Arc::clone(&dl_calls);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let dl_calls_srv = Arc::clone(&dl_calls_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let dl_calls_srv = Arc::clone(&dl_calls_srv);
                        async move {
                            let path = req.uri().path().to_owned();
                            let resp = match path.as_str() {
                                "/tb/torrents/createtorrent" => Response::new(Full::new(
                                    Bytes::from(json!({"success": true, "data": {"torrent_id": 51}}).to_string()),
                                )),
                                "/tb/torrents/mylist" => Response::new(Full::new(Bytes::from(
                                    json!({
                                        "success": true,
                                        "data": {"id": 51, "download_present": true, "files": [{"id": 1, "name": "ep1.mkv", "size": 10}]}
                                    })
                                    .to_string(),
                                ))),
                                "/tb/torrents/requestdl" => {
                                    let n = dl_calls_srv.fetch_add(1, Ordering::AcqRel);
                                    let url = if n == 0 {
                                        format!("http://127.0.0.1:{port}/cdn/expired.mkv")
                                    } else {
                                        format!("http://127.0.0.1:{port}/cdn/fresh.mkv")
                                    };
                                    Response::new(Full::new(Bytes::from(
                                        json!({"success": true, "data": url}).to_string(),
                                    )))
                                }
                                "/cdn/expired.mkv" => Response::builder()
                                    .status(StatusCode::FORBIDDEN)
                                    .body(Full::new(Bytes::from("expired")))
                                    .expect("resp"),
                                "/cdn/fresh.mkv" => Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-length", "10")
                                    .body(Full::new(Bytes::from_static(b"0123456789")))
                                    .expect("resp"),
                                _ => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp"),
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let mut opts = ExternalOptions::with_defaults(dir.path());
        opts.allow_private_urls = true;
        let host = ExternalHost::open(opts);
        host.update_config(json!({
            "debrid": [{
                "id": "tb1",
                "type": "torbox",
                "name": "TorBox",
                "enabled": true,
                "priority": 0,
                "apiKey": "secret-tb",
                "baseUrl": format!("http://127.0.0.1:{port}/tb")
            }]
        }))
        .await
        .expect("config");

        let cand = Candidate {
            id: "cand-tb-refresh".to_owned(),
            kind: "magnet".to_owned(),
            title: "Show S01E01".to_owned(),
            info_hash: ih.to_owned(),
            magnet: format!("magnet:?xt=urn:btih:{ih}"),
            size_bytes: 10,
            cached: true,
            ..Candidate::default()
        };
        let meta = CachedMeta {
            id: "imdb:tt0133093:s01e01".to_owned(),
            imdb_id: "tt0133093".to_owned(),
            media_type: "series".to_owned(),
            season: Some(1),
            episode: Some(1),
            title: "Show".to_owned(),
            year: Some(2024),
        };
        host.remember_candidate(cand.clone(), Vec::new(), meta);

        let resolved = tokio::time::timeout(TEST_TIMEOUT, host.resolve_candidate(&cand.id))
            .await
            .expect("resolve timeout")
            .expect("resolve ok");
        assert!(resolved.direct_url.ends_with("/cdn/expired.mkv"));

        // Proxy hits 403 on expired URL, transparently refreshes via TorBox, and serves 200 from fresh URL.
        let proxied = tokio::time::timeout(
            TEST_TIMEOUT,
            host.proxy_stream(&resolved.token, &Method::GET, None),
        )
        .await
        .expect("proxy timeout");
        assert_eq!(proxied.status, 200);
        let bytes = proxied
            .body
            .into_http_body()
            .collect()
            .await
            .expect("collect")
            .to_bytes();
        assert_eq!(&bytes[..], b"0123456789");

        // Explicit forced refresh returns refreshed=true and fresh directUrl.
        let refreshed =
            tokio::time::timeout(TEST_TIMEOUT, host.refresh_stream(&resolved.token, true))
                .await
                .expect("refresh timeout")
                .expect("refresh ok");
        assert!(refreshed.ok);
        assert!(refreshed.refreshed);
        assert!(refreshed.direct_url.ends_with("/cdn/fresh.mkv"));

        handle.abort();
    }
}
