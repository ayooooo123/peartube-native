//! Private `0600` configuration store for external streaming providers, indexers, Usenet,
//! direct torrent fallback, ranking preferences, and home relay handoff (`src/external/store.js`).
//!
//! Secrets are never returned in API views (`RedactedExternalConfig`) and never written to
//! Corestore; they sync across linked devices solely via the encrypted Account Autobee
//! (`external:config`).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{is_js_space, js_number, js_trim, truncate_utf16, utf16_len};

use super::release_parser::RankingConfig;
use super::{ExternalError, lock, now_ms, random_uuid};

pub const DEBRID_TYPES: [&str; 6] = [
    "realdebrid",
    "torbox",
    "alldebrid",
    "premiumize",
    "debridlink",
    "torrin",
];
pub const INDEXER_TYPES: [&str; 5] = ["stremio", "torznab", "newznab", "zilean", "nyaa"];
const MAX_ITEMS: usize = 32;
const VALID_RES: [&str; 4] = ["2160p", "1080p", "720p", "480p"];
pub const KEEP_SECRET: &str = "__KEEP__";

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DebridProviderConfig {
    pub id: String,
    #[serde(rename = "type")]
    pub provider_type: String,
    pub name: String,
    pub enabled: bool,
    pub priority: i64,
    pub api_key: String,
    pub base_url: String,
    pub auto_clear_queue: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexerConfig {
    pub id: String,
    #[serde(rename = "type")]
    pub indexer_type: String,
    pub preset: String,
    pub name: String,
    pub enabled: bool,
    pub priority: i64,
    pub url: String,
    pub api_key: String,
    pub categories: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetServerConfig {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub password: String,
    pub connections: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetBridgeConfig {
    pub enabled: bool,
    #[serde(rename = "type")]
    pub bridge_type: String,
    pub url: String,
    pub api_key: String,
}

impl Default for UsenetBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bridge_type: "nzbdav".to_owned(),
            url: String::new(),
            api_key: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetConfig {
    pub servers: Vec<UsenetServerConfig>,
    pub bridge: UsenetBridgeConfig,
}

pub fn default_torrent_cache_max_mb() -> u32 {
    if cfg!(any(target_os = "android", target_os = "ios")) {
        512
    } else {
        2048
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TorrentConfig {
    pub enabled: bool,
    pub engine_url: String,
    pub cache_max_mb: u32,
    pub max_connections: u16,
    pub seeding_enabled: bool,
    pub max_upload_kbps: u32,
    #[serde(with = "super::js_float")]
    pub seed_ratio_limit: f64,
    pub dht_enabled: bool,
}

impl Default for TorrentConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            engine_url: String::new(),
            cache_max_mb: default_torrent_cache_max_mb(),
            max_connections: 64,
            seeding_enabled: false,
            max_upload_kbps: 0,
            seed_ratio_limit: 1.0,
            dht_enabled: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HomeRelayConfig {
    pub enabled: bool,
    pub url: String,
    pub api_token: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalConfig {
    pub version: u32,
    pub allow_external_over_clearnet: bool,
    #[serde(default = "default_true")]
    pub share_magnet_index: bool,
    pub tmdb_api_key: String,
    pub debrid: Vec<DebridProviderConfig>,
    #[serde(rename = "debridCleared", default)]
    pub debrid_cleared: bool,
    pub indexers: Vec<IndexerConfig>,
    #[serde(rename = "indexersCleared", default)]
    pub indexers_cleared: bool,
    pub usenet: UsenetConfig,
    pub torrent: TorrentConfig,
    pub home_relay: HomeRelayConfig,
    pub ranking: RankingConfig,
    #[serde(default)]
    pub cleared_fields: Vec<String>,
    pub updated_at: u64,
}

impl Default for ExternalConfig {
    fn default() -> Self {
        Self {
            version: 1,
            allow_external_over_clearnet: false,
            share_magnet_index: true,
            tmdb_api_key: String::new(),
            debrid: Vec::new(),
            debrid_cleared: false,
            indexers: Vec::new(),
            indexers_cleared: false,
            usenet: UsenetConfig::default(),
            torrent: TorrentConfig::default(),
            home_relay: HomeRelayConfig::default(),
            ranking: RankingConfig::default(),
            cleared_fields: Vec::new(),
            updated_at: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedDebridConfig {
    pub id: String,
    #[serde(rename = "type")]
    pub provider_type: String,
    pub name: String,
    pub enabled: bool,
    pub priority: i64,
    pub base_url: String,
    pub auto_clear_queue: bool,
    pub has_api_key: bool,
    pub api_key_preview: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedIndexerConfig {
    pub id: String,
    #[serde(rename = "type")]
    pub indexer_type: String,
    pub preset: String,
    pub name: String,
    pub enabled: bool,
    pub priority: i64,
    pub url: String,
    pub categories: String,
    pub has_api_key: bool,
    pub api_key_preview: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedUsenetServer {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub connections: u8,
    pub has_password: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedUsenetBridge {
    pub enabled: bool,
    #[serde(rename = "type")]
    pub bridge_type: String,
    pub url: String,
    pub has_api_key: bool,
    pub api_key_preview: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedUsenetConfig {
    pub servers: Vec<RedactedUsenetServer>,
    pub bridge: RedactedUsenetBridge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedHomeRelayConfig {
    pub enabled: bool,
    pub url: String,
    pub has_api_token: bool,
    pub api_token_preview: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedExternalConfig {
    pub version: u32,
    pub allow_external_over_clearnet: bool,
    pub share_magnet_index: bool,
    pub has_tmdb_api_key: bool,
    pub tmdb_api_key_preview: String,
    pub debrid: Vec<RedactedDebridConfig>,
    pub indexers: Vec<RedactedIndexerConfig>,
    pub usenet: RedactedUsenetConfig,
    pub torrent: TorrentConfig,
    pub home_relay: RedactedHomeRelayConfig,
    pub ranking: RankingConfig,
    pub updated_at: u64,
}

pub fn mask_secret(secret: &str) -> String {
    if secret.is_empty() {
        return String::new();
    }
    let units: Vec<u16> = secret.encode_utf16().collect();
    if units.len() <= 6 {
        return "••••••".to_owned();
    }
    let head = String::from_utf16_lossy(&units[..3]);
    let tail = String::from_utf16_lossy(&units[units.len() - 3..]);
    format!("{head}••••{tail}")
}

pub fn redact_config(cfg: &ExternalConfig) -> RedactedExternalConfig {
    RedactedExternalConfig {
        version: cfg.version,
        allow_external_over_clearnet: cfg.allow_external_over_clearnet,
        share_magnet_index: cfg.share_magnet_index,
        has_tmdb_api_key: !cfg.tmdb_api_key.is_empty(),
        tmdb_api_key_preview: mask_secret(&cfg.tmdb_api_key),
        debrid: cfg
            .debrid
            .iter()
            .map(|d| RedactedDebridConfig {
                id: d.id.clone(),
                provider_type: d.provider_type.clone(),
                name: d.name.clone(),
                enabled: d.enabled,
                priority: d.priority,
                base_url: d.base_url.clone(),
                auto_clear_queue: d.auto_clear_queue,
                has_api_key: !d.api_key.is_empty(),
                api_key_preview: mask_secret(&d.api_key),
            })
            .collect(),
        indexers: cfg
            .indexers
            .iter()
            .map(|ix| RedactedIndexerConfig {
                id: ix.id.clone(),
                indexer_type: ix.indexer_type.clone(),
                preset: ix.preset.clone(),
                name: ix.name.clone(),
                enabled: ix.enabled,
                priority: ix.priority,
                url: ix.url.clone(),
                categories: ix.categories.clone(),
                has_api_key: !ix.api_key.is_empty(),
                api_key_preview: mask_secret(&ix.api_key),
            })
            .collect(),
        usenet: RedactedUsenetConfig {
            servers: cfg
                .usenet
                .servers
                .iter()
                .map(|s| RedactedUsenetServer {
                    id: s.id.clone(),
                    name: s.name.clone(),
                    enabled: s.enabled,
                    host: s.host.clone(),
                    port: s.port,
                    tls: s.tls,
                    username: s.username.clone(),
                    connections: s.connections,
                    has_password: !s.password.is_empty(),
                })
                .collect(),
            bridge: RedactedUsenetBridge {
                enabled: cfg.usenet.bridge.enabled,
                bridge_type: cfg.usenet.bridge.bridge_type.clone(),
                url: cfg.usenet.bridge.url.clone(),
                has_api_key: !cfg.usenet.bridge.api_key.is_empty(),
                api_key_preview: mask_secret(&cfg.usenet.bridge.api_key),
            },
        },
        torrent: cfg.torrent.clone(),
        home_relay: RedactedHomeRelayConfig {
            enabled: cfg.home_relay.enabled,
            url: cfg.home_relay.url.clone(),
            has_api_token: !cfg.home_relay.api_token.is_empty(),
            api_token_preview: mask_secret(&cfg.home_relay.api_token),
        },
        ranking: cfg.ranking.clone(),
        updated_at: cfg.updated_at,
    }
}

fn clean_str(v: Option<&Value>, max: usize) -> String {
    match v {
        Some(Value::String(s)) => truncate_utf16(js_trim(s), max),
        _ => String::new(),
    }
}

fn clean_url(v: Option<&Value>, field: &str) -> Result<String, ExternalError> {
    let raw = clean_str(v, 1024);
    let s = raw.trim_end_matches('/');
    if s.is_empty() {
        return Ok(String::new());
    }
    let has_http = s
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"));
    let has_https = s
        .as_bytes()
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"https://"));
    let scheme_len = if has_https {
        8
    } else if has_http {
        7
    } else {
        return Err(ExternalError::bad_request(format!(
            "{field} must be an http(s) URL"
        )));
    };
    let rest = s.get(scheme_len..).unwrap_or("");
    if rest.is_empty() || s.chars().any(is_js_space) {
        return Err(ExternalError::bad_request(format!(
            "{field} must be an http(s) URL"
        )));
    }
    Ok(s.to_owned())
}

fn value_as_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Null => Some(0.0),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => {
            let n = js_number(s);
            n.is_finite().then_some(n)
        }
        _ => None,
    }
}

fn parse_non_neg_number(raw: &Value, field: &str) -> Result<f64, ExternalError> {
    let n = match raw {
        Value::Number(num) => num.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => {
            let trimmed = js_trim(s);
            if trimmed.is_empty() {
                f64::NAN
            } else {
                js_number(trimmed)
            }
        }
        _ => f64::NAN,
    };
    if n.is_finite() && n >= 0.0 {
        Ok(if n == 0.0 { 0.0 } else { n })
    } else {
        Err(ExternalError::bad_request(format!(
            "{field} must be a non-negative number"
        )))
    }
}

fn value_as_i64(v: Option<&Value>) -> Option<i64> {
    let f = value_as_f64(v)?;
    Some(f.trunc() as i64)
}

fn value_as_u64_positive(v: Option<&Value>) -> Option<u64> {
    let f = value_as_f64(v)?;
    if f > 0.0 && f.is_finite() {
        Some(f as u64)
    } else {
        None
    }
}

fn js_bool(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0 && !f.is_nan()),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(_) | Value::Object(_)) => true,
    }
}

fn normalize_debrid_list(
    raw_list: &Value,
    prev_list: &[DebridProviderConfig],
) -> Result<Vec<DebridProviderConfig>, ExternalError> {
    let Some(arr) = raw_list.as_array() else {
        return Err(ExternalError::bad_request("debrid must be a list"));
    };
    if arr.len() > MAX_ITEMS {
        return Err(ExternalError::bad_request("debrid must be a list"));
    }
    let prev_by_id: HashMap<&str, &DebridProviderConfig> =
        prev_list.iter().map(|d| (d.id.as_str(), d)).collect();

    let mut out = Vec::with_capacity(arr.len());
    for (idx, raw) in arr.iter().enumerate() {
        let ptype = clean_str(raw.get("type"), 32).to_lowercase();
        if !DEBRID_TYPES.contains(&ptype.as_str()) {
            let label = if ptype.is_empty() { "empty" } else { &ptype };
            return Err(ExternalError::bad_request(format!(
                "Unsupported debrid provider: {label}"
            )));
        }
        let mut id = clean_str(raw.get("id"), 64);
        if id.is_empty() {
            id = random_uuid();
        }
        let prev = prev_by_id.get(id.as_str()).copied();
        let raw_key = match raw.get("apiKey") {
            Some(Value::String(s)) => js_trim(s).to_owned(),
            _ => String::new(),
        };
        let keep_secret = raw.get("keepSecret") != Some(&Value::Bool(false));
        let clear_key = raw.get("clearKey") == Some(&Value::Bool(true));
        let mut api_key = raw_key.clone();
        if raw_key == KEEP_SECRET
            || (raw_key.is_empty()
                && keep_secret
                && !clear_key
                && prev.is_some_and(|p| !p.api_key.is_empty()))
        {
            api_key = prev.map(|p| p.api_key.clone()).unwrap_or_default();
        }
        let name = {
            let n = clean_str(raw.get("name"), 80);
            if n.is_empty() { ptype.clone() } else { n }
        };
        let enabled = raw.get("enabled") != Some(&Value::Bool(false));
        let priority = value_as_i64(raw.get("priority")).unwrap_or(idx as i64);
        let base_url = clean_url(raw.get("baseUrl"), &format!("{ptype}.baseUrl"))?;
        let auto_clear_queue = js_bool(raw.get("autoClearQueue"));

        out.push(DebridProviderConfig {
            id,
            provider_type: ptype,
            name,
            enabled,
            priority,
            api_key: truncate_utf16(&api_key, 512),
            base_url,
            auto_clear_queue,
        });
    }
    Ok(out)
}

fn normalize_indexer_list(
    raw_list: &Value,
    prev_list: &[IndexerConfig],
) -> Result<Vec<IndexerConfig>, ExternalError> {
    let Some(arr) = raw_list.as_array() else {
        return Err(ExternalError::bad_request("indexers must be a list"));
    };
    if arr.len() > MAX_ITEMS {
        return Err(ExternalError::bad_request("indexers must be a list"));
    }
    let prev_by_id: HashMap<&str, &IndexerConfig> =
        prev_list.iter().map(|i| (i.id.as_str(), i)).collect();

    let mut out = Vec::with_capacity(arr.len());
    for (idx, raw) in arr.iter().enumerate() {
        let itype = clean_str(raw.get("type"), 32).to_lowercase();
        if !INDEXER_TYPES.contains(&itype.as_str()) {
            let label = if itype.is_empty() { "empty" } else { &itype };
            return Err(ExternalError::bad_request(format!(
                "Unsupported indexer type: {label}"
            )));
        }
        let mut id = clean_str(raw.get("id"), 64);
        if id.is_empty() {
            id = random_uuid();
        }
        let prev = prev_by_id.get(id.as_str()).copied();
        let raw_key = match raw.get("apiKey") {
            Some(Value::String(s)) => js_trim(s).to_owned(),
            _ => String::new(),
        };
        let keep_secret = raw.get("keepSecret") != Some(&Value::Bool(false));
        let clear_key = raw.get("clearKey") == Some(&Value::Bool(true));
        let mut api_key = raw_key.clone();
        if raw_key == KEEP_SECRET
            || (raw_key.is_empty()
                && keep_secret
                && !clear_key
                && prev.is_some_and(|p| !p.api_key.is_empty()))
        {
            api_key = prev.map(|p| p.api_key.clone()).unwrap_or_default();
        }
        let url = clean_url(raw.get("url"), &format!("{itype}.url"))?;
        if url.is_empty() && itype != "nyaa" {
            return Err(ExternalError::bad_request(format!(
                "{itype} indexer requires a URL"
            )));
        }
        let preset_raw = clean_str(raw.get("preset"), 32);
        let preset = preset_raw.to_lowercase();
        let name = {
            let n = clean_str(raw.get("name"), 80);
            if !n.is_empty() {
                n
            } else if !preset_raw.is_empty() {
                preset_raw
            } else {
                itype.clone()
            }
        };
        let enabled = raw.get("enabled") != Some(&Value::Bool(false));
        let priority = value_as_i64(raw.get("priority")).unwrap_or(idx as i64);
        let categories = clean_str(raw.get("categories"), 128);

        out.push(IndexerConfig {
            id,
            indexer_type: itype,
            preset,
            name,
            enabled,
            priority,
            url: if url.is_empty() {
                "https://nyaa.si".to_owned()
            } else {
                url
            },
            api_key: truncate_utf16(&api_key, 512),
            categories,
        });
    }
    Ok(out)
}

fn normalize_usenet(raw: &Value, prev: &UsenetConfig) -> Result<UsenetConfig, ExternalError> {
    let servers = if let Some(arr) = raw.get("servers").and_then(Value::as_array) {
        if arr.len() > MAX_ITEMS {
            return Err(ExternalError::bad_request("usenet.servers too large"));
        }
        let prev_by_id: HashMap<&str, &UsenetServerConfig> =
            prev.servers.iter().map(|s| (s.id.as_str(), s)).collect();
        let mut list = Vec::with_capacity(arr.len());
        for s in arr {
            let mut id = clean_str(s.get("id"), 64);
            if id.is_empty() {
                id = random_uuid();
            }
            let old = prev_by_id.get(id.as_str()).copied();
            let host = clean_str(s.get("host"), 253);
            if host.is_empty() {
                return Err(ExternalError::bad_request("usenet server requires host"));
            }
            let tls = s.get("tls") != Some(&Value::Bool(false));
            let default_port = if tls { 563.0 } else { 119.0 };
            let raw_port = value_as_f64(s.get("port")).unwrap_or(f64::NAN);
            let port_num = if s.get("port").is_none()
                || s.get("port") == Some(&Value::Null)
                || raw_port == 0.0
            {
                default_port
            } else {
                raw_port
            };
            if !port_num.is_finite()
                || port_num.fract() != 0.0
                || !(1.0..=65535.0).contains(&port_num)
            {
                return Err(ExternalError::bad_request("usenet port must be 1-65535"));
            }
            let port = port_num as u16;

            let raw_pass = match s.get("password") {
                Some(Value::String(p)) => p.clone(),
                _ => String::new(),
            };
            let clear_pw = s.get("clearPassword") == Some(&Value::Bool(true));
            let mut password = raw_pass.clone();
            if raw_pass == KEEP_SECRET
                || (raw_pass.is_empty() && !clear_pw && old.is_some_and(|o| !o.password.is_empty()))
            {
                password = old.map(|o| o.password.clone()).unwrap_or_default();
            }

            let raw_conn = value_as_f64(s.get("connections")).unwrap_or(0.0);
            let conn_val = if raw_conn == 0.0 || !raw_conn.is_finite() {
                4.0
            } else {
                raw_conn
            };
            let connections = conn_val.clamp(1.0, 32.0) as u8;

            let name = {
                let n = clean_str(s.get("name"), 80);
                if n.is_empty() { host.clone() } else { n }
            };

            list.push(UsenetServerConfig {
                id,
                name,
                enabled: s.get("enabled") != Some(&Value::Bool(false)),
                host,
                port,
                tls,
                username: clean_str(s.get("username"), 128),
                password: truncate_utf16(&password, 512),
                connections,
            });
        }
        list
    } else {
        prev.servers.clone()
    };

    let bridge = if let Some(b_in) = raw.get("bridge").and_then(Value::as_object) {
        let raw_b_key = match b_in.get("apiKey") {
            Some(Value::String(s)) => js_trim(s).to_owned(),
            _ => String::new(),
        };
        let clear_key = b_in.get("clearKey") == Some(&Value::Bool(true));
        let mut b_key = raw_b_key.clone();
        if raw_b_key == KEEP_SECRET
            || (raw_b_key.is_empty() && !clear_key && !prev.bridge.api_key.is_empty())
        {
            b_key = prev.bridge.api_key.clone();
        }
        let btype = {
            let t = clean_str(b_in.get("type"), 32).to_lowercase();
            if t.is_empty() { "nzbdav".to_owned() } else { t }
        };
        UsenetBridgeConfig {
            enabled: js_bool(b_in.get("enabled")),
            bridge_type: btype,
            url: clean_url(b_in.get("url"), "usenet.bridge.url")?,
            api_key: truncate_utf16(&b_key, 512),
        }
    } else {
        prev.bridge.clone()
    };

    Ok(UsenetConfig { servers, bridge })
}

fn normalize_ranking(raw: &Value, prev: &RankingConfig) -> RankingConfig {
    let max_res = match raw.get("maxResolution") {
        Some(Value::String(s)) if VALID_RES.contains(&s.as_str()) => s.clone(),
        Some(_) => "2160p".to_owned(),
        None => {
            if VALID_RES.contains(&prev.max_resolution.as_str()) {
                prev.max_resolution.clone()
            } else {
                "2160p".to_owned()
            }
        }
    };
    let prefer_cached = match raw.get("preferCached") {
        Some(v) => v != &Value::Bool(false),
        None => prev.prefer_cached,
    };
    let prefer_hdr = match raw.get("preferHdr") {
        Some(v) => v != &Value::Bool(false),
        None => prev.prefer_hdr,
    };
    let prefer_remux = match raw.get("preferRemux") {
        Some(v) => js_bool(Some(v)),
        None => prev.prefer_remux,
    };
    let max_size_gb = match raw.get("maxSizeGb") {
        Some(v) => value_as_f64(Some(v)).unwrap_or(0.0).clamp(0.0, 500.0),
        None => prev.max_size_gb.clamp(0.0, 500.0),
    };
    let min_size_mb = match raw.get("minSizeMb") {
        Some(v) => value_as_f64(Some(v)).unwrap_or(0.0).clamp(0.0, 50_000.0),
        None => prev.min_size_mb.clamp(0.0, 50_000.0),
    };
    let exclude_cam = match raw.get("excludeCam") {
        Some(v) => v != &Value::Bool(false),
        None => prev.exclude_cam,
    };
    let exclude_3d = match raw.get("exclude3d") {
        Some(v) => v != &Value::Bool(false),
        None => prev.exclude_3d,
    };
    let to_terms = |val: Option<&Value>, fallback: &[String]| -> Vec<String> {
        match val {
            Some(Value::Array(list)) => list
                .iter()
                .map(|x| clean_str(Some(x), 64))
                .filter(|s| !s.is_empty())
                .take(MAX_ITEMS)
                .collect(),
            Some(_) => Vec::new(),
            None => fallback
                .iter()
                .map(|s| truncate_utf16(js_trim(s), 64))
                .filter(|s| !s.is_empty())
                .take(MAX_ITEMS)
                .collect(),
        }
    };

    RankingConfig {
        max_resolution: max_res,
        prefer_cached,
        prefer_hdr,
        prefer_remux,
        max_size_gb,
        min_size_mb,
        exclude_cam,
        exclude_3d,
        preferred_terms: to_terms(raw.get("preferredTerms"), &prev.preferred_terms),
        excluded_terms: to_terms(raw.get("excludedTerms"), &prev.excluded_terms),
    }
}

fn normalize_torrent(v: &Value, prev: &TorrentConfig) -> Result<TorrentConfig, ExternalError> {
    if !v.is_object() {
        return Err(ExternalError::bad_request("torrent must be an object"));
    }
    let enabled = v
        .get("enabled")
        .map(|val| js_bool(Some(val)))
        .unwrap_or(prev.enabled);
    let engine_url = if v.get("engineUrl").is_some() {
        clean_url(v.get("engineUrl"), "torrent.engineUrl")?
    } else {
        prev.engine_url.clone()
    };
    let cache_max_mb = match v.get("cacheMaxMb") {
        Some(raw) => {
            (parse_non_neg_number(raw, "torrent.cacheMaxMb")?
                .round()
                .clamp(64.0, 32_768.0)) as u32
        }
        None => prev.cache_max_mb.clamp(64, 32_768),
    };
    let max_connections = match v.get("maxConnections") {
        Some(raw) => {
            (parse_non_neg_number(raw, "torrent.maxConnections")?
                .round()
                .clamp(8.0, 256.0)) as u16
        }
        None => prev.max_connections.clamp(8, 256),
    };
    let seeding_enabled = v
        .get("seedingEnabled")
        .map(|val| js_bool(Some(val)))
        .unwrap_or(prev.seeding_enabled);
    let max_upload_kbps = match v.get("maxUploadKbps") {
        Some(raw) => {
            (parse_non_neg_number(raw, "torrent.maxUploadKbps")?
                .round()
                .clamp(0.0, 1_000_000.0)) as u32
        }
        None => prev.max_upload_kbps.min(1_000_000),
    };
    let seed_ratio_limit = match v.get("seedRatioLimit") {
        Some(raw) => parse_non_neg_number(raw, "torrent.seedRatioLimit")?.clamp(0.0, 100.0),
        None => {
            if prev.seed_ratio_limit.is_finite() && prev.seed_ratio_limit >= 0.0 {
                prev.seed_ratio_limit.clamp(0.0, 100.0)
            } else {
                1.0
            }
        }
    };
    let dht_enabled = v
        .get("dhtEnabled")
        .map(|val| js_bool(Some(val)))
        .unwrap_or(prev.dht_enabled);

    Ok(TorrentConfig {
        enabled,
        engine_url,
        cache_max_mb,
        max_connections,
        seeding_enabled,
        max_upload_kbps,
        seed_ratio_limit,
        dht_enabled,
    })
}

fn resolve_cleared_flag(
    list_is_empty: bool,
    obj: &serde_json::Map<String, Value>,
    cur_cleared: bool,
    keys: (&str, &str),
    explicit_update: bool,
) -> bool {
    if !list_is_empty {
        return false;
    }
    if let Some(v) = obj.get(keys.0) {
        return js_bool(Some(v));
    }
    if let Some(v) = obj.get(keys.1) {
        return js_bool(Some(v));
    }
    explicit_update || cur_cleared
}

fn explicit_clear_flag(
    obj: &serde_json::Map<String, Value>,
    clear_key: &str,
    legacy_key: &str,
) -> Option<bool> {
    if let Some(v) = obj.get(clear_key) {
        return Some(js_bool(Some(v)));
    }
    obj.get(legacy_key).map(|v| js_bool(Some(v)))
}

/// Settings that stay empty until a person fills them in, with whether each is empty now.
/// `cleared_fields` names those that a person emptied again, so a synced record from a device that
/// never had a value clears nothing.
fn filled_fields(cfg: &ExternalConfig) -> [(&'static str, bool); 9] {
    [
        ("tmdbApiKey", cfg.tmdb_api_key.is_empty()),
        ("usenet.servers", cfg.usenet.servers.is_empty()),
        ("usenet.bridge.url", cfg.usenet.bridge.url.is_empty()),
        ("usenet.bridge.apiKey", cfg.usenet.bridge.api_key.is_empty()),
        ("torrent.engineUrl", cfg.torrent.engine_url.is_empty()),
        ("homeRelay.url", cfg.home_relay.url.is_empty()),
        ("homeRelay.apiToken", cfg.home_relay.api_token.is_empty()),
        (
            "ranking.preferredTerms",
            cfg.ranking.preferred_terms.is_empty(),
        ),
        (
            "ranking.excludedTerms",
            cfg.ranking.excluded_terms.is_empty(),
        ),
    ]
}

fn list_cleared_fields(
    next: &ExternalConfig,
    cur: &ExternalConfig,
    is_marked: impl Fn(&str) -> bool,
) -> Vec<String> {
    filled_fields(next)
        .into_iter()
        .zip(filled_fields(cur))
        .filter(|((field, empty), (_, was_empty))| *empty && (!was_empty || is_marked(field)))
        .map(|((field, _), _)| field.to_owned())
        .collect()
}

fn names_cleared_field(record: &serde_json::Map<String, Value>, field: &str) -> bool {
    record
        .get("clearedFields")
        .and_then(Value::as_array)
        .is_some_and(|fields| fields.iter().any(|name| name == field))
}

fn keep_filled_fields(
    next: &mut ExternalConfig,
    state: &ExternalConfig,
    remote_cleared: impl Fn(&str) -> bool,
) {
    let kept: Vec<&str> = filled_fields(next)
        .into_iter()
        .zip(filled_fields(state))
        .filter(|((field, empty), (_, local_empty))| {
            *empty && !local_empty && !remote_cleared(field)
        })
        .map(|((field, _), _)| field)
        .collect();
    let keep = |field: &str| kept.contains(&field);
    if keep("tmdbApiKey") {
        next.tmdb_api_key.clone_from(&state.tmdb_api_key);
    }
    if keep("usenet.servers") {
        next.usenet.servers.clone_from(&state.usenet.servers);
    }
    if keep("torrent.engineUrl") {
        next.torrent
            .engine_url
            .clone_from(&state.torrent.engine_url);
    }
    if keep("ranking.preferredTerms") {
        next.ranking
            .preferred_terms
            .clone_from(&state.ranking.preferred_terms);
    }
    if keep("ranking.excludedTerms") {
        next.ranking
            .excluded_terms
            .clone_from(&state.ranking.excluded_terms);
    }
    // The on switch belongs to its address, and a secret is only kept for the address it was entered for.
    let (bridge, local_bridge) = (&mut next.usenet.bridge, &state.usenet.bridge);
    if keep("usenet.bridge.url") {
        bridge.enabled = local_bridge.enabled;
        bridge.bridge_type.clone_from(&local_bridge.bridge_type);
        bridge.url.clone_from(&local_bridge.url);
    }
    if keep("usenet.bridge.apiKey") && bridge.url == local_bridge.url {
        bridge.api_key.clone_from(&local_bridge.api_key);
    }
    let (relay, local_relay) = (&mut next.home_relay, &state.home_relay);
    if keep("homeRelay.url") {
        relay.enabled = local_relay.enabled;
        relay.url.clone_from(&local_relay.url);
    }
    if keep("homeRelay.apiToken") && relay.url == local_relay.url {
        relay.api_token.clone_from(&local_relay.api_token);
    }
}

fn merge_update(
    cur: &ExternalConfig,
    patch: &Value,
    explicit_update: bool,
) -> Result<ExternalConfig, ExternalError> {
    let Some(obj) = patch.as_object() else {
        return Err(ExternalError::bad_request("Config patch must be an object"));
    };
    let mut next = cur.clone();
    if let Some(v) = obj.get("allowExternalOverClearnet") {
        next.allow_external_over_clearnet = js_bool(Some(v));
    }
    if let Some(v) = obj.get("shareMagnetIndex") {
        next.share_magnet_index = js_bool(Some(v));
    }
    if let Some(v) = obj.get("tmdbApiKey") {
        let k = match v {
            Value::String(s) => js_trim(s),
            _ => "",
        };
        if k != KEEP_SECRET {
            next.tmdb_api_key = truncate_utf16(k, 256);
        }
    }
    if let Some(v) = obj.get("debrid") {
        next.debrid = normalize_debrid_list(v, &cur.debrid)?;
        next.debrid_cleared = resolve_cleared_flag(
            next.debrid.is_empty(),
            obj,
            cur.debrid_cleared,
            ("debridCleared", "clearDebrid"),
            explicit_update,
        );
    } else if let Some(flag) = explicit_clear_flag(obj, "debridCleared", "clearDebrid") {
        next.debrid_cleared = next.debrid.is_empty() && flag;
    }
    if let Some(v) = obj.get("indexers") {
        next.indexers = normalize_indexer_list(v, &cur.indexers)?;
        next.indexers_cleared = resolve_cleared_flag(
            next.indexers.is_empty(),
            obj,
            cur.indexers_cleared,
            ("indexersCleared", "clearIndexers"),
            explicit_update,
        );
    } else if let Some(flag) = explicit_clear_flag(obj, "indexersCleared", "clearIndexers") {
        next.indexers_cleared = next.indexers.is_empty() && flag;
    }
    if let Some(v) = obj.get("usenet") {
        next.usenet = normalize_usenet(v, &cur.usenet)?;
    }
    if let Some(v) = obj.get("torrent") {
        next.torrent = normalize_torrent(v, &cur.torrent)?;
    }
    if let Some(v) = obj.get("homeRelay") {
        let raw_tok = match v.get("apiToken") {
            Some(Value::String(s)) => js_trim(s).to_owned(),
            _ => String::new(),
        };
        let clear_token = v.get("clearToken") == Some(&Value::Bool(true));
        let mut api_token = raw_tok.clone();
        if raw_tok == KEEP_SECRET
            || (raw_tok.is_empty() && !clear_token && !cur.home_relay.api_token.is_empty())
        {
            api_token = cur.home_relay.api_token.clone();
        }
        next.home_relay = HomeRelayConfig {
            enabled: js_bool(v.get("enabled")),
            url: match v.get("url") {
                Some(url) => clean_url(Some(url), "homeRelay.url")?,
                None => cur.home_relay.url.clone(),
            },
            api_token: truncate_utf16(&api_token, 512),
        };
    }
    if let Some(v) = obj.get("ranking") {
        next.ranking = normalize_ranking(v, &cur.ranking);
    }
    next.cleared_fields = list_cleared_fields(&next, cur, |field| {
        if explicit_update {
            cur.cleared_fields.iter().any(|name| name == field)
        } else {
            names_cleared_field(obj, field)
        }
    });
    next.updated_at = value_as_u64_positive(obj.get("updatedAt")).unwrap_or_else(now_ms);
    let _ = utf16_len;
    Ok(next)
}

#[cfg(unix)]
fn ignore_non_posix_chmod_error(res: std::io::Result<()>) -> std::io::Result<()> {
    match res {
        Ok(()) => Ok(()),
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
            ) =>
        {
            Ok(())
        }
        Err(err) => Err(err),
    }
}

enum ConfigFileState {
    Uninitialized,
    Loaded(Box<ExternalConfig>),
    Corrupt,
}

fn has_provider_data(cfg: &ExternalConfig) -> bool {
    !cfg.debrid.is_empty()
        || !cfg.indexers.is_empty()
        || !cfg.usenet.servers.is_empty()
        || !cfg.usenet.bridge.api_key.is_empty()
        || !cfg.usenet.bridge.url.is_empty()
        || !cfg.home_relay.api_token.is_empty()
        || !cfg.home_relay.url.is_empty()
        || !cfg.tmdb_api_key.is_empty()
}

fn needs_legacy_recovery(cfg: &ExternalConfig) -> bool {
    (cfg.debrid.is_empty() && !cfg.debrid_cleared)
        || (cfg.indexers.is_empty() && !cfg.indexers_cleared)
}

fn inspect_config_file(file: &Path) -> ConfigFileState {
    // The destination's parent is a file, not a folder: recovery must not call this "corrupt" and
    // swallow the write — the later write surfaces the real ENOTDIR.
    if let Err(e) = fs::metadata(file)
        && e.kind() == std::io::ErrorKind::NotADirectory
    {
        return ConfigFileState::Uninitialized;
    }

    // Provider recovery can precede cast startup. Even loading a bad config can quarantine it.
    if let Some(dir) = file.parent()
        && let Err(err) = crate::storage_format::assert_storage_format(dir)
    {
        eprintln!("external config kept as found: {err}");
        return ConfigFileState::Corrupt;
    }
    let loaded = load_json_state(
        file,
        || ConfigFileState::Uninitialized,
        |bytes| {
            let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
            if js_trim(text).is_empty() {
                return Ok(ConfigFileState::Uninitialized);
            }
            let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
            if !value.is_object() {
                return Err("external config must be an object".to_owned());
            }
            let cfg = merge_update(&ExternalConfig::default(), &value, false)
                .map_err(|error| error.message)?;
            Ok(ConfigFileState::Loaded(Box::new(cfg)))
        },
    );
    loaded.unwrap_or_else(|error| {
        eprintln!("external config load failed: {}", error.message());
        ConfigFileState::Corrupt
    })
}

// ==== Durable state-file quarantine (shared by every production state-file writer) ====
//
// Ported from the app's `src/state-file.js` (`readJsonState`, `writeJsonState`,
// `quarantineStateFile`, `findQuarantineBackup`). Every JSON state file must load through
// `load_json_state` and write through `write_json_state`, so a corrupt or unreadable file is
// quarantined (or kept in place) and never silently overwritten with a default. The device + inode
// of the file is captured before parsing so a quarantine can prove it still moves the same file —
// never a replacement that a concurrent process installed after the read.

/// Paths whose load failed in this process. Writes to them refuse until the path is recovered
/// (a missing file with no `.corrupt-*` backup, or a successful load/write).
static BLOCKED: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

fn blocked_paths() -> std::sync::MutexGuard<'static, HashSet<PathBuf>> {
    BLOCKED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn block_path(path: &Path) {
    blocked_paths().insert(path.to_path_buf());
}

fn unblock_path(path: &Path) {
    blocked_paths().remove(path);
}

/// `explicitlyCleared`: paths whose block a recovery path cleared on purpose. A missing file is then
/// a first run again, even with a `.corrupt-*` backup beside it, until the next load or write.
static CLEARED: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

fn cleared_paths() -> std::sync::MutexGuard<'static, HashSet<PathBuf>> {
    CLEARED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A failed load: writes refuse, and an earlier explicit clear no longer applies.
fn fail_path(path: &Path) {
    cleared_paths().remove(path);
    block_path(path);
}

/// A good load or write: the path is recovered.
fn recover_path(path: &Path) {
    cleared_paths().remove(path);
    unblock_path(path);
}

/// `clearStateFileBlock`: lets a recovery path (a derived cache, a regenerated key) write `path`
/// again after its corrupt bytes were moved aside.
pub(crate) fn clear_state_file_block(path: &Path) {
    unblock_path(path);
    cleared_paths().insert(path.to_path_buf());
}

/// Identity of the exact file that failed validation (device + inode on Unix), captured before
/// parsing. Compared after the quarantine rename to prove the same file was moved.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FileIdentity {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_ms: u128,
}

impl FileIdentity {
    fn of(meta: &fs::Metadata) -> Self {
        #[cfg(unix)]
        let (dev, ino) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        #[cfg(not(unix))]
        let (dev, ino) = (0u64, 0u64);
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|elapsed| elapsed.as_millis())
            .unwrap_or(0);
        Self {
            dev,
            ino,
            size: meta.len(),
            mtime_ms,
        }
    }
}

/// `sameFileIdentity`: device + inode when both are known, otherwise size + mtime.
fn same_file_identity(a: &FileIdentity, b: &FileIdentity) -> bool {
    #[cfg(unix)]
    {
        if a.ino != 0 && b.ino != 0 {
            return a.dev == b.dev && a.ino == b.ino;
        }
    }
    a.size == b.size && a.mtime_ms == b.mtime_ms
}

/// Why a durable state-file load failed, mirroring the app's `StateFileError` codes.
#[derive(Debug)]
pub(crate) enum StateReadError {
    /// The file exists but cannot be read (EACCES, EISDIR, EIO, ...). Kept in place; writes blocked.
    Unreadable { source: std::io::Error },
    /// The file was read but failed to parse/validate. Moved aside to `backup` (if any); writes blocked.
    Corrupt {
        backup: Option<PathBuf>,
        message: String,
    },
    /// The file is missing but an earlier quarantine left `backup`; recovery is required first.
    Quarantined { backup: PathBuf },
}

impl StateReadError {
    fn corrupt(path: &Path, backup: Option<PathBuf>, message: impl Into<String>) -> Self {
        let _ = path;
        Self::Corrupt {
            backup,
            message: message.into(),
        }
    }

    fn unreadable(source: std::io::Error) -> Self {
        Self::Unreadable { source }
    }

    /// The backup that holds the bytes of `path` (the app's `quarantinePath`), when the bytes were
    /// moved aside. `None` when the file stayed in place or no backup exists.
    pub(crate) fn quarantine_path(&self, path: &Path) -> Option<&Path> {
        match self {
            Self::Corrupt {
                backup: Some(backup),
                ..
            } => Some(backup),
            Self::Quarantined { backup } if backup != path => Some(backup),
            _ => None,
        }
    }

    /// Human-readable message, mirroring the app's `StateFileError`.
    pub(crate) fn message(&self) -> String {
        match self {
            Self::Unreadable { source } => format!("Failed to read state file: {source}"),
            Self::Corrupt { backup, message } => match backup {
                Some(backup) => {
                    format!(
                        "Corrupt state file (moved aside to {}): {message}",
                        backup.display()
                    )
                }
                None => {
                    format!("Corrupt state file (file kept in place): {message}")
                }
            },
            Self::Quarantined { backup } => {
                format!(
                    "State file is quarantined awaiting recovery ({})",
                    backup.display()
                )
            }
        }
    }
}

/// The newest `<name>.corrupt-*` backup for `path`, if any. A missing directory means no backup;
/// any other directory-read failure is an error (fail closed, never "no backup").
pub(crate) fn find_quarantine_backup(path: &Path) -> Result<Option<PathBuf>, StateReadError> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let Some(base) = path.file_name().and_then(|name| name.to_str()) else {
        return Ok(None);
    };
    let prefix = format!("{base}.corrupt-");
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StateReadError::unreadable(e)),
    };
    let mut newest = None;
    for entry in entries {
        let entry = entry.map_err(StateReadError::unreadable)?;
        if entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_bytes())
        {
            newest = newest.max(Some(entry.path()));
        }
    }
    Ok(newest)
}

/// The raw bytes of a state file that exists and was readable, with its identity.
#[derive(Debug)]
pub(crate) enum StateRead {
    Missing,
    Loaded {
        bytes: Vec<u8>,
        identity: FileIdentity,
    },
}

/// Opens and reads `path` fully, capturing its identity. A missing file is `Missing` only when no
/// `.corrupt-*` backup is present; a missing file with a backup is `Quarantined`, and any other
/// read failure is `Unreadable` (the file stays in place and writes stay blocked).
pub(crate) fn read_state_bytes(path: &Path) -> Result<StateRead, StateReadError> {
    use std::io::Read;
    let mut file = match fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if cleared_paths().contains(path) {
                unblock_path(path);
                return Ok(StateRead::Missing);
            }
            return match find_quarantine_backup(path)? {
                Some(backup) => {
                    block_path(path);
                    Err(StateReadError::Quarantined { backup })
                }
                None if blocked_paths().contains(path) => Err(StateReadError::Quarantined {
                    backup: path.to_path_buf(),
                }),
                None => Ok(StateRead::Missing),
            };
        }
        Err(e) => {
            fail_path(path);
            return Err(StateReadError::unreadable(e));
        }
    };
    let meta = match file.metadata() {
        Ok(meta) => meta,
        Err(e) => {
            fail_path(path);
            return Err(StateReadError::unreadable(e));
        }
    };
    if meta.is_dir() {
        fail_path(path);
        return Err(StateReadError::unreadable(std::io::Error::new(
            std::io::ErrorKind::IsADirectory,
            "state file path is a directory",
        )));
    }
    let mut bytes = Vec::with_capacity(meta.len().min(1 << 20) as usize);
    if let Err(e) = file.read_to_end(&mut bytes) {
        fail_path(path);
        return Err(StateReadError::unreadable(e));
    }
    Ok(StateRead::Loaded {
        bytes,
        identity: FileIdentity::of(&meta),
    })
}

/// Loads a JSON state file through the durable quarantine. `on_missing` supplies the first-run
/// default; `parse` deserializes and validates the bytes. A parse failure quarantines the file
/// (moving it aside) and blocks writes until it is recovered.
pub(crate) fn load_json_state<T>(
    path: &Path,
    on_missing: impl FnOnce() -> T,
    parse: impl FnOnce(&[u8]) -> Result<T, String>,
) -> Result<T, StateReadError> {
    match read_state_bytes(path)? {
        StateRead::Missing => Ok(on_missing()),
        StateRead::Loaded { bytes, identity } => match parse(&bytes) {
            Ok(value) => {
                recover_path(path);
                Ok(value)
            }
            Err(message) => {
                // The app records the write block before quarantining, so even a quarantine that
                // cannot move the file still refuses every later write to it.
                fail_path(path);
                let backup = match quarantine_state_file(path, &identity, &bytes) {
                    Ok(backup) => backup,
                    Err(StateReadError::Corrupt {
                        backup: Some(backup),
                        ..
                    }) => {
                        // The file was moved aside, but the directory fsync failed: still block,
                        // and report where the bytes were preserved.
                        return Err(StateReadError::corrupt(
                            path,
                            Some(backup),
                            format!("{message}; directory sync failed"),
                        ));
                    }
                    Err(err) => {
                        return Err(StateReadError::corrupt(
                            path,
                            None,
                            format!("{message}; quarantine failed: {}", err.message()),
                        ));
                    }
                };
                Err(StateReadError::corrupt(path, backup, message))
            }
        },
    }
}

/// `readJsonState(path, { quarantine: false })`: like [`load_json_state`], but a file that fails
/// to parse stays in place, byte for byte, and writes to it refuse until it is recovered.
pub(crate) fn load_json_state_in_place<T>(
    path: &Path,
    on_missing: impl FnOnce() -> T,
    parse: impl FnOnce(&[u8]) -> Result<T, String>,
) -> Result<T, StateReadError> {
    match read_state_bytes(path)? {
        StateRead::Missing => Ok(on_missing()),
        StateRead::Loaded { bytes, .. } => match parse(&bytes) {
            Ok(value) => {
                recover_path(path);
                Ok(value)
            }
            Err(message) => {
                fail_path(path);
                Err(StateReadError::corrupt(path, None, message))
            }
        },
    }
}

/// Atomically moves a corrupt state file out of `path` into a uniquely reserved
/// `<path>.corrupt-<ts>` backup, proving (via `expected`) that it still moves the file that failed
/// validation. When a concurrent process has already replaced the file, the read bytes are
/// preserved in a backup instead of clobbering the replacement. Fails closed when the parent
/// directory cannot be read or fsynced.
pub(crate) fn quarantine_state_file(
    path: &Path,
    expected: &FileIdentity,
    raw_bytes: &[u8],
) -> Result<Option<PathBuf>, StateReadError> {
    let timestamp = now_ms();
    let dir = path.parent().unwrap_or_else(|| Path::new("."));

    // Publish the exact bytes before moving anything. Even a crash with a file in staging
    // must not let the next open mistake a missing live path for first run.
    let backup = write_unique_backup(path, timestamp, raw_bytes)?;
    sync_dir_with_quarantine(dir, &backup)?;
    match fs::symlink_metadata(path) {
        Ok(meta) if same_file_identity(&FileIdentity::of(&meta), expected) => {}
        Ok(_) => return Ok(Some(backup)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Some(backup)),
        Err(error) => return Err(StateReadError::unreadable(error)),
    }

    let stage_dir = create_exclusive_stage_dir(path)?;
    let staged = stage_dir.join("data");
    if let Err(error) = fs::rename(path, &staged) {
        fs::remove_dir(&stage_dir).ok();
        if error.kind() == std::io::ErrorKind::NotFound {
            return Ok(Some(backup));
        }
        return Err(StateReadError::unreadable(error));
    }
    // An in-place repair can retain the inode. Never discard an unverified staged file.
    let unchanged = fs::symlink_metadata(&staged)
        .is_ok_and(|meta| same_file_identity(&FileIdentity::of(&meta), expected))
        && fs::read(&staged).is_ok_and(|bytes| bytes == raw_bytes);
    if !unchanged {
        restore_staged_to_live(&staged, path, timestamp)?;
    }
    fs::remove_file(&staged).map_err(StateReadError::unreadable)?;
    fs::remove_dir(&stage_dir).map_err(StateReadError::unreadable)?;
    sync_dir_with_quarantine(dir, &backup)?;
    Ok(Some(backup))
}

fn sync_dir_with_quarantine(dir: &Path, quarantine_path: &Path) -> Result<(), StateReadError> {
    sync_parent_dir(dir).map_err(|e| StateReadError::Corrupt {
        backup: Some(quarantine_path.to_path_buf()),
        message: format!("directory sync failed: {e}"),
    })
}

/// `syncParentDir`: a directory fsync is required for the rename to survive a crash; it fails
/// closed. The app tolerates filesystems that cannot fsync a directory; those errnos are ignored.
pub(crate) fn sync_parent_dir(dir: &Path) -> std::io::Result<()> {
    let file = fs::File::open(dir)?;
    match file.sync_all() {
        Ok(()) => Ok(()),
        Err(e) if dir_sync_unsupported(&e) => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn dir_sync_unsupported(error: &std::io::Error) -> bool {
    // EINVAL, EBADF, EPERM, EISDIR, ENOSYS: directories that cannot be fsynced.
    matches!(
        error.raw_os_error(),
        Some(code) if matches!(code, 22 | 9 | 1 | 21 | 78)
    )
}

#[cfg(not(unix))]
fn dir_sync_unsupported(_error: &std::io::Error) -> bool {
    false
}

fn create_exclusive_stage_dir(path: &Path) -> Result<PathBuf, StateReadError> {
    for _ in 0..10_000u32 {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut os = path.as_os_str().to_os_string();
        os.push(format!(".quarantine-stage-{}-{seq}", std::process::id()));
        let stage = PathBuf::from(os);
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&stage) {
            Ok(()) => return Ok(stage),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(StateReadError::unreadable(e)),
        }
    }
    Err(StateReadError::corrupt(
        path,
        None,
        "Could not allocate exclusive quarantine stage dir",
    ))
}

fn write_unique_backup(
    path: &Path,
    timestamp: u64,
    bytes: &[u8],
) -> Result<PathBuf, StateReadError> {
    let base = format!("{}.corrupt-{timestamp}", path.display());
    for i in 0..=10_000u32 {
        let candidate = if i == 0 {
            PathBuf::from(&base)
        } else {
            PathBuf::from(format!("{base}-{i}"))
        };
        match write_raw_exclusive(&candidate, bytes) {
            Ok(()) => return Ok(candidate),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(StateReadError::unreadable(e)),
        }
    }
    Err(StateReadError::corrupt(
        path,
        None,
        "Could not allocate unique quarantine path",
    ))
}

/// `writeRawBytesExclusive`: create-new with mode 0600, write, fsync; removes the file on failure.
fn write_raw_exclusive(dest: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(dest)?;
    let result = (|| -> std::io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(e) = result {
        fs::remove_file(dest).ok();
        return Err(e);
    }
    Ok(())
}

/// Never replace a newer live file. Preserve both replacements if a second writer won the race.
fn restore_staged_to_live(
    staged: &Path,
    path: &Path,
    timestamp: u64,
) -> Result<(), StateReadError> {
    match fs::hard_link(staged, path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let bytes = fs::read(staged).map_err(StateReadError::unreadable)?;
            write_unique_backup(path, timestamp, &bytes)?;
        }
        Err(error) => return Err(StateReadError::unreadable(error)),
    }
    sync_parent_dir(path.parent().unwrap_or_else(|| Path::new(".")))
        .map_err(StateReadError::unreadable)
}

/// Refuses a write when `path` is quarantined (a `.corrupt-*` backup exists, or this process
/// already blocked it) or the existing target is unreadable/a directory.
pub(crate) fn guard_state_write(path: &Path) -> Result<(), StateReadError> {
    if blocked_paths().contains(path) {
        let backup = find_quarantine_backup(path)?.unwrap_or_else(|| path.to_path_buf());
        return Err(StateReadError::Quarantined { backup });
    }
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.is_dir() {
                block_path(path);
                return Err(StateReadError::unreadable(std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    "state file path is a directory",
                )));
            }
            match fs::File::open(path) {
                Ok(_) => Ok(()),
                Err(e) => {
                    block_path(path);
                    Err(StateReadError::unreadable(e))
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if cleared_paths().contains(path) {
                return Ok(());
            }
            match find_quarantine_backup(path)? {
                Some(backup) => {
                    block_path(path);
                    Err(StateReadError::Quarantined { backup })
                }
                None => Ok(()),
            }
        }
        Err(e) => {
            block_path(path);
            Err(StateReadError::unreadable(e))
        }
    }
}

/// Durably writes a JSON state file (temp file + fsync + rename + directory fsync, mode 0600),
/// refusing when the path is quarantined or its current target is unreadable. The caller appends
/// the trailing newline that `writeJsonState` always adds.
pub(crate) fn write_json_state(path: &Path, bytes: &[u8]) -> Result<(), StateReadError> {
    write_json_state_mode(path, bytes, Some(0o600))
}

/// `writeJsonState` with the app's `mode` option: `None` creates the file with mode 0666 less the
/// umask, as the app does when it passes no mode.
pub(crate) fn write_json_state_mode(
    path: &Path,
    bytes: &[u8],
    mode: Option<u32>,
) -> Result<(), StateReadError> {
    #[cfg(not(unix))]
    let _ = mode;
    guard_state_write(path)?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(StateReadError::unreadable)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{}.{seq}", std::process::id()));
    let tmp = PathBuf::from(tmp_os);

    let write = (|| -> std::io::Result<()> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode.unwrap_or(0o666));
        }
        let mut handle = options.open(&tmp)?;
        handle.write_all(bytes)?;
        handle.sync_all()?;
        drop(handle);
        #[cfg(unix)]
        if let Some(mode) = mode {
            use std::os::unix::fs::PermissionsExt;
            ignore_non_posix_chmod_error(fs::set_permissions(
                &tmp,
                fs::Permissions::from_mode(mode),
            ))?;
        }
        fs::rename(&tmp, path)?;
        sync_parent_dir(parent)
    })();

    if let Err(e) = write {
        fs::remove_file(&tmp).ok();
        return Err(StateReadError::unreadable(e));
    }
    recover_path(path);
    Ok(())
}

fn serialize_config(cfg: &ExternalConfig) -> Result<String, ExternalError> {
    let mut json = serde_json::to_string_pretty(cfg)
        .map_err(|e| ExternalError::new(500, format!("Serialize error: {e}")))?;
    json.push('\n');
    Ok(json)
}

fn collect_legacy_candidates(storage_dir: &Path, legacy_dirs: &[PathBuf]) -> Vec<ExternalConfig> {
    let mut seen = Vec::new();
    let mut candidates = Vec::new();
    for legacy_dir in legacy_dirs {
        if legacy_dir.as_os_str().is_empty()
            || legacy_dir.as_path() == storage_dir
            || seen.contains(legacy_dir)
        {
            continue;
        }
        seen.push(legacy_dir.clone());
        if let ConfigFileState::Loaded(cfg) =
            inspect_config_file(&legacy_dir.join("external-providers.json"))
        {
            candidates.push(*cfg);
        }
    }
    candidates
}

fn merge_legacy_candidates(
    current: &ExternalConfig,
    has_primary: bool,
    candidates: &[ExternalConfig],
) -> Option<ExternalConfig> {
    if candidates.is_empty() {
        return None;
    }
    let (mut next, mut changed) = if !has_primary {
        let chosen = candidates
            .iter()
            .find(|cfg| has_provider_data(cfg))
            .unwrap_or(&candidates[0]);
        (chosen.clone(), true)
    } else {
        (current.clone(), false)
    };
    let mut recovered_at = 0u64;
    for candidate in candidates {
        if next.debrid.is_empty() && !next.debrid_cleared && !candidate.debrid.is_empty() {
            next.debrid = candidate.debrid.clone();
            next.debrid_cleared = false;
            recovered_at = recovered_at.max(candidate.updated_at);
            changed = true;
        }
        if next.indexers.is_empty() && !next.indexers_cleared && !candidate.indexers.is_empty() {
            next.indexers = candidate.indexers.clone();
            next.indexers_cleared = false;
            recovered_at = recovered_at.max(candidate.updated_at);
            changed = true;
        }
    }
    if !changed {
        return None;
    }
    if has_primary {
        next.updated_at = now_ms()
            .max(current.updated_at.saturating_add(1))
            .max(recovered_at);
    }
    Some(next)
}

fn write_atomic_0600(path: &Path, text: &str) -> Result<(), ExternalError> {
    // Patch and sync can run long after open. Check the current target, not only the cached state.
    if matches!(inspect_config_file(path), ConfigFileState::Corrupt) {
        return Err(ExternalError::new(500, "External config needs recovery"));
    }
    write_json_state(path, text.as_bytes()).map_err(|err| {
        ExternalError::new(
            500,
            format!("Failed to persist external config: {}", err.message()),
        )
    })
}

pub struct ExternalStore {
    file: PathBuf,
    state: Mutex<ExternalConfig>,
    has_primary_on_disk: Mutex<bool>,
    pending_legacy_dirs: Mutex<Vec<PathBuf>>,
    last_migration_error: Mutex<Option<ExternalError>>,
}

impl ExternalStore {
    pub fn open(storage: impl AsRef<Path>) -> Self {
        let file = storage.as_ref().join("external-providers.json");
        let (state, has_primary) = match inspect_config_file(&file) {
            ConfigFileState::Loaded(cfg) => (*cfg, true),
            ConfigFileState::Uninitialized | ConfigFileState::Corrupt => {
                (ExternalConfig::default(), false)
            }
        };
        Self {
            file,
            state: Mutex::new(state),
            has_primary_on_disk: Mutex::new(has_primary),
            pending_legacy_dirs: Mutex::new(Vec::new()),
            last_migration_error: Mutex::new(None),
        }
    }

    pub fn open_with_migration(
        storage: impl AsRef<Path>,
        legacy_dirs: &[PathBuf],
    ) -> Result<Self, ExternalError> {
        let store = Self::open(storage);
        store.recover_legacy_storage(legacy_dirs)?;
        Ok(store)
    }

    pub fn migration_error(&self) -> Option<ExternalError> {
        lock(&self.last_migration_error).clone()
    }

    pub fn recover_legacy_storage(
        &self,
        extra_legacy_dirs: &[PathBuf],
    ) -> Result<bool, ExternalError> {
        let storage_dir = self.file.parent().unwrap_or_else(|| Path::new(""));
        let mut guard = lock(&self.state);
        let mut has_primary = lock(&self.has_primary_on_disk);
        let mut pending = lock(&self.pending_legacy_dirs);

        for dir in extra_legacy_dirs {
            if !dir.as_os_str().is_empty() && dir.as_path() != storage_dir && !pending.contains(dir)
            {
                pending.push(dir.clone());
            }
        }
        if pending.is_empty() {
            return Ok(false);
        }

        let target_state = inspect_config_file(&self.file);
        if matches!(target_state, ConfigFileState::Corrupt) {
            return Ok(false);
        }
        let target_initialized = *has_primary
            || matches!(target_state, ConfigFileState::Loaded(_))
            || guard.updated_at > 0
            || guard.debrid_cleared
            || guard.indexers_cleared
            || has_provider_data(&guard);

        let candidates = collect_legacy_candidates(storage_dir, &pending);
        let Some(next) = merge_legacy_candidates(&guard, target_initialized, &candidates) else {
            if target_initialized && !needs_legacy_recovery(&guard) {
                pending.clear();
            }
            return Ok(false);
        };

        let json = serialize_config(&next)?;
        if let Err(err) = write_atomic_0600(&self.file, &json) {
            *lock(&self.last_migration_error) = Some(err.clone());
            return Err(err);
        }
        *guard = next;
        *has_primary = true;
        *lock(&self.last_migration_error) = None;
        if !needs_legacy_recovery(&guard) {
            pending.clear();
        }
        Ok(true)
    }

    pub fn file_path(&self) -> &Path {
        &self.file
    }

    pub fn get(&self) -> ExternalConfig {
        lock(&self.state).clone()
    }

    pub fn view(&self) -> RedactedExternalConfig {
        let guard = lock(&self.state);
        redact_config(&guard)
    }

    pub fn update(&self, patch: &Value) -> Result<RedactedExternalConfig, ExternalError> {
        if !patch.is_object() {
            return Err(ExternalError::bad_request("Config patch must be an object"));
        }
        let mut guard = lock(&self.state);
        let mut has_primary = lock(&self.has_primary_on_disk);
        let next = merge_update(&guard, patch, true)?;
        let json = serialize_config(&next)?;
        write_atomic_0600(&self.file, &json)?;
        *guard = next;
        *has_primary = true;
        Ok(redact_config(&guard))
    }

    pub fn export_for_sync(&self) -> ExternalConfig {
        self.get()
    }

    pub fn import_from_sync(&self, remote: &Value) -> bool {
        let Some(remote_obj) = remote.as_object() else {
            return false;
        };
        let remote_at = value_as_u64_positive(remote_obj.get("updatedAt")).unwrap_or(0);
        let mut guard = lock(&self.state);
        let mut has_primary = lock(&self.has_primary_on_disk);
        if remote_at > 0 && guard.updated_at > 0 && remote_at <= guard.updated_at {
            return false;
        }
        // A setting that the record does not have keeps its value here. Lists and secrets start
        // empty, so that the rules below decide about them.
        let mut base = ExternalConfig {
            debrid: Vec::new(),
            debrid_cleared: false,
            indexers: Vec::new(),
            indexers_cleared: false,
            ..guard.clone()
        };
        base.usenet.servers.clear();
        base.usenet.bridge.api_key.clear();
        base.home_relay.api_token.clear();
        let Ok(mut next) = merge_update(&base, remote, false) else {
            return false;
        };
        // Destructive clears require a valid strictly newer timestamp (`remote_at > 0 && remote_at > local_at`).
        // Legacy timestamp-less (`remote_at == 0`) payloads remain allowed only for non-destructive fields
        // and never advance `updated_at` past the local timestamp.
        let has_newer_timestamp = remote_at > 0 && remote_at > guard.updated_at;
        if remote_at == 0 {
            next.updated_at = guard.updated_at;
        }
        let raw_clear_debrid = remote_obj.get("debridCleared") == Some(&Value::Bool(true))
            || remote_obj.get("clearDebrid") == Some(&Value::Bool(true));
        let raw_clear_indexers = remote_obj.get("indexersCleared") == Some(&Value::Bool(true))
            || remote_obj.get("clearIndexers") == Some(&Value::Bool(true));
        let allow_clear_debrid = has_newer_timestamp && raw_clear_debrid;
        let allow_clear_indexers = has_newer_timestamp && raw_clear_indexers;

        if !guard.debrid.is_empty() && next.debrid.is_empty() && !allow_clear_debrid {
            next.debrid = guard.debrid.clone();
            next.debrid_cleared = false;
        } else if next.debrid.is_empty() {
            next.debrid_cleared =
                allow_clear_debrid || (guard.debrid.is_empty() && guard.debrid_cleared);
        }
        if !guard.indexers.is_empty() && next.indexers.is_empty() && !allow_clear_indexers {
            next.indexers = guard.indexers.clone();
            next.indexers_cleared = false;
        } else if next.indexers.is_empty() {
            next.indexers_cleared =
                allow_clear_indexers || (guard.indexers.is_empty() && guard.indexers_cleared);
        }
        let remote_cleared =
            |field: &str| has_newer_timestamp && names_cleared_field(remote_obj, field);
        keep_filled_fields(&mut next, &guard, remote_cleared);
        next.cleared_fields = list_cleared_fields(&next, &next, |field| {
            guard.cleared_fields.iter().any(|name| name == field) || remote_cleared(field)
        });
        if next == *guard {
            return false;
        }
        let Ok(json) = serialize_config(&next) else {
            return false;
        };
        if write_atomic_0600(&self.file, &json).is_err() {
            return false;
        }
        *guard = next;
        *has_primary = true;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn defaults_and_atomic_0600_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());
        let init = store.view();
        assert_eq!(init.version, 1);
        assert!(!init.allow_external_over_clearnet);
        assert!(!init.has_tmdb_api_key);
        assert!(init.debrid.is_empty());
        assert!(init.indexers.is_empty());

        let updated = store
            .update(&json!({
                "tmdbApiKey": "tmdb-secret-1234",
                "debrid": [{ "id": "rd1", "type": "realdebrid", "apiKey": "rd-secret-9999" }]
            }))
            .expect("update config");
        assert!(updated.has_tmdb_api_key);
        assert_eq!(updated.debrid[0].api_key_preview, "rd-••••999");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(store.file_path())
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let reopened = ExternalStore::open(dir.path());
        assert_eq!(reopened.get().debrid[0].api_key, "rd-secret-9999");
        assert_eq!(reopened.get().tmdb_api_key, "tmdb-secret-1234");
    }

    #[test]
    fn secret_redaction_keep_and_clear_semantics() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());
        assert_eq!(mask_secret(""), "");
        assert_eq!(mask_secret("abc"), "••••••");
        assert_eq!(mask_secret("abcdef"), "••••••");
        assert_eq!(mask_secret("1234567890"), "123••••890");

        let v1 = store
            .update(&json!({
                "tmdbApiKey": "tmdb-123456",
                "debrid": [{ "id": "d1", "type": "torbox", "apiKey": "tb-abcdef123" }],
                "indexers": [{ "id": "i1", "type": "torznab", "url": "https://ix.test", "apiKey": "ix-secret" }],
                "usenet": {
                    "servers": [{ "id": "u1", "host": "news.test", "password": "pw secret" }],
                    "bridge": { "enabled": true, "url": "https://br.test", "apiKey": "br-key123" }
                },
                "homeRelay": { "enabled": true, "url": "https://hr.test", "apiToken": "hr-tok123" }
            }))
            .expect("seed secrets");
        assert!(v1.has_tmdb_api_key);
        assert!(v1.debrid[0].has_api_key);
        assert!(v1.indexers[0].has_api_key);
        assert!(v1.usenet.servers[0].has_password);
        assert!(v1.usenet.bridge.has_api_key);
        assert!(v1.home_relay.has_api_token);

        // Preserve via __KEEP__ and empty omitted secrets
        store
            .update(&json!({
                "tmdbApiKey": "__KEEP__",
                "debrid": [{ "id": "d1", "type": "torbox", "apiKey": "__KEEP__" }],
                "indexers": [{ "id": "i1", "type": "torznab", "url": "https://ix.test", "apiKey": "" }],
                "usenet": {
                    "servers": [{ "id": "u1", "host": "news.test", "password": "__KEEP__" }],
                    "bridge": { "enabled": true, "url": "https://br.test", "apiKey": "__KEEP__" }
                },
                "homeRelay": { "enabled": true, "url": "https://hr.test" }
            }))
            .expect("keep secrets");
        let kept = store.get();
        assert_eq!(kept.tmdb_api_key, "tmdb-123456");
        assert_eq!(kept.debrid[0].api_key, "tb-abcdef123");
        assert_eq!(kept.indexers[0].api_key, "ix-secret");
        assert_eq!(kept.usenet.servers[0].password, "pw secret");
        assert_eq!(kept.usenet.bridge.api_key, "br-key123");
        assert_eq!(kept.home_relay.api_token, "hr-tok123");

        // Clear explicitly
        store
            .update(&json!({
                "tmdbApiKey": "",
                "debrid": [{ "id": "d1", "type": "torbox", "apiKey": "", "keepSecret": false }],
                "indexers": [{ "id": "i1", "type": "torznab", "url": "https://ix.test", "clearKey": true }],
                "usenet": {
                    "servers": [{ "id": "u1", "host": "news.test", "clearPassword": true }],
                    "bridge": { "enabled": true, "url": "https://br.test", "clearKey": true }
                },
                "homeRelay": { "enabled": true, "url": "https://hr.test", "clearToken": true }
            }))
            .expect("clear secrets");
        let cleared = store.get();
        assert_eq!(cleared.tmdb_api_key, "");
        assert_eq!(cleared.debrid[0].api_key, "");
        assert_eq!(cleared.indexers[0].api_key, "");
        assert_eq!(cleared.usenet.servers[0].password, "");
        assert_eq!(cleared.usenet.bridge.api_key, "");
        assert_eq!(cleared.home_relay.api_token, "");
    }

    #[test]
    fn validation_rejects_bad_inputs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());

        assert_eq!(
            store
                .update(&json!(["not-an-object"]))
                .expect_err("non-object")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "debrid": [{ "type": "bogus" }] }))
                .expect_err("bad debrid")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "indexers": [{ "type": "torznab" }] }))
                .expect_err("missing url")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "indexers": [{ "type": "stremio", "url": "ftp://bad.test" }] }))
                .expect_err("bad scheme")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "usenet": { "servers": [{ "host": "" }] } }))
                .expect_err("missing host")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "usenet": { "servers": [{ "host": "n.test", "port": 70000 }] } }))
                .expect_err("bad port")
                .status,
            400
        );
        assert_eq!(
            store
                .update(&json!({ "usenet": { "servers": [{ "host": "n.test", "port": -1 }] } }))
                .expect_err("negative port")
                .status,
            400
        );

        let many: Vec<Value> = (0..33)
            .map(|i| json!({ "type": "nyaa", "name": format!("n{i}") }))
            .collect();
        assert_eq!(
            store
                .update(&json!({ "indexers": many }))
                .expect_err(">32 indexers")
                .status,
            400
        );

        let nyaa = store
            .update(&json!({ "indexers": [{ "type": "nyaa" }] }))
            .expect("nyaa defaults url");
        assert_eq!(nyaa.indexers[0].url, "https://nyaa.si");
    }

    #[test]
    fn sync_export_and_import_lww() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());
        store
            .update(&json!({ "tmdbApiKey": "local", "updatedAt": 1000 }))
            .expect("local update");

        assert!(!store.import_from_sync(&json!("not-object")));
        assert!(!store.import_from_sync(&json!({ "tmdbApiKey": "old", "updatedAt": 900 })));
        assert!(!store.import_from_sync(&json!({ "tmdbApiKey": "same", "updatedAt": 1000 })));
        assert_eq!(store.get().tmdb_api_key, "local");

        assert!(store.import_from_sync(&json!({ "tmdbApiKey": "newer", "updatedAt": 1001 })));
        assert_eq!(store.get().tmdb_api_key, "newer");

        let reopened = ExternalStore::open(dir.path());
        assert_eq!(reopened.get().tmdb_api_key, "newer");
        assert_eq!(reopened.export_for_sync().updated_at, 1001);
    }

    #[test]
    fn torrent_numeric_coercion_and_object_validation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());

        for bad_torrent in [json!(null), json!([]), json!("bad"), json!(123)] {
            assert_eq!(
                store
                    .update(&json!({ "torrent": bad_torrent }))
                    .expect_err("non-object torrent")
                    .status,
                400
            );
        }

        for bad_num in [
            json!(null),
            json!(false),
            json!(true),
            json!(""),
            json!("   "),
            json!([]),
            json!([100]),
            json!({}),
            json!(-1),
            json!("Infinity"),
        ] {
            for field in [
                "cacheMaxMb",
                "maxConnections",
                "maxUploadKbps",
                "seedRatioLimit",
            ] {
                assert_eq!(
                    store
                        .update(&json!({ "torrent": { field: bad_num } }))
                        .expect_err("invalid torrent number")
                        .status,
                    400,
                    "expected 400 for {field}={bad_num}"
                );
            }
        }

        let valid = store
            .update(&json!({
                "torrent": {
                    "cacheMaxMb": "512",
                    "maxConnections": "32",
                    "maxUploadKbps": -0.0,
                    "seedRatioLimit": " 1.5 "
                }
            }))
            .expect("valid numeric strings");
        assert_eq!(valid.torrent.cache_max_mb, 512);
        assert_eq!(valid.torrent.max_connections, 32);
        assert_eq!(valid.torrent.max_upload_kbps, 0);
        assert!((valid.torrent.seed_ratio_limit - 1.5).abs() < f64::EPSILON);

        // Non-torrent fields preserve JS Number(...) coercions.
        let non_torrent = store
            .update(&json!({
                "debrid": [{ "type": "realdebrid", "priority": null }],
                "usenet": { "servers": [{ "host": "news.test", "port": null }] },
                "ranking": { "maxSizeGb": "" },
                "updatedAt": null
            }))
            .expect("non-torrent coercions stay valid");
        assert_eq!(non_torrent.debrid[0].priority, 0);
        assert_eq!(non_torrent.usenet.servers[0].port, 563);
        assert!(non_torrent.ranking.max_size_gb.abs() < f64::EPSILON);
    }

    #[test]
    fn migrates_keys_from_legacy_node_storage_to_stable_dir_once() {
        let stable_dir = tempfile::tempdir().expect("stable dir");
        let legacy_peer_dir = tempfile::tempdir().expect("legacy peer dir");
        let next_peer_dir = tempfile::tempdir().expect("next peer dir");

        // Pre-fix keys lived inside switchable node storage (`peer_dir`).
        let legacy_store = ExternalStore::open(legacy_peer_dir.path());
        legacy_store
            .update(&json!({
                "tmdbApiKey": "tmdb-legacy-key",
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-secret-1234" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://ix.example",
                    "apiKey": "ix-secret-5678"
                }],
                "updatedAt": 5000
            }))
            .expect("seed legacy store");

        // First open pinned to stable dir migrates keys from legacy node storage.
        let migrated = ExternalStore::open_with_migration(
            stable_dir.path(),
            &[legacy_peer_dir.path().to_path_buf()],
        )
        .expect("migrate from legacy dir");
        assert!(stable_dir.path().join("external-providers.json").exists());
        assert_eq!(
            migrated.file_path(),
            stable_dir.path().join("external-providers.json")
        );
        let cfg = migrated.get();
        assert_eq!(cfg.tmdb_api_key, "tmdb-legacy-key");
        assert_eq!(cfg.debrid.len(), 1);
        assert_eq!(cfg.debrid[0].provider_type, "torbox");
        assert_eq!(cfg.debrid[0].api_key, "tb-secret-1234");
        assert_eq!(cfg.indexers.len(), 1);
        assert_eq!(cfg.indexers[0].api_key, "ix-secret-5678");
        assert_eq!(cfg.updated_at, 5000);

        // Switching node storage to a brand-new empty dir keeps keys from stable dir.
        let after_switch = ExternalStore::open_with_migration(
            stable_dir.path(),
            &[next_peer_dir.path().to_path_buf()],
        )
        .expect("open after switch");
        assert_eq!(after_switch.get().debrid[0].api_key, "tb-secret-1234");
        assert_eq!(after_switch.get().indexers[0].api_key, "ix-secret-5678");

        // Once stable dir has a config file, later legacy files never overwrite it.
        after_switch
            .update(&json!({
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-updated-9999" }]
            }))
            .expect("update stable store");
        let reopened = ExternalStore::open_with_migration(
            stable_dir.path(),
            &[legacy_peer_dir.path().to_path_buf()],
        )
        .expect("reopen stable dir");
        assert_eq!(reopened.get().debrid[0].api_key, "tb-updated-9999");
    }

    #[test]
    fn sync_persists_deletion_intent_both_directions_across_unrelated_saves() {
        let dir_a = tempfile::tempdir().expect("peer a dir");
        let dir_b = tempfile::tempdir().expect("peer b dir");
        let dir_fresh = tempfile::tempdir().expect("fresh peer dir");
        let peer_a = ExternalStore::open(dir_a.path());
        let peer_b = ExternalStore::open(dir_b.path());
        let fresh = ExternalStore::open(dir_fresh.path());

        // Peer A saves TorBox + indexer, exports, and Peer B imports.
        peer_a
            .update(&json!({
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-secret-a" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://ix.test",
                    "apiKey": "ix-secret-a"
                }],
                "updatedAt": 1000
            }))
            .expect("seed peer a");
        assert!(!peer_a.get().debrid_cleared);
        assert!(!peer_a.get().indexers_cleared);

        let snap_1 = serde_json::to_value(peer_a.export_for_sync()).expect("serialize snap 1");
        assert_eq!(snap_1["debridCleared"], json!(false));
        assert_eq!(snap_1["indexersCleared"], json!(false));
        assert!(peer_b.import_from_sync(&snap_1));
        assert_eq!(peer_b.get().debrid[0].api_key, "tb-secret-a");
        assert_eq!(peer_b.get().indexers[0].api_key, "ix-secret-a");

        // Fresh peer (never configured providers) saves an unrelated ranking toggle and exports.
        fresh
            .update(&json!({
                "ranking": { "maxResolution": "1080p" },
                "updatedAt": 1500
            }))
            .expect("fresh ranking save");
        let fresh_snap = serde_json::to_value(fresh.export_for_sync()).expect("fresh snap");
        assert_eq!(fresh_snap["debridCleared"], json!(false));
        assert_eq!(fresh_snap["indexersCleared"], json!(false));
        assert!(peer_a.import_from_sync(&fresh_snap));
        assert_eq!(peer_a.get().ranking.max_resolution, "1080p");
        assert_eq!(peer_a.get().debrid[0].api_key, "tb-secret-a");
        assert_eq!(peer_a.get().indexers[0].api_key, "ix-secret-a");

        // Peer A deletes its last debrid provider, then saves an unrelated torrent/ranking change.
        peer_a
            .update(&json!({ "debrid": [], "updatedAt": 2000 }))
            .expect("delete last debrid");
        assert!(peer_a.get().debrid.is_empty());
        assert!(peer_a.get().debrid_cleared);
        assert!(!peer_a.get().indexers_cleared);

        peer_a
            .update(&json!({
                "ranking": { "preferRemux": true },
                "torrent": { "dhtEnabled": false },
                "updatedAt": 2500
            }))
            .expect("unrelated save after clear");
        assert!(peer_a.get().debrid_cleared);
        assert!(!peer_a.get().indexers_cleared);

        // Persisted on disk across reopen.
        let peer_a_reopened = ExternalStore::open(dir_a.path());
        assert!(peer_a_reopened.get().debrid.is_empty());
        assert!(peer_a_reopened.get().debrid_cleared);

        // Direction A -> B: real export/import clears debrid on Peer B and preserves indexers.
        let snap_clear_debrid =
            serde_json::to_value(peer_a_reopened.export_for_sync()).expect("export clear debrid");
        assert_eq!(snap_clear_debrid["debridCleared"], json!(true));
        assert_eq!(snap_clear_debrid["indexersCleared"], json!(false));
        assert!(peer_b.import_from_sync(&snap_clear_debrid));
        assert!(peer_b.get().debrid.is_empty());
        assert!(peer_b.get().debrid_cleared);
        assert_eq!(peer_b.get().indexers[0].api_key, "ix-secret-a");
        assert!(peer_b.get().ranking.prefer_remux);
        assert!(!peer_b.get().torrent.dht_enabled);

        // Direction B -> A: Peer B deletes its last indexer, saves unrelated toggle, exports to A.
        peer_b
            .update(&json!({ "indexers": [], "updatedAt": 3000 }))
            .expect("delete last indexer");
        peer_b
            .update(&json!({ "allowExternalOverClearnet": true, "updatedAt": 3500 }))
            .expect("unrelated save on b");
        let snap_clear_indexers =
            serde_json::to_value(peer_b.export_for_sync()).expect("export clear indexers");
        assert_eq!(snap_clear_indexers["debridCleared"], json!(true));
        assert_eq!(snap_clear_indexers["indexersCleared"], json!(true));
        assert!(peer_a_reopened.import_from_sync(&snap_clear_indexers));
        assert!(peer_a_reopened.get().debrid.is_empty());
        assert!(peer_a_reopened.get().debrid_cleared);
        assert!(peer_a_reopened.get().indexers.is_empty());
        assert!(peer_a_reopened.get().indexers_cleared);
        assert!(peer_a_reopened.get().allow_external_over_clearnet);

        // Re-adding a provider resets its cleared flag and syncs back cleanly.
        peer_b
            .update(&json!({
                "debrid": [{ "id": "rd1", "type": "realdebrid", "apiKey": "rd-new-key" }],
                "updatedAt": 4000
            }))
            .expect("re-add debrid");
        assert!(!peer_b.get().debrid_cleared);
        let snap_readd = serde_json::to_value(peer_b.export_for_sync()).expect("export re-add");
        assert_eq!(snap_readd["debridCleared"], json!(false));
        assert!(peer_a_reopened.import_from_sync(&snap_readd));
        assert_eq!(peer_a_reopened.get().debrid[0].api_key, "rd-new-key");
        assert!(!peer_a_reopened.get().debrid_cleared);
        assert!(peer_a_reopened.get().indexers.is_empty());
        assert!(peer_a_reopened.get().indexers_cleared);
    }

    /// The app's test/fixtures/external-sync-record.json; `fixtures/gen/check.mjs` compares the two.
    fn sync_fixture() -> Value {
        serde_json::from_str(include_str!("../../fixtures/external-sync-record.json"))
            .expect("sync fixture")
    }

    fn exported(store: &ExternalStore) -> Value {
        serde_json::to_value(store.export_for_sync()).expect("export")
    }

    #[test]
    fn sync_keeps_settings_that_the_other_device_never_had() {
        let fixture = sync_fixture();
        for case in fixture["cases"].as_array().expect("cases") {
            let name = case["name"].as_str().expect("name");
            let record = &fixture["records"][case["record"].as_str().expect("record")];
            let dir = tempfile::tempdir().expect("tempdir");
            let store = ExternalStore::open(dir.path());
            store.update(&fixture["local"]).expect("local settings");
            assert!(store.import_from_sync(record), "{name}");
            let saved = exported(&ExternalStore::open(dir.path()));
            for (pointer, want) in case["expect"].as_object().expect("expect") {
                assert_eq!(saved.pointer(pointer), Some(want), "{name}: {pointer}");
            }
        }
    }

    #[test]
    fn sync_empties_a_setting_that_a_person_emptied_elsewhere() {
        let fixture = sync_fixture();
        let dir_a = tempfile::tempdir().expect("device a");
        let dir_b = tempfile::tempdir().expect("device b");
        let a = ExternalStore::open(dir_a.path());
        let b = ExternalStore::open(dir_b.path());
        a.update(&fixture["local"]).expect("local settings");
        assert!(b.import_from_sync(&exported(&a)));
        b.update(&fixture["clear"]).expect("clear settings");
        // The mark survives a restart and an unrelated save.
        let reopened = ExternalStore::open(dir_b.path());
        reopened
            .update(&json!({ "shareMagnetIndex": false, "updatedAt": 2100 }))
            .expect("unrelated save");
        let record = exported(&reopened);
        assert_eq!(record.get("clearedFields"), Some(&fixture["clearedFields"]));

        assert!(a.import_from_sync(&record));
        let got = exported(&a);
        assert_eq!(got.get("clearedFields"), Some(&fixture["clearedFields"]));
        for field in fixture["clearedFields"].as_array().expect("fields") {
            let field = field.as_str().expect("field name");
            let value = got.pointer(&format!("/{}", field.replace('.', "/")));
            assert!(
                value == Some(&json!("")) || value == Some(&json!([])),
                "{field}"
            );
        }

        // Filling a setting again removes its mark.
        a.update(&json!({ "tmdbApiKey": "tmdb-again", "updatedAt": 3000 }))
            .expect("fill again");
        let marks = exported(&a)["clearedFields"].clone();
        assert!(
            !marks
                .as_array()
                .expect("marks")
                .contains(&json!("tmdbApiKey"))
        );
    }

    #[test]
    fn late_legacy_discovery_empty_precedence_and_write_failure_handling() {
        let stable_dir = tempfile::tempdir().expect("stable dir");
        let empty_legacy_dir = tempfile::tempdir().expect("empty legacy dir");
        let populated_legacy_dir = tempfile::tempdir().expect("populated legacy dir");

        // 0-byte destination file must be treated as uninitialized.
        let target_file = stable_dir.path().join("external-providers.json");
        fs::write(&target_file, b"").expect("create 0-byte target");

        // Valid-but-empty first legacy candidate must NOT mask a later populated candidate.
        ExternalStore::open(empty_legacy_dir.path())
            .update(&json!({ "ranking": { "maxResolution": "720p" }, "updatedAt": 1000 }))
            .expect("seed empty legacy candidate");
        ExternalStore::open(populated_legacy_dir.path())
            .update(&json!({
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-usb-secret" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://usb.indexer.test",
                    "apiKey": "ix-usb-secret"
                }],
                "updatedAt": 2000
            }))
            .expect("seed populated legacy candidate");

        let migrated = ExternalStore::open_with_migration(
            stable_dir.path(),
            &[
                empty_legacy_dir.path().to_path_buf(),
                populated_legacy_dir.path().to_path_buf(),
            ],
        )
        .expect("migrate across empty first candidate and 0-byte destination");
        assert_eq!(migrated.get().debrid[0].api_key, "tb-usb-secret");
        assert_eq!(migrated.get().indexers[0].api_key, "ix-usb-secret");
        // Legacy source file remains intact.
        assert!(
            populated_legacy_dir
                .path()
                .join("external-providers.json")
                .exists()
        );

        // Late USB remount after a ranking save recovers only un-cleared empty lists,
        // and NEVER resurrects an explicitly cleared list.
        let late_stable = tempfile::tempdir().expect("late stable dir");
        let usb_dir = tempfile::tempdir().expect("usb mount dir");
        let late_store =
            ExternalStore::open_with_migration(late_stable.path(), &[usb_dir.path().to_path_buf()])
                .expect("open before usb mount");
        late_store
            .update(&json!({
                "ranking": { "maxResolution": "1080p" },
                "debrid": [],
                "updatedAt": 3000
            }))
            .expect("save ranking and explicit debrid clear before usb remount");
        assert!(late_store.get().debrid_cleared);
        assert!(!late_store.get().indexers_cleared);

        // USB mounts later with both debrid and indexers.
        ExternalStore::open(usb_dir.path())
            .update(&json!({
                "debrid": [{ "id": "tb2", "type": "torbox", "apiKey": "tb-old-usb" }],
                "indexers": [{
                    "id": "ix2",
                    "type": "torznab",
                    "url": "https://late.indexer.test",
                    "apiKey": "ix-late-usb"
                }],
                "updatedAt": 1500
            }))
            .expect("populate late usb");

        assert!(
            late_store
                .recover_legacy_storage(&[])
                .expect("retry pending migration")
        );
        let after_late = late_store.get();
        // Ranking preserved, indexers recovered, explicitly cleared debrid NOT resurrected.
        assert_eq!(after_late.ranking.max_resolution, "1080p");
        assert!(after_late.debrid.is_empty());
        assert!(after_late.debrid_cleared);
        assert_eq!(after_late.indexers.len(), 1);
        assert_eq!(after_late.indexers[0].api_key, "ix-late-usb");
        assert!(usb_dir.path().join("external-providers.json").exists());

        // Destination write failure is surfaced as Err and keeps legacy source intact.
        let blocker_root = tempfile::tempdir().expect("blocker root");
        let unwritable_storage = blocker_root.path().join("file-not-dir");
        fs::write(&unwritable_storage, b"blocker").expect("create blocking file");
        let err = ExternalStore::open_with_migration(
            &unwritable_storage,
            &[populated_legacy_dir.path().to_path_buf()],
        )
        .err()
        .expect("destination write failure must be surfaced");
        assert_eq!(err.status, 500);
        assert!(
            populated_legacy_dir
                .path()
                .join("external-providers.json")
                .exists()
        );
    }

    #[test]
    fn import_from_sync_preserves_local_providers_against_empty_remote_lists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());
        store
            .update(&json!({
                "allowExternalOverClearnet": false,
                "tmdbApiKey": "tmdb-old",
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-secret-key" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://indexer.test",
                    "apiKey": "ix-secret-key"
                }],
                "updatedAt": 1000
            }))
            .expect("seed local providers");

        // Newer sync payload from a fresh device has empty debrid/indexers without deletion markers.
        assert!(store.import_from_sync(&json!({
            "allowExternalOverClearnet": true,
            "tmdbApiKey": "tmdb-new",
            "debrid": [],
            "indexers": [],
            "ranking": { "maxResolution": "1080p", "preferRemux": true },
            "updatedAt": 2000
        })));
        let after = store.get();
        assert!(after.allow_external_over_clearnet);
        assert_eq!(after.tmdb_api_key, "tmdb-new");
        assert_eq!(after.ranking.max_resolution, "1080p");
        assert!(after.ranking.prefer_remux);
        assert_eq!(after.updated_at, 2000);
        assert_eq!(after.debrid.len(), 1);
        assert_eq!(after.debrid[0].api_key, "tb-secret-key");
        assert_eq!(after.indexers.len(), 1);
        assert_eq!(after.indexers[0].api_key, "ix-secret-key");

        // Reopening from disk confirms preserved providers were persisted.
        let reopened = ExternalStore::open(dir.path());
        assert_eq!(reopened.get().debrid[0].api_key, "tb-secret-key");
        assert_eq!(reopened.get().indexers[0].api_key, "ix-secret-key");
        assert_eq!(reopened.get().tmdb_api_key, "tmdb-new");

        // Explicit deletion markers allow clearing debrid and indexers.
        assert!(store.import_from_sync(&json!({
            "debrid": [],
            "indexers": [],
            "clearDebrid": true,
            "clearIndexers": true,
            "updatedAt": 3000
        })));
        assert!(store.get().debrid.is_empty());
        assert!(store.get().indexers.is_empty());
    }

    #[test]
    fn import_from_sync_requires_strictly_newer_timestamp_for_destructive_clear() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ExternalStore::open(dir.path());
        store
            .update(&json!({
                "allowExternalOverClearnet": false,
                "debrid": [{ "id": "tb1", "type": "torbox", "apiKey": "tb-keep-secret" }],
                "indexers": [{
                    "id": "ix1",
                    "type": "torznab",
                    "url": "https://ix.keep.test",
                    "apiKey": "ix-keep-secret"
                }],
                "updatedAt": 1000
            }))
            .expect("seed local providers");

        // Zero or missing updatedAt must NEVER clear populated lists or persist clear markers.
        assert!(!store.import_from_sync(&json!({
            "debrid": [],
            "indexers": [],
            "debridCleared": true,
            "indexersCleared": true,
            "updatedAt": 0
        })));
        assert!(!store.import_from_sync(&json!({
            "debrid": [],
            "indexers": [],
            "debridCleared": true,
            "indexersCleared": true
        })));
        assert_eq!(store.get().debrid.len(), 1);
        assert_eq!(store.get().debrid[0].api_key, "tb-keep-secret");
        assert!(!store.get().debrid_cleared);
        assert_eq!(store.get().indexers.len(), 1);
        assert_eq!(store.get().indexers[0].api_key, "ix-keep-secret");
        assert!(!store.get().indexers_cleared);
        assert_eq!(store.get().updated_at, 1000);

        // Equal or older timestamp with explicit clear is also rejected.
        assert!(!store.import_from_sync(&json!({
            "debrid": [],
            "debridCleared": true,
            "updatedAt": 1000
        })));
        assert!(!store.import_from_sync(&json!({
            "debrid": [],
            "debridCleared": true,
            "updatedAt": 999
        })));
        assert_eq!(store.get().debrid.len(), 1);
        assert!(!store.get().debrid_cleared);

        // Non-destructive legacy payload with updatedAt: 0 may still update non-destructive fields
        // without applying the destructive clear or advancing updated_at.
        assert!(store.import_from_sync(&json!({
            "allowExternalOverClearnet": true,
            "debrid": [],
            "debridCleared": true,
            "updatedAt": 0
        })));
        assert!(store.get().allow_external_over_clearnet);
        assert_eq!(store.get().debrid.len(), 1);
        assert_eq!(store.get().debrid[0].api_key, "tb-keep-secret");
        assert!(!store.get().debrid_cleared);
        assert_eq!(store.get().updated_at, 1000);

        // Even on an empty store, updatedAt: 0 must NOT persist incoming clear markers.
        let empty_dir = tempfile::tempdir().expect("empty dir");
        let empty_store = ExternalStore::open(empty_dir.path());
        assert!(!empty_store.import_from_sync(&json!({
            "debrid": [],
            "indexers": [],
            "debridCleared": true,
            "indexersCleared": true,
            "updatedAt": 0
        })));
        assert!(!empty_store.get().debrid_cleared);
        assert!(!empty_store.get().indexers_cleared);

        // Strictly newer valid timestamp (> 0 and > local_at) DOES apply the clear.
        assert!(store.import_from_sync(&json!({
            "debrid": [],
            "indexers": [],
            "debridCleared": true,
            "indexersCleared": true,
            "updatedAt": 1001
        })));
        assert!(store.get().debrid.is_empty());
        assert!(store.get().debrid_cleared);
        assert!(store.get().indexers.is_empty());
        assert!(store.get().indexers_cleared);
        assert_eq!(store.get().updated_at, 1001);
    }

    #[test]
    fn write_atomic_0600_persists_cleanly_and_ignores_non_posix_chmod_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("nested").join("external-providers.json");

        write_atomic_0600(
            &file,
            "{\"debrid\":[{\"type\":\"torbox\",\"apiKey\":\"k1\"}]}\n",
        )
        .expect("initial atomic write");
        write_atomic_0600(
            &file,
            "{\"debrid\":[{\"type\":\"torbox\",\"apiKey\":\"k2\"}]}\n",
        )
        .expect("overwrite atomic write");
        let text = fs::read_to_string(&file).expect("read written file");
        assert!(text.contains("\"k2\""));
        assert!(!text.contains("\"k1\""));

        // No leftover `.tmp.*` files remain after atomic rename.
        let leftovers: Vec<_> = fs::read_dir(file.parent().expect("parent"))
            .expect("read_dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty());

        #[cfg(unix)]
        {
            assert!(
                ignore_non_posix_chmod_error(Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "EPERM on FUSE/FAT"
                )))
                .is_ok()
            );
            assert!(
                ignore_non_posix_chmod_error(Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "ENOSYS on non-POSIX fs"
                )))
                .is_ok()
            );
            assert_eq!(
                ignore_non_posix_chmod_error(Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "other io error"
                )))
                .expect_err("non-chmod error must propagate")
                .kind(),
                std::io::ErrorKind::InvalidInput
            );
        }
    }

    #[test]
    fn corrupt_state_is_quarantined_and_preserved_rather_than_overwritten_with_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("external-providers.json");
        let corrupt_content = " { invalid : json , ";
        fs::write(&file, corrupt_content).expect("write corrupt");

        let state = inspect_config_file(&file);
        assert!(
            matches!(state, ConfigFileState::Corrupt),
            "corrupt JSON must be detected"
        );

        assert!(
            !file.exists(),
            "corrupt file must be removed by quarantine (not overwritten with defaults)"
        );

        let has_quarantine = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().contains("corrupt"));
        assert!(
            has_quarantine,
            "quarantine backup .corrupt-* must exist with original content"
        );

        let backups: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains("corrupt"))
            .map(|e| e.path())
            .collect();
        let backup_content = fs::read_to_string(&backups[0]).expect("read backup");
        assert_eq!(
            backup_content, corrupt_content,
            "original corrupt content preserved in backup; no silent default written"
        );
    }

    #[test]
    fn corrupt_load_quarantines_exact_bytes_and_blocks_repeat_and_fresh_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        let corrupt: &[u8] = b"{ not json ";
        fs::write(&file, corrupt).expect("write corrupt");

        let parse = |bytes: &[u8]| -> Result<Value, String> {
            serde_json::from_slice(bytes).map_err(|err| err.to_string())
        };

        let first = load_json_state(&file, || Value::Null, parse).expect_err("corrupt load");
        match &first {
            StateReadError::Corrupt {
                backup: Some(backup),
                ..
            } => assert_eq!(fs::read(backup).expect("read backup"), corrupt),
            other => unreachable!("expected corrupt with backup, got {other:?}"),
        }
        assert!(!file.exists(), "corrupt file must be moved aside");

        // A repeat read and a fresh read (no in-memory block, only the on-disk backup) both fail.
        let second = load_json_state(&file, || Value::Null, parse).expect_err("repeat read");
        assert!(matches!(second, StateReadError::Quarantined { .. }));
        unblock_path(&file);
        let third = load_json_state(&file, || Value::Null, parse).expect_err("fresh read");
        assert!(matches!(third, StateReadError::Quarantined { .. }));
    }

    #[test]
    fn write_is_blocked_after_corrupt_load_until_recovery() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        fs::write(&file, b"not json").expect("write corrupt");
        let parse = |bytes: &[u8]| -> Result<Value, String> {
            serde_json::from_slice(bytes).map_err(|err| err.to_string())
        };
        let _ = load_json_state(&file, || Value::Null, parse).expect_err("corrupt load");

        // A subsequent real mutation refuses instead of overwriting the quarantined bytes.
        let write = write_json_state(&file, b"{\"ok\":true}\n").expect_err("blocked write");
        assert!(matches!(write, StateReadError::Quarantined { .. }));

        // Recovery: remove the backup and clear the block, then a write lands with exact bytes.
        let backup = find_quarantine_backup(&file)
            .expect("backup")
            .expect("some backup");
        fs::remove_file(backup).expect("remove backup");
        unblock_path(&file);
        write_json_state(&file, b"{\"ok\":true}\n").expect("recovered write");
        assert_eq!(fs::read(&file).expect("read live"), b"{\"ok\":true}\n");
    }

    #[test]
    fn genuinely_missing_path_writes_and_reads_back_exactly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        let parse = |bytes: &[u8]| -> Result<Value, String> {
            serde_json::from_slice(bytes).map_err(|err| err.to_string())
        };

        let default = load_json_state(&file, || json!({ "default": true }), parse)
            .expect("missing load returns default");
        assert_eq!(default, json!({ "default": true }));

        write_json_state(&file, b"{\"a\":1}\n").expect("first write");
        assert_eq!(fs::read(&file).expect("read live"), b"{\"a\":1}\n");
        let again = load_json_state(&file, || Value::Null, parse).expect("reload written file");
        assert_eq!(again, json!({ "a": 1 }));
    }

    #[test]
    fn concurrent_replacement_is_not_moved_and_read_bytes_are_preserved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        let original: &[u8] = b"{ corrupt ";
        fs::write(&file, original).expect("write corrupt");

        let StateRead::Loaded { bytes, identity } = read_state_bytes(&file).expect("read bytes")
        else {
            unreachable!("expected a loaded file");
        };

        // A concurrent process installs a replacement (a distinct inode) after our read.
        let replacement: &[u8] = b"{\"replacement\":true}\n";
        let staged = dir.path().join("replacement.tmp");
        fs::write(&staged, replacement).expect("write replacement");
        fs::rename(&staged, &file).expect("install replacement");

        let backup = quarantine_state_file(&file, &identity, &bytes)
            .expect("quarantine")
            .expect("a backup");
        assert_eq!(
            fs::read(&file).expect("read live"),
            replacement,
            "the concurrent replacement must stay in place"
        );
        assert_eq!(
            fs::read(&backup).expect("read backup"),
            original,
            "the bytes that failed validation are preserved"
        );
    }

    #[test]
    fn patch_and_sync_refuse_late_corruption_until_a_valid_reload() {
        for sync_first in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let store = ExternalStore::open(dir.path());
            let file = store.file_path();
            let patch = json!({"ranking":{"maxResolution":"720p"},"updatedAt":100});
            store.update(&patch).expect("initial write");
            let original = fs::read(file).expect("saved config");
            let next = json!({"ranking":{"maxResolution":"1080p"},"updatedAt":200});
            fs::write(file, b"[]").expect("corrupt after open");
            if sync_first {
                assert!(!store.import_from_sync(&next));
            } else {
                assert_eq!(store.update(&next).expect_err("corrupt patch").status, 500);
            }
            assert_eq!(store.get().ranking.max_resolution, "720p");
            assert!(!file.exists());
            let backup = find_quarantine_backup(file).expect("scan").expect("backup");
            unblock_path(file);
            let fresh = ExternalStore::open(dir.path());
            assert!(fresh.update(&next).is_err());
            assert!(!fresh.import_from_sync(&next));
            assert!(!file.exists());
            assert_eq!(fs::read(&backup).expect("backup bytes"), b"[]");
            fs::write(file, &original).expect("repair");
            let recovered = ExternalStore::open(dir.path());
            assert!(recovered.import_from_sync(&next));
            assert_eq!(
                ExternalStore::open(dir.path()).get().ranking.max_resolution,
                "1080p"
            );
            assert_eq!(fs::read(backup).expect("retained backup"), b"[]");
        }
    }

    #[test]
    fn in_place_repair_and_competing_publication_preserve_each_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        fs::write(&file, b"bad").expect("original");
        let StateRead::Loaded { bytes, identity } = read_state_bytes(&file).expect("read") else {
            unreachable!("expected live file")
        };
        fs::write(&file, b"{}").expect("repair in place");
        let backup = quarantine_state_file(&file, &identity, &bytes)
            .expect("preserve")
            .expect("backup");
        assert_eq!(fs::read(backup).expect("original"), b"bad");
        assert_eq!(fs::read(&file).expect("live"), b"{}");

        let staged = dir.path().join("staged");
        fs::write(&staged, b"first").expect("first replacement");
        let existing = write_unique_backup(&file, 42, b"previous").expect("collision");
        restore_staged_to_live(&staged, &file, 42).expect("competing writers");
        assert_eq!(fs::read(&file).expect("newest live"), b"{}");
        assert_eq!(fs::read(existing).expect("existing backup"), b"previous");
        assert_eq!(
            fs::read(dir.path().join("state.json.corrupt-42-1")).expect("displaced"),
            b"first"
        );
    }

    #[test]
    fn backup_inspection_failure_fails_closed() {
        // A path whose parent is a regular file cannot be scanned for backups: fail closed, never
        // "no backup" (which would let a write recreate a live file beside an unresolved backup).
        let dir = tempfile::tempdir().expect("tempdir");
        let blocker = dir.path().join("parent");
        fs::write(&blocker, b"i am a file").expect("write blocker");
        let file = blocker.join("state.json");
        let err = find_quarantine_backup(&file).expect_err("read dir must fail closed");
        assert!(matches!(err, StateReadError::Unreadable { .. }));
    }

    #[test]
    fn read_state_distinguishes_unreadable_from_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("state.json");
        fs::write(&file, b"{}").expect("write file");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).expect("chmod");
            if fs::File::open(&file).is_err() {
                match read_state_bytes(&file).expect_err("unreadable") {
                    StateReadError::Unreadable { .. } => {}
                    other => unreachable!("expected unreadable, got {other:?}"),
                }
                assert!(
                    file.exists(),
                    "an unreadable file is kept in place, never moved aside"
                );
                // Restore so tempdir cleanup can proceed.
                fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).expect("restore");
            }
        }
        let missing = dir.path().join("absent.json");
        assert!(matches!(
            read_state_bytes(&missing).expect("missing"),
            StateRead::Missing
        ));
    }
}
