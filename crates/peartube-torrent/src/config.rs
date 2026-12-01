use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub const MIN_CACHE_MAX_MB: u32 = 64;
pub const MAX_CACHE_MAX_MB: u32 = 32_768;
pub const MIN_CONNECTIONS: u16 = 8;
pub const MAX_CONNECTIONS: u16 = 256;
pub const DEFAULT_PREWARM_BYTES: u64 = 2 * 1024 * 1024;
pub const DEFAULT_REQUEST_WINDOW: usize = 64;
pub const MIN_UPLOAD_BPS: u32 = 16_384;

pub fn default_cache_max_mb() -> u32 {
    if cfg!(any(target_os = "android", target_os = "ios")) {
        512
    } else {
        2048
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TorrentEngineConfig {
    pub storage_dir: PathBuf,
    pub enabled: bool,
    pub cache_max_mb: u32,
    /// Optional exact byte-level ceiling override (used by tests to verify LRU eviction
    /// without needing 64+ MiB disk fixtures).
    pub cache_max_bytes_override: Option<u64>,
    pub max_connections: u16,
    pub seeding_enabled: bool,
    pub max_upload_kbps: u32,
    pub seed_ratio_limit: f64,
    pub dht_enabled: bool,
    pub lsd_enabled: bool,
    pub trackers_enabled: bool,
    pub listen_port: Option<u16>,
    pub prewarm_bytes: u64,
    pub request_window: usize,
    pub enable_http_server: bool,
}

impl Default for TorrentEngineConfig {
    fn default() -> Self {
        Self {
            storage_dir: PathBuf::from("./torrent-cache"),
            enabled: true,
            cache_max_mb: default_cache_max_mb(),
            cache_max_bytes_override: None,
            max_connections: 64,
            seeding_enabled: false,
            max_upload_kbps: 0,
            seed_ratio_limit: 1.0,
            dht_enabled: true,
            lsd_enabled: true,
            trackers_enabled: true,
            listen_port: Some(0),
            prewarm_bytes: DEFAULT_PREWARM_BYTES,
            request_window: DEFAULT_REQUEST_WINDOW,
            enable_http_server: false,
        }
    }
}

impl TorrentEngineConfig {
    pub fn normalized(&self) -> Self {
        let mut out = self.clone();
        out.cache_max_mb = out.cache_max_mb.clamp(MIN_CACHE_MAX_MB, MAX_CACHE_MAX_MB);
        out.max_connections = out.max_connections.clamp(MIN_CONNECTIONS, MAX_CONNECTIONS);
        if !out.seed_ratio_limit.is_finite() || out.seed_ratio_limit < 0.0 {
            out.seed_ratio_limit = 1.0;
        } else {
            out.seed_ratio_limit = out.seed_ratio_limit.min(100.0);
        }
        out.request_window = out.request_window.max(16);
        out
    }

    pub fn effective_cache_max_bytes(&self) -> u64 {
        if let Some(override_bytes) = self.cache_max_bytes_override {
            return override_bytes.max(16_384);
        }
        u64::from(self.cache_max_mb.clamp(MIN_CACHE_MAX_MB, MAX_CACHE_MAX_MB)) * 1024 * 1024
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentEngineStatus {
    pub available: bool,
    pub enabled: bool,
    pub mode: String,
    pub active_torrents: usize,
    pub cache_bytes: u64,
    pub cache_max_bytes: u64,
    pub seeding_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ResolveOpts {
    pub file_idx: Option<usize>,
    pub title: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub initial_peers: Vec<SocketAddr>,
    pub timeout_ms: u64,
}

impl Default for ResolveOpts {
    fn default() -> Self {
        Self {
            file_idx: None,
            title: String::new(),
            season: None,
            episode: None,
            initial_peers: Vec::new(),
            timeout_ms: 15_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedTorrentSession {
    pub session_id: String,
    pub info_hash: String,
    pub file_idx: usize,
    pub filename: String,
    pub size_bytes: u64,
    pub mime_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_url: Option<String>,
}
