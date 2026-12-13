//! Pluggable direct P2P BitTorrent magnet fallback adapter (`src/external/torrent.js`).
//!
//! Supports an optional configured HTTP BitTorrent streamer (TorrServer / local sidecar)
//! or an injected native engine hook (`NativeTorrentResolver`), reporting runtime availability
//! cleanly when neither is present.

use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use hyper::Method;
use peartube_torrent::{ResolveOpts, TorrentEngine, TorrentEngineConfig};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::AsyncRead;

use crate::protocol::encode_uri_component;

use super::http_client::{HttpFetchOptions, RequestBody, http_fetch, http_json};
use super::release_parser::{Candidate, build_magnet};
use super::store::TorrentConfig;
use super::{ExternalError, TestResult, lock};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentStatus {
    pub available: bool,
    pub mode: String,
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine_url: Option<String>,
    pub active_torrents: usize,
    pub cache_bytes: u64,
    pub cache_max_bytes: u64,
    pub seeding_enabled: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TorrentEngineStats {
    pub active_torrents: usize,
    pub cache_bytes: u64,
    pub cache_max_bytes: u64,
    pub seeding_enabled: bool,
}

#[derive(Debug, Clone, Default)]
pub struct TorrentResolveOptions {
    pub file_idx: Option<usize>,
    pub title: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTorrent {
    pub url: String,
    pub session_id: Option<String>,
    pub filename: String,
    pub size_bytes: u64,
    pub provider: String,
}

pub trait NativeTorrentResolver: Send + Sync {
    fn resolve_magnet<'a>(
        &'a self,
        magnet: &'a str,
        opts: TorrentResolveOptions,
    ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>>;

    fn open_range_stream<'a>(
        &'a self,
        _session_id: &'a str,
        _start: u64,
        _end_inclusive: u64,
    ) -> BoxFuture<'a, Result<Box<dyn AsyncRead + Send + Unpin>, ExternalError>> {
        Box::pin(async {
            Err(ExternalError::not_implemented(
                "Range streaming is unavailable on this torrent resolver",
            ))
        })
    }

    fn stats(&self) -> TorrentEngineStats {
        TorrentEngineStats::default()
    }

    fn update_config<'a>(
        &'a self,
        _cfg: &'a TorrentConfig,
        _private_routing: bool,
    ) -> BoxFuture<'a, Result<(), ExternalError>> {
        Box::pin(async { Ok(()) })
    }

    fn release_session<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Reclaims idle on-disk torrent cache files when no torrent sessions are active.
    fn clear_cache(&self) -> BoxFuture<'_, u64> {
        Box::pin(async { 0 })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

pub struct EmbeddedTorrentResolver {
    engine: Arc<TorrentEngine>,
    base_cfg: Mutex<TorrentEngineConfig>,
    desired_lsd_enabled: bool,
}

impl EmbeddedTorrentResolver {
    pub fn new(engine: Arc<TorrentEngine>, base_cfg: TorrentEngineConfig) -> Self {
        let desired_lsd_enabled = base_cfg.lsd_enabled;
        Self {
            engine,
            base_cfg: Mutex::new(base_cfg),
            desired_lsd_enabled,
        }
    }

    pub fn with_lsd_preference(
        engine: Arc<TorrentEngine>,
        base_cfg: TorrentEngineConfig,
        desired_lsd_enabled: bool,
    ) -> Self {
        Self {
            engine,
            base_cfg: Mutex::new(base_cfg),
            desired_lsd_enabled,
        }
    }

    pub fn engine(&self) -> &Arc<TorrentEngine> {
        &self.engine
    }
}

/// Lazy wrapper around `TorrentEngine` that keeps BitTorrent Mainline DHT, UDP `:6771`
/// Local Service Discovery, and listen sockets completely stopped until the first magnet
/// is actually resolved, and tears them back down once all sessions end (unless seeding).
pub struct LazyEmbeddedTorrentResolver {
    engine: Mutex<Option<Arc<TorrentEngine>>>,
    lifecycle_gate: tokio::sync::Mutex<()>,
    base_cfg: Mutex<TorrentEngineConfig>,
    desired_lsd_enabled: bool,
}

impl LazyEmbeddedTorrentResolver {
    pub fn with_lsd_preference(base_cfg: TorrentEngineConfig, desired_lsd_enabled: bool) -> Self {
        Self {
            engine: Mutex::new(None),
            lifecycle_gate: tokio::sync::Mutex::new(()),
            base_cfg: Mutex::new(base_cfg),
            desired_lsd_enabled,
        }
    }

    pub fn is_started(&self) -> bool {
        lock(&self.engine).is_some()
    }

    async fn ensure_engine(&self) -> Result<Arc<TorrentEngine>, ExternalError> {
        if let Some(eng) = lock(&self.engine).clone() {
            return Ok(eng);
        }
        let _guard = self.lifecycle_gate.lock().await;
        if let Some(eng) = lock(&self.engine).clone() {
            return Ok(eng);
        }
        let cfg = lock(&self.base_cfg).clone();
        let eng = TorrentEngine::new(cfg).await.map_err(|e| {
            ExternalError::bad_gateway(format!("open embedded torrent engine: {e}"))
        })?;
        *lock(&self.engine) = Some(Arc::clone(&eng));
        Ok(eng)
    }

    async fn stop_if_idle(&self) {
        let _guard = self.lifecycle_gate.lock().await;
        let maybe_stop = {
            let mut slot = lock(&self.engine);
            let should_stop = slot.as_ref().is_some_and(|eng| {
                let st = eng.status();
                st.active_torrents == 0 && !st.seeding_enabled
            });
            if should_stop { slot.take() } else { None }
        };
        if let Some(eng) = maybe_stop {
            eng.shutdown().await;
        }
    }
}

impl NativeTorrentResolver for LazyEmbeddedTorrentResolver {
    fn resolve_magnet<'a>(
        &'a self,
        magnet: &'a str,
        opts: TorrentResolveOptions,
    ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>> {
        Box::pin(async move {
            let eng = self.ensure_engine().await?;
            let enriched = ensure_magnet_trackers(magnet);
            let resolved = eng
                .resolve_magnet(
                    &enriched,
                    ResolveOpts {
                        file_idx: opts.file_idx,
                        title: opts.title,
                        season: opts.season,
                        episode: opts.episode,
                        timeout_ms: 30_000,
                        ..ResolveOpts::default()
                    },
                )
                .await
                .map_err(|e| {
                    ExternalError::bad_gateway(format!("BitTorrent resolve failed: {e}"))
                })?;
            Ok(ResolvedTorrent {
                url: resolved.http_url.unwrap_or_default(),
                session_id: Some(resolved.session_id),
                filename: resolved.filename,
                size_bytes: resolved.size_bytes,
                provider: "bittorrent".to_owned(),
            })
        })
    }

    fn open_range_stream<'a>(
        &'a self,
        session_id: &'a str,
        start: u64,
        end_inclusive: u64,
    ) -> BoxFuture<'a, Result<Box<dyn AsyncRead + Send + Unpin>, ExternalError>> {
        Box::pin(async move {
            let eng = lock(&self.engine).clone().ok_or_else(|| {
                ExternalError::bad_gateway("BitTorrent session is no longer active")
            })?;
            let reader = eng
                .open_range_stream(session_id, start, end_inclusive)
                .await
                .map_err(|e| {
                    ExternalError::bad_gateway(format!("BitTorrent stream failed: {e}"))
                })?;
            Ok(Box::new(reader) as Box<dyn AsyncRead + Send + Unpin>)
        })
    }

    fn stats(&self) -> TorrentEngineStats {
        if let Some(eng) = lock(&self.engine).clone() {
            let st = eng.status();
            return TorrentEngineStats {
                active_torrents: st.active_torrents,
                cache_bytes: st.cache_bytes,
                cache_max_bytes: st.cache_max_bytes,
                seeding_enabled: st.seeding_enabled,
            };
        }
        let cfg = lock(&self.base_cfg);
        TorrentEngineStats {
            active_torrents: 0,
            cache_bytes: 0,
            cache_max_bytes: u64::from(cfg.cache_max_mb).saturating_mul(1024 * 1024),
            seeding_enabled: cfg.seeding_enabled,
        }
    }

    fn update_config<'a>(
        &'a self,
        cfg: &'a TorrentConfig,
        private_routing: bool,
    ) -> BoxFuture<'a, Result<(), ExternalError>> {
        let next = {
            let mut base = lock(&self.base_cfg);
            base.enabled = cfg.enabled;
            base.cache_max_mb = cfg.cache_max_mb;
            base.max_connections = cfg.max_connections;
            base.seeding_enabled = cfg.seeding_enabled;
            base.max_upload_kbps = cfg.max_upload_kbps;
            base.seed_ratio_limit = cfg.seed_ratio_limit;
            base.dht_enabled = cfg.dht_enabled && !private_routing;
            base.lsd_enabled = self.desired_lsd_enabled && !private_routing;
            base.clone()
        };
        Box::pin(async move {
            let eng = lock(&self.engine).clone();
            if let Some(eng) = eng {
                eng.update_config(next).await.map_err(|e| {
                    ExternalError::new(500, format!("BitTorrent config error: {e}"))
                })?;
                if !cfg.enabled || !cfg.seeding_enabled {
                    self.stop_if_idle().await;
                }
            }
            Ok(())
        })
    }

    fn release_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let eng = lock(&self.engine).clone();
            if let Some(eng) = eng {
                let _ = eng.release_session(session_id).await;
                self.stop_if_idle().await;
            }
        })
    }

    fn clear_cache(&self) -> BoxFuture<'_, u64> {
        Box::pin(async move {
            let _guard = self.lifecycle_gate.lock().await;
            let active = lock(&self.engine)
                .as_ref()
                .is_some_and(|eng| eng.status().active_torrents > 0);
            if active {
                return 0;
            }
            let eng = lock(&self.engine).take();
            if let Some(eng) = eng {
                eng.shutdown().await;
            }
            let dir = lock(&self.base_cfg).storage_dir.clone();
            crate::node::safe_dir_scan::purge_dir_contents_safe(&dir, 8)
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _guard = self.lifecycle_gate.lock().await;
            let eng = lock(&self.engine).take();
            if let Some(eng) = eng {
                eng.shutdown().await;
            }
        })
    }
}

pub async fn open_embedded_torrent_resolver(
    storage: &std::path::Path,
    cfg: &TorrentConfig,
    private_routing: bool,
) -> Result<Arc<dyn NativeTorrentResolver>, String> {
    let engine_cfg = TorrentEngineConfig {
        storage_dir: storage.join("torrent-cache"),
        enabled: cfg.enabled,
        cache_max_mb: cfg.cache_max_mb,
        max_connections: cfg.max_connections,
        seeding_enabled: cfg.seeding_enabled,
        max_upload_kbps: cfg.max_upload_kbps,
        seed_ratio_limit: cfg.seed_ratio_limit,
        dht_enabled: cfg.dht_enabled && !private_routing,
        lsd_enabled: !private_routing,
        trackers_enabled: true,
        ..TorrentEngineConfig::default()
    };
    Ok(Arc::new(LazyEmbeddedTorrentResolver::with_lsd_preference(
        engine_cfg, true,
    )))
}

const FALLBACK_PUBLIC_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce",
    "http://tracker.opentrackr.org:1337/announce",
];

fn ensure_magnet_trackers(magnet: &str) -> String {
    let mut out = magnet.to_owned();
    let lower = magnet.to_ascii_lowercase();
    for tr in FALLBACK_PUBLIC_TRACKERS {
        let enc = encode_uri_component(tr);
        if !lower.contains(&enc.to_ascii_lowercase()) && !lower.contains(&tr.to_ascii_lowercase()) {
            out.push_str("&tr=");
            out.push_str(&enc);
        }
    }
    out
}

impl NativeTorrentResolver for EmbeddedTorrentResolver {
    fn resolve_magnet<'a>(
        &'a self,
        magnet: &'a str,
        opts: TorrentResolveOptions,
    ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>> {
        Box::pin(async move {
            let enriched = ensure_magnet_trackers(magnet);
            let resolved = self
                .engine
                .resolve_magnet(
                    &enriched,
                    ResolveOpts {
                        file_idx: opts.file_idx,
                        title: opts.title,
                        season: opts.season,
                        episode: opts.episode,
                        timeout_ms: 30_000,
                        ..ResolveOpts::default()
                    },
                )
                .await
                .map_err(|e| {
                    ExternalError::bad_gateway(format!("BitTorrent resolve failed: {e}"))
                })?;

            Ok(ResolvedTorrent {
                url: resolved.http_url.unwrap_or_default(),
                session_id: Some(resolved.session_id),
                filename: resolved.filename,
                size_bytes: resolved.size_bytes,
                provider: "bittorrent".to_owned(),
            })
        })
    }

    fn open_range_stream<'a>(
        &'a self,
        session_id: &'a str,
        start: u64,
        end_inclusive: u64,
    ) -> BoxFuture<'a, Result<Box<dyn AsyncRead + Send + Unpin>, ExternalError>> {
        Box::pin(async move {
            let reader = self
                .engine
                .open_range_stream(session_id, start, end_inclusive)
                .await
                .map_err(|e| {
                    ExternalError::bad_gateway(format!("BitTorrent stream failed: {e}"))
                })?;
            Ok(Box::new(reader) as Box<dyn AsyncRead + Send + Unpin>)
        })
    }

    fn stats(&self) -> TorrentEngineStats {
        let st = self.engine.status();
        TorrentEngineStats {
            active_torrents: st.active_torrents,
            cache_bytes: st.cache_bytes,
            cache_max_bytes: st.cache_max_bytes,
            seeding_enabled: st.seeding_enabled,
        }
    }

    fn update_config<'a>(
        &'a self,
        cfg: &'a TorrentConfig,
        private_routing: bool,
    ) -> BoxFuture<'a, Result<(), ExternalError>> {
        let next = {
            let mut base = lock(&self.base_cfg);
            base.enabled = cfg.enabled;
            base.cache_max_mb = cfg.cache_max_mb;
            base.max_connections = cfg.max_connections;
            base.seeding_enabled = cfg.seeding_enabled;
            base.max_upload_kbps = cfg.max_upload_kbps;
            base.seed_ratio_limit = cfg.seed_ratio_limit;
            base.dht_enabled = cfg.dht_enabled && !private_routing;
            base.lsd_enabled = self.desired_lsd_enabled && !private_routing;
            base.clone()
        };
        Box::pin(async move {
            self.engine
                .update_config(next)
                .await
                .map_err(|e| ExternalError::new(500, format!("BitTorrent config error: {e}")))
        })
    }

    fn release_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let _ = self.engine.release_session(session_id).await;
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.engine.shutdown().await;
        })
    }
}

pub struct TorrentAdapter {
    native_resolver: Option<Arc<dyn NativeTorrentResolver>>,
    allow_private: bool,
}

impl TorrentAdapter {
    pub fn new(
        native_resolver: Option<Arc<dyn NativeTorrentResolver>>,
        allow_private: bool,
    ) -> Self {
        Self {
            native_resolver,
            allow_private,
        }
    }

    pub fn resolver(&self) -> Option<&Arc<dyn NativeTorrentResolver>> {
        self.native_resolver.as_ref()
    }

    pub async fn sync_config(
        &self,
        cfg: &TorrentConfig,
        private_routing: bool,
    ) -> Result<(), ExternalError> {
        if let Some(native) = &self.native_resolver {
            native.update_config(cfg, private_routing).await?;
        }
        Ok(())
    }

    pub async fn release_session(&self, session_id: &str) {
        if let Some(native) = &self.native_resolver {
            native.release_session(session_id).await;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(native) = &self.native_resolver {
            native.shutdown().await;
        }
    }

    pub fn status(&self, cfg: &TorrentConfig) -> TorrentStatus {
        if let Some(native) = &self.native_resolver {
            let stats = native.stats();
            if !cfg.enabled {
                return TorrentStatus {
                    available: false,
                    mode: "disabled".to_owned(),
                    enabled: false,
                    engine_url: None,
                    active_torrents: stats.active_torrents,
                    cache_bytes: stats.cache_bytes,
                    cache_max_bytes: stats.cache_max_bytes,
                    seeding_enabled: false,
                };
            }
            return TorrentStatus {
                available: true,
                mode: "embedded".to_owned(),
                enabled: true,
                engine_url: None,
                active_torrents: stats.active_torrents,
                cache_bytes: stats.cache_bytes,
                cache_max_bytes: stats.cache_max_bytes,
                seeding_enabled: stats.seeding_enabled,
            };
        }
        if cfg.enabled && !cfg.engine_url.is_empty() {
            return TorrentStatus {
                available: true,
                mode: "http-engine".to_owned(),
                enabled: true,
                engine_url: Some(cfg.engine_url.clone()),
                active_torrents: 0,
                cache_bytes: 0,
                cache_max_bytes: 0,
                seeding_enabled: cfg.seeding_enabled,
            };
        }
        TorrentStatus {
            available: false,
            mode: "needs_engine".to_owned(),
            enabled: cfg.enabled,
            engine_url: None,
            active_torrents: 0,
            cache_bytes: 0,
            cache_max_bytes: 0,
            seeding_enabled: false,
        }
    }

    pub async fn test_connection(&self, cfg: &TorrentConfig) -> Result<TestResult, ExternalError> {
        if self.native_resolver.is_some() {
            if !cfg.enabled {
                return Err(ExternalError::bad_request(
                    "Direct BitTorrent fallback is disabled",
                ));
            }
            return Ok(TestResult {
                ok: true,
                detail: "Embedded BitTorrent engine ready".to_owned(),
            });
        }
        if cfg.engine_url.is_empty() {
            return Err(ExternalError::bad_request(
                "Direct BitTorrent engine URL is not configured",
            ));
        }
        let base = cfg.engine_url.trim_end_matches('/');
        if let Ok(res) = http_fetch(
            &format!("{base}/echo"),
            HttpFetchOptions {
                timeout_ms: 5_000,
                allow_private: self.allow_private,
                ..Default::default()
            },
        )
        .await
            && (200..300).contains(&res.status)
        {
            return Ok(TestResult {
                ok: true,
                detail: format!("BitTorrent engine reachable ({base})"),
            });
        }
        let root = http_fetch(
            base,
            HttpFetchOptions {
                timeout_ms: 5_000,
                allow_private: self.allow_private,
                ..Default::default()
            },
        )
        .await?;
        if (200..400).contains(&root.status) {
            return Ok(TestResult {
                ok: true,
                detail: format!("BitTorrent engine reachable ({base})"),
            });
        }
        Err(ExternalError::bad_gateway(format!(
            "BitTorrent engine answered HTTP {}",
            root.status
        )))
    }

    pub async fn resolve_magnet(
        &self,
        cfg: &TorrentConfig,
        candidate: &Candidate,
        mut opts: TorrentResolveOptions,
    ) -> Result<ResolvedTorrent, ExternalError> {
        if !cfg.enabled {
            return Err(ExternalError::bad_request(
                "Direct BitTorrent fallback is disabled",
            ));
        }
        let magnet = if !candidate.magnet.is_empty() {
            candidate.magnet.clone()
        } else {
            build_magnet(&candidate.info_hash, &candidate.title, &[])
        };
        if magnet.is_empty() {
            return Err(ExternalError::bad_request("Candidate has no magnet link"));
        }

        if let Some(idx) = candidate.file_idx {
            if !(0..=4095).contains(&idx) {
                return Err(ExternalError::bad_request(format!(
                    "Invalid torrent fileIdx: {idx}"
                )));
            }
            if opts.file_idx.is_none() {
                opts.file_idx = Some(idx as usize);
            }
        }
        if opts.title.is_empty() {
            opts.title = candidate.title.clone();
        }

        if let Some(native) = &self.native_resolver {
            return native.resolve_magnet(&magnet, opts).await;
        }
        if cfg.engine_url.is_empty() {
            return Err(ExternalError::not_implemented(
                "No direct BitTorrent engine configured (set an engine URL or add a debrid provider)",
            ));
        }

        let base = cfg.engine_url.trim_end_matches('/');
        let add_res = http_json(
            &format!("{base}/torrents"),
            HttpFetchOptions {
                method: Method::POST,
                body: RequestBody::Json(json!({
                    "action": "add",
                    "link": magnet,
                    "title": candidate.title,
                    "save_to_db": false,
                })),
                timeout_ms: 12_000,
                allow_private: self.allow_private,
                ..Default::default()
            },
        )
        .await
        .ok();

        let hash = add_res
            .as_ref()
            .and_then(|r| r.data.as_ref())
            .and_then(|d| d.get("hash"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&candidate.info_hash);

        let idx = candidate
            .file_idx
            .filter(|&i| i >= 0)
            .map(|i| i + 1)
            .unwrap_or(1);
        let link_arg = if !hash.is_empty() { hash } else { &magnet };
        let stream_url = format!(
            "{base}/stream?link={}&index={idx}&play",
            encode_uri_component(link_arg)
        );
        let filename = if !candidate.filename.is_empty() {
            candidate.filename.clone()
        } else {
            let base_name = if candidate.title.is_empty() {
                "stream"
            } else {
                &candidate.title
            };
            format!("{base_name}.mkv")
        };

        Ok(ResolvedTorrent {
            url: stream_url,
            session_id: None,
            filename,
            size_bytes: candidate.size_bytes,
            provider: "bittorrent".to_owned(),
        })
    }

    /// Clears idle embedded torrent cache files on disk and returns bytes reclaimed.
    pub async fn clear_cache(&self) -> u64 {
        match &self.native_resolver {
            Some(resolver) => resolver.clear_cache().await,
            None => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::time::Duration;
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    struct MockNativeResolver;

    impl NativeTorrentResolver for MockNativeResolver {
        fn resolve_magnet<'a>(
            &'a self,
            magnet: &'a str,
            opts: TorrentResolveOptions,
        ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>> {
            Box::pin(async move {
                Ok(ResolvedTorrent {
                    url: format!(
                        "http://127.0.0.1:9999/native?m={}&i={:?}",
                        magnet.len(),
                        opts.file_idx
                    ),
                    session_id: Some("mock-session-1".to_owned()),
                    filename: "native.mkv".to_owned(),
                    size_bytes: 777,
                    provider: "native-bt".to_owned(),
                })
            })
        }
    }

    #[test]
    fn status_reports_embedded_disabled_http_and_needs_engine() {
        let native = TorrentAdapter::new(Some(Arc::new(MockNativeResolver)), true);
        let st = native.status(&TorrentConfig {
            enabled: true,
            ..TorrentConfig::default()
        });
        assert!(st.available);
        assert_eq!(st.mode, "embedded");
        assert!(st.engine_url.is_none());

        let st_off = native.status(&TorrentConfig {
            enabled: false,
            ..TorrentConfig::default()
        });
        assert!(!st_off.available);
        assert_eq!(st_off.mode, "disabled");

        let http = TorrentAdapter::new(None, true);
        let st_http = http.status(&TorrentConfig {
            enabled: true,
            engine_url: "http://127.0.0.1:8090".to_owned(),
            ..TorrentConfig::default()
        });
        assert!(st_http.available);
        assert_eq!(st_http.mode, "http-engine");
        assert_eq!(st_http.engine_url.as_deref(), Some("http://127.0.0.1:8090"));

        let st_none = http.status(&TorrentConfig::default());
        assert!(!st_none.available);
        assert_eq!(st_none.mode, "needs_engine");
    }

    #[tokio::test]
    async fn native_resolver_hook_takes_precedence() {
        let adapter = TorrentAdapter::new(Some(Arc::new(MockNativeResolver)), true);
        let cfg = TorrentConfig {
            enabled: true,
            engine_url: "http://127.0.0.1:8090".to_owned(),
            ..TorrentConfig::default()
        };
        let tested = adapter
            .test_connection(&cfg)
            .await
            .expect("native test connection");
        assert!(tested.ok);
        assert!(tested.detail.contains("Embedded BitTorrent"));

        let cand = Candidate {
            id: "c1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie".to_owned(),
            info_hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            file_idx: Some(2),
            ..Default::default()
        };
        let resolved = adapter
            .resolve_magnet(&cfg, &cand, TorrentResolveOptions::default())
            .await
            .expect("native resolve");
        assert_eq!(resolved.provider, "native-bt");
        assert!(resolved.url.contains("i=Some(2)"));
    }

    #[tokio::test]
    async fn torrserver_http_contract_and_errors() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind torrserver mock");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        let resp = match (req.method().as_str(), req.uri().path()) {
                            ("GET", "/echo") => {
                                Response::new(Full::new(Bytes::from("Matriix.TorrServer")))
                            }
                            ("POST", "/torrents") => Response::new(Full::new(Bytes::from(
                                r#"{"hash":"abcdef0123456789abcdef0123456789abcdef01"}"#,
                            ))),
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

        let adapter = TorrentAdapter::new(None, true);
        let cfg = TorrentConfig {
            enabled: true,
            engine_url: format!("http://127.0.0.1:{port}"),
            ..TorrentConfig::default()
        };

        let tested = tokio::time::timeout(TEST_TIMEOUT, adapter.test_connection(&cfg))
            .await
            .expect("test timeout")
            .expect("torrserver reachable");
        assert!(tested.ok);

        let cand = Candidate {
            id: "t1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2024".to_owned(),
            info_hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            file_idx: Some(1),
            size_bytes: 555,
            ..Default::default()
        };
        let resolved = tokio::time::timeout(
            TEST_TIMEOUT,
            adapter.resolve_magnet(&cfg, &cand, TorrentResolveOptions::default()),
        )
        .await
        .expect("resolve timeout")
        .expect("torrserver resolve");
        assert_eq!(
            resolved.url,
            format!(
                "http://127.0.0.1:{port}/stream?link=abcdef0123456789abcdef0123456789abcdef01&index=2&play"
            )
        );
        assert_eq!(resolved.provider, "bittorrent");

        // Error cases: disabled, missing magnet, missing engine_url
        assert_eq!(
            adapter
                .resolve_magnet(
                    &TorrentConfig {
                        enabled: false,
                        ..TorrentConfig::default()
                    },
                    &cand,
                    TorrentResolveOptions::default(),
                )
                .await
                .expect_err("disabled")
                .status,
            400
        );
        assert_eq!(
            adapter
                .resolve_magnet(
                    &cfg,
                    &Candidate::default(),
                    TorrentResolveOptions::default(),
                )
                .await
                .expect_err("no magnet")
                .status,
            400
        );
        assert_eq!(
            adapter
                .resolve_magnet(
                    &TorrentConfig {
                        enabled: true,
                        engine_url: String::new(),
                        ..TorrentConfig::default()
                    },
                    &cand,
                    TorrentResolveOptions::default(),
                )
                .await
                .expect_err("needs engine")
                .status,
            501
        );

        handle.abort();
    }

    #[tokio::test]
    async fn embedded_resolver_restores_lsd_when_private_routing_disables() {
        let dir1 = tempfile::tempdir().expect("dir1");
        let cfg1 = TorrentEngineConfig {
            storage_dir: dir1.path().to_path_buf(),
            enabled: false,
            dht_enabled: false,
            lsd_enabled: false,
            trackers_enabled: false,
            listen_port: None,
            ..TorrentEngineConfig::default()
        };
        let eng1 = TorrentEngine::new(cfg1.clone()).await.expect("eng1");
        let resolver1 = EmbeddedTorrentResolver::with_lsd_preference(eng1, cfg1, true);
        let t_cfg = TorrentConfig {
            enabled: false,
            ..TorrentConfig::default()
        };

        resolver1
            .update_config(&t_cfg, true)
            .await
            .expect("private=true");
        assert!(!lock(&resolver1.base_cfg).lsd_enabled);

        resolver1
            .update_config(&t_cfg, false)
            .await
            .expect("private=false restores lsd");
        assert!(lock(&resolver1.base_cfg).lsd_enabled);
        resolver1.shutdown().await;

        let dir2 = tempfile::tempdir().expect("dir2");
        let cfg2 = TorrentEngineConfig {
            storage_dir: dir2.path().to_path_buf(),
            enabled: false,
            dht_enabled: false,
            lsd_enabled: false,
            trackers_enabled: false,
            listen_port: None,
            ..TorrentEngineConfig::default()
        };
        let eng2 = TorrentEngine::new(cfg2.clone()).await.expect("eng2");
        let resolver2 = EmbeddedTorrentResolver::new(eng2, cfg2);
        resolver2
            .update_config(&t_cfg, false)
            .await
            .expect("explicit false stays false");
        assert!(!lock(&resolver2.base_cfg).lsd_enabled);
        resolver2.shutdown().await;
    }

    #[tokio::test]
    async fn lazy_embedded_torrent_resolver_stays_stopped_until_first_use() {
        let dir = tempfile::tempdir().expect("dir");
        let cfg = TorrentEngineConfig {
            storage_dir: dir.path().to_path_buf(),
            enabled: true,
            cache_max_mb: 256,
            dht_enabled: false,
            lsd_enabled: false,
            trackers_enabled: false,
            listen_port: None,
            ..TorrentEngineConfig::default()
        };
        let resolver = LazyEmbeddedTorrentResolver::with_lsd_preference(cfg, true);
        assert!(!resolver.is_started());
        let st = resolver.stats();
        assert_eq!(st.active_torrents, 0);
        assert_eq!(st.cache_max_bytes, 256 * 1024 * 1024);

        let next_cfg = TorrentConfig {
            enabled: true,
            cache_max_mb: 512,
            ..TorrentConfig::default()
        };
        resolver
            .update_config(&next_cfg, true)
            .await
            .expect("update_config before start");
        assert!(!resolver.is_started());
        assert!(!lock(&resolver.base_cfg).lsd_enabled);
        assert_eq!(resolver.stats().cache_max_bytes, 512 * 1024 * 1024);

        resolver.shutdown().await;
        assert!(!resolver.is_started());
    }
}
