use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::RwLock;
use peartube_bt::{
    BtSession, BtSessionConfig, InfoHash, PieceCache, TorrentHandle, create_torrent_bytes,
    parse_magnet,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::TorrentSeedingGate;
use crate::config::{
    MIN_UPLOAD_BPS, ResolveOpts, ResolvedTorrentSession, TorrentEngineConfig, TorrentEngineStatus,
};
use crate::select::{
    TorrentFileCandidate, guess_mime, merge_peers, parse_magnet_peer_hints, parse_magnet_trackers,
    pick_file,
};
use crate::stream::TorrentRangeReader;

const SEEDING_DISABLED_IDLE_GRACE: Duration = Duration::from_millis(1_500);

struct SharedTorrent {
    info_hash: InfoHash,
    handle: RwLock<Arc<TorrentHandle>>,
    active_readers: Arc<AtomicUsize>,
    prewarm_active: Arc<AtomicUsize>,
    gate: Arc<TorrentSeedingGate>,
    policy_lock: AsyncMutex<()>,
}

#[cfg_attr(not(feature = "c-abi"), allow(dead_code))]
struct SessionEntry {
    session_id: String,
    torrent: Arc<SharedTorrent>,
    file_idx: usize,
    filename: String,
    size_bytes: u64,
    file_offset: u64,
}

#[derive(Debug, Clone)]
pub struct LocalTorrentArtifact {
    pub torrent_bytes: Bytes,
    pub magnet: String,
    pub info_hash: String,
    pub output_folder: std::path::PathBuf,
    pub files: Vec<(usize, String, u64)>,
}

pub async fn create_local_torrent(
    path: &Path,
    piece_length: Option<u32>,
) -> anyhow::Result<LocalTorrentArtifact> {
    let owned_path = path.to_path_buf();
    let created =
        tokio::task::spawn_blocking(move || create_torrent_bytes(&owned_path, piece_length, &[]))
            .await
            .context("create_local_torrent task join failed")??;

    Ok(LocalTorrentArtifact {
        torrent_bytes: created.torrent_bytes,
        magnet: created.magnet,
        info_hash: created.info_hash.to_hex(),
        output_folder: created.output_folder,
        files: created.files,
    })
}

pub struct TorrentEngine {
    config: RwLock<TorrentEngineConfig>,
    cache: Arc<PieceCache>,
    session: RwLock<Option<Arc<BtSession>>>,
    session_lock: AsyncMutex<()>,
    session_ops_lock: AsyncMutex<()>,
    torrents: DashMap<InfoHash, Arc<SharedTorrent>>,
    sessions: DashMap<String, Arc<SessionEntry>>,
    next_seq: AtomicU64,
    shutting_down: AtomicBool,
    shutdown_token: CancellationToken,
    seeding_wake: Arc<Notify>,
    monitor_task: RwLock<Option<JoinHandle<()>>>,
    #[cfg(feature = "c-abi")]
    http_port: RwLock<Option<u16>>,
    #[cfg(feature = "c-abi")]
    http_task: RwLock<Option<JoinHandle<()>>>,
}

impl TorrentEngine {
    pub async fn new(cfg: TorrentEngineConfig) -> anyhow::Result<Arc<Self>> {
        let cfg = cfg.normalized();
        std::fs::create_dir_all(&cfg.storage_dir)
            .with_context(|| format!("create storage dir {}", cfg.storage_dir.display()))?;
        let cache = PieceCache::new(
            cfg.storage_dir.join("pieces"),
            cfg.effective_cache_max_bytes(),
        )?;
        let seeding_wake = Arc::new(Notify::new());
        let session = if cfg.enabled {
            Some(Self::build_session(&cfg, &cache, &seeding_wake).await?)
        } else {
            None
        };

        let engine = Arc::new(Self {
            config: RwLock::new(cfg.clone()),
            cache,
            session: RwLock::new(session),
            session_lock: AsyncMutex::new(()),
            session_ops_lock: AsyncMutex::new(()),
            torrents: DashMap::new(),
            sessions: DashMap::new(),
            next_seq: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_token: CancellationToken::new(),
            seeding_wake: Arc::clone(&seeding_wake),
            monitor_task: RwLock::new(None),
            #[cfg(feature = "c-abi")]
            http_port: RwLock::new(None),
            #[cfg(feature = "c-abi")]
            http_task: RwLock::new(None),
        });

        let weak = Arc::downgrade(&engine);
        let wake = Arc::clone(&engine.seeding_wake);
        let monitor = tokio::spawn(async move {
            loop {
                let poll_ms = weak
                    .upgrade()
                    .map_or(250, |eng| eng.seeding_poll_interval_ms());
                let _ = tokio::time::timeout(Duration::from_millis(poll_ms), wake.notified()).await;
                let Some(eng) = weak.upgrade() else {
                    break;
                };
                if eng.shutting_down.load(Ordering::Acquire) {
                    break;
                }
                eng.enforce_seeding_policy(false).await;
            }
        });
        *engine.monitor_task.write() = Some(monitor);

        #[cfg(feature = "c-abi")]
        if cfg.enable_http_server {
            let srv = crate::stream::http_server::start(Arc::downgrade(&engine)).await?;
            *engine.http_port.write() = Some(srv.port);
            *engine.http_task.write() = Some(srv.task);
        }

        Ok(engine)
    }

    pub fn shutdown_token(&self) -> &CancellationToken {
        &self.shutdown_token
    }

    fn seeding_poll_interval_ms(&self) -> u64 {
        let cfg = self.config.read();
        if cfg.seeding_enabled
            && cfg.seed_ratio_limit > 0.0
            && self
                .torrents
                .iter()
                .any(|entry| entry.handle.read().is_finished())
        {
            20
        } else {
            250
        }
    }

    async fn build_session(
        cfg: &TorrentEngineConfig,
        cache: &Arc<PieceCache>,
        seeding_wake: &Arc<Notify>,
    ) -> anyhow::Result<Arc<BtSession>> {
        let bt_cfg = BtSessionConfig {
            storage_dir: cfg.storage_dir.clone(),
            enabled: cfg.enabled,
            cache_max_bytes: cfg.effective_cache_max_bytes(),
            max_connections: cfg.max_connections,
            seeding_enabled: cfg.seeding_enabled,
            max_upload_bps: compute_upload_bps(cfg),
            seed_ratio_limit: cfg.seed_ratio_limit,
            dht_enabled: cfg.dht_enabled,
            lsd_enabled: cfg.lsd_enabled,
            trackers_enabled: cfg.trackers_enabled,
            listen_port: cfg.listen_port,
            request_window: cfg.request_window.max(16),
        };
        BtSession::new(bt_cfg, Arc::clone(cache), Arc::clone(seeding_wake)).await
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.session.read().as_ref().and_then(|s| s.listen_addr())
    }

    pub fn http_port(&self) -> Option<u16> {
        #[cfg(feature = "c-abi")]
        {
            *self.http_port.read()
        }
        #[cfg(not(feature = "c-abi"))]
        {
            None
        }
    }

    pub fn status(&self) -> TorrentEngineStatus {
        let cfg = self.config.read().clone();
        let active_torrents = self
            .session
            .read()
            .as_ref()
            .map_or(0, |s| s.active_torrents());
        let (cache_bytes, cache_max_bytes) = self.cache.usage_snapshot();
        TorrentEngineStatus {
            available: cfg.enabled && !self.shutting_down.load(Ordering::Acquire),
            enabled: cfg.enabled,
            mode: if cfg.enabled {
                "embedded".to_owned()
            } else {
                "disabled".to_owned()
            },
            active_torrents,
            cache_bytes,
            cache_max_bytes,
            seeding_enabled: cfg.enabled && cfg.seeding_enabled,
            http_port: self.http_port(),
        }
    }

    pub async fn update_config(&self, next_raw: TorrentEngineConfig) -> anyhow::Result<()> {
        if self.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("Torrent engine is shutting down");
        }
        let next = next_raw.normalized();
        let _guard = self.session_lock.lock().await;
        let prev = self.config.read().clone();
        *self.config.write() = next.clone();

        for item in self.torrents.iter() {
            item.gate.reset_ratio_timer();
            item.gate.reset_idle_timer();
        }

        self.cache.set_max_bytes(next.effective_cache_max_bytes());

        let needs_reload = prev.enabled != next.enabled
            || prev.dht_enabled != next.dht_enabled
            || prev.lsd_enabled != next.lsd_enabled
            || prev.trackers_enabled != next.trackers_enabled
            || prev.max_connections != next.max_connections
            || prev.listen_port != next.listen_port;

        if needs_reload {
            let old_sessions: Vec<Arc<SessionEntry>> = self
                .sessions
                .iter()
                .map(|r| Arc::clone(r.value()))
                .collect();
            let mut old_info_hashes: HashSet<InfoHash> =
                old_sessions.iter().map(|e| e.torrent.info_hash).collect();
            for item in self.torrents.iter() {
                old_info_hashes.insert(*item.key());
                item.value().handle.read().cancel_prewarm();
            }
            self.sessions.clear();
            self.torrents.clear();

            let old = self.session.write().take();
            if let Some(old_sess) = old {
                old_sess.shutdown().await;
            }
            if !next.enabled {
                self.cache.clear_all();
                self.cache.flush().await;
            } else {
                for ih in old_info_hashes {
                    self.cache.remove_torrent_cache(ih);
                }
                self.cache.flush().await;
                let fresh = Self::build_session(&next, &self.cache, &self.seeding_wake).await?;
                *self.session.write() = Some(fresh);
            }
            return Ok(());
        }

        let sess = self.session.read().as_ref().cloned();
        if let Some(sess) = sess {
            sess.set_cache_max_bytes(next.effective_cache_max_bytes());
            sess.set_upload_bps(compute_upload_bps(&next));
            sess.set_seeding_enabled(next.seeding_enabled);
            if !prev.seeding_enabled && next.seeding_enabled {
                for h in sess.torrents() {
                    if h.is_paused() {
                        h.unpause();
                    }
                }
            } else if prev.seeding_enabled && !next.seeding_enabled {
                self.enforce_seeding_policy(true).await;
            }
        }
        self.seeding_wake.notify_one();
        Ok(())
    }

    pub async fn seed_local_directory(
        &self,
        torrent_bytes: Bytes,
        output_folder: &Path,
    ) -> anyhow::Result<String> {
        let sess = self
            .session
            .read()
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Embedded BitTorrent engine is disabled"))?;
        let handle = sess
            .seed_local_directory(torrent_bytes, output_folder)
            .await?;
        Ok(handle.info_hash().to_hex())
    }

    pub async fn resolve_magnet(
        &self,
        magnet: &str,
        opts: ResolveOpts,
    ) -> anyhow::Result<ResolvedTorrentSession> {
        if self.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("Torrent engine is shutting down");
        }
        let cfg = self.config.read().clone();
        if !cfg.enabled {
            anyhow::bail!("Embedded BitTorrent engine is disabled");
        }
        let sess = self
            .session
            .read()
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Torrent session unavailable"))?;

        let parsed_mag = parse_magnet(magnet)?;
        let hint_peers = parse_magnet_peer_hints(magnet);
        let initial_peers = merge_peers(&opts.initial_peers, &hint_peers);
        let magnet_trackers = parse_magnet_trackers(magnet);
        let timeout = Duration::from_millis(opts.timeout_ms.max(1000));

        let initial_only = Some(opts.file_idx.map_or_else(Vec::new, |i| vec![i]));
        let resolve_fut = async {
            let handle = sess
                .resolve_magnet(
                    magnet,
                    &initial_peers,
                    &magnet_trackers,
                    initial_only,
                    timeout,
                )
                .await?;

            let metadata = handle
                .metadata()
                .ok_or_else(|| anyhow::anyhow!("missing resolved metadata"))?;
            let files: Vec<TorrentFileCandidate> = metadata
                .files
                .iter()
                .map(|f| TorrentFileCandidate {
                    idx: f.idx,
                    name: f.path.clone(),
                    len: f.length,
                    padding: f.padding,
                })
                .collect();

            let picked = pick_file(&files, &opts)?;
            let file_idx = picked.idx;
            let filename = picked.name.clone();
            let size_bytes = picked.len;
            let file_offset = metadata.files.get(file_idx).map_or(0, |f| f.offset);

            let _ops = self.session_ops_lock.lock().await;

            // Recompute wanted files strictly from active sessions for this info_hash + picked file_idx
            // (never inherit all-files default from an unpicked initial store).
            let mut only_set: HashSet<usize> = HashSet::new();
            for s in self.sessions.iter() {
                if s.torrent.info_hash == parsed_mag.info_hash {
                    only_set.insert(s.file_idx);
                }
            }
            only_set.insert(file_idx);
            handle.update_only_files(&only_set);
            handle.add_peers(&initial_peers);
            handle.add_trackers(&magnet_trackers);
            handle.unpause();

            let shared = if let Some(existing) = self
                .torrents
                .get(&parsed_mag.info_hash)
                .map(|r| Arc::clone(r.value()))
            {
                *existing.handle.write() = Arc::clone(&handle);
                existing.gate.reset_idle_timer();
                existing.gate.reset_ratio_timer();
                existing
            } else {
                let active_readers = Arc::new(AtomicUsize::new(0));
                let prewarm_active = Arc::new(AtomicUsize::new(0));
                let gate = Arc::new(TorrentSeedingGate::new(
                    Arc::clone(&active_readers),
                    Arc::clone(&prewarm_active),
                    Arc::clone(&self.seeding_wake),
                ));
                let created = Arc::new(SharedTorrent {
                    info_hash: parsed_mag.info_hash,
                    handle: RwLock::new(Arc::clone(&handle)),
                    active_readers,
                    prewarm_active,
                    gate,
                    policy_lock: AsyncMutex::new(()),
                });
                self.torrents
                    .insert(parsed_mag.info_hash, Arc::clone(&created));
                created
            };

            let info_hash_hex = parsed_mag.info_hash.to_hex();
            let seq = self.next_seq.fetch_add(1, Ordering::AcqRel);
            let prefix: String = info_hash_hex.chars().take(32).collect();
            let session_id = format!("{seq:016x}{prefix}");

            let prewarm = cfg.prewarm_bytes.min(self.cache.cache_max_bytes() / 4);
            if prewarm > 0 && size_bytes > 0 {
                shared.gate.reset_idle_timer();
                shared.prewarm_active.fetch_add(1, Ordering::AcqRel);
                let pre_active = Arc::clone(&shared.prewarm_active);
                let gate_cb = Arc::clone(&shared.gate);
                handle.start_prewarm(file_offset, size_bytes, prewarm, move || {
                    pre_active.fetch_sub(1, Ordering::AcqRel);
                    gate_cb.mark_idle_now();
                });
            }

            let entry = Arc::new(SessionEntry {
                session_id: session_id.clone(),
                torrent: shared,
                file_idx,
                filename: filename.clone(),
                size_bytes,
                file_offset,
            });
            self.sessions.insert(session_id.clone(), entry);

            let http_url = self
                .http_port()
                .map(|port| format!("http://127.0.0.1:{port}/stream/{session_id}"));

            Ok(ResolvedTorrentSession {
                session_id,
                info_hash: info_hash_hex,
                file_idx,
                filename,
                size_bytes,
                mime_type: guess_mime(&picked.name).to_owned(),
                http_url,
            })
        };

        tokio::select! {
            _ = self.shutdown_token.cancelled() => {
                anyhow::bail!("Torrent engine is shutting down")
            }
            res = tokio::time::timeout(timeout, resolve_fut) => {
                res.map_err(|_| anyhow::anyhow!("Timed out resolving torrent magnet"))?
            }
        }
    }

    #[cfg_attr(not(feature = "c-abi"), allow(dead_code))]
    pub(crate) fn session_info(&self, session_id: &str) -> Option<ResolvedTorrentSession> {
        let entry = self.sessions.get(session_id)?;
        let info_hash = entry.torrent.info_hash.to_hex();
        Some(ResolvedTorrentSession {
            session_id: entry.session_id.clone(),
            info_hash,
            file_idx: entry.file_idx,
            filename: entry.filename.clone(),
            size_bytes: entry.size_bytes,
            mime_type: guess_mime(&entry.filename).to_owned(),
            http_url: self
                .http_port()
                .map(|port| format!("http://127.0.0.1:{port}/stream/{}", entry.session_id)),
        })
    }

    pub fn is_session_paused(&self, session_id: &str) -> Option<bool> {
        let entry = self.sessions.get(session_id)?;
        Some(entry.torrent.handle.read().is_paused())
    }

    pub async fn open_range_stream(
        &self,
        session_id: &str,
        start: u64,
        end_inclusive: u64,
    ) -> anyhow::Result<TorrentRangeReader> {
        if self.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("Torrent engine is shutting down");
        }
        let entry = self
            .sessions
            .get(session_id)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| anyhow::anyhow!("Unknown torrent session: {session_id}"))?;
        if entry.size_bytes == 0 || start > end_inclusive || end_inclusive >= entry.size_bytes {
            anyhow::bail!(
                "Invalid byte range {start}-{end_inclusive} for size {}",
                entry.size_bytes
            );
        }

        let cfg = self.config.read().clone();
        if !cfg.enabled {
            anyhow::bail!("Embedded BitTorrent engine is disabled");
        }

        let handle = Arc::clone(&entry.torrent.handle.read());
        let req_len = end_inclusive - start + 1;
        if start > cfg.prewarm_bytes || req_len > self.cache.cache_max_bytes() / 2 {
            handle.cancel_prewarm();
        }

        let mut set: HashSet<usize> = handle.only_files().into_iter().collect();
        if set.insert(entry.file_idx) {
            handle.update_only_files(&set);
        }

        entry.torrent.gate.reset_idle_timer();
        entry.torrent.active_readers.fetch_add(1, Ordering::AcqRel);
        let active_readers = Arc::clone(&entry.torrent.active_readers);
        let gate_cb = Arc::clone(&entry.torrent.gate);
        let wake_cb = Arc::clone(&self.seeding_wake);

        let reader = handle.open_range_reader(
            entry.file_offset,
            start,
            end_inclusive,
            self.shutdown_token.clone(),
            move || {
                active_readers.fetch_sub(1, Ordering::AcqRel);
                gate_cb.mark_idle_now();
                wake_cb.notify_one();
            },
        );
        match reader {
            Ok(r) => Ok(TorrentRangeReader::new(r)),
            Err(e) => {
                entry.torrent.active_readers.fetch_sub(1, Ordering::AcqRel);
                entry.torrent.gate.mark_idle_now();
                Err(e)
            }
        }
    }

    pub async fn release_session(&self, session_id: &str) -> anyhow::Result<()> {
        let _ops = self.session_ops_lock.lock().await;
        let Some((_, entry)) = self.sessions.remove(session_id) else {
            return Ok(());
        };

        let still_used = self
            .sessions
            .iter()
            .any(|other| other.torrent.info_hash == entry.torrent.info_hash);
        if !still_used {
            entry.torrent.handle.read().cancel_prewarm();
            self.torrents.remove(&entry.torrent.info_hash);
            if let Some(sess) = self.session.read().as_ref().cloned() {
                sess.remove_torrent(entry.torrent.info_hash);
            }
            self.cache.remove_torrent_cache(entry.torrent.info_hash);
        }
        Ok(())
    }

    async fn enforce_seeding_policy(&self, immediate_if_disabled: bool) {
        let sess = self.session.read().as_ref().cloned();
        let Some(sess) = sess else {
            return;
        };

        for handle in sess.torrents() {
            let ih = handle.info_hash();
            if let Some(shared) = self.torrents.get(&ih).map(|r| Arc::clone(r.value())) {
                let _guard = shared.policy_lock.lock().await;
                if shared.active_readers.load(Ordering::Acquire)
                    + shared.prewarm_active.load(Ordering::Acquire)
                    > 0
                {
                    shared.gate.reset_idle_timer();
                    continue;
                }
                let current = Arc::clone(&shared.handle.read());
                if current.is_paused() {
                    continue;
                }
                let latest_cfg = self.config.read().clone();
                if should_pause_torrent(&latest_cfg, &current) {
                    if !latest_cfg.seeding_enabled {
                        if immediate_if_disabled
                            || shared
                                .gate
                                .record_or_check_idle_grace(SEEDING_DISABLED_IDLE_GRACE)
                        {
                            current.pause();
                        }
                    } else {
                        let live_peers = current.live_peers();
                        let has_zero_upload_peer = current.has_zero_upload_peer();
                        if live_peers == 0
                            || has_zero_upload_peer
                            || shared
                                .gate
                                .record_or_check_ratio_grace(Duration::from_millis(250))
                        {
                            current.pause();
                        }
                    }
                } else {
                    shared.gate.reset_ratio_timer();
                }
            } else {
                let cfg = self.config.read().clone();
                // A magnet that waits for its metadata has no shared entry yet. A pause would drop
                // its peers, and nothing resumes it before its resolve times out.
                if !handle.is_paused()
                    && handle.has_metadata()
                    && should_pause_torrent(&cfg, &handle)
                {
                    handle.pause();
                }
            }
        }
    }

    pub async fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        self.shutdown_token.cancel();
        if let Some(mon) = self.monitor_task.write().take() {
            mon.abort();
        }
        #[cfg(feature = "c-abi")]
        if let Some(http) = self.http_task.write().take() {
            http.abort();
        }
        for item in self.torrents.iter() {
            item.value().handle.read().cancel_prewarm();
        }
        self.sessions.clear();
        self.torrents.clear();
        let sess = self.session.write().take();
        if let Some(sess) = sess {
            sess.shutdown().await;
        }
    }
}

fn should_pause_torrent(cfg: &TorrentEngineConfig, handle: &TorrentHandle) -> bool {
    if !cfg.seeding_enabled {
        true
    } else if handle.is_finished() && cfg.seed_ratio_limit > 0.0 && handle.total_bytes() > 0 {
        let limit_bytes = (handle.total_bytes() as f64 * cfg.seed_ratio_limit).floor() as u64;
        handle.uploaded_bytes() >= limit_bytes
    } else {
        false
    }
}

fn compute_upload_bps(cfg: &TorrentEngineConfig) -> Option<u32> {
    if cfg.max_upload_kbps == 0 {
        return None;
    }
    Some(cfg.max_upload_kbps.saturating_mul(1000).max(MIN_UPLOAD_BPS))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn open_range_stream_rejects_invalid_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("range.mkv");
        std::fs::write(&file, vec![0x44u8; 65_536]).unwrap();
        let artifact = create_local_torrent(&file, Some(32_768)).await.unwrap();

        let seeder = TorrentEngine::new(TorrentEngineConfig {
            storage_dir: dir.path().join("seed_state"),
            enabled: true,
            dht_enabled: false,
            lsd_enabled: false,
            trackers_enabled: false,
            listen_port: Some(0),
            seeding_enabled: true,
            seed_ratio_limit: 0.0,
            ..TorrentEngineConfig::default()
        })
        .await
        .unwrap();
        seeder
            .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
            .await
            .unwrap();
        let addr = seeder.listen_addr().unwrap();
        let dial = if addr.ip().is_unspecified() {
            SocketAddr::from(([127, 0, 0, 1], addr.port()))
        } else {
            addr
        };
        let magnet = format!("{}&x.pe={dial}", artifact.magnet);

        let leecher = TorrentEngine::new(TorrentEngineConfig {
            storage_dir: dir.path().join("leech_state"),
            enabled: true,
            dht_enabled: false,
            lsd_enabled: false,
            trackers_enabled: false,
            listen_port: Some(0),
            ..TorrentEngineConfig::default()
        })
        .await
        .unwrap();
        let sess = tokio::time::timeout(
            Duration::from_secs(10),
            leecher.resolve_magnet(&magnet, ResolveOpts::default()),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(
            leecher
                .open_range_stream(&sess.session_id, 100, 50)
                .await
                .is_err()
        );
        assert!(
            leecher
                .open_range_stream(&sess.session_id, 0, sess.size_bytes)
                .await
                .is_err()
        );
        assert!(
            leecher
                .open_range_stream(&sess.session_id, 0, u64::MAX)
                .await
                .is_err()
        );
        assert!(
            leecher
                .open_range_stream("nonexistent-session", 0, 0)
                .await
                .is_err()
        );

        leecher.shutdown().await;
        seeder.shutdown().await;
    }
}
