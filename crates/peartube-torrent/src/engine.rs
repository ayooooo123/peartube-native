use std::collections::HashSet;
use std::io::SeekFrom;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use dashmap::DashMap;
use librqbit::api::TorrentIdOrHash;
use librqbit::storage::StorageFactoryExt;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ConnectionOptions, CreateTorrentOptions,
    DhtSessionConfig, ListenerMode, ListenerOptions, ManagedTorrent, PeerConnectionOptions,
    Session, SessionOptions, TorrentStatsState, create_torrent, limits::LimitsConfig,
};
use librqbit_core::Id20;
use parking_lot::RwLock;
use tokio::io::AsyncSeekExt;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::{BoundedPieceStorageFactory, CacheCoordinator, TorrentSeedingGate};
use crate::config::{
    MIN_UPLOAD_BPS, ResolveOpts, ResolvedTorrentSession, TorrentEngineConfig, TorrentEngineStatus,
};
use crate::select::{
    TorrentFileCandidate, guess_mime, merge_peers, merge_trackers, parse_magnet_peer_hints,
    parse_magnet_trackers, pick_file,
};
use crate::stream::{
    BoxedAsyncRead, PrewarmActiveGuard, ReopenStreamFn, TorrentRangeReader, run_prewarm,
};

const SEEDING_DISABLED_IDLE_GRACE: Duration = Duration::from_millis(1_500);

type ManagedTorrentHandle = Arc<ManagedTorrent>;

struct SharedTorrent {
    info_hash: Id20,
    torrent_bytes: Bytes,
    peers: RwLock<Vec<SocketAddr>>,
    trackers: RwLock<Vec<String>>,
    handle: RwLock<ManagedTorrentHandle>,
    active_readers: Arc<AtomicUsize>,
    prewarm_active: Arc<AtomicUsize>,
    prewarm_cancel: CancellationToken,
    gate: Arc<TorrentSeedingGate>,
    reload_lock: AsyncMutex<()>,
}

struct ActiveReaderGuard {
    active: Arc<AtomicUsize>,
    wake: Arc<Notify>,
    gate: Arc<TorrentSeedingGate>,
}

impl ActiveReaderGuard {
    fn new(active: Arc<AtomicUsize>, wake: Arc<Notify>, gate: Arc<TorrentSeedingGate>) -> Self {
        gate.reset_idle_timer();
        active.fetch_add(1, Ordering::AcqRel);
        Self { active, wake, gate }
    }
}

impl Drop for ActiveReaderGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.gate.mark_idle_now();
        self.wake.notify_one();
    }
}

#[cfg_attr(not(feature = "c-abi"), allow(dead_code))]
struct SessionEntry {
    session_id: String,
    torrent: Arc<SharedTorrent>,
    file_idx: usize,
    filename: String,
    size_bytes: u64,
    file_offset: u64,
    default_piece_length: u32,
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
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(2);
    let created = create_torrent(
        path,
        CreateTorrentOptions {
            name: None,
            trackers: Vec::new(),
            piece_length,
        },
        &spawner,
    )
    .await?;
    let torrent_bytes = created.as_bytes()?;
    let ih = created.info_hash();
    let magnet = format!("magnet:?xt=urn:btih:{ih:?}");
    let parsed = librqbit::torrent_from_bytes(&torrent_bytes)?;
    let validated = parsed.info.data.validate()?;
    let files = validated
        .iter_file_details_ext()
        .enumerate()
        .map(|(idx, fd)| (idx, fd.details.filename.to_string(), fd.details.len))
        .collect();
    Ok(LocalTorrentArtifact {
        torrent_bytes,
        magnet,
        info_hash: format!("{ih:?}"),
        output_folder: created.output_folder,
        files,
    })
}

pub struct TorrentEngine {
    config: RwLock<TorrentEngineConfig>,
    cache: Arc<CacheCoordinator>,
    session: RwLock<Option<Arc<Session>>>,
    session_lock: AsyncMutex<()>,
    torrents: DashMap<Id20, Arc<SharedTorrent>>,
    seeding_gates: Arc<DashMap<Id20, Arc<TorrentSeedingGate>>>,
    sessions: DashMap<String, Arc<SessionEntry>>,
    self_weak: RwLock<Weak<TorrentEngine>>,
    next_seq: AtomicU64,
    shutting_down: AtomicBool,
    shutdown_token: CancellationToken,
    seeding_enabled: Arc<AtomicBool>,
    seed_ratio_limit_bits: Arc<AtomicU64>,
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
        let cache = Arc::new(CacheCoordinator::new(
            cfg.storage_dir.join("pieces"),
            cfg.effective_cache_max_bytes(),
        )?);
        let seeding_gates = Arc::new(DashMap::new());
        let session = if cfg.enabled {
            Some(Self::build_session(&cfg, &cache, &seeding_gates).await?)
        } else {
            None
        };

        let engine = Arc::new(Self {
            config: RwLock::new(cfg.clone()),
            cache,
            session: RwLock::new(session),
            session_lock: AsyncMutex::new(()),
            torrents: DashMap::new(),
            seeding_gates,
            sessions: DashMap::new(),
            self_weak: RwLock::new(Weak::new()),
            next_seq: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_token: CancellationToken::new(),
            seeding_enabled: Arc::new(AtomicBool::new(cfg.seeding_enabled)),
            seed_ratio_limit_bits: Arc::new(AtomicU64::new(cfg.seed_ratio_limit.to_bits())),
            seeding_wake: Arc::new(Notify::new()),
            monitor_task: RwLock::new(None),
            #[cfg(feature = "c-abi")]
            http_port: RwLock::new(None),
            #[cfg(feature = "c-abi")]
            http_task: RwLock::new(None),
        });
        *engine.self_weak.write() = Arc::downgrade(&engine);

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
                .any(|entry| entry.handle.read().stats().finished)
        {
            20
        } else {
            250
        }
    }

    async fn build_session(
        cfg: &TorrentEngineConfig,
        cache: &Arc<CacheCoordinator>,
        seeding_gates: &Arc<DashMap<Id20, Arc<TorrentSeedingGate>>>,
    ) -> anyhow::Result<Arc<Session>> {
        let upload_bps = compute_upload_bps(cfg);
        let opts = SessionOptions {
            dht: cfg.dht_enabled.then(|| DhtSessionConfig {
                persistence: None,
                ..Default::default()
            }),
            disable_local_service_discovery: !cfg.lsd_enabled,
            disable_trackers: !cfg.trackers_enabled,
            fastresume: false,
            persistence: None,
            listen: cfg.listen_port.map(|port| ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)),
                enable_upnp_port_forwarding: false,
                ..Default::default()
            }),
            connect: Some(ConnectionOptions {
                peer_opts: Some(PeerConnectionOptions {
                    max_request_window: Some(cfg.request_window.max(16)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            default_storage_factory: Some(
                BoundedPieceStorageFactory::new(Arc::clone(cache), Arc::clone(seeding_gates))
                    .boxed(),
            ),
            runtime_worker_threads: Some(64),
            peer_limit: Some(usize::from(cfg.max_connections)),
            ratelimits: LimitsConfig {
                upload_bps,
                download_bps: None,
            },
            ..Default::default()
        };
        Session::new_with_opts(cfg.storage_dir.clone(), opts).await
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
            .map_or(0, |s| s.with_torrents(|iter| iter.count()));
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
        self.seeding_enabled
            .store(next.seeding_enabled, Ordering::Release);
        self.seed_ratio_limit_bits
            .store(next.seed_ratio_limit.to_bits(), Ordering::Release);
        for gate in self.seeding_gates.iter() {
            gate.value().reset_ratio_timer();
            gate.value().reset_idle_timer();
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
            let mut old_info_hashes: HashSet<Id20> =
                old_sessions.iter().map(|e| e.torrent.info_hash).collect();
            for item in self.torrents.iter() {
                old_info_hashes.insert(*item.key());
                item.value().prewarm_cancel.cancel();
            }
            self.sessions.clear();
            self.torrents.clear();
            self.seeding_gates.clear();

            let old = self.session.write().take();
            if let Some(old_sess) = old {
                old_sess.stop().await;
            }
            if !next.enabled {
                self.cache.clear_all();
            } else {
                for ih in old_info_hashes {
                    self.cache.remove_torrent_cache(ih);
                }
                let fresh = Self::build_session(&next, &self.cache, &self.seeding_gates).await?;
                *self.session.write() = Some(fresh);
            }
            return Ok(());
        }

        let sess = self.session.read().as_ref().cloned();
        if let Some(sess) = sess {
            sess.ratelimits.set_upload_bps(compute_upload_bps(&next));
            if !prev.seeding_enabled && next.seeding_enabled {
                let handles: Vec<ManagedTorrentHandle> =
                    sess.with_torrents(|t| t.map(|(_, h)| Arc::clone(h)).collect());
                for h in handles {
                    if h.is_paused() {
                        let _ = sess.unpause(&h).await;
                    }
                }
            } else if prev.seeding_enabled && !next.seeding_enabled {
                self.enforce_seeding_policy(true).await;
            }
        }
        self.seeding_wake.notify_one();
        Ok(())
    }

    /// Add a local directory + `.torrent` bytes to seed from (used by tests and local seeding).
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
        let resp = sess
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    output_folder: Some(output_folder.to_string_lossy().into_owned()),
                    storage_factory: Some(
                        librqbit::storage::filesystem::FilesystemStorageFactory::default().boxed(),
                    ),
                    ..Default::default()
                }),
            )
            .await?;
        let handle = resp
            .into_handle()
            .ok_or_else(|| anyhow::anyhow!("expected torrent handle"))?;
        handle.wait_until_completed().await?;
        Ok(format!("{:?}", handle.info_hash()))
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

        let hint_peers = parse_magnet_peer_hints(magnet);
        let initial_peers = merge_peers(&opts.initial_peers, &hint_peers);
        let magnet_trackers = parse_magnet_trackers(magnet);
        let timeout = Duration::from_millis(opts.timeout_ms.max(1000));
        let cached_shared = librqbit_core::magnet::Magnet::parse(magnet)
            .ok()
            .and_then(|m| m.as_id20())
            .and_then(|ih| self.torrents.get(&ih).map(|r| Arc::clone(r.value())));

        tokio::select! {
            _ = self.shutdown_token.cancelled() => {
                anyhow::bail!("Torrent engine is shutting down")
            }
            res = tokio::time::timeout(timeout, async {
            let (info_hash, files, merged_peers, list_torrent_bytes, fast_shared) =
                if let Some(existing_shared) = cached_shared {
                    let parsed = librqbit::torrent_from_bytes(&existing_shared.torrent_bytes)?;
                    let validated = parsed.info.data.validate()?;
                    let files: Vec<TorrentFileCandidate> = validated
                        .iter_file_details_ext()
                        .enumerate()
                        .map(|(idx, fd)| TorrentFileCandidate {
                            idx,
                            name: fd.details.filename.to_string(),
                            len: fd.details.len,
                            padding: fd.details.attrs().padding,
                        })
                        .collect();
                    (
                        existing_shared.info_hash,
                        files,
                        initial_peers.clone(),
                        None,
                        Some(existing_shared),
                    )
                } else {
                    let list_resp = sess
                        .add_torrent(
                            AddTorrent::from_url(magnet),
                            Some(AddTorrentOptions {
                                list_only: true,
                                initial_peers: (!initial_peers.is_empty())
                                    .then_some(initial_peers.clone()),
                                disable_trackers: !cfg.trackers_enabled,
                                ..Default::default()
                            }),
                        )
                        .await?;
                    let list = match list_resp {
                        AddTorrentResponse::ListOnly(l) => l,
                        _ => anyhow::bail!("Expected list_only response for magnet"),
                    };
                    let files: Vec<TorrentFileCandidate> = list
                        .info
                        .iter_file_details_ext()
                        .enumerate()
                        .map(|(idx, fd)| TorrentFileCandidate {
                            idx,
                            name: fd.details.filename.to_string(),
                            len: fd.details.len,
                            padding: fd.details.attrs().padding,
                        })
                        .collect();
                    let merged_peers = merge_peers(&initial_peers, &list.seen_peers);
                    (
                        list.info_hash,
                        files,
                        merged_peers,
                        Some(list.torrent_bytes),
                        None,
                    )
                };

            let picked = pick_file(&files, &opts)?;
            let file_idx = picked.idx;
            let filename = picked.name.clone();
            let size_bytes = picked.len;

            let shared = if let Some(existing_shared) = fast_shared.or_else(|| {
                self.torrents
                    .get(&info_hash)
                    .map(|r| Arc::clone(r.value()))
            }) {
                {
                    let _reload = existing_shared.reload_lock.lock().await;
                    let next_peers = merge_peers(&existing_shared.peers.read(), &merged_peers);
                    *existing_shared.peers.write() = next_peers;
                    let next_trackers =
                        merge_trackers(&existing_shared.trackers.read(), &magnet_trackers);
                    *existing_shared.trackers.write() = next_trackers;
                    let existing = Arc::clone(&existing_shared.handle.read());
                    let mut set: HashSet<usize> = existing
                        .only_files()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    if set.insert(file_idx) {
                        let _ = sess.update_only_files(&existing, &set).await;
                    }
                    if existing.is_paused()
                        && let Err(err) = sess.unpause(&existing).await
                        && existing.is_paused()
                    {
                        return Err(err);
                    }
                }
                existing_shared
            } else {
                let torrent_bytes = list_torrent_bytes
                    .ok_or_else(|| anyhow::anyhow!("missing torrent metadata bytes"))?;
                struct GateGuard<'a> {
                    gates: &'a DashMap<Id20, Arc<TorrentSeedingGate>>,
                    ih: Id20,
                    armed: bool,
                }
                impl Drop for GateGuard<'_> {
                    fn drop(&mut self) {
                        if self.armed {
                            self.gates.remove(&self.ih);
                        }
                    }
                }

                let active_readers = Arc::new(AtomicUsize::new(0));
                let prewarm_active = Arc::new(AtomicUsize::new(0));
                let gate = Arc::new(TorrentSeedingGate::new(
                    Arc::clone(&active_readers),
                    Arc::clone(&prewarm_active),
                    Arc::clone(&self.seeding_enabled),
                    Arc::clone(&self.seed_ratio_limit_bits),
                    Arc::clone(&self.seeding_wake),
                ));
                self.seeding_gates.insert(info_hash, Arc::clone(&gate));
                let mut gate_guard = GateGuard {
                    gates: &self.seeding_gates,
                    ih: info_hash,
                    armed: true,
                };

                let handle = if let Some(existing) = sess.get(TorrentIdOrHash::Hash(info_hash))
                {
                    let mut set: HashSet<usize> = existing
                        .only_files()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    if set.insert(file_idx) {
                        let _ = sess.update_only_files(&existing, &set).await;
                    }
                    if existing.is_paused()
                        && let Err(err) = sess.unpause(&existing).await
                        && existing.is_paused()
                    {
                        return Err(err);
                    }
                    existing
                } else {
                    let added = sess
                        .add_torrent(
                            AddTorrent::from_bytes(torrent_bytes.clone()),
                            Some(AddTorrentOptions {
                                paused: false,
                                only_files: Some(vec![file_idx]),
                                overwrite: true,
                                initial_peers: (!merged_peers.is_empty())
                                    .then_some(merged_peers.clone()),
                                trackers: (!magnet_trackers.is_empty())
                                    .then_some(magnet_trackers.clone()),
                                disable_trackers: !cfg.trackers_enabled,
                                ..Default::default()
                            }),
                        )
                        .await?;
                    let h = added
                        .into_handle()
                        .ok_or_else(|| anyhow::anyhow!("failed to obtain torrent handle"))?;
                    h.wait_until_initialized().await?;
                    h
                };
                gate.set_handle(Some(Arc::clone(&handle)));
                let created = Arc::new(SharedTorrent {
                    info_hash,
                    torrent_bytes,
                    peers: RwLock::new(merged_peers),
                    trackers: RwLock::new(magnet_trackers.clone()),
                    handle: RwLock::new(handle),
                    active_readers,
                    prewarm_active,
                    prewarm_cancel: CancellationToken::new(),
                    gate,
                    reload_lock: AsyncMutex::new(()),
                });
                self.torrents.insert(info_hash, Arc::clone(&created));
                gate_guard.armed = false;
                created
            };

            let handle = Arc::clone(&shared.handle.read());
            let (file_offset, default_piece_length) = handle.with_metadata(|m| {
                let off = m
                    .file_infos
                    .get(file_idx)
                    .map_or(0, |fi| fi.offset_in_torrent);
                (off, m.lengths().default_piece_length())
            })?;

            let info_hash_hex = format!("{info_hash:?}");
            let seq = self.next_seq.fetch_add(1, Ordering::AcqRel);
            let prefix: String = info_hash_hex.chars().take(32).collect();
            let session_id = format!("{seq:016x}{prefix}");

            let prewarm = cfg.prewarm_bytes.min(self.cache.cache_max_bytes() / 4);
            if prewarm > 0 && size_bytes > 0 && !shared.prewarm_cancel.is_cancelled() {
                let h_clone = Arc::clone(&handle);
                let cancel_clone = shared.prewarm_cancel.clone();
                let guard = PrewarmActiveGuard::new(
                    Arc::clone(&shared.prewarm_active),
                    Arc::clone(&self.seeding_wake),
                    Arc::clone(&shared.gate),
                );
                tokio::spawn(async move {
                    run_prewarm(h_clone, file_idx, size_bytes, prewarm, cancel_clone, guard).await;
                });
            }

            let entry = Arc::new(SessionEntry {
                session_id: session_id.clone(),
                torrent: shared,
                file_idx,
                filename: filename.clone(),
                size_bytes,
                file_offset,
                default_piece_length,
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
        }) => {
                res.map_err(|_| anyhow::anyhow!("Timed out resolving torrent magnet"))?
            }
        }
    }

    #[cfg_attr(not(feature = "c-abi"), allow(dead_code))]
    pub(crate) fn session_info(&self, session_id: &str) -> Option<ResolvedTorrentSession> {
        let entry = self.sessions.get(session_id)?;
        let info_hash = format!("{:?}", entry.torrent.info_hash);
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
        let paused = entry.torrent.handle.read().is_paused();
        Some(paused)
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
        let sess = self
            .session
            .read()
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Torrent session unavailable"))?;

        let req_len = end_inclusive - start + 1;
        if start > cfg.prewarm_bytes || req_len > self.cache.cache_max_bytes() / 2 {
            entry.torrent.prewarm_cancel.cancel();
        }

        let dpl = u64::from(entry.default_piece_length.max(1));
        let abs_start = entry.file_offset + start;
        let abs_end = entry.file_offset + end_inclusive;
        let first_piece = u32::try_from(abs_start / dpl)?;
        let last_piece = u32::try_from(abs_end / dpl)?;
        let pin_guard =
            self.cache
                .pin_cursor(entry.torrent.info_hash, first_piece, last_piece, dpl);

        let active_guard = ActiveReaderGuard::new(
            Arc::clone(&entry.torrent.active_readers),
            Arc::clone(&self.seeding_wake),
            Arc::clone(&entry.torrent.gate),
        );

        let check_last = pin_guard.last_piece().min(last_piece);
        let stream: BoxedAsyncRead = tokio::select! {
            _ = self.shutdown_token.cancelled() => {
                anyhow::bail!("Torrent engine is shutting down");
            }
            res = async {
                let mut s = {
                    let _reload = entry.torrent.reload_lock.lock().await;
                    let handle = self
                        .reload_torrent_entry_locked(
                            &sess,
                            &entry.torrent,
                            entry.file_idx,
                            &cfg,
                            first_piece,
                            check_last,
                        )
                        .await?;

                    let mut set: HashSet<usize> = handle
                        .only_files()
                        .unwrap_or_default()
                        .into_iter()
                        .collect();
                    if set.insert(entry.file_idx) {
                        let _ = sess.update_only_files(&handle, &set).await;
                    }
                    if handle.is_paused()
                        && let Err(err) = sess.unpause(&handle).await
                        && handle.is_paused()
                    {
                        return Err(err);
                    }
                    handle.stream(entry.file_idx).await?
                };
                if start > 0 {
                    s.seek(SeekFrom::Start(start)).await?;
                }
                anyhow::Ok(Box::new(s) as BoxedAsyncRead)
            } => {
                res?
            }
        };

        let eng_weak = self.self_weak.read().clone();
        let entry_for_reopen = Arc::clone(&entry);
        let reopen: ReopenStreamFn = Arc::new(move |pos: u64| {
            let eng_weak = eng_weak.clone();
            let entry = Arc::clone(&entry_for_reopen);
            Box::pin(async move {
                let eng = eng_weak.upgrade().ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "torrent engine closed")
                })?;
                eng.reopen_reader_stream(&entry, pos).await
            })
        });

        Ok(TorrentRangeReader::new(
            stream,
            start,
            req_len,
            entry.file_offset,
            dpl,
            last_piece,
            pin_guard,
            reopen,
            move || {
                drop(active_guard);
            },
        ))
    }

    async fn reopen_reader_stream(
        &self,
        entry: &Arc<SessionEntry>,
        pos: u64,
    ) -> std::io::Result<BoxedAsyncRead> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "torrent engine shutting down",
            ));
        }
        let cfg = self.config.read().clone();
        if !cfg.enabled {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "torrent engine disabled",
            ));
        }
        if !self.sessions.contains_key(&entry.session_id) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "torrent session released",
            ));
        }
        let sess = self
            .session
            .read()
            .as_ref()
            .cloned()
            .ok_or_else(|| std::io::Error::other("torrent session unavailable"))?;

        let dpl = u64::from(entry.default_piece_length.max(1));
        let cur_piece = u32::try_from((entry.file_offset.saturating_add(pos)) / dpl)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "piece overflow"))?;

        let mut s = {
            let _reload = entry.torrent.reload_lock.lock().await;
            let handle = self
                .reload_torrent_entry_locked(
                    &sess,
                    &entry.torrent,
                    entry.file_idx,
                    &cfg,
                    cur_piece,
                    cur_piece,
                )
                .await
                .map_err(std::io::Error::other)?;

            let mut set: HashSet<usize> = handle
                .only_files()
                .unwrap_or_default()
                .into_iter()
                .collect();
            if set.insert(entry.file_idx) {
                let _ = sess.update_only_files(&handle, &set).await;
            }
            if handle.is_paused()
                && let Err(err) = sess.unpause(&handle).await
                && handle.is_paused()
            {
                return Err(std::io::Error::other(err));
            }

            handle
                .stream(entry.file_idx)
                .await
                .map_err(std::io::Error::other)?
        };
        if pos > 0 {
            s.seek(SeekFrom::Start(pos)).await?;
        }
        Ok(Box::new(s))
    }

    async fn reload_torrent_entry_locked(
        &self,
        sess: &Arc<Session>,
        shared: &Arc<SharedTorrent>,
        fallback_file_idx: usize,
        cfg: &TorrentEngineConfig,
        check_first: u32,
        check_last: u32,
    ) -> anyhow::Result<ManagedTorrentHandle> {
        let current = Arc::clone(&shared.handle.read());
        let needs_reload =
            !matches!(
                current.stats().state,
                TorrentStatsState::Live | TorrentStatsState::Paused
            ) || self
                .cache
                .has_evicted_in_range(shared.info_hash, check_first, check_last);
        if !needs_reload {
            return Ok(current);
        }

        let mut only_set: HashSet<usize> = current
            .only_files()
            .unwrap_or_default()
            .into_iter()
            .collect();
        only_set.insert(fallback_file_idx);
        for item in self.sessions.iter() {
            if item.torrent.info_hash == shared.info_hash {
                only_set.insert(item.file_idx);
            }
        }
        let only_files: Vec<usize> = only_set.into_iter().collect();
        let peers = shared.peers.read().clone();
        let trackers = shared.trackers.read().clone();

        let _ = sess
            .delete(TorrentIdOrHash::Hash(shared.info_hash), false)
            .await;
        self.cache.clear_evicted(shared.info_hash);

        let added = sess
            .add_torrent(
                AddTorrent::from_bytes(shared.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    only_files: Some(only_files),
                    overwrite: true,
                    initial_peers: (!peers.is_empty()).then_some(peers),
                    trackers: (!trackers.is_empty()).then_some(trackers),
                    disable_trackers: !cfg.trackers_enabled,
                    ..Default::default()
                }),
            )
            .await?;
        let new_handle = added
            .into_handle()
            .ok_or_else(|| anyhow::anyhow!("failed to reload torrent handle"))?;
        new_handle.wait_until_initialized().await?;
        *shared.handle.write() = Arc::clone(&new_handle);
        shared.gate.set_handle(Some(Arc::clone(&new_handle)));
        shared.gate.reset_ratio_timer();
        shared.gate.reset_idle_timer();
        Ok(new_handle)
    }

    pub async fn release_session(&self, session_id: &str) -> anyhow::Result<()> {
        let Some((_, entry)) = self.sessions.remove(session_id) else {
            return Ok(());
        };

        let still_used = self
            .sessions
            .iter()
            .any(|other| other.torrent.info_hash == entry.torrent.info_hash);
        if !still_used {
            entry.torrent.prewarm_cancel.cancel();
            self.seeding_gates.remove(&entry.torrent.info_hash);
            self.torrents.remove(&entry.torrent.info_hash);
            let sess = self.session.read().as_ref().cloned();
            if let Some(sess) = sess {
                let _ = sess
                    .delete(TorrentIdOrHash::Hash(entry.torrent.info_hash), false)
                    .await;
            }
            self.cache.remove_torrent_cache(entry.torrent.info_hash);
        }
        Ok(())
    }

    async fn enforce_seeding_policy(&self, immediate_if_disabled: bool) {
        let cfg = self.config.read().clone();
        let sess = self.session.read().as_ref().cloned();
        let Some(sess) = sess else {
            return;
        };

        let mut active_by_ih: std::collections::HashMap<Id20, usize> =
            std::collections::HashMap::new();
        for entry in self.torrents.iter() {
            let count = entry.active_readers.load(Ordering::Acquire)
                + entry.prewarm_active.load(Ordering::Acquire);
            *active_by_ih.entry(*entry.key()).or_insert(0) += count;
        }

        let handles: Vec<ManagedTorrentHandle> =
            sess.with_torrents(|iter| iter.map(|(_, h)| Arc::clone(h)).collect());
        for handle in handles {
            let ih = handle.info_hash();
            if active_by_ih.get(&ih).copied().unwrap_or(0) > 0 {
                if let Some(shared) = self.torrents.get(&ih) {
                    shared.gate.reset_idle_timer();
                }
                continue;
            }
            if let Some(shared) = self.torrents.get(&ih).map(|r| Arc::clone(r.value())) {
                let _reload = shared.reload_lock.lock().await;
                if shared.active_readers.load(Ordering::Acquire)
                    + shared.prewarm_active.load(Ordering::Acquire)
                    > 0
                {
                    shared.gate.reset_idle_timer();
                    continue;
                }
                let current = Arc::clone(&shared.handle.read());
                let stats = current.stats();
                if !matches!(stats.state, TorrentStatsState::Live) {
                    continue;
                }
                let latest_cfg = self.config.read().clone();
                if should_pause_torrent(&latest_cfg, &stats) {
                    if !latest_cfg.seeding_enabled {
                        if immediate_if_disabled
                            || shared
                                .gate
                                .record_or_check_idle_grace(SEEDING_DISABLED_IDLE_GRACE)
                        {
                            let _ = sess.pause(&current).await;
                        }
                    } else {
                        let live_peers = stats
                            .live
                            .as_ref()
                            .map_or(0, |l| l.snapshot.peer_stats.live);
                        let has_zero_upload_peer = current.live().is_some_and(|live| {
                            live.per_peer_stats_snapshot(Default::default())
                                .peers
                                .values()
                                .any(|p| p.counters.uploaded_bytes == 0)
                        });
                        if live_peers == 0
                            || has_zero_upload_peer
                            || shared
                                .gate
                                .record_or_check_ratio_grace(Duration::from_millis(250))
                        {
                            let _ = sess.pause(&current).await;
                        }
                    }
                } else {
                    shared.gate.reset_ratio_timer();
                }
            } else {
                let stats = handle.stats();
                if matches!(stats.state, TorrentStatsState::Live)
                    && should_pause_torrent(&cfg, &stats)
                {
                    let _ = sess.pause(&handle).await;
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
            item.value().prewarm_cancel.cancel();
        }
        self.sessions.clear();
        self.torrents.clear();
        self.seeding_gates.clear();
        let sess = self.session.write().take();
        if let Some(sess) = sess {
            sess.stop().await;
        }
    }
}

fn should_pause_torrent(cfg: &TorrentEngineConfig, stats: &librqbit::TorrentStats) -> bool {
    if !cfg.seeding_enabled {
        true
    } else if stats.finished && cfg.seed_ratio_limit > 0.0 && stats.total_bytes > 0 {
        let limit_bytes = (stats.total_bytes as f64 * cfg.seed_ratio_limit).floor() as u64;
        stats.uploaded_bytes >= limit_bytes
    } else {
        false
    }
}

fn compute_upload_bps(cfg: &TorrentEngineConfig) -> Option<NonZeroU32> {
    if cfg.max_upload_kbps == 0 {
        return None;
    }
    let bps = cfg.max_upload_kbps.saturating_mul(1000).max(MIN_UPLOAD_BPS);
    NonZeroU32::new(bps)
}
