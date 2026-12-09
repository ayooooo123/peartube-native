use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use rand::Rng;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::dht::{DhtNode, LsdHandle};
use crate::magnet::parse_magnet;
use crate::metainfo::{InfoHash, TorrentMetadata, parse_torrent_bytes};
use crate::peer::{
    MetadataWaitState, TorrentContext, TorrentMetaRuntime, UploadRateLimiter, run_inbound_peer,
    run_outbound_peer,
};
use crate::piece_store::{LocalDiskBacking, PieceCache, PinGuard, TorrentPieceStore};
use crate::scheduler::PieceScheduler;
use crate::tracker_http::{AnnounceParams, TrackerEvent, announce_http};
use crate::tracker_udp::announce_udp;
use crate::ut_metadata::MetadataCollectorPool;
use crate::wire::Handshake;

#[derive(Debug, Clone)]
pub struct BtSessionConfig {
    pub storage_dir: PathBuf,
    pub enabled: bool,
    pub cache_max_bytes: u64,
    pub max_connections: u16,
    pub seeding_enabled: bool,
    pub max_upload_bps: Option<u32>,
    pub seed_ratio_limit: f64,
    pub dht_enabled: bool,
    pub lsd_enabled: bool,
    pub trackers_enabled: bool,
    pub listen_port: Option<u16>,
    pub request_window: usize,
}

pub struct TorrentHandle {
    ctx: Arc<TorrentContext>,
    trackers: Mutex<Vec<String>>,
    cancel: CancellationToken,
    prewarm_cancel: Mutex<CancellationToken>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl TorrentHandle {
    pub fn info_hash(&self) -> InfoHash {
        self.ctx.info_hash
    }

    pub fn metadata(&self) -> Option<TorrentMetadata> {
        self.ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .map(|m| m.metadata.clone())
    }

    /// True once the info dictionary has arrived, without the clone that `metadata()` makes.
    pub fn has_metadata(&self) -> bool {
        self.ctx.meta_state.meta.read().is_some()
    }

    pub fn torrent_bytes(&self) -> Option<Bytes> {
        self.ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .map(|m| m.metadata.raw_torrent.clone())
    }

    pub fn is_paused(&self) -> bool {
        self.ctx.is_paused()
    }

    pub fn is_finished(&self) -> bool {
        self.ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .is_some_and(|m| m.store.is_finished())
    }

    pub fn uploaded_bytes(&self) -> u64 {
        self.ctx.uploaded_bytes.load(Ordering::Acquire)
    }

    pub fn total_bytes(&self) -> u64 {
        self.ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .map_or(0, |m| m.metadata.layout.total_length)
    }

    pub fn live_peers(&self) -> usize {
        self.ctx.live_peer_count()
    }

    pub fn has_zero_upload_peer(&self) -> bool {
        self.ctx.has_zero_upload_peer()
    }

    pub fn active_readers(&self) -> usize {
        self.ctx.active_readers.load(Ordering::Acquire)
    }

    pub fn prewarm_active(&self) -> usize {
        self.ctx.prewarm_active.load(Ordering::Acquire)
    }

    pub fn only_files(&self) -> Vec<usize> {
        if let Some(m) = self.ctx.meta_state.meta.read().as_ref() {
            m.store.only_files()
        } else {
            self.ctx
                .initial_only_files
                .lock()
                .clone()
                .unwrap_or_default()
        }
    }

    pub fn update_only_files(&self, files: &HashSet<usize>) {
        if let Some(m) = self.ctx.meta_state.meta.read().as_ref() {
            if m.store.update_only_files(files) {
                self.ctx.sched_wake.notify_waiters();
            }
        } else {
            *self.ctx.initial_only_files.lock() = Some(files.iter().copied().collect());
        }
    }

    pub fn add_peers(&self, peers: &[SocketAddr]) {
        self.ctx.add_known_peers(peers);
    }

    pub fn add_trackers(&self, new_trackers: &[String]) {
        let mut trs = self.trackers.lock();
        for t in new_trackers {
            if !t.is_empty() && !trs.iter().any(|x| x == t) {
                trs.push(t.clone());
            }
        }
    }

    pub fn pause(&self) {
        if !self.ctx.paused.swap(true, Ordering::AcqRel) {
            self.ctx.drop_all_peers();
        }
    }

    pub fn unpause(&self) {
        if self.ctx.paused.swap(false, Ordering::AcqRel) {
            self.ctx.pause_notify.notify_waiters();
            self.ctx.peer_wake.notify_waiters();
            self.ctx.sched_wake.notify_waiters();
        }
    }

    pub fn cancel_prewarm(&self) {
        self.prewarm_cancel.lock().cancel();
        if let Some(m) = self.ctx.meta_state.meta.read().as_ref() {
            m.scheduler.clear_prewarm();
        }
    }

    pub fn start_prewarm(
        self: &Arc<Self>,
        file_offset: u64,
        file_len: u64,
        prewarm_bytes: u64,
        on_done: impl FnOnce() + Send + 'static,
    ) {
        let Some(meta_rt) = self.ctx.meta_state.meta.read().as_ref().cloned() else {
            on_done();
            return;
        };
        if file_len == 0 || prewarm_bytes == 0 {
            on_done();
            return;
        }
        let cancel = {
            let mut slot = self.prewarm_cancel.lock();
            if slot.is_cancelled() {
                *slot = self.cancel.child_token();
            }
            slot.clone()
        };
        meta_rt
            .scheduler
            .set_prewarm_windows(file_offset, file_len, prewarm_bytes);
        self.ctx.prewarm_active.fetch_add(1, Ordering::AcqRel);
        self.ctx.sched_wake.notify_waiters();

        let handle = Arc::clone(self);
        tokio::spawn(async move {
            struct Guard(Arc<TorrentContext>, Option<Box<dyn FnOnce() + Send>>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.prewarm_active.fetch_sub(1, Ordering::AcqRel);
                    if let Some(cb) = self.1.take() {
                        cb();
                    }
                    self.0.seeding_wake.notify_one();
                }
            }
            let _guard = Guard(Arc::clone(&handle.ctx), Some(Box::new(on_done)));

            loop {
                if cancel.is_cancelled()
                    || handle.cancel.is_cancelled()
                    || handle.ctx.is_removed()
                    || meta_rt.scheduler.is_prewarm_complete()
                {
                    break;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = handle.cancel.cancelled() => break,
                    _ = meta_rt.store.piece_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            }
        });
    }

    pub fn open_range_reader(
        &self,
        file_offset: u64,
        start: u64,
        end_inclusive: u64,
        shutdown_token: CancellationToken,
        on_drop: impl FnOnce() + Send + 'static,
    ) -> anyhow::Result<PieceRangeReader> {
        let meta_rt = self
            .ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .cloned()
            .context("torrent metadata not initialized")?;

        if start > end_inclusive {
            bail!("invalid range {start}-{end_inclusive}");
        }
        let abs_start = file_offset
            .checked_add(start)
            .context("start offset overflow")?;
        let abs_end = file_offset
            .checked_add(end_inclusive)
            .context("end offset overflow")?;
        if abs_end >= meta_rt.metadata.layout.total_length {
            bail!(
                "range end {abs_end} exceeds torrent length {}",
                meta_rt.metadata.layout.total_length
            );
        }
        let len = end_inclusive
            .checked_sub(start)
            .and_then(|d| d.checked_add(1))
            .context("range length overflow")?;

        let dpl = u64::from(meta_rt.metadata.layout.piece_length.max(1));
        let first_piece = u32::try_from(abs_start / dpl)?;
        let last_piece = u32::try_from(abs_end / dpl)?;
        let pin_guard = self
            .ctx
            .cache
            .pin_cursor(self.ctx.info_hash, first_piece, last_piece, dpl);

        self.unpause();
        let reader_id = meta_rt.scheduler.register_reader(first_piece, last_piece);
        self.ctx.active_readers.fetch_add(1, Ordering::AcqRel);
        self.ctx.sched_wake.notify_waiters();

        Ok(PieceRangeReader {
            ctx: Arc::clone(&self.ctx),
            meta_rt,
            pin_guard,
            reader_id,
            abs_pos: abs_start,
            remaining: len,
            dpl,
            last_piece,
            scratch: Vec::new(),
            notified: None,
            shutdown_token,
            on_drop: Some(Box::new(on_drop)),
        })
    }

    fn stop(&self) {
        self.ctx.removed.store(true, Ordering::Release);
        self.cancel.cancel();
        self.ctx.drop_all_peers();
        if let Some(m) = self.ctx.meta_state.meta.read().as_ref() {
            m.store.piece_notify.notify_waiters();
        }
        for t in self.tasks.lock().drain(..) {
            t.abort();
        }
    }
}

pub struct PieceRangeReader {
    ctx: Arc<TorrentContext>,
    meta_rt: Arc<TorrentMetaRuntime>,
    pin_guard: PinGuard,
    reader_id: u64,
    abs_pos: u64,
    remaining: u64,
    dpl: u64,
    last_piece: u32,
    scratch: Vec<u8>,
    notified: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    shutdown_token: CancellationToken,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl AsyncRead for PieceRangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.remaining == 0 || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            if self.ctx.is_removed() || self.shutdown_token.is_cancelled() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "torrent stream closed",
                )));
            }

            let piece_idx = (self.abs_pos / self.dpl) as u32;
            let piece_off = (self.abs_pos % self.dpl) as usize;
            let Some(piece_size) = self.meta_rt.metadata.layout.piece_size(piece_idx) else {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "piece index out of range",
                )));
            };
            let avail = (piece_size as usize).saturating_sub(piece_off);
            let take = (self.remaining.min(buf.remaining() as u64) as usize).min(avail);
            if take == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "zero-byte slice",
                )));
            }

            let me = &mut *self;
            if me.scratch.len() < take {
                me.scratch.resize(take, 0);
            }
            let read_ok = me
                .meta_rt
                .store
                .read_slice(piece_idx, piece_off, &mut me.scratch[..take])
                .map_err(io::Error::other)?;
            if read_ok {
                buf.put_slice(&me.scratch[..take]);
                me.abs_pos += take as u64;
                me.remaining -= take as u64;
                let cur_piece = ((me.abs_pos / me.dpl) as u32).min(me.last_piece);
                me.pin_guard.advance_to(cur_piece);
                me.meta_rt.scheduler.update_reader(me.reader_id, cur_piece);
                me.ctx.sched_wake.notify_waiters();
                me.notified = None;
                return Poll::Ready(Ok(()));
            }

            if me.ctx.paused.swap(false, Ordering::AcqRel) {
                me.ctx.pause_notify.notify_waiters();
                me.ctx.peer_wake.notify_waiters();
            }
            me.ctx.sched_wake.notify_waiters();

            if me.notified.is_none() {
                let notify = Arc::clone(&me.meta_rt.store.piece_notify);
                me.notified = Some(Box::pin(async move {
                    notify.notified().await;
                }));
            }
            let Some(fut) = me.notified.as_mut() else {
                continue;
            };
            match fut.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    me.notified = None;
                    continue;
                }
                Poll::Pending => {
                    // Race-free re-check after waker registration
                    let recheck = me
                        .meta_rt
                        .store
                        .read_slice(piece_idx, piece_off, &mut me.scratch[..take])
                        .map_err(io::Error::other)?;
                    if recheck {
                        me.notified = None;
                        buf.put_slice(&me.scratch[..take]);
                        me.abs_pos += take as u64;
                        me.remaining -= take as u64;
                        let cur_piece = ((me.abs_pos / me.dpl) as u32).min(me.last_piece);
                        me.pin_guard.advance_to(cur_piece);
                        me.meta_rt.scheduler.update_reader(me.reader_id, cur_piece);
                        me.ctx.sched_wake.notify_waiters();
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

impl Drop for PieceRangeReader {
    fn drop(&mut self) {
        self.meta_rt.scheduler.unregister_reader(self.reader_id);
        self.ctx.active_readers.fetch_sub(1, Ordering::AcqRel);
        if let Some(cb) = self.on_drop.take() {
            cb();
        }
        self.ctx.seeding_wake.notify_one();
    }
}

pub struct BtSession {
    our_peer_id: [u8; 20],
    cache: Arc<PieceCache>,
    cache_max_bytes: Arc<AtomicU64>,
    max_connections: AtomicUsize,
    seeding_enabled: Arc<AtomicBool>,
    trackers_enabled: AtomicBool,
    dht_enabled: AtomicBool,
    request_window: usize,
    rate_limiter: Arc<UploadRateLimiter>,
    listen_addr: Option<SocketAddr>,
    dht: Option<Arc<DhtNode>>,
    lsd: Option<LsdHandle>,
    torrents: Arc<DashMap<InfoHash, Arc<TorrentHandle>>>,
    seeding_wake: Arc<Notify>,
    cancel: CancellationToken,
    listener_task: Mutex<Option<JoinHandle<()>>>,
}

impl BtSession {
    pub async fn new(
        cfg: BtSessionConfig,
        cache: Arc<PieceCache>,
        seeding_wake: Arc<Notify>,
    ) -> anyhow::Result<Arc<Self>> {
        let mut peer_id = [0u8; 20];
        peer_id[..8].copy_from_slice(b"-PT0100-");
        rand::thread_rng().fill(&mut peer_id[8..]);

        let cache_max_bytes = Arc::new(AtomicU64::new(cfg.cache_max_bytes.max(16_384)));
        cache.set_max_bytes(cfg.cache_max_bytes);
        let rate_limiter = Arc::new(UploadRateLimiter::new(cfg.max_upload_bps));
        let torrents: Arc<DashMap<InfoHash, Arc<TorrentHandle>>> = Arc::new(DashMap::new());
        let cancel = CancellationToken::new();

        let (listener, listen_addr) = if let Some(port) = cfg.listen_port {
            let l = TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)))
                .await
                .with_context(|| format!("bind BitTorrent TCP listener on port {port}"))?;
            let addr = l.local_addr()?;
            (Some(l), Some(addr))
        } else {
            (None, None)
        };

        let dht = if cfg.dht_enabled {
            match DhtNode::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))).await {
                Ok(node) => {
                    let n2 = Arc::clone(&node);
                    tokio::spawn(async move {
                        n2.bootstrap().await;
                    });
                    Some(node)
                }
                Err(_) => None,
            }
        } else {
            None
        };

        let lsd = if cfg.lsd_enabled {
            if let Some(addr) = listen_addr {
                let tors = Arc::clone(&torrents);
                LsdHandle::start(
                    addr.port(),
                    Arc::new(move |ih, peer_addr| {
                        if let Some(h) = tors.get(&ih) {
                            h.add_peers(&[peer_addr]);
                        }
                    }),
                )
                .await
                .ok()
            } else {
                None
            }
        } else {
            None
        };

        let sess = Arc::new(Self {
            our_peer_id: peer_id,
            cache,
            cache_max_bytes,
            max_connections: AtomicUsize::new(usize::from(cfg.max_connections.max(1))),
            seeding_enabled: Arc::new(AtomicBool::new(cfg.seeding_enabled)),
            trackers_enabled: AtomicBool::new(cfg.trackers_enabled),
            dht_enabled: AtomicBool::new(cfg.dht_enabled),
            request_window: cfg.request_window.max(16),
            rate_limiter,
            listen_addr,
            dht,
            lsd,
            torrents,
            seeding_wake,
            cancel,
            listener_task: Mutex::new(None),
        });

        if let Some(listener) = listener {
            let weak = Arc::downgrade(&sess);
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, addr)) = listener.accept().await else {
                        break;
                    };
                    let Some(me) = weak.upgrade() else {
                        break;
                    };
                    if me.cancel.is_cancelled() {
                        break;
                    }
                    let c2 = me.cancel.clone();
                    let tors = Arc::clone(&me.torrents);
                    let max_conns = me.max_connections.load(Ordering::Acquire);
                    tokio::spawn(async move {
                        let mut s = stream;
                        let Ok(Ok(hs)) = tokio::time::timeout(
                            Duration::from_secs(5),
                            Handshake::read_from(&mut s),
                        )
                        .await
                        else {
                            return;
                        };
                        let Some(handle) = tors.get(&hs.info_hash).map(|r| Arc::clone(r.value()))
                        else {
                            return;
                        };
                        if handle.is_paused()
                            || handle.ctx.is_removed()
                            || handle.live_peers() >= max_conns
                        {
                            return;
                        }
                        run_inbound_peer(Arc::clone(&handle.ctx), s, addr, hs, c2).await;
                    });
                }
            });
            *sess.listener_task.lock() = Some(task);
        }

        Ok(sess)
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    pub fn active_torrents(&self) -> usize {
        self.torrents.len()
    }

    pub fn torrents(&self) -> Vec<Arc<TorrentHandle>> {
        self.torrents
            .iter()
            .map(|r| Arc::clone(r.value()))
            .collect()
    }

    pub fn get_torrent(&self, ih: InfoHash) -> Option<Arc<TorrentHandle>> {
        self.torrents.get(&ih).map(|r| Arc::clone(r.value()))
    }

    pub fn set_cache_max_bytes(&self, bytes: u64) {
        let eff = bytes.max(16_384);
        self.cache_max_bytes.store(eff, Ordering::Release);
        self.cache.set_max_bytes(eff);
    }

    pub fn set_upload_bps(&self, bps: Option<u32>) {
        self.rate_limiter.set_bps(bps);
    }

    pub fn set_seeding_enabled(&self, enabled: bool) {
        self.seeding_enabled.store(enabled, Ordering::Release);
        for item in self.torrents.iter() {
            item.value().ctx.sched_wake.notify_waiters();
        }
    }

    pub async fn resolve_magnet(
        self: &Arc<Self>,
        magnet_uri: &str,
        extra_peers: &[SocketAddr],
        extra_trackers: &[String],
        initial_only_files: Option<Vec<usize>>,
        timeout_dur: Duration,
    ) -> anyhow::Result<Arc<TorrentHandle>> {
        let parsed = parse_magnet(magnet_uri)?;
        let mut peers = parsed.peer_hints;
        for &p in extra_peers {
            if !peers.contains(&p) {
                peers.push(p);
            }
        }
        let mut trackers = parsed.trackers;
        for t in extra_trackers {
            if !trackers.iter().any(|x| x == t) {
                trackers.push(t.clone());
            }
        }

        let created_new;
        let handle = if let Some(existing) = self.get_torrent(parsed.info_hash) {
            created_new = false;
            existing.add_peers(&peers);
            existing.add_trackers(&trackers);
            existing.unpause();
            existing
        } else {
            created_new = true;
            let h = self.spawn_torrent(parsed.info_hash, None, peers, trackers, initial_only_files);
            self.torrents.insert(parsed.info_hash, Arc::clone(&h));
            h
        };

        let wait_res = tokio::time::timeout(timeout_dur, async {
            loop {
                if handle.ctx.meta_state.meta.read().is_some() {
                    return Ok(());
                }
                if self.cancel.is_cancelled() || handle.ctx.is_removed() {
                    bail!("torrent session closed");
                }
                let notify = Arc::clone(&handle.ctx.meta_state.notify);
                let fut = notify.notified();
                tokio::pin!(fut);
                if handle.ctx.meta_state.meta.read().is_some() {
                    return Ok(());
                }
                fut.await;
            }
        })
        .await;

        match wait_res {
            Ok(Ok(())) => Ok(handle),
            Ok(Err(e)) => {
                if created_new {
                    self.remove_torrent(parsed.info_hash);
                }
                Err(e)
            }
            Err(_) => {
                if created_new {
                    self.remove_torrent(parsed.info_hash);
                }
                bail!("timed out resolving magnet metadata");
            }
        }
    }

    pub async fn add_torrent_bytes(
        self: &Arc<Self>,
        raw_bytes: &[u8],
        extra_peers: &[SocketAddr],
        extra_trackers: &[String],
        only_files: Option<Vec<usize>>,
    ) -> anyhow::Result<Arc<TorrentHandle>> {
        let metadata = parse_torrent_bytes(raw_bytes)?;
        let ih = metadata.info_hash;
        if let Some(existing) = self.get_torrent(ih) {
            existing.add_peers(extra_peers);
            existing.add_trackers(extra_trackers);
            if let Some(files) = only_files {
                let mut set: HashSet<usize> = existing.only_files().into_iter().collect();
                set.extend(files);
                existing.update_only_files(&set);
            }
            existing.unpause();
            return Ok(existing);
        }

        let mut trackers = metadata.announce_list.clone();
        for t in extra_trackers {
            if !trackers.iter().any(|x| x == t) {
                trackers.push(t.clone());
            }
        }
        let store = TorrentPieceStore::new_streaming(
            metadata.clone(),
            Arc::clone(&self.cache),
            only_files.as_deref(),
        );
        let scheduler = Arc::new(PieceScheduler::new(
            Arc::clone(&store),
            Arc::clone(&self.cache_max_bytes),
        ));
        let rt = Arc::new(TorrentMetaRuntime {
            metadata,
            store,
            scheduler,
        });
        let h = self.spawn_torrent(ih, Some(rt), extra_peers.to_vec(), trackers, only_files);
        self.torrents.insert(ih, Arc::clone(&h));
        Ok(h)
    }

    pub async fn seed_local_directory(
        self: &Arc<Self>,
        torrent_bytes: Bytes,
        output_folder: &Path,
    ) -> anyhow::Result<Arc<TorrentHandle>> {
        let metadata = parse_torrent_bytes(&torrent_bytes)?;
        let ih = metadata.info_hash;
        let backing = Arc::new(LocalDiskBacking::from_metadata(output_folder, &metadata));
        let meta_clone = metadata.clone();
        let backing_clone = Arc::clone(&backing);
        let verified =
            tokio::task::spawn_blocking(move || backing_clone.verify_all_pieces(&meta_clone))
                .await??;

        let store = TorrentPieceStore::new_local_seeder(metadata.clone(), backing, verified);
        let scheduler = Arc::new(PieceScheduler::new(
            Arc::clone(&store),
            Arc::clone(&self.cache_max_bytes),
        ));
        let rt = Arc::new(TorrentMetaRuntime {
            metadata,
            store,
            scheduler,
        });

        self.remove_torrent(ih);
        let trackers = rt.metadata.announce_list.clone();
        let h = self.spawn_torrent(ih, Some(rt), Vec::new(), trackers, None);
        self.torrents.insert(ih, Arc::clone(&h));
        Ok(h)
    }

    fn spawn_torrent(
        self: &Arc<Self>,
        info_hash: InfoHash,
        initial_meta: Option<Arc<TorrentMetaRuntime>>,
        initial_peers: Vec<SocketAddr>,
        initial_trackers: Vec<String>,
        initial_only_files: Option<Vec<usize>>,
    ) -> Arc<TorrentHandle> {
        let parsed_meta = initial_meta.as_ref().map(|m| m.metadata.clone());
        let ctx = Arc::new(TorrentContext {
            info_hash,
            our_peer_id: self.our_peer_id,
            listen_port: self.listen_addr.map(|a| a.port()),
            dht_enabled: self.dht_enabled.load(Ordering::Acquire),
            request_window: self.request_window,
            cache: Arc::clone(&self.cache),
            cache_max_bytes: Arc::clone(&self.cache_max_bytes),
            initial_only_files: Mutex::new(initial_only_files),
            seeding_enabled: Arc::clone(&self.seeding_enabled),
            paused: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            uploaded_bytes: AtomicU64::new(0),
            downloaded_bytes: AtomicU64::new(0),
            active_readers: AtomicUsize::new(0),
            prewarm_active: AtomicUsize::new(0),
            sched_wake: Arc::new(Notify::new()),
            seeding_wake: Arc::clone(&self.seeding_wake),
            pause_notify: Arc::new(Notify::new()),
            meta_state: MetadataWaitState {
                collector: Mutex::new(MetadataCollectorPool::new(info_hash)),
                parsed_meta: Mutex::new(parsed_meta),
                meta: parking_lot::RwLock::new(initial_meta),
                notify: Arc::new(Notify::new()),
            },
            peers: DashMap::new(),
            known_peers: Mutex::new(initial_peers),
            peer_wake: Arc::new(Notify::new()),
            rate_limiter: Arc::clone(&self.rate_limiter),
            next_peer_id: AtomicU64::new(1),
        });

        let tor_cancel = self.cancel.child_token();
        let handle = Arc::new(TorrentHandle {
            ctx: Arc::clone(&ctx),
            trackers: Mutex::new(initial_trackers),
            cancel: tor_cancel.clone(),
            prewarm_cancel: Mutex::new(tor_cancel.child_token()),
            tasks: Mutex::new(Vec::new()),
        });

        // Task 1: Peer connector loop
        let h_conn = Arc::clone(&handle);
        let max_conns = self.max_connections.load(Ordering::Acquire);
        let conn_task = tokio::spawn(async move {
            run_peer_connector(h_conn, max_conns).await;
        });

        // Task 2: Tracker / DHT / LSD discovery loop
        let sess_disc = Arc::clone(self);
        let h_disc = Arc::clone(&handle);
        let disc_task = tokio::spawn(async move {
            run_discovery_loop(sess_disc, h_disc).await;
        });

        handle.tasks.lock().extend([conn_task, disc_task]);
        handle
    }

    pub fn remove_torrent(&self, ih: InfoHash) {
        self.cache.unregister_evict_listeners(ih);
        if let Some((_, handle)) = self.torrents.remove(&ih) {
            handle.stop();
        }
    }

    pub async fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(t) = self.listener_task.lock().take() {
            t.abort();
        }
        if let Some(dht) = &self.dht {
            dht.shutdown();
        }
        if let Some(lsd) = &self.lsd {
            lsd.shutdown();
        }
        let keys: Vec<InfoHash> = self.torrents.iter().map(|r| *r.key()).collect();
        for ih in keys {
            self.remove_torrent(ih);
        }
        self.cache.flush().await;
    }
}

async fn run_peer_connector(handle: Arc<TorrentHandle>, max_connections: usize) {
    let in_flight: Arc<Mutex<HashSet<SocketAddr>>> = Arc::new(Mutex::new(HashSet::new()));
    let mut backoff_until: HashMap<SocketAddr, Instant> = HashMap::new();
    let mut backoff_ms: HashMap<SocketAddr, u64> = HashMap::new();

    loop {
        if handle.cancel.is_cancelled() || handle.ctx.is_removed() {
            break;
        }
        if handle.ctx.is_paused() {
            backoff_until.clear();
            backoff_ms.clear();
            tokio::select! {
                _ = handle.cancel.cancelled() => break,
                _ = handle.ctx.pause_notify.notified() => continue,
                _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
            }
        }

        let live = handle.ctx.live_peer_count();
        let active_dials = in_flight.lock().len();
        if live + active_dials < max_connections {
            let candidates = handle.ctx.known_peers.lock().clone();
            let now = Instant::now();
            for addr in candidates {
                if handle.ctx.live_peer_count() + in_flight.lock().len() >= max_connections {
                    break;
                }
                if in_flight.lock().contains(&addr) {
                    continue;
                }
                if let Some(until) = backoff_until.get(&addr)
                    && now < *until
                {
                    continue;
                }
                let prev_ms = backoff_ms.get(&addr).copied().unwrap_or(0);
                let next_ms = if prev_ms == 0 {
                    250
                } else {
                    (prev_ms * 2).min(5_000)
                };
                backoff_ms.insert(addr, next_ms);
                backoff_until.insert(addr, now + Duration::from_millis(next_ms));

                in_flight.lock().insert(addr);
                let ctx = Arc::clone(&handle.ctx);
                let cancel = handle.cancel.clone();
                let set = Arc::clone(&in_flight);
                tokio::spawn(async move {
                    run_outbound_peer(ctx, addr, cancel).await;
                    set.lock().remove(&addr);
                });
            }
        }

        tokio::select! {
            _ = handle.cancel.cancelled() => break,
            _ = handle.ctx.peer_wake.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
    }
}

async fn run_discovery_loop(sess: Arc<BtSession>, handle: Arc<TorrentHandle>) {
    let mut tracker_next: HashMap<String, Instant> = HashMap::new();
    let mut tracker_started: HashSet<String> = HashSet::new();
    let mut dht_next = Instant::now();
    let dht_in_flight = Arc::new(AtomicBool::new(false));
    let mut lsd_next = Instant::now();

    loop {
        if handle.cancel.is_cancelled() || handle.ctx.is_removed() || sess.cancel.is_cancelled() {
            break;
        }
        if handle.ctx.is_paused() {
            tokio::select! {
                _ = handle.cancel.cancelled() => break,
                _ = handle.ctx.pause_notify.notified() => continue,
                _ = tokio::time::sleep(Duration::from_millis(250)) => continue,
            }
        }

        let now = Instant::now();
        if sess.lsd.is_some() && now >= lsd_next {
            if let Some(addr) = sess.listen_addr {
                LsdHandle::announce(addr.port(), handle.info_hash()).await;
            }
            lsd_next = now + Duration::from_secs(60);
        }

        if let Some(dht) = &sess.dht
            && now >= dht_next
            && !dht_in_flight.swap(true, Ordering::AcqRel)
        {
            let dht_c = Arc::clone(dht);
            let h_c = Arc::clone(&handle);
            let port = sess.listen_addr.map(|a| a.port());
            let flag = Arc::clone(&dht_in_flight);
            tokio::spawn(async move {
                let peers = dht_c
                    .lookup_peers(h_c.info_hash(), port, &[], Duration::from_secs(3))
                    .await;
                if !peers.is_empty() {
                    h_c.add_peers(&peers);
                }
                flag.store(false, Ordering::Release);
            });
            dht_next = Instant::now() + Duration::from_secs(60);
        }

        if sess.trackers_enabled.load(Ordering::Acquire) {
            let trackers = handle.trackers.lock().clone();
            let port = sess.listen_addr.map_or(6881, |a| a.port());
            let total = handle.total_bytes();
            let dl = handle.ctx.downloaded_bytes.load(Ordering::Acquire);
            let ul = handle.ctx.uploaded_bytes.load(Ordering::Acquire);
            let left = total.saturating_sub(dl);

            for tr in trackers {
                let due = tracker_next.get(&tr).copied().unwrap_or(now);
                if now < due {
                    continue;
                }
                let event = if tracker_started.contains(&tr) {
                    TrackerEvent::None
                } else {
                    TrackerEvent::Started
                };
                let params = AnnounceParams {
                    info_hash: handle.info_hash(),
                    peer_id: sess.our_peer_id,
                    port,
                    uploaded: ul,
                    downloaded: dl,
                    left,
                    event,
                    numwant: 50,
                };
                let res = if tr.starts_with("http://") || tr.starts_with("https://") {
                    announce_http(&tr, &params, Some(Duration::from_secs(5))).await
                } else if tr.starts_with("udp://") {
                    announce_udp(&tr, &params, Some(Duration::from_secs(5))).await
                } else {
                    continue;
                };
                match res {
                    Ok(resp) => {
                        tracker_started.insert(tr.clone());
                        if !resp.peers.is_empty() {
                            handle.add_peers(&resp.peers);
                        }
                        let wait = resp.min_interval_secs.unwrap_or(resp.interval_secs).max(30);
                        tracker_next.insert(tr, Instant::now() + Duration::from_secs(wait));
                    }
                    Err(_) => {
                        tracker_next.insert(tr, Instant::now() + Duration::from_secs(60));
                    }
                }
            }
        }

        tokio::select! {
            _ = handle.cancel.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
    }

    if sess.trackers_enabled.load(Ordering::Acquire) && !tracker_started.is_empty() {
        let port = sess.listen_addr.map_or(6881, |a| a.port());
        let total = handle.total_bytes();
        let dl = handle.ctx.downloaded_bytes.load(Ordering::Acquire);
        let ul = handle.ctx.uploaded_bytes.load(Ordering::Acquire);
        let params = AnnounceParams {
            info_hash: handle.info_hash(),
            peer_id: sess.our_peer_id,
            port,
            uploaded: ul,
            downloaded: dl,
            left: total.saturating_sub(dl),
            event: TrackerEvent::Stopped,
            numwant: 0,
        };
        for tr in tracker_started {
            if tr.starts_with("http://") || tr.starts_with("https://") {
                let _ = announce_http(&tr, &params, Some(Duration::from_millis(500))).await;
            } else if tr.starts_with("udp://") {
                let _ = announce_udp(&tr, &params, Some(Duration::from_millis(500))).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::create_torrent_bytes;
    use tokio::io::AsyncReadExt;

    #[tokio::test(flavor = "multi_thread")]
    async fn loopback_session_resolve_seek_evict_and_refetch_without_readd() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("movie.mkv");
        let total = 512 * 1024usize;
        let payload: Vec<u8> = (0..total)
            .map(|i| (i.wrapping_mul(31) % 251) as u8)
            .collect();
        std::fs::write(&file, &payload).unwrap();

        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let seeder_cache = PieceCache::new(dir.path().join("s_cache"), 2 * 1024 * 1024).unwrap();
        let seeder = BtSession::new(
            BtSessionConfig {
                storage_dir: dir.path().join("seeder"),
                enabled: true,
                cache_max_bytes: 2 * 1024 * 1024,
                max_connections: 16,
                seeding_enabled: true,
                max_upload_bps: None,
                seed_ratio_limit: 0.0,
                dht_enabled: false,
                lsd_enabled: false,
                trackers_enabled: false,
                listen_port: Some(0),
                request_window: 32,
            },
            seeder_cache,
            Arc::new(Notify::new()),
        )
        .await
        .unwrap();
        seeder
            .seed_local_directory(created.torrent_bytes.clone(), &created.output_folder)
            .await
            .unwrap();
        let seeder_addr = seeder.listen_addr().unwrap();
        let dial_addr = SocketAddr::from(([127, 0, 0, 1], seeder_addr.port()));

        let leech_cache = PieceCache::new(dir.path().join("l_cache"), 128 * 1024).unwrap();
        let leecher = BtSession::new(
            BtSessionConfig {
                storage_dir: dir.path().join("leecher"),
                enabled: true,
                cache_max_bytes: 128 * 1024,
                max_connections: 16,
                seeding_enabled: false,
                max_upload_bps: None,
                seed_ratio_limit: 1.0,
                dht_enabled: false,
                lsd_enabled: false,
                trackers_enabled: false,
                listen_port: Some(0),
                request_window: 32,
            },
            Arc::clone(&leech_cache),
            Arc::new(Notify::new()),
        )
        .await
        .unwrap();

        let handle = tokio::time::timeout(
            Duration::from_secs(10),
            leecher.resolve_magnet(
                &created.magnet,
                &[dial_addr],
                &[],
                Some(vec![0]),
                Duration::from_secs(10),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        // Read head [0..64 KiB)
        let mut r1 = handle
            .open_range_reader(0, 0, 65_535, CancellationToken::new(), || {})
            .unwrap();
        let mut got1 = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), r1.read_to_end(&mut got1))
            .await
            .unwrap()
            .unwrap();
        drop(r1);
        assert_eq!(got1, payload[..65_536]);

        // Read tail [256 KiB .. 512 KiB) -> evicts piece 0 under 128 KiB cap
        let mut r2 = handle
            .open_range_reader(
                0,
                262_144,
                (total - 1) as u64,
                CancellationToken::new(),
                || {},
            )
            .unwrap();
        let mut got2 = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), r2.read_to_end(&mut got2))
            .await
            .unwrap()
            .unwrap();
        drop(r2);
        assert_eq!(got2, payload[262_144..]);
        assert!(leech_cache.cache_bytes() <= 128 * 1024);

        // Seek back to evicted piece 0 -> transparently re-fetched on same live handle
        let mut r3 = handle
            .open_range_reader(0, 0, 32_767, CancellationToken::new(), || {})
            .unwrap();
        let mut got3 = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), r3.read_to_end(&mut got3))
            .await
            .unwrap()
            .unwrap();
        drop(r3);
        assert_eq!(got3, payload[..32_768]);

        leecher.shutdown().await;
        seeder.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn open_range_reader_rejects_invalid_ranges_and_handles_zero_buf() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bounds.mkv");
        let payload = vec![0x66u8; 65_536];
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();

        let cache = PieceCache::new(dir.path().join("cache"), 512 * 1024).unwrap();
        let sess = BtSession::new(
            BtSessionConfig {
                storage_dir: dir.path().join("sess"),
                enabled: true,
                cache_max_bytes: 512 * 1024,
                max_connections: 16,
                seeding_enabled: true,
                max_upload_bps: None,
                seed_ratio_limit: 0.0,
                dht_enabled: false,
                lsd_enabled: false,
                trackers_enabled: false,
                listen_port: Some(0),
                request_window: 16,
            },
            cache,
            Arc::new(Notify::new()),
        )
        .await
        .unwrap();
        let handle = sess
            .seed_local_directory(created.torrent_bytes, &created.output_folder)
            .await
            .unwrap();

        assert!(
            handle
                .open_range_reader(0, 100, 50, CancellationToken::new(), || {})
                .is_err()
        );
        assert!(
            handle
                .open_range_reader(0, 0, 65_536, CancellationToken::new(), || {})
                .is_err()
        );
        assert!(
            handle
                .open_range_reader(0, 0, u64::MAX, CancellationToken::new(), || {})
                .is_err()
        );
        assert!(
            handle
                .open_range_reader(65_536, 0, 0, CancellationToken::new(), || {})
                .is_err()
        );

        let mut reader = handle
            .open_range_reader(0, 0, 15, CancellationToken::new(), || {})
            .unwrap();
        let mut zero_buf = [];
        let n = tokio::time::timeout(Duration::from_secs(2), reader.read(&mut zero_buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0);

        let mut full = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), reader.read_to_end(&mut full))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(full, payload[..16]);
        drop(reader);
        sess.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spoofed_metadata_size_peer_does_not_wedge_honest_peer() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("honest.mkv");
        let payload = vec![0x7Au8; 65_536];
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();

        // Honest seeder
        let seeder_cache = PieceCache::new(dir.path().join("s_cache"), 512 * 1024).unwrap();
        let seeder = BtSession::new(
            BtSessionConfig {
                storage_dir: dir.path().join("seeder"),
                enabled: true,
                cache_max_bytes: 512 * 1024,
                max_connections: 16,
                seeding_enabled: true,
                max_upload_bps: None,
                seed_ratio_limit: 0.0,
                dht_enabled: false,
                lsd_enabled: false,
                trackers_enabled: false,
                listen_port: Some(0),
                request_window: 16,
            },
            seeder_cache,
            Arc::new(Notify::new()),
        )
        .await
        .unwrap();
        seeder
            .seed_local_directory(created.torrent_bytes.clone(), &created.output_folder)
            .await
            .unwrap();
        let honest_addr = SocketAddr::from(([127, 0, 0, 1], seeder.listen_addr().unwrap().port()));

        // Malicious peer sends bogus metadata_size = 99999 and stalls without answering ut_metadata
        let spoof_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let spoof_addr = spoof_listener.local_addr().unwrap();
        let ih = created.info_hash;
        let spoof_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = spoof_listener.accept().await {
                let _ = Handshake::read_from(&mut stream).await;
                let hs = Handshake::new(ih, [0x99; 20], false);
                let _ = hs.write_to(&mut stream).await;
                let ext = crate::wire::ExtHandshake {
                    ut_metadata: Some(1),
                    ut_pex: None,
                    metadata_size: Some(99_999),
                    listen_port: None,
                    client: Some("spoofer".to_owned()),
                    reqq: None,
                };
                let frame = crate::wire::PeerMessage::Extended {
                    ext_id: crate::wire::EXT_HANDSHAKE_ID,
                    payload: ext.encode(),
                }
                .encode();
                let _ = stream.write_all(&frame).await;
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });

        let leech_cache = PieceCache::new(dir.path().join("l_cache"), 512 * 1024).unwrap();
        let leecher = BtSession::new(
            BtSessionConfig {
                storage_dir: dir.path().join("leecher"),
                enabled: true,
                cache_max_bytes: 512 * 1024,
                max_connections: 16,
                seeding_enabled: false,
                max_upload_bps: None,
                seed_ratio_limit: 1.0,
                dht_enabled: false,
                lsd_enabled: false,
                trackers_enabled: false,
                listen_port: Some(0),
                request_window: 16,
            },
            leech_cache,
            Arc::new(Notify::new()),
        )
        .await
        .unwrap();

        let handle = tokio::time::timeout(
            Duration::from_secs(10),
            leecher.resolve_magnet(
                &created.magnet,
                &[spoof_addr, honest_addr],
                &[],
                Some(vec![0]),
                Duration::from_secs(10),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(handle.info_hash(), ih);

        spoof_task.abort();
        leecher.shutdown().await;
        seeder.shutdown().await;
    }
}
