use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::metainfo::{InfoHash, TorrentMetadata};
use crate::pex::PexMessage;
use crate::piece_store::{PieceCache, PieceStatus, TorrentPieceStore};
use crate::scheduler::PieceScheduler;
use crate::ut_metadata::{MetadataCollectorPool, UtMetadataMsg, serve_metadata_slice};
use crate::wire::{EXT_HANDSHAKE_ID, ExtHandshake, Handshake, PeerMessage};

const OUR_UT_METADATA_ID: u8 = 1;
const OUR_UT_PEX_ID: u8 = 2;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(60);
const SCHED_TICK_INTERVAL: Duration = Duration::from_millis(250);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BITFIELD_PIECES: usize = 1_048_576;

pub struct UploadRateLimiter {
    bps: AtomicU64,
    state: Mutex<(f64, tokio::time::Instant)>,
}

impl UploadRateLimiter {
    pub fn new(bps: Option<u32>) -> Self {
        let rate = bps.map_or(0, u64::from);
        Self {
            bps: AtomicU64::new(rate),
            state: Mutex::new((rate as f64, tokio::time::Instant::now())),
        }
    }

    pub fn set_bps(&self, bps: Option<u32>) {
        let rate = bps.map_or(0, u64::from);
        self.bps.store(rate, Ordering::Release);
        let mut st = self.state.lock();
        st.0 = rate as f64;
        st.1 = tokio::time::Instant::now();
    }

    pub async fn acquire(&self, bytes: usize) {
        let rate = self.bps.load(Ordering::Acquire);
        if rate == 0 || bytes == 0 {
            return;
        }
        let need = bytes as f64;
        loop {
            let wait_ms = {
                let mut st = self.state.lock();
                let now = tokio::time::Instant::now();
                let elapsed = now.duration_since(st.1).as_secs_f64();
                st.1 = now;
                let rate_f = rate as f64;
                st.0 = (st.0 + elapsed * rate_f).min(rate_f.max(65_536.0));
                if st.0 >= need {
                    st.0 -= need;
                    0u64
                } else {
                    let deficit = need - st.0;
                    let secs = (deficit / rate_f).clamp(0.001, 1.0);
                    (secs * 1000.0).ceil() as u64
                }
            };
            if wait_ms == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        }
    }
}

pub enum PeerOutMsg {
    Wire(PeerMessage),
    UploadPiece { index: u32, begin: u32, data: Bytes },
}

pub struct LivePeerHandle {
    pub tx: mpsc::UnboundedSender<PeerOutMsg>,
    pub uploaded_bytes: AtomicU64,
    pub peer_id: Mutex<Option<[u8; 20]>>,
}

pub struct MetadataWaitState {
    pub collector: Mutex<MetadataCollectorPool>,
    pub parsed_meta: Mutex<Option<TorrentMetadata>>,
    pub meta: parking_lot::RwLock<Option<Arc<TorrentMetaRuntime>>>,
    pub notify: Arc<Notify>,
}

pub struct TorrentMetaRuntime {
    pub metadata: TorrentMetadata,
    pub store: Arc<TorrentPieceStore>,
    pub scheduler: Arc<PieceScheduler>,
}

pub struct TorrentContext {
    pub info_hash: InfoHash,
    pub our_peer_id: [u8; 20],
    pub listen_port: Option<u16>,
    pub dht_enabled: bool,
    pub request_window: usize,
    pub cache: Arc<PieceCache>,
    pub cache_max_bytes: Arc<AtomicU64>,
    pub initial_only_files: Mutex<Option<Vec<usize>>>,
    pub seeding_enabled: Arc<AtomicBool>,
    pub paused: AtomicBool,
    pub removed: AtomicBool,
    pub uploaded_bytes: AtomicU64,
    pub downloaded_bytes: AtomicU64,
    pub active_readers: AtomicUsize,
    pub prewarm_active: AtomicUsize,
    pub sched_wake: Arc<Notify>,
    pub seeding_wake: Arc<Notify>,
    pub pause_notify: Arc<Notify>,
    pub meta_state: MetadataWaitState,
    pub peers: DashMap<u64, Arc<LivePeerHandle>>,
    pub known_peers: Mutex<Vec<SocketAddr>>,
    pub peer_wake: Arc<Notify>,
    pub rate_limiter: Arc<UploadRateLimiter>,
    pub next_peer_id: AtomicU64,
}

impl TorrentContext {
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    pub fn is_removed(&self) -> bool {
        self.removed.load(Ordering::Acquire)
    }

    pub fn has_active_demand(&self) -> bool {
        if self.active_readers.load(Ordering::Acquire) + self.prewarm_active.load(Ordering::Acquire)
            > 0
        {
            return true;
        }
        self.meta_state
            .meta
            .read()
            .as_ref()
            .is_some_and(|m| m.scheduler.has_active_demand())
    }

    pub fn add_known_peers(&self, addrs: &[SocketAddr]) {
        let mut list = self.known_peers.lock();
        let mut added = false;
        for &a in addrs {
            if a.port() != 0 && !list.contains(&a) {
                list.push(a);
                added = true;
            }
        }
        if added {
            self.peer_wake.notify_waiters();
        }
    }

    pub fn drop_all_peers(&self) {
        let ids: Vec<u64> = self.peers.iter().map(|r| *r.key()).collect();
        for id in ids {
            self.peers.remove(&id);
        }
        self.pause_notify.notify_waiters();
    }

    pub fn live_peer_count(&self) -> usize {
        self.peers.len()
    }

    pub fn has_zero_upload_peer(&self) -> bool {
        self.peers
            .iter()
            .any(|p| p.uploaded_bytes.load(Ordering::Acquire) == 0)
    }
}

pub async fn run_outbound_peer(
    ctx: Arc<TorrentContext>,
    addr: SocketAddr,
    cancel: CancellationToken,
) {
    let connect_res = tokio::select! {
        _ = cancel.cancelled() => return,
        _ = ctx.pause_notify.notified(), if ctx.is_paused() => return,
        res = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)) => res,
    };
    let Ok(Ok(stream)) = connect_res else {
        return;
    };
    let _ = stream.set_nodelay(true);
    run_peer_session(ctx, stream, addr, None, cancel).await;
}

pub async fn run_inbound_peer(
    ctx: Arc<TorrentContext>,
    stream: TcpStream,
    addr: SocketAddr,
    remote_hs: Handshake,
    cancel: CancellationToken,
) {
    let _ = stream.set_nodelay(true);
    run_peer_session(ctx, stream, addr, Some(remote_hs), cancel).await;
}

async fn run_peer_session(
    ctx: Arc<TorrentContext>,
    stream: TcpStream,
    _addr: SocketAddr,
    inbound_hs: Option<Handshake>,
    cancel: CancellationToken,
) {
    if ctx.is_paused() || ctx.is_removed() || cancel.is_cancelled() {
        return;
    }

    let (mut reader, mut writer) = stream.into_split();
    let our_hs = Handshake::new(ctx.info_hash, ctx.our_peer_id, ctx.dht_enabled);

    let remote_hs = if let Some(hs) = inbound_hs {
        if our_hs.write_to(&mut writer).await.is_err() {
            return;
        }
        hs
    } else {
        if our_hs.write_to(&mut writer).await.is_err() {
            return;
        }
        match tokio::time::timeout(CONNECT_TIMEOUT, Handshake::read_from(&mut reader)).await {
            Ok(Ok(hs)) => hs,
            _ => return,
        }
    };

    if remote_hs.info_hash != ctx.info_hash || remote_hs.peer_id == ctx.our_peer_id {
        return;
    }

    // Deduplicate connections to the same peer_id
    for entry in ctx.peers.iter() {
        if *entry.peer_id.lock() == Some(remote_hs.peer_id) {
            return;
        }
    }

    let peer_id = ctx.next_peer_id.fetch_add(1, Ordering::AcqRel);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<PeerOutMsg>();
    let handle = Arc::new(LivePeerHandle {
        tx: out_tx.clone(),
        uploaded_bytes: AtomicU64::new(0),
        peer_id: Mutex::new(Some(remote_hs.peer_id)),
    });
    ctx.peers.insert(peer_id, Arc::clone(&handle));

    let conn_cancel = cancel.child_token();

    // Writer task handles wire framing & upload rate limiting without blocking reads
    let ctx_w = Arc::clone(&ctx);
    let handle_w = Arc::clone(&handle);
    let cancel_w = conn_cancel.clone();
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_w.cancelled() => break,
                _ = ctx_w.pause_notify.notified(), if ctx_w.is_paused() || ctx_w.is_removed() => break,
                msg = out_rx.recv() => {
                    let Some(m) = msg else { break; };
                    if ctx_w.is_paused() || ctx_w.is_removed() {
                        break;
                    }
                    let mut upload_len = None;
                    let frame = match m {
                        PeerOutMsg::Wire(pm) => pm.encode(),
                        PeerOutMsg::UploadPiece { index, begin, data } => {
                            ctx_w.rate_limiter.acquire(data.len()).await;
                            if ctx_w.is_paused() || ctx_w.is_removed() {
                                break;
                            }
                            upload_len = Some(data.len() as u64);
                            PeerMessage::Piece { index, begin, data }.encode()
                        }
                    };
                    if writer.write_all(&frame).await.is_err() {
                        break;
                    }
                    if let Some(n) = upload_len {
                        let _ = writer.flush().await;
                        ctx_w.uploaded_bytes.fetch_add(n, Ordering::AcqRel);
                        handle_w.uploaded_bytes.fetch_add(n, Ordering::AcqRel);
                        ctx_w.seeding_wake.notify_one();
                    }
                }
            }
        }
        cancel_w.cancel();
    });

    // Dedicated reader task ensures PeerMessage::read_from is never cancelled mid-frame by select!
    let (in_tx, mut in_rx) = mpsc::channel::<anyhow::Result<PeerMessage>>(64);
    let cancel_r = conn_cancel.clone();
    let reader_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_r.cancelled() => break,
                frame = PeerMessage::read_from(&mut reader) => {
                    let is_err = frame.is_err();
                    if in_tx.send(frame).await.is_err() || is_err {
                        break;
                    }
                }
            }
        }
    });

    if remote_hs.supports_extensions() {
        let meta_size = ctx
            .meta_state
            .meta
            .read()
            .as_ref()
            .map(|m| m.metadata.raw_info.len() as u64);
        let ext = ExtHandshake {
            ut_metadata: Some(OUR_UT_METADATA_ID),
            ut_pex: Some(OUR_UT_PEX_ID),
            metadata_size: meta_size,
            listen_port: ctx.listen_port,
            client: Some("peartube-bt/0.1".to_owned()),
            reqq: Some(ctx.request_window as u32),
        };
        let _ = out_tx.send(PeerOutMsg::Wire(PeerMessage::Extended {
            ext_id: EXT_HANDSHAKE_ID,
            payload: ext.encode(),
        }));
    }

    let mut sent_initial_bitfield = false;
    if let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() {
        let bf = meta_rt.store.bitfield_bytes();
        if bf.iter().any(|&b| b != 0) {
            let _ = out_tx.send(PeerOutMsg::Wire(PeerMessage::Bitfield(bf)));
        }
        sent_initial_bitfield = true;
    }

    let mut am_choking = true;
    if !ctx.is_paused() && (ctx.seeding_enabled.load(Ordering::Acquire) || ctx.has_active_demand())
    {
        am_choking = false;
        let _ = out_tx.send(PeerOutMsg::Wire(PeerMessage::Unchoke));
    }

    let mut state = PeerConnState {
        peer_id,
        out_tx: out_tx.clone(),
        peer_choking: true,
        am_choking,
        am_interested: false,
        peer_interested: false,
        peer_has: Vec::new(),
        remote_ut_metadata: None,
        remote_ut_pex: None,
        remote_meta_size: None,
        sent_initial_bitfield,
        requested_meta_slices: HashSet::new(),
    };

    let mut keepalive_tick = tokio::time::interval(KEEPALIVE_INTERVAL);
    keepalive_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut sched_tick = tokio::time::interval(SCHED_TICK_INTERVAL);
    sched_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        if ctx.is_paused() || ctx.is_removed() || conn_cancel.is_cancelled() {
            break;
        }
        let meta_notify = Arc::clone(&ctx.meta_state.notify);
        let sched_wake = Arc::clone(&ctx.sched_wake);
        let pause_notify = Arc::clone(&ctx.pause_notify);

        tokio::select! {
            _ = conn_cancel.cancelled() => break,
            _ = pause_notify.notified() => {
                if ctx.is_paused() || ctx.is_removed() {
                    break;
                }
            }
            _ = meta_notify.notified() => {
                state.on_metadata_ready(&ctx);
                state.maybe_retry_metadata(&ctx);
                state.update_choke_state(&ctx);
                state.maybe_schedule(&ctx);
            }
            _ = sched_wake.notified() => {
                state.on_metadata_ready(&ctx);
                state.maybe_retry_metadata(&ctx);
                state.update_choke_state(&ctx);
                state.maybe_schedule(&ctx);
            }
            _ = sched_tick.tick() => {
                state.on_metadata_ready(&ctx);
                state.maybe_retry_metadata(&ctx);
                state.update_choke_state(&ctx);
                state.maybe_schedule(&ctx);
            }
            _ = keepalive_tick.tick() => {
                let _ = state.out_tx.send(PeerOutMsg::Wire(PeerMessage::KeepAlive));
            }
            frame = in_rx.recv() => {
                match frame {
                    Some(Ok(msg)) => {
                        if !state.handle_message(&ctx, msg) {
                            break;
                        }
                    }
                    Some(Err(_)) | None => break,
                }
            }
        }
    }

    conn_cancel.cancel();
    if let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() {
        meta_rt.scheduler.disconnect_peer(peer_id);
    }
    ctx.peers.remove(&peer_id);
    if ctx.meta_state.meta.read().is_none() {
        ctx.sched_wake.notify_waiters();
    }
    drop(out_tx);
    writer_task.abort();
    reader_task.abort();
}

struct PeerConnState {
    peer_id: u64,
    out_tx: mpsc::UnboundedSender<PeerOutMsg>,
    peer_choking: bool,
    am_choking: bool,
    am_interested: bool,
    peer_interested: bool,
    peer_has: Vec<bool>,
    remote_ut_metadata: Option<u8>,
    remote_ut_pex: Option<u8>,
    remote_meta_size: Option<u64>,
    sent_initial_bitfield: bool,
    requested_meta_slices: HashSet<u32>,
}

impl PeerConnState {
    fn on_metadata_ready(&mut self, ctx: &TorrentContext) {
        if self.sent_initial_bitfield {
            return;
        }
        if let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() {
            let bf = meta_rt.store.bitfield_bytes();
            if bf.iter().any(|&b| b != 0) {
                let _ = self
                    .out_tx
                    .send(PeerOutMsg::Wire(PeerMessage::Bitfield(bf)));
            }
            let num_pieces = meta_rt.metadata.layout.num_pieces as usize;
            self.peer_has.resize(num_pieces, false);
            self.sent_initial_bitfield = true;
        }
    }

    fn update_choke_state(&mut self, ctx: &TorrentContext) {
        if ctx.is_paused() {
            return;
        }
        let should_unchoke = ctx.seeding_enabled.load(Ordering::Acquire) || ctx.has_active_demand();
        if should_unchoke && self.am_choking && self.peer_interested {
            self.am_choking = false;
            let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Unchoke));
        } else if !should_unchoke && !self.am_choking {
            self.am_choking = true;
            let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Choke));
        }
    }

    fn maybe_retry_metadata(&mut self, ctx: &TorrentContext) {
        if ctx.meta_state.meta.read().is_some() {
            return;
        }
        if let Some(meta_sz) = self.remote_meta_size {
            self.request_missing_metadata(ctx, meta_sz);
        }
    }

    fn handle_message(&mut self, ctx: &TorrentContext, msg: PeerMessage) -> bool {
        match msg {
            PeerMessage::KeepAlive | PeerMessage::Port(_) => {}
            PeerMessage::Choke => {
                self.peer_choking = true;
                if let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() {
                    meta_rt.scheduler.disconnect_peer(self.peer_id);
                }
            }
            PeerMessage::Unchoke => {
                self.peer_choking = false;
                self.maybe_schedule(ctx);
            }
            PeerMessage::Interested => {
                self.peer_interested = true;
                if self.am_choking
                    && !ctx.is_paused()
                    && (ctx.seeding_enabled.load(Ordering::Acquire) || ctx.has_active_demand())
                {
                    self.am_choking = false;
                    let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Unchoke));
                }
            }
            PeerMessage::NotInterested => {
                self.peer_interested = false;
            }
            PeerMessage::Have(piece_idx) => {
                let idx = piece_idx as usize;
                let known_pieces = ctx
                    .meta_state
                    .meta
                    .read()
                    .as_ref()
                    .map(|m| m.metadata.layout.num_pieces as usize);
                let max_allowed = known_pieces.unwrap_or(MAX_BITFIELD_PIECES);
                if idx >= max_allowed {
                    return true;
                }
                if idx >= self.peer_has.len() {
                    let target_len = known_pieces.unwrap_or(idx + 1);
                    self.peer_has.resize(target_len, false);
                }
                self.peer_has[idx] = true;
                self.maybe_schedule(ctx);
            }
            PeerMessage::Bitfield(bits) => {
                let total_bits = bits.len().saturating_mul(8);
                let num_pieces = ctx
                    .meta_state
                    .meta
                    .read()
                    .as_ref()
                    .map_or(total_bits.min(MAX_BITFIELD_PIECES), |m| {
                        m.metadata.layout.num_pieces as usize
                    });
                self.peer_has = vec![false; num_pieces];
                for (i, slot) in self.peer_has.iter_mut().enumerate() {
                    let byte_idx = i / 8;
                    let bit_idx = 7 - (i % 8);
                    if let Some(&b) = bits.get(byte_idx) {
                        *slot = (b & (1 << bit_idx)) != 0;
                    }
                }
                self.maybe_schedule(ctx);
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                self.handle_upload_request(ctx, index, begin, length);
            }
            PeerMessage::Piece { index, begin, data } => {
                self.handle_piece_block(ctx, index, begin, &data);
            }
            PeerMessage::Cancel { .. } => {}
            PeerMessage::Extended { ext_id, payload } => {
                self.handle_extended(ctx, ext_id, &payload);
            }
        }
        true
    }

    fn handle_upload_request(&mut self, ctx: &TorrentContext, index: u32, begin: u32, length: u32) {
        if ctx.is_paused() || length == 0 || length > 32_768 {
            return;
        }
        if !ctx.seeding_enabled.load(Ordering::Acquire) && !ctx.has_active_demand() {
            ctx.seeding_wake.notify_one();
            return;
        }
        let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() else {
            return;
        };
        if meta_rt.store.piece_status(index) != PieceStatus::Verified {
            return;
        }
        let mut buf = vec![0u8; length as usize];
        if meta_rt
            .store
            .read_slice(index, begin as usize, &mut buf)
            .unwrap_or(false)
        {
            let _ = self.out_tx.send(PeerOutMsg::UploadPiece {
                index,
                begin,
                data: Bytes::from(buf),
            });
        }
    }

    fn handle_piece_block(&mut self, ctx: &TorrentContext, index: u32, begin: u32, data: &[u8]) {
        ctx.downloaded_bytes
            .fetch_add(data.len() as u64, Ordering::AcqRel);
        let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() else {
            return;
        };
        let res = meta_rt
            .scheduler
            .on_block_received(self.peer_id, index, begin, data);
        for (other_pid, key) in res.cancel_peers {
            if let Some(other) = ctx.peers.get(&other_pid) {
                let _ = other.tx.send(PeerOutMsg::Wire(PeerMessage::Cancel {
                    index: key.piece,
                    begin: key.begin,
                    length: key.length,
                }));
            }
        }
        if let Some(verified) = res.verified_piece {
            for peer in ctx.peers.iter() {
                if *peer.key() != self.peer_id {
                    let _ = peer.tx.send(PeerOutMsg::Wire(PeerMessage::Have(verified)));
                }
            }
            ctx.sched_wake.notify_waiters();
        } else if res.hash_failed {
            ctx.sched_wake.notify_waiters();
        }
        self.maybe_schedule(ctx);
    }

    fn handle_extended(&mut self, ctx: &TorrentContext, ext_id: u8, payload: &[u8]) {
        if ext_id == EXT_HANDSHAKE_ID {
            let Ok(hs) = ExtHandshake::decode(payload) else {
                return;
            };
            self.remote_ut_metadata = hs.ut_metadata;
            self.remote_ut_pex = hs.ut_pex;
            self.remote_meta_size = hs.metadata_size;
            if let Some(meta_sz) = hs.metadata_size {
                self.request_missing_metadata(ctx, meta_sz);
            }
            return;
        }

        if ext_id == OUR_UT_METADATA_ID {
            let Ok(msg) = UtMetadataMsg::decode(payload) else {
                return;
            };
            match msg {
                UtMetadataMsg::Request { piece } => {
                    if ctx.is_paused() {
                        return;
                    }
                    let Some(remote_id) = self.remote_ut_metadata else {
                        return;
                    };
                    let raw_info = ctx
                        .meta_state
                        .meta
                        .read()
                        .as_ref()
                        .map(|m| m.metadata.raw_info.clone());
                    if let Some(raw) = raw_info
                        && let Some(reply) = serve_metadata_slice(&raw, piece)
                    {
                        let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Extended {
                            ext_id: remote_id,
                            payload: reply.encode(),
                        }));
                    }
                }
                UtMetadataMsg::Data {
                    piece,
                    total_size,
                    data,
                } => {
                    self.requested_meta_slices.remove(&piece);
                    if ctx.meta_state.meta.read().is_some() {
                        return;
                    }
                    let assembled = {
                        let mut col = ctx.meta_state.collector.lock();
                        col.push_slice(piece, total_size, data)
                    };
                    match assembled {
                        Ok(Some(metadata)) => {
                            {
                                let mut parsed = ctx.meta_state.parsed_meta.lock();
                                if parsed.is_none() {
                                    *parsed = Some(metadata.clone());
                                }
                            }
                            {
                                let mut slot = ctx.meta_state.meta.write();
                                if slot.is_none() {
                                    let only = ctx.initial_only_files.lock().clone();
                                    let store = TorrentPieceStore::new_streaming(
                                        metadata.clone(),
                                        Arc::clone(&ctx.cache),
                                        only.as_deref(),
                                    );
                                    let scheduler = Arc::new(PieceScheduler::new(
                                        Arc::clone(&store),
                                        Arc::clone(&ctx.cache_max_bytes),
                                    ));
                                    *slot = Some(Arc::new(TorrentMetaRuntime {
                                        metadata,
                                        store,
                                        scheduler,
                                    }));
                                }
                            }
                            ctx.meta_state.notify.notify_waiters();
                            ctx.sched_wake.notify_waiters();
                        }
                        Ok(None) => {}
                        Err(_) => {
                            self.requested_meta_slices.clear();
                            ctx.sched_wake.notify_waiters();
                        }
                    }
                }
                UtMetadataMsg::Reject { piece } => {
                    self.requested_meta_slices.remove(&piece);
                    ctx.sched_wake.notify_waiters();
                }
            }
            return;
        }

        if ext_id == OUR_UT_PEX_ID
            && let Ok(pex) = PexMessage::decode(payload)
            && !pex.added.is_empty()
        {
            ctx.add_known_peers(&pex.added);
        }
    }

    fn request_missing_metadata(&mut self, ctx: &TorrentContext, total_size: u64) {
        if ctx.meta_state.meta.read().is_some() {
            return;
        }
        let Some(remote_id) = self.remote_ut_metadata else {
            return;
        };
        let missing = {
            let mut col = ctx.meta_state.collector.lock();
            match col.missing_for_size(total_size) {
                Ok(m) => m,
                Err(_) => return,
            }
        };
        for piece in missing {
            if self.requested_meta_slices.insert(piece) {
                let req = UtMetadataMsg::Request { piece }.encode();
                let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Extended {
                    ext_id: remote_id,
                    payload: req,
                }));
            }
        }
    }

    fn maybe_schedule(&mut self, ctx: &TorrentContext) {
        if ctx.is_paused() {
            return;
        }
        let Some(meta_rt) = ctx.meta_state.meta.read().as_ref().cloned() else {
            return;
        };
        let want = meta_rt.scheduler.has_wanted_from_peer(&self.peer_has);
        if want && !self.am_interested {
            self.am_interested = true;
            let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Interested));
        } else if !want && self.am_interested {
            self.am_interested = false;
            let _ = self
                .out_tx
                .send(PeerOutMsg::Wire(PeerMessage::NotInterested));
        }
        if self.peer_choking {
            return;
        }
        for k in meta_rt.scheduler.stale_cancellations_for_peer(self.peer_id) {
            let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Cancel {
                index: k.piece,
                begin: k.begin,
                length: k.length,
            }));
        }
        let reqs = meta_rt.scheduler.pick_requests_for_peer(
            self.peer_id,
            &self.peer_has,
            ctx.request_window,
            Instant::now(),
        );
        for k in reqs {
            let _ = self.out_tx.send(PeerOutMsg::Wire(PeerMessage::Request {
                index: k.piece,
                begin: k.begin,
                length: k.length,
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::piece_store::PieceCache;

    #[tokio::test(flavor = "multi_thread")]
    async fn have_u32_max_is_ignored_without_oom() {
        let dir = tempfile::tempdir().unwrap();
        let cache = PieceCache::new(dir.path().join("pieces"), 64 * 1024).unwrap();
        let ih = InfoHash([0x44; 20]);
        let ctx = Arc::new(TorrentContext {
            info_hash: ih,
            our_peer_id: [0x11; 20],
            listen_port: None,
            dht_enabled: false,
            request_window: 16,
            cache,
            cache_max_bytes: Arc::new(AtomicU64::new(64 * 1024)),
            initial_only_files: Mutex::new(None),
            seeding_enabled: Arc::new(AtomicBool::new(false)),
            paused: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            uploaded_bytes: AtomicU64::new(0),
            downloaded_bytes: AtomicU64::new(0),
            active_readers: AtomicUsize::new(0),
            prewarm_active: AtomicUsize::new(0),
            sched_wake: Arc::new(Notify::new()),
            seeding_wake: Arc::new(Notify::new()),
            pause_notify: Arc::new(Notify::new()),
            meta_state: MetadataWaitState {
                collector: Mutex::new(MetadataCollectorPool::new(ih)),
                parsed_meta: Mutex::new(None),
                meta: parking_lot::RwLock::new(None),
                notify: Arc::new(Notify::new()),
            },
            peers: DashMap::new(),
            known_peers: Mutex::new(Vec::new()),
            peer_wake: Arc::new(Notify::new()),
            rate_limiter: Arc::new(UploadRateLimiter::new(None)),
            next_peer_id: AtomicU64::new(1),
        });

        let (tx, _rx) = mpsc::unbounded_channel();
        let mut state = PeerConnState {
            peer_id: 1,
            out_tx: tx,
            peer_choking: true,
            am_choking: true,
            am_interested: false,
            peer_interested: false,
            peer_has: Vec::new(),
            remote_ut_metadata: None,
            remote_ut_pex: None,
            remote_meta_size: None,
            sent_initial_bitfield: false,
            requested_meta_slices: HashSet::new(),
        };

        assert!(state.handle_message(&ctx, PeerMessage::Have(u32::MAX)));
        assert!(state.peer_has.is_empty());

        assert!(state.handle_message(&ctx, PeerMessage::Have(3)));
        assert_eq!(state.peer_has.len(), 4);
        assert!(state.peer_has[3]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn oversized_bitfield_bounded_before_and_after_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bf.mkv");
        std::fs::write(&file, vec![0x22u8; 64 * 1024]).unwrap();
        let created = crate::metainfo::create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let meta = crate::metainfo::parse_torrent_bytes(&created.torrent_bytes).unwrap();
        let ih = meta.info_hash;

        let cache = PieceCache::new(dir.path().join("pieces"), 256 * 1024).unwrap();
        let cap = Arc::new(AtomicU64::new(256 * 1024));
        let ctx = Arc::new(TorrentContext {
            info_hash: ih,
            our_peer_id: [0x12; 20],
            listen_port: None,
            dht_enabled: false,
            request_window: 16,
            cache: Arc::clone(&cache),
            cache_max_bytes: Arc::clone(&cap),
            initial_only_files: Mutex::new(None),
            seeding_enabled: Arc::new(AtomicBool::new(false)),
            paused: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            uploaded_bytes: AtomicU64::new(0),
            downloaded_bytes: AtomicU64::new(0),
            active_readers: AtomicUsize::new(0),
            prewarm_active: AtomicUsize::new(0),
            sched_wake: Arc::new(Notify::new()),
            seeding_wake: Arc::new(Notify::new()),
            pause_notify: Arc::new(Notify::new()),
            meta_state: MetadataWaitState {
                collector: Mutex::new(MetadataCollectorPool::new(ih)),
                parsed_meta: Mutex::new(None),
                meta: parking_lot::RwLock::new(None),
                notify: Arc::new(Notify::new()),
            },
            peers: DashMap::new(),
            known_peers: Mutex::new(Vec::new()),
            peer_wake: Arc::new(Notify::new()),
            rate_limiter: Arc::new(UploadRateLimiter::new(None)),
            next_peer_id: AtomicU64::new(1),
        });

        let (tx, _rx) = mpsc::unbounded_channel();
        let mut state = PeerConnState {
            peer_id: 1,
            out_tx: tx,
            peer_choking: true,
            am_choking: true,
            am_interested: false,
            peer_interested: false,
            peer_has: Vec::new(),
            remote_ut_metadata: None,
            remote_ut_pex: None,
            remote_meta_size: None,
            sent_initial_bitfield: false,
            requested_meta_slices: HashSet::new(),
        };

        // Pre-metadata oversized Bitfield (> MAX_BITFIELD_PIECES bits) is capped to MAX_BITFIELD_PIECES
        let huge_bf = Bytes::from(vec![0xffu8; (MAX_BITFIELD_PIECES / 8) + 1024]);
        assert!(state.handle_message(&ctx, PeerMessage::Bitfield(huge_bf.clone())));
        assert_eq!(state.peer_has.len(), MAX_BITFIELD_PIECES);

        // Post-metadata oversized Bitfield is capped to num_pieces (2)
        let store = TorrentPieceStore::new_streaming(meta.clone(), cache, None);
        let scheduler = Arc::new(PieceScheduler::new(Arc::clone(&store), cap));
        *ctx.meta_state.meta.write() = Some(Arc::new(TorrentMetaRuntime {
            metadata: meta,
            store,
            scheduler,
        }));
        assert!(state.handle_message(&ctx, PeerMessage::Bitfield(huge_bf)));
        assert_eq!(state.peer_has.len(), 2);
    }
}
