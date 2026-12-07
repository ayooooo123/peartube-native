//! Zero-gatekeeper peer-to-peer metadata & artwork query protocol (`peartube/meta-query/v1`).
//!
//! Exact Rust port of `src/meta-peer.js`: piggybacks on existing non-search-only Protomux
//! connections so any node with zero configured `metaSources` can pull compact cards, details,
//! and BLAKE2b-verified artwork from peers it already shares video channels with.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use compact_encoding::{Reader, Writer};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use protomux::{Channel, ChannelOptions, ChannelSender, Event, Mux, PairRequest, StreamInfo};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

use crate::meta_image::sniff_art_header;
use crate::meta_segments::{
    CachedSegmentsRecord, MAX_SEGMENTS_CACHE_BYTES, SegmentsQuery, decode_segments_cache_record,
    encode_segments_cache_record, now_ms, parse_segments_key,
};
use crate::meta_wire::{
    MAX_ART_BYTES, MetaCard, MetaDetail, art_hash_hex, art_mime_code, art_mime_from_code,
    canonical_meta_id, decode_card, decode_detail, encode_card, encode_detail,
};
use crate::node::network::ConnectionHandle;
use crate::protocol::is_hex64;

pub const META_QUERY_PROTOCOL: &str = "peartube/meta-query/v1";
pub const META_QUERY_VER: u8 = 1;
pub const KIND_CARD: u8 = 1;
pub const KIND_DETAIL: u8 = 2;
pub const KIND_ART: u8 = 3;
pub const KIND_SEGMENTS: u8 = 4;
pub const STATUS_NOT_FOUND: u8 = 0;
pub const STATUS_OK: u8 = 1;
pub const STATUS_BUSY: u8 = 2;
pub const STATUS_BAD: u8 = 3;

pub const MAX_REQ_BYTES: usize = 512;
pub const MAX_REQ_WIRE_BYTES: usize = 4096;
pub const MAX_RES_WIRE_BYTES: usize = MAX_ART_BYTES + 1024;

const WINDOW: Duration = Duration::from_secs(10);
const PER_PEER_LIMIT: usize = 30;
const NODE_LIMIT: usize = 120;
const MAX_PEER_STAMP_BUCKETS: usize = 256;
const MAX_INFLIGHT_ART: usize = 4;
const MAX_QUERY_PEERS: usize = 12;
const ART_WAVE_SIZE: usize = 3;
const CARD_TIMEOUT: Duration = Duration::from_secs(3);
const ART_TIMEOUT: Duration = Duration::from_secs(8);
const LRU_MAX: usize = 512;
const LRU_TTL: Duration = Duration::from_secs(5 * 60);
const NEG_CACHE_MAX: usize = 512;
const NEG_CACHE_TTL: Duration = Duration::from_secs(60);
const UNSUPPORTED_CONN_TTL: Duration = Duration::from_secs(60);

const MSG_KIND_REQ: u64 = 0;
const MSG_KIND_RES: u64 = 1;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

fn mux_id(mux: &Mux) -> u64 {
    std::ptr::from_ref::<StreamInfo>(mux.stream_info()) as usize as u64
}

fn peer_tag(hex: &str) -> String {
    let base = if hex.is_empty() { "unknown" } else { hex };
    let short: String = base.chars().take(12).collect();
    format!("peer:{short}")
}

// --- Wire structs & compact-encoding codecs (exact parity with src/meta-peer.js) ---

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaReq {
    pub ver: u8,
    pub req_id: u32,
    pub kind: u8,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaRes {
    pub ver: u8,
    pub req_id: u32,
    pub status: u8,
    pub mime: u8,
    pub width: u16,
    pub height: u16,
    pub payload: Vec<u8>,
}

impl MetaRes {
    pub fn empty(req_id: u32, status: u8) -> Self {
        Self {
            ver: META_QUERY_VER,
            req_id,
            status,
            mime: 0,
            width: 0,
            height: 0,
            payload: Vec::new(),
        }
    }
}

pub fn encode_meta_req(req_id: u32, kind: u8, key: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.uint8(META_QUERY_VER);
    w.uint32(req_id);
    w.uint8(kind);
    w.string(key);
    w.into_vec()
}

pub fn decode_meta_req(buf: &[u8]) -> Option<MetaReq> {
    if buf.len() < 7 || buf.len() > MAX_REQ_BYTES {
        return None;
    }
    let mut r = Reader::new(Bytes::copy_from_slice(buf));
    let ver = r.uint8().ok()?;
    if ver != META_QUERY_VER {
        return None;
    }
    let req_id = r.uint32().ok()?;
    let kind = r.uint8().ok()?;
    let key = r.string().ok()?;
    r.is_empty().then_some(MetaReq {
        ver,
        req_id,
        kind,
        key,
    })
}

pub fn encode_meta_res(res: &MetaRes) -> Vec<u8> {
    let mut w = Writer::new();
    w.uint8(META_QUERY_VER);
    w.uint32(res.req_id);
    w.uint8(res.status);
    w.uint8(res.mime);
    w.uint16(res.width);
    w.uint16(res.height);
    w.buffer(&res.payload);
    w.into_vec()
}

pub fn decode_meta_res(buf: &[u8]) -> Option<MetaRes> {
    if buf.len() < 12 || buf.len() > MAX_RES_WIRE_BYTES {
        return None;
    }
    let mut r = Reader::new(Bytes::copy_from_slice(buf));
    let ver = r.uint8().ok()?;
    if ver != META_QUERY_VER {
        return None;
    }
    let req_id = r.uint32().ok()?;
    let status = r.uint8().ok()?;
    let mime = r.uint8().ok()?;
    let width = r.uint16().ok()?;
    let height = r.uint16().ok()?;
    let payload = r.buffer().ok()?.to_vec();
    r.is_empty().then_some(MetaRes {
        ver,
        req_id,
        status,
        mime,
        width,
        height,
        payload,
    })
}

pub fn peek_req_id(buf: &[u8]) -> Option<u32> {
    if buf.len() < 5 || buf[0] != META_QUERY_VER {
        return None;
    }
    Some(u32::from_le_bytes([buf[1], buf[2], buf[3], buf[4]]))
}

/// Wraps an inner payload in `compact-encoding` `c.buffer` framing (matching JS `addMessage({ encoding: guardedFrame(c.buffer, ...) })`).
fn wrap_ce_buffer(inner: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.buffer(inner);
    w.into_vec()
}

/// Unwraps `guardedFrame(c.buffer, max_bytes)` without ever panicking.
fn unwrap_ce_buffer(raw: Bytes, max_bytes: usize) -> Option<Vec<u8>> {
    if raw.len() > max_bytes {
        return None;
    }
    let mut r = Reader::new(raw);
    let inner = r.buffer().ok()?;
    Some(inner.to_vec())
}

// --- Public stats & host interface ---

/// Peer metadata mesh diagnostics (camelCase JSON parity with JS `node.meta.peerStats()`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaPeerStats {
    pub peers: usize,
    pub requests_served: u64,
    pub cache_hits: u64,
    pub peer_hits: u64,
    pub rejected_corrupt: u64,
}

/// Local artwork payload supplied to peer mesh responders.
#[derive(Debug, Clone)]
pub struct LocalArt {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub width: u16,
    pub height: u16,
}

/// Card returned from the peer mesh.
#[derive(Debug, Clone)]
pub struct PeerCardResult {
    pub card: MetaCard,
    pub source: String,
}

/// Detail returned from the peer mesh.
#[derive(Debug, Clone)]
pub struct PeerDetailResult {
    pub detail: MetaDetail,
    pub source: String,
}

/// Verified artwork returned from the peer mesh.
#[derive(Debug, Clone)]
pub struct PeerArtResult {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub width: u16,
    pub height: u16,
    pub hash: String,
    pub cached: bool,
    pub source: String,
}

/// Validated IntroDB segments returned from the peer mesh.
#[derive(Debug, Clone)]
pub struct PeerSegmentsResult {
    pub record: CachedSegmentsRecord,
    pub source: String,
}

/// Host callbacks wired by `MetaStore` (or test doubles).
pub trait MetaPeerHost: Send + Sync + 'static {
    fn peer_connections(&self) -> Vec<ConnectionHandle>;
    fn allow_conn(&self, mux: &Mux) -> bool;
    fn local_get_card(&self, id: String) -> BoxFuture<'static, Option<MetaCard>>;
    fn local_get_detail(&self, id: String) -> BoxFuture<'static, Option<MetaDetail>>;
    fn local_get_art(&self, hash: String) -> BoxFuture<'static, Option<LocalArt>>;
    fn cache_art(&self, hash: &str, bytes: &[u8], mime_code: u8, width: u16, height: u16);

    fn local_get_segments(&self, _key: String) -> BoxFuture<'static, Option<Vec<u8>>> {
        Box::pin(async { None })
    }

    fn cache_segments(&self, _key: &str, _payload: &[u8]) {}
}

// --- Bounded TTL LRU cache for peer-resolved cards, details & segments ---

#[derive(Clone)]
enum CachedRecord {
    Card(PeerCardResult),
    Detail(PeerDetailResult),
    Segments(PeerSegmentsResult),
}

struct LruEntry {
    key: String,
    value: CachedRecord,
    exp: Instant,
}

struct TtlLru {
    entries: VecDeque<LruEntry>,
    max: usize,
    ttl: Duration,
}

impl TtlLru {
    fn new(max: usize, ttl: Duration) -> Self {
        Self {
            entries: VecDeque::new(),
            max,
            ttl,
        }
    }

    fn get(&mut self, key: &str) -> Option<CachedRecord> {
        let pos = self.entries.iter().position(|e| e.key == key)?;
        let entry = self.entries.remove(pos)?;
        if Instant::now() > entry.exp {
            return None;
        }
        let val = entry.value.clone();
        self.entries.push_back(entry);
        Some(val)
    }

    fn set(&mut self, key: String, value: CachedRecord) {
        if let Some(pos) = self.entries.iter().position(|e| e.key == key) {
            let _ = self.entries.remove(pos);
        }
        while self.entries.len() >= self.max {
            let _ = self.entries.pop_front();
        }
        if let Some(exp) = Instant::now().checked_add(self.ttl) {
            self.entries.push_back(LruEntry { key, value, exp });
        }
    }

    fn remove(&mut self, key: &str) {
        if let Some(pos) = self.entries.iter().position(|e| e.key == key) {
            let _ = self.entries.remove(pos);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}

struct NegCache {
    entries: VecDeque<(String, Instant)>,
    max: usize,
    ttl: Duration,
}

impl NegCache {
    fn new(max: usize, ttl: Duration) -> Self {
        Self {
            entries: VecDeque::new(),
            max,
            ttl,
        }
    }

    fn is_negative(&mut self, key: &str) -> bool {
        let Some(pos) = self.entries.iter().position(|(k, _)| k == key) else {
            return false;
        };
        let Some((k, exp)) = self.entries.remove(pos) else {
            return false;
        };
        if Instant::now() > exp {
            return false;
        }
        self.entries.push_back((k, exp));
        true
    }

    fn insert(&mut self, key: String) {
        if let Some(pos) = self.entries.iter().position(|(k, _)| k == &key) {
            let _ = self.entries.remove(pos);
        }
        while self.entries.len() >= self.max {
            let _ = self.entries.pop_front();
        }
        if let Some(exp) = Instant::now().checked_add(self.ttl) {
            self.entries.push_back((key, exp));
        }
    }

    fn remove(&mut self, key: &str) {
        if let Some(pos) = self.entries.iter().position(|(k, _)| k == key) {
            let _ = self.entries.remove(pos);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}

// --- Sliding-window rate limiter ---

#[derive(Default)]
struct RateLimiter {
    peer_order: VecDeque<String>,
    peer_stamps: HashMap<String, VecDeque<Instant>>,
    node_stamps: VecDeque<Instant>,
}

impl RateLimiter {
    fn allow(&mut self, peer_key: &str) -> bool {
        let now = Instant::now();
        while self
            .node_stamps
            .front()
            .is_some_and(|at| now.duration_since(*at) > WINDOW)
        {
            let _ = self.node_stamps.pop_front();
        }
        if !self.peer_stamps.contains_key(peer_key) {
            if self.peer_stamps.len() >= MAX_PEER_STAMP_BUCKETS
                && let Some(oldest) = self.peer_order.pop_front()
            {
                self.peer_stamps.remove(&oldest);
            }
            self.peer_order.push_back(peer_key.to_owned());
            self.peer_stamps
                .insert(peer_key.to_owned(), VecDeque::new());
        }
        let Some(stamps) = self.peer_stamps.get_mut(peer_key) else {
            return false;
        };
        while stamps
            .front()
            .is_some_and(|at| now.duration_since(*at) > WINDOW)
        {
            let _ = stamps.pop_front();
        }
        if stamps.len() >= PER_PEER_LIMIT || self.node_stamps.len() >= NODE_LIMIT {
            return false;
        }
        stamps.push_back(now);
        self.node_stamps.push_back(now);
        true
    }

    fn clear(&mut self) {
        self.peer_order.clear();
        self.peer_stamps.clear();
        self.node_stamps.clear();
    }
}

// --- Per-connection channel & pairing state ---

struct ChannelState {
    conn_id: u64,
    mux: Mux,
    peer_hex: String,
    sender: ChannelSender,
    opened: AtomicBool,
    closed: AtomicBool,
    open_notify: Notify,
    pending: Mutex<HashMap<u32, oneshot::Sender<MetaRes>>>,
    seq: AtomicU32,
}

impl ChannelState {
    fn new(conn_id: u64, mux: Mux, peer_hex: String, sender: ChannelSender) -> Arc<Self> {
        Arc::new(Self {
            conn_id,
            mux,
            peer_hex,
            sender,
            opened: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            open_notify: Notify::new(),
            pending: Mutex::new(HashMap::new()),
            seq: AtomicU32::new(1),
        })
    }

    fn next_req_id(&self) -> u32 {
        loop {
            let cur = self.seq.load(Ordering::Relaxed);
            let next = if cur == u32::MAX { 1 } else { cur + 1 };
            if self
                .seq
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return cur;
            }
        }
    }

    fn send_res(&self, res: &MetaRes) {
        if self.closed.load(Ordering::Acquire) || self.mux.is_destroyed() {
            return;
        }
        let wrapped = wrap_ce_buffer(&encode_meta_res(res));
        let _ = self.sender.send_raw(MSG_KIND_RES, &wrapped);
    }

    fn send_req(&self, req_id: u32, kind: u8, key: &str) -> bool {
        if self.closed.load(Ordering::Acquire) || self.mux.is_destroyed() {
            return false;
        }
        let wrapped = wrap_ce_buffer(&encode_meta_req(req_id, kind, key));
        self.sender.send_raw(MSG_KIND_REQ, &wrapped)
    }

    fn finish(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.sender.close();
        self.open_notify.notify_waiters();
        lock(&self.pending).clear();
    }
}

struct PairedConn {
    mux: Mux,
    pair_task: JoinHandle<()>,
    close_task: JoinHandle<()>,
}

struct MeshState {
    paired: HashMap<u64, PairedConn>,
    channels: HashMap<u64, Arc<ChannelState>>,
    tasks: Vec<JoinHandle<()>>,
    rate_limiter: RateLimiter,
    inflight_art: HashMap<String, usize>,
    lru: TtlLru,
    neg_cache: NegCache,
    unsupported_conns: HashMap<u64, Instant>,
}

impl MeshState {
    fn new() -> Self {
        Self {
            paired: HashMap::new(),
            channels: HashMap::new(),
            tasks: Vec::new(),
            rate_limiter: RateLimiter::default(),
            inflight_art: HashMap::new(),
            lru: TtlLru::new(LRU_MAX, LRU_TTL),
            neg_cache: NegCache::new(NEG_CACHE_MAX, NEG_CACHE_TTL),
            unsupported_conns: HashMap::new(),
        }
    }
}

struct InflightArtGuard {
    mesh: Weak<MetaPeerMesh>,
    peer_key: String,
}

impl Drop for InflightArtGuard {
    fn drop(&mut self) {
        let Some(mesh) = self.mesh.upgrade() else {
            return;
        };
        let mut st = lock(&mesh.state);
        if let Some(cur) = st.inflight_art.get_mut(&self.peer_key) {
            if *cur <= 1 {
                st.inflight_art.remove(&self.peer_key);
            } else {
                *cur -= 1;
            }
        }
    }
}

/// Permissionless `peartube/meta-query/v1` mesh layered over connected peers.
pub struct MetaPeerMesh {
    weak: Weak<Self>,
    host: Arc<dyn MetaPeerHost>,
    closed: AtomicBool,
    requests_served: AtomicU64,
    cache_hits: AtomicU64,
    peer_hits: AtomicU64,
    rejected_corrupt: AtomicU64,
    peer_queries_sent: AtomicU64,
    state: Mutex<MeshState>,
}

impl MetaPeerMesh {
    pub fn new(host: Arc<dyn MetaPeerHost>) -> Arc<Self> {
        let mesh = Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            host,
            closed: AtomicBool::new(false),
            requests_served: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            peer_hits: AtomicU64::new(0),
            rejected_corrupt: AtomicU64::new(0),
            peer_queries_sent: AtomicU64::new(0),
            state: Mutex::new(MeshState::new()),
        });
        for conn in mesh.host.peer_connections() {
            mesh.attach_conn(&conn);
        }
        mesh
    }

    /// Pairs `"peartube/meta-query/v1"` on `conn` (call for every existing and incoming connection).
    pub fn attach_conn(&self, conn: &ConnectionHandle) {
        if self.closed.load(Ordering::Acquire) || conn.destroyed() {
            return;
        }
        let mux = conn.mux().clone();
        let peer_hex = conn.remote_public_key();
        self.pair_mux(mux, peer_hex);
    }

    /// Lower-level pairing helper (also useful for direct in-memory Protomux tests).
    pub fn pair_mux(&self, mux: Mux, peer_hex: String) {
        if self.closed.load(Ordering::Acquire) || mux.is_destroyed() {
            return;
        }
        let cid = mux_id(&mux);
        {
            let st = lock(&self.state);
            if st.paired.contains_key(&cid) {
                return;
            }
        }
        let mut requests = mux.pair(META_QUERY_PROTOCOL, None);
        let weak = self.weak.clone();
        let pair_mux = mux.clone();
        let pair_peer = peer_hex;
        let pair_task = tokio::spawn(async move {
            while let Some(req) = requests.recv().await {
                let Some(mesh) = weak.upgrade() else {
                    break;
                };
                if mesh.closed.load(Ordering::Acquire) || pair_mux.is_destroyed() {
                    break;
                }
                if req.id.is_none() && mesh.host.allow_conn(&pair_mux) {
                    let _ = mesh.attach_channel(cid, &pair_mux, &pair_peer, Some(req));
                }
            }
        });
        let close_weak = self.weak.clone();
        let close_mux = mux.clone();
        let close_task = tokio::spawn(async move {
            close_mux.closed().await;
            if let Some(mesh) = close_weak.upgrade() {
                mesh.on_conn_closed(cid);
            }
        });
        let mut st = lock(&self.state);
        if self.closed.load(Ordering::Acquire) || st.paired.contains_key(&cid) {
            pair_task.abort();
            close_task.abort();
            return;
        }
        st.unsupported_conns.remove(&cid);
        st.neg_cache.clear();
        st.paired.insert(
            cid,
            PairedConn {
                mux,
                pair_task,
                close_task,
            },
        );
    }

    fn on_conn_closed(&self, cid: u64) {
        let (paired, chan) = {
            let mut st = lock(&self.state);
            st.unsupported_conns.remove(&cid);
            (st.paired.remove(&cid), st.channels.remove(&cid))
        };
        if let Some(p) = paired {
            p.pair_task.abort();
        }
        if let Some(ch) = chan {
            ch.finish();
        }
    }

    fn attach_channel(
        &self,
        cid: u64,
        mux: &Mux,
        peer_hex: &str,
        pair_req: Option<PairRequest>,
    ) -> Option<Arc<ChannelState>> {
        if self.closed.load(Ordering::Acquire) || mux.is_destroyed() {
            return None;
        }
        {
            let st = lock(&self.state);
            if let Some(existing) = st.channels.get(&cid)
                && !existing.closed.load(Ordering::Acquire)
            {
                return Some(Arc::clone(existing));
            }
        }
        if mux.is_opened(META_QUERY_PROTOCOL, None) {
            return None;
        }
        let ch = mux.open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))?;
        // Dropping `pair_req` after `open_channel` completes the handshake cleanly.
        drop(pair_req);

        let state = ChannelState::new(cid, mux.clone(), peer_hex.to_owned(), ch.sender());
        let weak = self.weak.clone();
        let loop_state = Arc::clone(&state);
        let reader = tokio::spawn(async move {
            Self::run_channel_loop(weak, loop_state, ch).await;
        });

        let mut st = lock(&self.state);
        if self.closed.load(Ordering::Acquire) {
            reader.abort();
            state.finish();
            return None;
        }
        st.channels.insert(cid, Arc::clone(&state));
        st.tasks.retain(|t| !t.is_finished());
        st.tasks.push(reader);
        Some(state)
    }

    async fn run_channel_loop(weak: Weak<Self>, state: Arc<ChannelState>, mut ch: Channel) {
        while let Some(event) = ch.recv().await {
            let Some(mesh) = weak.upgrade() else {
                break;
            };
            if mesh.closed.load(Ordering::Acquire) {
                break;
            }
            match event {
                Event::Opened { .. } => {
                    state.opened.store(true, Ordering::Release);
                    state.open_notify.notify_waiters();
                    lock(&mesh.state).unsupported_conns.remove(&state.conn_id);
                }
                Event::Message(msg) => match msg.kind {
                    MSG_KIND_REQ => {
                        if let Some(inner) = unwrap_ce_buffer(msg.data, MAX_REQ_WIRE_BYTES) {
                            mesh.handle_req(&state, &inner);
                        }
                    }
                    MSG_KIND_RES => {
                        if let Some(inner) = unwrap_ce_buffer(msg.data, MAX_RES_WIRE_BYTES) {
                            mesh.handle_res(&state, &inner);
                        }
                    }
                    _ => {}
                },
                Event::Closed { .. } => break,
            }
        }
        let was_opened = state.opened.load(Ordering::Acquire);
        state.finish();
        if let Some(mesh) = weak.upgrade() {
            let mut st = lock(&mesh.state);
            if st
                .channels
                .get(&state.conn_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &state))
            {
                st.channels.remove(&state.conn_id);
            }
            if !was_opened
                && !mesh.closed.load(Ordering::Acquire)
                && !state.mux.is_destroyed()
                && let Some(exp) = Instant::now().checked_add(UNSUPPORTED_CONN_TTL)
            {
                st.unsupported_conns.insert(state.conn_id, exp);
            }
        }
    }

    fn handle_req(&self, state: &Arc<ChannelState>, buf: &[u8]) {
        if self.closed.load(Ordering::Acquire)
            || state.closed.load(Ordering::Acquire)
            || !self.host.allow_conn(&state.mux)
        {
            return;
        }
        let peer_key = if state.peer_hex.is_empty() {
            "anon"
        } else {
            state.peer_hex.as_str()
        };
        let allowed = lock(&self.state).rate_limiter.allow(peer_key);
        if !allowed {
            if let Some(id) = peek_req_id(buf) {
                state.send_res(&MetaRes::empty(id, STATUS_BUSY));
            }
            return;
        }
        let Some(req) = decode_meta_req(buf) else {
            if let Some(bad_id) = peek_req_id(buf) {
                state.send_res(&MetaRes::empty(bad_id, STATUS_BAD));
            }
            return;
        };
        match req.kind {
            KIND_CARD | KIND_DETAIL => self.spawn_serve_record(Arc::clone(state), req),
            KIND_ART => self.spawn_serve_art(Arc::clone(state), req, peer_key.to_owned()),
            KIND_SEGMENTS => self.spawn_serve_segments(Arc::clone(state), req),
            _ => state.send_res(&MetaRes::empty(req.req_id, STATUS_BAD)),
        }
    }

    fn spawn_serve_record(&self, state: Arc<ChannelState>, req: MetaReq) {
        let Some(cid) = canonical_meta_id(&req.key) else {
            state.send_res(&MetaRes::empty(req.req_id, STATUS_BAD));
            return;
        };
        let weak = self.weak.clone();
        tokio::spawn(async move {
            let Some(mesh) = weak.upgrade() else {
                return;
            };
            let encoded = if req.kind == KIND_CARD {
                mesh.host
                    .local_get_card(cid)
                    .await
                    .and_then(|c| encode_card(&c).ok())
            } else {
                mesh.host
                    .local_get_detail(cid)
                    .await
                    .and_then(|d| encode_detail(&d).ok())
            };
            match encoded {
                Some(payload) => {
                    mesh.requests_served.fetch_add(1, Ordering::Relaxed);
                    state.send_res(&MetaRes {
                        ver: META_QUERY_VER,
                        req_id: req.req_id,
                        status: STATUS_OK,
                        mime: 0,
                        width: 0,
                        height: 0,
                        payload,
                    });
                }
                None => state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND)),
            }
        });
    }

    fn spawn_serve_art(&self, state: Arc<ChannelState>, req: MetaReq, peer_key: String) {
        let hash = req.key.trim().to_ascii_lowercase();
        if !is_hex64(&hash) {
            state.send_res(&MetaRes::empty(req.req_id, STATUS_BAD));
            return;
        }
        {
            let mut st = lock(&self.state);
            let cur = st.inflight_art.get(&peer_key).copied().unwrap_or(0);
            if cur >= MAX_INFLIGHT_ART {
                drop(st);
                state.send_res(&MetaRes::empty(req.req_id, STATUS_BUSY));
                return;
            }
            st.inflight_art.insert(peer_key.clone(), cur + 1);
        }
        let guard = InflightArtGuard {
            mesh: self.weak.clone(),
            peer_key,
        };
        let weak = self.weak.clone();
        tokio::spawn(async move {
            let _guard = guard;
            let Some(mesh) = weak.upgrade() else {
                return;
            };
            let Some(art) = mesh.host.local_get_art(hash).await else {
                state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND));
                return;
            };
            let Some(mime) = art_mime_code(&art.mime) else {
                state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND));
                return;
            };
            if art.bytes.is_empty() || art.bytes.len() > MAX_ART_BYTES {
                state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND));
                return;
            }
            mesh.requests_served.fetch_add(1, Ordering::Relaxed);
            state.send_res(&MetaRes {
                ver: META_QUERY_VER,
                req_id: req.req_id,
                status: STATUS_OK,
                mime,
                width: art.width,
                height: art.height,
                payload: art.bytes,
            });
        });
    }

    fn spawn_serve_segments(&self, state: Arc<ChannelState>, req: MetaReq) {
        let Some(key_info) = parse_segments_key(&req.key) else {
            state.send_res(&MetaRes::empty(req.req_id, STATUS_BAD));
            return;
        };
        let canonical_key = key_info.cache_key();
        let weak = self.weak.clone();
        tokio::spawn(async move {
            let Some(mesh) = weak.upgrade() else {
                return;
            };
            let Some(payload) = mesh.host.local_get_segments(canonical_key).await else {
                state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND));
                return;
            };
            if payload.is_empty() || payload.len() > MAX_SEGMENTS_CACHE_BYTES {
                state.send_res(&MetaRes::empty(req.req_id, STATUS_NOT_FOUND));
                return;
            }
            mesh.requests_served.fetch_add(1, Ordering::Relaxed);
            state.send_res(&MetaRes {
                ver: META_QUERY_VER,
                req_id: req.req_id,
                status: STATUS_OK,
                mime: 0,
                width: 0,
                height: 0,
                payload,
            });
        });
    }

    fn handle_res(&self, state: &ChannelState, buf: &[u8]) {
        if self.closed.load(Ordering::Acquire) || state.closed.load(Ordering::Acquire) {
            return;
        }
        let Some(res) = decode_meta_res(buf) else {
            return;
        };
        let tx = lock(&state.pending).remove(&res.req_id);
        if let Some(tx) = tx {
            let _ = tx.send(res);
        }
    }

    async fn ensure_channel(
        &self,
        conn: &ConnectionHandle,
        limit: Duration,
    ) -> Option<Arc<ChannelState>> {
        if self.closed.load(Ordering::Acquire) || conn.destroyed() {
            return None;
        }
        let mux = conn.mux();
        let cid = mux_id(mux);
        let state = {
            let existing = lock(&self.state).channels.get(&cid).cloned();
            match existing {
                Some(st) if !st.closed.load(Ordering::Acquire) => st,
                _ => self.attach_channel(cid, mux, &conn.remote_public_key(), None)?,
            }
        };
        if state.opened.load(Ordering::Acquire) {
            return Some(state);
        }
        let wait = async {
            loop {
                let notified = state.open_notify.notified();
                if state.opened.load(Ordering::Acquire) {
                    return Some(Arc::clone(&state));
                }
                if state.closed.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
                    return None;
                }
                notified.await;
            }
        };
        let res = tokio::time::timeout(limit, wait).await.ok().flatten();
        if res.is_none()
            && !self.closed.load(Ordering::Acquire)
            && !conn.destroyed()
            && !state.opened.load(Ordering::Acquire)
            && let Some(exp) = Instant::now().checked_add(UNSUPPORTED_CONN_TTL)
        {
            lock(&self.state).unsupported_conns.insert(cid, exp);
        }
        res
    }

    async fn request_peer(
        &self,
        conn: &ConnectionHandle,
        kind: u8,
        key: &str,
        limit: Duration,
    ) -> Option<MetaRes> {
        let deadline = Instant::now().checked_add(limit)?;
        let state = self.ensure_channel(conn, limit).await?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero()
            || state.closed.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
        {
            return None;
        }
        let req_id = state.next_req_id();
        let (tx, rx) = oneshot::channel();
        lock(&state.pending).insert(req_id, tx);
        if !state.send_req(req_id, kind, key) {
            lock(&state.pending).remove(&req_id);
            return None;
        }
        self.peer_queries_sent.fetch_add(1, Ordering::Relaxed);
        match tokio::time::timeout(remaining, rx).await {
            Ok(Ok(res)) => Some(res),
            _ => {
                lock(&state.pending).remove(&req_id);
                None
            }
        }
    }

    fn candidate_peers(&self) -> Vec<ConnectionHandle> {
        let now = Instant::now();
        let unsupported: HashSet<u64> = {
            let mut st = lock(&self.state);
            st.unsupported_conns.retain(|_, exp| *exp > now);
            st.unsupported_conns.keys().copied().collect()
        };
        let mut candidates = Vec::new();
        let mut seen = HashSet::new();
        for conn in self.host.peer_connections() {
            if conn.destroyed() || !self.host.allow_conn(conn.mux()) {
                continue;
            }
            if unsupported.contains(&mux_id(conn.mux())) {
                continue;
            }
            let hex = conn.remote_public_key();
            if !hex.is_empty() && !seen.insert(hex) {
                continue;
            }
            candidates.push(conn);
            if candidates.len() >= MAX_QUERY_PEERS {
                break;
            }
        }
        candidates
    }

    async fn query_peers<T, F>(
        &self,
        kind: u8,
        key: &str,
        limit: Duration,
        wave_size: usize,
        validate: F,
    ) -> (Option<T>, bool)
    where
        F: Fn(MetaRes, &str) -> Option<T>,
    {
        if self.closed.load(Ordering::Acquire) {
            return (None, false);
        }
        let candidates = self.candidate_peers();
        if candidates.is_empty() {
            return (None, false);
        }
        let step = wave_size.max(1);
        for batch in candidates.chunks(step) {
            let mut futs = FuturesUnordered::new();
            for conn in batch {
                let peer_hex = conn.remote_public_key();
                futs.push(async move {
                    let res = self.request_peer(conn, kind, key, limit).await;
                    (res, peer_hex)
                });
            }
            while let Some((res, peer_hex)) = futs.next().await {
                if self.closed.load(Ordering::Acquire) {
                    return (None, true);
                }
                if let Some(res) = res
                    && res.status == STATUS_OK
                    && let Some(valid) = validate(res, &peer_hex)
                {
                    return (Some(valid), true);
                }
            }
        }
        (None, true)
    }

    /// The card that an earlier peer query cached. It does not ask a peer.
    pub fn get_cached_card(&self, id: &str) -> Option<PeerCardResult> {
        let cid = canonical_meta_id(id)?;
        let hit = lock(&self.state).lru.get(&format!("card/{cid}"));
        let Some(CachedRecord::Card(hit)) = hit else {
            return None;
        };
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        Some(hit)
    }

    /// The detail that an earlier peer query cached. It does not ask a peer.
    pub fn get_cached_detail(&self, id: &str) -> Option<PeerDetailResult> {
        let cid = canonical_meta_id(id)?;
        let hit = lock(&self.state).lru.get(&format!("detail/{cid}"));
        let Some(CachedRecord::Detail(hit)) = hit else {
            return None;
        };
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        Some(hit)
    }

    /// Drops the cached card and detail of one record, so that the next read does not answer
    /// with a stale peer copy.
    pub fn invalidate_record(&self, id: &str) {
        let Some(cid) = canonical_meta_id(id) else {
            return;
        };
        let mut st = lock(&self.state);
        st.lru.remove(&format!("card/{cid}"));
        st.lru.remove(&format!("detail/{cid}"));
    }

    /// Queries connected peers for a compact `MetaCard` (with 5-minute 512-entry LRU and
    /// 60-second negative TTL cache).
    pub async fn query_card(&self, id: &str) -> Option<PeerCardResult> {
        let cid = canonical_meta_id(id)?;
        let cache_key = format!("card/{cid}");
        {
            let mut st = lock(&self.state);
            if let Some(CachedRecord::Card(hit)) = st.lru.get(&cache_key) {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Some(hit);
            }
            if st.neg_cache.is_negative(&cache_key) {
                return None;
            }
        }
        let (found, queried_any) = self
            .query_peers(
                KIND_CARD,
                &cid,
                CARD_TIMEOUT,
                MAX_QUERY_PEERS,
                |res, peer_hex| {
                    let Ok(dec) = decode_card(&res.payload) else {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    };
                    if dec.id != cid {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    let out = PeerCardResult {
                        card: dec,
                        source: peer_tag(peer_hex),
                    };
                    let mut st = lock(&self.state);
                    st.neg_cache.remove(&cache_key);
                    st.lru
                        .set(cache_key.clone(), CachedRecord::Card(out.clone()));
                    drop(st);
                    self.peer_hits.fetch_add(1, Ordering::Relaxed);
                    Some(out)
                },
            )
            .await;
        if found.is_none() && queried_any {
            lock(&self.state).neg_cache.insert(cache_key);
        }
        found
    }

    /// Queries connected peers for a `MetaDetail` (with 5-minute 512-entry LRU and
    /// 60-second negative TTL cache).
    pub async fn query_detail(&self, id: &str) -> Option<PeerDetailResult> {
        let cid = canonical_meta_id(id)?;
        let cache_key = format!("detail/{cid}");
        {
            let mut st = lock(&self.state);
            if let Some(CachedRecord::Detail(hit)) = st.lru.get(&cache_key) {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Some(hit);
            }
            if st.neg_cache.is_negative(&cache_key) {
                return None;
            }
        }
        let (found, queried_any) = self
            .query_peers(
                KIND_DETAIL,
                &cid,
                CARD_TIMEOUT,
                MAX_QUERY_PEERS,
                |res, peer_hex| {
                    let Ok(dec) = decode_detail(&res.payload) else {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    };
                    if dec.id != cid {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    let out = PeerDetailResult {
                        detail: dec,
                        source: peer_tag(peer_hex),
                    };
                    let mut st = lock(&self.state);
                    st.neg_cache.remove(&cache_key);
                    st.lru
                        .set(cache_key.clone(), CachedRecord::Detail(out.clone()));
                    drop(st);
                    self.peer_hits.fetch_add(1, Ordering::Relaxed);
                    Some(out)
                },
            )
            .await;
        if found.is_none() && queried_any {
            lock(&self.state).neg_cache.insert(cache_key);
        }
        found
    }

    /// Queries connected peers in waves of 3 for artwork matching `hash_hex` (BLAKE2b verified),
    /// with a 60-second negative TTL cache.
    pub async fn query_art(&self, hash_hex: &str) -> Option<PeerArtResult> {
        let hash = hash_hex.trim().to_ascii_lowercase();
        if !is_hex64(&hash) {
            return None;
        }
        let cache_key = format!("art/{hash}");
        if lock(&self.state).neg_cache.is_negative(&cache_key) {
            return None;
        }
        let (found, queried_any) = self
            .query_peers(
                KIND_ART,
                &hash,
                ART_TIMEOUT,
                ART_WAVE_SIZE,
                |res, peer_hex| {
                    if res.payload.is_empty() || res.payload.len() > MAX_ART_BYTES {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    if art_hash_hex(&res.payload).ok().as_deref() != Some(hash.as_str()) {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    let sniffed = sniff_art_header(&res.payload);
                    let (mime, mime_code, width, height) = match sniffed {
                        Some(hdr) => (hdr.mime, hdr.mime_code, hdr.width, hdr.height),
                        None => {
                            let Some(m) = art_mime_from_code(res.mime) else {
                                self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                                return None;
                            };
                            (m.to_owned(), res.mime, res.width, res.height)
                        }
                    };
                    self.host
                        .cache_art(&hash, &res.payload, mime_code, width, height);
                    lock(&self.state).neg_cache.remove(&cache_key);
                    self.peer_hits.fetch_add(1, Ordering::Relaxed);
                    Some(PeerArtResult {
                        bytes: res.payload,
                        mime,
                        width,
                        height,
                        hash: hash.clone(),
                        cached: false,
                        source: peer_tag(peer_hex),
                    })
                },
            )
            .await;
        if found.is_none() && queried_any {
            lock(&self.state).neg_cache.insert(cache_key);
        }
        found
    }

    /// Reads a non-expired peer-cached segments record from the in-memory LRU.
    pub fn get_cached_segments(&self, raw_key: &str) -> Option<PeerSegmentsResult> {
        let seg_key = parse_segments_key(raw_key)?.cache_key();
        let cache_key = format!("segments/{seg_key}");
        let mut st = lock(&self.state);
        let Some(CachedRecord::Segments(hit)) = st.lru.get(&cache_key) else {
            return None;
        };
        if hit.record.expires_at <= now_ms() {
            st.lru.remove(&cache_key);
            return None;
        }
        drop(st);
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        Some(hit)
    }

    /// Queries connected peers for cached IntroDB segments (`KIND_SEGMENTS`, `<= 4096` bytes),
    /// validating strictly against the v1 envelope and writing hits through to the host disk
    /// cache while preserving the peer's original `expiresAt` without renewing TTL.
    pub async fn query_segments(&self, query: &SegmentsQuery) -> Option<PeerSegmentsResult> {
        let seg_key = query.cache_key();
        let _ = parse_segments_key(&seg_key)?;
        if let Some(hit) = self.get_cached_segments(&seg_key) {
            return Some(hit);
        }
        let cache_key = format!("segments/{seg_key}");
        let (found, _) = self
            .query_peers(
                KIND_SEGMENTS,
                &seg_key,
                CARD_TIMEOUT,
                MAX_QUERY_PEERS,
                |res, peer_hex| {
                    let Some(rec) =
                        decode_segments_cache_record(&res.payload, now_ms(), Some(&seg_key), true)
                    else {
                        self.rejected_corrupt.fetch_add(1, Ordering::Relaxed);
                        return None;
                    };
                    if let Ok(canonical) = encode_segments_cache_record(
                        query,
                        &rec.data(),
                        Some(rec.cached_at),
                        Some(rec.expires_at),
                    ) {
                        self.host.cache_segments(&seg_key, &canonical);
                    }
                    let out = PeerSegmentsResult {
                        record: rec,
                        source: peer_tag(peer_hex),
                    };
                    let mut st = lock(&self.state);
                    st.lru
                        .set(cache_key.clone(), CachedRecord::Segments(out.clone()));
                    drop(st);
                    self.peer_hits.fetch_add(1, Ordering::Relaxed);
                    Some(out)
                },
            )
            .await;
        found
    }

    /// Clears any cached peer-mesh lookup state for `raw_key` after a local write-through.
    pub fn invalidate_segments(&self, raw_key: &str) {
        let Some(key_info) = parse_segments_key(raw_key) else {
            return;
        };
        let cache_key = format!("segments/{}", key_info.cache_key());
        lock(&self.state).lru.remove(&cache_key);
    }

    /// Total outbound `peartube/meta-query/v1` request frames sent to peers (diagnostics/tests).
    pub fn peer_queries_sent(&self) -> u64 {
        self.peer_queries_sent.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> MetaPeerStats {
        let peers = {
            let st = lock(&self.state);
            st.paired
                .values()
                .filter(|p| !p.mux.is_destroyed() && self.host.allow_conn(&p.mux))
                .count()
        };
        MetaPeerStats {
            peers,
            requests_served: self.requests_served.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            peer_hits: self.peer_hits.load(Ordering::Relaxed),
            rejected_corrupt: self.rejected_corrupt.load(Ordering::Relaxed),
        }
    }

    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let (paired, channels, tasks) = {
            let mut st = lock(&self.state);
            st.rate_limiter.clear();
            st.inflight_art.clear();
            st.lru.clear();
            st.neg_cache.clear();
            st.unsupported_conns.clear();
            (
                std::mem::take(&mut st.paired),
                std::mem::take(&mut st.channels),
                std::mem::take(&mut st.tasks),
            )
        };
        for (_, p) in paired {
            p.pair_task.abort();
            p.close_task.abort();
            p.mux.unpair(META_QUERY_PROTOCOL, None);
        }
        for (_, ch) in channels {
            ch.finish();
        }
        for t in tasks {
            t.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn memory_mux_pair(peer_a: [u8; 32], peer_b: [u8; 32]) -> (Mux, Mux) {
        struct ChanRead(tokio::sync::mpsc::UnboundedReceiver<Bytes>);
        struct ChanWrite(tokio::sync::mpsc::UnboundedSender<Bytes>);

        impl protomux::FrameRead for ChanRead {
            async fn read(&mut self) -> std::io::Result<Option<Bytes>> {
                Ok(self.0.recv().await)
            }
        }
        impl protomux::FrameWrite for ChanWrite {
            async fn write(&mut self, frame: Bytes) -> std::io::Result<()> {
                self.0
                    .send(frame)
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
            }
            async fn close(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (tx_a, rx_b) = tokio::sync::mpsc::unbounded_channel();
        let (tx_b, rx_a) = tokio::sync::mpsc::unbounded_channel();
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

    struct TestHost {
        conns: Vec<ConnectionHandle>,
    }

    impl MetaPeerHost for TestHost {
        fn peer_connections(&self) -> Vec<ConnectionHandle> {
            self.conns.clone()
        }
        fn allow_conn(&self, _mux: &Mux) -> bool {
            true
        }
        fn local_get_card(&self, _id: String) -> BoxFuture<'static, Option<MetaCard>> {
            Box::pin(async { None })
        }
        fn local_get_detail(&self, _id: String) -> BoxFuture<'static, Option<MetaDetail>> {
            Box::pin(async { None })
        }
        fn local_get_art(&self, _hash: String) -> BoxFuture<'static, Option<LocalArt>> {
            Box::pin(async { None })
        }
        fn cache_art(&self, _hash: &str, _bytes: &[u8], _mime_code: u8, _width: u16, _height: u16) {
        }
    }

    #[tokio::test]
    async fn negative_cache_suppresses_repeat_peer_queries_on_not_found() {
        let (cli_mux, srv_mux) = memory_mux_pair([1u8; 32], [2u8; 32]);
        let req_count = Arc::new(AtomicUsize::new(0));
        let req_count_srv = Arc::clone(&req_count);

        let srv_task = tokio::spawn(async move {
            let mut pairs = srv_mux.pair(META_QUERY_PROTOCOL, None);
            srv_mux.ready();
            if let Some(req) = pairs.recv().await {
                let mut ch = srv_mux
                    .open_channel(ChannelOptions::new(META_QUERY_PROTOCOL))
                    .expect("open srv");
                drop(req);
                while let Some(ev) = ch.recv().await {
                    if let Event::Message(msg) = ev
                        && msg.kind == MSG_KIND_REQ
                        && let Some(inner) = unwrap_ce_buffer(msg.data, MAX_REQ_WIRE_BYTES)
                        && let Some(decoded) = decode_meta_req(&inner)
                    {
                        req_count_srv.fetch_add(1, Ordering::SeqCst);
                        let res =
                            encode_meta_res(&MetaRes::empty(decoded.req_id, STATUS_NOT_FOUND));
                        ch.send_raw(MSG_KIND_RES, &wrap_ce_buffer(&res));
                    }
                }
            }
        });

        cli_mux.ready();
        let conn = ConnectionHandle::for_integration_test([2u8; 32], cli_mux.clone());
        let mesh = MetaPeerMesh::new(Arc::new(TestHost { conns: vec![conn] }));

        // First query reaches peer and caches the 60s negative miss.
        assert!(mesh.query_card("imdb:tt1234567").await.is_none());
        assert_eq!(req_count.load(Ordering::SeqCst), 1);

        // Second query hits negative cache immediately without sending another peer request.
        assert!(mesh.query_card("imdb:tt1234567").await.is_none());
        assert_eq!(req_count.load(Ordering::SeqCst), 1);

        // Same for artwork queries.
        let art_hash = "ab".repeat(32);
        assert!(mesh.query_art(&art_hash).await.is_none());
        assert_eq!(req_count.load(Ordering::SeqCst), 2);
        assert!(mesh.query_art(&art_hash).await.is_none());
        assert_eq!(req_count.load(Ordering::SeqCst), 2);

        mesh.close();
        srv_task.abort();
        cli_mux.destroy();
    }

    #[tokio::test]
    async fn fast_skips_when_zero_peers_support_meta_query_protocol() {
        let (cli_mux, unsupported_mux) = memory_mux_pair([3u8; 32], [4u8; 32]);
        // Remote peer does NOT pair `peartube/meta-query/v1`, so Protomux refuses channel open.
        cli_mux.ready();
        unsupported_mux.ready();

        let conn = ConnectionHandle::for_integration_test([4u8; 32], cli_mux.clone());
        let mesh = MetaPeerMesh::new(Arc::new(TestHost { conns: vec![conn] }));

        // First probe discovers the peer does not support meta-query and records it unsupported.
        assert!(mesh.query_card("imdb:tt0000001").await.is_none());

        // Subsequent queries for DIFFERENT IDs skip immediately (0 supporting peers).
        let t0 = Instant::now();
        assert!(mesh.query_card("imdb:tt0000002").await.is_none());
        assert!(mesh.query_detail("imdb:tt0000003").await.is_none());
        assert!(mesh.query_art(&"cd".repeat(32)).await.is_none());
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "expected instant fast-skip when 0 peers support meta-query, took {:?}",
            t0.elapsed()
        );

        mesh.close();
        cli_mux.destroy();
        unsupported_mux.destroy();
    }
}
