//! `createPrivateSwarm(...)`: the endpoint half of the overlay.
//!
//! The endpoint keeps its Noise identity off the public DHT. It discovers two `/24`-diverse
//! guards, publishes a sealed owner-signed route card through the primary one, registers one
//! rendezvous slot per joined source, and reaches peers only through guard-spliced raw streams.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Mutex as AsyncMutex;

use super::dht::{
    self, Connection, Dht, NoiseConnection, NoiseOpened, PendingNoise, RawStream, ResolveAddress,
};
use super::{
    Error, GUARD_CHANNEL, GUARD_TOPICS, HELLO_TIMEOUT, KeyPair, ROUTE_TTL_MS, RV_EPOCH_MS, Result,
    SignedCard, decode_and_verify_card, encode_signed_card, is_card, is_u32, now_ms, op, open_box,
    peer_seal_key, rand_bytes, ready, rv_epoch, rv_seal_key, rv_topic, seal_box, sign_dht_mutable,
    verify_dht_mutable,
};
use crate::control_channel::{Control, ControlHandlers, open_channel};
use crate::control_protocol::Body;
use crate::wire::peartube::{
    GuardAck, GuardCards, GuardCircuitDead, GuardDial, GuardGetResult, GuardHello, GuardKey,
    GuardOpen, GuardPutMutable, GuardReady, GuardRegister, GuardRvRegister, GuardRvSlot,
};
use futures_util::future::BoxFuture;

/// `privateRouting.status()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingState {
    Bootstrapping,
    Ready,
    Unavailable,
    Suspended,
    Destroyed,
}

impl RoutingState {
    pub fn as_str(self) -> &'static str {
        match self {
            RoutingState::Bootstrapping => "BOOTSTRAPPING",
            RoutingState::Ready => "READY",
            RoutingState::Unavailable => "UNAVAILABLE",
            RoutingState::Suspended => "SUSPENDED",
            RoutingState::Destroyed => "DESTROYED",
        }
    }
}

/// `privateRouting.exposureReport()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExposureReport {
    pub hops: usize,
    pub direct_destination_sends: u64,
    pub guards: usize,
    pub transport_port: u16,
}

/// The endpoint-facing view of the transport DHT, as `swarm.dht` exposes it.
#[derive(Clone)]
pub struct PrivateRouting {
    inner: Arc<SwarmInner>,
}

impl PrivateRouting {
    pub fn status(&self) -> RoutingState {
        if self.inner.closing() {
            RoutingState::Destroyed
        } else if self.inner.suspended() {
            RoutingState::Suspended
        } else {
            *self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
        }
    }

    pub fn exposure_report(&self) -> ExposureReport {
        let port = self
            .inner
            .dht
            .address()
            .or_else(|| self.inner.dht.local_address())
            .map(|a| a.port())
            .unwrap_or(0);
        ExposureReport {
            hops: 2,
            direct_destination_sends: 0,
            guards: self.inner.usable_guards(),
            transport_port: port,
        }
    }
}

/// `firewall(remotePublicKey)`: `true` blocks the peer.
pub type Firewall = Arc<dyn Fn(&[u8; 32]) -> bool + Send + Sync>;
/// `swarm.on('connection', fn)`.
pub type ConnectionHook = Arc<dyn Fn(NoiseConnection) + Send + Sync>;
/// `swarm.on('peer-topic', fn)`: `(remote_public_key, topic)` on an already-open peer connection.
pub type PeerTopicHook = Arc<dyn Fn([u8; 32], [u8; 32]) + Send + Sync>;
/// `swarm.on('update', fn)`.
pub type UpdateHook = Arc<dyn Fn() + Send + Sync>;

/// `createPrivateSwarm` options.
#[derive(Default)]
pub struct SwarmOptions {
    pub host: Option<String>,
    pub bootstrap: Vec<String>,
    pub port: u16,
    /// `None` derives the default from [`super::is_local_bootstrap`].
    pub allow_loopback: Option<bool>,
    pub resolve_address: Option<ResolveAddress>,
    /// The end-to-end Noise identity; random when omitted.
    pub key_pair: Option<KeyPair>,
    /// `true` blocks a peer (`firewall(remotePublicKey)`).
    pub firewall: Option<Firewall>,
    /// `swarm.on('connection', ...)`.
    pub on_connection: Option<ConnectionHook>,
    /// `swarm.on('peer-topic', ...)`.
    pub on_peer_topic: Option<PeerTopicHook>,
    /// `swarm.on('update', ...)`: emitted after every connection add/remove.
    pub on_update: Option<UpdateHook>,
}

/// The handle `joinSource` returns, and the one `status(topic)` gives for a joined topic (no
/// source id): its `destroy` then leaves the topic.
#[derive(Clone)]
pub struct SourceHandle {
    pub topic: [u8; 32],
    pub is_server: bool,
    pub is_client: bool,
    inner: Arc<SwarmInner>,
    id: Option<String>,
}

impl SourceHandle {
    /// `handle.refresh()`.
    pub async fn refresh(&self) {
        self.inner.poll_all().await;
    }

    /// `handle.destroy()`.
    pub async fn destroy(&self) {
        match &self.id {
            Some(id) => self.inner.leave_source(id).await,
            None => self.inner.leave_topic(&self.topic),
        }
    }
}

/// The session `join(topic, ...)` returns (`sess`): its roles are fixed when it joins, and it
/// leaves the topic once.
#[derive(Clone)]
pub struct TopicSession(Arc<TopicSessionState>);

struct TopicSessionState {
    swarm: Arc<SwarmInner>,
    entry: Arc<TopicEntry>,
    is_server: bool,
    is_client: bool,
    destroyed: AtomicBool,
}

impl TopicSession {
    pub fn topic(&self) -> [u8; 32] {
        self.0.entry.topic
    }

    pub fn is_server(&self) -> bool {
        self.0.is_server
    }

    pub fn is_client(&self) -> bool {
        self.0.is_client
    }

    /// `sess.refresh()`: one `pollAll()`; nothing once the session is destroyed.
    pub async fn refresh(&self) {
        if !self.0.destroyed.load(Ordering::Acquire) {
            self.0.swarm.poll_all().await;
        }
    }

    /// `sess.destroy()`: the last session on a topic removes the topic, and the topic's slot
    /// goes back to its guard once no server session is left on it.
    pub fn destroy(&self) {
        let state = &self.0;
        if state.destroyed.swap(true, Ordering::AcqRel) {
            return;
        }
        let unregister = {
            let mut topics = state.swarm.topics.lock().unwrap_or_else(|e| e.into_inner());
            let mut ts = state.entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions = ts.sessions.saturating_sub(1);
            if state.is_server {
                ts.servers = ts.servers.saturating_sub(1);
            }
            if state.is_client {
                ts.clients = ts.clients.saturating_sub(1);
            }
            if ts.sessions == 0
                && topics
                    .get(&state.entry.topic)
                    .is_some_and(|current| Arc::ptr_eq(current, &state.entry))
            {
                topics.remove(&state.entry.topic);
            }
            if ts.servers == 0 {
                let old_slot = ts.slot_id;
                let old_last = ts.last.take();
                // Rotate generation and slot_id atomically so a concurrent server rejoin publishes
                // a fresh slot that this teardown cannot unregister.
                ts.server_gen = ts.server_gen.wrapping_add(1);
                ts.slot_id = rand_bytes();
                old_last.map(|last| (old_slot, last))
            } else {
                None
            }
        };
        if let Some((slot_id, last)) = unregister {
            state
                .swarm
                .unregister_topic_slot(&state.entry.topic, slot_id, last);
        }
    }
}

struct Admitted {
    close: Arc<dyn Fn() + Send + Sync>,
    closed: tokio::sync::watch::Receiver<bool>,
}

/// The inner streams on a guard's circuits, by UDX id, with their close; `None` once the guard
/// is gone.
type Streams = Mutex<Option<HashMap<u32, Arc<dyn Fn() + Send + Sync>>>>;

struct Guard {
    public_key: [u8; 32],
    bucket: String,
    conn: Arc<dyn Connection>,
    rpc: Mutex<Option<Control>>,
    streams: Streams,
}

impl Guard {
    fn rpc(&self) -> Option<Control> {
        self.rpc.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// `isClosed(g.rpc)`.
    fn rpc_closed(&self) -> bool {
        self.conn.is_closed() || self.rpc().is_none_or(|rpc| rpc.is_closed())
    }

    /// Takes the inner stream of a circuit through this guard, closed with it. A circuit that
    /// completes after the guard went is refused (`false`): checked under the lock the guard's
    /// teardown drains the streams with.
    fn track(&self, udx_id: u32, close: Arc<dyn Fn() + Send + Sync>) -> bool {
        let mut streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        match streams.as_mut() {
            Some(streams) if !self.conn.is_closed() => {
                streams.insert(udx_id, close);
                true
            }
            _ => false,
        }
    }

    fn untrack(&self, udx_id: u32) {
        if let Some(streams) = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            streams.remove(&udx_id);
        }
    }
}

/// Closes a guard's dedicated connection unless disarmed: a guard setup that is dropped or
/// fails leaves no connection behind.
struct Setup(Option<Arc<dyn Connection>>);

impl Drop for Setup {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            conn.destroy();
        }
    }
}

struct Source {
    id: String,
    source_key: [u8; 32],
    slot_id: [u8; 16],
    last: Mutex<Option<SourceStamp>>,
    /// Topic at join time; `handle.topic`.
    topic: [u8; 32],
}

struct SourceStamp {
    epoch: String,
    guard: [u8; 32],
    token: [u8; 32],
    next_renewal_at: u64,
}

struct PublishStamp {
    guard: [u8; 32],
    token: [u8; 32],
    epoch: String,
}

impl Source {
    fn stamp(&self) -> Option<(String, [u8; 32], [u8; 32], u64)> {
        self.last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| (s.epoch.clone(), s.guard, s.token, s.next_renewal_at))
    }

    fn set_stamp(&self, stamp: SourceStamp) {
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
    }
}

/// One topic that sessions joined (a `joinedTopics` entry). While a server session is on it,
/// the node's card sits in the topic's rendezvous slot at the primary guard; while a client
/// session is on it, each poll looks the topic up there and dials the cards it finds.
struct TopicEntry {
    topic: [u8; 32],
    /// Taken after the swarm's `topics` lock when both are held.
    state: Mutex<TopicState>,
}

/// How many live sessions are on one topic, in which roles, and the active server slot generation.
struct TopicState {
    sessions: usize,
    servers: usize,
    clients: usize,
    server_gen: u64,
    slot_id: [u8; 16],
    last: Option<SourceStamp>,
}

/// Snapshot of the session role counts on one topic.
#[derive(Clone, Copy, Default)]
struct TopicRoles {
    servers: usize,
    clients: usize,
}

/// Atomic snapshot of one topic's active server generation and stamp for `ensure_guards_and_publish`.
struct TopicPublishSnapshot {
    servers: usize,
    server_gen: u64,
    slot_id: [u8; 16],
    stamp: Option<(String, [u8; 32], [u8; 32], u64)>,
}

impl TopicEntry {
    fn new(topic: [u8; 32]) -> Self {
        Self {
            topic,
            state: Mutex::new(TopicState {
                sessions: 0,
                servers: 0,
                clients: 0,
                server_gen: 0,
                slot_id: rand_bytes(),
                last: None,
            }),
        }
    }

    fn roles(&self) -> TopicRoles {
        let ts = self.state.lock().unwrap_or_else(|e| e.into_inner());
        TopicRoles {
            servers: ts.servers,
            clients: ts.clients,
        }
    }

    fn publish_snapshot(&self) -> TopicPublishSnapshot {
        let ts = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let stamp = ts
            .last
            .as_ref()
            .map(|s| (s.epoch.clone(), s.guard, s.token, s.next_renewal_at));
        TopicPublishSnapshot {
            servers: ts.servers,
            server_gen: ts.server_gen,
            slot_id: ts.slot_id,
            stamp,
        }
    }
}

struct SwarmInner {
    dht: Arc<dyn Dht>,
    /// End-to-end Noise identity handed to the app.
    key_pair: KeyPair,
    /// Identity used only towards the transport DHT and the guards.
    transport_key_pair: KeyPair,
    allow_loopback: bool,
    resolve_address: Option<ResolveAddress>,
    firewall: Firewall,
    on_connection: Option<ConnectionHook>,
    on_peer_topic: Option<PeerTopicHook>,
    on_update: Option<UpdateHook>,
    guards: Mutex<Vec<Arc<Guard>>>,
    connections: Mutex<HashMap<u64, Arc<Admitted>>>,
    conn_topics: Mutex<HashMap<u64, Vec<[u8; 32]>>>,
    active_by_peer: Mutex<HashMap<[u8; 32], u64>>,
    dialing: Mutex<HashSet<[u8; 32]>>,
    explicit_peers: Mutex<HashSet<[u8; 32]>>,
    joined: Mutex<HashMap<String, Arc<Source>>>,
    /// `joinedTopics`: the topics that sessions joined.
    topics: Mutex<HashMap<[u8; 32], Arc<TopicEntry>>>,
    highest_seq: Mutex<HashMap<[u8; 32], u64>>,
    route_token: Mutex<[u8; 32]>,
    card_seq: AtomicU64,
    cached_card: Mutex<Option<Vec<u8>>>,
    published: Mutex<Option<PublishStamp>>,
    next_renewal_at: AtomicU64,
    state: Mutex<RoutingState>,
    suspended: AtomicBool,
    closing: AtomicBool,
    ensure_lock: Arc<AsyncMutex<()>>,
    next_stream_id: AtomicU64,
    poll_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl SwarmInner {
    fn closing(&self) -> bool {
        self.closing.load(Ordering::Relaxed)
    }

    fn suspended(&self) -> bool {
        self.suspended.load(Ordering::Relaxed)
    }

    fn set_state(&self, state: RoutingState) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = state;
    }

    fn route_token(&self) -> [u8; 32] {
        *self.route_token.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn guard_list(&self) -> Vec<Arc<Guard>> {
        self.guards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// `usableGuards()`: guards in the list whose channel is open on a live connection. Every
    /// "two guards" gate counts these; a guard that just closed may still be in the list.
    fn usable_guards(&self) -> usize {
        self.guards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|guard| !guard.rpc_closed())
            .count()
    }

    fn bucket_of(&self, conn: &Arc<dyn Connection>) -> Option<String> {
        dht::bucket_for_conn(self.resolve_address.as_ref(), self.allow_loopback, conn)
    }

    fn emit_update(&self) {
        if let Some(on_update) = &self.on_update {
            on_update();
        }
    }

    /// `acceptValidCard(card)`.
    fn accept_valid_card(&self, card: &SignedCard) -> bool {
        let mut highest = self.highest_seq.lock().unwrap_or_else(|e| e.into_inner());
        let entry = highest.entry(card.inner_public_key).or_insert(0);
        if card.seq < *entry {
            return false;
        }
        *entry = card.seq;
        true
    }

    /// `admitInnerStream(enc, expectedRemoteKey, topic)`: waits for `enc.opened`, then admits.
    fn admit_inner_stream(
        self: &Arc<Self>,
        pending: PendingNoise,
        expected: Option<[u8; 32]>,
        topic: Option<[u8; 32]>,
    ) {
        let inner = Arc::clone(self);
        let close = Arc::clone(&pending.close);
        let closed = pending.closed.clone();
        tokio::spawn(async move {
            match pending.opened.await {
                Ok(opened) => inner.admit_opened(opened, close, closed, expected, topic),
                Err(_) => close(),
            }
        });
    }

    fn admit_opened(
        self: &Arc<Self>,
        opened: NoiseOpened,
        close: Arc<dyn Fn() + Send + Sync>,
        closed: tokio::sync::watch::Receiver<bool>,
        expected: Option<[u8; 32]>,
        topic: Option<[u8; 32]>,
    ) {
        let remote = opened.remote_public_key;
        if self.closing()
            || self.suspended()
            || expected.is_some_and(|key| key != remote)
            || remote == self.key_pair.public_key
            || (self.firewall)(&remote)
        {
            close();
            return;
        }
        // Duplicate selection and publication are one JS callback, so keep them atomic here too.
        let mut active = self
            .active_by_peer
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let previous = active.get(&remote).copied();
        let admitted = Arc::new(Admitted {
            close: Arc::clone(&close),
            closed: closed.clone(),
        });
        let mut topics: Vec<[u8; 32]> = topic.into_iter().collect();
        let mut replaced = None;
        if let Some(previous_id) = previous {
            let previous = self
                .connections
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&previous_id)
                .cloned();
            if let Some(previous) = previous.filter(|p| !*p.closed.borrow()) {
                // Both ends keep the stream the lower key dialled, whatever order they open in
                // (matches JS `keepDuplicateInnerStream`).
                if opened.is_initiator != (remote > self.key_pair.public_key) {
                    if let Some(t) = topic {
                        let mut ct = self.conn_topics.lock().unwrap_or_else(|e| e.into_inner());
                        let list = ct.entry(previous_id).or_default();
                        if !list.contains(&t) {
                            list.push(t);
                        }
                        drop(ct);
                        drop(active);
                        if let Some(cb) = &self.on_peer_topic {
                            cb(remote, t);
                        }
                    } else {
                        drop(active);
                    }
                    close();
                    return;
                }
                if let Some(inherited) = self
                    .conn_topics
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&previous_id)
                    .cloned()
                {
                    for t in inherited {
                        if !topics.contains(&t) {
                            topics.push(t);
                        }
                    }
                }
                replaced = Some(previous);
            }
        }
        let id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        self.conn_topics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, topics.clone());
        self.connections
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, Arc::clone(&admitted));
        active.insert(remote, id);
        drop(active);
        if let Some(previous) = replaced {
            (previous.close)();
        }
        let inner = Arc::clone(self);
        let mut watcher = closed.clone();
        tokio::spawn(async move {
            let _ = watcher.wait_for(|closed| *closed).await;
            inner
                .connections
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
            inner
                .conn_topics
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
            let mut peers = inner
                .active_by_peer
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if peers.get(&remote).is_some_and(|current| *current == id) {
                peers.remove(&remote);
            }
            drop(peers);
            inner.emit_update();
        });
        if let Some(on_connection) = &self.on_connection {
            on_connection(NoiseConnection {
                remote_public_key: remote,
                is_initiator: opened.is_initiator,
                handshake_hash: opened.handshake_hash,
                stream: opened.stream,
                close,
                closed,
                topics,
            });
        }
        self.emit_update();
    }

    /// `connectCandidateGuard(pubKey)`. Boxed: the close watcher starts another poll cycle, so the
    /// future would otherwise be recursive.
    fn connect_candidate_guard(
        self: &Arc<Self>,
        public_key: [u8; 32],
    ) -> BoxFuture<'_, Option<Arc<Guard>>> {
        Box::pin(async move {
            let conn = self
                .dht
                .connect(public_key, &self.transport_key_pair)
                .await
                .ok()?;
            // Until the guard is accepted, a failure or a dropped future closes the connection.
            let mut setup = Setup(Some(Arc::clone(&conn)));
            if self.closing() || self.suspended() {
                return None;
            }
            let bucket = self.bucket_of(&conn)?;
            let guard = Arc::new(Guard {
                public_key,
                bucket,
                conn: Arc::clone(&conn),
                rpc: Mutex::new(None),
                streams: Mutex::new(Some(HashMap::new())),
            });
            // The guard asks this endpoint to take an incoming circuit for its route, and tells
            // it when a circuit dies. The channel holds the swarm and the guard weakly: it never
            // keeps either alive.
            let handlers = ControlHandlers {
                handled: (1 << op::INC_OPEN) | (1 << op::CIRCUIT_DEAD),
                on_request: Some({
                    let inner = Arc::downgrade(self);
                    let guard = Arc::downgrade(&guard);
                    Arc::new(move |_, body, _| {
                        let live = inner.upgrade().zip(guard.upgrade());
                        Box::pin(async move {
                            let Body::GuardOpen(open) = body else {
                                return Err("Unknown operation".into());
                            };
                            let Some((inner, guard)) = live else {
                                return Ok(NOT_READY.into());
                            };
                            Ok(inc_open(inner, guard, open).await.into())
                        })
                    })
                }),
                on_event: Some({
                    let guard = Arc::downgrade(&guard);
                    Arc::new(move |_, body, _| {
                        if let (Some(guard), Body::GuardCircuitDead(GuardCircuitDead { udx_id })) =
                            (guard.upgrade(), body)
                        {
                            let close = u32::try_from(udx_id).ok().and_then(|id| {
                                guard
                                    .streams
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .as_ref()?
                                    .get(&id)
                                    .cloned()
                            });
                            if let Some(close) = close {
                                close();
                            }
                        }
                    })
                }),
                // A guard channel that closes, at open or later, leaves the guard unusable:
                // nothing else runs on its dedicated connection.
                on_close: Some({
                    let conn = Arc::clone(&conn);
                    Arc::new(move |_| conn.destroy())
                }),
                ..ControlHandlers::default()
            };
            // A guard on another version refuses the channel, and one that refuses the
            // endpoint is no better: it is not usable, its dedicated connection is closed, and
            // this endpoint never goes around it.
            let opened = async {
                let mux = self.dht.protomux(&conn).await?;
                mux.ready();
                let rpc = open_channel(&mux, &GUARD_CHANNEL, handlers, HELLO_TIMEOUT).await?;
                let hello = GuardHello {
                    role: "endpoint".into(),
                };
                match rpc.call(op::HELLO, hello.into(), HELLO_TIMEOUT).await? {
                    Body::GuardAck(GuardAck { status: 1 }) => Ok(rpc),
                    _ => Err(Error::Rejected("Guard refused the endpoint")),
                }
            }
            .await;
            *guard.rpc.lock().unwrap_or_else(|e| e.into_inner()) = Some(opened.ok()?);
            setup.0 = None;
            let inner = Arc::clone(self);
            let watched = Arc::clone(&guard);
            tokio::spawn(async move {
                conn.closed().await;
                watched.rpc.lock().unwrap_or_else(|e| e.into_inner()).take();
                // Closed under the lock `track` uses: a circuit completing later is refused.
                let streams = watched
                    .streams
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                    .unwrap_or_default();
                for close in streams.into_values() {
                    close();
                }
                {
                    let mut guards = inner.guards.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(index) = guards.iter().position(|g| Arc::ptr_eq(g, &watched)) {
                        guards.remove(index);
                    }
                }
                if !inner.closing() && !inner.suspended() {
                    if inner.usable_guards() < 2 {
                        inner.set_state(RoutingState::Bootstrapping);
                    }
                    let inner = Arc::clone(&inner);
                    tokio::spawn(async move {
                        inner.poll_all().await;
                    });
                }
            });
            Some(guard)
        })
    }

    /// `discoverGuards()`.
    async fn discover_guards(self: &Arc<Self>) -> bool {
        {
            let mut guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
            guards.retain(|guard| !guard.rpc_closed());
        }
        if self.usable_guards() >= 2 {
            return true;
        }
        let mut lookups = FuturesUnordered::new();
        for topic in GUARD_TOPICS.iter() {
            let topic = *topic;
            let dht = Arc::clone(&self.dht);
            lookups.push(async move {
                tokio::time::timeout(Duration::from_millis(4000), dht.lookup(topic))
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .unwrap_or_default()
            });
        }
        let mut candidates: Vec<[u8; 32]> = Vec::new();
        while let Some(peers) = lookups.next().await {
            let existing = self.guard_list();
            for peer in peers {
                if existing.iter().any(|guard| guard.public_key == peer) {
                    continue;
                }
                if !candidates.contains(&peer) {
                    candidates.push(peer);
                }
            }
        }
        // Fisher-Yates with the same bias the JS shuffle has.
        for i in (1..candidates.len()).rev() {
            let bytes: [u8; 4] = rand_bytes();
            let j = (u32::from_be_bytes(bytes) % (i as u32 + 1)) as usize;
            candidates.swap(i, j);
        }
        let mut used: HashSet<String> = self
            .guard_list()
            .iter()
            .map(|guard| guard.bucket.clone())
            .collect();
        for public_key in candidates {
            if self.usable_guards() >= 2 || self.closing() || self.suspended() {
                break;
            }
            let Some(guard) = self.connect_candidate_guard(public_key).await else {
                continue;
            };
            if used.contains(&guard.bucket) {
                guard.conn.destroy();
                continue;
            }
            used.insert(guard.bucket.clone());
            // Admitted under the lock its close watcher removes it with: a guard whose
            // connection already closed is not added.
            let mut guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.rpc_closed() {
                guards.push(guard);
            }
        }
        self.usable_guards() >= 2
    }

    /// `publishPresence()`.
    async fn publish_presence(self: &Arc<Self>) -> Result<bool> {
        if self.closing() || self.suspended() {
            return Ok(false);
        }
        if self.usable_guards() < 2 {
            return Ok(false);
        }
        let guards = self.guard_list();
        let primary = Arc::clone(&guards[0]);
        let Some(primary_rpc) = primary.rpc() else {
            return Ok(false);
        };
        let now = now_ms();
        let token = self.route_token();
        let epoch = rv_epoch(now);
        let published = self
            .published
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|stamp| (stamp.guard, stamp.token, stamp.epoch.clone()));
        let need_card_renewal = self
            .cached_card
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
            || published
                .as_ref()
                .is_none_or(|(guard, published_token, published_epoch)| {
                    *guard != primary.public_key
                        || *published_token != token
                        || *published_epoch != epoch
                })
            || now >= self.next_renewal_at.load(Ordering::Relaxed);
        if need_card_renewal {
            let register = GuardRegister {
                route_token: token,
                ttl_ms: ROUTE_TTL_MS,
            };
            let ack = primary_rpc
                .call(op::REGISTER, register.into(), Duration::from_millis(5000))
                .await?;
            if !matches!(ack, Body::GuardAck(GuardAck { status: 1 })) {
                return Err(Error::Rejected("Guard rejected route"));
            }
            let seq = self.card_seq.fetch_add(1, Ordering::Relaxed);
            let card = encode_signed_card(
                &self.key_pair,
                &primary.public_key,
                &token,
                seq,
                now + ROUTE_TTL_MS,
            );
            let sealed = seal_box(&card, &peer_seal_key(&self.key_pair.public_key));
            let put = GuardPutMutable {
                public_key: self.key_pair.public_key,
                seq,
                signature: sign_dht_mutable(seq, &sealed, &self.key_pair),
                value: sealed.into(),
            };
            let ack = primary_rpc
                .call(op::PUT_MUTABLE, put.into(), Duration::from_millis(8000))
                .await?;
            if !matches!(ack, Body::GuardAck(GuardAck { status: 1 })) {
                return Err(Error::Rejected("Guard failed to publish mutable card"));
            }
            *self.cached_card.lock().unwrap_or_else(|e| e.into_inner()) = Some(card);
            *self.published.lock().unwrap_or_else(|e| e.into_inner()) = Some(PublishStamp {
                guard: primary.public_key,
                token,
                epoch: epoch.clone(),
            });
            self.next_renewal_at
                .store(now + ROUTE_TTL_MS / 2, Ordering::Relaxed);
        }
        let sources = self.joined_list();
        let cached_card = self
            .cached_card
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default();
        for source in sources {
            if !need_card_renewal
                && let Some((last_epoch, last_guard, last_token, renewal)) = source.stamp()
                && last_guard == primary.public_key
                && last_epoch == epoch
                && last_token == token
                && now < renewal
            {
                continue;
            }
            let ok = rv_register(
                &primary_rpc,
                &source.source_key,
                &epoch,
                source.slot_id,
                &cached_card,
            )
            .await;
            if ok {
                let still_joined = self
                    .joined
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&source.id)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &source));
                if !still_joined {
                    if !primary.rpc_closed() {
                        rv_unregister(&primary_rpc, &source.source_key, &epoch, source.slot_id);
                    }
                    continue;
                }
                source.set_stamp(SourceStamp {
                    epoch: epoch.clone(),
                    guard: primary.public_key,
                    token,
                    next_renewal_at: now + ROUTE_TTL_MS / 2,
                });
            }
        }
        for entry in self.topic_list() {
            let TopicPublishSnapshot {
                servers,
                server_gen,
                slot_id,
                stamp,
            } = entry.publish_snapshot();
            if servers == 0 {
                continue;
            }
            if !need_card_renewal
                && let Some((last_epoch, last_guard, last_token, renewal)) = stamp
                && last_guard == primary.public_key
                && last_epoch == epoch
                && last_token == token
                && now < renewal
            {
                continue;
            }
            if !rv_register(&primary_rpc, &entry.topic, &epoch, slot_id, &cached_card).await {
                continue;
            }
            // The check and the stamp go under the locks that session destroy and rejoin take, so
            // a stale publish never stamps a newer generation and always unregisters its own slot.
            let kept = {
                let topics = self.topics.lock().unwrap_or_else(|e| e.into_inner());
                let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
                let current = topics
                    .get(&entry.topic)
                    .is_some_and(|current| Arc::ptr_eq(current, &entry))
                    && ts.servers > 0
                    && ts.server_gen == server_gen
                    && ts.slot_id == slot_id;
                if current {
                    ts.last = Some(SourceStamp {
                        epoch: epoch.clone(),
                        guard: primary.public_key,
                        token,
                        next_renewal_at: now + ROUTE_TTL_MS / 2,
                    });
                }
                current
            };
            if !kept && !primary.rpc_closed() {
                rv_unregister(&primary_rpc, &entry.topic, &epoch, slot_id);
            }
        }
        // A guard may have gone during the awaits above: READY only with two still usable;
        // otherwise the state stays what that guard's close set.
        if self.usable_guards() < 2 {
            return Ok(false);
        }
        self.set_state(RoutingState::Ready);
        Ok(true)
    }

    fn joined_list(&self) -> Vec<Arc<Source>> {
        self.joined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// `ensureGuardsAndPublish()`: one publish cycle at a time; callers that arrive mid-cycle
    /// wait and then run their own (the JS loop re-runs on `ensureDirty`, which is equivalent
    /// for an idempotent publish).
    async fn ensure_guards_and_publish(self: &Arc<Self>) -> bool {
        if self.closing() || self.suspended() {
            return false;
        }
        let lock = Arc::clone(&self.ensure_lock);
        let _guard = lock.lock().await;
        if self.closing() || self.suspended() {
            return false;
        }
        if !self.discover_guards().await {
            self.set_state(RoutingState::Unavailable);
            return false;
        }
        match self.publish_presence().await {
            Ok(ok) => ok,
            Err(_) => {
                self.set_state(RoutingState::Unavailable);
                false
            }
        }
    }

    /// `dialCard(card, topic)`.
    async fn dial_card(self: &Arc<Self>, card: SignedCard, topic: Option<[u8; 32]>) {
        if self.closing() || self.suspended() {
            return;
        }
        let peer = card.inner_public_key;
        let existing_id = self
            .active_by_peer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&peer)
            .copied();
        if let Some(conn_id) = existing_id {
            if let Some(t) = topic {
                let mut ct = self.conn_topics.lock().unwrap_or_else(|e| e.into_inner());
                let list = ct.entry(conn_id).or_default();
                if !list.contains(&t) {
                    list.push(t);
                }
                drop(ct);
                if let Some(cb) = &self.on_peer_topic {
                    cb(peer, t);
                }
            }
            return;
        }
        if peer == self.key_pair.public_key
            || !self
                .dialing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(peer)
        {
            return;
        }
        if (self.firewall)(&peer) {
            self.dialing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&peer);
            return;
        }
        if self.usable_guards() < 2 && !self.ensure_guards_and_publish().await {
            self.dialing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&peer);
            return;
        }
        let candidates: Vec<Arc<Guard>> = self
            .guard_list()
            .into_iter()
            .filter(|guard| !guard.rpc_closed() && guard.public_key != card.guard_public_key)
            .collect();
        for source_guard in candidates {
            let Some(source_rpc) = source_guard.rpc() else {
                continue;
            };
            let mut raw: Option<Arc<dyn RawStream>> = None;
            let result = async {
                let stream = dht::alloc_raw_stream(&self.dht, &source_guard.conn, true).await?;
                raw = Some(Arc::clone(&stream));
                // A guard may have gone while the stream was allocated: no dial with fewer
                // than two usable guards.
                if self.usable_guards() < 2 {
                    return Err(Error::Closed("Fewer than two usable guards"));
                }
                let dial = GuardDial {
                    guard_key: card.guard_public_key,
                    route_token: card.route_token,
                    udx_id: u64::from(stream.id()),
                    bucket: source_guard.bucket.clone(),
                };
                let reply = match source_rpc
                    .call(op::DIAL_OPEN, dial.into(), Duration::from_millis(10_000))
                    .await?
                {
                    Body::GuardReady(reply) => reply,
                    _ => return Err(Error::Rejected("Guard rejected dial")),
                };
                // Bounds first, then the outcome: status 2 (not diverse) only with a valid id.
                let Some(remote) = ready(&reply) else {
                    if reply.status == 2 && is_u32(reply.udx_id) {
                        return Err(Error::Rejected("Non-diverse hop"));
                    }
                    return Err(Error::Rejected("Guard rejected dial"));
                };
                self.dht
                    .connect_raw_stream(&source_guard.conn, &stream, remote)
                    .await?;
                let udx_id = stream.id();
                let pending = self
                    .dht
                    .open_noise(
                        true,
                        Arc::clone(&stream),
                        &self.key_pair,
                        Some(card.inner_public_key),
                        8000,
                    )
                    .await?;
                if !source_guard.track(udx_id, Arc::clone(&pending.close)) {
                    (pending.close)();
                    return Err(Error::Closed("Guard closed"));
                }
                let close = Arc::clone(&pending.close);
                let guard = Arc::clone(&source_guard);
                let mut closed = pending.closed.clone();
                tokio::spawn(async move {
                    let _ = closed.wait_for(|closed| *closed).await;
                    guard.untrack(udx_id);
                    close();
                });
                self.admit_inner_stream(pending, Some(card.inner_public_key), topic);
                raw = None;
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    self.dialing
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&peer);
                    return;
                }
                Err(Error::Rejected("Non-diverse hop")) => {
                    if let Some(stream) = &raw {
                        stream.destroy();
                    }
                    continue;
                }
                Err(_) => {
                    if let Some(stream) = &raw {
                        stream.destroy();
                    }
                    break;
                }
            }
        }
        self.dialing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&peer);
    }

    /// `lookupAndDialPeer(pk)`.
    async fn lookup_and_dial_peer(self: &Arc<Self>, public_key: [u8; 32]) {
        if self.closing()
            || self.suspended()
            || self
                .active_by_peer
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&public_key)
            || self
                .dialing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&public_key)
        {
            return;
        }
        if self.usable_guards() < 2 && !self.ensure_guards_and_publish().await {
            return;
        }
        let Some(guard) = self.guard_list().first().cloned() else {
            return;
        };
        let Some(rpc) = guard.rpc() else {
            return;
        };
        let key = GuardKey { key: public_key };
        let Ok(Body::GuardGetResult(GuardGetResult {
            record: Some(record),
        })) = rpc
            .call(op::GET_MUTABLE, key.into(), Duration::from_millis(6000))
            .await
        else {
            return;
        };
        if !is_u32(record.seq) || !is_card(&record.value) {
            return;
        }
        let value = &record.value[..];
        if !verify_dht_mutable(&record.signature, record.seq, value, &public_key) {
            return;
        }
        let Some(plain) = open_box(value, &peer_seal_key(&public_key)) else {
            return;
        };
        let Some(card) = decode_and_verify_card(&plain, now_ms(), Some(&public_key)) else {
            return;
        };
        if self.accept_valid_card(&card) {
            self.dial_card(card, None).await;
        }
    }

    /// `refreshSourceDiscovery(src)`.
    async fn refresh_source_discovery(self: &Arc<Self>, source: Arc<Source>) {
        let source_topic = hypercore::crypto::discovery_key(&source.source_key);
        self.lookup_rendezvous(&source.source_key, source_topic)
            .await;
    }

    /// `refreshTopicDiscovery(entry)`.
    async fn refresh_topic_discovery(self: &Arc<Self>, entry: Arc<TopicEntry>) {
        self.lookup_rendezvous(&entry.topic, entry.topic).await;
    }

    /// What both refreshes do: `rvLookup` of `key`'s rendezvous topic for this epoch and the
    /// last at the first guard, then a dial of each valid card found, its connection tagged with
    /// `topic`.
    async fn lookup_rendezvous(self: &Arc<Self>, key: &[u8; 32], topic: [u8; 32]) {
        if self.closing() || self.suspended() {
            return;
        }
        if self.usable_guards() < 2 && !self.ensure_guards_and_publish().await {
            return;
        }
        let Some(guard) = self.guard_list().first().cloned() else {
            return;
        };
        let Some(rpc) = guard.rpc() else {
            return;
        };
        let now = now_ms();
        let epoch_now = now / RV_EPOCH_MS;
        let seal_key = rv_seal_key(key);
        for epoch in [epoch_now, epoch_now.saturating_sub(1)] {
            let rv = rv_topic(key, &epoch.to_string());
            let lookup = GuardKey { key: rv };
            let Ok(Body::GuardCards(GuardCards { cards })) = rpc
                .call(op::RV_LOOKUP, lookup.into(), Duration::from_millis(6000))
                .await
            else {
                continue;
            };
            let at = now_ms();
            for sealed in cards {
                let Some(plain) = open_box(&sealed, &seal_key) else {
                    continue;
                };
                let Some(card) = decode_and_verify_card(&plain, at, None) else {
                    continue;
                };
                if !self.accept_valid_card(&card) {
                    continue;
                }
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    inner.dial_card(card, Some(topic)).await;
                });
            }
        }
    }

    /// `pollAll()`.
    async fn poll_all(self: &Arc<Self>) {
        if self.closing() || self.suspended() {
            return;
        }
        self.ensure_guards_and_publish().await;
        if self.usable_guards() < 2 {
            return;
        }
        let mut seen_keys = HashSet::new();
        let mut work: FuturesUnordered<BoxFuture<'static, ()>> = FuturesUnordered::new();
        for source in self.joined_list() {
            if !seen_keys.insert(source.source_key) {
                continue;
            }
            let inner = Arc::clone(self);
            work.push(Box::pin(async move {
                inner.refresh_source_discovery(source).await;
            }));
        }
        for entry in self.topic_list() {
            if entry.roles().clients == 0 {
                continue;
            }
            let inner = Arc::clone(self);
            work.push(Box::pin(async move {
                inner.refresh_topic_discovery(entry).await;
            }));
        }
        let peers: Vec<[u8; 32]> = self
            .explicit_peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        for peer in peers {
            let inner = Arc::clone(self);
            work.push(Box::pin(async move {
                inner.lookup_and_dial_peer(peer).await;
            }));
        }
        while work.next().await.is_some() {}
    }

    /// `leaveSource(id)`.
    async fn leave_source(self: &Arc<Self>, id: &str) {
        let source = self
            .joined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        let Some(source) = source else {
            return;
        };
        let Some((epoch, guard, _, _)) = source.stamp() else {
            return;
        };
        let guard = self
            .guard_list()
            .into_iter()
            .find(|candidate| candidate.public_key == guard);
        let Some(guard) = guard.filter(|guard| !guard.rpc_closed()) else {
            return;
        };
        let Some(rpc) = guard.rpc() else {
            return;
        };
        rv_unregister(&rpc, &source.source_key, &epoch, source.slot_id);
    }

    fn topic_list(&self) -> Vec<Arc<TopicEntry>> {
        self.topics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Sends `rvUnregister` for a previously stamped topic slot generation.
    fn unregister_topic_slot(&self, topic: &[u8; 32], slot_id: [u8; 16], last: SourceStamp) {
        let guard = self
            .guard_list()
            .into_iter()
            .find(|candidate| candidate.public_key == last.guard);
        if let Some(guard) = guard.filter(|guard| !guard.rpc_closed())
            && let Some(rpc) = guard.rpc()
        {
            rv_unregister(&rpc, topic, &last.epoch, slot_id);
        }
    }

    /// `leave(topic)`: ends every session on `topic` and takes its slot back.
    fn leave_topic(&self, topic: &[u8; 32]) {
        let unregister = {
            let entry = self
                .topics
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(topic);
            let Some(entry) = entry else {
                return;
            };
            let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions = 0;
            ts.servers = 0;
            ts.clients = 0;
            let old_slot = ts.slot_id;
            let old_last = ts.last.take();
            ts.server_gen = ts.server_gen.wrapping_add(1);
            ts.slot_id = rand_bytes();
            old_last.map(|last| (entry.topic, old_slot, last))
        };
        if let Some((topic, slot_id, last)) = unregister {
            self.unregister_topic_slot(&topic, slot_id, last);
        }
    }
}

/// `rvRegister`: the node's card, sealed for `key`, in slot `slot_id` of `key`'s rendezvous
/// topic for `epoch`; `true` once the guard acked it.
async fn rv_register(
    rpc: &Control,
    key: &[u8; 32],
    epoch: &str,
    slot_id: [u8; 16],
    card: &[u8],
) -> bool {
    let register = GuardRvRegister {
        topic: rv_topic(key, epoch),
        slot_id,
        ttl_ms: ROUTE_TTL_MS,
        sealed_card: seal_box(card, &rv_seal_key(key)).into(),
    };
    matches!(
        rpc.call(
            op::RV_REGISTER,
            register.into(),
            Duration::from_millis(6000)
        )
        .await,
        Ok(Body::GuardAck(GuardAck { status: 1 }))
    )
}

/// `rvUnregister` of slot `slot_id` of `key`'s rendezvous topic for `epoch`: one event, sent as
/// it comes and never resent.
fn rv_unregister(rpc: &Control, key: &[u8; 32], epoch: &str, slot_id: [u8; 16]) {
    let slot = GuardRvSlot {
        topic: rv_topic(key, epoch),
        slot_id,
    };
    rpc.push(op::RV_UNREGISTER, slot.into());
}

/// A circuit that was not opened.
const NOT_READY: GuardReady = GuardReady {
    status: 0,
    udx_id: 0,
};

/// `incOpen` on an endpoint's guard channel: take the incoming circuit for this route.
async fn inc_open(inner: Arc<SwarmInner>, guard: Arc<Guard>, open: GuardOpen) -> GuardReady {
    if inner.closing()
        || inner.suspended()
        || open.route_token != inner.route_token()
        || !is_u32(open.udx_id)
        || open.udx_id == 0
    {
        return NOT_READY;
    }
    let caller_udx = open.udx_id as u32;
    let result = async {
        let stream = dht::alloc_raw_stream(&inner.dht, &guard.conn, true).await?;
        inner
            .dht
            .connect_raw_stream(&guard.conn, &stream, caller_udx)
            .await?;
        let udx_id = stream.id();
        let pending = inner
            .dht
            .open_noise(false, Arc::clone(&stream), &inner.key_pair, None, 8000)
            .await?;
        // The guard may have gone while this was set up: then the circuit, and the handshake
        // under way on it, are closed and nothing is admitted.
        if !guard.track(udx_id, Arc::clone(&pending.close)) {
            (pending.close)();
            stream.destroy();
            return Err(Error::Closed("Guard closed"));
        }
        // A responder closes the raw stream when the inner stream closes.
        let close = Arc::clone(&pending.close);
        let guard = Arc::clone(&guard);
        let mut closed = pending.closed.clone();
        tokio::spawn(async move {
            let _ = closed.wait_for(|closed| *closed).await;
            guard.untrack(udx_id);
            close();
            stream.destroy();
        });
        inner.admit_inner_stream(pending, None, None);
        Ok::<u32, Error>(udx_id)
    }
    .await;
    match result {
        Ok(udx_id) => GuardReady {
            status: 1,
            udx_id: u64::from(udx_id),
        },
        Err(_) => NOT_READY,
    }
}

/// A live private swarm.
#[derive(Clone)]
pub struct PrivateSwarm {
    inner: Arc<SwarmInner>,
}

/// `createPrivateSwarm(...)`; the [`Dht`] must have been opened with the same bind/bootstrap.
pub fn create_private_swarm(dht: Arc<dyn Dht>, opts: SwarmOptions) -> PrivateSwarm {
    let allow_loopback = opts
        .allow_loopback
        .unwrap_or_else(|| super::is_local_bootstrap(opts.host.as_deref(), &opts.bootstrap));
    let key_pair = opts
        .key_pair
        .unwrap_or_else(|| KeyPair::from_seed(rand_bytes()));
    let inner = Arc::new(SwarmInner {
        dht,
        key_pair,
        transport_key_pair: KeyPair::from_seed(rand_bytes()),
        allow_loopback,
        resolve_address: opts.resolve_address,
        firewall: opts.firewall.unwrap_or_else(|| Arc::new(|_| false)),
        on_connection: opts.on_connection,
        on_peer_topic: opts.on_peer_topic,
        on_update: opts.on_update,
        guards: Mutex::new(Vec::new()),
        connections: Mutex::new(HashMap::new()),
        conn_topics: Mutex::new(HashMap::new()),
        active_by_peer: Mutex::new(HashMap::new()),
        dialing: Mutex::new(HashSet::new()),
        explicit_peers: Mutex::new(HashSet::new()),
        joined: Mutex::new(HashMap::new()),
        topics: Mutex::new(HashMap::new()),
        highest_seq: Mutex::new(HashMap::new()),
        route_token: Mutex::new(rand_bytes()),
        card_seq: AtomicU64::new(1),
        cached_card: Mutex::new(None),
        published: Mutex::new(None),
        next_renewal_at: AtomicU64::new(0),
        state: Mutex::new(RoutingState::Bootstrapping),
        suspended: AtomicBool::new(false),
        closing: AtomicBool::new(false),
        ensure_lock: Arc::new(AsyncMutex::new(())),
        next_stream_id: AtomicU64::new(1),
        poll_task: Mutex::new(None),
    });
    {
        let inner = Arc::clone(&inner);
        tokio::spawn(async move {
            inner.ensure_guards_and_publish().await;
        });
    }
    let poll = tokio::spawn({
        let inner = Arc::clone(&inner);
        async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(4));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if inner.closing() {
                    return;
                }
                inner.poll_all().await;
            }
        }
    });
    *inner.poll_task.lock().unwrap_or_else(|e| e.into_inner()) = Some(poll);
    PrivateSwarm { inner }
}

impl PrivateSwarm {
    pub fn key_pair(&self) -> &KeyPair {
        &self.inner.key_pair
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.inner.key_pair.public_key
    }

    pub fn private_routing(&self) -> PrivateRouting {
        PrivateRouting {
            inner: Arc::clone(&self.inner),
        }
    }

    /// `swarm.connections.size`.
    pub fn connection_count(&self) -> usize {
        self.inner
            .connections
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// `await swarm.listening`.
    pub async fn listen(&self) -> bool {
        self.inner.ensure_guards_and_publish().await
    }

    /// `swarm.joinSource(id, sourceKey)`.
    pub fn join_source(&self, id: &str, source_key: &[u8; 32]) -> SourceHandle {
        let existing = self
            .inner
            .joined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned();
        let topic = rv_topic(source_key, &rv_epoch(now_ms()));
        if let Some(source) = existing {
            return SourceHandle {
                topic: source.topic,
                is_server: false,
                is_client: true,
                inner: Arc::clone(&self.inner),
                id: Some(source.id.clone()),
            };
        }
        let source = Arc::new(Source {
            id: id.to_owned(),
            source_key: *source_key,
            slot_id: rand_bytes(),
            last: Mutex::new(None),
            topic,
        });
        self.inner
            .joined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_owned(), Arc::clone(&source));
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            inner.poll_all().await;
        });
        SourceHandle {
            topic,
            is_server: false,
            is_client: true,
            inner: Arc::clone(&self.inner),
            id: Some(id.to_owned()),
        }
    }

    /// `swarm.leaveSource(id)`.
    pub async fn leave_source(&self, id: &str) {
        self.inner.leave_source(id).await;
    }

    /// `swarm.join(topic, { server, client })`: a session on `topic`. While a server session is
    /// on it, the node's card sits in the topic's rendezvous slot at the primary guard; a client
    /// session looks the topic up there on each poll and dials the cards it finds, so two nodes
    /// meet on a topic with no connection between them before.
    pub fn join(&self, topic: [u8; 32], server: bool, client: bool) -> TopicSession {
        let entry = {
            let mut topics = self.inner.topics.lock().unwrap_or_else(|e| e.into_inner());
            let entry = Arc::clone(
                topics
                    .entry(topic)
                    .or_insert_with(|| Arc::new(TopicEntry::new(topic))),
            );
            let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions += 1;
            if server {
                if ts.servers == 0 {
                    ts.server_gen = ts.server_gen.wrapping_add(1);
                    ts.slot_id = rand_bytes();
                    ts.last = None;
                }
                ts.servers += 1;
            }
            if client {
                ts.clients += 1;
            }
            drop(ts);
            entry
        };
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            inner.poll_all().await;
        });
        TopicSession(Arc::new(TopicSessionState {
            swarm: Arc::clone(&self.inner),
            entry,
            is_server: server,
            is_client: client,
            destroyed: AtomicBool::new(false),
        }))
    }

    /// `swarm.leave(topic)`: ends every session on `topic` and takes its slot back.
    pub fn leave(&self, topic: [u8; 32]) {
        self.inner.leave_topic(&topic);
    }

    /// `swarm.joinPeer(publicKey)`.
    pub fn join_peer(&self, public_key: [u8; 32]) {
        if public_key == self.inner.key_pair.public_key {
            return;
        }
        self.inner
            .explicit_peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(public_key);
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            inner.lookup_and_dial_peer(public_key).await;
        });
    }

    /// `swarm.leavePeer(publicKey)`.
    pub fn leave_peer(&self, public_key: [u8; 32]) {
        self.inner
            .explicit_peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&public_key);
    }

    /// `swarm.status(topic)`: a joined source's handle, else a joined topic's.
    pub fn status(&self, topic: [u8; 32]) -> Option<SourceHandle> {
        let source = self
            .inner
            .joined_list()
            .into_iter()
            .find(|source| source.topic == topic);
        if let Some(source) = source {
            return Some(SourceHandle {
                topic: source.topic,
                is_server: false,
                is_client: true,
                inner: Arc::clone(&self.inner),
                id: Some(source.id.clone()),
            });
        }
        let entry = self
            .inner
            .topics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&topic)
            .cloned()?;
        let roles = entry.roles();
        Some(SourceHandle {
            topic,
            is_server: roles.servers > 0,
            is_client: roles.clients > 0,
            inner: Arc::clone(&self.inner),
            id: None,
        })
    }

    /// `swarm.topics()`.
    pub fn topics(&self) -> Vec<SourceHandle> {
        self.inner
            .joined_list()
            .into_iter()
            .map(|source| SourceHandle {
                topic: source.topic,
                is_server: false,
                is_client: true,
                inner: Arc::clone(&self.inner),
                id: Some(source.id.clone()),
            })
            .collect()
    }

    pub async fn suspend(&self) {
        if self.inner.suspended.swap(true, Ordering::Relaxed) || self.inner.closing() {
            return;
        }
        self.inner.set_state(RoutingState::Suspended);
        *self
            .inner
            .published
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        self.inner.next_renewal_at.store(0, Ordering::Relaxed);
        *self
            .inner
            .cached_card
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        let connections: Vec<Arc<Admitted>> = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, admitted)| admitted)
            .collect();
        for admitted in connections {
            (admitted.close)();
        }
        self.inner
            .active_by_peer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let guards: Vec<Arc<Guard>> = self
            .inner
            .guards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for guard in guards {
            guard.conn.destroy();
        }
        let _ = self.inner.dht.suspend().await;
    }

    pub async fn resume(&self) {
        if !self.inner.suspended.load(Ordering::Relaxed) || self.inner.closing() {
            return;
        }
        let _ = self.inner.dht.resume().await;
        *self
            .inner
            .route_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = rand_bytes();
        self.inner.suspended.store(false, Ordering::Relaxed);
        self.inner.set_state(RoutingState::Bootstrapping);
        self.inner.poll_all().await;
    }

    /// `swarm.clear()`: leaves every source and topic and forgets explicit peers.
    pub async fn clear(&self) {
        let ids: Vec<String> = self
            .inner
            .joined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        for id in ids {
            self.inner.leave_source(&id).await;
        }
        let topics: Vec<[u8; 32]> = self
            .inner
            .topics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect();
        for topic in topics {
            self.inner.leave_topic(&topic);
        }
        self.inner
            .explicit_peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub async fn destroy(&self) {
        if self.inner.closing.swap(true, Ordering::Relaxed) {
            return;
        }
        self.inner.set_state(RoutingState::Destroyed);
        if let Some(task) = self
            .inner
            .poll_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            task.abort();
        }
        let connections: Vec<Arc<Admitted>> = self
            .inner
            .connections
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, admitted)| admitted)
            .collect();
        for admitted in connections {
            (admitted.close)();
        }
        self.inner
            .active_by_peer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let guards: Vec<Arc<Guard>> = self
            .inner
            .guards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for guard in guards {
            guard.conn.destroy();
        }
        let _ = self.inner.dht.destroy().await;
    }
}

/// Options for [`publish_standalone_route_card`].
pub struct StandaloneCardOptions {
    pub host: Option<String>,
    pub bootstrap: Vec<String>,
    pub guard_public_key: [u8; 32],
    pub advertised_key_pair: KeyPair,
    /// Defaults to `advertised_key_pair`.
    pub responder_key_pair: Option<KeyPair>,
    pub on_inner_connection: Option<Arc<dyn Fn(NoiseConnection) + Send + Sync>>,
}

/// `publishStandaloneRouteCard(...)`: one endpoint-less card, used by the diagnostics page.
///
/// Unlike the JS original, the DHT is supplied by the caller (the same seam the guard and swarm
/// use); [`StandaloneRouteCard::close`] therefore only tears down the control connection.
pub async fn publish_standalone_route_card(
    dht: Arc<dyn Dht>,
    opts: StandaloneCardOptions,
) -> Result<StandaloneRouteCard> {
    let transport_key_pair = KeyPair::from_seed(rand_bytes());
    let conn = dht
        .connect(opts.guard_public_key, &transport_key_pair)
        .await?;
    let route_token: [u8; 32] = rand_bytes();
    let responder = opts
        .responder_key_pair
        .unwrap_or_else(|| opts.advertised_key_pair.clone());
    let handlers = ControlHandlers {
        handled: 1 << op::INC_OPEN,
        on_request: Some({
            let dht = Arc::clone(&dht);
            let conn = Arc::clone(&conn);
            let on_inner_connection = opts.on_inner_connection.clone();
            Arc::new(move |_, body, _| {
                let dht = Arc::clone(&dht);
                let conn = Arc::clone(&conn);
                let responder = responder.clone();
                let on_inner_connection = on_inner_connection.clone();
                Box::pin(async move {
                    let Body::GuardOpen(open) = body else {
                        return Err("Unknown operation".into());
                    };
                    let not_ready = GuardReady {
                        status: 0,
                        udx_id: 0,
                    };
                    if !is_u32(open.udx_id) || open.udx_id == 0 {
                        return Ok(not_ready.into());
                    }
                    let result = async {
                        let stream = dht::alloc_raw_stream(&dht, &conn, true).await?;
                        dht.connect_raw_stream(&conn, &stream, open.udx_id as u32)
                            .await?;
                        let id = stream.id();
                        let pending = dht
                            .open_noise(false, Arc::clone(&stream), &responder, None, 8000)
                            .await?;
                        Ok::<(u32, PendingNoise), Error>((id, pending))
                    }
                    .await;
                    let Ok((id, pending)) = result else {
                        return Ok(not_ready.into());
                    };
                    let PendingNoise {
                        opened,
                        close,
                        closed,
                    } = pending;
                    tokio::spawn(async move {
                        match opened.await {
                            Ok(opened) => match on_inner_connection {
                                Some(on_inner_connection) => on_inner_connection(NoiseConnection {
                                    remote_public_key: opened.remote_public_key,
                                    is_initiator: opened.is_initiator,
                                    handshake_hash: opened.handshake_hash,
                                    stream: opened.stream,
                                    close,
                                    closed,
                                    topics: Vec::new(),
                                }),
                                None => close(),
                            },
                            Err(_) => close(),
                        }
                    });
                    Ok(GuardReady {
                        status: 1,
                        udx_id: u64::from(id),
                    }
                    .into())
                })
            })
        }),
        ..ControlHandlers::default()
    };
    // Every step must be accepted; on any failure the connection is closed before the error.
    let published = async {
        let mux = dht.protomux(&conn).await?;
        mux.ready();
        let rpc = open_channel(&mux, &GUARD_CHANNEL, handlers, HELLO_TIMEOUT).await?;
        let accepted = |answer: Body, refusal| match answer {
            Body::GuardAck(GuardAck { status: 1 }) => Ok(()),
            _ => Err(Error::Rejected(refusal)),
        };
        let hello = GuardHello {
            role: "endpoint".into(),
        };
        accepted(
            rpc.call(op::HELLO, hello.into(), HELLO_TIMEOUT).await?,
            "Guard refused the endpoint",
        )?;
        let register = GuardRegister {
            route_token,
            ttl_ms: ROUTE_TTL_MS,
        };
        accepted(
            rpc.call(op::REGISTER, register.into(), HELLO_TIMEOUT)
                .await?,
            "Guard rejected route",
        )?;
        let seq = 1u64;
        let card = encode_signed_card(
            &opts.advertised_key_pair,
            &opts.guard_public_key,
            &route_token,
            seq,
            now_ms() + ROUTE_TTL_MS,
        );
        let sealed = seal_box(&card, &peer_seal_key(&opts.advertised_key_pair.public_key));
        let put = GuardPutMutable {
            public_key: opts.advertised_key_pair.public_key,
            seq,
            signature: sign_dht_mutable(seq, &sealed, &opts.advertised_key_pair),
            value: sealed.into(),
        };
        accepted(
            rpc.call(op::PUT_MUTABLE, put.into(), Duration::from_millis(6000))
                .await?,
            "Guard failed to publish mutable card",
        )
    }
    .await;
    if let Err(error) = published {
        conn.destroy();
        return Err(error);
    }
    Ok(StandaloneRouteCard { conn })
}

/// The teardown handle for [`publish_standalone_route_card`].
pub struct StandaloneRouteCard {
    conn: Arc<dyn Connection>,
}

impl StandaloneRouteCard {
    /// Closes the guard connection.
    pub async fn close(&self) {
        self.conn.destroy();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::private_overlay::dht::{
        AcceptFn, ConnectionHandler, LengthFrames, MutableRecord, Server,
    };
    use protomux::Mux;
    use std::net::SocketAddr;
    use tokio::sync::watch;

    /// No transport: the test hands opened streams straight to the admission code.
    struct NoDht;

    fn fail<T: Send + 'static>() -> BoxFuture<'static, Result<T>> {
        Box::pin(async { Err(Error::dht("no transport in this test")) })
    }

    impl Dht for NoDht {
        fn lookup(&self, _: [u8; 32]) -> BoxFuture<'_, Result<Vec<[u8; 32]>>> {
            fail()
        }
        fn announce(&self, _: [u8; 32], _: &KeyPair) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn unannounce(&self, _: [u8; 32], _: &KeyPair) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn connect(&self, _: [u8; 32], _: &KeyPair) -> BoxFuture<'_, Result<Arc<dyn Connection>>> {
            fail()
        }
        fn create_server(&self, _: ConnectionHandler) -> BoxFuture<'_, Result<Arc<dyn Server>>> {
            fail()
        }
        fn protomux(&self, _: &Arc<dyn Connection>) -> BoxFuture<'_, Result<Mux>> {
            fail()
        }
        fn create_raw_stream(
            &self,
            _: bool,
            _: AcceptFn,
        ) -> BoxFuture<'_, Result<Arc<dyn RawStream>>> {
            fail()
        }
        fn connect_raw_stream(
            &self,
            _: &Arc<dyn Connection>,
            _: &Arc<dyn RawStream>,
            _: u32,
        ) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn open_noise(
            &self,
            _: bool,
            _: Arc<dyn RawStream>,
            _: &KeyPair,
            _: Option<[u8; 32]>,
            _: u64,
        ) -> BoxFuture<'_, Result<PendingNoise>> {
            fail()
        }
        fn mutable_put_signed(
            &self,
            _: [u8; 32],
            _: u64,
            _: [u8; 64],
            _: &[u8],
        ) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn mutable_get(&self, _: [u8; 32]) -> BoxFuture<'_, Result<Option<MutableRecord>>> {
            fail()
        }
        fn address(&self) -> Option<SocketAddr> {
            None
        }
        fn local_address(&self) -> Option<SocketAddr> {
            None
        }
        fn remote_address(&self) -> Option<SocketAddr> {
            None
        }
        fn suspend(&self) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn resume(&self) -> BoxFuture<'_, Result<()>> {
            fail()
        }
        fn destroy(&self) -> BoxFuture<'_, Result<()>> {
            fail()
        }
    }

    /// One end of a guard-spliced Noise stream, as `enc.opened` hands it to `admitInnerStream`.
    struct End {
        opened: NoiseOpened,
        close: Arc<dyn Fn() + Send + Sync>,
        closed: watch::Receiver<bool>,
        expected: Option<[u8; 32]>,
    }

    /// A stream `dialer` opened to `listener`. Destroying either end closes both, as the guard
    /// tears down the circuit when one raw stream goes away.
    fn spliced(dialer: [u8; 32], listener: [u8; 32]) -> (End, End, watch::Receiver<bool>) {
        let (closed_tx, closed) = watch::channel(false);
        let closed_tx = Arc::new(closed_tx);
        let (dial_io, listen_io) = tokio::io::duplex(1024);
        let end = |remote, is_initiator, io, expected| {
            let sender = Arc::clone(&closed_tx);
            End {
                opened: NoiseOpened {
                    remote_public_key: remote,
                    is_initiator,
                    handshake_hash: None,
                    stream: Box::new(LengthFrames::new(io)),
                },
                close: Arc::new(move || {
                    sender.send_replace(true);
                }),
                closed: closed_tx.subscribe(),
                expected,
            }
        };
        let dial_end = end(listener, true, dial_io, Some(listener));
        let listen_end = end(dialer, false, listen_io, None);
        (dial_end, listen_end, closed)
    }

    fn endpoint(seed: u8) -> (PrivateSwarm, Arc<Mutex<Vec<NoiseConnection>>>) {
        let emitted = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&emitted);
        let swarm = create_private_swarm(
            Arc::new(NoDht),
            SwarmOptions {
                key_pair: Some(KeyPair::from_seed([seed; 32])),
                on_connection: Some(Arc::new(move |connection| {
                    sink.lock().unwrap().push(connection);
                })),
                ..SwarmOptions::default()
            },
        );
        (swarm, emitted)
    }

    fn admit(swarm: &PrivateSwarm, end: End) {
        swarm
            .inner
            .admit_opened(end.opened, end.close, end.closed, end.expected, None);
    }

    /// The one emitted connection that is still open.
    fn live(emitted: &Mutex<Vec<NoiseConnection>>) -> NoiseConnection {
        let mut emitted = emitted.lock().unwrap();
        let open: Vec<usize> = (0..emitted.len())
            .filter(|&i| !*emitted[i].closed.borrow())
            .collect();
        assert_eq!(open.len(), 1, "exactly one emitted connection stays open");
        emitted.remove(open[0])
    }

    #[tokio::test]
    async fn simultaneous_dials_keep_one_stream_in_every_arrival_order() {
        let (seed_low, seed_high) = {
            let (three, four) = (KeyPair::from_seed([3; 32]), KeyPair::from_seed([4; 32]));
            if three.public_key < four.public_key {
                (3, 4)
            } else {
                (4, 3)
            }
        };
        for (low_sees_x_first, high_sees_x_first) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let order = format!("low x-first={low_sees_x_first} high x-first={high_sees_x_first}");
            let (low, low_emitted) = endpoint(seed_low);
            let (high, high_emitted) = endpoint(seed_high);
            let (low_key, high_key) = (low.key_pair().public_key, high.key_pair().public_key);
            // X: the lower key dialled the higher one. Y: the reverse, at the same moment.
            let (x_at_low, x_at_high, x_closed) = spliced(low_key, high_key);
            let (y_at_high, y_at_low, y_closed) = spliced(high_key, low_key);
            let (low_first, low_second) = if low_sees_x_first {
                (x_at_low, y_at_low)
            } else {
                (y_at_low, x_at_low)
            };
            let (high_first, high_second) = if high_sees_x_first {
                (x_at_high, y_at_high)
            } else {
                (y_at_high, x_at_high)
            };
            admit(&low, low_first);
            admit(&high, high_first);
            admit(&low, low_second);
            admit(&high, high_second);
            // Let the close watchers publish what the rule closed.
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }

            assert!(
                !*x_closed.borrow(),
                "{order}: the lower key's dial survives"
            );
            assert!(
                *y_closed.borrow(),
                "{order}: the higher key's dial is closed"
            );
            assert_eq!(low.connection_count(), 1, "{order}");
            assert_eq!(high.connection_count(), 1, "{order}");
            // `dialCard` and `lookupAndDialPeer` skip an active peer: nobody re-dials.
            for (swarm, remote) in [(&low, high_key), (&high, low_key)] {
                let active = swarm.inner.active_by_peer.lock().unwrap();
                assert!(active.contains_key(&remote), "{order}: peer stays active");
            }

            let at_low = live(&low_emitted);
            let at_high = live(&high_emitted);
            assert!(at_low.is_initiator && !at_high.is_initiator, "{order}");
            let (mut low_read, mut low_write) = at_low.stream.split();
            let (mut high_read, mut high_write) = at_high.stream.split();
            low_write.write_message(b"ping").await.expect("low writes");
            high_write
                .write_message(b"pong")
                .await
                .expect("high writes");
            let from_low = high_read.read_message().await.expect("high reads");
            let from_high = low_read.read_message().await.expect("low reads");
            assert_eq!(from_low.as_deref(), Some(&b"ping"[..]), "{order}");
            assert_eq!(from_high.as_deref(), Some(&b"pong"[..]), "{order}");
        }
    }

    #[test]
    fn topic_entry_last_server_drop_rotates_slot_and_clears_stamp_while_client_remains() {
        let entry = TopicEntry::new([0x33; 32]);
        {
            let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions = 2;
            ts.servers = 1;
            ts.clients = 1;
            ts.server_gen = 1;
            ts.last = Some(SourceStamp {
                epoch: "100".to_owned(),
                guard: [0x11; 32],
                token: [0x22; 32],
                next_renewal_at: u64::MAX,
            });
        }
        let before = entry.publish_snapshot();
        assert!(before.stamp.is_some());

        // Simulate last server leaving while client remains on the topic entry.
        let taken = {
            let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions -= 1;
            ts.servers -= 1;
            assert_eq!(ts.sessions, 1);
            assert_eq!(ts.servers, 0);
            assert_eq!(ts.clients, 1);
            let slot = ts.slot_id;
            let last = ts.last.take();
            ts.server_gen = ts.server_gen.wrapping_add(1);
            ts.slot_id = rand_bytes();
            (slot, last)
        };
        assert_eq!(taken.0, before.slot_id);
        assert!(taken.1.is_some());

        // A server rejoins immediately while the client still holds the same TopicEntry.
        {
            let mut ts = entry.state.lock().unwrap_or_else(|e| e.into_inner());
            ts.sessions += 1;
            if ts.servers == 0 {
                ts.server_gen = ts.server_gen.wrapping_add(1);
                ts.slot_id = rand_bytes();
                ts.last = None;
            }
            ts.servers += 1;
        }
        let after = entry.publish_snapshot();
        assert_eq!(after.servers, 1);
        assert_ne!(
            after.server_gen, before.server_gen,
            "server generation must advance on rejoin"
        );
        assert_ne!(
            after.slot_id, before.slot_id,
            "slot_id must rotate so old unregister cannot remove new registration"
        );
        assert!(
            after.stamp.is_none(),
            "rejoined server must not see the previous server's stamp"
        );
    }
}
