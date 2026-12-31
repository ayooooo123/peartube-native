//! `src/node/network.js`: the swarm, its topics, replication and the traffic sample.
//!
//! Every accepted connection becomes one Protomux multiplexer over its Noise stream; the
//! Corestore replicates every open core over it (and opens stored cores a peer asks for), and
//! the node's one wakeup swarm opens a topic channel per bee on it. A connection pairs wakeup
//! once, so the swarm is shared: a second swarm on the same mux would take the pairing.
//!
//! The peeroxide swarm has no `joinPeer`: a direct peer dials the DHT itself and wires the
//! resulting stream into the same replication set.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

#[cfg(feature = "peeroxide-dht")]
use crate::private_overlay::dht::{MessageDuplex, MessageRead, MessageWrite, NoiseConnection};
#[cfg(feature = "peeroxide-dht")]
use crate::private_overlay::peeroxide::open_dht;
#[cfg(feature = "peeroxide-dht")]
use crate::private_overlay::{PrivateSwarm, SwarmOptions, create_private_swarm};
use corestore::Corestore;
use futures_util::future::BoxFuture;
use peeroxide::{JoinOpts, SwarmConfig, SwarmHandle};
use peeroxide_dht::hyperdht::{HyperDhtConfig, HyperDhtHandle};
use peeroxide_dht::rpc::DhtConfig;
use peeroxide_dht::secret_stream::SecretStream;
use protomux::{FrameRead, FrameWrite, Mux, StreamInfo};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf};

use super::api::{LanEndpoint, Route, Routes};
use super::replication::ScopedReplication;
use crate::magnet_index::MAGNET_INDEX_TOPIC;
use crate::protocol::is_hex64;
use crate::search::SEARCH_TOPIC;

/// How many videos a node announces at once.
pub const MAX_ANNOUNCED: usize = 48;
/// How often one video past the announcement cap gets its turn on the DHT.
pub const ANNOUNCE_ROTATE_MS: u64 = 20_000;
/// Titles looked up at once: the one playing and the last few opened.
pub const MAX_LOOKUPS: usize = 4;
/// How long a lookup without an answer counts as running (`LOOKUP_MS`). A DHT query or a swarm
/// flush can hang offline.
const LOOKUP_LIMIT: Duration = Duration::from_secs(15);
/// Ephemeral watch-link source swarms capped in LRU order.
pub const MAX_EPHEMERAL_SOURCES: usize = 4;
/// Opt-in coarse 256-bucket content discovery topics.
pub const MAX_CONTENT_BUCKETS: usize = 16;
/// Pauses before each new try of the topic lookups for an explicit peer that got no answer.
const EXPLICIT_LOOKUP_RETRIES: [Duration; 2] = [Duration::from_secs(10), Duration::from_secs(30)];
/// How long a caller waits for one topic lookup before it goes on without the answer.
const LOOKUP_WAIT: Duration = Duration::from_secs(5);
/// Announcements made because a LAN peer looked a file up; they never churn the rotation.
const LAN_SLOTS: usize = 8;
/// Keys from the search topic that one connect tries at the Home relay's endpoint.
const HOME_RELAY_TRIES: usize = 16;
/// At most one new LAN-wanted announcement per gap.
const LAN_GAP_MS: u64 = 5_000;
/// LAN tokens waiting for the gap, newest kept.
const LAN_DEMAND_MAX: usize = 1024;
/// A LAN token waits this long for a file this node holds.
const LAN_DEMAND_TTL_MS: u64 = 5 * 60_000;
/// Cached LAN tokens of blob keys before the cache starts over.
const LAN_TOKENS_MAX: usize = 8192;

/// One topic lookup: the peers that announce the topic, or `None` when the lookup failed. The
/// DHT runs the query in its own task, and the future only waits for the answer, so a lookup
/// that nobody polls for a while still ends, and its answer waits for the next poll.
type Lookup = std::pin::Pin<Box<dyn Future<Output = Option<HashSet<[u8; 32]>>> + Send>>;

/// The peers that announce `topic`, from one DHT lookup that runs to its own end; `None` when
/// the lookup fails.
async fn announcers_of(dht: HyperDhtHandle, topic: [u8; 32]) -> Option<HashSet<[u8; 32]>> {
    let results = dht.lookup(topic).await.ok()?;
    Some(
        results
            .into_iter()
            .flat_map(|res| res.peers.into_iter().map(|peer| peer.public_key))
            .collect(),
    )
}

/// Runs a lookup for each topic in `pending` and gives each answer to `found`. It waits up to
/// `wait` for one lookup and then goes on to the next topic, so a lookup that does not end
/// holds up no other topic. After each pause in `retries`, it tries the topics that got no
/// answer again: a lookup that failed starts again, and a lookup that is still running is
/// waited for again, so a topic never has two lookups at once. When the scan ends, it drops
/// each lookup that is still running, with the DHT handle that the lookup holds. The scan
/// stops when `live` returns false.
async fn scan_lookups(
    mut pending: Vec<[u8; 32]>,
    wait: Duration,
    retries: impl IntoIterator<Item = Duration>,
    mut live: impl FnMut() -> bool,
    mut lookup: impl FnMut([u8; 32]) -> Lookup,
    mut found: impl FnMut([u8; 32], HashSet<[u8; 32]>),
) {
    let mut running: HashMap<[u8; 32], Lookup> = HashMap::new();
    let mut retries = retries.into_iter();
    loop {
        let mut unanswered = Vec::new();
        for topic in pending {
            if !live() {
                return;
            }
            let mut current = running.remove(&topic).unwrap_or_else(|| lookup(topic));
            match tokio::time::timeout(wait, &mut current).await {
                Ok(Some(announcers)) => found(topic, announcers),
                Ok(None) => unanswered.push(topic),
                Err(_) => {
                    running.insert(topic, current);
                    unanswered.push(topic);
                }
            }
        }
        let Some(pause) = retries.next().filter(|_| !unanswered.is_empty()) else {
            return;
        };
        pending = unanswered;
        tokio::time::sleep(pause).await;
    }
}

/// Coarse 256-bucket content discovery topic (`00`..`ff`), keyed by the first byte of a file's SHA-256.
pub fn content_bucket_topic(sha256_hex: &str) -> Result<[u8; 32], String> {
    let lower = sha256_hex.to_ascii_lowercase();
    if !is_hex64(&lower) {
        return Err("Expected a 64-character hex SHA-256 digest".to_owned());
    }
    let prefix = lower.get(..2).unwrap_or_default();
    let label = format!("peartube/content-bucket/v1/{prefix}");
    Ok(hypercore::crypto::hash(&[label.as_bytes()]))
}

fn scope_of_overlay_id(id: &str) -> String {
    match id.strip_prefix("source-swarm:") {
        Some(rest) => format!("channel:{rest}"),
        None => id.to_owned(),
    }
}

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(key)
}

fn number(value: f64) -> serde_json::Number {
    serde_json::Number::from_f64(value).unwrap_or_else(|| 0.into())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// `bootstrap`: strings (`host:port` or `ip@host:port`) or `{ host, port }` objects.
pub fn bootstrap_list(value: Option<&Value>) -> Vec<String> {
    let Some(Value::Array(entries)) = value else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|entry| match entry {
            Value::String(text) => Some(text.clone()),
            Value::Object(map) => {
                let host = map.get("host")?.as_str()?;
                let port = map.get("port")?.as_u64()?;
                Some(format!("{host}:{port}"))
            }
            _ => None,
        })
        .collect()
}

fn is_loopback(bootstrap: &[String]) -> bool {
    bootstrap.iter().any(|node| {
        node.parse::<std::net::SocketAddr>()
            .is_ok_and(|address| address.ip().is_loopback())
    })
}

async fn resolve_bind_bootstrap(mut bootstrap: Vec<String>) -> Vec<String> {
    for node in &mut bootstrap {
        let literal = node.rsplit_once(':').is_some_and(|(host, port)| {
            let host = host.split_once('@').map_or(host, |(ip, _)| ip);
            host.parse::<std::net::IpAddr>().is_ok() && port.parse::<u16>().is_ok()
        });
        if !literal {
            // shortcut: custom hostnames need foreground DNS for loopback binding; defer with async bind selection.
            return peeroxide_dht::rpc::resolve_bootstrap_nodes(&bootstrap).await;
        }
        if let Some(at) = node.find('@') {
            let colon = node.rfind(':').expect("validated bootstrap port");
            node.replace_range(at..colon, "");
        }
    }
    bootstrap
}

/// `bootstrap: []` means the public network, as npm hyperdht does: an empty list is only ever the
/// caller saying "I have no custom nodes", never "run isolated" (the LAN half passes its own DHT).
pub fn resolve_bootstrap(bootstrap: Vec<String>) -> Vec<String> {
    if !bootstrap.is_empty() {
        return bootstrap;
    }
    peeroxide_dht::hyperdht::DEFAULT_BOOTSTRAP
        .iter()
        .map(|node| (*node).to_owned())
        .collect()
}

/// A LAN binding the host supplies (`opts.lan(swarm.keyPair)`), as the node drives it.
pub trait LanBinding: Send + Sync {
    fn join(&self, topic: [u8; 32]);
    fn leave(&self, topic: [u8; 32]);
    fn destroy(&self) -> BoxFuture<'_, ()>;
    fn host(&self) -> Option<String>;
    fn port(&self) -> Option<u16>;
    fn stats(&self) -> Option<Value>;
    /// `lan.dialDirect(publicKey, host, port)`.
    fn dial_direct(&self, public_key: &str, host: &str, port: u16);
    /// `lan.dialOnce(publicKey, host, port, topics)`: one dial of the key at exactly this
    /// address; `topics` are those that the peer is on. Returns whether a connection is open.
    fn dial_once(
        &self,
        _public_key: [u8; 32],
        _address: std::net::SocketAddrV4,
        _topics: Vec<[u8; 32]>,
    ) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }
    /// Registers the connection callback; the returned closure unregisters it.
    fn on_connection(
        &self,
        callback: Arc<dyn Fn(LanConnection) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync>;
    /// Registers the `peer-topic` callback for already-open LAN connections; returns its unregister closure.
    fn on_peer_topic(
        &self,
        _callback: Arc<dyn Fn(Mux, [u8; 32]) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
    /// Registers the `remote-tokens` callback: the topic tokens of every peer record, dialable or
    /// not, including those seen before this call; returns its unregister closure.
    fn on_remote_tokens(
        &self,
        _callback: crate::lan::discovery::TokenListener,
    ) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
}

/// Where the Home relay answers on the LAN, from its own status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeRelayEndpoint {
    pub address: std::net::SocketAddrV4,
    pub key: Option<[u8; 32]>,
    pub last_key: Option<[u8; 32]>,
    /// The channels that the relay carries: the connection serves those that this node joined.
    pub channels: Vec<[u8; 32]>,
}

/// One connection a LAN binding accepted.
pub struct LanConnection {
    pub mux: Mux,
    pub remote_public_key: Option<[u8; 32]>,
    pub close: Box<dyn Fn() + Send + Sync>,
    /// The frames this connection carried, so the LAN route can count them.
    pub bytes: WireBytes,
    /// Shared topics known from mDNS when this LAN connection opened.
    pub topics: Vec<[u8; 32]>,
    /// True when this peer was dialed explicitly via `dial_direct` (without mDNS discovery).
    pub direct: bool,
    /// `dial_once` opened it: this is the Home relay.
    pub home: bool,
}

struct LanState {
    binding: Arc<dyn LanBinding>,
    closer: Box<dyn Fn() + Send + Sync>,
    topic_closer: Box<dyn Fn() + Send + Sync>,
    token_closer: Box<dyn Fn() + Send + Sync>,
}

/// A bee's wakeup that every connection must join.
pub trait WakeupSink: Send + Sync {
    fn add_stream(&self, mux: &Mux);
    /// `session.broadcastLookup()`: ask the new peer for the writers it holds.
    fn request_lookup(&self);
}

/// What the announcement rotation enumerates from the blob store: `network.js` reads
/// `ctx.blobs.ownedBlobs` and (for a relay) `cachedBlobs`/`blobCores` directly.
pub trait ContentIndex: Send + Sync {
    /// `primeContent`'s boot joins: the videos this node published, complete legacy slots first,
    /// then the per-video cores, in the app's announcement order.
    fn owned(&self) -> Vec<[u8; 32]>;
    /// `ownedBlobs`: the per-video cores the rotation walks. A legacy slot is announced once at
    /// boot and never rotated back in.
    fn owned_videos(&self) -> Vec<[u8; 32]> {
        self.owned()
    }
    /// Complete cached copies, for a relay's announce rotation.
    fn complete_cached(&self) -> Vec<[u8; 32]>;
}

/// A LAN peer looks a file up that this node holds whole but does not announce (past
/// `MAX_ANNOUNCED`, waiting for its turn in the rotation): it is announced now, so the peer finds
/// this node on the LAN and the DHT. A LAN record does not say whether a token is a lookup or an
/// announce, so other relays' announces match too: these announces take their own `LAN_SLOTS`,
/// oldest out first, and at most one new file every `LAN_GAP_MS`. Tokens seen in the gap wait
/// here, as mDNS may not repeat a record for a minute (`network-topics.js` `lanDemand`).
#[derive(Default)]
struct LanDemand {
    /// LAN token → when a peer last advertised it, oldest first.
    tokens: Vec<(String, u64)>,
    /// Blob keys announced for a LAN peer, oldest first.
    announced: Vec<[u8; 32]>,
    last_announce: u64,
    /// A drain is scheduled.
    timer: bool,
    token_of: HashMap<[u8; 32], String>,
}

impl LanDemand {
    /// `onLanWants`: each token moves to the back, and the oldest go past the cap.
    fn want(&mut self, tokens: &[String], now: u64) {
        for token in tokens {
            self.tokens.retain(|(kept, _)| kept != token);
            self.tokens.push((token.clone(), now));
        }
        let excess = self.tokens.len().saturating_sub(LAN_DEMAND_MAX);
        self.tokens.drain(..excess);
    }

    /// `scheduleLanDrain`: the wait before the next drain, unless one is scheduled or nothing waits.
    fn arm(&mut self, now: u64) -> Option<u64> {
        if self.timer || self.tokens.is_empty() {
            return None;
        }
        self.timer = true;
        Some((self.last_announce + LAN_GAP_MS).saturating_sub(now))
    }

    fn token(&mut self, key: &[u8; 32]) -> String {
        if let Some(token) = self.token_of.get(key) {
            return token.clone();
        }
        if self.token_of.len() >= LAN_TOKENS_MAX {
            self.token_of.clear();
        }
        let token = crate::lan::mdns::topic_token(&hypercore::crypto::discovery_key(key));
        self.token_of.insert(*key, token.clone());
        token
    }

    /// One `drainLanDemand` step: the wanted file to announce (an owned one first, then a complete
    /// cached copy from `cached`), and the LAN announcement it pushes out when the slots are full.
    /// Nothing held: the tokens stay until a record brings new ones or the node starts.
    fn next(
        &mut self,
        now: u64,
        announced: &HashSet<[u8; 32]>,
        owned: Vec<[u8; 32]>,
        cached: impl FnOnce() -> Vec<[u8; 32]>,
    ) -> Option<([u8; 32], Option<[u8; 32]>)> {
        self.tokens
            .retain(|(_, at)| now.saturating_sub(*at) <= LAN_DEMAND_TTL_MS);
        let wanted: HashSet<String> = self.tokens.iter().map(|(t, _)| t.clone()).collect();
        let pick = |keys: Vec<[u8; 32]>, demand: &mut Self| {
            keys.into_iter()
                .find(|key| !announced.contains(key) && wanted.contains(&demand.token(key)))
        };
        let key = match pick(owned, self) {
            Some(key) => key,
            None => pick(cached(), self)?,
        };
        let token = self.token(&key);
        self.tokens.retain(|(kept, _)| *kept != token);
        self.last_announce = now;
        self.announced.retain(|held| announced.contains(held));
        let evict = (self.announced.len() >= LAN_SLOTS).then(|| self.announced.remove(0));
        Some((key, evict))
    }

    /// The announcement landed (a closing node announces nothing).
    fn landed(&mut self, key: [u8; 32], announced: bool) {
        if announced && !self.announced.contains(&key) {
            self.announced.push(key);
        }
    }
}

/// One video topic this node holds, and whether it holds it as an announcement or a lookup.
#[derive(Clone, Copy)]
struct HeldTopic {
    key: [u8; 32],
    topic: [u8; 32],
}

/// The latest lookup round of one held lookup (`lookupRound` in `src/node/network-topics.js`):
/// the peers connected on its topic at any moment while it ran, and, once it settled, those
/// peers as the verdict that holds while they all stay connected.
struct LookupRound {
    topic: [u8; 32],
    round: u64,
    settled: bool,
    seen: HashSet<[u8; 32]>,
    found: Vec<[u8; 32]>,
    search: Search,
}

/// The rounds of one lookup from its first round without an answer to its next answer. Reads
/// during playback start round after round, so the time limit runs from the first of them.
#[derive(Clone, Copy)]
struct Search {
    /// The round that began it.
    first: u64,
    /// No round has answered since `first`.
    unanswered: bool,
    /// It counts as running: no answer yet, and the limit has not passed.
    running: bool,
    /// A caller saw it run, so its end is reported.
    reported: bool,
}

impl Search {
    /// Stops it and says whether its end must be reported.
    fn stop(&mut self) -> bool {
        std::mem::take(&mut self.running) && std::mem::take(&mut self.reported)
    }
}

/// The latest round of each held lookup, by blob key. Each round clears the last verdict, and
/// only the latest round may settle: an older round that finishes late says nothing about the
/// peers now.
#[derive(Default)]
struct LookupRounds {
    by_key: HashMap<[u8; 32], LookupRound>,
    last: u64,
}

impl LookupRounds {
    /// Starts a round for a held lookup with the peers connected on its topic now.
    fn start(
        &mut self,
        key: [u8; 32],
        topic: [u8; 32],
        connected: impl IntoIterator<Item = [u8; 32]>,
    ) -> u64 {
        self.last += 1;
        let search = self
            .by_key
            .get(&key)
            .map(|held| held.search)
            .filter(|search| search.unanswered)
            .unwrap_or(Search {
                first: self.last,
                unanswered: true,
                running: true,
                reported: false,
            });
        self.by_key.insert(
            key,
            LookupRound {
                topic,
                round: self.last,
                settled: false,
                seen: connected.into_iter().collect(),
                found: Vec::new(),
                search,
            },
        );
        self.last
    }

    /// Whether this round began a search, so its time limit starts now.
    fn begins_search(&self, key: &[u8; 32], round: u64) -> bool {
        self.by_key
            .get(key)
            .is_some_and(|held| held.search.first == round)
    }

    /// Whether a lookup runs now (`isLookingUp`). The caller is told when it ends.
    fn looking_up(&mut self, key: &[u8; 32]) -> bool {
        let Some(held) = self.by_key.get_mut(key).filter(|held| held.search.running) else {
            return false;
        };
        held.search.reported = true;
        true
    }

    /// The round ended, with or without a verdict. True when a caller saw the search run.
    fn finish(&mut self, key: &[u8; 32], round: u64) -> bool {
        let Some(held) = self.by_key.get_mut(key).filter(|held| held.round == round) else {
            return false;
        };
        held.search.unanswered = false;
        held.search.stop()
    }

    /// The time limit of the search that `first` began passed. True when a caller saw it run.
    fn expire(&mut self, key: &[u8; 32], first: u64) -> bool {
        self.by_key
            .get_mut(key)
            .filter(|held| held.search.first == first)
            .is_some_and(|held| held.search.stop())
    }

    /// The node resumes: a suspend aborted the queries, and the limit can pass while the node
    /// sleeps, so the next round of each lookup is a new search. True when a caller saw one run.
    fn end_searches(&mut self) -> bool {
        let mut seen = false;
        for held in self.by_key.values_mut() {
            held.search.unanswered = false;
            seen |= held.search.stop();
        }
        seen
    }

    /// The lookup is dropped: none of its rounds may settle. True when a caller saw it run.
    fn end(&mut self, key: &[u8; 32]) -> bool {
        self.by_key
            .remove(key)
            .is_some_and(|mut held| held.search.stop())
    }

    fn topic(&self, key: &[u8; 32]) -> Option<[u8; 32]> {
        self.by_key.get(key).map(|held| held.topic)
    }

    fn is_latest(&self, key: &[u8; 32], round: u64) -> bool {
        self.by_key.get(key).is_some_and(|held| held.round == round)
    }

    /// A connection opened or closed with these topics: every round on one of them counts it.
    fn note(&mut self, peer: [u8; 32], topics: &[[u8; 32]]) {
        for held in self.by_key.values_mut() {
            if topics.contains(&held.topic) {
                held.seen.insert(peer);
            }
        }
    }

    /// The round finished and the swarm flushed; `connected` are the peers on its topic now.
    fn settle(
        &mut self,
        key: &[u8; 32],
        round: u64,
        connected: impl IntoIterator<Item = [u8; 32]>,
    ) {
        let Some(held) = self.by_key.get_mut(key).filter(|held| held.round == round) else {
            return;
        };
        held.seen.extend(connected);
        held.found = held.seen.iter().copied().collect();
        held.settled = true;
    }

    /// The settled round's peers and topic; `None` while the latest round runs.
    fn verdict(&self, key: &[u8; 32]) -> Option<([u8; 32], Vec<[u8; 32]>)> {
        self.by_key
            .get(key)
            .filter(|held| held.settled)
            .map(|held| (held.topic, held.found.clone()))
    }
}

/// `lookupRound`'s query: refreshes the topic, waits for the connections it found and settles the
/// round if it is still the latest one. Every other end leaves the round without a verdict.
async fn run_round(
    swarm: &SwarmHandle,
    network: &Weak<Network>,
    key: [u8; 32],
    topic: [u8; 32],
    round: u64,
) {
    if swarm.refresh(topic).await.is_err() {
        return;
    }
    let live = || {
        network
            .upgrade()
            .filter(|network| !*network.suspended.borrow() && network.round_is_latest(&key, round))
    };
    if live().is_none() {
        return;
    }
    // As in the app, a failed flush leaves the round unsettled.
    if let Err(err) = swarm.flush().await {
        eprintln!("lookup round: the swarm flush failed: {err}");
        return;
    }
    if let Some(network) = live() {
        network.settle_round(&key, round);
    }
}

/// A settled verdict stands while every peer its round found is still connected.
fn verdict_stands(found: &[[u8; 32]], connected: &[[u8; 32]]) -> bool {
    found.iter().all(|peer| connected.contains(peer))
}

/// A session's hold on one topic of the swarm that routes this node, from
/// [`Network::join_session_topic`].
pub enum TopicJoin {
    /// One of the topic's sessions that the network counts (`join_session_topic`).
    Public {
        swarm: Box<SwarmHandle>,
        topic: [u8; 32],
        network: Weak<Network>,
    },
    #[cfg(feature = "peeroxide-dht")]
    Private(crate::private_overlay::TopicSession),
}

impl TopicJoin {
    /// What a dial runs while it waits for the topic's peers: `sess.refresh({ client: true })`.
    pub fn refresher(&self) -> TopicRefresh {
        match self {
            Self::Public { swarm, topic, .. } => TopicRefresh::Public {
                swarm: swarm.clone(),
                topic: *topic,
            },
            #[cfg(feature = "peeroxide-dht")]
            Self::Private(session) => TopicRefresh::Private(session.clone()),
        }
    }

    /// `sess.destroy()`: gives the topic up.
    pub fn leave(self) {
        match self {
            Self::Public { topic, network, .. } => {
                if let Some(network) = network.upgrade() {
                    network.leave_session_topic(topic);
                }
            }
            #[cfg(feature = "peeroxide-dht")]
            Self::Private(session) => session.destroy(),
        }
    }
}

/// [`TopicJoin::refresher`].
#[derive(Clone)]
pub enum TopicRefresh {
    Public {
        swarm: Box<SwarmHandle>,
        topic: [u8; 32],
    },
    #[cfg(feature = "peeroxide-dht")]
    Private(crate::private_overlay::TopicSession),
}

impl TopicRefresh {
    /// One more lookup of the topic's peers.
    pub async fn refresh(&self) {
        match self {
            Self::Public { swarm, topic } => {
                let _ = swarm.refresh(*topic).await;
            }
            #[cfg(feature = "peeroxide-dht")]
            Self::Private(session) => session.refresh().await,
        }
    }
}

/// A video's DHT topic is its Hypercore discoveryKey, the one HiveRelays and every PearTube
/// since v0.4.32 use. Announcing it tells the DHT and the LAN that this address holds the video,
/// so a node announces only what it published (and, as a relay, its complete cached copies) and
/// looks the title being read up without announcing. The maps keep the app's least-recently-used
/// order: asking again only refreshes a title's place in line.
#[derive(Default)]
struct ContentState {
    announced: Vec<HeldTopic>,
    lookups: Vec<HeldTopic>,
}

#[derive(Clone)]
struct BucketEntry {
    prefix: String,
    topic: [u8; 32],
    server: bool,
    client: bool,
}

/// The swarm joins (`true`) and leaves (`false`) the topic worker ran, in its order.
#[cfg(test)]
static SWARM_TOPICS: Mutex<Vec<([u8; 32], bool)>> = Mutex::new(Vec::new());

#[cfg(test)]
fn record_swarm_topic(topic: [u8; 32], join: bool) {
    lock(&SWARM_TOPICS).push((topic, join));
}

/// One swarm operation for the ordered worker: a DHT topic, or a peer named by its key. The swarm
/// actor handles its own command channel in send order, but two detached tasks would be polled in
/// any order; this queue sends in the order `Network` committed the state change. So a release's
/// leave reaches the actor before the next announce's join of the same topic, and a `leavePeer`
/// reaches it after the `joinPeer` that it undoes.
enum TopicCommand {
    Join {
        topic: [u8; 32],
        server: bool,
        client: bool,
    },
    Refresh {
        topic: [u8; 32],
    },
    /// One lookup round for a held lookup: refresh its topic, flush, then settle it if it is
    /// still the latest round. `begins` starts the search's time limit.
    Round {
        key: [u8; 32],
        topic: [u8; 32],
        round: u64,
        begins: bool,
    },
    Leave {
        topic: [u8; 32],
    },
    /// An overlay topic's join (`join_overlay_topic_with_topic`), then its late grants.
    JoinOverlay {
        topic: [u8; 32],
    },
    /// A session topic's join (`join_session_topic`), then `listen()` for a server.
    JoinSession {
        topic: [u8; 32],
        server: bool,
        client: bool,
    },
    /// `swarm.joinPeer(key)`.
    JoinPeer {
        key: [u8; 32],
    },
    /// `swarm.leavePeer(key)`.
    LeavePeer {
        key: [u8; 32],
    },
}

/// The frames one connection carried, as its route counts them.
///
/// peeroxide's DHT counters never see established UDX streams, so nothing else would; every
/// mux counts what crosses it, and a LAN binding hands its connection's counters over with it.
#[derive(Clone, Default)]
pub struct WireBytes {
    rx: Arc<AtomicU64>,
    tx: Arc<AtomicU64>,
    /// This connection's own sent bytes; `tx` may be the route's shared total.
    sent: Arc<AtomicU64>,
    transport: Option<libudx::UdxStreamAbort>,
    /// `conn.pause()`/`conn.resume()`: stops the mux polling this connection's inbound stream.
    gate: ReadGate,
}

impl WireBytes {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_transport(transport: libudx::UdxStreamAbort) -> Self {
        Self {
            transport: Some(transport),
            ..Self::default()
        }
    }

    /// The connection's inbound gate (`traffic.js` `conn.pause()`/`conn.resume()`).
    pub fn gate(&self) -> ReadGate {
        self.gate.clone()
    }

    fn attach_udx_rtt(&self, mux: &Mux) {
        if let Some(transport) = &self.transport {
            let transport = transport.clone();
            mux.set_udx_rtt(move || transport.stats().0);
        }
    }

    pub fn rx(&self) -> u64 {
        self.rx.load(Ordering::Relaxed)
    }

    pub fn tx(&self) -> u64 {
        self.tx.load(Ordering::Relaxed)
    }

    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }
}

/// `conn.pause()`/`conn.resume()`: while paused the mux does not start another read of this
/// connection's inbound stream, so the peer's requests stop arriving and this node stops
/// sending to it. A frame already in flight when the pause lands still arrives; the socket's
/// receive window then holds the rest. A paused connection still closes: the mux's read loop
/// selects on its own close signal, not only on the read.
#[derive(Clone, Default)]
pub struct ReadGate(Arc<ReadGateState>);

#[derive(Default)]
struct ReadGateState {
    paused: AtomicBool,
    wake: tokio::sync::Notify,
}

impl ReadGate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pause(&self) {
        self.0.paused.store(true, Ordering::Release);
    }

    pub fn resume(&self) {
        if self.0.paused.swap(false, Ordering::AcqRel) {
            self.0.wake.notify_one();
        }
    }

    pub fn is_paused(&self) -> bool {
        self.0.paused.load(Ordering::Acquire)
    }

    /// Waits while paused. `notify_one` leaves a permit for a waiter that arrives later, so a
    /// resume between the check and the wait cannot be lost.
    async fn wait(&self) {
        while self.0.paused.load(Ordering::Acquire) {
            self.0.wake.notified().await;
        }
    }
}

/// A reader that waits on the connection's gate before each read.
pub struct GatedRead<R> {
    inner: R,
    gate: ReadGate,
}

impl<R: FrameRead> GatedRead<R> {
    /// Frames from `inner`, held while `gate` is paused.
    pub fn new(inner: R, gate: ReadGate) -> Self {
        Self { inner, gate }
    }
}

impl<R: FrameRead> FrameRead for GatedRead<R> {
    async fn read(&mut self) -> std::io::Result<Option<bytes::Bytes>> {
        self.gate.wait().await;
        self.inner.read().await
    }
}

/// The connection's frames, counted: peeroxide's DHT counters never see
/// established UDX streams, so nothing else would count replication bytes.
struct MeteredRead<R>(R, Arc<AtomicU64>);

impl<R: FrameRead> FrameRead for MeteredRead<R> {
    async fn read(&mut self) -> std::io::Result<Option<bytes::Bytes>> {
        let frame = self.0.read().await?;
        if let Some(frame) = &frame {
            self.1.fetch_add(frame.len() as u64, Ordering::Relaxed);
        }
        Ok(frame)
    }
}

struct MeteredWrite<W>(W, Arc<AtomicU64>, Arc<AtomicU64>);

impl<W: FrameWrite> FrameWrite for MeteredWrite<W> {
    async fn write(&mut self, frame: bytes::Bytes) -> std::io::Result<()> {
        self.1.fetch_add(frame.len() as u64, Ordering::Relaxed);
        self.2.fetch_add(frame.len() as u64, Ordering::Relaxed);
        self.0.write(frame).await
    }

    async fn close(&mut self) -> std::io::Result<()> {
        self.0.close().await
    }
}

/// `Mux::from_secret_stream`, with every frame added to `bytes`.
pub fn metered_mux<T>(stream: SecretStream<T>, bytes: &WireBytes) -> Mux
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ReadHalf<T>: Send,
    WriteHalf<T>: Send,
{
    let info = StreamInfo {
        is_initiator: stream.is_initiator(),
        handshake_hash: Some(*stream.handshake_hash()),
        remote_public_key: Some(*stream.remote_public_key()),
    };
    let (read, write) = stream.into_split();
    let mux = Mux::new(
        MeteredRead(
            GatedRead {
                inner: read,
                gate: bytes.gate.clone(),
            },
            Arc::clone(&bytes.rx),
        ),
        MeteredWrite(write, Arc::clone(&bytes.tx), Arc::clone(&bytes.sent)),
        info,
    );
    bytes.attach_udx_rtt(&mux);
    mux
}

/// The private overlay handle when this build ships one; nothing is ever stored otherwise.
#[cfg(feature = "peeroxide-dht")]
type PrivateOverlay = PrivateSwarm;
/// Without the feature no overlay is ever created; the stub keeps the plumbing type-checking.
#[cfg(not(feature = "peeroxide-dht"))]
#[derive(Clone)]
#[allow(dead_code)]
struct PrivateOverlay;

#[cfg(not(feature = "peeroxide-dht"))]
#[allow(dead_code)]
impl PrivateOverlay {
    async fn destroy(&self) {}
    async fn suspend(&self) {}
    async fn resume(&self) {}
    fn leave_source(&self, _id: &str) {}
    fn join_source(&self, _id: &str, _key: &[u8; 32]) {}
    fn join_peer(&self, _key: [u8; 32]) {}
}

/// The private overlay's message halves as a protomux frame transport.
#[cfg(feature = "peeroxide-dht")]
struct FramesRead(Box<dyn MessageRead>);

#[cfg(feature = "peeroxide-dht")]
impl FrameRead for FramesRead {
    async fn read(&mut self) -> std::io::Result<Option<bytes::Bytes>> {
        self.0
            .read_message()
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))
    }
}

#[cfg(feature = "peeroxide-dht")]
struct FramesWrite(Box<dyn MessageWrite>);

#[cfg(feature = "peeroxide-dht")]
impl FrameWrite for FramesWrite {
    async fn write(&mut self, frame: bytes::Bytes) -> std::io::Result<()> {
        self.0
            .write_message(&frame)
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))
    }

    async fn close(&mut self) -> std::io::Result<()> {
        self.0.shutdown().await;
        Ok(())
    }
}

/// One private overlay connection as a metered mux over the Noise stream's own messages, the
/// same framing the public connections use (and JS replicates over).
#[cfg(feature = "peeroxide-dht")]
fn private_mux(
    stream: Box<dyn MessageDuplex>,
    is_initiator: bool,
    handshake_hash: Option<[u8; 64]>,
    remote_public_key: [u8; 32],
    bytes: &WireBytes,
) -> Mux {
    let info = StreamInfo {
        is_initiator,
        handshake_hash,
        remote_public_key: Some(remote_public_key),
    };
    let (read, write) = stream.split();
    let mux = Mux::new(
        MeteredRead(
            GatedRead {
                inner: FramesRead(read),
                gate: bytes.gate.clone(),
            },
            Arc::clone(&bytes.rx),
        ),
        MeteredWrite(
            FramesWrite(write),
            Arc::clone(&bytes.tx),
            Arc::clone(&bytes.sent),
        ),
        info,
    );
    bytes.attach_udx_rtt(&mux);
    mux
}

/// Opens the private overlay with the network's bind and bootstrap.
///
/// Returns `None` when the overlay cannot start; `privateRouting` then fails closed, announcing
/// nothing on the public DHT or the LAN.
#[cfg(feature = "peeroxide-dht")]
async fn start_private(
    network: &Arc<Network>,
    host: String,
    bootstrap: Vec<String>,
    port: u16,
) -> Option<PrivateOverlay> {
    let dht = open_dht(crate::private_overlay::dht::DhtOptions {
        host: Some(host.clone()),
        port,
        bootstrap: bootstrap.clone(),
    })
    .await
    .ok()?;
    let weak = network.weak.clone();
    let hook: crate::private_overlay::swarm::ConnectionHook = Arc::new(move |connection| {
        let Some(network) = weak.upgrade() else {
            (connection.close)();
            return;
        };
        let NoiseConnection {
            remote_public_key: peer,
            is_initiator,
            handshake_hash,
            stream,
            close,
            topics,
            ..
        } = connection;
        if network.closing.load(Ordering::Acquire) || network.blocked(&peer) {
            close();
            return;
        }
        let bytes = WireBytes {
            rx: Arc::clone(&network.private_rx),
            tx: Arc::clone(&network.private_tx),
            sent: Arc::default(),
            transport: stream.udx_handle(),
            ..WireBytes::default()
        };
        let mux = private_mux(stream, is_initiator, handshake_hash, peer, &bytes);
        network.wire(
            mux,
            peer,
            false,
            true,
            Box::new(move || close()),
            Vec::new(),
            Some(bytes),
            topics,
        );
    });
    let topic_weak = network.weak.clone();
    let topic_hook: crate::private_overlay::swarm::PeerTopicHook = Arc::new(move |peer, topic| {
        let Some(network) = topic_weak.upgrade() else {
            return;
        };
        for conn in network.connections() {
            if conn.0.peer == peer {
                network.grant_late_topic(&conn, topic);
            }
        }
    });
    Some(create_private_swarm(
        dht,
        SwarmOptions {
            host: Some(host),
            bootstrap,
            port,
            allow_loopback: None,
            resolve_address: None,
            // The node's one identity, as in the app, where the private swarm is the node's
            // swarm: the key that a QR or an invite names reaches this node through the overlay.
            key_pair: Some(network.key_pair().clone()),
            firewall: None,
            on_connection: Some(hook),
            on_peer_topic: Some(topic_hook),
            on_update: None,
        },
    ))
}

struct ConnectionState {
    peer: [u8; 32],
    mux: Mux,
    closed: AtomicBool,
    close: Box<dyn Fn() + Send + Sync>,
    lan: bool,
    private: bool,
    transport: Option<libudx::UdxStreamAbort>,
    /// Raw bytes through this connection, as the route counters see them.
    bytes: Option<WireBytes>,
    /// The topics that lookups found this peer on (`peerInfo.topics`): those known when the
    /// connection opened, then each later match.
    topics: Mutex<Vec<[u8; 32]>>,
    /// Set once the topics this node looks up were checked against this connection's peer,
    /// which `join_peer` named.
    explicit_topics_checked: AtomicBool,
    /// The transport pieces the mux does not own (the socket handle).
    _keepalive: Vec<Box<dyn Any + Send + Sync>>,
}

/// A connection as the app's non-JSON handle (`Node::Connection`).
#[derive(Clone)]
pub struct ConnectionHandle(Arc<ConnectionState>);

impl ConnectionHandle {
    pub fn remote_public_key(&self) -> String {
        hex(&self.0.peer)
    }
    pub fn peer_key(&self) -> [u8; 32] {
        self.0.peer
    }
    pub fn destroyed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire) || self.0.mux.is_destroyed()
    }
    pub fn is_lan(&self) -> bool {
        self.0.lan
    }
    pub fn is_private(&self) -> bool {
        self.0.private
    }
    pub fn mux(&self) -> &Mux {
        &self.0.mux
    }
    /// `peerInfo.topics`: what lookups found this peer on, when the connection opened and later.
    pub fn topics(&self) -> Vec<[u8; 32]> {
        lock(&self.0.topics).clone()
    }
    pub fn has_topic(&self, topic: &[u8; 32]) -> bool {
        lock(&self.0.topics).contains(topic)
    }
    /// Records a later match, as hyperswarm's `peerInfo._topic` does, and returns whether the
    /// connection is still open. A closed connection records nothing more.
    pub(crate) fn add_topic(&self, topic: [u8; 32]) -> bool {
        let mut topics = lock(&self.0.topics);
        if self.0.closed.load(Ordering::Acquire) {
            return false;
        }
        if !topics.contains(&topic) {
            topics.push(topic);
        }
        true
    }
    /// Closes the connection when `topic` is the only topic that found its peer, as the app's
    /// search and index cleanups do. The check and the `closed` flag change under the lock that
    /// `add_topic` takes, so a match that a lookup records at the same time either keeps the
    /// connection or finds it closed. The connection is destroyed after the lock is released.
    pub fn close_if_only_topic(&self, topic: &[u8; 32]) -> bool {
        {
            let topics = lock(&self.0.topics);
            if topics.is_empty()
                || topics.iter().any(|found| found != topic)
                || self.0.closed.swap(true, Ordering::AcqRel)
            {
                return false;
            }
        }
        self.destroy();
        true
    }
    /// The peer's UDP address, when the transport knows it (the `/24` diversity check).
    pub fn remote_addr(&self) -> Option<std::net::SocketAddr> {
        self.0
            .transport
            .as_ref()
            .and_then(|transport| transport.remote_addr())
    }
    pub fn close(&self) {
        if !self.0.closed.swap(true, Ordering::AcqRel) {
            self.destroy();
        }
    }

    /// `conn.destroy()`: ends every channel on the connection, and the replication sessions on
    /// them, and destroys the stream so the peer and the swarm see it go, then runs the
    /// transport's own close. A public swarm connection has no other close.
    fn destroy(&self) {
        self.0.mux.destroy();
        if let Some(transport) = &self.0.transport {
            transport.abort();
        }
        (self.0.close)();
    }

    #[doc(hidden)]
    pub fn for_integration_test(peer: [u8; 32], mux: Mux) -> Self {
        Self(Arc::new(ConnectionState {
            peer,
            mux,
            closed: AtomicBool::new(false),
            close: Box::new(|| {}),
            lan: false,
            private: false,
            transport: None,
            bytes: None,
            topics: Mutex::new(Vec::new()),
            explicit_topics_checked: AtomicBool::new(false),
            _keepalive: Vec::new(),
        }))
    }

    #[cfg(test)]
    pub(crate) fn for_test(peer: [u8; 32], mux: Mux, lan: bool, topics: Vec<[u8; 32]>) -> Self {
        Self(Arc::new(ConnectionState {
            peer,
            mux,
            closed: AtomicBool::new(false),
            close: Box::new(|| {}),
            lan,
            private: false,
            transport: None,
            bytes: None,
            topics: Mutex::new(topics),
            explicit_topics_checked: AtomicBool::new(false),
            _keepalive: Vec::new(),
        }))
    }
}

/// The relay's upload sharing (`traffic.js`) sees connections through this.
impl crate::traffic::Connection for ConnectionHandle {
    fn id(&self) -> u64 {
        Arc::as_ptr(&self.0) as usize as u64
    }
    fn raw_bytes_written(&self) -> u64 {
        self.0.bytes.as_ref().map_or(0, WireBytes::sent)
    }
    fn pause(&self) {
        if let Some(bytes) = &self.0.bytes {
            bytes.gate.pause();
        }
    }
    fn resume(&self) {
        if let Some(bytes) = &self.0.bytes {
            bytes.gate.resume();
        }
    }
    fn destroyed(&self) -> bool {
        ConnectionHandle::destroyed(self)
    }
    fn mux(&self) -> Mux {
        self.0.mux.clone()
    }
    fn remote_public_key(&self) -> Option<[u8; 32]> {
        Some(self.0.peer)
    }
}

#[derive(Default, Clone, Copy)]
struct Bucket {
    prev_rx: u64,
    prev_tx: u64,
    down_bps: f64,
    up_bps: f64,
}

impl Bucket {
    fn sample(&mut self, rx: u64, tx: u64, dt: u64) {
        if dt < 500 {
            return;
        }
        self.down_bps = ((rx.saturating_sub(self.prev_rx)) as f64 * 1000.0 / dt as f64).round();
        self.up_bps = ((tx.saturating_sub(self.prev_tx)) as f64 * 1000.0 / dt as f64).round();
        self.prev_rx = rx;
        self.prev_tx = tx;
    }

    fn route(&self, peers: u64, rx: u64, tx: u64) -> Route {
        Route {
            peers,
            rx_bytes: rx,
            tx_bytes: tx,
            down_bps: number(self.down_bps),
            up_bps: number(self.up_bps),
        }
    }
}

/// The traffic sample the app's `status()` shows.
#[derive(Clone, Debug)]
pub struct Sample {
    pub routes: Routes,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub down_bps: f64,
    pub up_bps: f64,
    pub contributing_peers: u64,
    pub rtt: u64,
    pub retransmits: u64,
}

type Listener = Arc<dyn Fn(ConnectionHandle) + Send + Sync>;
/// A peer key whose last connection closed.
pub type DisconnectListener = Arc<dyn Fn([u8; 32]) + Send + Sync>;

/// `createNetwork(ctx)`.
pub struct Network {
    weak: Weak<Network>,
    swarm: SwarmHandle,
    dht: HyperDhtHandle,
    store: Corestore,
    replication: Arc<ScopedReplication>,
    private_routing: bool,
    /// The private overlay when it started; `privateRouting` fails closed without one.
    private: Mutex<Option<PrivateOverlay>>,
    private_rx: Arc<AtomicU64>,
    private_tx: Arc<AtomicU64>,
    connections: Mutex<Vec<ConnectionHandle>>,
    listeners: Mutex<Vec<(u64, Listener)>>,
    disconnects: Mutex<Vec<(u64, DisconnectListener)>>,
    next_listener: AtomicU64,
    wakeups: Mutex<Vec<Arc<dyn WakeupSink>>>,
    /// Content DHT joins and leaves, drained in commit order by the worker `open` starts.
    topic_commands: tokio::sync::mpsc::UnboundedSender<TopicCommand>,
    content: Mutex<ContentState>,
    content_index: Mutex<Option<Arc<dyn ContentIndex>>>,
    /// A relay's job: announce the complete copies this node caches, not only what it published.
    announce_cache: bool,
    overlay_topics: Mutex<HashMap<String, [u8; 32]>>,
    /// The public swarm's sessions on each session topic (`join_session_topic`).
    session_topics: Mutex<HashMap<[u8; 32], usize>>,
    /// Rate limit per overlay topic for on-demand playback refreshes (`5_000` ms).
    last_overlay_refresh: Mutex<HashMap<String, u64>>,
    /// Rate limit per content lookup topic for repeated playback attempts (`5_000` ms).
    last_lookup_refresh: Mutex<HashMap<[u8; 32], u64>>,
    /// The latest round of each held lookup. A leaf lock: nothing else is taken while it is held.
    rounds: Mutex<LookupRounds>,
    /// `onchange`: tells the app that a lookup it saw running has ended. Set once at open.
    lookup_ended: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// The public swarm is suspended: a round that ends then proves nothing.
    suspended: tokio::sync::watch::Sender<bool>,
    /// Files LAN peers look up, waiting to be announced. A leaf lock.
    lan_demand: Mutex<LanDemand>,
    /// Explicit discovery topic per overlay id (e.g. `meta_discovery_topic` for `meta:*` scopes).
    overlay_disc_keys: Mutex<HashMap<String, [u8; 32]>>,
    /// Ephemeral watch-link source channels, oldest first (LRU capped at `MAX_EPHEMERAL_SOURCES`).
    ephemeral_sources: Mutex<Vec<[u8; 32]>>,
    /// Opt-in coarse 256-bucket content discovery topics, oldest first.
    content_buckets: Mutex<Vec<BucketEntry>>,
    /// The peers that `join_peer` named on the public swarm, until `leave_peer`, each with the
    /// number of the join that named it. A LAN-first join names its peer before the deferred
    /// dial, and that dial runs only while its own join still names the peer.
    explicit_peers: Mutex<HashMap<[u8; 32], u64>>,
    /// The number of the next join that names a peer in `explicit_peers`.
    next_explicit_join: AtomicU64,
    /// Who joined each peer by key (`join_peer`): the node API (`node`), cast (`cast`,
    /// `cast:holder`), the relay seeder (`relay`) and each pairing dial (its LAN topic id). The
    /// swarm leaves a peer only when its last owner leaves it, in both routing modes.
    peer_owners: Mutex<HashMap<[u8; 32], HashSet<String>>>,
    /// LAN-only topics (`joinLanTopic`): never announced on the DHT, joined by mDNS peers.
    lan_topics: Mutex<HashMap<String, [u8; 32]>>,
    /// The connection that `connect_home_relay` opened last.
    home_connection: Mutex<Weak<ConnectionState>>,
    allowed: Mutex<Option<HashSet<String>>>,
    lan: Mutex<Option<LanState>>,
    traffic: Mutex<[Bucket; 3]>,
    /// Frames read and written on the swarm's connections (the public route's bytes).
    wire_rx: Arc<AtomicU64>,
    wire_tx: Arc<AtomicU64>,
    /// Every LAN connection's counters, including closed ones so the route's total only grows;
    /// they are folded into the closed totals when the binding is replaced.
    lan_wires: Arc<Mutex<Vec<WireBytes>>>,
    lan_closed_rx: AtomicU64,
    lan_closed_tx: AtomicU64,
    prev_rx: AtomicU64,
    prev_tx: AtomicU64,
    prev_at: AtomicU64,
    down_bps: Mutex<f64>,
    up_bps: Mutex<f64>,
    inflight: Mutex<Option<(u32, u32)>>,
    /// How many nodes the DHT was told to bootstrap from.
    bootstrap_nodes: usize,
    /// What the heartbeat before read from the swarm. A leaf lock.
    health: Mutex<super::swarm_health::HealthTracker>,
    closing: Arc<AtomicBool>,
    /// Directory where `<storage>/dht-nodes.json` is persisted (`None` under private routing or custom bootstrap).
    dht_cache_dir: Option<PathBuf>,
    /// Global search (`search`), set once the catalog exists; the swarm's suspend ends its lookup.
    pub search: std::sync::OnceLock<crate::search::GlobalSearch>,
    /// P2P public magnet index (`peartube/magnet-index/v1`), set on open; suspend ends its lookup.
    pub magnet_index: std::sync::OnceLock<crate::magnet_index::MagnetIndex>,
}

impl Network {
    /// Opens the swarm and starts accepting connections.
    #[allow(clippy::too_many_arguments)] // the reference's `createNetwork(ctx)` fields, in order
    pub async fn open(
        store: Corestore,
        bootstrap: Vec<String>,
        base: Option<String>,
        port: u16,
        relay_through: Option<[u8; 32]>,
        allowed_peers: Option<Vec<String>>,
        private_routing: bool,
        announce_cache: bool,
        closing: Arc<AtomicBool>,
    ) -> Result<Arc<Self>, std::io::Error> {
        Self::open_with_key(
            store,
            bootstrap,
            base,
            port,
            relay_through,
            allowed_peers,
            private_routing,
            announce_cache,
            closing,
            None,
        )
        .await
    }

    /// `createNode({ keyPair })`: the swarm runs under a saved key, so a TV receiver keeps the key
    /// senders paired with. `keyPair` is `{ publicKey, secretKey }` as hex, or the 64-hex seed.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_key(
        store: Corestore,
        bootstrap: Vec<String>,
        base: Option<String>,
        port: u16,
        relay_through: Option<[u8; 32]>,
        allowed_peers: Option<Vec<String>>,
        private_routing: bool,
        announce_cache: bool,
        closing: Arc<AtomicBool>,
        key_pair: Option<peeroxide::KeyPair>,
    ) -> Result<Arc<Self>, std::io::Error> {
        let replication = ScopedReplication::new(store.clone(), closing.clone());
        Self::open_with_replication(
            store,
            replication,
            bootstrap,
            base,
            port,
            relay_through.into_iter().collect(),
            allowed_peers,
            private_routing,
            announce_cache,
            closing,
            key_pair,
            None,
        )
        .await
    }

    /// Opens the swarm using a shared [`ScopedReplication`] coordinator.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_replication(
        store: Corestore,
        replication: Arc<ScopedReplication>,
        bootstrap: Vec<String>,
        base: Option<String>,
        port: u16,
        relay_through: Vec<[u8; 32]>,
        allowed_peers: Option<Vec<String>>,
        private_routing: bool,
        announce_cache: bool,
        closing: Arc<AtomicBool>,
        key_pair: Option<peeroxide::KeyPair>,
        storage_dir: Option<PathBuf>,
    ) -> Result<Arc<Self>, std::io::Error> {
        replication.register_topic(*SEARCH_TOPIC, "search");
        replication.register_topic(*MAGNET_INDEX_TOPIC, "search");
        let has_custom_bootstrap = !bootstrap.is_empty();
        let dht_cache_dir = (!private_routing && !has_custom_bootstrap)
            .then_some(storage_dir)
            .flatten();
        // Resolve before choosing the bind: wildcard Noise addresses omit loopback interfaces.
        let bootstrap = resolve_bind_bootstrap(resolve_bootstrap(bootstrap)).await;
        let host = base.unwrap_or_else(|| {
            if is_loopback(&bootstrap) {
                "127.0.0.1".to_owned()
            } else {
                "0.0.0.0".to_owned()
            }
        });
        let private_host = host.clone();
        let private_bootstrap = bootstrap.clone();
        let mut config = SwarmConfig::default();
        config.max_parallel = 16;
        config.eager = true;
        config.defer_random_punch = true;
        config.relay_through = relay_through.first().copied();
        config.relay_through_list = relay_through;
        if let Some(cache_dir) = &dht_cache_dir {
            config.nodes = super::dht_cache::load_dht_nodes(cache_dir);
        }
        config.dht = HyperDhtConfig::default();
        if let Some(key_pair) = key_pair {
            config.key_pair = Some(key_pair);
        }
        let mut rpc = DhtConfig::default();
        if !announce_cache && !bootstrap.is_empty() && !is_loopback(&bootstrap) {
            rpc.ephemeral = Some(true);
        }
        let bootstrap_nodes = bootstrap.len();
        rpc.bootstrap = bootstrap;
        rpc.port = port;
        rpc.host = host;
        config.dht.dht = rpc;
        let (_task, swarm, mut incoming) = peeroxide::spawn(config)
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let allowed = allowed_peers
            .filter(|peers| !peers.is_empty())
            .map(|peers| {
                peers
                    .into_iter()
                    .map(|key| key.to_lowercase())
                    .collect::<HashSet<_>>()
            });
        let dht = swarm.dht().clone();
        let (topic_commands, mut topic_worker) =
            tokio::sync::mpsc::unbounded_channel::<TopicCommand>();
        let network: Arc<Self> = Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            swarm,
            dht,
            store,
            replication,
            private_routing,
            private: Mutex::new(None),
            private_rx: Arc::new(AtomicU64::new(0)),
            private_tx: Arc::new(AtomicU64::new(0)),
            connections: Mutex::new(Vec::new()),
            listeners: Mutex::new(Vec::new()),
            disconnects: Mutex::new(Vec::new()),
            next_listener: AtomicU64::new(0),
            wakeups: Mutex::new(Vec::new()),
            topic_commands,
            content: Mutex::new(ContentState::default()),
            content_index: Mutex::new(None),
            announce_cache,
            overlay_topics: Mutex::new(HashMap::new()),
            session_topics: Mutex::new(HashMap::new()),
            last_overlay_refresh: Mutex::new(HashMap::new()),
            last_lookup_refresh: Mutex::new(HashMap::new()),
            rounds: Mutex::default(),
            lookup_ended: std::sync::OnceLock::new(),
            suspended: tokio::sync::watch::Sender::new(false),
            lan_demand: Mutex::default(),
            overlay_disc_keys: Mutex::new(HashMap::new()),
            ephemeral_sources: Mutex::new(Vec::new()),
            content_buckets: Mutex::new(Vec::new()),
            explicit_peers: Mutex::new(HashMap::new()),
            next_explicit_join: AtomicU64::new(0),
            peer_owners: Mutex::new(HashMap::new()),
            lan_topics: Mutex::new(HashMap::new()),
            home_connection: Mutex::new(Weak::new()),
            allowed: Mutex::new(allowed),
            lan: Mutex::new(None),
            traffic: Mutex::new([Bucket::default(); 3]),
            wire_rx: Arc::new(AtomicU64::new(0)),
            wire_tx: Arc::new(AtomicU64::new(0)),
            lan_wires: Arc::new(Mutex::new(Vec::new())),
            lan_closed_rx: AtomicU64::new(0),
            lan_closed_tx: AtomicU64::new(0),
            prev_rx: AtomicU64::new(0),
            prev_tx: AtomicU64::new(0),
            prev_at: AtomicU64::new(now_ms()),
            down_bps: Mutex::new(0.0),
            up_bps: Mutex::new(0.0),
            inflight: Mutex::new(None),
            bootstrap_nodes,
            health: Mutex::default(),
            closing,
            dht_cache_dir,
            search: std::sync::OnceLock::new(),
            magnet_index: std::sync::OnceLock::new(),
        });
        let weak = network.weak.clone();
        tokio::spawn(async move {
            while let Some(connection) = incoming.recv().await {
                let Some(network) = weak.upgrade() else {
                    break;
                };
                if network.closing.load(Ordering::Acquire) {
                    break;
                }
                network.accept(connection);
            }
        });
        // One worker drains content topic commands in the order their state changes committed.
        let worker_swarm = network.swarm.clone();
        let worker_closing = network.closing.clone();
        let worker_network = network.weak.clone();
        tokio::spawn(async move {
            while let Some(command) = topic_worker.recv().await {
                match command {
                    TopicCommand::Join {
                        topic,
                        server,
                        client,
                    } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        #[cfg(test)]
                        record_swarm_topic(topic, true);
                        let mut opts = JoinOpts::default();
                        opts.server = server;
                        opts.client = client;
                        let _ = worker_swarm.join(topic, opts).await;
                    }
                    TopicCommand::Refresh { topic } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        // Spawn so a 1–3 s DHT refresh does not stall subsequent topic joins/leaves,
                        // while still ordering after any prior Join sent through this channel.
                        let swarm = worker_swarm.clone();
                        tokio::spawn(async move {
                            let _ = swarm.refresh(topic).await;
                        });
                    }
                    TopicCommand::Round {
                        key,
                        topic,
                        round,
                        begins,
                    } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        if begins {
                            let network = worker_network.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(LOOKUP_LIMIT).await;
                                if let Some(network) = network.upgrade() {
                                    let seen = lock(&network.rounds).expire(&key, round);
                                    network.report_lookup_end(seen);
                                }
                            });
                        }
                        let swarm = worker_swarm.clone();
                        let network = worker_network.clone();
                        tokio::spawn(async move {
                            run_round(&swarm, &network, key, topic, round).await;
                            if let Some(network) = network.upgrade() {
                                let seen = lock(&network.rounds).finish(&key, round);
                                network.report_lookup_end(seen);
                            }
                        });
                    }
                    TopicCommand::Leave { topic } => {
                        #[cfg(test)]
                        record_swarm_topic(topic, false);
                        let _ = worker_swarm.leave(topic).await;
                    }
                    TopicCommand::JoinOverlay { topic } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        #[cfg(test)]
                        record_swarm_topic(topic, true);
                        let mut opts = JoinOpts::default();
                        opts.server = true;
                        opts.client = true;
                        worker_swarm.join(topic, opts).await.ok();
                        if let Some(network) = worker_network.upgrade() {
                            tokio::spawn(network.grant_announcers(topic));
                        }
                    }
                    TopicCommand::JoinSession {
                        topic,
                        server,
                        client,
                    } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        #[cfg(test)]
                        record_swarm_topic(topic, true);
                        let mut opts = JoinOpts::default();
                        opts.server = server;
                        opts.client = client;
                        worker_swarm.join(topic, opts).await.ok();
                        // Hyperswarm keeps listening once a server join has run, but peeroxide
                        // stops serving the node's key when its last server topic goes unless
                        // `listen()` ran. So a TV stays reachable by key after its QR session
                        // ends, as in the app.
                        if server && let Err(error) = worker_swarm.listen().await {
                            crate::relay::log(
                                "session topic listen failed",
                                serde_json::json!({ "error": error.to_string() }),
                            );
                        }
                    }
                    TopicCommand::JoinPeer { key } => {
                        if worker_closing.load(Ordering::Acquire) {
                            continue;
                        }
                        let _ = worker_swarm.join_peer(key).await;
                    }
                    TopicCommand::LeavePeer { key } => {
                        let _ = worker_swarm.leave_peer(key).await;
                    }
                }
            }
        });
        #[cfg(feature = "peeroxide-dht")]
        if private_routing
            && let Some(private) =
                start_private(&network, private_host, private_bootstrap, port).await
        {
            *lock(&network.private) = Some(private);
        }
        // Content past the cap gets its turn slowly, one complete copy at a time. The status poll
        // used to join every cached core it walked, which churned the DHT and evicted whatever it
        // happened to see.
        let weak = network.weak.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(ANNOUNCE_ROTATE_MS)).await;
                let Some(network) = weak.upgrade() else {
                    break;
                };
                if network.closing.load(Ordering::Acquire) {
                    break;
                }
                network.rotate_announcement();
            }
        });
        Ok(network)
    }

    /// The node's single-Corestore scoped replication coordinator.
    pub fn replication(&self) -> &Arc<ScopedReplication> {
        &self.replication
    }

    /// Registers a bee's wakeup under its channel scope before any connection arrives.
    pub fn attach_wakeup(&self, bee: Arc<autobee::Autobee>) {
        let scope = format!("channel:{}", hex(&bee.key));
        let replication = self.replication.clone();
        tokio::spawn(async move {
            replication.register_bee(&scope, bee).await;
        });
    }

    /// `createNetwork` reading `ctx.blobs`: the store the rotation enumerates once blobs open.
    pub fn install_content_index(&self, index: Arc<dyn ContentIndex>) {
        *lock(&self.content_index) = Some(index);
    }

    /// A followed source's wakeup must ride connections that share its channel scope.
    pub fn attach_wakeup_now(&self, bee: Arc<autobee::Autobee>) {
        let scope = format!("channel:{}", hex(&bee.key));
        let replication = self.replication.clone();
        tokio::spawn(async move {
            replication.register_bee(&scope, bee).await;
        });
    }

    fn blocked(&self, public_key: &[u8; 32]) -> bool {
        let allowed = lock(&self.allowed);
        allowed
            .as_ref()
            .is_some_and(|set| !set.contains(&hex(public_key)))
    }

    fn accept(&self, connection: peeroxide::SwarmConnection) {
        if self.closing.load(Ordering::Acquire) || self.blocked(connection.remote_public_key()) {
            return;
        }
        let peer = *connection.remote_public_key();
        let socket = connection.peer.socket.clone();
        let bytes = WireBytes {
            rx: Arc::clone(&self.wire_rx),
            tx: Arc::clone(&self.wire_tx),
            sent: Arc::default(),
            transport: Some(connection.peer.stream.abort_handle()),
            ..WireBytes::default()
        };
        let mux = metered_mux(connection.peer.stream, &bytes);
        let handle = self.wire(
            mux,
            peer,
            false,
            false,
            Box::new(|| {}),
            vec![Box::new(socket)],
            Some(bytes),
            connection.topics.clone(),
        );
        if lock(&self.explicit_peers).contains_key(&peer) {
            self.grant_looked_up_topics(&handle);
        }
        // A round counts every peer connected on its topic at any moment while it runs: note
        // the connection when it opens and again when it closes, with the topics it has then.
        self.note_peer(&handle);
        let weak = self.weak.clone();
        tokio::spawn(async move {
            handle.mux().closed().await;
            if let Some(network) = weak.upgrade() {
                network.note_peer(&handle);
            }
        });
    }

    fn note_peer(&self, connection: &ConnectionHandle) {
        let topics = connection.topics();
        lock(&self.rounds).note(connection.0.peer, &topics);
    }

    /// The public swarm's live connections that a lookup found on `topic`.
    fn peers_on(&self, topic: &[u8; 32]) -> Vec<[u8; 32]> {
        self.connections()
            .iter()
            .filter(|connection| {
                !connection.is_lan() && !connection.is_private() && connection.has_topic(topic)
            })
            .map(|connection| connection.0.peer)
            .collect()
    }

    /// `lookupRound`: clears the last verdict and starts a round for a held lookup. Callers hold
    /// the content lock, so a round never starts for a lookup that has just been dropped.
    fn start_round(&self, key: [u8; 32], topic: [u8; 32]) {
        let connected = self.peers_on(&topic);
        let (round, begins) = {
            let mut rounds = lock(&self.rounds);
            let round = rounds.start(key, topic, connected);
            (round, rounds.begins_search(&key, round))
        };
        let _ = self.topic_commands.send(TopicCommand::Round {
            key,
            topic,
            round,
            begins,
        });
    }

    /// Tells whether the public swarm is suspended (`life.suspended`), and when that changes.
    pub(super) fn suspension(&self) -> tokio::sync::watch::Receiver<bool> {
        self.suspended.subscribe()
    }

    /// `isLookingUp`: a lookup for this blob runs now. No other event reports a lookup that found
    /// no peer, so a caller that sees one run is told when it ends (`on_lookup_end`).
    pub fn is_looking_up(&self, key: &[u8; 32]) -> bool {
        !*self.suspended.borrow() && lock(&self.rounds).looking_up(key)
    }

    /// Sets the callback for the end of a lookup that a caller saw running. The first call wins.
    pub fn on_lookup_end(&self, callback: Box<dyn Fn() + Send + Sync>) {
        self.lookup_ended.set(callback).ok();
    }

    fn report_lookup_end(&self, seen: bool) {
        if seen
            && !self.closing.load(Ordering::Acquire)
            && let Some(callback) = self.lookup_ended.get()
        {
            callback();
        }
    }

    fn round_is_latest(&self, key: &[u8; 32], round: u64) -> bool {
        lock(&self.rounds).is_latest(key, round)
    }

    fn settle_round(&self, key: &[u8; 32], round: u64) {
        let Some(topic) = lock(&self.rounds).topic(key) else {
            return;
        };
        let connected = self.peers_on(&topic);
        lock(&self.rounds).settle(key, round, connected);
    }

    /// `isDiscoverySettled`: the latest lookup round for this blob's topic finished, and every
    /// peer it found is still connected (a seeder that left makes the verdict stale until a later
    /// round settles). Only a lookup settles; this never touches the DHT.
    pub fn is_discovery_settled(&self, key: &[u8; 32]) -> bool {
        let Some((topic, found)) = lock(&self.rounds).verdict(key) else {
            return false;
        };
        verdict_stands(&found, &self.peers_on(&topic))
    }

    /// The stall guard's view of a core's peers (`src/media-stall.js`): each replicating peer
    /// with a live connection, its received bytes, UDX RTT and retransmits, and whether the
    /// connection carries cast control.
    pub(crate) fn stall_peers(
        &self,
        stats: &[hypercore::PeerStats],
    ) -> Vec<crate::media_session::stall::StallPeer> {
        let connections = self.connections();
        stats
            .iter()
            .filter_map(|peer| {
                let key = peer.remote_public_key?;
                let connection = connections
                    .iter()
                    .find(|c| c.0.peer == key && !c.destroyed())?;
                let (rtt, retransmits) = connection
                    .0
                    .transport
                    .as_ref()
                    .map(|transport| transport.stats())
                    .map_or((None, None), |(rtt, re)| (Some(rtt), Some(re)));
                Some(crate::media_session::stall::StallPeer {
                    key,
                    conn: Arc::as_ptr(&connection.0) as u64,
                    inflight: peer.inflight,
                    processing: peer.data_processing,
                    received: connection.0.bytes.as_ref().map_or(0, WireBytes::rx),
                    rtt,
                    retransmits,
                    carries_cast: connection
                        .mux()
                        .is_opened(crate::control_protocol::CAST.name, None),
                })
            })
            .collect()
    }

    /// `peer.stream.destroy()`: closes the connection a stall guard found wedged.
    pub(crate) fn reset_connection(&self, conn: u64) {
        let target = self
            .connections()
            .into_iter()
            .find(|c| Arc::as_ptr(&c.0) as u64 == conn);
        if let Some(connection) = target {
            connection.close();
        }
    }

    /// `discoveredPeers`: the connected peers that the swarm found on this looked-up blob's
    /// topic; none for a blob this node does not look up.
    pub fn discovered_peers(&self, key: &[u8; 32]) -> Vec<[u8; 32]> {
        let topic = lock(&self.rounds).topic(key);
        topic.map(|topic| self.peers_on(&topic)).unwrap_or_default()
    }

    #[allow(clippy::too_many_arguments)]
    fn wire(
        &self,
        mux: Mux,
        peer: [u8; 32],
        lan: bool,
        private: bool,
        close: Box<dyn Fn() + Send + Sync>,
        keepalive: Vec<Box<dyn Any + Send + Sync>>,
        mut bytes: Option<WireBytes>,
        topics: Vec<[u8; 32]>,
    ) -> ConnectionHandle {
        if self.closing.load(Ordering::Acquire) {
            let transport = bytes.as_mut().and_then(|bytes| bytes.transport.take());
            let handle = ConnectionHandle(Arc::new(ConnectionState {
                peer,
                mux,
                closed: AtomicBool::new(false),
                close,
                lan,
                private,
                _keepalive: keepalive,
                transport,
                bytes,
                topics: Mutex::new(topics),
                explicit_topics_checked: AtomicBool::new(true),
            }));
            handle.close();
            return handle;
        }
        self.replication.replicate_conn(&mux, &topics);
        let transport = bytes.as_mut().and_then(|bytes| bytes.transport.take());
        if lan && let Some(bytes) = &bytes {
            // The route's total must not drop when the connection goes: the counters stay.
            lock(&self.lan_wires).push(bytes.clone());
        }
        let handle = ConnectionHandle(Arc::new(ConnectionState {
            peer,
            mux,
            closed: AtomicBool::new(false),
            close,
            lan,
            private,
            _keepalive: keepalive,
            transport,
            bytes,
            topics: Mutex::new(topics),
            explicit_topics_checked: AtomicBool::new(false),
        }));
        {
            let mut connections = lock(&self.connections);
            connections.retain(|connection| !connection.destroyed());
            connections.push(handle.clone());
        }
        // A connection the remote closed must leave the list (and drop its transport, which
        // frees the peer's swarm slot) without waiting for the next status poll.
        let weak = self.weak.clone();
        let watched = handle.mux().clone();
        tokio::spawn(async move {
            watched.closed().await;
            if let Some(network) = weak.upgrade() {
                let listeners = {
                    let mut connections = lock(&network.connections);
                    connections.retain(|connection| !connection.destroyed());
                    if connections
                        .iter()
                        .any(|connection| connection.0.peer == peer)
                    {
                        return;
                    }
                    lock(&network.disconnects)
                        .iter()
                        .map(|(_, listener)| listener.clone())
                        .collect::<Vec<_>>()
                };
                for listener in listeners {
                    listener(peer);
                }
            }
        });
        for (_, listener) in lock(&self.listeners).iter() {
            listener(handle.clone());
        }
        // Every protocol has registered its pairer by now; later unknown opens are refused.
        handle.mux().ready();
        handle
    }

    pub fn connections(&self) -> Vec<ConnectionHandle> {
        let mut connections = lock(&self.connections);
        connections.retain(|connection| !connection.destroyed());
        connections.clone()
    }

    pub fn connection_count(&self) -> u64 {
        self.connections().len() as u64
    }

    pub fn lan_connection_count(&self) -> u64 {
        self.connections()
            .iter()
            .filter(|connection| connection.is_lan())
            .count() as u64
    }

    /// Read-only transport diagnostics; keys are prefixes, never secret material.
    pub fn peer_connections(&self) -> Vec<Value> {
        self.connections().iter().map(|connection| {
            let route = if connection.is_private() { "private" } else if connection.is_lan() { "lan" } else { "public" };
            serde_json::json!({
                "publicKey": hex(&connection.0.peer[..8]),
                "route": route,
                "remoteAddress": connection.0.transport.as_ref().and_then(|transport| transport.remote_addr()).map(|address| address.to_string()),
            })
        }).collect()
    }

    pub fn dht(&self) -> &HyperDhtHandle {
        &self.dht
    }

    /// The DHT for direct dials by key (cast's Noise RPC). `None` under `privateRouting`, as in JS,
    /// where `node.dht` is the overlay's facade with no `connect`/`createServer`.
    pub fn public_dht(&self) -> Option<&HyperDhtHandle> {
        (!self.private_routing).then_some(&self.dht)
    }

    pub fn swarm(&self) -> &SwarmHandle {
        &self.swarm
    }

    pub fn peer_key(&self) -> [u8; 32] {
        self.swarm.key_pair().public_key
    }

    /// `swarm.keyPair`: the identity a LAN binding runs its own DHT with.
    pub fn key_pair(&self) -> &peeroxide::KeyPair {
        self.swarm.key_pair()
    }

    pub fn private_routing(&self) -> bool {
        self.private_routing
    }

    /// Whether topics may be announced on the public swarm or the LAN.
    ///
    /// A private-routed node's discovery belongs to the private overlay (`private_overlay::swarm`).
    /// Joining the public DHT or the LAN as well would publish the channel's discovery key, so it
    /// announces nothing there; when the overlay did not start, the node has no route at all.
    fn can_announce(&self) -> bool {
        !self.private_routing
    }

    /// `setAllowedPeers`: a key not in the set is dropped on arrival.
    pub fn set_allowed_peers(&self, keys: Option<Vec<String>>) {
        let set = keys.filter(|keys| !keys.is_empty()).map(|keys| {
            keys.into_iter()
                .map(|key| key.to_lowercase())
                .collect::<HashSet<_>>()
        });
        *lock(&self.allowed) = set.clone();
        if let Some(set) = set {
            for connection in self.connections() {
                if !set.contains(&connection.remote_public_key()) {
                    connection.close();
                }
            }
        }
    }

    /// `onConnection(fn)`: the returned closure removes the listener.
    pub fn on_connection(&self, callback: Listener) -> Box<dyn Fn() + Send + Sync> {
        let id = self.next_listener.fetch_add(1, Ordering::AcqRel) + 1;
        lock(&self.listeners).push((id, callback));
        let weak = self.weak.clone();
        Box::new(move || {
            if let Some(network) = weak.upgrade() {
                lock(&network.listeners).retain(|(kept, _)| *kept != id);
            }
        })
    }

    /// A connection closed and no live connection keeps its peer any more (`network.js`'s
    /// `conn.once('close')` source-peer cleanup). Returns the unsubscribe.
    pub fn on_disconnect(&self, callback: DisconnectListener) -> Box<dyn Fn() + Send + Sync> {
        let id = self.next_listener.fetch_add(1, Ordering::AcqRel) + 1;
        lock(&self.disconnects).push((id, callback));
        let weak = self.weak.clone();
        Box::new(move || {
            if let Some(network) = weak.upgrade() {
                lock(&network.disconnects).retain(|(kept, _)| *kept != id);
            }
        })
    }

    /// `joinOverlayTopic`: one discovery per followed or watched source channel.
    pub fn join_overlay_topic(&self, id: &str, key: [u8; 32]) {
        self.join_overlay_topic_with_topic(id, key, hypercore::crypto::discovery_key(&key));
    }

    /// `joinOverlayTopic(id, keyBuf, discKey)`: join with an explicit discovery topic (used by
    /// `meta:*` channels whose discovery topic is `meta_discovery_topic(key)`). The join is
    /// recorded, and reaches the swarm, under the `overlay_topics` lock that a leave of the id
    /// takes too, so the swarm sees joins and leaves of an id in the order the map does.
    pub fn join_overlay_topic_with_topic(&self, id: &str, key: [u8; 32], topic: [u8; 32]) {
        let scope = scope_of_overlay_id(id);
        if !self.can_announce() {
            // `swarm.joinSource`: the private overlay's rendezvous, not a public topic join.
            if !self.private_routing {
                return;
            }
            let private = { lock(&self.private).clone() };
            let Some(private) = private else {
                return;
            };
            let mut topics = lock(&self.overlay_topics);
            if topics.insert(id.to_owned(), key).is_some() {
                return;
            }
            lock(&self.overlay_disc_keys).insert(id.to_owned(), topic);
            self.replication.register_topic(topic, &scope);
            private.join_source(id, &key);
            return;
        }
        let mut topics = lock(&self.overlay_topics);
        if topics.contains_key(id) {
            return;
        }
        topics.insert(id.to_owned(), key);
        lock(&self.overlay_disc_keys).insert(id.to_owned(), topic);
        self.replication.register_topic(topic, &scope);
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.join(topic);
        }
        self.topic_commands
            .send(TopicCommand::JoinOverlay { topic })
            .ok();
    }

    /// After an overlay join: `peeroxide` deduplicates connections by peer public key without
    /// re-emitting an already-open connection when a new topic matches it. Query the DHT for
    /// peers announcing `topic` and grant the topic on matching existing connections (e.g.
    /// upgrading a strict search-only connection when the user later follows that relay).
    async fn grant_announcers(self: Arc<Self>, topic: [u8; 32]) {
        if self.closing.load(Ordering::Acquire) || lock(&self.connections).is_empty() {
            return;
        }
        let Some(announced) = self.announcers(topic).await else {
            return;
        };
        let matched: Vec<ConnectionHandle> = lock(&self.connections)
            .iter()
            .filter(|conn| {
                !conn.0.closed.load(Ordering::Acquire) && announced.contains(&conn.0.peer)
            })
            .cloned()
            .collect();
        for conn in matched {
            self.grant_late_topic(&conn, topic);
        }
    }

    /// Trigger an immediate upstream Hyperswarm discovery refresh on a joined overlay topic
    /// (rate-limited to once every 5 s per topic), matching `src/node/network.js`.
    pub fn refresh_overlay_topic(&self, id: &str) -> bool {
        if self.closing.load(Ordering::Acquire) || !self.can_announce() {
            return false;
        }
        let key = { lock(&self.overlay_topics).get(id).copied() };
        let Some(key) = key else {
            return false;
        };
        let now = now_ms();
        {
            let mut last = lock(&self.last_overlay_refresh);
            if now.saturating_sub(last.get(id).copied().unwrap_or(0)) < 5_000 {
                return false;
            }
            last.insert(id.to_owned(), now);
        }
        let topic = lock(&self.overlay_disc_keys)
            .get(id)
            .copied()
            .unwrap_or_else(|| hypercore::crypto::discovery_key(&key));
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.join(topic);
        }
        let _ = self.topic_commands.send(TopicCommand::Refresh { topic });
        true
    }

    /// Refresh every joined overlay topic (rate-limited per topic).
    pub fn refresh_all_overlay_topics(&self) -> usize {
        let ids: Vec<String> = lock(&self.overlay_topics).keys().cloned().collect();
        ids.iter()
            .filter(|id| self.refresh_overlay_topic(id))
            .count()
    }

    /// `joinLanTopic(id, topic)`: a topic only this LAN hears. The peers on it connect to each
    /// other here, and it is never announced on the DHT.
    pub fn join_lan_topic(&self, id: &str, topic: [u8; 32]) {
        if !self.can_announce() {
            return;
        }
        if lock(&self.lan_topics)
            .insert(id.to_owned(), topic)
            .is_some()
        {
            return;
        }
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.join(topic);
        }
    }

    /// Whether a hold keeps `topic` joined on the LAN.
    #[cfg(test)]
    pub(crate) fn lan_holds(&self, topic: [u8; 32]) -> bool {
        lock(&self.lan_topics).values().any(|held| held == &topic)
    }

    /// How many sessions hold `topic` on the swarm.
    #[cfg(test)]
    pub(crate) fn session_topic_holds(&self, topic: [u8; 32]) -> usize {
        lock(&self.session_topics).get(&topic).copied().unwrap_or(0)
    }

    /// How many connection listeners are attached.
    #[cfg(test)]
    pub(crate) fn connection_listener_count(&self) -> usize {
        lock(&self.listeners).len()
    }

    /// How many owners join a peer, over all peers.
    #[cfg(test)]
    pub(crate) fn peer_owner_count(&self) -> usize {
        lock(&self.peer_owners).values().map(HashSet::len).sum()
    }

    /// Wires an in-memory connection to `peer` in as the swarm wires one in: it joins the list
    /// and the connection listeners see it.
    #[cfg(test)]
    pub(crate) fn attach_test_conn(&self, peer: [u8; 32], mux: Mux) -> ConnectionHandle {
        self.wire(
            mux,
            peer,
            false,
            false,
            Box::new(|| {}),
            Vec::new(),
            None,
            Vec::new(),
        )
    }

    /// `leaveLanTopic(id)`: drops one hold on a LAN-only topic; the LAN leaves it once its last
    /// hold goes.
    pub fn release_lan_topic(&self, id: &str) {
        let removed = {
            let mut topics = lock(&self.lan_topics);
            let Some(topic) = topics.remove(id) else {
                return;
            };
            let still_held = topics.values().any(|held| held == &topic);
            (!still_held).then_some(topic)
        };
        if let Some(topic) = removed {
            self.leave_lan_topic(topic);
        }
    }

    /// `ctx.net.swarm.join(topic, { server, client })` for a session that holds the topic until
    /// it leaves: the public swarm's join, or under `privateRouting` the private overlay's, which
    /// finds the topic's peers through the rendezvous at its guards. A private-routed node whose
    /// overlay did not start joins nothing: the public DHT is not its route.
    ///
    /// As Hyperswarm does, the public swarm counts a topic's sessions and leaves the topic when
    /// the last one ends: a pairing retry joins the topic its previous attempt still holds.
    pub fn join_session_topic(
        &self,
        topic: [u8; 32],
        server: bool,
        client: bool,
    ) -> Option<TopicJoin> {
        if !self.can_announce() {
            #[cfg(feature = "peeroxide-dht")]
            if let Some(private) = lock(&self.private).clone() {
                return Some(TopicJoin::Private(private.join(topic, server, client)));
            }
            return None;
        }
        let mut sessions = lock(&self.session_topics);
        *sessions.entry(topic).or_default() += 1;
        // Queued under the count, so the swarm sees the joins and leaves in the count's order.
        self.topic_commands
            .send(TopicCommand::JoinSession {
                topic,
                server,
                client,
            })
            .ok();
        Some(TopicJoin::Public {
            swarm: Box::new(self.swarm.clone()),
            topic,
            network: self.weak.clone(),
        })
    }

    /// Ends one session on `topic`: the last one leaves it.
    fn leave_session_topic(&self, topic: [u8; 32]) {
        let mut sessions = lock(&self.session_topics);
        let Some(count) = sessions.get_mut(&topic) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            sessions.remove(&topic);
            self.queue_topic_leave(topic);
        }
    }

    /// `leaveOverlayTopic(id)`. Synchronous: the leave reaches the swarm, through the topic worker
    /// or the private overlay, under the `overlay_topics` lock a join of the id takes too, so a
    /// join made after it is not undone by it.
    pub fn leave_overlay_topic(&self, id: &str) {
        if let Some(rest) = id.strip_prefix("source-swarm:")
            && let Some(source_key) = parse_hex32(rest)
        {
            let mut list = lock(&self.ephemeral_sources);
            list.retain(|held| held != &source_key);
            self.leave_overlay(id);
        } else {
            self.leave_overlay(id);
        }
    }

    fn leave_overlay(&self, id: &str) {
        lock(&self.last_overlay_refresh).remove(id);
        let announce = self.can_announce();
        let private = if announce {
            None
        } else {
            lock(&self.private).clone()
        };
        let scope = scope_of_overlay_id(id);
        let swarm_left = {
            let mut topics = lock(&self.overlay_topics);
            let mut discs = lock(&self.overlay_disc_keys);
            let key = topics.remove(id);
            let removed_topic = discs
                .remove(id)
                .or_else(|| key.map(|k| hypercore::crypto::discovery_key(&k)));
            let held_topic = |oid: &String, held: &[u8; 32]| {
                discs
                    .get(oid)
                    .copied()
                    .unwrap_or_else(|| hypercore::crypto::discovery_key(held))
            };
            let still_scope = removed_topic.is_some_and(|t| {
                topics.iter().any(|(oid, held)| {
                    scope_of_overlay_id(oid) == scope && held_topic(oid, held) == t
                })
            });
            let still_topic = removed_topic
                .is_some_and(|t| topics.iter().any(|(oid, held)| held_topic(oid, held) == t));
            if let Some(topic) = removed_topic
                && !still_scope
            {
                self.replication.unregister_topic(topic, &scope);
            }
            if let Some(private) = private {
                private.leave_source(id);
            }
            let swarm_left = removed_topic.filter(|_| announce && !still_topic);
            if let Some(topic) = swarm_left {
                self.queue_topic_leave(topic);
            }
            swarm_left
        };
        if let Some(topic) = swarm_left {
            let still_lan = lock(&self.lan_topics).values().any(|held| held == &topic);
            if !still_lan
                && let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone())
            {
                lan.leave(topic);
            }
        }
    }

    /// Joins a channel's swarm ephemerally for a watch link on both public Hyperswarm and 2-hop
    /// private routing, capped at `MAX_EPHEMERAL_SOURCES` in LRU order. Eviction drops only
    /// `source-swarm:` and never touches a followed `channel:` topic.
    pub fn join_ephemeral_source(&self, source_key: [u8; 32]) -> bool {
        if self.closing.load(Ordering::Acquire) {
            return false;
        }
        // Commit LRU and topic changes together, including across concurrent opens.
        let mut list = lock(&self.ephemeral_sources);
        if let Some(pos) = list.iter().position(|held| held == &source_key) {
            let item = list.remove(pos);
            list.push(item);
            return true;
        }
        list.push(source_key);
        let id = format!("source-swarm:{}", hex(&source_key));
        self.join_overlay_topic(&id, source_key);
        if list.len() > MAX_EPHEMERAL_SOURCES {
            let old = list.remove(0);
            self.leave_overlay(&format!("source-swarm:{}", hex(&old)));
        }
        true
    }

    /// Leaves an ephemeral watch-link source swarm.
    pub async fn leave_ephemeral_source(&self, source_key: [u8; 32]) -> bool {
        let mut list = lock(&self.ephemeral_sources);
        let Some(pos) = list.iter().position(|held| held == &source_key) else {
            return false;
        };
        list.remove(pos);
        self.leave_overlay(&format!("source-swarm:{}", hex(&source_key)));
        true
    }

    /// Opt-in coarse 256-bucket content swarming (`00`..`ff`), capped and disabled under privateRouting.
    pub fn join_content_bucket(&self, sha256_hex: &str, server: bool, client: bool) -> bool {
        if !self.usable() {
            return false;
        }
        let Ok(topic) = content_bucket_topic(sha256_hex) else {
            return false;
        };
        let prefix = sha256_hex.get(..2).unwrap_or_default().to_ascii_lowercase();
        let mut buckets = lock(&self.content_buckets);
        if let Some(pos) = buckets.iter().position(|b| b.prefix == prefix) {
            let mut entry = buckets.remove(pos);
            let changed = (server && !entry.server) || (client && !entry.client);
            entry.server |= server;
            entry.client |= client;
            let (srv, cli) = (entry.server, entry.client);
            buckets.push(entry);
            if changed {
                let _ = self.topic_commands.send(TopicCommand::Join {
                    topic,
                    server: srv,
                    client: cli,
                });
            }
            return true;
        }
        if buckets.len() >= MAX_CONTENT_BUCKETS {
            let victim = buckets.remove(0);
            self.replication
                .unregister_topic(victim.topic, &format!("bucket:{}", victim.prefix));
            self.queue_topic_leave(victim.topic);
            self.leave_lan_topic(victim.topic);
        }
        self.replication
            .register_topic(topic, &format!("bucket:{prefix}"));
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.join(topic);
        }
        let _ = self.topic_commands.send(TopicCommand::Join {
            topic,
            server,
            client,
        });
        buckets.push(BucketEntry {
            prefix,
            topic,
            server,
            client,
        });
        true
    }

    /// Leaves a coarse 256-bucket content topic by full sha256 or 2-hex prefix.
    pub fn leave_content_bucket(&self, sha256_or_prefix: &str) -> bool {
        let norm = sha256_or_prefix.trim().to_ascii_lowercase();
        let valid_prefix = norm.len() == 2 && norm.bytes().all(|b| b.is_ascii_hexdigit());
        if !is_hex64(&norm) && !valid_prefix {
            return false;
        }
        let prefix = norm.get(..2).unwrap_or_default();
        let mut buckets = lock(&self.content_buckets);
        let Some(pos) = buckets.iter().position(|b| b.prefix == prefix) else {
            return false;
        };
        let victim = buckets.remove(pos);
        self.replication
            .unregister_topic(victim.topic, &format!("bucket:{}", victim.prefix));
        self.queue_topic_leave(victim.topic);
        self.leave_lan_topic(victim.topic);
        true
    }

    /// `usable(hex)`: topics may be announced, and this node is not closing.
    fn usable(&self) -> bool {
        self.can_announce() && !self.closing.load(Ordering::Acquire)
    }

    /// `joinTopic`: the topic's LAN join is immediate; the DHT join is queued on the ordered
    /// worker, because two detached `join`/`leave` tasks could otherwise reach the swarm in
    /// either order.
    fn join_topic(&self, key: [u8; 32], server: bool, client: bool) -> HeldTopic {
        let topic = hypercore::crypto::discovery_key(&key);
        let scope = format!("watch:{}", hex(&key));
        self.replication.register_topic(topic, &scope);
        self.replication.register_discovery_key(topic, &scope);
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.join(topic);
        }
        // Callers hold the content lock, so the join is queued before another caller can commit
        // a state change that depends on this topic not yet being joined.
        let _ = self.topic_commands.send(TopicCommand::Join {
            topic,
            server,
            client,
        });
        HeldTopic { key, topic }
    }

    /// `dropTopic`'s DHT half: queue the leave in commit order. Callers that still hold the
    /// content lock queue it there, so a concurrent join of the same topic lands behind it.
    fn queue_topic_leave(&self, topic: [u8; 32]) {
        let _ = self.topic_commands.send(TopicCommand::Leave { topic });
    }

    /// `dropTopic(announced, hex)`: give up one announcement; a lookup of the same title stays.
    fn drop_announced(&self, key: &[u8; 32]) {
        let mut state = lock(&self.content);
        let Some(position) = state.announced.iter().position(|held| &held.key == key) else {
            return;
        };
        let held = state.announced.remove(position);
        if !state.lookups.iter().any(|h| h.key == held.key) {
            self.replication
                .unregister_topic(held.topic, &format!("watch:{}", hex(&held.key)));
        }
        self.queue_topic_leave(held.topic);
        self.leave_lan_topic(held.topic);
    }

    /// `onLanWants`: a LAN peer's record named these topic tokens.
    fn on_lan_wants(&self, tokens: &[String]) {
        if self.closing.load(Ordering::Acquire) {
            return;
        }
        lock(&self.lan_demand).want(tokens, now_ms());
        self.schedule_lan_drain();
    }

    /// `scheduleLanDrain`: one drain at a time, at most one new announcement per `LAN_GAP_MS`.
    /// Runs on the backend's runtime: every caller is a task or a LAN callback inside it.
    pub(crate) fn schedule_lan_drain(&self) {
        if self.closing.load(Ordering::Acquire) {
            return;
        }
        let Some(delay) = lock(&self.lan_demand).arm(now_ms()) else {
            return;
        };
        let weak = self.weak.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            if let Some(network) = weak.upgrade() {
                network.drain_lan_demand();
            }
        });
    }

    /// `drainLanDemand`: announce one wanted file this node holds whole, then wait for the gap.
    fn drain_lan_demand(&self) {
        lock(&self.lan_demand).timer = false;
        if self.closing.load(Ordering::Acquire) || *self.suspended.borrow() {
            return;
        }
        let index = { lock(&self.content_index).clone() };
        let Some(index) = index else {
            return;
        };
        let announced: HashSet<[u8; 32]> = self.content_topics().into_iter().collect();
        let owned = index.owned_videos();
        let announce_cache = self.announce_cache;
        let pick = lock(&self.lan_demand).next(now_ms(), &announced, owned, || {
            if announce_cache {
                index.complete_cached()
            } else {
                Vec::new()
            }
        });
        let Some((key, evict)) = pick else {
            return;
        };
        if let Some(oldest) = evict {
            self.drop_announced(&oldest);
        }
        self.announce_content(key);
        let held = self.has_content_topic(&key);
        lock(&self.lan_demand).landed(key, held);
        self.schedule_lan_drain();
    }

    /// `dropTopic`'s LAN half.
    fn leave_lan_topic(&self, topic: [u8; 32]) {
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.leave(topic);
        }
    }

    /// `touch`: asking again for a held topic only refreshes its place in line.
    fn touch(list: &mut Vec<HeldTopic>, key: &[u8; 32]) -> bool {
        let Some(position) = list.iter().position(|held| &held.key == key) else {
            return false;
        };
        let held = list.remove(position);
        list.push(held);
        true
    }

    /// `announceContent`: join a published video's topic as a server and never look it up.
    pub fn announce_content(&self, key: [u8; 32]) {
        self.announce_content_with(key, true);
    }

    fn announce_content_with(&self, key: [u8; 32], evict: bool) {
        if !self.usable() {
            return;
        }
        let mut state = lock(&self.content);
        if Self::touch(&mut state.announced, &key) {
            return;
        }
        if state.announced.len() >= MAX_ANNOUNCED {
            // Catalog reads never displace a topic just because a refresh saw a complete copy.
            // Deliberate joins still rotate the least recently served title out, owned or not: a
            // finished download walks the same queue, so a large library still gets its turn.
            if !evict {
                return;
            }
            let victim = state.announced.remove(0);
            if !state.lookups.iter().any(|h| h.key == victim.key) {
                self.replication
                    .unregister_topic(victim.topic, &format!("watch:{}", hex(&victim.key)));
            }
            self.queue_topic_leave(victim.topic);
            self.leave_lan_topic(victim.topic);
        }
        // A lookup of this title becomes its announcement: the swarm has no in-place refresh, so
        // the topic is rejoined as a server (the LAN join never left).
        if let Some(position) = state.lookups.iter().position(|held| held.key == key) {
            let held = state.lookups.remove(position);
            let seen = lock(&self.rounds).end(&key);
            self.report_lookup_end(seen);
            self.queue_topic_leave(held.topic);
            let _ = self.topic_commands.send(TopicCommand::Join {
                topic: held.topic,
                server: true,
                client: false,
            });
            state.announced.push(held);
            return;
        }
        let held = self.join_topic(key, true, false);
        state.announced.push(held);
    }

    /// `lookupContent`: find a title's peers without telling anyone this node holds it.
    pub fn lookup_content(&self, key: [u8; 32]) {
        if !self.usable() {
            return;
        }
        let mut state = lock(&self.content);
        if state.announced.iter().any(|held| held.key == key) {
            return;
        }
        if Self::touch(&mut state.lookups, &key) {
            let topic = state
                .lookups
                .last()
                .map(|held| held.topic)
                .unwrap_or_else(|| hypercore::crypto::discovery_key(&key));
            let now = now_ms();
            let should_refresh = {
                let mut last = lock(&self.last_lookup_refresh);
                if now.saturating_sub(last.get(&key).copied().unwrap_or(0)) >= 5_000 {
                    last.insert(key, now);
                    true
                } else {
                    false
                }
            };
            if should_refresh {
                if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
                    lan.join(topic);
                }
                self.start_round(key, topic);
            }
            return;
        }
        if state.lookups.len() >= MAX_LOOKUPS {
            let victim = state.lookups.remove(0);
            lock(&self.last_lookup_refresh).remove(&victim.key);
            let seen = lock(&self.rounds).end(&victim.key);
            self.report_lookup_end(seen);
            if !state.announced.iter().any(|h| h.key == victim.key) {
                self.replication
                    .unregister_topic(victim.topic, &format!("watch:{}", hex(&victim.key)));
            }
            self.queue_topic_leave(victim.topic);
            self.leave_lan_topic(victim.topic);
        }
        lock(&self.last_lookup_refresh).insert(key, now_ms());
        let held = self.join_topic(key, false, true);
        state.lookups.push(held);
        self.start_round(key, held.topic);
    }

    /// `wantContent`: a title about to be read. A relay announces a copy it holds whole; every
    /// other read looks the title up, and a node never announces what it merely watched.
    pub fn want_content(&self, key: [u8; 32], owned: bool, holds_all: bool) {
        if owned || (self.announce_cache && holds_all) {
            self.announce_content(key);
        } else if !holds_all {
            self.lookup_content(key);
        }
    }

    /// `createNetwork`'s boot joins: every complete legacy slot and published video is announced
    /// up to the cap (network.js: `blobSlots` first, then `ownedBlobs`).
    pub fn prime_content(&self) {
        let index = { lock(&self.content_index).clone() };
        let Some(index) = index else {
            return;
        };
        for key in index.owned() {
            if lock(&self.content).announced.len() >= MAX_ANNOUNCED {
                break;
            }
            self.announce_content(key);
        }
        // `start()`: a LAN peer may have asked for a file before the cache was known.
        self.schedule_lan_drain();
    }

    /// `offerCopy`: a complete cached copy seen while the catalog is listed. A relay announces it
    /// when a slot is free; it never displaces a title.
    pub fn offer_copy(&self, key: [u8; 32], holds_all: bool) {
        if self.announce_cache && holds_all {
            self.announce_content_with(key, false);
        }
    }

    /// `leaveContent`: forget both holds of a video's topic.
    pub fn leave_content(&self, key: &[u8; 32]) {
        let mut state = lock(&self.content);
        let mut dropped = None;
        if let Some(position) = state.announced.iter().position(|held| &held.key == key) {
            let held = state.announced.remove(position);
            self.queue_topic_leave(held.topic);
            self.leave_lan_topic(held.topic);
            dropped = Some(held.topic);
        }
        if let Some(position) = state.lookups.iter().position(|held| &held.key == key) {
            let held = state.lookups.remove(position);
            lock(&self.last_lookup_refresh).remove(key);
            let seen = lock(&self.rounds).end(key);
            self.report_lookup_end(seen);
            self.queue_topic_leave(held.topic);
            self.leave_lan_topic(held.topic);
            dropped = Some(held.topic);
        }
        if let Some(topic) = dropped {
            self.replication
                .unregister_topic(topic, &format!("watch:{}", hex(key)));
        }
    }

    /// `releaseContent`: a reader that looked a title up itself has finished with it, so only the
    /// lookup ends. What this node announces stays announced, and a lookup already promoted to an
    /// announcement is not a lookup any more. Both leaves are issued under the content lock (the
    /// DHT leave is queued there, the LAN leave runs there), so an announce of the same title that
    /// follows joins after them instead of before.
    pub fn release_content(&self, key: &[u8; 32]) {
        let mut state = lock(&self.content);
        let Some(position) = state.lookups.iter().position(|held| &held.key == key) else {
            return;
        };
        let held = state.lookups.remove(position);
        lock(&self.last_lookup_refresh).remove(key);
        let seen = lock(&self.rounds).end(key);
        self.report_lookup_end(seen);
        if !state.announced.iter().any(|h| h.key == held.key) {
            self.replication
                .unregister_topic(held.topic, &format!("watch:{}", hex(key)));
        }
        self.queue_topic_leave(held.topic);
        self.leave_lan_topic(held.topic);
    }

    /// `rotateTimer`: one video past the cap gets its turn.
    pub(crate) fn rotate_announcement(&self) {
        let index = { lock(&self.content_index).clone() };
        let Some(index) = index else {
            return;
        };
        let mut candidates: Vec<[u8; 32]> = Vec::new();
        if self.announce_cache {
            candidates.extend(index.complete_cached());
        }
        candidates.extend(index.owned_videos());
        let announced = lock(&self.content)
            .announced
            .iter()
            .map(|held| held.key)
            .collect::<HashSet<_>>();
        if let Some(next) = candidates.into_iter().find(|key| !announced.contains(key)) {
            self.announce_content(next);
        }
    }

    /// The titles this node announces (a status/debug view, as `contentTopics` was).
    pub fn content_topics(&self) -> Vec<[u8; 32]> {
        lock(&self.content)
            .announced
            .iter()
            .map(|held| held.key)
            .collect()
    }

    /// The titles this node only looks up.
    pub fn lookup_topics(&self) -> Vec<[u8; 32]> {
        lock(&self.content)
            .lookups
            .iter()
            .map(|held| held.key)
            .collect()
    }

    pub fn has_content_topic(&self, key: &[u8; 32]) -> bool {
        lock(&self.content)
            .announced
            .iter()
            .any(|held| &held.key == key)
    }

    pub fn overlay_topic_count(&self) -> usize {
        lock(&self.overlay_topics).len()
    }

    /// `setLan`: swap the LAN binding and register its connections.
    pub async fn set_lan(
        &self,
        binding: Option<Arc<dyn LanBinding>>,
    ) -> Result<(), std::io::Error> {
        let previous = { lock(&self.lan).take() };
        if let Some(previous) = previous {
            (previous.closer)();
            (previous.topic_closer)();
            (previous.token_closer)();
            previous.binding.destroy().await;
            self.fold_lan_bytes();
        }
        let Some(binding) = binding else {
            return Ok(());
        };
        if !self.can_announce() || self.closing.load(Ordering::Acquire) {
            binding.destroy().await;
            return Ok(());
        }
        {
            let topics = lock(&self.overlay_topics);
            let discs = lock(&self.overlay_disc_keys);
            for (oid, key) in topics.iter() {
                let topic = discs
                    .get(oid)
                    .copied()
                    .unwrap_or_else(|| hypercore::crypto::discovery_key(key));
                binding.join(topic);
            }
        }
        for topic in lock(&self.lan_topics).values() {
            binding.join(*topic);
        }
        let weak = self.weak.clone();
        let closer = binding.on_connection(Arc::new(move |connection| {
            let Some(network) = weak.upgrade() else {
                (connection.close)();
                return;
            };
            if network.closing.load(Ordering::Acquire) {
                (connection.close)();
                return;
            }
            // `allowedPeers` filters a LAN peer as it arrives, not in Hyperswarm's firewall: a
            // rejected key there is banned for life, and a LAN key is a real peer on this network.
            if let Some(key) = connection.remote_public_key
                && network.blocked(&key)
            {
                (connection.close)();
                return;
            }
            let mux_for_direct = connection.mux.clone();
            let mut topics = connection.topics;
            if connection.home {
                // With `SEARCH_TOPIC` alone, replication keeps the connection to search answers.
                topics.push(*SEARCH_TOPIC);
            }
            let direct_unscoped = connection.direct && topics.is_empty();
            let handle = network.wire(
                connection.mux,
                connection.remote_public_key.unwrap_or_default(),
                true,
                false,
                connection.close,
                Vec::new(),
                Some(connection.bytes),
                topics,
            );
            if connection.home {
                *lock(&network.home_connection) = Arc::downgrade(&handle.0);
            }
            if direct_unscoped && !network.closing.load(Ordering::Acquire) {
                network.replication.grant_non_strict_scopes(&mux_for_direct);
            }
        }));
        let topic_weak = self.weak.clone();
        let topic_closer = binding.on_peer_topic(Arc::new(move |mux, topic| {
            if let Some(network) = topic_weak.upgrade()
                && !network.closing.load(Ordering::Acquire)
            {
                network.replication.grant_topics_on_conn(&mux, &[topic]);
            }
        }));
        let token_weak = self.weak.clone();
        let token_closer = binding.on_remote_tokens(Arc::new(move |tokens: &[String]| {
            if let Some(network) = token_weak.upgrade() {
                network.on_lan_wants(tokens);
            }
        }));
        // Replay and install under the content lock: a slice that ends during the swap must
        // not leave its topic on the new binding.
        let state = lock(&self.content);
        for held in state.announced.iter().chain(state.lookups.iter()) {
            binding.join(held.topic);
        }
        for bucket in lock(&self.content_buckets).iter() {
            binding.join(bucket.topic);
        }
        *lock(&self.lan) = Some(LanState {
            binding,
            closer,
            topic_closer,
            token_closer,
        });
        Ok(())
    }

    pub fn lan_stats(&self) -> Option<Value> {
        lock(&self.lan)
            .as_ref()
            .and_then(|state| state.binding.stats())
    }

    pub fn lan_endpoint(&self) -> Option<LanEndpoint> {
        let lan = lock(&self.lan)
            .as_ref()
            .map(|state| state.binding.clone())?;
        Some(LanEndpoint {
            host: lan.host()?,
            port: lan.port()?,
            public_key: hex(&self.peer_key()),
        })
    }

    pub fn has_lan(&self) -> bool {
        lock(&self.lan).is_some()
    }

    pub fn dial_lan_peer(&self, endpoint: &LanEndpoint) {
        if let Some(lan) = lock(&self.lan).as_ref().map(|state| state.binding.clone()) {
            lan.dial_direct(&endpoint.public_key, &endpoint.host, endpoint.port);
        }
    }

    /// `connectHomeRelay` (`src/node/home-relay.js`): connects to the Home relay at the LAN
    /// endpoint that its own status gave. `key` is its peer key from that status, and then the
    /// only one tried. An older relay names none: `last_key` (the key it had before) and then the
    /// keys that announce the search topic are tried at that endpoint alone, one at a time.
    /// `link` belongs to the caller: once its sender is gone, nothing more is looked up or dialed.
    pub async fn connect_home_relay(
        &self,
        relay: HomeRelayEndpoint,
        mut link: tokio::sync::watch::Receiver<()>,
    ) -> Option<ConnectionHandle> {
        if !self.can_announce() {
            return None;
        }
        if let Some(key) = relay.key.or(relay.last_key) {
            let connection = self.dial_home(key, &relay, &link).await;
            if connection.is_some() || relay.key.is_some() {
                return connection;
            }
        }
        let announcers = tokio::select! {
            found = self.announcers(*SEARCH_TOPIC) => found?,
            _ = link.changed() => return None,
        };
        let keys = announcers
            .into_iter()
            .filter(|key| Some(*key) != relay.last_key);
        for key in keys.take(HOME_RELAY_TRIES) {
            if let Some(connection) = self.dial_home(key, &relay, &link).await {
                return Some(connection);
            }
        }
        None
    }

    /// Whether `connect_home_relay` opened this connection: LAN discovery may have made it before.
    pub fn is_home_connection(&self, connection: &ConnectionHandle) -> bool {
        std::ptr::eq(
            lock(&self.home_connection).as_ptr(),
            Arc::as_ptr(&connection.0),
        )
    }

    async fn dial_home(
        &self,
        key: [u8; 32],
        relay: &HomeRelayEndpoint,
        link: &tokio::sync::watch::Receiver<()>,
    ) -> Option<ConnectionHandle> {
        if link.has_changed().is_err() || self.closing.load(Ordering::Acquire) {
            return None;
        }
        let lan = lock(&self.lan)
            .as_ref()
            .map(|state| state.binding.clone())?;
        let topics = relay
            .channels
            .iter()
            .map(hypercore::crypto::discovery_key)
            .collect();
        if !lan.dial_once(key, relay.address, topics).await {
            return None;
        }
        self.connections()
            .into_iter()
            .find(|connection| connection.is_lan() && connection.0.peer == key)
    }

    /// `joinPeer`: `owner` dials a peer by key, and the resulting stream is wired into
    /// replication. The peer stays joined until its last owner leaves it (`leave_peer`).
    ///
    /// Returns whether a dial was started. A private-routed node dials through the private
    /// overlay only, never the public DHT, and dials nothing when the overlay did not start.
    pub fn join_peer(&self, owner: &str, key_hex: &str, lan_first: bool) -> bool {
        let Some((started, _)) = self.join_peer_inner(owner, key_hex, lan_first) else {
            return false;
        };
        started
    }

    /// `join_peer` with the deferred dial of a LAN-first join, whose result says whether it asked
    /// the swarm to dial.
    pub fn join_peer_with_handle(
        &self,
        owner: &str,
        key_hex: &str,
        lan_first: bool,
    ) -> Option<tokio::task::JoinHandle<bool>> {
        self.join_peer_inner(owner, key_hex, lan_first)
            .and_then(|(_, h)| h)
    }

    fn join_peer_inner(
        &self,
        owner: &str,
        key_hex: &str,
        lan_first: bool,
    ) -> Option<(bool, Option<tokio::task::JoinHandle<bool>>)> {
        let key = parse_hex32(key_hex)?;
        if key == self.peer_key() {
            return Some((false, None));
        }
        // Held while the swarm names the peer, so that a last owner's leave and this join name
        // and unname the peer in the order they took their owners.
        let mut owners = lock(&self.peer_owners);
        owners.entry(key).or_default().insert(owner.to_owned());
        if !self.can_announce() {
            let private = { lock(&self.private).clone() }?;
            private.join_peer(key);
            return Some((true, None));
        }
        if lan_first && self.has_lan() {
            // Named now, so that a `leave_peer` before the fallback cancels it. A join after that
            // leave names the peer under a new number, so this fallback stays cancelled.
            let join = *lock(&self.explicit_peers)
                .entry(key)
                .or_insert_with(|| self.next_explicit_join.fetch_add(1, Ordering::Relaxed));
            let weak = self.weak.clone();
            let handle = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                let Some(network) = weak.upgrade() else {
                    return false;
                };
                !network.closing.load(Ordering::Acquire)
                    && !network.has_lan_peer(&key)
                    && network.dial_public(key, Some(join))
            });
            return Some((true, Some(handle)));
        }
        self.dial_public(key, None);
        Some((true, None))
    }

    /// `leavePeer`: `owner` no longer needs the peer it joined. The swarm stops dialing the peer
    /// when no other owner still joins it; an owner that did not join the peer leaves nothing. An
    /// open connection stays.
    pub fn leave_peer(&self, owner: &str, key_hex: &str) {
        let Some(key) = parse_hex32(key_hex) else {
            return;
        };
        let mut owners = lock(&self.peer_owners);
        let Some(joined) = owners.get_mut(&key) else {
            return;
        };
        if !joined.remove(owner) || !joined.is_empty() {
            return;
        }
        owners.remove(&key);
        if !self.can_announce() {
            let private = { lock(&self.private).clone() };
            if let Some(private) = private {
                private.leave_peer(key);
            }
            return;
        }
        let mut named = lock(&self.explicit_peers);
        named.remove(&key);
        let _ = self.topic_commands.send(TopicCommand::LeavePeer { key });
    }

    /// Whether `join_peer` named this peer on the public swarm and no `leave_peer` came since
    /// (`peerInfo.explicit`).
    pub fn is_explicit_peer(&self, key_hex: &str) -> bool {
        parse_hex32(key_hex).is_some_and(|key| lock(&self.explicit_peers).contains_key(&key))
    }

    /// Whether the swarm in use dials this peer by key: the public swarm, or with private routing
    /// on, the private overlay.
    pub fn names_peer(&self, key_hex: &str) -> bool {
        let Some(key) = parse_hex32(key_hex) else {
            return false;
        };
        if self.can_announce() {
            return lock(&self.explicit_peers).contains_key(&key);
        }
        let private = { lock(&self.private).clone() };
        private.is_some_and(|private| private.names_peer(key))
    }

    pub fn has_lan_peer(&self, peer: &[u8; 32]) -> bool {
        self.connections()
            .iter()
            .any(|c| c.is_lan() && &c.0.peer == peer)
    }

    /// The DHT half of `joinPeer`: `swarm.joinPeer(key)`, so that the swarm owns the connection.
    /// A swarm that does not know of a connection dials the peer again when a topic finds it. The
    /// peer's swarm then takes the second connection as a reconnect and aborts the first one,
    /// with every channel on it. The swarm also dials again after a failed dial, until
    /// `leave_peer`. A LAN-first fallback passes the number of its join: it dials only while
    /// that join still names the peer. Returns whether it asked the swarm to dial.
    fn dial_public(&self, key: [u8; 32], join: Option<u64>) -> bool {
        {
            // The names and the worker's queue change under one lock, so the worker gets the
            // commands for a peer in the order of the changes.
            let mut named = lock(&self.explicit_peers);
            match join {
                Some(join) if named.get(&key) != Some(&join) => return false,
                Some(_) => {}
                None => {
                    named
                        .entry(key)
                        .or_insert_with(|| self.next_explicit_join.fetch_add(1, Ordering::Relaxed));
                }
            }
            let _ = self.topic_commands.send(TopicCommand::JoinPeer { key });
        }
        // The swarm dials nothing new for a peer that it is already connected to.
        for connection in self.connections() {
            if connection.0.peer == key && !connection.is_lan() && !connection.is_private() {
                self.grant_looked_up_topics(&connection);
            }
        }
        true
    }

    /// peeroxide records a topic for a peer only when its lookup finds the peer before any
    /// connection to it exists, and it does not report a later match. A `join_peer` dial that
    /// connects first carries no topics, so neither side would open the channels that they share.
    /// Each topic that this node looks up is looked up again here, once for each connection to
    /// an explicit peer, and the topic is recorded and its scope granted when the peer announces
    /// it, as hyperswarm's `peerInfo.topics` would. `scan_lookups` gives each lookup
    /// `LOOKUP_WAIT` and tries the topics without an answer again later. peeroxide can report a
    /// lookup whose requests all failed as an empty result, and that result is not tried again.
    fn grant_looked_up_topics(&self, connection: &ConnectionHandle) {
        if connection
            .0
            .explicit_topics_checked
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        let mut pending = self.looked_up_topics();
        pending.retain(|topic| !connection.has_topic(topic));
        if pending.is_empty() {
            return;
        }
        let peer = connection.0.peer;
        let state = Arc::downgrade(&connection.0);
        let weak = self.weak.clone();
        let dht = self.dht.clone();
        let live = {
            let (weak, state) = (weak.clone(), state.clone());
            move || {
                weak.upgrade()
                    .is_some_and(|net| !net.closing.load(Ordering::Acquire))
                    && state
                        .upgrade()
                        .is_some_and(|state| !ConnectionHandle(state).destroyed())
            }
        };
        tokio::spawn(scan_lookups(
            pending,
            LOOKUP_WAIT,
            EXPLICIT_LOOKUP_RETRIES,
            live,
            move |topic| -> Lookup { Box::pin(announcers_of(dht.clone(), topic)) },
            move |topic, announcers| {
                if announcers.contains(&peer)
                    && let (Some(net), Some(state)) = (weak.upgrade(), state.upgrade())
                {
                    net.grant_late_topic(&ConnectionHandle(state), topic);
                }
            },
        ));
    }

    /// A lookup found `connection`'s peer on `topic` after the connection opened. Record the
    /// topic, as hyperswarm's `peerInfo._topic` does, so that the search and index cleanups see
    /// it, and open its scope on the connection. A topic that is already recorded still gets
    /// the grant: its scope may have come back since the first match (a leave, then a new join).
    /// A connection that a cleanup closed gets neither, though its mux can stay open.
    fn grant_late_topic(&self, connection: &ConnectionHandle, topic: [u8; 32]) {
        if connection.add_topic(topic) {
            self.replication
                .grant_topics_on_conn(connection.mux(), &[topic]);
        }
    }

    /// The public topics that this node looks up: its overlays, the titles that it looks up and
    /// its client content buckets.
    fn looked_up_topics(&self) -> Vec<[u8; 32]> {
        let mut topics: Vec<[u8; 32]> = lock(&self.overlay_disc_keys).values().copied().collect();
        topics.extend(lock(&self.content).lookups.iter().map(|held| held.topic));
        topics.extend(
            lock(&self.content_buckets)
                .iter()
                .filter(|bucket| bucket.client)
                .map(|bucket| bucket.topic),
        );
        topics.sort_unstable();
        topics.dedup();
        topics
    }

    /// The peers that announce `topic`, from one DHT lookup; `None` when the lookup fails or
    /// does not end within `LOOKUP_WAIT`.
    async fn announcers(&self, topic: [u8; 32]) -> Option<HashSet<[u8; 32]>> {
        tokio::time::timeout(LOOKUP_WAIT, announcers_of(self.dht.clone(), topic))
            .await
            .ok()
            .flatten()
    }

    pub fn inflight_range(&self) -> Option<(u32, u32)> {
        *lock(&self.inflight)
    }

    pub fn set_inflight_range(&self, range: (u32, u32)) {
        *lock(&self.inflight) = Some(range);
        self.store.set_inflight_range(range);
    }

    pub fn down_bps(&self) -> f64 {
        *lock(&self.down_bps)
    }

    pub fn up_bps(&self) -> f64 {
        *lock(&self.up_bps)
    }

    /// The LAN route's bytes: every connection it ever carried, closed ones included.
    fn lan_totals(&self) -> (u64, u64) {
        let mut rx = self.lan_closed_rx.load(Ordering::Relaxed);
        let mut tx = self.lan_closed_tx.load(Ordering::Relaxed);
        for bytes in lock(&self.lan_wires).iter() {
            rx += bytes.rx();
            tx += bytes.tx();
        }
        (rx, tx)
    }

    /// A replaced LAN binding's counters join the route's closed totals.
    fn fold_lan_bytes(&self) {
        let (rx, tx) = self.lan_totals();
        self.lan_closed_rx.store(rx, Ordering::Relaxed);
        self.lan_closed_tx.store(tx, Ordering::Relaxed);
        lock(&self.lan_wires).clear();
    }

    /// `sample()`: whole-node totals and rates (rates move at most every 500 ms).
    ///
    /// Bytes are counted where they cross the mux ([`metered_mux`]): peeroxide exposes no
    /// per-connection counters and its DHT counters never see established UDX streams. The
    /// swarm's connections are the public route; the private overlay's connections count their
    /// own bytes and are the private route, and a LAN binding hands over its connection's
    /// counters, so the LAN route counts exactly its peers.
    pub fn sample(&self) -> Sample {
        let mut traffic = lock(&self.traffic);
        let now = now_ms();
        let prev_at = self.prev_at.load(Ordering::Relaxed);
        let dt = now.saturating_sub(prev_at);
        let public_rx = self.wire_rx.load(Ordering::Relaxed);
        let public_tx = self.wire_tx.load(Ordering::Relaxed);
        let (lan_rx, lan_tx) = self.lan_totals();
        let private_rx = self.private_rx.load(Ordering::Relaxed);
        let private_tx = self.private_tx.load(Ordering::Relaxed);
        let (rx, tx) = (
            public_rx + lan_rx + private_rx,
            public_tx + lan_tx + private_tx,
        );
        let connections = self.connections();
        let peers = connections.len() as u64;
        traffic[0].sample(public_rx, public_tx, dt);
        traffic[1].sample(lan_rx, lan_tx, dt);
        traffic[2].sample(private_rx, private_tx, dt);
        let prev_rx = self.prev_rx.load(Ordering::Relaxed);
        let prev_tx = self.prev_tx.load(Ordering::Relaxed);
        if dt >= 500 {
            *lock(&self.down_bps) = ((rx.saturating_sub(prev_rx)) as f64 * 1000.0 / dt as f64)
                .round()
                .max(0.0);
            *lock(&self.up_bps) = ((tx.saturating_sub(prev_tx)) as f64 * 1000.0 / dt as f64)
                .round()
                .max(0.0);
            self.prev_rx.store(rx, Ordering::Relaxed);
            self.prev_tx.store(tx, Ordering::Relaxed);
            self.prev_at.store(now, Ordering::Relaxed);
        }
        let lan_peers = connections
            .iter()
            .filter(|connection| connection.is_lan())
            .count() as u64;
        let public_peers = connections
            .iter()
            .filter(|connection| !connection.is_lan() && !connection.is_private())
            .count() as u64;
        // The overlay's live connections, as the app counts `swarm.connections`: a counter
        // bumped after `wire` published a connection read zero while a pairing on it finished.
        let private_peers = connections
            .iter()
            .filter(|connection| connection.is_private())
            .count() as u64;
        let public_route = traffic[0].route(public_peers, public_rx, public_tx);
        let private_route = traffic[2].route(private_peers, private_rx, private_tx);
        let lan_route = traffic[1].route(lan_peers, lan_rx, lan_tx);
        let mut rtt_sum = 0u64;
        let mut rtt_count = 0u64;
        let mut retransmits = 0u64;
        for connection in &connections {
            if let Some(transport) = &connection.0.transport {
                let (rtt, sent_again) = transport.stats();
                if rtt > 0 {
                    rtt_sum += u64::from(rtt);
                    rtt_count += 1;
                }
                retransmits += sent_again;
            }
        }
        Sample {
            routes: Routes {
                private: private_route,
                public: public_route,
                lan: lan_route,
            },
            rx_bytes: rx,
            tx_bytes: tx,
            down_bps: self.down_bps(),
            up_bps: self.up_bps(),
            contributing_peers: peers,
            rtt: (rtt_sum + rtt_count / 2)
                .checked_div(rtt_count)
                .unwrap_or(0),
            retransmits,
        }
    }

    /// One heartbeat's reading of the public swarm, the `dht` object the relay logs
    /// ([`super::swarm_health`]). Each call ends an interval of its connection counts.
    pub async fn swarm_health(&self) -> Value {
        use super::swarm_health::{Observation, Topic};
        let ms = |at: Option<std::time::SystemTime>| {
            let elapsed = at?.duration_since(std::time::UNIX_EPOCH).ok()?;
            Some(elapsed.as_millis() as u64)
        };
        let rpc = self.dht.dht();
        // A DHT that no longer answers must not stop the heartbeat: its three values print `null`.
        let (reachable, firewall, routing_table_size) =
            tokio::time::timeout(Duration::from_secs(2), async {
                (
                    rpc.reachable().await.ok(),
                    rpc.firewalled().await.ok(),
                    self.dht.table_size().await.ok(),
                )
            })
            .await
            .unwrap_or_default();
        let swarm = self.swarm.health();
        let seen = Observation {
            at: now_ms(),
            public_peers: self
                .connections()
                .iter()
                .filter(|connection| !connection.is_lan() && !connection.is_private())
                .count() as u64,
            topics: swarm
                .announces
                .iter()
                .map(|announce| Topic {
                    key: announce.topic,
                    last_ok: ms(announce.last_ok),
                    last_failed: ms(announce.last_failed),
                })
                .collect(),
            dials_attempted: swarm.dials_attempted,
            dials_succeeded: swarm.dials_succeeded,
            inbound_connections: swarm.inbound_connections,
            reachable,
            firewall,
            routing_table_size,
            relay_nodes: self.dht.current_relay_addresses().len(),
            bootstrap_nodes: self.bootstrap_nodes,
        };
        lock(&self.health).observe(seen)
    }

    /// Persists up to 64 active DHT routing-table nodes to `<storage>/dht-nodes.json`
    /// for faster cold restarts. Skipped under private routing or custom bootstrap.
    pub async fn flush_dht_cache(&self) {
        let Some(cache_dir) = self.dht_cache_dir.as_ref() else {
            return;
        };
        let nodes = self.swarm.dht_nodes(super::dht_cache::MAX_DHT_NODES);
        if nodes.is_empty() {
            return;
        }
        let dir = cache_dir.clone();
        if let Err(err) = tokio::task::spawn_blocking(move || {
            super::dht_cache::save_dht_nodes(&dir, &nodes);
        })
        .await
        {
            eprintln!("dht-cache: save task failed: {err}");
        }
    }

    /// `close()`: flush DHT cache, drop every connection, the LAN binding and the swarm.
    pub async fn close(&self) {
        self.closing.store(true, Ordering::Release);
        self.flush_dht_cache().await;
        for connection in self.connections() {
            connection.close();
        }
        lock(&self.connections).clear();
        lock(&self.wakeups).clear();
        self.replication.close();
        let lan = { lock(&self.lan).take() };
        if let Some(state) = lan {
            (state.closer)();
            (state.topic_closer)();
            (state.token_closer)();
            state.binding.destroy().await;
        }
        let private = { lock(&self.private).take() };
        if let Some(private) = private {
            private.destroy().await;
        }
        let _ = self.swarm.destroy().await;
    }

    /// `flush()`: wait for the joined topics' initial discovery, bounded.
    pub async fn flush(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.swarm.flush()).await;
    }

    /// A subscription that runs an async handler for each connection.
    pub fn watch_connection<F, Fut>(&self, handler: F) -> Box<dyn Fn() + Send + Sync>
    where
        F: Fn(ConnectionHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.on_connection(Arc::new(move |connection| {
            let future = handler(connection);
            tokio::spawn(future);
        }))
    }
}

impl super::blobs::ContentSwarm for Arc<Network> {
    fn announce(&self, key: [u8; 32]) {
        Network::announce_content(self, key);
    }
    fn want(&self, key: [u8; 32], owned: bool, holds_all: bool) {
        Network::want_content(self, key, owned, holds_all);
    }
    fn leave(&self, key: [u8; 32]) {
        Network::leave_content(self, &key);
    }
    fn down_bps(&self) -> f64 {
        Network::down_bps(self)
    }
    fn up_bps(&self) -> f64 {
        Network::up_bps(self)
    }
    fn inflight_range(&self) -> Option<(u32, u32)> {
        Network::inflight_range(self)
    }
    fn refresh_overlay(&self, channel: Option<&str>) {
        if let Some(ch) = channel {
            let ch = ch.trim().to_lowercase();
            if !ch.is_empty() && Network::refresh_overlay_topic(self, &format!("channel:{ch}")) {
                return;
            }
        }
        let _ = Network::refresh_all_overlay_topics(self);
    }
    fn is_discovery_settled(&self, key: &[u8; 32]) -> bool {
        Network::is_discovery_settled(self, key)
    }
    fn is_looking_up(&self, key: &[u8; 32]) -> bool {
        Network::is_looking_up(self, key)
    }
    fn discovered_peers(&self, key: &[u8; 32]) -> Vec<[u8; 32]> {
        Network::discovered_peers(self, key)
    }
    fn wake_lan_demand(&self) {
        self.schedule_lan_drain();
    }
    fn hold_core(
        &self,
        key: [u8; 32],
    ) -> super::blobs::SendFuture<'static, Option<super::replication::CoreHold>> {
        let hold = self.replication.hold_core(&key);
        Box::pin(async move { Some(hold.await) })
    }
}

/// `Node::Swarm`: the swarm half of the node's `suspend()`/`resume()` in `src/index.js`. The
/// store half is `Node::store_suspension`, which the backend parks after this suspend and
/// resumes, on its suspension thread, before this resume.
pub struct NetworkSwarm {
    pub network: Arc<Network>,
}

fn io_error(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(error.to_string())
}

impl super::api::Swarm for NetworkSwarm {
    type Error = std::io::Error;

    async fn suspend(&self) -> Result<(), Self::Error> {
        if let Some(search) = self.network.search.get() {
            search.suspend();
        }
        if let Some(magnet_index) = self.network.magnet_index.get() {
            magnet_index.suspend();
        }
        for connection in self.network.connections() {
            connection.close();
        }
        self.network.suspended.send_replace(true);
        self.network.swarm.suspend().await.map_err(io_error)?;
        let private = { lock(&self.network.private).clone() };
        if let Some(private) = private {
            private.suspend().await;
        }
        Ok(())
    }

    async fn resume(&self) -> Result<(), Self::Error> {
        let seen = lock(&self.network.rounds).end_searches();
        self.network.report_lookup_end(seen);
        self.network.swarm.resume().await.map_err(io_error)?;
        self.network.suspended.send_replace(false);
        let private = { lock(&self.network.private).clone() };
        if let Some(private) = private {
            private.resume().await;
        }
        Ok(())
    }

    fn on_update(&self, _callback: Arc<dyn Fn() + Send + Sync>) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOB: [u8; 32] = [1; 32];
    const TOPIC: [u8; 32] = [2; 32];
    const SEEDER: [u8; 32] = [3; 32];

    fn settled(rounds: &LookupRounds, connected: &[[u8; 32]]) -> bool {
        rounds
            .verdict(&BLOB)
            .is_some_and(|(_, found)| verdict_stands(&found, connected))
    }

    /// App `test/network-discovery-settle.test.js` ("a refresh clears the verdict, and an older
    /// round that finishes late does not settle the blob").
    #[test]
    fn a_refresh_clears_the_verdict_and_a_late_older_round_does_not_settle() {
        let mut rounds = LookupRounds::default();
        let first = rounds.start(BLOB, TOPIC, []);
        rounds.settle(&BLOB, first, []);
        assert!(settled(&rounds, &[]), "the first round settles");
        let second = rounds.start(BLOB, TOPIC, []);
        assert!(!settled(&rounds, &[]), "a refresh clears the last verdict");
        // A third round starts (its DHT query fails, so it never settles); then the second
        // round's flush finishes late.
        rounds.start(BLOB, TOPIC, []);
        rounds.settle(&BLOB, second, []);
        assert!(
            !settled(&rounds, &[]),
            "a late older round does not settle the blob"
        );
    }

    /// App `test/network-discovery-settle.test.js` ("a settled lookup goes stale when its seeder
    /// leaves") and ("a settled lookup lists the connected peers it found").
    #[test]
    fn a_settled_lookup_goes_stale_when_its_seeder_leaves() {
        let mut rounds = LookupRounds::default();
        let round = rounds.start(BLOB, TOPIC, []);
        rounds.settle(&BLOB, round, [SEEDER]);
        assert_eq!(
            rounds.verdict(&BLOB).map(|(_, found)| found),
            Some(vec![SEEDER]),
            "the seeder that the lookup found and connected is listed"
        );
        assert!(
            settled(&rounds, &[SEEDER]),
            "the lookup that found the seeder settles"
        );
        assert!(
            !settled(&rounds, &[]),
            "a seeder that left makes the verdict stale"
        );
        assert_eq!(
            rounds.topic(&[9; 32]),
            None,
            "a blob with no lookup lists no peers"
        );
    }

    fn lan_token_of(n: u8) -> String {
        crate::lan::mdns::topic_token(&hypercore::crypto::discovery_key(&[n; 32]))
    }

    /// App `test/lan-wanted.test.js` ("a relay announces each wanted whole copy in turn, also
    /// those asked for within the gap").
    #[test]
    fn a_relay_announces_each_wanted_whole_copy_in_turn_also_those_asked_for_within_the_gap() {
        let (first, second) = ([2; 32], [3; 32]);
        let held = || vec![first, second];
        let mut demand = LanDemand::default();
        let mut announced = HashSet::new();
        demand.want(&[lan_token_of(2)], 1_000_000);
        demand.want(&[lan_token_of(3)], 1_000_000);
        assert_eq!(
            demand.arm(1_000_000),
            Some(0),
            "the first wanted file goes at once"
        );
        let (key, evict) = demand
            .next(1_000_000, &announced, Vec::new(), held)
            .expect("a wanted whole copy");
        assert_eq!((key, evict), (first, None));
        announced.insert(key);
        demand.landed(key, true);
        demand.timer = false;
        assert_eq!(
            demand.arm(1_000_000),
            Some(LAN_GAP_MS),
            "the next one waits for the gap"
        );
        // No record repeats: mDNS may not send the peer's record again for a minute.
        let (key, _) = demand
            .next(1_000_000 + LAN_GAP_MS, &announced, Vec::new(), held)
            .expect("the second wanted file after the gap");
        assert_eq!(key, second);
        announced.insert(key);
        demand.landed(key, true);
        demand.timer = false;
        assert_eq!(
            demand.arm(1_000_000 + LAN_GAP_MS),
            None,
            "nothing else waits"
        );
    }

    /// App `test/lan-wanted.test.js` ("a relay announces a file a LAN peer asked for before the
    /// cache hydrated, once the node starts").
    #[test]
    fn a_file_asked_for_before_the_cache_hydrated_is_announced_once_the_node_starts() {
        let film = [4; 32];
        let mut demand = LanDemand::default();
        let announced = HashSet::new();
        demand.want(&[lan_token_of(4)], 1_000_000);
        assert_eq!(demand.arm(1_000_000), Some(0));
        assert_eq!(
            demand.next(1_000_000, &announced, Vec::new(), Vec::new),
            None,
            "nothing to announce before the cache hydrates"
        );
        demand.timer = false;
        assert_eq!(
            demand.arm(1_000_200),
            Some(0),
            "the start wakes the waiting token"
        );
        assert_eq!(
            demand.next(1_000_200, &announced, Vec::new(), || vec![film]),
            Some((film, None)),
            "the film is announced once the node starts"
        );
    }

    /// `network-topics.js` `drainLanDemand`: owned files go before cached copies, the LAN
    /// announcements hold `LAN_SLOTS` with the oldest out first, and a token past its TTL is gone.
    #[test]
    fn lan_wanted_announces_keep_their_own_slots_and_forget_old_tokens() {
        let mut demand = LanDemand::default();
        let mut announced = HashSet::new();
        let mut now = 10_000;
        demand.want(&[lan_token_of(1), lan_token_of(2)], now);
        let (key, _) = demand
            .next(now, &announced, vec![[2; 32]], || vec![[1; 32]])
            .expect("a file to announce");
        assert_eq!(key, [2; 32], "an owned file goes first");
        announced.insert(key);
        demand.landed(key, true);
        for n in 10..(10 + LAN_SLOTS as u8) {
            now += LAN_GAP_MS;
            demand.want(&[lan_token_of(n)], now);
            let (key, evict) = demand
                .next(now, &announced, Vec::new(), || vec![[n; 32]])
                .expect("a file to announce");
            if n == 10 + LAN_SLOTS as u8 - 1 {
                assert_eq!(
                    evict,
                    Some([2; 32]),
                    "the oldest LAN announcement makes room"
                );
                announced.remove(&[2; 32]);
            } else {
                assert_eq!(evict, None);
            }
            announced.insert(key);
            demand.landed(key, true);
        }
        assert_eq!(demand.announced.len(), LAN_SLOTS);
        // The cached copy of [1; 32] waited behind the owned file; its token expires.
        now += LAN_DEMAND_TTL_MS + 1;
        assert_eq!(
            demand.next(now, &announced, Vec::new(), || vec![[1; 32]]),
            None
        );
        assert!(demand.tokens.is_empty());
    }

    /// App `test/network-discovery-settle.test.js` ("a seeder that leaves before the flush ends
    /// keeps the round from settling").
    #[test]
    fn a_seeder_that_leaves_before_the_flush_ends_keeps_the_round_from_settling() {
        let mut rounds = LookupRounds::default();
        let round = rounds.start(BLOB, TOPIC, []);
        // The round connects to the seeder, which leaves before the flush ends.
        rounds.note(SEEDER, &[TOPIC]);
        rounds.note(SEEDER, &[TOPIC]);
        rounds.settle(&BLOB, round, []);
        assert!(
            !settled(&rounds, &[]),
            "a seeder lost before the flush ended keeps the blob discovering"
        );
        // A peer on another topic is no part of this round.
        let round = rounds.start(BLOB, TOPIC, []);
        rounds.note([4; 32], &[[5; 32]]);
        rounds.settle(&BLOB, round, []);
        assert!(settled(&rounds, &[]), "an unrelated peer does not count");
        // A dropped lookup's round never settles.
        let round = rounds.start(BLOB, TOPIC, []);
        rounds.end(&BLOB);
        rounds.settle(&BLOB, round, []);
        assert!(
            rounds.verdict(&BLOB).is_none(),
            "a dropped lookup never settles"
        );
    }

    /// App `test/swarm-state-idle.test.js` ("a lookup that gets no answer is discovering for a
    /// limited time, and its end is reported").
    #[test]
    fn a_lookup_without_an_answer_runs_for_a_limited_time_and_its_end_is_reported() {
        let mut rounds = LookupRounds::default();
        assert!(!rounds.looking_up(&BLOB), "no lookup runs");
        let first = rounds.start(BLOB, TOPIC, []);
        assert!(rounds.begins_search(&BLOB, first));
        assert!(rounds.looking_up(&BLOB), "the lookup runs");

        // A second round starts before the first answers: the limit still runs from the first.
        let second = rounds.start(BLOB, TOPIC, []);
        assert!(!rounds.begins_search(&BLOB, second));
        assert!(
            !rounds.finish(&BLOB, first),
            "a round that was replaced does not end the search"
        );
        assert!(rounds.looking_up(&BLOB));
        assert!(
            rounds.expire(&BLOB, first),
            "a caller saw it run, so its end is reported"
        );
        assert!(!rounds.looking_up(&BLOB), "a hung lookup does not count");

        // The late answer of the latest round settles the blob, and the next round is a new search.
        rounds.settle(&BLOB, second, []);
        assert!(!rounds.finish(&BLOB, second), "its end was reported before");
        assert!(settled(&rounds, &[]));
        let third = rounds.start(BLOB, TOPIC, []);
        assert!(rounds.begins_search(&BLOB, third));
        assert!(
            !rounds.expire(&BLOB, first),
            "the limit of an earlier search does not end this one"
        );
        assert!(rounds.looking_up(&BLOB));
        assert!(rounds.finish(&BLOB, third), "a failed round ends it");
        assert!(!rounds.looking_up(&BLOB));

        // Nobody saw this search, so dropping the lookup reports nothing. A seen one is reported.
        rounds.start(BLOB, TOPIC, []);
        assert!(!rounds.end(&BLOB));
        rounds.start(BLOB, TOPIC, []);
        assert!(rounds.looking_up(&BLOB));
        assert!(rounds.end(&BLOB));
    }

    /// A node with an open core that holds nothing, its entry, and a DHT that never answers.
    async fn node_with_an_open_core(
        storage: &std::path::Path,
        bootstrap: &tokio::net::UdpSocket,
    ) -> (Arc<crate::node::core::CoreNode>, crate::node::api::Announce) {
        use crate::node::Node;
        let node = crate::node::core::create_node(serde_json::json!({
            "storage": storage,
            "bootstrap": [bootstrap.local_addr().expect("address").to_string()],
            "worklet": true, "streamHost": "127.0.0.1", "streamPort": 0,
        }))
        .await
        .expect("node");
        let entry = serde_json::from_value(serde_json::json!({
            "type": "announce", "id": "mb:testlookup:s01e01", "title": "Test file",
            "size": 1024, "sha256": hex(&[5; 32]), "blobs": hex(&BLOB),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1024 },
        }))
        .expect("entry");
        node.blob_core(&hex(&BLOB)).await.expect("core");
        (node, entry)
    }

    /// Waits until the node reports no change for a while, and marks the changes as read.
    async fn quiet(changes: &mut tokio::sync::watch::Receiver<u64>) {
        while tokio::time::timeout(Duration::from_millis(300), changes.changed())
            .await
            .is_ok_and(|changed| changed.is_ok())
        {}
    }

    /// App `test/swarm-state-idle.test.js` ("a lookup that fails is idle at once"), on a node:
    /// the open core's health follows the lookup, and its end is a change that clients hear.
    #[tokio::test]
    async fn a_failed_lookup_leaves_the_open_core_with_nothing_running() {
        use crate::node::Node;
        let storage = tempfile::tempdir().expect("storage");
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("socket");
        let (node, entry) = node_with_an_open_core(storage.path(), &blackhole).await;
        let network = node.net();
        assert!(node.entry_health(&entry).open);
        assert_eq!(
            node.entry_health(&entry).discovering,
            Some(false),
            "an open core with no lookup is not being looked up"
        );

        // Every refresh fails once the swarm is gone. The time limit is 15 s away.
        network.swarm.destroy().await.expect("destroy");
        let mut changes = node.onchange();
        quiet(&mut changes).await;
        network.lookup_content(BLOB);
        assert_eq!(node.entry_health(&entry).discovering, Some(true));
        tokio::time::timeout(Duration::from_secs(5), changes.changed())
            .await
            .expect("the end of the lookup is reported")
            .expect("the node is open");
        assert_eq!(node.entry_health(&entry).discovering, Some(false));
        node.close().await.ok();
    }

    /// App `test/swarm-state-idle.test.js` ("a lookup that gets no answer is discovering for a
    /// limited time, and its end is reported"), on a node.
    #[tokio::test]
    async fn a_hung_lookup_of_an_open_core_stops_running_after_the_limit() {
        use crate::node::Node;
        let storage = tempfile::tempdir().expect("storage");
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("socket");
        let (node, entry) = node_with_an_open_core(storage.path(), &blackhole).await;
        let network = node.net();
        let mut changes = node.onchange();
        quiet(&mut changes).await;

        // The second round never reaches the swarm, so it never ends, and the end of the first
        // round does not count any more. Only the limit can end this search.
        let first = lock(&network.rounds).start(BLOB, TOPIC, []);
        lock(&network.rounds).start(BLOB, TOPIC, []);
        network
            .topic_commands
            .send(TopicCommand::Round {
                key: BLOB,
                topic: TOPIC,
                round: first,
                begins: true,
            })
            .ok();
        assert_eq!(node.entry_health(&entry).discovering, Some(true));
        tokio::time::pause();
        tokio::time::sleep(LOOKUP_LIMIT - Duration::from_secs(1)).await;
        assert_eq!(
            node.entry_health(&entry).discovering,
            Some(true),
            "the limit has not passed"
        );
        changes.borrow_and_update();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(node.entry_health(&entry).discovering, Some(false));
        assert!(
            changes.has_changed().expect("the node is open"),
            "a client that saw it run is told to read again"
        );
        tokio::time::resume();
        node.close().await.expect("close");
    }

    /// App `test/swarm-state-idle.test.js` ("a lookup after a resume is discovering again, also
    /// when the time limit passed while suspended"), on a node.
    #[tokio::test]
    async fn a_lookup_after_a_resume_runs_again_when_the_limit_passed_while_suspended() {
        use crate::node::Node;
        use crate::node::api::Swarm;
        let storage = tempfile::tempdir().expect("storage");
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("socket");
        let (node, entry) = node_with_an_open_core(storage.path(), &blackhole).await;
        let network = node.net();
        // A round that hangs: it never reaches the swarm, so it never ends.
        let hung = lock(&network.rounds).start(BLOB, TOPIC, []);
        assert_eq!(node.entry_health(&entry).discovering, Some(true));

        node.swarm().suspend().await.expect("suspend");
        assert!(
            !network.is_looking_up(&BLOB),
            "a suspended swarm looks nothing up"
        );
        lock(&network.rounds).expire(&BLOB, hung);
        node.swarm().resume().await.expect("resume");
        assert!(!network.is_looking_up(&BLOB), "no new round started yet");

        network.lookup_content(BLOB);
        assert!(network.is_looking_up(&BLOB), "the new round runs");
        node.close().await.expect("close");
    }

    /// A node announces only what it published: the title being watched is looked up, so the DHT
    /// (and a LAN peer who hears the lookup's hashed topic) never learns this address holds it.
    #[tokio::test]
    async fn only_a_publisher_announces_the_title() {
        use crate::node::Node;
        use crate::node::api::PutMeta;
        use crate::node::core::NodeSource;
        use serde_json::Map;

        let publisher_dir = tempfile::tempdir().unwrap();
        let publisher = crate::node::core::create_node(serde_json::json!({
            "storage": publisher_dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
            "streamHost": "127.0.0.1", "streamPort": 0,
        }))
        .await
        .unwrap();
        let published = publisher
            .publish(
                PutMeta {
                    id: "imdb:tt0816692".into(),
                    title: "Interstellar".into(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(vec![7u8; 1024]),
            )
            .await
            .unwrap();
        let blob = published.announce.blobs.clone();
        let announced = parse_hex32(&blob).unwrap();
        let net = publisher.net();
        assert!(
            net.content_topics().contains(&announced),
            "the publisher announces its own video"
        );
        assert!(
            !net.lookup_topics().contains(&announced),
            "a published title is not looked up"
        );

        let app_dir = tempfile::tempdir().unwrap();
        let app = crate::node::core::create_node(serde_json::json!({
            "storage": app_dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
            "streamHost": "127.0.0.1", "streamPort": 0,
        }))
        .await
        .unwrap();
        let uri = format!(
            "peartube://watch/{blob}:0:1:0:1024?id=imdb%3Att0816692&title=Interstellar&source={}&kind=channel",
            "ab".repeat(32)
        );
        app.open_uri(&uri, false).await.unwrap();
        let net = app.net();
        assert!(
            net.lookup_topics().contains(&announced),
            "a watched title is looked up"
        );
        assert!(
            !net.content_topics().contains(&announced),
            "an app never announces what it watched"
        );

        app.close().await.unwrap();
        publisher.close().await.unwrap();
    }

    /// Records the LAN joins and leaves a release dispatches, in order, so the test can see that
    /// an announcement's hold is never left and that a later announce joins after the release.
    struct RecordingLan {
        /// `(topic, joined)`, in call order.
        events: Mutex<Vec<([u8; 32], bool)>>,
    }

    impl RecordingLan {
        fn leaves(&self) -> Vec<[u8; 32]> {
            lock(&self.events)
                .iter()
                .filter(|(_, joined)| !*joined)
                .map(|(topic, _)| *topic)
                .collect()
        }
    }

    impl LanBinding for RecordingLan {
        fn join(&self, topic: [u8; 32]) {
            lock(&self.events).push((topic, true));
        }

        fn leave(&self, topic: [u8; 32]) {
            lock(&self.events).push((topic, false));
        }

        fn destroy(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn host(&self) -> Option<String> {
            None
        }

        fn port(&self) -> Option<u16> {
            None
        }

        fn stats(&self) -> Option<Value> {
            None
        }

        fn dial_direct(&self, _public_key: &str, _host: &str, _port: u16) {}

        fn on_connection(
            &self,
            _callback: Arc<dyn Fn(LanConnection) + Send + Sync>,
        ) -> Box<dyn Fn() + Send + Sync> {
            Box::new(|| {})
        }
    }

    /// Checks the topic lists and LAN events: release ends a lookup, not a direct or promoted
    /// announcement. It does not inspect the swarm's internal topic list.
    #[tokio::test]
    async fn release_ends_only_the_lookup_it_committed() {
        let storage = tempfile::tempdir().unwrap();
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let network = Network::open(
            Corestore::open(storage.path()).unwrap(),
            vec![blackhole.local_addr().unwrap().to_string()],
            None,
            0,
            None,
            None,
            false,
            false,
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        let lan = Arc::new(RecordingLan {
            events: Mutex::new(Vec::new()),
        });
        let lan_binding: Arc<dyn LanBinding> = lan.clone();
        network.set_lan(Some(lan_binding)).await.unwrap();
        lock(&lan.events).clear();

        let existing = [11u8; 32];
        let promoted = [22u8; 32];
        let announced = [33u8; 32];
        let unrelated = [44u8; 32];
        let existing_topic = hypercore::crypto::discovery_key(&existing);
        let unrelated_topic = hypercore::crypto::discovery_key(&unrelated);

        network.lookup_content(existing);
        network.lookup_content(promoted);
        network.announce_content(promoted);
        network.announce_content(announced);
        network.lookup_content(unrelated);
        assert_eq!(network.lookup_topics(), vec![existing, unrelated]);
        assert_eq!(network.content_topics(), vec![promoted, announced]);

        network.release_content(&existing);
        assert_eq!(
            network.lookup_topics(),
            vec![unrelated],
            "the released lookup ends"
        );
        assert_eq!(
            lan.leaves(),
            vec![existing_topic],
            "the released lookup leaves its LAN topic"
        );

        network.release_content(&promoted);
        assert_eq!(
            network.content_topics(),
            vec![promoted, announced],
            "a lookup that became an announcement survives its release"
        );
        assert!(!network.lookup_topics().contains(&promoted));
        assert_eq!(
            lan.leaves(),
            vec![existing_topic],
            "releasing a promoted lookup leaves no hold of its announcement"
        );

        network.release_content(&announced);
        assert!(
            network.has_content_topic(&announced),
            "an own announcement is not a lookup and survives"
        );
        assert_eq!(lan.leaves(), vec![existing_topic]);

        network.release_content(&[55u8; 32]);
        assert_eq!(network.lookup_topics(), vec![unrelated]);
        assert_eq!(network.content_topics(), vec![promoted, announced]);
        assert_eq!(lan.leaves(), vec![existing_topic]);

        network.release_content(&unrelated);
        assert!(network.lookup_topics().is_empty());
        assert_eq!(
            lan.leaves(),
            vec![existing_topic, unrelated_topic],
            "each release leaves only the lookup it removed"
        );
        network.announce_content(unrelated);
        assert!(
            network.has_content_topic(&unrelated),
            "an announce after a release of the same topic ends announced"
        );
        assert!(!network.lookup_topics().contains(&unrelated));
        assert!(
            lock(&lan.events).ends_with(&[(unrelated_topic, false), (unrelated_topic, true)]),
            "the announce joins the LAN topic after the release left it"
        );

        network.close().await;
    }

    /// A network whose DHT bootstrap answers nothing, with a LAN binding, so that LAN-first joins
    /// defer their public dial.
    async fn open_blackholed() -> (Arc<Network>, tempfile::TempDir, tokio::net::UdpSocket) {
        let storage = tempfile::tempdir().expect("tempdir");
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("blackhole socket");
        let network = Network::open(
            Corestore::open(storage.path()).expect("corestore"),
            vec![
                blackhole
                    .local_addr()
                    .expect("blackhole address")
                    .to_string(),
            ],
            None,
            0,
            None,
            None,
            false,
            false,
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .expect("network");
        let lan: Arc<dyn LanBinding> = Arc::new(RecordingLan {
            events: Mutex::new(Vec::new()),
        });
        network.set_lan(Some(lan)).await.expect("LAN binding");
        (network, storage, blackhole)
    }

    /// Whether a LAN-first join's deferred dial asked the swarm to dial.
    async fn fallback_dialed(handle: tokio::task::JoinHandle<bool>) -> bool {
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("the fallback ends")
            .expect("the fallback task")
    }

    /// Closes `network`, and fails the test when the close stalls.
    async fn close_within(network: &Network) {
        tokio::time::timeout(Duration::from_secs(10), network.close())
            .await
            .expect("the network closes");
    }

    /// The swarm joins (`true`) and leaves (`false`) of `topic` so far.
    fn swarm_topic_ops(topic: &[u8; 32]) -> Vec<bool> {
        lock(&SWARM_TOPICS)
            .iter()
            .filter(|(held, _)| held == topic)
            .map(|(_, join)| *join)
            .collect()
    }

    /// Waits until the topic worker ran `count` swarm operations on `topic`, then lets any
    /// operation still due land.
    async fn swarm_topic_settled(topic: &[u8; 32], count: usize) -> Vec<bool> {
        tokio::time::timeout(Duration::from_secs(10), async {
            while swarm_topic_ops(topic).len() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the topic worker runs the operations");
        tokio::time::sleep(Duration::from_millis(200)).await;
        swarm_topic_ops(topic)
    }

    /// Two sessions on one pairing topic, as a dialer's retry of an invite holds while the
    /// attempt before it still ends: the first one's leave keeps the topic the second holds.
    #[tokio::test]
    async fn a_session_leave_keeps_the_topic_another_session_holds() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let topic = [0x5a; 32];
        let first = network
            .join_session_topic(topic, false, true)
            .expect("a public session");
        swarm_topic_settled(&topic, 1).await;
        let second = network
            .join_session_topic(topic, false, true)
            .expect("a public session");
        first.leave();
        let ops = swarm_topic_settled(&topic, 2).await;
        assert_eq!(
            ops.last(),
            Some(&true),
            "the first session's leave left the topic the second holds: {ops:?}"
        );
        second.leave();
        let ops = swarm_topic_settled(&topic, ops.len() + 1).await;
        assert_eq!(
            ops.last(),
            Some(&false),
            "the last session leaves the topic"
        );
        close_within(&network).await;
    }

    /// A watch link to the channel an eviction just dropped joins its swarm again. Left on a
    /// task of its own, the eviction's leave ran after the rejoin found the topic still held,
    /// and took the topic out of the map, the swarm and the watch-link list.
    #[tokio::test]
    async fn a_watch_link_reopened_after_its_eviction_keeps_its_swarm() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let keys: Vec<[u8; 32]> = (0..=MAX_EPHEMERAL_SOURCES)
            .map(|i| [0xe0 + i as u8; 32])
            .collect();
        for key in &keys {
            assert!(network.join_ephemeral_source(*key));
        }
        // The last join evicted keys[0]: open it again before the eviction's work could run.
        assert!(network.join_ephemeral_source(keys[0]));
        tokio::time::sleep(Duration::from_millis(200)).await;
        let id = format!("source-swarm:{}", hex(&keys[0]));
        assert!(
            lock(&network.overlay_topics).contains_key(&id),
            "the eviction's leave dropped the topic of the reopened watch link"
        );
        assert!(
            lock(&network.ephemeral_sources).contains(&keys[0]),
            "the eviction's leave dropped the reopened watch link"
        );
        close_within(&network).await;
    }

    /// A connection that `network`'s replication serves, as `accept` attaches one, with the
    /// remote mux that keeps it open.
    fn scoped_test_conn(
        network: &Network,
        peer: [u8; 32],
        topics: Vec<[u8; 32]>,
    ) -> (ConnectionHandle, Mux) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let mux = Mux::new(
            ar,
            aw,
            StreamInfo {
                is_initiator: true,
                ..StreamInfo::default()
            },
        );
        let remote = Mux::new(br, bw, StreamInfo::default());
        let conn = ConnectionHandle::for_test(peer, mux, false, topics);
        network.replication.replicate_conn(conn.mux(), &[]);
        (conn, remote)
    }

    /// A `leave_peer` cancels the deferred public dial of an earlier LAN-first join, through the
    /// public API, also when a new join names the peer again before that dial is due.
    #[tokio::test]
    async fn leave_peer_cancels_a_pending_lan_first_fallback() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let peer = [55u8; 32];
        let key = hex(&peer);

        let left = network
            .join_peer_with_handle("cast", &key, true)
            .expect("a LAN-first join defers its public dial");
        network.leave_peer("cast", &key);
        assert!(
            !fallback_dialed(left).await,
            "the fallback of a left peer does not dial"
        );
        assert!(!lock(&network.explicit_peers).contains_key(&peer));

        let stale = network
            .join_peer_with_handle("cast", &key, true)
            .expect("a LAN-first join defers its public dial");
        network.leave_peer("cast", &key);
        let fresh = network
            .join_peer_with_handle("cast", &key, true)
            .expect("a LAN-first join defers its public dial");
        assert!(
            !fallback_dialed(stale).await,
            "the fallback of the join before the leave does not dial for the new join"
        );
        assert!(
            fallback_dialed(fresh).await,
            "the fallback of the new join dials when no LAN peer connected"
        );
        assert!(lock(&network.explicit_peers).contains_key(&peer));

        close_within(&network).await;
    }

    /// A pairing dial's end leaves the peer only with its last dial, and a peer that another
    /// part of the node joined stays named.
    #[tokio::test]
    async fn a_pairing_dial_leaves_only_the_peer_it_named() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let key = hex(&[56u8; 32]);

        network.join_peer("pair:join:1", &key, false);
        network.join_peer("pair:join:2", &key, false);
        network.leave_peer("pair:join:1", &key);
        assert!(
            network.is_explicit_peer(&key),
            "the dial beside it still holds the peer"
        );
        network.leave_peer("pair:join:2", &key);
        assert!(
            !network.is_explicit_peer(&key),
            "the last dial's end leaves the peer"
        );

        network.join_peer("node", &key, false);
        network.join_peer("pair:join:3", &key, false);
        network.leave_peer("pair:join:3", &key);
        assert!(
            network.is_explicit_peer(&key),
            "a peer named elsewhere stays named"
        );

        close_within(&network).await;
    }

    /// Each part of the node that joins a peer leaves only its own join: pairing's end keeps
    /// cast's join and its pending LAN-first fallback, whichever joined first, and the swarm
    /// leaves the peer with its last owner.
    #[tokio::test]
    async fn a_peer_stays_joined_until_its_last_owner_leaves() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let key = hex(&[56u8; 32]);

        // Pairing first, then cast.
        network.join_peer("pair:join:1", &key, false);
        let fallback = network
            .join_peer_with_handle("cast", &key, true)
            .expect("a LAN-first join defers its public dial");
        network.leave_peer("pair:join:1", &key);
        assert!(network.names_peer(&key), "pairing's end left cast's join");
        assert!(
            fallback_dialed(fallback).await,
            "pairing's end cancelled cast's LAN-first fallback"
        );
        network.leave_peer("cast", &key);
        assert!(
            !network.names_peer(&key),
            "the last owner's leave left the peer"
        );

        // Cast first, then pairing.
        let fallback = network
            .join_peer_with_handle("cast", &key, true)
            .expect("a LAN-first join defers its public dial");
        network.join_peer("pair:join:2", &key, false);
        network.leave_peer("pair:join:2", &key);
        assert!(network.names_peer(&key), "pairing's end left cast's join");
        assert!(
            fallback_dialed(fallback).await,
            "pairing's end cancelled cast's LAN-first fallback"
        );

        // An owner that did not join the peer leaves nothing.
        network.leave_peer("pair:join:3", &key);
        assert!(
            network.names_peer(&key),
            "a leave without a join left the peer"
        );
        network.leave_peer("cast", &key);
        assert!(
            !network.names_peer(&key),
            "the last owner's leave left the peer"
        );

        close_within(&network).await;
    }

    /// A topic that a lookup matched while no scope was registered for it gets its scope at the
    /// next match, once the scope is back (a leave, then a new join of the topic).
    #[tokio::test]
    async fn a_recorded_topic_gets_its_scope_at_the_next_match() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let (conn, _remote) = scoped_test_conn(&network, [66u8; 32], Vec::new());
        let topic = [77u8; 32];

        network.grant_late_topic(&conn, topic);
        assert!(conn.has_topic(&topic), "the match is recorded");
        assert!(!network.replication.conn_has_scope(conn.mux(), "bucket:ab"));

        network.replication.register_topic(topic, "bucket:ab");
        network.grant_late_topic(&conn, topic);
        assert!(
            network.replication.conn_has_scope(conn.mux(), "bucket:ab"),
            "the next match grants the scope that came back"
        );

        close_within(&network).await;
    }

    /// A cleanup that closes a connection first wins: a lookup that matches the connection
    /// later records no topic and grants no scope on its mux, which stays open on a public
    /// connection.
    #[tokio::test]
    async fn a_closed_connection_gets_no_late_scope() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let found_by = [88u8; 32];
        let (conn, _remote) = scoped_test_conn(&network, [67u8; 32], vec![found_by]);
        let topic = [77u8; 32];
        network.replication.register_topic(topic, "bucket:ab");

        assert!(
            conn.close_if_only_topic(&found_by),
            "the cleanup closes the connection"
        );
        network.grant_late_topic(&conn, topic);
        assert!(!conn.has_topic(&topic));
        assert!(
            !network.replication.conn_has_scope(conn.mux(), "bucket:ab"),
            "a closed connection gets no late scope"
        );

        close_within(&network).await;
    }

    /// The scan of an explicit peer's topics: a lookup that does not end holds up no other
    /// topic, a lookup that ends after the wait counts at the next try with no second lookup,
    /// a lookup that keeps failing stops after the last try, and the scan drops a lookup that
    /// is still running when it ends.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_lookup_holds_up_no_other_topic_and_none_runs_twice() {
        let peer = [9u8; 32];
        let (stalled, slow, failing, quick) = ([1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32]);
        let mut started: HashMap<[u8; 32], usize> = HashMap::new();
        let mut found: Vec<([u8; 32], Duration)> = Vec::new();
        let held_by_lookups = Arc::new(());
        let begin = tokio::time::Instant::now();
        let scan = scan_lookups(
            vec![stalled, slow, failing, quick],
            LOOKUP_WAIT,
            EXPLICIT_LOOKUP_RETRIES,
            || true,
            |topic| -> Lookup {
                *started.entry(topic).or_default() += 1;
                let held = held_by_lookups.clone();
                Box::pin(async move {
                    let _held = held;
                    if topic == stalled {
                        std::future::pending::<()>().await;
                    }
                    if topic == slow {
                        tokio::time::sleep(LOOKUP_WAIT * 2).await;
                    }
                    (topic != failing).then(|| HashSet::from([peer]))
                })
            },
            |topic, announcers| {
                if announcers.contains(&peer) {
                    found.push((topic, begin.elapsed()));
                }
            },
        );
        tokio::time::timeout(Duration::from_secs(600), scan)
            .await
            .expect("the scan ends");

        assert_eq!(
            Arc::strong_count(&held_by_lookups),
            1,
            "the scan drops the lookup that did not end"
        );
        let topics: Vec<[u8; 32]> = found.iter().map(|(topic, _)| *topic).collect();
        assert_eq!(
            topics,
            vec![quick, slow],
            "the quick lookup counts at the first try, the slow one at the next"
        );
        assert!(
            found[0].1 < LOOKUP_WAIT * 3,
            "the stalled and the slow lookups held up the quick one for one wait each, not more"
        );
        assert_eq!(
            started.get(&stalled),
            Some(&1),
            "a running lookup is not started again"
        );
        assert_eq!(started.get(&slow), Some(&1));
        assert_eq!(
            started.get(&failing),
            Some(&3),
            "a failing lookup gets the first try and two more"
        );
        assert_eq!(started.get(&quick), Some(&1));
    }

    #[tokio::test]
    async fn a_watch_link_joins_its_channel_swarm_and_follows_it_only_when_private() {
        use crate::node::Node;
        let source = hex(&[17; 32]);
        let blob = hex(&[34; 32]);
        let uri = format!(
            "peartube://watch/{blob}:0:1:0:1?id=imdb%3Att0816692&title=Watch&source={source}&kind=channel"
        );
        for private_routing in [false, true] {
            let storage = tempfile::tempdir().unwrap();
            let node = crate::node::core::create_node(serde_json::json!({
                "storage": storage.path(), "bootstrap": ["127.0.0.1:9"],
                "privateRouting": private_routing, "worklet": true,
                "streamHost": "127.0.0.1", "streamPort": 0,
            }))
            .await
            .unwrap();
            let followed = node.list_sources().await;
            node.open_uri(&uri, false).await.unwrap();
            let network = node.net();
            assert_eq!(
                lock(&network.overlay_topics)
                    .get(&format!("source-swarm:{source}"))
                    .copied(),
                Some([17; 32]),
                "both public and private watch links join the channel's ephemeral swarm",
            );
            let sources = node.list_sources().await;
            assert_eq!(
                sources, followed,
                "neither public nor private watch links permanently follow the channel"
            );
            node.close().await.unwrap();
        }
    }

    #[test]
    fn route_rates_are_independent_and_survive_fast_status_polls() {
        let mut traffic = [Bucket::default(); 3];
        for (bucket, (rx, tx)) in traffic
            .iter_mut()
            .zip([(0, 0), (10_000, 2_000), (500, 100)])
        {
            bucket.sample(rx, tx, 1000);
        }
        assert_eq!(traffic[0].route(0, 0, 0).down_bps, number(0.0));
        assert_eq!(
            traffic[1].route(1, 10_000, 2_000).down_bps,
            number(10_000.0)
        );
        assert_eq!(traffic[2].route(1, 500, 100).up_bps, number(100.0));
        traffic[1].sample(10_100, 2_010, 50);
        assert_eq!(traffic[1].down_bps, 10_000.0);
        traffic[1].sample(10_500, 2_100, 500);
        assert_eq!(traffic[1].down_bps, 1000.0);
        assert_eq!(traffic[1].up_bps, 200.0);
        assert_eq!(traffic[0].down_bps, 0.0);
    }

    #[tokio::test]
    async fn open_does_not_wait_for_an_unreachable_bootstrap() {
        let storage = tempfile::tempdir().unwrap();
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let network = tokio::time::timeout(
            Duration::from_secs(1),
            Network::open(
                Corestore::open(storage.path()).unwrap(),
                vec![blackhole.local_addr().unwrap().to_string()],
                None,
                0,
                None,
                None,
                false,
                false,
                Arc::new(AtomicBool::new(false)),
            ),
        )
        .await
        .expect("local startup must not wait for the bootstrap's network timeout")
        .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), network.dht.bootstrapped())
                .await
                .is_err(),
        );
        assert_eq!(
            network.dht.dht().firewalled().await.unwrap(),
            peeroxide_dht::hyperdht_messages::FIREWALL_UNKNOWN,
            "public reachability must be probed, not assumed open",
        );
        network.close().await;
    }

    #[tokio::test]
    async fn hostname_bootstraps_choose_the_same_bind_as_their_ipv4_address() {
        let named = resolve_bind_bootstrap(vec![
            "localhost:49737".to_owned(),
            "127.0.0.2@bootstrap.invalid:49738".to_owned(),
        ])
        .await;
        assert_eq!(named, ["127.0.0.1:49737", "127.0.0.2:49738"]);
        assert!(is_loopback(&named));
        assert!(!is_loopback(&["127.example:49737".to_owned()]));
        assert!(!is_loopback(&["10.0.0.1:49737".to_owned()]));
    }

    /// The app sends no bootstrap (the normal case): an empty list must reach the public DHT.
    #[test]
    fn empty_bootstrap_means_the_public_network() {
        let public: Vec<String> = peeroxide_dht::hyperdht::DEFAULT_BOOTSTRAP
            .iter()
            .map(|node| (*node).to_owned())
            .collect();
        assert_eq!(resolve_bootstrap(Vec::new()), public);
        assert_eq!(bootstrap_list(None), Vec::<String>::new());
        assert_eq!(
            resolve_bootstrap(bootstrap_list(Some(&serde_json::json!([])))),
            public
        );
        assert_eq!(
            resolve_bootstrap(bootstrap_list(Some(&serde_json::json!(null)))),
            public
        );
    }

    #[test]
    fn an_explicit_bootstrap_is_kept() {
        let given = vec!["127.0.0.1:9".to_owned()];
        assert_eq!(resolve_bootstrap(given.clone()), given);
        assert_eq!(
            resolve_bootstrap(bootstrap_list(Some(&serde_json::json!([
                { "host": "127.0.0.1", "port": 9 }
            ])))),
            given
        );
    }

    /// Late connections arriving after `closing` is set must be closed immediately
    /// without wiring replication or registering into `connections`.
    #[tokio::test]
    async fn wire_drops_connections_when_closing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::open(dir.path()).expect("open corestore");
        let closing = Arc::new(AtomicBool::new(false));
        let network = Network::open(
            store,
            vec!["127.0.0.1:9".to_owned()],
            Some("127.0.0.1".to_owned()),
            0,
            None,
            None,
            false,
            false,
            closing.clone(),
        )
        .await
        .expect("open network");
        closing.store(true, Ordering::Release);

        let closed = Arc::new(AtomicBool::new(false));
        let closed_cb = Arc::clone(&closed);
        let ((ar, aw), (_br, _bw)) = protomux::memory::duplex(16);
        let mux = Mux::new(ar, aw, StreamInfo::default());
        let handle = network.wire(
            mux,
            [7u8; 32],
            true,
            false,
            Box::new(move || closed_cb.store(true, Ordering::Release)),
            Vec::new(),
            None,
            Vec::new(),
        );
        assert!(closed.load(Ordering::Acquire), "close callback must fire");
        assert!(handle.destroyed(), "returned handle must already be closed");
        assert!(
            network.connections().is_empty(),
            "closing network must not register late connections"
        );
        network.close().await;
    }

    /// `peer.stream.destroy()`: a stall guard's reset of a public swarm connection, whose
    /// transport close does nothing, still ends the connection: its mux and the replication
    /// channels on it close, the peer sees the stream end, and the disconnect listeners run.
    #[tokio::test]
    async fn reset_connection_destroys_a_public_swarm_connection() {
        let (network, _storage, _blackhole) = open_blackholed().await;
        let peer = [57u8; 32];
        let gone = Arc::new(tokio::sync::Notify::new());
        let unlisten = network.on_disconnect(Arc::new({
            let gone = gone.clone();
            move |left| {
                if left == peer {
                    gone.notify_one();
                }
            }
        }));
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let mux = Mux::new(
            ar,
            aw,
            StreamInfo {
                is_initiator: true,
                ..StreamInfo::default()
            },
        );
        let remote = Mux::new(br, bw, StreamInfo::default());
        // As `accept` wires a public swarm connection: no transport close of its own.
        let conn = network.wire(
            mux,
            peer,
            false,
            false,
            Box::new(|| {}),
            Vec::new(),
            None,
            Vec::new(),
        );

        network.reset_connection(Arc::as_ptr(&conn.0) as u64);

        tokio::time::timeout(Duration::from_secs(10), conn.mux().closed())
            .await
            .expect("the reset destroys the connection's mux");
        tokio::time::timeout(Duration::from_secs(10), remote.closed())
            .await
            .expect("the peer sees the connection end");
        tokio::time::timeout(Duration::from_secs(10), gone.notified())
            .await
            .expect("the disconnect listeners run");
        unlisten();
        close_within(&network).await;
    }
}
