//! `src/search.js`: global search (`peartube/search/v2`). Ask relays this node does not follow
//! for media they hold, on the connections the swarm already makes (`control_channel`), and
//! answer such asks when this node is a relay that opted in (the `globalSearch` setting). A hit
//! is a watch link without `source=`, for a file the answering relay holds whole and has checked
//! is media, so the searcher reads it from that relay on the same connection.
//!
//! Relays announce one topic; a searcher looks it up only while it searches, and closes what it
//! dialed for search a minute after its last search.

mod query;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, OnceCell, mpsc, oneshot, watch};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::control_channel::{
    Control, ControlHandlers, RequestHandler, ServeHandle, Spec, open_channel, serve_channel,
};
use crate::control_protocol::Body;
use crate::node::api::Announce;
use crate::node::network::ConnectionHandle;
use crate::private_overlay::diversity_bucket_for_address;
use crate::protocol::{describe_entry, format_watch_uri};
use crate::traffic::Connection as _;
use crate::wire::peartube::{SearchHit, SearchHits, SearchQuery};

use query::{MAX_URI, Row, check_hit, holders_in, valid_id, watch_entry};
pub use query::{fold, matches_words, rank_title, words};

/// `SEARCH_TOPIC`: `hash('peartube/search/v2/0')`.
pub static SEARCH_TOPIC: LazyLock<[u8; 32]> =
    LazyLock::new(|| hypercore::crypto::hash(&[b"peartube/search/v2/0"]));

static SEARCH: Spec = Spec {
    protocol: &crate::control_protocol::SEARCH,
    label: "Relay",
    refused: "This peer does not answer searches",
    duplicate: "A search channel is already open with this peer",
    timed_out: "Timed out opening the search channel",
};

const MAX_HITS: usize = 20;
/// Peers already connected that one search asks.
const ASK_CONNECTED: usize = 16;
/// Relays from the topic that one search asks, and of those at most this many per /24.
const ASK_TOPIC: usize = 4;
const PER_BUCKET: usize = 2;
/// A search returns as soon as every ask answered, and no later than this; later answers
/// come with the next call.
const COLLECT: Duration = Duration::from_millis(2000);
const ASK_TIMEOUT: Duration = Duration::from_secs(3);
/// After the last search the lookup ends and search-only connections close.
const IDLE: Duration = Duration::from_secs(60);
const KEEP_RUNS: usize = 8;
/// The same search asked again after this asks every relay again, so newer files show up.
const FRESH: Duration = Duration::from_secs(10);
const REFRESH_COOLDOWN: Duration = Duration::from_millis(2500);
const REFUSED_TTL: Duration = Duration::from_secs(10);
const MAX_REFUSED: usize = 256;
/// A relay rebuilds its list of offered files at most this often.
const LIST_EVERY: Duration = Duration::from_secs(15);
const SERVE_CHANNELS: usize = 64;
const WINDOW: Duration = Duration::from_secs(10);
const PER_CHANNEL: usize = 4;
const PER_NODE: usize = 20;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

async fn wait_for_asks_inner(run: &Arc<Mutex<Run>>, inner: Option<&Inner>, wait_for_hits: bool) {
    let mut state_rx = inner.map(|i| i.state_rx.clone());
    let (mut run_rx, notify) = {
        let r = lock(run);
        (r.wake_rx.clone(), r.wake.clone())
    };
    let _ = tokio::time::timeout(COLLECT, async {
        loop {
            if let Some(i) = inner {
                if let Some(rx) = state_rx.as_mut() {
                    rx.borrow_and_update();
                }
                let state = lock(&i.state);
                if state.closed || !state.session || i.host.closing() {
                    return;
                }
            }
            run_rx.borrow_and_update();
            let notified = notify.clone().notified_owned();
            {
                let r = lock(run);
                // The first hits return at once; a slow relay's answer arrives later as an update.
                if !r.rows.is_empty() || (r.pending == 0 && r.answered > 0 && !wait_for_hits) {
                    return;
                }
            }
            match state_rx.as_mut() {
                Some(srx) => {
                    tokio::select! {
                        _ = srx.changed() => {}
                        _ = run_rx.changed() => {}
                        _ = notified => {}
                    }
                }
                None => {
                    tokio::select! {
                        _ = run_rx.changed() => {}
                        _ = notified => {}
                    }
                }
            }
        }
    })
    .await;
}

/// Waits until every ask answered or failed, and never past `COLLECT`.
#[cfg(test)]
async fn wait_for_asks(run: &Arc<Mutex<Run>>) {
    wait_for_asks_inner(run, None, false).await;
}

/// What the node gives global search.
pub trait SearchHost: Send + Sync + 'static {
    fn closing(&self) -> bool;
    fn private_routing(&self) -> bool;
    fn connections(&self) -> Vec<ConnectionHandle>;
    fn is_source_peer(&self, key_hex: &str) -> bool;
    fn public_entries(&self) -> BoxFuture<'static, Vec<Announce>>;
    /// `ctx.update()`: later answers arrived.
    fn update(&self);
    /// `joinLanTopic(id, topic)`: announce or look up the search topic on the LAN.
    fn join_lan_topic(&self, _id: &str, _topic: [u8; 32]) {}
    /// `leaveLanTopic(id)`: drop one LAN hold on the search topic.
    fn release_lan_topic(&self, _id: &str) {}
    /// `onSearchConn(conn)`: mark an unscoped inbound connection as strict search-only.
    fn on_search_conn(&self, _conn: &ConnectionHandle) {}
    /// `allowCoreOnConn(conn, blobsHex)`: explicitly admit a single offered/received search hit core.
    fn allow_core_on_conn(&self, _mux: &protomux::Mux, _blobs_hex: &str) {}
    fn swarm(&self) -> peeroxide::SwarmHandle;
}

/// `isMedia(key)` for the file at `<blobs>:<blockOffset>`.
pub type IsMedia = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The node takes a row count, with zero reserved for the default. Keep a negative or
/// fractional count below one distinct from a missing, zero or nonnumeric JSON limit.
pub(crate) fn request_limit(raw: Option<&Value>) -> usize {
    let number = match raw {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(s)) => crate::protocol::js_number(s),
        Some(Value::Array(items)) => match items.as_slice() {
            // Number([x]) parses the string form of x. "true" and "false" are not numbers.
            [item] if !item.is_boolean() => return request_limit(Some(item)),
            _ => return 0,
        },
        Some(Value::Bool(flag)) => return usize::from(*flag),
        _ => return 0,
    };
    if number == 0.0 || number.is_nan() {
        0
    } else {
        (number as usize).max(1)
    }
}

struct Offer {
    entry: Announce,
    text: String,
}

enum TopicOp {
    Sync {
        refresh: bool,
        done: Option<oneshot::Sender<()>>,
    },
}

type SharedRun = Arc<Mutex<Run>>;

struct Run {
    q: String,
    mid: Option<String>,
    /// The lookup (`State::lookup`) this run started in; `before` holds only within it.
    lookup: u64,
    /// Calls that wait on this run. While there is one, the same search joins this run.
    busy: usize,
    /// The run this one replaced: a screen may still show its rows, so a cast finds their relays,
    /// also one that answers late, until the last waiting call settles.
    before: Option<SharedRun>,
    rows: Vec<Row>,
    asked: HashSet<String>,
    buckets: HashMap<String, usize>,
    topic_asked: usize,
    topic_budget: usize,
    /// The Plays that wait on it: meanwhile it may ask `ASK_TOPIC` more relays.
    late: usize,
    /// A Play had its one more lookup.
    looked_again: bool,
    non_topic_asked: usize,
    /// Asks that reached a peer and got a search reply, even zero rows.
    answered: usize,
    /// True once at least one `search_global` call returned to the caller, so later hits trigger `update()`.
    delivered: bool,
    at: std::time::Instant,
    pending: usize,
    wake: Arc<Notify>,
    wake_tx: watch::Sender<u64>,
    wake_rx: watch::Receiver<u64>,
}

impl Run {
    /// An empty run for these words and id. It replaces `old`, which no call waits on.
    fn renew(q: String, mid: Option<String>, lookup: u64, old: Option<SharedRun>) -> SharedRun {
        let (before, delivered) = old.map_or_else(Default::default, |old| {
            let (keep, delivered) = {
                let old = lock(&old);
                (old.lookup == lookup && !old.rows.is_empty(), old.delivered)
            };
            (keep.then_some(old), delivered)
        });
        let (wake_tx, wake_rx) = watch::channel(0u64);
        Arc::new(Mutex::new(Self {
            q,
            mid,
            lookup,
            busy: 0,
            before,
            rows: Vec::new(),
            asked: HashSet::new(),
            buckets: HashMap::new(),
            topic_asked: 0,
            topic_budget: ASK_TOPIC,
            late: 0,
            looked_again: false,
            non_topic_asked: 0,
            answered: 0,
            delivered,
            at: Instant::now(),
            pending: 0,
            wake: Arc::new(Notify::new()),
            wake_tx,
            wake_rx,
        }))
    }
}

/// How a search relates to the one on screen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchMode {
    /// The user's search: relays that connect later are asked it first.
    Foreground,
    /// `background`: a prewarm, which does not replace the user's search.
    Prewarm,
    /// `cached`: only the rows in hand; no relay is asked.
    Cached,
}

/// One call's share of a run. Dropping it, also when the call is cancelled, releases the share.
struct RunShare<'a> {
    inner: &'a Inner,
    run: SharedRun,
}

impl Drop for RunShare<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.inner.state);
        let active = state.session && !state.closed;
        let mut run = lock(&self.run);
        // The relays of a cancelled call are still asked: a later hit of theirs is news too.
        run.delivered |= active;
        run.busy -= 1;
        if run.busy > 0 {
            return;
        }
        run.before = None;
        state.in_flight.retain(|held| !Arc::ptr_eq(held, &self.run));
        state.prewarm.take_if(|held| Arc::ptr_eq(held, &self.run));
    }
}

/// The search of one press of Play, which goes on after its first answer (`external::peer_play`).
pub struct PlaySearch {
    inner: Arc<Inner>,
    run: SharedRun,
    limit: usize,
    waits: bool,
}

/// The rows of a search for Play, and the search that Play can go on with.
pub type PlayRows = (Vec<Value>, Option<PlaySearch>);

impl PlaySearch {
    /// The answers so far. `None` once this is not the user's newest search or its lookup ended,
    /// also when a later search goes on with the same run.
    pub(crate) fn rows(&self) -> Option<Vec<Value>> {
        let state = lock(&self.inner.state);
        let run = lock(&self.run);
        let newest = state.current.as_ref();
        let goes_on = !self.inner.host.closing()
            && run.lookup == state.lookup
            && newest.is_some_and(|newest| Arc::ptr_eq(newest, &self.run));
        goes_on.then(|| self.inner.rows(&run, self.limit))
    }

    /// Asks the connected relays that the run has not asked, and lets the run ask more of them
    /// until this drops.
    pub(crate) fn ask_more(&mut self) {
        if std::mem::replace(&mut self.waits, true) {
            return;
        }
        lock(&self.run).late += 1;
        let topic_conns = self
            .inner
            .eligible_topic_conns(&mut lock(&self.inner.state), Instant::now());
        self.inner.ask_current_peers(&self.run, &topic_conns);
    }

    /// Looks for new relays, once for each run.
    pub(crate) fn look_again(&self) {
        let looked = std::mem::replace(&mut lock(&self.run).looked_again, true);
        if !looked {
            self.inner.look_again();
        }
    }
}

impl Drop for PlaySearch {
    fn drop(&mut self) {
        if self.waits {
            lock(&self.run).late -= 1;
        }
    }
}

struct PreparedRun {
    run: SharedRun,
    join: bool,
    refresh: bool,
    topic_conns: Vec<ConnectionHandle>,
    topic_rx: Option<oneshot::Receiver<()>>,
}

#[derive(Default)]
struct State {
    closed: bool,
    serving: Option<IsMedia>,
    session: bool,
    announcing: bool,
    lan_serving: bool,
    lan_asking: bool,
    last_refresh: Option<Instant>,
    idle: Option<tokio::task::JoinHandle<()>>,
    /// Counts the lookups that ended.
    lookup: u64,
    /// The user's newest search, asked of connections that open while the lookup lasts.
    current: Option<SharedRun>,
    /// A prewarm still collecting, asked of them after `current`.
    prewarm: Option<SharedRun>,
    /// The newest searches by key, newest last.
    runs: Vec<(String, SharedRun)>,
    /// The runs a call still waits on, also when pushed out of `runs`.
    in_flight: Vec<SharedRun>,
    controls: HashMap<u64, Arc<OnceCell<Result<Control, String>>>>,
    served: Vec<(u64, Control)>,
    peer_hits: Vec<([u8; 32], VecDeque<Instant>)>,
    anon_hits: VecDeque<Instant>,
    unpairs: HashMap<u64, ServeHandle>,
    refused_conns: HashMap<u64, Instant>,
    node_hits: VecDeque<Instant>,
    list: Option<(Instant, Arc<Vec<Offer>>)>,
}

impl State {
    /// The run for these words and id: one a call waits on, the search on screen, or a kept one.
    fn find_run(&self, q: &str, mid: Option<&str>) -> Option<&SharedRun> {
        self.in_flight
            .iter()
            .chain(&self.current)
            .chain(&self.prewarm)
            .chain(self.runs.iter().map(|(_, run)| run))
            .find(|run| {
                let run = lock(run);
                run.q == q && run.mid.as_deref() == mid
            })
    }

    /// Every run still held, each once, newest last.
    fn held_runs(&self) -> Vec<&SharedRun> {
        let mut held: Vec<&SharedRun> = Vec::new();
        for run in self
            .runs
            .iter()
            .map(|(_, run)| run)
            .chain(&self.in_flight)
            .chain(&self.current)
            .chain(&self.prewarm)
        {
            if !held.iter().any(|seen| Arc::ptr_eq(seen, run)) {
                held.push(run);
            }
        }
        held
    }
}

struct Inner {
    host: Arc<dyn SearchHost>,
    idle_duration: Duration,
    refresh_cooldown: Duration,
    refused_ttl: Duration,
    /// `includeSynthetic`: keep hits a relay marked as fixture media (test harnesses only).
    include_synthetic: AtomicBool,
    state: Mutex<State>,
    topic_tx: mpsc::UnboundedSender<TopicOp>,
    state_tx: watch::Sender<u64>,
    state_rx: watch::Receiver<u64>,
    weak: Weak<Inner>,
    /// Counts the lookups of the search topic.
    #[cfg(test)]
    lookups: std::sync::atomic::AtomicUsize,
}

/// `createGlobalSearch(...)`.
#[derive(Clone)]
pub struct GlobalSearch {
    inner: Arc<Inner>,
}

fn over_limit(stamps: &mut VecDeque<Instant>, max: usize, now: Instant) -> bool {
    while stamps
        .front()
        .is_some_and(|at| now.duration_since(*at) > WINDOW)
    {
        stamps.pop_front();
    }
    if stamps.len() >= max {
        return true;
    }
    stamps.push_back(now);
    false
}

fn hex_key(conn: &ConnectionHandle) -> String {
    conn.remote_public_key()
}

fn prune_refused(refused: &mut HashMap<u64, Instant>, now: Instant) {
    refused.retain(|_, until| *until > now);
}

fn mark_refused(
    refused: &mut HashMap<u64, Instant>,
    conn_id: u64,
    now: Instant,
    refused_ttl: Duration,
) {
    prune_refused(refused, now);
    if refused.len() >= MAX_REFUSED
        && !refused.contains_key(&conn_id)
        && let Some(oldest_id) = refused
            .iter()
            .min_by_key(|(_, until)| *until)
            .map(|(id, _)| *id)
    {
        refused.remove(&oldest_id);
    }
    refused.insert(conn_id, now + refused_ttl);
}

fn is_refused(refused: &HashMap<u64, Instant>, conn_id: u64, now: Instant) -> bool {
    refused.get(&conn_id).is_some_and(|until| *until > now)
}

fn desired_topic_flags(inner: &Inner) -> (bool, bool) {
    let state = lock(&inner.state);
    if state.closed || inner.host.private_routing() || inner.host.closing() {
        (false, false)
    } else {
        (state.announcing, state.session)
    }
}

async fn topic_worker(weak: Weak<Inner>, mut rx: mpsc::UnboundedReceiver<TopicOp>) {
    let (mut cur_server, mut cur_client) = (false, false);
    while let Some(TopicOp::Sync { mut refresh, done }) = rx.recv().await {
        let Some(inner) = weak.upgrade() else {
            break;
        };
        let swarm = inner.host.swarm();
        loop {
            let (want_server, want_client) = desired_topic_flags(&inner);
            if !want_server && !want_client {
                if cur_server || cur_client {
                    let _ = swarm.leave(*SEARCH_TOPIC).await;
                    cur_server = false;
                    cur_client = false;
                }
            } else if (refresh && (cur_server || cur_client))
                || (cur_server && !want_server)
                || (cur_client && !want_client)
            {
                if cur_server || cur_client {
                    let _ = swarm.leave(*SEARCH_TOPIC).await;
                    cur_server = false;
                    cur_client = false;
                }
                let (next_server, next_client) = desired_topic_flags(&inner);
                #[cfg(test)]
                inner
                    .lookups
                    .fetch_add(next_client.into(), Ordering::AcqRel);
                if next_server || next_client {
                    let mut opts = peeroxide::JoinOpts::default();
                    opts.server = next_server;
                    opts.client = next_client;
                    let _ = swarm.join(*SEARCH_TOPIC, opts).await;
                    cur_server = next_server;
                    cur_client = next_client;
                }
            } else if (want_server, want_client) != (cur_server, cur_client) {
                let mut opts = peeroxide::JoinOpts::default();
                opts.server = want_server;
                opts.client = want_client;
                #[cfg(test)]
                inner
                    .lookups
                    .fetch_add(want_client.into(), Ordering::AcqRel);
                let _ = swarm.join(*SEARCH_TOPIC, opts).await;
                cur_server = want_server;
                cur_client = want_client;
            }
            refresh = false;
            if desired_topic_flags(&inner) == (cur_server, cur_client) {
                break;
            }
        }
        if let Some(tx) = done {
            let _ = tx.send(());
        }
    }
}

impl GlobalSearch {
    pub fn new(host: Arc<dyn SearchHost>) -> Self {
        Self::new_with_options(host, IDLE, REFRESH_COOLDOWN, REFUSED_TTL)
    }

    fn new_with_options(
        host: Arc<dyn SearchHost>,
        idle_duration: Duration,
        refresh_cooldown: Duration,
        refused_ttl: Duration,
    ) -> Self {
        let (topic_tx, topic_rx) = mpsc::unbounded_channel();
        let (state_tx, state_rx) = watch::channel(0u64);
        let inner = Arc::new_cyclic(|weak| Inner {
            host,
            idle_duration,
            refresh_cooldown,
            refused_ttl,
            include_synthetic: AtomicBool::new(false),
            state: Mutex::new(State::default()),
            topic_tx,
            state_tx,
            state_rx,
            weak: weak.clone(),
            #[cfg(test)]
            lookups: std::sync::atomic::AtomicUsize::new(0),
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(topic_worker(Arc::downgrade(&inner), topic_rx));
        }
        Self { inner }
    }

    /// The node's `includeSynthetic` option: `search_global` keeps hits whose link carries
    /// `synthetic=1` (fixture media) only when set.
    pub fn include_synthetic(self, include: bool) -> Self {
        self.inner
            .include_synthetic
            .store(include, Ordering::Release);
        self
    }

    /// `holdersOf(file)`: the relays that answered a hit for the file at `<blobs>:<blockOffset>`
    /// in the searches kept, the ones this node is connected to first, then the newest, at most
    /// four. A cast link names them, so the TV can ask them for it. A renewed search keeps the
    /// old relays until its last waiting call settles, the lookup ends or `IDLE` passes.
    pub fn holders_of(&self, file: &str) -> Vec<String> {
        let live: HashSet<String> = self
            .inner
            .host
            .connections()
            .iter()
            .filter(|conn| !conn.destroyed())
            .map(hex_key)
            .collect();
        let state = lock(&self.inner.state);
        let runs = state.held_runs();
        let held: Vec<MutexGuard<'_, Run>> = runs.iter().map(|run| lock(run)).collect();
        // A replaced run is in no slot and no call waits on it, so it is not locked above.
        let before: Vec<MutexGuard<'_, Run>> = held
            .iter()
            .filter(|run| run.lookup == state.lookup && run.at.elapsed() < self.inner.idle_duration)
            .filter_map(|run| run.before.as_ref())
            .map(|run| lock(run))
            .collect();
        let rows = before.iter().chain(&held).map(|run| run.rows.as_slice());
        holders_in(rows, file, &live)
    }

    /// `askFile(conn, { id, title })`: asks the peer on `conn` for one file by its id and title.
    /// A relay lets the asker read the core of each file it answers with on that connection, even
    /// on one it keeps to search; the answer itself is not used. The error is the relay's or the
    /// channel's message (`busy`, `off`, `This peer does not answer searches`, ...).
    pub async fn ask_file(
        &self,
        conn: &ConnectionHandle,
        id: &str,
        title: &str,
    ) -> Result<(), String> {
        let inner = &self.inner;
        let mid = valid_id(Some(id)).unwrap_or_default();
        let q = words(title).join(" ");
        let closed = lock(&inner.state).closed;
        if closed || inner.host.private_routing() || (q.is_empty() && mid.is_empty()) {
            return Ok(());
        }
        let control = inner.control(conn).await?;
        let query = SearchQuery {
            q,
            mid,
            limit: MAX_HITS as u64,
        };
        control
            .call(0, query.into(), ASK_TIMEOUT)
            .await
            .map(drop)
            .map_err(|error| error.message)
    }

    /// The node's connection listener: pair the protocol while answering, and ask a connection
    /// the search lookup dialed (or a LAN peer that connected during a search) for the user's
    /// search, then for a prewarm still collecting.
    pub fn connected(&self, conn: ConnectionHandle) {
        self.inner.pair(&conn);
        let (current, prewarm, from_topic) = {
            let mut state = lock(&self.inner.state);
            let now = Instant::now();
            prune_refused(&mut state.refused_conns, now);
            let from_topic = conn.has_topic(&SEARCH_TOPIC);
            if state.closed
                || !state.session
                || (!from_topic && !conn.is_lan())
                || is_refused(&state.refused_conns, conn.id(), now)
            {
                return;
            }
            (state.current.clone(), state.prewarm.clone(), from_topic)
        };
        match (current, prewarm) {
            (Some(first), Some(next)) if !Arc::ptr_eq(&first, &next) => {
                // One task polls both, the user's search first, so it is also first on the wire.
                let inner = self.inner.clone();
                let first = PendingAskGuard::new(first);
                let next = PendingAskGuard::new(next);
                tokio::spawn(async move {
                    tokio::join!(
                        biased;
                        inner.ask(first, conn.clone(), from_topic),
                        inner.ask(next, conn, from_topic),
                    );
                });
            }
            (Some(run), _) | (None, Some(run)) => self.inner.spawn_ask(run, conn, from_topic),
            (None, None) => {}
        }
    }

    /// Answering on or off (`serve`). `is_media(key)` says whether the file at
    /// `<blobs>:<blockOffset>` is media.
    pub fn serve(&self, is_media: Option<IsMedia>) {
        let inner = &self.inner;
        let mut state = lock(&inner.state);
        if state.closed {
            return;
        }
        if let Some(is_media) = is_media.filter(|_| !inner.host.private_routing()) {
            state.serving = Some(is_media);
            state.list = None;
            let need_sync = !state.announcing || !state.lan_serving;
            state.announcing = true;
            if need_sync {
                let _ = inner.sync_lan_and_queue(&mut state, false, false);
            }
            drop(state);
            for conn in inner.host.connections() {
                inner.pair(&conn);
            }
            return;
        }
        state.serving = None;
        state.list = None;
        let unpairs = std::mem::take(&mut state.unpairs);
        let served = std::mem::take(&mut state.served);
        state.peer_hits.clear();
        state.anon_hits.clear();
        let was = std::mem::replace(&mut state.announcing, false);
        if was || state.lan_serving {
            let _ = inner.sync_lan_and_queue(&mut state, false, false);
        }
        drop(state);
        drop(unpairs);
        for (_, control) in served {
            control.close();
        }
    }

    /// The user's search: `search_with_mode` in the foreground.
    pub async fn search_global(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.search_with_mode(query, id, limit, SearchMode::Foreground)
            .await
    }

    /// `searchGlobal({ query, id, limit, background, cached })`: rows after the asks answer, at
    /// most `COLLECT` later. Asked again within `FRESH` it returns the answers that arrived
    /// since; after that, or after an empty answer, it is a new search, so a file published or
    /// removed since is seen. Calls for the same words and id share one run while one waits.
    pub async fn search_with_mode(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
        mode: SearchMode,
    ) -> Result<Vec<Value>, String> {
        let (rows, _) = self.search_run(query, id, limit, mode).await?;
        Ok(rows)
    }

    /// `search_global` for one press of Play, with the search it ran.
    pub async fn search_for_play(
        &self,
        query: &str,
        id: &str,
        limit: usize,
    ) -> Result<PlayRows, String> {
        let id = json!(id);
        let (rows, run) = self
            .search_run(query, Some(&id), limit, SearchMode::Foreground)
            .await?;
        let search = run.map(|run| PlaySearch {
            inner: self.inner.clone(),
            run,
            limit,
            waits: false,
        });
        Ok((rows, search))
    }

    /// The rows and the run they came from: none for cached rows or once the lookup ended.
    async fn search_run(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
        mode: SearchMode,
    ) -> Result<(Vec<Value>, Option<SharedRun>), String> {
        let inner = &self.inner;
        if lock(&inner.state).closed || inner.host.closing() {
            return Err("Node is closing".to_owned());
        }
        if inner.host.private_routing() {
            return Err("Global search is off while traffic is routed privately".to_owned());
        }
        let ws = words(query);
        let mid = valid_id(id.and_then(Value::as_str));
        if ws.is_empty() && mid.is_none() {
            return Err("Type at least 2 letters".to_owned());
        }
        let q = ws.join(" ");
        let limit = if limit == 0 {
            MAX_HITS
        } else {
            limit.min(MAX_HITS * ASK_TOPIC)
        };
        if mode == SearchMode::Cached {
            return Ok((inner.cached_rows(&q, mid.as_deref(), limit), None));
        }
        let PreparedRun {
            run,
            join,
            refresh,
            topic_conns,
            topic_rx,
        } = inner.prepare_run(q, mid, mode)?;
        let _share = RunShare {
            inner,
            run: run.clone(),
        };
        if let Some(rx) = topic_rx {
            let _ = rx.await;
        }
        if !inner.check_search_active()? {
            return Ok((Vec::new(), None));
        }
        inner.ask_current_peers(&run, &topic_conns);
        let wait_for_hits = join || refresh;
        // Rows in hand return at once; with none, a call that joined this run also waits for the
        // relays still asked.
        let should_wait = {
            let r = lock(&run);
            r.rows.is_empty() && (wait_for_hits || r.pending > 0 || r.answered == 0)
        };
        if should_wait {
            wait_for_asks_inner(&run, Some(inner), wait_for_hits).await;
        }
        if !inner.check_search_active()? {
            return Ok((Vec::new(), None));
        }
        if !wait_for_hits && lock(&run).rows.is_empty() && !inner.fallback_refresh(&run).await? {
            return Ok((Vec::new(), None));
        }
        lock(&inner.state)
            .prewarm
            .take_if(|held| Arc::ptr_eq(held, &run));
        let rows = {
            let mut run = lock(&run);
            run.delivered = true;
            inner.rows(&run, limit)
        };
        Ok((rows, Some(run)))
    }

    /// Ends the lookup and its connections when the node suspends.
    pub fn suspend(&self) {
        self.inner.end_search();
    }

    pub fn close(&self) {
        let inner = &self.inner;
        let (unpairs, served, runs_to_wake) = {
            let mut state = lock(&inner.state);
            state.closed = true;
            if let Some(idle) = state.idle.take() {
                idle.abort();
            }
            state.serving = None;
            state.list = None;
            state.announcing = false;
            state.session = false;
            state.last_refresh = None;
            let runs_to_wake: Vec<SharedRun> = state.held_runs().into_iter().cloned().collect();
            state.current = None;
            state.prewarm = None;
            state.runs.clear();
            state.in_flight.clear();
            let unpairs = std::mem::take(&mut state.unpairs);
            let served = std::mem::take(&mut state.served);
            state.peer_hits.clear();
            state.anon_hits.clear();
            state.controls.clear();
            state.refused_conns.clear();
            let _ = inner.sync_lan_and_queue(&mut state, false, false);
            (unpairs, served, runs_to_wake)
        };
        inner.state_tx.send_modify(|n| *n = n.wrapping_add(1));
        for run in runs_to_wake {
            let r = lock(&run);
            r.wake_tx.send_modify(|n| *n = n.wrapping_add(1));
            r.wake.notify_waiters();
        }
        drop(unpairs);
        for (_, control) in served {
            control.close();
        }
        inner.close_topic_only_conns();
    }
}

fn rows(run: &Run, limit: usize, include_synthetic: bool) -> Vec<Value> {
    let mut out: Vec<&Row> = run.rows.iter().collect();
    out.sort_by(|a, b| {
        b.exact
            .cmp(&a.exact)
            .then(b.rank.cmp(&a.rank))
            .then(b.relays.len().cmp(&a.relays.len()))
            .then(a.entry.title.cmp(&b.entry.title))
    });
    out.into_iter()
        .take(limit)
        // A relay that lists fixture media marks those links; only a node that opts in keeps them.
        .filter(|row| include_synthetic || !row.entry.synthetic)
        .map(|row| {
            let info = describe_entry(&row.entry.id, &row.entry.title);
            json!({
                "key": row.key,
                "id": row.entry.id,
                "title": row.entry.title,
                "size": row.size,
                "sha256": row.entry.sha256,
                "relays": row.relays.len(),
                "season": info.season,
                "episode": info.episode,
                "seriesKey": info.series_key,
                "baseTitle": info.base_title,
                "year": info.year,
                "magnetUrl": format_watch_uri(&row.entry, "", ""),
            })
        })
        .collect()
}

impl Inner {
    fn rows(&self, run: &Run, limit: usize) -> Vec<Value> {
        rows(run, limit, self.include_synthetic.load(Ordering::Acquire))
    }

    /// The rows in hand for these words and id. The search on screen stays readable while it
    /// takes late answers, until the lookup ends; others while fresh.
    fn cached_rows(&self, q: &str, mid: Option<&str>, limit: usize) -> Vec<Value> {
        let state = lock(&self.state);
        let Some(run) = state.find_run(q, mid) else {
            return Vec::new();
        };
        let on_screen = state
            .current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, run));
        let run = lock(run);
        if on_screen || run.at.elapsed() <= FRESH {
            self.rows(&run, limit)
        } else {
            Vec::new()
        }
    }

    fn answer_handler(&self) -> RequestHandler {
        let weak = self.weak.clone();
        Arc::new(move |_, message, control| {
            let weak = weak.clone();
            Box::pin(async move {
                let Some(inner) = weak.upgrade() else {
                    return Err("off".to_owned());
                };
                let Body::SearchQuery(query) = message else {
                    return Err("unknown request".into());
                };
                inner.answer(query, control).await.map(Into::into)
            })
        })
    }

    async fn offered(&self) -> Arc<Vec<Offer>> {
        let (fresh, is_media) = {
            let state = lock(&self.state);
            let fresh = state
                .list
                .as_ref()
                .filter(|(at, _)| at.elapsed() <= LIST_EVERY)
                .map(|(_, list)| list.clone());
            (fresh, state.serving.clone())
        };
        if let Some(list) = fresh {
            return list;
        }
        let Some(is_media) = is_media else {
            return Arc::new(Vec::new());
        };
        let list: Vec<Offer> = self
            .host
            .public_entries()
            .await
            .into_iter()
            .filter(|e| is_media(&format!("{}:{}", e.blobs, e.blob.block_offset)))
            .map(|e| Offer {
                text: fold(&format!("{} {}", e.title, e.id)),
                entry: e,
            })
            .collect();
        let list = Arc::new(list);
        lock(&self.state).list = Some((Instant::now(), list.clone()));
        list
    }

    async fn answer(&self, query: SearchQuery, control: Control) -> Result<SearchHits, String> {
        {
            let mut state = lock(&self.state);
            if state.serving.is_none() || state.closed || self.host.private_routing() {
                return Err("off".to_owned());
            }
            let now = Instant::now();
            let id = control.id();
            if let Some(pos) = state.served.iter().position(|(held, _)| *held == id) {
                let rec = state.served.remove(pos);
                state.served.push(rec);
            }
            let busy = match control.mux().stream_info().remote_public_key {
                Some(peer) => {
                    if let Some((_, stamps)) = state.peer_hits.iter_mut().find(|(k, _)| *k == peer)
                    {
                        over_limit(stamps, PER_CHANNEL, now)
                    } else {
                        if state.peer_hits.len() >= 256 {
                            state.peer_hits.remove(0);
                        }
                        let mut stamps = VecDeque::new();
                        let over = over_limit(&mut stamps, PER_CHANNEL, now);
                        state.peer_hits.push((peer, stamps));
                        over
                    }
                }
                None => over_limit(&mut state.anon_hits, PER_CHANNEL, now),
            };
            if busy || over_limit(&mut state.node_hits, PER_NODE, now) {
                return Err("busy".to_owned());
            }
        }
        let ws = words(&query.q);
        let mid = valid_id(Some(&query.mid));
        if ws.is_empty() && mid.is_none() {
            return Err("bad query".to_owned());
        }
        let limit = if query.limit == 0 {
            MAX_HITS
        } else {
            (query.limit as usize).min(MAX_HITS)
        };
        let offered = self.offered().await;
        // Rank every match before the limit cuts, so it cuts noise, never the title asked for.
        let mut found: Vec<(i64, &Offer)> = offered
            .iter()
            .filter(|offer| {
                let id = &offer.entry.id;
                if let Some(mid) = &mid
                    && id != mid
                    && !id.starts_with(&format!("{mid}:"))
                {
                    return false;
                }
                ws.is_empty() || matches_words(&offer.text, &ws)
            })
            .map(|offer| (rank_title(&offer.entry.title, &ws), offer))
            .collect();
        found.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut hits = Vec::new();
        for (_, offer) in found {
            let uri = format_watch_uri(&watch_entry(&offer.entry), "", "");
            if uri.len() <= MAX_URI {
                self.host
                    .allow_core_on_conn(control.mux(), &offer.entry.blobs);
                hits.push(SearchHit { uri });
            }
            if hits.len() >= limit {
                break;
            }
        }
        Ok(SearchHits { hits })
    }

    fn sync_lan_and_queue(
        &self,
        state: &mut State,
        refresh: bool,
        wait: bool,
    ) -> Option<oneshot::Receiver<()>> {
        let private = self.host.private_routing();
        let want_serve = state.announcing && !state.closed && !private;
        let want_ask = state.session && !state.closed && !private;
        if want_serve != state.lan_serving {
            state.lan_serving = want_serve;
            if want_serve {
                self.host.join_lan_topic("search:serve", *SEARCH_TOPIC);
            } else {
                self.host.release_lan_topic("search:serve");
            }
        }
        if want_ask != state.lan_asking {
            state.lan_asking = want_ask;
            if want_ask {
                self.host.join_lan_topic("search:ask", *SEARCH_TOPIC);
            } else {
                self.host.release_lan_topic("search:ask");
            }
        }
        let (done, rx) = if wait {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let _ = self.topic_tx.send(TopicOp::Sync { refresh, done });
        rx
    }

    fn check_search_active(&self) -> Result<bool, String> {
        let state = lock(&self.state);
        if state.closed || self.host.closing() {
            return Err("Node is closing".to_owned());
        }
        Ok(state.session)
    }

    fn eligible_topic_conns(&self, state: &mut State, now: Instant) -> Vec<ConnectionHandle> {
        prune_refused(&mut state.refused_conns, now);
        self.host
            .connections()
            .into_iter()
            .filter(|conn| {
                conn.has_topic(&SEARCH_TOPIC) && !is_refused(&state.refused_conns, conn.id(), now)
            })
            .collect()
    }

    fn ask_current_peers(&self, run: &Arc<Mutex<Run>>, topic_conns: &[ConnectionHandle]) {
        let refused_snapshot: HashSet<u64> = {
            let mut state = lock(&self.state);
            let now = Instant::now();
            prune_refused(&mut state.refused_conns, now);
            state.refused_conns.keys().copied().collect()
        };
        for conn in topic_conns {
            if !refused_snapshot.contains(&conn.id()) {
                self.spawn_ask(run.clone(), conn.clone(), true);
            }
        }
        let topic_ids: HashSet<u64> = topic_conns.iter().map(ConnectionHandle::id).collect();
        for conn in self.host.connections() {
            if !topic_ids.contains(&conn.id()) && !refused_snapshot.contains(&conn.id()) {
                self.spawn_ask(run.clone(), conn, false);
            }
        }
    }

    /// One more lookup of the search topic, which leaves the next search its own. A `TopicOp`
    /// would leave the topic first, and a relay that is still being dialed would lose it.
    fn look_again(&self) {
        #[cfg(test)]
        self.lookups.fetch_add(1, Ordering::AcqRel);
        let swarm = self.host.swarm();
        tokio::spawn(async move {
            // A lookup that takes longer goes on in the swarm.
            if let Ok(Err(error)) =
                tokio::time::timeout(ASK_TIMEOUT, swarm.refresh(*SEARCH_TOPIC)).await
            {
                eprintln!("search: looking for more relays failed: {error}");
            }
        });
    }

    async fn fallback_refresh(&self, run: &Arc<Mutex<Run>>) -> Result<bool, String> {
        let fallback_rx = {
            let mut state = lock(&self.state);
            let now = Instant::now();
            let can_refresh = !state.closed
                && state.session
                && !self.host.closing()
                && state
                    .last_refresh
                    .is_none_or(|at| now.duration_since(at) >= self.refresh_cooldown);
            if can_refresh {
                state.last_refresh = Some(now);
                self.sync_lan_and_queue(&mut state, true, true)
            } else {
                None
            }
        };
        let Some(rx) = fallback_rx else {
            return Ok(true);
        };
        lock(run).topic_budget += ASK_TOPIC;
        let _ = rx.await;
        if !self.check_search_active()? {
            return Ok(false);
        }
        if lock(run).rows.is_empty() {
            let topic_conns = {
                let mut state = lock(&self.state);
                self.eligible_topic_conns(&mut state, Instant::now())
            };
            self.ask_current_peers(run, &topic_conns);
            wait_for_asks_inner(run, Some(self), true).await;
        }
        self.check_search_active()
    }

    fn close_topic_only_conns(&self) {
        for conn in self.host.connections() {
            if !conn.is_lan() && !self.host.is_source_peer(&hex_key(&conn)) {
                conn.close_if_only_topic(&SEARCH_TOPIC);
            }
        }
    }

    fn prepare_run(
        &self,
        q: String,
        mid: Option<String>,
        mode: SearchMode,
    ) -> Result<PreparedRun, String> {
        let mut state = lock(&self.state);
        if state.closed || self.host.closing() {
            return Err("Node is closing".to_owned());
        }
        let run_key = format!("{q}\n{}", mid.as_deref().unwrap_or_default());
        let old = state.find_run(&q, mid.as_deref()).cloned();
        let same = |slot: &Option<SharedRun>| {
            slot.as_ref()
                .zip(old.as_ref())
                .is_some_and(|(slot, old)| Arc::ptr_eq(slot, old))
        };
        let foreground = mode == SearchMode::Foreground || same(&state.current);
        let background = mode == SearchMode::Prewarm || same(&state.prewarm);
        // Asked again once no call waits on it, after `FRESH` or an empty answer: a new run, which
        // asks every peer again.
        let reuse = old.as_ref().is_some_and(|run| {
            let r = lock(run);
            r.busy > 0 || (r.at.elapsed() <= FRESH && (!r.rows.is_empty() || r.pending > 0))
        });
        let run = match old {
            Some(run) if reuse => run,
            old => Run::renew(q, mid, state.lookup, old),
        };
        state.runs.retain(|(key, _)| key != &run_key);
        state.runs.push((run_key, run.clone()));
        if state.runs.len() > KEEP_RUNS {
            state.runs.remove(0);
        }
        if foreground {
            state.current = Some(run.clone());
        }
        if background {
            state.prewarm = Some(run.clone());
        }
        let joined = {
            let mut r = lock(&run);
            r.busy += 1;
            r.busy > 1
        };
        if !joined {
            state.in_flight.push(run.clone());
        }
        let now = Instant::now();
        let topic_conns = self.eligible_topic_conns(&mut state, now);
        let join = !state.session;
        let refresh = !join
            && topic_conns.len() < ASK_TOPIC
            && state
                .last_refresh
                .is_none_or(|at| now.duration_since(at) >= self.refresh_cooldown);
        if join || refresh {
            state.last_refresh = Some(now);
        }
        state.session = true;
        if let Some(idle) = state.idle.take() {
            idle.abort();
        }
        let weak = self.weak.clone();
        let idle_dur = self.idle_duration;
        state.idle = Some(tokio::spawn(async move {
            tokio::time::sleep(idle_dur).await;
            if let Some(inner) = weak.upgrade() {
                inner.end_search();
            }
        }));
        let topic_rx = if join || refresh {
            self.sync_lan_and_queue(&mut state, refresh, true)
        } else {
            None
        };
        Ok(PreparedRun {
            run,
            join,
            refresh,
            topic_conns,
            topic_rx,
        })
    }

    fn track(&self, control: Control) {
        let mut state = lock(&self.state);
        let id = control.id();
        state.served.retain(|(held, _)| *held != id);
        state.served.push((id, control));
        // The least recently used channel goes, never the connection under it.
        while state.served.len() > SERVE_CHANNELS {
            let (_, old) = state.served.remove(0);
            old.close();
        }
    }

    fn pair(&self, conn: &ConnectionHandle) {
        let mut state = lock(&self.state);
        if state.serving.is_none()
            || state.closed
            || conn.destroyed()
            || state.unpairs.contains_key(&conn.id())
        {
            return;
        }
        let conn_id = conn.id();
        let conn_for_open = conn.clone();
        let on_open = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(inner) = weak.upgrade() {
                    inner.host.on_search_conn(&conn_for_open);
                    inner.track(control.clone());
                    let cell = Arc::new(OnceCell::new_with(Some(Ok(control))));
                    let mut state = lock(&inner.state);
                    state.controls.insert(conn_id, cell);
                    state.refused_conns.remove(&conn_id);
                }
            })
        };
        let on_close = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(inner) = weak.upgrade() {
                    let mut state = lock(&inner.state);
                    let id = control.id();
                    state.served.retain(|(held, _)| *held != id);
                    state.controls.remove(&conn_id);
                }
            })
        };
        let handle = serve_channel(
            conn.mux(),
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(self.answer_handler()),
                on_event: None,
                on_open: Some(on_open),
                on_close: Some(on_close),
            },
        );
        state.unpairs.insert(conn_id, handle);
        drop(state);
        let weak = self.weak.clone();
        let mux = conn.mux().clone();
        tokio::spawn(async move {
            mux.closed().await;
            if let Some(inner) = weak.upgrade() {
                let mut state = lock(&inner.state);
                state.unpairs.remove(&conn_id);
                state.controls.remove(&conn_id);
                state.refused_conns.remove(&conn_id);
            }
        });
    }

    async fn control(&self, conn: &ConnectionHandle) -> Result<Control, String> {
        let id = conn.id();
        let cell = lock(&self.state)
            .controls
            .entry(id)
            .or_insert_with(|| Arc::new(OnceCell::new()))
            .clone();
        let handlers = ControlHandlers {
            handled: 1,
            on_request: Some(self.answer_handler()),
            on_event: None,
            on_open: None,
            on_close: {
                let weak = self.weak.clone();
                Some(Arc::new(move |control: Control| {
                    if let Some(inner) = weak.upgrade() {
                        let mut state = lock(&inner.state);
                        let cid = control.id();
                        state.served.retain(|(held, _)| *held != cid);
                        state.controls.remove(&id);
                    }
                }))
            },
        };
        let mux = conn.mux().clone();
        let control = cell
            .get_or_init(|| async move {
                let opened = open_channel(&mux, &SEARCH, handlers, ASK_TIMEOUT).await;
                if let Err(error) = &opened {
                    eprintln!("search: opening a channel failed: {error}");
                }
                opened.map_err(|error| error.message)
            })
            .await
            .clone();
        if control.is_err() {
            let mut state = lock(&self.state);
            if state
                .controls
                .get(&id)
                .is_some_and(|held| Arc::ptr_eq(held, &cell))
            {
                state.controls.remove(&id);
            }
        }
        control
    }

    fn spawn_ask(&self, run: Arc<Mutex<Run>>, conn: ConnectionHandle, from_topic: bool) {
        let _ = self.spawn_ask_handle(run, conn, from_topic);
    }

    fn spawn_ask_handle(
        &self,
        run: Arc<Mutex<Run>>,
        conn: ConnectionHandle,
        from_topic: bool,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let inner = self.weak.upgrade()?;
        let guard = PendingAskGuard::new(run);
        Some(tokio::spawn(async move {
            inner.ask(guard, conn, from_topic).await;
        }))
    }

    async fn ask(&self, guard: PendingAskGuard, conn: ConnectionHandle, from_topic: bool) {
        let run = &guard.run;
        let hex = hex_key(&conn);
        let Some((q, mid, bucket)) = claim_ask(run, &conn, &hex, from_topic) else {
            return;
        };
        let Ok(control) = self.control(&conn).await else {
            rollback_ask(run, from_topic, bucket.as_deref());
            mark_refused(
                &mut lock(&self.state).refused_conns,
                conn.id(),
                Instant::now(),
                self.refused_ttl,
            );
            return;
        };
        let query = SearchQuery {
            q,
            mid: mid.unwrap_or_default(),
            limit: MAX_HITS as u64,
        };
        let result = match control.call(0, query.into(), ASK_TIMEOUT).await {
            Ok(Body::SearchHits(result)) => result,
            Ok(_) => {
                rollback_ask(run, from_topic, bucket.as_deref());
                mark_refused(
                    &mut lock(&self.state).refused_conns,
                    conn.id(),
                    Instant::now(),
                    self.refused_ttl,
                );
                return;
            }
            Err(error) => {
                eprintln!("search: asking a relay failed: {error}");
                rollback_ask(run, from_topic, bucket.as_deref());
                mark_refused(
                    &mut lock(&self.state).refused_conns,
                    conn.id(),
                    Instant::now(),
                    self.refused_ttl,
                );
                return;
            }
        };
        let mut added = false;
        let delivered = {
            let mut r = lock(run);
            r.answered += 1;
            for hit in result.hits.iter().take(MAX_HITS) {
                let Some(entry) = check_hit(&hit.uri) else {
                    continue;
                };
                self.host.allow_core_on_conn(conn.mux(), &entry.blobs);
                let b = entry.blob.unwrap_or_default();
                let key = format!(
                    "search/{}:{}:{}:{}:{}",
                    entry.blobs, b.block_offset, b.block_length, b.byte_offset, b.byte_length
                );
                let exact = r.mid.as_deref() == Some(entry.id.as_str());
                let rank = rank_title(&entry.title, &words(&r.q));
                let index = match r.rows.iter().position(|row| row.key == key) {
                    Some(index) => index,
                    None => {
                        r.rows.push(Row {
                            key,
                            size: b.byte_length,
                            entry,
                            relays: Vec::new(),
                            exact,
                            rank,
                        });
                        r.rows.len() - 1
                    }
                };
                // Newest last: a cast link names the relays that answered most recently.
                if r.rows[index].answered_by(&hex) {
                    added = true;
                }
            }
            r.delivered
        };
        if added && delivered {
            self.host.update();
        }
    }

    /// Ends the lookup and closes the connections only it made: not LAN links, not peers in a
    /// shared topic, and not a peer that has served this node a block (a hit being played).
    fn end_search(&self) {
        let (session, current_run) = {
            let mut state = lock(&self.state);
            if let Some(idle) = state.idle.take() {
                idle.abort();
            }
            let current_run = state.current.take();
            state.prewarm = None;
            state.lookup += 1;
            state.last_refresh = None;
            let session = std::mem::replace(&mut state.session, false);
            if session || state.lan_asking {
                let _ = self.sync_lan_and_queue(&mut state, false, false);
            }
            (session, current_run)
        };
        self.state_tx.send_modify(|n| *n = n.wrapping_add(1));
        if let Some(run) = current_run {
            let r = lock(&run);
            r.wake_tx.send_modify(|n| *n = n.wrapping_add(1));
            r.wake.notify_waiters();
        }
        if !session {
            return;
        }
        self.close_topic_only_conns();
    }
}

struct PendingAskGuard {
    run: SharedRun,
}

impl PendingAskGuard {
    fn new(run: SharedRun) -> Self {
        lock(&run).pending += 1;
        Self { run }
    }
}

impl Drop for PendingAskGuard {
    fn drop(&mut self) {
        let mut r = lock(&self.run);
        r.pending = r.pending.saturating_sub(1);
        r.wake_tx.send_modify(|n| *n = n.wrapping_add(1));
        r.wake.notify_waiters();
    }
}

fn rollback_ask(run: &Arc<Mutex<Run>>, from_topic: bool, bucket: Option<&str>) {
    let mut r = lock(run);
    if from_topic {
        r.topic_asked = r.topic_asked.saturating_sub(1);
        if let Some(bucket) = bucket
            && let Some(count) = r.buckets.get_mut(bucket)
        {
            if *count <= 1 {
                r.buckets.remove(bucket);
            } else {
                *count -= 1;
            }
        }
    } else {
        r.non_topic_asked = r.non_topic_asked.saturating_sub(1);
    }
}

fn claim_ask(
    run: &Arc<Mutex<Run>>,
    conn: &ConnectionHandle,
    hex: &str,
    from_topic: bool,
) -> Option<(String, Option<String>, Option<String>)> {
    let mut r = lock(run);
    if hex.is_empty() || conn.destroyed() || r.asked.contains(hex) {
        return None;
    }
    let bucket = if from_topic {
        if r.topic_asked >= r.topic_budget + if r.late > 0 { ASK_TOPIC } else { 0 } {
            return None;
        }
        let bucket = conn
            .remote_addr()
            .and_then(|addr| {
                diversity_bucket_for_address(
                    &addr.ip().to_string(),
                    Some(u32::from(addr.port())),
                    true,
                )
            })
            .unwrap_or_else(|| hex.to_owned());
        let count = r.buckets.get(&bucket).copied().unwrap_or(0);
        if count >= PER_BUCKET {
            return None;
        }
        r.buckets.insert(bucket.clone(), count + 1);
        r.topic_asked += 1;
        Some(bucket)
    } else {
        if r.non_topic_asked >= ASK_CONNECTED {
            return None;
        }
        r.non_topic_asked += 1;
        None
    };
    r.asked.insert(hex.to_owned());
    Some((r.q.clone(), r.mid.clone(), bucket))
}

#[cfg(test)]
mod tests {
    mod first_play;
    mod foreground;

    use super::*;
    use crate::protocol::{BlobPointer, WatchEntry};

    fn run_with(pending: usize, asked: bool) -> Arc<Mutex<Run>> {
        let run = Run::renew(String::new(), None, 0, None);
        {
            let mut r = lock(&run);
            r.pending = pending;
            if asked {
                r.asked.insert("peer".to_owned());
                r.answered = 1;
            }
        }
        run
    }

    fn weeds_row(title: &str, n: u64, relays: usize) -> Row {
        Row {
            key: format!("search/{n}"),
            entry: WatchEntry {
                id: format!("imdb:tt{:07}", n),
                title: title.to_owned(),
                sha256: Some("a".repeat(64)),
                blobs: format!("{:064x}", n),
                blob: Some(BlobPointer {
                    block_offset: 0,
                    block_length: 10,
                    byte_offset: 0,
                    byte_length: 5000,
                }),
                synthetic: false,
            },
            size: 5000,
            relays: (0..relays).map(|i| format!("relay{i}")).collect(),
            exact: false,
            rank: 0,
        }
    }

    fn push_ranked(r: &mut Run, mut row: Row) {
        row.rank = rank_title(&row.entry.title, &words(&r.q));
        r.rows.push(row);
    }

    /// Owner query `weeds`: the title that is exactly the query ranks first and survives the
    /// limit, even when substring matches (Tumbleweeds, Seaweeds) have more relays.
    #[test]
    fn an_exact_title_ranks_first_and_is_never_cut_by_the_limit() {
        let run = Run::renew("weeds".to_owned(), None, 0, None);
        {
            let mut r = lock(&run);
            for i in 0..6u64 {
                let row = weeds_row(&format!("Tumbleweeds Part {i}"), i + 1, 3);
                push_ranked(&mut r, row);
            }
            push_ranked(&mut r, weeds_row("Seaweeds of the Pacific", 20, 4));
            push_ranked(&mut r, weeds_row("Weeds", 30, 1));
        }
        let r = lock(&run);
        let out = rows(&r, 5, false);
        let titles: Vec<&str> = out.iter().filter_map(|v| v["title"].as_str()).collect();
        assert_eq!(titles.first(), Some(&"Weeds"), "order was {titles:?}");
    }

    /// `Weeds S01E01` names one episode: that row outranks a bare title match with more relays.
    #[test]
    fn an_episode_query_ranks_the_matching_episode_first() {
        let run = Run::renew("weeds s01e01".to_owned(), None, 0, None);
        {
            let mut r = lock(&run);
            push_ranked(&mut r, weeds_row("Weeds S01E02", 1, 5));
            push_ranked(&mut r, weeds_row("Weeds S01E01", 2, 1));
        }
        let r = lock(&run);
        let out = rows(&r, 5, false);
        assert_eq!(out[0]["title"], "Weeds S01E01");
    }

    /// No ask in flight means no wait at all; a flat sleep would always spend the window.
    #[tokio::test]
    async fn a_fast_answer_ends_the_wait_before_the_window() {
        let run = run_with(0, true);
        let started = std::time::Instant::now();
        wait_for_asks(&run).await;
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "the wait was {:?}",
            started.elapsed()
        );
    }

    /// A slow ask is waited for, but never past the window.
    #[tokio::test]
    async fn a_slow_ask_is_capped_by_the_window() {
        let run = run_with(1, true);
        let worker = run.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut r = lock(&worker);
            r.pending = 0;
            r.answered += 1;
            r.wake.notify_waiters();
        });
        let started = std::time::Instant::now();
        wait_for_asks(&run).await;
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(90), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(1500), "{elapsed:?}");
    }

    /// A cold search has no peer to ask yet; it must not return before the topic join brings one.
    #[tokio::test]
    async fn a_cold_search_waits_for_the_first_connection() {
        let run = run_with(0, false);
        let started = std::time::Instant::now();
        wait_for_asks(&run).await;
        assert!(
            started.elapsed() >= Duration::from_millis(1900),
            "a cold search returned after {:?}",
            started.elapsed()
        );
    }

    /// A peer that fails before it answers must not end the wait; only an answer may.
    #[tokio::test]
    async fn a_failing_peer_does_not_end_the_wait() {
        let run = run_with(0, true);
        lock(&run).answered = 0;
        let started = std::time::Instant::now();
        wait_for_asks(&run).await;
        assert!(
            started.elapsed() >= Duration::from_millis(1900),
            "a failing peer ended the wait after {:?}",
            started.elapsed()
        );
    }

    /// The window outlasts a relay that answers after the app's old 1.2 s first call.
    #[test]
    fn the_window_outlasts_a_slow_relay() {
        assert!(
            COLLECT >= Duration::from_millis(1500),
            "the collect window is {COLLECT:?}"
        );
    }

    struct FakeHost {
        swarm: peeroxide::SwarmHandle,
        conns: Mutex<Vec<ConnectionHandle>>,
        lan_topics: Mutex<HashMap<String, [u8; 32]>>,
        updates: std::sync::atomic::AtomicUsize,
        /// A lookup that records a topic on a connection while the cleanup checks that
        /// connection's key: the key, the connection and the topic.
        match_during_source_check: Mutex<Option<(String, ConnectionHandle, [u8; 32])>>,
        closing: AtomicBool,
    }

    impl FakeHost {
        async fn new() -> Arc<Self> {
            let mut config = peeroxide::SwarmConfig::default();
            config.eager = true;
            config.dht.dht.host = "127.0.0.1".to_owned();
            config.dht.dht.port = 0;
            config.dht.dht.bootstrap = Vec::new();
            let (_task, swarm, _incoming) = peeroxide::spawn(config).await.expect("spawn swarm");
            Arc::new(Self {
                swarm,
                conns: Mutex::new(Vec::new()),
                lan_topics: Mutex::new(HashMap::new()),
                updates: std::sync::atomic::AtomicUsize::new(0),
                match_during_source_check: Mutex::new(None),
                closing: AtomicBool::new(false),
            })
        }
    }

    impl SearchHost for FakeHost {
        fn closing(&self) -> bool {
            self.closing.load(Ordering::Acquire)
        }
        fn private_routing(&self) -> bool {
            false
        }
        fn connections(&self) -> Vec<ConnectionHandle> {
            lock(&self.conns).clone()
        }
        fn is_source_peer(&self, key_hex: &str) -> bool {
            if let Some((key, conn, topic)) = &*lock(&self.match_during_source_check)
                && key == key_hex
            {
                conn.add_topic(*topic);
            }
            false
        }
        fn public_entries(&self) -> BoxFuture<'static, Vec<Announce>> {
            Box::pin(async { Vec::new() })
        }
        fn update(&self) {
            self.updates
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        fn join_lan_topic(&self, id: &str, topic: [u8; 32]) {
            lock(&self.lan_topics).insert(id.to_owned(), topic);
        }
        fn release_lan_topic(&self, id: &str) {
            lock(&self.lan_topics).remove(id);
        }
        fn swarm(&self) -> peeroxide::SwarmHandle {
            self.swarm.clone()
        }
    }

    fn mux_pair() -> (protomux::Mux, protomux::Mux) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let client = protomux::Mux::new(
            ar,
            aw,
            protomux::StreamInfo {
                is_initiator: true,
                ..protomux::StreamInfo::default()
            },
        );
        let server = protomux::Mux::new(br, bw, protomux::StreamInfo::default());
        (client, server)
    }

    /// A cold search that timed out empty must still trigger `update()` when a LAN relay connects
    /// later and delivers a hit; and `serve` + `search_global` hold their LAN topics independently.
    #[tokio::test]
    async fn a_late_lan_hit_after_an_empty_cold_search_notifies_update() {
        let host = FakeHost::new().await;
        let gs = GlobalSearch::new(host.clone());

        let first = gs.search_global("harbour light", None, 20).await.unwrap();
        assert!(first.is_empty());
        assert_eq!(
            lock(&host.lan_topics).get("search:ask"),
            Some(&*SEARCH_TOPIC),
            "search_global must join SEARCH_TOPIC on LAN"
        );

        let (client_mux, server_mux) = mux_pair();
        let hit_uri = format_watch_uri(
            &WatchEntry {
                id: "imdb:tt0000101".to_owned(),
                title: "Harbour Light".to_owned(),
                sha256: Some("a".repeat(64)),
                blobs: "b".repeat(64),
                blob: Some(BlobPointer {
                    block_offset: 0,
                    block_length: 10,
                    byte_offset: 0,
                    byte_length: 5000,
                }),
                synthetic: false,
            },
            "",
            "",
        );
        let _server_handle = serve_channel(
            &server_mux,
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(Arc::new(move |_op, _msg, _ctl| {
                    let uri = hit_uri.clone();
                    Box::pin(async move {
                        Ok(SearchHits {
                            hits: vec![SearchHit { uri }],
                        }
                        .into())
                    })
                })),
                on_event: None,
                on_open: None,
                on_close: None,
            },
        );
        server_mux.ready();
        client_mux.ready();

        let conn = ConnectionHandle::for_test([0x11u8; 32], client_mux, true, Vec::new());
        lock(&host.conns).push(conn.clone());
        gs.connected(conn);

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while host.updates.load(std::sync::atomic::Ordering::Acquire) == 0
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            host.updates.load(std::sync::atomic::Ordering::Acquire) >= 1,
            "late LAN hit after an empty cold search must call host.update()"
        );

        let started = std::time::Instant::now();
        let second = gs.search_global("harbour light", None, 20).await.unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0]["title"], "Harbour Light");
        assert!(
            started.elapsed() < Duration::from_millis(300),
            "follow-up after answered relay took {:?}",
            started.elapsed()
        );

        gs.serve(Some(Arc::new(|_| true)));
        assert_eq!(
            lock(&host.lan_topics).get("search:serve"),
            Some(&*SEARCH_TOPIC)
        );
        gs.suspend();
        assert!(!lock(&host.lan_topics).contains_key("search:ask"));
        assert!(lock(&host.lan_topics).contains_key("search:serve"));
        gs.serve(None);
        assert!(!lock(&host.lan_topics).contains_key("search:serve"));
        gs.close();
    }

    /// A relay that opens the search channel but fails the search call must not count as answered
    /// and must not cut the collect window short.
    #[tokio::test]
    async fn a_failed_search_call_does_not_count_as_answered() {
        let host = FakeHost::new().await;
        let gs = GlobalSearch::new(host.clone());

        let (client_mux, server_mux) = mux_pair();
        let _server_handle = serve_channel(
            &server_mux,
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(Arc::new(move |_op, _msg, _ctl| {
                    Box::pin(async move { Err("busy".to_owned()) })
                })),
                on_event: None,
                on_open: None,
                on_close: None,
            },
        );
        server_mux.ready();
        client_mux.ready();

        let conn = ConnectionHandle::for_test([0x22u8; 32], client_mux, true, Vec::new());
        lock(&host.conns).push(conn);

        let started = std::time::Instant::now();
        let rows = gs.search_global("harbour light", None, 20).await.unwrap();
        assert!(rows.is_empty());
        assert!(
            started.elapsed() >= Duration::from_millis(1900),
            "a failed search call ended the wait early after {:?}",
            started.elapsed()
        );
        gs.close();
    }

    /// Script-aware folding matches `src/search.js`: Latin and Greek accents strip, Turkish i's
    /// fold together, Greek final sigma folds to sigma, and Cyrillic ё stays distinct from е.
    #[test]
    fn fold_matches_js_by_script() {
        assert_eq!(fold("Señal"), "senal");
        assert_eq!(fold("Οδός (2020)"), "οδοσ (2020)");
        assert_eq!(fold("IŞIK (2021)"), "isik (2021)");
        assert_eq!(fold("ışık"), "isik");
        assert_eq!(words("ёлка"), vec![fold("Ёлка")]);
        assert_ne!(fold("Ёлка"), fold("елка"));
    }

    #[tokio::test]
    async fn fallback_refresh_asks_skipped_over_budget_topic_peers_once() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let host = FakeHost::new().await;
        let gs = GlobalSearch::new(host.clone());
        let hit_uri = format_watch_uri(
            &WatchEntry {
                id: "imdb:tt0133093".to_owned(),
                title: "The Matrix".to_owned(),
                sha256: Some("a".repeat(64)),
                blobs: "b".repeat(64),
                blob: Some(BlobPointer {
                    block_offset: 0,
                    block_length: 10,
                    byte_offset: 0,
                    byte_length: 5000,
                }),
                synthetic: false,
            },
            "",
            "",
        );

        let mut servers = Vec::new();
        let mut counts = Vec::new();
        let mut handles = Vec::new();

        for i in 1u8..=6u8 {
            let (client_mux, server_mux) = mux_pair();
            let count = Arc::new(AtomicUsize::new(0));
            let count_cb = count.clone();
            let uri_cb = hit_uri.clone();
            let handler: RequestHandler = Arc::new(move |_, _, _| {
                let count_cb = count_cb.clone();
                let uri_cb = uri_cb.clone();
                Box::pin(async move {
                    count_cb.fetch_add(1, AtomicOrdering::AcqRel);
                    let hits = if i == 5 {
                        vec![SearchHit { uri: uri_cb }]
                    } else {
                        Vec::new()
                    };
                    Ok(SearchHits { hits }.into())
                })
            });
            let serve = serve_channel(
                &server_mux,
                &SEARCH,
                ControlHandlers {
                    handled: 1,
                    on_request: Some(handler),
                    on_event: None,
                    on_open: None,
                    on_close: None,
                },
            );
            server_mux.ready();
            client_mux.ready();
            let conn = ConnectionHandle::for_test([i; 32], client_mux, false, vec![*SEARCH_TOPIC]);
            handles.push(conn);
            counts.push(count);
            servers.push((server_mux, serve));
        }
        *lock(&host.conns) = handles;
        {
            let mut state = lock(&gs.inner.state);
            state.session = true;
            state.last_refresh = None;
        }

        let rows = tokio::time::timeout(
            Duration::from_secs(5),
            gs.search_global("matrix", Some(&json!("imdb:tt0133093")), 20),
        )
        .await
        .expect("search_global timeout")
        .expect("search_global");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], "imdb:tt0133093");
        for (idx, count) in counts.iter().take(ASK_TOPIC).enumerate() {
            assert_eq!(
                count.load(AtomicOrdering::Acquire),
                1,
                "initial topic peer {} must be queried exactly once",
                idx + 1
            );
        }
        assert_eq!(
            counts[4].load(AtomicOrdering::Acquire),
            1,
            "skipped topic peer 5 must be queried once by fallback_refresh"
        );

        drop(servers);
        gs.close();
    }

    #[tokio::test]
    async fn pending_ask_guard_clears_pending_on_abort_and_panic() {
        let host = FakeHost::new().await;
        let gs = GlobalSearch::new(host);
        let run = run_with(0, false);
        let mut wake_rx = lock(&run).wake_rx.clone();

        let (client_mux, _server_mux) = mux_pair();
        let conn = ConnectionHandle::for_test([9u8; 32], client_mux, false, vec![*SEARCH_TOPIC]);
        let task = gs
            .inner
            .spawn_ask_handle(run.clone(), conn, true)
            .expect("spawn_ask_handle");
        assert_eq!(lock(&run).pending, 1);
        task.abort();
        let _ = task.await;
        assert_eq!(lock(&run).pending, 0);
        assert!(*wake_rx.borrow_and_update() >= 1);

        lock(&run).pending = 1;
        let guard_run = run.clone();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = PendingAskGuard { run: guard_run };
            // ast-grep-ignore: no-prod-unwrap -- test exercises PendingAskGuard Drop on unwind
            panic!("simulated ask panic");
        }));
        assert!(panicked.is_err());
        assert_eq!(lock(&run).pending, 0);
        assert!(*wake_rx.borrow_and_update() >= 2);

        gs.close();
    }

    /// The app's cleanup reads the live `peerInfo.topics`: ending a search closes a connection
    /// that only the search topic found, and keeps one that a lookup also found on a topic that
    /// it shares, also when the lookup records that topic while the cleanup runs.
    #[tokio::test]
    async fn ending_a_search_keeps_a_connection_that_gained_a_topic() {
        let host = FakeHost::new().await;
        let gs = GlobalSearch::new(host.clone());
        let (only_search_mux, _only_search_remote) = mux_pair();
        let (shared_mux, _shared_remote) = mux_pair();
        let only_search =
            ConnectionHandle::for_test([1u8; 32], only_search_mux, false, vec![*SEARCH_TOPIC]);
        let shared = ConnectionHandle::for_test([2u8; 32], shared_mux, false, vec![*SEARCH_TOPIC]);
        *lock(&host.match_during_source_check) =
            Some((hex_key(&shared), shared.clone(), [7u8; 32]));
        *lock(&host.conns) = vec![only_search.clone(), shared.clone()];

        gs.inner.close_topic_only_conns();

        assert!(
            only_search.destroyed(),
            "a connection that only the search topic found closes"
        );
        assert!(
            !shared.destroyed(),
            "a connection that gained a shared topic stays open"
        );
        gs.close();
    }

    #[tokio::test]
    async fn fresh_empty_run_allows_retry_and_refused_recovers_after_ttl() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

        let host = FakeHost::new().await;
        let gs = GlobalSearch::new_with_options(
            host.clone(),
            Duration::from_secs(60),
            Duration::from_millis(20),
            Duration::from_millis(80),
        );

        let (client_mux, server_mux) = mux_pair();
        let serving = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let serving_cb = serving.clone();
        let calls_cb = calls.clone();
        let hit_uri = format_watch_uri(
            &WatchEntry {
                id: "imdb:tt2222222".to_owned(),
                title: "Beta Film".to_owned(),
                sha256: Some("c".repeat(64)),
                blobs: "d".repeat(64),
                blob: Some(BlobPointer {
                    block_offset: 0,
                    block_length: 10,
                    byte_offset: 0,
                    byte_length: 5000,
                }),
                synthetic: false,
            },
            "",
            "",
        );
        let _serve = serve_channel(
            &server_mux,
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(Arc::new(move |_, _, _| {
                    let serving_cb = serving_cb.clone();
                    let calls_cb = calls_cb.clone();
                    let uri_cb = hit_uri.clone();
                    Box::pin(async move {
                        calls_cb.fetch_add(1, AtomicOrdering::AcqRel);
                        if !serving_cb.load(AtomicOrdering::Acquire) {
                            return Err("off".to_owned());
                        }
                        Ok(SearchHits {
                            hits: vec![SearchHit { uri: uri_cb }],
                        }
                        .into())
                    })
                })),
                on_event: None,
                on_open: None,
                on_close: None,
            },
        );
        server_mux.ready();
        client_mux.ready();
        let conn = ConnectionHandle::for_test([0x33u8; 32], client_mux, false, vec![*SEARCH_TOPIC]);
        lock(&host.conns).push(conn.clone());
        {
            let mut state = lock(&gs.inner.state);
            state.session = true;
            state.last_refresh = None;
        }

        // First search: peer refuses -> conn not destroyed, refused_conns populated, empty result.
        let first = tokio::time::timeout(
            Duration::from_secs(5),
            gs.search_global("beta film", None, 20),
        )
        .await
        .expect("first timeout")
        .expect("first");
        assert!(first.is_empty());
        assert!(!conn.destroyed());
        let calls_after_refusal = calls.load(AtomicOrdering::Acquire);
        assert!(calls_after_refusal >= 1);

        // Wait past refused_ttl (80ms): empty run was NOT cached in FRESH, so peer is queried again and returns hit!
        serving.store(true, AtomicOrdering::Release);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let second = tokio::time::timeout(
            Duration::from_secs(5),
            gs.search_global("beta film", None, 20),
        )
        .await
        .expect("second timeout")
        .expect("second");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0]["id"], "imdb:tt2222222");
        assert!(calls.load(AtomicOrdering::Acquire) > calls_after_refusal);

        // Non-empty FRESH run still deduplicates immediate repeat searches.
        let calls_before_third = calls.load(AtomicOrdering::Acquire);
        let third = tokio::time::timeout(
            Duration::from_secs(5),
            gs.search_global("beta film", None, 20),
        )
        .await
        .expect("third timeout")
        .expect("third");
        assert_eq!(third.len(), 1);
        assert_eq!(calls.load(AtomicOrdering::Acquire), calls_before_third);

        gs.close();
    }

    #[tokio::test]
    async fn mid_await_close_and_suspend_wake_search_global_immediately() {
        let host_a = FakeHost::new().await;
        let gs_a = GlobalSearch::new(host_a.clone());
        let gs_a_task = gs_a.clone();
        let handle =
            tokio::spawn(async move { gs_a_task.search_global("harbour light", None, 20).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let t0 = std::time::Instant::now();
        gs_a.close();
        let res_a = tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("close must wake search_global immediately")
            .expect("join");
        assert!(res_a.is_err());
        assert!(t0.elapsed() < Duration::from_millis(400));
        assert!(lock(&host_a.lan_topics).is_empty());

        let host_b = FakeHost::new().await;
        let gs_b = GlobalSearch::new(host_b.clone());
        let (res_b, _) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(2),
                gs_b.search_global("harbour light", None, 20)
            ),
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                gs_b.suspend();
            }
        );
        assert!(
            res_b
                .expect("suspend timeout")
                .expect("suspend search")
                .is_empty()
        );
        assert!(!lock(&host_b.lan_topics).contains_key("search:ask"));
        gs_b.close();
    }
}
