//! `src/node/replication.js`: single-Corestore scoped replication.
//!
//! Keeps ONE RocksDB Corestore while tracking which Hypercores and `WakeupSwarm` topics belong to
//! each scope (`channel:<hex>`, `watch:<hex>`, `meta:<hex>`, `bucket:<xx>`, `search`). Unlike
//! `store.replicate(&mux)` (which broadcasts every open core to every peer), each connection only
//! receives proactive opens for scopes it actually shares, and strict scopes (`search`, `meta:*`)
//! refuse discovery-key probes for cores outside their allowed boundary.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use autobee::Autobee;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::core::Session;
use hypercore::{Core, replicator::PROTOCOL as ALPHA_PROTOCOL};
use protomux::{Mux, PairRequest, StreamInfo};
use protomux_wakeup::WakeupSwarm;
use tokio::task::JoinHandle;

use crate::protocol::hex_encode;

mod holds;

pub use holds::CoreHold;

const WAKEUP_PROTOCOL: &str = "wakeup";
/// The pause before `register_bee` reads the core lists again when one was short of a block.
const CORE_LIST_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn mux_id(mux: &Mux) -> u64 {
    std::ptr::from_ref::<StreamInfo>(mux.stream_info()) as usize as u64
}

fn is_meta_scope(scope_id: &str) -> bool {
    scope_id.starts_with("meta:")
}

fn is_strict_scope(scope_id: &str) -> bool {
    scope_id == "search" || is_meta_scope(scope_id)
}

fn has_non_strict_scope(scopes: &HashSet<String>) -> bool {
    scopes.iter().any(|scope| !is_strict_scope(scope))
}

fn add_map_set<K: Eq + std::hash::Hash, V: Eq + std::hash::Hash>(
    map: &mut HashMap<K, HashSet<V>>,
    key: K,
    val: V,
) {
    map.entry(key).or_default().insert(val);
}

fn del_map_set<K: Eq + std::hash::Hash, V: Eq + std::hash::Hash>(
    map: &mut HashMap<K, HashSet<V>>,
    key: &K,
    val: &V,
) {
    let empty = match map.get_mut(key) {
        Some(set) => {
            set.remove(val);
            set.is_empty()
        }
        None => false,
    };
    if empty {
        map.remove(key);
    }
}

/// An isolated Corestore (Account Sync) that replicates over a connection this manager serves.
#[derive(Clone)]
struct Secondary {
    store: Corestore,
    wakeup: Arc<WakeupSwarm>,
}

struct ConnState {
    mux: Mux,
    scopes: HashSet<String>,
    allowed_disc: HashSet<[u8; 32]>,
    wakeup_scopes: HashSet<String>,
    remote_offered: HashSet<[u8; 32]>,
    weak_sessions: Vec<Session>,
    secondaries: Vec<Secondary>,
    strict: bool,
    closed: bool,
    wakeup_router: Option<JoinHandle<()>>,
    tasks: Vec<JoinHandle<()>>,
}

impl ConnState {
    fn new(mux: Mux) -> Self {
        Self {
            mux,
            scopes: HashSet::new(),
            allowed_disc: HashSet::new(),
            wakeup_scopes: HashSet::new(),
            remote_offered: HashSet::new(),
            weak_sessions: Vec::new(),
            secondaries: Vec::new(),
            strict: false,
            closed: false,
            wakeup_router: None,
            tasks: Vec::new(),
        }
    }

    fn cleanup(&mut self) {
        self.closed = true;
        if let Some(handle) = self.wakeup_router.take() {
            handle.abort();
        }
        for handle in self.tasks.drain(..) {
            handle.abort();
        }
        for session in self.weak_sessions.drain(..) {
            session.close();
        }
        self.secondaries.clear();
    }
}

#[derive(Default)]
struct State {
    topic_scopes: HashMap<[u8; 32], HashSet<String>>,
    scope_cores: HashMap<String, HashMap<[u8; 32], Vec<Core>>>,
    core_scopes: HashMap<[u8; 32], HashSet<String>>,
    scope_wakeups: HashMap<String, Arc<WakeupSwarm>>,
    scope_bees: HashMap<String, Vec<Weak<Autobee>>>,
    scope_aliases: HashMap<String, String>,
    unscoped_cores: HashMap<[u8; 32], Core>,
    conns: HashMap<u64, ConnState>,
    watcher: Option<JoinHandle<()>>,
}

impl State {
    fn resolve_scope(&self, raw: &str) -> String {
        let mut cur = raw;
        let mut hops = 0usize;
        while let Some(next) = self.scope_aliases.get(cur) {
            cur = next.as_str();
            hops += 1;
            if hops > 16 {
                break;
            }
        }
        cur.to_owned()
    }

    /// The scopes of `topics`, in name order, so that a grant goes in the same order each time.
    fn scopes_from_topics(&self, topics: &[[u8; 32]]) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for topic in topics {
            if let Some(scopes) = self.topic_scopes.get(topic) {
                for raw in scopes {
                    out.insert(self.resolve_scope(raw));
                }
            }
        }
        out
    }

    fn find_live_core(&self, disc: &[u8; 32]) -> Option<Core> {
        if let Some(scopes) = self.core_scopes.get(disc) {
            for scope_id in scopes {
                if let Some(cores) = self
                    .scope_cores
                    .get(scope_id)
                    .and_then(|by_disc| by_disc.get(disc))
                    && let Some(core) = cores.iter().find(|core| !core.is_closed())
                {
                    return Some(core.clone());
                }
            }
        }
        self.unscoped_cores
            .get(disc)
            .filter(|core| !core.is_closed())
            .cloned()
    }

    fn track_core_locked(&mut self, core: &Core, raw_scope: &str) -> Vec<Mux> {
        if core.is_closed() {
            return Vec::new();
        }
        let scope_id = self.resolve_scope(raw_scope);
        let disc = *core.discovery_key();
        self.unscoped_cores.remove(&disc);
        add_map_set(&mut self.core_scopes, disc, scope_id.clone());
        let list = self
            .scope_cores
            .entry(scope_id.clone())
            .or_default()
            .entry(disc)
            .or_default();
        list.retain(|existing| !existing.is_closed());
        if !list.iter().any(|existing| existing.same_instance(core)) {
            list.push(core.clone());
        }
        self.conns
            .values()
            .filter(|conn| {
                !conn.closed
                    && !conn.mux.is_destroyed()
                    && (conn.scopes.contains(&scope_id) || conn.allowed_disc.contains(&disc))
            })
            .map(|conn| conn.mux.clone())
            .collect()
    }

    fn live_cores_for_scope(&mut self, scope_id: &str) -> Vec<Core> {
        let Some(by_disc) = self.scope_cores.get_mut(scope_id) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        by_disc.retain(|_, list| {
            list.retain(|core| !core.is_closed());
            if let Some(core) = list.first() {
                out.push(core.clone());
                true
            } else {
                false
            }
        });
        out
    }

    fn live_bees_for_scope(&mut self, scope_id: &str) -> Vec<Arc<Autobee>> {
        let Some(list) = self.scope_bees.get_mut(scope_id) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        list.retain(|weak| match weak.upgrade() {
            Some(bee) => {
                out.push(bee);
                true
            }
            None => false,
        });
        out
    }
}

/// Actions prepared while holding `State` and executed after releasing the lock.
struct GrantEffects {
    mux: Mux,
    wakeups: Vec<Arc<WakeupSwarm>>,
    bees: Vec<Arc<Autobee>>,
    cores: Vec<Core>,
    reinstall_router: bool,
}

/// The core of the system head that `Autobee` saved after its last drain, read without its lock.
fn saved_system_key(bee: &Autobee) -> Option<[u8; 32]> {
    let head = bee.local.user_data("autobee/head").ok()??;
    Some(autobee::encoding::decode_boot_record(head).ok()?.key)
}

/// Single-Corestore scoped replication manager.
pub struct ScopedReplication {
    weak: Weak<Self>,
    store: Corestore,
    closing: Arc<AtomicBool>,
    state: Mutex<State>,
    holds: Arc<holds::CoreHolds>,
}

impl ScopedReplication {
    /// Creates a new scoped replication manager and watches `store.watch()` for newly opened cores.
    pub fn new(store: Corestore, closing: Arc<AtomicBool>) -> Arc<Self> {
        let manager = Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            store: store.clone(),
            closing,
            state: Mutex::new(State::default()),
            holds: Arc::default(),
        });
        let mut opened = store.watch();
        let weak = manager.weak.clone();
        let watcher = tokio::spawn(async move {
            while let Some(core) = opened.recv().await {
                let Some(manager) = weak.upgrade() else {
                    break;
                };
                if manager.closing.load(Ordering::Acquire) {
                    break;
                }
                manager.on_store_watch(core).await;
            }
        });
        lock(&manager.state).watcher = Some(watcher);
        manager
    }

    /// Associates a 32-byte topic with `scope_id`.
    pub fn register_topic(&self, topic: [u8; 32], scope_id: &str) {
        if scope_id.is_empty() {
            return;
        }
        let mut st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        add_map_set(&mut st.topic_scopes, topic, resolved);
    }

    /// Removes a topic <-> scope association.
    pub fn unregister_topic(&self, topic: [u8; 32], scope_id: &str) {
        if scope_id.is_empty() {
            return;
        }
        let mut st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        del_map_set(&mut st.topic_scopes, &topic, &resolved);
    }

    /// Returns every registered scope id for `disc_key`.
    pub fn scopes_for_discovery(&self, disc_key: &[u8; 32]) -> Vec<String> {
        lock(&self.state)
            .core_scopes
            .get(disc_key)
            .map(|scopes| scopes.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Associates a 32-byte core discovery key with `scope_id`.
    pub fn register_discovery_key(&self, disc_key: [u8; 32], scope_id: &str) {
        if scope_id.is_empty() {
            return;
        }
        let mut st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        add_map_set(&mut st.core_scopes, disc_key, resolved);
    }

    /// Computes `discovery_key(&key)` and associates it with `scope_id`.
    pub fn register_key(&self, key: [u8; 32], scope_id: &str) {
        if scope_id.is_empty() {
            return;
        }
        let disc = hypercore::crypto::discovery_key(&key);
        self.register_discovery_key(disc, scope_id);
    }

    /// Registers a scope and all of its core discovery keys (high-level API for Wave 2 / tests).
    pub fn register_scope(&self, scope_id: &str, discovery_keys: &[[u8; 32]]) {
        if scope_id.is_empty() {
            return;
        }
        let mut st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        for &disc in discovery_keys {
            add_map_set(&mut st.core_scopes, disc, resolved.clone());
        }
        let mut open_matches = Vec::new();
        let wanted: HashSet<[u8; 32]> = discovery_keys.iter().copied().collect();
        drop(st);
        if !wanted.is_empty() {
            for core in self.store.open_cores() {
                if wanted.contains(core.discovery_key()) {
                    open_matches.push(core);
                }
            }
        }
        for core in &open_matches {
            self.register_core(core, scope_id);
        }
    }

    /// Unregisters a scope, removing its topic/core bindings and destroying its wakeup swarm.
    pub fn unregister_scope(&self, scope_id: &str) {
        if scope_id.is_empty() {
            return;
        }
        let wakeup = {
            let mut st = lock(&self.state);
            let resolved = st.resolve_scope(scope_id);
            st.topic_scopes.retain(|_, scopes| {
                scopes.remove(&resolved);
                !scopes.is_empty()
            });
            st.core_scopes.retain(|_, scopes| {
                scopes.remove(&resolved);
                !scopes.is_empty()
            });
            st.scope_cores.remove(&resolved);
            st.scope_bees.remove(&resolved);
            for conn in st.conns.values_mut() {
                conn.scopes.remove(&resolved);
                conn.wakeup_scopes.remove(&resolved);
            }
            st.scope_wakeups.remove(&resolved)
        };
        if let Some(wakeup) = wakeup {
            wakeup.destroy();
        }
    }

    /// Tracks a live `Core` under `scope_id` and attaches it to connections sharing `scope_id`.
    pub fn register_core(&self, core: &Core, scope_id: &str) {
        if self.closing.load(Ordering::Acquire) || core.is_closed() || scope_id.is_empty() {
            return;
        }
        let muxes = lock(&self.state).track_core_locked(core, scope_id);
        for mux in muxes {
            if !mux.is_destroyed() && !core.is_closed() {
                core.replicate(&mux);
            }
        }
    }

    /// Tracks a blob `Core` under `watch:<hex>` plus every scope already owning its discovery key.
    pub fn register_blob_core(&self, core: &Core, key: [u8; 32]) {
        if self.closing.load(Ordering::Acquire) || core.is_closed() {
            return;
        }
        let disc = hypercore::crypto::discovery_key(&key);
        let mut scopes = vec![format!("watch:{}", hex_encode(&key))];
        {
            let st = lock(&self.state);
            if let Some(known) = st.core_scopes.get(&disc) {
                for scope in known {
                    if !scopes.contains(scope) {
                        scopes.push(scope.clone());
                    }
                }
            }
        }
        for scope in &scopes {
            self.register_core(core, scope);
        }
    }

    /// Tracks an `Autobee` under `scope_id`: registers its bootstrap/local/system/view/writer
    /// cores and attaches its wakeup coupler to connections already holding `scope_id`.
    ///
    /// Never waits for a block: a start calls this before the network opens. The app registers a
    /// core when Autobase opens it. Here the core lists are read from the bees, so a background
    /// task reads them again until none is short of a block.
    pub async fn register_bee(&self, scope_id: &str, bee: Arc<Autobee>) {
        if self.closing.load(Ordering::Acquire) || scope_id.is_empty() {
            return;
        }
        let targets = {
            let mut st = lock(&self.state);
            let resolved = st.resolve_scope(scope_id);
            let list = st.scope_bees.entry(resolved.clone()).or_default();
            list.retain(|weak| weak.strong_count() > 0);
            if !list
                .iter()
                .any(|weak| weak.upgrade().is_some_and(|cur| Arc::ptr_eq(&cur, &bee)))
            {
                list.push(Arc::downgrade(&bee));
            }
            st.conns
                .iter()
                .filter(|(_, conn)| {
                    !conn.closed && !conn.mux.is_destroyed() && conn.scopes.contains(&resolved)
                })
                .map(|(&conn_id, conn)| (conn_id, conn.mux.clone()))
                .collect::<Vec<_>>()
        };
        self.register_core(bee.bootstrap.core(), scope_id);
        self.register_core(&bee.local, scope_id);
        self.register_keys(
            &[bee.view.view().key(), bee.working_view.view().key()],
            scope_id,
        );
        let (weak, cores_of, scope) =
            (self.weak.clone(), Arc::downgrade(&bee), scope_id.to_owned());
        tokio::spawn(async move {
            while let (Some(rep), Some(bee)) = (weak.upgrade(), cores_of.upgrade()) {
                if rep.closing.load(Ordering::Acquire)
                    || bee.local.is_closed()
                    || rep.sync_bee_cores(&scope, &bee).await
                {
                    return;
                }
                drop((rep, bee));
                tokio::time::sleep(CORE_LIST_RETRY).await;
            }
        });
        for (conn_id, mux) in targets {
            if mux.is_destroyed() {
                continue;
            }
            bee.wakeup.add_stream(&mux);
            bee.wakeup.request_lookup();
            self.install_wakeup_router(conn_id, &mux);
        }
    }

    /// Registers every core currently held by `bee` (bootstrap, local, system, view, working_view,
    /// active writers) under `scope_id`. `false`: a core list could not be read, so cores may be
    /// missing. Can wait for a peer when the last block of a bee is not on disk; no lock of the
    /// `Autobee` is held then, as its updates need them.
    pub async fn sync_bee_cores(&self, scope_id: &str, bee: &Arc<Autobee>) -> bool {
        if self.closing.load(Ordering::Acquire) || scope_id.is_empty() {
            return true;
        }
        self.register_core(bee.bootstrap.core(), scope_id);
        self.register_core(&bee.local, scope_id);
        // Another task can hold the system lock while it waits for a block that only a core of the
        // list can bring, so the list of the saved head is read without that lock.
        let locked = async {
            let system = bee.system.lock().await.bee.clone();
            self.register_list(&system, scope_id).await
        };
        let saved = async {
            if let Some(key) = saved_system_key(bee) {
                self.register_keys(&[key], scope_id);
                if let Ok(system) = hyperbee::Bee::open(&bee.store, Some(key)).await {
                    self.register_list(&system, scope_id).await;
                }
            }
            std::future::pending::<bool>().await
        };
        let system = async {
            // A close ends the locked read, and that drops the session of the saved one.
            tokio::select! {
                read = locked => read,
                read = saved => read,
            }
        };
        let writers = async {
            let mut keys = Vec::new();
            let mut cores: Vec<Core> = Vec::new();
            {
                let writers = bee.writers.lock().await;
                for key in writers.keys() {
                    keys.push(key);
                    if let Some(writer) = writers.get(&key) {
                        cores.push(writer.core.core().clone());
                    }
                }
                keys.extend_from_slice(writers.pending.as_slice());
            }
            for core in &cores {
                self.register_core(core, scope_id);
            }
            self.register_keys(&keys, scope_id);
        };
        let (system, view, working_view, ()) = tokio::join!(
            system,
            self.register_list(bee.view.view(), scope_id),
            self.register_list(bee.working_view.view(), scope_id),
            writers,
        );
        system && view && working_view
    }

    /// Registers the core of `bee` and then the cores it names. `false`: the list was not read.
    async fn register_list(&self, bee: &hyperbee::Bee, scope_id: &str) -> bool {
        // First the bee itself: a peer can only send a missing block of a registered core.
        self.register_keys(&[bee.key()], scope_id);
        match bee.cores(false).await {
            Ok(cores) => {
                self.register_keys(&cores, scope_id);
                true
            }
            Err(_) => false,
        }
    }

    /// Lets `scope_id` open the cores of `keys`, and registers those that are open already.
    fn register_keys(&self, keys: &[[u8; 32]], scope_id: &str) {
        let wanted_discs: HashSet<[u8; 32]> = keys
            .iter()
            .map(|key| {
                self.register_key(*key, scope_id);
                hypercore::crypto::discovery_key(key)
            })
            .collect();
        for core in self.store.open_cores() {
            if wanted_discs.contains(core.discovery_key()) {
                self.register_core(&core, scope_id);
            }
        }
    }

    /// Renames `old_id` to `new_id`, preserving aliases, core registrations, wakeups, and active connections.
    pub fn rename_scope(&self, old_id: &str, new_id: &str) {
        if old_id.is_empty() || new_id.is_empty() || old_id == new_id {
            return;
        }
        let mut st = lock(&self.state);
        st.scope_aliases
            .insert(old_id.to_owned(), new_id.to_owned());
        for set in st.topic_scopes.values_mut() {
            if set.remove(old_id) {
                set.insert(new_id.to_owned());
            }
        }
        if let Some(old_cores) = st.scope_cores.remove(old_id) {
            let dest = st.scope_cores.entry(new_id.to_owned()).or_default();
            for (disc, cores) in old_cores {
                let entry = dest.entry(disc).or_default();
                for core in cores {
                    if !core.is_closed() && !entry.iter().any(|c| c.same_instance(&core)) {
                        entry.push(core);
                    }
                }
            }
        }
        for set in st.core_scopes.values_mut() {
            if set.remove(old_id) {
                set.insert(new_id.to_owned());
            }
        }
        if let Some(wakeup) = st.scope_wakeups.remove(old_id) {
            st.scope_wakeups.insert(new_id.to_owned(), wakeup);
        }
        if let Some(bees) = st.scope_bees.remove(old_id) {
            st.scope_bees
                .entry(new_id.to_owned())
                .or_default()
                .extend(bees);
        }
        for conn in st.conns.values_mut() {
            if conn.scopes.remove(old_id) {
                conn.scopes.insert(new_id.to_owned());
            }
            if conn.wakeup_scopes.remove(old_id) {
                conn.wakeup_scopes.insert(new_id.to_owned());
            }
        }
    }

    /// A `WakeupSwarm` for a connection this manager serves. Its `add_stream` pairs `wakeup` for
    /// every id until the router pairs again, so an open in between for a topic the swarm lacks
    /// goes through the router's logic instead of being rejected. Every swarm whose stream this
    /// manager's connections carry is made here.
    pub fn routed_wakeup_swarm(&self) -> Arc<WakeupSwarm> {
        let weak = self.weak.clone();
        Arc::new(WakeupSwarm::new(move |raw, mux| {
            if let (Some(manager), Ok(id)) = (weak.upgrade(), <[u8; 32]>::try_from(raw)) {
                manager.route_wakeup_open(mux_id(mux), mux, id);
            }
        }))
    }

    /// Returns or creates the per-scope `WakeupSwarm` and attaches it to connections sharing `scope_id`.
    pub fn wakeup_for(&self, scope_id: &str) -> Arc<WakeupSwarm> {
        let (wakeup, targets) = {
            let mut st = lock(&self.state);
            let resolved = st.resolve_scope(scope_id);
            if let Some(existing) = st.scope_wakeups.get(&resolved) {
                return existing.clone();
            }
            let wakeup = self.routed_wakeup_swarm();
            st.scope_wakeups.insert(resolved.clone(), wakeup.clone());
            let mut targets = Vec::new();
            for (&conn_id, conn) in &mut st.conns {
                if !conn.closed
                    && !conn.mux.is_destroyed()
                    && conn.scopes.contains(&resolved)
                    && conn.wakeup_scopes.insert(resolved.clone())
                {
                    targets.push((conn_id, conn.mux.clone()));
                }
            }
            (wakeup, targets)
        };
        for (conn_id, mux) in targets {
            if !mux.is_destroyed() {
                wakeup.add_stream(&mux);
                self.install_wakeup_router(conn_id, &mux);
            }
        }
        wakeup
    }

    /// Destroys the per-scope `WakeupSwarm` (e.g. when a followed channel hibernates).
    pub fn destroy_wakeup(&self, scope_id: &str) {
        let wakeup = {
            let mut st = lock(&self.state);
            let resolved = st.resolve_scope(scope_id);
            for conn in st.conns.values_mut() {
                conn.wakeup_scopes.remove(&resolved);
            }
            st.scope_wakeups.remove(&resolved)
        };
        if let Some(wakeup) = wakeup {
            wakeup.destroy();
        }
    }

    /// Attaches scoped replication to `mux` (replacing `Corestore::replicate(&mux)`).
    pub fn replicate_conn(self: &Arc<Self>, mux: &Mux, initial_topics: &[[u8; 32]]) -> u64 {
        let conn_id = mux_id(mux);
        let (already_attached, initial_scopes) = {
            let mut st = lock(&self.state);
            let initial = st.scopes_from_topics(initial_topics);
            if let Some(existing) = st.conns.get(&conn_id)
                && !existing.closed
            {
                let extra: Vec<String> = initial
                    .into_iter()
                    .filter(|scope| !existing.strict || existing.scopes.contains(scope))
                    .collect();
                (true, extra)
            } else {
                let mut conn = ConnState::new(mux.clone());
                if !initial.is_empty() && initial.iter().all(|s| is_strict_scope(s)) {
                    conn.strict = true;
                }
                st.conns.insert(conn_id, conn);
                (false, initial.into_iter().collect())
            }
        };

        if !already_attached {
            self.install_alpha_pairer(conn_id, mux);
            self.install_wakeup_router(conn_id, mux);
            self.watch_conn_close(conn_id, mux);
        }

        for scope_id in initial_scopes {
            self.grant_scope_by_id(conn_id, &scope_id);
        }
        conn_id
    }

    /// `attachSecondaryStore`: replicates an isolated Corestore (Account Sync) over a connection
    /// this manager already serves, and `add_wakeup_stream` registers the connection with the
    /// store's wakeup swarm `wakeup`. The wakeup pairs its protocol for every id, which would
    /// take every later `wakeup` open on the connection away from this manager, so the router
    /// pairs again afterwards and hands on the opens only the secondary store answers.
    ///
    /// The store is not given the connection with `Corestore::replicate`, which pairs
    /// `hypercore/alpha` for every id too. JS pairs both and takes the protocol back in the same
    /// tick, but here the mux reader runs on another thread: a remote open landing between the
    /// two pairs reached the secondary store, which rejected a channel core it does not hold,
    /// and the remote never opened that core again on the connection. So this manager's pairer
    /// stays the only one: the store's open cores, and those it opens later, go out on the
    /// connection, and remote opens of its stored cores reach `serve_secondary_open`. Returns
    /// `false` for a connection this manager does not serve.
    pub fn attach_secondary_store(
        self: &Arc<Self>,
        mux: &Mux,
        store: &Corestore,
        wakeup: &Arc<WakeupSwarm>,
        add_wakeup_stream: impl FnOnce(&Mux),
    ) -> bool {
        let conn_id = mux_id(mux);
        {
            let mut st = lock(&self.state);
            let Some(conn) = st.conns.get_mut(&conn_id) else {
                return false;
            };
            if conn.closed || mux.is_destroyed() {
                return false;
            }
            if !conn
                .secondaries
                .iter()
                .any(|held| Arc::ptr_eq(&held.wakeup, wakeup))
            {
                conn.secondaries.push(Secondary {
                    store: store.clone(),
                    wakeup: wakeup.clone(),
                });
            }
        }
        let mut opened = store.watch();
        for core in store.open_cores() {
            core.replicate(mux);
        }
        let task_mux = mux.clone();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    core = opened.recv() => match core {
                        Some(core) => core.replicate(&task_mux),
                        None => break,
                    },
                    () = task_mux.closed() => break,
                }
            }
        });
        match lock(&self.state).conns.get_mut(&conn_id) {
            Some(conn) if !conn.closed => conn.tasks.push(handle),
            _ => handle.abort(),
        }
        add_wakeup_stream(mux);
        self.install_wakeup_router(conn_id, mux);
        true
    }

    /// `detachSecondaryStore`: no connection hands opens on to this secondary store any more.
    pub fn detach_secondary_store(&self, wakeup: &Arc<WakeupSwarm>) {
        let mut st = lock(&self.state);
        for conn in st.conns.values_mut() {
            conn.secondaries
                .retain(|held| !Arc::ptr_eq(&held.wakeup, wakeup));
        }
    }

    /// Marks an unscoped connection as strict for `scope_id`. Returns whether the connection had
    /// no scope, and so is now kept to `scope_id`.
    pub fn mark_strict_if_unscoped(&self, mux: &Mux, scope_id: &str) -> bool {
        let conn_id = mux_id(mux);
        let mut st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        let Some(conn) = st.conns.get_mut(&conn_id) else {
            return false;
        };
        if conn.closed || !conn.scopes.is_empty() {
            return false;
        }
        conn.strict = true;
        conn.scopes.insert(resolved);
        true
    }

    /// `withCoreHeld(key)`: while the returned hold lives, no peer's request opens the core
    /// named by `key`. The future resolves once the weak opens already in flight have finished;
    /// a purge of a core peers can request runs under it.
    pub fn hold_core(&self, key: &[u8; 32]) -> impl Future<Output = CoreHold> + Send + 'static {
        self.holds.hold(hypercore::crypto::discovery_key(key))
    }

    /// Marks an unscoped connection as strictly `search`-only.
    pub fn mark_search_only_conn(&self, mux: &Mux) {
        self.mark_strict_if_unscoped(mux, "search");
    }

    /// True when the connection is strictly limited to `"search"` and no other scope.
    pub fn is_search_only_conn(&self, mux: &Mux) -> bool {
        let conn_id = mux_id(mux);
        let st = lock(&self.state);
        st.conns.get(&conn_id).is_some_and(|conn| {
            !conn.closed && conn.strict && conn.scopes.len() == 1 && conn.scopes.contains("search")
        })
    }

    /// True when the connection holds `scope_id`.
    pub fn conn_has_scope(&self, mux: &Mux, scope_id: &str) -> bool {
        let conn_id = mux_id(mux);
        let st = lock(&self.state);
        let resolved = st.resolve_scope(scope_id);
        st.conns
            .get(&conn_id)
            .is_some_and(|conn| !conn.closed && conn.scopes.contains(&resolved))
    }

    /// Grants `scope_id` on an already-attached connection.
    pub fn grant_scope(&self, mux: &Mux, scope_id: &str) {
        self.grant_scope_by_id(mux_id(mux), scope_id);
    }

    /// Grants every non-strict scope (channels/watches — never `search` or `meta:*`) on an
    /// explicit direct connection (`dial_direct` without mDNS topic exchange) so the dialer
    /// initiates channel opens while the remote side still admits only proved 256-bit topics.
    pub fn grant_non_strict_scopes(&self, mux: &Mux) {
        let conn_id = mux_id(mux);
        let scopes: Vec<String> = {
            let st = lock(&self.state);
            let mut out = HashSet::new();
            for set in st.topic_scopes.values() {
                for raw in set {
                    let resolved = st.resolve_scope(raw);
                    if !is_strict_scope(&resolved) {
                        out.insert(resolved);
                    }
                }
            }
            out.into_iter().collect()
        };
        for scope in scopes {
            self.grant_scope_by_id(conn_id, &scope);
        }
    }

    /// Grants scopes corresponding to locally discovered `topics` (Swarm / LAN / private overlay),
    /// upgrading a connection out of strict search-only mode when a non-strict scope is shared.
    /// Each scope goes in under the same lock as the strictness that it decides, so a grant that
    /// runs at the same time sees it; the mux work runs after the lock.
    pub fn grant_topics_on_conn(&self, mux: &Mux, topics: &[[u8; 32]]) {
        let conn_id = mux_id(mux);
        let effects: Vec<GrantEffects> = {
            let mut st = lock(&self.state);
            let scopes = st.scopes_from_topics(topics);
            let mut effects = Vec::new();
            for scope in &scopes {
                let Some(conn) = st.conns.get_mut(&conn_id) else {
                    return;
                };
                if conn.closed {
                    return;
                }
                if !is_strict_scope(scope) {
                    conn.strict = false;
                } else if !has_non_strict_scope(&conn.scopes) {
                    conn.strict = true;
                }
                if let Some(grant) = self.prepare_grant_locked(&mut st, conn_id, scope) {
                    effects.push(grant);
                }
            }
            effects
        };
        for grant in effects {
            self.apply_grant_effects(conn_id, grant);
        }
    }

    /// Allows a single core (by 32-byte public key) on a specific connection.
    pub fn allow_core_on_conn(&self, mux: &Mux, key: [u8; 32]) {
        self.allow_disc_on_conn(mux, hypercore::crypto::discovery_key(&key));
    }

    /// Allows a single core (by 32-byte discovery key) on a specific connection.
    pub fn allow_disc_on_conn(&self, mux: &Mux, disc_key: [u8; 32]) {
        let conn_id = mux_id(mux);
        let live = {
            let mut st = lock(&self.state);
            let Some(conn) = st.conns.get_mut(&conn_id) else {
                return;
            };
            if conn.closed || conn.mux.is_destroyed() {
                return;
            }
            conn.allowed_disc.insert(disc_key);
            st.find_live_core(&disc_key)
        };
        if let Some(core) = live
            && !mux.is_destroyed()
            && !core.is_closed()
        {
            core.replicate(mux);
        }
    }

    /// Stops all watchers, pairers, and per-scope wakeups.
    pub fn close(&self) {
        let wakeups = {
            let mut st = lock(&self.state);
            if let Some(watcher) = st.watcher.take() {
                watcher.abort();
            }
            for conn in st.conns.values_mut() {
                conn.cleanup();
            }
            st.conns.clear();
            st.unscoped_cores.clear();
            st.scope_wakeups.drain().map(|(_, w)| w).collect::<Vec<_>>()
        };
        for wakeup in wakeups {
            wakeup.destroy();
        }
    }

    fn grant_scope_by_id(&self, conn_id: u64, raw_scope: &str) {
        let effects = {
            let mut st = lock(&self.state);
            self.prepare_grant_locked(&mut st, conn_id, raw_scope)
        };
        if let Some(effects) = effects {
            self.apply_grant_effects(conn_id, effects);
        }
    }

    fn prepare_grant_locked(
        &self,
        st: &mut State,
        conn_id: u64,
        raw_scope: &str,
    ) -> Option<GrantEffects> {
        if raw_scope.is_empty() {
            return None;
        }
        let scope_id = st.resolve_scope(raw_scope);
        let (mux, already_had_scope, need_wakeup) = {
            let conn = st.conns.get_mut(&conn_id)?;
            if conn.closed || conn.mux.is_destroyed() {
                return None;
            }
            let had = !conn.scopes.insert(scope_id.clone());
            let need_wakeup = !conn.wakeup_scopes.contains(&scope_id);
            (conn.mux.clone(), had, need_wakeup)
        };
        let mut wakeups = Vec::new();
        let mut bees = Vec::new();
        if need_wakeup {
            if let Some(wakeup) = st.scope_wakeups.get(&scope_id).cloned() {
                wakeups.push(wakeup);
            }
            bees = st.live_bees_for_scope(&scope_id);
            if (!wakeups.is_empty() || !bees.is_empty())
                && let Some(conn) = st.conns.get_mut(&conn_id)
            {
                conn.wakeup_scopes.insert(scope_id.clone());
            }
        }
        let cores = if already_had_scope {
            Vec::new()
        } else {
            st.live_cores_for_scope(&scope_id)
        };
        let reinstall_router = !wakeups.is_empty() || !bees.is_empty();
        Some(GrantEffects {
            mux,
            wakeups,
            bees,
            cores,
            reinstall_router,
        })
    }

    fn apply_grant_effects(&self, conn_id: u64, effects: GrantEffects) {
        if effects.mux.is_destroyed() {
            return;
        }
        for wakeup in &effects.wakeups {
            wakeup.add_stream(&effects.mux);
        }
        for bee in &effects.bees {
            bee.wakeup.add_stream(&effects.mux);
            bee.wakeup.request_lookup();
        }
        if effects.reinstall_router {
            self.install_wakeup_router(conn_id, &effects.mux);
        }
        for core in &effects.cores {
            if !core.is_closed() && !effects.mux.is_destroyed() {
                core.replicate(&effects.mux);
            }
        }
    }

    fn install_alpha_pairer(self: &Arc<Self>, conn_id: u64, mux: &Mux) {
        let mut requests = mux.pair(ALPHA_PROTOCOL, None);
        let weak = self.weak.clone();
        let mux = mux.clone();
        let handle = tokio::spawn(async move {
            while let Some(req) = requests.recv().await {
                let Some(manager) = weak.upgrade() else {
                    break;
                };
                if manager.closing.load(Ordering::Acquire) || mux.is_destroyed() {
                    break;
                }
                manager.on_alpha_pair(conn_id, &mux, req).await;
            }
        });
        if let Some(conn) = lock(&self.state).conns.get_mut(&conn_id) {
            conn.tasks.push(handle);
        } else {
            handle.abort();
        }
    }

    fn install_wakeup_router(&self, conn_id: u64, mux: &Mux) {
        if mux.is_destroyed() || self.closing.load(Ordering::Acquire) {
            return;
        }
        let mut requests = mux.pair(WAKEUP_PROTOCOL, None);
        let weak = self.weak.clone();
        let mux = mux.clone();
        let handle = tokio::spawn(async move {
            while let Some(req) = requests.recv().await {
                let Some(manager) = weak.upgrade() else {
                    break;
                };
                if manager.closing.load(Ordering::Acquire) || mux.is_destroyed() {
                    break;
                }
                manager.on_wakeup_pair(conn_id, &mux, req);
            }
        });
        let mut st = lock(&self.state);
        if let Some(conn) = st.conns.get_mut(&conn_id) {
            // The previous router stops by itself once it has answered the opens already handed
            // to it: aborting it would drop them, and a dropped request rejects the remote's open.
            if let Some(prev) = conn.wakeup_router.replace(handle) {
                conn.tasks.retain(|task| !task.is_finished());
                conn.tasks.push(prev);
            }
        } else {
            handle.abort();
        }
    }

    fn watch_conn_close(self: &Arc<Self>, conn_id: u64, mux: &Mux) {
        let weak = self.weak.clone();
        let mux = mux.clone();
        tokio::spawn(async move {
            mux.closed().await;
            let Some(manager) = weak.upgrade() else {
                return;
            };
            let mut st = lock(&manager.state);
            if let Some(mut conn) = st.conns.remove(&conn_id) {
                conn.cleanup();
            }
        });
    }

    /// Keeps `req` alive until the topic's channel opened, so the open pairs with
    /// `info.incoming`; dropping it first rejects the remote's open.
    fn on_wakeup_pair(&self, conn_id: u64, mux: &Mux, req: PairRequest) {
        if let Some(id) = req
            .id
            .as_deref()
            .and_then(|raw| <[u8; 32]>::try_from(raw).ok())
        {
            self.route_wakeup_open(conn_id, mux, id);
        }
        drop(req);
    }

    /// Answers a remote open of wakeup topic `id` on `mux`, while the caller holds its request.
    fn route_wakeup_open(&self, conn_id: u64, mux: &Mux, id: [u8; 32]) {
        let secondary = {
            let st = lock(&self.state);
            (!st.topic_scopes.contains_key(&id)).then(|| {
                st.conns
                    .get(&conn_id)
                    .filter(|conn| !conn.closed)
                    .map(|conn| {
                        conn.secondaries
                            .iter()
                            .map(|held| held.wakeup.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            })
        };
        if let Some(wakeups) = secondary {
            // `secWake.addStream(stream)`: a secondary swarm's session answers its own topic.
            // Opening the session's channel pairs it with `req`, so `req` lives until then.
            for wakeup in wakeups {
                for session in wakeup.get_sessions_by_id(&id) {
                    session.add_stream(mux);
                }
            }
            return;
        }
        let (effects, repairs) = {
            let mut st = lock(&self.state);
            let Some(raw_scopes) = st.topic_scopes.get(&id).cloned() else {
                return;
            };
            let mut effects_list = Vec::new();
            let mut repairs = Vec::new();
            for raw_scope in raw_scopes {
                let scope_id = st.resolve_scope(&raw_scope);
                let is_meta = is_meta_scope(&scope_id);
                if is_strict_scope(&scope_id) && !is_meta {
                    continue;
                }
                let Some(conn) = st.conns.get_mut(&conn_id) else {
                    return;
                };
                if conn.closed || conn.mux.is_destroyed() {
                    return;
                }
                if conn.strict
                    && !conn.scopes.contains(&scope_id)
                    && !scope_id.starts_with("channel:")
                    && !is_meta
                {
                    continue;
                }
                if is_meta && !has_non_strict_scope(&conn.scopes) {
                    conn.strict = true;
                }
                if conn.scopes.contains(&scope_id) && conn.wakeup_scopes.contains(&scope_id) {
                    if let Some(wakeup) = st.scope_wakeups.get(&scope_id).cloned() {
                        repairs.push(wakeup);
                    }
                    continue;
                }
                if let Some(effects) = self.prepare_grant_locked(&mut st, conn_id, &scope_id) {
                    effects_list.push(effects);
                }
            }
            (effects_list, repairs)
        };
        let mut swarms: Vec<Arc<WakeupSwarm>> = effects
            .iter()
            .flat_map(|effects| effects.wakeups.iter().cloned())
            .collect();
        for effects in effects {
            self.apply_grant_effects(conn_id, effects);
        }
        let mut repaired = false;
        for wakeup in repairs {
            if !mux.is_destroyed() {
                wakeup.add_stream(mux);
                repaired = true;
            }
            swarms.push(wakeup);
        }
        if repaired {
            self.install_wakeup_router(conn_id, mux);
        }
        // The router took the swarm's own pairer, which opens a topic it holds when the remote
        // asks (JS `_onpair`). `add_stream` opens only active topics, and nothing on a stream it
        // already holds, so the router opens the asked topic itself.
        for wakeup in swarms {
            for session in wakeup.get_sessions_by_id(&id) {
                if mux.is_destroyed() {
                    return;
                }
                session.add_stream(mux);
            }
        }
    }

    fn admit_direct_topic_scopes(
        &self,
        st: &mut State,
        conn_id: u64,
        disc: &[u8; 32],
        allow_channel: bool,
    ) -> (bool, Vec<GrantEffects>) {
        let Some(raw_scopes) = st.topic_scopes.get(disc).cloned() else {
            return (false, Vec::new());
        };
        let mut admitted = false;
        let mut effects_list = Vec::new();
        for raw_scope in raw_scopes {
            let scope_id = st.resolve_scope(&raw_scope);
            let is_meta = is_meta_scope(&scope_id);
            if !is_meta && (!allow_channel || is_strict_scope(&scope_id)) {
                continue;
            }
            let Some(conn) = st.conns.get_mut(&conn_id) else {
                break;
            };
            if conn.strict && !scope_id.starts_with("channel:") && !is_meta {
                continue;
            }
            if is_meta && !has_non_strict_scope(&conn.scopes) {
                conn.strict = true;
            }
            if let Some(effects) = self.prepare_grant_locked(st, conn_id, &scope_id) {
                effects_list.push(effects);
            }
            admitted = true;
        }
        (admitted, effects_list)
    }

    fn authorize_disc(
        &self,
        st: &mut State,
        conn_id: u64,
        disc: [u8; 32],
    ) -> (bool, Vec<GrantEffects>) {
        let Some(conn) = st.conns.get_mut(&conn_id) else {
            return (false, Vec::new());
        };
        if conn.closed || conn.mux.is_destroyed() {
            return (false, Vec::new());
        }
        conn.remote_offered.insert(disc);
        if conn.allowed_disc.contains(&disc) {
            return (true, Vec::new());
        }
        if let Some(scopes) = st.core_scopes.get(&disc).cloned() {
            if scopes.iter().any(|scope| conn.scopes.contains(scope)) {
                return (true, Vec::new());
            }
            let (admitted, effects) = self.admit_direct_topic_scopes(st, conn_id, &disc, true);
            if admitted {
                return (true, effects);
            }
            let Some(conn) = st.conns.get_mut(&conn_id) else {
                return (false, Vec::new());
            };
            if conn.strict {
                return (false, Vec::new());
            }
            if scopes.iter().any(|scope| !is_strict_scope(scope)) {
                conn.allowed_disc.insert(disc);
                return (true, Vec::new());
            }
            return (false, Vec::new());
        }
        let (admitted, effects) = self.admit_direct_topic_scopes(st, conn_id, &disc, false);
        if admitted {
            return (true, effects);
        }
        let is_unscoped_live = st.unscoped_cores.contains_key(&disc);
        let Some(conn) = st.conns.get_mut(&conn_id) else {
            return (false, Vec::new());
        };
        if !conn.strict && (conn.scopes.is_empty() || is_unscoped_live) {
            if is_unscoped_live {
                conn.allowed_disc.insert(disc);
            }
            return (true, Vec::new());
        }
        (false, Vec::new())
    }

    async fn on_alpha_pair(&self, conn_id: u64, mux: &Mux, req: PairRequest) {
        let Some(disc) = req
            .id
            .as_deref()
            .and_then(|raw| <[u8; 32]>::try_from(raw).ok())
        else {
            return;
        };
        if let Some(req) = self.serve_alpha_open(conn_id, mux, disc, req).await {
            self.serve_secondary_open(conn_id, mux, disc, req).await;
        }
    }

    /// `onDiscoveryKey`'s secondary half: a core only a secondary store holds opens there.
    async fn serve_secondary_open(
        &self,
        conn_id: u64,
        mux: &Mux,
        disc: [u8; 32],
        req: PairRequest,
    ) {
        let stores: Vec<Corestore> = lock(&self.state)
            .conns
            .get(&conn_id)
            .filter(|conn| !conn.closed)
            .map(|conn| {
                conn.secondaries
                    .iter()
                    .map(|held| held.store.clone())
                    .collect()
            })
            .unwrap_or_default();
        for store in stores {
            let opts = StoreGetOptions {
                discovery_key: Some(disc),
                inactive: true,
                ..StoreGetOptions::default()
            };
            let Ok(session) = store.get(opts).await else {
                continue;
            };
            if self.closing.load(Ordering::Acquire) || mux.is_destroyed() || !req.is_wanted() {
                session.close();
                return;
            }
            session.core().replicate_paired(mux, req);
            let mut st = lock(&self.state);
            if let Some(conn) = st.conns.get_mut(&conn_id)
                && !conn.closed
            {
                conn.weak_sessions.push(session);
            } else {
                session.close();
            }
            return;
        }
    }

    /// Serves `req` from the main store. Returns it when the main store does not hold the core,
    /// so a secondary store may.
    async fn serve_alpha_open(
        &self,
        conn_id: u64,
        mux: &Mux,
        disc: [u8; 32],
        req: PairRequest,
    ) -> Option<PairRequest> {
        let (authorized, effects, live) = {
            let mut st = lock(&self.state);
            let (ok, effects) = self.authorize_disc(&mut st, conn_id, disc);
            let live = ok.then(|| st.find_live_core(&disc)).flatten();
            (ok, effects, live)
        };
        for effect in effects {
            self.apply_grant_effects(conn_id, effect);
        }
        if !req.is_wanted() {
            return None;
        }
        if !authorized {
            return Some(req);
        }
        if let Some(core) = live
            && !core.is_closed()
        {
            core.replicate_paired(mux, req);
            return None;
        }
        // `openWeakCore`: a core under a purge's hold gets no new session, not even one that
        // shares a session still open. The check and the open's registration are one step, so
        // a purge either refuses this open or waits until it is served or closed.
        let opening = self.holds.begin_open(disc)?;
        if let Some(core) = self
            .store
            .open_cores()
            .into_iter()
            .find(|core| core.discovery_key() == &disc && !core.is_closed())
        {
            if opening.unheld() {
                core.replicate_paired(mux, req);
            }
            return None;
        }
        // Core is closed at rest on disk: open an inactive session only if stored locally.
        let opts = StoreGetOptions {
            discovery_key: Some(disc),
            inactive: true,
            ..StoreGetOptions::default()
        };
        let opened = self.store.get(opts).await;
        let unheld = opening.unheld();
        let Ok(session) = opened else {
            return Some(req);
        };
        if !unheld || self.closing.load(Ordering::Acquire) || mux.is_destroyed() || !req.is_wanted()
        {
            session.close();
            return None;
        }
        session.core().replicate_paired(mux, req);
        let mut st = lock(&self.state);
        if let Some(conn) = st.conns.get_mut(&conn_id)
            && !conn.closed
        {
            conn.weak_sessions.push(session);
        } else {
            session.close();
        }
        None
    }

    async fn on_store_watch(&self, core: Core) {
        if self.closing.load(Ordering::Acquire) || core.is_closed() {
            return;
        }
        let disc = *core.discovery_key();
        let known_scopes: Vec<String> = {
            let st = lock(&self.state);
            st.core_scopes
                .get(&disc)
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default()
        };
        if !known_scopes.is_empty() {
            for scope in known_scopes {
                self.register_core(&core, &scope);
            }
            return;
        }
        // Check if an open Autobee owns this dynamically opened core (remote writer / view).
        let candidate_bees: Vec<(String, Arc<Autobee>)> = {
            let mut st = lock(&self.state);
            let mut out = Vec::new();
            for (scope, list) in &mut st.scope_bees {
                list.retain(|weak| match weak.upgrade() {
                    Some(bee) => {
                        out.push((scope.clone(), bee));
                        true
                    }
                    None => false,
                });
            }
            out
        };
        let key = *core.key();
        for (scope, bee) in candidate_bees {
            if self.bee_owns_core(&bee, &key).await {
                self.register_core(&core, &scope);
                return;
            }
        }
        // Unscoped ad-hoc core: replicate ONLY on unscoped non-strict direct connections
        // or connections that already sent a PairRequest for this discovery key.
        let muxes = {
            let mut st = lock(&self.state);
            if let Some(scopes) = st.core_scopes.get(&disc).cloned() {
                drop(st);
                for scope in scopes {
                    self.register_core(&core, &scope);
                }
                return;
            }
            st.unscoped_cores.retain(|_, c| !c.is_closed());
            st.unscoped_cores.insert(disc, core.clone());
            st.conns
                .values()
                .filter(|conn| {
                    !conn.closed
                        && !conn.mux.is_destroyed()
                        && !conn.strict
                        && (conn.scopes.is_empty()
                            || conn.allowed_disc.contains(&disc)
                            || conn.remote_offered.contains(&disc))
                })
                .map(|conn| conn.mux.clone())
                .collect::<Vec<_>>()
        };
        for mux in muxes {
            if !mux.is_destroyed() && !core.is_closed() {
                core.replicate(&mux);
            }
        }
    }

    async fn bee_owns_core(&self, bee: &Arc<Autobee>, key: &[u8; 32]) -> bool {
        if bee.bootstrap.key() == key
            || bee.local.key() == key
            || &bee.view.view().key() == key
            || &bee.working_view.view().key() == key
        {
            return true;
        }
        let writers = bee.writers.lock().await;
        writers.get(key).is_some() || writers.pending.contains(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mux_pair() -> (Mux, Mux) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let initiator = Mux::new(
            ar,
            aw,
            StreamInfo {
                is_initiator: true,
                ..StreamInfo::default()
            },
        );
        (initiator, Mux::new(br, bw, StreamInfo::default()))
    }

    /// One grant that carries a strict scope and a shared one leaves the connection open to the
    /// shared scope. Scopes go in name order, so the bucket goes before the meta scope: the
    /// order in which a strictness check that ran before the scopes went in left the connection
    /// strict.
    #[tokio::test]
    async fn a_grant_with_a_shared_scope_leaves_the_connection_not_strict() {
        let storage = tempfile::tempdir().expect("tempdir");
        let replication = ScopedReplication::new(
            Corestore::open(storage.path()).expect("corestore"),
            Arc::new(AtomicBool::new(false)),
        );
        let shared = [1u8; 32];
        let meta = [2u8; 32];
        replication.register_topic(shared, "bucket:ab");
        replication.register_topic(meta, "meta:cd");
        let (mux, _remote) = mux_pair();
        let conn_id = replication.replicate_conn(&mux, &[]);
        replication.grant_topics_on_conn(&mux, &[meta, shared]);
        let strict = lock(&replication.state)
            .conns
            .get(&conn_id)
            .map(|conn| conn.strict);
        assert_eq!(
            strict,
            Some(false),
            "a connection with a shared scope is not strict"
        );
        replication.close();
    }

    fn handshaken_mux_pair() -> (Mux, Mux) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let info = |initiator| StreamInfo {
            is_initiator: initiator,
            remote_public_key: Some(if initiator { [2; 32] } else { [1; 32] }),
            handshake_hash: Some([7; 64]),
        };
        (Mux::new(ar, aw, info(true)), Mux::new(br, bw, info(false)))
    }

    async fn first_block(session: &Session) -> Vec<u8> {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            session.get(0, hypercore::GetOptions::default()),
        )
        .await
        .expect("block 0 arrives within 10 s")
        .expect("read block 0")
        .expect("block 0 present")
        .to_vec()
    }

    /// Account Sync attaches its own store and wakeup to a connection after this manager did.
    /// Both pair their protocol for every id, yet the remote's later opens of a channel core and
    /// of the channel's wakeup topic still reach this manager, while the account store keeps
    /// serving its own cores and wakeup topics. Before, the account's pairers took every later
    /// open, so a linked device that joined after Account Sync never got the channel.
    #[tokio::test]
    async fn an_account_store_on_a_connection_leaves_the_channel_reachable() {
        let main_dir = tempfile::tempdir().expect("tempdir");
        let main = Corestore::open(main_dir.path()).expect("main corestore");
        let replication = ScopedReplication::new(main.clone(), Arc::new(AtomicBool::new(false)));
        let channel = main
            .get(StoreGetOptions::name("channel"))
            .await
            .expect("channel core");
        channel.append(&[b"catalog"]).await.expect("append catalog");
        let channel_topic = [9u8; 32];
        replication.register_core(channel.core(), "channel:ab");
        replication.register_topic(channel_topic, "channel:ab");

        let account_dir = tempfile::tempdir().expect("tempdir");
        let account = Corestore::open(account_dir.path()).expect("account corestore");
        let account_core = account
            .get(StoreGetOptions::name("account"))
            .await
            .expect("account core");
        account_core
            .append(&[b"devices"])
            .await
            .expect("append devices");
        let account_wakeup = Arc::new(WakeupSwarm::new(|_, _| {}));
        // Inactive, so adding the stream opens nothing and the remote's open needs the router.
        let account_session = account_wakeup.session(
            [5; 32],
            protomux_wakeup::SessionHandlers {
                active: false,
                ..Default::default()
            },
        );

        let (local, remote) = handshaken_mux_pair();
        let conn_id = replication.replicate_conn(&local, &[]);
        assert!(
            replication.attach_secondary_store(&local, &account, &account_wakeup, |mux| {
                account_wakeup.add_stream(mux)
            })
        );
        local.ready();

        let remote_dir = tempfile::tempdir().expect("tempdir");
        let remote_store = Corestore::open(remote_dir.path()).expect("remote corestore");
        let remote_channel = remote_store
            .get(StoreGetOptions::key(*channel.key()))
            .await
            .expect("remote channel core");
        let remote_account = remote_store
            .get(StoreGetOptions::key(*account_core.key()))
            .await
            .expect("remote account core");
        remote_channel.core().replicate(&remote);
        remote_account.core().replicate(&remote);
        let remote_wakeup = WakeupSwarm::new(|_, _| {});
        let channel_wakeup = remote_wakeup.session(
            [6; 32],
            protomux_wakeup::SessionHandlers {
                discovery_key: Some(channel_topic),
                ..Default::default()
            },
        );
        let remote_account_wakeup = remote_wakeup.session([5; 32], Default::default());
        channel_wakeup.add_stream(&remote);
        remote_account_wakeup.add_stream(&remote);
        remote.ready();

        assert_eq!(first_block(&remote_channel).await, b"catalog");
        assert_eq!(first_block(&remote_account).await, b"devices");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let granted = lock(&replication.state)
                .conns
                .get(&conn_id)
                .is_some_and(|conn| conn.scopes.contains("channel:ab"));
            if granted && !account_session.peers().is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "channel wakeup granted: {granted}; account wakeup peers: {}",
                account_session.peers().len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        replication.close();
    }

    /// A remote open of a channel core that lands while Account Sync attaches its store still
    /// reaches the channel. Before, the account store paired `hypercore/alpha` for every id
    /// until this manager paired again, and rejected an open in between for a core it does not
    /// hold, so the remote never got the channel over that connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_channel_open_while_an_account_store_attaches_still_reaches_the_channel() {
        let main_dir = tempfile::tempdir().expect("tempdir");
        let main = Corestore::open(main_dir.path()).expect("main corestore");
        let replication = ScopedReplication::new(main.clone(), Arc::new(AtomicBool::new(false)));
        let channel = main
            .get(StoreGetOptions::name("channel"))
            .await
            .expect("channel core");
        channel.append(&[b"catalog"]).await.expect("append catalog");
        replication.register_core(channel.core(), "channel:ab");

        let account_dir = tempfile::tempdir().expect("tempdir");
        let account = Corestore::open(account_dir.path()).expect("account corestore");
        let account_wakeup = Arc::new(WakeupSwarm::new(|_, _| {}));

        let (local, remote) = handshaken_mux_pair();
        replication.replicate_conn(&local, &[]);
        local.ready();
        remote.ready();
        let remote_dir = tempfile::tempdir().expect("tempdir");
        let remote_store = Corestore::open(remote_dir.path()).expect("remote corestore");
        let remote_channel = remote_store
            .get(StoreGetOptions::key(*channel.key()))
            .await
            .expect("remote channel core");

        let runtime = tokio::runtime::Handle::current();
        let mut answered = false;
        assert!(
            replication.attach_secondary_store(&local, &account, &account_wakeup, |mux| {
                account_wakeup.add_stream(mux);
                // The remote opens the channel core in the middle of the attach.
                remote_channel.core().replicate(&remote);
                let block = tokio::task::block_in_place(|| {
                    runtime.block_on(tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        remote_channel.get(0, hypercore::GetOptions::default()),
                    ))
                });
                answered = matches!(block, Ok(Ok(Some(_))));
            })
        );
        assert!(
            answered,
            "the channel core opened during the attach replicates"
        );
        assert_eq!(first_block(&remote_channel).await, b"catalog");
        replication.close();
    }

    /// A remote open of a wakeup topic this manager holds gets its channel while the router, not
    /// the topic's swarm, holds the `wakeup` pairer, even with the topic inactive here (as the
    /// swarm's own pairer answers it). Before, the router only added the stream again, which
    /// opens active topics and nothing on a stream the swarm already holds, so it rejected the
    /// open and the remote's lookups and claims never reached this device.
    #[tokio::test]
    async fn a_remote_wakeup_open_reaches_a_topic_the_router_holds() {
        let storage = tempfile::tempdir().expect("tempdir");
        let replication = ScopedReplication::new(
            Corestore::open(storage.path()).expect("corestore"),
            Arc::new(AtomicBool::new(false)),
        );
        let topic = [9u8; 32];
        replication.register_topic(topic, "channel:ab");
        let wakeup = replication.wakeup_for("channel:ab");
        let session = wakeup.session(
            [6; 32],
            protomux_wakeup::SessionHandlers {
                discovery_key: Some(topic),
                active: false,
                ..Default::default()
            },
        );
        let (local, remote) = handshaken_mux_pair();
        replication.replicate_conn(&local, &[topic]);
        local.ready();

        let remote_wakeup = WakeupSwarm::new(|_, _| {});
        let remote_session = remote_wakeup.session(
            [6; 32],
            protomux_wakeup::SessionHandlers {
                discovery_key: Some(topic),
                ..Default::default()
            },
        );
        remote_session.add_stream(&remote);
        remote.ready();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while session.peers().is_empty() || remote_session.peers().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the remote's wakeup open got a channel: local peers {}, remote peers {}",
                session.peers().len(),
                remote_session.peers().len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        replication.close();
    }

    /// Every wakeup swarm a connection carries holds the connection's `wakeup` pairer between its
    /// `add_stream` and the router pairing again. A remote open landing then for a channel topic
    /// that swarm lacks still opens the channel's wakeup. Before, the swarm dropped the open,
    /// which rejected it, and the remote's claim and lookups never reached this device.
    #[tokio::test]
    async fn a_wakeup_open_while_any_swarm_holds_the_pairer_still_reaches_the_channel() {
        type Make = fn(&Arc<ScopedReplication>) -> Arc<WakeupSwarm>;
        let users: [(&str, Make); 2] = [
            ("another scope's swarm (wakeup_for)", |replication| {
                replication.wakeup_for("channel:cd")
            }),
            ("Account Sync's swarm (account.rs)", |replication| {
                replication.routed_wakeup_swarm()
            }),
        ];
        let mut missed = Vec::new();
        for (user, make) in users {
            let storage = tempfile::tempdir().expect("tempdir");
            let replication = ScopedReplication::new(
                Corestore::open(storage.path()).expect("corestore"),
                Arc::new(AtomicBool::new(false)),
            );
            let topic = [9u8; 32];
            replication.register_topic(topic, "channel:ab");
            let channel_session = replication.wakeup_for("channel:ab").session(
                [6; 32],
                protomux_wakeup::SessionHandlers {
                    discovery_key: Some(topic),
                    ..Default::default()
                },
            );
            let holder = make(&replication);
            let _holder_session = holder.session([5; 32], Default::default());

            let (local, remote) = handshaken_mux_pair();
            replication.replicate_conn(&local, &[]);
            // The swarm's `add_stream` without the router pairing again: the window, held open.
            holder.add_stream(&local);
            local.ready();

            let remote_wakeup = WakeupSwarm::new(|_, _| {});
            let remote_session = remote_wakeup.session(
                [6; 32],
                protomux_wakeup::SessionHandlers {
                    discovery_key: Some(topic),
                    ..Default::default()
                },
            );
            remote_session.add_stream(&remote);
            remote.ready();

            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
            while channel_session.peers().is_empty() || remote_session.peers().is_empty() {
                if tokio::time::Instant::now() >= deadline {
                    missed.push(user);
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            replication.close();
        }
        assert!(
            missed.is_empty(),
            "the channel's wakeup open was dropped while these swarms held the pairer: {missed:?}"
        );
    }
}
