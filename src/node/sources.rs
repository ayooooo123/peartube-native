//! `src/node/sources.js`: the followed-channel pool.
//!
//! At most `activeSourceCap` Autobees stay open; the rest serve their persisted snapshot until the
//! rotator wakes them. Every scan merges into the record so a partially applied view can never wipe
//! titles the node already proved.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use autobee::Autobee;
use autobee::types::Key;
use corestore::Corestore;
use hyperbee::Bee;
use serde_json::{Value, json};

use super::api::{DiscoveredSource, Removed, Source, SourceObject, SourceSpec};
use super::apply::Apply;
use super::key_order::KeyOrder;
use super::local_db::{LocalDb, LocalDbError};
use super::replication::ScopedReplication;
use crate::protocol::{clean_text, decode_op, is_system_view_key};

/// Maximum concurrent followed-channel wake/refresh tasks on mobile/desktop worklets.
const WORKLET_SYNC_CONCURRENCY: usize = 4;
/// Maximum concurrent followed-channel wake/refresh tasks on relay nodes.
const RELAY_SYNC_CONCURRENCY: usize = 8;

/// A view read waits at most this long for one block (`createReadStream({ timeout: 5_000 })`).
/// A landed view can be sparse where nobody serves its blocks: the read ends instead of letting
/// `search()` or the rotation tick wait for a block that never arrives.
const SCAN_TIMEOUT: Duration = Duration::from_secs(5);
/// `swarm.flush()` races this cap, so a refresh never waits on a topic nobody answers.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(3);
/// A forced refresh flushes the swarm at most this often, across every channel.
const FLUSH_INTERVAL_MS: u64 = 10_000;

/// `swarm.flush()` raced with a 3 s cap; `None` for private routing, whose channels are not
/// announced or looked up on the public DHT.
pub type FlushHook = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// `ctx.net.leaveOverlayTopic(id)`: the unfollow's cleanup goes on once it ended.
pub type LeaveTopicHook =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// `ctx.channel.releaseLanding(channelHex, { purge })`.
pub type ReleaseLandingHook =
    Arc<dyn Fn(String, bool) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// `ctx.identity.addAccessKey({ channel, epoch, key })`.
pub type AccessKeyHook = Arc<
    dyn Fn(String, u64, String) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// A channel-view scan's failure: a block that never arrived keeps the previous snapshot.
#[derive(Debug)]
pub enum ScanError {
    Timeout,
    Bee(hyperbee::Error),
}

impl From<hyperbee::Error> for ScanError {
    fn from(error: hyperbee::Error) -> Self {
        Self::Bee(error)
    }
}

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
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

/// One announce record from a followed channel's view.
#[derive(Clone, Debug)]
pub struct Item {
    pub sub: String,
    pub entry: Value,
}

/// The persisted/merged catalog snapshot of a channel.
struct Cache {
    entries: Vec<Item>,
    by_id: HashMap<String, Vec<Item>>,
    by_sub: HashMap<String, Value>,
    discovered: Vec<DiscoveredSource>,
    discovered_by_sub: HashMap<String, DiscoveredSource>,
    hydrated: bool,
    keys_registered: bool,
    synced_at: u64,
    cached_rev: i64,
    view_key: String,
    view_version: i64,
    view_fork: i64,
}

impl Default for Cache {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            by_id: HashMap::new(),
            by_sub: HashMap::new(),
            discovered: Vec::new(),
            discovered_by_sub: HashMap::new(),
            hydrated: false,
            keys_registered: false,
            synced_at: 0,
            cached_rev: -1,
            view_key: String::new(),
            view_version: -1,
            view_fork: -1,
        }
    }
}

/// One followed channel.
pub struct SourceRecord {
    pub key: String,
    alias: Mutex<String>,
    cache: Mutex<Cache>,
    bee: Mutex<Option<Arc<Autobee>>>,
    opening: tokio::sync::Mutex<()>,
    /// `src.closing`: held while the channel goes to sleep. A wake waits for it, so it never
    /// hands out a bee about to close, nor opens a second one beside it.
    closing: tokio::sync::Mutex<()>,
    refresh_gate: tokio::sync::Mutex<()>,
    pub touched_at: AtomicU64,
    rev: AtomicU64,
}

impl SourceRecord {
    pub fn entries(&self) -> Vec<Item> {
        lock(&self.cache).entries.clone()
    }

    pub fn entries_for_id(&self, id: &str) -> Vec<Item> {
        lock(&self.cache).by_id.get(id).cloned().unwrap_or_default()
    }

    pub fn entry_by_sub(&self, sub: &str) -> Option<Value> {
        lock(&self.cache).by_sub.get(sub).cloned()
    }

    pub fn discovered(&self) -> Vec<DiscoveredSource> {
        lock(&self.cache).discovered.clone()
    }

    pub fn hydrated(&self) -> bool {
        lock(&self.cache).hydrated
    }

    pub fn synced_at(&self) -> u64 {
        lock(&self.cache).synced_at
    }

    pub fn alias(&self) -> String {
        lock(&self.alias).clone()
    }

    pub fn set_alias(&self, alias: &str) {
        if !alias.is_empty() {
            *lock(&self.alias) = alias.to_owned();
        }
    }

    pub fn active(&self) -> bool {
        lock(&self.bee).is_some()
    }

    pub(super) fn bee(&self) -> Option<Arc<Autobee>> {
        lock(&self.bee).clone()
    }

    fn bump_rev(&self) {
        self.rev.fetch_add(1, Ordering::AcqRel);
    }

    fn touch(&self, clock: &AtomicU64) {
        let at = clock.fetch_add(1, Ordering::AcqRel) + 1;
        self.touched_at.store(at, Ordering::Release);
    }

    /// `indexChannelRecords(target, entriesList, discoveredList, { merge })`.
    fn index(&self, entries: &[Item], discovered: &[DiscoveredSource], merge: bool) -> bool {
        let mut cache = lock(&self.cache);
        let mut changed = (!merge && !cache.entries.is_empty()) || cache.discovered != discovered;
        let mut items: HashMap<String, Item> = if merge {
            std::mem::take(&mut cache.entries)
                .into_iter()
                .map(|item| (item.sub.clone(), item))
                .collect()
        } else {
            HashMap::new()
        };
        for item in entries {
            if let Some(previous) = items.get_mut(&item.sub) {
                if previous.entry != item.entry {
                    *previous = item.clone();
                    changed = true;
                }
            } else {
                items.insert(item.sub.clone(), item.clone());
                changed = true;
            }
        }
        cache.entries = items.into_values().collect();
        rebuild_indexes(&mut cache);
        if cache.discovered != discovered {
            cache.discovered = discovered.to_vec();
        }
        changed
    }
}

fn rebuild_indexes(cache: &mut Cache) {
    cache.by_id.clear();
    cache.by_sub.clear();
    for item in &cache.entries {
        cache.by_sub.insert(item.sub.clone(), item.entry.clone());
        if let Some(id) = item.entry.get("id").and_then(Value::as_str) {
            cache
                .by_id
                .entry(id.to_owned())
                .or_default()
                .push(item.clone());
        }
    }
}

/// What the pool needs from the node.
pub struct SourcesDeps {
    pub store: Corestore,
    pub replication: Arc<ScopedReplication>,
    pub closing: Arc<AtomicBool>,
    pub update: Arc<dyn Fn() + Send + Sync>,
    pub join_topic: Arc<dyn Fn(&str) + Send + Sync>,
    pub leave_topic: LeaveTopicHook,
    pub make_apply: Arc<dyn Fn(&str) -> Apply + Send + Sync>,
    pub flush: FlushHook,
    pub release_landing: ReleaseLandingHook,
    pub add_access_key: AccessKeyHook,
    pub cache_file: PathBuf,
    pub local_db: Option<Arc<LocalDb>>,
    pub worklet: bool,
    pub cap: usize,
    pub max_active: Option<u64>,
}

/// The followed-channel pool (`createSources(ctx)`).
pub struct Sources {
    deps: Arc<SourcesDeps>,
    records: Mutex<HashMap<String, Arc<SourceRecord>>>,
    active: Mutex<HashSet<String>>,
    clock: AtomicU64,
    dirty: AtomicBool,
    dirty_channels: Mutex<HashSet<String>>,
    deleted_channels: Mutex<HashSet<String>>,
    saved: Mutex<HashMap<String, Value>>,
    /// Bounds concurrent followed-channel wake/refresh tasks so large follow lists do not
    /// stampede disk or network on startup or resume.
    sync_semaphore: Arc<tokio::sync::Semaphore>,
    /// `lastSwarmFlushAt`: a forced refresh pays one flush at most every 10 s, node-wide.
    last_flush_at: AtomicU64,
    /// `withPoolLock`: one channel opens at a time, so the room an open makes under the cap is
    /// its own; two opens side by side both found room and woke more channels than the cap.
    pool: tokio::sync::Mutex<()>,
    /// Follows and unfollows of each channel, one after another in request order.
    order: KeyOrder,
}

impl Sources {
    /// Reads the saved catalog cache (from `"peartube/local-db"` when available, with one-time
    /// legacy JSON/ENC import), then registers every saved source.
    pub fn new(deps: Arc<SourcesDeps>, initial: &[SourceSpec]) -> Arc<Self> {
        let saved: HashMap<String, Value> = if let Some(local_db) = &deps.local_db {
            if let Some(storage_dir) = deps.cache_file.parent()
                && let Err(err) = local_db.import_legacy_if_needed(storage_dir)
            {
                eprintln!("sources: legacy catalog cache import failed: {err}");
            }
            match local_db.load_all_channels() {
                Ok(channels) => channels,
                Err(err) => {
                    eprintln!("sources: failed to load channels from local-db: {err}");
                    HashMap::new()
                }
            }
        } else {
            load_catalog_cache(&deps.cache_file)
                .and_then(|mut value| {
                    value
                        .get_mut("channels")
                        .and_then(Value::as_object_mut)
                        .map(std::mem::take)
                })
                .unwrap_or_default()
                .into_iter()
                .collect()
        };
        let sync_permits = if deps.worklet {
            WORKLET_SYNC_CONCURRENCY
        } else {
            RELAY_SYNC_CONCURRENCY
        };
        let sources = Arc::new(Self {
            deps,
            records: Mutex::new(HashMap::new()),
            active: Mutex::new(HashSet::new()),
            clock: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
            dirty_channels: Mutex::new(HashSet::new()),
            deleted_channels: Mutex::new(HashSet::new()),
            saved: Mutex::new(saved),
            sync_semaphore: Arc::new(tokio::sync::Semaphore::new(sync_permits)),
            last_flush_at: AtomicU64::new(0),
            pool: tokio::sync::Mutex::new(()),
            order: KeyOrder::default(),
        });
        for spec in initial {
            sources.ensure(spec);
        }
        sources
    }

    pub fn cap(&self) -> usize {
        self.deps.cap
    }

    /// Returns the configured concurrency bound for followed-channel sync tasks.
    pub fn sync_concurrency(&self) -> usize {
        if self.deps.worklet {
            WORKLET_SYNC_CONCURRENCY
        } else {
            RELAY_SYNC_CONCURRENCY
        }
    }

    /// Reloads encrypted channel projections from `"peartube/local-db"` (e.g. after vault unlock)
    /// and hydrates any followed channels that have not yet loaded a live view.
    pub fn reload_from_local_db(&self) {
        let Some(local_db) = &self.deps.local_db else {
            return;
        };
        if let Some(storage_dir) = self.deps.cache_file.parent()
            && let Err(err) = local_db.import_legacy_if_needed(storage_dir)
        {
            eprintln!("sources: deferred legacy catalog import failed: {err}");
        }
        let channels = match local_db.load_all_channels() {
            Ok(channels) => channels,
            Err(err) => {
                eprintln!("sources: failed to reload channels from local-db: {err}");
                return;
            }
        };
        {
            let mut saved = lock(&self.saved);
            for (key, value) in channels {
                saved.insert(key, value);
            }
        }
        let records: Vec<Arc<SourceRecord>> = lock(&self.records).values().cloned().collect();
        let mut hydrated_any = false;
        for record in records {
            if !record.hydrated() {
                self.load_cached(&record);
                if record.hydrated() {
                    hydrated_any = true;
                }
            }
        }
        if hydrated_any {
            (self.deps.update)();
        }
    }

    /// Phase-1 bounded concurrent wake of up to `cap` initial followed channels at boot.
    pub async fn wake_initial_bounded(&self, specs: &[SourceSpec]) -> usize {
        let mut keys = Vec::new();
        let mut seen = HashSet::new();
        for spec in specs.iter().take(self.cap()) {
            let key = match spec {
                SourceSpec::Uri(text) => text.trim().to_lowercase(),
                SourceSpec::Object(object) => object
                    .key
                    .clone()
                    .or_else(|| object.uri.clone())
                    .unwrap_or_default()
                    .trim()
                    .to_lowercase(),
            };
            if crate::protocol::is_hex64(&key) && seen.insert(key.clone()) {
                keys.push(key);
            }
        }
        let results = futures_util::future::join_all(keys.into_iter().map(|key| async move {
            let Ok(_permit) = self.sync_semaphore.acquire().await else {
                return false;
            };
            if self.deps.closing.load(Ordering::Acquire) {
                return false;
            }
            self.wake(&key, false).await.is_some()
        }))
        .await;
        results.into_iter().filter(|ok| *ok).count()
    }

    /// Bounded concurrent refresh of all currently active followed channels (used for phase-2
    /// background boot sync and post-resume catch-up).
    pub async fn refresh_active_bounded(&self, wait_sync: bool, force: bool) {
        let keys: Vec<String> = lock(&self.active).iter().cloned().collect();
        let _results = futures_util::future::join_all(
            keys.iter()
                .map(|key| self.refresh_with(key, wait_sync, force)),
        )
        .await;
    }

    /// Follows `spec`'s channel: whether it was followed already. An invalid key follows nothing.
    fn ensure(&self, spec: &SourceSpec) -> bool {
        let (key, alias) = match spec {
            SourceSpec::Uri(text) => (text.trim().to_lowercase(), String::new()),
            SourceSpec::Object(object) => {
                let key = object
                    .key
                    .clone()
                    .or_else(|| object.uri.clone())
                    .unwrap_or_default()
                    .trim()
                    .to_lowercase();
                (key, clean_text(object.alias.as_deref(), ""))
            }
        };
        if !crate::protocol::is_hex64(&key) {
            return false;
        }
        let mut records = lock(&self.records);
        let existed = records.contains_key(&key);
        let record = records.entry(key.clone()).or_insert_with(|| {
            let record = Arc::new(SourceRecord {
                key: key.clone(),
                alias: Mutex::new(alias.clone()),
                cache: Mutex::new(Cache::default()),
                bee: Mutex::new(None),
                opening: tokio::sync::Mutex::new(()),
                closing: tokio::sync::Mutex::new(()),
                refresh_gate: tokio::sync::Mutex::new(()),
                touched_at: AtomicU64::new(0),
                rev: AtomicU64::new(0),
            });
            self.load_cached(&record);
            record
        });
        if !alias.is_empty() {
            record.set_alias(&alias);
        }
        existed
    }

    fn load_cached(&self, record: &SourceRecord) {
        let saved = lock(&self.saved).remove(&record.key);
        let Some(saved) = saved else {
            return;
        };
        let Some(pairs) = saved.get("entries").and_then(Value::as_array) else {
            return;
        };
        let mut items = Vec::new();
        for pair in pairs {
            let Some(pair) = pair.as_array() else {
                continue;
            };
            let (Some(sub), Some(entry)) = (pair.first().and_then(Value::as_str), pair.get(1))
            else {
                continue;
            };
            let Some(op) = decode_cached_announce(entry) else {
                continue;
            };
            items.push(Item {
                sub: sub.to_owned(),
                entry: op,
            });
        }
        let mut discovered = Vec::new();
        if let Some(list) = saved.get("discovered").and_then(Value::as_array) {
            for item in list {
                discovered.push(DiscoveredSource {
                    key: item
                        .get("key")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    kind: item
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("channel")
                        .to_owned(),
                    title: item
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    via: item
                        .get("via")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                });
            }
        }
        record.index(&items, &discovered, false);
        let mut cache = lock(&record.cache);
        cache.hydrated = true;
        cache.cached_rev = 0;
        let cached_view_key = saved
            .get("viewKey")
            .and_then(Value::as_str)
            .filter(|text| crate::protocol::is_hex64(&text.to_ascii_lowercase()))
            .map(|text| text.to_ascii_lowercase())
            .unwrap_or_default();
        let cached_view_version = saved
            .get("viewVersion")
            .and_then(Value::as_i64)
            .filter(|version| *version > 0)
            .unwrap_or(-1);
        let cached_view_fork = saved
            .get("viewFork")
            .and_then(Value::as_i64)
            .filter(|fork| *fork >= 0)
            .unwrap_or(0);
        if !cached_view_key.is_empty() {
            cache.view_key = cached_view_key;
            cache.view_version = cached_view_version;
            cache.view_fork = cached_view_fork;
        } else {
            cache.view_key.clear();
            cache.view_version = -1;
            cache.view_fork = -1;
        }
        cache.synced_at = saved.get("syncedAt").and_then(Value::as_u64).unwrap_or(0);
    }

    fn register_cached_keys(&self, record: &SourceRecord) {
        let keys: Vec<String> = {
            let mut cache = lock(&record.cache);
            if cache.keys_registered {
                return;
            }
            cache.keys_registered = true;
            cache
                .entries
                .iter()
                .filter_map(|item| {
                    super::catalog::announce_from(&item.entry).map(|announce| announce.blobs)
                })
                .collect()
        };
        let scope_id = format!("channel:{}", record.key);
        for blob_hex in keys {
            if let Some(blob_key) = parse_hex32(&blob_hex) {
                self.deps.replication.register_key(blob_key, &scope_id);
            }
        }
    }

    pub fn get(&self, key: &str) -> Option<Arc<SourceRecord>> {
        lock(&self.records).get(&key.to_lowercase()).cloned()
    }

    pub fn keys(&self) -> Vec<String> {
        lock(&self.records).keys().cloned().collect()
    }

    pub fn active_count(&self) -> usize {
        lock(&self.active).len()
    }

    /// Wakes a record's Autobee (pool-bounded) and returns it.
    pub async fn wake(&self, key: &str, touch: bool) -> Option<Arc<Autobee>> {
        let record = self.get(key)?;
        if self.deps.closing.load(Ordering::Acquire) {
            return None;
        }
        if let Some(bee) = self.awake_bee(&record, touch).await {
            return Some(bee);
        }
        let _guard = record.opening.lock().await;
        if let Some(bee) = self.awake_bee(&record, touch).await {
            return Some(bee);
        }
        let _pool = self.pool.lock().await;
        if let Some(bee) = self.awake_bee(&record, touch).await {
            return Some(bee);
        }
        // An unfollow that ran while this wake waited for the open before it, or for its turn.
        if self.deps.closing.load(Ordering::Acquire) || !self.follows(&record) {
            return None;
        }
        self.hibernate_to_fit(&record.key).await;
        if self.deps.closing.load(Ordering::Acquire) {
            return None;
        }
        let primary = parse_hex32(&record.key)?;
        let scope_id = format!("channel:{}", record.key);
        let namespace = self.deps.store.namespace(scope_id.clone());
        let apply = (self.deps.make_apply)(&record.key);
        let wakeup = self.deps.replication.wakeup_for(&scope_id);
        let bee_cell: Arc<OnceLock<Weak<Autobee>>> = Arc::new(OnceLock::new());
        let handlers = Arc::new(HandlersWrap {
            apply,
            record: record.clone(),
            replication: self.deps.replication.clone(),
            scope_id: scope_id.clone(),
            bee: bee_cell.clone(),
        });
        let bee = Autobee::open_with_wakeup(&namespace, Some(primary), handlers, wakeup)
            .await
            .ok()?;
        let _ = bee_cell.set(Arc::downgrade(&bee));
        if self.deps.closing.load(Ordering::Acquire) || !self.follows(&record) {
            let _ = bee.close().await;
            self.deps.replication.destroy_wakeup(&scope_id);
            return None;
        }
        self.deps
            .replication
            .register_topic(hypercore::crypto::discovery_key(&bee.key), &scope_id);
        self.deps
            .replication
            .register_bee(&scope_id, bee.clone())
            .await;
        // Joined before the bee shows, so a sleep that takes the bee leaves after this join.
        (self.deps.join_topic)(&scope_id);
        *lock(&record.bee) = Some(bee.clone());
        lock(&self.active).insert(record.key.clone());
        if touch {
            record.touch(&self.clock);
        }
        lock(&record.cache).cached_rev = -1;
        self.register_cached_keys(&record);
        // `sources.js`: hold this namespace's `findingPeers` while the topic lookups answer, so
        // the bee's first `update()` waits for a peer instead of concluding against whatever
        // spoke last. The flush is bounded so an unanswerable topic costs nothing, and private
        // routing's flush returns at once, releasing the guard with it.
        let done = namespace.finding_peers();
        let flush = (self.deps.flush)();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(FLUSH_TIMEOUT, flush).await;
            done.release();
        });
        Some(bee)
    }

    /// Whether `record` is still the followed channel of its key.
    fn follows(&self, record: &Arc<SourceRecord>) -> bool {
        self.get(&record.key)
            .is_some_and(|current| Arc::ptr_eq(&current, record))
    }

    /// The followed channel's bee, once a sleep in flight ended: `wakeSource` awaits
    /// `src.closing` before it hands out `src.bee`.
    async fn awake_bee(&self, record: &Arc<SourceRecord>, touch: bool) -> Option<Arc<Autobee>> {
        let _slept = record.closing.lock().await;
        let bee = record.bee().filter(|_| self.follows(record))?;
        if touch {
            record.touch(&self.clock);
        }
        Some(bee)
    }

    async fn hibernate_to_fit(&self, keep: &str) {
        loop {
            let active_count = self.active_count();
            if active_count < self.deps.cap {
                return;
            }
            let victim = {
                let active = lock(&self.active);
                let records = lock(&self.records);
                active
                    .iter()
                    .filter(|key| key.as_str() != keep)
                    .filter_map(|key| records.get(key).cloned())
                    .filter(|record| record.active())
                    .min_by_key(|record| record.touched_at.load(Ordering::Acquire))
            };
            let Some(victim) = victim else {
                return;
            };
            self.hibernate(&victim).await;
        }
    }

    /// `hibernateSource(src, { purge })`.
    pub async fn hibernate(&self, record: &Arc<SourceRecord>) {
        self.hibernate_with(record, false).await;
    }

    async fn hibernate_with(&self, record: &Arc<SourceRecord>, purge: bool) {
        let _closing = record.closing.lock().await;
        let scope_id = format!("channel:{}", record.key);
        let should_refresh = if !self.deps.closing.load(Ordering::Acquire) {
            record.bee().is_some_and(|bee| {
                let (head_key, head_ver, head_fork) =
                    view_head_info(bee.view.view()).unwrap_or_else(|| (String::new(), -1, -1));
                let rev = record.rev.load(Ordering::Acquire) as i64;
                let cache = lock(&record.cache);
                rev != cache.cached_rev
                    || cache.view_key != head_key
                    || cache.view_version != head_ver
                    || cache.view_fork != head_fork
            })
        } else {
            false
        };
        if should_refresh {
            let _ = self.refresh_with(&record.key, false, false).await;
        }
        let old = lock(&record.bee).take();
        if old.is_some() {
            lock(&self.active).remove(&record.key);
            // Ended before a wake waiting for this sleep joins the topic again.
            (self.deps.leave_topic)(scope_id.clone()).await;
            if let Some(bee) = old {
                let _ = bee.close().await;
            }
            self.deps.replication.destroy_wakeup(&scope_id);
        }
        // The landing follows the Autobee: a sleeping channel keeps its landed cores only until
        // they are whole, and an unfollowed one purges them (the view and system cores go back to
        // the peers that serve them).
        let release = (self.deps.release_landing)(record.key.clone(), purge);
        release.await;
    }

    /// `scanChannelView(view, viaKey)`.
    pub async fn scan(
        &self,
        record: &Arc<SourceRecord>,
        bee: &Arc<Autobee>,
    ) -> Result<(Vec<Item>, Vec<DiscoveredSource>), ScanError> {
        scan_view(bee.view.view(), &record.key).await
    }

    /// `refreshSourceCache(src)`.
    pub async fn refresh(&self, key: &str, force: bool) -> bool {
        self.refresh_with(key, true, force).await
    }

    /// Serialized per-channel refresh: uses incremental view diff when safe, else a clean full
    /// scan with `merge: false` so deletions never turn into zombies.
    pub(crate) async fn refresh_with(&self, key: &str, wait_sync: bool, force: bool) -> bool {
        let Some(record) = self.get(key) else {
            return false;
        };
        if self.deps.closing.load(Ordering::Acquire) || !record.active() {
            return false;
        }
        let _gate = record.refresh_gate.lock().await;
        if self.deps.closing.load(Ordering::Acquire) || !record.active() {
            return false;
        }
        let Ok(_permit) = self.sync_semaphore.acquire().await else {
            return false;
        };
        if self.deps.closing.load(Ordering::Acquire) || !record.active() {
            return false;
        }
        self.run_refresh(&record, wait_sync, force).await
    }

    async fn run_refresh(&self, record: &Arc<SourceRecord>, wait_sync: bool, force: bool) -> bool {
        if self.deps.closing.load(Ordering::Acquire) {
            return false;
        }
        let Some(bee) = record.bee() else {
            return false;
        };
        if force {
            if record.hydrated() {
                record.touch(&self.clock);
            }
            let now = now_ms();
            let last = self.last_flush_at.load(Ordering::Acquire);
            if record.hydrated() && now.saturating_sub(last) > FLUSH_INTERVAL_MS {
                self.last_flush_at.store(now, Ordering::Release);
                let flush = (self.deps.flush)();
                let _ = tokio::time::timeout(FLUSH_TIMEOUT, flush).await;
            }
            bee.wakeup.request_lookup();
            let _ = tokio::time::timeout(Duration::from_secs(2), bee.update()).await;
        } else if wait_sync {
            let _ = tokio::time::timeout(Duration::from_secs(1), bee.update()).await;
        }
        if self.deps.closing.load(Ordering::Acquire) || !record.active() {
            return false;
        }
        let Ok(snap) = bee.view.view().snapshot().await else {
            return false;
        };
        let rev_snap = record.rev.load(Ordering::Acquire) as i64;
        let (cur_key, version, fork) =
            view_head_info(&snap).unwrap_or_else(|| (String::new(), 0, 0));
        if version == 0 {
            let mut cache = lock(&record.cache);
            if cache.hydrated {
                cache.cached_rev = -1;
            }
            return false;
        }
        let (same_head, can_diff, prev_version) = {
            let cache = lock(&record.cache);
            let same = !cur_key.is_empty()
                && cache.view_key == cur_key
                && cache.view_version == version
                && cache.view_fork == fork;
            let diff = cache.hydrated
                && !cur_key.is_empty()
                && cache.view_key == cur_key
                && cache.view_fork == fork
                && cache.view_version > 0
                && version > cache.view_version;
            (cache.hydrated && same, diff, cache.view_version)
        };
        if same_head {
            lock(&record.cache).cached_rev = rev_snap;
            return true;
        }
        if can_diff
            && let Some(head) = snap.head()
            && let Some(changed) = try_incremental_diff(
                &snap,
                head,
                prev_version as u64,
                record,
                &self.deps.replication,
            )
            .await
        {
            self.commit_sync(record, rev_snap, cur_key, version, fork, changed);
            return true;
        }
        let (entries, discovered, discovered_by_sub) =
            match scan_view_full(&snap, &record.key).await {
                Ok(scan) => scan,
                Err(_) => {
                    lock(&record.cache).cached_rev = -1;
                    return false;
                }
            };
        let scope_id = format!("channel:{}", record.key);
        for item in &entries {
            if let Some(announce) = super::catalog::announce_from(&item.entry)
                && let Some(blob_key) = parse_hex32(&announce.blobs)
            {
                self.deps.replication.register_key(blob_key, &scope_id);
            }
        }
        let changed = record.index(&entries, &discovered, false);
        {
            let mut cache = lock(&record.cache);
            cache.discovered_by_sub = discovered_by_sub;
            cache.keys_registered = true;
        }
        self.commit_sync(record, rev_snap, cur_key, version, fork, changed);
        true
    }

    fn commit_sync(
        &self,
        record: &SourceRecord,
        rev_snap: i64,
        view_key: String,
        view_version: i64,
        view_fork: i64,
        changed: bool,
    ) {
        let should_notify = {
            let mut cache = lock(&record.cache);
            let moved = cache.view_version >= 0
                && (cache.view_version != view_version
                    || cache.view_key != view_key
                    || cache.view_fork != view_fork);
            cache.cached_rev = rev_snap;
            cache.view_key = view_key;
            cache.view_version = view_version;
            cache.view_fork = view_fork;
            cache.hydrated = true;
            cache.synced_at = now_ms();
            changed || moved
        };
        lock(&self.deleted_channels).remove(&record.key);
        lock(&self.dirty_channels).insert(record.key.clone());
        self.dirty.store(true, Ordering::Release);
        if should_notify {
            (self.deps.update)();
        }
    }

    /// `addSource`'s access branch: `{ key: channel, kind: 'channel', alias }` with
    /// `spec.alias ?? parsed.alias`, and the epoch key that [`Self::add`] saves (`addAccessKey`)
    /// once it has the channel's turn. Any other spec passes through unchanged.
    fn access_link(spec: SourceSpec) -> (SourceSpec, Option<(String, u64, String)>) {
        let (text, alias) = match &spec {
            SourceSpec::Uri(text) => (Some(text.as_str()), None),
            SourceSpec::Object(object) => (
                object
                    .uri
                    .as_deref()
                    .filter(|uri| !uri.is_empty())
                    .or(object.key.as_deref()),
                object.alias.clone(),
            ),
        };
        let Some(Ok(crate::protocol::ParsedUri::Access {
            channel,
            epoch,
            epoch_key,
            alias: link_alias,
        })) = text.map(crate::protocol::parse_uri)
        else {
            return (spec, None);
        };
        let follow = SourceSpec::Object(SourceObject {
            uri: None,
            key: Some(channel.clone()),
            kind: Some("channel".to_owned()),
            alias: Some(alias.unwrap_or(link_alias)),
        });
        (follow, Some((channel, epoch, epoch_key)))
    }

    /// `addSource(spec, wake)`. An access link saves its epoch key, then follows its channel.
    pub async fn add(&self, spec: SourceSpec, wake: bool) -> Result<Source, String> {
        let (spec, access) = Self::access_link(spec);
        let (key, alias) = match &spec {
            SourceSpec::Uri(text) => {
                let lower = text.trim().to_lowercase();
                if !crate::protocol::is_hex64(&lower) {
                    return Err("Expected a channel source, not a watch URI".into());
                }
                (lower, String::new())
            }
            SourceSpec::Object(object) => {
                let key = object
                    .key
                    .clone()
                    .or_else(|| object.uri.clone())
                    .unwrap_or_default()
                    .trim()
                    .to_lowercase();
                (key, clean_text(object.alias.as_deref(), ""))
            }
        };
        if !crate::protocol::is_hex64(&key) {
            return Err("Expected a channel source, not a watch URI".into());
        }
        // After the unfollows of this channel sent before it, topic leave and purge included,
        // and before those sent after it (see `KeyOrder`). An access link takes its place before
        // it saves the epoch key: that save waits for the identity lock, and an unfollow sent
        // after the link must not end first and leave the link to follow the channel again.
        let _turn = self.order.turn(&key).await;
        if let Some((channel, epoch, epoch_key)) = access {
            (self.deps.add_access_key)(channel, epoch, epoch_key).await?;
        }
        let existed = self.ensure(&spec);
        if !existed {
            if wake {
                self.wake(&key, true).await;
            }
            (self.deps.update)();
        } else {
            if wake {
                self.wake(&key, true).await;
            }
            if !alias.is_empty() {
                (self.deps.update)();
            }
        }
        let record = self.get(&key);
        Ok(Source {
            key: key.clone(),
            kind: "channel".to_owned(),
            alias: record
                .as_ref()
                .map_or(alias.clone(), |record| record.alias()),
            primary: false,
            writable: false,
            entries: record
                .as_ref()
                .map(|record| lock(&record.cache).entries.len() as u64),
            active: record.as_ref().map(|record| record.active()),
            hydrated: record.as_ref().map(|record| record.hydrated()),
        })
    }

    /// `removeSource(key)`.
    pub async fn remove(&self, key: &str) -> Removed {
        let key = key.trim().to_lowercase();
        // Held to the end of the cleanup, topic leave included: a follow of this channel sent
        // meanwhile waits for it, or it joined the topic this cleanup then left; and this waits
        // for a follow sent before it, or it found no record and the follow then made one.
        let turn = self.order.turn(&key).await;
        let removed = lock(&self.records).remove(&key);
        let Some(record) = removed else {
            return Removed { removed: false };
        };
        lock(&self.saved).remove(&key);
        lock(&self.dirty_channels).remove(&key);
        lock(&self.deleted_channels).insert(key.clone());
        self.dirty.store(true, Ordering::Release);
        // `removeSource` awaits `src.opening`: an open in flight ends first. It checked the
        // channel was followed before it registers the bee and joins the topic, so without this
        // wait the unfollow could end first and the open then rejoin the channel. The bee it
        // registered is the one closed here, and no later wake opens it again.
        let _opened = record.opening.lock().await;
        // An unfollowed channel's landing goes back to the peers that serve it.
        self.hibernate_with(&record, true).await;
        (self.deps.leave_topic)(format!("channel:{key}")).await;
        drop(turn);
        (self.deps.update)();
        Removed { removed: true }
    }

    /// Discovery keys of all followed source Autobees and their writer/view cores.
    pub async fn known_system_discs(&self) -> HashSet<[u8; 32]> {
        let records: Vec<Arc<SourceRecord>> = lock(&self.records).values().cloned().collect();
        let mut discs = HashSet::new();
        for record in records {
            if let Some(key) = parse_hex32(&record.key) {
                discs.insert(hypercore::crypto::discovery_key(&key));
            }
            let bee = lock(&record.bee).clone();
            if let Some(bee) = bee {
                super::channel::collect_autobee_discs(&bee, &mut discs).await;
            }
        }
        discs
    }

    /// Blob core public keys referenced by cached entries across followed sources.
    pub fn active_blob_keys(&self) -> HashSet<[u8; 32]> {
        let records: Vec<Arc<SourceRecord>> = lock(&self.records).values().cloned().collect();
        let mut out = HashSet::new();
        for record in records {
            for item in &lock(&record.cache).entries {
                if let Some(blobs) = item.entry.get("blobs").and_then(Value::as_str)
                    && let Some(key) = parse_hex32(blobs)
                {
                    out.insert(key);
                }
            }
        }
        out
    }

    /// `listSources()`.
    pub fn list(&self, primary: Option<Source>) -> Vec<Source> {
        let mut list = Vec::new();
        if let Some(primary) = primary {
            list.push(primary);
        }
        let records = lock(&self.records);
        for record in records.values() {
            let cache = lock(&record.cache);
            list.push(Source {
                key: record.key.clone(),
                kind: "channel".to_owned(),
                alias: record.alias(),
                primary: false,
                writable: false,
                entries: Some(cache.entries.len() as u64),
                active: Some(record.active()),
                hydrated: Some(cache.hydrated),
            });
        }
        list
    }

    /// `discoveredSources()` over the pool.
    pub async fn discovered(
        &self,
        primary: Vec<DiscoveredSource>,
        active: Vec<String>,
    ) -> Vec<DiscoveredSource> {
        let keys = self.keys();
        let _refreshed =
            futures_util::future::join_all(keys.iter().map(|key| self.refresh(key, false))).await;
        let active: HashSet<String> = active.into_iter().collect();
        let mut found: Vec<DiscoveredSource> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for item in primary {
            if !active.contains(&item.key) && seen.insert(item.key.clone()) {
                found.push(item);
            }
        }
        let records = lock(&self.records);
        for record in records.values() {
            for item in record.discovered() {
                if !active.contains(&item.key) && seen.insert(item.key.clone()) {
                    found.push(item);
                }
            }
        }
        found
    }

    /// Persists dirty followed-channel projections incrementally into `"peartube/local-db"`
    /// (falling back to atomic `catalog-cache.json` writes when no `LocalDb` is wired).
    pub fn flush(&self) {
        if !self.dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        if let Some(local_db) = &self.deps.local_db {
            let dirty_keys: Vec<String> = {
                let mut set = lock(&self.dirty_channels);
                set.drain().collect()
            };
            let deleted_keys: Vec<String> = {
                let mut set = lock(&self.deleted_channels);
                set.drain().collect()
            };
            let mut puts: Vec<(String, Value)> = Vec::with_capacity(dirty_keys.len());
            {
                let records = lock(&self.records);
                for key in &dirty_keys {
                    let Some(record) = records.get(key) else {
                        continue;
                    };
                    let cache = lock(&record.cache);
                    if !cache.hydrated {
                        continue;
                    }
                    let entries: Vec<Value> = cache
                        .entries
                        .iter()
                        .map(|item| json!([item.sub, item.entry]))
                        .collect();
                    puts.push((
                        record.key.clone(),
                        json!({
                            "syncedAt": cache.synced_at,
                            "viewKey": cache.view_key,
                            "viewVersion": cache.view_version,
                            "viewFork": cache.view_fork.max(0),
                            "entries": entries,
                            "discovered": cache.discovered,
                        }),
                    ));
                }
            }
            if let Err(err) = local_db.write_channel_batch(&puts, &deleted_keys) {
                if matches!(err, LocalDbError::VaultLocked) {
                    let mut dirty_set = lock(&self.dirty_channels);
                    for key in dirty_keys {
                        dirty_set.insert(key);
                    }
                    let mut deleted_set = lock(&self.deleted_channels);
                    for key in deleted_keys {
                        deleted_set.insert(key);
                    }
                    self.dirty.store(true, Ordering::Release);
                } else {
                    eprintln!("sources: incremental local-db flush failed: {err}");
                }
            }
            return;
        }

        let mut channels = serde_json::Map::new();
        let records = lock(&self.records);
        for record in records.values() {
            let cache = lock(&record.cache);
            if !cache.hydrated {
                continue;
            }
            let entries: Vec<Value> = cache
                .entries
                .iter()
                .map(|item| json!([item.sub, item.entry]))
                .collect();
            channels.insert(
                record.key.clone(),
                json!({
                    "syncedAt": cache.synced_at,
                    "viewKey": cache.view_key,
                    "viewVersion": cache.view_version,
                    "viewFork": cache.view_fork.max(0),
                    "entries": entries,
                    "discovered": cache.discovered,
                }),
            );
        }
        let mut payload = json!({ "version": 1 });
        payload["channels"] = Value::Object(channels);
        let Ok(mut bytes) = serde_json::to_vec(&payload) else {
            return;
        };
        bytes.push(b'\n');
        if let Err(error) = crate::external::store::write_json_state(&self.deps.cache_file, &bytes)
        {
            eprintln!("catalog cache flush failed: {}", error.message());
        }
    }

    /// Flushes `"peartube/local-db"` memtable to SST so WAL files can be recycled.
    pub fn flush_local_cf(&self) {
        if let Some(local_db) = &self.deps.local_db
            && let Err(err) = local_db.flush_cf()
        {
            eprintln!("sources: local-db cf_flush failed: {err}");
        }
    }

    pub fn flush_if_dirty(&self) {
        if self.dirty.load(Ordering::Acquire) {
            self.flush();
        }
    }

    /// `wakeSource(key, { touch })` for the catalog's filter path.
    pub async fn focus(&self, key: &str) -> bool {
        let key = key.trim().to_lowercase();
        if !lock(&self.records).contains_key(&key) {
            return false;
        }
        self.wake(&key, true).await.is_some()
    }
}

/// The saved catalog cache (`catalog-cache.json`), or `None` on a first run. The cache is derived:
/// a corrupt file is moved aside, its write block is cleared, and the next flush rebuilds it.
fn load_catalog_cache(path: &std::path::Path) -> Option<Value> {
    use crate::external::store::{clear_state_file_block, load_json_state};
    let load = load_json_state(
        path,
        || None,
        |bytes| match serde_json::from_slice::<Value>(bytes) {
            Ok(value) if value.is_object() => Ok(Some(value)),
            Ok(_) => Err("State file failed schema validation".to_owned()),
            Err(err) => Err(err.to_string()),
        },
    );
    load.unwrap_or_else(|error| {
        eprintln!(
            "catalog cache load failed ({}): {}",
            path.display(),
            error.message()
        );
        if error.quarantine_path(path).is_some() {
            clear_state_file_block(path);
        }
        None
    })
}

fn view_head_info(view: &Bee) -> Option<(String, i64, i64)> {
    let head = view.head()?;
    Some((hex(&head.key), head.length as i64, 0))
}

fn block_needs_full_scan(block: &hyperbee::Block) -> bool {
    const OP_DEL: u8 = 2;
    const OP_COHORT: u8 = 3;
    // A block with no newly inserted keys, a deletion delta, or a compacted cohort rebuild
    // (`DeltaArray::flush` replaces a shrinking node's deltas with an `OP_COHORT` rebuild)
    // may have removed keys; fall back to a clean full scan with `merge = false`.
    if block.keys.is_empty() || !block.cohorts.is_empty() {
        return true;
    }
    block.tree.iter().any(|tree| {
        tree.keys
            .iter()
            .any(|d| d.kind == OP_DEL || d.kind == OP_COHORT)
            || tree
                .children
                .iter()
                .any(|d| d.kind == OP_DEL || d.kind == OP_COHORT)
    })
}

/// Fast incremental view sync when `prev_version < head.length` on the same view core with no
/// B-tree deletions (`OP_DEL`) or cohort compactions (`OP_COHORT`). Any deletion, compaction,
/// sparse missing block, timeout, or chain mismatch returns `None` so the caller performs a clean
/// full scan (`merge = false`).
async fn try_incremental_diff(
    snap: &Bee,
    head: hyperbee::Head,
    prev_version: u64,
    record: &SourceRecord,
    replication: &ScopedReplication,
) -> Option<bool> {
    let mut stream = snap
        .changes_with_options(Some(head), 16, hypercore::GetOptions::default())
        .await
        .ok()?;
    let mut changed_keys: HashSet<Vec<u8>> = HashSet::new();
    let mut reached_prev = false;
    while let Some(change) = tokio::time::timeout(SCAN_TIMEOUT, stream.next())
        .await
        .ok()?
        .ok()?
    {
        for block in &change.batch {
            if block_needs_full_scan(block) {
                return None;
            }
            for key_data in &block.keys {
                changed_keys.insert(key_data.key.to_vec());
            }
        }
        let Some(tail) = change.tail else {
            break;
        };
        if tail.key == head.key && tail.length == prev_version {
            reached_prev = true;
            break;
        }
        if tail.key != head.key || tail.length < prev_version {
            return None;
        }
    }
    if !reached_prev {
        return None;
    }
    apply_incremental_keys(snap, &changed_keys, record, replication).await
}

async fn apply_incremental_keys(
    snap: &Bee,
    keys: &HashSet<Vec<u8>>,
    record: &SourceRecord,
    replication: &ScopedReplication,
) -> Option<bool> {
    let mut resolved: Vec<(String, Option<Value>)> = Vec::with_capacity(keys.len());
    for key in keys {
        let sub = String::from_utf8_lossy(key).into_owned();
        if !sub.starts_with("source/") && is_system_view_key(&sub) {
            continue;
        }
        let entry = tokio::time::timeout(SCAN_TIMEOUT, snap.get(key))
            .await
            .ok()?
            .ok()?;
        let op = entry.and_then(|node| decode_op(node.value));
        resolved.push((sub, op));
    }
    let scope_id = format!("channel:{}", record.key);
    let mut cache = lock(&record.cache);
    let mut changed = false;
    let mut touched_disc = false;
    let mut items: HashMap<String, Item> = std::mem::take(&mut cache.entries)
        .into_iter()
        .map(|item| (item.sub.clone(), item))
        .collect();
    for (sub, op) in resolved {
        if sub.starts_with("source/") {
            if let Some(op) = op
                && op.get("type").and_then(Value::as_str) == Some("source")
            {
                let source_key = op
                    .get("sourceKey")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let fallback: String = source_key.chars().take(12).collect();
                let item = DiscoveredSource {
                    key: source_key,
                    kind: "channel".to_owned(),
                    title: clean_text(op.get("title").and_then(Value::as_str), &fallback),
                    via: record.key.clone(),
                };
                cache.discovered_by_sub.insert(sub, item);
                touched_disc = true;
                changed = true;
            } else if cache.discovered_by_sub.remove(&sub).is_some() {
                touched_disc = true;
                changed = true;
            }
            continue;
        }
        if let Some(op) = op
            && let Some(announce) = super::catalog::announce_from(&op)
        {
            if let Some(blob_key) = parse_hex32(&announce.blobs) {
                replication.register_key(blob_key, &scope_id);
            }
            let item = Item {
                sub: sub.clone(),
                entry: op,
            };
            if items
                .get(&sub)
                .is_none_or(|existing| existing.entry != item.entry)
            {
                items.insert(sub, item);
                changed = true;
            }
        } else if items.remove(&sub).is_some() {
            changed = true;
        }
    }
    cache.entries = items.into_values().collect();
    rebuild_indexes(&mut cache);
    if touched_disc {
        let mut by_key: HashMap<String, DiscoveredSource> = HashMap::new();
        for item in cache.discovered_by_sub.values() {
            by_key.insert(item.key.clone(), item.clone());
        }
        cache.discovered = by_key.into_values().collect();
    }
    Some(changed)
}

/// `scanChannelView(view, viaKey)`: one pass over a channel view.
///
/// Every block read waits at most [`SCAN_TIMEOUT`]: a landed view can be sparse where nobody
/// serves its blocks, and the scan ends instead of letting `search()` or the rotation tick hang.
pub async fn scan_view(
    view: &Bee,
    via: &str,
) -> Result<(Vec<Item>, Vec<DiscoveredSource>), ScanError> {
    let (entries, discovered, _) = scan_view_full(view, via).await?;
    Ok((entries, discovered))
}

async fn scan_view_full(
    view: &Bee,
    via: &str,
) -> Result<
    (
        Vec<Item>,
        Vec<DiscoveredSource>,
        HashMap<String, DiscoveredSource>,
    ),
    ScanError,
> {
    let mut entries = Vec::new();
    let mut discovered = Vec::new();
    let mut discovered_by_sub = HashMap::new();
    let mut stream = view.range(hyperbee::RangeOptions::default());
    loop {
        let next = match tokio::time::timeout(SCAN_TIMEOUT, stream.next()).await {
            Ok(next) => next?,
            Err(_) => return Err(ScanError::Timeout),
        };
        let Some(node) = next else {
            break;
        };
        let sub = String::from_utf8_lossy(&node.key).into_owned();
        if sub.starts_with("source/") {
            if let Some(op) = decode_op(node.value)
                && op.get("type").and_then(Value::as_str) == Some("source")
            {
                let source_key = op
                    .get("sourceKey")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let fallback: String = source_key.chars().take(12).collect();
                let item = DiscoveredSource {
                    key: source_key,
                    kind: "channel".to_owned(),
                    title: clean_text(op.get("title").and_then(Value::as_str), &fallback),
                    via: via.to_owned(),
                };
                discovered.push(item.clone());
                discovered_by_sub.insert(sub, item);
            }
        } else if !is_system_view_key(&sub)
            && let Some(op) = decode_op(node.value)
            && super::catalog::announce_from(&op).is_some()
        {
            entries.push(Item { sub, entry: op });
        }
    }
    Ok((entries, discovered, discovered_by_sub))
}

/// `Apply` as a `Handlers`, for a followed channel.
struct HandlersWrap {
    apply: Apply,
    record: Arc<SourceRecord>,
    replication: Arc<ScopedReplication>,
    scope_id: String,
    /// Weak: the bee owns these handlers, so an `Arc` would keep every closed bee in memory.
    bee: Arc<OnceLock<Weak<Autobee>>>,
}

impl autobee::apply_view::Handlers for HandlersWrap {
    fn apply<'a, 'b>(
        &'a self,
        nodes: &'a [autobee::types::Node],
        view: &'a hyperbee::Bee,
        host: &'a autobee::apply_calls::ApplyCalls<'a, 'b>,
    ) -> autobee::apply_calls::BoxFuture<'a, autobee::apply_calls::Result<()>> {
        self.apply.apply(nodes, view, host)
    }

    fn is_trusted<'a>(
        &'a self,
        key: &'a Key,
        reference: Option<&'a hyperbee::Bee>,
    ) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        self.apply.is_trusted(key, reference)
    }

    fn update<'a>(
        &'a self,
        view: &'a hyperbee::Bee,
        changes: &'a autobee::updates::Changes,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.record.bump_rev();
        if let Some(bee) = self.bee.get().and_then(Weak::upgrade) {
            let replication = self.replication.clone();
            let scope_id = self.scope_id.clone();
            tokio::spawn(async move {
                replication.sync_bee_cores(&scope_id, &bee).await;
            });
        }
        self.apply.update(view, changes)
    }

    fn has_update(&self) -> bool {
        true
    }
}

fn decode_cached_announce(entry: &Value) -> Option<Value> {
    let encoded = serde_json::to_vec(entry).ok()?;
    if let Some(op) = decode_op(encoded) {
        return super::catalog::announce_from(&op).map(|_| op);
    }
    // Preserve valid streamable hibernation snapshots that carry pre-colon legacy IDs
    // while enforcing every protocol `decode_op` and streamability rule verbatim.
    let id = entry.get("id").and_then(Value::as_str)?;
    if id.is_empty() || id.contains(':') {
        return None;
    }
    let mut normalized = entry.clone();
    normalized
        .as_object_mut()?
        .insert("id".to_owned(), Value::String(format!("legacy:{id}")));
    let mut op = decode_op(serde_json::to_vec(&normalized).ok()?)?;
    op.as_object_mut()?
        .insert("id".to_owned(), Value::String(id.to_owned()));
    super::catalog::announce_from(&op).map(|_| op)
}

/// The source's Autobee namespace key.
pub fn topic_key(hex_key: &str) -> Option<[u8; 32]> {
    parse_hex32(hex_key)
}

/// The hex of a core key.
pub fn key_hex(key: &[u8; 32]) -> String {
    hex(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_corrupt_catalog_cache_is_moved_aside_and_rebuilt() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("catalog-cache.json");
        std::fs::write(&path, b"{\"channels\":").expect("corrupt");
        assert!(load_catalog_cache(&path).is_none());
        let backup = crate::external::store::find_quarantine_backup(&path)
            .expect("scan")
            .expect("the corrupt bytes are kept aside");
        assert_eq!(std::fs::read(backup).expect("backup"), b"{\"channels\":");
        // A derived cache: the next start reads no cache, and the next flush writes a new one.
        assert!(load_catalog_cache(&path).is_none());
        crate::external::store::write_json_state(&path, b"{\"version\":1,\"channels\":{}}\n")
            .expect("the cache rebuilds");
        assert!(load_catalog_cache(&path).is_some());
    }

    #[test]
    fn source_index_keeps_partial_snapshots_and_replaces_matching_rows() {
        let record = SourceRecord {
            key: String::new(),
            alias: Mutex::new(String::new()),
            cache: Mutex::new(Cache::default()),
            bee: Mutex::new(None),
            opening: tokio::sync::Mutex::new(()),
            closing: tokio::sync::Mutex::new(()),
            refresh_gate: tokio::sync::Mutex::new(()),
            touched_at: AtomicU64::new(0),
            rev: AtomicU64::new(0),
        };
        let item = |sub: &str, title: &str| Item {
            sub: sub.to_owned(),
            entry: json!({"type": "announce", "title": title}),
        };
        assert!(record.index(&[item("a", "old"), item("b", "kept")], &[], false));
        assert!(record.index(&[item("a", "new")], &[], true));
        // A partial live scan must not report the retained offline row as a change.
        assert!(!record.index(&[item("a", "new")], &[], true));
        assert!(!record.index(&[], &[], true));
        let entries = record.entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries.iter().find(|i| i.sub == "a").unwrap().entry["title"],
            "new"
        );
        assert_eq!(
            entries.iter().find(|i| i.sub == "b").unwrap().entry["title"],
            "kept"
        );
        record.index(&[], &[], false);
        assert!(record.entries().is_empty());
    }

    /// A pool of three followed channels with one awake at most, `awake` woken first. Putting
    /// `awake` to sleep waits until the test adds a permit to `hold`; `held` says it started.
    struct Pool {
        sources: Arc<Sources>,
        awake: String,
        keys: [String; 2],
        joined: Arc<Mutex<Vec<String>>>,
        /// The topics joined now: a join of one held already does nothing and a leave ends it,
        /// as `joinOverlayTopic` and `leaveOverlayTopic` do.
        topics: Arc<Mutex<HashSet<String>>>,
        released: Arc<Mutex<Vec<(String, bool)>>>,
        hold: Arc<tokio::sync::Semaphore>,
        held: Arc<tokio::sync::Notify>,
        opens: Arc<OpenGate>,
        /// An access link's epoch key save says it started here, then waits for a permit, as it
        /// waits for the identity lock another call holds.
        saving: Arc<tokio::sync::Notify>,
        saved: Arc<tokio::sync::Semaphore>,
        _dir: tempfile::TempDir,
    }

    const LONG: Duration = Duration::from_secs(20);

    /// Holds the open of one channel after its room under the cap was made, until `go`.
    #[derive(Default)]
    struct OpenGate {
        key: Mutex<Option<String>>,
        entered: tokio::sync::Notify,
        went: Mutex<bool>,
        going: std::sync::Condvar,
    }

    impl OpenGate {
        /// Runs on the opening thread (`make_apply`), so it blocks that thread.
        fn pass(&self, key: &str) {
            if lock(&self.key).as_deref() != Some(key) {
                return;
            }
            self.entered.notify_one();
            let went = lock(&self.went);
            drop(
                self.going
                    .wait_timeout_while(went, LONG, |went| !*went)
                    .expect("open gate"),
            );
        }

        fn go(&self) {
            *lock(&self.went) = true;
            self.going.notify_all();
        }
    }

    impl Pool {
        async fn open() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let store = Corestore::open(dir.path()).expect("corestore");
            let closing = Arc::new(AtomicBool::new(false));
            let replication = ScopedReplication::new(store.clone(), closing.clone());
            let key = |seed: u8| {
                hypercore::crypto::KeyPair::from_seed(&[seed; 32])
                    .public_key
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            };
            let (awake, keys) = (key(1), [key(2), key(3)]);
            let joined = Arc::new(Mutex::new(Vec::new()));
            let topics = Arc::new(Mutex::new(HashSet::new()));
            let released = Arc::new(Mutex::new(Vec::new()));
            let hold = Arc::new(tokio::sync::Semaphore::new(0));
            let held = Arc::new(tokio::sync::Notify::new());
            let opens = Arc::new(OpenGate::default());
            let saving = Arc::new(tokio::sync::Notify::new());
            let saved = Arc::new(tokio::sync::Semaphore::new(0));
            let add_access_key: AccessKeyHook = {
                let (saving, saved) = (saving.clone(), saved.clone());
                Arc::new(
                    move |_: String,
                          _: u64,
                          _: String|
                          -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
                        let (saving, saved) = (saving.clone(), saved.clone());
                        Box::pin(async move {
                            saving.notify_one();
                            drop(saved.acquire().await);
                            Ok(())
                        })
                    },
                )
            };
            let release_landing: ReleaseLandingHook = {
                let (released, hold, held, awake) =
                    (released.clone(), hold.clone(), held.clone(), awake.clone());
                Arc::new(
                    move |key: String, purge: bool| -> Pin<Box<dyn Future<Output = ()> + Send>> {
                        let (hold, held) = (hold.clone(), held.clone());
                        // The sleep, or the unfollow, of the awake channel waits for `hold`.
                        let stall = key == awake;
                        lock(&released).push((key, purge));
                        Box::pin(async move {
                            if stall {
                                held.notify_one();
                                drop(hold.acquire().await);
                            }
                        })
                    },
                )
            };
            let channel = |key: &String| {
                SourceSpec::Object(SourceObject {
                    uri: None,
                    key: Some(key.clone()),
                    kind: Some("channel".to_owned()),
                    alias: None,
                })
            };
            let sources = Sources::new(
                Arc::new(SourcesDeps {
                    store,
                    replication,
                    closing,
                    update: Arc::new(|| {}),
                    join_topic: {
                        let (joined, topics) = (joined.clone(), topics.clone());
                        Arc::new(move |topic: &str| {
                            lock(&joined).push(topic.to_owned());
                            lock(&topics).insert(topic.to_owned());
                        })
                    },
                    leave_topic: {
                        let topics = topics.clone();
                        Arc::new(
                            move |topic: String| -> Pin<Box<dyn Future<Output = ()> + Send>> {
                                let topics = topics.clone();
                                Box::pin(async move {
                                    tokio::task::yield_now().await;
                                    lock(&topics).remove(&topic);
                                })
                            },
                        )
                    },
                    make_apply: {
                        let opens = opens.clone();
                        Arc::new(move |key: &str| {
                            opens.pass(key);
                            Apply::new(key.to_owned())
                        })
                    },
                    flush: Arc::new(|| Box::pin(async {})),
                    release_landing,
                    add_access_key,
                    cache_file: dir.path().join("catalog-cache.json"),
                    local_db: None,
                    worklet: true,
                    cap: 1,
                    max_active: Some(1),
                }),
                &[channel(&awake), channel(&keys[0]), channel(&keys[1])],
            );
            assert!(
                tokio::time::timeout(LONG, sources.wake(&awake, true))
                    .await
                    .expect("the first open ends")
                    .is_some()
            );
            Self {
                sources,
                awake,
                keys,
                joined,
                topics,
                released,
                hold,
                held,
                opens,
                saving,
                saved,
                _dir: dir,
            }
        }

        /// Wakes `key` in a task of its own, once its open is putting `awake` to sleep.
        async fn wake_held(&self, key: &str) -> tokio::task::JoinHandle<bool> {
            let waking = self.wake(key);
            tokio::time::timeout(LONG, self.held.notified())
                .await
                .expect("the open puts the awake channel to sleep first");
            waking
        }

        fn wake(&self, key: &str) -> tokio::task::JoinHandle<bool> {
            let (sources, key) = (self.sources.clone(), key.to_owned());
            tokio::spawn(async move { sources.wake(&key, true).await.is_some() })
        }

        fn follow(&self, key: &str) -> tokio::task::JoinHandle<Result<Source, String>> {
            let (sources, key) = (self.sources.clone(), key.to_owned());
            tokio::spawn(async move {
                let spec = SourceSpec::Object(SourceObject {
                    uri: None,
                    key: Some(key),
                    kind: Some("channel".to_owned()),
                    alias: None,
                });
                sources.add(spec, true).await
            })
        }

        fn unfollow(&self, key: &str) -> tokio::task::JoinHandle<bool> {
            let (sources, key) = (self.sources.clone(), key.to_owned());
            tokio::spawn(async move { sources.remove(&key).await.removed })
        }
    }

    async fn ended<T>(task: tokio::task::JoinHandle<T>) -> T {
        tokio::time::timeout(LONG, task)
            .await
            .expect("the task ends")
            .expect("the task does not panic")
    }

    /// An unfollow sent while the channel's open is in flight waits for that open, as
    /// `removeSource` awaits `src.opening`. Without the wait it ended first: the open then
    /// registered the bee and joined the unfollowed channel's topic again, and the landing it
    /// purged came back with the bee.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unfollow_waits_for_the_open_in_flight() {
        let pool = Pool::open().await;
        let unfollowed = pool.keys[0].clone();
        let waking = pool.wake_held(&unfollowed).await;
        let mut removing = tokio::spawn({
            let (sources, key) = (pool.sources.clone(), unfollowed.clone());
            async move { sources.remove(&key).await.removed }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut removing)
                .await
                .is_err(),
            "the unfollow ended while the open was in flight"
        );
        pool.hold.add_permits(1);
        assert!(
            !ended(waking).await,
            "the open of an unfollowed channel woke it"
        );
        assert!(ended(removing).await);
        assert_eq!(pool.sources.active_count(), 0);
        assert!(
            !lock(&pool.joined).contains(&format!("channel:{unfollowed}")),
            "the unfollowed channel's topic was joined"
        );
        assert_eq!(
            lock(&pool.released).last(),
            Some(&(unfollowed, true)),
            "the unfollow purges the landing after the open"
        );
    }

    /// Two channels opened side by side take turns, as `wakeSource` opens under `withPoolLock`:
    /// the second waits for the first, then puts it to sleep. Side by side, the second found
    /// room under the cap while the first was opening, and both stayed awake.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn channels_open_one_at_a_time_under_the_cap() {
        let pool = Pool::open().await;
        pool.hold.add_permits(1);
        *lock(&pool.opens.key) = Some(pool.keys[0].clone());
        let first = pool.wake(&pool.keys[0]);
        tokio::time::timeout(LONG, pool.opens.entered.notified())
            .await
            .expect("the first open made its room");
        let second = pool.wake(&pool.keys[1]);
        // The second open runs to its end here unless it waits its turn.
        tokio::time::sleep(Duration::from_millis(500)).await;
        pool.opens.go();
        assert!(ended(first).await);
        assert!(ended(second).await);
        assert_eq!(
            pool.sources.active_count(),
            1,
            "more channels are awake than the cap"
        );
        assert!(!pool.sources.get(&pool.awake).expect("followed").active());
    }

    /// A wake sent while the channel goes to sleep waits for that sleep and then opens the
    /// channel again, as `wakeSource` awaits `src.closing`. Without the wait it handed out the
    /// bee the sleep then closed.
    #[tokio::test]
    async fn a_wake_waits_for_the_sleep_in_flight() {
        let pool = Pool::open().await;
        let record = pool.sources.get(&pool.awake).expect("followed");
        let refreshing = record.refresh_gate.lock().await;
        let sleeping = tokio::spawn({
            let (sources, record) = (pool.sources.clone(), record.clone());
            async move { sources.hibernate(&record).await }
        });
        // On this one thread the sleep runs up to the refresh it does before it closes the bee.
        tokio::task::yield_now().await;
        let waking = pool.wake(&pool.awake);
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(refreshing);
        pool.hold.add_permits(1);
        ended(sleeping).await;
        assert!(ended(waking).await);
        assert!(
            record.active(),
            "the wake handed out the bee going to sleep"
        );
    }

    /// Opening and closing a channel leaves nothing of the closed bee in memory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_bee_is_released() {
        let pool = Pool::open().await;
        pool.hold.add_permits(1);
        let record = pool.sources.get(&pool.awake).expect("followed");
        let mut closed = Vec::new();
        for _ in 0..5 {
            let bee = pool.sources.wake(&pool.awake, true).await.expect("open");
            closed.push(Arc::downgrade(&bee));
            drop(bee);
            pool.sources.hibernate(&record).await;
        }
        let kept = || closed.iter().filter(|bee| bee.strong_count() > 0).count();
        // A task the bee started may end a little after the close.
        let _ = tokio::time::timeout(LONG, async {
            while kept() > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert_eq!(kept(), 0, "closed bees still in memory, of 5");
    }

    /// A title the owner adds while the channel is open arrives, and the update offers the
    /// channel's cores to peers again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_update_of_an_open_channel_registers_its_cores() {
        use super::super::channel::{Channel, Hooks};

        let pool = Pool::open().await;
        pool.hold.add_permits(1);
        let owner = crate::mnemonic::derive_identity_from_seed([9; 32]);
        let key = owner.channel_key.clone();
        let deps = &pool.sources.deps;
        // The owner is another device: its own store, and a link between the two.
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::open(dir.path()).expect("corestore");
        let replication = ScopedReplication::new(store.clone(), deps.closing.clone());
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let info = |is_initiator| protomux::StreamInfo {
            is_initiator,
            handshake_hash: Some([7; 64]),
            ..protomux::StreamInfo::default()
        };
        let ours = protomux::Mux::new(ar, aw, info(true));
        let theirs = protomux::Mux::new(br, bw, info(false));
        deps.store.replicate(&ours);
        store.replicate(&theirs);
        let channel = Channel::open(
            store.namespace("made-up-owner"),
            None,
            parse_hex32(&key).expect("channel key"),
            Some(owner.genesis_key_pair.clone()),
            Apply::new(&key),
            Hooks::default(),
            replication.wakeup_for("made-up-owner"),
            deps.closing.clone(),
            true,
        )
        .await
        .expect("owner channel");

        ended(pool.follow(&key)).await.expect("the follow");
        let bee = tokio::time::timeout(LONG, pool.sources.wake(&key, true))
            .await
            .expect("the open ends")
            .expect("open");
        // Forget what the open registered, so that only an update can bring it back.
        let scope = format!("channel:{key}");
        let core = hypercore::crypto::discovery_key(&bee.key);
        let registered = || {
            deps.replication
                .scopes_for_discovery(&core)
                .contains(&scope)
        };
        assert!(registered(), "premise: the open registers the core");
        deps.replication.unregister_scope(&scope);
        assert!(!registered(), "premise: forgotten");

        let title = json!({
            "type": "announce",
            "id": "made:9x0",
            "title": "Made up",
            "size": 4096,
            "sha256": "a".repeat(64),
            "blobs": "09".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4096 },
        });
        tokio::time::timeout(LONG, Channel::append(&channel, title))
            .await
            .expect("the owner can write")
            .expect("append");
        let writer = channel.auto();
        let record = pool.sources.get(&key).expect("followed");
        let _ = tokio::time::timeout(LONG, async {
            while record.entries().is_empty() || !registered() {
                let woken = bee.wakeup(writer.local_key, writer.local.length()).await;
                woken.expect("wakeup");
                pool.sources.refresh(&key, false).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert_eq!(record.entries().len(), 1, "the new title arrives");
        assert!(registered(), "the update did not register the cores");
        channel.close().await;
    }
    /// A follow sent while an unfollow of the same channel cleans up waits for that cleanup,
    /// topic leave included. Side by side, the follow opened a new record and joined the topic,
    /// and the unfollow then left it: the channel looked awake with no subscription, so no later
    /// wake joined it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refollow_waits_for_the_unfollow_in_flight() {
        let pool = Pool::open().await;
        let key = pool.awake.clone();
        let topic = format!("channel:{key}");
        assert!(lock(&pool.topics).contains(&topic));
        let removing = pool.unfollow(&key);
        tokio::time::timeout(LONG, pool.held.notified())
            .await
            .expect("the unfollow purges the landing");
        let following = pool.follow(&key);
        // A follow that does not wait wakes the channel and joins its topic here.
        tokio::time::sleep(Duration::from_millis(500)).await;
        pool.hold.add_permits(1);
        assert!(ended(removing).await);
        let followed = ended(following).await.expect("the follow");
        assert_eq!(followed.active, Some(true), "the follow woke the channel");
        assert!(
            lock(&pool.topics).contains(&topic),
            "the unfollow left the topic of the channel followed again"
        );
    }

    /// Unfollow, follow and unfollow again while the first unfollow still cleans up. The second
    /// unfollow found no record (the follow waited for the cleanup), answered `removed: false`,
    /// and the follow then followed the channel the user unfollowed last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unfollow_sent_after_a_waiting_refollow_runs_after_it() {
        let pool = Pool::open().await;
        let key = pool.awake.clone();
        let topic = format!("channel:{key}");
        let removing = pool.unfollow(&key);
        tokio::time::timeout(LONG, pool.held.notified())
            .await
            .expect("the unfollow purges the landing");
        let following = pool.follow(&key);
        // The follow takes its place before the second unfollow is sent.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let unfollowing = pool.unfollow(&key);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !unfollowing.is_finished(),
            "the second unfollow answered before the follow sent ahead of it"
        );
        pool.hold.add_permits(1);
        assert!(ended(removing).await);
        ended(following).await.expect("the follow");
        // The second unfollow purges the landing of the channel the follow woke.
        pool.hold.add_permits(1);
        assert!(ended(unfollowing).await, "the second unfollow");
        assert!(
            pool.sources.get(&key).is_none() && !lock(&pool.topics).contains(&topic),
            "the channel unfollowed last is still followed"
        );
    }

    /// An unfollow sent after an access link of the same channel runs after it, though the link
    /// first waits for the identity lock to save its epoch key. With its place taken after that
    /// wait, the unfollow ended first, finding nothing, and the link then followed the channel.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unfollow_sent_after_an_access_link_runs_after_it() {
        let pool = Pool::open().await;
        let key = "ab".repeat(32);
        let link = format!("peartube://access/{key}:1:{}", "cd".repeat(32));
        let following = {
            let sources = pool.sources.clone();
            tokio::spawn(async move { sources.add(SourceSpec::Uri(link), false).await })
        };
        tokio::time::timeout(LONG, pool.saving.notified())
            .await
            .expect("the link saves its epoch key");
        let unfollowing = pool.unfollow(&key);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !unfollowing.is_finished(),
            "the unfollow answered before the access link sent ahead of it"
        );
        pool.saved.add_permits(1);
        let followed = ended(following)
            .await
            .expect("the link follows its channel");
        assert_eq!(followed.key, key);
        assert!(ended(unfollowing).await, "the unfollow removes the channel");
        assert!(
            pool.sources.get(&key).is_none(),
            "the channel unfollowed last is still followed"
        );
    }
}
