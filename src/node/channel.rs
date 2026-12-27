//! `src/node/channel.js`: the unified Channel trackers (Autobee) and their view reads.
//!
//! One Autobee per channel, with `apply.rs`'s ACL as its handlers. Reads go through the applied
//! view; writes append an op and wait until the local core is durable. Followed channels open
//! their own Autobee under a `channel:<key>` namespace and share the node's wakeup discipline.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use autobee::Autobee;
use autobee::apply_view::{Handlers, WakeupCapability};
use autobee::types::Key;
use autobee::updates::Changes;
use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::future::BoxFuture;
use hyperbee::{Bee, RangeOptions};
use hypercore::core::Session;
use hypercore::crypto::KeyPair;
use protomux_wakeup::WakeupSwarm;
use serde_json::Value;

use super::apply::Apply;
use super::blobs::{ChannelView, SendFuture, ViewEntries};
use super::replication::ScopedReplication;
use crate::protocol::{clean_text, decode_op, hex_encode, is_hex64, is_system_view_key};

/// A read waits at most this long for the view to apply (channel.js `applied`).
const APPLIED_TIMEOUT: Duration = Duration::from_secs(1);
/// `VIEW_READ_TIMEOUT_MS`: how long one view read may wait for a block.
const VIEW_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// `isViewUnavailable`: the block is not on disk and no peer served it in time.
fn is_view_unavailable(error: &hyperbee::Error) -> bool {
    matches!(
        error,
        hyperbee::Error::BlockNotAvailable | hyperbee::Error::Core(hypercore::CoreError::Timeout)
    )
}

async fn bounded_update<E: std::fmt::Display>(
    limit: Duration,
    update: impl Future<Output = Result<(), E>>,
) -> Result<(), String> {
    match tokio::time::timeout(limit, update).await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => Ok(()),
    }
}
/// A write polls the local core at this cadence until it is durable.
const WRITE_POLL: Duration = Duration::from_millis(500);
/// The roles a grant may name.
const ROLES: [&str; 3] = ["owner", "mod", "writer"];

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

/// Channel errors keep the JS message where the message is the contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelError(pub String);

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ChannelError {}

impl From<Box<dyn std::error::Error + Send + Sync>> for ChannelError {
    fn from(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self(error.to_string())
    }
}

impl From<autobee::boot::Error> for ChannelError {
    fn from(error: autobee::boot::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<corestore::Error> for ChannelError {
    fn from(error: corestore::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<hyperbee::Error> for ChannelError {
    fn from(error: hyperbee::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<std::io::Error> for ChannelError {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

/// What a channel write needs from the identity (the vault), without owning it.
pub trait AppendAuthority: Send + Sync {
    /// `ctx.identity.idVault.channelKey`, if there is a vault.
    fn vault_channel_key(&self) -> Option<String>;
    /// `ctx.identity.idVault.ownerPublicKey`.
    fn owner_public_key(&self) -> Option<String>;
    /// `ctx.identity.idVault.signClaim(primaryKey, writerHex)`.
    fn sign_claim(&self, channel: &str, writer: &str) -> Option<String>;
    /// `ctx.identity.markAccountUsed()`: before a record reaches the log.
    fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>>;
    /// `ctx.identity.epochAccess(epoch)`: `(epochKey, accessUri)` when this device manages epoch keys.
    fn epoch_access(&self, _epoch: u64) -> Option<(String, String)> {
        None
    }
    /// `ctx.identity.isVaultLocked()`.
    fn vault_locked(&self) -> bool {
        false
    }
    /// Changes whenever `ctx.identity.idVault` is replaced (lock, unlock, seed switch): a write
    /// compares it around its owner read.
    fn vault_generation(&self) -> u64 {
        0
    }
}

/// `ctx.update()`: a change notification.
pub type UpdateHook = Arc<dyn Fn() + Send + Sync>;
/// `ctx.net.joinOverlayTopic(...)`: called with the tracker id on a write.
pub type JoinTopicHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Everything the channel reaches outside itself.
#[derive(Default)]
pub struct Hooks {
    /// Only allow synthetic announces from this local writer.
    pub fixture: bool,
    /// `ctx.update()` after a change.
    pub update: Option<UpdateHook>,
    /// `ctx.net.joinOverlayTopic(...)` on a write.
    pub join_topic: Option<JoinTopicHook>,
}

/// One landed core of a fast-forward view: which core, and whether the channel still holds it.
struct Landing {
    hex: [u8; 32],
    held: bool,
}

/// One landing's place in the flat open map. `openLanding` records the core before `ready` answers, so
/// the slot exists from the call on: a purge or a supersede during `store.get` finds it, and the open
/// that resolves afterwards has nothing to fill.
#[derive(Default)]
struct LandingSlot {
    state: Mutex<SlotState>,
}

#[derive(Default)]
struct SlotState {
    /// The open session, once `store.get` answered.
    session: Option<Arc<Session>>,
    /// `closeWhenWhole` asked for this landing while its open was still in flight.
    close_when_whole: bool,
}

/// `mirrorLanding`/`releaseLanding`/`closeWhenWhole` from `channel.js`.
///
/// Fast-forward lands only on views stamped by the channel owner; a landing leaves those cores
/// sparse here, so they are kept whole and live: this node can then hand the landing on when the
/// owner is unreachable, and never stalls on a block only the owner holds. Landings are held per
/// channel: a channel that lands again on new keys closes its old cores, a sleeping channel keeps
/// its landed cores open only until they are whole, and an unfollowed channel purges them.
pub struct Landings {
    store: Corestore,
    closing: Arc<AtomicBool>,
    worklet: bool,
    replication: Option<Arc<ScopedReplication>>,
    /// Channel hex -> `system`/`view` landing.
    by_channel: Mutex<HashMap<String, HashMap<&'static str, Landing>>>,
    /// Core hex -> the landing's slot, reserved before the open resolves; the relay seeds the
    /// sessions in it and the node closes them.
    open: Mutex<HashMap<[u8; 32], Arc<LandingSlot>>>,
}

impl Landings {
    pub fn new(store: Corestore, closing: Arc<AtomicBool>) -> Arc<Self> {
        Self::new_with_options(store, closing, false, None)
    }

    pub fn new_with_options(
        store: Corestore,
        closing: Arc<AtomicBool>,
        worklet: bool,
        replication: Option<Arc<ScopedReplication>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            closing,
            worklet,
            replication,
            by_channel: Mutex::new(HashMap::new()),
            open: Mutex::new(HashMap::new()),
        })
    }

    /// The landed cores open and resolved, as the relay seeds them. `seedableCores` seeds a landing
    /// by the session's own length and byte length, and skips one whose open has not answered.
    pub fn open_cores(&self) -> Vec<([u8; 32], u64, u64)> {
        let open = lock(&self.open);
        let mut out = Vec::new();
        for (hex, slot) in open.iter() {
            let Some(session) = lock(&slot.state).session.clone() else {
                continue;
            };
            out.push((*hex, session.length(), session.byte_length()));
        }
        out
    }

    /// The landed cores currently held open, as the relay seeds them.
    pub fn open_keys(&self) -> Vec<[u8; 32]> {
        self.open_cores()
            .into_iter()
            .map(|(key, _, _)| key)
            .collect()
    }

    fn held_elsewhere(&self, hex: &[u8; 32], channel_hex: &str) -> bool {
        let by_channel = lock(&self.by_channel);
        Self::held_elsewhere_in(&by_channel, hex, channel_hex)
    }

    fn held_elsewhere_in(
        by_channel: &HashMap<String, HashMap<&'static str, Landing>>,
        hex: &[u8; 32],
        channel_hex: &str,
    ) -> bool {
        by_channel.iter().any(|(channel, recs)| {
            channel != channel_hex && recs.values().any(|rec| rec.held && &rec.hex == hex)
        })
    }

    /// Remove this landing's slot only while it is still the slot at its key: a re-landing that took the
    /// key over keeps its own session.
    fn drop_slot(&self, hex: &[u8; 32], slot: &Arc<LandingSlot>) {
        let removed = {
            let mut open = lock(&self.open);
            let ours = open
                .get(hex)
                .is_some_and(|current| Arc::ptr_eq(current, slot));
            if ours { open.remove(hex) } else { None }
        };
        let session = removed.and_then(|slot| lock(&slot.state).session.take());
        if let Some(session) = session {
            session.close();
        }
    }

    #[cfg(test)]
    fn open_landing(self: &Arc<Self>, hex: [u8; 32]) {
        self.open_landing_for(hex, "");
    }

    fn open_landing_for(self: &Arc<Self>, hex: [u8; 32], channel_hex: &str) {
        if let Some(rep) = &self.replication
            && !channel_hex.is_empty()
        {
            rep.register_key(hex, &format!("channel:{channel_hex}"));
        }
        // Phones and desktop worklets keep landed system/view cores sparse so large channels
        // and metadata mirrors never download wholesale onto client devices.
        if self.worklet || self.closing.load(Ordering::Acquire) {
            return;
        }
        let slot = {
            let mut open = lock(&self.open);
            if open.contains_key(&hex) {
                return;
            }
            // The slot is recorded before the await, as `landedCores.set` is: a purge or a
            // supersede while `store.get` runs must find it, or the session it resolves to would
            // outlive the landing that asked for it.
            let slot = Arc::new(LandingSlot::default());
            open.insert(hex, Arc::clone(&slot));
            slot
        };
        let landings = Arc::clone(self);
        let store = self.store.clone();
        let scope = (!channel_hex.is_empty()).then(|| format!("channel:{channel_hex}"));
        tokio::spawn(async move {
            let Ok(session) = store.get(StoreGetOptions::key(hex)).await else {
                return;
            };
            if let (Some(rep), Some(scope)) = (&landings.replication, &scope) {
                rep.register_core(session.core(), scope);
            }
            let session = Arc::new(session);
            // Locks are taken in the map-then-slot order every accessor uses.
            let ours = {
                let open = lock(&landings.open);
                let ours = open
                    .get(&hex)
                    .is_some_and(|current| Arc::ptr_eq(current, &slot))
                    && !landings.closing.load(Ordering::Acquire);
                if ours {
                    lock(&slot.state).session = Some(Arc::clone(&session));
                }
                ours
            };
            if !ours {
                // The landing went while its open was in flight.
                session.close();
                return;
            }
            if lock(&slot.state).close_when_whole {
                // The channel hibernated during the open: keep the landing only until it is whole.
                landings.hold_until_whole(hex, slot);
                return;
            }
            let _ = session.download(0, None, false).await;
        });
    }

    fn drop_landing(&self, hex: &[u8; 32]) {
        let slot = lock(&self.open).remove(hex);
        let session = slot.and_then(|slot| lock(&slot.state).session.take());
        if let Some(session) = session {
            session.close();
        }
    }

    fn close_when_whole(self: &Arc<Self>, hex: [u8; 32]) {
        let Some(slot) = lock(&self.open).get(&hex).cloned() else {
            return;
        };
        {
            let mut state = lock(&slot.state);
            if state.session.is_none() {
                // Still opening: the open task takes it from here.
                state.close_when_whole = true;
                return;
            }
        }
        self.hold_until_whole(hex, slot);
    }

    /// Keep a landing open only until it is whole, then close it (`closeWhenWhole`).
    fn hold_until_whole(self: &Arc<Self>, hex: [u8; 32], slot: Arc<LandingSlot>) {
        let landings = Arc::clone(self);
        tokio::spawn(async move {
            let Some(core) = lock(&slot.state).session.clone() else {
                return;
            };
            let length = core.length();
            if !core.has_range(0, length) {
                let _ = core.download(0, Some(length), false).await;
            }
            if !landings.held_elsewhere(&hex, "") {
                landings.drop_slot(&hex, &slot);
            }
        });
    }

    /// `mirrorLanding(changes, channelHex)`.
    pub fn mirror_landing(self: &Arc<Self>, changes: Changes, channel_hex: &str) {
        let mut newly_held: Vec<[u8; 32]> = Vec::new();
        let mut superseded: Vec<[u8; 32]> = Vec::new();
        {
            let mut by_channel = lock(&self.by_channel);
            {
                let recs = by_channel.entry(channel_hex.to_owned()).or_default();
                // An update means the channel is awake: a landing it let close while asleep
                // follows the owner again.
                for rec in recs.values_mut() {
                    if !rec.held {
                        rec.held = true;
                        newly_held.push(rec.hex);
                    }
                }
            }
            for name in ["system", "view"] {
                let Some(change) = changes.get(name) else {
                    continue;
                };
                if change.incremental {
                    continue;
                }
                let Some(hex) = change.to.and_then(|to| to.key) else {
                    continue;
                };
                let previous = by_channel
                    .get(channel_hex)
                    .and_then(|recs| recs.get(name))
                    .map(|rec| rec.hex);
                if previous == Some(hex) {
                    continue;
                }
                let held_elsewhere = previous.is_some_and(|previous| {
                    Self::held_elsewhere_in(&by_channel, &previous, channel_hex)
                });
                newly_held.push(hex);
                by_channel
                    .entry(channel_hex.to_owned())
                    .or_default()
                    .insert(name, Landing { hex, held: true });
                if let Some(previous) = previous
                    && !held_elsewhere
                {
                    superseded.push(previous);
                }
            }
        }
        for hex in newly_held {
            self.open_landing_for(hex, channel_hex);
        }
        for hex in superseded {
            self.drop_landing(&hex);
        }
    }

    /// `releaseLanding(channelHex, { purge })`: a hibernating channel closes its landing once it
    /// is whole; an unfollowed one closes and purges it now.
    pub async fn release_landing(self: &Arc<Self>, channel_hex: &str, purge: bool) {
        let recs: Vec<[u8; 32]> = {
            let mut by_channel = lock(&self.by_channel);
            if purge {
                by_channel
                    .remove(channel_hex)
                    .map(|recs| recs.values().map(|rec| rec.hex).collect())
                    .unwrap_or_default()
            } else {
                match by_channel.get_mut(channel_hex) {
                    Some(recs) => recs
                        .values_mut()
                        .map(|rec| {
                            rec.held = false;
                            rec.hex
                        })
                        .collect(),
                    None => Vec::new(),
                }
            }
        };
        for hex in recs {
            if self.held_elsewhere(&hex, channel_hex) {
                continue;
            }
            if !purge {
                self.close_when_whole(hex);
                continue;
            }
            // `withCoreHeld`: no peer's request reopens the core while it is purged.
            let _hold = match &self.replication {
                Some(rep) => Some(rep.hold_core(&hex).await),
                None => None,
            };
            self.drop_landing(&hex);
            let discovery = hypercore::crypto::discovery_key(&hex);
            let _ = self.store.purge(&discovery).await;
        }
    }

    /// `close()`: every landing goes.
    pub async fn close(&self) {
        let open: Vec<Arc<LandingSlot>> = lock(&self.open).drain().map(|(_, slot)| slot).collect();
        for slot in open {
            let session = lock(&slot.state).session.take();
            if let Some(session) = session {
                session.close();
            }
        }
        lock(&self.by_channel).clear();
    }
}

/// The apply handlers plus the founder key pair, which `Apply` itself does not carry.
struct ChannelHandlers {
    apply: Apply,
    key_pair: Option<KeyPair>,
}

impl Handlers for ChannelHandlers {
    fn apply<'a, 'b>(
        &'a self,
        nodes: &'a [autobee::types::Node],
        view: &'a Bee,
        host: &'a autobee::apply_calls::ApplyCalls<'a, 'b>,
    ) -> autobee::apply_calls::BoxFuture<'a, autobee::apply_calls::Result<()>> {
        self.apply.apply(nodes, view, host)
    }

    fn is_trusted<'a>(
        &'a self,
        key: &'a Key,
        reference: Option<&'a Bee>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        self.apply.is_trusted(key, reference)
    }

    fn update<'a>(
        &'a self,
        view: &'a Bee,
        changes: &'a Changes,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.apply.update(view, changes)
    }

    fn has_update(&self) -> bool {
        self.apply.has_update()
    }

    fn key_pair(&self) -> Option<KeyPair> {
        self.key_pair.clone()
    }

    fn wakeup_capability(&self) -> Option<WakeupCapability> {
        None
    }
}

pub(crate) async fn collect_autobee_discs(bee: &Arc<Autobee>, out: &mut HashSet<[u8; 32]>) {
    out.insert(hypercore::crypto::discovery_key(&bee.key));
    out.insert(*bee.bootstrap.discovery_key());
    out.insert(*bee.local.discovery_key());
    {
        // The read can wait for a peer, and the updates of the bee need the lock.
        let system = bee.system.lock().await.bee.clone();
        out.insert(hypercore::crypto::discovery_key(&system.key()));
        if let Ok(cores) = system.cores(false).await {
            for key in cores {
                out.insert(hypercore::crypto::discovery_key(&key));
            }
        }
    }
    out.insert(hypercore::crypto::discovery_key(&bee.view.view().key()));
    if let Ok(cores) = bee.view.view().cores(false).await {
        for key in cores {
            out.insert(hypercore::crypto::discovery_key(&key));
        }
    }
    out.insert(hypercore::crypto::discovery_key(
        &bee.working_view.view().key(),
    ));
    if let Ok(cores) = bee.working_view.view().cores(false).await {
        for key in cores {
            out.insert(hypercore::crypto::discovery_key(&key));
        }
    }
    let writers = bee.writers.lock().await;
    for key in writers.keys() {
        out.insert(hypercore::crypto::discovery_key(&key));
        if let Some(writer) = writers.get(&key) {
            out.insert(*writer.core.discovery_key());
        }
    }
    for key in writers.pending.as_slice() {
        out.insert(hypercore::crypto::discovery_key(key));
    }
}

/// `readChannelAnnounces(store, nsName, keyHex)`: opens another channel of this store from disk,
/// read-only, and returns the announces in its view.
pub async fn read_channel_announces(
    ns: &Corestore,
    key: [u8; 32],
) -> Result<Vec<Value>, ChannelError> {
    let handlers = Arc::new(ChannelHandlers {
        apply: Apply::new(hex_encode(&key)),
        key_pair: None,
    });
    let bee = Autobee::open(ns, Some(key), handlers).await?;
    let read = match bee.update().await {
        Ok(()) => view_announces(bee.view.view()).await,
        Err(error) => Err(ChannelError(error.to_string())),
    };
    bee.close().await?;
    read
}

async fn view_announces(view: &Bee) -> Result<Vec<Value>, ChannelError> {
    let mut stream = view.range(RangeOptions::default());
    let mut ops = Vec::new();
    while let Some(entry) = stream.next().await? {
        let key = String::from_utf8_lossy(&entry.key);
        if is_system_view_key(&key) || key.starts_with("source/") {
            continue;
        }
        if let Some(op) = decode_op(entry.value)
            && op.get("type").and_then(Value::as_str) == Some("announce")
        {
            ops.push(op);
        }
    }
    Ok(ops)
}

/// A unified Channel tracker.
pub struct Channel {
    // A locked first launch has a primary key but no tracker. The same channel
    // handle is shared by identity, catalog and blobs across the first unlock.
    auto: std::sync::OnceLock<Arc<Autobee>>,
    // An unlock may have booted the writer but still owe the first record.
    ready: AtomicBool,
    primary_key: String,
    primary_buf: [u8; 32],
    writer_cores: Mutex<HashMap<String, Session>>,
    /// Reconcile runs one at a time, as `writerSync` chains them.
    writer_sync: tokio::sync::Mutex<()>,
    landings: Arc<Landings>,
    use_primary: AtomicBool,
    /// `isGuest`: a throwaway `channel:guest` with no role and no writers.
    guest: AtomicBool,
    /// `createdHere`: this store created the channel (`founder.rs`).
    created_here: AtomicBool,
    has_entries: AtomicBool,
    authority: Mutex<Option<Arc<dyn AppendAuthority>>>,
    hooks: Hooks,
    tracker: Corestore,
    closing: Arc<AtomicBool>,
    /// `channel.closing`: set once `close` starts, before the node's `closing` may be.
    closed: AtomicBool,
    worklet: bool,
    replication: Option<Arc<ScopedReplication>>,
}

impl Channel {
    /// Boots the tracker (`new Autobee(chNs, keyOrNull, opts)`).
    ///
    /// `primary` is the channel key resolved before the store opens (the target key, the founder
    /// key pair's public key, or the stored local core's key). `wakeup` is the channel's wakeup swarm.
    #[allow(clippy::too_many_arguments)] // the reference's tracker fields, in order
    pub async fn open(
        tracker: Corestore,
        target: Option<[u8; 32]>,
        primary: [u8; 32],
        founder: Option<KeyPair>,
        apply: Apply,
        hooks: Hooks,
        wakeup: Arc<WakeupSwarm>,
        closing: Arc<AtomicBool>,
        worklet: bool,
    ) -> Result<Arc<Self>, ChannelError> {
        Self::open_with_replication(
            tracker, target, primary, founder, apply, hooks, wakeup, closing, worklet, None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_replication(
        tracker: Corestore,
        target: Option<[u8; 32]>,
        primary: [u8; 32],
        founder: Option<KeyPair>,
        apply: Apply,
        hooks: Hooks,
        wakeup: Arc<WakeupSwarm>,
        closing: Arc<AtomicBool>,
        worklet: bool,
        replication: Option<Arc<ScopedReplication>>,
    ) -> Result<Arc<Self>, ChannelError> {
        let channel = Self::pending(tracker, primary, hooks, closing, worklet, replication);
        channel.boot(target, founder, apply, wakeup).await?;
        channel.set_use_primary(target.is_some());
        channel.mark_ready();
        Ok(channel)
    }

    pub(super) async fn boot(
        &self,
        target: Option<[u8; 32]>,
        founder: Option<KeyPair>,
        apply: Apply,
        wakeup: Arc<WakeupSwarm>,
    ) -> Result<&Arc<Autobee>, ChannelError> {
        let handlers = Arc::new(ChannelHandlers {
            apply,
            key_pair: founder,
        });
        let auto = Autobee::open_with_wakeup(&self.tracker, target, handlers, wakeup).await?;
        if self.closing() || self.closed.load(Ordering::Acquire) {
            auto.close()
                .await
                .map_err(|e| ChannelError(e.to_string()))?;
            return Err(ChannelError("Node closing".into()));
        }
        Ok(self.auto.get_or_init(|| auto))
    }

    pub(super) fn pending(
        store: Corestore,
        primary: [u8; 32],
        hooks: Hooks,
        closing: Arc<AtomicBool>,
        worklet: bool,
        replication: Option<Arc<ScopedReplication>>,
    ) -> Arc<Self> {
        let primary_key = hex_encode(&primary);
        let landings = Landings::new_with_options(
            store.clone(),
            closing.clone(),
            worklet,
            replication.clone(),
        );
        Arc::new(Self {
            auto: std::sync::OnceLock::new(),
            ready: AtomicBool::new(false),
            primary_key,
            primary_buf: primary,
            writer_cores: Mutex::new(HashMap::new()),
            writer_sync: tokio::sync::Mutex::new(()),
            landings,
            use_primary: AtomicBool::new(false),
            guest: AtomicBool::new(false),
            created_here: AtomicBool::new(false),
            has_entries: AtomicBool::new(false),
            authority: Mutex::new(None),
            hooks,
            tracker: store,
            closing,
            closed: AtomicBool::new(false),
            worklet,
            replication,
        })
    }

    /// `ctx.channel.findingPeers`: the primary tracker's namespace holds its cores' update
    /// until the swarm flush answers (`network.js`).
    pub fn finding_peers(&self) -> corestore::FindingPeers {
        self.tracker.finding_peers()
    }

    /// `ctx.channel.landings`: `mirrorLanding`/`releaseLanding`, shared with every followed
    /// channel's apply hook.
    pub fn landings(&self) -> Arc<Landings> {
        self.landings.clone()
    }

    /// Discovery keys of the channel's own Autobee, writer, and landed cores (never volunteer cache).
    pub async fn known_system_discs(&self) -> HashSet<[u8; 32]> {
        let mut discs = HashSet::new();
        discs.insert(hypercore::crypto::discovery_key(&self.primary_buf));
        if let Some(auto) = self.auto() {
            collect_autobee_discs(auto, &mut discs).await;
        }
        for session in lock(&self.writer_cores).values() {
            discs.insert(*session.discovery_key());
        }
        for key in lock(&self.landings.open).keys() {
            discs.insert(hypercore::crypto::discovery_key(key));
        }
        discs
    }

    /// Installs the vault-backed authority once identity exists.
    pub fn set_authority(&self, authority: Arc<dyn AppendAuthority>) {
        *lock(&self.authority) = Some(authority);
    }

    pub(super) fn booted(&self) -> Option<&Arc<Autobee>> {
        self.auto.get()
    }

    pub(super) fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub fn auto(&self) -> Option<&Arc<Autobee>> {
        if !self.ready.load(Ordering::Acquire) {
            return None;
        }
        self.booted()
    }

    fn require_live(&self) -> Result<&Arc<Autobee>, ChannelError> {
        self.auto()
            .ok_or_else(|| ChannelError("Vault is locked".into()))
    }

    pub fn primary_key(&self) -> String {
        self.primary_key.clone()
    }

    pub fn primary_buf(&self) -> [u8; 32] {
        self.primary_buf
    }

    pub fn key(&self) -> [u8; 32] {
        self.primary_buf
    }

    /// `channel.writable`: the local writer is granted and not removed (JS `base.writable`), not
    /// "we hold the bootstrap key" — a granted writer is writable, a stranger never is.
    pub fn writable(&self) -> bool {
        self.auto().is_some_and(|auto| auto.writable())
    }

    pub fn local_key(&self) -> String {
        self.auto()
            .map(|auto| hex_encode(auto.local.key()))
            .unwrap_or_default()
    }

    /// `signsGenesis(bee)`: this store signs the base's genesis core, as its local writer. A
    /// Create retried after a failed one reopens a bootstrap first opened by key without the
    /// signer, and that bootstrap session stays read-only.
    pub fn signs_genesis(&self) -> bool {
        self.auto().is_some_and(|auto| Self::is_genesis(auto))
    }

    pub(super) fn is_genesis(auto: &Autobee) -> bool {
        auto.local.writable() && *auto.local.key() == auto.key
    }

    pub fn use_primary(&self) -> bool {
        self.auto().is_some() && self.use_primary.load(Ordering::Acquire)
    }

    pub fn mark_use_primary(&self) {
        self.use_primary.store(true, Ordering::Release);
    }

    /// `usePrimaryChannel = ...` at boot.
    pub fn set_use_primary(&self, value: bool) {
        self.use_primary.store(value, Ordering::Release);
    }

    /// `isGuest` at boot: a guest node (`opts.guest`) with no account yet.
    pub fn set_guest(&self, value: bool) {
        self.guest.store(value, Ordering::Release);
    }

    pub fn is_guest(&self) -> bool {
        self.guest.load(Ordering::Acquire)
    }

    /// `createdHere` at boot.
    pub fn set_created_here(&self, value: bool) {
        self.created_here.store(value, Ordering::Release);
    }

    pub fn created_here(&self) -> bool {
        self.created_here.load(Ordering::Acquire)
    }

    /// `waitsForCopy`: this device may write (`vault_channel`, the channel of its vault, is this
    /// one) but holds nothing of the channel yet. Its first write needs the channel's first record,
    /// which any device or relay that has a copy can send.
    pub fn waits_for_copy(&self, vault_channel: Option<&str>) -> bool {
        !self.is_guest()
            && !self.writable()
            && vault_channel == Some(self.primary_key.as_str())
            && self
                .view()
                .is_some_and(|view| view.head().is_none_or(|head| head.length == 0))
    }

    /// `channel.local.length`: the local writer's oplog length.
    pub fn local_length(&self) -> u64 {
        self.auto().map_or(0, |auto| auto.local.length())
    }

    /// `ctx.life.closing`.
    pub fn closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    pub fn has_entries(&self) -> bool {
        self.has_entries.load(Ordering::Acquire)
    }

    pub fn mark_has_entries(&self) {
        self.has_entries.store(true, Ordering::Release);
    }

    /// `applied(bee)`: race the update against a one-second cap, best-effort. The last complete
    /// view stands when the budget expires or the update rejects.
    pub async fn applied(&self) {
        if let Some(auto) = self.auto() {
            let _ = tokio::time::timeout(APPLIED_TIMEOUT, auto.update()).await;
        }
    }

    /// `applied` that surfaces an update which rejects before the cap expires; a timeout stays a
    /// benign budget expiry. The migrator uses this so a real update failure stops migration
    /// instead of trusting a stale view.
    pub async fn try_applied(&self) -> Result<(), String> {
        let auto = self.require_live().map_err(|e| e.to_string())?;
        bounded_update(APPLIED_TIMEOUT, auto.update()).await
    }

    /// `syncWriterCores`: hold an inactive core per linked device, straight from the
    /// authoritative `writer/*` view prefix so the apply handler stays pure.
    pub async fn sync_writer_cores(&self) {
        let _serial = self.writer_sync.lock().await;
        if self.closing.load(Ordering::Acquire) {
            return;
        }
        let Some(auto) = self.booted() else {
            return;
        };
        let wanted: HashSet<String> = match Self::read_prefix(auto.view.view(), "writer/").await {
            Ok(entries) => entries
                .into_iter()
                .filter_map(|(full, _)| {
                    let writer = full.strip_prefix("writer/")?.to_owned();
                    (is_hex64(&writer) && writer != self.primary_key).then_some(writer)
                })
                .collect(),
            Err(_) => return,
        };
        if self.closing.load(Ordering::Acquire) {
            return;
        }
        let stale: Vec<Session> = {
            let mut cores = lock(&self.writer_cores);
            let stale: Vec<String> = cores
                .keys()
                .filter(|key| !wanted.contains(*key))
                .cloned()
                .collect();
            stale
                .into_iter()
                .filter_map(|hex| cores.remove(&hex))
                .collect()
        };
        for core in stale {
            core.close();
        }
        for hex in wanted {
            if self.closing.load(Ordering::Acquire) {
                break;
            }
            if lock(&self.writer_cores).contains_key(&hex) {
                continue;
            }
            let Some(key) = parse_hex32(&hex) else {
                continue;
            };
            let mut opts = StoreGetOptions::key(key);
            opts.inactive = true;
            if let Ok(session) = self.tracker.get(opts).await {
                if let Some(rep) = &self.replication {
                    rep.register_core(session.core(), &format!("channel:{}", self.primary_key));
                }
                lock(&self.writer_cores).insert(hex, session);
            }
        }
    }

    /// The applied view as a hyperbee.
    pub fn view(&self) -> Option<&Bee> {
        self.auto().map(|auto| auto.view.view())
    }

    /// `view.get`: one decoded op.
    pub async fn view_get(&self, key: impl Into<Bytes>) -> Option<Value> {
        let entry = self.view()?.get(key.into().as_ref()).await.ok()??;
        decode_op(entry.value)
    }

    /// `view.get` under a write timeout so a read never hangs on a sparse record.
    pub async fn view_get_timeout(&self, key: &[u8]) -> Option<Value> {
        decode_op(self.view_get_raw_timeout(key).await?)
    }

    /// Every non-system view key and value.
    pub async fn view_entries(&self) -> Result<Vec<(String, Bytes)>, ChannelError> {
        let Some(view) = self.view() else {
            return Ok(Vec::new());
        };
        let mut stream = view.range(RangeOptions::default());
        let mut out = Vec::new();
        while let Some(entry) = stream.next().await? {
            let key = String::from_utf8_lossy(&entry.key).into_owned();
            out.push((key, entry.value));
        }
        Ok(out)
    }

    /// A prefix range (`gte: prefix`, `lt: prefix\xff`).
    pub async fn view_prefix(&self, prefix: &str) -> Result<Vec<(String, Bytes)>, ChannelError> {
        let Some(view) = self.view() else {
            return Ok(Vec::new());
        };
        Self::read_prefix(view, prefix).await
    }

    /// A view read that waits at most [`VIEW_READ_TIMEOUT`] for each block.
    fn bounded_range(view: &Bee, range: RangeOptions) -> hyperbee::RangeStream {
        let read = hyperbee::ReadOptions {
            timeout: Some(VIEW_READ_TIMEOUT),
            ..Default::default()
        };
        view.range_with_options(range, read)
    }

    /// The blob store's `readable_entries`.
    async fn readable_entries(&self) -> Result<ViewEntries, ChannelError> {
        let Some(view) = self.view() else {
            return Ok(Vec::new());
        };
        let mut stream = Self::bounded_range(view, RangeOptions::default());
        let mut out = Vec::new();
        loop {
            match stream.next().await {
                Ok(Some(entry)) => out.push((entry.key.to_vec(), entry.value.to_vec())),
                Ok(None) => return Ok(out),
                Err(error) if is_view_unavailable(&error) => return Ok(out),
                Err(error) => return Err(error.into()),
            }
        }
    }

    async fn read_prefix(view: &Bee, prefix: &str) -> Result<Vec<(String, Bytes)>, ChannelError> {
        let range = RangeOptions {
            gte: Some(Bytes::from(prefix.as_bytes().to_vec())),
            lt: Some(Bytes::from([prefix.as_bytes(), &[0xff]].concat())),
            ..RangeOptions::default()
        };
        let mut stream = Self::bounded_range(view, range);
        let mut out = Vec::new();
        while let Some(entry) = stream.next().await? {
            out.push((
                String::from_utf8_lossy(&entry.key).into_owned(),
                entry.value,
            ));
        }
        Ok(out)
    }

    /// `currentChannelEpoch()`.
    pub async fn current_epoch(&self) -> u64 {
        self.applied().await;
        let Some(view) = self.view() else {
            return 1;
        };
        match tokio::time::timeout(VIEW_READ_TIMEOUT, view.get(b"meta/epoch")).await {
            Ok(Ok(Some(entry))) => {
                let text = String::from_utf8_lossy(&entry.value);
                let parsed = text.trim().parse::<u64>().unwrap_or(1);
                parsed.max(1)
            }
            _ => 1,
        }
    }

    /// Raw bytes for `key` under a timeout so sparse reads never hang.
    pub async fn view_get_raw_timeout(&self, key: &[u8]) -> Option<Bytes> {
        match tokio::time::timeout(VIEW_READ_TIMEOUT, self.view()?.get(key)).await {
            Ok(Ok(Some(entry))) => Some(entry.value),
            _ => None,
        }
    }

    /// True when `key` is present in the applied view (including raw non-JSON sentinels like `revoked/<key>`).
    pub async fn view_has_key_timeout(&self, key: &[u8]) -> bool {
        self.view_get_raw_timeout(key).await.is_some()
    }

    async fn authority_matches_channel(&self, authority: &Arc<dyn AppendAuthority>) -> bool {
        if authority.vault_channel_key().as_deref() == Some(self.primary_key.as_str()) {
            return true;
        }
        if let Some(owner_raw) = self.view_get_raw_timeout(b"meta/owner").await {
            let owner_key = String::from_utf8_lossy(&owner_raw).trim().to_owned();
            return authority.owner_public_key().as_deref() == Some(owner_key.as_str());
        }
        false
    }

    /// `localRole()`: owner, the granted role, or `None`.
    pub async fn local_role(&self) -> Option<String> {
        if self.is_guest() || self.auto().is_none() {
            return None;
        }
        let writer = self.local_key();
        self.applied().await;
        if self
            .view_has_key_timeout(format!("revoked/{writer}").as_bytes())
            .await
        {
            return None;
        }
        if writer == self.primary_key {
            return Some("owner".to_owned());
        }
        if let Some(raw) = self
            .view_get_raw_timeout(format!("writer/{writer}").as_bytes())
            .await
            && let Ok(value) = serde_json::from_slice::<Value>(&raw)
            && let Some(role) = value.get("role").and_then(Value::as_str)
            && !role.is_empty()
        {
            return Some(role.to_owned());
        }
        let authority = lock(&self.authority).clone()?;
        self.authority_matches_channel(&authority)
            .await
            .then(|| "owner".to_owned())
    }

    /// `listWriters()`.
    pub async fn list_writers(&self) -> Vec<Value> {
        if self.is_guest() || self.auto().is_none() {
            return Vec::new();
        }
        self.applied().await;
        let self_hex = self.local_key();
        let primary_revoked = self
            .view_has_key_timeout(format!("revoked/{}", self.primary_key).as_bytes())
            .await;
        let mut out: Vec<Value> = Vec::new();
        let mut index_by_key: HashMap<String, usize> = HashMap::new();
        if !primary_revoked {
            index_by_key.insert(self.primary_key.clone(), 0);
            out.push(serde_json::json!({
                "key": self.primary_key,
                "role": "owner",
                "alias": "primary",
                "self": self.primary_key == self_hex,
                "indexer": true,
            }));
        }
        if let Ok(entries) = self.view_prefix("writer/").await {
            for (full, value) in entries {
                let key = full.get("writer/".len()..).unwrap_or_default().to_owned();
                let meta: Value = serde_json::from_slice(&value).unwrap_or(Value::Null);
                let role = meta
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("writer")
                    .to_owned();
                let alias = clean_text(meta.get("alias").and_then(Value::as_str), "");
                let indexer = (key == self.primary_key && !primary_revoked)
                    || meta
                        .get("indexer")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                let item = serde_json::json!({
                    "key": key,
                    "role": role,
                    "alias": alias,
                    "self": key == self_hex,
                    "indexer": indexer,
                });
                if let Some(&idx) = index_by_key.get(&key) {
                    out[idx] = item;
                } else {
                    index_by_key.insert(key, out.len());
                    out.push(item);
                }
            }
        }
        out
    }

    /// `append(op)`: durable, with the claim a linked device needs, guarded by a pre-append
    /// `dry_run` check so invalid, unauthorized, or no-op ops never grow the writer core.
    ///
    /// A write this device cannot get admitted (not a writer, and no claim apply accepts) waits
    /// until a grant lands it, with no limit: a caller that must give up bounds it with
    /// [`crate::node::admission::bound_admission`].
    pub async fn append(&self, op: Value) -> Result<(), ChannelError> {
        self.append_on(self.require_live()?, op).await
    }

    // Startup also appends init and owner records before publishing the writer.
    pub(super) async fn append_on(
        &self,
        auto: &Arc<Autobee>,
        op: Value,
    ) -> Result<(), ChannelError> {
        // Checked when this node writes, not in `decode_op`: replicated apply must index the same
        // ops as older nodes do.
        if let Some(reason) = crate::protocol::announce_write_error(&op, self.hooks.fixture) {
            return Err(ChannelError(reason.into()));
        }
        match self.start_write(auto, op).await? {
            Some((before, writable)) => self.landed(auto, before, writable).await,
            None => Ok(()),
        }
    }

    /// The owner record a claim of another channel's vault needs, read with no timeout: a slow
    /// record must not end the write. A lock or a seed switch during the read zeroized the vault
    /// that would sign the claim, so the write ends there.
    async fn claim_owner(
        &self,
        authority: &Arc<dyn AppendAuthority>,
    ) -> Result<Option<String>, ChannelError> {
        let generation = authority.vault_generation();
        let owner = self
            .until_closing(self.require_live()?.view.view().get(b"meta/owner"))
            .await??;
        if authority.vault_generation() != generation {
            return Err(ChannelError(if authority.vault_locked() {
                "Vault is locked".into()
            } else {
                "Vault changed during the write".into()
            }));
        }
        Ok(owner.map(|entry| String::from_utf8_lossy(&entry.value).trim().to_owned()))
    }

    /// `work`, or an error once the node begins to close. The claim's owner read waits for a peer
    /// that serves `meta/owner`, with no limit; a write that waits there must end with the close
    /// like one that waits for its grant.
    async fn until_closing<T>(&self, work: impl Future<Output = T>) -> Result<T, ChannelError> {
        let mut work = std::pin::pin!(work);
        loop {
            if self.closing() || self.closed.load(Ordering::Acquire) {
                return Err(ChannelError(
                    "Node closed before the write was durable".into(),
                ));
            }
            if let Ok(out) = tokio::time::timeout(WRITE_POLL, work.as_mut()).await {
                return Ok(out);
            }
        }
    }

    /// Everything up to Autobee holding the op. `Some((before, writable))` once appended, `None`
    /// when the dry-run accepts it as a no-op.
    async fn start_write(
        &self,
        auto: &Arc<Autobee>,
        op: Value,
    ) -> Result<Option<(u64, bool)>, ChannelError> {
        let writer_hex = hex_encode(auto.local.key());
        let authority = lock(&self.authority).clone();
        let writable = auto.writable();
        let vault_key = authority
            .as_ref()
            .and_then(|authority| authority.vault_channel_key());
        // Read only when the vault is another channel's: this channel's vault claims without it,
        // and a joiner that no peer has served the record yet would wait here with nothing written.
        let can_claim = match &authority {
            Some(_) if vault_key.as_deref() == Some(self.primary_key.as_str()) => true,
            Some(authority) if !writable && vault_key.is_some() => {
                let owner = self.claim_owner(authority).await?;
                owner.is_some() && owner == authority.owner_public_key()
            }
            // A writer needs no claim.
            _ => false,
        };
        let is_claim = op.get("type").and_then(Value::as_str) == Some("claim");
        // apply admits an unknown writer through a valid claim or a writer's grant. Without
        // either, Autobee holds the write until a grant arrives.
        let unadmitted = !writable && !can_claim && !is_claim;
        if unadmitted
            && authority
                .as_ref()
                .is_some_and(|authority| authority.vault_locked())
        {
            return Err(ChannelError("Vault is locked".into()));
        }
        let payload = if !writable && can_claim && !is_claim {
            match authority
                .as_ref()
                .and_then(|authority| authority.sign_claim(&self.primary_key, &writer_hex))
            {
                Some(claim) => {
                    let mut map = op;
                    if let Value::Object(object) = &mut map {
                        object.insert("claim".to_owned(), Value::String(claim));
                    }
                    map
                }
                None => op,
            }
        } else {
            op
        };
        let text =
            serde_json::to_string(&payload).map_err(|error| ChannelError(error.to_string()))?;
        let raw = Bytes::from(text.into_bytes());
        let Some(decoded) = decode_op(&raw) else {
            return Err(ChannelError("Rejected invalid channel op".into()));
        };
        let op_type = decoded
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();

        // Pre-append `dry_run` guard:
        // - When `writable`, simulate against the isolated overlay view so invalid, unauthorized,
        //   or no-op ops never grow the local writer core.
        // - When `!writable` (optimistic append), validate once the local view has `meta/owner`
        //   replicated, or reject immediately if this writer is already revoked in the view.
        if writable {
            let would_mutate = auto
                .dry_run(vec![raw.clone()], false)
                .await
                .map_err(|error| ChannelError(error.to_string()))?;
            if !would_mutate {
                if op_type == "remove" {
                    let key = decoded
                        .get("key")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let system_protected = key.starts_with("meta/")
                        || key.starts_with("writer/")
                        || key.starts_with("revoked/");
                    if !system_protected && !self.view_has_key_timeout(key.as_bytes()).await {
                        return Ok(None);
                    }
                }
                if matches!(op_type, "announce" | "source" | "owner" | "grant") {
                    let revoked = self
                        .view_has_key_timeout(format!("revoked/{writer_hex}").as_bytes())
                        .await;
                    let authorized = if revoked {
                        false
                    } else if self.is_guest() && writer_hex == self.primary_key {
                        matches!(op_type, "announce" | "source")
                    } else {
                        let role = self.local_role().await;
                        match op_type {
                            "owner" | "grant" => role.as_deref() == Some("owner"),
                            _ => role.is_some(),
                        }
                    };
                    if authorized {
                        self.use_primary.store(true, Ordering::Release);
                        return Ok(None);
                    }
                }
                return Err(ChannelError(format!(
                    "Channel op '{op_type}' rejected by pre-append dry_run"
                )));
            }
        } else {
            if self
                .view_has_key_timeout(format!("revoked/{writer_hex}").as_bytes())
                .await
            {
                return Err(ChannelError(
                    "Channel op rejected: writer is revoked".into(),
                ));
            }
            let has_writer_record = self
                .view_has_key_timeout(format!("writer/{writer_hex}").as_bytes())
                .await;
            let has_claim = decoded.get("claim").and_then(Value::as_str).is_some()
                || decoded.get("sig").and_then(Value::as_str).is_some();
            // An unadmitted writer has no role yet, so the dry-run would drop the write that
            // Autobee holds for a grant.
            let should_dry_run = !unadmitted
                && auto.view.view().head().is_some_and(|head| head.length > 0)
                && (has_writer_record
                    || (has_claim && self.view_has_key_timeout(b"meta/owner").await));
            if should_dry_run {
                let would_mutate = auto
                    .dry_run(vec![raw.clone()], true)
                    .await
                    .map_err(|error| ChannelError(error.to_string()))?;
                if !would_mutate {
                    return Err(ChannelError(format!(
                        "Optimistic channel op '{op_type}' rejected by pre-append dry_run"
                    )));
                }
            }
        }

        // The `init` record only founds the channel, at the open that made the account.
        if op_type != "init"
            && let Some(authority) = &authority
        {
            authority.mark_account_used().await.map_err(ChannelError)?;
        }
        self.use_primary.store(true, Ordering::Release);
        match op_type {
            "announce" | "source" => self.mark_has_entries(),
            _ => {}
        }
        if let Some(join) = &self.hooks.join_topic {
            join(&format!("channel:{}", self.primary_key));
        }

        let before = auto.local.length();
        auto.append(vec![raw], !writable)
            .await
            .map_err(|error| ChannelError(error.to_string()))?;
        Ok(Some((before, writable)))
    }

    /// Waits until the local core holds the write. An unadmitted write grows it only once a grant
    /// lands, which can be never; it stops only when the node or this channel closes.
    async fn landed(
        &self,
        auto: &Arc<Autobee>,
        before: u64,
        writable: bool,
    ) -> Result<(), ChannelError> {
        if writable {
            auto.updated()
                .await
                .map_err(|error| ChannelError(error.to_string()))?;
        } else {
            let _ = tokio::time::timeout(Duration::from_secs(5), auto.updated()).await;
        }
        while auto.local.length() <= before {
            // A failed open closes the channel before the node sets `closing`, and an update of a
            // closed channel never advances: without the channel check the poll ran on forever.
            if self.closing() || self.closed.load(Ordering::Acquire) {
                return Err(ChannelError(
                    "Node closed before the write was durable".into(),
                ));
            }
            tokio::time::sleep(WRITE_POLL).await;
            let _ = tokio::time::timeout(APPLIED_TIMEOUT, auto.update()).await;
        }
        self.sync_writer_cores().await;
        Ok(())
    }

    /// `publishSource({ sourceKey, title })`.
    pub async fn publish_source(
        &self,
        source_key: &str,
        title: &str,
    ) -> Result<Value, ChannelError> {
        let source_key = source_key.to_lowercase();
        let op = serde_json::json!({
            "type": "source",
            "sourceKey": source_key,
            "kind": "channel",
            "title": clean_text(Some(title), &source_key[..source_key.len().min(12)]),
        });
        self.append(op.clone()).await?;
        self.changed();
        Ok(op)
    }

    /// `unpublishSource(sourceKey)`.
    pub async fn unpublish_source(&self, source_key: &str) -> Result<Value, ChannelError> {
        let key = source_key.trim().to_lowercase();
        if !is_hex64(&key) {
            return Err(ChannelError("Invalid source key".into()));
        }
        let _ = self.require_live()?.update().await;
        let writer = self.local_key();
        let owner = self.local_role().await.as_deref() == Some("owner");
        if let Ok(entries) = self.view_prefix("source/").await {
            for (full, _) in entries {
                if full.ends_with(&format!("/{key}"))
                    && (full == format!("source/{writer}/{key}") || owner)
                {
                    self.append(serde_json::json!({ "type": "remove", "key": full }))
                        .await?;
                }
            }
        }
        self.changed();
        Ok(serde_json::json!({ "unpublished": true, "key": key }))
    }

    /// `publishedSources()`.
    pub async fn published_sources(&self) -> Result<Vec<Value>, ChannelError> {
        if !self.use_primary() && !self.has_entries() {
            return Ok(Vec::new());
        }
        self.applied().await;
        let mut out: Vec<Value> = Vec::new();
        let mut seen = HashSet::new();
        if let Ok(entries) = self.view_prefix("source/").await {
            for (_, value) in entries {
                let Some(op) = decode_op(value) else {
                    continue;
                };
                if op.get("type").and_then(Value::as_str) != Some("source") {
                    continue;
                }
                let Some(source_key) = op.get("sourceKey").and_then(Value::as_str) else {
                    continue;
                };
                if !seen.insert(source_key.to_owned()) {
                    continue;
                }
                out.push(serde_json::json!({
                    "key": source_key,
                    "kind": "channel",
                    "title": clean_text(
                        op.get("title").and_then(Value::as_str),
                        &source_key[..source_key.len().min(12)],
                    ),
                }));
            }
        }
        Ok(out)
    }

    /// `grantWriter`.
    pub async fn grant_writer(
        &self,
        writer_key: &str,
        role: &str,
        alias: &str,
    ) -> Result<Value, ChannelError> {
        self.grant_writer_with_options(writer_key, role, alias, false)
            .await
    }

    /// `grantWriter(writerKey, { role, alias, indexer })`.
    pub async fn grant_writer_with_options(
        &self,
        writer_key: &str,
        role: &str,
        alias: &str,
        indexer: bool,
    ) -> Result<Value, ChannelError> {
        if self.is_guest() {
            return Err(ChannelError("Guest mode cannot grant writer roles".into()));
        }
        let writer_key = writer_key.trim().to_lowercase();
        if !is_hex64(&writer_key) {
            return Err(ChannelError("Writer key must be 64 hex characters".into()));
        }
        if !ROLES.contains(&role) {
            return Err(ChannelError("Role must be owner, mod, or writer".into()));
        }
        let promote_indexer = role == "owner" && indexer;
        let alias = clean_text(Some(alias), "");
        let mut op = serde_json::Map::new();
        op.insert("type".to_owned(), Value::String("grant".to_owned()));
        op.insert("writer".to_owned(), Value::String(writer_key.clone()));
        op.insert("role".to_owned(), Value::String(role.to_owned()));
        op.insert("alias".to_owned(), Value::String(alias.clone()));
        if promote_indexer {
            op.insert("indexer".to_owned(), Value::Bool(true));
        }
        self.append(Value::Object(op)).await?;
        Ok(serde_json::json!({
            "granted": true,
            "writer": writer_key,
            "role": role,
            "alias": alias,
            "indexer": promote_indexer,
        }))
    }

    /// `revokeWriter`.
    pub async fn revoke_writer(
        &self,
        writer_key: &str,
        purge_entries: bool,
    ) -> Result<Value, ChannelError> {
        self.revoke_writer_with_options(writer_key, purge_entries, false)
            .await
    }

    /// `revokeWriter(writerKey, { purgeEntries, rotateEpoch })`.
    pub async fn revoke_writer_with_options(
        &self,
        writer_key: &str,
        purge_entries: bool,
        rotate_epoch: bool,
    ) -> Result<Value, ChannelError> {
        let writer_key = writer_key.trim().to_lowercase();
        if !is_hex64(&writer_key) {
            return Err(ChannelError("Writer key must be 64 hex characters".into()));
        }
        let self_key = self.local_key();
        if writer_key == self_key {
            return Err(ChannelError("Cannot remove this device from itself".into()));
        }
        let writers = self.list_writers().await;
        let authority = lock(&self.authority).clone();
        let self_can_claim = match &authority {
            Some(authority) => {
                self.authority_matches_channel(authority).await
                    && !self
                        .view_has_key_timeout(format!("revoked/{self_key}").as_bytes())
                        .await
            }
            None => false,
        };
        let has_other_owner = self_can_claim
            || writers.iter().any(|w| {
                w.get("role").and_then(Value::as_str) == Some("owner")
                    && w.get("key").and_then(Value::as_str) != Some(writer_key.as_str())
            });
        if !has_other_owner {
            return Err(ChannelError(
                "Cannot remove the last remaining owner device".into(),
            ));
        }
        self.append(serde_json::json!({
            "type": "revoke",
            "writer": writer_key,
            "purgeEntries": purge_entries,
        }))
        .await?;
        if rotate_epoch {
            let next_epoch = self.current_epoch().await + 1;
            self.append(serde_json::json!({
                "type": "epoch",
                "epoch": next_epoch,
            }))
            .await?;
        }
        self.changed();
        let mut out = serde_json::Map::new();
        out.insert("revoked".to_owned(), Value::Bool(true));
        out.insert("writer".to_owned(), Value::String(writer_key));
        out.insert("purgeEntries".to_owned(), Value::Bool(purge_entries));
        out.insert("rotateEpoch".to_owned(), Value::Bool(rotate_epoch));
        if rotate_epoch {
            let epoch = self.current_epoch().await;
            out.insert("epoch".to_owned(), Value::from(epoch));
            let access = lock(&self.authority)
                .as_ref()
                .and_then(|authority| authority.epoch_access(epoch));
            if let Some((epoch_key, access_uri)) = access {
                out.insert("epochKey".to_owned(), Value::String(epoch_key));
                out.insert("accessUri".to_owned(), Value::String(access_uri));
            }
        }
        Ok(Value::Object(out))
    }

    /// `renameWriter(writerKey, name)`.
    pub async fn rename_writer(&self, writer_key: &str, name: &str) -> Result<Value, ChannelError> {
        let writer_key = writer_key.trim().to_lowercase();
        if !is_hex64(&writer_key) {
            return Err(ChannelError("Writer key must be 64 hex characters".into()));
        }
        let clean = clean_text(Some(name), "");
        if clean.is_empty() {
            return Err(ChannelError("Device name cannot be empty".into()));
        }
        let writers = self.list_writers().await;
        let target = writers
            .iter()
            .find(|w| w.get("key").and_then(Value::as_str) == Some(writer_key.as_str()))
            .ok_or_else(|| ChannelError("Device not found in this channel".into()))?;
        let role = target
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("writer");
        let indexer = target
            .get("indexer")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.grant_writer_with_options(&writer_key, role, &clean, indexer)
            .await?;
        self.changed();
        Ok(serde_json::json!({
            "renamed": true,
            "writer": writer_key,
            "name": clean,
            "private": false,
        }))
    }

    /// `ctx.update()`: the view changed.
    pub fn changed(&self) {
        if let Some(update) = &self.hooks.update {
            update();
        }
    }

    /// `hasPersistedEntries`: whether the view shows a record. The node reads this before its
    /// network exists, so a block that is not on disk ends the read. False is then "none seen",
    /// never proof of an empty channel.
    pub(super) async fn has_boot_records(auto: &Autobee) -> Result<bool, ChannelError> {
        let mut stream = Self::bounded_range(auto.view.view(), RangeOptions::default());
        loop {
            match stream.next().await {
                Ok(Some(entry)) => {
                    if !is_system_view_key(&String::from_utf8_lossy(&entry.key))
                        && decode_op(entry.value).is_some()
                    {
                        return Ok(true);
                    }
                }
                Ok(None) => return Ok(false),
                Err(error) if is_view_unavailable(&error) => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Whether the view proves that the channel has no owner record. A record that cannot be read
    /// in time counts as present, as in the app: the founder must not write a second one.
    pub(super) async fn lacks_owner(auto: &Autobee) -> Result<bool, ChannelError> {
        let read = auto.view.view().get(b"meta/owner");
        match tokio::time::timeout(VIEW_READ_TIMEOUT, read).await {
            Err(_) => Ok(false),
            Ok(Err(error)) if is_view_unavailable(&error) => Ok(false),
            Ok(owner) => Ok(owner?.is_none()),
        }
    }

    /// `await (isWorklet ? applied(channel) : channel.update())` when the primary is in use.
    pub(super) async fn prime(&self, auto: &Arc<Autobee>) {
        if self.use_primary.load(Ordering::Acquire) {
            if self.worklet {
                let _ = tokio::time::timeout(APPLIED_TIMEOUT, auto.update()).await;
            } else {
                let _ = auto.update().await;
            }
        }
    }

    /// Closes the tracker (`channel.close()`).
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let cores = std::mem::take(&mut *lock(&self.writer_cores));
        for (_, core) in cores {
            core.close();
        }
        self.landings.close().await;
        if let Some(auto) = self.booted() {
            let _ = auto.close().await;
        }
    }

    /// `channel.flushes`: Autobee's fast-forward stamp count, the threshold the seedable list
    /// uses to pin the owner's system and view cores.
    pub fn flushes(&self) -> u64 {
        self.auto().map_or(0, |auto| auto.flushes())
    }

    /// `channel.views().slice(0, 2)`: the local system and view cores `(key, length)`.
    pub async fn view_cores(&self) -> Option<[([u8; 32], u64); 2]> {
        let auto = self.auto()?;
        let system_core = {
            let system = auto.system.lock().await;
            (system.bee.key(), system.bee.length())
        };
        let view = auto.working_view.view();
        Some([system_core, (view.key(), view.length())])
    }

    /// The channel's seedable core record, for HiveRelays.
    pub fn bootstrap_len(&self) -> (u64, u64) {
        self.auto().map_or((0, 0), |auto| {
            (auto.bootstrap.length(), auto.bootstrap.byte_length())
        })
    }

    pub fn writer_core_len(&self, hex: &str) -> Option<(u64, u64)> {
        lock(&self.writer_cores)
            .get(hex)
            .map(|core| (core.length(), core.byte_length()))
    }

    pub fn writer_core_keys(&self) -> Vec<String> {
        lock(&self.writer_cores).keys().cloned().collect()
    }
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

/// The channel handle as the blob store's `ChannelView`.
impl ChannelView for Arc<Channel> {
    type Error = ChannelError;

    fn fixture(&self) -> bool {
        self.hooks.fixture
    }

    fn local_writer(&self) -> Option<[u8; 32]> {
        Channel::local_writer(self)
    }

    fn primary_key(&self) -> [u8; 32] {
        Channel::primary_buf(self)
    }

    fn current_epoch(&self) -> SendFuture<'_, u64> {
        Box::pin(Channel::current_epoch(self))
    }

    fn local_role(&self) -> SendFuture<'_, String> {
        Box::pin(async move { Channel::local_role(self).await.unwrap_or_default() })
    }

    fn update(&self) -> SendFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            Channel::applied(self).await;
            Ok(())
        })
    }

    fn entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        Box::pin(async move {
            let Some(view) = self.view() else {
                return Ok(Vec::new());
            };
            let mut stream = view.range(RangeOptions::default());
            let mut out = Vec::new();
            while let Some(entry) = stream.next().await? {
                out.push((entry.key.to_vec(), entry.value.to_vec()));
            }
            Ok(out)
        })
    }

    fn readable_entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        Box::pin(Channel::readable_entries(self))
    }

    fn append(&self, op: &Value) -> SendFuture<'_, Result<(), Self::Error>> {
        let op = op.clone();
        Box::pin(async move { Channel::append(self, op).await })
    }

    fn mark_has_entries(&self) {
        Channel::mark_has_entries(self);
    }

    fn sync_writer_cores(&self) -> SendFuture<'_, ()> {
        Box::pin(Channel::sync_writer_cores(self))
    }
}

/// The channel as the blob store's `ChannelView`.
impl ChannelView for Channel {
    type Error = ChannelError;

    fn fixture(&self) -> bool {
        self.hooks.fixture
    }

    fn local_writer(&self) -> Option<[u8; 32]> {
        Some(*self.auto()?.local.key())
    }

    fn primary_key(&self) -> [u8; 32] {
        self.primary_buf
    }

    fn current_epoch(&self) -> SendFuture<'_, u64> {
        Box::pin(Channel::current_epoch(self))
    }

    fn local_role(&self) -> SendFuture<'_, String> {
        Box::pin(async move { Channel::local_role(self).await.unwrap_or_default() })
    }

    fn update(&self) -> SendFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            Channel::applied(self).await;
            Ok(())
        })
    }

    fn entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        Box::pin(async move {
            let Some(view) = self.view() else {
                return Ok(Vec::new());
            };
            let mut stream = view.range(RangeOptions::default());
            let mut out = Vec::new();
            while let Some(entry) = stream.next().await? {
                out.push((entry.key.to_vec(), entry.value.to_vec()));
            }
            Ok(out)
        })
    }

    fn readable_entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        Box::pin(Channel::readable_entries(self))
    }

    fn append(&self, op: &Value) -> SendFuture<'_, Result<(), Self::Error>> {
        let op = op.clone();
        Box::pin(async move { Channel::append(self, op).await })
    }

    fn mark_has_entries(&self) {
        Channel::mark_has_entries(self);
    }

    fn sync_writer_cores(&self) -> SendFuture<'_, ()> {
        Box::pin(Channel::sync_writer_cores(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn migration_update_distinguishes_rejection_from_budget_expiry() {
        let rejected = bounded_update(APPLIED_TIMEOUT, async { Err("view failed") }).await;
        assert_eq!(rejected, Err("view failed".to_owned()));
        let pending = std::future::pending::<Result<(), String>>();
        assert_eq!(bounded_update(APPLIED_TIMEOUT, pending).await, Ok(()));
    }
    use autobee::types::Head;

    fn landing(system: Option<[u8; 32]>, view: Option<[u8; 32]>) -> Changes {
        let change = |key: Option<[u8; 32]>| {
            key.map(|key| autobee::updates::Change {
                flushes: 16,
                from: None,
                to: Some(Head {
                    key: Some(key),
                    length: 0,
                }),
                incremental: false,
            })
        };
        Changes {
            system: change(system),
            view: change(view),
        }
    }

    async fn wait_open(landings: &Arc<Landings>, expected: usize) {
        for _ in 0..200 {
            if landings.open_keys().len() == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "expected {expected} open landed cores, have {:?}",
            landings.open_keys()
        );
    }

    /// `mirrorLanding`/`releaseLanding` (`channel.js`): a landing is held per channel, a new
    /// landing supersedes the old cores, a hibernating channel keeps a landing only until it is
    /// whole and reopens it on the next update, and an unfollowed one purges it.
    #[tokio::test]
    async fn landings_follow_the_owner_across_hibernate_and_unfollow() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open(dir.path()).unwrap();
        let landings = Landings::new(store, Arc::new(AtomicBool::new(false)));
        let channel = "aa".repeat(32);
        let (first, second, third) = ([1u8; 32], [2u8; 32], [3u8; 32]);

        landings.mirror_landing(landing(Some(first), Some(second)), &channel);
        wait_open(&landings, 2).await;
        assert!(landings.open_keys().contains(&first));

        // The same update again changes nothing.
        landings.mirror_landing(landing(Some(first), Some(second)), &channel);
        assert_eq!(landings.open_keys().len(), 2);

        // A re-landing supersedes the old system core and keeps the view that did not move.
        landings.mirror_landing(landing(Some(third), Some(second)), &channel);
        wait_open(&landings, 2).await;
        let open = landings.open_keys();
        assert!(open.contains(&third) && open.contains(&second), "{open:?}");
        assert!(!open.contains(&first), "the superseded core is closed");

        // A hibernating channel keeps its landing only until it is whole; an empty core is whole
        // at once, so it closes.
        landings.release_landing(&channel, false).await;
        wait_open(&landings, 0).await;

        // An update on the woken channel reopens the recorded landing.
        landings.mirror_landing(landing(None, None), &channel);
        wait_open(&landings, 2).await;

        // Another awake channel holding the same core keeps it open for this one.
        let other = "bb".repeat(32);
        landings.mirror_landing(landing(Some(third), None), &other);
        wait_open(&landings, 2).await;
        landings.release_landing(&channel, false).await;
        wait_open(&landings, 1).await;
        assert_eq!(
            landings.open_keys(),
            vec![third],
            "held elsewhere stays open"
        );

        // Unfollowing closes and purges the landing outright.
        landings.release_landing(&other, true).await;
        wait_open(&landings, 0).await;
        assert!(landings.open_keys().is_empty());
    }

    /// `openLanding` records the core before `ready` answers, as `landedCores.set` does: an unfollow
    /// in that window finds the slot, and the open that resolves afterwards never revives the core.
    #[tokio::test]
    async fn an_unfollow_before_the_open_resolves_never_revives_the_landing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open(dir.path()).unwrap();
        let landings = Landings::new(store, Arc::new(AtomicBool::new(false)));
        let channel = "cc".repeat(32);
        let key = [7u8; 32];
        landings.mirror_landing(landing(Some(key), None), &channel);
        // The same tick as the open: `store.get` has not answered yet.
        landings.release_landing(&channel, true).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            landings.open_keys().is_empty(),
            "the purged landing stays closed"
        );
        assert!(
            landings.open_cores().is_empty(),
            "no session outlives the purge"
        );
    }

    /// A re-landing in the same tick as the first open supersedes it: the late open must not leak a
    /// second session beside the one the channel holds.
    #[tokio::test]
    async fn a_supersede_before_the_open_resolves_does_not_leak_the_old_core() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open(dir.path()).unwrap();
        let landings = Landings::new(store, Arc::new(AtomicBool::new(false)));
        let channel = "dd".repeat(32);
        let (first, second) = ([8u8; 32], [9u8; 32]);
        landings.mirror_landing(landing(Some(first), None), &channel);
        landings.mirror_landing(landing(Some(second), None), &channel);
        wait_open(&landings, 1).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            landings.open_keys(),
            vec![second],
            "the superseded core never comes back"
        );
    }

    /// `seedableCores` seeds a landed core by the session's own byte length, never the block-count
    /// estimate the owner's system and view cores use.
    #[tokio::test]
    async fn a_landed_core_reports_its_own_byte_length() {
        let dir = tempfile::tempdir().unwrap();
        let store = Corestore::open(dir.path()).unwrap();
        let writer = store
            .get(StoreGetOptions::name("landed-fixture"))
            .await
            .unwrap();
        writer.core().append(&[vec![9u8; 1000]]).await.unwrap();
        let key = *writer.key();
        writer.close();
        let landings = Landings::new(store, Arc::new(AtomicBool::new(false)));
        landings.open_landing(key);
        for _ in 0..200 {
            if !landings.open_cores().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(landings.open_cores(), vec![(key, 1, 1000)]);
    }

    struct TestVaultAuthority(crate::mnemonic::Identity);

    impl AppendAuthority for TestVaultAuthority {
        fn vault_channel_key(&self) -> Option<String> {
            Some(self.0.channel_key.clone())
        }

        fn owner_public_key(&self) -> Option<String> {
            Some(self.0.owner_public_key.clone())
        }

        fn sign_claim(&self, channel: &str, writer: &str) -> Option<String> {
            Some(self.0.sign_claim(channel, writer))
        }

        fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
    }

    fn memory_mux_pair() -> (protomux::Mux, protomux::Mux) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let info = |initiator| protomux::StreamInfo {
            is_initiator: initiator,
            remote_public_key: Some(if initiator { [2; 32] } else { [1; 32] }),
            handshake_hash: Some([7; 64]),
        };
        (
            protomux::Mux::new(ar, aw, info(true)),
            protomux::Mux::new(br, bw, info(false)),
        )
    }

    #[tokio::test]
    async fn linked_device_with_vault_authority_revokes_sole_owner_and_promotes_via_claim() {
        let vault =
            crate::mnemonic::derive_identity_from_seed_hex(&"55".repeat(32)).expect("derive vault");
        let primary_hex = vault.channel_key.clone();
        let primary_buf = parse_hex32(&primary_hex).expect("parse primary key");

        let dir_a = tempfile::tempdir().expect("tempdir a");
        let store_a = Corestore::open(dir_a.path()).expect("open store a");
        let ch_a = Channel::open(
            store_a.clone(),
            None,
            primary_buf,
            Some(vault.genesis_key_pair.clone()),
            Apply::new(&primary_hex),
            Hooks::default(),
            Arc::new(WakeupSwarm::new(|_, _| {})),
            Arc::new(AtomicBool::new(false)),
            false,
        )
        .await
        .expect("open ch_a");
        ch_a.set_authority(Arc::new(TestVaultAuthority(vault.clone())));
        Channel::append(
            &ch_a,
            serde_json::json!({
                "type": "init",
                "owner": vault.owner_public_key,
                "epoch": 1,
            }),
        )
        .await
        .expect("append init");

        let dir_b = tempfile::tempdir().expect("tempdir b");
        let store_b = Corestore::open(dir_b.path()).expect("open store b");
        let ch_b = Channel::open(
            store_b.clone(),
            Some(primary_buf),
            primary_buf,
            None,
            Apply::new(&primary_hex),
            Hooks::default(),
            Arc::new(WakeupSwarm::new(|_, _| {})),
            Arc::new(AtomicBool::new(false)),
            false,
        )
        .await
        .expect("open ch_b");

        // Negative control: without vault authority, removing the sole owner must be refused.
        let (mux_ab, mux_ba) = memory_mux_pair();
        store_a.replicate(&mux_ab);
        ch_a.auto().expect("open").wakeup.add_stream(&mux_ab);
        store_b.replicate(&mux_ba);
        ch_b.auto().expect("open").wakeup.add_stream(&mux_ba);

        for _ in 0..200 {
            ch_b.applied().await;
            if ch_b.view_get_raw_timeout(b"meta/owner").await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            ch_b.view_get_raw_timeout(b"meta/owner").await.is_some(),
            "linked device should sync meta/owner from primary"
        );
        let initial_writers = ch_b.list_writers().await;
        assert_eq!(initial_writers.len(), 1);
        assert_eq!(
            initial_writers[0].get("key").and_then(Value::as_str),
            Some(primary_hex.as_str())
        );
        assert!(!ch_b.writable());

        let err_without_auth = ch_b
            .revoke_writer(&primary_hex, false)
            .await
            .expect_err("device without vault authority must not remove sole owner");
        assert!(
            err_without_auth
                .to_string()
                .contains("Cannot remove the last remaining owner device"),
            "unexpected error: {err_without_auth}"
        );

        // With vault authority, B can revoke the sole founding owner even before B is listed in
        // list_writers(): append() attaches the signed claim, and apply.rs promotes B to owner +
        // indexer before revoking the primary.
        ch_b.set_authority(Arc::new(TestVaultAuthority(vault.clone())));
        let b_key_hex = ch_b.local_key();
        let rev = ch_b
            .revoke_writer(&primary_hex, false)
            .await
            .expect("linked device with vault authority can revoke sole owner");
        assert_eq!(rev.get("revoked").and_then(Value::as_bool), Some(true));

        let _ = ch_a
            .auto()
            .expect("open")
            .wakeup(ch_b.local_writer().expect("writer"), ch_b.local_length())
            .await;
        // Both views decide the checks below: the promotion is read from B's view, and the
        // last-owner guard at the end reads A's own view (`revoked/<A's local key>`). Wait for
        // both, or A can still believe it may claim when its guard is exercised.
        let revoked_key = format!("revoked/{primary_hex}");
        for _ in 0..200 {
            ch_a.applied().await;
            ch_b.applied().await;
            let writers = ch_b.list_writers().await;
            let promoted = writers.iter().any(|w| {
                w.get("key").and_then(Value::as_str) == Some(b_key_hex.as_str())
                    && w.get("role").and_then(Value::as_str) == Some("owner")
                    && w.get("indexer").and_then(Value::as_bool) == Some(true)
            });
            let primary_gone = !writers
                .iter()
                .any(|w| w.get("key").and_then(Value::as_str) == Some(primary_hex.as_str()));
            let a_applied_revoke = ch_a.view_has_key_timeout(revoked_key.as_bytes()).await;
            if promoted && primary_gone && a_applied_revoke {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let writers_after = ch_b.list_writers().await;
        assert!(
            !writers_after
                .iter()
                .any(|w| w.get("key").and_then(Value::as_str) == Some(primary_hex.as_str())),
            "primary owner must be removed after revoke: {writers_after:?}"
        );
        assert!(
            writers_after.iter().any(|w| {
                w.get("key").and_then(Value::as_str) == Some(b_key_hex.as_str())
                    && w.get("role").and_then(Value::as_str) == Some("owner")
                    && w.get("indexer").and_then(Value::as_bool) == Some(true)
            }),
            "revoking linked device must be promoted to owner + indexer: {writers_after:?}"
        );
        assert!(
            ch_b.view_has_key_timeout(format!("revoked/{primary_hex}").as_bytes())
                .await,
            "primary must be recorded under revoked/"
        );

        // Negative control: now that A is revoked, A must NOT bypass the last-owner guard even
        // though it still holds vault authority.
        let revoked_err = ch_a
            .revoke_writer(&b_key_hex, false)
            .await
            .expect_err("revoked device must not remove the remaining owner");
        assert!(
            revoked_err
                .to_string()
                .contains("Cannot remove the last remaining owner device"),
            "unexpected error: {revoked_err}"
        );

        ch_b.close().await;
        ch_a.close().await;
    }
}
