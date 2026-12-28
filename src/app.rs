//! The app: `worklet/worker.js`, as a typed service.
//!
//! One [`App`] owns the node, the loopback API, the cast controller and the LAN binding, and runs
//! every input one at a time, so `start`, `stop` and the LAN moves can never overlap — the
//! guarantee `serial()` gives the JavaScript worker. Its methods take and return typed requests
//! and replies; the events it emits are [`AppEvent`]s.
//!
//! JSON hosts speak lines through [`crate::lifecycle`]; a host that links the backend in-process
//! drives [`AppHost`], which runs the app on its own thread and hands out typed calls and events.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value, json};
use tokio::sync::mpsc::{self, UnboundedSender};

use crate::app_settings::{self, AppSettings};
use crate::node::Node;
use crate::node::api::{
    AccountDeleteResult, AccountPutResult, AccountState, AccountSyncStatus, ApiServer,
    CacheCleared, Cast, CastFactory, CastOptions, CastStatus, Claim, Clock, DiscoveredSource,
    EnsuredVault, Epoch, FollowedSource, Identity, LanFactory, MigrateOptions, MigrateResult,
    NodeFactory, OkResult, OpenUri, PairAcceptOptions, PairAcceptResult, PairApproveResult,
    PairDenyResult, PairJoinOptions, PairJoinResult, PairStartOptions, PairStatus, PinEntry,
    PinResult, PublicVaultSlot, ReceiverStart, Reciprocity, ReclaimLegacyStorageResult,
    RecoveryPhrase, Rename, Revoke, Route, Routes, Source, SourceSpec, StagedCopiesResult, Status,
    StorageBreakdownOptions, Swarm, VaultRemoveSlotResult, VaultSealPendingResult,
    VaultSetupResult, VaultStatus, VaultUnlockResult,
};
use crate::protocol::{self, ParsedUri};
use crate::suspend::{Lifecycle, Parker, Suspension};

/// The events the app emits, each the body of one `worker.js` event line.
pub use crate::node::api::WorkerEvent as AppEvent;

/// Longest a `suspend` waits before the peers are dropped.
const MAX_LINGER_MS: u64 = 5_000;
/// Bounded wall-clock teardown budget for shutdown across worker, backend, and FFI.
pub(crate) const SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
/// The app's own close budget (`teardownMs`): 1 s inside the hosts' [`SHUTDOWN_TIMEOUT`] grace,
/// so a stalled close is reported and the diagnostics log flushed before the host stops waiting.
pub(crate) const TEARDOWN_TIMEOUT: std::time::Duration = teardown_budget(SHUTDOWN_TIMEOUT);

/// `teardownMs = max(1 s, grace - 1 s)`.
const fn teardown_budget(grace: std::time::Duration) -> std::time::Duration {
    let budget = grace.saturating_sub(std::time::Duration::from_secs(1));
    if budget.as_millis() < 1_000 {
        std::time::Duration::from_secs(1)
    } else {
        budget
    }
}

/// RAII guard that notifies a `sync_channel(1)` waiter when a worker thread exits (even on panic).
pub(crate) struct SignalOnDrop(Option<std_mpsc::SyncSender<()>>);

impl SignalOnDrop {
    pub(crate) fn new(tx: std_mpsc::SyncSender<()>) -> Self {
        Self(Some(tx))
    }
}

impl Drop for SignalOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _sent = tx.try_send(()).is_ok();
        }
    }
}

/// Waits up to `timeout` for a thread guarded by [`SignalOnDrop`] to finish before joining;
/// logs a warning and detaches on timeout so shutdown never hangs indefinitely. Returns whether
/// it joined the thread.
pub(crate) fn join_with_timeout(
    handle: JoinHandle<()>,
    done: Option<std_mpsc::Receiver<()>>,
    timeout: std::time::Duration,
    label: &str,
) -> bool {
    if handle.thread().id() == thread::current().id() {
        return false;
    }
    let finished = match done {
        Some(rx) => match rx.recv_timeout(timeout) {
            Ok(()) | Err(std_mpsc::RecvTimeoutError::Disconnected) => true,
            Err(std_mpsc::RecvTimeoutError::Timeout) => false,
        },
        None => true,
    };
    if finished {
        if let Err(err) = handle.join() {
            crate::diagnostics::log(
                crate::diagnostics::Level::Error,
                format_args!("{label}: worker thread panicked on shutdown: {err:?}"),
            );
        }
    } else {
        crate::diagnostics::log(
            crate::diagnostics::Level::Error,
            format_args!(
                "{label}: thread shutdown timed out after {}s; detaching",
                timeout.as_secs()
            ),
        );
    }
    crate::diagnostics::flush();
    finished
}
/// Re-check the device's address on this cadence.
const LAN_POLL_MS: u64 = 10_000;
/// Sample the transfer rates on this cadence, for the `update` event.
const TRAFFIC_POLL_MS: u64 = 2_000;
/// An `update` after recent activity waits this long, to coalesce a burst of changes.
const UPDATE_SLOW_MS: u64 = 1_500;
/// An `update` after a quiet spell is sent this soon.
const UPDATE_FAST_MS: u64 = 200;
/// A change this soon after the last event was part of the same burst.
const UPDATE_QUIET_MS: u64 = 3_000;

/// Returns `false` only when metadata confirms the path is genuinely absent (`NotFound`),
/// retaining non-`NotFound` I/O errors (e.g. `ENOTDIR`, `PermissionDenied`) so migration surfaces
/// them and blocks premature source cleanup.
fn legacy_path_may_exist(path: &std::path::Path) -> bool {
    match std::fs::metadata(path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => true,
    }
}

/// Whether automatic post-start migration still owes one of `auto_dirs` a run: its legacy store
/// may exist and it holds no `.migrated-to-` marker for `primary`. A folder the last run found or
/// left marked (`marked`) is done even when its marker is gone by now: a migrated folder that is
/// being deleted can lose its marker before its store, and a rerun would reopen that store in the
/// middle of the delete and leave files behind.
fn auto_migrate_pending(primary: &str, auto_dirs: &[String], marked: &[String]) -> bool {
    let marker = format!(".migrated-to-{}", primary.get(..16).unwrap_or(primary));
    !primary.is_empty()
        && auto_dirs.iter().any(|dir| {
            let path = std::path::Path::new(dir);
            !marked
                .iter()
                .any(|done| crate::node::migrate::same_dir(std::path::Path::new(done), path))
                && legacy_path_may_exist(&path.join("corestore"))
                && std::fs::metadata(path.join(&marker)).is_err()
        })
}

/// Leave room for memtables, metadata and simultaneous old/new blobs during GC.
fn receiver_memory_bytes(meminfo: &str) -> u64 {
    let kib = |key: &str| {
        meminfo
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next()? == key)
                    .then(|| fields.next()?.parse::<u64>().ok())
                    .flatten()
            })
            .map(|value| value.saturating_mul(1024))
    };
    let total = kib("MemTotal:").unwrap_or(1024 * 1024 * 1024);
    let available = kib("MemAvailable:").unwrap_or(total / 2);
    1_500_000_000u64
        .min(total / 4)
        .min(available / 2)
        .max(64 * 1024 * 1024)
}

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Owner {
    App,
    Receiver,
}

impl Owner {
    /// `nodeOwner` as `worker.js` names it.
    fn name(self) -> &'static str {
        match self {
            Self::App => "app",
            Self::Receiver => "receiver",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Timer {
    Update,
    LanPoll,
    TrafficPoll,
    Suspend,
}

// --------------------------------------------------------------------------------------------
// Requests

/// `init`: the app's storage for the cast stack, sent once before any other call.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct InitRequest {
    pub cast_storage: Option<String>,
    pub peer_storage: Option<String>,
    #[serde(alias = "legacyExternalDirs")]
    pub legacy_external_storage_dirs: Vec<String>,
}

/// `start`: where the node store lives and the settings form the node opens with.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct StartRequest {
    pub storage_dir: Option<String>,
    pub trackers_dir: Option<String>,
    pub default_folder: Option<String>,
    /// The app's settings form, validated by [`crate::app_settings`].
    pub settings: Value,
    pub vault_key: Option<String>,
    pub master_seed: Option<String>,
    /// The person asked to restore or link the account of this start; else the saved one stays.
    pub replace_account: bool,
    pub use_receiver_key: Option<Value>,
    /// A throwaway channel that saves no seed (a TV before it links).
    pub guest: Option<Value>,
    pub peer_storage: Option<String>,
    #[serde(alias = "legacyExternalDirs")]
    pub legacy_external_storage_dirs: Vec<String>,
    #[serde(default, rename = "keepCurrentStorage")]
    pub keep_current_storage: bool,
    #[serde(default, rename = "skipAutoMigrate")]
    pub skip_auto_migrate: bool,
}

/// `normalizeSettings`: the settings form, and whether it must name a channel.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct NormalizeSettingsRequest {
    pub settings: Value,
    pub require_channel: Option<Value>,
}

/// `search`: `id` picks one entry, otherwise the query filters the catalog.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SearchRequest {
    pub id: Option<String>,
    pub source: Option<String>,
    pub query: Option<String>,
    pub limit: Option<Number>,
    pub offset: Option<Number>,
}

/// `searchGlobal`: relays this device does not follow, by words in any order and/or a media id.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SearchGlobalRequest {
    pub query: Option<String>,
    pub id: Option<Value>,
    pub limit: Option<Value>,
    pub cached: Option<Value>,
}

/// A call that names one key: `focusSource`, `warm`, `removeSource` and `remove`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct KeyRequest {
    pub key: String,
}

/// `setPlayerActive`: a film is playing on this device.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ActiveRequest {
    pub active: Option<Value>,
}

/// `identity`: reveal the recovery phrase only for the owner's own eyes.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct IdentityRequest {
    pub reveal_mnemonic: Option<Value>,
}

/// `vaultRemoveSlot`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct VaultRemoveSlotRequest {
    pub id: String,
    pub force: Option<Value>,
}

/// `vaultSealPending`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct VaultSealPendingRequest {
    pub record: Value,
    /// The vault's seal public key when the app began the write; empty or absent: no check.
    pub owner: Option<String>,
}

/// `accountPut`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AccountPutRequest {
    pub key: String,
    pub value: Value,
}

/// `accountDelete`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AccountDeleteRequest {
    pub key: String,
    /// As in [`VaultSealPendingRequest`].
    pub owner: Option<String>,
}

/// `pairApprove` and `pairDeny`; `reason` is the deny reason (`denied`).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PairRequestIdRequest {
    pub request_id: String,
    pub reason: Option<String>,
}

/// `pairCancel`: the reason both screens show (`cancelled`).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PairCancelRequest {
    pub reason: Option<String>,
}

/// `migrateLocalLibrary`: extra legacy folders; `cleanupGhosts` and `force` are read as JS
/// truthiness, and an absent `cleanupGhosts` is `true`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MigrateLocalLibraryRequest {
    pub legacy_dirs: Vec<String>,
    pub cleanup_ghosts: Value,
    pub force: Value,
}

impl Default for MigrateLocalLibraryRequest {
    fn default() -> Self {
        Self {
            legacy_dirs: Vec::new(),
            cleanup_ghosts: Value::Bool(true),
            force: Value::Bool(false),
        }
    }
}

/// `generateRecoveryPhrase`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct GenerateRecoveryPhraseRequest {
    pub word_count: Option<usize>,
    /// The folder that Create will start in. Words that it would refuse are not made, unless the
    /// person was asked and `replace_account` says so.
    pub storage_dir: Option<String>,
    pub replace_account: bool,
}

/// `claimDevice`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClaimDeviceRequest {
    pub master_seed: String,
    pub mnemonic: String,
    pub alias: String,
}

/// `revokeWriter`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct RevokeWriterRequest {
    pub writer: String,
    pub purge_entries: Option<Value>,
}

/// `renameWriter`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct RenameWriterRequest {
    pub writer: String,
    pub name: String,
}

/// `clearCache`: no key clears every entry's cache.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ClearCacheRequest {
    pub key: Option<String>,
}

/// `pin`: pins or unpins one library entry in Tier 1 ("Saved on device").
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PinRequest {
    pub key: String,
    pub on: Option<Value>,
}

/// `reclaimLegacyStorage`: migrates owned media out of pre-unification store folders and deletes
/// finished folders.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ReclaimLegacyStorageRequest {
    pub legacy_dirs: Vec<String>,
}

/// `stagedCopies`: counts or deletes verified duplicate files in `<storage>/staging`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct StagedCopiesRequest {
    pub drop: Option<Value>,
}

/// `setCacheMax`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SetCacheMaxRequest {
    pub max_bytes: Option<f64>,
}

/// `castRemove`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct CastRemoveRequest {
    pub id: String,
}

/// `receiverStart`: the TV's name, whether pairing needs a code, and its own peer storage.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ReceiverStartRequest {
    pub peer_storage: Option<String>,
    pub name: Option<String>,
    pub open_auth: Option<Value>,
    pub settings: Option<Value>,
    pub vault_key: Option<String>,
    pub master_seed: Option<String>,
    pub guest: Option<Value>,
}

/// `registerExternalLegacyDirs`: notifies the live app of newly available legacy storage paths
/// (such as a late-mounted USB volume on a paired TV) without restarting or moving the node.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct RegisterExternalLegacyDirsRequest {
    pub peer_storage: Option<String>,
    #[serde(alias = "legacyExternalStorageDirs")]
    pub legacy_external_dirs: Vec<String>,
}

/// `registerExternalLegacyDirs`: recovery status without restarting the live node or API.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterExternalLegacyDirsReply {
    pub ok: bool,
    pub recovered: bool,
}

/// `openUri`: every link an app can paste.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct OpenUriRequest {
    pub uri: String,
}

// --------------------------------------------------------------------------------------------
// Replies

/// `status` and `start`: the node's status plus the worker's own view of the device.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Report {
    #[serde(flatten)]
    pub status: Status,
    pub lan: Option<String>,
    pub api_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_dir: Option<String>,
    pub discovered_sources: Vec<DiscoveredSource>,
}

/// One catalog entry, with the loopback URL that saves it under its own name.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchEntry {
    #[serde(flatten)]
    pub entry: crate::node::api::Entry,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_url: Option<String>,
}

/// `openUri`: which kind of link the app opened, and what it opened.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
pub enum OpenUriReply {
    Receiver {
        receiver: Value,
    },
    Source {
        source: OpenedSource,
    },
    Access {
        channel: String,
        epoch: u64,
        source: Source,
    },
    Meta {
        source: crate::node::meta_helpers::MetaSourceInfo,
    },
    Watch {
        entry: Box<SearchEntry>,
    },
}

/// A channel link: the whole source once a node is open, only its identity before.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OpenedSource {
    Full(Source),
    Brief(FollowedSource),
}

/// `addSource`: the source added, and the catalog it joined.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddSourceReply {
    pub source: Source,
    pub sources: Vec<Source>,
    pub discovered: Vec<DiscoveredSource>,
}

/// `removeSource`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoveSourceReply {
    pub removed: bool,
    pub sources: Vec<Source>,
    pub discovered: Vec<DiscoveredSource>,
}

/// `remove`: the entry is gone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoveReply {
    pub removed: bool,
    pub key: Option<String>,
}

/// `setCacheMax`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheMax {
    pub cache_max_bytes: u64,
}

/// `castPair`: the cast status with the receiver just paired.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CastPairReply {
    #[serde(flatten)]
    pub status: CastStatus,
    pub paired_id: String,
}

// --------------------------------------------------------------------------------------------
// State

fn resolve_start_storage_dir(
    default_storage: String,
    explicit_storage_dir: Option<&str>,
    keep_current_storage: bool,
    current_storage_dir: Option<&str>,
) -> Result<String, String> {
    if keep_current_storage {
        return current_storage_dir
            .filter(|dir| !dir.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| "No active storage directory to reopen".to_owned());
    }
    if let Some(dir) = explicit_storage_dir
        .map(str::trim)
        .filter(|dir| !dir.is_empty())
    {
        return Ok(dir.to_owned());
    }
    Ok(default_storage)
}

/// Completed guest-receiver QR link handoff awaiting migration into its matched destination channel.
#[derive(Clone, Debug)]
struct PendingGuestHandoff {
    source_dir: String,
    channel_key: String,
}

/// State the adapters reach back into while the app is inside an adapter call.
struct Shared<N: Node, A> {
    node: Mutex<Option<Arc<N>>>,
    api: Mutex<Option<Arc<A>>>,
    cast: Mutex<Option<Arc<dyn Cast>>>,
    suspended: AtomicBool,
    live_ip: Mutex<Option<String>>,
    /// Peer store currently serving an active guest receiver (`receiverStart({ guest: true })`).
    guest_receiver_storage: Mutex<Option<String>>,
    /// Guest receiver store bound to the channel key produced by a committed QR link.
    pending_guest_handoff: Mutex<Option<PendingGuestHandoff>>,
    /// Who opened the current node (`nodeOwner`).
    node_owner: Mutex<Option<Owner>>,
    /// Why the last legacy provider-config recovery failed, if it did.
    external_migration_error: Mutex<Option<String>>,
}

/// What a call beside the loop sends as it ends: the events it emits, and the `update` it asks
/// for, which the loop runs ahead of the call's answer.
#[derive(Clone)]
struct Outbox {
    events: UnboundedSender<AppEvent>,
    changes: UnboundedSender<()>,
}

impl Outbox {
    // A host that shut down reads neither.
    fn send(&self, event: AppEvent) {
        self.events.send(event).ok();
    }

    fn update(&self) {
        self.changes.send(()).ok();
    }
}

/// Starts the node's close beside the app loop. `worker.js` runs a write outside `serial`, so its
/// teardown (`serial(close)`) never waits behind that write, and the close it starts ends the
/// write. A host's shutdown marks the node closing first, so a write that waits (a remove with no
/// grant) ends, whether it holds the loop (an [`AppHost`] call) or the backend's teardown waits
/// for it.
pub(crate) struct NodeCloser<N: Node, A> {
    shared: Arc<Shared<N, A>>,
}

impl<N: Node, A> NodeCloser<N, A> {
    pub(crate) fn begin(&self) {
        if let Some(node) = lock(&self.shared.node).clone() {
            node.begin_close();
        }
    }
}

/// Answers `diagnostics` beside the app loop: `worker.js` never queues it behind `serial`, so a
/// report comes back while a start or a call hangs there.
pub(crate) struct DiagnosticsReporter<N: Node, A> {
    shared: Arc<Shared<N, A>>,
}

impl<N: Node, A> Clone for DiagnosticsReporter<N, A> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<N: Node, A: ApiServer<N>> DiagnosticsReporter<N, A> {
    /// `diagnosticsReport(peerApi?.state || { node }, { nodeOwner, suspended })`.
    pub(crate) async fn report(&self) -> Value {
        let extra = json!({
            "nodeOwner": lock(&self.shared.node_owner).map(Owner::name),
            "suspended": self.shared.suspended.load(Ordering::Relaxed),
        });
        let api = lock(&self.shared.api).clone();
        if let Some(api) = api
            && let Some(report) = api.diagnostics(extra.clone()).await
        {
            return report;
        }
        let node = lock(&self.shared.node).clone();
        let channel = match node {
            Some(node) => Some(crate::diagnostics::channel(&node.status().await)),
            None => None,
        };
        crate::diagnostics::report(channel, &[], extra)
    }
}

pub struct App<N, F, C, L, A, K>
where
    N: Node,
    F: NodeFactory<Node = N>,
    C: Clock,
    L: LanFactory<N>,
    A: ApiServer<N>,
    K: CastFactory<N>,
{
    factory: Arc<F>,
    clock: Arc<C>,
    lan: Arc<L>,
    api_factory: Option<Arc<A>>,
    cast_factory: Option<Arc<K>>,
    events: UnboundedSender<AppEvent>,
    changes: UnboundedSender<()>,
    shared: Arc<Shared<N, A>>,
    last_settings: Option<AppSettings>,
    last_trackers_dir: Option<String>,
    last_default_folder: Option<String>,
    cast_storage: Option<String>,
    cast_peer_storage: Option<String>,
    legacy_external_storage_dirs: Vec<String>,
    migrate_task: Option<tokio::task::JoinHandle<()>>,
    /// The forwarder tasks `attach_node` spawned for the current node, aborted on restart/retire
    /// so the closed node and its caches are actually dropped.
    node_tasks: Vec<tokio::task::JoinHandle<()>>,
    current_storage_dir: Option<String>,
    api_url: Option<String>,
    lan_wanted: bool,
    lan_host: Option<String>,
    lan_error: Option<String>,
    lan_note: Option<String>,
    swarm_unlisten: Option<Box<dyn Fn() + Send + Sync>>,
    timers: BTreeMap<(u64, u64), Timer>,
    seq: u64,
    update_timer: Option<(u64, u64)>,
    suspending: Option<(u64, u64)>,
    /// The host suspend the app last heard of; its parks name it (see [`Parker::park`]).
    suspend_generation: u64,
    last_update_at: u64,
    was_transferring: bool,
    /// Whether nodes opened by this app should bind a loopback Range blob server at startup.
    stream_server: bool,
    fixture_bootstrap: Option<Value>,
    /// Parks the node's store on the suspension thread, in order with the host's resume.
    parker: Parker,
}

impl<N, F, C, L, A, K> App<N, F, C, L, A, K>
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    #[allow(clippy::too_many_arguments)] // `worker.js`'s adapters, plus the suspension thread
    pub(crate) fn new(
        factory: Arc<F>,
        clock: Arc<C>,
        lan: Arc<L>,
        api: Option<Arc<A>>,
        cast: Option<Arc<K>>,
        events: UnboundedSender<AppEvent>,
        changes: UnboundedSender<()>,
        parker: Parker,
    ) -> Self {
        let shared = Arc::new(Shared {
            node: Mutex::new(None),
            api: Mutex::new(None),
            cast: Mutex::new(None),
            suspended: AtomicBool::new(false),
            live_ip: Mutex::new(None),
            guest_receiver_storage: Mutex::new(None),
            pending_guest_handoff: Mutex::new(None),
            node_owner: Mutex::new(None),
            external_migration_error: Mutex::new(None),
        });
        let mut app = Self {
            factory,
            clock,
            lan,
            api_factory: api,
            cast_factory: cast,
            events,
            changes,
            shared,
            last_settings: None,
            last_trackers_dir: None,
            last_default_folder: None,
            cast_storage: None,
            cast_peer_storage: None,
            legacy_external_storage_dirs: Vec::new(),
            migrate_task: None,
            node_tasks: Vec::new(),
            current_storage_dir: None,
            api_url: None,
            lan_wanted: false,
            lan_host: None,
            lan_error: None,
            lan_note: None,
            swarm_unlisten: None,
            timers: BTreeMap::new(),
            seq: 0,
            update_timer: None,
            suspending: None,
            suspend_generation: 0,
            last_update_at: 0,
            was_transferring: false,
            stream_server: true,
            fixture_bootstrap: None,
            parker,
        };
        app.schedule(LAN_POLL_MS, Timer::LanPoll);
        app.schedule(TRAFFIC_POLL_MS, Timer::TrafficPoll);
        app
    }

    pub(crate) fn configure_node(&mut self, mut config: Value, stream_default: bool) {
        self.stream_server = config
            .get("streamServer")
            .and_then(Value::as_bool)
            .unwrap_or(stream_default);
        if config.get("fixture") == Some(&Value::Bool(true)) {
            self.fixture_bootstrap = Some(config["bootstrap"].take());
        }
    }

    fn apply_fixture_options(&self, options: &mut Value) {
        if let Some(bootstrap) = &self.fixture_bootstrap {
            options["fixture"] = Value::Bool(true);
            if !bootstrap.is_null() {
                options["bootstrap"] = bootstrap.clone();
            }
        }
    }

    fn now(&self) -> u64 {
        self.clock.now_ms()
    }

    pub(crate) fn next_deadline(&self) -> Option<u64> {
        self.timers.keys().next().map(|(deadline, _)| *deadline)
    }

    pub(crate) fn take_due(&mut self) -> Option<Timer> {
        let (deadline, seq) = *self.timers.keys().next()?;
        if deadline > self.now() {
            return None;
        }
        let timer = self.timers.remove(&(deadline, seq))?;
        if matches!(timer, Timer::Update) {
            self.update_timer = None;
        }
        if matches!(timer, Timer::Suspend) {
            self.suspending = None;
        }
        Some(timer)
    }

    pub(crate) async fn timer(&mut self, timer: Timer) {
        match timer {
            Timer::Update => {
                self.last_update_at = self.now();
                self.send(AppEvent::Update);
            }
            Timer::LanPoll => {
                self.move_lan().await;
                self.schedule(LAN_POLL_MS, Timer::LanPoll);
            }
            Timer::TrafficPoll => {
                if let Some(node) = self.node()
                    && !self.is_suspended()
                {
                    let status = node.status().await;
                    let active = status.down_bps.as_f64().is_some_and(|rate| rate > 0.0)
                        || status.up_bps.as_f64().is_some_and(|rate| rate > 0.0)
                        || status.inflight_blocks > 0;
                    if active || self.was_transferring {
                        self.was_transferring = active;
                        self.update();
                    }
                }
                self.schedule(TRAFFIC_POLL_MS, Timer::TrafficPoll);
            }
            Timer::Suspend => {
                // `node.suspend()` returns early when the node is already suspended.
                if !self.is_suspended() {
                    self.set_suspended(true);
                    if let Some(node) = self.node() {
                        self.suspend_node(&node).await;
                    }
                }
                self.move_lan().await;
            }
        }
    }

    /// The app moved to the background; peers are dropped only if it lasts. `generation` is the
    /// suspension thread's number for this host suspend. Secret vault keys are zeroized
    /// immediately on suspend, before the linger window, even if media stays active.
    pub(crate) async fn suspend(&mut self, linger_ms: u64, generation: u64) {
        if let Some(node) = self.node() {
            // Held before the lock: an unlock racing this suspend from another task either
            // finishes first and is locked here, or is refused.
            node.hold_vault_keys(true);
            if node.vault_status().await.configured {
                let vault = node.lock_vault().await;
                self.send(AppEvent::Vault { vault });
            }
        }
        let pending = self.suspending.take();
        self.cancel(pending);
        self.suspend_generation = generation;
        self.suspending = Some(self.schedule(linger_ms.min(MAX_LINGER_MS), Timer::Suspend));
    }

    /// Comes back from [`Self::suspend`]. The suspension thread resumed the store before this
    /// command was sent (`store.resume()`); a store that could not reopen stops the resume, as
    /// its rejection does in `src/index.js`. Order: storage -> blob/HTTP servers -> swarm -> LAN.
    pub(crate) async fn resume(&mut self, store_error: Option<String>) {
        let pending = self.suspending.take();
        self.cancel(pending);
        self.set_suspended(false);
        if let Some(node) = self.node() {
            node.hold_vault_keys(false);
        }
        if let Some(error) = store_error {
            self.fatal(error);
            return;
        }
        if let Some(node) = self.node() {
            node.resume_blob_server().await;
        }
        if let Some(api) = self.api() {
            api.resume_server().await;
            api.resume();
        }
        if let Some(node) = self.node()
            && let Err(error) = node.swarm().resume().await
        {
            self.fatal(error);
        }
        self.move_lan().await;
    }

    /// Suspends the node in mobile-safe order:
    /// 1. Flush DHT routing-table cache to `<storage>/dht-nodes.json`
    /// 2. Park storage FIRST so RocksDB/TinyRocks flushes and closes inside OS kill budgets
    /// 3. Suspend blob & HTTP API servers (aborts active streams & closes idle sockets)
    /// 4. Suspend swarm
    async fn suspend_node(&self, node: &N) {
        if node.closing() {
            return;
        }
        node.flush_dht_cache().await;
        let parked = self
            .parker
            .park(self.suspend_generation, node.store_suspension())
            .await;
        if let Err(error) = parked {
            self.fatal(error);
            return;
        }
        node.suspend_blob_server().await;
        if let Some(api) = self.api() {
            api.suspend().await;
        }
        if let Err(error) = node.swarm().suspend().await {
            self.fatal(error);
        }
    }

    /// A tracker/peer change reported through the swarm listener or the node's change stream.
    pub(crate) fn changed(&mut self) {
        self.update();
    }

    /// A host's own LAN event (`Incoming::Event`), forwarded to the LAN factory.
    pub(crate) async fn host_event(&mut self, event: Value) {
        self.lan.host_event(event).await;
    }

    /// Releases the node, the loopback API and the cast controller before the host exits.
    pub(crate) async fn shutdown(&mut self) {
        self.timers.clear();
        self.close_worker().await;
        crate::diagnostics::flush();
    }

    /// The handle a host answers `diagnostics` with outside this app's loop.
    pub(crate) fn diagnostics_reporter(&self) -> DiagnosticsReporter<N, A> {
        DiagnosticsReporter {
            shared: Arc::clone(&self.shared),
        }
    }

    /// The handle that starts the node's close outside this app's loop, as a host's shutdown
    /// does while a call still holds the loop.
    pub(crate) fn node_closer(&self) -> NodeCloser<N, A> {
        NodeCloser {
            shared: Arc::clone(&self.shared),
        }
    }

    /// `diagnostics`: the redacted log and state (Settings > Share diagnostics).
    pub fn diagnostics(&self) -> impl Future<Output = Value> + Send + 'static {
        let reporter = self.diagnostics_reporter();
        async move { reporter.report().await }
    }

    /// The host could not read its input; the app reports it and carries on.
    pub(crate) fn fatal(&self, error: impl std::fmt::Display) {
        self.send(AppEvent::Fatal {
            error: error.to_string(),
        });
    }

    fn schedule(&mut self, delay_ms: u64, timer: Timer) -> (u64, u64) {
        let key = (self.now() + delay_ms, self.seq);
        self.seq += 1;
        self.timers.insert(key, timer);
        key
    }

    fn cancel(&mut self, key: Option<(u64, u64)>) {
        if let Some(key) = key {
            self.timers.remove(&key);
        }
    }

    fn is_suspended(&self) -> bool {
        self.shared.suspended.load(Ordering::Relaxed)
    }

    /// [`Self::suspend`] locks the vault, and it stays locked until the host resumes: no request
    /// (a call racing the suspend on another channel, the loopback HTTP API, a `start` with a
    /// `vaultKey`) puts the secret keys back in memory while the app is in the background. The
    /// node enforces it ([`Node::hold_vault_keys`]); a node attached meanwhile inherits it.
    fn vault_keys_held(&self) -> bool {
        self.suspending.is_some() || self.is_suspended()
    }

    fn set_suspended(&self, suspended: bool) {
        self.shared.suspended.store(suspended, Ordering::Relaxed);
    }

    fn node_owner(&self) -> Option<Owner> {
        *lock(&self.shared.node_owner)
    }

    fn set_node_owner(&self, owner: Option<Owner>) {
        *lock(&self.shared.node_owner) = owner;
    }

    fn node(&self) -> Option<Arc<N>> {
        lock(&self.shared.node).clone()
    }

    fn set_node(&self, node: Option<Arc<N>>) {
        *lock(&self.shared.node) = node;
    }

    fn cast(&self) -> Option<Arc<dyn Cast>> {
        lock(&self.shared.cast).clone()
    }

    fn set_cast(&self, cast: Option<Arc<dyn Cast>>) {
        *lock(&self.shared.cast) = cast;
    }

    fn api(&self) -> Option<Arc<A>> {
        lock(&self.shared.api).clone()
    }

    fn set_api(&self, api: Option<Arc<A>>) {
        *lock(&self.shared.api) = api;
    }

    fn send(&self, event: AppEvent) {
        let _ = self.events.send(event);
    }

    fn update(&mut self) {
        self.notify("update");
        if self.update_timer.is_some() {
            return;
        }
        let delay = if self.now().saturating_sub(self.last_update_at) < UPDATE_QUIET_MS {
            UPDATE_SLOW_MS
        } else {
            UPDATE_FAST_MS
        };
        self.update_timer = Some(self.schedule(delay, Timer::Update));
    }

    /// `api.notify(event)`: the loopback API tells its own SSE clients.
    fn notify(&self, event: &str) {
        if let Some(api) = self.api() {
            api.notify(event);
        }
    }

    async fn report(&self, discovered: Vec<DiscoveredSource>) -> Report {
        Report {
            status: match self.node() {
                Some(node) => node.status().await,
                None => idle_status(),
            },
            lan: self.lan_note.clone(),
            api_url: self.api_url.clone(),
            storage_dir: self.current_storage_dir.clone(),
            discovered_sources: discovered,
        }
    }

    fn current(&self) -> Result<Arc<N>, String> {
        self.node().ok_or_else(|| "Not started".to_owned())
    }

    async fn current_device_ip(&self) -> Option<String> {
        if self.is_suspended() {
            return None;
        }
        let address = match self.lan.interfaces().await {
            Ok(interfaces) => crate::lan::lan_address(
                &interfaces
                    .iter()
                    .map(|(name, address, internal)| crate::lan::IfaceAddress {
                        name: name.as_str(),
                        address: *address,
                        internal: *internal,
                    })
                    .collect::<Vec<_>>(),
            )
            .map(|address| address.to_string()),
            Err(_) => None,
        };
        *lock(&self.shared.live_ip) = address.clone();
        address
    }

    async fn move_lan(&mut self) {
        let mut host: Option<String> = None;
        let mut seen = String::new();
        let live_ip = self.current_device_ip().await;
        if self.node().is_some() && self.lan_wanted && !self.is_suspended() {
            match self.lan.interfaces().await {
                Ok(interfaces) => {
                    let addresses: Vec<crate::lan::IfaceAddress<'_>> = interfaces
                        .iter()
                        .map(|(name, address, internal)| crate::lan::IfaceAddress {
                            name: name.as_str(),
                            address: *address,
                            internal: *internal,
                        })
                        .collect();
                    host = crate::lan::lan_address(&addresses).map(|address| address.to_string());
                    seen = ipv4s(&interfaces);
                }
                Err(error) => seen = format!("cannot list interfaces ({error})"),
            }
        }
        let bound = match self.node() {
            Some(node) if node.has_lan().await => self.lan_host.clone(),
            _ => None,
        };
        if host != bound {
            self.lan_host = host.clone();
            self.lan_error = None;
            if let Some(node) = self.node() {
                let lan = match host.as_deref() {
                    Some(host) => match host.parse::<Ipv4Addr>() {
                        Ok(address) => self
                            .lan
                            .create(address, &node)
                            .await
                            .map(Some)
                            .map_err(|error| error.to_string()),
                        Err(_) => Err(format!("Invalid LAN address {host}")),
                    },
                    None => Ok(None),
                };
                match lan {
                    Ok(lan) => {
                        if let Err(error) = node.set_lan(lan).await {
                            self.lan_error = Some(error.to_string());
                        }
                    }
                    Err(error) => self.lan_error = Some(error),
                }
            }
        }
        if let Some(cast) = self.cast() {
            cast.set_lan_host(live_ip).await;
        }
        let note = self.note_for(&seen);
        if note != self.lan_note {
            self.lan_note = note;
            self.update();
        }
    }

    fn note_for(&self, seen: &str) -> Option<String> {
        if self.node().is_none() || !self.lan_wanted {
            return None;
        }
        if self.is_suspended() {
            return Some("paused".to_owned());
        }
        match &self.lan_host {
            None => Some(format!(
                "found no Wi-Fi address; this device has {}",
                if seen.is_empty() {
                    "no IPv4 address"
                } else {
                    seen
                }
            )),
            Some(host) => Some(match &self.lan_error {
                Some(error) => format!("failed on {host}: {error}"),
                None => format!("on {host}"),
            }),
        }
    }

    async fn attach_node(&mut self, node: Arc<N>, owner: Owner) {
        node.hold_vault_keys(self.vault_keys_held());
        self.set_node(Some(node.clone()));
        self.set_node_owner(Some(owner));
        let changes = self.changes.clone();
        let listener = node.swarm().on_update(Arc::new(move || {
            let _ = changes.send(());
        }));
        self.swarm_unlisten = Some(listener);
        let mut tasks = Vec::new();
        let changes = self.changes.clone();
        let mut onchange = node.onchange();
        tasks.push(tokio::spawn(async move {
            while onchange.changed().await.is_ok() {
                if changes.send(()).is_err() {
                    return;
                }
            }
        }));
        let account_events = self.events.clone();
        let mut on_account = node.on_account_change();
        tasks.push(tokio::spawn(async move {
            while on_account.changed().await.is_ok() {
                if account_events.send(AppEvent::Account).is_err() {
                    return;
                }
            }
        }));
        let pair_events = self.events.clone();
        let pair_node = node.clone();
        let mut on_pair = node.on_pair_change();
        tasks.push(tokio::spawn(async move {
            while on_pair.changed().await.is_ok() {
                let pair = Box::new(pair_node.pair_status().await);
                if pair_events.send(AppEvent::Pair { pair }).is_err() {
                    return;
                }
            }
        }));
        let pair_event_events = self.events.clone();
        let pair_event_shared = Arc::clone(&self.shared);
        let mut on_pair_event = node.on_pair_event();
        tasks.push(tokio::spawn(async move {
            loop {
                match on_pair_event.recv().await {
                    Ok(pair_event) => {
                        if pair_event.get("type").and_then(Value::as_str) == Some("linked")
                            && let Some(channel_key) = pair_event
                                .get("channelKey")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|key| protocol::is_hex64(key))
                            && let Some(source_dir) =
                                lock(&pair_event_shared.guest_receiver_storage).clone()
                        {
                            *lock(&pair_event_shared.pending_guest_handoff) =
                                Some(PendingGuestHandoff {
                                    source_dir,
                                    channel_key: channel_key.to_lowercase(),
                                });
                        }
                        if pair_event_events
                            .send(AppEvent::PairEvent { pair_event })
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        }));
        self.node_tasks = tasks;
        // `attachNode`: a suspend that came while the node was opening suspends it too.
        if self.is_suspended() {
            self.suspend_node(&node).await;
        }
    }

    fn remember_legacy_external_dir(&mut self, dir: Option<&str>) {
        if let Some(dir) = dir.map(str::trim).filter(|dir| !dir.is_empty())
            && !self
                .legacy_external_storage_dirs
                .iter()
                .any(|existing| existing == dir)
        {
            self.legacy_external_storage_dirs.push(dir.to_owned());
        }
    }

    fn external_storage_paths(&self) -> (Option<std::path::PathBuf>, Vec<std::path::PathBuf>) {
        let config_storage = self
            .cast_storage
            .as_deref()
            .filter(|dir| !dir.is_empty())
            .map(std::path::PathBuf::from);
        let mut legacy_dirs: Vec<std::path::PathBuf> = Vec::new();
        let mut push_unique = |candidate: std::path::PathBuf| {
            if !candidate.as_os_str().is_empty()
                && config_storage.as_ref() != Some(&candidate)
                && !legacy_dirs.contains(&candidate)
            {
                legacy_dirs.push(candidate);
            }
        };
        if let Some(peer) = self.cast_peer_storage.as_deref().filter(|d| !d.is_empty()) {
            push_unique(std::path::PathBuf::from(peer));
        }
        if let (Some(trackers), Some(default_folder)) = (
            self.last_trackers_dir.as_deref().filter(|d| !d.is_empty()),
            self.last_default_folder
                .as_deref()
                .filter(|d| !d.is_empty() && *d != "."),
        ) {
            push_unique(std::path::Path::new(trackers).join(default_folder));
        }
        for dir in &self.legacy_external_storage_dirs {
            push_unique(std::path::PathBuf::from(dir));
        }
        (config_storage, legacy_dirs)
    }

    pub fn last_external_migration_error(&self) -> Option<String> {
        lock(&self.shared.external_migration_error).clone()
    }

    async fn sync_external_storage_best_effort(&mut self, api: &Arc<A>) {
        let (config_storage, legacy_dirs) = self.external_storage_paths();
        drop(sync_external_storage(&self.shared, api, config_storage, legacy_dirs).await);
    }

    /// What a call beside the loop sends as it ends.
    fn outbox(&self) -> Outbox {
        Outbox {
            events: self.events.clone(),
            changes: self.changes.clone(),
        }
    }

    /// Starts the loopback HTTP API for `node` if it is not already running, and syncs
    /// stable/legacy external storage configuration with the API (triggering late legacy
    /// recovery when already running without ever closing the live node/API on write errors).
    async fn start_loopback_api(
        &mut self,
        node: Arc<N>,
        require_configured: bool,
    ) -> Result<(), String> {
        if self.api_url.is_some()
            && let Some(api) = self.api()
        {
            self.sync_external_storage_best_effort(&api).await;
            return Ok(());
        }
        let Some(api_factory) = self.api_factory.clone() else {
            return if require_configured {
                Err("The loopback API is not configured".to_owned())
            } else {
                Ok(())
            };
        };
        self.sync_external_storage_best_effort(&api_factory).await;
        let events = self.events.clone();
        let on_sources = Arc::new(move |list: Vec<Source>| {
            let _ = events.send(AppEvent::Sources {
                sources: followed_sources(&list),
            });
        });
        let url = api_factory
            .start(node, on_sources)
            .await
            .map_err(|error| error.to_string())?;
        self.api_url = url.clone();
        self.set_api(url.is_some().then_some(api_factory));
        Ok(())
    }

    /// A receiver's own node, when no start opened one.
    async fn open_receiver_node(
        &mut self,
        request: Option<&ReceiverStartRequest>,
    ) -> Result<Arc<N>, String> {
        if let Some(node) = self.node() {
            if let Err(error) = self.start_loopback_api(node.clone(), false).await {
                self.close_worker().await;
                return Err(error);
            }
            return Ok(node);
        }
        let factory = self
            .cast_factory
            .clone()
            .ok_or_else(|| "Cast adapters are not configured".to_owned())?;
        let storage = self
            .cast_storage
            .clone()
            .ok_or_else(|| "The app must send init with its cast storage first".to_owned())?;
        let peer_dir = factory
            .peer_storage(self.cast_peer_storage.as_deref(), &storage)
            .await?;
        factory.open_storage(&peer_dir)?;
        let budget =
            receiver_memory_bytes(&std::fs::read_to_string("/proc/meminfo").unwrap_or_default());
        let live_bytes = budget * 2 / 5;
        let raw_settings = request
            .and_then(|req| req.settings.as_ref())
            .filter(|value| !value.is_null());
        let clean_settings = match raw_settings {
            Some(raw) => Some(
                app_settings::normalize_app_settings(raw, false, None)
                    .map_err(|error| error.to_string())?,
            ),
            None => None,
        };
        let node_opts = clean_settings
            .as_ref()
            .map(|settings| app_settings::node_options(settings, &peer_dir, "."));
        let settings_seed = raw_settings
            .and_then(|raw| raw.get("masterSeed"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_lowercase())
            .filter(|s| protocol::is_hex64(s));
        let master_seed = request
            .and_then(|req| req.master_seed.as_deref())
            .map(|s| s.trim().to_lowercase())
            .filter(|s| protocol::is_hex64(s))
            .or(settings_seed);
        let vault_key = request
            .and_then(|req| req.vault_key.as_deref())
            .map(str::trim)
            .filter(|key| !key.is_empty() && !self.vault_keys_held())
            .map(str::to_owned);
        if let Some(settings) = clean_settings {
            self.last_settings = Some(settings);
        }
        // Under the receiver's saved key, so the senders that paired with this TV find it again
        // after a restart.
        let key_pair = factory.receiver_key_pair(&storage)?;
        // The store is on disk (`peer_dir/corestore`), as the app's receiver keeps it. A RAM store
        // (RocksDB's memory env, since removed) kept everything it received on the Pi 4: 4.1–4.5 GB
        // on a 4K film against a 1.5 GB budget, while the disk store held 323–325 MB and played the
        // same (2026-11-21). `memoryCacheBytes` still caps each cast's read-ahead window from the
        // memory budget.
        let guest = request
            .and_then(|req| req.guest.as_ref())
            .is_some_and(app_settings::js_truthy);
        let mut options = json!({
            "storage": peer_dir, "worklet": true, "storageWal": false,
            "streamServer": self.stream_server,
            "memoryCacheBytes": live_bytes,
            "masterSeed": master_seed,
            "vaultKey": vault_key,
            "guest": guest,
        });
        if let Some(obj) = options.as_object_mut() {
            if let Some(key_pair) = key_pair {
                obj.insert("keyPair".to_owned(), key_pair);
            }
            if let Some(ref opts) = node_opts {
                obj.insert("tracker".to_owned(), json!(opts.tracker));
                obj.insert("mnemonic".to_owned(), json!(opts.mnemonic));
                obj.insert("join".to_owned(), json!(opts.join));
                obj.insert("sources".to_owned(), json!(opts.sources));
                obj.insert("relayThrough".to_owned(), json!(opts.relay_through));
                obj.insert("bootstrap".to_owned(), json!(opts.bootstrap));
                obj.insert("privateRouting".to_owned(), json!(opts.private_routing));
                obj.insert("metaSources".to_owned(), json!(opts.meta_sources));
                obj.insert("p2pOnlyMetadata".to_owned(), json!(opts.p2p_only_metadata));
                obj.insert(
                    "seedFullMetadata".to_owned(),
                    json!(opts.seed_full_metadata),
                );
            } else {
                obj.insert("join".to_owned(), json!(master_seed.is_some()));
            }
        }
        self.apply_fixture_options(&mut options);
        let node = self
            .factory
            .create(options)
            .await
            .map_err(|error| error.to_string())?;
        if guest && node.status().await.guest {
            *lock(&self.shared.guest_receiver_storage) = Some(peer_dir.clone());
        } else {
            *lock(&self.shared.guest_receiver_storage) = None;
            *lock(&self.shared.pending_guest_handoff) = None;
        }
        self.attach_node(node.clone(), Owner::Receiver).await;
        self.current_storage_dir = (!peer_dir.is_empty()).then_some(peer_dir);
        let cache_max_bytes = node_opts
            .as_ref()
            .map(|opts| opts.cache_max_gb * 1e9)
            .unwrap_or(live_bytes as f64);
        node.set_cache_max_bytes(cache_max_bytes).await;
        self.lan_wanted = node_opts.as_ref().map(|opts| opts.lan).unwrap_or(true);
        self.move_lan().await;
        if let Err(error) = self.start_loopback_api(node.clone(), false).await {
            self.close_worker().await;
            return Err(error);
        }
        Ok(node)
    }

    async fn ensure_cast(&mut self) -> Result<Arc<dyn Cast>, String> {
        let storage = self
            .cast_storage
            .clone()
            .ok_or_else(|| "The app must send init with its cast storage first".to_owned())?;
        if let Some(cast) = self.cast() {
            return Ok(cast);
        }
        let factory = self
            .cast_factory
            .clone()
            .ok_or_else(|| "Cast adapters are not configured".to_owned())?;
        let shared_node = self.shared.clone();
        let live_ip = self.shared.clone();
        let shared_cast = self.shared.clone();
        let events = self.events.clone();
        let api_cell = self.shared.clone();
        let options = CastOptions {
            storage,
            node: Arc::new(move || lock(&shared_node.node).clone()),
            get_lan_host: Arc::new(move || lock(&live_ip.live_ip).clone()),
            on_change: Arc::new(move || {
                if let Some(api) = lock(&api_cell.api).clone() {
                    api.notify("cast");
                }
                send_cast_event(&events, &lock(&shared_cast.cast).clone());
            }),
        };
        loop {
            let created = factory.create(options_clone(&options)).await?;
            self.set_cast(Some(created.clone()));
            created.set_lan_host(self.current_device_ip().await).await;
            if self
                .cast()
                .is_some_and(|current| Arc::ptr_eq(&current, &created))
            {
                return Ok(created);
            }
        }
    }

    /// A start that fails after the node opened closes what it opened, then undoes the account
    /// replacement that start made, if any. A rollback that cannot put the old account back
    /// replaces the start's own failure, as the app reports `ACCOUNT_ROLLBACK_FAILED` for it.
    ///
    /// The node goes first: while it is open it still writes, so the files must not be restored
    /// under it. A close that does not complete leaves the account replacement alone and reports
    /// the rollback as failed.
    async fn close_after_failed_start(&mut self, node: &Arc<N>, error: String) -> String {
        if !self.close_worker().await {
            crate::diagnostics::log(
                crate::diagnostics::Level::Error,
                format_args!("the node did not close; the account replacement was not undone"),
            );
            return "ACCOUNT_ROLLBACK_FAILED: Could not restore the previous account: the node did \
                    not close"
                .to_owned();
        }
        match node.rollback_start_replacement().await {
            Ok(()) => error,
            Err(failure) => {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Error,
                    format_args!("could not restore the previous account: {failure}"),
                );
                failure.to_string()
            }
        }
    }

    /// The old swarm's listener goes first: closing it fires an update per connection. Answers
    /// whether the node closed (or there was none), so a caller that must not write under a live
    /// node can check it.
    async fn close_worker(&mut self) -> bool {
        let migrate = self.migrate_task.take();
        for task in self.node_tasks.iter().chain(&migrate) {
            task.abort();
        }
        // Wait for every forwarder and the migration run to observe the abort before the node
        // state is cleared, so an in-flight pair-event forwarder cannot revive a dead node.
        for task in self.node_tasks.drain(..).chain(migrate) {
            if let Err(error) = task.await
                && !error.is_cancelled()
            {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Error,
                    format_args!("node task failed: {error}"),
                );
            }
        }
        let update_timer = self.update_timer.take();
        self.cancel(update_timer);
        let node = self.node();
        let api = self.api();
        let cast = self.cast();
        self.set_node(None);
        self.set_api(None);
        self.set_cast(None);
        self.api_url = None;
        self.current_storage_dir = None;
        self.set_node_owner(None);
        self.lan_host = None;
        self.lan_error = None;
        self.lan_note = None;
        let deadline = tokio::time::Instant::now() + TEARDOWN_TIMEOUT;
        if let Some(cast) = cast {
            let budget = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(std::time::Duration::from_secs(3));
            if tokio::time::timeout(budget, cast.close()).await.is_err() {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Warn,
                    format_args!(
                        "app: cast.close() timed out after {}s during shutdown",
                        budget.as_secs()
                    ),
                );
            }
        }
        if let Some(api) = api {
            let budget = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(std::time::Duration::from_secs(4));
            if tokio::time::timeout(budget, api.close()).await.is_err() {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Warn,
                    format_args!(
                        "app: api.close() timed out after {}s during shutdown",
                        budget.as_secs()
                    ),
                );
            }
        }
        let Some(node) = node else { return true };
        if let Some(unlisten) = self.swarm_unlisten.take() {
            unlisten();
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, node.close()).await {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Error,
                    format_args!("node close failed: {error}"),
                );
                false
            }
            Err(_) => {
                crate::diagnostics::log(
                    crate::diagnostics::Level::Error,
                    format_args!(
                        "app: node.close() timed out after {}s total shutdown budget",
                        TEARDOWN_TIMEOUT.as_secs()
                    ),
                );
                false
            }
        }
    }

    // ----------------------------------------------------------------------------------------
    // The worker's methods

    /// `init`: the cast stack's storage, sent once before any other call.
    pub async fn init(&mut self, request: InitRequest) -> Result<OkResult, String> {
        self.cast_storage = request.cast_storage.filter(|dir| !dir.is_empty());
        if let Some(peer) = request.peer_storage.filter(|dir| !dir.is_empty()) {
            self.remember_legacy_external_dir(Some(&peer));
            self.cast_peer_storage = Some(peer);
        }
        for dir in request.legacy_external_storage_dirs {
            self.remember_legacy_external_dir(Some(&dir));
        }
        if let Some(api_factory) = self.api().or_else(|| self.api_factory.clone()) {
            self.sync_external_storage_best_effort(&api_factory).await;
        }
        Ok(OkResult { ok: true })
    }

    /// `registerExternalLegacyDirs`: registers newly available legacy provider-config directories
    /// (such as a late-mounted USB volume on a paired TV) and triggers live recovery without
    /// restarting or moving the running node or closing the serving API on write errors.
    ///
    /// The folders are remembered here, in the loop; the recovery runs beside it, since it pushes
    /// the recovered configs to Account Sync.
    pub fn register_external_legacy_dirs(
        &mut self,
        request: RegisterExternalLegacyDirsRequest,
    ) -> impl Future<Output = Result<RegisterExternalLegacyDirsReply, String>> + Send + 'static
    {
        if let Some(peer) = request.peer_storage.as_deref().filter(|d| !d.is_empty()) {
            self.remember_legacy_external_dir(Some(peer));
        }
        for dir in &request.legacy_external_dirs {
            self.remember_legacy_external_dir(Some(dir));
        }
        let api = self.api().or_else(|| self.api_factory.clone());
        let (config_storage, legacy_dirs) = self.external_storage_paths();
        let shared = Arc::clone(&self.shared);
        async move {
            let recovered = match api {
                Some(api) => {
                    Box::pin(sync_external_storage(
                        &shared,
                        &api,
                        config_storage,
                        legacy_dirs,
                    ))
                    .await?
                }
                None => false,
            };
            Ok(RegisterExternalLegacyDirsReply {
                ok: true,
                recovered,
            })
        }
    }

    /// `start`: opens the node, the loopback API and the LAN binding; closes the previous ones.
    pub async fn start(&mut self, request: StartRequest) -> Result<Report, String> {
        let trackers_dir = request.trackers_dir.as_deref().unwrap_or("");
        let default_folder = request.default_folder.as_deref().unwrap_or("");
        if let Some(peer) = request.peer_storage.as_deref().filter(|d| !d.is_empty()) {
            self.remember_legacy_external_dir(Some(peer));
            self.cast_peer_storage = Some(peer.to_owned());
        }
        for dir in &request.legacy_external_storage_dirs {
            self.remember_legacy_external_dir(Some(dir));
        }
        let settings = app_settings::normalize_app_settings(&request.settings, false, None)
            .map_err(|error| error.to_string())?;
        let mut options = app_settings::node_options(&settings, trackers_dir, default_folder);
        options.storage = resolve_start_storage_dir(
            options.storage,
            request.storage_dir.as_deref(),
            request.keep_current_storage,
            self.current_storage_dir.as_deref(),
        )?;
        // A start in the background opens the node locked: its vault key waits for the resume,
        // as an unlock does (`vault_keys_held`).
        let keys_held = self.vault_keys_held();
        let explicit_vault_key = request
            .vault_key
            .filter(|k| !k.is_empty())
            .filter(|_| !keys_held);
        let carry_vault_key = if explicit_vault_key.is_none() && !keys_held {
            if let Some(node) = self.node() {
                if !node.vault_status().await.locked {
                    node.reopen_vault_key().await
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let best_effort_vault_key = explicit_vault_key.is_none() && carry_vault_key.is_some();
        let vault_key = explicit_vault_key.or(carry_vault_key);
        self.last_trackers_dir = (!trackers_dir.is_empty()).then(|| trackers_dir.to_owned());
        self.last_default_folder = (!default_folder.is_empty()).then(|| default_folder.to_owned());
        self.close_worker().await;
        let found = request
            .settings
            .get("found")
            .is_some_and(app_settings::js_truthy);
        let guest = request.guest.as_ref().is_some_and(app_settings::js_truthy);
        let settings_seed = request
            .settings
            .get("masterSeed")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_lowercase())
            .filter(|s| protocol::is_hex64(s));
        let master_seed = request
            .master_seed
            .as_deref()
            .map(|s| s.trim().to_lowercase())
            .filter(|s| protocol::is_hex64(s))
            .or(settings_seed);
        // An iPhone sends the words of "Create channel" without the channel key too: `create_node`
        // tells it from a link by the `found` mark, and only for words that are new to the folder.
        options.join =
            (master_seed.is_some() || options.mnemonic.is_some()) && options.tracker.is_none();
        // A guest start stays a guest: the host chose it because node/ held no account.
        let names = (!request.keep_current_storage && !guest).then(|| {
            (
                options.tracker.as_deref().unwrap_or_default(),
                request
                    .master_seed
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or_else(|| request.settings.get("masterSeed").and_then(Value::as_str))
                    .unwrap_or_default(),
                options.mnemonic.as_deref().unwrap_or_default(),
            )
        });
        crate::node::migrate::open_start_storage(std::path::Path::new(&options.storage), names)?;
        let use_receiver_key = request
            .use_receiver_key
            .as_ref()
            .is_some_and(app_settings::js_truthy);
        let key_pair = match (use_receiver_key, &self.cast_factory, &self.cast_storage) {
            (true, Some(factory), Some(storage)) => factory.receiver_key_pair(storage)?,
            _ => None,
        };
        self.last_settings = Some(settings);
        let mut node_cfg = json!({
            "storage": options.storage,
            "tracker": options.tracker,
            "mnemonic": options.mnemonic,
            "masterSeed": master_seed,
            "vaultKey": vault_key,
            "bestEffortVaultKey": best_effort_vault_key,
            "join": options.join,
            "found": found,
            "replaceAccount": request.replace_account,
            "guest": guest,
            "sources": options.sources,
            "relayThrough": options.relay_through,
            "bootstrap": options.bootstrap,
            "privateRouting": options.private_routing,
            "metaSources": options.meta_sources,
            "p2pOnlyMetadata": options.p2p_only_metadata,
            "seedFullMetadata": options.seed_full_metadata,
            "worklet": true,
            "streamServer": self.stream_server,
        });
        if let (Some(key_pair), Some(obj)) = (key_pair, node_cfg.as_object_mut()) {
            obj.insert("keyPair".to_owned(), key_pair);
        }
        self.apply_fixture_options(&mut node_cfg);
        let node = self
            .factory
            .create(node_cfg)
            .await
            .map_err(|error| error.to_string())?;
        // `openNode` attaches the log file once the storage dir is open; the native factory opens
        // storage, network and meta in one call, so the three events follow it.
        if !options.storage.is_empty() {
            crate::diagnostics::attach_log_file(std::path::Path::new(&options.storage));
        }
        crate::diagnostics::event(
            crate::diagnostics::Level::Info,
            "node",
            "storage open",
            Some(json!({ "worklet": true, "guest": guest })),
        );
        crate::diagnostics::event(crate::diagnostics::Level::Info, "node", "network up", None);
        crate::diagnostics::event(crate::diagnostics::Level::Info, "node", "open", None);
        self.attach_node(node.clone(), Owner::App).await;
        self.current_storage_dir = (!options.storage.is_empty()).then(|| options.storage.clone());
        let vault = node.vault_status().await;
        self.send(AppEvent::Vault {
            vault: vault.clone(),
        });
        node.set_cache_max_bytes(options.cache_max_gb * 1e9).await;
        self.lan_wanted = options.lan;
        self.move_lan().await;
        // A reported failure closes what this start opened, then puts back what an explicit
        // replacement replaced; the failure itself still reaches the caller. Only a start the app
        // accepts commits the replacement, so its records are dropped and the files stay.
        let outcome = async {
            self.start_loopback_api(node.clone(), true).await?;
            self.reconcile_post_start_migration(
                &node,
                &options.storage,
                guest,
                options.tracker.is_some(),
                request.skip_auto_migrate,
                &vault,
            )
            .await;
            let discovered = node
                .discovered_sources()
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>(self.report(discovered).await)
        }
        .await;
        match outcome {
            Ok(report) => {
                node.commit_start_replacement().await;
                Ok(report)
            }
            Err(error) => Err(self.close_after_failed_start(&node, error).await),
        }
    }

    async fn reconcile_post_start_migration(
        &mut self,
        node: &Arc<N>,
        storage: &str,
        guest: bool,
        has_tracker: bool,
        skip_auto_migrate: bool,
        vault: &VaultStatus,
    ) {
        if let Some(prev) = self.migrate_task.take() {
            prev.abort();
        }
        *lock(&self.shared.guest_receiver_storage) = None;
        let handoff = lock(&self.shared.pending_guest_handoff).take();
        if guest {
            return;
        }
        let dest_channel = {
            let ch = node.status().await.channel;
            if ch.is_empty() {
                vault.channel_key.clone()
            } else {
                ch
            }
        };
        let matched_handoff = handoff.filter(|h| h.channel_key == dest_channel);
        if vault.locked {
            if let Some(matched) = matched_handoff {
                // Keep a matching handoff across a locked destination start so post-unlock
                // `migrateLocalLibrary` (and any restart) still sees the guest receiver store.
                *lock(&self.shared.pending_guest_handoff) = Some(matched);
            }
            return;
        }
        let auto_dirs = self.start_auto_migrate_dirs(
            storage,
            has_tracker,
            matched_handoff.as_ref().map(|h| h.source_dir.as_str()),
        );
        if let Some(matched) = matched_handoff {
            // Keep the matched handoff available if the caller invokes `migrateLocalLibrary`
            // directly before the 1.5 s background task runs.
            *lock(&self.shared.pending_guest_handoff) = Some(matched);
        }
        if !skip_auto_migrate {
            self.schedule_auto_migrate(node, auto_dirs);
        }
    }

    fn schedule_auto_migrate(&mut self, node: &Arc<N>, auto_dirs: Vec<String>) {
        if auto_dirs.is_empty() {
            return;
        }
        if let Some(prev) = self.migrate_task.take() {
            prev.abort();
        }
        let shared = Arc::clone(&self.shared);
        let running_node = Arc::clone(node);
        let changes = self.changes.clone();
        self.migrate_task = Some(tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            let mut onchange = running_node.onchange();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let still_current = lock(&shared.node)
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, &running_node));
                if !still_current || running_node.closing() {
                    return;
                }
                let marked = match running_node
                    .migrate_local_library(MigrateOptions {
                        legacy_dirs: auto_dirs.clone(),
                        cleanup_ghosts: true,
                        force: false,
                    })
                    .await
                {
                    Ok(res) => {
                        if res.migrated > 0 || !res.cleaned_sources.is_empty() {
                            let _ = changes.send(());
                        }
                        res.dirs
                            .into_iter()
                            .filter(|dir| dir.marked)
                            .map(|dir| dir.dir)
                            .collect()
                    }
                    Err(error) => {
                        crate::relay::log(
                            "library-migration failed",
                            json!({ "error": error, "legacyDirs": auto_dirs }),
                        );
                        Vec::new()
                    }
                };
                let primary = running_node.status().await.channel;
                if !auto_migrate_pending(&primary, &auto_dirs, &marked) {
                    return;
                }
                let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
                    return;
                };
                match tokio::time::timeout(rem, onchange.changed()).await {
                    Ok(Ok(())) => {}
                    _ => return,
                }
            }
        }));
    }

    /// Distinct legacy stores eligible for automatic post-start migration (`worklet/worker.js`
    /// plus a distinct guest receiver store only when a QR link handed off into this channel).
    fn start_auto_migrate_dirs(
        &self,
        storage: &str,
        has_tracker: bool,
        matched_guest_handoff_dir: Option<&str>,
    ) -> Vec<String> {
        let mut dirs = Vec::new();
        let mut push_dir = |candidate: String| {
            if !candidate.is_empty()
                && candidate != storage
                && !dirs.contains(&candidate)
                && legacy_path_may_exist(&std::path::Path::new(&candidate).join("corestore"))
            {
                dirs.push(candidate);
            }
        };
        if has_tracker
            && let (Some(trackers_dir), Some(default_folder)) = (
                self.last_trackers_dir.as_deref(),
                self.last_default_folder
                    .as_deref()
                    .filter(|folder| *folder != "."),
            )
        {
            push_dir(app_settings::join(trackers_dir, default_folder));
        }
        if let Some(recv) = matched_guest_handoff_dir {
            push_dir(recv.to_owned());
        }
        dirs
    }

    /// `normalizeSettings`: the settings form as `settings.json` stores it.
    pub fn normalize_settings(
        &self,
        request: NormalizeSettingsRequest,
    ) -> impl Future<Output = Result<AppSettings, String>> + Send + 'static {
        let node = self.node();
        let last = match &node {
            Some(_) => None,
            None => self
                .last_settings
                .as_ref()
                .map(|settings| serde_json::to_value(settings).unwrap_or(Value::Null)),
        };
        async move {
            let previous = match node {
                Some(node) => Some(json!({"sources": Box::pin(node.list_sources()).await})),
                None => last,
            };
            app_settings::normalize_app_settings(
                &request.settings,
                request
                    .require_channel
                    .as_ref()
                    .is_some_and(app_settings::js_truthy),
                previous.as_ref(),
            )
            .map_err(|error| error.to_string())
        }
    }

    /// `status`: the node's status, the LAN note and the loopback API's URL.
    pub fn status(&self) -> impl Future<Output = Result<Report, String>> + Send + 'static {
        let node = self.node();
        let lan = self.lan_note.clone();
        let api_url = self.api_url.clone();
        let storage_dir = self.current_storage_dir.clone();
        async move {
            let (discovered_sources, status) = match node {
                Some(node) => (
                    Box::pin(node.discovered_sources())
                        .await
                        .map_err(|error| error.to_string())?,
                    Box::pin(node.status()).await,
                ),
                None => (Vec::new(), idle_status()),
            };
            Ok(Report {
                status,
                lan,
                api_url,
                storage_dir,
                discovered_sources,
            })
        }
    }

    /// `search`: every entry for `id`, or the catalog the query filters.
    pub fn search(
        &self,
        request: SearchRequest,
    ) -> impl Future<Output = Result<Vec<SearchEntry>, String>> + Send + 'static {
        let node = self.current();
        let api_url = self.api_url.clone();
        async move {
            let node = node?;
            let options = crate::node::api::SearchOptions {
                source: Some(request.source),
                query: Some(request.query),
                limit: Some(request.limit.unwrap_or_else(|| Number::from(0))),
                offset: Some(request.offset.unwrap_or_else(|| Number::from(0))),
            };
            let entries = Box::pin(node.search(request.id.as_deref(), options))
                .await
                .map_err(|error| error.to_string())?;
            entries
                .into_iter()
                .map(|entry| with_download(entry, api_url.as_deref()))
                .collect()
        }
    }

    /// `searchGlobal`: rows carry `magnetUrl`; play one with `openUri`. The same query again
    /// within 10 s returns the answers that arrived since; after that it asks the relays again.
    pub fn search_global(
        &self,
        request: SearchGlobalRequest,
    ) -> impl Future<Output = Result<Vec<Value>, String>> + Send + 'static {
        let node = self.current();
        async move {
            let node = node?;
            let limit = crate::search::request_limit(request.limit.as_ref());
            let mode = if request.cached == Some(Value::Bool(true)) {
                crate::search::SearchMode::Cached
            } else {
                crate::search::SearchMode::Foreground
            };
            Box::pin(node.search_global_with_mode(
                request.query.as_deref().unwrap_or(""),
                request.id.as_ref().filter(|id| !id.is_null()),
                limit,
                mode,
            ))
            .await
        }
    }

    /// `focusSource`.
    pub fn focus_source(
        &self,
        request: KeyRequest,
    ) -> impl Future<Output = Result<OkResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            let ok = Box::pin(node?.focus_source(&request.key))
                .await
                .map_err(|error| error.to_string())?;
            Ok(OkResult { ok })
        }
    }

    /// `setPlayerActive`: stop fetching blocks ahead while a film plays here.
    pub fn set_player_active(
        &self,
        request: ActiveRequest,
    ) -> impl Future<Output = Result<OkResult, String>> + Send + 'static {
        let node = self.current();
        let active = request.active.as_ref().is_some_and(app_settings::js_truthy);
        async move { Ok(Box::pin(node?.set_player_active(active)).await) }
    }

    /// `warm`.
    pub fn warm(
        &self,
        request: KeyRequest,
    ) -> impl Future<Output = Result<OkResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            let node = node?;
            let entry = Box::pin(node.find_entry(&request.key))
                .await
                .map_err(|error| error.to_string())?;
            if let Some(entry) = &entry {
                Box::pin(node.warm(entry))
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(OkResult {
                ok: entry.is_some(),
            })
        }
    }

    /// `addSource`.
    pub fn add_source(
        &self,
        spec: SourceSpec,
    ) -> impl Future<Output = Result<AddSourceReply, String>> + Send + 'static {
        let node = self.current();
        async move {
            let node = node?;
            let source = Box::pin(node.add_source(spec, true))
                .await
                .map_err(|error| error.to_string())?;
            Ok(AddSourceReply {
                source,
                sources: Box::pin(node.list_sources()).await,
                discovered: Box::pin(node.discovered_sources())
                    .await
                    .map_err(|error| error.to_string())?,
            })
        }
    }

    /// `removeSource`.
    pub fn remove_source(
        &self,
        request: KeyRequest,
    ) -> impl Future<Output = Result<RemoveSourceReply, String>> + Send + 'static {
        let node = self.current();
        async move {
            let node = node?;
            let removed = Box::pin(node.remove_source(&request.key))
                .await
                .map_err(|error| error.to_string())?;
            Ok(RemoveSourceReply {
                removed: removed.removed,
                sources: Box::pin(node.list_sources()).await,
                discovered: Box::pin(node.discovered_sources())
                    .await
                    .map_err(|error| error.to_string())?,
            })
        }
    }

    /// `remove`: the library's Delete (`removeEntries`) for one key, so the copy this device
    /// staged or mirrored for the item goes with its announces. A device with no grant waits for
    /// one with no limit (app #871).
    pub fn remove_entry(
        &self,
        request: KeyRequest,
    ) -> impl Future<Output = Result<RemoveReply, String>> + Send + 'static {
        let node = self.current();
        let api = lock(&self.shared.api).clone();
        let outbox = self.outbox();
        async move {
            let node = node?;
            let body = json!({ "key": request.key });
            // Boxed: both removal futures are large, and inline they would grow the write's task.
            let through_api = match api {
                Some(api) => Box::pin(api.remove_entries(Arc::clone(&node), body.clone())).await,
                None => None,
            };
            let res = match through_api {
                Some(res) => res?,
                None => Box::pin(crate::http::remove_entries(&*node, None, &body))
                    .await
                    .map_err(|error| error.to_string())?,
            };
            if res["removed"].as_array().is_none_or(Vec::is_empty) {
                let reason = res["notRemoved"][0]["reason"]
                    .as_str()
                    .filter(|reason| !reason.is_empty())
                    .unwrap_or("Remove failed");
                return Err(reason.to_owned());
            }
            // `removeEntries` calls `notify` once an entry went.
            outbox.update();
            Ok(RemoveReply {
                removed: true,
                key: Some(request.key).filter(|key| !key.is_empty()),
            })
        }
    }

    /// `identity`. The 12-word recovery phrase is never revealed here.
    pub fn identity(
        &self,
        _request: IdentityRequest,
    ) -> impl Future<Output = Result<Identity, String>> + Send + 'static {
        let node = self.current();
        async move {
            Box::pin(node?.identity(false))
                .await
                .map_err(|error| error.to_string())
        }
    }

    /// `ensureVault`: an identity with no vault on disk (a guest) gets one.
    pub fn ensure_vault(
        &self,
    ) -> impl Future<Output = Result<EnsuredVault, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.ensure_vault()).await.map_err(String::from)?;
            outbox.update();
            Ok(res)
        }
    }

    /// `vaultStatus`.
    pub fn vault_status(
        &self,
    ) -> impl Future<Output = Result<VaultStatus, String>> + Send + 'static {
        let node = self.current();
        async move { Ok(Box::pin(node?.vault_status()).await) }
    }

    /// `vaultSetup`.
    pub fn vault_setup(
        &self,
        params: Value,
    ) -> impl Future<Output = Result<VaultSetupResult, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.setup_vault(params)).await?;
            outbox.send(AppEvent::Vault {
                vault: res.status.clone(),
            });
            outbox.update();
            Ok(res)
        }
    }

    /// `vaultUnlock`.
    pub fn vault_unlock(
        &self,
        params: Value,
    ) -> impl Future<Output = Result<VaultUnlockResult, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.unlock_vault(params)).await?;
            outbox.send(AppEvent::Vault {
                vault: res.status.clone(),
            });
            outbox.update();
            Ok(res)
        }
    }

    /// `vaultLock`.
    pub fn vault_lock(&self) -> impl Future<Output = Result<VaultStatus, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let vault = Box::pin(node?.lock_vault()).await;
            outbox.send(AppEvent::Vault {
                vault: vault.clone(),
            });
            outbox.update();
            Ok(vault)
        }
    }

    /// `vaultAddSlot`.
    pub fn vault_add_slot(
        &self,
        params: Value,
    ) -> impl Future<Output = Result<PublicVaultSlot, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let node = node?;
            let slot = Box::pin(node.add_vault_slot(params)).await?;
            let vault = Box::pin(node.vault_status()).await;
            outbox.send(AppEvent::Vault { vault });
            outbox.update();
            Ok(slot)
        }
    }

    /// `vaultRemoveSlot`.
    pub fn vault_remove_slot(
        &self,
        request: VaultRemoveSlotRequest,
    ) -> impl Future<Output = Result<VaultRemoveSlotResult, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        let force = request.force.as_ref().is_some_and(app_settings::js_truthy);
        async move {
            let node = node?;
            let res = Box::pin(node.remove_vault_slot(&request.id, force)).await?;
            let vault = Box::pin(node.vault_status()).await;
            outbox.send(AppEvent::Vault { vault });
            outbox.update();
            Ok(res)
        }
    }

    /// `vaultSealPending`.
    pub fn vault_seal_pending(
        &self,
        request: VaultSealPendingRequest,
    ) -> impl Future<Output = Result<VaultSealPendingResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            let owner = request.owner.as_deref().unwrap_or_default();
            Box::pin(node?.seal_pending_for(request.record, owner)).await
        }
    }

    /// `accountSyncStatus`.
    pub fn account_sync_status(
        &self,
    ) -> impl Future<Output = Result<AccountSyncStatus, String>> + Send + 'static {
        let node = self.current();
        async move { Ok(Box::pin(node?.account_sync_status()).await) }
    }

    /// `accountState`.
    pub fn account_state(
        &self,
    ) -> impl Future<Output = Result<AccountState, String>> + Send + 'static {
        let node = self.current();
        async move { Box::pin(node?.account_state()).await }
    }

    /// `accountPut`.
    pub fn account_put(
        &self,
        request: AccountPutRequest,
    ) -> impl Future<Output = Result<AccountPutResult, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.account_put(&request.key, request.value)).await?;
            outbox.send(AppEvent::Account);
            Ok(res)
        }
    }

    /// `accountDelete`.
    pub fn account_delete(
        &self,
        request: AccountDeleteRequest,
    ) -> impl Future<Output = Result<AccountDeleteResult, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let owner = request.owner.as_deref().unwrap_or_default();
            let res = Box::pin(node?.account_delete(&request.key, owner)).await?;
            outbox.send(AppEvent::Account);
            Ok(res)
        }
    }

    /// `pairStart`.
    pub fn pair_start(
        &self,
        request: PairStartOptions,
    ) -> impl Future<Output = Result<PairStatus, String>> + Send + 'static {
        let node = self.current();
        async move {
            Box::pin(node?.pair_start(request))
                .await
                .map_err(String::from)
        }
    }

    /// `pairCancel`.
    pub fn pair_cancel(
        &self,
        request: PairCancelRequest,
    ) -> impl Future<Output = Result<PairStatus, String>> + Send + 'static {
        let node = self.current();
        async move {
            let reason = request.reason.as_deref().unwrap_or("cancelled");
            Ok(Box::pin(node?.pair_cancel(reason)).await)
        }
    }

    /// `pairStatus`.
    pub fn pair_status(&self) -> impl Future<Output = Result<PairStatus, String>> + Send + 'static {
        let node = self.current();
        async move { Ok(Box::pin(node?.pair_status()).await) }
    }

    /// `pairApprove`.
    pub fn pair_approve(
        &self,
        request: PairRequestIdRequest,
    ) -> impl Future<Output = Result<PairApproveResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            Box::pin(node?.pair_approve(&request.request_id))
                .await
                .map_err(String::from)
        }
    }

    /// `pairDeny`.
    pub fn pair_deny(
        &self,
        request: PairRequestIdRequest,
    ) -> impl Future<Output = Result<PairDenyResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            let reason = request.reason.as_deref().unwrap_or("denied");
            Box::pin(node?.pair_deny(&request.request_id, reason))
                .await
                .map_err(String::from)
        }
    }

    /// `pairJoin`: it looks for the inviter for up to `timeoutMs`, and then claims the device.
    pub fn pair_join(
        &self,
        request: PairJoinOptions,
    ) -> impl Future<Output = Result<PairJoinResult, String>> + Send + 'static {
        let node = self.current();
        async move { Box::pin(node?.pair_join(request)).await }
    }

    /// `pairAccept`: the phone read the TV's candidate QR.
    pub fn pair_accept(
        &self,
        request: PairAcceptOptions,
    ) -> impl Future<Output = Result<PairAcceptResult, String>> + Send + 'static {
        let node = self.current();
        async move {
            Box::pin(node?.pair_accept(request))
                .await
                .map_err(String::from)
        }
    }

    /// `migrateLocalLibrary`, with `defaultLegacyDirs(lastTrackersDir, lastDefaultFolder, legacyDirs)`.
    /// Each copied entry is a channel write that waits for a grant with no limit on a device that
    /// has none (app #871).
    pub fn migrate_local_library(
        &self,
        request: MigrateLocalLibraryRequest,
    ) -> impl Future<Output = Result<MigrateResult, String>> + Send + 'static {
        let node = self.current();
        let mut legacy_dirs = request.legacy_dirs;
        if let Some(trackers_dir) = self.last_trackers_dir.as_deref() {
            if let Some(folder) = self
                .last_default_folder
                .as_deref()
                .filter(|folder| *folder != ".")
            {
                legacy_dirs.push(app_settings::join(trackers_dir, folder));
            }
            for folder in ["default", "channels-v2", "linked"] {
                legacy_dirs.push(app_settings::join(trackers_dir, folder));
            }
        }
        let handoff = lock(&self.shared.pending_guest_handoff).clone();
        let cleanup_ghosts = app_settings::js_truthy(&request.cleanup_ghosts);
        let force = app_settings::js_truthy(&request.force);
        let outbox = self.outbox();
        async move {
            let node = node?;
            if let Some(handoff) = handoff {
                let channel = node.status().await.channel;
                if !channel.is_empty() && handoff.channel_key == channel {
                    legacy_dirs.push(handoff.source_dir);
                }
            }
            // Boxed, like each write here: the node's future is large, and inline it would grow
            // the loop's frame that starts the write.
            let res = Box::pin(node.migrate_local_library(MigrateOptions {
                legacy_dirs,
                cleanup_ghosts,
                force,
            }))
            .await?;
            if res.migrated > 0 || !res.cleaned_sources.is_empty() {
                outbox.update();
            }
            Ok(res)
        }
    }

    /// `generateRecoveryPhrase`: generates a show-once 12/24-word recovery phrase without storing it.
    pub fn generate_recovery_phrase(
        &self,
        request: GenerateRecoveryPhraseRequest,
    ) -> Result<RecoveryPhrase, String> {
        if let Some(dir) = request.storage_dir.as_deref().filter(|d| !d.is_empty())
            && !request.replace_account
        {
            crate::identity::assert_room_for_new_account(std::path::Path::new(dir))
                .map_err(|error| error.to_string())?;
        }
        let (mnemonic, channel_key, account_key) =
            crate::mnemonic::generate_recovery_phrase(request.word_count.unwrap_or(12));
        Ok(RecoveryPhrase {
            mnemonic,
            channel_key,
            account_key,
        })
    }

    /// `claimDevice`: the claim of a device whose owner record no peer serves yet waits for it
    /// with no limit.
    pub fn claim_device(
        &self,
        request: ClaimDeviceRequest,
    ) -> impl Future<Output = Result<Claim, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let node = node?;
            let res = if !request.master_seed.trim().is_empty() {
                Box::pin(node.claim_with_seed(&request.master_seed, &request.alias))
                    .await
                    .map_err(|error| error.to_string())?
            } else {
                Box::pin(node.claim_with_mnemonic(&request.mnemonic, &request.alias))
                    .await
                    .map_err(|error| error.to_string())?
            };
            if !res.reopen_needed {
                // `.catch(() => {})` in `node-methods.js`.
                drop(Box::pin(node.account_claim_device(&request.alias)).await);
            }
            outbox.update();
            Ok(res)
        }
    }

    /// `revokeWriter`, in the order of the node's writer changes taken here (see
    /// [`crate::node::WriterOrder`]).
    pub fn revoke_writer(
        &self,
        request: RevokeWriterRequest,
    ) -> impl Future<Output = Result<Revoke, String>> + Send + 'static {
        let node = self.current();
        let mut turn = node.as_ref().map(|node| node.writer_turn()).ok();
        let purge = request
            .purge_entries
            .as_ref()
            .is_some_and(app_settings::js_truthy);
        let outbox = self.outbox();
        async move {
            let node = node?;
            if let Some(turn) = &mut turn {
                turn.ready().await;
            }
            let revoked = Box::pin(node.revoke_writer(&request.writer, purge)).await;
            drop(turn);
            let revoked = revoked.map_err(|error| error.to_string())?;
            outbox.update();
            Ok(revoked)
        }
    }

    /// `renameWriter`. Like [`Self::revoke_writer`], in the order of the node's writer changes.
    pub fn rename_writer(
        &self,
        request: RenameWriterRequest,
    ) -> impl Future<Output = Result<Rename, String>> + Send + 'static {
        let node = self.current();
        let mut turn = node.as_ref().map(|node| node.writer_turn()).ok();
        let outbox = self.outbox();
        async move {
            let node = node?;
            if let Some(turn) = &mut turn {
                turn.ready().await;
            }
            let renamed = Box::pin(node.rename_writer(&request.writer, &request.name)).await;
            drop(turn);
            let renamed = renamed.map_err(|error| error.to_string())?;
            outbox.update();
            Ok(renamed)
        }
    }

    /// `rotateEpoch`: on a device with no grant its channel write waits for one with no limit
    /// (app #871).
    pub fn rotate_epoch(&self) -> impl Future<Output = Result<Epoch, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let epoch = Box::pin(node?.rotate_epoch())
                .await
                .map_err(|error| error.to_string())?;
            outbox.update();
            Ok(epoch)
        }
    }

    /// `clearCache`: one entry's cache, or every entry's when no key is given.
    pub fn clear_cache(
        &self,
        request: ClearCacheRequest,
    ) -> impl Future<Output = Result<CacheCleared, String>> + Send + 'static {
        let node = self.current();
        let api = lock(&self.shared.api).clone();
        let outbox = self.outbox();
        async move {
            let mut cleared = Box::pin(node?.clear_cache(request.key.as_deref(), None))
                .await
                .map_err(|error| error.to_string())?;
            if request.key.is_none()
                && let Some(api) = api
            {
                let extra = Box::pin(api.clear_aux_cache()).await;
                cleared.reclaimed_bytes = cleared.reclaimed_bytes.saturating_add(extra);
            }
            outbox.update();
            Ok(cleared)
        }
    }

    /// `pin`: pins or unpins one entry in Tier 1 ("Saved on device").
    pub fn pin(
        &self,
        request: PinRequest,
    ) -> impl Future<Output = Result<PinResult, String>> + Send + 'static {
        let node = self.current();
        let on = request.on.as_ref().is_none_or(app_settings::js_truthy);
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.pin(&request.key, on))
                .await
                .map_err(|error| error.message)?;
            outbox.update();
            Ok(res)
        }
    }

    /// `pins`: lists all pinned entries with local progress.
    pub fn pins(&self) -> impl Future<Output = Result<Vec<PinEntry>, String>> + Send + 'static {
        let node = self.current();
        async move { Ok(Box::pin(node?.pins()).await) }
    }

    /// `storageBreakdown`: read-only inspection of Corestore, core buckets, and app storage folders.
    pub fn storage_breakdown(
        &self,
    ) -> impl Future<Output = Result<Value, String>> + Send + 'static {
        let node = self.current();
        let opts = StorageBreakdownOptions {
            trackers_dir: self.last_trackers_dir.clone(),
            cast_dir: self.cast_storage.clone(),
        };
        async move { Ok(Box::pin(node?.storage_breakdown(opts)).await) }
    }

    /// `reclaimLegacyStorage`: copies owned media from legacy folders and deletes finished folders.
    pub fn reclaim_legacy_storage(
        &self,
        request: ReclaimLegacyStorageRequest,
    ) -> impl Future<Output = Result<ReclaimLegacyStorageResult, String>> + Send + 'static {
        let node = self.current();
        let protect_dirs = self.cast_storage.clone().into_iter().collect::<Vec<_>>();
        let api = lock(&self.shared.api).clone();
        let outbox = self.outbox();
        async move {
            let res = Box::pin(node?.reclaim_legacy_storage(
                request.legacy_dirs,
                protect_dirs,
                Some(Arc::new(move |dir| {
                    api.as_ref()
                        .is_some_and(|api| api.import_legacy_follows(dir))
                })),
            ))
            .await?;
            if res.migrated > 0 || res.removed > 0 {
                outbox.update();
            }
            Ok(res)
        }
    }

    /// `stagedCopies`: inspects or deletes verified duplicate files in `<storage>/staging`.
    pub fn staged_copies(
        &self,
        request: StagedCopiesRequest,
    ) -> impl Future<Output = Result<Option<StagedCopiesResult>, String>> + Send + 'static {
        let drop = request
            .drop
            .as_ref()
            .is_some_and(|v| v.as_bool() == Some(true));
        let api = lock(&self.shared.api).clone();
        async move {
            match api {
                Some(api) => Box::pin(api.staged_copies(drop)).await,
                None => Ok(None),
            }
        }
    }

    /// `setCacheMax`: the playback cache ceiling, applied without reopening the node.
    pub fn set_cache_max(
        &self,
        request: SetCacheMaxRequest,
    ) -> impl Future<Output = Result<CacheMax, String>> + Send + 'static {
        let node = self.current();
        let outbox = self.outbox();
        async move {
            let cache_max_bytes =
                Box::pin(node?.set_cache_max_bytes(request.max_bytes.unwrap_or(0.0))).await;
            outbox.update();
            Ok(CacheMax { cache_max_bytes })
        }
    }

    /// The cast controller a cast call uses, made in the loop: it is the app's own, and a sender's
    /// call first turns LAN discovery on (`castOnLan`). The call itself then runs beside the loop.
    pub(crate) async fn cast_for(&mut self, on_lan: bool) -> Result<Arc<dyn Cast>, String> {
        if on_lan {
            self.cast_on_lan().await
        } else {
            self.ensure_cast().await
        }
    }

    /// `castOnLan`: a sender reaches a TV on the LAN first, so pairing, casting and attaching turn
    /// LAN discovery on.
    async fn cast_on_lan(&mut self) -> Result<Arc<dyn Cast>, String> {
        let cast = self.ensure_cast().await?;
        let needs_lan = match self.node() {
            Some(node) => !node.private_routing() && !self.lan_wanted,
            None => false,
        };
        if needs_lan {
            self.lan_wanted = true;
            self.move_lan().await;
        } else {
            let host = self.current_device_ip().await;
            cast.set_lan_host(host).await;
        }
        Ok(cast)
    }

    /// `receiverStart`: this device becomes the TV a sender pairs with.
    pub async fn receiver_start(&mut self, request: ReceiverStartRequest) -> Result<Value, String> {
        let next_peer = request
            .peer_storage
            .clone()
            .or_else(|| self.cast_peer_storage.clone());
        let moved_peer = next_peer.is_some() && next_peer != self.cast_peer_storage;
        let retire = match self.cast() {
            Some(cast) => {
                moved_peer
                    && self.node_owner() == Some(Owner::Receiver)
                    && cast
                        .status()
                        .get("receiverMode")
                        .and_then(|mode| mode.get("state"))
                        .and_then(|state| state.get("status"))
                        .and_then(Value::as_str)
                        == Some("idle")
            }
            None => false,
        };
        if retire {
            self.close_worker().await;
        }
        if let Some(next) = next_peer {
            self.remember_legacy_external_dir(Some(&next));
            self.cast_peer_storage = Some(next);
        }
        let cast = self.ensure_cast().await?;
        self.open_receiver_node(Some(&request)).await?;
        let events = self.events.clone();
        let options = ReceiverStart {
            name: request.name.unwrap_or_else(|| "PearTube TV".to_owned()),
            open_auth: request
                .open_auth
                .as_ref()
                .is_some_and(app_settings::js_truthy),
            peer_storage: self.cast_peer_storage.clone(),
        };
        let mut info = cast
            .start_local_receiver(
                options,
                Arc::new(move |command| {
                    if let Ok(command) = serde_json::from_value(command) {
                        let _ = events.send(AppEvent::ReceiverCommand { command });
                    }
                }),
            )
            .await?;
        if let Some(obj) = info.as_object_mut() {
            obj.insert("apiUrl".to_owned(), json!(self.api_url));
        }
        Ok(info)
    }

    /// `openUri`: a channel, access or watch link. A receiver link pairs a TV instead, with the
    /// app's cast controller ([`pair_receiver_link`]).
    pub fn open_uri(
        &self,
        request: OpenUriRequest,
    ) -> impl Future<Output = Result<OpenUriReply, String>> + Send + 'static {
        let node = self.node();
        let api_url = self.api_url.clone();
        async move {
            let parsed = protocol::parse_uri(&request.uri).map_err(|error| error.to_string())?;
            let Some(node) = node else {
                let ParsedUri::Source { key, kind, alias } = parsed else {
                    return Err("Not started".to_owned());
                };
                return Ok(OpenUriReply::Source {
                    source: OpenedSource::Brief(FollowedSource {
                        key,
                        kind: kind.to_owned(),
                        alias,
                    }),
                });
            };
            let opened = Box::pin(node.open_uri(&request.uri, false))
                .await
                .map_err(|error| error.to_string())?;
            Ok(match opened {
                OpenUri::Source { source } => OpenUriReply::Source {
                    source: OpenedSource::Full(source),
                },
                OpenUri::Access {
                    channel,
                    epoch,
                    source,
                } => OpenUriReply::Access {
                    channel,
                    epoch,
                    source,
                },
                OpenUri::Meta { source } => OpenUriReply::Meta { source },
                OpenUri::Watch { entry } => OpenUriReply::Watch {
                    entry: Box::new(with_download(entry, api_url.as_deref())?),
                },
            })
        }
    }
}

/// `castStatus`.
pub async fn cast_status(cast: Arc<dyn Cast>) -> Result<CastStatus, String> {
    serde_json::from_value(cast.status()).map_err(|error| error.to_string())
}

/// `castPair`.
pub async fn cast_pair(cast: Arc<dyn Cast>, params: Value) -> Result<CastPairReply, String> {
    let receiver = cast.pair_receiver(&params).await?;
    let paired_id = receiver
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .unwrap_or("")
        .to_owned();
    let status = serde_json::from_value(cast.status()).map_err(|error| error.to_string())?;
    Ok(CastPairReply { status, paired_id })
}

/// `castRemove`.
pub async fn cast_remove(
    cast: Arc<dyn Cast>,
    request: CastRemoveRequest,
) -> Result<CastStatus, String> {
    cast.remove_receiver(&request.id);
    serde_json::from_value(cast.status()).map_err(|error| error.to_string())
}

/// `castPlay`.
pub async fn cast_play(cast: Arc<dyn Cast>, params: Value) -> Result<Value, String> {
    cast.cast_play(&params).await
}

/// `castAttach`.
pub async fn cast_attach(cast: Arc<dyn Cast>, params: Value) -> Result<Value, String> {
    cast.cast_attach(&params).await
}

/// `castControl`.
pub async fn cast_control(cast: Arc<dyn Cast>, params: Value) -> Result<Value, String> {
    cast.cast_control(&params).await
}

/// `castStop`.
pub async fn cast_stop(cast: Arc<dyn Cast>, params: Value) -> Result<Value, String> {
    cast.cast_stop(&params).await
}

/// `receiverReportState`: the TV's playback state, or the whole request when it has none.
pub async fn receiver_report_state(cast: Arc<dyn Cast>, params: Value) -> Result<Value, String> {
    let patch = match params
        .get("state")
        .filter(|state| app_settings::js_truthy(state))
        .cloned()
    {
        Some(state) => state,
        None => params,
    };
    Ok(cast
        .report_local_receiver_state(&patch)
        .await
        .unwrap_or(Value::Null))
}

/// `openUri` for a receiver link: the sender pairs the TV it names.
pub async fn pair_receiver_link(
    cast: Arc<dyn Cast>,
    request: OpenUriRequest,
) -> Result<OpenUriReply, String> {
    let receiver = cast
        .pair_receiver(&json!({"uri": protocol::js_trim(&request.uri)}))
        .await?;
    Ok(OpenUriReply::Receiver { receiver })
}

/// `api.syncExternalStorage`, with its error kept for [`App::last_external_migration_error`].
async fn sync_external_storage<N: Node, A: ApiServer<N>>(
    shared: &Shared<N, A>,
    api: &A,
    config_storage: Option<std::path::PathBuf>,
    legacy_dirs: Vec<std::path::PathBuf>,
) -> Result<bool, String> {
    let synced = api.sync_external_storage(config_storage, legacy_dirs).await;
    if let Err(error) = &synced {
        eprintln!("external store legacy recovery failed: {error}");
    }
    *lock(&shared.external_migration_error) = synced.as_ref().err().cloned();
    synced
}

fn options_clone<N: Node>(options: &CastOptions<N>) -> CastOptions<N> {
    CastOptions {
        storage: options.storage.clone(),
        node: options.node.clone(),
        get_lan_host: options.get_lan_host.clone(),
        on_change: options.on_change.clone(),
    }
}

fn send_cast_event(events: &UnboundedSender<AppEvent>, cast: &Option<Arc<dyn Cast>>) {
    if let Some(cast) = cast
        && let Ok(cast) = serde_json::from_value(cast.status())
    {
        let _ = events.send(AppEvent::Cast { cast });
    }
}

/// `idleStatus()`: the empty node the app shows before (or without) a start.
pub(crate) fn idle_status() -> Status {
    let zero = || Number::from(0);
    let route = || Route {
        peers: 0,
        rx_bytes: 0,
        tx_bytes: 0,
        down_bps: zero(),
        up_bps: zero(),
    };
    Status {
        settings_account: String::new(),
        account_channel: String::new(),
        guest: false,
        tracker: String::new(),
        channel: String::new(),
        writer: String::new(),
        writable: false,
        channel_problem: String::new(),
        blobs: String::new(),
        blob_bytes: 0,
        cached_bytes: 0,
        pinned_bytes: None,
        cache_max_bytes: 0,
        peers: 0,
        lan_peers: 0,
        down_bps: zero(),
        up_bps: zero(),
        rx_bytes: 0,
        tx_bytes: 0,
        routes: Routes {
            private: route(),
            public: route(),
            lan: route(),
        },
        inflight_blocks: 0,
        rtt: zero(),
        retransmits: 0,
        sources: Vec::new(),
        reciprocity: Reciprocity {
            tier: "leecher".to_owned(),
            seeded_bytes: 0,
            contributing_peers: 0,
            ratio: zero(),
            inflight_max: 0,
        },
    }
}

/// `followedSources()`: what settings.json saves, the node's own channel excluded.
pub(crate) fn followed_sources(list: &[Source]) -> Vec<FollowedSource> {
    list.iter()
        .filter(|source| !source.writable && (!source.primary || !source.alias.is_empty()))
        .map(|source| FollowedSource {
            key: source.key.clone(),
            kind: source.kind.clone(),
            alias: source.alias.clone(),
        })
        .collect()
}

/// `ipv4s()`: the interfaces line of the LAN note.
fn ipv4s(interfaces: &[(String, std::net::IpAddr, bool)]) -> String {
    interfaces
        .iter()
        .filter(|(_, address, internal)| address.is_ipv4() && !internal)
        .map(|(name, address, _)| format!("{name} {address}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `withDownload()`: the loopback URL that saves a film with the right extension.
fn with_download(
    entry: crate::node::api::Entry,
    api_url: Option<&str>,
) -> Result<SearchEntry, String> {
    let download_url = match api_url {
        Some(api_url) if !entry.stream_url.is_empty() => {
            let url = url::Url::parse(&entry.stream_url).map_err(|_| "Invalid URL".to_owned())?;
            let query = match url.query() {
                Some(query) => format!("?{query}"),
                None => String::new(),
            };
            Some(format!(
                "{api_url}/v1/blob{query}&download={}",
                encode_uri_component(&entry.title)
            ))
        }
        _ => None,
    };
    Ok(SearchEntry {
        entry,
        download_url,
    })
}

/// `encodeURIComponent()`: the unreserved set plus the characters it leaves alone.
fn encode_uri_component(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Clocks the app itself: the process clock and a tokio sleep.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as u64)
            .unwrap_or(0)
    }

    fn wait_until(&self, deadline_ms: u64) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let wait = deadline_ms.saturating_sub(self.now_ms());
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
        })
    }
}

// --------------------------------------------------------------------------------------------
// In-process host

/// The app over the native adapters: the same stack `worker.js` runs on this machine.
pub type NativeApp = App<
    crate::node::core::CoreNode,
    crate::node::factory::Factory,
    SystemClock,
    crate::lan::Factory,
    crate::adapters::LoopbackApi,
    crate::cast::adapters::Factory,
>;

type Call = Box<
    dyn for<'a> FnOnce(&'a mut NativeApp) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Send,
>;
type Subscriber = Box<dyn Fn(&AppEvent) -> bool + Send + Sync>;

enum Command {
    Call(Call),
    /// The linger and the suspension thread's number for this suspend.
    Suspend(u64, u64),
    /// The store is already resumed; the error is its own, if it could not reopen.
    Resume(Option<String>),
    Shutdown,
}

/// A [`NativeApp`] on its own thread, called and subscribed to by typed messages.
pub struct AppHost {
    commands: UnboundedSender<Command>,
    /// The shutdown starts the node's close beside the loop, which a call may still hold.
    closer: NodeCloser<crate::node::core::CoreNode, crate::adapters::LoopbackApi>,
    suspension: Suspension,
    subscribers: Arc<Mutex<Vec<Subscriber>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
    done: Mutex<Option<std_mpsc::Receiver<()>>>,
}

impl AppHost {
    /// Starts the app with `cast_storage` already initialized, as the Mac app does at launch.
    pub fn spawn(cast_storage: Option<String>) -> Result<Self, String> {
        let (commands, mut incoming) = mpsc::unbounded_channel();
        let suspension = Suspension::spawn({
            let commands = commands.clone();
            move |step| {
                let _ = commands.send(match step {
                    Lifecycle::Suspend(linger, generation) => Command::Suspend(linger, generation),
                    Lifecycle::Resume(error) => Command::Resume(error),
                });
            }
        })
        .map_err(|error| error.to_string())?;
        let parker = suspension.parker();
        let subscribers: Arc<Mutex<Vec<Subscriber>>> = Arc::new(Mutex::new(Vec::new()));
        let (ready, started) = std_mpsc::sync_channel(1);
        let (done_tx, done_rx) = std_mpsc::sync_channel(1);
        let forwarded = subscribers.clone();
        let thread = thread::Builder::new()
            .name("peartube-app".into())
            .spawn(move || {
                let _done = SignalOnDrop::new(done_tx);
                let runtime = match crate::backend::runtime() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error.to_string()));
                        return;
                    }
                };
                runtime.block_on(async move {
                    let clock = Arc::new(SystemClock);
                    let (events, mut event_rx) = mpsc::unbounded_channel();
                    let (changes, mut change_rx) = mpsc::unbounded_channel();
                    let adapters = crate::backend::native_adapters(protocol::API_PORT);
                    let mut app = NativeApp::new(
                        adapters.factory,
                        clock.clone(),
                        adapters.lan,
                        adapters.api,
                        adapters.cast,
                        events,
                        changes,
                        parker,
                    );
                    // `spawn` returned when nobody waits for this answer: there is no host.
                    if ready.send(Ok(app.node_closer())).is_err() {
                        return;
                    }
                    let _ = app
                        .init(InitRequest {
                            cast_storage,
                            ..InitRequest::default()
                        })
                        .await;
                    loop {
                        while let Some(timer) = app.take_due() {
                            app.timer(timer).await;
                        }
                        drain(&forwarded, &mut event_rx);
                        let deadline = app.next_deadline();
                        tokio::select! {
                            command = incoming.recv() => match command {
                                None => break,
                                Some(Command::Call(call)) => call(&mut app).await,
                                Some(Command::Suspend(linger, generation)) => {
                                    app.suspend(linger, generation).await
                                }
                                Some(Command::Resume(error)) => app.resume(error).await,
                                Some(Command::Shutdown) => {
                                    app.shutdown().await;
                                    break;
                                }
                            },
                            () = clock.wait_until(deadline.unwrap_or(u64::MAX)), if deadline.is_some() => {},
                            Some(()) = change_rx.recv() => app.changed(),
                            Some(event) = event_rx.recv() => broadcast(&forwarded, &event),
                        }
                        drain(&forwarded, &mut event_rx);
                    }
                });
            })
            .map_err(|error| error.to_string())?;
        let closer = started
            .recv()
            .map_err(|error| error.to_string())?
            .map_err(|error: String| error)?;
        Ok(Self {
            commands,
            closer,
            suspension,
            subscribers,
            thread: Mutex::new(Some(thread)),
            done: Mutex::new(Some(done_rx)),
        })
    }

    /// Runs one method on the app's thread and answers with its typed reply.
    pub async fn call<T: Send + 'static>(
        &self,
        task: impl for<'a> FnOnce(
            &'a mut NativeApp,
        )
            -> Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>
        + Send
        + 'static,
    ) -> Result<T, String> {
        let (reply, answered) = tokio::sync::oneshot::channel();
        let call: Call = Box::new(move |app| {
            Box::pin(async move {
                let _ = reply.send(task(app).await);
            })
        });
        self.commands
            .send(Command::Call(call))
            .map_err(|_| "the app is shut down".to_owned())?;
        answered.await.map_err(|_| "the app stopped".to_owned())?
    }

    /// Every event, as the host's own type: `map` may answer with several values (or none).
    pub fn subscribe<T: Send + 'static>(
        &self,
        map: impl Fn(&AppEvent) -> Vec<T> + Send + Sync + 'static,
    ) -> futures_channel::mpsc::UnboundedReceiver<T> {
        let (events, received) = futures_channel::mpsc::unbounded();
        lock(&self.subscribers).push(Box::new(move |event| {
            map(event)
                .into_iter()
                .all(|value| events.unbounded_send(value).is_ok())
        }));
        received
    }

    pub fn suspend(&self, linger_ms: u64) {
        self.suspension.suspend(linger_ms);
    }

    /// Returns at once: the store reopens on the suspension thread, then the loop resumes the
    /// swarm, even if the loop is blocked in a store access when the host comes back.
    pub fn resume(&self) {
        self.suspension.resume();
    }

    /// Resumes a suspended store first (as `close()` does), so a loop blocked in a store access
    /// reaches the shutdown. Bounded by [`SHUTDOWN_TIMEOUT`] so a stalled thread never hangs.
    pub fn shutdown(&self) {
        let deadline = std::time::Instant::now() + SHUTDOWN_TIMEOUT;
        self.suspension.release_with_timeout(SHUTDOWN_TIMEOUT);
        self.closer.begin();
        let _ = self.commands.send(Command::Shutdown);
        if let Some(handle) = lock(&self.thread).take() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let done = lock(&self.done).take();
            join_with_timeout(handle, done, remaining, "app");
        }
    }
}

impl Drop for AppHost {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn broadcast(subscribers: &Mutex<Vec<Subscriber>>, event: &AppEvent) {
    lock(subscribers).retain(|sink| sink(event));
}

fn drain(subscribers: &Mutex<Vec<Subscriber>>, events: &mut mpsc::UnboundedReceiver<AppEvent>) {
    while let Ok(event) = events.try_recv() {
        broadcast(subscribers, &event);
    }
}

#[cfg(test)]
mod memory_budget_tests {
    use super::receiver_memory_bytes;

    #[test]
    fn cache_budget_respects_total_and_available_memory() {
        assert_eq!(
            receiver_memory_bytes("MemTotal: 8000000 kB\nMemAvailable: 6000000 kB\n"),
            1_500_000_000
        );
        assert_eq!(
            receiver_memory_bytes("MemTotal: 2000000 kB\nMemAvailable: 1500000 kB\n"),
            512_000_000
        );
        assert_eq!(
            receiver_memory_bytes("MemTotal: 8000000 kB\nMemAvailable: 400000 kB\n"),
            204_800_000
        );
        assert_eq!(receiver_memory_bytes(""), 256 * 1024 * 1024);
        assert_eq!(
            receiver_memory_bytes("MemTotal: 8000000 kB\nMemAvailable: 0 kB\n"),
            64 * 1024 * 1024
        );
    }
}

/// app #827: `teardownMs = Math.max(1_000, grace - 1_000)` leaves the app a second inside the
/// host's grace to report a stalled close and flush the diagnostics log.
#[cfg(test)]
mod teardown_tests {
    use std::time::Duration;

    use super::{SHUTDOWN_TIMEOUT, TEARDOWN_TIMEOUT, teardown_budget};

    #[test]
    fn teardown_ends_a_second_inside_the_host_grace() {
        assert_eq!(
            teardown_budget(Duration::from_secs(5)),
            Duration::from_secs(4)
        );
        assert_eq!(
            teardown_budget(Duration::from_secs(15)),
            Duration::from_secs(14)
        );
        assert_eq!(
            teardown_budget(Duration::from_millis(1_500)),
            Duration::from_secs(1)
        );
        assert_eq!(TEARDOWN_TIMEOUT, SHUTDOWN_TIMEOUT - Duration::from_secs(1));
    }
}

/// `suspend()`/`resume()` in `src/index.js` through the host's handle, with a real node.
#[cfg(test)]
mod suspend_tests {
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::Condvar;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::node::api::{SearchOptions, StoreSuspension};
    use crate::node::core::{CoreNode, create_node};

    /// Bounds a wait that only guards against a hang: a hung call never answers.
    const LONG: Duration = Duration::from_secs(20);
    /// How long an access must stay unanswered to count as waiting for the resume. A slow runner
    /// can only make this check miss a bug, never fail one that waits.
    const BLOCKED: Duration = Duration::from_millis(300);

    type Task<T> = Box<
        dyn for<'a> FnOnce(
                &'a mut NativeApp,
            )
                -> Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>
            + Send,
    >;

    fn options(dir: &Path) -> Value {
        json!({ "storage": dir, "bootstrap": ["127.0.0.1:9"], "worklet": true })
    }

    fn announce(id: &str) -> Value {
        json!({
            "type": "announce", "id": id, "title": id, "size": 1,
            "sha256": "33".repeat(32), "blobs": "22".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
        })
    }

    /// Runs `work` on a thread of its own; the receiver answers once it returns.
    fn on_thread<T: Send + 'static>(
        work: impl FnOnce() -> T + Send + 'static,
    ) -> std_mpsc::Receiver<T> {
        let (done, finished) = std_mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(work());
        });
        finished
    }

    fn run<T: Send + 'static>(
        future: impl Future<Output = T> + Send + 'static,
    ) -> std_mpsc::Receiver<T> {
        on_thread(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(future)
        })
    }

    /// [`AppHost::call`] on a thread of its own, so a call blocked in the loop blocks only it.
    fn call<T: Send + 'static>(
        host: &Arc<AppHost>,
        task: Task<T>,
    ) -> std_mpsc::Receiver<Result<T, String>> {
        let host = host.clone();
        run(async move { host.call(task).await })
    }

    fn done<T>(finished: &std_mpsc::Receiver<T>) -> T {
        finished.recv_timeout(LONG).expect("finished in time")
    }

    fn blocked<T>(finished: &std_mpsc::Receiver<T>) -> bool {
        matches!(
            finished.recv_timeout(BLOCKED),
            Err(std_mpsc::RecvTimeoutError::Timeout)
        )
    }

    /// A node attached to the app, as `start` attaches one.
    fn open(host: &Arc<AppHost>, dir: &Path) -> Arc<CoreNode> {
        let options = options(dir);
        done(&call(
            host,
            Box::new(move |app| {
                Box::pin(async move {
                    let node = create_node(options).await.map_err(|e| e.to_string())?;
                    app.attach_node(node.clone(), Owner::App).await;
                    Ok(node)
                })
            }),
        ))
        .unwrap()
    }

    /// Waits until the loop has handled the host's last suspend (and its timer) or resume.
    fn settle(host: &Arc<AppHost>, suspended: bool) {
        if suspended {
            until(host, |app| app.is_suspended());
        } else {
            until(host, |app| !app.is_suspended());
        }
    }

    /// Waits until `check` holds in the loop.
    fn until(host: &Arc<AppHost>, check: fn(&NativeApp) -> bool) {
        let deadline = Instant::now() + LONG;
        while !done(&call(
            host,
            Box::new(move |app| Box::pin(async move { Ok(check(app)) })),
        ))
        .unwrap()
        {
            assert!(Instant::now() < deadline, "the loop never settled");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// The `fatal` events, as error strings.
    fn fatal_errors(host: &AppHost) -> futures_channel::mpsc::UnboundedReceiver<String> {
        host.subscribe(|event| match event {
            AppEvent::Fatal { error } => vec![error.clone()],
            _ => Vec::new(),
        })
    }

    fn next_fatal(errors: &mut futures_channel::mpsc::UnboundedReceiver<String>) -> String {
        let deadline = Instant::now() + LONG;
        loop {
            if let Ok(error) = errors.try_recv() {
                return error;
            }
            assert!(Instant::now() < deadline, "no fatal event");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// An append started from a task on the app's runtime.
    fn append(
        host: &Arc<AppHost>,
        node: &Arc<CoreNode>,
        id: &str,
    ) -> std_mpsc::Receiver<Result<(), String>> {
        let (sent, appended) = std_mpsc::channel();
        let node = node.clone();
        let op = announce(id);
        done(&call(
            host,
            Box::new(move |_app| {
                Box::pin(async move {
                    tokio::spawn(async move {
                        let _ = sent.send(node.append(op).await.map_err(|e| e.to_string()));
                    });
                    Ok(())
                })
            }),
        ))
        .unwrap();
        appended
    }

    /// A call that reads the store inside the loop.
    fn read_in_loop(host: &Arc<AppHost>) -> std_mpsc::Receiver<Result<usize, String>> {
        call(
            host,
            Box::new(|app| {
                Box::pin(async move {
                    let node = app.node().ok_or("no node")?;
                    let cores = node.store().store().cores().map_err(|e| e.to_string())?;
                    Ok(cores.len())
                })
            }),
        )
    }

    fn titles_after_reopen(dir: &Path) -> Vec<String> {
        let dir = PathBuf::from(dir);
        done(&run(async move {
            let node = create_node(options(&dir)).await.unwrap();
            let entries = node.search(None, SearchOptions::default()).await.unwrap();
            node.close().await.unwrap();
            let mut titles: Vec<String> = entries.into_iter().map(|entry| entry.title).collect();
            titles.sort();
            titles
        }))
    }

    /// A write started while suspended waits; the host's resume lets it land; a suspend after
    /// the resume parks the store again.
    #[test]
    fn a_write_waits_for_the_host_resume_and_lands() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        for id in ["imdb:tt0000002", "imdb:tt0000003"] {
            host.suspend(0);
            settle(&host, true);
            let appended = append(&host, &node, id);
            assert!(
                blocked(&appended),
                "a write waits while the store is suspended"
            );
            host.resume();
            done(&appended).unwrap();
            settle(&host, false);
        }
        host.shutdown();
        assert_eq!(
            titles_after_reopen(dir.path()),
            ["imdb:tt0000001", "imdb:tt0000002", "imdb:tt0000003"]
        );
    }

    /// The loop itself blocked in a store access still lets the host's resume through.
    #[test]
    fn the_host_resume_reaches_a_loop_blocked_in_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(0);
        settle(&host, true);
        let read = read_in_loop(&host);
        assert!(blocked(&read), "the loop waits in the store");
        host.resume();
        assert!(done(&read).unwrap() > 0);
        settle(&host, false);
        host.shutdown();
    }

    /// A shutdown while the loop waits on a suspended store returns, and keeps what was written.
    #[test]
    fn shutdown_while_suspended_releases_a_blocked_loop() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(0);
        settle(&host, true);
        let read = read_in_loop(&host);
        assert!(blocked(&read), "the loop waits in the store");
        let closing = host.clone();
        done(&on_thread(move || closing.shutdown()));
        assert_eq!(titles_after_reopen(dir.path()), ["imdb:tt0000001"]);
    }

    /// A resume before the linger runs out cancels the suspend: the store stays usable.
    #[test]
    fn a_resume_before_the_linger_keeps_the_store_open() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        host.suspend(200);
        host.resume();
        // Both steps reach the loop before the call below: the suspension thread hands them on in
        // its own time.
        host.suspension.settle();
        thread::sleep(Duration::from_millis(500));
        let state = done(&call(
            &host,
            Box::new(|app| Box::pin(async move { Ok((app.is_suspended(), app.suspending)) })),
        ))
        .unwrap();
        assert_eq!(state, (false, None));
        done(&read_in_loop(&host)).unwrap();
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.shutdown();
        assert_eq!(titles_after_reopen(dir.path()), ["imdb:tt0000001"]);
    }

    /// A store that never reopens; [`Unopenable::access`] waits as a store access does while
    /// the store is parked.
    #[derive(Default)]
    struct Unopenable {
        /// (parked, closed)
        state: Mutex<(bool, bool)>,
        woke: Condvar,
    }

    impl StoreSuspension for Unopenable {
        fn suspend(&self) -> io::Result<()> {
            lock(&self.state).0 = true;
            Ok(())
        }
        fn resume(&self) -> io::Result<()> {
            Err(io::Error::other("cannot reopen"))
        }
        fn close(&self) {
            lock(&self.state).1 = true;
            self.woke.notify_all();
        }
    }

    impl Unopenable {
        fn access(&self) -> Result<(), String> {
            let mut state = lock(&self.state);
            while state.0 && !state.1 {
                state = self.woke.wait(state).unwrap_or_else(|e| e.into_inner());
            }
            if state.1 {
                return Err("closed".to_owned());
            }
            Ok(())
        }
    }

    /// A shutdown while the loop waits on a store that cannot reopen closes the store: the
    /// access fails with `closed` and the shutdown returns.
    #[test]
    fn shutdown_closes_a_store_that_cannot_reopen() {
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let store = Arc::new(Unopenable::default());
        host.suspend(0);
        settle(&host, true);
        let parked = store.clone();
        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let generation = app.suspend_generation;
                    app.parker
                        .park(generation, parked)
                        .await
                        .map_err(|e| e.to_string())
                })
            }),
        ))
        .unwrap();
        let waiting = store.clone();
        let access = call(
            &host,
            Box::new(move |_app| Box::pin(async move { waiting.access() })),
        );
        assert!(blocked(&access), "the loop waits in the store");
        let closing = host.clone();
        done(&on_thread(move || closing.shutdown()));
        assert_eq!(done(&access), Err("closed".to_owned()));
    }

    /// The timer of a suspend the host already came back from parks nothing, even when a newer
    /// suspend reached the suspension thread before that park: the loop then resumes, the store
    /// stays open, and the newer suspend's timer is still armed.
    #[test]
    fn a_park_for_a_resumed_suspend_leaves_the_store_open() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(5_000);
        until(&host, |app| app.suspending.is_some());
        // The loop is inside the first suspend's timer while the host comes back and leaves
        // again; its park reaches the suspension thread after both.
        let (entered, inside) = std_mpsc::channel::<()>();
        let (go, wait) = std_mpsc::channel::<()>();
        let stale = call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let _ = entered.send(());
                    let _ = wait.recv();
                    app.timer(Timer::Suspend).await;
                    Ok(())
                })
            }),
        );
        done(&inside);
        host.resume();
        host.suspend(5_000);
        go.send(()).unwrap();
        done(&stale).unwrap();
        until(&host, |app| {
            !app.is_suspended() && app.suspending.is_some() && app.suspend_generation == 2
        });
        assert!(done(&read_in_loop(&host)).unwrap() > 0);
        host.resume();
        host.shutdown();
    }

    /// A second suspend while suspended changes nothing: one resume reopens the store.
    #[test]
    fn a_second_suspend_while_suspended_needs_one_resume() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let mut fatal = fatal_errors(&host);
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(0);
        settle(&host, true);
        host.suspend(0);
        until(&host, |app| {
            app.suspend_generation == 2 && app.suspending.is_none()
        });
        let appended = append(&host, &node, "imdb:tt0000002");
        assert!(blocked(&appended), "the store stays suspended");
        host.resume();
        done(&appended).unwrap();
        settle(&host, false);
        assert!(fatal.try_recv().is_err(), "no fatal event");
        host.shutdown();
        assert_eq!(
            titles_after_reopen(dir.path()),
            ["imdb:tt0000001", "imdb:tt0000002"]
        );
    }

    /// `attachNode` while suspended: the new node's store is parked too, and the host's resume
    /// reopens it; the old node's store, closed meanwhile, resumes as a no-op.
    #[test]
    fn a_node_attached_while_suspended_is_parked_too() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let mut fatal = fatal_errors(&host);
        open(&host, first.path());
        host.suspend(0);
        settle(&host, true);
        let options = options(second.path());
        let node = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.close_worker().await;
                    let node = create_node(options).await.map_err(|e| e.to_string())?;
                    app.attach_node(node.clone(), Owner::App).await;
                    Ok(node)
                })
            }),
        ))
        .unwrap();
        let appended = append(&host, &node, "imdb:tt0000002");
        assert!(blocked(&appended), "the new node's store is suspended");
        host.resume();
        done(&appended).unwrap();
        settle(&host, false);
        assert!(fatal.try_recv().is_err(), "no fatal event");
        host.shutdown();
        assert_eq!(titles_after_reopen(second.path()), ["imdb:tt0000002"]);
    }

    /// A restart aborts the old node's forwarders, so the old `CoreNode` is actually dropped and
    /// its caches freed. Before the fix, the pair forwarder held `Arc<CoreNode>` forever.
    #[test]
    fn restart_drops_the_old_node_after_aborting_its_forwarders() {
        let first = tempfile::tempdir().expect("first tempdir");
        let second = tempfile::tempdir().expect("second tempdir");
        let host = Arc::new(AppHost::spawn(None).expect("spawn host"));
        let node1 = open(&host, first.path());
        let weak1 = Arc::downgrade(&node1);
        drop(node1);

        // Close the first node (aborts its forwarders), then attach a second, as `start` does.
        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.close_worker().await;
                    Ok(())
                })
            }),
        ))
        .expect("close_worker call");
        let _node2 = open(&host, second.path());

        let deadline = Instant::now() + LONG;
        while weak1.upgrade().is_some() {
            assert!(
                Instant::now() < deadline,
                "the first node leaked past its forwarders"
            );
            thread::sleep(Duration::from_millis(10));
        }
        host.shutdown();
    }

    /// `close_worker` aborts and awaits every forwarder before it returns, so the old generation is
    /// quiescent at the restart boundary: its `CoreNode` is already released, not just eventually.
    #[test]
    fn close_worker_joins_the_forwarders_before_it_returns() {
        let dir = tempfile::tempdir().expect("tempdir");
        let host = Arc::new(AppHost::spawn(None).expect("spawn host"));
        let node = open(&host, dir.path());
        let weak = Arc::downgrade(&node);
        drop(node);

        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.close_worker().await;
                    Ok(())
                })
            }),
        ))
        .expect("close_worker call");

        assert!(
            weak.upgrade().is_none(),
            "the old node must be fully released when close_worker returns"
        );
        host.shutdown();
    }

    #[test]
    fn close_waits_for_an_event_already_in_a_forwarder_poll() {
        let host = Arc::new(AppHost::spawn(None).expect("host"));
        let (entered, running) = std_mpsc::channel();
        let (release, resume) = std_mpsc::channel();
        let (sent, event) = std_mpsc::channel();
        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let events = app.events.clone();
                    app.node_tasks.push(tokio::spawn(async move {
                        // Model the synchronous section between receiving and forwarding a pair event.
                        entered.send(()).expect("enter poll");
                        resume.recv_timeout(LONG).expect("release poll");
                        events.send(AppEvent::Account).expect("forward event");
                        sent.send(()).expect("sent");
                    }));
                    Ok(())
                })
            }),
        ))
        .expect("attach");
        done(&running);
        let (starting, started) = std_mpsc::channel();
        let closed = call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    starting.send(()).expect("start close");
                    app.close_worker().await;
                    Ok(())
                })
            }),
        );
        done(&started);
        assert!(blocked(&closed), "close retired a running forwarder");
        release.send(()).expect("release");
        done(&closed).expect("close");
        event
            .try_recv()
            .expect("old event must finish before close returns");
        host.shutdown();
    }

    /// A shutdown right behind a suspend returns whether the park lands before the release or
    /// after it, and keeps what was written.
    #[test]
    fn shutdown_right_after_a_suspend_returns() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(0);
        let closing = host.clone();
        done(&on_thread(move || closing.shutdown()));
        assert_eq!(titles_after_reopen(dir.path()), ["imdb:tt0000001"]);
    }

    /// A vault unlock that reaches the loop after the host's suspend (an HRPC call racing it)
    /// is refused: the vault the suspend locked stays locked until the host resumes.
    #[test]
    fn a_vault_unlock_after_a_suspend_leaves_the_vault_locked() {
        fn unlock(host: &Arc<AppHost>) -> (Result<(), String>, bool) {
            done(&call(
                host,
                Box::new(|app| {
                    Box::pin(async move {
                        let unlocked = app
                            .vault_unlock(json!({ "passphrase": "suspend-pass" }))
                            .await
                            .map(|_| ());
                        Ok((unlocked, app.vault_status().await?.locked))
                    })
                }),
            ))
            .expect("vault calls")
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        let node_dir = dir.path().join("node").display().to_string();
        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.start(StartRequest {
                        storage_dir: Some(node_dir),
                        settings: json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] }),
                        ..StartRequest::default()
                    })
                    .await?;
                    app.vault_setup(json!({
                        "slotKind": "passphrase",
                        "slotLabel": "Test",
                        "passphrase": "suspend-pass",
                        "iterations": 10_000,
                    }))
                    .await?;
                    Ok(())
                })
            }),
        ))
        .expect("start with a vault");

        host.suspend(5_000);
        until(&host, |app| app.suspending.is_some());
        let (unlocked, locked) = unlock(&host);
        assert_eq!(unlocked, Err(crate::node::VAULT_KEYS_HELD.to_owned()));
        assert!(locked, "the vault stays locked while the app is suspended");

        host.resume();
        until(&host, |app| app.suspending.is_none() && !app.is_suspended());
        let (unlocked, locked) = unlock(&host);
        assert_eq!(unlocked, Ok(()));
        assert!(!locked, "the vault unlocks after the resume");
        host.shutdown();
    }

    /// A `start` with the vault's key while the app is in the background opens the node locked;
    /// the same key unlocks it once the app resumes.
    #[test]
    fn a_start_with_a_vault_key_after_a_suspend_leaves_the_vault_locked() {
        /// Starts on `node_dir` and answers whether the vault is locked.
        fn start(host: &Arc<AppHost>, node_dir: &str, vault_key: Option<String>) -> bool {
            let node_dir = node_dir.to_owned();
            done(&call(
                host,
                Box::new(move |app| {
                    Box::pin(async move {
                        app.start(StartRequest {
                            storage_dir: Some(node_dir),
                            settings: json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] }),
                            vault_key,
                            ..StartRequest::default()
                        })
                        .await?;
                        Ok(app.vault_status().await?.locked)
                    })
                }),
            ))
            .expect("start")
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        let node_dir = dir.path().join("node").display().to_string();
        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        start(&host, &node_dir, None);
        let key = done(&call(
            &host,
            Box::new(|app| {
                Box::pin(async move {
                    app.vault_setup(json!({
                        "slotKind": "passphrase",
                        "slotLabel": "Test",
                        "passphrase": "suspend-pass",
                        "iterations": 10_000,
                    }))
                    .await?;
                    let key = app
                        .current()?
                        .reopen_vault_key()
                        .await
                        .ok_or("an unlocked vault has a key")?;
                    app.vault_lock().await?;
                    Ok(key)
                })
            }),
        ))
        .expect("a vault key");

        host.suspend(5_000);
        until(&host, |app| app.suspending.is_some());
        assert!(
            start(&host, &node_dir, Some(key.clone())),
            "a start in the background unlocked the vault"
        );

        host.resume();
        until(&host, |app| app.suspending.is_none() && !app.is_suspended());
        assert!(
            !start(&host, &node_dir, Some(key)),
            "the key unlocks the vault after the resume"
        );
        host.shutdown();
    }

    /// A shutdown called from the loop thread does not join itself; the loop stops after it.
    #[test]
    fn shutdown_from_the_loop_thread_returns() {
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let inner = host.clone();
        done(&call(
            &host,
            Box::new(move |_app| {
                Box::pin(async move {
                    inner.shutdown();
                    Ok(())
                })
            }),
        ))
        .unwrap();
        assert!(done(&call(&host, Box::new(|_app| Box::pin(async { Ok(()) })))).is_err());
    }

    /// A store that cannot reopen makes the host's resume `fatal`, once, and stays suspended;
    /// the next resume reopens it.
    #[test]
    fn a_failed_host_resume_is_fatal_once_and_the_next_resume_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(AppHost::spawn(None).unwrap());
        let mut fatal = fatal_errors(&host);
        let node = open(&host, dir.path());
        done(&append(&host, &node, "imdb:tt0000001")).unwrap();
        host.suspend(0);
        settle(&host, true);
        // RocksDB cannot reopen a database whose folder became a file.
        let db = dir.path().join("corestore").join("db");
        let aside = dir.path().join("db-aside");
        std::fs::rename(&db, &aside).unwrap();
        std::fs::write(&db, b"not a database").unwrap();
        host.resume();
        next_fatal(&mut fatal);
        // The loop may wait in the store now, so the store is read from a plain thread.
        let reader = node.clone();
        let read = on_thread(move || {
            reader
                .store()
                .store()
                .cores()
                .map(|cores| cores.len())
                .map_err(|e| e.to_string())
        });
        assert!(blocked(&read), "the store stays suspended");
        std::fs::remove_file(&db).unwrap();
        std::fs::rename(&aside, &db).unwrap();
        host.resume();
        assert!(done(&read).unwrap() > 0);
        settle(&host, false);
        assert!(fatal.try_recv().is_err(), "one fatal event");
        host.shutdown();
        assert_eq!(titles_after_reopen(dir.path()), ["imdb:tt0000001"]);
    }

    /// `receiverStart` (standalone TV mode without a prior `start`) opens its loopback HTTP API
    /// and returns a reachable `apiUrl` in both the `receiverStart` reply and `status()`.
    #[test]
    fn receiver_start_opens_loopback_api_and_returns_api_url() {
        use std::io::{Read, Write};
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let peer_dir = dir.path().join("peer");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(&peer_dir).expect("create peer dir");
        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let peer_str = peer_dir.display().to_string();
        let (reply, status_api_url) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let reply = app
                        .receiver_start(ReceiverStartRequest {
                            peer_storage: Some(peer_str),
                            name: Some("PearTube Test TV".to_owned()),
                            open_auth: Some(json!(true)),
                            settings: Some(json!({ "lanDiscovery": false })),
                            vault_key: None,
                            master_seed: None,
                            guest: None,
                        })
                        .await?;
                    let st = app.status().await?;
                    Ok((reply, st.api_url))
                })
            }),
        ))
        .expect("receiver_start call");
        let api_url = reply
            .get("apiUrl")
            .and_then(Value::as_str)
            .expect("receiverStart reply must include apiUrl")
            .to_owned();
        assert!(
            api_url.starts_with("http://127.0.0.1:"),
            "expected loopback http URL, got {api_url}"
        );
        assert_eq!(status_api_url.as_deref(), Some(api_url.as_str()));

        let addr = api_url.trim_start_matches("http://");
        let mut stream = std::net::TcpStream::connect(addr).expect("loopback api must listen");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set read timeout");
        write!(
            stream,
            "GET /v1/status HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
        )
        .expect("write http request");
        let mut resp = String::new();
        stream
            .read_to_string(&mut resp)
            .expect("read http response");
        assert!(
            resp.starts_with("HTTP/1.1 200"),
            "expected 200 from /v1/status, got: {}",
            resp.lines().next().unwrap_or("")
        );
        host.shutdown();
    }

    fn http_request(api_url: &str, method: &str, path: &str, body: Option<&str>) -> String {
        use std::io::{Read, Write};
        let addr = api_url.trim_start_matches("http://");
        let mut stream = std::net::TcpStream::connect(addr).expect("loopback api must listen");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set write timeout");
        if let Some(payload) = body {
            write!(
                stream,
                "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            )
            .expect("write http request with body");
        } else {
            write!(
                stream,
                "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
            )
            .expect("write http request");
        }
        let mut resp = String::new();
        stream
            .read_to_string(&mut resp)
            .expect("read http response");
        resp
    }

    /// `registerExternalLegacyDirs` recovers late-mounted USB keys into a live paired API without
    /// restarting or moving the running node.
    #[test]
    fn register_external_legacy_dirs_recovers_keys_without_restarting_live_paired_node() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let trackers_dir = dir.path().join("trackers");
        let usb_dir = dir.path().join("usb-peer-seed");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(&trackers_dir).expect("create trackers dir");

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let trackers_str = trackers_dir.display().to_string();
        let (api_url, node_before) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let report = app
                        .start(StartRequest {
                            trackers_dir: Some(trackers_str),
                            default_folder: Some("channels-v2".to_owned()),
                            settings: json!({
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }),
                            ..StartRequest::default()
                        })
                        .await?;
                    let api_url = report.api_url.ok_or("expected apiUrl from start")?;
                    let node = app.node().ok_or("expected live node")?;
                    Ok((api_url, node))
                })
            }),
        ))
        .expect("start paired node");

        // Save an unrelated ranking preference while USB is not mounted yet.
        let put_resp = http_request(
            &api_url,
            "PUT",
            "/v1/external/config",
            Some(r#"{"ranking":{"maxResolution":"1080p"}}"#),
        );
        assert!(
            put_resp.starts_with("HTTP/1.1 200"),
            "expected 200 from PUT /v1/external/config, got: {}",
            put_resp.lines().next().unwrap_or("")
        );

        // Late USB mount populates legacy external-providers.json.
        std::fs::create_dir_all(&usb_dir).expect("create usb dir");
        crate::external::store::ExternalStore::open(&usb_dir)
            .update(&json!({
                "debrid": [{ "id": "tb-late", "type": "torbox", "apiKey": "tb-late-usb-secret" }],
                "indexers": [{
                    "id": "ix-late",
                    "type": "torznab",
                    "url": "https://late.usb.test",
                    "apiKey": "ix-late-usb-secret"
                }],
                "updatedAt": 1000
            }))
            .expect("seed late usb keys");

        let usb_str = usb_dir.display().to_string();
        let (wire_reply, node_after, status_url) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let reply = crate::lifecycle::call(
                        app,
                        "registerExternalLegacyDirs",
                        json!({
                            "peerStorage": usb_str,
                            "legacyExternalDirs": [usb_str]
                        }),
                    )
                    .await?;
                    let node = app.node().ok_or("expected live node after register")?;
                    let st = app.status().await?;
                    Ok((reply, node, st.api_url))
                })
            }),
        ))
        .expect("registerExternalLegacyDirs call");

        assert_eq!(wire_reply["ok"], json!(true));
        assert_eq!(wire_reply["recovered"], json!(true));
        assert!(
            Arc::ptr_eq(&node_before, &node_after),
            "paired node must not restart on registerExternalLegacyDirs"
        );
        assert_eq!(status_url.as_deref(), Some(api_url.as_str()));

        let get_resp = http_request(&api_url, "GET", "/v1/external/config", None);
        assert!(
            get_resp.starts_with("HTTP/1.1 200"),
            "expected 200 from GET /v1/external/config"
        );
        let body = get_resp
            .split_once("\r\n\r\n")
            .map(|(_, b)| b)
            .expect("http body");
        let cfg: Value = serde_json::from_str(body).expect("parse external config json");
        assert_eq!(cfg["ranking"]["maxResolution"], json!("1080p"));
        assert_eq!(cfg["debrid"][0]["type"], json!("torbox"));
        assert_eq!(cfg["debrid"][0]["hasApiKey"], json!(true));
        assert_eq!(cfg["indexers"][0]["hasApiKey"], json!(true));

        let persisted = crate::external::store::ExternalStore::open(&cast_dir).get();
        assert_eq!(persisted.debrid[0].api_key, "tb-late-usb-secret");
        assert_eq!(persisted.indexers[0].api_key, "ix-late-usb-secret");
        assert!(usb_dir.join("external-providers.json").exists());
        host.shutdown();
    }

    /// A failed destination write during live legacy migration surfaces the error cleanly
    /// without closing or restarting the live node or loopback HTTP API.
    #[test]
    fn failed_live_migration_write_surfaces_error_and_keeps_serving_api_alive() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let trackers_dir = dir.path().join("trackers");
        let usb_dir = dir.path().join("usb-peer-seed");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(&trackers_dir).expect("create trackers dir");

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let trackers_str = trackers_dir.display().to_string();
        let (api_url, node_before) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let report = app
                        .start(StartRequest {
                            trackers_dir: Some(trackers_str),
                            default_folder: Some("channels-v2".to_owned()),
                            settings: json!({
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }),
                            ..StartRequest::default()
                        })
                        .await?;
                    let api_url = report.api_url.ok_or("expected apiUrl from start")?;
                    let node = app.node().ok_or("expected live node")?;
                    Ok((api_url, node))
                })
            }),
        ))
        .expect("start paired node");

        let initial_status = http_request(&api_url, "GET", "/v1/status", None);
        assert!(initial_status.starts_with("HTTP/1.1 200"));

        // Make cast_dir unwritable as a directory so destination persistence fails deterministically.
        std::fs::remove_dir_all(&cast_dir).expect("remove empty cast_dir");
        std::fs::write(&cast_dir, b"blocker").expect("replace cast_dir with blocking file");

        std::fs::create_dir_all(&usb_dir).expect("create usb dir");
        crate::external::store::ExternalStore::open(&usb_dir)
            .update(&json!({
                "debrid": [{ "id": "tb-fail", "type": "torbox", "apiKey": "tb-keep-source" }],
                "updatedAt": 1000
            }))
            .expect("seed usb legacy");

        let usb_str = usb_dir.display().to_string();
        let (register_err, recorded_err, start_api_ok, node_after, status_url) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let register_err = app
                        .register_external_legacy_dirs(RegisterExternalLegacyDirsRequest {
                            peer_storage: Some(usb_str),
                            legacy_external_dirs: Vec::new(),
                        })
                        .await
                        .expect_err("expected migration write failure");
                    let recorded_err = app.last_external_migration_error();
                    let node = app
                        .node()
                        .ok_or("node must remain live after failed write")?;
                    let start_api_ok = app.start_loopback_api(node.clone(), false).await.is_ok();
                    let st = app.status().await?;
                    Ok((register_err, recorded_err, start_api_ok, node, st.api_url))
                })
            }),
        ))
        .expect("live migration failure check");

        assert!(
            register_err.contains("Failed to") || register_err.contains("persist"),
            "unexpected migration error message: {register_err}"
        );
        assert_eq!(recorded_err.as_deref(), Some(register_err.as_str()));
        assert!(
            start_api_ok,
            "start_loopback_api must not fail or close a live API on optional migration write failure"
        );
        assert!(
            Arc::ptr_eq(&node_before, &node_after),
            "live node must remain intact after failed migration write"
        );
        assert_eq!(status_url.as_deref(), Some(api_url.as_str()));

        // Live HTTP API continues serving normally.
        let after_status = http_request(&api_url, "GET", "/v1/status", None);
        assert!(
            after_status.starts_with("HTTP/1.1 200"),
            "expected live API to keep serving 200, got: {}",
            after_status.lines().next().unwrap_or("")
        );
        // Legacy source file remains intact.
        let legacy = crate::external::store::ExternalStore::open(&usb_dir).get();
        assert_eq!(legacy.debrid[0].api_key, "tb-keep-source");
        host.shutdown();
    }

    /// Unrelated starts (unlocked or locked) must neither queue a delayed migration task for a
    /// prior guest handoff nor retain it, while a locked start for the matching destination channel
    /// keeps the handoff for post-unlock migration without scheduling a task while locked.
    #[test]
    fn start_handoff_scoping_clears_unrelated_and_preserves_locked_matching() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let receiver_dir = dir.path().join("receiver");
        let trackers_a = dir.path().join("trackers-a");
        let trackers_b = dir.path().join("trackers-b");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(receiver_dir.join("corestore")).expect("create receiver corestore");
        std::fs::create_dir_all(&trackers_a).expect("create trackers-a");
        std::fs::create_dir_all(&trackers_b).expect("create trackers-b");

        let acct_a = crate::mnemonic::derive_identity(
            "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about",
        )
        .expect("derive account A");
        let acct_b =
            crate::mnemonic::derive_identity("zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo wrong")
                .expect("derive account B");
        let recv_str = receiver_dir.display().to_string();
        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));

        // 1) Set up locked vaults for Account A and Account B in distinct tracker dirs.
        let trackers_a_str = trackers_a.display().to_string();
        let trackers_b_str = trackers_b.display().to_string();
        let seed_a = acct_a.master_seed_hex();
        let seed_b = acct_b.master_seed_hex();
        done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.start(StartRequest {
                        trackers_dir: Some(trackers_a_str),
                        default_folder: Some("default".to_owned()),
                        master_seed: Some(seed_a.clone()),
                        settings: json!({
                            "masterSeed": seed_a,
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    app.vault_setup(json!({ "passphrase": "pw-a", "iterations": 10_000 }))
                        .await?;
                    app.start(StartRequest {
                        trackers_dir: Some(trackers_b_str),
                        default_folder: Some("default".to_owned()),
                        master_seed: Some(seed_b.clone()),
                        settings: json!({
                            "masterSeed": seed_b,
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    app.vault_setup(json!({ "passphrase": "pw-b", "iterations": 10_000 }))
                        .await?;
                    Ok(())
                })
            }),
        ))
        .expect("setup locked vaults");

        // 2) Unlocked unrelated start (Account B) with pending handoff for Account A: must clear
        // handoff and must NOT queue any delayed background migration task.
        let trackers_b_str = trackers_b.display().to_string();
        let seed_b = acct_b.master_seed_hex();
        let recv_for_b = recv_str.clone();
        let ch_a = acct_a.channel_key.clone();
        let (task_b_unlocked, handoff_b_unlocked) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    *lock(&app.shared.pending_guest_handoff) = Some(PendingGuestHandoff {
                        source_dir: recv_for_b,
                        channel_key: ch_a,
                    });
                    app.start(StartRequest {
                        trackers_dir: Some(trackers_b_str),
                        default_folder: Some("default".to_owned()),
                        master_seed: Some(seed_b.clone()),
                        settings: json!({
                            "masterSeed": seed_b,
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    Ok((
                        app.migrate_task.is_some(),
                        lock(&app.shared.pending_guest_handoff).clone(),
                    ))
                })
            }),
        ))
        .expect("unrelated unlocked start");
        assert!(
            !task_b_unlocked,
            "unrelated start must not queue a delayed migration task"
        );
        assert!(
            handoff_b_unlocked.is_none(),
            "unrelated start must clear pending guest handoff"
        );

        // 3) Locked matching start (Account A) with pending handoff for Account A: must NOT queue
        // a migration task while locked, AND must preserve the matching handoff.
        let trackers_a_str = trackers_a.display().to_string();
        let recv_for_a = recv_str.clone();
        let ch_a = acct_a.channel_key.clone();
        let (locked_a, task_a_locked, handoff_a_locked) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    *lock(&app.shared.pending_guest_handoff) = Some(PendingGuestHandoff {
                        source_dir: recv_for_a,
                        channel_key: ch_a,
                    });
                    app.start(StartRequest {
                        trackers_dir: Some(trackers_a_str),
                        default_folder: Some("default".to_owned()),
                        settings: json!({
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    let locked = app.vault_status().await?.locked;
                    Ok((
                        locked,
                        app.migrate_task.is_some(),
                        lock(&app.shared.pending_guest_handoff).clone(),
                    ))
                })
            }),
        ))
        .expect("matching locked start");
        assert!(locked_a, "Account A destination vault must start locked");
        assert!(
            !task_a_locked,
            "locked destination start must not queue background migration"
        );
        let kept = handoff_a_locked.expect("matching locked start must preserve handoff");
        assert_eq!(kept.source_dir, recv_str);
        assert_eq!(kept.channel_key, acct_a.channel_key);

        // 4) Locked UNRELATED start (Account B) while Account A's handoff is pending: must clear
        // the handoff so it cannot leak into Account B after unlock.
        let trackers_b_str = trackers_b.display().to_string();
        let (locked_b, task_b_locked, handoff_b_locked) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.start(StartRequest {
                        trackers_dir: Some(trackers_b_str),
                        default_folder: Some("default".to_owned()),
                        settings: json!({
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    let locked = app.vault_status().await?.locked;
                    Ok((
                        locked,
                        app.migrate_task.is_some(),
                        lock(&app.shared.pending_guest_handoff).clone(),
                    ))
                })
            }),
        ))
        .expect("unrelated locked start");
        assert!(locked_b, "Account B destination vault must start locked");
        assert!(!task_b_locked);
        assert!(
            handoff_b_locked.is_none(),
            "unrelated locked start must not preserve Account A's handoff"
        );

        host.shutdown();
    }

    /// `start_auto_migrate_dirs` must skip paths whose metadata returns `NotFound` while retaining
    /// paths whose metadata fails with a non-`NotFound` I/O error (`ENOTDIR`) so migration blocks
    /// premature source cleanup and reports the failure.
    #[test]
    fn start_auto_migrate_dirs_retains_unreadable_metadata_path_and_skips_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let current_dir = dir.path().join("current");
        let missing_dir = dir.path().join("absent-legacy");
        let blocker_file = dir.path().join("not-a-directory");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(&current_dir).expect("create current dir");
        std::fs::write(&blocker_file, b"file").expect("write blocker file");
        let unreadable_dir = blocker_file.join("legacy-store");

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let current_str = current_dir.display().to_string();
        let missing_str = missing_dir.display().to_string();
        let unreadable_str = unreadable_dir.display().to_string();
        let (for_missing, for_unreadable) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let for_missing =
                        app.start_auto_migrate_dirs(&current_str, false, Some(&missing_str));
                    let for_unreadable =
                        app.start_auto_migrate_dirs(&current_str, false, Some(&unreadable_str));
                    Ok((for_missing, for_unreadable))
                })
            }),
        ))
        .expect("start_auto_migrate_dirs check");

        assert!(
            for_missing.is_empty(),
            "genuinely absent path should be skipped: {for_missing:?}"
        );
        assert_eq!(
            for_unreadable,
            vec![unreadable_dir.display().to_string()],
            "non-NotFound metadata error path must be retained for migration error gating"
        );
        host.shutdown();
    }

    #[test]
    fn start_keeps_single_store_and_carries_unlocked_vault_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let node_dir = dir.path().join("node");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let node_str = node_dir.display().to_string();
        let node_str_2 = node_str.clone();
        let (channel, configured, locked) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let first = app
                        .start(StartRequest {
                            storage_dir: Some(node_str),
                            settings: json!({
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"],
                            }),
                            ..StartRequest::default()
                        })
                        .await?;
                    let first_channel = first.status.channel.clone();
                    let node = app.node().ok_or("missing node after first start")?;
                    let _ = node
                        .setup_vault(json!({
                            "slotKind": "passphrase",
                            "slotLabel": "Test",
                            "passphrase": "carry-key-passphrase",
                            "iterations": 10000,
                        }))
                        .await?;
                    let second = app
                        .start(StartRequest {
                            storage_dir: Some(node_str_2),
                            settings: json!({
                                "tracker": first_channel,
                                "sources": [{ "key": "c".repeat(64), "kind": "channel", "alias": "Other" }],
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"],
                            }),
                            ..StartRequest::default()
                        })
                        .await?;
                    let node2 = app.node().ok_or("missing node after second start")?;
                    let vs = node2.vault_status().await;
                    Ok((second.status.channel, vs.configured, vs.locked))
                })
            }),
        ))
        .expect("start carry vault key");

        assert_eq!(channel.len(), 64);
        assert!(configured, "vault must remain configured after restart");
        assert!(
            !locked,
            "in-session App::start must carry unlocked vault key across restart"
        );
        assert!(
            node_dir.join("vault.enc").is_file(),
            "vault.enc must live in the single node directory"
        );
        host.shutdown();
    }

    /// App `test/create-keeps-words.test.js`: the iPhone sends "Create channel" as the words with the
    /// `found` mark. New words found their channel. Words that linked this device found nothing.
    #[test]
    fn a_create_mark_founds_only_words_that_are_new_to_the_folder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let words = "legal winner thank year wave sausage worth useful legal winner thank yellow";
        let created = crate::mnemonic::derive_identity(words).expect("derive");
        let start = |folder: &str, marks: &'static [bool]| {
            let host = Arc::new(AppHost::spawn(None).expect("spawn"));
            let folder = dir.path().join(folder).display().to_string();
            let writer = done(&call(
                &host,
                Box::new(move |app| {
                    Box::pin(async move {
                        for found in marks {
                            app.start(StartRequest {
                                storage_dir: Some(folder.clone()),
                                settings: json!({
                                    "mnemonic": words,
                                    "found": found,
                                    "lanDiscovery": false,
                                    "bootstrap": ["127.0.0.1:9"],
                                }),
                                ..StartRequest::default()
                            })
                            .await?;
                        }
                        let node = app.node().ok_or("missing node")?;
                        Ok(node.status().await.writer)
                    })
                }),
            ))
            .expect("start");
            host.shutdown();
            writer
        };
        assert_eq!(start("created", &[true]), created.channel_key);
        assert_ne!(start("linked", &[false, true]), created.channel_key);
    }

    /// `keepCurrentStorage: true` preserves the prior active storage directory even when a
    /// different explicit `storageDir` is sent, and fails cleanly when no prior active storage
    /// directory exists.
    #[test]
    fn start_keep_current_storage_preserves_active_dir_and_rejects_when_none() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let active_dir = dir.path().join("active-store");
        let override_dir = dir.path().join("ignored-override-store");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let active_str = active_dir.display().to_string();
        let override_str = override_dir.display().to_string();

        let (no_prior_err, kept_storage_dir, active_channel, reopened_channel) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let no_prior_err = crate::lifecycle::call(
                        app,
                        "start",
                        json!({
                            "storageDir": override_str,
                            "keepCurrentStorage": true,
                            "settings": {
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }
                        }),
                    )
                    .await
                    .expect_err("keepCurrentStorage without prior store must error");

                    let first = app
                        .start(StartRequest {
                            storage_dir: Some(active_str.clone()),
                            settings: json!({
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }),
                            ..StartRequest::default()
                        })
                        .await?;
                    let active_channel = first.status.channel.clone();

                    let reopened = crate::lifecycle::call(
                        app,
                        "start",
                        json!({
                            "storageDir": override_str,
                            "keepCurrentStorage": true,
                            "settings": {
                                "tracker": active_channel,
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }
                        }),
                    )
                    .await?;
                    let kept_storage_dir = reopened
                        .get("storageDir")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let reopened_channel = reopened
                        .get("channel")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    Ok((
                        no_prior_err,
                        kept_storage_dir,
                        active_channel,
                        reopened_channel,
                    ))
                })
            }),
        ))
        .expect("keepCurrentStorage scenario");

        assert!(
            no_prior_err.contains("No active storage directory to reopen"),
            "unexpected error when no prior storage dir exists: {no_prior_err}"
        );
        assert_eq!(
            kept_storage_dir.as_deref(),
            Some(active_dir.display().to_string().as_str()),
            "keepCurrentStorage must reopen the prior active storage dir"
        );
        assert_eq!(reopened_channel, active_channel);
        assert!(
            !override_dir.exists(),
            "explicit storageDir must be ignored when keepCurrentStorage is true"
        );
        host.shutdown();
    }

    /// A folder the last automatic run marked is not migrated again once its marker is gone,
    /// as when the folder is being deleted: the rerun reopened the half-deleted store, the
    /// delete failed with `ENOTEMPTY`, and files stayed behind. A folder no run marked still is.
    #[test]
    fn a_folder_the_last_run_marked_is_not_migrated_again_after_its_marker_goes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let legacy = dir.path().join("guest-receiver");
        std::fs::create_dir_all(legacy.join("corestore")).expect("create legacy corestore");
        let primary = "ab".repeat(32);
        let auto_dirs = vec![legacy.display().to_string()];

        assert!(
            auto_migrate_pending(&primary, &auto_dirs, &[]),
            "an unmarked legacy store still needs a run"
        );
        assert!(
            !auto_migrate_pending(&primary, &auto_dirs, &auto_dirs),
            "the folder the last run marked is done although its marker is gone"
        );
        std::fs::write(
            legacy.join(format!(".migrated-to-{}", &primary[..16])),
            b"{}",
        )
        .expect("write marker");
        assert!(
            !auto_migrate_pending(&primary, &auto_dirs, &[]),
            "a marked folder is done"
        );
    }

    /// `skipAutoMigrate: true` suppresses background migration scheduling after a guest QR
    /// handoff (while preserving the handoff for explicit migration), whereas
    /// `skipAutoMigrate: false` still schedules it.
    #[test]
    fn start_skip_auto_migrate_suppresses_background_migration_while_false_schedules_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let guest_dir = dir.path().join("guest-receiver");
        let linked_dir = dir.path().join("linked-account");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(guest_dir.join("corestore")).expect("create guest corestore");

        let acct = crate::mnemonic::derive_identity(
            "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about",
        )
        .expect("derive account");
        let seed = acct.master_seed_hex();
        let channel_key = acct.channel_key.clone();
        let guest_str = guest_dir.display().to_string();
        let linked_str = linked_dir.display().to_string();

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let (task_when_skipped, handoff_when_skipped, task_when_enabled) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    *lock(&app.shared.pending_guest_handoff) = Some(PendingGuestHandoff {
                        source_dir: guest_str.clone(),
                        channel_key: channel_key.clone(),
                    });
                    crate::lifecycle::call(
                        app,
                        "start",
                        json!({
                            "storageDir": linked_str,
                            "masterSeed": seed,
                            "skipAutoMigrate": true,
                            "settings": {
                                "masterSeed": seed,
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }
                        }),
                    )
                    .await?;
                    let task_when_skipped = app.migrate_task.is_some();
                    let handoff_when_skipped = lock(&app.shared.pending_guest_handoff).clone();

                    crate::lifecycle::call(
                        app,
                        "start",
                        json!({
                            "keepCurrentStorage": true,
                            "masterSeed": seed,
                            "skipAutoMigrate": false,
                            "settings": {
                                "masterSeed": seed,
                                "lanDiscovery": false,
                                "bootstrap": ["127.0.0.1:9"]
                            }
                        }),
                    )
                    .await?;
                    let task_when_enabled = app.migrate_task.is_some();
                    Ok((task_when_skipped, handoff_when_skipped, task_when_enabled))
                })
            }),
        ))
        .expect("skipAutoMigrate scenario");

        assert!(
            !task_when_skipped,
            "skipAutoMigrate: true must not schedule automatic background migration"
        );
        let kept_handoff =
            handoff_when_skipped.expect("skipAutoMigrate: true must retain matching handoff");
        assert_eq!(kept_handoff.source_dir, guest_dir.display().to_string());
        assert_eq!(kept_handoff.channel_key, acct.channel_key);
        assert!(
            task_when_enabled,
            "skipAutoMigrate: false must still schedule background migration for matched handoff"
        );
        host.shutdown();
    }

    /// `keepCurrentStorage: true` must preserve the exact stored path without trimming whitespace,
    /// matching `worklet/helpers.js` when the initial default folder has trailing spaces.
    #[test]
    fn start_keep_current_storage_preserves_trailing_whitespace_default_folder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        let trackers_dir = dir.path().join("trackers");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        std::fs::create_dir_all(&trackers_dir).expect("create trackers dir");

        let expected_store = trackers_dir.join("library ");
        let trimmed_store = trackers_dir.join("library");
        let trackers_str = trackers_dir.display().to_string();

        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let (first_storage_dir, reopened_storage_dir, first_channel, reopened_channel) =
            done(&call(
                &host,
                Box::new(move |app| {
                    Box::pin(async move {
                        let first = app
                            .start(StartRequest {
                                trackers_dir: Some(trackers_str.clone()),
                                default_folder: Some("library ".to_owned()),
                                settings: json!({
                                    "lanDiscovery": false,
                                    "bootstrap": ["127.0.0.1:9"]
                                }),
                                ..StartRequest::default()
                            })
                            .await?;
                        let first_channel = first.status.channel.clone();
                        let first_storage_dir = first.storage_dir.clone();

                        let reopened = crate::lifecycle::call(
                            app,
                            "start",
                            json!({
                                "trackersDir": trackers_str,
                                "defaultFolder": "library ",
                                "keepCurrentStorage": true,
                                "settings": {
                                    "tracker": first_channel,
                                    "lanDiscovery": false,
                                    "bootstrap": ["127.0.0.1:9"]
                                }
                            }),
                        )
                        .await?;
                        let reopened_storage_dir = reopened
                            .get("storageDir")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        let reopened_channel = reopened
                            .get("channel")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        Ok((
                            first_storage_dir,
                            reopened_storage_dir,
                            first_channel,
                            reopened_channel,
                        ))
                    })
                }),
            ))
            .expect("trailing whitespace keepCurrentStorage scenario");

        let expected_str = expected_store.display().to_string();
        assert_eq!(first_storage_dir.as_deref(), Some(expected_str.as_str()));
        assert_eq!(
            reopened_storage_dir.as_deref(),
            Some(expected_str.as_str()),
            "keepCurrentStorage must reopen the exact untrimmed storage path"
        );
        assert_eq!(reopened_channel, first_channel);
        assert!(
            expected_store.is_dir(),
            "exact trailing-whitespace store directory must exist"
        );
        assert!(
            !trimmed_store.exists(),
            "keepCurrentStorage must not create or reopen a trimmed sibling store directory"
        );
        host.shutdown();
    }

    /// The apps' `owner` reaches the account check: a request that began on another account is
    /// refused, and nothing is queued for this one.
    #[test]
    fn an_account_request_with_another_owner_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let trackers = dir.path().display().to_string();
        let host = Arc::new(AppHost::spawn(Some(trackers.clone())).expect("spawn"));
        let (deleted, sealed, pending) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.start(StartRequest {
                        trackers_dir: Some(trackers),
                        default_folder: Some("library".to_owned()),
                        settings: json!({
                            "lanDiscovery": false,
                            "bootstrap": ["127.0.0.1:9"]
                        }),
                        ..StartRequest::default()
                    })
                    .await?;
                    let owner = "ab".repeat(32);
                    let key = format!("source:{}", "cd".repeat(32));
                    let deleted = crate::lifecycle::call(
                        app,
                        "accountDelete",
                        json!({ "key": key, "owner": owner }),
                    )
                    .await;
                    let sealed = crate::lifecycle::call(
                        app,
                        "vaultSealPending",
                        json!({ "record": { "type": "del", "key": key }, "owner": owner }),
                    )
                    .await;
                    let status = crate::lifecycle::call(app, "vaultStatus", json!({})).await?;
                    Ok((deleted, sealed, status["pendingCount"].as_u64()))
                })
            }),
        ))
        .expect("another owner scenario");
        let changed = "Account changed since the write began";
        assert_eq!(deleted.expect_err("accountDelete"), changed);
        assert_eq!(sealed.expect_err("vaultSealPending"), changed);
        assert_eq!(pending, Some(0), "nothing is queued");
        host.shutdown();
    }

    /// `worker.js` runs only `init`, `start` and `receiverStart` inside `serial`. The loop runs
    /// those to their end, and `vaultSetup` and `vaultUnlock`, which a later suspend refuses
    /// (`lifecycle::VAULT_KEYS`). It only starts every other call of `worker.js` and
    /// `node-methods.js` (and the host's `registerExternalLegacyDirs`), which runs beside it: a
    /// write from a device with no grant waits for one with no limit (app #871), a pairing join
    /// for its inviter, a reclaim for the migration it joins.
    #[test]
    fn only_the_serial_and_vault_key_calls_run_in_the_loop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let host = Arc::new(AppHost::spawn(Some(dir.path().display().to_string())).expect("spawn"));
        let in_loop = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    let mut in_loop = Vec::new();
                    for method in [
                        "init",
                        "start",
                        "normalizeSettings",
                        "diagnostics",
                        "status",
                        "openUri",
                        "receiverStart",
                        "registerExternalLegacyDirs",
                        "search",
                        "searchGlobal",
                        "focusSource",
                        "stagedCopies",
                        "setPlayerActive",
                        "warm",
                        "addSource",
                        "removeSource",
                        "remove",
                        "identity",
                        "ensureVault",
                        "vaultStatus",
                        "vaultSetup",
                        "vaultUnlock",
                        "vaultLock",
                        "vaultAddSlot",
                        "vaultRemoveSlot",
                        "vaultSealPending",
                        "accountSyncStatus",
                        "accountState",
                        "accountGet",
                        "accountMergePlan",
                        "accountPut",
                        "accountDelete",
                        "pairStart",
                        "pairCancel",
                        "pairStatus",
                        "pairApprove",
                        "pairDeny",
                        "pairJoin",
                        "pairAccept",
                        "generateRecoveryPhrase",
                        "claimDevice",
                        "migrateLocalLibrary",
                        "reclaimLegacyStorage",
                        "renameWriter",
                        "revokeWriter",
                        "rotateEpoch",
                        "clearCache",
                        "pin",
                        "pins",
                        "storageBreakdown",
                        "setCacheMax",
                        "castStatus",
                        "castPair",
                        "castRemove",
                        "castPlay",
                        "castAttach",
                        "castControl",
                        "castStop",
                        "receiverReportState",
                    ] {
                        // Params no method decodes: a call the loop runs fails there at once, and
                        // a call it starts is dropped unpolled.
                        let reply = crate::lifecycle::begin(app, method, json!(5)).await;
                        if matches!(reply, crate::lifecycle::Reply::Ready(_)) {
                            in_loop.push(method);
                        }
                    }
                    Ok(in_loop)
                })
            }),
        ))
        .expect("the calls begin");
        assert_eq!(
            in_loop,
            [
                "init",
                "start",
                "receiverStart",
                "vaultSetup",
                "vaultUnlock"
            ]
        );
        host.shutdown();
    }

    /// `renameWriter` reads a writer's role and grants it again. It starts once a `revokeWriter`
    /// of the same writer requested before it ended, so its grant never lands after the revoke
    /// and admits the writer back.
    #[test]
    fn a_rename_waits_for_the_revoke_requested_before_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cast_dir = dir.path().join("cast");
        std::fs::create_dir_all(&cast_dir).expect("create cast dir");
        let node_dir = dir.path().join("node").display().to_string();
        let host = Arc::new(AppHost::spawn(Some(cast_dir.display().to_string())).expect("spawn"));
        let (early, renamed, admitted) = done(&call(
            &host,
            Box::new(move |app| {
                Box::pin(async move {
                    app.start(StartRequest {
                        storage_dir: Some(node_dir),
                        settings: json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] }),
                        ..StartRequest::default()
                    })
                    .await?;
                    let node = app.current()?;
                    let writer = "12".repeat(32);
                    node.grant_writer(&writer, "writer", "Phone")
                        .await
                        .map_err(|error| error.to_string())?;
                    let crate::lifecycle::Reply::Pending(revoke) =
                        crate::lifecycle::begin(app, "revokeWriter", json!({ "writer": writer }))
                            .await
                    else {
                        return Err("revokeWriter ran in the loop".to_owned());
                    };
                    let crate::lifecycle::Reply::Pending(mut rename) = crate::lifecycle::begin(
                        app,
                        "renameWriter",
                        json!({ "writer": writer, "name": "TV" }),
                    )
                    .await
                    else {
                        return Err("renameWriter ran in the loop".to_owned());
                    };
                    let early = tokio::time::timeout(Duration::from_secs(3), &mut rename)
                        .await
                        .ok();
                    if early.is_some() {
                        // The revoke may now wait for a removal the rename's grant undid.
                        return Ok((early, Ok(Value::Null), true));
                    }
                    revoke.await?;
                    let renamed = rename.await;
                    let admitted = node
                        .identity(false)
                        .await
                        .map_err(|error| error.to_string())?
                        .writers
                        .iter()
                        .any(|listed| listed.key == writer);
                    Ok((early, renamed, admitted))
                })
            }),
        ))
        .expect("the writer changes");
        assert!(
            early.is_none(),
            "the rename ran before the revoke requested ahead of it: {early:?}"
        );
        assert!(
            renamed.is_err(),
            "the rename found the revoked writer: {renamed:?}"
        );
        assert!(!admitted, "the revoked writer was admitted back");
        host.shutdown();
    }

    #[test]
    fn join_with_timeout_joins_fast_thread_and_detaches_stalled_thread() {
        let (tx, rx) = std_mpsc::sync_channel(1);
        let fast = thread::spawn(move || {
            let _done = SignalOnDrop::new(tx);
        });
        let start = std::time::Instant::now();
        assert!(join_with_timeout(
            fast,
            Some(rx),
            std::time::Duration::from_secs(2),
            "test-fast",
        ));
        assert!(start.elapsed() < std::time::Duration::from_secs(1));

        let (tx, rx) = std_mpsc::sync_channel(1);
        let (release_tx, release_rx) = std_mpsc::sync_channel::<()>(1);
        let stalled = thread::spawn(move || {
            let _done = SignalOnDrop::new(tx);
            let _released = release_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .is_ok();
        });
        // The thread waits 5 s for its release: a join that ignored the timeout would join it.
        let start = std::time::Instant::now();
        assert!(
            !join_with_timeout(
                stalled,
                Some(rx),
                std::time::Duration::from_millis(50),
                "test-stalled",
            ),
            "timed join must give up on a stalled thread"
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(1),
            "timed join must return promptly when thread stalls"
        );
        let _sent = release_tx.send(()).is_ok();
    }
}
