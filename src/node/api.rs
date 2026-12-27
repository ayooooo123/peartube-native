use std::future::Future;
use std::pin::Pin;

use futures_util::future::BoxFuture;

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

pub use crate::node::account::{
    AccountClaimResult, AccountDeleteResult, AccountPutResult, AccountState, AccountSyncStatus,
};
pub use crate::node::migrate::{
    LegacyDirMigration, MigrateOptions, MigrateResult, ReclaimLegacyStorageResult,
};
pub use crate::node::pairing::{
    PairAcceptOptions, PairAcceptResult, PairAccepting, PairApproveResult, PairDenyResult,
    PairJoinOptions, PairJoinResult, PairJoining, PairLinkCheck, PairPendingRequest,
    PairPhoneConnected, PairStartOptions, PairStatus, VerifyLink,
};
pub use crate::node::storage_breakdown::StorageBreakdownOptions;
pub use crate::vault::{
    PublicVaultSlot, VaultRemoveSlotResult, VaultSealPendingResult, VaultSetupResult, VaultStatus,
    VaultUnlockResult,
};

pub(crate) fn present_nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// A field that may hold any JSON, `null` included: only a missing key is `None`.
fn present<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    pub peers: u64,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub down_bps: Number,
    pub up_bps: Number,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Routes {
    pub private: Route,
    pub public: Route,
    pub lan: Route,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reciprocity {
    pub tier: String,
    pub seeded_bytes: u64,
    pub contributing_peers: u64,
    pub ratio: Number,
    pub inflight_max: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    /// The node booted as a guest (`opts.guest`): a TV with no account until a phone links it.
    pub guest: bool,
    pub tracker: String,
    pub channel: String,
    pub writer: String,
    /// What the words in the settings are to the saved account; empty without words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub settings_account: String,
    /// The saved account's own channel; a follower has another one open.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub account_channel: String,
    pub writable: bool,
    /// `waits-for-vault-unlock` for a deferred Create, `waits-for-channel-copy` for a missing
    /// first record, or empty when the device can publish or only follows the channel.
    #[serde(default)]
    pub channel_problem: String,
    pub blobs: String,
    pub blob_bytes: u64,
    pub cached_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_bytes: Option<u64>,
    pub cache_max_bytes: u64,
    pub peers: u64,
    pub lan_peers: u64,
    pub down_bps: Number,
    pub up_bps: Number,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub routes: Routes,
    pub inflight_blocks: u64,
    pub rtt: Number,
    pub retransmits: u64,
    pub sources: Vec<Source>,
    pub reciprocity: Reciprocity,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub key: String,
    pub kind: String,
    pub alias: String,
    pub primary: bool,
    pub writable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entries: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hydrated: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowedSource {
    pub key: String,
    pub kind: String,
    pub alias: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredSource {
    pub key: String,
    pub kind: String,
    pub title: String,
    pub via: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedSource {
    pub key: String,
    pub kind: String,
    pub title: String,
}
fn is_zero(n: &u64) -> bool {
    *n == 0
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Blob {
    pub block_offset: u64,
    pub block_length: u64,
    pub byte_offset: u64,
    pub byte_length: u64,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Announce {
    #[serde(rename = "type")]
    pub kind: String,
    pub id: String,
    pub title: String,
    pub size: u64,
    pub sha256: String,
    pub blobs: String,
    pub blob: Blob,
    /// What a music announce says about itself beyond its title, as its writer left it: any JSON a
    /// peer wrote, `null` included. [`crate::protocol::clean_music`] reads it.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub music: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wrapped_key: Option<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub key: String,
    pub id: String,
    pub title: String,
    pub size: u64,
    pub sha256: String,
    pub local: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    pub cached_bytes: u64,
    /// Bytes held here of the other copies of this title's file (same id and sha256, another
    /// core) that the listing folds into this entry: after a failover the node holds both.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub copy_bytes: u64,
    /// Contribution to library storage when another title already counts a shared range.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed_bytes: Option<u64>,
    #[serde(rename = "private")]
    pub private_entry: bool,
    pub epoch: u64,
    pub locked: bool,
    pub source: String,
    pub source_kind: String,
    /// A music track's own name and artist; `title` is its album.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub music: Option<crate::protocol::Music>,
    pub season: Option<u64>,
    pub episode: Option<u64>,
    pub series_key: String,
    pub base_title: String,
    pub year: Option<String>,
    pub stream_url: String,
    pub magnet_url: String,
    /// Live swarm playability on a catalog listing; other entry producers have none.
    #[serde(flatten)]
    pub availability: Option<Availability>,
}
/// `entryView`'s swarm fields: read only from in-memory state, so a listing never triggers a
/// DHT lookup or opens a closed core.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Availability {
    /// The serving core is open here (`entryHealth.open`).
    pub open: bool,
    /// Peers holding the whole file; 0 when the core is not open.
    pub seeders: u64,
    pub swarm_state: SwarmState,
    /// A complete local copy, or an open core with a seeder.
    pub playable: bool,
}
/// Whether the seeder count is a verdict yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SwarmState {
    /// The latest lookup of the serving core finished and every peer it found sent its ranges.
    Settled,
    /// A lookup for the serving core runs now.
    Discovering,
    /// Nothing is being checked: the core is closed, or no lookup runs and none gave a verdict.
    Idle,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryHealth {
    pub open: bool,
    pub shared: bool,
    pub other_copies: u64,
    pub using_other_copy: bool,
    pub peers: u64,
    pub whole_peers: u64,
    /// The serving core's latest lookup settled and its peers are still connected; open cores only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery_settled: Option<bool>,
    /// A lookup for the serving core runs now; open cores only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovering: Option<bool>,
    /// The serving core's peers have told it their ranges; open cores only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranges_known: Option<bool>,
    pub lan_peers: u64,
    pub rate_bps: u64,
    pub sources: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchOptions {
    #[serde(
        default,
        deserialize_with = "present_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub source: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "present_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub query: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<Number>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SourceSpec {
    Uri(String),
    Object(SourceObject),
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceObject {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removed {
    pub removed: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OkResult {
    pub ok: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeedableCore {
    pub key: String,
    pub kind: String,
    pub length: u64,
    pub byte_length: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LanEndpoint {
    pub host: String,
    pub port: u16,
    pub public_key: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Writer {
    pub key: String,
    pub role: String,
    pub alias: String,
    #[serde(rename = "self")]
    pub is_self: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
    pub channel: String,
    /// The channel this device founded, or empty.
    pub founded: String,
    pub writer: String,
    pub role: Option<String>,
    pub writable: bool,
    pub guest: bool,
    pub mnemonic_set: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault_configured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault_locked: Option<bool>,
    /// The channels of the earlier accounts whose seeds this device keeps.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous_accounts: Vec<String>,
    /// As in [`Status::settings_account`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub settings_account: String,
    /// As in [`Status::account_channel`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub account_channel: String,
    pub writers: Vec<Writer>,
    pub epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_uri: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryPhrase {
    pub mnemonic: String,
    pub channel_key: String,
    pub account_key: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub granted: bool,
    pub writer: String,
    pub role: String,
    pub alias: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Revoke {
    pub revoked: bool,
    pub writer: String,
    pub purge_entries: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_epoch: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_uri: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rename {
    pub renamed: bool,
    pub writer: String,
    pub name: String,
    #[serde(default)]
    pub private: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Claim {
    pub claimed: bool,
    pub reopen_needed: bool,
    pub channel: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Epoch {
    pub epoch: u64,
    pub epoch_key: String,
    pub access_uri: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheCleared {
    pub cleared_bytes: u64,
    pub reclaimed_bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinResult {
    pub pinned: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinEntry {
    pub key: String,
    pub id: String,
    pub title: String,
    pub size: u64,
    pub local_bytes: u64,
    pub at: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StagedCopiesResult {
    pub files: u64,
    pub bytes: u64,
    pub copy_files: u64,
    pub copy_bytes: u64,
    pub dropped_files: u64,
    pub dropped_bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheCeiling {
    pub evicted: u64,
    pub cached_bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageGc {
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub reclaimed_bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncResult {
    pub backfilled: u64,
    pub total: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RechunkResult {
    pub total: u64,
    pub migrated: u64,
    pub deduped: u64,
    pub remaining: u64,
    pub migrated_bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutMeta {
    pub id: String,
    pub title: String,
    #[serde(rename = "private", skip_serializing_if = "Option::is_none")]
    pub private_entry: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub expected_size: Option<Option<u64>>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Published {
    #[serde(flatten)]
    pub announce: Announce,
    pub key: String,
    pub channel: String,
    pub stream_url: String,
    pub magnet_url: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
// One value for each opened link, never kept: a boxed entry would only add an allocation.
#[allow(clippy::large_enum_variant)]
pub enum OpenUri {
    Source {
        source: Source,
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
        entry: Entry,
    },
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CastStatus {
    pub receivers: Vec<Value>,
    pub session: Option<Value>,
    pub receiver_mode: Option<Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReceiverCommand {
    pub seq: Value,
    pub action: String,
    #[serde(flatten)]
    pub fields: serde_json::Map<String, Value>,
}

/// An error with the `code` and HTTP `status` the app sets on it
/// (`Object.assign(new Error(message), { code, status })`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodedError {
    pub message: String,
    pub code: Option<String>,
    /// `err.status || 400`.
    pub status: u16,
}

impl CodedError {
    /// `new Error(message)`.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: None,
            status: 400,
        }
    }

    /// `Object.assign(new Error(code), { code })`.
    pub fn coded(code: impl Into<String>) -> Self {
        let code = code.into();
        Self {
            message: code.clone(),
            code: Some(code),
            status: 400,
        }
    }

    /// `lockedVaultError()`: `vault_locked`, answered as HTTP 423.
    pub fn vault_locked() -> Self {
        Self {
            status: 423,
            ..Self::coded("vault_locked")
        }
    }
}

impl std::fmt::Display for CodedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CodedError {}

impl From<String> for CodedError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<crate::control_channel::ControlError> for CodedError {
    fn from(error: crate::control_channel::ControlError) -> Self {
        Self {
            message: error.message,
            code: error.code,
            status: 400,
        }
    }
}

impl From<CodedError> for String {
    fn from(error: CodedError) -> Self {
        error.message
    }
}

/// An error equals the message it carries.
impl PartialEq<&str> for CodedError {
    fn eq(&self, other: &&str) -> bool {
        self.message == *other
    }
}

/// `ensureVault()`: the vault this device now keeps, and whether the node must reopen on it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnsuredVault {
    pub channel_key: String,
    pub account_key: String,
    pub owner_public_key: String,
    pub reopen_needed: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event")]
pub enum WorkerEvent {
    #[serde(rename = "update")]
    Update,
    #[serde(rename = "sources")]
    Sources { sources: Vec<FollowedSource> },
    #[serde(rename = "cast")]
    Cast { cast: CastStatus },
    #[serde(rename = "receiverCommand")]
    ReceiverCommand { command: ReceiverCommand },
    #[serde(rename = "vault")]
    Vault { vault: VaultStatus },
    #[serde(rename = "account")]
    Account,
    #[serde(rename = "pair")]
    Pair { pair: Box<PairStatus> },
    /// `onPairEvent`: one pairing step, as `{ type, sessionId, …, at }`.
    #[serde(rename = "pairEvent")]
    PairEvent {
        #[serde(rename = "pairEvent")]
        pair_event: Value,
    },
    #[serde(rename = "fatal")]
    Fatal { error: String },
}

/// Creates a node from the options passed to `createNode`.
#[allow(async_fn_in_trait)]
pub trait NodeFactory: Send + Sync {
    type Node: crate::node::Node;
    type Error: std::error::Error + Send + Sync + 'static;
    fn create(
        &self,
        options: Value,
    ) -> impl Future<Output = Result<std::sync::Arc<Self::Node>, Self::Error>> + Send;
}

/// The store half of a node's `suspend()`/`resume()` in `src/index.js` (`store.suspend()`,
/// `store.resume()`). While suspended, every store access blocks its thread until `resume` or the
/// node's close, as `rocksdb-native` makes operations wait. Both calls do disk work (flush, reopen)
/// and block the calling thread, so the backend runs them on a thread of its own that no store
/// access can be blocking. Suspending twice, or resuming a store that is open or closed, does
/// nothing.
pub trait StoreSuspension: Send + Sync {
    fn suspend(&self) -> std::io::Result<()>;
    fn resume(&self) -> std::io::Result<()>;
    /// Closes the storage engine, so accesses waiting on a store that cannot reopen fail with
    /// `Closed` instead of waiting for good. The node's own close still runs afterwards.
    fn close(&self);
}

/// The lifecycle operations required from a node's native swarm handle.
#[allow(async_fn_in_trait)]
pub trait Swarm: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;
    fn suspend(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn resume(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Registers the tracker/peer-set change callback (`swarm.on('update')`); the returned
    /// closure removes it.
    fn on_update(
        &self,
        callback: std::sync::Arc<dyn Fn() + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync>;
}

/// Supplies LAN bindings and forwards host Bonjour events.
#[allow(async_fn_in_trait)]
pub trait LanFactory<N: crate::node::Node>: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;
    fn interfaces(
        &self,
    ) -> impl Future<Output = Result<Vec<(String, std::net::IpAddr, bool)>, Self::Error>> + Send;
    fn create(
        &self,
        host: std::net::Ipv4Addr,
        node: &N,
    ) -> impl Future<Output = Result<N::Lan, Self::Error>> + Send;
    fn host_event(&self, event: Value) -> impl Future<Output = ()> + Send;
}

/// The loopback HTTP service used by the worker.
#[allow(async_fn_in_trait)]
pub trait ApiServer<N: crate::node::Node>: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;
    fn start(
        &self,
        node: std::sync::Arc<N>,
        on_sources: std::sync::Arc<dyn Fn(Vec<Source>) + Send + Sync>,
    ) -> impl Future<Output = Result<Option<String>, Self::Error>> + Send;
    /// Configures the stable internal storage directory for external provider credentials
    /// (such as `cast_storage`) plus any additional legacy directories to migrate from, and
    /// runs late legacy recovery when the loopback API is already running.
    fn sync_external_storage(
        &self,
        _config_storage: Option<std::path::PathBuf>,
        _legacy_dirs: Vec<std::path::PathBuf>,
    ) -> impl Future<Output = Result<bool, String>> + Send {
        async { Ok(false) }
    }
    /// A notification only queues an event for the API's stream, so it is synchronous.
    fn notify(&self, event: &str);
    /// Suspends the HTTP API server (closes idle/active sockets without discarding state).
    fn suspend(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Resumes the HTTP API server after [`Self::suspend`].
    fn resume_server(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Called when the mobile host returns to foreground so paused/backing-off jobs can resume.
    fn resume(&self) {}
    /// `mirror.stagedCopies({ drop })`: inspects or removes verified duplicate staged files.
    fn staged_copies(
        &self,
        _drop: bool,
    ) -> impl Future<Output = Result<Option<StagedCopiesResult>, String>> + Send {
        async { Ok(None) }
    }
    /// Reclaims auxiliary caches outside Corestore (external prewarm, idle `torrent-cache`, and
    /// idle provider `*-work` directories when no acquire/provider jobs are active).
    fn clear_aux_cache(&self) -> impl Future<Output = u64> + Send {
        async { 0 }
    }
    /// `diagnosticsReport(peerApi.state, extra)` while the API runs: its node, acquirer and
    /// provider jobs. `None` when no API is running, so the worker reports its node alone.
    fn diagnostics(&self, _extra: Value) -> impl Future<Output = Option<Value>> + Send {
        async { None }
    }
    /// `peerApi.state.discover.importLegacyFollows(dir)`: merges a legacy store's Discover follows
    /// into the running store before reclaim deletes that store. `false` (keep the folder) when
    /// no API runs or the import did not land.
    fn import_legacy_follows(&self, _dir: &std::path::Path) -> bool {
        false
    }
    /// `removeEntries(node, peerApi.state, …, body)` while the API runs, so a removed item's
    /// staged or mirrored copy goes with it. `None` when no API runs.
    fn remove_entries(
        &self,
        _node: std::sync::Arc<N>,
        _body: Value,
    ) -> impl Future<Output = Option<Result<Value, String>>> + Send {
        async { None }
    }
    fn close(&self) -> impl Future<Output = ()> + Send;
}

/// Monotonic milliseconds: the worker's only clock, so its timers can be driven by a host's.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
    /// Resolves once the clock is at or past `deadline_ms`.
    fn wait_until(&self, deadline_ms: u64) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// `createCastController`'s argument object, minus what the worker owns.
pub struct CastOptions<N: crate::node::Node> {
    pub storage: String,
    /// `getNode`: the node a start opened, if any.
    pub node: std::sync::Arc<dyn Fn() -> Option<std::sync::Arc<N>> + Send + Sync>,
    /// `getLanHost`: the device address last sampled while discovering on the LAN.
    pub get_lan_host: std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>,
    /// `onchange`: a cast state change the worker should broadcast.
    pub on_change: std::sync::Arc<dyn Fn() + Send + Sync>,
}

/// `startLocalReceiver`'s argument object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiverStart {
    pub name: String,
    pub open_auth: bool,
    pub peer_storage: Option<String>,
}

/// The cast controller and TV receiver, as the worker drives them (`src/cast.js`).
pub trait Cast: Send + Sync {
    fn set_lan_host(&self, host: Option<String>) -> BoxFuture<'_, ()>;
    fn status(&self) -> Value;
    fn pair_receiver<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, String>>;
    fn remove_receiver(&self, id: &str) -> Value;
    fn cast_play<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, String>>;
    fn cast_attach<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, String>>;
    fn cast_control<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, String>>;
    fn cast_stop<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, String>>;
    fn start_local_receiver(
        &self,
        options: ReceiverStart,
        on_command: std::sync::Arc<dyn Fn(Value) + Send + Sync>,
    ) -> BoxFuture<'_, Result<Value, String>>;
    fn report_local_receiver_state<'a>(&'a self, patch: &'a Value) -> BoxFuture<'a, Option<Value>>;
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// `createCastController` plus the receiver-storage helpers beside it in `src/cast.js`.
#[allow(async_fn_in_trait)]
pub trait CastFactory<N: crate::node::Node>: Send + Sync {
    fn create(
        &self,
        options: CastOptions<N>,
    ) -> impl Future<Output = Result<std::sync::Arc<dyn Cast>, String>> + Send;
    /// `resolvePeerStorage`: the receiver's own node folder, probed and created if missing. A
    /// folder a newer engine wrote is refused before the probe writes in it.
    fn peer_storage(
        &self,
        candidate: Option<&str>,
        fallback: &str,
    ) -> impl Future<Output = Result<String, String>> + Send;
    /// `openReceiverStorage`: refuse incompatible formats before opening the receiver folder.
    fn open_storage(&self, storage: &str) -> Result<(), String>;
    /// `receiverKeyPair(castStorage)` as a `createNode({ keyPair })` option: the receiver's node
    /// runs under the key saved in its `receiver.json`, so senders find it after a restart. A cast
    /// folder it cannot open (one a newer engine wrote) fails the open: a node under a new key
    /// would lose every pairing. `None` only where no cast adapters are configured.
    fn receiver_key_pair(&self, storage: &str) -> Result<Option<Value>, String>;
}
