//! Per-video blob cores, the ingest pipeline, blob encryption and the download cache, ported from
//! the app's `src/node/blobs.js`.
//!
//! Every video gets its own 512 KiB-piece Hypercore, closed at rest. Legacy shared slots
//! (`blobs`, `blobs-1`, …) stay readable and migratable in place. The cache ledger, its ceiling and
//! the sliding-window trim behind a playhead are the same estimates `status()` reports.
//!
//! Three seams keep this testable: [`ChannelView`] (the channel the announce ops land in),
//! [`ContentSwarm`] (join/leave and the replication window) and [`BlobHost`] (catalog, vault keys,
//! store compaction, clock and closing flag). The blob HTTP server is real; [`BlobStreams`] lets a
//! caller install one that lives elsewhere (or a scripted one in tests).
//!
//! Deliberate differences from the JS:
//!
//! - Checkpointed SHA-256 is byte-compatible with the app's: the state is libsodium's
//!   `crypto_hash_sha256_state` as [`hash_state`] exports it, offered to the job every 64 MiB once the
//!   core has committed past it, so a job begun by either side can be finished by the other.
//! - `PutSource` errors carry no `restart` flag; the acquirer sees its own `AcquireError::Restart` (a
//!   rotated encode) and drops the named core, so the next attempt starts from zero. Any other failed
//!   ingest keeps the named core and purges an unnamed one.
//! - hypercore-rs has no `upload` event, so serving-driven read-ahead (`warmAhead`, `bulkPeers`
//!   filtering) has no trigger; `mark_bulk_peer`/`set_player_active` keep their shape.
//! - The HTTP resolver receives only a key, so `info.head`/`info.range`-driven warmth and
//!   `lastHttpViewAt`'s head exclusion cannot be reproduced.
//! - No peer `inflight` introspection, so the ceiling cannot skip a core that a peer is fetching.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use byte_stream::server::{BlobServer, Resolve, ResolveFuture, Resolved, ServerOptions};
use bytes::{Bytes, BytesMut};
use corestore::{Corestore, GetOptions as StoreGetOptions};
use hyperbee::{Bee, RangeOptions};
use hyperblobs::{BlobId, Blobs as Hyperblobs};
use hypercore::storage::InfoOptions;
use hypercore::{CoreError, CoreEvent, GetOptions, RequestBag, Session};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use crate::cast::media::{SETTLING_MS, evict_plan, trim_every};
use crate::cast::{DEFAULT_STREAM_BYTES_PER_SEC, STREAM_FLOOR_BYTES};
use crate::external::store::{StateReadError, load_json_state, write_json_state};
use crate::mnemonic::{unwrap_video_key, wrap_video_key};
use crate::node::PutSource;
use crate::node::api::{
    Announce, Blob, CacheCeiling, CacheCleared, CodedError, EntryHealth, PinEntry, PinResult,
    Published, PutMeta, RechunkResult, StorageGc, SyncResult,
};
use crate::node::hash_state::{SHA256_STATE_BYTES, Sha256State, base64_decode};
use crate::node::kept_copies::{self, KeptCopies};
use crate::node::storage::{STORE_VERSION, read_core_stats_from_store};
use crate::protocol::{
    BLOB_BLOCK_SIZE, BlobSize, clean_text, decode_op, format_watch_uri, is_hex64,
    is_system_view_key, is_uniform_512,
};

/// Never spend the last of the disk on the cache, whatever the user contributes.
const CACHE_DISK_RESERVE: u64 = 2 * 1024 * 1024 * 1024;
/// Extra on-disk overhead tolerated during active playback before forcing a blocking compaction.
/// While streaming below `limit + EMERGENCY_DISK_HEADROOM`, range tombstones still bound logical
/// cache usage and compaction runs automatically once playback goes idle.
const EMERGENCY_DISK_HEADROOM: u64 = 2 * 1024 * 1024 * 1024;
/// Minimum average block size for an unnamed read-only core to be adopted as volunteer media cache.
/// Small-block cores (index/log data) stay untouched.
const ORPHAN_MIN_AVG_BLOCK: u64 = 32 * 1024;
/// Maximum concurrent Tier-1 pin download tasks.
const PIN_CONCURRENCY: usize = 3;
/// Wait for a peer before retrying a pin download.
const PIN_PEER_WAIT: Duration = Duration::from_secs(30);
/// Abort a stalled pin range download after no progress for this long.
const PIN_STALL_MS: u64 = 120_000;
/// Retry delay when a pin download cannot finish yet.
const PIN_RETRY_DELAY: Duration = Duration::from_secs(60);
/// Cached blob spans remembered per core before the slice cache is dropped.
const MAX_SLICES: usize = 512;
/// Warm read-ahead ranges kept at once (JS: 8, oldest dropped).
const MAX_WARM_RANGES: usize = 8;
/// Open cached blob cores besides the slots.
const MAX_OPEN_CORES: usize = 24;
const MAX_OPEN_CORES_WORKLET: usize = 6;
/// Sessions kept for owned cores answering HTTP, and how long each lingers.
const MAX_HTTP_OWNED: usize = 4;
const HTTP_OWNED_TTL: Duration = Duration::from_secs(30);
/// Bytes between SHA-256 checkpoints offered to an ingest's job: the gap re-read on resume is at most this
/// plus one write batch.
const HASH_CHECKPOINT: u64 = 64 * 1024 * 1024;
/// Recency of a film still considered "being watched" when the ceiling runs without a keep hint.
const RECENT_WINDOW_MS: u64 = 10 * 60 * 1000;
/// Debounce for persisting the LRU ledger (one file write per burst, not per block).
const LRU_WRITE_DELAY: Duration = Duration::from_secs(2);
/// First ceiling pass after a cache budget is set waits for the catalog walk.
const CEILING_BOOT_DELAY: Duration = Duration::from_secs(5);
const CEILING_DELAY: Duration = Duration::from_secs(2);

fn ceiling_growth_step(max: u64) -> u64 {
    (256u64 * 1024 * 1024)
        .max(max / 50)
        .min((max / 10).max(8 * 1024 * 1024))
}

fn should_defer_streaming_gc(
    is_streaming: bool,
    disk_critical: bool,
    disk_cache: u64,
    limit: u64,
) -> bool {
    is_streaming && !disk_critical && disk_cache <= limit.saturating_add(EMERGENCY_DISK_HEADROOM)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn hex(bytes: &[u8]) -> String {
    crate::protocol::hex_encode(bytes)
}

pub(super) fn parse_hex32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let raw = crate::protocol::hex_decode(s)?;
    raw.try_into().ok()
}

/// JS `Math.round(numerator / denominator * scale)` for the cache estimate.
pub(super) fn scaled(numerator: u64, denominator: u64, scale: u64) -> u64 {
    if denominator == 0 {
        return 0;
    }
    let v = (numerator as f64 / denominator as f64) * scale as f64;
    v.round().min(u64::MAX as f64) as u64
}

/// `rangesKnown(core, found)`: every peer that the lookup found has opened the core and sent its
/// ranges, so the whole-peer count is a verdict. hypercore-rs does not expose per-peer sync
/// state or keys, so this holds only where the count already says it: no peer found and none
/// connected, or a peer that holds the whole file. A partial peer keeps the entry discovering.
fn ranges_known(peers: u64, whole_peers: u64, found: usize) -> bool {
    peers >= found as u64 && (peers == 0 || whole_peers > 0)
}

/// Everything the blob store can fail with.
#[derive(Debug)]
pub enum BlobsError {
    InvalidId(String),
    /// `put` was given a `synthetic` flag that is not a boolean.
    InvalidSynthetic,
    VaultRequired,
    Truncated {
        id: String,
        expected: u64,
        got: u64,
    },
    EmptyStream {
        id: String,
    },
    MissingLocalBlock,
    HashOutOfStep {
        id: String,
        hashed: u64,
        size: u64,
    },
    /// A private core on disk whose per-video key the job does not carry: it cannot be read or stitched.
    PrivateKeyMissing {
        id: String,
    },
    InvalidAnnounce,
    Sha256Mismatch {
        id: String,
        expected: String,
        got: String,
    },
    Closing,
    KeptUnknown,
    Core(CoreError),
    Store(corestore::Error),
    Bee(hyperbee::Error),
    Channel(String),
    Source(String),
    Io(std::io::Error),
    Json(serde_json::Error),
}

impl std::fmt::Display for BlobsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidId(id) => write!(f, "Invalid id {id}"),
            Self::InvalidSynthetic => write!(f, "synthetic must be true or false"),
            Self::VaultRequired => {
                write!(
                    f,
                    "12-word recovery vault required to encrypt private channel media"
                )
            }
            Self::Truncated { id, expected, got } => {
                write!(
                    f,
                    "Truncated transfer for {id}: expected {expected} bytes, got {got}"
                )
            }
            Self::EmptyStream { id } => write!(f, "Empty media stream for {id}"),
            Self::MissingLocalBlock => write!(f, "Missing local block during rechunk"),
            Self::HashOutOfStep { id, hashed, size } => {
                write!(f, "Hash is out of step for {id}: {hashed} of {size} bytes")
            }
            Self::PrivateKeyMissing { id } => {
                write!(f, "Cannot resume private {id} without its key")
            }
            Self::InvalidAnnounce => write!(f, "Invalid channel announce payload"),
            Self::Sha256Mismatch { id, expected, got } => {
                write!(
                    f,
                    "SHA-256 mismatch rechunking {id}: expected {expected}, got {got}"
                )
            }
            Self::Closing => write!(f, "Node closing"),
            Self::KeptUnknown => write!(
                f,
                "PearTube cannot read its list of saved files, so it deleted nothing. Try again in a minute."
            ),
            Self::Core(e) => write!(f, "{e}"),
            Self::Store(e) => write!(f, "{e}"),
            Self::Bee(e) => write!(f, "{e}"),
            Self::Channel(e) => write!(f, "{e}"),
            Self::Source(e) => write!(f, "{e}"),
            Self::Io(e) => write!(f, "{e}"),
            Self::Json(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for BlobsError {}

impl From<CoreError> for BlobsError {
    fn from(e: CoreError) -> Self {
        Self::Core(e)
    }
}

impl From<corestore::Error> for BlobsError {
    fn from(e: corestore::Error) -> Self {
        Self::Store(e)
    }
}

impl From<hyperbee::Error> for BlobsError {
    fn from(e: hyperbee::Error) -> Self {
        Self::Bee(e)
    }
}

impl From<std::io::Error> for BlobsError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for BlobsError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

/// A boxed future every seam returns, so a host can be driven from a spawned task.
pub type SendFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// What the blob store reads from the node besides the channel: the catalog, the vault's epoch
/// keys, the storage engine's maintenance calls, the clock and the closing flag.
pub trait BlobHost: Send + Sync {
    fn guest_store(&self) -> bool {
        false
    }
    fn fresh_locked(&self) -> bool {
        false
    }
    fn closing(&self) -> bool;
    /// Something the app shows changed (the JS `ctx.update()`).
    fn update(&self);
    /// Wall clock in milliseconds; tests script it so LRU order is deterministic.
    fn now_ms(&self) -> u64;
    fn has_vault(&self) -> bool;
    /// `idVault.epochKey(channelHex, epoch)`.
    fn epoch_key(&self, channel_hex: &str, epoch: u64) -> Option<[u8; 32]>;
    /// An access key accepted for `channelHex:epoch`, if one was imported.
    fn access_key(&self, channel_hex: &str, epoch: u64) -> Option<[u8; 32]>;
    /// `ctx.catalog.findEntry(key)`.
    fn find_announce(&self, key: &str) -> SendFuture<'_, Option<Announce>>;
    /// Entries a direct watch link added that the catalog does not persist.
    fn ephemeral_announces(&self) -> SendFuture<'_, Vec<Announce>>;
    /// Walk the whole catalog once, so a cache pass sees blocks that survived a restart.
    fn refresh_catalog(&self) -> SendFuture<'_, ()>;
    fn db_disk_bytes(&self) -> u64;
    /// Bytes the filesystem can spare, or `None` when unknown (unbounded).
    fn free_bytes(&self) -> Option<u64>;
    fn flush(&self) -> SendFuture<'_, ()>;
    fn compact(&self, policy: Compact) -> SendFuture<'_, ()>;
    /// Targeted range compaction for a single core's cleared block span.
    /// Defaults to [`Self::compact`] for hosts that do not expose range compaction.
    fn compact_core_blocks(
        &self,
        _data_pointer: u64,
        _start_block: u64,
        _end_block: u64,
        policy: Compact,
    ) -> SendFuture<'_, ()> {
        self.compact(policy)
    }
    /// Registers an owned video core's discovery key under the primary channel scope.
    fn register_owned_disc(&self, _disc: [u8; 32]) {}
    /// Registers a live slot/channel core under the primary channel scope.
    fn register_channel_core(&self, _core: &hypercore::Core) {}
    /// Registers an announced blob key under the primary channel scope.
    fn register_channel_blob_key(&self, _key: [u8; 32]) {}
    /// Registers an opened blob core under `watch:<hex>` plus its known scopes.
    fn register_blob_core(&self, _core: &hypercore::Core, _key: [u8; 32]) {}
    /// Discovery keys of known channel/system cores (excluded from volunteer cache adoption).
    fn known_system_discs(&self) -> SendFuture<'_, HashSet<[u8; 32]>> {
        Box::pin(async { HashSet::new() })
    }
    /// Replication scope ids registered for `disc` (search/meta scopes stay out of volunteer cache).
    fn scopes_for_discovery(&self, _disc: &[u8; 32]) -> Vec<String> {
        Vec::new()
    }
}

/// Diagnostic stats from the last `adopt_orphan_cores` scan (reported by `storageBreakdown`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrphanScanStats {
    pub at: u64,
    pub force: bool,
    pub cores: u64,
    pub named: u64,
    pub old_version: u64,
    pub no_info: u64,
    pub authored: u64,
    pub empty: u64,
    pub tracked: u64,
    pub system: u64,
    pub scoped: u64,
    pub no_stats: u64,
    pub small_blocks: u64,
    pub adopted: u64,
}

struct OrphanMeta {
    named: bool,
    version: u64,
    key: Option<[u8; 32]>,
    writable: bool,
    length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PinBlob {
    block_offset: u64,
    block_length: u64,
    #[serde(default)]
    byte_length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PinRecord {
    key: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    blobs: String,
    blob: PinBlob,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    channel: String,
    #[serde(default)]
    at: u64,
}

#[derive(Default)]
struct PinState {
    read_error: Option<StateReadError>,
    retry_read_at: Option<tokio::time::Instant>,
    damaged: Vec<Value>,
    by_key: HashMap<String, PinRecord>,
    by_blob: HashMap<[u8; 32], HashSet<String>>,
    queue: Vec<String>,
    waiting: Vec<String>,
    jobs: HashMap<String, tokio::task::JoinHandle<()>>,
    retry_scheduled: bool,
    #[cfg(test)]
    starts: HashMap<String, usize>,
}

impl PinState {
    fn complete(&self) -> bool {
        self.read_error.is_none() && self.damaged.is_empty()
    }

    fn index(&mut self, key: &str, blob_key: [u8; 32]) {
        self.by_blob
            .entry(blob_key)
            .or_default()
            .insert(key.to_owned());
    }

    fn unindex(&mut self, key: &str, blob_key: [u8; 32]) {
        let empty = match self.by_blob.get_mut(&blob_key) {
            Some(set) => {
                set.remove(key);
                set.is_empty()
            }
            None => false,
        };
        if empty {
            self.by_blob.remove(&blob_key);
        }
    }
}

/// How the storage engine should compact. The engine maps this to RocksDB exactly as the JS
/// describes: forced relocation (`exclusive`, blob GC policy 1, age cutoff 1.0) only for a full
/// wipe with no local blobs left, non-exclusive SST compaction (policy 2, bottommost 0) otherwise.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Compact {
    pub full: bool,
    pub streaming: bool,
    pub has_local_blobs: bool,
}

/// The channel the announce ops land in, as far as blobs are concerned.
/// The view's keys and values (`channel.view.createReadStream()`).
pub type ViewEntries = Vec<(Vec<u8>, Vec<u8>)>;

pub trait ChannelView: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    fn fixture(&self) -> bool {
        false
    }

    fn local_writer(&self) -> [u8; 32];
    fn primary_key(&self) -> [u8; 32];
    fn current_epoch(&self) -> SendFuture<'_, u64>;
    fn local_role(&self) -> SendFuture<'_, String>;
    fn update(&self) -> SendFuture<'_, Result<(), Self::Error>>;
    /// `channel.view.createReadStream()`: every view key and value, newest first.
    fn entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>>;
    fn append(&self, op: &Value) -> SendFuture<'_, Result<(), Self::Error>>;
    fn mark_has_entries(&self);
    fn sync_writer_cores(&self) -> SendFuture<'_, ()>;
}

/// Blob swarm membership and the replication window, as `ctx.net` exposes them.
pub trait ContentSwarm: Send + Sync {
    /// `announceContent`: this node published the video (or holds it whole as a relay).
    fn announce(&self, key: [u8; 32]);
    /// `wantContent`: a title about to be read; `owned`/`holds_all` decide announce or lookup.
    fn want(&self, key: [u8; 32], owned: bool, holds_all: bool);
    /// `leaveContent`: forget both the announcement and the lookup.
    fn leave(&self, key: [u8; 32]);
    fn down_bps(&self) -> f64;
    fn up_bps(&self) -> f64;
    fn inflight_range(&self) -> Option<(u32, u32)>;
    /// Trigger an immediate channel-topic refresh when a non-owned blob has 0 peers at playback.
    fn refresh_overlay(&self, _channel: Option<&str>) {}
    /// `net.isDiscoverySettled(hex)`: the latest lookup round for this blob settled and its peers
    /// are still connected. A swarm without lookup rounds never settles.
    fn is_discovery_settled(&self, _key: &[u8; 32]) -> bool {
        false
    }
    /// `net.isLookingUp(hex)`: a lookup for this blob runs now.
    fn is_looking_up(&self, _key: &[u8; 32]) -> bool {
        false
    }
    /// `net.discoveredPeers(hex)`: the connected peers a lookup found on this blob's topic.
    fn discovered_peers(&self, _key: &[u8; 32]) -> Vec<[u8; 32]> {
        Vec::new()
    }
    /// `replication.withCoreHeld(key)`: while the hold lives, no peer's request opens this core.
    /// A swarm without scoped replication (a test double) has nothing to hold.
    fn hold_core(
        &self,
        _key: [u8; 32],
    ) -> SendFuture<'static, Option<super::replication::CoreHold>> {
        Box::pin(async { None })
    }
    /// `scheduleLanDrain` after `hydrateOwned`: files a LAN peer asked for before they were known.
    fn wake_lan_demand(&self) {}
}

/// One player's film: its part of the core, and the first byte the player still needs.
#[derive(Clone, Copy, Debug)]
pub struct Film {
    pub handle: u64,
    pub key: [u8; 32],
    pub blob: BlobId,
    pub position: Option<u64>,
    /// False for a handle that never read.
    pub reading: bool,
}

/// The live HTTP range server's view of streams, for the cache ceiling.
pub trait BlobStreams: Send + Sync {
    fn streaming_keys(&self) -> HashSet<[u8; 32]>;
    fn stream_progress(&self) -> HashMap<[u8; 32], u64>;
    fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>);
    fn link(&self, key: &[u8; 32], blob: &BlobId, mime: &str) -> String;
    /// The node suspends: every stream stops. Direct media reads fail with `MEDIA_SUSPENDED`
    /// until [`Self::resume_streams`].
    fn suspend_streams(&self) {
        self.abort_streams(None, None);
    }
    fn resume_streams(&self) {}
    /// Every film open in the app, one per player.
    fn films(&self) -> Vec<Film> {
        Vec::new()
    }
    /// Films whose player closed since the last call.
    fn take_closed(&self) -> HashSet<[u8; 32]> {
        HashSet::new()
    }
    /// Whether the streams wait for [`Self::resume_streams`].
    fn suspended(&self) -> bool {
        false
    }
}

struct ServerStreams(Arc<BlobServer>);

impl BlobStreams for ServerStreams {
    fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        self.0.streaming_keys()
    }
    fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        self.0.stream_progress()
    }
    fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        self.0.abort_streams(only, except);
    }
    fn link(&self, key: &[u8; 32], blob: &BlobId, mime: &str) -> String {
        self.0.link(key, blob, mime)
    }
}

/// A video's blocks in its own core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnedMeta {
    pub length: u64,
    pub byte_length: u64,
}

/// What the ledger knows about a core this node only has parts of.
#[derive(Clone, Debug, Default)]
pub struct CachedMeta {
    pub length: u64,
    pub byte_length: u64,
    pub blocks: u64,
    pub slices: HashMap<(u64, u64), u64>,
}

/// A video encrypted with a wrapped key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptedMeta {
    pub source: [u8; 32],
    pub epoch: u64,
    pub wrapped_key: String,
}

/// Options for [`Blobs::evict_behind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictOptions {
    pub playhead_byte: u64,
    pub keep_behind_bytes: u64,
    /// Bound future ranges left by backwards seeks in a memory cache.
    pub keep_ahead_bytes: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl Default for EvictOptions {
    fn default() -> Self {
        Self {
            playhead_byte: 0,
            keep_behind_bytes: 64 * 1024 * 1024,
            keep_ahead_bytes: None,
            max_bytes: None,
        }
    }
}

/// Migration progress, the shape the app's `onProgress` sees.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MigrationProgress {
    pub total: u64,
    pub migrated: u64,
    pub deduped: u64,
    pub remaining: u64,
    pub migrated_bytes: u64,
    pub current_id: Option<String>,
    pub current_title: Option<String>,
}

/// A rechunk job's progress callback.
pub type MigrationProgressHook = dyn FnMut(&MigrationProgress) + Send;
/// A rechunk job's per-entry callback (`onMigrate(oldTag, target, sample)`).
pub type MigrationHook = dyn FnMut(&str, &Announce, &Announce) + Send;

/// [`Blobs::rechunk_legacy_blobs`] options.
#[derive(Default)]
pub struct RechunkOptions {
    pub id: Option<String>,
    pub foreground: bool,
    pub limit: Option<u64>,
    pub on_progress: Option<Box<MigrationProgressHook>>,
    pub on_migrate: Option<Box<MigrationHook>>,
}

struct Slot {
    session: Arc<Session>,
    key: [u8; 32],
}

struct CoreEntry {
    session: Arc<Session>,
    seq: u64,
    /// Which opening of this core the session is: set once at insert, never by an LRU touch. Only the open
    /// session's generation may own the core's block counter.
    generation: u64,
}

#[derive(Default)]
struct Cores {
    map: HashMap<[u8; 32], CoreEntry>,
    next_seq: u64,
}

#[derive(Default)]
struct Ledger {
    owned: HashMap<[u8; 32], OwnedMeta>,
    owned_by_discovery: HashMap<[u8; 32], [u8; 32]>,
    cached: HashMap<[u8; 32], CachedMeta>,
    cached_by_discovery: HashMap<[u8; 32], [u8; 32]>,
    encrypted: HashMap<[u8; 32], EncryptedMeta>,
    unlocked: HashMap<[u8; 32], [u8; 32]>,
    last_used: HashMap<[u8; 32], (u64, u64)>,
    discs: HashMap<[u8; 32], [u8; 32]>,
    absent: HashSet<[u8; 32]>,
    next_use_seq: u64,
}

#[derive(Default)]
struct Ceilings {
    max_bytes: u64,
    growth: u64,
    timer: bool,
}

#[derive(Default)]
struct Warm {
    ranges: Vec<(String, Vec<RequestBag>)>,
}

struct HttpOwned {
    session: Arc<Session>,
    generation: u64,
}

struct BlockCounter {
    blocks: AtomicU64,
    slices: Mutex<HashMap<(u64, u64), u64>>,
    /// The generation of the open session whose listener counts, 0 for none. JS keys its counters
    /// by core object, so a blob core evicted and opened again starts a fresh count; here the
    /// count outlives the session, so ownership moves to each new opening and only to it: a
    /// stale or closed session never takes it back. Changed only under the `cores` lock.
    owner: tokio::sync::watch::Sender<u64>,
    /// Listener tasks running for this counter: one while the core is open, none once closed.
    listeners: AtomicU64,
}

impl Default for BlockCounter {
    fn default() -> Self {
        Self {
            blocks: AtomicU64::new(0),
            slices: Mutex::new(HashMap::new()),
            owner: tokio::sync::watch::Sender::new(0),
            listeners: AtomicU64::new(0),
        }
    }
}

/// Counts a running listener task for as long as the task lives.
struct ListenerGuard(Arc<BlockCounter>);

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.0.listeners.fetch_sub(1, Ordering::AcqRel);
    }
}

impl BlockCounter {
    fn blocks(&self) -> u64 {
        self.blocks.load(Ordering::Relaxed)
    }
    fn remember(&self, tag: (u64, u64), blocks: u64) {
        let mut slices = lock(&self.slices);
        if slices.len() >= MAX_SLICES {
            slices.clear();
        }
        slices.insert(tag, blocks);
    }
}

/// Download speed per video core over the last 10 s, from Hypercore's `Download` events.
struct Meter {
    at: u64,
    buckets: [u64; 10],
    peers: HashMap<[u8; 32], u64>,
}

impl Meter {
    fn new(now: u64) -> Self {
        Self {
            at: now,
            buckets: [0; 10],
            peers: HashMap::new(),
        }
    }

    fn roll(&mut self, now: u64) {
        let start = (self.at + 1).max(now.saturating_sub(9));
        for s in start..=now {
            self.buckets[(s % 10) as usize] = 0;
        }
        self.at = self.at.max(now);
        self.peers.retain(|_, seen| now.saturating_sub(*seen) < 10);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyMember {
    pub blobs: String,
    pub blob: Blob,
}

enum BlobServerState {
    Running {
        server: Arc<BlobServer>,
        addr: SocketAddr,
        window_bytes: u64,
    },
    Suspended {
        addr: SocketAddr,
        window_bytes: u64,
    },
}

struct Inner<C: ChannelView, S: ContentSwarm, H: BlobHost> {
    store: Corestore,
    storage: PathBuf,
    channel: C,
    swarm: S,
    host: H,
    worklet: bool,
    slots: Vec<Slot>,
    slot_set: HashSet<[u8; 32]>,
    cores: Mutex<Cores>,
    ledger: Mutex<Ledger>,
    ceilings: Mutex<Ceilings>,
    warm: Mutex<Warm>,
    block_counts: Mutex<HashMap<[u8; 32], Arc<BlockCounter>>>,
    /// `sourcePeers`: peers that have sent this node verified blocks, forgotten with the peer's
    /// last connection. Only their `peartube/bulk-busy` claims count.
    source_peers: Mutex<HashSet<[u8; 32]>>,
    kept: Mutex<KeptCopies>,
    rebuilding_kept: tokio::sync::Mutex<()>,
    pins: Mutex<PinState>,
    hex_gates: Mutex<HashMap<[u8; 32], Weak<tokio::sync::Mutex<()>>>>,
    clearing_hex: Mutex<HashSet<[u8; 32]>>,
    pending_keep: Mutex<HashSet<[u8; 32]>>,
    meters: Mutex<Vec<([u8; 32], Meter)>>,
    alternates: Mutex<Vec<(String, Vec<CopyMember>)>>,
    failovers: Mutex<HashMap<String, CopyMember>>,
    refused: Mutex<HashSet<String>>,
    http_owned: Mutex<HashMap<[u8; 32], HttpOwned>>,
    http_generation: AtomicU64,
    evicted_to: Mutex<HashMap<[u8; 32], u64>>,
    bulk_peers: Mutex<HashSet<String>>,
    player_active: AtomicBool,
    streams: Mutex<Option<Arc<dyn BlobStreams>>>,
    media_streams: Mutex<Option<Arc<dyn BlobStreams>>>,
    /// Cores that a reader outside those two reads: a cast's own HTTP route.
    open_reads: Mutex<HashMap<[u8; 32], Weak<()>>>,
    /// Counts registrations, so the pass of an earlier one ends.
    media_epoch: AtomicU64,
    gc_queue: tokio::sync::Mutex<()>,
    ceiling_pass: tokio::sync::Mutex<()>,
    lru_hydration: tokio::sync::Mutex<()>,
    orphan_scan_done: AtomicBool,
    orphan_scan_stats: Mutex<Option<OrphanScanStats>>,
    pending_gc: AtomicBool,
    lru_pending: AtomicBool,
    last_http_view_at: AtomicU64,
    server_stop: tokio::sync::Mutex<Option<BlobServerState>>,
}

/// Per-video blob cores, ingest, encryption and the download cache.
pub struct Blobs<C: ChannelView, S: ContentSwarm, H: BlobHost> {
    inner: Arc<Inner<C, S, H>>,
}

impl<C: ChannelView, S: ContentSwarm, H: BlobHost> Clone for Blobs<C, S, H> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<C, S, H> Blobs<C, S, H>
where
    C: ChannelView + 'static,
    S: ContentSwarm + 'static,
    H: BlobHost + 'static,
{
    /// Opens the legacy slots, then hydrates the cores this writer owns.
    pub async fn open(
        storage: PathBuf,
        store: Corestore,
        channel: C,
        swarm: S,
        host: H,
        worklet: bool,
    ) -> Result<Self, BlobsError> {
        let mut slots: Vec<Slot> = Vec::new();
        let shared = store.get(StoreGetOptions::name("blobs")).await?;
        host.register_channel_core(shared.core());
        slots.push(Slot {
            key: *shared.key(),
            session: Arc::new(shared),
        });
        for i in 1..64 {
            let session = store
                .get(StoreGetOptions::name(format!("blobs-{i}")))
                .await?;
            if session.length() == 0 {
                session.close();
                if i >= 4 {
                    break;
                }
                continue;
            }
            host.register_channel_core(session.core());
            slots.push(Slot {
                key: *session.key(),
                session: Arc::new(session),
            });
        }
        let slot_set: HashSet<[u8; 32]> = slots.iter().map(|s| s.key).collect();
        let kept = KeptCopies::load(&storage, host.fresh_locked());
        let inner = Arc::new(Inner {
            store,
            storage,
            channel,
            swarm,
            host,
            worklet,
            slots,
            slot_set,
            cores: Mutex::new(Cores::default()),
            ledger: Mutex::new(Ledger::default()),
            ceilings: Mutex::new(Ceilings::default()),
            warm: Mutex::new(Warm::default()),
            block_counts: Mutex::new(HashMap::new()),
            source_peers: Mutex::new(HashSet::new()),
            kept: Mutex::new(kept),
            rebuilding_kept: tokio::sync::Mutex::new(()),
            pins: Mutex::new(PinState::default()),
            hex_gates: Mutex::new(HashMap::new()),
            clearing_hex: Mutex::new(HashSet::new()),
            pending_keep: Mutex::new(HashSet::new()),
            meters: Mutex::new(Vec::new()),
            alternates: Mutex::new(Vec::new()),
            failovers: Mutex::new(HashMap::new()),
            refused: Mutex::new(HashSet::new()),
            http_owned: Mutex::new(HashMap::new()),
            http_generation: AtomicU64::new(0),
            evicted_to: Mutex::new(HashMap::new()),
            bulk_peers: Mutex::new(HashSet::new()),
            player_active: AtomicBool::new(false),
            streams: Mutex::new(None),
            media_streams: Mutex::new(None),
            open_reads: Mutex::new(HashMap::new()),
            media_epoch: AtomicU64::new(0),
            gc_queue: tokio::sync::Mutex::new(()),
            ceiling_pass: tokio::sync::Mutex::new(()),
            lru_hydration: tokio::sync::Mutex::new(()),
            orphan_scan_done: AtomicBool::new(false),
            orphan_scan_stats: Mutex::new(None),
            pending_gc: AtomicBool::new(false),
            lru_pending: AtomicBool::new(false),
            last_http_view_at: AtomicU64::new(0),
            server_stop: tokio::sync::Mutex::new(None),
        });
        let blobs = Self { inner };
        let slot_sessions: Vec<Arc<Session>> = blobs
            .inner
            .slots
            .iter()
            .map(|s| s.session.clone())
            .collect();
        for session in slot_sessions {
            let key = *session.key();
            {
                let mut cores = lock(&blobs.inner.cores);
                cores.next_seq += 1;
                let seq = cores.next_seq;
                cores.map.insert(
                    key,
                    CoreEntry {
                        session: session.clone(),
                        seq,
                        generation: seq,
                    },
                );
            }
            blobs.ensure_block_counter(&session).await;
        }
        blobs.load_lru();
        blobs.load_pins(&mut lock(&blobs.inner.pins));
        blobs.hydrate_owned().await?;
        let _ = blobs.hydrate_cached_lru().await;
        Ok(blobs)
    }

    fn from_inner(inner: Arc<Inner<C, S, H>>) -> Self {
        Self { inner }
    }

    pub fn channel(&self) -> &C {
        &self.inner.channel
    }

    pub fn host(&self) -> &H {
        &self.inner.host
    }

    pub fn blobs_key(&self) -> [u8; 32] {
        self.inner.slots.first().map(|s| s.key).unwrap_or_default()
    }

    pub fn slot_keys(&self) -> Vec<[u8; 32]> {
        self.inner.slots.iter().map(|s| s.key).collect()
    }

    pub fn is_owned_blob(&self, key: &[u8; 32]) -> bool {
        self.inner.slot_set.contains(key) || lock(&self.inner.ledger).owned.contains_key(key)
    }

    pub fn is_kept(&self, key: &[u8; 32]) -> bool {
        lock(&self.inner.kept).keys.contains(key)
    }

    pub fn is_pinned_key(&self, key: &str) -> bool {
        lock(&self.inner.pins).by_key.contains_key(key)
    }

    pub fn is_pinned_blob(&self, key: &[u8; 32]) -> bool {
        lock(&self.inner.pins).by_blob.contains_key(key)
    }

    /// Protected from volunteer cache eviction and `clearCache`: kept copy or user pin.
    pub fn is_held(&self, key: &[u8; 32]) -> bool {
        self.is_kept(key) || self.is_pinned_blob(key)
    }

    pub fn kept_keys(&self) -> HashSet<[u8; 32]> {
        lock(&self.inner.kept).keys.clone()
    }

    pub fn pinned_blob_keys(&self) -> HashSet<[u8; 32]> {
        lock(&self.inner.pins).by_blob.keys().copied().collect()
    }

    pub fn last_used_keys(&self) -> HashSet<[u8; 32]> {
        lock(&self.inner.ledger).last_used.keys().copied().collect()
    }

    pub fn orphan_scan_stats(&self) -> Option<OrphanScanStats> {
        lock(&self.inner.orphan_scan_stats).clone()
    }

    /// Open non-slot blob cores' `(local_bytes, signed_bytes)` for read-only breakdown.
    pub fn open_blob_bytes(&self) -> HashMap<[u8; 32], (u64, u64)> {
        let cores = lock(&self.inner.cores);
        let mut out = HashMap::new();
        for (key, entry) in &cores.map {
            if self.inner.slot_set.contains(key)
                || entry.session.is_closed()
                || entry.session.length() == 0
            {
                continue;
            }
            let len = entry.session.length();
            let byte_len = entry.session.byte_length();
            let blocks = self.local_blocks(key);
            let local = if blocks > 0 {
                byte_len.min(scaled(blocks, len, byte_len))
            } else {
                0
            };
            out.insert(*key, (local, byte_len));
        }
        out
    }

    /// Shared slot cores' `(local_bytes, signed_bytes)` for read-only breakdown.
    pub fn slot_bytes(&self) -> HashMap<[u8; 32], (u64, u64)> {
        let mut out = HashMap::new();
        for slot in &self.inner.slots {
            if slot.session.is_closed() || slot.session.length() == 0 {
                continue;
            }
            let len = slot.session.length();
            let byte_len = slot.session.byte_length();
            let blocks = self.local_blocks(&slot.key);
            let local = if blocks >= len {
                byte_len
            } else if blocks > 0 {
                scaled(blocks, len, byte_len)
            } else {
                0
            };
            out.insert(slot.key, (local, byte_len));
        }
        out
    }

    pub async fn hold_copy(&self, hex_key: &str) -> Result<(), String> {
        let key = parse_hex32(hex_key).ok_or("Invalid saved file key")?;
        let _gate = self.hex_gate(key).lock_owned().await;
        lock(&self.inner.kept).set(&self.inner.storage, key, true)
    }

    // Take the gate before handing work to the executor. A delayed release must
    // never run after a newer save has acquired the same key. On contention the
    // conservative answer is to leave the hold in place.
    pub fn release_copy(&self, hex_key: &str) -> impl Future<Output = ()> + Send + 'static {
        let inner = self.inner.clone();
        let blobs = self.clone();
        let release = parse_hex32(hex_key)
            .filter(|key| self.is_kept(key))
            .and_then(|key| {
                self.hex_gate(key)
                    .try_lock_owned()
                    .ok()
                    .map(|gate| (key, gate))
            });
        async move {
            let Some((key, _gate)) = release else {
                return;
            };
            let _scan = inner.rebuilding_kept.lock().await;
            let scan = inner.clone();
            let Ok(Some(found)) = tokio::task::spawn_blocking(move || {
                kept_copies::rebuild(&scan.store, &scan.storage, || scan.host.closing())
            })
            .await
            else {
                return;
            };
            if found.contains(&key)
                || !matches!(blobs.has_live_blob_reference(&key, None).await, Ok(false))
                || inner.host.closing()
            {
                return;
            }
            let mut kept = lock(&inner.kept);
            if kept.known
                && let Err(err) = kept.set(&inner.storage, key, false)
            {
                eprintln!("keeping saved file after failed release: {err}");
            }
        }
    }

    /// True once every saved file is known. A user action checks at once; automatic cleanup waits a
    /// minute after a refusal.
    async fn settle_kept(&self, manual: bool) -> bool {
        if !self.check_downloads(manual).unwrap_or(false) {
            return false;
        }
        // Read after the wait for a check that runs: it may be the one that refuses.
        let _scan = self.inner.rebuilding_kept.lock().await;
        let retry_at = lock(&self.inner.kept).retry_at;
        if !manual && retry_at.is_some_and(|at| tokio::time::Instant::now() < at) {
            return false;
        }
        let known = self.check_kept().await;
        lock(&self.inner.kept).retry_at =
            (!known).then(|| tokio::time::Instant::now() + Duration::from_secs(60));
        known
    }

    /// Only under `rebuilding_kept`.
    async fn check_kept(&self) -> bool {
        if lock(&self.inner.kept).checked {
            // The logs are read once per start; an unfinished save can come at any time.
            let mut held = HashSet::new();
            if kept_copies::add_job_copies(&self.inner.storage, &mut held).is_none() {
                return false;
            }
            held.retain(|key| !self.is_kept(key) && !self.is_owned_blob(key));
            if !held.is_empty() {
                lock(&self.inner.kept).settle(&self.inner.storage, held);
            }
            return true;
        }
        {
            let kept = lock(&self.inner.kept);
            // A guest can cross-check a list that reads whole but cannot reconstruct a lost one.
            if self.inner.host.guest_store() && !kept.known && !kept.reads_empty {
                return false;
            }
        }
        let inner = self.inner.clone();
        let Ok(Some(mut found)) = tokio::task::spawn_blocking(move || {
            kept_copies::rebuild(&inner.store, &inner.storage, || inner.host.closing())
        })
        .await
        else {
            return false;
        };
        if self.inner.host.closing() {
            return false;
        }
        found.retain(|key| !self.is_owned_blob(key));
        // A complete scan may name nothing. Merge rather than replace: hold_copy
        // can have added a save while the blocking scan was running.
        lock(&self.inner.kept).settle(&self.inner.storage, found);
        true
    }

    fn load_pins(&self, pins: &mut PinState) {
        let rows = load_json_state(&self.inner.storage.join("pins.json"), Vec::new, |bytes| {
            serde_json::from_slice::<Vec<Value>>(bytes).map_err(|err| err.to_string())
        });
        let rows = match rows {
            Ok(rows) => rows,
            Err(err) => {
                pins.retry_read_at = Some(tokio::time::Instant::now() + Duration::from_secs(60));
                pins.read_error = Some(err);
                return;
            }
        };
        pins.read_error = None;
        pins.retry_read_at = None;
        for row in rows {
            if let Ok(record) = PinRecord::deserialize(&row)
                && !record.key.is_empty()
                && record.blob.block_offset < 1 << 53
                && record.blob.block_length < 1 << 53
                && let Some(blob_key) = parse_hex32(&record.blobs)
            {
                pins.index(&record.key, blob_key);
                pins.by_key.insert(record.key.clone(), record);
            } else {
                // Losing even one damaged row would authorize cleanup after a restart.
                pins.damaged.push(row);
            }
        }
    }

    /// A read error blocks edits. Individual broken rows allow edits but not deletion of blocks.
    fn check_downloads(&self, manual: bool) -> Result<bool, CodedError> {
        let mut pins = lock(&self.inner.pins);
        let retry = matches!(pins.read_error, Some(StateReadError::Unreadable { .. }));
        if retry {
            // Frequent automatic trims wait a minute. A user action can recover immediately.
            if !manual
                && pins
                    .retry_read_at
                    .is_some_and(|at| tokio::time::Instant::now() < at)
            {
                return Ok(false);
            }
            self.load_pins(&mut pins);
        }
        if pins.read_error.is_some() {
            return Err(CodedError {
                message: "The list of downloads cannot be read. Nothing was changed.".into(),
                code: None,
                status: 503,
            });
        }
        let complete = pins.complete();
        drop(pins);
        if retry {
            let blobs = self.clone();
            tokio::spawn(async move { blobs.resume_pins().await });
        }
        Ok(complete)
    }

    fn commit_pin(&self, key: &str, next_record: Option<PinRecord>) -> Result<(), std::io::Error> {
        let mut pins = lock(&self.inner.pins);
        #[derive(Serialize)]
        #[serde(untagged)]
        enum Row<'a> {
            Download(&'a PinRecord),
            Damaged(&'a Value),
        }
        let rows: Vec<_> = pins
            .by_key
            .iter()
            .filter(|(k, _)| k.as_str() != key)
            .map(|(_, v)| Row::Download(v))
            .chain(next_record.as_ref().map(Row::Download))
            .chain(pins.damaged.iter().map(Row::Damaged))
            .collect();
        let mut payload = serde_json::to_vec(&rows).map_err(std::io::Error::other)?;
        payload.push(b'\n');
        write_json_state(&self.inner.storage.join("pins.json"), &payload)
            .map_err(|err| std::io::Error::other(err.message()))?;
        if let Some(prev) = pins.by_key.remove(key)
            && let Some(prev_blob) = parse_hex32(&prev.blobs)
        {
            pins.unindex(key, prev_blob);
        }
        if let Some(record) = next_record {
            if let Some(blob_key) = parse_hex32(&record.blobs) {
                pins.index(&record.key, blob_key);
            }
            pins.by_key.insert(key.to_owned(), record);
        }
        Ok(())
    }

    /// Total local bytes of non-owned pinned and kept copies ("Saved on device").
    pub fn held_total_bytes(&self) -> u64 {
        let mut held_keys = self.kept_keys();
        held_keys.extend(lock(&self.inner.pins).by_blob.keys().copied());
        let cores = lock(&self.inner.cores);
        let ledger = lock(&self.inner.ledger);
        let mut total = 0u64;
        for key in held_keys {
            if self.inner.slot_set.contains(&key) || ledger.owned.contains_key(&key) {
                continue;
            }
            if let Some(entry) = cores.map.get(&key)
                && !entry.session.is_closed()
                && entry.session.length() > 0
                && entry.session.byte_length() > 0
            {
                let blocks = self.local_blocks(&key);
                if blocks > 0 {
                    total = total.saturating_add(entry.session.byte_length().min(scaled(
                        blocks,
                        entry.session.length(),
                        entry.session.byte_length(),
                    )));
                }
                continue;
            }
            if let Some(meta) = ledger.cached.get(&key)
                && meta.blocks > 0
                && meta.length > 0
                && meta.byte_length > 0
            {
                total = total.saturating_add(meta.byte_length.min(scaled(
                    meta.blocks,
                    meta.length,
                    meta.byte_length,
                )));
            }
        }
        total
    }

    fn queue_pin_download(&self, key: &str) {
        if self.inner.host.closing() {
            return;
        }
        {
            let mut pins = lock(&self.inner.pins);
            if pins.jobs.contains_key(key) || pins.queue.iter().any(|k| k == key) {
                return;
            }
            pins.waiting.retain(|k| k != key);
            pins.queue.push(key.to_owned());
        }
        self.pump_pins();
    }

    fn finish_pin_download(&self, key: String, done: bool) {
        let mut pins = lock(&self.inner.pins);
        // A cancelled job must not retire a newer request for the same key.
        if pins
            .jobs
            .get(&key)
            .is_none_or(|job| job.id() != tokio::task::id())
        {
            return;
        }
        pins.jobs.remove(&key);
        if done || !pins.by_key.contains_key(&key) || self.inner.host.closing() {
            return;
        }
        // Completions pump the ready queue immediately. Only the timer can promote failures.
        pins.waiting.push(key);
        if pins.retry_scheduled {
            return;
        }
        pins.retry_scheduled = true;
        let blobs = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(PIN_RETRY_DELAY).await;
            {
                let mut pins = lock(&blobs.inner.pins);
                pins.retry_scheduled = false;
                let PinState { queue, waiting, .. } = &mut *pins;
                queue.append(waiting);
            }
            blobs.pump_pins();
        });
    }

    fn pump_pins(&self) {
        while !self.inner.host.closing() {
            // Claim the slot and publish its handle under the same lock as completion.
            let mut pins = lock(&self.inner.pins);
            if pins.jobs.len() >= PIN_CONCURRENCY || pins.queue.is_empty() {
                break;
            }
            let key = pins.queue.remove(0);
            let Some(record) = pins.by_key.get(&key).cloned() else {
                continue;
            };
            let Some(blob_key) = parse_hex32(&record.blobs) else {
                continue;
            };
            let blobs = self.clone();
            let handle = tokio::spawn(async move {
                let done = blobs.run_pin_download(&record, blob_key).await;
                blobs.finish_pin_download(record.key, done);
                blobs.pump_pins();
            });
            pins.jobs.insert(key, handle);
        }
    }

    async fn run_pin_download(&self, record: &PinRecord, blob_key: [u8; 32]) -> bool {
        #[cfg(test)]
        {
            let mut pins = lock(&self.inner.pins);
            *pins.starts.entry(record.key.clone()).or_default() += 1;
        }
        let start = record.blob.block_offset;
        let len = record.blob.block_length;
        if len == 0 {
            return true;
        }
        let Some(end) = start.checked_add(len) else {
            return true;
        };
        if self.is_owned_blob(&blob_key) {
            return true;
        }
        self.inner
            .swarm
            .want(blob_key, false, self.holds_all(&blob_key));
        let Ok(core) = self.blob_core(&blob_key).await else {
            return false;
        };
        if self.inner.host.closing() {
            return true;
        }
        if core.length() >= end && core.count_local(start, end) >= len {
            return true;
        }
        if core.core().peer_count() == 0 {
            let ch = (!record.channel.is_empty()).then_some(record.channel.as_str());
            self.inner.swarm.refresh_overlay(ch);
            if !Self::wait_for_peer(&core, PIN_PEER_WAIT).await {
                return false;
            }
        }
        if self.inner.host.closing() {
            return true;
        }
        if self
            .cache_floor_bytes()
            .is_some_and(|room| room < BLOB_BLOCK_SIZE)
        {
            return false;
        }
        let mut events = core.events();
        let bag = RequestBag::new();
        let download = core.download_with_bag(start, Some(end), true, bag.clone());
        let stall = Duration::from_millis(PIN_STALL_MS);
        let deadline = tokio::time::sleep(stall);
        tokio::pin!(deadline, download);
        let ok = loop {
            tokio::select! {
                result = &mut download => break result.unwrap_or(false),
                _ = &mut deadline => break false,
                event = events.recv() => {
                    if matches!(event, Err(tokio::sync::broadcast::error::RecvError::Closed))
                        || self.cache_floor_bytes().is_some_and(|room| room < BLOB_BLOCK_SIZE)
                    {
                        break false;
                    }
                    // A lagged receiver may have missed a committed block.
                    if matches!(event, Ok(CoreEvent::Download { .. })
                        | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)))
                    {
                        deadline.as_mut().reset(tokio::time::Instant::now() + stall);
                    }
                }
            }
        };
        if !ok {
            bag.destroy("pin download stalled or out of space");
        }
        if ok {
            self.sync_block_counter(&core).await;
            self.record_cached(
                blob_key,
                core.length(),
                core.byte_length(),
                self.local_blocks(&blob_key),
            );
            if self.cache_max_bytes() == 0 && self.disk_below_reserve() {
                self.schedule_ceiling(None);
            }
            self.inner.host.update();
        }
        ok
    }

    fn stop_pin_download(&self, key: &str) {
        let handle = {
            let mut pins = lock(&self.inner.pins);
            pins.queue.retain(|k| k != key);
            pins.waiting.retain(|k| k != key);
            pins.jobs.remove(key)
        };
        if let Some(handle) = handle {
            handle.abort();
        }
    }

    /// Cancels every active pin download job on node close.
    pub fn stop_all_pin_downloads(&self) {
        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut pins = lock(&self.inner.pins);
            pins.queue.clear();
            pins.waiting.clear();
            pins.jobs.drain().map(|(_, h)| h).collect()
        };
        for handle in handles {
            handle.abort();
        }
    }

    /// `pin(key, on)`: pins an entry into Tier 1 ("Saved on device") or unpins it back to cache.
    pub async fn pin(&self, key: &str, on: bool) -> Result<PinResult, CodedError> {
        if key.is_empty() {
            return Err(CodedError::new("key required"));
        }
        self.check_downloads(true)?;
        if !on {
            let prev = lock(&self.inner.pins).by_key.get(key).cloned();
            let Some(prev) = prev else {
                return Ok(PinResult { pinned: false });
            };
            self.commit_pin(key, None)
                .map_err(|e| CodedError::new(e.to_string()))?;
            self.stop_pin_download(key);
            if let Some(blob_key) = parse_hex32(&prev.blobs)
                && !self.is_held(&blob_key)
            {
                self.touch_cached(Some(blob_key));
            }
            self.inner.host.update();
            self.schedule_ceiling(None);
            return Ok(PinResult { pinned: false });
        }
        let Some(entry) = self.inner.host.find_announce(key).await else {
            return Err(CodedError {
                message: "This item is not in your library any more".to_owned(),
                code: None,
                status: 404,
            });
        };
        let Some(blob_key) = parse_hex32(&entry.blobs) else {
            return Err(CodedError {
                message: "This item is not in your library any more".to_owned(),
                code: None,
                status: 404,
            });
        };
        if !self.is_owned_blob(&blob_key) && !self.is_pinned_key(key) {
            let open = self.open_core(&blob_key);
            let have = self.entry_cached_bytes(open.as_ref(), &entry).await;
            let need = entry.size.saturating_sub(have);
            if self.cache_floor_bytes().is_some_and(|room| need > room) {
                self.enforce_cache_ceiling(Some(blob_key)).await;
                if self.cache_floor_bytes().is_none_or(|room| need > room) {
                    return Err(CodedError {
                        message: "Not enough free space to keep this on device".to_owned(),
                        code: None,
                        status: 507,
                    });
                }
            }
        }
        let existing_at = lock(&self.inner.pins).by_key.get(key).map(|p| p.at);
        let channel = entry
            .extra
            .get("channel")
            .and_then(Value::as_str)
            .filter(|s| is_hex64(s))
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        let record = PinRecord {
            key: key.to_owned(),
            id: entry.id.clone(),
            title: clean_text(Some(&entry.title), &entry.id),
            blobs: entry.blobs.clone(),
            blob: PinBlob {
                block_offset: entry.blob.block_offset,
                block_length: entry.blob.block_length,
                byte_length: entry.blob.byte_length,
            },
            size: entry.size,
            channel,
            at: existing_at.unwrap_or_else(|| self.inner.host.now_ms()),
        };
        let _gate = self.hex_gate(blob_key).lock_owned().await;
        self.commit_pin(key, Some(record))
            .map_err(|e| CodedError::new(e.to_string()))?;
        self.queue_pin_download(key);
        self.inner.host.update();
        Ok(PinResult { pinned: true })
    }

    /// `pins()`: lists all pinned downloads with local byte progress, newest first.
    pub async fn list_pins(&self) -> Vec<PinEntry> {
        let records: Vec<PinRecord> = lock(&self.inner.pins).by_key.values().cloned().collect();
        let mut out = Vec::with_capacity(records.len());
        for rec in records {
            let local_bytes = if let Some(blob_key) = parse_hex32(&rec.blobs) {
                if self.is_owned_blob(&blob_key) {
                    rec.size
                } else {
                    let open = self.open_core(&blob_key);
                    let synth = Announce {
                        kind: "announce".into(),
                        id: rec.id.clone(),
                        title: rec.title.clone(),
                        size: rec.size,
                        sha256: String::new(),
                        blobs: rec.blobs.clone(),
                        blob: Blob {
                            block_offset: rec.blob.block_offset,
                            block_length: rec.blob.block_length,
                            byte_offset: 0,
                            byte_length: rec.blob.byte_length,
                            extra: Map::new(),
                        },
                        music: None,
                        epoch: None,
                        wrapped_key: None,
                        extra: Map::new(),
                    };
                    self.entry_cached_bytes(open.as_ref(), &synth).await
                }
            } else {
                0
            };
            out.push(PinEntry {
                key: rec.key,
                id: rec.id,
                title: rec.title,
                size: rec.size,
                local_bytes,
                at: rec.at,
            });
        }
        out.sort_by_key(|a| std::cmp::Reverse(a.at));
        out
    }

    /// Resumes incomplete pins on boot and follows republished entries to their new blob core.
    pub async fn resume_pins(&self) {
        let records: Vec<PinRecord> = lock(&self.inner.pins).by_key.values().cloned().collect();
        for rec in records {
            if self.inner.host.closing() || !self.is_pinned_key(&rec.key) {
                continue;
            }
            if let Some(entry) = self.inner.host.find_announce(&rec.key).await
                && is_hex64(&entry.blobs)
                && entry.blobs != rec.blobs
            {
                let old_blob = parse_hex32(&rec.blobs);
                let Some(key) = parse_hex32(&entry.blobs) else {
                    continue;
                };
                let _gate = self.hex_gate(key).lock_owned().await;
                let updated = PinRecord {
                    blobs: entry.blobs.clone(),
                    blob: PinBlob {
                        block_offset: entry.blob.block_offset,
                        block_length: entry.blob.block_length,
                        byte_length: entry.blob.byte_length,
                    },
                    size: entry.size,
                    ..rec.clone()
                };
                if self.commit_pin(&rec.key, Some(updated)).is_ok()
                    && let Some(old) = old_blob
                    && !self.is_held(&old)
                {
                    self.touch_cached(Some(old));
                }
            }
            self.queue_pin_download(&rec.key);
        }
    }

    fn hex_gate(&self, key: [u8; 32]) -> Arc<tokio::sync::Mutex<()>> {
        let mut gates = lock(&self.inner.hex_gates);
        if let Some(existing) = gates.get(&key).and_then(Weak::upgrade) {
            return existing;
        }
        gates.retain(|_, w| w.strong_count() > 0);
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        gates.insert(key, Arc::downgrade(&gate));
        gate
    }

    fn schedule_lru_flush(&self) {
        if self.inner.host.closing() {
            return;
        }
        if self.inner.lru_pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = self.inner.clone();
        tokio::spawn(async move {
            tokio::time::sleep(LRU_WRITE_DELAY).await;
            inner.lru_pending.store(false, Ordering::Release);
            Blobs::from_inner(inner).write_lru();
        });
    }

    fn prune_stale_cache_entry(&self, key: &[u8; 32]) {
        let disc = self.blob_disc(key);
        let held = self.is_held(key);
        let removed_lru = {
            let mut ledger = lock(&self.inner.ledger);
            ledger.cached.remove(key);
            ledger.cached_by_discovery.remove(&disc);
            !held && ledger.last_used.remove(key).is_some()
        };
        if removed_lru {
            self.schedule_lru_flush();
        }
    }

    /// Reads cores listed in `cache-lru.json` directly from `hypercore-storage` without opening
    /// `Corestore` sessions, so `cached_total_bytes`, the ceiling, and `clear_cache` include
    /// cached videos no longer in the active catalog without triggering replication.
    pub async fn hydrate_cached_lru(&self) -> u64 {
        let _guard = self.inner.lru_hydration.lock().await;
        if self.inner.host.closing() || self.inner.store.store().is_closed() {
            return 0;
        }
        let candidates: Vec<[u8; 32]> = {
            let cores = lock(&self.inner.cores);
            let ledger = lock(&self.inner.ledger);
            ledger
                .last_used
                .keys()
                .copied()
                .filter(|k| {
                    !self.inner.slot_set.contains(k)
                        && !ledger.owned.contains_key(k)
                        && !cores.map.contains_key(k)
                        && !ledger.cached.contains_key(k)
                })
                .collect()
        };
        if candidates.is_empty() {
            return 0;
        }
        let store = self.inner.store.store();
        let info_opts = InfoOptions {
            auth: false,
            head: true,
            hints: false,
        };
        let mut hydrated = 0u64;
        for batch in candidates.chunks(256) {
            if self.inner.host.closing() || store.is_closed() {
                break;
            }
            let discs: Vec<[u8; 32]> = batch.iter().map(|k| self.blob_disc(k)).collect();
            let Ok(infos) = store.get_infos(&discs, info_opts) else {
                continue;
            };
            for (idx, &key) in batch.iter().enumerate() {
                if self.inner.host.closing() {
                    break;
                }
                let Some(info) = infos.get(idx).and_then(|o| o.as_ref()) else {
                    self.prune_stale_cache_entry(&key);
                    continue;
                };
                if info.core.version < STORE_VERSION {
                    continue;
                }
                let length = info.head.as_ref().map_or(0, |h| h.length);
                if length == 0 {
                    self.record_cached(key, 0, 0, 0);
                    continue;
                }
                if let Some(stats) = read_core_stats_from_store(store, &discs[idx]) {
                    self.record_cached(key, stats.length, stats.byte_length, stats.blocks);
                    if stats.blocks > 0 {
                        hydrated += 1;
                    }
                }
            }
        }
        if hydrated > 0 {
            self.inner.host.update();
        }
        hydrated
    }

    /// Adopts unnamed read-only media cores on disk that no ledger tracks into the volunteer cache,
    /// so `cached_total_bytes`, the cache ceiling, and `clear_cache` can account for and evict them.
    /// Named cores, writable cores, system/channel cores, search/meta cores, and small-block
    /// index/log cores stay untouched.
    pub async fn adopt_orphan_cores(&self, force: bool) -> u64 {
        if !force && self.inner.orphan_scan_done.load(Ordering::Acquire) {
            return 0;
        }
        let store = self.inner.store.store();
        if self.inner.host.closing() || store.is_closed() {
            return 0;
        }
        self.inner.orphan_scan_done.store(true, Ordering::Release);
        let mut stats = OrphanScanStats {
            at: self.inner.host.now_ms(),
            force,
            ..OrphanScanStats::default()
        };
        let known_system = self.inner.host.known_system_discs().await;
        let Ok(all_discs) = store.cores() else {
            *lock(&self.inner.orphan_scan_stats) = Some(stats);
            return 0;
        };
        let info_opts = InfoOptions {
            auth: true,
            head: true,
            hints: false,
        };
        let mut adopted = 0u64;
        let mut legacy_unnamed: Vec<([u8; 32], [u8; 32])> = Vec::new();
        for batch in all_discs.chunks(256) {
            if self.inner.host.closing() || store.is_closed() {
                break;
            }
            stats.cores += batch.len() as u64;
            let Ok(infos) = store.get_infos(batch, info_opts) else {
                stats.no_info += batch.len() as u64;
                continue;
            };
            let summaries: Vec<Option<OrphanMeta>> = infos
                .into_iter()
                .map(|opt| {
                    opt.map(|info| OrphanMeta {
                        named: info.core.alias.is_some(),
                        version: info.core.version,
                        key: info.auth.as_ref().map(|a| a.key),
                        writable: info.auth.as_ref().is_some_and(|a| a.key_pair.is_some()),
                        length: info.head.as_ref().map_or(0, |h| h.length),
                    })
                })
                .collect();
            adopted += self.adopt_orphan_batch(
                store,
                batch,
                &summaries,
                &known_system,
                force.then_some(&mut legacy_unnamed),
                &mut stats,
            );
        }
        if force && !legacy_unnamed.is_empty() && !self.inner.host.closing() {
            adopted += self
                .adopt_legacy_orphans(&legacy_unnamed, &known_system)
                .await;
        }
        stats.adopted = adopted;
        *lock(&self.inner.orphan_scan_stats) = Some(stats);
        if adopted > 0 {
            self.inner.host.update();
        }
        adopted
    }

    async fn adopt_legacy_orphans(
        &self,
        legacy_unnamed: &[([u8; 32], [u8; 32])],
        known_system: &HashSet<[u8; 32]>,
    ) -> u64 {
        let mut adopted = 0u64;
        for &(disc, key) in legacy_unnamed {
            if self.inner.host.closing() || self.inner.store.store().is_closed() {
                break;
            }
            if self.is_owned_blob(&key)
                || self.is_held(&key)
                || self.inner.slot_set.contains(&key)
                || known_system.contains(&disc)
                || self.is_tracked_cache_core(&key)
            {
                continue;
            }
            let scopes = self.inner.host.scopes_for_discovery(&disc);
            if scopes
                .iter()
                .any(|s| s == "search" || s == "magnet-index" || s.starts_with("meta:"))
            {
                continue;
            }
            let _gate = self.hex_gate(key).lock_owned().await;
            if self.inner.host.closing()
                || self.inner.store.store().is_closed()
                || self.is_owned_blob(&key)
                || self.is_held(&key)
                || self.is_tracked_cache_core(&key)
            {
                continue;
            }
            let Ok(core) = self.open_key(key, true).await else {
                continue;
            };
            let length = core.length();
            let byte_length = core.byte_length();
            if !core.writable()
                && length > 0
                && byte_length > 0
                && byte_length / length >= ORPHAN_MIN_AVG_BLOCK
            {
                let blocks = core.count_local(0, length);
                if blocks > 0 {
                    self.record_cached(key, length, byte_length, blocks);
                    adopted += 1;
                }
            }
            core.close();
        }
        adopted
    }

    fn adopt_orphan_batch(
        &self,
        store: &hypercore::storage::Store,
        discs: &[[u8; 32]],
        infos: &[Option<OrphanMeta>],
        known_system: &HashSet<[u8; 32]>,
        mut legacy_unnamed: Option<&mut Vec<([u8; 32], [u8; 32])>>,
        stats: &mut OrphanScanStats,
    ) -> u64 {
        let mut adopted = 0u64;
        for (idx, disc) in discs.iter().enumerate() {
            let Some(info) = infos.get(idx).and_then(|o| o.as_ref()) else {
                stats.no_info += 1;
                continue;
            };
            if info.named {
                stats.named += 1;
                continue;
            }
            if info.version < STORE_VERSION {
                stats.old_version += 1;
                if let Some(legacy) = legacy_unnamed.as_deref_mut()
                    && !info.writable
                    && let Some(key) = info.key
                {
                    legacy.push((*disc, key));
                }
                continue;
            }
            let Some(key) = info.key else {
                stats.no_info += 1;
                continue;
            };
            if info.length == 0 {
                stats.empty += 1;
                continue;
            }
            if self.is_owned_blob(&key) || self.is_held(&key) || self.inner.slot_set.contains(&key)
            {
                stats.tracked += 1;
                continue;
            }
            if known_system.contains(disc) {
                stats.system += 1;
                continue;
            }
            let scopes = self.inner.host.scopes_for_discovery(disc);
            if scopes
                .iter()
                .any(|s| s == "search" || s == "magnet-index" || s.starts_with("meta:"))
            {
                stats.scoped += 1;
                continue;
            }
            if info.writable {
                stats.authored += 1;
                continue;
            }
            if self.is_tracked_cache_core(&key) {
                stats.tracked += 1;
                continue;
            }
            let Some(core_stats) = read_core_stats_from_store(store, disc) else {
                stats.no_stats += 1;
                continue;
            };
            if core_stats.blocks == 0 || core_stats.length == 0 {
                stats.no_stats += 1;
                continue;
            }
            if core_stats.byte_length / core_stats.length < ORPHAN_MIN_AVG_BLOCK {
                stats.small_blocks += 1;
                continue;
            }
            if self.is_tracked_cache_core(&key) || self.is_held(&key) {
                continue;
            }
            self.record_cached(
                key,
                core_stats.length,
                core_stats.byte_length,
                core_stats.blocks,
            );
            adopted += 1;
        }
        adopted
    }

    fn is_tracked_cache_core(&self, key: &[u8; 32]) -> bool {
        lock(&self.inner.cores).map.contains_key(key)
            || lock(&self.inner.ledger).cached.contains_key(key)
    }

    fn meter(&self, key: [u8; 32], byte_length: u64, from: Option<[u8; 32]>) {
        let now = self.inner.host.now_ms() / 1000;
        let mut meters = lock(&self.inner.meters);
        if let Some((_, m)) = meters.iter_mut().find(|(k, _)| *k == key) {
            m.roll(now);
            m.buckets[(now % 10) as usize] += byte_length;
            if let Some(peer) = from {
                m.peers.insert(peer, now);
            }
            return;
        }
        if meters.len() >= 64 {
            meters.remove(0);
        }
        let mut m = Meter::new(now);
        m.buckets[(now % 10) as usize] += byte_length;
        if let Some(peer) = from {
            m.peers.insert(peer, now);
        }
        meters.push((key, m));
    }

    fn read_meter(&self, key: &[u8; 32]) -> (u64, u64) {
        let now = self.inner.host.now_ms() / 1000;
        let mut meters = lock(&self.inner.meters);
        let Some((_, m)) = meters.iter_mut().find(|(k, _)| k == key) else {
            return (0, 0);
        };
        m.roll(now);
        let sum: u64 = m.buckets.iter().sum();
        let rate_bps = ((sum as f64) / 10.0).round() as u64;
        (rate_bps, m.peers.len() as u64)
    }

    pub fn set_alternates(&self, group: Vec<CopyMember>) {
        let capped: Vec<CopyMember> = group.into_iter().take(8).collect();
        let mut alternates = lock(&self.inner.alternates);
        for member in &capped {
            let tag = format!("{}:{}", member.blobs, member.blob.block_offset);
            if let Some((_, slot)) = alternates.iter_mut().find(|(k, _)| *k == tag) {
                *slot = capped.clone();
                continue;
            }
            if alternates.len() >= 4096 {
                alternates.remove(0);
            }
            alternates.push((tag, capped.clone()));
        }
    }

    pub fn entry_health(
        &self,
        entry: &Announce,
        lan_peers_for: impl Fn(&[u8; 32]) -> u64,
    ) -> EntryHealth {
        let tag = format!("{}:{}", entry.blobs, entry.blob.block_offset);
        let serving = lock(&self.inner.failovers)
            .get(&tag)
            .map(|m| m.blobs.clone())
            .unwrap_or_else(|| entry.blobs.clone());
        let other_copies = lock(&self.inner.alternates)
            .iter()
            .find(|(k, _)| *k == tag)
            .map(|(_, group)| group.iter().filter(|b| b.blobs != entry.blobs).count() as u64)
            .unwrap_or(0);
        let using_other_copy = serving != entry.blobs;
        let Some(key) = parse_hex32(&serving) else {
            return EntryHealth {
                other_copies,
                using_other_copy,
                ..EntryHealth::default()
            };
        };
        let shared = self.inner.slot_set.contains(&key);
        let session = self
            .open_core(&key)
            .or_else(|| {
                lock(&self.inner.http_owned)
                    .get(&key)
                    .map(|h| h.session.clone())
            })
            .or_else(|| {
                self.inner
                    .slots
                    .iter()
                    .find(|s| s.key == key)
                    .map(|s| s.session.clone())
            });
        let Some(session) = session.filter(|s| !s.is_closed()) else {
            return EntryHealth {
                shared,
                other_copies,
                using_other_copy,
                ..EntryHealth::default()
            };
        };
        let peers = session.core().peer_count() as u64;
        let whole_peers = u64::from(
            peers > 0
                && session.length() > 0
                && session.remote_contiguous_length() >= session.length(),
        );
        let (rate_bps, sources) = self.read_meter(&key);
        // All read the serving core's own topic: after a failover, the lookup and the peers are
        // the other copy's.
        let discovered = self.inner.swarm.discovered_peers(&key);
        EntryHealth {
            open: true,
            shared,
            other_copies,
            using_other_copy,
            peers,
            whole_peers,
            discovery_settled: Some(self.inner.swarm.is_discovery_settled(&key)),
            discovering: Some(self.inner.swarm.is_looking_up(&key)),
            ranges_known: Some(ranges_known(peers, whole_peers, discovered.len())),
            lan_peers: lan_peers_for(&key),
            rate_bps,
            sources,
        }
    }

    fn whole_here(&self, session: &Session) -> bool {
        let len = session.length();
        len > 0 && self.local_blocks(session.key()) >= len
    }

    async fn wait_for_peer(session: &Session, wait: Duration) -> bool {
        if session.core().peer_count() > 0 {
            return true;
        }
        let mut events = session.events();
        if session.core().peer_count() > 0 {
            return true;
        }
        let fut = async {
            loop {
                match events.recv().await {
                    Ok(CoreEvent::PeerAdd) => return true,
                    Ok(CoreEvent::Close) | Err(_) => return false,
                    _ => {
                        if session.core().peer_count() > 0 {
                            return true;
                        }
                    }
                }
            }
        };
        tokio::time::timeout(wait, fut).await.unwrap_or(false)
    }

    async fn same_bytes(
        core: &Session,
        blob: &Blob,
        alt: &Session,
        alt_blob: &Blob,
    ) -> Option<bool> {
        let whole = |c: &Session, b: &Blob| {
            b.block_offset == 0 && c.length() > 0 && b.block_length == c.length()
        };
        if !whole(core, blob) || !core.has(core.length() - 1) {
            return None;
        }
        let verify = Duration::from_secs(10);
        let _ = tokio::time::timeout(verify, alt.update(Some(verify))).await;
        if alt.length() == 0 {
            return None;
        }
        if !whole(alt, alt_blob)
            || alt.length() != core.length()
            || alt_blob.byte_length != blob.byte_length
        {
            return None;
        }
        let (mine, theirs) = tokio::join!(
            tokio::time::timeout(verify, core.tree_hash(core.length())),
            tokio::time::timeout(verify, alt.tree_hash(alt.length()))
        );
        match (mine, theirs) {
            (Ok(Ok(m)), Ok(Ok(t))) => Some(m == t),
            _ => None,
        }
    }

    async fn pick_copy(&self, key: [u8; 32]) -> Option<[u8; 32]> {
        if self.inner.slot_set.contains(&key) {
            return None;
        }
        let hex_key = hex(&key);
        let tag = format!("{hex_key}:0");
        let (self_member, others): (CopyMember, Vec<CopyMember>) = {
            let alternates = lock(&self.inner.alternates);
            let (_, group) = alternates.iter().find(|(k, _)| *k == tag)?;
            let me = group.iter().find(|b| b.blobs == hex_key)?.clone();
            let rest = group
                .iter()
                .filter(|b| b.blobs != hex_key)
                .cloned()
                .collect::<Vec<_>>();
            if rest.is_empty() {
                return None;
            }
            (me, rest)
        };
        let core = self.open_core(&key).filter(|c| !c.is_closed())?;
        if self.whole_here(&core) {
            return None;
        }
        let current = lock(&self.inner.failovers).get(&tag).cloned();
        if let Some(current) = current {
            if let Some(alt_key) = parse_hex32(&current.blobs)
                && let Some(alt) = self.open_core(&alt_key).filter(|c| !c.is_closed())
                && (alt.core().peer_count() > 0 || self.whole_here(&alt))
            {
                return Some(alt_key);
            }
            lock(&self.inner.failovers).remove(&tag);
        }
        // While the listed core has peers, take its last block so a later failover can compute its
        // tree hash without them.
        if core.core().peer_count() > 0 && core.length() > 0 {
            let last = core.length() - 1;
            let bg = core.clone();
            tokio::spawn(async move {
                let _ = bg.get(last, GetOptions::default()).await;
            });
        }
        let peer_wait = Duration::from_secs(5);
        if Self::wait_for_peer(&core, peer_wait).await {
            return None;
        }
        if core.length() == 0 || !core.has(core.length() - 1) {
            return None;
        }
        for alt in others.into_iter().take(3) {
            let Some(alt_key) = parse_hex32(&alt.blobs) else {
                continue;
            };
            let pair = format!("{tag}>{}", alt.blobs);
            if lock(&self.inner.ledger).encrypted.contains_key(&alt_key)
                || lock(&self.inner.refused).contains(&pair)
            {
                continue;
            }
            let alt_owned = self.is_owned_blob(&alt_key);
            let alt_holds = self.holds_all(&alt_key);
            self.inner.swarm.want(alt_key, alt_owned, alt_holds);
            let Ok(alt_core) = self.blob_core(&alt_key).await else {
                continue;
            };
            let ready =
                self.whole_here(&alt_core) || Self::wait_for_peer(&alt_core, peer_wait).await;
            let same = if ready {
                Self::same_bytes(&core, &self_member.blob, &alt_core, &alt.blob).await
            } else {
                None
            };
            match same {
                Some(true) => {
                    lock(&self.inner.failovers).insert(tag, alt);
                    return Some(alt_key);
                }
                Some(false) => {
                    let mut refused = lock(&self.inner.refused);
                    if refused.len() >= 4096 {
                        refused.clear();
                    }
                    refused.insert(pair);
                }
                None => {}
            }
        }
        None
    }

    pub fn owned(&self, key: &[u8; 32]) -> Option<OwnedMeta> {
        lock(&self.inner.ledger).owned.get(key).copied()
    }

    pub fn owned_blobs(&self) -> HashMap<[u8; 32], OwnedMeta> {
        lock(&self.inner.ledger).owned.clone()
    }

    pub fn cached_blobs(&self) -> HashMap<[u8; 32], CachedMeta> {
        lock(&self.inner.ledger).cached.clone()
    }

    pub fn open_core(&self, key: &[u8; 32]) -> Option<Arc<Session>> {
        lock(&self.inner.cores)
            .map
            .get(key)
            .map(|e| e.session.clone())
    }

    pub fn open_core_keys(&self) -> Vec<[u8; 32]> {
        lock(&self.inner.cores).map.keys().copied().collect()
    }

    pub async fn inflight_blocks(&self) -> u64 {
        let sessions: Vec<_> = lock(&self.inner.cores)
            .map
            .values()
            .map(|entry| entry.session.clone())
            .collect();
        let mut count = 0;
        for session in sessions {
            count += session.core().inflight_requests().await as u64;
        }
        count
    }

    pub fn last_http_view_at(&self) -> u64 {
        self.inner.last_http_view_at.load(Ordering::Relaxed)
    }

    pub fn absent_disc(&self) -> HashSet<[u8; 32]> {
        lock(&self.inner.ledger).absent.clone()
    }

    pub fn clear_absent_disc(&self, discovery_key: &[u8; 32]) {
        lock(&self.inner.ledger).absent.remove(discovery_key);
    }

    /// `absentDisc.add`: the catalog proved this discovery key is not stored here.
    pub fn mark_absent(&self, discovery_key: &[u8; 32]) {
        lock(&self.inner.ledger).absent.insert(*discovery_key);
    }

    pub fn blob_disc(&self, key: &[u8; 32]) -> [u8; 32] {
        if let Some(d) = lock(&self.inner.ledger).discs.get(key) {
            return *d;
        }
        let d = hypercore::crypto::discovery_key(key);
        lock(&self.inner.ledger).discs.insert(*key, d);
        d
    }

    fn register_owned(&self, key: [u8; 32], meta: OwnedMeta) {
        let disc = hypercore::crypto::discovery_key(&key);
        {
            let mut ledger = lock(&self.inner.ledger);
            ledger.owned.insert(key, meta);
            ledger.owned_by_discovery.insert(disc, key);
        }
        self.inner.host.register_owned_disc(disc);
    }

    fn drop_owned(&self, key: &[u8; 32]) {
        let disc = hypercore::crypto::discovery_key(key);
        {
            let mut ledger = lock(&self.inner.ledger);
            ledger.owned.remove(key);
            ledger.owned_by_discovery.remove(&disc);
            ledger.cached.remove(key);
        }
        let http = lock(&self.inner.http_owned).remove(key);
        if let Some(rec) = http {
            rec.session.close();
        }
    }

    /// Order 0 is a film not touched in this run: only its time counts. Touches start at 2, so a
    /// pass that begins before the first one still sees it.
    fn load_lru(&self) {
        lock(&self.inner.ledger).next_use_seq = 1;
        let path = self.inner.storage.join("cache-lru.json");
        let Ok(text) = std::fs::read_to_string(&path) else {
            return;
        };
        let Ok(saved) = serde_json::from_str::<Map<String, Value>>(&text) else {
            return;
        };
        let mut ledger = lock(&self.inner.ledger);
        for (k, v) in saved {
            let Some(at) = v.as_u64() else { continue };
            if !is_hex64(&k) {
                continue;
            }
            let Some(key) = parse_hex32(&k) else { continue };
            ledger.last_used.insert(key, (at, 0));
        }
    }

    fn write_lru(&self) {
        let entries: Map<String, Value> = {
            let ledger = lock(&self.inner.ledger);
            let mut out = Map::new();
            for (key, (at, _)) in &ledger.last_used {
                out.insert(hex(key), Value::from(*at));
            }
            out
        };
        let path = self.inner.storage.join("cache-lru.json");
        let text = Value::Object(entries).to_string();
        write_private(&path, text.as_bytes());
    }

    fn touch_cached(&self, key: Option<[u8; 32]>) {
        let Some(key) = key else { return };
        if self.inner.host.closing() {
            return;
        }
        let at = self.inner.host.now_ms();
        {
            let mut ledger = lock(&self.inner.ledger);
            ledger.next_use_seq += 1;
            let seq = ledger.next_use_seq;
            ledger.last_used.insert(key, (at, seq));
        }
        self.schedule_lru_flush();
    }

    /// `recordCached`: the ledger entry the estimate reads for a core this node does not own.
    pub fn record_cached(&self, key: [u8; 32], length: u64, byte_length: u64, blocks: u64) {
        self.record_cached_with(key, length, byte_length, blocks, None);
    }

    fn record_cached_with(
        &self,
        key: [u8; 32],
        length: u64,
        byte_length: u64,
        blocks: u64,
        prev_slices: Option<HashMap<(u64, u64), u64>>,
    ) {
        if self.is_owned_blob(&key) {
            return;
        }
        let disc = hypercore::crypto::discovery_key(&key);
        let mut ledger = lock(&self.inner.ledger);
        let slices = prev_slices.unwrap_or_else(|| {
            ledger
                .cached
                .get(&key)
                .filter(|m| m.length == length && m.blocks == blocks)
                .map(|m| m.slices.clone())
                .unwrap_or_default()
        });
        ledger.cached.insert(
            key,
            CachedMeta {
                length,
                byte_length,
                blocks,
                slices,
            },
        );
        ledger.discs.entry(key).or_insert(disc);
        if blocks > 0 {
            ledger.cached_by_discovery.insert(disc, key);
        } else {
            ledger.cached_by_discovery.remove(&disc);
        }
    }

    /// `holdsAll`: this node has every block of a video's core, as the cache ledger counts them.
    pub fn holds_all(&self, key: &[u8; 32]) -> bool {
        lock(&self.inner.ledger)
            .cached
            .get(key)
            .is_some_and(|meta| meta.length > 0 && meta.blocks >= meta.length)
    }

    /// Resolve an announcement from this node's primary channel.
    pub fn resolve_video_key(&self, entry: &Announce) -> Option<[u8; 32]> {
        self.resolve_video_key_from(self.inner.channel.primary_key(), entry)
    }

    /// The catalog supplies the channel that signed the announcement, never a payload field.
    pub(super) fn resolve_video_key_from(
        &self,
        source: [u8; 32],
        entry: &Announce,
    ) -> Option<[u8; 32]> {
        let wrapped = entry.wrapped_key.as_ref()?;
        let epoch = entry.epoch.unwrap_or(1);
        let blobs = parse_hex32(&entry.blobs)?;
        {
            let ledger = lock(&self.inner.ledger);
            if let Some(key) = ledger.unlocked.get(&blobs) {
                let meta = ledger.encrypted.get(&blobs)?;
                return (meta.source == source
                    && meta.epoch == epoch
                    && meta.wrapped_key == *wrapped)
                    .then_some(*key);
            }
        }
        self.unlock_blob(
            blobs,
            EncryptedMeta {
                source,
                epoch,
                wrapped_key: wrapped.clone(),
            },
        )
    }

    fn unlock_blob(&self, blobs: [u8; 32], meta: EncryptedMeta) -> Option<[u8; 32]> {
        let source = hex(&meta.source);
        let unwrap = |key| {
            unwrap_video_key(&meta.wrapped_key, &key)?
                .as_slice()
                .try_into()
                .ok()
        };
        let key = self
            .inner
            .host
            .epoch_key(&source, meta.epoch)
            .and_then(unwrap)
            .or_else(|| {
                self.inner
                    .host
                    .access_key(&source, meta.epoch)
                    .and_then(unwrap)
            });
        let mut ledger = lock(&self.inner.ledger);
        // A concurrent lookup for a copied announcement must not replace a proven binding.
        if let Some(existing) = ledger.unlocked.get(&blobs) {
            return (ledger.encrypted.get(&blobs) == Some(&meta)).then_some(*existing);
        }
        ledger.encrypted.insert(blobs, meta);
        if let Some(key) = key {
            ledger.unlocked.insert(blobs, key);
        }
        key
    }

    /// The encryption key for a blob, if one was unwrapped already.
    pub fn resolve_blob_encryption_key(&self, key: &[u8; 32]) -> Option<[u8; 32]> {
        let (unlocked, meta) = {
            let ledger = lock(&self.inner.ledger);
            (
                ledger.unlocked.get(key).copied(),
                ledger.encrypted.get(key).cloned(),
            )
        };
        if let Some(k) = unlocked {
            return Some(k);
        }
        self.unlock_blob(*key, meta?)
    }

    fn is_warming(&self, key: &[u8; 32]) -> bool {
        let prefix = format!("{}:", hex(key));
        lock(&self.inner.warm)
            .ranges
            .iter()
            .any(|(tag, _)| tag.starts_with(&prefix))
    }

    fn forget_warm(&self, key: &[u8; 32]) {
        let prefix = format!("{}:", hex(key));
        let dropped: Vec<Vec<RequestBag>> = {
            let mut warm = lock(&self.inner.warm);
            let mut kept = Vec::with_capacity(warm.ranges.len());
            let mut dropped = Vec::new();
            for (tag, bags) in warm.ranges.drain(..) {
                if tag.starts_with(&prefix) {
                    dropped.push(bags);
                } else {
                    kept.push((tag, bags));
                }
            }
            warm.ranges = kept;
            dropped
        };
        for bags in dropped {
            destroy_bags(&bags);
        }
    }

    /// Opens a core session by key with this node's replication window and blob key.
    async fn open_key(&self, key: [u8; 32], inactive: bool) -> Result<Session, BlobsError> {
        let mut opts = StoreGetOptions::key(key);
        opts.inactive = inactive;
        opts.encryption_key = self.resolve_blob_encryption_key(&key);
        opts.inflight_range = self.inner.swarm.inflight_range();
        Ok(self.inner.store.get(opts).await?)
    }

    /// The per-core local block counter, with its download/append listener running on the
    /// core's open session. A core opened again after eviction is counted afresh from disk.
    ///
    /// Only a live mapped session can use the shared counter. Temporary readers count
    /// their range directly without creating a listener or taking over another session.
    async fn ensure_block_counter(&self, session: &Arc<Session>) -> Option<Arc<BlockCounter>> {
        let key = *session.key();
        let (counter, generation, mut events, mut owner) = {
            let cores = lock(&self.inner.cores);
            let generation = cores
                .map
                .get(&key)
                .filter(|e| Arc::ptr_eq(&e.session, session) && !session.is_closed())
                .map(|e| e.generation)?;
            let counter = lock(&self.inner.block_counts)
                .entry(key)
                .or_default()
                .clone();
            if *counter.owner.borrow() == generation {
                return Some(counter);
            }
            // Subscribe before the task runs: a close that lands first still reaches it as `Close`.
            let events = session.events();
            counter.owner.send_replace(generation);
            let owner = counter.owner.subscribe();
            counter.listeners.fetch_add(1, Ordering::AcqRel);
            (counter, generation, events, owner)
        };
        let guard = ListenerGuard(counter.clone());
        let blocks = session.count_local(0, session.length());
        if *counter.owner.borrow() == generation {
            counter.blocks.store(blocks, Ordering::Relaxed);
            lock(&counter.slices).clear();
        }
        let inner = self.inner.clone();
        let listener = session.clone();
        tokio::spawn(async move {
            let counter = guard.0.clone();
            let _guard = guard;
            loop {
                let event = tokio::select! {
                    event = events.recv() => match event {
                        Ok(event) => event,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    },
                    // A newer opening of this core took the count over, or the core was closed.
                    changed = owner.changed() => {
                        if changed.is_err() || *owner.borrow() != generation {
                            break;
                        }
                        continue;
                    }
                };
                // Finish any in-flight ledger write before eviction revokes ownership.
                let current = counter.owner.borrow();
                if *current != generation {
                    break;
                }
                match event {
                    CoreEvent::Download {
                        byte_length, from, ..
                    } => {
                        let blobs = Blobs::from_inner(inner.clone());
                        if let Some(peer) = from {
                            // `sourcePeers.add(from.remotePublicKey)`: this peer served blocks,
                            // so a `peartube/bulk-busy` claim from it counts.
                            blobs.remember_source_peer(peer);
                        }
                        counter.blocks.fetch_add(1, Ordering::Relaxed);
                        lock(&counter.slices).clear();
                        blobs.record_cached(
                            key,
                            listener.length(),
                            listener.byte_length(),
                            counter.blocks(),
                        );
                        drop(current);
                        blobs.touch_cached(Some(key));
                        blobs.meter(key, byte_length, from);
                        blobs.grew(&listener, byte_length);
                    }
                    CoreEvent::Append { .. } => {
                        let blocks = listener.count_local(0, listener.length());
                        counter.blocks.store(blocks, Ordering::Relaxed);
                        lock(&counter.slices).clear();
                        Blobs::from_inner(inner.clone()).record_cached(
                            key,
                            listener.length(),
                            listener.byte_length(),
                            blocks,
                        );
                    }
                    CoreEvent::Conflict { length, fork } => {
                        eprintln!(
                            "hypercore anomaly [conflict] key={} length={} fork={}",
                            hex(&key),
                            length,
                            fork
                        );
                    }
                    CoreEvent::VerificationError { from, message } => {
                        let peer = from
                            .as_ref()
                            .map(|k| hex(k))
                            .unwrap_or_else(|| "unknown".to_owned());
                        eprintln!(
                            "hypercore anomaly [verification-error] key={} peer={} message={}",
                            hex(&key),
                            peer,
                            message
                        );
                    }
                    CoreEvent::InvalidRequest {
                        from,
                        count,
                        message,
                    } => {
                        let peer = from
                            .as_ref()
                            .map(|k| hex(k))
                            .unwrap_or_else(|| "unknown".to_owned());
                        eprintln!(
                            "hypercore anomaly [invalid-request] key={} peer={} count={} message={}",
                            hex(&key),
                            peer,
                            count,
                            message
                        );
                    }
                    CoreEvent::Close => break,
                    _ => {}
                }
            }
        });
        Some(counter)
    }

    fn grew(&self, session: &Session, byte_length: u64) {
        // The HTTP server owns its request bag and has no before-wait callback. Check each
        // download, independently of the cap's growth step, and stop only that partial core.
        if self.media_download_blocked() {
            if let Some(streams) = lock(&self.inner.streams).clone()
                && session.count_local(0, session.length()) < session.length()
            {
                streams.abort_streams(Some(*session.key()), None);
            }
            return;
        }
        let (max, step, reached) = {
            let mut ceilings = lock(&self.inner.ceilings);
            ceilings.growth += if byte_length > 0 {
                byte_length
            } else {
                1 << 19
            };
            let max = ceilings.max_bytes;
            let step = ceiling_growth_step(max);
            let reached = ceilings.growth >= step;
            if reached {
                ceilings.growth = 0;
            }
            (max, step, reached)
        };
        let _ = step;
        if reached && (max > 0 || self.disk_below_reserve()) {
            self.schedule_ceiling(None);
        }
    }

    /// `syncBlockCounter`: recount the whole core and drop cached spans.
    pub async fn sync_block_counter(&self, session: &Session) {
        let blocks = session.count_local(0, session.length());
        let key = *session.key();
        if let Some(counter) = lock(&self.inner.block_counts).get(&key).cloned() {
            lock(&counter.slices).clear();
            counter.blocks.store(blocks, Ordering::Relaxed);
        }
    }

    /// Asks for a core's block count with a session the caller already holds, as `status()` does
    /// with the sessions of its snapshot of the open cores. Tests hand it a session that has since
    /// been evicted, to replay a snapshot that went stale.
    #[doc(hidden)]
    pub async fn local_blocks_with(&self, session: &Arc<Session>) -> u64 {
        self.ensure_block_counter(session).await;
        self.local_blocks(session.key())
    }

    /// The local block count for a core, as last observed.
    pub fn local_blocks(&self, key: &[u8; 32]) -> u64 {
        lock(&self.inner.block_counts)
            .get(key)
            .map(|c| c.blocks())
            .unwrap_or(0)
    }

    /// `hydrateOwned`: registers every core this writer announced that is already on disk.
    pub async fn hydrate_owned(&self) -> Result<(), BlobsError> {
        let channel = &self.inner.channel;
        let writer_hex = hex(&channel.local_writer());
        let mut candidates: Vec<[u8; 32]> = Vec::new();
        let mut seen = HashSet::new();
        for (raw_key, value) in channel
            .entries()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?
        {
            let key = String::from_utf8_lossy(&raw_key).into_owned();
            if key.starts_with("source/") {
                channel.mark_has_entries();
                continue;
            }
            if is_system_view_key(&key) {
                continue;
            }
            channel.mark_has_entries();
            let Some(op) = decode_op(&value) else {
                continue;
            };
            if op.get("type").and_then(Value::as_str) != Some("announce") {
                continue;
            }
            let Some(announce) = announce_from_op(&op) else {
                continue;
            };
            if !super::catalog::is_streamable_announce(&announce) {
                continue;
            }
            if announce.wrapped_key.is_some() {
                self.resolve_video_key(&announce);
            }
            let Some(blobs) = parse_hex32(&announce.blobs) else {
                continue;
            };
            self.inner.host.register_channel_blob_key(blobs);
            if key.split('/').nth(1) == Some(&writer_hex)
                && !self.inner.slot_set.contains(&blobs)
                && seen.insert(blobs)
            {
                candidates.push(blobs);
            }
        }
        channel.sync_writer_cores().await;
        for key in candidates {
            if self.is_owned_blob(&key) {
                continue;
            }
            let session = match self.open_key(key, true).await {
                Ok(session) => session,
                Err(_) => continue,
            };
            if session.writable() && session.length() > 0 {
                self.register_owned(
                    key,
                    OwnedMeta {
                        length: session.length(),
                        byte_length: session.byte_length(),
                    },
                );
            }
            session.close();
        }
        self.inner.swarm.wake_lan_demand();
        Ok(())
    }

    /// `adoptOwned(op)`: an announce of another channel in this store whose blob core this device
    /// wrote becomes owned here, so it plays with no byte copied. `false` when the core is not a
    /// written core of this store; an error when the core does not open, as the app's `ready()`
    /// throws.
    pub async fn adopt_owned(&self, entry: &Announce) -> Result<bool, BlobsError> {
        let Some(key) = parse_hex32(&entry.blobs) else {
            return Ok(false);
        };
        self.inner.host.register_channel_blob_key(key);
        if entry.wrapped_key.is_some() {
            self.resolve_video_key(entry);
        }
        if self.is_owned_blob(&key) {
            return Ok(true);
        }
        let session = self.open_key(key, true).await?;
        let owned = session.writable() && session.length() > 0;
        if owned {
            self.register_owned(
                key,
                OwnedMeta {
                    length: session.length(),
                    byte_length: session.byte_length(),
                },
            );
            self.inner.swarm.announce(key);
        }
        session.close();
        Ok(owned)
    }

    /// `onCoreWake`: remembers a core without keeping a session alive.
    pub fn on_core_wake(&self, core: &hypercore::Core) {
        if self.inner.host.closing() {
            return;
        }
        let disc = *core.discovery_key();
        // Corestore already keeps cores with peers alive; a session here would prevent GC.
        lock(&self.inner.ledger).absent.remove(&disc);
    }

    /// Starts the store watcher that feeds [`Blobs::on_core_wake`].
    pub fn watch_store(&self) -> tokio::task::JoinHandle<()> {
        let mut opened = self.inner.store.watch();
        let blobs = self.clone();
        tokio::spawn(async move {
            while let Some(core) = opened.recv().await {
                blobs.on_core_wake(&core);
            }
        })
    }

    /// The open session for a core, opening it and keeping the ledger and ceiling honest.
    pub async fn blob_core(&self, key: &[u8; 32]) -> Result<Arc<Session>, BlobsError> {
        let existing = {
            let mut cores = lock(&self.inner.cores);
            cores.next_seq += 1;
            let seq = cores.next_seq;
            cores.map.get_mut(key).map(|entry| {
                entry.seq = seq;
                entry.session.clone()
            })
        };
        let session = match existing {
            Some(session) => session,
            None => {
                let slot = self
                    .inner
                    .slots
                    .iter()
                    .find(|s| &s.key == key)
                    .map(|s| s.session.clone());
                let session = match slot {
                    Some(session) => session,
                    None => {
                        let session = Arc::new(self.open_key(*key, false).await?);
                        self.inner.host.register_blob_core(session.core(), *key);
                        session
                    }
                };
                let mut cores = lock(&self.inner.cores);
                cores.next_seq += 1;
                let seq = cores.next_seq;
                // Another request opened this core while this one awaited its open: share that session, and close
                // this one now. Eviction closes only the session in the map, so a second one would stay open.
                if let Some(entry) = cores.map.get_mut(key) {
                    entry.seq = seq;
                    let winner = entry.session.clone();
                    drop(cores);
                    if !Arc::ptr_eq(&winner, &session) {
                        session.close();
                    }
                    winner
                } else {
                    cores.map.insert(
                        *key,
                        CoreEntry {
                            session: session.clone(),
                            seq,
                            generation: seq,
                        },
                    );
                    session
                }
            }
        };
        self.ensure_block_counter(&session).await;
        self.record_cached(
            *key,
            session.length(),
            session.byte_length(),
            self.local_blocks(key),
        );
        self.touch_cached(Some(*key));
        self.evict_idle_blob_cores(Some(*key));
        self.schedule_ceiling(Some(*key));
        Ok(session)
    }

    // The stream registry names the requested key. On failover, the serving core
    // instead has a resolver or ByteStream session in addition to our own.
    fn has_reader(session: &Session) -> bool {
        session.core().session_count() > 1
    }

    fn evict_idle_blob_cores(&self, keep: Option<[u8; 32]>) {
        let cap = if self.inner.worklet {
            MAX_OPEN_CORES_WORKLET
        } else {
            MAX_OPEN_CORES
        };
        let limit = self.inner.slot_set.len() + cap;
        let (_, streaming) = self.combined_stream_state();
        let mut victims = Vec::new();
        {
            let cores = lock(&self.inner.cores);
            if cores.map.len() <= limit {
                return;
            }
            let mut ordered: Vec<(&[u8; 32], &CoreEntry)> = cores.map.iter().collect();
            ordered.sort_by_key(|(_, e)| e.seq);
            for (key, entry) in ordered {
                if cores.map.len() - victims.len() <= limit {
                    break;
                }
                if Some(*key) == keep
                    || self.inner.slot_set.contains(key)
                    || streaming.contains(key)
                    || Self::has_reader(&entry.session)
                {
                    continue;
                }
                if self.is_warming(key) {
                    continue;
                }
                victims.push((*key, entry.generation));
            }
        }
        for (key, generation) in victims {
            self.close_core(&key, Some(generation));
        }
    }

    /// Takes a core out of the open-core map and closes its session. Its counter's listener stops
    /// now, unless a newer opening already owns the counter.
    fn close_open_core(&self, key: &[u8; 32]) {
        self.close_core(key, None);
    }

    fn close_core(&self, key: &[u8; 32], eviction: Option<u64>) {
        let closed = {
            let mut cores = lock(&self.inner.cores);
            if let Some(generation) = eviction
                && !cores.map.get(key).is_some_and(|entry| {
                    entry.generation == generation && !Self::has_reader(&entry.session)
                })
            {
                return;
            }
            let closed = cores.map.remove(key);
            if let Some(entry) = &closed
                && let Some(counter) = lock(&self.inner.block_counts).get(key)
            {
                counter
                    .owner
                    .send_if_modified(|g| std::mem::replace(g, 0) == entry.generation);
            }
            // Download events may still be queued. Replace the estimate with committed
            // blocks, never add them to the listener count. Clear paths discard the data.
            if eviction.is_some()
                && let Some(entry) = &closed
            {
                let session = &entry.session;
                session.close();
                let length = session.length();
                let blocks = session.count_local(0, length);
                self.record_cached_with(
                    *key,
                    length,
                    session.byte_length(),
                    blocks,
                    Some(HashMap::new()),
                );
                return;
            }
            closed
        };
        if let Some(entry) = closed {
            entry.session.close();
        }
    }

    /// `entryCachedBytes`: how much of one entry is on disk, from the counter or the ledger.
    pub async fn entry_cached_bytes(&self, core: Option<&Arc<Session>>, entry: &Announce) -> u64 {
        self.entry_usage(core, entry).await.bytes
    }

    pub(super) async fn entry_usage(
        &self,
        core: Option<&Arc<Session>>,
        entry: &Announce,
    ) -> super::catalog::EntryUsage {
        let mut usage = super::catalog::EntryUsage::default();
        usage.bytes = self.count_entry(core, entry, &mut usage).await;
        usage
    }

    async fn count_entry(
        &self,
        core: Option<&Arc<Session>>,
        entry: &Announce,
        usage: &mut super::catalog::EntryUsage,
    ) -> u64 {
        let block_offset = entry.blob.block_offset;
        let block_length = entry.blob.block_length;
        if block_length == 0 {
            return 0;
        }
        if let Some(session) = core.filter(|c| !c.is_closed()) {
            if session.length() <= block_offset {
                return 0;
            }
            let len = block_length.min(session.length() - block_offset);
            let Some(counter) = self.ensure_block_counter(session).await else {
                let blocks = session.count_local(block_offset, block_offset + len);
                usage.blocks = blocks;
                usage.length = session.length();
                usage.byte_length = session.byte_length();
                return entry.size.min(scaled(blocks, block_length, entry.size));
            };
            if counter.blocks() == 0 {
                return 0;
            }
            let whole = block_offset == 0 && len >= session.length();
            let mut blocks = if whole {
                Some(counter.blocks())
            } else {
                lock(&counter.slices).get(&(block_offset, len)).copied()
            };
            if blocks.is_none() {
                let counted = session.count_local(block_offset, block_offset + len);
                counter.remember((block_offset, len), counted);
                blocks = Some(counted);
            }
            let blocks = blocks.unwrap_or(0);
            if blocks == 0 {
                return 0;
            }
            usage.blocks = blocks;
            usage.length = session.length();
            usage.byte_length = session.byte_length();
            return if blocks >= block_length {
                entry.size
            } else {
                entry.size.min(scaled(blocks, block_length, entry.size))
            };
        }
        let key = match parse_hex32(&entry.blobs) {
            Some(key) => key,
            None => return 0,
        };
        let meta = lock(&self.inner.ledger).cached.get(&key).cloned();
        let Some(meta) = meta else { return 0 };
        if meta.blocks == 0 || meta.length <= block_offset {
            return 0;
        }
        let len = block_length.min(meta.length - block_offset);
        let tag = (block_offset, len);
        let mut blocks = if meta.blocks >= meta.length {
            Some(len)
        } else if block_offset == 0 && len >= meta.length {
            Some(meta.blocks)
        } else {
            meta.slices.get(&tag).copied()
        };
        if blocks.is_none() {
            let temporary = self.open_key(key, true).await.ok();
            let counted = match temporary.as_ref() {
                Some(session) => session.count_local(block_offset, block_offset + len),
                None => 0,
            };
            if let Some(session) = temporary {
                session.close();
            }
            let mut ledger = lock(&self.inner.ledger);
            if let Some(m) = ledger.cached.get_mut(&key) {
                if m.slices.len() >= MAX_SLICES {
                    m.slices.clear();
                }
                m.slices.insert(tag, counted);
            }
            blocks = Some(counted);
        }
        let blocks = blocks.unwrap_or(0);
        if blocks == 0 {
            return 0;
        }
        usage.blocks = blocks;
        usage.length = meta.length;
        usage.byte_length = meta.byte_length;
        if blocks >= block_length {
            entry.size
        } else {
            entry.size.min(scaled(blocks, block_length, entry.size))
        }
    }

    /// `gcStorage`: flush, compact and report what the database gave back.
    pub async fn gc_storage(&self, full: bool, streaming: bool) -> StorageGc {
        self.gc_storage_ranges(&[], full, streaming).await
    }

    /// Flushes and compacts either targeted `(data_pointer, start_block, end_block)` ranges
    /// or the full column family (when `full` is true or `ranges` has no valid span).
    async fn gc_storage_ranges(
        &self,
        ranges: &[(u64, u64, u64)],
        full: bool,
        streaming: bool,
    ) -> StorageGc {
        let _queue = self.inner.gc_queue.lock().await;
        if self.inner.host.closing() {
            return StorageGc {
                before_bytes: 0,
                after_bytes: 0,
                reclaimed_bytes: 0,
            };
        }
        self.inner.pending_gc.store(false, Ordering::Release);
        let before = self.inner.host.db_disk_bytes();
        self.inner.host.flush().await;
        if !self.inner.host.closing() {
            let has_local_blobs = {
                let ledger = lock(&self.inner.ledger);
                !ledger.owned.is_empty() || ledger.cached.values().any(|meta| meta.blocks > 0)
            } || !lock(&self.inner.kept).keys.is_empty()
                || !lock(&self.inner.pins).by_blob.is_empty()
                || self
                    .inner
                    .slots
                    .iter()
                    .any(|s| self.local_blocks(&s.key) > 0);
            let policy = Compact {
                full,
                streaming,
                has_local_blobs,
            };
            let targeted: Vec<(u64, u64, u64)> = if full {
                Vec::new()
            } else {
                ranges
                    .iter()
                    .copied()
                    .filter(|&(_, start, end)| end > start)
                    .collect()
            };
            if !targeted.is_empty() {
                for (data_pointer, start_block, end_block) in targeted {
                    if self.inner.host.closing() {
                        break;
                    }
                    self.inner
                        .host
                        .compact_core_blocks(data_pointer, start_block, end_block, policy)
                        .await;
                }
            } else {
                self.inner.host.compact(policy).await;
            }
        }
        let after = self.inner.host.db_disk_bytes();
        StorageGc {
            before_bytes: before,
            after_bytes: after,
            reclaimed_bytes: before.saturating_sub(after),
        }
    }

    /// Whether any channel op or direct watch still points at this blob.
    pub async fn has_live_blob_reference(
        &self,
        key: &[u8; 32],
        block_offset: Option<u64>,
    ) -> Result<bool, BlobsError> {
        let hex_key = hex(key);
        let matches = |announce: &Announce| {
            announce.blobs == hex_key
                && block_offset.is_none_or(|offset| announce.blob.block_offset == offset)
        };
        let channel = &self.inner.channel;
        channel
            .update()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?;
        for (raw_key, value) in channel
            .entries()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?
        {
            let view_key = String::from_utf8_lossy(&raw_key);
            if is_system_view_key(&view_key) {
                continue;
            }
            let Some(op) = decode_op(&value) else {
                continue;
            };
            let Some(announce) = announce_from_op(&op) else {
                continue;
            };
            if matches(&announce) {
                return Ok(true);
            }
        }
        for announce in self.inner.host.ephemeral_announces().await {
            if matches(&announce) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `purgeBeacon` on video removal: a HiveRelay's beacon core is named by alias, and it is
    /// purged by the discovery key the alias points at, never by hashing the alias name again.
    /// The purge is forced, as in `blobs.js`: a beacon core another session still holds goes too.
    fn purge_beacon(&self, key: &[u8; 32]) {
        let store = self.inner.store.clone();
        let alias = hypercore::storage::Alias {
            namespace: *store.namespace_key(),
            name: format!("hiverelay-beacon-{}", &hex(key)[..16]),
        };
        tokio::spawn(async move {
            if let Ok(Some(discovery)) = store.storage().get_alias(&alias) {
                let _ = store.purge_with(&discovery, true).await;
            }
        });
    }

    /// Drops a per-video core no entry points at any more, or clears a slot's span.
    pub async fn gc_unreferenced_slot_blob(&self, entry: &Announce) -> Result<(), BlobsError> {
        let Some(key) = parse_hex32(&entry.blobs) else {
            return Ok(());
        };
        if entry.blob.block_length == 0 && entry.blob.byte_length != 0 {
            return Ok(());
        }
        let _gate = self.hex_gate(key).lock_owned().await;
        if self.is_owned_blob(&key) && !self.inner.slot_set.contains(&key) {
            // A follower that streamed this video asks for its core again while it goes; under
            // the hold no peer's request opens the half-deleted storage.
            let hold = self.inner.swarm.hold_core(key).await;
            if self.has_live_blob_reference(&key, None).await? {
                return Ok(());
            }
            self.forget_warm(&key);
            self.inner.swarm.leave(key);
            self.drop_owned(&key);
            self.close_open_core(&key);
            let victim = self.open_key(key, true).await?;
            let dp = victim.core().storage().data_pointer();
            let len = victim.length();
            self.inner.store.purge(victim.discovery_key()).await?;
            victim.close();
            drop(hold);
            self.purge_beacon(&key);
            if len > 0 {
                self.gc_storage_ranges(&[(dp, 0, len)], false, false).await;
            } else {
                self.gc_storage(false, false).await;
            }
            return Ok(());
        }
        if !self.inner.slot_set.contains(&key) || entry.blob.block_length == 0 {
            return Ok(());
        }
        if self
            .has_live_blob_reference(&key, Some(entry.blob.block_offset))
            .await?
        {
            return Ok(());
        }
        let slot = self
            .inner
            .slots
            .iter()
            .find(|s| s.key == key)
            .map(|s| s.session.clone());
        let Some(slot) = slot else { return Ok(()) };
        let end = slot
            .length()
            .min(entry.blob.block_offset + entry.blob.block_length);
        if end > entry.blob.block_offset {
            let dp = slot.core().storage().data_pointer();
            slot.clear(entry.blob.block_offset, end).await?;
            self.gc_storage_ranges(&[(dp, entry.blob.block_offset, end)], false, false)
                .await;
        }
        Ok(())
    }

    /// Drains spent blocks behind the playhead, oldest first, and reclaims the space once.
    pub async fn evict_behind(&self, key: &[u8; 32], blob: BlobId, opts: EvictOptions) -> u64 {
        let film = self.films(key).into_iter().find(|f| f.position.is_some());
        self.evict_behind_film(key, blob, opts, film.map(|film| film.handle))
            .await
    }

    /// `film` is the handle of the player whose place `opts` holds, if it is one of the app.
    async fn evict_behind_film(
        &self,
        key: &[u8; 32],
        blob: BlobId,
        opts: EvictOptions,
        film: Option<u64>,
    ) -> u64 {
        if blob.block_length <= 16
            || self.is_owned_blob(key)
            || !self.settle_kept(false).await
            || self.is_held(key)
        {
            return 0;
        }
        let _gate = self.hex_gate(*key).lock_owned().await;
        let Some(session) = self.open_core(key).filter(|s| !s.is_closed()) else {
            return 0;
        };
        // Asked again before each clear: a save or a second player may start in between, or the
        // player may close.
        let keeps_all = || {
            film.is_some_and(|handle| !self.films(key).iter().any(|f| f.handle == handle))
                || self.is_owned_blob(key)
                || self.is_held(key)
                || lock(&self.inner.pending_keep).contains(key)
                || self.is_shared(key)
                || session.writable()
        };
        if keeps_all() {
            return 0;
        }
        let bs = 4096.max(
            (if blob.byte_length > 0 {
                blob.byte_length
            } else {
                BLOB_BLOCK_SIZE
            })
            .div_ceil(blob.block_length.max(1)),
        );
        let playhead = blob.block_offset + opts.playhead_byte / bs;
        let keep_blocks = 16.max(opts.keep_behind_bytes.div_ceil(bs));
        let head_guard = blob.block_offset + 8.max((4 * 1024 * 1024u64).div_ceil(bs));
        let tail_guard = (blob.block_offset + blob.block_length)
            .saturating_sub(4.max((2 * 1024 * 1024u64).div_ceil(bs)));
        let clear_to = head_guard.max(
            tail_guard
                .min(session.length())
                .min(playhead.saturating_sub(keep_blocks)),
        );
        // The player may have gone back since `playhead_byte`.
        let is_needed = |end: u64| {
            self.films(key).iter().any(|film| {
                film.position.is_some_and(|at| {
                    (film.blob.block_offset + at / bs).saturating_sub(keep_blocks) < end
                })
            })
        };
        let mut cleared = 0u64;
        let mut cleared_ranges: Vec<(u64, u64, u64)> = Vec::new();
        let data_pointer = session.core().storage().data_pointer();
        if let Some(ahead) = opts.keep_ahead_bytes {
            let start = head_guard.max(playhead.saturating_add(ahead.div_ceil(bs)));
            let end = tail_guard.min(session.length());
            if start < end {
                let blocks = session.count_local(start, end);
                if blocks > 0 && session.clear(start, end).await.is_ok() {
                    cleared += blocks;
                    cleared_ranges.push((data_pointer, start, end));
                }
            }
        }
        let max_blocks = 1.max((32 * 1024 * 1024u64) / bs);
        let hint = clear_to.min(
            head_guard.max(
                lock(&self.inner.evicted_to)
                    .get(key)
                    .copied()
                    .unwrap_or(head_guard),
            ),
        );
        let mut start = if hint > head_guard && session.count_local(head_guard, hint) > 0 {
            head_guard
        } else {
            hint
        };
        let mut behind_range: Option<(u64, u64)> = None;
        while start < clear_to
            && !self.inner.host.closing()
            && !keeps_all()
            && opts.max_bytes.is_none_or(|max| cleared * bs < max)
        {
            let end = clear_to.min(start + max_blocks);
            let blocks = session.count_local(start, end);
            if blocks > 0 {
                if is_needed(end) || session.clear(start, end).await.is_err() {
                    break;
                }
                behind_range = Some(match behind_range {
                    Some((s, e)) => (s.min(start), e.max(end)),
                    None => (start, end),
                });
            }
            cleared += blocks;
            start = end;
        }
        if let Some((s, e)) = behind_range {
            cleared_ranges.push((data_pointer, s, e));
        }
        lock(&self.inner.evicted_to).insert(*key, start.min(clear_to));
        if cleared == 0 {
            return 0;
        }
        self.sync_block_counter(&session).await;
        self.record_cached(
            *key,
            session.length(),
            session.byte_length(),
            self.local_blocks(key),
        );
        self.gc_storage_ranges(&cleared_ranges, false, true)
            .await
            .reclaimed_bytes
    }

    pub(crate) fn downloads_incomplete(&self) -> bool {
        !lock(&self.inner.pins).complete()
    }

    /// No eviction is possible until downloads are known. Healthy reads never stat the disk.
    pub(crate) fn media_download_blocked(&self) -> bool {
        if !self.downloads_incomplete() || !self.disk_below_reserve() {
            return false;
        }
        self.stop_warming();
        true
    }

    /// A new film is refused with less than one block of room, so cleanup starts at that line too.
    fn disk_below_reserve(&self) -> bool {
        self.cache_floor_bytes()
            .is_some_and(|room| room < BLOB_BLOCK_SIZE)
    }

    fn cache_floor_bytes(&self) -> Option<u64> {
        self.inner
            .host
            .free_bytes()
            .map(|bytes| bytes.saturating_sub(CACHE_DISK_RESERVE))
    }

    pub async fn cache_room_bytes(&self) -> u64 {
        let floor = self.cache_floor_bytes().unwrap_or(u64::MAX);
        let limit = self.cache_max_bytes();
        // An incomplete list counts downloads as cache, but cleanup cannot free them.
        // Use the in-memory state on the playback path and always keep the disk reserve.
        if floor == 0 || limit == 0 || self.downloads_incomplete() {
            return floor;
        }
        floor.min(limit.saturating_sub(self.cached_total_bytes().await))
    }

    /// The one estimate the ceiling and `status()` share.
    pub async fn cached_total_bytes(&self) -> u64 {
        let mut total = 0u64;
        let open: Vec<([u8; 32], Arc<Session>)> = {
            let cores = lock(&self.inner.cores);
            cores
                .map
                .iter()
                .filter(|(_, e)| !e.session.is_closed())
                .map(|(k, e)| (*k, e.session.clone()))
                .collect()
        };
        for (key, session) in open {
            if self.is_owned_blob(&key)
                || self.is_held(&key)
                || session.length() == 0
                || session.byte_length() == 0
            {
                continue;
            }
            self.ensure_block_counter(&session).await;
            let cores = lock(&self.inner.cores);
            if !cores
                .map
                .get(&key)
                .is_some_and(|e| Arc::ptr_eq(&e.session, &session))
            {
                continue;
            }
            let blocks = self.local_blocks(&key);
            self.record_cached(key, session.length(), session.byte_length(), blocks);
            if blocks > 0 {
                total += session.byte_length().min(scaled(
                    blocks,
                    session.length(),
                    session.byte_length(),
                ));
            }
        }
        let closed: Vec<([u8; 32], CachedMeta)> = {
            let cores = lock(&self.inner.cores);
            lock(&self.inner.ledger)
                .cached
                .iter()
                .filter(|(key, _)| !cores.map.contains_key(*key))
                .map(|(key, meta)| (*key, meta.clone()))
                .collect()
        };
        for (key, meta) in closed {
            if self.is_owned_blob(&key)
                || self.is_held(&key)
                || meta.blocks == 0
                || meta.length == 0
                || meta.byte_length == 0
            {
                continue;
            }
            total += meta
                .byte_length
                .min(scaled(meta.blocks, meta.length, meta.byte_length));
        }
        total
    }

    /// `clearBlobHex`: closes the session, clears every block and fixes the ledger.
    pub async fn clear_blob_hex(&self, key: &[u8; 32]) -> u64 {
        self.clear_blob_hex_guarded(key, None, false, 0).await.0
    }

    async fn clear_blob_hex_guarded(
        &self,
        key: &[u8; 32],
        keep_blobs_hex: Option<[u8; 32]>,
        check_active: bool,
        max_touch_seq: u64,
    ) -> (u64, Option<(u64, u64, u64)>) {
        if self.inner.host.closing()
            || self.is_owned_blob(key)
            || !self.settle_kept(false).await
            || self.is_held(key)
            || Some(*key) == keep_blobs_hex
            || lock(&self.inner.pending_keep).contains(key)
        {
            return (0, None);
        }
        let _gate = self.hex_gate(*key).lock_owned().await;
        if self.inner.host.closing()
            || self.inner.store.store().is_closed()
            || self.is_owned_blob(key)
            || self.is_held(key)
            || Some(*key) == keep_blobs_hex
            || lock(&self.inner.pending_keep).contains(key)
        {
            return (0, None);
        }
        if max_touch_seq > 0 {
            let seq = lock(&self.inner.ledger)
                .last_used
                .get(key)
                .map(|(_, seq)| *seq)
                .unwrap_or(0);
            if seq > max_touch_seq {
                return (0, None);
            }
        }
        if check_active
            && (self.combined_stream_state().1.contains(key)
                || self.is_tracked(key)
                || self.is_warming(key)
                || self.open_core(key).is_some_and(|s| Self::has_reader(&s)))
        {
            return (0, None);
        }
        let is_slot = self.inner.slot_set.contains(key);
        if !is_slot {
            self.close_open_core(key);
            // Pre-check storage metadata so stale keys never create ghost cores on disk.
            let disc = self.blob_disc(key);
            let info_opts = InfoOptions {
                auth: false,
                head: true,
                hints: false,
            };
            let Ok(infos) = self.inner.store.store().get_infos(&[disc], info_opts) else {
                return (0, None);
            };
            let Some(info) = infos.into_iter().next().flatten() else {
                self.prune_stale_cache_entry(key);
                return (0, None);
            };
            if info.core.version >= STORE_VERSION
                && info.head.as_ref().is_none_or(|h| h.length == 0)
            {
                self.prune_stale_cache_entry(key);
                return (0, None);
            }
        }
        let core = if is_slot {
            self.open_core(key)
        } else {
            self.open_key(*key, true).await.ok().map(Arc::new)
        };
        let Some(core) = core else { return (0, None) };
        if check_active && Self::has_reader(&core) {
            if !is_slot {
                core.close();
            }
            return (0, None);
        }
        let dp = core.core().storage().data_pointer();
        let len = core.length();
        let result = self.clear_open_core(key, &core, is_slot).await;
        if !is_slot {
            core.close();
        }
        let range = (result > 0 && len > 0).then_some((dp, 0, len));
        (result, range)
    }

    async fn clear_open_core(&self, key: &[u8; 32], core: &Arc<Session>, is_slot: bool) -> u64 {
        if core.writable() || self.is_owned_blob(key) || self.is_held(key) {
            return 0;
        }
        if core.length() == 0 {
            self.prune_stale_cache_entry(key);
            return 0;
        }
        let blocks = if is_slot {
            self.ensure_block_counter(core).await;
            self.sync_block_counter(core).await;
            self.local_blocks(key)
        } else {
            core.count_local(0, core.length())
        };
        let mut cleared = 0u64;
        if blocks > 0 {
            cleared = core
                .byte_length()
                .min(scaled(blocks, core.length(), core.byte_length()));
            lock(&self.inner.clearing_hex).insert(*key);
            let _ = core.clear(0, core.length()).await;
            lock(&self.inner.clearing_hex).remove(key);
            if is_slot {
                self.sync_block_counter(core).await;
            }
        }
        if let Some(counter) = lock(&self.inner.block_counts).get(key).cloned() {
            counter.blocks.store(0, Ordering::Relaxed);
            lock(&counter.slices).clear();
        }
        self.record_cached(*key, core.length(), core.byte_length(), 0);
        if !self.is_held(key) && lock(&self.inner.ledger).last_used.remove(key).is_some() {
            self.schedule_lru_flush();
        }
        cleared
    }

    fn protected_blob_bytes(&self) -> u64 {
        let mut total = 0u64;
        {
            let ledger = lock(&self.inner.ledger);
            for meta in ledger.owned.values() {
                total = total.saturating_add(meta.byte_length);
            }
        }
        total.saturating_add(self.held_total_bytes())
    }

    pub async fn enforce_cache_ceiling(&self, keep_hex: Option<[u8; 32]>) -> CacheCeiling {
        self.run_ceiling(keep_hex, &HashSet::new()).await
    }

    /// Runs one ceiling pass; serialised, so two passes never fight over the same victims. A film
    /// in `closed` was read recently, but its player is gone.
    async fn run_ceiling(
        &self,
        keep_hex: Option<[u8; 32]>,
        closed: &HashSet<[u8; 32]>,
    ) -> CacheCeiling {
        let _pass = self.inner.ceiling_pass.lock().await;
        let _ = self.hydrate_cached_lru().await;
        let _ = self.adopt_orphan_cores(false).await;
        let known = self.settle_kept(false).await;
        let budget = self.cache_max_bytes();
        let mut total = self.cached_total_bytes().await;
        if !known {
            return CacheCeiling {
                evicted: 0,
                cached_bytes: total,
            };
        }
        // Even when a relay sets cacheMaxBytes=0, never let foreign cached slices choke the disk below CACHE_DISK_RESERVE and brick RocksDB with ENOSPC.
        let free = self.inner.host.free_bytes().unwrap_or(u64::MAX);
        if budget == 0 && !self.disk_below_reserve() {
            return CacheCeiling {
                evicted: 0,
                cached_bytes: total,
            };
        }
        // Inside the reserve this is less than the cache holds, also when the cache is under budget.
        let disk_limit = total
            .saturating_add(free)
            .saturating_sub(CACHE_DISK_RESERVE + BLOB_BLOCK_SIZE);
        // Room for one block has to stay, as on the disk: without it a new film is refused.
        let limit = if budget > 0 {
            budget.saturating_sub(BLOB_BLOCK_SIZE).min(disk_limit)
        } else {
            disk_limit
        };
        let target = limit / 10 * 9;
        let streaming = self.combined_stream_state().1;
        let is_streaming = !streaming.is_empty();
        let disk_critical = self.disk_below_reserve();
        let protected = self.protected_blob_bytes();
        let mut disk_excess = 0u64;
        if total <= limit {
            let disk_cache = self.inner.host.db_disk_bytes().saturating_sub(protected);
            if disk_cache <= limit {
                return CacheCeiling {
                    evicted: 0,
                    cached_bytes: total,
                };
            }
            if should_defer_streaming_gc(is_streaming, disk_critical, disk_cache, limit) {
                self.inner.pending_gc.store(true, Ordering::Release);
                return CacheCeiling {
                    evicted: 0,
                    cached_bytes: total,
                };
            }
            // Logical cache is under budget, but on-disk DB size exceeds the budget (for example
            // from uncompacted BlobDB garbage or uncounted cores). Compact first to reclaim dead
            // `.blob` files; if still over budget, evict enough live cached bytes to bring disk
            // usage back under target.
            self.gc_storage(false, is_streaming).await;
            let disk_after = self.inner.host.db_disk_bytes().saturating_sub(protected);
            if disk_after <= limit {
                self.inner.host.update();
                return CacheCeiling {
                    evicted: 0,
                    cached_bytes: total,
                };
            }
            disk_excess = disk_after.saturating_sub(target);
        }
        let need_to_free = total.saturating_sub(target).max(disk_excess);
        // First: a film that another thread opens after this line is newer than the pass, so the pass spares it.
        let pass_touch_seq = lock(&self.inner.ledger).next_use_seq;
        let playing = self.resolve_playing_key(keep_hex, closed);
        let victims = self.collect_ceiling_victims(playing, &streaming);
        let mut evicted = 0u64;
        let mut evicted_ranges: Vec<(u64, u64, u64)> = Vec::new();
        for key in victims {
            if (total <= target && evicted >= need_to_free) || self.inner.host.closing() {
                break;
            }
            let (freed, range) = self
                .clear_blob_hex_guarded(&key, playing, true, pass_touch_seq)
                .await;
            if freed > 0 {
                evicted += freed;
                if let Some(range) = range {
                    evicted_ranges.push(range);
                }
                total = total.saturating_sub(freed);
                if !self.inner.slot_set.contains(&key) {
                    self.inner.swarm.leave(key);
                }
            }
        }
        // One film (or several concurrent streams) can be larger than the whole budget: keep a
        // window around each active playhead.
        if total > target || evicted < need_to_free {
            let trimmed = self
                .trim_active_streams(
                    playing,
                    &streaming,
                    budget,
                    target,
                    need_to_free,
                    &mut total,
                    evicted,
                )
                .await;
            evicted += trimmed;
        }
        if evicted > 0 {
            {
                let mut ceilings = lock(&self.inner.ceilings);
                ceilings.timer = false;
            }
            self.write_lru();
            let disk_now = self.inner.host.db_disk_bytes().saturating_sub(protected);
            if should_defer_streaming_gc(is_streaming, disk_critical, disk_now, limit) {
                self.inner.pending_gc.store(true, Ordering::Release);
            } else {
                self.gc_storage_ranges(&evicted_ranges, false, false).await;
            }
            self.inner.host.update();
        }
        CacheCeiling {
            evicted,
            cached_bytes: total,
        }
    }

    fn resolve_playing_key(
        &self,
        keep_hex: Option<[u8; 32]>,
        closed: &HashSet<[u8; 32]>,
    ) -> Option<[u8; 32]> {
        if keep_hex.is_some() {
            return keep_hex;
        }
        // Restrict recency protection to open cores in `cores.map` so cold-boot idle cores remain
        // eligible for ceiling eviction.
        let freshest = {
            let cores = lock(&self.inner.cores);
            let ledger = lock(&self.inner.ledger);
            ledger
                .last_used
                .iter()
                .filter(|(key, _)| cores.map.contains_key(*key) && !closed.contains(*key))
                // Two films can be opened in one millisecond: the order of their opens decides.
                .max_by_key(|(_, (at, seq))| (*seq, *at))
                .map(|(key, (at, _))| (*key, *at))
        };
        let now = self.inner.host.now_ms();
        freshest
            .filter(|(_, at)| now.saturating_sub(*at) < RECENT_WINDOW_MS)
            .map(|(key, _)| key)
    }

    fn collect_ceiling_victims(
        &self,
        playing: Option<[u8; 32]>,
        streaming: &HashSet<[u8; 32]>,
    ) -> Vec<[u8; 32]> {
        let (open_keys, cached_keys, last_used) = {
            let cores = lock(&self.inner.cores);
            let ledger = lock(&self.inner.ledger);
            (
                cores.map.keys().copied().collect::<Vec<[u8; 32]>>(),
                ledger.cached.keys().copied().collect::<Vec<[u8; 32]>>(),
                ledger.last_used.clone(),
            )
        };
        let mut seen: HashSet<[u8; 32]> = open_keys.iter().copied().collect();
        let mut keys = open_keys;
        for key in cached_keys {
            if seen.insert(key) {
                keys.push(key);
            }
        }
        let mut victims: Vec<([u8; 32], u64, u64)> = keys
            .into_iter()
            .filter(|key| !self.is_owned_blob(key) && !self.is_held(key))
            .filter(|key| Some(*key) != playing && !streaming.contains(key))
            .filter(|key| !self.is_warming(key))
            .filter(|key| !self.open_core(key).is_some_and(|s| Self::has_reader(&s)))
            .map(|key| {
                let (at, seq) = last_used.get(&key).copied().unwrap_or((0, 0));
                (key, at, seq)
            })
            .collect();
        victims.sort_by_key(|(_, at, seq)| (*at, *seq));
        victims.into_iter().map(|(key, _, _)| key).collect()
    }

    #[allow(clippy::too_many_arguments)]
    async fn trim_active_streams(
        &self,
        playing: Option<[u8; 32]>,
        streaming: &HashSet<[u8; 32]>,
        budget: u64,
        target: u64,
        need_to_free: u64,
        total: &mut u64,
        already_evicted: u64,
    ) -> u64 {
        let mut trim_targets: Vec<[u8; 32]> = Vec::new();
        if let Some(p) = playing {
            trim_targets.push(p);
        }
        for &key in streaming {
            if !trim_targets.contains(&key) {
                trim_targets.push(key);
            }
        }
        let keep_behind = (64 * 1024 * 1024).min((8 * 1024 * 1024).max(budget / 8));
        let mut trimmed = 0u64;
        for key in trim_targets {
            if (*total <= target && already_evicted + trimmed >= need_to_free)
                || self.inner.host.closing()
            {
                break;
            }
            if self.is_owned_blob(&key) || self.is_held(&key) {
                continue;
            }
            let Some(core) = self.open_core(&key) else {
                continue;
            };
            if core.is_closed() || core.length() <= 16 {
                continue;
            }
            let remaining = total
                .saturating_sub(target)
                .max(need_to_free.saturating_sub(already_evicted + trimmed));
            if remaining == 0 {
                break;
            }
            let before = *total;
            // A core may hold several films: only the one that plays is trimmed, and none if all
            // are only open.
            let films = self.films(&key).into_iter();
            let film = films.max_by_key(|film| film.position.is_some());
            // Read now: a player may have closed since the pass began.
            let progress = || self.combined_stream_state().0.get(&key).copied();
            self.evict_behind_film(
                &key,
                film.map_or_else(
                    || BlobId {
                        block_offset: 0,
                        block_length: core.length(),
                        byte_offset: 0,
                        byte_length: core.byte_length(),
                    },
                    |film| film.blob,
                ),
                EvictOptions {
                    playhead_byte: film
                        .map_or_else(progress, |film| film.position)
                        .unwrap_or(0),
                    keep_behind_bytes: keep_behind,
                    keep_ahead_bytes: None,
                    max_bytes: Some(remaining),
                },
                film.map(|film| film.handle),
            )
            .await;
            *total = self.cached_total_bytes().await;
            trimmed += before.saturating_sub(*total);
        }
        trimmed
    }

    /// Runs a debounced storage compaction once active media playback goes idle if compaction
    /// was deferred during streaming to avoid holding the TinyRocks write lock mid-playback.
    pub fn on_stream_idle(&self) {
        if self.inner.host.closing() || !self.inner.pending_gc.swap(false, Ordering::AcqRel) {
            return;
        }
        let blobs = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(CEILING_DELAY).await;
            if blobs.inner.host.closing() {
                return;
            }
            if !blobs.combined_stream_state().1.is_empty() {
                blobs.inner.pending_gc.store(true, Ordering::Release);
                return;
            }
            blobs.gc_storage(false, false).await;
            blobs.inner.host.update();
        });
    }

    /// Debounces a ceiling pass by two seconds, as the JS does.
    pub fn schedule_ceiling(&self, keep_hex: Option<[u8; 32]>) {
        if (self.cache_max_bytes() == 0 && !self.disk_below_reserve()) || self.inner.host.closing()
        {
            return;
        }
        {
            let mut ceilings = lock(&self.inner.ceilings);
            if ceilings.timer {
                return;
            }
            ceilings.timer = true;
        }
        let blobs = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(CEILING_DELAY).await;
            {
                let mut ceilings = lock(&blobs.inner.ceilings);
                if !ceilings.timer {
                    return;
                }
                ceilings.timer = false;
            }
            blobs.enforce_cache_ceiling(keep_hex).await;
        });
    }

    pub fn cache_max_bytes(&self) -> u64 {
        lock(&self.inner.ceilings).max_bytes
    }

    /// Sets the contribution and, once, runs a boot pass after the catalog walk.
    pub fn set_cache_max_bytes(&self, bytes: f64) -> u64 {
        let next = if bytes.is_finite() && bytes > 0.0 {
            bytes.floor() as u64
        } else {
            0
        };
        {
            let mut ceilings = lock(&self.inner.ceilings);
            ceilings.max_bytes = next;
            ceilings.growth = 0;
        }
        if next > 0 {
            let blobs = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(CEILING_BOOT_DELAY).await;
                if blobs.inner.host.closing() {
                    return;
                }
                let _ = tokio::join!(
                    blobs.inner.host.refresh_catalog(),
                    blobs.hydrate_cached_lru()
                );
                blobs.schedule_ceiling(None);
            });
        }
        next
    }

    /// `clearCache`: one entry, or everything cached but `keep_blobs_hex`.
    pub async fn clear_cache(
        &self,
        key: Option<&str>,
        keep_blobs_hex: Option<[u8; 32]>,
    ) -> Result<CacheCleared, BlobsError> {
        if !self.settle_kept(true).await {
            return Err(BlobsError::KeptUnknown);
        }
        if let Some(key) = key {
            return self.clear_cache_entry(key).await;
        }
        self.abort_all_streams(None, keep_blobs_hex);
        {
            let mut warm = lock(&self.inner.warm);
            let prefix = keep_blobs_hex.map(|k| format!("{}:", hex(&k)));
            warm.ranges.retain(|(tag, _)| match &prefix {
                Some(prefix) => tag.starts_with(prefix),
                None => false,
            });
        }
        self.inner.host.refresh_catalog().await;
        let _ = self.hydrate_cached_lru().await;
        let _ = self.adopt_orphan_cores(true).await;
        let mut cleared = 0u64;
        let all: Vec<[u8; 32]> = {
            let cores = lock(&self.inner.cores);
            let ledger = lock(&self.inner.ledger);
            let mut seen = HashSet::new();
            let mut keys: Vec<[u8; 32]> = Vec::new();
            for &key in cores
                .map
                .keys()
                .chain(ledger.cached.keys())
                .chain(ledger.last_used.keys())
            {
                if seen.insert(key) {
                    keys.push(key);
                }
            }
            keys
        };
        for blobs in all {
            if Some(blobs) == keep_blobs_hex || self.is_owned_blob(&blobs) || self.is_held(&blobs) {
                continue;
            }
            cleared += self.clear_blob_hex(&blobs).await;
        }
        self.write_lru();
        // Always compact on full Clear Cache even when `cleared == 0`, so dead `.blob` files from
        // earlier evictions or tombstoned cores leave the disk immediately.
        let reclaimed = self.gc_storage(true, false).await.reclaimed_bytes;
        self.inner.host.update();
        Ok(CacheCleared {
            cleared_bytes: cleared,
            reclaimed_bytes: reclaimed,
        })
    }

    async fn clear_cache_entry(&self, key: &str) -> Result<CacheCleared, BlobsError> {
        let Some(entry) = self.inner.host.find_announce(key).await else {
            return Ok(CacheCleared {
                cleared_bytes: 0,
                reclaimed_bytes: 0,
            });
        };
        let Some(blobs) = parse_hex32(&entry.blobs) else {
            return Ok(CacheCleared {
                cleared_bytes: 0,
                reclaimed_bytes: 0,
            });
        };
        if self.is_owned_blob(&blobs) || self.is_held(&blobs) {
            return Ok(CacheCleared {
                cleared_bytes: 0,
                reclaimed_bytes: 0,
            });
        }
        self.abort_all_streams(Some(blobs), None);
        self.forget_warm(&blobs);
        let _gate = self.hex_gate(blobs).lock_owned().await;
        if self.inner.host.closing()
            || self.inner.store.store().is_closed()
            || self.is_owned_blob(&blobs)
            || self.is_held(&blobs)
            || lock(&self.inner.pending_keep).contains(&blobs)
        {
            return Ok(CacheCleared {
                cleared_bytes: 0,
                reclaimed_bytes: 0,
            });
        }
        let is_slot = self.inner.slot_set.contains(&blobs);
        if !is_slot {
            self.close_open_core(&blobs);
            let disc = self.blob_disc(&blobs);
            let info_opts = InfoOptions {
                auth: false,
                head: true,
                hints: false,
            };
            let Ok(infos) = self.inner.store.store().get_infos(&[disc], info_opts) else {
                return Ok(CacheCleared {
                    cleared_bytes: 0,
                    reclaimed_bytes: 0,
                });
            };
            let Some(info) = infos.into_iter().next().flatten() else {
                self.prune_stale_cache_entry(&blobs);
                return Ok(CacheCleared {
                    cleared_bytes: 0,
                    reclaimed_bytes: 0,
                });
            };
            if info.core.version >= STORE_VERSION
                && info.head.as_ref().is_none_or(|h| h.length == 0)
            {
                self.prune_stale_cache_entry(&blobs);
                return Ok(CacheCleared {
                    cleared_bytes: 0,
                    reclaimed_bytes: 0,
                });
            }
        }
        let core = if is_slot {
            self.open_core(&blobs)
        } else {
            self.open_key(blobs, true).await.ok().map(Arc::new)
        };
        let Some(core) = core else {
            return Ok(CacheCleared {
                cleared_bytes: 0,
                reclaimed_bytes: 0,
            });
        };
        let mut cleared = 0u64;
        let mut reclaimed = 0u64;
        if !core.is_closed() && !core.writable() {
            cleared = self.entry_cached_bytes(Some(&core), &entry).await;
            if cleared > 0 && entry.blob.block_length > 0 && core.length() > entry.blob.block_offset
            {
                let data_pointer = core.core().storage().data_pointer();
                let clear_start = entry.blob.block_offset;
                let clear_end = core
                    .length()
                    .min(entry.blob.block_offset + entry.blob.block_length);
                lock(&self.inner.clearing_hex).insert(blobs);
                let clear_res = core.clear(clear_start, clear_end).await;
                lock(&self.inner.clearing_hex).remove(&blobs);
                clear_res?;
                if is_slot {
                    self.sync_block_counter(&core).await;
                }
                let remaining = if core.length() > 0 {
                    core.count_local(0, core.length())
                } else {
                    0
                };
                self.record_cached(blobs, core.length(), core.byte_length(), remaining);
                reclaimed = self
                    .gc_storage_ranges(&[(data_pointer, clear_start, clear_end)], false, false)
                    .await
                    .reclaimed_bytes;
                self.inner.host.update();
            }
        }
        if !is_slot {
            core.close();
        }
        Ok(CacheCleared {
            cleared_bytes: cleared,
            reclaimed_bytes: reclaimed,
        })
    }

    /// Mints a dedicated 512 KiB-piece core per video and returns the announce op.
    pub async fn put<P: PutSource>(
        &self,
        meta: PutMeta,
        mut source: P,
    ) -> Result<Announce, BlobsError> {
        if !crate::protocol::is_id(&meta.id) {
            return Err(BlobsError::InvalidId(meta.id.clone()));
        }
        // Checked here, not when an op decodes: replicated apply must index the same ops as older
        // nodes do. A fixture node marks every entry synthetic and refuses an unmarked one.
        let fixture = self.inner.channel.fixture();
        let synthetic = match meta.extra.get("synthetic") {
            None => fixture,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(BlobsError::InvalidSynthetic),
        };
        if fixture && !synthetic {
            return Err(BlobsError::Channel(crate::protocol::FIXTURE_ONLY.into()));
        }
        let private = meta.private_entry.unwrap_or(false) || meta.epoch.is_some_and(|e| e > 0);
        let mut video_key: Option<[u8; 32]> = None;
        let mut epoch = 0u64;
        let mut wrapped_key: Option<String> = None;
        if private {
            if !self.inner.host.has_vault() {
                return Err(BlobsError::VaultRequired);
            }
            epoch = match meta.epoch {
                Some(e) if e > 0 => e,
                _ => self.inner.channel.current_epoch().await,
            };
            let resumed = meta
                .extra
                .get("storeKey")
                .and_then(Value::as_str)
                .and_then(parse_hex32);
            video_key = Some(resumed.unwrap_or_else(rand::random));
            let source_hex = hex(&self.inner.channel.primary_key());
            let epoch_key = self
                .inner
                .host
                .epoch_key(&source_hex, epoch)
                .ok_or(BlobsError::VaultRequired)?;
            wrapped_key = Some(wrap_video_key(&video_key.unwrap_or_default(), &epoch_key));
        }
        let store_name = meta.store.clone().unwrap_or_else(|| {
            let random: [u8; 16] = rand::random();
            format!("video:{}", hex(&random))
        });
        let named = meta.store.is_some();
        let mut opts = StoreGetOptions::name(store_name.into_bytes());
        opts.inactive = true;
        opts.encryption_key = video_key;
        let session = self.inner.store.get(opts).await?;
        let started = {
            let start = if named { session.byte_length() } else { 0 };
            if private
                && start > 0
                && meta
                    .extra
                    .get("storeKey")
                    .and_then(Value::as_str)
                    .and_then(parse_hex32)
                    .is_none()
            {
                // The half on disk was written under the key the job carried; another key reads it as garbage,
                // and two halves under two keys never stitch. Only purging the core is safe here.
                let error = BlobsError::PrivateKeyMissing {
                    id: meta.id.clone(),
                };
                let discovery = *session.discovery_key();
                session.close();
                self.inner.store.purge_with(&discovery, true).await?;
                return Err(error);
            }
            self.ingest(&session, &meta, &mut source, start).await
        };
        match started {
            Ok(mut announce) => {
                if synthetic {
                    announce.extra.insert("synthetic".into(), Value::Bool(true));
                }
                if announce.size == 0
                    || session.length() == 0
                    || session.byte_length() == 0
                    || !super::catalog::is_streamable_announce(&announce)
                {
                    let discovery = *session.discovery_key();
                    session.close();
                    self.inner.store.purge_with(&discovery, true).await?;
                    return Err(BlobsError::EmptyStream { id: meta.id });
                }
                let key = *session.key();
                self.register_owned(
                    key,
                    OwnedMeta {
                        length: session.length(),
                        byte_length: session.byte_length(),
                    },
                );
                if let Some(video_key) = video_key {
                    let source = self.inner.channel.primary_key();
                    let mut ledger = lock(&self.inner.ledger);
                    ledger.encrypted.insert(
                        key,
                        EncryptedMeta {
                            source,
                            epoch,
                            wrapped_key: wrapped_key.clone().unwrap_or_default(),
                        },
                    );
                    ledger.unlocked.insert(key, video_key);
                }
                session.close();
                self.inner.swarm.announce(key);
                let mut announce = announce;
                // Fixture media says so with an explicit flag, never through its title.
                if synthetic {
                    announce
                        .extra
                        .insert("synthetic".to_owned(), Value::Bool(true));
                }
                if video_key.is_some() {
                    announce.epoch = Some(epoch);
                    announce.wrapped_key = wrapped_key;
                }
                Ok(announce)
            }
            Err(err) => {
                if named && session.length() > 0 && session.byte_length() > 0 {
                    session.close();
                    return Err(err);
                }
                let discovery = *session.discovery_key();
                session.close();
                self.inner.store.purge_with(&discovery, true).await?;
                Err(err)
            }
        }
    }

    async fn ingest<P: PutSource>(
        &self,
        session: &Session,
        meta: &PutMeta,
        source: &mut P,
        start: u64,
    ) -> Result<Announce, BlobsError> {
        let id = meta.id.clone();
        // Appends are durable, so a named core holds every block an earlier attempt wrote. A job's checkpointed
        // state covers the prefix it already folded; only the gap between that and the committed core is re-read.
        let resumed = start > 0;
        let mut expected = meta.expected_size.flatten();
        let complete = resumed && expected == Some(start);
        let core = session.core().clone();
        let blobs = Hyperblobs::new(core.clone(), BLOB_BLOCK_SIZE as usize);
        let mut sha = Sha256State::new();
        let mut size = start;
        let mut hashed = 0u64;
        let mut checkpoint = 0u64;
        if let Some((state, bytes)) = saved_hash_state(meta)
            && bytes > 0
            && bytes <= start
        {
            sha = state;
            hashed = bytes;
            checkpoint = bytes;
        }
        let block = BLOB_BLOCK_SIZE as usize;
        // Fold committed bytes the checkpoint does not cover BEFORE the tail streams in, so the state stays in
        // byte order. The fold checkpoints as it goes, so a restart during it continues from there.
        while hashed < start {
            let data = session
                .get(
                    hashed / BLOB_BLOCK_SIZE,
                    GetOptions {
                        wait: false,
                        ..Default::default()
                    },
                )
                .await?
                .ok_or(BlobsError::MissingLocalBlock)?;
            let skip = (hashed % BLOB_BLOCK_SIZE) as usize;
            if skip >= data.len() {
                return Err(BlobsError::MissingLocalBlock);
            }
            let take = ((data.len() - skip) as u64).min(start - hashed) as usize;
            sha.update(&data[skip..skip + take]);
            hashed += take as u64;
            if hashed - checkpoint >= HASH_CHECKPOINT {
                checkpoint = hashed;
                source.on_hash_state(&sha.to_bytes(), hashed);
            }
        }
        if !complete {
            let mut source_meta = meta.clone();
            let mut reader = source
                .open(start, &mut source_meta)
                .await
                .map_err(|e| BlobsError::Source(e.to_string()))?;
            // A resumed job may learn a better size from the source before the tail arrives.
            expected = source_meta.expected_size.flatten();
            let mut writer = blobs.writer().await;
            let mut pending = BytesMut::with_capacity(BLOB_BLOCK_SIZE as usize + 8192);
            let mut chunk = vec![0u8; 256 * 1024];
            // hyperblobs acks a batch it has not committed yet, so a snapshot taken at the hasher can sit ahead of
            // the core's byte length; a resume discards such a state and re-reads the film. Hold the newest
            // snapshot until the core has committed past it, so every state handed out covers bytes the core holds.
            let mut held: Option<([u8; SHA256_STATE_BYTES], u64)> = None;
            loop {
                let read = reader.read(&mut chunk).await.map_err(BlobsError::Io)?;
                if read == 0 {
                    break;
                }
                sha.update(&chunk[..read]);
                hashed += read as u64;
                size += read as u64;
                source.on_data(size);
                pending.extend_from_slice(&chunk[..read]);
                while pending.len() >= block {
                    writer.write(pending.split_to(block).freeze()).await?;
                }
                if hashed - checkpoint >= HASH_CHECKPOINT {
                    checkpoint = hashed;
                    held = Some((sha.to_bytes(), hashed));
                }
                if held
                    .as_ref()
                    .is_some_and(|(_, bytes)| session.byte_length() >= *bytes)
                {
                    let (state, bytes) = held.take().expect("checked above");
                    source.on_hash_state(&state, bytes);
                }
            }
            if !pending.is_empty() {
                writer.write(pending.split().freeze()).await?;
            }
            writer.finish().await?;
            // The writer committed its last batch after the last chunk the hasher saw, so a final
            // checkpoint the core now covers goes out too (`emitCheckpoint()` after the pipeline): a
            // restart resumes from the whole film instead of folding its tail in again.
            if let Some((state, bytes)) = held
                && session.byte_length() >= bytes
            {
                source.on_hash_state(&state, bytes);
            }
        }
        if let Some(expected) = expected
            && size != expected
        {
            return Err(BlobsError::Truncated {
                id,
                expected,
                got: size,
            });
        }
        if hashed != size {
            return Err(BlobsError::HashOutOfStep { id, hashed, size });
        }
        let sha256 = hex(&sha.finalize());
        let key = *session.key();
        Ok(Announce {
            kind: "announce".into(),
            id: meta.id.clone(),
            title: clean_text(Some(&meta.title), &meta.id),
            size,
            sha256,
            blobs: hex(&key),
            blob: Blob {
                block_offset: 0,
                block_length: session.length(),
                byte_offset: 0,
                byte_length: session.byte_length(),
                extra: Map::new(),
            },
            // `music` in the meta is free text from whoever asked for the put: what it says, clamped,
            // or `null` when it says nothing.
            music: meta
                .extra
                .get("music")
                .filter(|music| crate::app_settings::js_truthy(music))
                .map(|music| json!(crate::protocol::clean_music(Some(music)))),
            epoch: None,
            wrapped_key: None,
            extra: Map::new(),
        })
    }

    /// `dropStore`: drops a half-written core when its job is cancelled, dead-lettered or restarted, so its
    /// blocks leave the disk. The name's alias goes with the core, so the next attempt opens the same name as
    /// an empty core, and any session still on it is closed first (`store.purge(key, { force: true })`).
    pub async fn drop_store(&self, name: &str) -> Result<(), BlobsError> {
        if name.is_empty() {
            return Ok(());
        }
        let mut opts = StoreGetOptions::name(name.as_bytes());
        opts.inactive = true;
        let session = self.inner.store.get(opts).await?;
        let discovery = *session.discovery_key();
        session.close();
        self.inner.store.purge_with(&discovery, true).await?;
        Ok(())
    }

    fn published(&self, op: Announce) -> Published {
        let writer_hex = hex(&self.inner.channel.local_writer());
        Published {
            key: format!(
                "{}/{}/{}:{}",
                op.id, writer_hex, op.blobs, op.blob.block_offset
            ),
            channel: hex(&self.inner.channel.primary_key()),
            stream_url: self.stream_url(&op),
            magnet_url: format_watch_uri(&watch_entry(&op), "", ""),
            announce: op,
        }
    }

    /// `publish`: ingest, append the announce and return the app-facing record.
    pub async fn publish<P: PutSource>(
        &self,
        meta: PutMeta,
        source: P,
    ) -> Result<Published, BlobsError> {
        let op = self.put(meta, source).await?;
        self.append_op(&op).await?;
        Ok(self.published(op))
    }

    /// `publishChannel`: the same, from a source or an already-built announce op.
    pub async fn publish_channel<P: PutSource>(
        &self,
        meta_or_op: Value,
        source: Option<P>,
    ) -> Result<Published, BlobsError> {
        let op = match source {
            Some(source) => {
                let meta: PutMeta = serde_json::from_value(meta_or_op)?;
                self.put(meta, source).await?
            }
            None => {
                let text = serde_json::to_string(&meta_or_op)?;
                decode_op(text)
                    .and_then(|op| announce_from_op(&op))
                    .ok_or(BlobsError::InvalidAnnounce)?
            }
        };
        if !super::catalog::is_streamable_announce(&op) {
            return Err(BlobsError::InvalidAnnounce);
        }
        self.append_op(&op).await?;
        let blobs = parse_hex32(&op.blobs).unwrap_or_default();
        if self.is_owned_blob(&blobs) {
            self.inner.swarm.announce(blobs);
        }
        Ok(self.published(op))
    }

    async fn append_op(&self, op: &Announce) -> Result<(), BlobsError> {
        let value = serde_json::to_value(op)?;
        self.inner
            .channel
            .append(&value)
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))
    }

    /// `streamUrl`: the Range link for an entry's blob.
    pub fn stream_url(&self, entry: &Announce) -> String {
        let streams = lock(&self.inner.streams).clone();
        let Some(streams) = streams else {
            return String::new();
        };
        let key = parse_hex32(&entry.blobs).unwrap_or_default();
        streams.link(&key, &blob_id(&entry.blob), "application/octet-stream")
    }

    /// `syncLocalChannel`: backfills a legacy single-writer Hyperbee once.
    pub async fn sync_local_channel(&self) -> Result<SyncResult, BlobsError> {
        let legacy_store = self.inner.store.namespace("channel");
        let probe = legacy_store.get(StoreGetOptions::name("bee")).await?;
        let legacy_len = probe.length();
        probe.close();
        self.inner
            .channel
            .update()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?;
        let mut existing = HashSet::new();
        let mut total = 0u64;
        for (raw_key, value) in self
            .inner
            .channel
            .entries()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?
        {
            if is_system_view_key(&String::from_utf8_lossy(&raw_key)) {
                continue;
            }
            let Some(op) = decode_op(&value) else {
                continue;
            };
            if let Some(announce) = announce_from_op(&op)
                && super::catalog::is_streamable_announce(&announce)
            {
                existing.insert(format!(
                    "{}/{}:{}",
                    announce.id, announce.blobs, announce.blob.block_offset
                ));
                total += 1;
            }
        }
        if legacy_len == 0 {
            return Ok(SyncResult {
                backfilled: 0,
                total,
            });
        }
        let bee = Bee::open(&legacy_store, None).await?;
        let mut backfilled = 0u64;
        let mut range = bee.range(RangeOptions {
            gte: Some(Bytes::from_static(b"entry/")),
            lt: Some(Bytes::from_static(b"entry/\xff")),
            ..Default::default()
        });
        loop {
            let entry = match range.next().await {
                Ok(Some(entry)) => entry,
                Ok(None) => break,
                Err(e) => {
                    bee.close().await;
                    return Err(BlobsError::Bee(e));
                }
            };
            let Some(op) = decode_op(&entry.value) else {
                continue;
            };
            let Some(announce) = announce_from_op(&op) else {
                continue;
            };
            if !super::catalog::is_streamable_announce(&announce) {
                continue;
            }
            let slice = format!(
                "{}/{}:{}",
                announce.id, announce.blobs, announce.blob.block_offset
            );
            if existing.contains(&slice) {
                continue;
            }
            self.append_op(&announce).await?;
            self.inner
                .swarm
                .announce(parse_hex32(&announce.blobs).unwrap_or_default());
            existing.insert(slice);
            backfilled += 1;
        }
        bee.close().await;
        if backfilled > 0 {
            self.hydrate_owned().await?;
            self.inner.host.update();
        }
        Ok(SyncResult {
            backfilled,
            total: total + backfilled,
        })
    }

    /// Splits legacy variable-block and multi-entry slot spans into per-video cores.
    pub async fn rechunk_legacy_blobs(
        &self,
        mut opts: RechunkOptions,
    ) -> Result<RechunkResult, BlobsError> {
        let writer_hex = hex(&self.inner.channel.local_writer());
        let role = self.inner.channel.local_role().await;
        let owner = role == "owner";
        let mut uniform_by_hash: HashMap<String, ([u8; 32], BlobId)> = HashMap::new();
        let mut groups: Vec<LegacyGroup> = Vec::new();
        let mut group_at: HashMap<String, usize> = HashMap::new();
        self.inner
            .channel
            .update()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?;
        let entries = self
            .inner
            .channel
            .entries()
            .await
            .map_err(|e| BlobsError::Channel(e.to_string()))?;
        for (raw_key, value) in entries {
            let key = String::from_utf8_lossy(&raw_key).into_owned();
            if is_system_view_key(&key) {
                continue;
            }
            let Some(op) = decode_op(&value) else {
                continue;
            };
            let Some(announce) = announce_from_op(&op) else {
                continue;
            };
            if key.split('/').nth(1) != Some(&writer_hex) && !owner {
                continue;
            }
            let Some(blobs) = parse_hex32(&announce.blobs) else {
                continue;
            };
            let Some(slot) = self
                .inner
                .slots
                .iter()
                .find(|s| s.key == blobs)
                .map(|s| s.session.clone())
            else {
                if self.is_owned_blob(&blobs)
                    && announce.blob.block_offset == 0
                    && is_uniform_512(Some(&BlobSize {
                        byte_length: announce.blob.byte_length,
                        block_length: announce.blob.block_length,
                    }))
                {
                    uniform_by_hash.insert(
                        format!("{}:{}", announce.sha256, announce.size),
                        (blobs, blob_id(&announce.blob)),
                    );
                }
                continue;
            };
            if !slot_has_blocks(&slot, &announce).await {
                continue;
            }
            let old_tag = format!("{}:{}", announce.blobs, announce.blob.block_offset);
            let index = match group_at.get(&old_tag) {
                Some(index) => *index,
                None => {
                    group_at.insert(old_tag.clone(), groups.len());
                    groups.push(LegacyGroup {
                        old_tag,
                        blobs,
                        blob: blob_id(&announce.blob),
                        sha256: announce.sha256.clone(),
                        size: announce.size,
                        ops: Vec::new(),
                    });
                    groups.len() - 1
                }
            };
            groups[index].ops.push((key, announce));
        }
        let queue: Vec<usize> = {
            let mut indexes: Vec<usize> = (0..groups.len()).collect();
            indexes.sort_by_key(|i| groups[*i].size);
            indexes
                .into_iter()
                .filter(|i| match &opts.id {
                    Some(id) => groups[*i].ops.iter().any(|(_, op)| &op.id == id),
                    None => true,
                })
                .collect()
        };
        let total = queue.len() as u64;
        let mut migrated = 0u64;
        let mut deduped = 0u64;
        let mut migrated_bytes = 0u64;
        let report = |opts: &mut RechunkOptions,
                      migrated: u64,
                      deduped: u64,
                      migrated_bytes: u64,
                      current: Option<(&str, &str)>| {
            if let Some(callback) = opts.on_progress.as_mut() {
                callback(&MigrationProgress {
                    total,
                    migrated,
                    deduped,
                    remaining: total.saturating_sub(migrated),
                    migrated_bytes,
                    current_id: current.map(|(id, _)| id.to_owned()),
                    current_title: current.map(|(_, title)| title.to_owned()),
                });
            }
        };
        report(&mut opts, 0, 0, 0, None);
        for index in queue {
            if self.inner.host.closing() || opts.limit.is_some_and(|limit| migrated >= limit) {
                break;
            }
            let group = &groups[index];
            let sample = group.ops.first().map(|(_, op)| op.clone());
            if let Some(sample) = sample.as_ref() {
                let title = clean_text(Some(&sample.title), &sample.id);
                report(
                    &mut opts,
                    migrated,
                    deduped,
                    migrated_bytes,
                    Some((sample.id.as_str(), title.as_str())),
                );
            }
            let Some(sample) = sample else { continue };
            let Some(slot) = self
                .inner
                .slots
                .iter()
                .find(|s| s.key == group.blobs)
                .map(|s| s.session.clone())
            else {
                continue;
            };
            if !slot_has_blocks(&slot, &sample).await {
                continue;
            }
            let hash_key = format!("{}:{}", group.sha256, group.size);
            let mut target = uniform_by_hash
                .get(&hash_key)
                .copied()
                .filter(|(blobs, _)| self.is_owned_blob(blobs));
            if target.is_some() {
                deduped += 1;
            } else {
                let meta = PutMeta {
                    id: sample.id.clone(),
                    title: sample.title.clone(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: Map::new(),
                };
                let source =
                    SlotSource::new(self.clone(), slot.clone(), group.blob, opts.foreground);
                let new_op = self.put(meta, source).await?;
                if new_op.sha256 != group.sha256 || new_op.size != group.size {
                    let blobs = parse_hex32(&new_op.blobs).unwrap_or_default();
                    self.drop_owned(&blobs);
                    self.inner.swarm.leave(blobs);
                    let _hold = self.inner.swarm.hold_core(blobs).await;
                    let victim = self.open_key(blobs, true).await.ok();
                    if let Some(victim) = victim {
                        self.inner.store.purge(victim.discovery_key()).await?;
                        victim.close();
                    }
                    return Err(BlobsError::Sha256Mismatch {
                        id: sample.id.clone(),
                        expected: group.sha256.clone(),
                        got: new_op.sha256,
                    });
                }
                let made = (
                    parse_hex32(&new_op.blobs).unwrap_or_default(),
                    blob_id(&new_op.blob),
                );
                uniform_by_hash.insert(hash_key, made);
                target = Some(made);
            }
            let Some(target) = target else { continue };
            let target_announce = Announce {
                blob: api_blob(&target.1),
                blobs: hex(&target.0),
                ..sample.clone()
            };
            if let Some(callback) = opts.on_migrate.as_mut() {
                callback(&group.old_tag, &target_announce, &sample);
            }
            for (_, op) in &group.ops {
                let moved = Announce {
                    blobs: hex(&target.0),
                    blob: api_blob(&target.1),
                    ..op.clone()
                };
                self.append_op(&moved).await?;
            }
            for (full_key, _) in &group.ops {
                let remove = json!({ "type": "remove", "key": full_key });
                self.inner
                    .channel
                    .append(&remove)
                    .await
                    .map_err(|e| BlobsError::Channel(e.to_string()))?;
            }
            let clear_end = slot
                .length()
                .min(group.blob.block_offset + group.blob.block_length);
            if clear_end > group.blob.block_offset {
                slot.clear(group.blob.block_offset, clear_end).await?;
                self.sync_block_counter(&slot).await;
            }
            migrated += 1;
            migrated_bytes += group.size;
            report(&mut opts, migrated, deduped, migrated_bytes, None);
        }
        if migrated > 0 {
            self.inner.host.update();
        }
        Ok(RechunkResult {
            total,
            migrated,
            deduped,
            remaining: total.saturating_sub(migrated),
            migrated_bytes,
        })
    }

    /// `warm`: joins the swarm and prefetches the head and the moov/cues tail.
    pub async fn warm(&self, entry: &Announce) -> Result<(), BlobsError> {
        let length = entry.blob.byte_length;
        let need = if length == 0 {
            30 * BLOB_BLOCK_SIZE
        } else {
            length.min(30 * BLOB_BLOCK_SIZE)
        };
        let Some(key) = parse_hex32(&entry.blobs) else {
            return Ok(());
        };
        let owned = self.is_owned_blob(&key);
        if self.cache_room_bytes().await < need {
            if !owned {
                self.touch_cached(Some(key));
            }
            self.schedule_ceiling(Some(key));
            return Ok(());
        }
        if entry.blob.block_length == 0 && entry.blob.byte_length == 0 {
            return Ok(());
        }
        let holds_all = self.holds_all(&key);
        self.inner.swarm.want(key, owned, holds_all);
        let core = self.blob_core(&key).await?;
        if !owned && !holds_all && core.core().peer_count() == 0 {
            self.inner.swarm.refresh_overlay(None);
        }
        let tag = format!("{}:{}", entry.blobs, entry.blob.block_offset);
        {
            let mut warm = lock(&self.inner.warm);
            if warm.ranges.iter().any(|(t, _)| t == &tag) {
                return Ok(());
            }
            if warm.ranges.len() >= MAX_WARM_RANGES {
                let (_, dropped) = warm.ranges.remove(0);
                drop(warm);
                destroy_bags(&dropped);
                warm = lock(&self.inner.warm);
            }
            warm.ranges.push((tag.clone(), Vec::new()));
        }
        self.spawn_warm_ranges(&core, entry, tag);
        Ok(())
    }

    fn spawn_warm_ranges(&self, core: &Session, entry: &Announce, tag: String) {
        let block_offset = entry.blob.block_offset;
        let block_length = entry.blob.block_length;
        let byte_length = entry.blob.byte_length;
        let avg = 4096.max(
            (if byte_length > 0 {
                byte_length
            } else {
                BLOB_BLOCK_SIZE
            })
            .div_ceil(block_length.max(1)),
        );
        let scale = if avg <= 16384 {
            3
        } else if avg <= 131072 {
            2
        } else {
            1
        };
        let end_block = block_offset + block_length;
        let head_end = end_block.min(block_offset + 8 * scale);
        let mut ranges = vec![(block_offset, head_end)];
        if end_block > head_end {
            ranges.push((head_end.max(end_block - 2 * scale), end_block));
        }
        let mut bags = Vec::with_capacity(ranges.len());
        for (start, end) in ranges {
            let bag = RequestBag::new();
            let download = core.download_with_bag(start, Some(end), true, bag.clone());
            bags.push(bag);
            tokio::spawn(async move {
                let _ = download.await;
            });
        }
        let mut warm = lock(&self.inner.warm);
        if let Some((_, entry)) = warm.ranges.iter_mut().find(|(t, _)| t == &tag) {
            *entry = bags;
        } else {
            destroy_bags(&bags);
        }
    }

    /// Drops every warm range (playback started: the player must not wait behind read-ahead).
    pub fn set_player_active(&self, active: bool) {
        self.inner.player_active.store(active, Ordering::Release);
        if active {
            self.stop_warming();
        }
    }

    fn stop_warming(&self) {
        let ranges = std::mem::take(&mut lock(&self.inner.warm).ranges);
        for (_, bags) in ranges {
            destroy_bags(&bags);
        }
    }

    /// `isSourcePeer(hex)`: this peer has served this node verified blocks. The claim gate in
    /// `traffic.rs` honours a `peartube/bulk-busy` message only from such a peer.
    pub fn is_source_peer(&self, key_hex: &str) -> bool {
        parse_hex32(key_hex).is_some_and(|key| lock(&self.inner.source_peers).contains(&key))
    }

    fn remember_source_peer(&self, key: [u8; 32]) {
        lock(&self.inner.source_peers).insert(key);
    }

    /// A peer's last connection closed: forget what it served (JS `network.js` drops the key
    /// when no live connection keeps it).
    pub fn forget_source_peer(&self, key: &[u8; 32]) {
        lock(&self.inner.source_peers).remove(key);
    }

    pub fn mark_bulk_peer(&self, key: &str, on: bool) {
        let mut peers = lock(&self.inner.bulk_peers);
        if on {
            peers.insert(key.to_owned());
        } else {
            peers.remove(key);
        }
    }

    /// Installs the view of live HTTP streams the cache ceiling reads. `start_server` does this
    /// itself; a host whose Range server lives elsewhere (or a scripted test) calls it directly.
    pub fn install_streams(&self, streams: Arc<dyn BlobStreams>) {
        *lock(&self.inner.streams) = Some(streams);
    }

    /// Registers direct HRPC media sessions so the cache ceiling protects open sessions and
    /// `clear_cache` / `stop_server` aborts them alongside HTTP streams.
    pub fn register_media_streams(&self, streams: Option<Arc<dyn BlobStreams>>) {
        *lock(&self.inner.media_streams) = streams.clone();
        let epoch = self.inner.media_epoch.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(streams) = streams {
            tokio::spawn(Self::tend_media_streams(
                Arc::downgrade(&self.inner),
                streams,
                epoch,
            ));
        }
    }

    /// `trackRead(hex)`: the core counts as read until the result is dropped.
    pub fn track_read(&self, key: [u8; 32]) -> Arc<()> {
        let mut reads = lock(&self.inner.open_reads);
        reads.retain(|_, read| read.strong_count() > 0);
        let read = reads.get(&key).and_then(Weak::upgrade).unwrap_or_default();
        reads.insert(key, Arc::downgrade(&read));
        read
    }

    fn is_tracked(&self, key: &[u8; 32]) -> bool {
        lock(&self.inner.open_reads)
            .get(key)
            .is_some_and(|read| read.strong_count() > 0)
    }

    /// The players of one core that are open in the app.
    fn films(&self, key: &[u8; 32]) -> Vec<Film> {
        let streams = lock(&self.inner.media_streams).clone();
        let films = streams.map_or_else(Vec::new, |streams| streams.films());
        films.into_iter().filter(|film| film.key == *key).collect()
    }

    /// Two players of one core, in the app, over the blob server or as a cast, can be far apart:
    /// nothing is trimmed then. All HTTP requests of one route are one player.
    fn is_shared(&self, key: &[u8; 32]) -> bool {
        let films = self.films(key).iter().filter(|f| f.reading).count();
        let server = lock(&self.inner.streams).clone();
        let served = server.is_some_and(|server| server.streaming_keys().contains(key));
        films + usize::from(served) + usize::from(self.is_tracked(key)) > 1
    }

    /// The cache rules for films that play inside the app, once a second and also while they are
    /// paused: an open film is trimmed as a cast is, and a film whose player closed is plain cache
    /// 40 s later, so that a second Play still finds it.
    async fn tend_media_streams(
        inner: Weak<Inner<C, S, H>>,
        streams: Arc<dyn BlobStreams>,
        epoch: u64,
    ) {
        // Per open player: when it was first seen, and its film last trimmed.
        let mut open: HashMap<u64, (u64, u64)> = HashMap::new();
        // Per film whose player closed: when its last reader left, `None` while there is one.
        let mut closed: HashMap<[u8; 32], Option<u64>> = HashMap::new();
        // The closed films that are plain cache now.
        let mut plain: HashSet<[u8; 32]> = HashSet::new();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(inner) = inner.upgrade() else { return };
            let blobs = Self::from_inner(inner);
            if blobs.inner.host.closing()
                || blobs.inner.media_epoch.load(Ordering::Relaxed) != epoch
            {
                return;
            }
            // The store is parked, and each player settles again after the resume.
            if streams.suspended() {
                open.clear();
                continue;
            }
            let before = std::mem::take(&mut plain);
            let now = blobs.inner.host.now_ms();
            closed.extend(streams.take_closed().into_iter().map(|key| (key, None)));
            let read = blobs.combined_stream_state().1;
            closed.retain(|key, at| {
                if read.contains(key) || blobs.is_tracked(key) {
                    *at = None;
                    return true;
                }
                let age = now.saturating_sub(*at.get_or_insert(now));
                if age >= RECENT_WINDOW_MS && before.contains(key) {
                    return false;
                }
                if age >= 2 * SETTLING_MS {
                    plain.insert(*key);
                }
                true
            });
            if !plain.is_subset(&before) {
                blobs.run_ceiling(None, &plain).await;
            }
            let films = streams.films();
            open.retain(|handle, _| films.iter().any(|film| film.handle == *handle));
            for Film {
                handle,
                key,
                blob,
                position,
                ..
            } in films
            {
                let now = blobs.inner.host.now_ms();
                let (opened_at, trimmed_at) = open.entry(handle).or_insert((now, now));
                let since = |at: u64| Duration::from_millis(now.saturating_sub(at));
                let free = blobs.inner.host.free_bytes().unwrap_or(u64::MAX);
                let settling = since(*opened_at) < Duration::from_millis(SETTLING_MS);
                if (settling && free >= STREAM_FLOOR_BYTES) || since(*trimmed_at) < trim_every(free)
                {
                    continue;
                }
                let Some(plan) = position
                    .and_then(|at| evict_plan(free, DEFAULT_STREAM_BYTES_PER_SEC as f64, at))
                else {
                    continue;
                };
                *trimmed_at = now;
                let opts = EvictOptions {
                    playhead_byte: plan.playhead_byte,
                    keep_behind_bytes: plan.keep_behind_bytes,
                    keep_ahead_bytes: plan.keep_ahead_bytes,
                    max_bytes: Some(plan.max_bytes),
                };
                blobs
                    .evict_behind_film(&key, blob, opts, Some(handle))
                    .await;
            }
        }
    }

    /// Resolves a P2P blob key for direct HRPC `MediaSession` playback (encryption key lookup,
    /// swarm want, `pick_copy` failover, owned linger session).
    pub async fn resolve_media(&self, key: [u8; 32]) -> Option<Session> {
        self.resolve_media_blob(key, None).await
    }

    /// Resolves a media session for `key`, skipping alternate-copy peer waits and overlay
    /// refreshes whenever the requested `blob` range (or whole core) is already stored locally.
    pub async fn resolve_media_blob(&self, key: [u8; 32], blob: Option<BlobId>) -> Option<Session> {
        self.resolve_http_blob(key, blob, false)
            .await
            .map(|r| r.session)
    }

    /// `streamProgress()`: per core, the furthest byte a live HTTP or media-session stream read.
    pub fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        self.combined_stream_state().0
    }

    fn combined_stream_state(&self) -> (HashMap<[u8; 32], u64>, HashSet<[u8; 32]>) {
        let mut progress = HashMap::new();
        let mut streaming = HashSet::new();
        for streams in [
            lock(&self.inner.streams).clone(),
            lock(&self.inner.media_streams).clone(),
        ]
        .into_iter()
        .flatten()
        {
            for key in streams.streaming_keys() {
                streaming.insert(key);
            }
            for (key, pos) in streams.stream_progress() {
                progress
                    .entry(key)
                    .and_modify(|cur: &mut u64| *cur = (*cur).max(pos))
                    .or_insert(pos);
            }
        }
        (progress, streaming)
    }

    fn abort_all_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        if let Some(streams) = lock(&self.inner.streams).clone() {
            streams.abort_streams(only, except);
        }
        if let Some(streams) = lock(&self.inner.media_streams).clone() {
            streams.abort_streams(only, except);
        }
    }

    fn make_resolve(&self) -> Resolve {
        let weak: Weak<Inner<C, S, H>> = Arc::downgrade(&self.inner);
        Arc::new(move |key: [u8; 32]| {
            let weak = weak.clone();
            Box::pin(async move {
                let inner = weak.upgrade()?;
                Blobs::from_inner(inner).resolve_http(key).await
            }) as ResolveFuture
        })
    }

    /// `startServer`: the Range server whose stream progress drives the ceiling.
    pub async fn start_server(
        &self,
        addr: SocketAddr,
        window_bytes: u64,
    ) -> Result<SocketAddr, BlobsError> {
        let server = BlobServer::bind(
            addr,
            ServerOptions {
                token: None,
                window_bytes,
                ..ServerOptions::default()
            },
            self.make_resolve(),
        )
        .await
        .map_err(BlobsError::Io)?;
        let local = server.local_addr();
        let server = Arc::new(server);
        *lock(&self.inner.streams) =
            Some(Arc::new(ServerStreams(server.clone())) as Arc<dyn BlobStreams>);
        *self.inner.server_stop.lock().await = Some(BlobServerState::Running {
            server,
            addr: local,
            window_bytes,
        });
        Ok(local)
    }

    /// Suspends the blob HTTP server and aborts active streams/warm ranges so mobile
    /// backgrounding leaves no open listening sockets or active/idle TCP connections.
    pub async fn suspend_server(&self) {
        let ranges = std::mem::take(&mut lock(&self.inner.warm).ranges);
        for (_, bags) in ranges {
            destroy_bags(&bags);
        }
        if let Some(media) = lock(&self.inner.media_streams).clone() {
            media.suspend_streams();
        }
        let mut slot = self.inner.server_stop.lock().await;
        if !matches!(*slot, Some(BlobServerState::Running { .. })) {
            return;
        }
        if let Some(BlobServerState::Running {
            server,
            addr,
            window_bytes,
        }) = slot.take()
        {
            // JS `suspend()`: a request whose key is still resolving gets 503, also when another
            // owner keeps the server alive past `try_unwrap`.
            server.set_suspended(true);
            // Drop `ServerStreams` first so `Arc::try_unwrap` closes the listener and all sockets.
            lock(&self.inner.streams).take();
            match Arc::try_unwrap(server) {
                Ok(server) => server.close().await,
                Err(server) => server.abort_streams(None, None),
            }
            *slot = Some(BlobServerState::Suspended { addr, window_bytes });
        }
    }

    /// Resumes a previously suspended blob HTTP server, rebinding its prior loopback address.
    pub async fn resume_server(&self) {
        if let Some(media) = lock(&self.inner.media_streams).clone() {
            media.resume_streams();
        }
        let mut slot = self.inner.server_stop.lock().await;
        if !matches!(*slot, Some(BlobServerState::Suspended { .. })) {
            return;
        }
        let Some(BlobServerState::Suspended { addr, window_bytes }) = slot.take() else {
            return;
        };
        let resolve = self.make_resolve();
        let bound = match BlobServer::bind(
            addr,
            ServerOptions {
                token: None,
                window_bytes,
                ..ServerOptions::default()
            },
            resolve.clone(),
        )
        .await
        {
            Ok(server) => Ok(server),
            Err(err) => {
                eprintln!(
                    "blobs: failed to rebind blob server on {addr} after resume ({err}); falling back to ephemeral port"
                );
                BlobServer::bind(
                    SocketAddr::new(addr.ip(), 0),
                    ServerOptions {
                        token: None,
                        window_bytes,
                        ..ServerOptions::default()
                    },
                    resolve,
                )
                .await
            }
        };
        match bound {
            Ok(server) => {
                let local = server.local_addr();
                let server = Arc::new(server);
                *lock(&self.inner.streams) =
                    Some(Arc::new(ServerStreams(server.clone())) as Arc<dyn BlobStreams>);
                *slot = Some(BlobServerState::Running {
                    server,
                    addr: local,
                    window_bytes,
                });
            }
            Err(err) => {
                eprintln!("blobs: failed to resume blob server: {err}");
                *slot = Some(BlobServerState::Suspended { addr, window_bytes });
            }
        }
    }

    /// Stops the Range server, if this store started one.
    pub async fn stop_server(&self) {
        lock(&self.inner.streams).take();
        if let Some(media) = lock(&self.inner.media_streams).take() {
            media.abort_streams(None, None);
        }
        let state = self.inner.server_stop.lock().await.take();
        if let Some(BlobServerState::Running { server, .. }) = state {
            match Arc::try_unwrap(server) {
                Ok(server) => server.close().await,
                Err(server) => server.abort_streams(None, None),
            }
        }
    }

    async fn resolve_http(&self, key: [u8; 32]) -> Option<Resolved> {
        self.resolve_http_blob(key, None, true).await
    }

    async fn resolve_http_blob(
        &self,
        key: [u8; 32],
        blob: Option<BlobId>,
        http: bool,
    ) -> Option<Resolved> {
        let encrypted = lock(&self.inner.ledger).encrypted.contains_key(&key);
        let encryption_key = self.resolve_blob_encryption_key(&key);
        if encrypted && encryption_key.is_none() {
            return None;
        }
        let owned = self.is_owned_blob(&key);
        let holds_all = self.holds_all(&key);
        self.inner.swarm.want(key, owned, holds_all);
        self.inner
            .last_http_view_at
            .store(self.inner.host.now_ms(), Ordering::Relaxed);
        let owned = self.is_owned_blob(&key);
        if !owned {
            // `blob_core` keeps the counter, ledger and ceiling side effects; the response gets
            // its own session so the request can close it independently.
            let core = self.blob_core(&key).await.ok()?;
            let blob_local = holds_all
                || self.whole_here(&core)
                || blob.is_some_and(|b| {
                    b.block_length > 0
                        && b.block_offset
                            .checked_add(b.block_length)
                            .is_some_and(|end| {
                                end <= core.length()
                                    && core.count_local(b.block_offset, end) >= b.block_length
                            })
                });
            if !blob_local && core.core().peer_count() == 0 {
                self.inner.swarm.refresh_overlay(None);
            }
            // HTTP registers the requested key, not the failover key. The growth stop must
            // be able to reach that exact stream. Only the in-app reader can guard a gap.
            let guarded_http = http && self.downloads_incomplete();
            if guarded_http
                && self.media_download_blocked()
                && (core.length() == 0 || core.count_local(0, core.length()) < core.length())
            {
                return None;
            }
            let mut serve_key = if !blob_local
                && encryption_key.is_none()
                && !guarded_http
                && !self.media_download_blocked()
            {
                self.pick_copy(key).await.unwrap_or(key)
            } else {
                key
            };
            if !blob_local && self.cache_room_bytes().await < BLOB_BLOCK_SIZE {
                // The resolver does not know the range, so any local block may be the one asked for.
                let has_blocks = |s: &Session| s.count_local(0, s.length()) > 0;
                if serve_key != key && self.open_core(&serve_key).is_none_or(|s| !has_blocks(&s)) {
                    serve_key = key;
                }
                if serve_key == key && !has_blocks(&core) {
                    self.schedule_ceiling(None);
                    return None;
                }
            }
            // Serialize acquisition with the budget pass's final check and clear.
            // After this gate drops the response's own session protects the core.
            let _gate = self.hex_gate(serve_key).lock_owned().await;
            let session = self.open_key(serve_key, false).await.ok()?;
            // Selection can yield long enough for an LRU pass to have removed the
            // counter. Reattach while the response session now pins the core.
            if self.open_core(&serve_key).is_none() {
                self.blob_core(&serve_key).await.ok()?;
            }
            return Some(Resolved { session });
        }
        // The HTTP session lingers for 30 s so a seeking player does not reopen the core per range.
        if !self.inner.host.closing() && self.owned(&key).is_some() {
            self.http_session(&key).await;
        }
        let session = self.open_key(key, true).await.ok()?;
        Some(Resolved { session })
    }

    async fn http_session(&self, key: &[u8; 32]) -> Option<Arc<Session>> {
        let generation = self.inner.http_generation.fetch_add(1, Ordering::AcqRel) + 1;
        if lock(&self.inner.http_owned).len() >= MAX_HTTP_OWNED {
            let oldest = {
                let owned = lock(&self.inner.http_owned);
                let mut keys: Vec<[u8; 32]> = owned.keys().copied().collect();
                keys.sort();
                keys.first().copied()
            };
            if let Some(oldest) = oldest
                && let Some(rec) = lock(&self.inner.http_owned).remove(&oldest)
            {
                rec.session.close();
            }
        }
        let session = Arc::new(self.open_key(*key, true).await.ok()?);
        lock(&self.inner.http_owned).insert(
            *key,
            HttpOwned {
                session: session.clone(),
                generation,
            },
        );
        let inner = self.inner.clone();
        let key = *key;
        tokio::spawn(async move {
            tokio::time::sleep(HTTP_OWNED_TTL).await;
            let rec = {
                let mut owned = lock(&inner.http_owned);
                if owned.get(&key).is_some_and(|r| r.generation == generation) {
                    owned.remove(&key)
                } else {
                    None
                }
            };
            if let Some(rec) = rec {
                rec.session.close();
            }
        });
        Some(session)
    }
}

/// A legacy slot span with every op that points at it.
struct LegacyGroup {
    old_tag: String,
    blobs: [u8; 32],
    blob: BlobId,
    sha256: String,
    size: u64,
    ops: Vec<(String, Announce)>,
}

/// Reads a legacy slot span as the `PutSource` of a migration.
struct SlotSource<C: ChannelView, S: ContentSwarm, H: BlobHost> {
    blobs: Blobs<C, S, H>,
    slot: Arc<Session>,
    blob: BlobId,
    foreground: bool,
}

impl<C, S, H> SlotSource<C, S, H>
where
    C: ChannelView + 'static,
    S: ContentSwarm + 'static,
    H: BlobHost + 'static,
{
    fn new(blobs: Blobs<C, S, H>, slot: Arc<Session>, blob: BlobId, foreground: bool) -> Self {
        Self {
            blobs,
            slot,
            blob,
            foreground,
        }
    }
}

impl<C, S, H> PutSource for SlotSource<C, S, H>
where
    C: ChannelView + 'static,
    S: ContentSwarm + 'static,
    H: BlobHost + 'static,
{
    type Error = BlobsError;

    async fn open(
        &mut self,
        _offset: u64,
        _meta: &mut PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        let (reader, mut writer) = tokio::io::duplex(1024 * 1024);
        let slot = self.slot.clone();
        let blob = self.blob;
        let foreground = self.foreground;
        let inner = self.blobs.inner.clone();
        tokio::spawn(async move {
            let start = blob.block_offset;
            let end = blob.block_offset + blob.block_length;
            let mut index = start;
            'outer: while index < end {
                if inner.host.closing() {
                    break;
                }
                if !foreground
                    && (inner.swarm.down_bps() > 65536.0 || inner.swarm.up_bps() > 65536.0)
                {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    continue;
                }
                let batch_end = end.min(index + 64);
                for i in index..batch_end {
                    let block = slot
                        .get(
                            i,
                            GetOptions {
                                wait: false,
                                ..Default::default()
                            },
                        )
                        .await
                        .ok()
                        .flatten();
                    let Some(block) = block else { break 'outer };
                    if writer.write_all(&block).await.is_err() {
                        break 'outer;
                    }
                }
                index = batch_end;
            }
            let _ = writer.shutdown().await;
        });
        Ok(Box::pin(reader))
    }

    fn on_data(&mut self, _bytes: u64) {}

    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {}
}

fn destroy_bags(bags: &[RequestBag]) {
    for bag in bags {
        bag.destroy("warm range dropped");
    }
}

fn write_private(path: &std::path::Path, bytes: &[u8]) {
    let _ = write_private_atomic(path, bytes).ok();
}

fn write_private_atomic(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_data()?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, bytes)?;
    }
    std::fs::rename(&tmp, path)
}

async fn slot_has_blocks(slot: &Session, entry: &Announce) -> bool {
    if entry.blob.block_length == 0 {
        return entry.blob.byte_length == 0;
    }
    let end = entry.blob.block_offset + entry.blob.block_length;
    if slot.length() < end {
        return false;
    }
    (entry.blob.block_offset..end).all(|index| slot.has(index))
}

/// The running SHA-256 state a job carries (`hashState` base64, `hashBytes`), or nothing when the job has none.
fn saved_hash_state(meta: &PutMeta) -> Option<(Sha256State, u64)> {
    let text = meta.extra.get("hashState")?.as_str()?;
    let bytes = meta
        .extra
        .get("hashBytes")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Some((Sha256State::from_bytes(&base64_decode(text)?)?, bytes))
}

pub(super) fn announce_from_op(op: &Value) -> Option<Announce> {
    if op.get("type").and_then(Value::as_str) != Some("announce") {
        return None;
    }
    serde_json::from_value(op.clone()).ok()
}

fn blob_id(blob: &Blob) -> BlobId {
    BlobId {
        block_offset: blob.block_offset,
        block_length: blob.block_length,
        byte_offset: blob.byte_offset,
        byte_length: blob.byte_length,
    }
}

fn api_blob(blob: &BlobId) -> Blob {
    Blob {
        block_offset: blob.block_offset,
        block_length: blob.block_length,
        byte_offset: blob.byte_offset,
        byte_length: blob.byte_length,
        extra: Map::new(),
    }
}

fn watch_entry(entry: &Announce) -> crate::protocol::WatchEntry {
    crate::protocol::WatchEntry {
        id: entry.id.clone(),
        title: entry.title.clone(),
        sha256: Some(entry.sha256.clone()),
        blobs: entry.blobs.clone(),
        blob: Some(crate::protocol::BlobPointer {
            block_offset: entry.blob.block_offset,
            block_length: entry.blob.block_length,
            byte_offset: entry.blob.byte_offset,
            byte_length: entry.blob.byte_length,
        }),
        synthetic: entry.extra.get("synthetic") == Some(&serde_json::Value::Bool(true)),
    }
}

#[cfg(test)]
async fn connected_pin_reader(
    blocks: usize,
) -> (
    tempfile::TempDir,
    Arc<crate::node::core::CoreNode>,
    Corestore,
    Session,
    Arc<Session>,
) {
    let dir = tempfile::tempdir().expect("create pin storage");
    let node = crate::node::core::create_node(json!({
        "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true, "streamServer": false
    }))
    .await
    .expect("open pinning node");
    let source = Corestore::open(&dir.path().join("source")).expect("open source store");
    let writer = source
        .get(StoreGetOptions::name("film"))
        .await
        .expect("open film writer");
    writer
        .append(&vec![vec![8; 4096]; blocks])
        .await
        .expect("seed film blocks");
    let blobs = node.blobs();
    let reader = blobs
        .blob_core(writer.key())
        .await
        .expect("open film reader");
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let info = |is_initiator| protomux::StreamInfo {
        is_initiator,
        handshake_hash: Some([7; 64]),
        remote_public_key: None,
    };
    let a = protomux::Mux::new(ar, aw, info(true));
    let b = protomux::Mux::new(br, bw, info(false));
    writer.core().replicate(&a);
    reader.core().replicate(&b);
    tokio::time::timeout(Duration::from_secs(5), reader.get(0, Default::default()))
        .await
        .expect("first block arrives within five seconds")
        .expect("read first film block")
        .expect("first film block exists");
    assert!(reader.core().peer_count() > 0);
    node.set_test_free_bytes(4 << 30);
    (dir, node, source, writer, reader)
}

#[cfg(test)]
async fn wait_for_pin(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pin state changed");
}

#[cfg(test)]
async fn advance_pin_clock(elapsed: Duration) {
    // Let spawned timers register before the jump; keep real time for I/O and its timeouts.
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(elapsed).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
}

#[cfg(test)]
#[tokio::test]
async fn failed_pins_wait_without_blocking_new_or_explicit_downloads() {
    let (_dir, node, source, writer, reader) = connected_pin_reader(6).await;
    let blobs = node.blobs();
    let start = |key: &str, index| {
        let record: PinRecord = serde_json::from_value(json!({
            "key": key, "blobs": hex(writer.key()),
            "blob": {"blockOffset": index, "blockLength": 1, "byteLength": 4096}
        }))
        .expect("decode single-block pin");
        blobs
            .commit_pin(key, Some(record))
            .expect("save single-block pin");
        blobs.queue_pin_download(key);
    };
    let starts = |key: &str| {
        lock(&blobs.inner.pins)
            .starts
            .get(key)
            .copied()
            .unwrap_or_default()
    };
    let idle = || wait_for_pin(|| lock(&blobs.inner.pins).jobs.is_empty());
    node.set_test_free_bytes(1 << 30);
    start("delayed", 1);
    // Bound the observation even on the broken engine, which immediately starts the job again.
    wait_for_pin(|| starts("delayed") >= 2 || lock(&blobs.inner.pins).jobs.is_empty()).await;
    assert_eq!(starts("delayed"), 1);
    assert!(!reader.has(1));

    start("removed", 2);
    start("explicit", 3);
    idle().await;
    blobs
        .pin("removed", false)
        .await
        .expect("unpin waiting download");
    node.set_test_free_bytes(4 << 30);
    start("new", 4);
    blobs.queue_pin_download("explicit");
    idle().await;
    assert!(reader.has(4) && reader.has(3));
    assert!(!reader.has(1) && !reader.has(2));

    advance_pin_clock(PIN_RETRY_DELAY).await;
    wait_for_pin(|| starts("delayed") >= 2).await;
    idle().await;
    assert!(reader.has(1));
    assert!(!reader.has(2));
    assert_eq!(starts("removed"), 1);
    assert_eq!(starts("explicit"), 2);
    assert_eq!(starts("new"), 1);

    node.set_test_free_bytes(1 << 30);
    start("cancelled", 5);
    idle().await;
    blobs.stop_all_pin_downloads();
    node.set_test_free_bytes(4 << 30);
    advance_pin_clock(PIN_RETRY_DELAY).await;
    wait_for_pin(|| !lock(&blobs.inner.pins).retry_scheduled).await;
    idle().await;
    assert_eq!(starts("cancelled"), 1);
    assert!(!reader.has(5));
    node.close().await.expect("close pinning node");
    source.close().await;
}

#[cfg(test)]
async fn pin_stall_case(progress: bool) {
    let (_dir, node, source, writer, reader) = connected_pin_reader(1).await;
    let blobs = node.blobs();
    let record = serde_json::from_value(json!({
        "key": "film", "blobs": hex(writer.key()),
        "blob": {"blockOffset": 1, "blockLength": 2, "byteLength": 8192}
    }))
    .expect("decode two-block pin");
    blobs
        .commit_pin("film", Some(record))
        .expect("save two-block pin");
    blobs.queue_pin_download("film");
    let starts = || {
        lock(&blobs.inner.pins)
            .starts
            .get("film")
            .copied()
            .unwrap_or_default()
    };
    let waiting = || {
        lock(&blobs.inner.pins)
            .waiting
            .iter()
            .any(|key| key == "film")
    };
    wait_for_pin(|| starts() == 1).await;
    if progress {
        // The writer extends a live range after 70 s, then finishes it at 140 s.
        advance_pin_clock(Duration::from_secs(70)).await;
        let mut events = reader.events();
        writer
            .append(&[vec![9; 4096]])
            .await
            .expect("publish first pinned block");
        // has(1) is visible before the pin receives its wakeup. Wait for the broadcast.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let CoreEvent::Download { index: 1, .. } =
                    events.recv().await.expect("receive reader event")
                {
                    break;
                }
            }
        })
        .await
        .expect("first block downloaded");
        advance_pin_clock(Duration::from_secs(70)).await;
        writer
            .append(&[vec![10; 4096]])
            .await
            .expect("publish final pinned block");
        wait_for_pin(|| lock(&blobs.inner.pins).jobs.is_empty()).await;
        assert!(reader.has(2) && !waiting());
        assert_eq!(starts(), 1);
    } else {
        advance_pin_clock(Duration::from_secs(110)).await;
        assert!(lock(&blobs.inner.pins).jobs.contains_key("film"));
        advance_pin_clock(Duration::from_secs(10)).await;
        wait_for_pin(waiting).await;
        assert!(lock(&blobs.inner.pins).jobs.is_empty());
        advance_pin_clock(PIN_RETRY_DELAY - Duration::from_secs(10)).await;
        assert!(waiting());
        assert_eq!(starts(), 1);
        advance_pin_clock(Duration::from_secs(10)).await;
        wait_for_pin(|| starts() == 2).await;
        assert!(!waiting());
        blobs.stop_all_pin_downloads();
    }
    node.close().await.expect("close pinning node");
    source.close().await;
}

#[cfg(test)]
#[tokio::test]
async fn pin_progress_keeps_a_long_download_running() {
    tokio::time::timeout(Duration::from_secs(180), pin_stall_case(true))
        .await
        .expect("progressing pin completes before timeout");
}

#[cfg(test)]
#[tokio::test]
async fn stalled_pin_waits_for_the_retry_timer() {
    tokio::time::timeout(Duration::from_secs(220), pin_stall_case(false))
        .await
        .expect("stalled pin retries before timeout");
}

/// The ledger as `Blobs::open` leaves it: only what `cache-lru.json` lists, in this order.
#[cfg(test)]
fn restart_ledger(
    dir: &std::path::Path,
    node: &crate::node::core::CoreNode,
    list: &[([u8; 32], u64)],
) {
    let list: Map<String, Value> = list.iter().map(|(key, at)| (hex(key), json!(at))).collect();
    std::fs::write(dir.join("cache-lru.json"), Value::Object(list).to_string())
        .expect("write recency list");
    let blobs = node.blobs();
    {
        let mut ledger = lock(&blobs.inner.ledger);
        ledger.last_used.clear();
        ledger.next_use_seq = 0;
    }
    blobs.load_lru();
}

/// `blob_core` lists a film as open before it touches it, so a cache pass can meet films that only
/// `cache-lru.json` knows. Their times count, not their order in that file.
#[cfg(test)]
#[tokio::test]
async fn films_not_touched_since_the_start_rank_by_time() {
    let (dir, node, source, writer, _reader) = connected_pin_reader(1).await;
    let other = source
        .get(StoreGetOptions::name("other"))
        .await
        .expect("open other writer");
    let (later, earlier) = (*writer.key(), *other.key());
    let blobs = node.blobs();
    blobs.blob_core(&earlier).await.expect("open other film");
    let now = blobs.inner.host.now_ms();
    restart_ledger(
        dir.path(),
        &node,
        &[(later, now - 1_000), (earlier, now - 60_000)],
    );
    assert_eq!(
        blobs.resolve_playing_key(None, &HashSet::new()),
        Some(later),
        "the film used last is protected"
    );
    // A touch in this run counts more than any time in the file.
    blobs.touch_cached(Some(earlier));
    assert_eq!(
        blobs.resolve_playing_key(None, &HashSet::new()),
        Some(earlier),
        "the film opened now is protected"
    );
    node.close().await.expect("close node");
}

/// The first touch of a run can come after its first cache pass began.
#[cfg(test)]
#[tokio::test]
async fn the_first_pass_spares_a_film_opened_while_it_runs() {
    let (dir, node, _source, writer, _reader) = connected_pin_reader(1).await;
    let film = *writer.key();
    let blobs = node.blobs();
    restart_ledger(dir.path(), &node, &[]);
    let pass = lock(&blobs.inner.ledger).next_use_seq;
    blobs.touch_cached(Some(film));
    let (freed, _) = blobs.clear_blob_hex_guarded(&film, None, false, pass).await;
    assert_eq!(freed, 0, "a film opened after the pass began stays");
    let pass = lock(&blobs.inner.ledger).next_use_seq;
    let (freed, _) = blobs.clear_blob_hex_guarded(&film, None, false, pass).await;
    assert!(freed > 0, "a film opened before the pass goes");
    node.close().await.expect("close node");
}

/// A check that waited for the one before it obeys the minute that a refusal starts.
#[cfg(test)]
#[tokio::test]
async fn a_queued_automatic_check_waits_a_minute_after_a_refusal() {
    let (dir, node, _source, _writer, _reader) = connected_pin_reader(1).await;
    let blobs = node.blobs();
    let jobs = dir.path().join("jobs.json");
    std::fs::write(&jobs, "{").unwrap();
    lock(&blobs.inner.kept).retry_at = None;
    // The queue behind this lock: a check, the repair of the save list, a second check.
    let running = blobs.inner.rebuilding_kept.lock().await;
    let repair = async {
        let _turn = blobs.inner.rebuilding_kept.lock().await;
        std::fs::write(&jobs, "[]").unwrap();
    };
    let (first, (), second, ()) = tokio::join!(
        blobs.settle_kept(false),
        repair,
        blobs.settle_kept(false),
        async move { drop(running) }
    );
    assert!(!first, "the save list is damaged");
    assert!(!second, "the queued check waits a minute");
    assert!(blobs.settle_kept(true).await, "a person does not wait");
    node.close().await.expect("close node");
}

#[cfg(test)]
mod ranges_known_tests {
    use super::ranges_known;

    /// App `test/blob-ranges-known.test.js` ("a seeder whose ranges have not arrived is not
    /// counted as known: 0 whole peers is no verdict yet").
    #[test]
    fn a_seeder_whose_ranges_have_not_arrived_is_not_known() {
        assert!(
            !ranges_known(0, 0, 1),
            "a connected seeder whose ranges have not arrived is not known"
        );
        assert!(
            !ranges_known(1, 0, 1),
            "known ranges never report the seeder as 0 whole peers"
        );
        assert!(ranges_known(1, 1, 1), "the ranges arrived");
        assert!(
            !ranges_known(1, 1, 2),
            "a found peer without the core channel is not known"
        );
        assert!(ranges_known(0, 0, 0), "no peer found and none connected");
    }
}

#[cfg(test)]
mod memory_ceiling_tests {
    use super::{EMERGENCY_DISK_HEADROOM, ceiling_growth_step, should_defer_streaming_gc};

    #[test]
    fn small_cache_schedules_a_pass_before_exceeding_its_budget() {
        assert_eq!(ceiling_growth_step(100 * 1024 * 1024), 10 * 1024 * 1024);
        assert_eq!(ceiling_growth_step(26 * 1024 * 1024), 8 * 1024 * 1024);
        assert_eq!(ceiling_growth_step(5_000_000_000), 256 * 1024 * 1024);
    }

    #[test]
    fn defers_blocking_compaction_during_active_streaming_within_emergency_headroom() {
        let limit = 10 * 1024 * 1024 * 1024;
        assert!(should_defer_streaming_gc(
            true,
            false,
            limit + 512 * 1024 * 1024,
            limit
        ));
        assert!(should_defer_streaming_gc(
            true,
            false,
            limit + EMERGENCY_DISK_HEADROOM,
            limit
        ));
        assert!(!should_defer_streaming_gc(
            true,
            false,
            limit + EMERGENCY_DISK_HEADROOM + 1,
            limit
        ));
        assert!(!should_defer_streaming_gc(true, true, limit + 100, limit));
        assert!(!should_defer_streaming_gc(false, false, limit + 100, limit));
    }
}
