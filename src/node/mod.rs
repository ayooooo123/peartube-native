pub mod api;

use api::*;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use tokio::io::AsyncRead;
use tokio::sync::watch;

/// Input may resume at the offset supplied by the backend and update expected size.
pub trait PutSource: Send {
    type Error: std::error::Error + Send + Sync + 'static;
    fn open(
        &mut self,
        offset: u64,
        meta: &mut PutMeta,
    ) -> impl Future<Output = Result<Pin<Box<dyn AsyncRead + Send>>, Self::Error>> + Send;
    fn on_data(&mut self, bytes: u64);
    fn on_hash_state(&mut self, state: &[u8], bytes: u64);
}

/// The order of a node's writer changes, fixed when each is requested.
///
/// `renameWriter` reads a writer's role and grants it again: run beside a `revokeWriter` of the
/// same writer, its grant could land after the revoke and admit the writer back, and beside a
/// `grantWriter` that changes the role, it could grant the old role back. So each change starts
/// once every change requested before it ended, also when one between them was dropped before its
/// turn came (the app chains each change on the one before and drops none).
#[derive(Default)]
pub struct WriterOrder(std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<Handoff>>>);

impl WriterOrder {
    /// The next place in the order; it ends when the [`WriterTurn`] drops.
    pub fn turn(&self) -> WriterTurn {
        let (done, next) = tokio::sync::oneshot::channel();
        let before = self
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .replace(next);
        WriterTurn {
            before,
            done: Some(done),
        }
    }
}

/// What a turn dropped before its turn came sends the next one: the wait it had left, for the
/// change before it. A turn whose change ended sends nothing; its sender drops.
struct Handoff(tokio::sync::oneshot::Receiver<Handoff>);

/// A writer change's place in its node's [`WriterOrder`]. The default waits for nothing.
#[derive(Default)]
pub struct WriterTurn {
    /// The wait for the change before; `None` once that change ended.
    before: Option<tokio::sync::oneshot::Receiver<Handoff>>,
    /// Lets the next change go on when the turn drops.
    done: Option<tokio::sync::oneshot::Sender<Handoff>>,
}

impl WriterTurn {
    /// Waits until every change requested before this one ended. A caller may drop the wait: the
    /// turn keeps its place.
    pub async fn ready(&mut self) {
        while let Some(before) = self.before.as_mut() {
            self.before = before.await.ok().map(|Handoff(earlier)| earlier);
        }
    }
}

impl Drop for WriterTurn {
    fn drop(&mut self) {
        // Dropped before its turn came: the next change waits for the change before this one.
        if let (Some(before), Some(done)) = (self.before.take(), self.done.take()) {
            drop(done.send(Handoff(before)));
        }
    }
}

/// The answer to a vault unlock or setup while [`Node::hold_vault_keys`] holds them.
pub const VAULT_KEYS_HELD: &str = "The app is in the background: unlock the vault after it resumes";

/// Application-facing operations and native handles returned by `createNode`.
/// Native handles and streams are deliberately not JSON values.
pub trait Node: Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;
    type Store: Send + Sync;
    type Core: Send + Sync;
    type Channel: Send + Sync;
    /// Suspends and resumes the native swarm; see [`api::Swarm`].
    type Swarm: api::Swarm;
    type Dht: Send + Sync;
    type Connection: Send + Sync;
    type ConnectionSubscription: Send;
    type Lan: Send;
    type BlobServer: Send + Sync;
    /// A stream or resumable stream factory, including its progress/hash callbacks.
    type PutSource: PutSource<Error = Self::Error>;
    /// Rechunk callbacks and options, including non-JSON callback functions.
    type RechunkOptions: Send;

    fn store(&self) -> &Self::Store;
    fn channel(&self) -> &Self::Channel;
    fn swarm(&self) -> &Self::Swarm;
    /// The store half of `suspend()`/`resume()`, as a handle the backend keeps; see
    /// [`api::StoreSuspension`].
    fn store_suspension(&self) -> std::sync::Arc<dyn api::StoreSuspension>;
    fn dht(&self) -> &Self::Dht;
    fn blob_server(&self) -> &Self::BlobServer;
    fn private_routing(&self) -> bool;
    fn bootstrap(&self) -> Option<Value>;
    fn relay_through(&self) -> Option<Value>;
    fn peer_key(&self) -> String;
    fn closing(&self) -> bool;
    fn peer_connections(&self) -> Vec<Self::Connection>;
    fn on_connection(
        &self,
        callback: Box<dyn Fn(Self::Connection) + Send + Sync>,
    ) -> Self::ConnectionSubscription;
    fn onchange(&self) -> watch::Receiver<u64>;

    fn find_entry(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<Value>, Self::Error>> + Send;
    fn blob_core(&self, key: &str) -> impl Future<Output = Result<Self::Core, Self::Error>> + Send;
    fn seedable_cores(
        &self,
        include_cached: bool,
    ) -> impl Future<Output = Result<Vec<SeedableCore>, Self::Error>> + Send;
    fn has_lan(&self) -> impl Future<Output = bool> + Send;
    fn lan_endpoint(&self) -> impl Future<Output = Option<LanEndpoint>> + Send;
    fn dial_lan_peer(&self, endpoint: LanEndpoint) -> impl Future<Output = ()> + Send;
    fn join_peer(&self, key: &str, lan_first: bool) -> impl Future<Output = ()> + Send;
    fn leave_peer(&self, _key: &str) -> impl Future<Output = ()> + Send {
        async {}
    }
    fn evict_behind(
        &self,
        blobs: &str,
        blob: Blob,
        options: Value,
    ) -> impl Future<Output = Result<u64, Self::Error>> + Send;
    fn refresh_block_count(
        &self,
        core: &Self::Core,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn search(
        &self,
        id: Option<&str>,
        options: SearchOptions,
    ) -> impl Future<Output = Result<Vec<Entry>, Self::Error>> + Send;
    /// `searchGlobal({ query, id, limit })` (`search`): rows from relays this node does not
    /// follow. A node without global search refuses.
    fn search_global(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Value>, String>> + Send {
        self.search_global_with_mode(query, id, limit, crate::search::SearchMode::Foreground)
    }
    fn search_global_with_mode(
        &self,
        _query: &str,
        _id: Option<&Value>,
        _limit: usize,
        _mode: crate::search::SearchMode,
    ) -> impl Future<Output = Result<Vec<Value>, String>> + Send {
        async { Err("Global search is not available".to_owned()) }
    }
    /// `serveSearch(opts)`: answer global searches with the files `is_media` accepts, or stop.
    fn serve_search(&self, _is_media: Option<crate::search::IsMedia>) {}
    /// `publishMagnets(records, strict)`: validate, normalize, deduplicate, and store public magnet records.
    fn publish_magnets(
        &self,
        _records: Vec<crate::magnet_index::MagnetRecord>,
        _strict: bool,
    ) -> impl Future<Output = Result<crate::magnet_index::PublishStats, String>> + Send {
        async { Err("Magnet index is not available".to_owned()) }
    }
    /// `searchMagnets(query)`: query PearTube's P2P public magnet index.
    fn search_magnets(
        &self,
        _query: crate::magnet_index::MagnetQuery,
    ) -> impl Future<Output = Result<Vec<crate::magnet_index::MagnetHit>, String>> + Send {
        async { Err("Magnet index is not available".to_owned()) }
    }
    /// `serveMagnetIndex(enabled)`: enable or disable answering `peartube/magnet-index/v1` queries.
    fn serve_magnet_index(&self, _enabled: bool) {}
    fn put(
        &self,
        meta: PutMeta,
        source: Self::PutSource,
    ) -> impl Future<Output = Result<Announce, Self::Error>> + Send;
    fn drop_store(&self, name: &str) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn append(&self, op: Value) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// `append(op, { unadmittedWaitMs })`: [`Node::append`], except that a write this device
    /// cannot get admitted ends after `unadmitted_wait` with
    /// [`admission::AppendError::NotWritable`], which carries the still-running write.
    fn append_within(
        &self,
        op: Value,
        _unadmitted_wait: std::time::Duration,
    ) -> impl Future<Output = Result<(), admission::AppendError>> + Send {
        async move {
            self.append(op)
                .await
                .map_err(|error| admission::AppendError::Failed(error.to_string()))
        }
    }
    fn publish(
        &self,
        meta: PutMeta,
        source: Self::PutSource,
    ) -> impl Future<Output = Result<Published, Self::Error>> + Send;
    fn publish_channel(
        &self,
        meta_or_op: Value,
        source: Option<Self::PutSource>,
    ) -> impl Future<Output = Result<Published, Self::Error>> + Send;
    fn remove(&self, key: &str) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn publish_source(
        &self,
        source_key: &str,
        title: &str,
    ) -> impl Future<Output = Result<Value, Self::Error>> + Send;
    fn sync_local_channel(&self) -> impl Future<Output = Result<SyncResult, Self::Error>> + Send;
    fn rechunk_legacy_blobs(
        &self,
        options: Self::RechunkOptions,
    ) -> impl Future<Output = Result<RechunkResult, Self::Error>> + Send;
    fn unpublish_source(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Value, Self::Error>> + Send;
    fn published_sources(
        &self,
    ) -> impl Future<Output = Result<Vec<PublishedSource>, Self::Error>> + Send;
    fn add_source(
        &self,
        spec: SourceSpec,
        wake: bool,
    ) -> impl Future<Output = Result<Source, Self::Error>> + Send;
    fn remove_source(&self, key: &str)
    -> impl Future<Output = Result<Removed, Self::Error>> + Send;
    fn list_sources(&self) -> impl Future<Output = Vec<Source>> + Send;
    fn focus_source(&self, key: &str) -> impl Future<Output = Result<bool, Self::Error>> + Send;
    fn set_player_active(&self, active: bool) -> impl Future<Output = OkResult> + Send;
    fn active_source_count(&self) -> impl Future<Output = usize> + Send;
    fn overlay_topic_count(&self) -> impl Future<Output = usize> + Send;
    fn discovered_sources(
        &self,
    ) -> impl Future<Output = Result<Vec<DiscoveredSource>, Self::Error>> + Send;
    fn open_uri(
        &self,
        uri: &str,
        join_source: bool,
    ) -> impl Future<Output = Result<OpenUri, Self::Error>> + Send;
    fn warm(&self, entry: &Value) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn entry_health(&self, _entry: &Announce) -> EntryHealth {
        EntryHealth::default()
    }
    fn held_bytes(&self, _entry: &Announce) -> impl Future<Output = u64> + Send {
        async { 0 }
    }
    fn hold_copy(&self, _blobs: &str) -> impl Future<Output = Result<(), String>> + Send {
        async { Err("Saving an existing copy is not supported".into()) }
    }
    fn release_copy(&self, _blobs: &str) {}
    #[allow(clippy::too_many_arguments)]
    fn copy_existing(
        &self,
        _blobs: &str,
        _blob: Blob,
        _size: u64,
        _sha256: &str,
        _stall: std::time::Duration,
        _cancel: std::sync::Arc<crate::acquire::Cancel>,
        _on_bytes: std::sync::Arc<dyn Fn(u64) + Send + Sync>,
    ) -> impl Future<Output = Result<bool, String>> + Send {
        async { Ok(false) }
    }
    fn identity(
        &self,
        reveal_mnemonic: bool,
    ) -> impl Future<Output = Result<Identity, Self::Error>> + Send;
    /// `node.ensureVault()`: an identity with no vault on disk (a guest, or a device that never
    /// saved one) gets one.
    fn ensure_vault(&self) -> impl Future<Output = Result<EnsuredVault, CodedError>> + Send {
        async { Err(CodedError::new("Vault is not available")) }
    }
    fn vault_status(&self) -> impl Future<Output = VaultStatus> + Send {
        async {
            VaultStatus {
                configured: false,
                locked: false,
                channel_key: String::new(),
                owner_public_key: String::new(),
                seal_public_key: String::new(),
                slots: Vec::new(),
                pending_count: 0,
            }
        }
    }
    fn setup_vault(
        &self,
        _opts: Value,
    ) -> impl Future<Output = Result<VaultSetupResult, String>> + Send {
        async { Err("Vault is not available".to_owned()) }
    }
    fn unlock_vault(
        &self,
        _creds: Value,
    ) -> impl Future<Output = Result<VaultUnlockResult, String>> + Send {
        async { Err("Vault is not available".to_owned()) }
    }
    fn lock_vault(&self) -> impl Future<Output = VaultStatus> + Send {
        self.vault_status()
    }
    fn reopen_vault_key(&self) -> impl Future<Output = Option<String>> + Send {
        async { None }
    }
    /// While `held`, `setup_vault` and `unlock_vault` answer [`VAULT_KEYS_HELD`]: the app locked
    /// the vault for the background, and every caller (the host's lines, HRPC, the loopback HTTP
    /// API) waits for the resume. A node with no vault has no keys to hold.
    fn hold_vault_keys(&self, _held: bool) {}
    fn add_vault_slot(
        &self,
        _slot_opts: Value,
    ) -> impl Future<Output = Result<PublicVaultSlot, String>> + Send {
        async { Err("Vault is not available".to_owned()) }
    }
    fn remove_vault_slot(
        &self,
        _id: &str,
        _force: bool,
    ) -> impl Future<Output = Result<VaultRemoveSlotResult, String>> + Send {
        async { Err("Vault is not available".to_owned()) }
    }
    fn seal_pending(
        &self,
        record: Value,
    ) -> impl Future<Output = Result<VaultSealPendingResult, String>> + Send {
        self.seal_pending_for(record, "")
    }
    /// `seal_pending`, refused unless `owner` is empty or the vault's seal public key.
    fn seal_pending_for(
        &self,
        _record: Value,
        _owner: &str,
    ) -> impl Future<Output = Result<VaultSealPendingResult, String>> + Send {
        async { Err("Vault is not available".to_owned()) }
    }
    fn account_sync_status(&self) -> impl Future<Output = AccountSyncStatus> + Send {
        async { AccountSyncStatus::default() }
    }
    fn account_state(&self) -> impl Future<Output = Result<AccountState, String>> + Send {
        async { Err("Account sync is not available".to_owned()) }
    }
    fn account_put(
        &self,
        _key: &str,
        _value: Value,
    ) -> impl Future<Output = Result<AccountPutResult, String>> + Send {
        async { Err("Account sync is not available".to_owned()) }
    }
    /// `owner`: as for `seal_pending_for`.
    fn account_delete(
        &self,
        _key: &str,
        _owner: &str,
    ) -> impl Future<Output = Result<AccountDeleteResult, String>> + Send {
        async { Err("Account sync is not available".to_owned()) }
    }
    fn account_claim_device(
        &self,
        _alias: &str,
    ) -> impl Future<Output = Result<AccountClaimResult, String>> + Send {
        async { Err("Account sync is not available".to_owned()) }
    }
    fn on_account_change(&self) -> watch::Receiver<u64> {
        watch::channel(0u64).1
    }
    /// False only while a locked first start is waiting to open its primary tracker.
    fn channel_ready(&self) -> bool {
        true
    }
    /// `node.onVaultUnlock`: the value changes on each vault unlock. A node without a vault never changes it.
    fn on_vault_unlock(&self) -> watch::Receiver<u64> {
        watch::channel(0u64).1
    }
    fn pair_start(
        &self,
        _opts: PairStartOptions,
    ) -> impl Future<Output = Result<PairStatus, CodedError>> + Send {
        async { Err(CodedError::new("Device pairing is not available")) }
    }
    fn pair_cancel(&self, _reason: &str) -> impl Future<Output = PairStatus> + Send {
        async { PairStatus::default() }
    }
    fn pair_status(&self) -> impl Future<Output = PairStatus> + Send {
        async { PairStatus::default() }
    }
    fn pair_approve(
        &self,
        _request_id: &str,
    ) -> impl Future<Output = Result<PairApproveResult, CodedError>> + Send {
        async { Err(CodedError::new("Device pairing is not available")) }
    }
    fn pair_deny(
        &self,
        _request_id: &str,
        _reason: &str,
    ) -> impl Future<Output = Result<PairDenyResult, CodedError>> + Send {
        async { Err(CodedError::new("Device pairing is not available")) }
    }
    /// `node.pairAccept(opts)`: the phone side of a candidate (`m=c`) pairing link.
    fn pair_accept(
        &self,
        _opts: PairAcceptOptions,
    ) -> impl Future<Output = Result<PairAcceptResult, CodedError>> + Send {
        async { Err(CodedError::new("Device pairing is not available")) }
    }
    fn pair_join(
        &self,
        _opts: PairJoinOptions,
    ) -> impl Future<Output = Result<PairJoinResult, String>> + Send {
        async { Err("Device pairing is not available".to_owned()) }
    }
    fn on_pair_change(&self) -> watch::Receiver<u64> {
        watch::channel(0u64).1
    }
    /// `node.onPairEvent(fn)`: one JSON event per pairing step.
    fn on_pair_event(&self) -> tokio::sync::broadcast::Receiver<Value> {
        tokio::sync::broadcast::channel(1).1
    }
    /// `node.migrateLocalLibrary(opts)`.
    fn migrate_local_library(
        &self,
        _opts: MigrateOptions,
    ) -> impl Future<Output = Result<MigrateResult, String>> + Send {
        async { Err("Library migration is not available".to_owned()) }
    }
    fn grant_writer(
        &self,
        writer: &str,
        role: &str,
        alias: &str,
    ) -> impl Future<Output = Result<Grant, Self::Error>> + Send;
    /// The next place in the order of this node's writer changes (see [`WriterOrder`]): take it
    /// when `grantWriter`, `revokeWriter` or `renameWriter` is requested, and hold it until the
    /// change ends.
    fn writer_turn(&self) -> WriterTurn {
        WriterTurn::default()
    }
    fn revoke_writer(
        &self,
        writer: &str,
        purge_entries: bool,
    ) -> impl Future<Output = Result<Revoke, Self::Error>> + Send;
    fn claim_with_seed(
        &self,
        master_seed: &str,
        alias: &str,
    ) -> impl Future<Output = Result<Claim, Self::Error>> + Send;
    fn rename_writer(
        &self,
        writer: &str,
        name: &str,
    ) -> impl Future<Output = Result<Rename, Self::Error>> + Send;
    fn claim_with_mnemonic(
        &self,
        mnemonic: &str,
        alias: &str,
    ) -> impl Future<Output = Result<Claim, Self::Error>> + Send;
    fn generate_recovery_phrase(&self, word_count: usize) -> RecoveryPhrase {
        let (mnemonic, channel_key, account_key) =
            crate::mnemonic::generate_recovery_phrase(word_count);
        RecoveryPhrase {
            mnemonic,
            channel_key,
            account_key,
        }
    }
    fn rotate_epoch(&self) -> impl Future<Output = Result<Epoch, Self::Error>> + Send;
    fn set_allowed_peers(
        &self,
        peers: Option<Vec<String>>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn clear_cache(
        &self,
        key: Option<&str>,
        keep_blobs_hex: Option<&str>,
    ) -> impl Future<Output = Result<CacheCleared, Self::Error>> + Send;
    fn pin(
        &self,
        _key: &str,
        _on: bool,
    ) -> impl Future<Output = Result<PinResult, CodedError>> + Send {
        async { Err(CodedError::new("Pinning is not available")) }
    }
    fn pins(&self) -> impl Future<Output = Vec<PinEntry>> + Send {
        async { Vec::new() }
    }
    fn storage_breakdown(
        &self,
        _opts: StorageBreakdownOptions,
    ) -> impl Future<Output = Value> + Send {
        async { Value::Null }
    }
    /// `reclaimLegacyStorage({ legacyDirs, protectDirs, importDiscoverFollows })`.
    fn reclaim_legacy_storage(
        &self,
        _legacy_dirs: Vec<String>,
        _protect_dirs: Vec<String>,
        _import_follows: Option<migrate::FollowsImporter>,
    ) -> impl Future<Output = Result<ReclaimLegacyStorageResult, String>> + Send {
        async { Ok(ReclaimLegacyStorageResult::default()) }
    }
    /// Read-only check that every block in `[block_offset, block_offset + block_length)` is stored
    /// locally in `blobs_hex`.
    fn has_blob_blocks(
        &self,
        _blobs_hex: &str,
        _block_offset: u64,
        _block_length: u64,
    ) -> impl Future<Output = bool> + Send {
        async { false }
    }
    fn set_cache_max_bytes(&self, bytes: f64) -> impl Future<Output = u64> + Send;
    fn enforce_cache_ceiling(
        &self,
        keep_hex: Option<&str>,
    ) -> impl Future<Output = Result<CacheCeiling, Self::Error>> + Send;
    fn gc_storage(
        &self,
        full: bool,
        streaming: bool,
    ) -> impl Future<Output = Result<StorageGc, Self::Error>> + Send;
    fn status(&self) -> impl Future<Output = Status> + Send;
    fn stream_url(&self, entry: &Announce) -> impl Future<Output = String> + Send;
    fn http_viewing(&self) -> impl Future<Output = bool> + Send;
    fn mark_bulk_peer(&self, key: &str, on: bool) -> impl Future<Output = ()> + Send;
    /// `node.isSourcePeer(hex)`: this peer has sent this node verified blocks.
    fn is_source_peer(&self, key: &str) -> impl Future<Output = bool> + Send;
    fn set_lan(
        &self,
        lan: Option<Self::Lan>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn lan_stats(&self) -> impl Future<Output = Option<Value>> + Send;
    fn meta(&self) -> Option<std::sync::Arc<meta::MetaStore>> {
        None
    }
    /// Persists active DHT routing-table nodes to `<storage>/dht-nodes.json` before suspend/close.
    fn flush_dht_cache(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Suspends the node's local blob HTTP server (aborts active streams & closes idle sockets).
    fn suspend_blob_server(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Resumes the node's local blob HTTP server after [`Self::suspend_blob_server`].
    fn resume_blob_server(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// The start of `close()` (`ctx.life.closing = true`), from outside the worker loop: a call
    /// that still waits, such as a write waiting for a grant that may never come, ends with
    /// "Node closed before the write was durable", so the loop reaches its shutdown.
    fn begin_close(&self) {}
    /// `rollback()` of a replacement start: a start that replaced the account and was rejected
    /// after this node opened puts the old records back. The default does nothing: only the core
    /// node keeps a record to undo.
    fn rollback_start_replacement(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }
    /// `clear()` of a replacement start: the start succeeded; the records are dropped. The default
    /// does nothing: only the core node keeps a record to drop.
    fn commit_start_replacement(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
    fn close(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

pub mod account;
pub mod admission;
pub mod blobs;
pub mod catalog;
pub mod channel;
pub mod core;
pub mod dht_cache;
pub mod factory;
mod founder;
pub mod hash_state;
mod kept_copies;
mod key_order;
pub mod local_db;
pub mod meta;
pub mod meta_helpers;
pub mod meta_tombstones;
pub mod migrate;
pub mod network;
pub mod pair_candidate_dialer;
pub mod pair_candidate_host;
#[cfg(test)]
mod pair_matrix;
pub mod pair_transport;
pub mod pairing;
pub mod replication;
pub mod safe_dir_scan;
pub mod sources;
pub mod storage;
pub mod storage_breakdown;
pub mod swarm_health;
#[cfg(test)]
mod writer_order_tests;

pub mod apply;
