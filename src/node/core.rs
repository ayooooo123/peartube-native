//! `src/index.js`: `createNode` — the node the app, the API and the cast controller drive.
//!
//! One `CoreNode` owns the Corestore, the channel, the swarm, the blob store, the followed-channel
//! pool and the catalog, in the reference's opening order, and closes them in the reference's
//! closing order.

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use corestore::Corestore;
use hypercore::core::Session;
use serde_json::{Map, Value, json};
use tokio::io::AsyncRead;
use tokio::sync::watch;

use super::Node;
use super::PutSource;
use super::account::{AccountHost, AccountOptions, AccountSync};
use super::api::Identity as ApiIdentity;
use super::api::PutMeta as BlobPutMeta;
use super::api::*;
use super::apply::{Apply, Mirror};
use super::blobs::{BlobHost, Blobs, BlobsError, Compact, EvictOptions, RechunkOptions};
use super::catalog::{Catalog, CatalogBlobs, PrimaryScan};
use super::channel::{AppendAuthority, Channel, ChannelError, Hooks};
use super::local_db::LocalDb;
use super::meta::{MetaDeps, MetaStore};
use super::meta_helpers::{MetaSourceSpec, parse_meta_spec_value};
use super::network::{LanBinding, Network, NetworkSwarm};
use super::pairing::{DevicePairing, PairHost};
use super::replication::ScopedReplication;
use super::sources::{Sources, SourcesDeps};
use super::storage::Storage;
use crate::acquire::JobSource;
use crate::app_settings::{js_string, js_truthy};
use crate::identity::{Channel as IdentityChannel, Identity as IdentityStore, IdentityContext};
use crate::protocol::{hex_encode, is_hex64};
use hyperblobs::BlobId;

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

/// `createNode`'s error: a message the host shows.
#[derive(Debug)]
pub struct NodeError(String);

impl NodeError {
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for NodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NodeError {}

impl From<BlobsError> for NodeError {
    fn from(error: BlobsError) -> Self {
        Self(error.to_string())
    }
}

impl From<ChannelError> for NodeError {
    fn from(error: ChannelError) -> Self {
        Self(error.to_string())
    }
}

impl From<String> for NodeError {
    fn from(error: String) -> Self {
        Self(error)
    }
}

/// Only the test's freshly derived channel can consume this one-shot append failure.
#[cfg(test)]
pub(crate) static FAIL_CLAIM_APPEND: std::sync::LazyLock<Mutex<HashSet<String>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashSet::new()));

impl From<corestore::Error> for NodeError {
    fn from(error: corestore::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<std::io::Error> for NodeError {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<crate::identity::IdentityError> for NodeError {
    fn from(error: crate::identity::IdentityError) -> Self {
        Self(error.to_string())
    }
}

impl From<crate::protocol::UriError> for NodeError {
    fn from(error: crate::protocol::UriError) -> Self {
        Self(error.to_string())
    }
}

/// The acquirer's failures reach the node as its own error, as they do through the app's `put`.
impl From<crate::acquire::AcquireError> for NodeError {
    fn from(error: crate::acquire::AcquireError) -> Self {
        Self(error.message())
    }
}

/// A publish input: bytes already in memory, a file read from disk, or a resumable source the
/// acquirer and the mirror hand over (`PutStreamFactory`).
pub struct NodeSource {
    bytes: Option<Vec<u8>>,
    file: Option<PathBuf>,
    stream: Option<JobSource<NodeError>>,
    position: u64,
}

impl NodeSource {
    pub fn bytes(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: Some(bytes.into()),
            file: None,
            stream: None,
            position: 0,
        }
    }

    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            bytes: None,
            file: Some(path.into()),
            stream: None,
            position: 0,
        }
    }

    /// A source that opens at the offset the core already holds, so a reconnect resumes.
    pub fn resumable(stream: JobSource<NodeError>) -> Self {
        Self {
            bytes: None,
            file: None,
            stream: Some(stream),
            position: 0,
        }
    }
}

impl PutSource for NodeSource {
    type Error = NodeError;

    async fn open(
        &mut self,
        offset: u64,
        meta: &mut BlobPutMeta,
    ) -> Result<Pin<Box<dyn AsyncRead + Send>>, NodeError> {
        if let Some(stream) = &mut self.stream {
            let reader = stream.open(offset, meta).await?;
            let boxed: Box<dyn AsyncRead + Send> = reader;
            return Ok(Box::into_pin(boxed));
        }
        let mut cursor = 0u64;
        if let Some(bytes) = &self.bytes {
            cursor = offset.min(bytes.len() as u64);
            let tail = bytes[cursor as usize..].to_vec();
            if meta.expected_size.is_none() {
                meta.expected_size = Some(Some(bytes.len() as u64));
            }
            return Ok(Box::pin(std::io::Cursor::new(tail)));
        }
        let Some(file) = &self.file else {
            return Err(NodeError("no source".into()));
        };
        let mut handle = tokio::fs::File::open(file).await?;
        if meta.expected_size.is_none()
            && let Ok(stat) = handle.metadata().await
        {
            meta.expected_size = Some(Some(stat.len()));
        }
        if offset > 0 {
            use tokio::io::AsyncSeekExt;
            handle.seek(std::io::SeekFrom::Start(offset)).await?;
            cursor = offset;
        }
        self.position = cursor;
        Ok(Box::pin(handle))
    }

    fn on_data(&mut self, bytes: u64) {
        if let Some(stream) = &mut self.stream {
            stream.on_data(bytes);
        }
        self.position = bytes;
    }

    fn on_hash_state(&mut self, state: &[u8], bytes: u64) {
        if let Some(stream) = &mut self.stream {
            stream.on_hash_state(state, bytes);
        }
    }
}

/// `node.put`'s source factory for this node: what the acquirer and the mirror build a source with.
pub struct NodeStreams;

impl crate::acquire::PutStreamFactory<CoreNode> for NodeStreams {
    fn resumable(&self, source: JobSource<NodeError>) -> NodeSource {
        NodeSource::resumable(source)
    }

    fn reader(&self, source: JobSource<NodeError>) -> NodeSource {
        NodeSource::resumable(source)
    }
}

/// The mirror's `blob-rechunk` options for this node: its callbacks see the app's JSON shapes.
impl crate::mirror::RechunkOptionsFactory<CoreNode> for NodeStreams {
    fn make(&self, options: crate::mirror::RechunkOptions) -> super::blobs::RechunkOptions {
        let crate::mirror::RechunkOptions {
            id,
            foreground,
            limit,
            on_migrate,
            on_progress,
        } = options;
        super::blobs::RechunkOptions {
            id,
            foreground,
            limit,
            on_progress: Some(Box::new(move |p: &super::blobs::MigrationProgress| {
                on_progress(serde_json::json!({
                    "total": p.total,
                    "migrated": p.migrated,
                    "deduped": p.deduped,
                    "remaining": p.remaining,
                    "migratedBytes": p.migrated_bytes,
                    "currentId": p.current_id,
                    "currentTitle": p.current_title,
                }))
            })),
            on_migrate: Some(Box::new(
                move |old_tag: &str, target: &Announce, _sample: &Announce| {
                    on_migrate(old_tag, serde_json::to_value(target).unwrap_or(Value::Null))
                },
            )),
        }
    }
}

/// The channel handle `identity.rs` and the blob host call back into once it exists.
#[derive(Clone, Default)]
pub struct ChannelHandle(Arc<Mutex<Option<Arc<Channel>>>>);

impl ChannelHandle {
    fn set(&self, channel: Arc<Channel>) {
        *lock(&self.0) = Some(channel);
    }

    pub fn get(&self) -> Option<Arc<Channel>> {
        lock(&self.0).clone()
    }

    fn require(&self) -> Arc<Channel> {
        self.get()
            .unwrap_or_else(|| panic!("channel used before it opened"))
    }
}

impl IdentityChannel for ChannelHandle {
    fn primary_key(&self) -> String {
        self.require().primary_key()
    }

    fn writable(&self) -> bool {
        self.require().writable()
    }

    fn local_key(&self) -> String {
        self.require().local_key()
    }

    async fn append(&mut self, op: Value) -> Result<(), String> {
        #[cfg(test)]
        if op["type"] == "claim" && lock(&FAIL_CLAIM_APPEND).remove(&self.require().primary_key()) {
            return Err("injected claim failure".to_owned());
        }
        self.require()
            .append(op)
            .await
            .map_err(|error| error.to_string())
    }

    async fn current_channel_epoch(&mut self) -> u64 {
        self.require().current_epoch().await
    }

    async fn local_role(&mut self) -> Option<String> {
        self.require().local_role().await
    }

    async fn list_writers(&mut self) -> Vec<Value> {
        self.require().list_writers().await
    }

    fn is_guest(&self) -> bool {
        self.get().is_some_and(|channel| channel.is_guest())
    }

    fn update(&mut self) {
        if let Some(channel) = self.get() {
            channel.changed();
        }
    }
}

/// The vault-backed claim source for channel writes.
struct Authority(Weak<Shared>);

impl AppendAuthority for Authority {
    fn vault_channel_key(&self) -> Option<String> {
        let shared = self.0.upgrade()?;
        let vault = lock(&shared.vault);
        vault.as_ref().map(|vault| vault.channel_key.clone())
    }

    fn owner_public_key(&self) -> Option<String> {
        let shared = self.0.upgrade()?;
        let vault = lock(&shared.vault);
        vault.as_ref().map(|vault| vault.owner_public_key.clone())
    }

    fn sign_claim(&self, channel: &str, writer: &str) -> Option<String> {
        let shared = self.0.upgrade()?;
        let vault = lock(&shared.vault);
        vault
            .as_ref()
            .map(|vault| vault.sign_claim(channel, writer))
    }

    fn vault_locked(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| shared.is_vault_locked())
    }

    fn vault_generation(&self) -> u64 {
        self.0
            .upgrade()
            .map_or(0, |shared| shared.vault_generation.load(Ordering::Acquire))
    }

    fn epoch_access(&self, epoch: u64) -> Option<(String, String)> {
        let shared = self.0.upgrade()?;
        let channel_key = shared.channel.get()?.primary_key();
        let vault = lock(&shared.vault);
        let vault = vault.as_ref()?;
        let epoch_key = hex(&vault.epoch_key(&channel_key, epoch));
        let access_uri = crate::mnemonic::format_access_uri(&channel_key, epoch, &epoch_key);
        Some((epoch_key, access_uri))
    }
}

/// `BlobHost` over the node.
pub struct Host(Weak<Shared>);

impl BlobHost for Host {
    fn closing(&self) -> bool {
        self.0
            .upgrade()
            .is_none_or(|shared| shared.closing.load(Ordering::Acquire))
    }

    fn update(&self) {
        if let Some(shared) = self.0.upgrade() {
            shared.changed();
        }
    }

    fn now_ms(&self) -> u64 {
        now_ms()
    }

    fn has_vault(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| lock(&shared.vault).is_some())
    }

    fn epoch_key(&self, channel_hex: &str, epoch: u64) -> Option<[u8; 32]> {
        let shared = self.0.upgrade()?;
        let vault = lock(&shared.vault);
        vault
            .as_ref()
            .map(|vault| vault.epoch_key(channel_hex, epoch))
    }

    fn access_key(&self, channel_hex: &str, epoch: u64) -> Option<[u8; 32]> {
        let shared = self.0.upgrade()?;
        let keys = lock(&shared.access_keys);
        let saved = keys.get(&format!("{channel_hex}:{epoch}"))?;
        parse_hex32(&js_string(saved))
    }

    fn find_announce(&self, key: &str) -> super::blobs::SendFuture<'_, Option<Announce>> {
        let shared = self.0.upgrade();
        let key = key.to_owned();
        Box::pin(async move {
            let catalog = shared.as_ref()?.catalog.get()?.clone();
            let value = catalog.find_entry(&key).await?;
            serde_json::from_value(value).ok()
        })
    }

    fn slot_references(
        &self,
        key: [u8; 32],
    ) -> super::blobs::SendFuture<'_, Vec<super::api::Blob>> {
        let shared = self.0.upgrade();
        Box::pin(async move {
            let Some(catalog) = shared.as_ref().and_then(|shared| shared.catalog.get()) else {
                return Vec::new();
            };
            catalog
                .entries_of_blob(&key)
                .await
                .into_iter()
                .map(|(_, blob)| blob)
                .collect()
        })
    }

    fn ephemeral_announces(&self) -> super::blobs::SendFuture<'_, Vec<Announce>> {
        let shared = self.0.upgrade();
        Box::pin(async move {
            let Some(catalog) = shared.as_ref().and_then(|shared| shared.catalog.get()) else {
                return Vec::new();
            };
            catalog.ephemeral_announces()
        })
    }

    fn refresh_catalog(&self) -> super::blobs::SendFuture<'_, ()> {
        let shared = self.0.upgrade();
        Box::pin(async move {
            let Some(catalog) = shared.as_ref().and_then(|shared| shared.catalog.get()) else {
                return;
            };
            let _ = catalog.search(None, SearchOptions::default()).await;
        })
    }

    fn db_disk_bytes(&self) -> u64 {
        self.0.upgrade().map_or(0, |shared| {
            dir_bytes(&shared.storage.path().join("corestore"))
        })
    }

    fn free_bytes(&self) -> Option<u64> {
        self.0
            .upgrade()
            .and_then(|shared| crate::cast::disk::free_disk_bytes(shared.storage.path()))
    }

    fn flush(&self) -> super::blobs::SendFuture<'_, ()> {
        let shared = self.0.upgrade();
        Box::pin(async move {
            if let Some(shared) = shared {
                let _flushed = tokio::task::spawn_blocking(move || {
                    if let Err(err) = shared.local_db.flush_cf() {
                        eprintln!("local-db: cf_flush during storage flush failed: {err}");
                    }
                    shared.storage.flush();
                })
                .await
                .is_ok();
            }
        })
    }

    fn compact(&self, policy: Compact) -> super::blobs::SendFuture<'_, ()> {
        let shared = self.0.upgrade();
        let relocate = policy.relocate_blobs();
        Box::pin(async move {
            if let Some(shared) = shared {
                let _ = tokio::task::spawn_blocking(move || shared.storage.compact(relocate)).await;
            }
        })
    }

    fn compact_core_blocks(
        &self,
        data_pointer: u64,
        start_block: u64,
        end_block: u64,
        policy: Compact,
    ) -> super::blobs::SendFuture<'_, ()> {
        let shared = self.0.upgrade();
        let relocate = policy.relocate_blobs();
        Box::pin(async move {
            if let Some(shared) = shared
                && let Err(err) = tokio::task::spawn_blocking(move || {
                    shared.storage.compact_core_blocks(
                        data_pointer,
                        start_block,
                        end_block,
                        relocate,
                    );
                })
                .await
            {
                eprintln!("storage: compact_core_blocks task failed: {err}");
            }
        })
    }

    fn register_owned_disc(&self, disc: [u8; 32]) {
        if let Some(shared) = self.0.upgrade()
            && let Some(channel) = shared.channel.get()
        {
            shared
                .replication
                .register_discovery_key(disc, &format!("channel:{}", channel.primary_key()));
        }
    }

    fn register_channel_core(&self, core: &hypercore::Core) {
        if let Some(shared) = self.0.upgrade()
            && let Some(channel) = shared.channel.get()
        {
            shared.watch_core_anomalies(core);
            shared
                .replication
                .register_core(core, &format!("channel:{}", channel.primary_key()));
        }
    }

    fn register_channel_blob_key(&self, key: [u8; 32]) {
        if let Some(shared) = self.0.upgrade()
            && let Some(channel) = shared.channel.get()
        {
            shared
                .replication
                .register_key(key, &format!("channel:{}", channel.primary_key()));
        }
    }

    fn register_blob_core(&self, core: &hypercore::Core, key: [u8; 32]) {
        if let Some(shared) = self.0.upgrade() {
            shared.replication.register_blob_core(core, key);
        }
    }

    fn known_system_discs(&self) -> super::blobs::SendFuture<'_, HashSet<[u8; 32]>> {
        let shared = self.0.upgrade();
        Box::pin(async move {
            let Some(shared) = shared else {
                return HashSet::new();
            };
            collect_known_system_discs(&shared).await
        })
    }

    fn scopes_for_discovery(&self, disc: &[u8; 32]) -> Vec<String> {
        self.0.upgrade().map_or_else(Vec::new, |shared| {
            shared.replication.scopes_for_discovery(disc)
        })
    }
}

async fn collect_known_system_discs(shared: &Shared) -> HashSet<[u8; 32]> {
    let mut discs = HashSet::new();
    if let Some(channel) = shared.channel.get() {
        discs.extend(channel.known_system_discs().await);
    }
    if let Some(sources) = shared.sources.get() {
        discs.extend(sources.known_system_discs().await);
    }
    discs
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0;
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        total += if metadata.is_dir() {
            dir_bytes(&entry.path())
        } else {
            metadata.len()
        };
    }
    total
}

/// The node's storage and the late-bound halves of its graph.
pub struct Shared {
    pub storage: Storage,
    pub local_db: Arc<LocalDb>,
    pub opts: Value,
    memory_window_budget: Option<Arc<tokio::sync::Semaphore>>,
    pub closing: Arc<AtomicBool>,
    /// Scoped per-connection core & wakeup replication controller.
    pub replication: Arc<ScopedReplication>,
    pub channel: OnceLock<Arc<Channel>>,
    pub net: OnceLock<Arc<Network>>,
    pub blobs: OnceLock<Blobs<Arc<Channel>, Arc<Network>, Host>>,
    pub sources: OnceLock<Arc<Sources>>,
    pub catalog: OnceLock<Arc<Catalog>>,
    pub meta: OnceLock<Arc<MetaStore>>,
    pub account: OnceLock<Arc<AccountSync>>,
    pub pairing: OnceLock<Arc<DevicePairing>>,
    pub identity: tokio::sync::Mutex<Option<IdentityStore<ChannelHandle>>>,
    pub vault: Mutex<Option<crate::mnemonic::Identity>>,
    /// Bumped whenever `vault` becomes another vault or none (lock, unlock, seed switch).
    pub vault_generation: AtomicU64,
    pub vault_locked: AtomicBool,
    /// [`Node::hold_vault_keys`]. Read under the `identity` lock, so an unlock either finishes
    /// before the app's suspend locks the vault or sees the hold.
    vault_keys_held: AtomicBool,
    pub founded_key: Mutex<String>,
    pub access_keys: Mutex<Map<String, Value>>,
    pub handle: ChannelHandle,
    pub changes: Mutex<Option<watch::Sender<u64>>>,
    /// Counts the vault unlocks. Each one wakes the `on_vault_unlock` receivers.
    pub vault_unlocks: watch::Sender<u64>,
    pub primary_alias: Mutex<String>,
    pub close_started: Mutex<bool>,
    /// The order of `revokeWriter` and `renameWriter`, from the app loop and the HTTP API.
    pub writer_order: super::WriterOrder,
    pub swarm_cell: OnceLock<NetworkSwarm>,
    pub dht: OnceLock<peeroxide_dht::hyperdht::HyperDhtHandle>,
    pub blob_server: OnceLock<std::net::SocketAddr>,
    pub blob_server_init: tokio::sync::Mutex<()>,
    pub stream_addr: std::net::SocketAddr,
    pub stream_window: u64,
    /// `migrateLocalLibrary`'s `inflight` run.
    pub migrate_inflight: Mutex<Option<super::migrate::MigrateRun>>,
    /// Join-mode flag of the Account Sync session before a candidate seed switch started.
    pub prior_account_join: AtomicBool,
    /// Monotonic token generator for candidate seed-switch transactions.
    pub seed_switch_next: AtomicU64,
    /// Owning token of the currently in-flight candidate seed switch, if any.
    pub active_seed_switch: Mutex<Option<u64>>,
    /// Core keys that already have a live anomaly telemetry watcher task.
    watched_anomaly_cores: Arc<Mutex<HashSet<[u8; 32]>>>,
}

impl Shared {
    /// Subscribes once per core key to `CoreEvent::{Conflict, VerificationError, InvalidRequest}`
    /// and logs warnings with the core's hex key and message.
    fn watch_core_anomalies(&self, core: &hypercore::Core) {
        let key = *core.key();
        if !lock(&self.watched_anomaly_cores).insert(key) {
            return;
        }
        let mut events = core.events();
        let watched = Arc::clone(&self.watched_anomaly_cores);
        let key_hex = hex(&key);
        tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(hypercore::CoreEvent::Conflict { length, fork }) => {
                        eprintln!(
                            "hypercore anomaly [conflict] key={key_hex} length={length} fork={fork}"
                        );
                    }
                    Ok(hypercore::CoreEvent::VerificationError { from, message }) => {
                        let peer = from
                            .as_ref()
                            .map(|k| hex(k))
                            .unwrap_or_else(|| "unknown".to_owned());
                        eprintln!(
                            "hypercore anomaly [verification-error] key={key_hex} peer={peer} message={message}"
                        );
                    }
                    Ok(hypercore::CoreEvent::InvalidRequest {
                        from,
                        count,
                        message,
                    }) => {
                        let peer = from
                            .as_ref()
                            .map(|k| hex(k))
                            .unwrap_or_else(|| "unknown".to_owned());
                        eprintln!(
                            "hypercore anomaly [invalid-request] key={key_hex} peer={peer} count={count} message={message}"
                        );
                    }
                    Ok(hypercore::CoreEvent::Close) => break,
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            lock(&watched).remove(&key);
        });
    }
    /// Copies the vault and saved access keys out for the synchronous callers.
    fn refresh_from(&self, identity: &IdentityStore<ChannelHandle>) {
        let mut slot = lock(&self.vault);
        let next = identity.id_vault().cloned();
        let same = match (slot.as_ref(), next.as_ref()) {
            (Some(old), Some(new)) => old.master_seed == new.master_seed,
            (None, None) => true,
            _ => false,
        };
        if !same {
            self.vault_generation.fetch_add(1, Ordering::AcqRel);
        }
        if let Some(mut old) = slot.take() {
            old.zeroize();
        }
        *slot = next;
        self.vault_locked
            .store(identity.is_vault_locked(), Ordering::Release);
        // What Account Sync reads: `foundedKey() || vaultMetadata()?.founded || ''`.
        let founded = identity.founded_key();
        *lock(&self.founded_key) = if founded.is_empty() {
            identity
                .vault_metadata()
                .map(|meta| meta.founded)
                .unwrap_or_default()
        } else {
            founded.to_owned()
        };
        *lock(&self.access_keys) = identity.access_keys().clone();
        if !identity.is_vault_configured() {
            self.local_db.set_plaintext();
        } else if identity.is_vault_locked() {
            self.local_db.set_locked();
        } else if let Some(vmk_hex) = identity.reopen_vault_key()
            && let Some(vmk) = parse_hex32(&vmk_hex)
        {
            self.local_db.set_unlocked(vmk);
        } else {
            self.local_db.set_locked();
        }
    }

    /// `ctx.update()`'s notification half: tell the app something changed.
    pub fn changed(&self) {
        if let Some(sender) = lock(&self.changes).as_ref() {
            sender.send_modify(|value| *value += 1);
        }
    }

    pub fn is_vault_locked(&self) -> bool {
        self.vault_locked.load(Ordering::Acquire)
    }

    pub async fn record_self_device_link(&self, alias: &str) {
        if self.is_vault_locked() {
            return;
        }
        let (Some(channel), Some(account)) = (self.channel.get(), self.account.get()) else {
            return;
        };
        let st = account.status().await;
        if !st.open {
            return;
        }
        let self_hex = channel.local_key();
        let Some(acc_writer_key) = account.local_writer_key() else {
            return;
        };
        let mut name = crate::protocol::clean_text(Some(alias), "");
        if name.is_empty()
            && let Ok(acc_state) = account.state().await
            && let Some(prev) = acc_state
                .devices
                .get(&self_hex)
                .and_then(|d| d.get("name"))
                .and_then(Value::as_str)
        {
            name = crate::protocol::clean_text(Some(prev), "");
        }
        let _ = account
            .put(
                &format!("device:{self_hex}"),
                json!({
                    "key": self_hex,
                    "name": name,
                    "accountWriterKey": acc_writer_key,
                    "updatedAt": now_ms(),
                }),
            )
            .await;
    }
}

/// `ensureOwnerAndClaim`: the founder writes the owner record its view lacks; a device holding this
/// channel's vault but no writer role sends its claim. The claim is not awaited: it lands only
/// once this device's view holds the owner record, which can take a peer, and opening the node
/// (or unlocking the vault) must not wait for one.
async fn ensure_owner_and_claim(shared: &Shared, channel: &Arc<Channel>) -> Result<(), NodeError> {
    if shared.closing.load(Ordering::Acquire) || lock(&shared.vault).is_none() {
        return Ok(());
    }
    let primary = channel.primary_key();
    let founded_here = shared
        .identity
        .lock()
        .await
        .as_ref()
        .is_some_and(|identity| identity.founded_key() == primary);
    if channel.writable() && founded_here && channel.view_get_timeout(b"meta/owner").await.is_none()
    {
        let owner = lock(&shared.vault)
            .as_ref()
            .map(|vault| vault.owner_public_key.clone());
        if let Some(owner) = owner {
            channel
                .append(json!({ "type": "owner", "owner": owner }))
                .await?;
        }
    }
    if channel.writable() {
        return Ok(());
    }
    let sig = lock(&shared.vault)
        .as_ref()
        .filter(|vault| vault.channel_key == primary)
        .map(|vault| vault.sign_claim(&primary, &channel.local_key()));
    if let Some(sig) = sig {
        eprintln!("channel claim sent");
        let channel = Arc::clone(channel);
        tokio::spawn(async move {
            if let Err(error) = channel
                .append(json!({ "type": "claim", "sig": sig, "alias": "" }))
                .await
            {
                eprintln!("channel claim failed: {error}");
            }
        });
    }
    Ok(())
}

/// The blob core an announce op references. The write lands under that file's gate
/// (`Blobs::blob_gate`), so Remove all saved media decides with every reference in view.
fn announced_blob(op: &Value) -> Option<[u8; 32]> {
    if op.get("type").and_then(Value::as_str) != Some("announce") {
        return None;
    }
    op.get("blobs")
        .and_then(Value::as_str)
        .and_then(parse_hex32)
}

/// `node.append(op)`: the channel write, then the local catalog and the app see it.
async fn append_op(
    channel: Arc<Channel>,
    catalog: Arc<Catalog>,
    blobs: Blobs<Arc<Channel>, Arc<Network>, Host>,
    op: Value,
) -> Result<(), NodeError> {
    if !Channel::append_changed(&channel, op.clone()).await? {
        return Ok(());
    }
    match op.get("type").and_then(Value::as_str) {
        Some("announce") => {
            blobs.landed_announce(&op)?;
            catalog.record_local_announce(&op);
        }
        Some("remove") => {
            if let Some(key) = op.get("key").and_then(Value::as_str) {
                catalog.remove_local_announce(key);
            }
        }
        _ => {}
    }
    channel.changed();
    Ok(())
}

/// The real node: `createNode(opts)`.
pub struct CoreNode {
    inner: Arc<Shared>,
}

impl CoreNode {
    pub fn replication(&self) -> &Arc<ScopedReplication> {
        &self.inner.replication
    }

    pub fn meta(&self) -> &Arc<MetaStore> {
        self.inner.meta.get().expect("meta open")
    }

    pub fn memory_window_budget(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.inner.memory_window_budget.clone()
    }

    pub fn memory_cache_bytes(&self) -> Option<u64> {
        self.inner
            .opts
            .get("memoryCacheBytes")
            .and_then(Value::as_u64)
    }

    /// Returns the bound Range blob server address, or `None` when started with
    /// `streamServer: false` (embedded HRPC mode) and no HTTP bridge has bound it yet.
    pub fn blob_server_opt(&self) -> Option<std::net::SocketAddr> {
        self.inner.blob_server.get().copied()
    }

    /// Lazily binds the Range blob server on demand (for example, when Chromecast casts a P2P
    /// blob over the LAN HTTP bridge).
    pub async fn ensure_blob_server(&self) -> Result<std::net::SocketAddr, NodeError> {
        if let Some(addr) = self.inner.blob_server.get().copied() {
            return Ok(addr);
        }
        let _guard = self.inner.blob_server_init.lock().await;
        if let Some(addr) = self.inner.blob_server.get().copied() {
            return Ok(addr);
        }
        let bound = self
            .blobs()
            .start_server(self.inner.stream_addr, self.inner.stream_window)
            .await?;
        let _ = self.inner.blob_server.set(bound);
        Ok(bound)
    }

    fn channel(&self) -> Arc<Channel> {
        self.inner.channel.get().cloned().expect("channel open")
    }

    /// The swarm, the connection set and the traffic sample.
    pub fn net(&self) -> Arc<Network> {
        self.inner.net.get().cloned().expect("network open")
    }

    /// The node's storage directory (beside `corestore/`).
    pub fn storage_dir(&self) -> &Path {
        self.storage().path()
    }

    /// `createTrafficGate({ node, uploadMbps })`: upload sharing over this node's connections,
    /// present and future. Call the returned closure and `TrafficGate::stop` to end it.
    pub fn traffic_gate(
        self: &Arc<Self>,
        upload_mbps: f64,
    ) -> (crate::traffic::TrafficGate, Box<dyn Fn() + Send + Sync>) {
        use crate::traffic::{Options, TrafficGate};
        let (viewing, bulk) = (Arc::downgrade(self), Arc::downgrade(self));
        let gate = TrafficGate::new(Options {
            upload_mbps,
            private_routing: self.private_routing(),
            http_viewing: Some(Arc::new(move || {
                viewing.upgrade().is_some_and(|node| node.viewing_now())
            })),
            mark_bulk_peer: Some(Arc::new(move |key: &str, on| {
                if let Some(node) = bulk.upgrade() {
                    node.blobs().mark_bulk_peer(key, on);
                }
            })),
            is_source_peer: {
                let source = Arc::downgrade(self);
                Some(Arc::new(move |key: &str| {
                    source
                        .upgrade()
                        .is_some_and(|node| node.blobs().is_source_peer(key))
                }))
            },
            ..Options::default()
        });
        let net = self.net();
        let attach = gate.clone();
        let detach = net.on_connection(Arc::new(move |conn| attach.attach(Arc::new(conn))));
        for conn in net.connections() {
            gate.attach(Arc::new(conn));
        }
        (gate, detach)
    }

    /// The HTTP blob server served a viewer within the last 3 s.
    fn viewing_now(&self) -> bool {
        now_ms().saturating_sub(self.blobs().last_http_view_at()) < 3_000
    }

    /// Resolves a P2P blob core for direct HRPC `MediaSession` playback.
    pub async fn resolve_media_session(&self, key: [u8; 32]) -> Option<hypercore::Session> {
        self.blobs().resolve_media(key).await
    }

    /// Resolves a P2P blob core for direct HRPC `MediaSession` playback with exact blob range info.
    pub async fn resolve_media_session_blob(
        &self,
        key: [u8; 32],
        blob: Option<hyperblobs::BlobId>,
    ) -> Option<hypercore::Session> {
        self.blobs().resolve_media_blob(key, blob).await
    }

    /// Read-ahead window matching the node's blob server (96 MiB mobile worklet, 256 MiB desktop).
    pub fn media_window_bytes(&self) -> u64 {
        if self.inner.storage.is_mobile_worklet() {
            96 * 1024 * 1024
        } else {
            256 * 1024 * 1024
        }
    }

    /// Registers direct HRPC `MediaSessionManager` streams for cache GC protection and aborting.
    pub fn register_media_streams(
        &self,
        streams: Option<Arc<dyn crate::node::blobs::BlobStreams>>,
    ) {
        self.blobs().register_media_streams(streams);
    }

    /// `streamProgress()`: the furthest byte a live HTTP or media-session stream read of core
    /// `core_key_hex`, if one reads it.
    pub fn stream_progress(&self, core_key_hex: &str) -> Option<u64> {
        let key = parse_hex32(core_key_hex)?;
        self.blobs().stream_progress().get(&key).copied()
    }

    /// `sourceOf(key)`: the channel a listing key comes from, or the source a watch link named.
    pub fn source_of(&self, key: &str) -> Option<String> {
        self.catalog().source_of(key)
    }

    /// `node.freeBlocks`: frees a span of a blob core and updates what this node advertises
    /// (`Blobs::free_blocks`).
    pub async fn free_blocks(
        &self,
        core: &Session,
        start: u64,
        end: u64,
    ) -> Result<(), hypercore::CoreError> {
        self.blobs().free_blocks(core, start, end).await
    }

    /// Triggers any storage compaction that was deferred while a media stream was active.
    pub fn on_stream_idle(&self) {
        self.blobs().on_stream_idle();
    }

    // A cast below the disk reserve keeps no file but still cannot relocate live blobs.
    pub(crate) async fn clear_streaming_cache(&self, keep: Option<&str>) -> Result<(), NodeError> {
        self.blobs()
            .clear_all_cached(keep.and_then(parse_hex32), true)
            .await?;
        self.meta().clear_caches();
        Ok(())
    }

    fn blobs(&self) -> &Blobs<Arc<Channel>, Arc<Network>, Host> {
        self.inner.blobs.get().expect("blobs open")
    }

    fn catalog(&self) -> Arc<Catalog> {
        self.inner.catalog.get().cloned().expect("catalog open")
    }

    fn sources(&self) -> Arc<Sources> {
        self.inner.sources.get().cloned().expect("sources open")
    }

    fn global_search(&self) -> crate::search::GlobalSearch {
        self.net().search.get().cloned().expect("search open")
    }

    fn magnet_index(&self) -> crate::magnet_index::MagnetIndex {
        self.net()
            .magnet_index
            .get()
            .cloned()
            .expect("magnet index open")
    }

    /// The first block of the file at `blobs:block_offset`, from this disk only, never the
    /// network (`media-check`'s `readFirstBlock`).
    pub async fn first_block(&self, blobs_hex: &str, block_offset: u64) -> Option<Vec<u8>> {
        let key = parse_hex32(blobs_hex)?;
        let mut opts = corestore::GetOptions::key(key);
        opts.inactive = true;
        let session = self.inner.storage.store().get(opts).await.ok()?;
        let block = session
            .get(
                block_offset,
                hypercore::GetOptions {
                    wait: false,
                    ..Default::default()
                },
            )
            .await
            .ok()
            .flatten();
        session.close();
        block.map(|bytes| bytes.to_vec())
    }

    /// `node.publicEntries()`.
    pub async fn public_entries(&self) -> Vec<Announce> {
        self.catalog().public_entries().await
    }

    /// `node.searchGlobal({ query, id, limit })`.
    pub async fn search_global(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.global_search().search_global(query, id, limit).await
    }

    /// `node.serveSearch(opts)`: answer global searches with the files `is_media` accepts, or stop.
    pub fn serve_search(&self, is_media: Option<crate::search::IsMedia>) {
        self.global_search().serve(is_media);
    }

    /// `node.publishMagnets(records, strict)`.
    pub async fn publish_magnets(
        &self,
        records: Vec<crate::magnet_index::MagnetRecord>,
        strict: bool,
    ) -> Result<crate::magnet_index::PublishStats, String> {
        self.magnet_index().publish_magnets(records, strict).await
    }

    /// `node.searchMagnets(query)`.
    pub async fn search_magnets(
        &self,
        query: crate::magnet_index::MagnetQuery,
    ) -> Result<Vec<crate::magnet_index::MagnetHit>, String> {
        self.magnet_index().search_magnets(query).await
    }

    /// `node.serveMagnetIndex(enabled)`.
    pub fn serve_magnet_index(&self, enabled: bool) {
        self.magnet_index().serve(enabled);
    }
    /// `status()`.
    pub async fn status_value(&self) -> Status {
        let net = self.net();
        let blobs = self.blobs();
        let channel = self.channel();
        let sample = net.sample();
        let (cached_bytes, saved_slots) = blobs.cache_and_saved_slots().await;
        let mut owned_video_bytes = 0;
        for meta in blobs.owned_blobs().values() {
            owned_video_bytes += meta.byte_length;
        }
        let blob_bytes = owned_video_bytes + saved_slots;
        let (tier, ratio, inflight_max) = self.apply_reciprocity(
            blob_bytes + cached_bytes,
            sample.tx_bytes,
            sample.rx_bytes,
            sample.contributing_peers,
        );
        let writer_hex = channel.local_key();
        let vault_channel = lock(&self.inner.vault)
            .as_ref()
            .map(|vault| vault.channel_key.clone());
        // A guest shows no channel and no primary source, and is never writable.
        let guest = channel.is_guest();
        let mut sources = self.list_sources_value();
        if guest {
            sources.retain(|source| !source.primary);
        }
        Status {
            guest,
            tracker: if !guest && (channel.use_primary() || channel.has_entries()) {
                channel.primary_key()
            } else {
                String::new()
            },
            channel: if guest {
                String::new()
            } else {
                channel.primary_key()
            },
            writer: writer_hex.clone(),
            writable: !guest
                && (channel.writable()
                    || writer_hex == channel.primary_key()
                    || vault_channel.as_deref() == Some(channel.primary_key().as_str())),
            blobs: hex(&blobs.blobs_key()),
            blob_bytes,
            cached_bytes,
            pinned_bytes: Some(blobs.held_total_bytes()),
            cache_max_bytes: blobs.cache_max_bytes(),
            // JS `swarm.connections.size`: the swarm's own peers; LAN ones count only in lanPeers.
            peers: net
                .connection_count()
                .saturating_sub(net.lan_connection_count()),
            lan_peers: net.lan_connection_count(),
            down_bps: serde_json::Number::from_f64(sample.down_bps).unwrap_or_else(|| 0.into()),
            up_bps: serde_json::Number::from_f64(sample.up_bps).unwrap_or_else(|| 0.into()),
            rx_bytes: sample.rx_bytes,
            tx_bytes: sample.tx_bytes,
            routes: sample.routes.clone(),
            inflight_blocks: blobs.inflight_blocks().await,
            rtt: serde_json::Number::from(sample.rtt),
            retransmits: sample.retransmits,
            sources,
            reciprocity: Reciprocity {
                tier,
                seeded_bytes: blob_bytes + cached_bytes,
                contributing_peers: sample.contributing_peers,
                ratio: serde_json::Number::from_f64(ratio).unwrap_or_else(|| 0.into()),
                inflight_max,
            },
        }
    }

    /// `applyReciprocity`: seeders earn a wider window than empty leechers.
    fn apply_reciprocity(
        &self,
        seeded: u64,
        tx: u64,
        rx: u64,
        contributing_peers: u64,
    ) -> (String, f64, u64) {
        let net = self.net();
        let blobs = self.blobs();
        let worklet = self.worklet();
        let any_bytes = blobs
            .owned_blobs()
            .values()
            .any(|meta| meta.byte_length > 0)
            || blobs
                .slot_keys()
                .iter()
                .any(|key| blobs.owned(key).is_some_and(|meta| meta.byte_length > 0));
        let tier = if seeded > 0
            && (tx > 0
                || !blobs.owned_blobs().is_empty()
                || any_bytes
                || seeded >= crate::protocol::BLOB_BLOCK_SIZE)
        {
            "seeder"
        } else if seeded > 0 || contributing_peers > 0 {
            "peer"
        } else {
            "leecher"
        };
        let private = net.private_routing();
        let next = if private {
            match tier {
                "seeder" => (64, 192),
                "peer" => (48, 128),
                _ => (24, 64),
            }
        } else if self.storage().is_mobile_worklet() {
            (6, 8)
        } else if worklet {
            (16, 48)
        } else {
            match tier {
                "seeder" => (16, 48),
                "peer" => (12, 32),
                _ => (8, 24),
            }
        };
        // Status is polled every few seconds; pushing an unchanged window would walk every open
        // core for nothing.
        let current = net.inflight_range();
        if current != Some(next) {
            net.set_inflight_range(next);
        }
        let ratio = if rx > 0 {
            ((tx as f64 / rx as f64) * 100.0).round() / 100.0
        } else if tx > 0 {
            1.0
        } else {
            0.0
        };
        (tier.to_owned(), ratio, u64::from(next.1))
    }

    fn list_sources_value(&self) -> Vec<Source> {
        let channel = self.channel();
        let alias = lock(&self.inner.primary_alias).clone();
        let writable = channel.writable()
            || lock(&self.inner.vault)
                .as_ref()
                .is_some_and(|vault| vault.channel_key == channel.primary_key());
        let primary = if channel.use_primary() || channel.has_entries() || !alias.is_empty() {
            Some(Source {
                key: channel.primary_key(),
                kind: "channel".to_owned(),
                alias,
                primary: true,
                writable,
                entries: None,
                active: None,
                hydrated: None,
            })
        } else {
            None
        };
        self.sources().list(primary)
    }

    fn storage(&self) -> &Storage {
        &self.inner.storage
    }

    fn worklet(&self) -> bool {
        self.storage().worklet()
    }

    /// `seedableCores({ includeCached })`.
    pub async fn seedable_cores_value(&self, include_cached: bool) -> Vec<SeedableCore> {
        let channel = self.channel();
        let blobs = self.blobs();
        let mut out = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut push = |out: &mut Vec<SeedableCore>,
                        key: String,
                        kind: &str,
                        length: u64,
                        byte_length: u64| {
            if length == 0 || !seen.insert(key.clone()) {
                return;
            }
            out.push(SeedableCore {
                key,
                kind: kind.to_owned(),
                length,
                byte_length,
            });
        };
        let (length, byte_length) = channel.bootstrap_len();
        if length > 0 && (channel.has_entries() || !blobs.owned_blobs().is_empty()) {
            push(
                &mut out,
                channel.primary_key(),
                "channel",
                length,
                byte_length,
            );
            // Once past Autobee's 16-flush fast-forward threshold, pin the stamped system and view
            // cores so cold followers land offline. Their byte length is estimated from their block
            // count (a view core's length * 4096), never read back out of the store's internals.
            if channel.flushes() >= 16 {
                let owner = channel.local_key() == channel.primary_key()
                    || lock(&self.inner.vault)
                        .as_ref()
                        .is_some_and(|vault| vault.channel_key == channel.primary_key());
                if owner {
                    for (key, length) in channel.view_cores().await {
                        push(
                            &mut out,
                            hex(&key),
                            "channel",
                            length,
                            length.saturating_mul(4096),
                        );
                    }
                }
                // `seedableCores` seeds a landed core by its session's own length and byte length (the
                // core is open here), and skips one whose open has not answered yet.
                for (key, length, byte_length) in channel.landings().open_cores() {
                    if length > 0 {
                        push(&mut out, hex(&key), "channel", length, byte_length);
                    }
                }
            }
        }
        for hex in channel.writer_core_keys() {
            if let Some((length, byte_length)) = channel.writer_core_len(&hex) {
                push(&mut out, hex, "channel", length, byte_length);
            }
        }
        for (key, meta) in blobs.owned_blobs() {
            push(&mut out, hex(&key), "blobs", meta.length, meta.byte_length);
        }
        for key in blobs.slot_keys() {
            if let Some(meta) = blobs.owned(&key)
                && blobs.local_blocks(&key) > 0
            {
                push(&mut out, hex(&key), "blobs", meta.length, meta.byte_length);
            }
        }
        if include_cached {
            for key in blobs.open_core_keys() {
                let Some(core) = blobs.open_core(&key) else {
                    continue;
                };
                let length = core.length();
                if blobs.is_owned_blob(&key) || length == 0 || core.byte_length() == 0 {
                    continue;
                }
                if blobs.local_blocks(&key) >= length {
                    push(&mut out, hex(&key), "blobs", length, core.byte_length());
                }
            }
            for (key, meta) in blobs.cached_blobs() {
                if blobs.open_core(&key).is_some()
                    || blobs.is_owned_blob(&key)
                    || meta.length == 0
                    || meta.byte_length == 0
                {
                    continue;
                }
                if meta.blocks >= meta.length {
                    push(&mut out, hex(&key), "blobs", meta.length, meta.byte_length);
                }
            }
        }
        out
    }

    /// `close()`: the reference's order (activity, cores, store).
    pub async fn close(&self) -> Result<(), NodeError> {
        {
            let mut closed = lock(&self.inner.close_started);
            if *closed {
                return Ok(());
            }
            *closed = true;
        }
        self.inner.closing.store(true, Ordering::Release);
        // `close()` resumes a suspended store before anything else touches it; here first,
        // because a store access blocks its thread while the store is suspended. Run it on the
        // blocking pool so a contended store lock cannot wedge Tokio core workers or defeat the
        // relay's cooperative shutdown timeout. A store that cannot reopen is closed instead, so
        // accesses waiting on it fail with `Closed` and the steps below cannot wait on it.
        let store = self.store().clone();
        let _resumed = tokio::task::spawn_blocking(move || {
            if StoreSuspension::resume(&store).is_err() {
                StoreSuspension::close(&store);
            }
        })
        .await;
        // Flush incremental catalog projections while the vault VMK is still unlocked so
        // vault-encrypted rows are persisted before `lock_vault()` zeroizes the key.
        if let Some(sources) = self.inner.sources.get().cloned() {
            let _flushed = tokio::task::spawn_blocking(move || {
                sources.flush();
                sources.flush_local_cf();
            })
            .await;
        }
        let _locked = self.lock_vault().await;
        if let Some(search) = self.inner.net.get().and_then(|net| net.search.get()) {
            search.close();
        }
        if let Some(magnet_index) = self.inner.net.get().and_then(|net| net.magnet_index.get()) {
            magnet_index.close();
        }
        if let Some(meta) = self.inner.meta.get() {
            meta.close().await;
        }
        if let Some(sources) = self.inner.sources.get() {
            sources.flush();
        }
        if let Some(blobs) = self.inner.blobs.get() {
            blobs.stop_all_pin_downloads();
            blobs.stop_server().await;
        }
        if let Some(pairing) = self.inner.pairing.get() {
            pairing.close();
        }
        if let Some(net) = self.inner.net.get() {
            net.close().await;
        }
        if let Some(account) = self.inner.account.get() {
            account.close().await;
        }
        if let Some(sources) = self.inner.sources.get() {
            for key in sources.keys() {
                if let Some(record) = sources.get(&key) {
                    sources.hibernate(&record).await;
                }
            }
        }
        if let Some(channel) = self.inner.channel.get() {
            channel.close().await;
        }
        self.inner.replication.close();
        self.inner.storage.close().await;
        Ok(())
    }

    /// Returns true while Account Sync is holding an uncommitted candidate pairing session.
    pub fn is_account_provisional(&self) -> bool {
        self.inner
            .account
            .get()
            .is_some_and(|account| account.is_provisional())
    }

    /// Returns the active committed Account Sync generation, or `None` while provisional or absent.
    pub fn committed_account_generation(&self) -> Option<u64> {
        self.inner
            .account
            .get()
            .and_then(|account| account.committed_generation())
    }

    /// Reads Account Sync state bound to a committed session generation.
    pub async fn account_state_committed(
        &self,
        expected_generation: u64,
    ) -> Result<AccountState, String> {
        match self.inner.account.get() {
            Some(account) => account.state_committed(expected_generation).await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    /// Writes an Account Sync record bound to a committed session generation.
    pub async fn account_put_committed(
        &self,
        expected_generation: u64,
        key: &str,
        value: Value,
    ) -> Result<AccountPutResult, String> {
        match self.inner.account.get() {
            Some(account) => account.put_committed(expected_generation, key, value).await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    /// Exposes the node's pairing subsystem for direct listener registration and inspection.
    pub fn pairing(&self) -> Option<&Arc<super::pairing::DevicePairing>> {
        self.inner.pairing.get()
    }

    /// Fires strictly after a candidate peer control-channel close callback finishes.
    pub fn on_pair_peer_close(&self) -> watch::Receiver<u64> {
        self.inner
            .pairing
            .get()
            .map(|pairing| pairing.on_candidate_peer_close())
            .unwrap_or_else(|| watch::channel(0u64).1)
    }

    /// `grantWriter(writer, { role, alias, indexer })`.
    pub async fn grant_writer_with_options(
        &self,
        writer: &str,
        role: &str,
        alias: &str,
        indexer: bool,
    ) -> Result<Grant, NodeError> {
        let value = self
            .channel()
            .grant_writer_with_options(writer, role, alias, indexer)
            .await?;
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    /// `revokeWriter(writer, { purgeEntries, rotateEpoch })`.
    pub async fn revoke_writer_with_options(
        &self,
        writer: &str,
        purge_entries: bool,
        rotate_epoch: bool,
    ) -> Result<Revoke, NodeError> {
        let value = self
            .channel()
            .revoke_writer_with_options(writer, purge_entries, rotate_epoch)
            .await?;
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }
}

/// The `{ publicKey, secretKey }` a host passes as `keyPair`. A bare 64-hex seed is also accepted.
fn key_pair_option(value: &Value) -> Option<peeroxide::KeyPair> {
    if let Some(seed_hex) = value.as_str() {
        return parse_hex32(seed_hex).map(peeroxide::KeyPair::from_seed);
    }
    let secret = value.get("secretKey")?.as_str()?;
    if secret.len() < 64 {
        return None;
    }
    let mut seed = [0u8; 32];
    for (index, byte) in seed.iter_mut().enumerate() {
        let pair = secret.get(index * 2..index * 2 + 2)?;
        *byte = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(peeroxide::KeyPair::from_seed(seed))
}

/// `createNode(opts)`, the reference's opening order and undo discipline.
pub async fn create_node(options: Value) -> Result<Arc<CoreNode>, NodeError> {
    let storage_path = options
        .get("storage")
        .and_then(Value::as_str)
        .ok_or_else(|| NodeError("storage is required".into()))?
        .to_owned();
    let worklet = options.get("worklet").is_some_and(js_truthy);
    let wal = options
        .get("storageWal")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let storage = Storage::open(&storage_path, worklet, wal)?;
    let local_db = Arc::new(LocalDb::new(storage.store().store().clone()));
    let closing = Arc::new(AtomicBool::new(false));
    let handle = ChannelHandle::default();
    let replication = ScopedReplication::new(storage.store().clone(), closing.clone());

    let stream_host = options
        .get("streamHost")
        .and_then(Value::as_str)
        .unwrap_or("127.0.0.1");
    let stream_port = options
        .get("streamPort")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u16;
    let stream_server = options
        .get("streamServer")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let stream_window = if storage.is_mobile_worklet() {
        96 * 1024 * 1024
    } else {
        256 * 1024 * 1024
    };
    let stream_addr: std::net::SocketAddr = format!("{stream_host}:{stream_port}")
        .parse()
        .map_err(|_| NodeError("invalid stream host".into()))?;
    let shared: Arc<Shared> = Arc::new_cyclic(|_weak| Shared {
        storage,
        local_db,
        opts: options.clone(),
        memory_window_budget: options.get("memoryCacheBytes").and_then(Value::as_u64).map(
            |bytes| {
                Arc::new(tokio::sync::Semaphore::new(
                    (bytes.saturating_mul(3) / 4)
                        .min(u32::MAX as u64)
                        .min(tokio::sync::Semaphore::MAX_PERMITS as u64)
                        as usize,
                ))
            },
        ),
        closing: closing.clone(),
        replication: replication.clone(),
        channel: OnceLock::new(),
        net: OnceLock::new(),
        blobs: OnceLock::new(),
        sources: OnceLock::new(),
        catalog: OnceLock::new(),
        meta: OnceLock::new(),
        account: OnceLock::new(),
        pairing: OnceLock::new(),
        identity: tokio::sync::Mutex::new(None),
        vault: Mutex::new(None),
        vault_generation: AtomicU64::new(0),
        vault_locked: AtomicBool::new(false),
        vault_keys_held: AtomicBool::new(false),
        founded_key: Mutex::new(String::new()),
        access_keys: Mutex::new(Map::new()),
        handle: handle.clone(),
        changes: Mutex::new(None),
        vault_unlocks: watch::channel(0u64).0,
        primary_alias: Mutex::new(String::new()),
        close_started: Mutex::new(false),
        writer_order: super::WriterOrder::default(),
        swarm_cell: OnceLock::new(),
        dht: OnceLock::new(),
        blob_server: OnceLock::new(),
        blob_server_init: tokio::sync::Mutex::new(()),
        stream_addr,
        stream_window,
        migrate_inflight: Mutex::new(None),
        prior_account_join: AtomicBool::new(false),
        seed_switch_next: AtomicU64::new(1),
        active_seed_switch: Mutex::new(None),
        watched_anomaly_cores: Arc::new(Mutex::new(HashSet::new())),
    });
    let node = Arc::new(CoreNode {
        inner: shared.clone(),
    });
    let weak = Arc::downgrade(&shared);

    {
        let (sender, _receiver) = watch::channel(0u64);
        *lock(&shared.changes) = Some(sender);
    }

    let guest_opt = options.get("guest").is_some_and(js_truthy);
    let identity = IdentityStore::new(IdentityContext {
        storage: PathBuf::from(&storage_path),
        mnemonic: options
            .get("mnemonic")
            .and_then(Value::as_str)
            .map(|text| text.to_owned()),
        master_seed: options
            .get("masterSeed")
            .and_then(Value::as_str)
            .map(|text| text.to_owned()),
        vault_key: options
            .get("vaultKey")
            .and_then(Value::as_str)
            .map(|text| text.to_owned()),
        best_effort_vault_key: options.get("bestEffortVaultKey").is_some_and(js_truthy),
        guest: guest_opt,
        channel: handle.clone(),
    })?;
    {
        let mut slot = shared.identity.lock().await;
        *slot = Some(identity);
        if let Some(identity) = slot.as_ref() {
            shared.refresh_from(identity);
        }
    }

    let tracker_opt = options
        .get("tracker")
        .and_then(Value::as_str)
        .map(|text| text.trim().to_lowercase())
        .filter(|text| !text.is_empty());
    if let Some(target) = &tracker_opt
        && !is_hex64(target)
    {
        return Err(NodeError("Channel key must be 64 hex characters".into()));
    }
    let join_opt = options.get("join").is_some_and(js_truthy);
    let found_opt = options.get("found").is_some_and(js_truthy);
    let initial_sources: Vec<SourceSpec> = options
        .get("sources")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| serde_json::from_value::<SourceSpec>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default();

    // `isGuest`: a TV booted with no account opens a throwaway local Autobee in `channel:guest`.
    // It never mints a seed or a founder.
    let is_guest = {
        let guard = shared.identity.lock().await;
        let identity = guard.as_ref().expect("identity constructed");
        guest_opt && tracker_opt.is_none() && identity.is_guest()
    };

    let mut founder = None;
    let mut founder_channel: Option<[u8; 32]> = None;
    let mut target_key: Option<[u8; 32]> = tracker_opt.as_deref().and_then(parse_hex32);
    let explicit_tracker = target_key.is_some();
    if !is_guest {
        let mut guard = shared.identity.lock().await;
        let identity = guard.as_mut().expect("identity constructed");
        if !join_opt
            && !identity.is_vault_locked()
            && let Some(tk) = target_key
        {
            let vault_key = identity
                .id_vault()
                .map(|vault| vault.channel_key.clone())
                .unwrap_or_default();
            let founded = identity.founded_key().to_owned();
            if parse_hex32(&vault_key) == Some(tk)
                && (found_opt || parse_hex32(&founded) == Some(tk))
            {
                founder = identity
                    .id_vault()
                    .map(|vault| vault.genesis_key_pair.clone());
                founder_channel = Some(tk);
                target_key = None;
            }
        }
        if target_key.is_none() && founder.is_none() {
            let join_vault = join_opt
                .then(|| identity.id_vault())
                .flatten()
                .map(|vault| vault.channel_key.clone());
            if join_opt && let Some(vault_key) = join_vault {
                target_key = parse_hex32(&vault_key);
            }
        }
        if target_key.is_none() && founder.is_none() {
            if identity.is_vault_locked() {
                let meta = identity.vault_metadata();
                let chosen = if !identity.founded_key().is_empty() {
                    Some(identity.founded_key().to_owned())
                } else if let Some(m) = meta {
                    if !m.founded.is_empty() {
                        Some(m.founded)
                    } else if !m.channel_key.is_empty() {
                        Some(m.channel_key)
                    } else {
                        None
                    }
                } else {
                    None
                };
                target_key = chosen.as_deref().and_then(parse_hex32);
            } else {
                identity.ensure_vault();
                let founded = identity.founded_key().to_owned();
                let vault_key = identity
                    .id_vault()
                    .map(|vault| vault.channel_key.clone())
                    .unwrap_or_default();
                if !founded.is_empty() && founded != vault_key {
                    target_key = parse_hex32(&vault_key);
                } else {
                    founder = identity
                        .id_vault()
                        .map(|vault| vault.genesis_key_pair.clone());
                    // A founder's channel is its genesis core, and a v1 manifest hashes the genesis
                    // key: `channel.key` is the vault's channel key, not the key pair's public key.
                    founder_channel = parse_hex32(&vault_key);
                }
            }
        } else if identity.id_vault().is_none() && !join_opt && !identity.is_vault_locked() {
            identity.ensure_vault();
        }
    }

    let tracker_store = if is_guest {
        shared.storage.store().namespace("channel:guest")
    } else if let Some(key) = target_key.or(founder_channel) {
        shared
            .storage
            .store()
            .namespace(format!("channel:{}", hex_encode(&key)))
    } else {
        shared.storage.store().namespace("channel:primary")
    };

    let primary = match target_key.or(founder_channel) {
        Some(key) => key,
        None => {
            let mut opts = corestore::GetOptions::name("local".as_bytes());
            opts.inactive = true;
            let probe = tracker_store.get(opts).await?;
            let key = *probe.key();
            probe.close();
            key
        }
    };
    let primary_hex = hex_encode(&primary);

    let channel_slot: Arc<Mutex<Option<Arc<Channel>>>> = Arc::new(Mutex::new(None));
    let apply_mirror = weak.clone();
    let apply_writer_sync = weak.clone();
    let apply = Apply::new(primary_hex.clone()).with_mirror(Mirror::new(
        Arc::new(move |changes| {
            // `update: (view, changes) => { mirrorLanding(changes); syncWriterCores(); ctx.update() }`
            let Some(shared) = apply_mirror.upgrade() else {
                return;
            };
            let Some(channel) = shared.channel.get().cloned() else {
                return;
            };
            let hex = channel.primary_key();
            channel.landings().mirror_landing(changes, &hex);
            let repl = shared.replication.clone();
            let scope_id = format!("channel:{hex}");
            let bee = channel.auto().clone();
            tokio::spawn(async move {
                repl.sync_bee_cores(&scope_id, &bee).await;
            });
            if let Some(shared) = apply_writer_sync.upgrade()
                && let Some(channel) = shared.channel.get().cloned()
            {
                tokio::spawn(async move { channel.sync_writer_cores().await });
            }
        }) as Arc<dyn Fn(autobee::updates::Changes) + Send + Sync>,
        {
            let mirror = weak.clone();
            Arc::new(move || {
                if let Some(shared) = mirror.upgrade() {
                    shared.changed();
                }
            })
        },
    ));
    let hooks = Hooks {
        update: {
            let weak = weak.clone();
            Some(Arc::new(move || {
                if let Some(shared) = weak.upgrade() {
                    shared.changed();
                }
            }) as Arc<dyn Fn() + Send + Sync>)
        },
        join_topic: {
            let weak = weak.clone();
            Some(Arc::new(move |id: &str| {
                if let Some(shared) = weak.upgrade()
                    && let Some(net) = shared.net.get()
                    && let Some(channel) = shared.channel.get()
                {
                    net.join_overlay_topic(id, channel.key());
                }
            }) as Arc<dyn Fn(&str) + Send + Sync>)
        },
    };
    let primary_scope = format!("channel:{primary_hex}");
    let primary_wakeup = replication.wakeup_for(&primary_scope);
    let channel = Channel::open_with_replication(
        tracker_store,
        target_key,
        primary,
        founder,
        apply,
        hooks,
        primary_wakeup,
        closing.clone(),
        worklet,
        Some(replication.clone()),
    )
    .await?;
    channel.set_guest(is_guest);
    replication.register_topic(
        hypercore::crypto::discovery_key(&channel.auto().key),
        &primary_scope,
    );
    replication
        .register_bee(&primary_scope, channel.auto().clone())
        .await;
    shared.watch_core_anomalies(channel.auto().bootstrap.core());
    shared.watch_core_anomalies(&channel.auto().local);
    // `settleChannelFounder`: the active identity's genesis writer founds the channel, also over
    // an earlier seed's channel (first launch); an older channel whose genesis key is still in the
    // store must not take the record from the active identity.
    let genesis = !is_guest && channel.signs_genesis();
    if !is_guest {
        let mut guard = shared.identity.lock().await;
        let identity = guard.as_mut().expect("identity constructed");
        let owns_record = identity.founded_key().is_empty()
            || identity
                .id_vault()
                .is_some_and(|vault| vault.channel_key == primary_hex);
        if genesis && owns_record {
            identity.mark_founded(&primary_hex);
        }
        if identity.is_dirty() {
            let _ = identity.save_identity();
        }
        shared.refresh_from(identity);
    }
    handle.set(channel.clone());
    *lock(&channel_slot) = Some(channel.clone());
    let _ = shared.channel.set(channel.clone());
    channel.set_authority(Arc::new(Authority(weak.clone())));

    // `founding`: opened as its founder, not by key.
    if genesis && target_key.is_none() && channel.local_length() == 0 {
        let owner = lock(&shared.vault)
            .as_ref()
            .map(|vault| vault.owner_public_key.clone());
        let mut op = Map::new();
        op.insert("type".to_owned(), Value::String("init".to_owned()));
        if let Some(owner) = owner {
            op.insert("owner".to_owned(), Value::String(owner));
        }
        op.insert("epoch".to_owned(), json!(1));
        channel.append(Value::Object(op)).await?;
    }

    let has_local_ops = !is_guest && channel.local_length() > 1;
    let has_view_records = !is_guest && !channel.records().await.is_empty();
    if has_view_records {
        channel.mark_has_entries();
    }
    channel.set_use_primary(
        !is_guest
            && (explicit_tracker
                || target_key.is_some()
                || initial_sources.is_empty()
                || has_local_ops
                || has_view_records),
    );

    channel.prime().await;
    if !is_guest && !channel.has_entries() && !channel.records().await.is_empty() {
        channel.mark_has_entries();
    }
    if !is_guest {
        ensure_owner_and_claim(&shared, &channel).await?;
    }

    let bootstrap = super::network::bootstrap_list(options.get("bootstrap"));
    let private_host = options
        .get("privateHost")
        .and_then(Value::as_str)
        .map(|text| text.to_owned());
    let dht_port = options.get("dhtPort").and_then(Value::as_u64).unwrap_or(0) as u16;
    let relay_through = parse_relay_through_list(options.get("relayThrough"));
    let private_routing = options.get("privateRouting").is_some_and(js_truthy);
    // A relay's job (bin/relay.js): announce the complete copies this node caches, not only
    // what it published.
    let announce_cache = options.get("announceCache").is_some_and(js_truthy);
    let allowed_peers = options
        .get("allowedPeers")
        .and_then(Value::as_array)
        .map(|keys| {
            keys.iter()
                .map(|key| js_string(key).to_lowercase())
                .collect::<Vec<_>>()
        });
    // `createNode({ keyPair })`: a TV receiver keeps the key senders paired with.
    let key_pair = options.get("keyPair").and_then(key_pair_option);
    let net = Network::open_with_replication(
        shared.storage.store().clone(),
        replication.clone(),
        bootstrap,
        private_host,
        dht_port,
        relay_through,
        allowed_peers,
        private_routing,
        announce_cache,
        closing.clone(),
        key_pair,
        Some(PathBuf::from(&storage_path)),
    )
    .await?;
    if channel.use_primary() {
        net.join_overlay_topic(&format!("channel:{}", channel.primary_key()), channel.key());
    }
    let _ = shared.net.set(net.clone());

    let host = Host(weak.clone());
    let blobs = Blobs::open(
        PathBuf::from(&storage_path),
        shared.storage.store().clone(),
        channel.clone(),
        net.clone(),
        host,
        worklet,
    )
    .await?;
    if stream_server {
        let bound = blobs
            .start_server(shared.stream_addr, shared.stream_window)
            .await?;
        let _ = shared.blob_server.set(bound);
    }
    let _ = shared.blobs.set(blobs.clone());
    // `createNetwork` reads `ctx.blobs`: what this node published is announced at open, and a
    // relay's complete cached copies rotate past the cap.
    net.install_content_index(Arc::new(BlobIndex(weak.clone())));
    net.prime_content();
    // `network.js` `trackConn`: a peer's source record is forgotten with its last connection.
    // The node lives as long as the network, so its unsubscribe is never needed.
    let _unsubscribe = {
        let forget = blobs.clone();
        net.on_disconnect(Arc::new(move |peer| forget.forget_source_peer(&peer)))
    };

    let sources = Sources::new(
        Arc::new(SourcesDeps {
            store: shared.storage.store().clone(),
            replication: replication.clone(),
            closing: closing.clone(),
            update: {
                let weak = weak.clone();
                Arc::new(move || {
                    if let Some(shared) = weak.upgrade() {
                        shared.changed();
                    }
                })
            },
            join_topic: {
                let weak = weak.clone();
                Arc::new(move |id: &str| {
                    if let Some(shared) = weak.upgrade()
                        && let Some(net) = shared.net.get()
                        // `channel:<key>` names the followed source, whose own discovery key is
                        // the topic `lan.js` joins (`bee.key` / `bee.discoveryKey` in sources.js).
                        && let Some(key) = id.strip_prefix("channel:").and_then(parse_hex32)
                    {
                        net.join_overlay_topic(id, key);
                    }
                })
            },
            leave_topic: {
                let weak = weak.clone();
                Arc::new(move |id: String| {
                    let net = weak.upgrade().and_then(|shared| shared.net.get().cloned());
                    let future: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                        if let Some(net) = net {
                            net.leave_overlay_topic(&id);
                        }
                    });
                    future
                })
            },
            make_apply: {
                let weak = weak.clone();
                Arc::new(move |channel_hex: &str| {
                    let shared_for_changes = weak.clone();
                    let changes_hex = channel_hex.to_owned();
                    Apply::new(channel_hex.to_owned()).with_mirror(Mirror::new(
                        Arc::new(move |changes| {
                            // `update: (view, changes) => { ctx.channel.mirrorLanding(changes, k); ... }`
                            let Some(shared) = shared_for_changes.upgrade() else {
                                return;
                            };
                            if let Some(channel) = shared.channel.get().cloned() {
                                channel.landings().mirror_landing(changes, &changes_hex);
                            }
                        })
                            as Arc<dyn Fn(autobee::updates::Changes) + Send + Sync>,
                        {
                            let update = weak.clone();
                            Arc::new(move || {
                                if let Some(shared) = update.upgrade() {
                                    shared.changed();
                                }
                            })
                        },
                    ))
                })
            },
            flush: {
                let weak = weak.clone();
                Arc::new(move || {
                    let weak = weak.clone();
                    let future: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                        // Private routing never announces or looks up on the public DHT, so there
                        // is nothing to flush there (`sources.js`: `!ctx.net.dht`).
                        let Some(net) = weak.upgrade().and_then(|shared| shared.net.get().cloned())
                        else {
                            return;
                        };
                        if net.private_routing() {
                            return;
                        }
                        net.flush(Duration::from_secs(3)).await;
                    });
                    future
                })
            },
            release_landing: {
                let weak = weak.clone();
                Arc::new(move |channel_hex: String, purge: bool| {
                    let weak = weak.clone();
                    let future: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                        let Some(channel) = weak
                            .upgrade()
                            .and_then(|shared| shared.channel.get().cloned())
                        else {
                            return;
                        };
                        channel
                            .landings()
                            .release_landing(&channel_hex, purge)
                            .await;
                    });
                    future
                })
            },
            add_access_key: {
                let weak = weak.clone();
                Arc::new(move |channel: String, epoch: u64, key: String| {
                    let weak = weak.clone();
                    let future: Pin<Box<dyn Future<Output = Result<(), String>> + Send>> =
                        Box::pin(async move {
                            let shared = weak.upgrade().ok_or_else(|| "Node closed".to_owned())?;
                            let mut guard = shared.identity.lock().await;
                            let identity = guard
                                .as_mut()
                                .ok_or_else(|| "Identity unavailable".to_owned())?;
                            identity
                                .add_access_key(
                                    &json!({ "channel": channel, "epoch": epoch, "key": key }),
                                )
                                .await
                                .map_err(|e| e.to_string())?;
                            shared.refresh_from(identity);
                            Ok(())
                        });
                    future
                })
            },
            cache_file: PathBuf::from(&storage_path).join("catalog-cache.json"),
            local_db: Some(shared.local_db.clone()),
            worklet,
            cap: options
                .get("maxActiveSources")
                .and_then(Value::as_u64)
                .map(|value| value.max(1) as usize)
                .unwrap_or(if worklet { 8 } else { 24 }),
            max_active: options.get("maxActiveSources").and_then(Value::as_u64),
        }),
        &initial_sources,
    );
    let _ = shared.sources.set(sources.clone());
    let account_opts = AccountOptions {
        storage: PathBuf::from(&storage_path),
        wal,
        join: join_opt,
        tracker: tracker_opt.unwrap_or_default(),
        found: found_opt,
        blind_mirror_account: options.get("blindMirrorAccount").is_some_and(js_truthy),
        account_key: options
            .get("accountKey")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_lowercase())
            .unwrap_or_default(),
        account_auth_key: parse_bytes32_option(options.get("accountAuthKey")),
    };
    let account = AccountSync::create(account_opts, Arc::new(AccountHostImpl(weak.clone())))
        .await
        .map_err(NodeError)?;
    let _ = shared.account.set(account);
    let pairing = DevicePairing::create(Arc::new(PairHostImpl(weak.clone())));
    let _ = shared.pairing.set(pairing);
    // Phase 1 boot readiness: bounded concurrent wake of up to `cap` saved channels so local
    // handles are active immediately without stampeding disk/network on large follow lists.
    let _woken = sources.wake_initial_bounded(&initial_sources).await;

    let catalog = Catalog::new(
        channel.clone(),
        sources.clone(),
        Arc::new(BlobOps(weak.clone())),
        (!is_guest).then(|| PathBuf::from(&storage_path)),
        Some(shared.local_db.clone()),
        options.get("includeSynthetic").and_then(Value::as_bool) == Some(true),
    );
    let _ = shared.catalog.set(catalog.clone());
    // Phase 2 boot readiness: refresh woken followed channels asynchronously under the bounded
    // sync semaphore, then persist any dirty projections to `"peartube/local-db"`.
    {
        let sources = sources.clone();
        let closing = closing.clone();
        tokio::spawn(async move {
            if closing.load(Ordering::Acquire) {
                return;
            }
            sources.refresh_active_bounded(false, false).await;
            if !closing.load(Ordering::Acquire) {
                let flush_sources = sources.clone();
                let _flushed = tokio::task::spawn_blocking(move || {
                    flush_sources.flush_if_dirty();
                })
                .await;
            }
        });
    }
    // Periodic incremental flush + CF memtable flush so `"peartube/local-db"` never pins old WALs.
    {
        let sources = sources.clone();
        let local_db = shared.local_db.clone();
        let closing = closing.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(60));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if closing.load(Ordering::Acquire) {
                    break;
                }
                let sources = sources.clone();
                let local_db = local_db.clone();
                let _flushed = tokio::task::spawn_blocking(move || {
                    sources.flush_if_dirty();
                    if let Err(err) = local_db.maybe_flush_cf() {
                        eprintln!("local-db: periodic cf_flush failed: {err}");
                    }
                })
                .await;
            }
        });
    }
    {
        let blobs = blobs.clone();
        let closing = closing.clone();
        tokio::spawn(async move {
            if !closing.load(Ordering::Acquire) {
                blobs.resume_pins().await;
            }
        });
    }
    let search = crate::search::GlobalSearch::new(Arc::new(SearchOps {
        shared: weak.clone(),
        swarm: net.swarm().clone(),
    }))
    .include_synthetic(options.get("includeSynthetic") == Some(&Value::Bool(true)));
    let _ = net.search.set(search.clone());
    {
        let search = search.clone();
        let _detach = net.on_connection(Arc::new(move |conn| search.connected(conn)));
    }
    let share_magnet_index = options.get("shareMagnetIndex").is_none_or(js_truthy);
    let magnet_idle_ms = options
        .get("magnetIndexIdleMs")
        .and_then(Value::as_u64)
        .map(Duration::from_millis);
    let magnet_host = Arc::new(MagnetIndexOps {
        shared: weak.clone(),
        swarm: net.swarm().clone(),
    });
    let magnet_path = Some(PathBuf::from(&storage_path).join("magnet-index.json"));
    let magnet_index = crate::magnet_index::MagnetIndex::open_with_options(
        magnet_path,
        magnet_host,
        share_magnet_index,
        magnet_idle_ms.unwrap_or(crate::magnet_index::IDLE),
    );
    let _ = net.magnet_index.set(magnet_index.clone());
    {
        let magnet_index = magnet_index.clone();
        let _detach = net.on_connection(Arc::new(move |conn| magnet_index.connected(conn)));
    }

    let initial_meta_sources: Vec<MetaSourceSpec> = options
        .get("metaSources")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| parse_meta_spec_value(item).ok())
                .collect()
        })
        .unwrap_or_default();
    let p2p_only_metadata = options.get("p2pOnlyMetadata").is_some_and(js_truthy);
    let seed_full_metadata = options.get("seedFullMetadata").is_some_and(js_truthy);
    // JS reads each cache size with `Number(x) || 0` and floors it.
    let cache_size = |name: &str| -> Option<u64> {
        let n = options.get(name).and_then(Value::as_f64)?;
        (n.is_finite() && n > 0.0).then(|| (n.floor() as u64).max(1))
    };
    let cache_count =
        |name: &str| cache_size(name).map(|n| usize::try_from(n).unwrap_or(usize::MAX));
    let cache_options = crate::node::meta_tombstones::MetaCacheOptions {
        art_cache_max_bytes: cache_size("artCacheMaxBytes"),
        card_cache_max: cache_count("cardCacheMax"),
        detail_cache_max: cache_count("detailCacheMax"),
        detail_cache_max_bytes: cache_size("detailCacheMaxBytes"),
        tombstone_max: cache_count("tombstoneMax"),
    };
    let meta = MetaStore::open(
        MetaDeps {
            store: shared.storage.store().clone(),
            replication: replication.clone(),
            net: net.clone(),
            storage_dir: PathBuf::from(&storage_path),
            worklet,
            private_routing,
            p2p_only_metadata,
            seed_full_metadata,
            cache_options,
            owner_public_key: {
                let weak = weak.clone();
                Arc::new(move || {
                    weak.upgrade()
                        .and_then(|s| lock(&s.vault).as_ref().map(|v| v.owner_public_key.clone()))
                        .unwrap_or_default()
                })
            },
            update: {
                let weak = weak.clone();
                Arc::new(move || {
                    if let Some(shared) = weak.upgrade() {
                        shared.changed();
                    }
                })
            },
            closing: closing.clone(),
        },
        &initial_meta_sources,
    )
    .await
    .map_err(NodeError)?;
    let _ = shared.meta.set(meta);

    // A primary channel is hydrated once the update that follows the swarm's join has run.
    if channel.use_primary() {
        // `network.js`: the tracker's own `findingPeers` is held until the swarm's flush answers
        // (3 s cap, public routing only), so its first update does not conclude with no peer.
        if !net.private_routing() {
            let done = channel.finding_peers();
            let net = net.clone();
            tokio::spawn(async move {
                net.flush(Duration::from_secs(3)).await;
                done.release();
            });
        }
        let bee = channel.auto().clone();
        let blobs = blobs.clone();
        let closing = closing.clone();
        tokio::spawn(async move {
            let _ = bee.update().await;
            if !closing.load(Ordering::Acquire) {
                let _ = blobs.hydrate_owned().await;
            }
        });
    }

    net.set_inflight_range(if shared.storage.is_mobile_worklet() {
        (6, 8)
    } else if worklet {
        (16, 48)
    } else {
        (12, 32)
    });

    Ok(node)
}

/// What `AccountSync` reads from the node.
struct AccountHostImpl(Weak<Shared>);

impl AccountHost for AccountHostImpl {
    fn closing(&self) -> bool {
        self.0
            .upgrade()
            .is_none_or(|shared| shared.closing.load(Ordering::Acquire))
    }

    fn vault(&self) -> Option<crate::mnemonic::Identity> {
        let shared = self.0.upgrade()?;
        lock(&shared.vault).clone()
    }

    fn is_vault_locked(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| shared.vault_locked.load(Ordering::Acquire))
    }

    fn founded_key(&self) -> String {
        self.0
            .upgrade()
            .map(|shared| lock(&shared.founded_key).clone())
            .unwrap_or_default()
    }

    fn network(&self) -> Arc<Network> {
        self.0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
            .expect("network open")
    }

    fn update(&self) {
        if let Some(shared) = self.0.upgrade() {
            shared.changed();
        }
    }
}

/// What `DevicePairing` reads from and calls on the node.
struct PairHostImpl(Weak<Shared>);

impl PairHost for PairHostImpl {
    fn closing(&self) -> bool {
        self.0
            .upgrade()
            .is_none_or(|shared| shared.closing.load(Ordering::Acquire))
    }

    fn is_vault_locked(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| shared.vault_locked.load(Ordering::Acquire))
    }

    fn vault(&self) -> Option<crate::mnemonic::Identity> {
        let shared = self.0.upgrade()?;
        lock(&shared.vault).clone()
    }

    fn primary_key(&self) -> String {
        self.0
            .upgrade()
            .and_then(|shared| shared.channel.get().map(|ch| ch.primary_key()))
            .unwrap_or_default()
    }

    fn channel_writable(&self) -> bool {
        self.0
            .upgrade()
            .and_then(|shared| shared.channel.get().map(|ch| ch.writable()))
            .unwrap_or(false)
    }

    fn channel_local_key(&self) -> [u8; 32] {
        self.0
            .upgrade()
            .and_then(|shared| shared.channel.get().map(|ch| ch.local_key()))
            .and_then(|hex_key| parse_hex32(&hex_key))
            .unwrap_or([0u8; 32])
    }

    fn is_guest(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| shared.channel.get().is_some_and(|ch| ch.is_guest()))
    }

    fn grant_writer(
        &self,
        writer: String,
        role: String,
        alias: String,
        indexer: bool,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        // A pairing's grant is a writer change too: in the node's order of them, so a rename
        // of the same writer reads its role after this grant, or writes before it.
        let turn = self.0.upgrade().map(|shared| shared.writer_order.turn());
        let weak = self.0.clone();
        Box::pin(async move {
            let Some(mut turn) = turn else {
                return Err("Channel unavailable".to_owned());
            };
            turn.ready().await;
            let Some(channel) = weak
                .upgrade()
                .and_then(|shared| shared.channel.get().cloned())
            else {
                return Err("Channel unavailable".to_owned());
            };
            let granted = channel
                .grant_writer_with_options(&writer, &role, &alias, indexer)
                .await;
            drop(turn);
            granted.map(|_| ()).map_err(|e| e.to_string())
        })
    }

    fn claim_with_seed(
        &self,
        master_seed: String,
        alias: String,
    ) -> futures_util::future::BoxFuture<'static, Result<bool, String>> {
        let weak = self.0.clone();
        Box::pin(async move {
            let Some(shared) = weak.upgrade() else {
                return Err("Node closed".to_owned());
            };
            // The claim appends without the identity lock, as `finalizeClaim` takes none.
            let claim = {
                let mut guard = shared.identity.lock().await;
                let identity = guard
                    .as_mut()
                    .ok_or_else(|| "Identity unavailable".to_owned())?;
                let claim = identity
                    .claim_with_seed(&master_seed, &alias)
                    .map_err(|e| e.to_string())?;
                shared.refresh_from(identity);
                claim
            };
            let value = claim.append().await.map_err(|e| e.to_string())?;
            Ok(value
                .get("reopenNeeded")
                .and_then(Value::as_bool)
                .unwrap_or(false))
        })
    }

    fn open_and_claim_account(
        &self,
        alias: String,
    ) -> futures_util::future::BoxFuture<'static, ()> {
        let weak = self.0.clone();
        Box::pin(async move {
            let Some(shared) = weak.upgrade() else {
                return;
            };
            let Some(account) = shared.account.get().cloned() else {
                return;
            };
            let _ = account.open().await;
            let _ = account.claim_device(&alias).await;
            shared.record_self_device_link(&alias).await;
        })
    }

    fn begin_seed_switch(
        &self,
    ) -> futures_util::future::BoxFuture<'static, Result<super::pairing::SeedSwitchTx, String>>
    {
        let weak = self.0.clone();
        Box::pin(async move {
            let shared = weak.upgrade().ok_or_else(|| "Node closed".to_owned())?;
            let guard = shared.identity.lock().await;
            let token = {
                let mut active = lock(&shared.active_seed_switch);
                if active.is_some() {
                    return Err("seed_switch_in_progress".to_owned());
                }
                let token = shared.seed_switch_next.fetch_add(1, Ordering::AcqRel);
                *active = Some(token);
                token
            };
            let Some(identity) = guard.as_ref() else {
                *lock(&shared.active_seed_switch) = None;
                return Err("Identity unavailable".to_owned());
            };
            let snapshot = match identity.begin_seed_switch() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    *lock(&shared.active_seed_switch) = None;
                    return Err(error.to_string());
                }
            };
            if let Some(account) = shared.account.get() {
                shared
                    .prior_account_join
                    .store(account.is_join_session(), Ordering::Release);
                account.enter_provisional(token);
            }
            Ok(super::pairing::SeedSwitchTx { snapshot, token })
        })
    }

    fn switch_master_seed(
        &self,
        token: u64,
        mut seed_hex: String,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        let weak = self.0.clone();
        Box::pin(async move {
            let res = async {
                let shared = weak.upgrade().ok_or_else(|| "Node closed".to_owned())?;
                let mut guard = shared.identity.lock().await;
                if *lock(&shared.active_seed_switch) != Some(token) {
                    return Err("stale_seed_switch".to_owned());
                }
                let identity = guard
                    .as_mut()
                    .ok_or_else(|| "Identity unavailable".to_owned())?;
                identity
                    .switch_master_seed(&seed_hex)
                    .map_err(|e| e.to_string())?;
                shared.refresh_from(identity);
                Ok::<(), String>(())
            }
            .await;
            zeroize::Zeroize::zeroize(&mut seed_hex);
            res
        })
    }

    fn rollback_seed_switch(
        &self,
        tx: super::pairing::SeedSwitchTx,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        let weak = self.0.clone();
        Box::pin(async move {
            // A node that closed while the switch ran has no identity to restore in RAM; its
            // files still go back, so that it starts on the old vault.
            let Some(shared) = weak.upgrade() else {
                return tx.snapshot.restore_files().map_err(|e| e.to_string());
            };
            if *lock(&shared.active_seed_switch) != Some(tx.token) {
                return Err("stale_seed_switch".to_owned());
            }
            let restored = {
                let mut guard = shared.identity.lock().await;
                if *lock(&shared.active_seed_switch) != Some(tx.token) {
                    return Err("stale_seed_switch".to_owned());
                }
                let Some(identity) = guard.as_mut() else {
                    let res = tx.snapshot.restore_files().map_err(|e| e.to_string());
                    let mut active = lock(&shared.active_seed_switch);
                    if *active == Some(tx.token) {
                        *active = None;
                    }
                    return res;
                };
                let restored = identity
                    .rollback_seed_switch(tx.snapshot)
                    .map_err(|e| e.to_string());
                shared.refresh_from(identity);
                restored
            };
            let account_res = if let Some(account) = shared.account.get().cloned() {
                let prior_join = shared.prior_account_join.load(Ordering::Acquire);
                Some(
                    account
                        .reconcile_after_rollback(tx.token, restored.is_ok(), prior_join)
                        .await,
                )
            } else {
                None
            };
            {
                let mut active = lock(&shared.active_seed_switch);
                if *active == Some(tx.token) {
                    *active = None;
                }
            }
            if restored.is_ok()
                && let Some(res) = account_res
            {
                res?;
            }
            restored
        })
    }

    fn commit_seed_switch(&self, tx: super::pairing::SeedSwitchTx) -> Result<(), String> {
        let Some(shared) = self.0.upgrade() else {
            return Err("Node closed".to_owned());
        };
        {
            let mut active = lock(&shared.active_seed_switch);
            if *active != Some(tx.token) {
                return Err("stale_seed_switch".to_owned());
            }
            *active = None;
        }
        tx.snapshot.commit();
        if let Some(account) = shared.account.get() {
            account.commit_provisional(tx.token);
        }
        Ok(())
    }

    fn open_account_join(
        &self,
        token: u64,
    ) -> futures_util::future::BoxFuture<'static, Result<Option<String>, String>> {
        let weak = self.0.clone();
        Box::pin(async move {
            let Some(shared) = weak.upgrade() else {
                return Ok(None);
            };
            if *lock(&shared.active_seed_switch) != Some(token) {
                return Err("stale_seed_switch".to_owned());
            }
            let Some(account) = shared.account.get().cloned() else {
                return Ok(None);
            };
            account.open_with(true).await?;
            if *lock(&shared.active_seed_switch) != Some(token) {
                return Err("stale_seed_switch".to_owned());
            }
            Ok(Some(account.status().await.account_key))
        })
    }

    fn network(&self) -> Option<Arc<Network>> {
        self.0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
    }

    fn update(&self) {
        if let Some(shared) = self.0.upgrade() {
            shared.changed();
        }
    }
}

fn parse_bytes32_option(value: Option<&Value>) -> Option<[u8; 32]> {
    match value? {
        Value::String(s) => parse_hex32(&s.trim().to_lowercase()),
        Value::Array(items) if items.len() == 32 => {
            let mut out = [0u8; 32];
            for (slot, item) in out.iter_mut().zip(items.iter()) {
                let n = item.as_u64()?;
                *slot = u8::try_from(n).ok()?;
            }
            Some(out)
        }
        _ => None,
    }
}

/// What global search reads from the node (`createGlobalSearch({ ... })` in `index.js`).
struct SearchOps {
    shared: Weak<Shared>,
    swarm: peeroxide::SwarmHandle,
}

impl crate::search::SearchHost for SearchOps {
    fn closing(&self) -> bool {
        self.shared
            .upgrade()
            .is_none_or(|shared| shared.closing.load(Ordering::Acquire))
    }
    fn private_routing(&self) -> bool {
        self.shared
            .upgrade()
            .and_then(|shared| shared.net.get().map(|net| net.private_routing()))
            .unwrap_or(true)
    }
    fn connections(&self) -> Vec<super::network::ConnectionHandle> {
        self.shared
            .upgrade()
            .and_then(|shared| shared.net.get().map(|net| net.connections()))
            .unwrap_or_default()
    }
    fn is_source_peer(&self, key_hex: &str) -> bool {
        self.shared.upgrade().is_some_and(|shared| {
            shared
                .blobs
                .get()
                .is_some_and(|blobs| blobs.is_source_peer(key_hex))
        })
    }
    fn public_entries(&self) -> futures_util::future::BoxFuture<'static, Vec<Announce>> {
        let shared = self.shared.clone();
        Box::pin(async move {
            let catalog = shared
                .upgrade()
                .and_then(|shared| shared.catalog.get().cloned());
            match catalog {
                Some(catalog) => catalog.public_entries().await,
                None => Vec::new(),
            }
        })
    }
    fn update(&self) {
        if let Some(shared) = self.shared.upgrade() {
            shared.changed();
        }
    }
    fn join_lan_topic(&self, id: &str, topic: [u8; 32]) {
        if let Some(net) = self
            .shared
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        {
            net.join_lan_topic(id, topic);
        }
    }
    fn release_lan_topic(&self, id: &str) {
        if let Some(net) = self
            .shared
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        {
            net.release_lan_topic(id);
        }
    }
    fn swarm(&self) -> peeroxide::SwarmHandle {
        self.swarm.clone()
    }
    fn on_search_conn(&self, conn: &super::network::ConnectionHandle) {
        if let Some(shared) = self.shared.upgrade() {
            shared.replication.mark_search_only_conn(conn.mux());
        }
    }
    fn allow_core_on_conn(&self, mux: &protomux::Mux, blobs_hex: &str) {
        if let Some(shared) = self.shared.upgrade()
            && let Some(key) = parse_hex32(blobs_hex)
        {
            shared.replication.allow_core_on_conn(mux, key);
        }
    }
}

struct MagnetIndexOps {
    shared: Weak<Shared>,
    swarm: peeroxide::SwarmHandle,
}

impl crate::magnet_index::MagnetIndexHost for MagnetIndexOps {
    fn closing(&self) -> bool {
        self.shared
            .upgrade()
            .is_none_or(|shared| shared.closing.load(Ordering::Acquire))
    }
    fn private_routing(&self) -> bool {
        self.shared
            .upgrade()
            .and_then(|shared| shared.net.get().map(|net| net.private_routing()))
            .unwrap_or(true)
    }
    fn connections(&self) -> Vec<super::network::ConnectionHandle> {
        self.shared
            .upgrade()
            .and_then(|shared| shared.net.get().map(|net| net.connections()))
            .unwrap_or_default()
    }
    fn is_source_peer(&self, key_hex: &str) -> bool {
        self.shared.upgrade().is_some_and(|shared| {
            shared
                .blobs
                .get()
                .is_some_and(|blobs| blobs.is_source_peer(key_hex))
        })
    }
    fn update(&self) {
        if let Some(shared) = self.shared.upgrade() {
            shared.changed();
        }
    }
    fn join_lan_topic(&self, id: &str, topic: [u8; 32]) {
        if let Some(net) = self
            .shared
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        {
            net.join_lan_topic(id, topic);
        }
    }
    fn release_lan_topic(&self, id: &str) {
        if let Some(net) = self
            .shared
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        {
            net.release_lan_topic(id);
        }
    }
    fn on_index_conn(&self, conn: &super::network::ConnectionHandle) {
        if let Some(shared) = self.shared.upgrade() {
            shared.replication.mark_search_only_conn(conn.mux());
        }
    }
    fn swarm(&self) -> peeroxide::SwarmHandle {
        self.swarm.clone()
    }
}
/// `createNetwork` reading `ctx.blobs.ownedBlobs`/`cachedBlobs`: the announcement rotation's list.
struct BlobIndex(Weak<Shared>);

impl BlobIndex {
    /// `ownedBlobs`: the per-video cores this node published, without the shared legacy slots.
    fn owned_videos_in(blobs: &Blobs<Arc<Channel>, Arc<Network>, Host>) -> Vec<[u8; 32]> {
        let mut out = Vec::new();
        for (key, meta) in blobs.owned_blobs() {
            if meta.length > 0 {
                out.push(key);
            }
        }
        out
    }
}

impl super::network::ContentIndex for BlobIndex {
    fn incomplete_slot(&self, key: &[u8; 32]) -> bool {
        self.0
            .upgrade()
            .is_some_and(|shared| shared.blobs.get().is_some_and(|b| b.incomplete_slot(key)))
    }
    fn owned(&self) -> Vec<[u8; 32]> {
        let Some(blobs) = self
            .0
            .upgrade()
            .and_then(|shared| shared.blobs.get().cloned())
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for key in blobs.slot_keys() {
            if blobs.complete_slot(&key) {
                out.push(key);
            }
        }
        out.extend(Self::owned_videos_in(&blobs));
        out
    }

    fn owned_videos(&self) -> Vec<[u8; 32]> {
        let Some(blobs) = self
            .0
            .upgrade()
            .and_then(|shared| shared.blobs.get().cloned())
        else {
            return Vec::new();
        };
        Self::owned_videos_in(&blobs)
    }

    fn complete_cached(&self) -> Vec<[u8; 32]> {
        let Some(blobs) = self
            .0
            .upgrade()
            .and_then(|shared| shared.blobs.get().cloned())
        else {
            return Vec::new();
        };
        let mut out: Vec<[u8; 32]> = blobs
            .open_core_keys()
            .into_iter()
            .filter(|key| {
                !blobs.is_owned_blob(key)
                    && blobs.open_core(key).is_some_and(|core| {
                        core.length() > 0 && blobs.local_blocks(key) >= core.length()
                    })
            })
            .collect();
        for (key, meta) in blobs.cached_blobs() {
            if !out.contains(&key)
                && blobs.open_core(&key).is_none()
                && !blobs.is_owned_blob(&key)
                && meta.length > 0
                && meta.blocks >= meta.length
            {
                out.push(key);
            }
        }
        out
    }
}

/// The blob operations the catalog asks for.
struct BlobOps(Weak<Shared>);

impl BlobOps {
    fn blobs(&self) -> Option<Blobs<Arc<Channel>, Arc<Network>, Host>> {
        self.0.upgrade()?.blobs.get().cloned()
    }
}

impl CatalogBlobs for BlobOps {
    fn protect_slot_reference(&self, key: &[u8; 32], start: u64, len: u64) -> Result<(), String> {
        self.blobs()
            .ok_or("Blob store closed")?
            .protect_slot_reference(key, start, len)
            .map_err(|e| e.to_string())
    }
    fn blob_gate(
        &self,
        blob: [u8; 32],
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<tokio::sync::OwnedMutexGuard<()>>> + Send + '_>>
    {
        Box::pin(async move {
            match self.blobs() {
                Some(blobs) => Some(blobs.blob_gate(blob).await),
                None => None,
            }
        })
    }

    fn owned(&self, blob: &[u8; 32]) -> bool {
        self.blobs()
            .is_some_and(|blobs| blobs.owned(blob).is_some())
    }

    fn slot_contains(&self, blob: &[u8; 32]) -> bool {
        self.blobs()
            .is_some_and(|blobs| blobs.slot_keys().contains(blob))
    }
    fn is_kept(&self, blob: &[u8; 32]) -> bool {
        self.blobs().is_some_and(|blobs| blobs.is_kept(blob))
    }

    fn is_held(&self, blob: &[u8; 32]) -> bool {
        self.blobs().is_some_and(|blobs| blobs.is_held(blob))
    }

    fn is_pinned_key(&self, key: &str) -> bool {
        self.blobs().is_some_and(|blobs| blobs.is_pinned_key(key))
    }

    fn set_alternates(&self, group: Vec<super::blobs::CopyMember>) {
        if let Some(blobs) = self.blobs() {
            blobs.set_alternates(group);
        }
    }

    fn slot_keys(&self) -> Vec<[u8; 32]> {
        self.blobs()
            .map_or_else(Vec::new, |blobs| blobs.slot_keys())
    }

    fn open_core(&self, blob: &[u8; 32]) -> bool {
        self.blobs()
            .is_some_and(|blobs| blobs.open_core(blob).is_some())
    }

    fn cached_meta(&self, blob: &[u8; 32]) -> Option<(u64, u64, u64)> {
        self.blobs().and_then(|blobs| {
            blobs
                .cached_blobs()
                .get(blob)
                .map(|meta| (meta.length, meta.byte_length, meta.blocks))
        })
    }

    fn absent(&self, discovery: &[u8; 32]) -> bool {
        self.blobs()
            .is_some_and(|blobs| blobs.absent_disc().contains(discovery))
    }

    fn blob_disc(&self, blob: &[u8; 32]) -> [u8; 32] {
        self.blobs().map_or(*blob, |blobs| blobs.blob_disc(blob))
    }

    fn infos(&self, discovery: &[[u8; 32]]) -> Option<Vec<Option<(u64, u64)>>> {
        let shared = self.0.upgrade()?;
        let infos = shared.storage.store().storage_infos(discovery).ok()?;
        Some(
            infos
                .into_iter()
                .map(|info| info.map(|head| (head.length, head.byte_length)))
                .collect(),
        )
    }

    fn mark_absent(&self, discovery: &[u8; 32]) {
        if let Some(blobs) = self.blobs() {
            blobs.mark_absent(discovery);
        }
    }

    fn record_probe(&self, blob: [u8; 32], length: u64, byte_length: u64, blocks: u64) {
        if let Some(blobs) = self.blobs() {
            blobs.record_cached(blob, length, byte_length, blocks);
        }
    }

    fn blob_core<'a>(
        &'a self,
        blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(blobs) = self.blobs() {
                let _ = blobs.blob_core(blob).await;
            }
        })
    }

    fn probe_blocks<'a>(
        &'a self,
        blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let Some(shared) = self.0.upgrade() else {
                return;
            };
            let Some(blobs) = shared.blobs.get() else {
                return;
            };
            if blobs.cached_blobs().contains_key(blob) {
                return;
            }
            let mut opts = corestore::GetOptions::key(*blob);
            opts.inactive = true;
            let Ok(session) = shared.storage.store().get(opts).await else {
                return;
            };
            let length = session.length();
            let byte_length = session.byte_length();
            let blocks = if length > 0 {
                let mut count = 0;
                for index in 0..length {
                    if session.has(index) {
                        count += 1;
                    }
                }
                count
            } else {
                0
            };
            blobs.record_cached(*blob, length, byte_length, blocks);
            session.close();
        })
    }

    fn entry_cached_bytes<'a>(
        &'a self,
        blob: &'a [u8; 32],
        entry: &'a Announce,
    ) -> Pin<Box<dyn Future<Output = u64> + Send + 'a>> {
        Box::pin(async move {
            let Some(blobs) = self.blobs() else {
                return 0;
            };
            let core = blobs.open_core(blob);
            blobs.entry_cached_bytes(core.as_ref(), entry).await
        })
    }

    fn resolve_video_key(&self, source: &str, entry: &Announce) -> bool {
        let Some(source) = parse_hex32(source) else {
            return false;
        };
        self.blobs()
            .is_some_and(|blobs| blobs.resolve_video_key_from(source, entry).is_some())
    }

    fn offer_copy(&self, blob: &[u8; 32]) {
        if let Some(shared) = self.0.upgrade()
            && let Some(net) = shared.net.get()
            && let Some(blobs) = shared.blobs.get()
        {
            net.offer_copy(*blob, blobs.holds_all(blob));
        }
    }

    fn private_routing(&self) -> bool {
        self.0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
            .is_some_and(|net| net.private_routing())
    }

    fn leave_source_swarm(&self, source: &[u8; 32]) {
        let Some(net) = self
            .0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        else {
            return;
        };
        let id = format!("source-swarm:{}", hex(source));
        net.leave_overlay_topic(&id);
    }

    fn join_source_swarm(&self, source: &[u8; 32]) {
        if let Some(net) = self
            .0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
            && !net.private_routing()
        {
            net.join_overlay_topic(&format!("source-swarm:{}", hex(source)), *source);
        }
    }

    fn join_ephemeral_source(&self, source: &[u8; 32]) {
        if let Some(net) = self
            .0
            .upgrade()
            .and_then(|shared| shared.net.get().cloned())
        {
            net.join_ephemeral_source(*source);
        }
    }

    fn register_blob_scope(&self, blob: [u8; 32], scope: &str) {
        if let Some(shared) = self.0.upgrade() {
            shared.replication.register_key(blob, scope);
        }
    }

    fn stream_url(&self, entry: &Announce) -> String {
        self.blobs()
            .map_or_else(String::new, |blobs| blobs.stream_url(entry))
    }

    fn entry_health(&self, entry: &Announce) -> EntryHealth {
        let Some(shared) = self.0.upgrade() else {
            return EntryHealth::default();
        };
        let (Some(blobs), Some(net)) = (shared.blobs.get(), shared.net.get()) else {
            return EntryHealth::default();
        };
        blobs.entry_health(entry, |_| {
            net.connections().iter().filter(|c| c.is_lan()).count() as u64
        })
    }

    fn warm<'a>(&'a self, entry: &'a Announce) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(blobs) = self.blobs() {
                let _ = blobs.warm(entry).await;
            }
        })
    }
}

static UNBOUND_BLOB_ADDR: std::net::SocketAddr = std::net::SocketAddr::V4(
    std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0),
);

impl Node for CoreNode {
    type Error = NodeError;
    type Store = Corestore;
    type Core = Arc<Session>;
    type Channel = Arc<Channel>;
    type Swarm = NetworkSwarm;
    type Dht = peeroxide_dht::hyperdht::HyperDhtHandle;
    type Connection = super::network::ConnectionHandle;
    type ConnectionSubscription = Box<dyn Fn() + Send + Sync>;
    type Lan = Arc<dyn LanBinding>;
    type BlobServer = std::net::SocketAddr;
    type PutSource = NodeSource;
    type RechunkOptions = RechunkOptions;

    fn store(&self) -> &Self::Store {
        self.storage().store()
    }

    fn channel(&self) -> &Self::Channel {
        self.inner.channel.get().expect("channel open")
    }

    fn swarm(&self) -> &Self::Swarm {
        // The swarm handle is created with the network; `NetworkSwarm` is rebuilt per call in the
        // contract but must be borrowed, so the node keeps one alive beside the network.
        self.inner.swarm_cell.get_or_init(|| NetworkSwarm {
            network: self.net(),
        })
    }

    fn store_suspension(&self) -> Arc<dyn StoreSuspension> {
        Arc::new(self.store().clone())
    }

    fn dht(&self) -> &Self::Dht {
        self.inner.dht.get_or_init(|| self.net().dht().clone())
    }

    fn blob_server(&self) -> &Self::BlobServer {
        self.inner.blob_server.get().unwrap_or(&UNBOUND_BLOB_ADDR)
    }

    fn private_routing(&self) -> bool {
        self.net().private_routing()
    }

    fn bootstrap(&self) -> Option<Value> {
        self.inner.opts.get("bootstrap").cloned()
    }

    fn relay_through(&self) -> Option<Value> {
        self.inner.opts.get("relayThrough").cloned()
    }

    fn peer_key(&self) -> String {
        hex(&self.net().peer_key())
    }

    fn closing(&self) -> bool {
        self.inner.closing.load(Ordering::Acquire)
    }

    fn peer_connections(&self) -> Vec<Self::Connection> {
        self.net().connections()
    }

    fn on_connection(
        &self,
        callback: Box<dyn Fn(Self::Connection) + Send + Sync>,
    ) -> Self::ConnectionSubscription {
        self.net().on_connection(Arc::from(callback))
    }

    fn onchange(&self) -> watch::Receiver<u64> {
        lock(&self.inner.changes)
            .as_ref()
            .map(|sender| sender.subscribe())
            .unwrap_or_else(|| watch::channel(0u64).1)
    }

    async fn find_entry(&self, key: &str) -> Result<Option<Value>, Self::Error> {
        Ok(self.catalog().find_entry(key).await)
    }

    async fn blob_core(&self, key: &str) -> Result<Self::Core, Self::Error> {
        let blob = parse_hex32(key).ok_or_else(|| NodeError("Invalid blob key".into()))?;
        Ok(self.blobs().blob_core(&blob).await?)
    }

    async fn seedable_cores(&self, include_cached: bool) -> Result<Vec<SeedableCore>, Self::Error> {
        Ok(self.seedable_cores_value(include_cached).await)
    }

    async fn has_lan(&self) -> bool {
        self.net().has_lan()
    }

    async fn lan_endpoint(&self) -> Option<LanEndpoint> {
        self.net().lan_endpoint()
    }

    async fn dial_lan_peer(&self, endpoint: LanEndpoint) {
        self.net().dial_lan_peer(&endpoint);
    }

    async fn join_peer(&self, key: &str, lan_first: bool) {
        self.net().join_peer("node", key, lan_first);
    }

    async fn leave_peer(&self, key: &str) {
        self.net().leave_peer("node", key);
    }

    async fn evict_behind(
        &self,
        blobs: &str,
        blob: Blob,
        options: Value,
    ) -> Result<u64, Self::Error> {
        let key = parse_hex32(blobs).ok_or_else(|| NodeError("Invalid blob key".into()))?;
        let mut opts = EvictOptions {
            keep_ahead_bytes: self.memory_cache_bytes().map(|limit| limit * 7 / 8),
            ..EvictOptions::default()
        };
        if let Some(value) = options.get("keepAheadBytes").and_then(Value::as_u64) {
            opts.keep_ahead_bytes = Some(value);
        }
        if let Some(value) = options.get("playheadByte").and_then(Value::as_u64) {
            opts.playhead_byte = value;
        }
        if let Some(value) = options.get("keepBehindBytes").and_then(Value::as_u64) {
            opts.keep_behind_bytes = value;
        }
        if let Some(value) = options.get("maxBytes").and_then(Value::as_u64) {
            opts.max_bytes = Some(value);
        }
        let id = BlobId {
            block_offset: blob.block_offset,
            block_length: blob.block_length,
            byte_offset: blob.byte_offset,
            byte_length: blob.byte_length,
        };
        Ok(self.blobs().evict_behind(&key, id, opts).await)
    }

    async fn refresh_block_count(&self, core: &Self::Core) -> Result<(), Self::Error> {
        self.blobs().sync_block_counter(core).await;
        Ok(())
    }

    async fn search(
        &self,
        id: Option<&str>,
        options: SearchOptions,
    ) -> Result<Vec<Entry>, Self::Error> {
        Ok(self.catalog().search(id, options).await)
    }

    async fn search_global(
        &self,
        query: &str,
        id: Option<&Value>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        CoreNode::search_global(self, query, id, limit).await
    }

    fn serve_search(&self, is_media: Option<crate::search::IsMedia>) {
        CoreNode::serve_search(self, is_media);
    }

    async fn publish_magnets(
        &self,
        records: Vec<crate::magnet_index::MagnetRecord>,
        strict: bool,
    ) -> Result<crate::magnet_index::PublishStats, String> {
        CoreNode::publish_magnets(self, records, strict).await
    }

    async fn search_magnets(
        &self,
        query: crate::magnet_index::MagnetQuery,
    ) -> Result<Vec<crate::magnet_index::MagnetHit>, String> {
        CoreNode::search_magnets(self, query).await
    }

    fn serve_magnet_index(&self, enabled: bool) {
        CoreNode::serve_magnet_index(self, enabled);
    }

    async fn put(
        &self,
        meta: super::api::PutMeta,
        source: Self::PutSource,
    ) -> Result<Announce, Self::Error> {
        Ok(self.blobs().put(api_meta(meta), source).await?)
    }

    async fn drop_store(&self, name: &str) -> Result<(), Self::Error> {
        self.blobs().drop_store(name).await?;
        Ok(())
    }

    async fn append(&self, op: Value) -> Result<(), Self::Error> {
        let _pending = match announced_blob(&op) {
            Some(key) => Some(self.blobs().announce_gate(key).await?),
            None => None,
        };
        append_op(self.channel(), self.catalog(), self.blobs().clone(), op).await
    }

    async fn append_within(
        &self,
        op: Value,
        unadmitted_wait: Duration,
    ) -> Result<(), super::admission::AppendError> {
        let channel = self.channel();
        let pending = match announced_blob(&op) {
            Some(key) => Some(
                self.blobs()
                    .announce_gate(key)
                    .await
                    .map_err(|error| super::admission::AppendError::Failed(error.to_string()))?,
            ),
            None => None,
        };
        // The write runs on its own so it can still land after the caller stops waiting.
        let write = tokio::spawn({
            let write = append_op(channel.clone(), self.catalog(), self.blobs().clone(), op);
            async move {
                let result = write.await;
                drop(pending);
                result
            }
        });
        let landing: futures_util::future::BoxFuture<'static, Result<(), String>> =
            Box::pin(async move {
                match write.await {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                }
            });
        let landing = futures_util::FutureExt::shared(landing);
        super::admission::bound_admission(landing, unadmitted_wait, || channel.writable()).await
    }

    async fn publish(
        &self,
        meta: super::api::PutMeta,
        source: Self::PutSource,
    ) -> Result<Published, Self::Error> {
        Ok(self.blobs().publish(api_meta(meta), source).await?)
    }

    async fn publish_channel(
        &self,
        meta_or_op: Value,
        source: Option<Self::PutSource>,
    ) -> Result<Published, Self::Error> {
        let published = self.blobs().publish_channel(meta_or_op, source).await?;
        if let Ok(value) = serde_json::to_value(&published.announce) {
            self.catalog().record_local_announce(&value);
        }
        self.channel().changed();
        Ok(published)
    }

    async fn remove(&self, key: &str) -> Result<(), Self::Error> {
        let channel = self.channel();
        let primary = channel.primary_key();
        let clean = key
            .strip_prefix(&format!("channel:{primary}/"))
            .or_else(|| key.strip_prefix(&format!("tracker:{primary}/")))
            .unwrap_or(key);
        let previous = self
            .catalog()
            .find_entry(clean)
            .await
            .and_then(|value| serde_json::from_value::<Announce>(value).ok());
        channel
            .append(json!({ "type": "remove", "key": clean }))
            .await?;
        self.catalog().remove_local_announce(clean);
        if let Some(previous) = previous {
            let _ = self.blobs().gc_unreferenced_slot_blob(&previous).await;
            self.blobs().keep_copy(&previous.blobs, false);
        }
        channel.changed();
        Ok(())
    }

    async fn publish_source(&self, source_key: &str, title: &str) -> Result<Value, Self::Error> {
        Ok(self.channel().publish_source(source_key, title).await?)
    }

    async fn sync_local_channel(&self) -> Result<SyncResult, Self::Error> {
        Ok(self.blobs().sync_local_channel().await?)
    }

    async fn rechunk_legacy_blobs(
        &self,
        options: Self::RechunkOptions,
    ) -> Result<RechunkResult, Self::Error> {
        Ok(self.blobs().rechunk_legacy_blobs(options).await?)
    }

    async fn unpublish_source(&self, key: &str) -> Result<Value, Self::Error> {
        Ok(self.channel().unpublish_source(key).await?)
    }

    async fn published_sources(&self) -> Result<Vec<PublishedSource>, Self::Error> {
        let list = self.channel().published_sources().await?;
        Ok(list
            .into_iter()
            .filter_map(|value| serde_json::from_value::<PublishedSource>(value).ok())
            .collect())
    }

    async fn add_source(&self, spec: SourceSpec, wake: bool) -> Result<Source, Self::Error> {
        Ok(self.sources().add(spec, wake).await?)
    }

    async fn remove_source(&self, key: &str) -> Result<Removed, Self::Error> {
        Ok(self.sources().remove(key).await)
    }

    async fn list_sources(&self) -> Vec<Source> {
        self.list_sources_value()
    }

    async fn focus_source(&self, key: &str) -> Result<bool, Self::Error> {
        let lower = key.trim().to_lowercase();
        let primary = self.channel().primary_key().to_lowercase();
        if !lower.is_empty() && lower == primary && self.channel().use_primary() {
            self.net()
                .refresh_overlay_topic(&format!("channel:{lower}"));
            return Ok(true);
        }
        let ok = self.sources().focus(&lower).await;
        if ok {
            self.net()
                .refresh_overlay_topic(&format!("channel:{lower}"));
        }
        Ok(ok)
    }

    async fn set_player_active(&self, active: bool) -> OkResult {
        self.blobs().set_player_active(active);
        OkResult { ok: true }
    }

    async fn active_source_count(&self) -> usize {
        self.sources().active_count()
    }

    async fn overlay_topic_count(&self) -> usize {
        self.net().overlay_topic_count()
    }

    async fn discovered_sources(&self) -> Result<Vec<DiscoveredSource>, Self::Error> {
        Ok(self.catalog().discovered_sources().await)
    }

    async fn open_uri(&self, uri: &str, join_source: bool) -> Result<OpenUri, Self::Error> {
        if let Ok(crate::protocol::ParsedUri::Meta { .. }) = crate::protocol::parse_uri(uri) {
            let source = self.meta().add_source(uri, None).await.map_err(NodeError)?;
            return Ok(OpenUri::Meta { source });
        }
        Ok(self.catalog().open_uri(uri, join_source).await?)
    }

    async fn warm(&self, entry: &Value) -> Result<(), Self::Error> {
        let announce: Announce = serde_json::from_value(entry.clone())
            .or_else(|_| {
                entry
                    .get("entry")
                    .cloned()
                    .ok_or(serde_json::Error::io(std::io::Error::other("no entry")))
                    .and_then(serde_json::from_value)
            })
            .map_err(|error| NodeError(error.to_string()))?;
        self.blobs().warm(&announce).await?;
        Ok(())
    }

    fn entry_health(&self, entry: &Announce) -> EntryHealth {
        let net = self.net();
        self.blobs().entry_health(entry, |_core_key| {
            net.connections().iter().filter(|c| c.is_lan()).count() as u64
        })
    }

    async fn held_bytes(&self, entry: &Announce) -> u64 {
        let Some(key) = parse_hex32(&entry.blobs) else {
            return 0;
        };
        let blobs = self.blobs();
        if blobs.owned(&key).is_some() {
            return entry.size;
        }
        let open = blobs.open_core(&key);
        blobs.entry_cached_bytes(open.as_ref(), entry).await
    }

    fn keep_copy(&self, blobs_hex: &str, on: bool) {
        self.blobs().keep_copy(blobs_hex, on);
    }

    #[allow(clippy::too_many_arguments)]
    async fn copy_existing(
        &self,
        blobs_hex: &str,
        blob: Blob,
        size: u64,
        sha256_expected: &str,
        stall: Duration,
        cancel: Arc<crate::acquire::Cancel>,
        on_bytes: Arc<dyn Fn(u64) + Send + Sync>,
    ) -> Result<bool, String> {
        let Some(key) = parse_hex32(blobs_hex) else {
            return Ok(false);
        };
        let start = blob.block_offset;
        let block_length = blob.block_length;
        if block_length == 0 {
            return Ok(false);
        }
        let mut core: Option<Arc<Session>> = None;
        let mut bag: Option<hypercore::RequestBag> = None;
        let mut have: Option<u64> = None;
        let mut progress_at = tokio::time::Instant::now();
        let result = loop {
            if cancel.is_aborted() {
                if let Some(b) = bag.take() {
                    b.destroy("copy cancelled");
                }
                return Err("Cancelled".into());
            }
            if core.as_ref().is_none_or(|c| c.is_closed()) {
                if let Some(b) = bag.take() {
                    b.destroy("core reopened");
                }
                let opened = self
                    .blobs()
                    .blob_core(&key)
                    .await
                    .map_err(|e| e.to_string())?;
                let next_bag = hypercore::RequestBag::new();
                let dl = opened.download_with_bag(
                    start,
                    Some(start + block_length),
                    false,
                    next_bag.clone(),
                );
                tokio::spawn(async move {
                    let _ = dl.await;
                });
                bag = Some(next_bag);
                core = Some(opened);
            }
            let session = core.as_ref().expect("opened above");
            let now = session.count_local(start, start + block_length);
            if have.is_none_or(|prev| now > prev) {
                have = Some(now);
                progress_at = tokio::time::Instant::now();
            }
            let bytes = size.min(
                ((size as f64) * (now as f64) / (block_length as f64))
                    .round()
                    .max(0.0) as u64,
            );
            on_bytes(bytes);
            if now >= block_length {
                break Some(session.clone());
            }
            if progress_at.elapsed() > stall {
                break None;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = cancel.aborted() => {
                    if let Some(b) = bag.take() {
                        b.destroy("copy cancelled");
                    }
                    return Err("Cancelled".into());
                }
            }
        };
        if let Some(b) = bag.take() {
            b.destroy("copy finished");
        }
        let Some(session) = result else {
            return Ok(false);
        };
        if blob.byte_length != size {
            return Ok(false);
        }
        let id = BlobId {
            block_offset: blob.block_offset,
            block_length: blob.block_length,
            byte_offset: blob.byte_offset,
            byte_length: blob.byte_length,
        };
        let read_bag = hypercore::RequestBag::new();
        let mut stream = byte_stream::ByteStream::open(
            session.core(),
            id,
            byte_stream::StreamOptions {
                start: 0,
                length: None,
                window_bytes: 0,
                active: true,
            },
            read_bag,
        )
        .await
        .map_err(|e| e.to_string())?;
        use sha2::Digest;
        let mut hasher = sha2::Sha256::new();
        while let Some(chunk) = stream.next().await.map_err(|e| e.to_string())? {
            hasher.update(&chunk);
        }
        let actual = hex(&hasher.finalize());
        Ok(actual == sha256_expected)
    }

    async fn identity(&self, _reveal_mnemonic: bool) -> Result<ApiIdentity, Self::Error> {
        let mut value = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard.as_mut().expect("identity constructed");
            let value = identity.identity(false).await?;
            self.inner.refresh_from(identity);
            value
        };
        if let Some(account) = self.inner.account.get()
            && let Ok(state) = account.state().await
            && !state.devices.is_empty()
            && let Some(writers) = value.get_mut("writers").and_then(Value::as_array_mut)
        {
            for w in writers.iter_mut() {
                let Some(key) = w.get("key").and_then(Value::as_str).map(str::to_lowercase) else {
                    continue;
                };
                if let Some(name) = state
                    .devices
                    .get(&key)
                    .and_then(|d| d.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && let Some(obj) = w.as_object_mut()
                {
                    obj.insert("alias".to_owned(), Value::String(name.to_owned()));
                }
            }
        }
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn ensure_vault(&self) -> Result<EnsuredVault, CodedError> {
        let (channel_key, account_key, owner_public_key) = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard
                .as_mut()
                .ok_or_else(|| CodedError::new("Identity unavailable"))?;
            let keys = match identity.ensure_vault_persisted() {
                Ok(vault) => (
                    vault.channel_key.clone(),
                    vault.account_key.clone(),
                    vault.owner_public_key.clone(),
                ),
                Err(error) if error.message() == "vault_locked" => {
                    return Err(CodedError::vault_locked());
                }
                Err(error) => return Err(CodedError::new(error.message())),
            };
            self.inner.refresh_from(identity);
            keys
        };
        let channel = self.channel();
        let reopen_needed = channel.is_guest() || channel.primary_key() != channel_key;
        Ok(EnsuredVault {
            channel_key,
            account_key,
            owner_public_key,
            reopen_needed,
        })
    }

    async fn vault_status(&self) -> VaultStatus {
        let guard = self.inner.identity.lock().await;
        guard.as_ref().expect("identity constructed").vault_status()
    }

    async fn reopen_vault_key(&self) -> Option<String> {
        let guard = self.inner.identity.lock().await;
        guard
            .as_ref()
            .and_then(|identity| identity.reopen_vault_key())
    }

    async fn setup_vault(&self, opts: Value) -> Result<VaultSetupResult, String> {
        let res = {
            let mut guard = self.inner.identity.lock().await;
            if self.inner.vault_keys_held.load(Ordering::Acquire) {
                return Err(super::VAULT_KEYS_HELD.to_owned());
            }
            let identity = guard.as_mut().expect("identity constructed");
            let res = identity.setup_vault(&opts).map_err(|e| e.to_string())?;
            self.inner.refresh_from(identity);
            res
        };
        if let Some(account) = self.inner.account.get() {
            let _ = account.open().await;
        }
        let local_db = self.inner.local_db.clone();
        let _reencrypted = tokio::task::spawn_blocking(move || {
            if let Err(err) = local_db.reencrypt_all() {
                eprintln!("local-db: reencrypt after vault setup failed: {err}");
            }
        })
        .await;
        Ok(res)
    }

    async fn unlock_vault(&self, creds: Value) -> Result<VaultUnlockResult, String> {
        if self.inner.closing.load(Ordering::Acquire) {
            return Err("Node closing".to_owned());
        }
        let res = {
            let mut guard = self.inner.identity.lock().await;
            if self.inner.vault_keys_held.load(Ordering::Acquire) {
                return Err(super::VAULT_KEYS_HELD.to_owned());
            }
            let identity = guard.as_mut().expect("identity constructed");
            let res = identity.unlock_vault(&creds).map_err(|e| e.to_string())?;
            self.inner.refresh_from(identity);
            res
        };
        if let Some(sources) = self.inner.sources.get().cloned() {
            let _reloaded = tokio::task::spawn_blocking(move || {
                sources.reload_from_local_db();
            })
            .await;
        }
        if let Some(account) = self.inner.account.get() {
            account.on_vault_unlock(&res.pending).await;
        }
        self.inner
            .vault_unlocks
            .send_modify(|count| *count = count.wrapping_add(1));
        if let Some(channel) = self.inner.channel.get().cloned()
            && !channel.is_guest()
        {
            let shared = Arc::clone(&self.inner);
            tokio::spawn(async move {
                if let Err(error) = ensure_owner_and_claim(&shared, &channel).await {
                    eprintln!("channel owner/claim failed: {error}");
                }
            });
        }
        Ok(res)
    }

    fn hold_vault_keys(&self, held: bool) {
        self.inner.vault_keys_held.store(held, Ordering::Release);
    }

    async fn lock_vault(&self) -> VaultStatus {
        let st = {
            let mut guard = self.inner.identity.lock().await;
            let Some(identity) = guard.as_mut() else {
                return VaultStatus {
                    configured: false,
                    locked: false,
                    channel_key: String::new(),
                    owner_public_key: String::new(),
                    seal_public_key: String::new(),
                    slots: Vec::new(),
                    pending_count: 0,
                };
            };
            let st = identity.lock_vault();
            self.inner.refresh_from(identity);
            st
        };
        // The app's `lockVault` returns before its lock listeners when no vault is configured.
        if !st.configured {
            return st;
        }
        if let Some(account) = self.inner.account.get() {
            account.on_vault_lock().await;
        }
        if let Some(pairing) = self.inner.pairing.get() {
            pairing.on_vault_lock();
        }
        st
    }

    async fn add_vault_slot(&self, slot_opts: Value) -> Result<PublicVaultSlot, String> {
        let mut guard = self.inner.identity.lock().await;
        let identity = guard.as_mut().expect("identity constructed");
        identity
            .add_vault_slot(&slot_opts)
            .map_err(|e| e.to_string())
    }

    async fn remove_vault_slot(
        &self,
        id: &str,
        force: bool,
    ) -> Result<VaultRemoveSlotResult, String> {
        let mut guard = self.inner.identity.lock().await;
        let identity = guard.as_mut().expect("identity constructed");
        identity
            .remove_vault_slot(id, force)
            .map_err(|e| e.to_string())
    }

    async fn seal_pending(&self, record: Value) -> Result<VaultSealPendingResult, String> {
        let guard = self.inner.identity.lock().await;
        let identity = guard.as_ref().expect("identity constructed");
        identity.seal_pending(&record).map_err(|e| e.to_string())
    }

    async fn account_sync_status(&self) -> AccountSyncStatus {
        match self.inner.account.get() {
            Some(account) => account.status().await,
            None => AccountSyncStatus::default(),
        }
    }

    async fn account_state(&self) -> Result<AccountState, String> {
        match self.inner.account.get() {
            Some(account) => account.state().await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    async fn account_put(&self, key: &str, value: Value) -> Result<AccountPutResult, String> {
        match self.inner.account.get() {
            Some(account) => account.put(key, value).await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    async fn account_delete(&self, key: &str) -> Result<AccountDeleteResult, String> {
        match self.inner.account.get() {
            Some(account) => account.del(key).await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    async fn account_claim_device(&self, alias: &str) -> Result<AccountClaimResult, String> {
        match self.inner.account.get() {
            Some(account) => account.claim_device(alias).await,
            None => Err("Account sync is not available".to_owned()),
        }
    }

    fn on_account_change(&self) -> watch::Receiver<u64> {
        self.inner
            .account
            .get()
            .map(|account| account.onchange())
            .unwrap_or_else(|| watch::channel(0u64).1)
    }

    fn on_vault_unlock(&self) -> watch::Receiver<u64> {
        self.inner.vault_unlocks.subscribe()
    }

    async fn pair_start(&self, opts: PairStartOptions) -> Result<PairStatus, CodedError> {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.start(opts),
            None => Err(CodedError::new("Device pairing is not available")),
        }
    }

    async fn pair_cancel(&self, reason: &str) -> PairStatus {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.cancel(reason),
            None => PairStatus::default(),
        }
    }

    async fn pair_status(&self) -> PairStatus {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.status(),
            None => PairStatus::default(),
        }
    }

    async fn pair_approve(&self, request_id: &str) -> Result<PairApproveResult, CodedError> {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.approve(request_id).await,
            None => Err(CodedError::new("Device pairing is not available")),
        }
    }

    async fn pair_deny(
        &self,
        request_id: &str,
        reason: &str,
    ) -> Result<PairDenyResult, CodedError> {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.deny(request_id, reason),
            None => Err(CodedError::new("Device pairing is not available")),
        }
    }

    async fn pair_accept(&self, opts: PairAcceptOptions) -> Result<PairAcceptResult, CodedError> {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.accept(opts).await,
            None => Err(CodedError::new("Device pairing is not available")),
        }
    }

    async fn pair_join(&self, opts: PairJoinOptions) -> Result<PairJoinResult, String> {
        match self.inner.pairing.get() {
            Some(pairing) => pairing.join(opts).await,
            None => Err("Device pairing is not available".to_owned()),
        }
    }

    fn on_pair_change(&self) -> watch::Receiver<u64> {
        self.inner
            .pairing
            .get()
            .map(|pairing| pairing.onchange())
            .unwrap_or_else(|| watch::channel(0u64).1)
    }

    fn on_pair_event(&self) -> tokio::sync::broadcast::Receiver<Value> {
        self.inner
            .pairing
            .get()
            .map(|pairing| pairing.on_event())
            .unwrap_or_else(|| tokio::sync::broadcast::channel(1).1)
    }

    async fn migrate_local_library(&self, opts: MigrateOptions) -> Result<MigrateResult, String> {
        super::migrate::migrate_local_library(Arc::clone(&self.inner), opts).await
    }

    async fn grant_writer(
        &self,
        writer: &str,
        role: &str,
        alias: &str,
    ) -> Result<Grant, Self::Error> {
        let value = self.channel().grant_writer(writer, role, alias).await?;
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    fn writer_turn(&self) -> super::WriterTurn {
        self.inner.writer_order.turn()
    }

    async fn revoke_writer(
        &self,
        writer: &str,
        purge_entries: bool,
    ) -> Result<Revoke, Self::Error> {
        let w_hex = writer.trim().to_lowercase();
        let mut account_writer_key: Option<String> = None;
        if let Some(account) = self.inner.account.get()
            && let Ok(state) = account.state().await
            && let Some(k) = state
                .devices
                .get(&w_hex)
                .and_then(|d| d.get("accountWriterKey"))
                .and_then(Value::as_str)
                .filter(|k| is_hex64(k))
        {
            account_writer_key = Some(k.to_owned());
        }
        if account_writer_key.is_none() && w_hex == self.channel().primary_key() {
            let guard = self.inner.identity.lock().await;
            if let Some(vault) = guard.as_ref().and_then(|id| id.id_vault()) {
                account_writer_key = Some(vault.account_key.clone());
            }
        }
        let value = self.channel().revoke_writer(&w_hex, purge_entries).await?;
        if let Some(account) = self.inner.account.get() {
            if let Some(acc_writer) = account_writer_key {
                let _ = account.revoke_writer(&acc_writer).await;
            }
            let _ = account.del(&format!("device:{w_hex}")).await;
        }
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn claim_with_seed(&self, master_seed: &str, alias: &str) -> Result<Claim, Self::Error> {
        // The claim appends without the identity lock, as `finalizeClaim` takes none: a claim
        // whose owner record no peer serves yet waits for it with no limit, and suspend and the
        // vault calls need that lock meanwhile.
        let claim = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard.as_mut().expect("identity constructed");
            let claim = identity.claim_with_seed(master_seed, alias)?;
            self.inner.refresh_from(identity);
            claim
        };
        let value = claim.append().await?;
        let reopen_needed = value
            .get("reopenNeeded")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !reopen_needed && let Some(account) = self.inner.account.get() {
            let _ = account.open().await;
            let _ = account.claim_device(alias).await;
            self.inner.record_self_device_link(alias).await;
        }
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn rename_writer(&self, writer: &str, name: &str) -> Result<Rename, Self::Error> {
        let w_hex = writer.trim().to_lowercase();
        if !is_hex64(&w_hex) {
            return Err(NodeError("Writer key must be 64 hex characters".to_owned()));
        }
        let clean = crate::protocol::clean_text(Some(name), "");
        if clean.is_empty() {
            return Err(NodeError("Device name cannot be empty".to_owned()));
        }
        let writers = self.channel().list_writers().await;
        if !writers
            .iter()
            .any(|w| w.get("key").and_then(Value::as_str) == Some(w_hex.as_str()))
        {
            return Err(NodeError("Device not found in this channel".to_owned()));
        }
        if let Some(account) = self.inner.account.get() {
            let vault_locked = self.inner.is_vault_locked();
            if account.is_bee_writable() && !vault_locked {
                let mut record = json!({
                    "key": w_hex,
                    "name": clean,
                    "updatedAt": now_ms(),
                });
                if let Ok(acc_state) = account.state().await
                    && let Some(acc_writer) = acc_state
                        .devices
                        .get(&w_hex)
                        .and_then(|d| d.get("accountWriterKey"))
                        .and_then(Value::as_str)
                        .filter(|k| is_hex64(k))
                    && let Some(obj) = record.as_object_mut()
                {
                    obj.insert(
                        "accountWriterKey".to_owned(),
                        Value::String(acc_writer.to_owned()),
                    );
                } else if w_hex == self.channel().local_key()
                    && let Some(acc_local) = account.local_writer_key()
                    && let Some(obj) = record.as_object_mut()
                {
                    obj.insert("accountWriterKey".to_owned(), Value::String(acc_local));
                }
                if account
                    .put(&format!("device:{w_hex}"), record)
                    .await
                    .is_ok()
                {
                    self.inner.changed();
                    return Ok(Rename {
                        renamed: true,
                        writer: w_hex,
                        name: clean,
                        private: true,
                    });
                }
            }
        }
        let value = self.channel().rename_writer(&w_hex, &clean).await?;
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn claim_with_mnemonic(&self, mnemonic: &str, alias: &str) -> Result<Claim, Self::Error> {
        // Like `claim_with_seed`, the claim appends without the identity lock.
        let claim = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard.as_mut().expect("identity constructed");
            let claim = identity.claim_with_mnemonic(mnemonic, alias)?;
            self.inner.refresh_from(identity);
            claim
        };
        let value = claim.append().await?;
        let reopen_needed = value
            .get("reopenNeeded")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !reopen_needed && let Some(account) = self.inner.account.get() {
            let _ = account.open().await;
            let _ = account.claim_device(alias).await;
            self.inner.record_self_device_link(alias).await;
        }
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn rotate_epoch(&self) -> Result<Epoch, Self::Error> {
        // The append runs without the identity lock: on a device with no grant it waits with no
        // limit (app #871), and vaultStatus, the vault calls and the claims go on meanwhile.
        let rotation = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard.as_mut().expect("identity constructed");
            identity.rotate_epoch().await?
        };
        let epoch = rotation.append().await?;
        let value = {
            let mut guard = self.inner.identity.lock().await;
            let identity = guard.as_mut().expect("identity constructed");
            let value = identity.rotated_epoch(epoch)?;
            self.inner.refresh_from(identity);
            value
        };
        serde_json::from_value(value).map_err(|error| NodeError(error.to_string()))
    }

    async fn set_allowed_peers(&self, peers: Option<Vec<String>>) -> Result<(), Self::Error> {
        self.net().set_allowed_peers(peers);
        Ok(())
    }

    async fn clear_cache(
        &self,
        key: Option<&str>,
        keep_blobs_hex: Option<&str>,
    ) -> Result<CacheCleared, Self::Error> {
        let keep = keep_blobs_hex.and_then(parse_hex32);
        let mut res = self.blobs().clear_cache(key, keep).await?;
        if key.is_none() {
            res.reclaimed_bytes = res
                .reclaimed_bytes
                .saturating_add(self.meta().clear_caches());
        }
        Ok(res)
    }

    async fn pin(&self, key: &str, on: bool) -> Result<PinResult, CodedError> {
        self.blobs().pin(key, on).await
    }

    async fn pins(&self) -> Vec<PinEntry> {
        self.blobs().list_pins().await
    }

    /// Every pin and kept copy goes back to the cache, then Clear Cache frees it. The library is
    /// not touched, so each entry stays listed and fetches again on play. A file this channel
    /// published is freed only when every entry that plays from it is in `include`: the unticked
    /// ones come back as `only_copy`, and a ticked one whose file an unticked entry shares comes
    /// back in `shared` with those titles. A file is freed only on a complete scan of the channel
    /// with no announce of it waiting for its gate; otherwise it is kept, and its ticked entries
    /// come back in `unconfirmed` (kept: could not confirm).
    async fn remove_saved_media(
        &self,
        include: Vec<String>,
    ) -> Result<SavedMediaRemoved, CodedError> {
        let blobs = self.blobs();
        for pin in blobs.list_pins().await {
            blobs.pin(&pin.key, false).await?;
        }
        for key in blobs.kept_keys() {
            blobs.keep_copy(&hex(&key), false);
        }
        let ticked: HashSet<String> = include.into_iter().collect();
        let catalog = self.catalog();
        let mut only_copy = Vec::new();
        let mut shared = Vec::new();
        let mut unconfirmed = Vec::new();
        let mut released = 0u64;
        // Each file is decided under its gate: an announce or an opened link that references it
        // lands under the same gate, so the entries read here are every entry that plays from it
        // when its blocks go. A gate still busy after `REMOVE_GATE_WAIT` keeps its file.
        for key in blobs.owned_blobs().into_keys() {
            let gate = blobs.cleanup_gate(key).await;
            if !blobs.is_releasable(&key) {
                continue;
            }
            let scan = match gate {
                Some(_) => catalog.primary_scan().await,
                None => PrimaryScan::Partial,
            };
            let rows = catalog
                .entries_of_blob(&key)
                .await
                .into_iter()
                .map(|(row, _)| row)
                .collect();
            let refs = match scan {
                PrimaryScan::Complete if !blobs.announce_queued(&key) && !blobs.is_held(&key) => {
                    RefScan::Complete(rows)
                }
                PrimaryScan::TimedOut => RefScan::TimedOut(rows),
                PrimaryScan::Complete | PrimaryScan::Partial => RefScan::Partial(rows),
            };
            if remove_frees(&refs, &ticked) {
                released += blobs
                    .release_owned_locked(&key)
                    .await
                    .map_err(|error| CodedError::new(error.to_string()))?;
                continue;
            }
            let (complete, rows) = match refs {
                RefScan::Complete(rows) => (true, rows),
                RefScan::TimedOut(rows) | RefScan::Partial(rows) => (false, rows),
            };
            let (picked, unticked): (Vec<SavedCopy>, Vec<SavedCopy>) =
                rows.into_iter().partition(|row| ticked.contains(&row.key));
            if unticked.is_empty() {
                if !complete {
                    unconfirmed.extend(picked);
                }
                continue;
            }
            let titles: Vec<String> = unticked.iter().map(|row| row.title.clone()).collect();
            shared.extend(picked.into_iter().map(|row| SharedCopy {
                key: row.key,
                title: row.title,
                bytes: row.bytes,
                shared_with: titles.clone(),
            }));
            only_copy.extend(unticked);
        }
        // Legacy slots contain independent videos. Never release the slot itself, or trust
        // a channel pointer without matching its byte boundaries against the signed tree.
        for key in blobs.slot_keys() {
            let Some(core) = blobs.open_core(&key) else {
                continue;
            };
            if core.length() == 0 {
                continue;
            }
            let gate = blobs.cleanup_gate(key).await;
            let complete =
                gate.is_some() && matches!(catalog.primary_scan().await, PrimaryScan::Complete);
            let mut rows = catalog.entries_of_blob(&key).await;
            // A previously cleared span may no longer have its Merkle leaves.
            rows.retain(|(_, b)| {
                let end = b.block_offset.saturating_add(b.block_length);
                end > core.length() || core.count_local(b.block_offset, end) > 0
            });
            if !rows.iter().all(|(row, b)| {
                let Some(end) = b.block_offset.checked_add(b.block_length) else {
                    return false;
                };
                if end > core.length() || row.bytes != b.byte_length {
                    return false;
                }
                let Ok((offset, _)) = core.core().byte_range(b.block_offset) else {
                    return false;
                };
                let Ok((last, len)) = core.core().byte_range(end - 1) else {
                    return false;
                };
                offset == b.byte_offset && last + len - offset == b.byte_length
            }) {
                unconfirmed.extend(rows.into_iter().map(|(row, _)| row));
                continue;
            }
            rows.sort_unstable_by_key(|(_, b)| b.block_offset);
            let mut ranges = rows.into_iter().peekable();
            while let Some((row, b)) = ranges.next() {
                let start = b.block_offset;
                let mut end = start + b.block_length;
                let mut byte_end = b.byte_offset + b.byte_length;
                let mut group = vec![row];
                let mut spans = vec![[start, end]];
                while let Some((row, next)) = ranges.next_if(|(_, next)| next.block_offset < end) {
                    spans.push([next.block_offset, next.block_offset + next.block_length]);
                    end = end.max(next.block_offset + next.block_length);
                    byte_end = byte_end.max(next.byte_offset + next.byte_length);
                    group.push(row);
                }
                let (picked, kept): (Vec<_>, Vec<_>) =
                    group.into_iter().partition(|row| ticked.contains(&row.key));
                if !kept.is_empty() {
                    shared.extend(picked.into_iter().map(|row| SharedCopy {
                        key: row.key,
                        title: row.title,
                        bytes: row.bytes,
                        shared_with: kept.iter().map(|other| other.title.clone()).collect(),
                    }));
                    only_copy.extend(kept);
                    continue;
                }
                if !complete
                    || blobs.announce_queued(&key)
                    || blobs.is_held(&key)
                    || self.inner.closing.load(Ordering::Acquire)
                {
                    unconfirmed.extend(picked);
                    continue;
                }
                let bytes = if core.count_local(start, end) == end - start {
                    byte_end - b.byte_offset
                } else {
                    let mut bytes = 0;
                    for block in (start..end).filter(|i| core.has(*i)) {
                        bytes += core
                            .core()
                            .byte_range(block)
                            .map_err(|error| CodedError::new(error.to_string()))?
                            .1;
                    }
                    bytes
                };
                blobs
                    .release_slot_locked(&core, start, end, &spans)
                    .await
                    .map_err(|error| CodedError::new(error.to_string()))?;
                released += bytes;
            }
        }
        let cleared = Node::clear_cache(self, None, None)
            .await
            .map_err(|error| CodedError::new(error.to_string()))?;
        Ok(SavedMediaRemoved {
            only_copy,
            shared,
            unconfirmed,
            cleared_bytes: cleared.cleared_bytes + released,
            reclaimed_bytes: cleared.reclaimed_bytes,
        })
    }

    async fn storage_breakdown(&self, opts: StorageBreakdownOptions) -> Value {
        let blobs = self.blobs();
        let known_system_discs = collect_known_system_discs(&self.inner).await;
        let active_catalog_blobs = self
            .inner
            .catalog
            .get()
            .map_or_else(HashSet::new, |c| c.active_catalog_blobs());
        let replication = Arc::clone(&self.inner.replication);
        let ctx = super::storage_breakdown::BreakdownContext {
            storage_dir: self.inner.storage.path(),
            store: self.inner.storage.store().store(),
            closing: self.inner.closing.load(Ordering::Acquire),
            owned_blobs: blobs.owned_blobs(),
            slot_bytes: blobs.slot_bytes(),
            slot_cache_bytes: blobs.slot_cache_bytes().await,
            pinned_blobs: blobs.pinned_blob_keys(),
            kept_blobs: blobs.kept_keys(),
            open_blob_bytes: blobs.open_blob_bytes(),
            cached_blobs: blobs.cached_blobs(),
            last_used: blobs.last_used_keys(),
            known_system_discs,
            active_catalog_blobs,
            scopes_for_discovery: Box::new(move |disc| replication.scopes_for_discovery(disc)),
            orphan_adoption: blobs.orphan_scan_stats(),
        };
        super::storage_breakdown::inspect_storage_breakdown(&ctx, &opts)
    }

    async fn reclaim_legacy_storage(
        &self,
        legacy_dirs: Vec<String>,
        protect_dirs: Vec<String>,
        import_follows: Option<super::migrate::FollowsImporter>,
    ) -> Result<ReclaimLegacyStorageResult, String> {
        super::migrate::reclaim_legacy_storage(
            Arc::clone(&self.inner),
            legacy_dirs,
            protect_dirs,
            import_follows,
        )
        .await
    }

    async fn has_blob_blocks(&self, blobs_hex: &str, block_offset: u64, block_length: u64) -> bool {
        if block_length == 0 {
            return false;
        }
        let Some(end) = block_offset.checked_add(block_length) else {
            return false;
        };
        let Some(key) = parse_hex32(blobs_hex) else {
            return false;
        };
        let disc = hypercore::crypto::discovery_key(&key);
        let store = self.inner.storage.store().store();
        let Ok(Some(handle)) = store.resume_core(&disc) else {
            return false;
        };
        let Ok(Some(head)) = handle.get_head() else {
            return false;
        };
        if head.length < end {
            return false;
        }
        let Ok(pages) = handle.bitfield_pages() else {
            return false;
        };
        let mut page_map = std::collections::HashMap::with_capacity(pages.len());
        for (idx, bytes) in pages {
            page_map.insert(idx, bytes);
        }
        let bits_per_page = hypercore::bitfield::BITS_PER_PAGE;
        for index in block_offset..end {
            let page_idx = index / bits_per_page;
            let bit_in_page = (index % bits_per_page) as usize;
            let byte_idx = bit_in_page / 8;
            let bit_mask = 1u8 << (bit_in_page % 8);
            let present = page_map
                .get(&page_idx)
                .and_then(|page| page.get(byte_idx))
                .is_some_and(|byte| (byte & bit_mask) != 0);
            if !present {
                return false;
            }
        }
        true
    }

    async fn set_cache_max_bytes(&self, bytes: f64) -> u64 {
        self.blobs().set_cache_max_bytes(bytes)
    }

    async fn enforce_cache_ceiling(
        &self,
        keep_hex: Option<&str>,
    ) -> Result<CacheCeiling, Self::Error> {
        let keep = keep_hex.and_then(parse_hex32);
        Ok(self.blobs().enforce_cache_ceiling(keep).await)
    }

    async fn gc_storage(&self, full: bool, streaming: bool) -> Result<StorageGc, Self::Error> {
        Ok(self.blobs().gc_storage(full, streaming).await)
    }

    async fn status(&self) -> Status {
        self.status_value().await
    }

    async fn stream_url(&self, entry: &Announce) -> String {
        self.blobs().stream_url(entry)
    }

    async fn http_viewing(&self) -> bool {
        self.viewing_now()
    }

    async fn mark_bulk_peer(&self, key: &str, on: bool) {
        self.blobs().mark_bulk_peer(key, on);
    }

    async fn is_source_peer(&self, key: &str) -> bool {
        self.blobs().is_source_peer(key)
    }

    async fn set_lan(&self, lan: Option<Self::Lan>) -> Result<(), Self::Error> {
        self.net().set_lan(lan).await?;
        Ok(())
    }

    async fn lan_stats(&self) -> Option<Value> {
        self.net().lan_stats()
    }

    fn meta(&self) -> Option<Arc<MetaStore>> {
        Some(Arc::clone(self.meta()))
    }

    async fn flush_dht_cache(&self) {
        self.net().flush_dht_cache().await;
    }

    async fn suspend_blob_server(&self) {
        if let Some(blobs) = self.inner.blobs.get() {
            blobs.suspend_server().await;
        }
    }

    async fn resume_blob_server(&self) {
        if let Some(blobs) = self.inner.blobs.get() {
            blobs.resume_server().await;
        }
    }

    fn begin_close(&self) {
        self.inner.closing.store(true, Ordering::Release);
    }

    async fn close(&self) -> Result<(), Self::Error> {
        CoreNode::close(self).await
    }
}

fn parse_relay_through_list(value: Option<&Value>) -> Vec<[u8; 32]> {
    let mut out = Vec::new();
    match value {
        Some(Value::Array(keys)) => {
            for key in keys {
                if let Some(parsed) = key.as_str().and_then(parse_hex32)
                    && !out.contains(&parsed)
                {
                    out.push(parsed);
                }
            }
        }
        Some(Value::String(key)) => {
            if let Some(parsed) = parse_hex32(key) {
                out.push(parsed);
            }
        }
        _ => {}
    }
    out
}

fn api_meta(meta: super::api::PutMeta) -> BlobPutMeta {
    meta
}

// Announces and Remove all saved media follow one rule, the same in the app's JS engine
// (`src/node/blobs.js` there, above `withAnnounceGate`):
// 1. Remove waits at most `REMOVE_GATE_WAIT` for a file's gate. A file whose gate stays busy is
//    kept, and its ticked entries come back in `unconfirmed`.
// 2. Admission never holds the gate. The pending count protects the file until the write lands
//    or fails.
// 3. An announce that queued for a file's gate and finds that this device freed the file
//    meanwhile is refused with "Blob core was freed on this device before announcement".
// 4. An announce made after the free is accepted: the entry plays from the peers that hold the
//    file.

/// How long Remove all saved media waits for a file's gate (rule 1).
pub(super) const REMOVE_GATE_WAIT: Duration = Duration::from_secs(5);

/// What Remove all saved media read of the entries that play from one file, under its gate.
/// Each holds the entries the catalog lists for the file.
#[derive(Debug)]
enum RefScan {
    /// A complete scan, current when the file is decided, with no announce of the file waiting
    /// for its gate: the entries are every entry that plays from it.
    Complete(Vec<SavedCopy>),
    /// The scan timed out: the entries are from the last complete scan and may miss newer ones.
    TimedOut(Vec<SavedCopy>),
    /// The scan read a view that was not caught up or moved, an announce of the file is not in
    /// the channel yet, or the file's gate stayed busy.
    Partial(Vec<SavedCopy>),
}

/// Whether Remove all saved media frees a file this channel published: only on a complete scan
/// that finds entries playing from it, every one of them ticked.
fn remove_frees(refs: &RefScan, ticked: &HashSet<String>) -> bool {
    match refs {
        RefScan::Complete(rows) => {
            !rows.is_empty() && rows.iter().all(|row| ticked.contains(&row.key))
        }
        RefScan::TimedOut(_) | RefScan::Partial(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Offline node options on `dir`, merged with `extra`.
    fn offline(dir: &std::path::Path, extra: Value) -> Value {
        let mut options = json!({ "storage": dir, "bootstrap": ["127.0.0.1:9"], "worklet": true });
        if let (Value::Object(options), Value::Object(extra)) = (&mut options, extra) {
            options.extend(extra);
        }
        options
    }

    fn announce_op(id: &str) -> Value {
        json!({
            "type": "announce", "id": id, "title": id, "size": 1,
            "sha256": "33".repeat(32), "blobs": "22".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
        })
    }

    /// `watch(positionMs)` in app `test/new-channel-after-first-launch.test.js`.
    fn watch(position_ms: u64) -> Value {
        json!({
            "key": "imdb:tt0894001",
            "id": "imdb:tt0894001",
            "positionMs": position_ms,
            "durationMs": 600_000,
            "updatedAt": 1_700_000_000_000u64 + position_ms,
        })
    }

    /// App #894 (`test/new-channel-after-first-launch.test.js`): "Create channel" after a first
    /// launch opens the phrase's channel as its genesis writer, founds the account too, records
    /// `founded` with the first launch's channel in `formerFounded`, and the next start still
    /// writes to both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_channel_created_after_the_first_launch_is_founded_with_its_account() {
        use std::time::Duration;
        const PHRASE: &str =
            "legal winner thank year wave sausage worth useful legal winner thank yellow";
        const WATCH_KEY: &str = "watch:imdb:tt0894001";
        let channel_key = crate::mnemonic::derive_identity(PHRASE)
            .expect("derive")
            .channel_key
            .clone();
        let dir = tempfile::tempdir().expect("tempdir");

        let first = create_node(offline(dir.path(), json!({})))
            .await
            .expect("first node");
        let first_channel = first.status().await.channel;
        assert_ne!(first_channel, channel_key);
        first.close().await.expect("close");

        let created = create_node(offline(
            dir.path(),
            json!({ "tracker": channel_key, "mnemonic": PHRASE, "found": true }),
        ))
        .await
        .expect("created node");
        assert_eq!(
            created.status().await.writer,
            channel_key,
            "Create opens the channel as its genesis writer"
        );
        tokio::time::timeout(
            Duration::from_secs(10),
            created.claim_with_mnemonic(PHRASE, "Phone"),
        )
        .await
        .expect("the device claim took over 10 s")
        .expect("the device claim");
        tokio::time::timeout(
            Duration::from_secs(10),
            created.account_put(WATCH_KEY, watch(1_000)),
        )
        .await
        .expect("the account write took over 10 s")
        .expect("this device founded the account, so it indexes its own write");
        created.close().await.expect("close");

        let saved: Value = serde_json::from_slice(
            &std::fs::read(dir.path().join("identity.json")).expect("identity.json"),
        )
        .expect("identity json");
        assert_eq!(saved["founded"], channel_key.as_str());
        assert_eq!(saved["formerFounded"], json!([first_channel]));

        let next = create_node(offline(dir.path(), json!({ "tracker": channel_key })))
            .await
            .expect("next node");
        assert_eq!(
            next.status().await.writer,
            channel_key,
            "the next start opens it as its genesis writer again"
        );
        tokio::time::timeout(
            Duration::from_secs(10),
            next.account_put(WATCH_KEY, watch(2_000)),
        )
        .await
        .expect("the next account write took over 10 s")
        .expect("the next account write");
        tokio::time::timeout(
            Duration::from_secs(10),
            next.append(announce_op("yt:newchannel1:s01e01")),
        )
        .await
        .expect("the next write took over 10 s")
        .expect("the next write");
        next.close().await.expect("close");
    }

    /// `unclaimableFollower` in app `test/channel-unclaimable-append.test.js`: another identity
    /// follows that channel as its own. The first directory keeps the owner's store.
    async fn unclaimable_follower() -> (Arc<CoreNode>, [tempfile::TempDir; 2]) {
        let owner_dir = tempfile::tempdir().expect("tempdir");
        let owner = create_node(offline(owner_dir.path(), json!({})))
            .await
            .expect("owner node");
        let channel_key = owner.status().await.channel;
        owner.close().await.expect("close");
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(dir.path(), json!({ "tracker": channel_key })))
            .await
            .expect("follower node");
        assert!(!node.status().await.writable);
        (node, [owner_dir, dir])
    }

    /// App #871: only the acquirer's admission wait is bounded; a plain write from a device that
    /// can neither write nor claim keeps waiting for a grant instead of ending silently.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unclaimable_plain_write_keeps_waiting_for_a_grant() {
        use std::time::Duration;
        let (node, _dirs) = unclaimable_follower().await;
        let waiting = tokio::time::timeout(
            Duration::from_secs(8),
            node.append(announce_op("yt:unclaimable01:s01e01")),
        )
        .await;
        assert!(
            waiting.is_err(),
            "an unadmitted write must keep waiting, it ended as {waiting:?}"
        );
        node.close().await.expect("close");
    }

    /// App #892 (`test/channel-unclaimable-append.test.js`): a bounded write to a channel the
    /// device can neither write nor claim fails as CHANNEL_NOT_WRITABLE once no grant arrives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unclaimable_bounded_write_ends_as_not_writable() {
        use std::time::Duration;
        let (node, _dirs) = unclaimable_follower().await;
        let bounded = tokio::time::timeout(
            Duration::from_secs(3),
            node.append_within(
                announce_op("yt:unclaimable02:s01e01"),
                Duration::from_millis(500),
            ),
        )
        .await
        .expect("the bounded write ends");
        let not_writable = match bounded {
            Err(crate::node::admission::AppendError::NotWritable(not_writable)) => Ok(not_writable),
            other => Err(other),
        }
        .expect("the bounded write ends as NotWritable");
        assert_eq!(
            not_writable.code(),
            crate::node::admission::CHANNEL_NOT_WRITABLE
        );
        node.close().await.expect("close");
    }

    /// `rotateEpoch` in `src/index.js` takes no lock across its append: while the epoch write of a
    /// device with no grant waits for one (app #871), the vault still answers, and the close ends
    /// the write.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_vault_answers_while_an_epoch_rotation_waits_for_a_grant() {
        use std::time::Duration;
        let owner_dir = tempfile::tempdir().expect("tempdir");
        let owner = create_node(offline(owner_dir.path(), json!({})))
            .await
            .expect("owner node");
        let channel_key = owner.status().await.channel;
        owner.close().await.expect("close");
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(
            dir.path(),
            json!({ "tracker": channel_key, "masterSeed": "44".repeat(32) }),
        ))
        .await
        .expect("follower node");
        assert!(!node.status().await.writable);
        let rotating = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.rotate_epoch().await.map(|_| ()) }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !rotating.is_finished(),
            "the epoch write must wait for a grant"
        );
        tokio::time::timeout(Duration::from_secs(5), node.vault_status())
            .await
            .expect("vaultStatus waited behind the epoch rotation");
        node.close().await.expect("close");
        let ended = tokio::time::timeout(Duration::from_secs(5), rotating)
            .await
            .expect("the close ends the epoch write")
            .expect("the rotation task");
        assert!(ended.is_err(), "the epoch write cannot land: {ended:?}");
    }

    /// App #832 (`test/account-shutdown.test.js`): once close starts, a late vault unlock and an
    /// account write end with "Node closing" and change nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closing_node_refuses_late_unlocks_and_account_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(
            dir.path(),
            json!({ "masterSeed": "33".repeat(32) }),
        ))
        .await
        .expect("node");
        node.setup_vault(json!({ "passphrase": "vault-pass", "iterations": 10_000 }))
            .await
            .expect("vault setup");
        node.lock_vault().await;
        node.close().await.expect("close");
        let unlocked = node
            .unlock_vault(json!({ "passphrase": "vault-pass" }))
            .await
            .map(|_| ());
        assert_eq!(unlocked, Err("Node closing".to_owned()));
        let put = node
            .account_put("watch:imdb:tt0832001", watch(20_000))
            .await
            .map(|_| ());
        assert_eq!(put, Err("Node closing".to_owned()));
        assert!(node.vault_status().await.locked, "the vault stays locked");
    }

    #[tokio::test]
    async fn primary_catalog_cache_tracks_applied_heads() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
        }))
        .await
        .unwrap();
        let announce = |title: &str| {
            json!({
                "type": "announce", "id": "imdb:tt0000001", "title": title, "size": 1,
                "sha256": "33".repeat(32), "blobs": "22".repeat(32),
                "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
            })
        };
        node.append(announce("Original")).await.unwrap();
        let options = SearchOptions::default();
        let first = node.search(None, options.clone()).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].title, "Original");
        assert_eq!(
            node.search(Some("imdb:tt0000001"), options.clone())
                .await
                .unwrap(),
            first
        );
        node.append(announce("Changed")).await.unwrap();
        let changed = node
            .search(Some("imdb:tt0000001"), options.clone())
            .await
            .unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].title, "Changed");
        node.remove(&changed[0].key).await.unwrap();
        assert!(node.search(None, options).await.unwrap().is_empty());
        node.close().await.unwrap();
    }

    /// `suspend()`/`resume()` in `src/index.js`: while the store is suspended a write waits, a
    /// resume from a plain thread lets it finish, and `close()` while suspended resumes the store
    /// first, so nothing hangs and nothing written is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspended_node_waits_for_resume_and_closes() {
        use crate::node::api::Swarm as _;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let options =
            || json!({ "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true });
        let announce = |id: &str| {
            json!({
                "type": "announce", "id": id, "title": id, "size": 1,
                "sha256": "33".repeat(32), "blobs": "22".repeat(32),
                "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
            })
        };
        let titles = |entries: Vec<Entry>| {
            let mut titles: Vec<String> = entries.into_iter().map(|entry| entry.title).collect();
            titles.sort();
            titles
        };
        let node = create_node(options()).await.unwrap();
        node.append(announce("imdb:tt0000001")).await.unwrap();
        let store = node.store_suspension();
        node.swarm().suspend().await.unwrap();
        store.suspend().unwrap();

        let (done, appended) = std::sync::mpsc::channel();
        let writer = node.clone();
        let op = announce("imdb:tt0000002");
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let _ = done.send(
                runtime
                    .block_on(writer.append(op))
                    .map_err(|e| e.to_string()),
            );
        });
        assert!(
            appended.recv_timeout(Duration::from_millis(300)).is_err(),
            "a write waits while the store is suspended"
        );
        let resumer = store.clone();
        std::thread::spawn(move || resumer.resume())
            .join()
            .unwrap()
            .unwrap();
        appended
            .recv_timeout(Duration::from_secs(10))
            .expect("the write finishes after the resume")
            .unwrap();
        node.swarm().resume().await.unwrap();

        node.swarm().suspend().await.unwrap();
        store.suspend().unwrap();
        let (done, closed) = std::sync::mpsc::channel();
        let closer = node.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let _ = done.send(runtime.block_on(closer.close()).map_err(|e| e.to_string()));
        });
        closed
            .recv_timeout(Duration::from_secs(10))
            .expect("close resumes a suspended store")
            .unwrap();
        let node = create_node(options()).await.unwrap();
        assert_eq!(
            titles(node.search(None, SearchOptions::default()).await.unwrap()),
            ["imdb:tt0000001", "imdb:tt0000002"]
        );
        node.close().await.unwrap();
    }

    /// `close()` of a node whose suspended store cannot reopen closes the store instead: a write
    /// waiting on it fails, and the close returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_store_cannot_reopen_still_closes() {
        use crate::node::api::Swarm as _;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let node = create_node(
            json!({ "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true }),
        )
        .await
        .unwrap();
        let store = node.store_suspension();
        node.swarm().suspend().await.unwrap();
        store.suspend().unwrap();
        // RocksDB cannot reopen a database whose folder became a file.
        let db = dir.path().join("corestore").join("db");
        std::fs::rename(&db, dir.path().join("db-aside")).unwrap();
        std::fs::write(&db, b"not a database").unwrap();
        assert!(store.resume().is_err());

        let runtime = tokio::runtime::Handle::current();
        let (done, appended) = std::sync::mpsc::channel();
        let writer = node.clone();
        let op = json!({
            "type": "announce", "id": "imdb:tt0000001", "title": "imdb:tt0000001", "size": 1,
            "sha256": "33".repeat(32), "blobs": "22".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
        });
        let writing = runtime.clone();
        std::thread::spawn(move || {
            let _ = done.send(writing.block_on(writer.append(op)).is_ok());
        });
        assert!(
            appended.recv_timeout(Duration::from_millis(300)).is_err(),
            "a write waits while the store is suspended"
        );
        let (done, closed) = std::sync::mpsc::channel();
        let closer = node.clone();
        std::thread::spawn(move || {
            let _ = done.send(runtime.block_on(closer.close()).map_err(|e| e.to_string()));
        });
        closed
            .recv_timeout(Duration::from_secs(10))
            .expect("close returns")
            .unwrap();
        assert!(
            !appended
                .recv_timeout(Duration::from_secs(10))
                .expect("the waiting write wakes"),
            "the waiting write fails on the closed store"
        );
    }

    #[tokio::test]
    async fn awake_source_does_not_resurrect_deleted_snapshot_entries() {
        let dir = tempfile::tempdir().unwrap();
        let source = "11".repeat(32);
        let blobs = "22".repeat(32);
        let announce = json!({
            "type": "announce", "id": "deleted", "title": "Deleted fixture",
            "size": 1, "sha256": "33".repeat(32), "blobs": blobs,
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
        });
        std::fs::write(
            dir.path().join("catalog-cache.json"),
            serde_json::to_vec(&json!({
                "version": 1,
                "channels": {
                    (source.clone()): {
                        "entries": [
                            [format!("deleted/{source}/{blobs}:1"), announce],
                            [format!("deleted/{source}/{blobs}:0"), announce]
                        ],
                        "discovered": []
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let node = create_node(json!({
            "storage": dir.path(),
            "sources": [source],
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true
        }))
        .await
        .unwrap();
        let record = node.sources().get(&source).unwrap();
        assert!(record.active());
        assert_eq!(record.entries().len(), 2, "keep the hibernation snapshot");
        // PR #634: an awake source at genesis (head length 0) preserves its cached snapshot
        // until real view blocks apply so rebooting offline never blanks the catalog.
        let genesis = node
            .search(None, SearchOptions::default())
            .await
            .expect("genesis search");
        assert_eq!(genesis.len(), 1);
        assert!(genesis[0].key.ends_with(":0"), "JS deduplication ranking");
        assert_eq!(
            node.search(Some("deleted"), SearchOptions::default())
                .await
                .expect("genesis id search")
                .len(),
            1
        );

        node.sources().hibernate(&record).await;
        let entries = node.search(None, SearchOptions::default()).await.unwrap();
        assert_eq!(
            entries.len(),
            1,
            "sleeping sources still serve their snapshot"
        );
        assert!(entries[0].key.ends_with(":0"), "JS deduplication ranking");
        node.close().await.unwrap();
    }

    /// `seedableCores` seeds a landed core by the session's own byte length and skips one whose open has
    /// not answered; only the owner's system and view cores estimate their bytes from the block count.
    #[tokio::test]
    async fn a_landed_core_is_seeded_by_its_own_byte_length() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": false
        }))
        .await
        .expect("relay node");
        // A landed core with content: written under a name, so the same store reopens it writable.
        let store = node.storage().store().clone();
        let landed = store
            .get(corestore::GetOptions::name("landed-fixture"))
            .await
            .unwrap();
        landed.core().append(&[vec![5u8; 1000]]).await.unwrap();
        let key = *landed.key();
        landed.close();
        for index in 0..20 {
            node.append(json!({
                "type": "announce", "id": format!("imdb:tt000000{index}"), "title": "Flush fixture",
                "size": 1, "sha256": "33".repeat(32), "blobs": "22".repeat(32),
                "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1 }
            }))
            .await
            .unwrap();
        }
        assert!(
            node.channel().flushes() >= 16,
            "the seedable list pins landings past 16 flushes"
        );
        let primary = node.channel().primary_key();
        node.channel().landings().mirror_landing(
            autobee::updates::Changes {
                system: Some(autobee::updates::Change {
                    flushes: 20,
                    from: None,
                    to: Some(autobee::types::Head {
                        key: Some(key),
                        length: 1,
                    }),
                    incremental: false,
                }),
                view: None,
            },
            &primary,
        );
        for _ in 0..200 {
            if !node.channel().landings().open_cores().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let seedable = node.seedable_cores_value(false).await;
        let entry = seedable
            .iter()
            .find(|core| core.key == hex(&key))
            .expect("the landing is seeded");
        assert_eq!(entry.kind, "channel");
        assert_eq!(entry.length, 1);
        assert_eq!(
            entry.byte_length, 1000,
            "the session's byte length, not the block-count estimate"
        );
        node.close().await.unwrap();
    }

    /// `rotateAnnouncement` walks the videos this node published; a complete legacy slot is announced
    /// once at boot (`primeContent`) and never rotated back in.
    #[tokio::test]
    async fn the_rotation_never_announces_a_legacy_slot() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
        }))
        .await
        .unwrap();
        // A legacy slot that holds a local block, put there after boot: the only rotation candidate.
        let blobs = node.blobs();
        let slot = blobs.blobs_key();
        let session = blobs.blob_core(&slot).await.expect("the slot's session");
        session.core().append(&[vec![7u8; 4096]]).await.unwrap();
        blobs.sync_block_counter(&session).await;
        assert!(blobs.local_blocks(&slot) > 0);
        assert!(
            !node.net().content_topics().contains(&slot),
            "the slot was empty when the boot pass announced"
        );

        node.net().rotate_announcement();
        assert!(
            !node.net().content_topics().contains(&slot),
            "the rotation announces published videos, not legacy slots"
        );
        node.close().await.unwrap();
    }

    #[tokio::test]
    async fn local_announce_overlay_persists_across_reopen_and_clears_on_remove() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
        }))
        .await
        .expect("create node");
        let announce = json!({
            "type": "announce",
            "id": "album:0123456789abcdef0123:s01e01",
            "title": "System of a Down · Toxicity",
            "size": 1024,
            "sha256": "aa".repeat(32),
            "blobs": "bb".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1024 },
            "music": { "title": "Prison Song", "artist": "System of a Down" }
        });
        node.append(announce).await.expect("append announce");
        let found = node
            .search(None, SearchOptions::default())
            .await
            .expect("search initial");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "album:0123456789abcdef0123:s01e01");
        let key = found[0].key.clone();
        assert!(dir.path().join("local-announces.json").exists());
        node.close().await.expect("close initial");

        let reopened = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
        }))
        .await
        .expect("reopen node");
        let after_reopen = reopened
            .search(None, SearchOptions::default())
            .await
            .expect("search after reopen");
        assert_eq!(after_reopen.len(), 1);
        reopened.remove(&key).await.expect("remove announce");
        let after_remove = reopened
            .search(None, SearchOptions::default())
            .await
            .expect("search after remove");
        assert!(after_remove.is_empty());
        reopened.close().await.expect("close reopened");
    }

    #[test]
    fn relay_through_list_parses_all_valid_unique_keys() {
        let k1 = "11".repeat(32);
        let k2 = "22".repeat(32);
        let parsed =
            parse_relay_through_list(Some(&json!([k1, "not-hex", k2, k1.to_uppercase(), 123])));
        assert_eq!(parsed, vec![[0x11u8; 32], [0x22u8; 32]]);
        assert_eq!(
            parse_relay_through_list(Some(&json!(k2))),
            vec![[0x22u8; 32]]
        );
        assert!(parse_relay_through_list(None).is_empty());
    }

    #[tokio::test]
    async fn remove_serializes_startup_hydration_through_the_last_block() {
        let dir = tempfile::tempdir().unwrap();
        let opts = || offline(dir.path(), json!({"streamServer":false}));
        let node = create_node(opts()).await.unwrap();
        let film = node
            .publish(
                removal_meta("imdb:tt7700041", "Film", 65_536),
                NodeSource::bytes(vec![9; 65_536]),
            )
            .await
            .unwrap();
        let key = parse_hex32(&film.announce.blobs).unwrap();
        let blobs = node.blobs();
        let gate = blobs.blob_gate(key).await;
        blobs.pause_after_ownership_drop(&key);
        let core = blobs.blob_core(&key).await.unwrap();
        assert_eq!(core.count_local(0, core.length()), core.length());
        let hydrate = blobs.hydrate_owned();
        tokio::pin!(hydrate);
        let early = tokio::time::timeout(Duration::from_millis(500), &mut hydrate).await;
        assert!(
            !blobs.is_owned_blob(&key),
            "startup must not reclaim a released file before its blocks are cleared"
        );
        blobs.free_blocks(&core, 0, core.length()).await.unwrap();
        drop(gate);
        if early.is_err() {
            hydrate.await.unwrap();
        }
        assert!(!blobs.is_owned_blob(&key));
        drop(core);
        node.close().await.unwrap();
        let reopened = create_node(opts()).await.unwrap();
        reopened.blobs().hydrate_owned().await.unwrap();
        assert!(!reopened.blobs().is_owned_blob(&key));
        assert!(
            !reopened
                .seedable_cores_value(false)
                .await
                .iter()
                .any(|row| row.key == film.announce.blobs)
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn remove_busy_watch_does_not_join_sources_or_grant_scopes() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(offline(dir.path(), json!({"streamServer":false})))
            .await
            .unwrap();
        let film = node
            .publish(
                removal_meta("imdb:tt7700041", "Film", 65_536),
                NodeSource::bytes(vec![7; 65_536]),
            )
            .await
            .unwrap();
        let key = parse_hex32(&film.announce.blobs).unwrap();
        let disc = node.blobs().blob_disc(&key);
        let existing = [0x99; 32];
        let fresh = [0x88; 32];
        let link =
            |source: &[u8; 32]| format!("{}&source={}&kind=channel", film.magnet_url, hex(source));
        let existing_link = link(&existing);
        let new_link = link(&fresh);
        node.open_uri(&existing_link, false).await.unwrap();
        let scopes = || {
            let mut list = node.inner.replication.scopes_for_discovery(&disc);
            list.sort();
            list
        };
        let before = scopes();
        assert!(before.contains(&format!("channel:{}", hex(&existing))));
        let gate = node.blobs().blob_gate(key).await;
        let (a, b) = tokio::join!(
            node.open_uri(&new_link, false),
            node.open_uri(&existing_link, false)
        );
        assert!(a.is_err() && b.is_err());
        assert_eq!(
            scopes(),
            before,
            "timeout grants no new channel scope and preserves shared scopes"
        );
        assert!(
            !node.net().leave_ephemeral_source(fresh).await,
            "a timeout cannot join another swarm"
        );
        assert!(
            node.net().leave_ephemeral_source(existing).await,
            "the earlier watch retains its source"
        );
        drop(gate);
        node.close().await.unwrap();
    }

    #[tokio::test]
    async fn remove_legacy_slot_respects_ranges_and_shared_references() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(offline(dir.path(), json!({"streamServer":false})))
            .await
            .unwrap();
        let blobs = node.blobs();
        let slot = blobs.blobs_key();
        let session = blobs.blob_core(&slot).await.unwrap();
        let a = vec![0x31; 3 * 65536];
        let b = vec![0x72; 2 * 524288];
        let first = hyperblobs::Blobs::new(session.core().clone(), 65536)
            .put(&a)
            .await
            .unwrap();
        let second = hyperblobs::Blobs::new(session.core().clone(), 524288)
            .put(&b)
            .await
            .unwrap();
        blobs.sync_block_counter(&session).await;
        let op = |id: &str, title: &str, start: u64, len: u64, offset: u64, size: u64| {
            json!({
                "type":"announce","id":id,"title":title,"size":size,"sha256":"33".repeat(32),"blobs":hex(&slot),
                "blob":{"blockOffset":start,"blockLength":len,"byteOffset":offset,"byteLength":size}
            })
        };
        let film = node
            .publish_channel(
                op(
                    "imdb:tt0088763",
                    "Film",
                    first.block_offset,
                    first.block_length,
                    first.byte_offset,
                    first.byte_length,
                ),
                None,
            )
            .await
            .unwrap();
        let alias = node
            .publish_channel(op("imdb:tt0088764", "Cut", 1, 2, 65536, 2 * 65536), None)
            .await
            .unwrap();
        let other = node
            .publish_channel(
                op(
                    "imdb:tt0133093",
                    "Other",
                    second.block_offset,
                    second.block_length,
                    second.byte_offset,
                    second.byte_length,
                ),
                None,
            )
            .await
            .unwrap();
        let kept = node
            .remove_saved_media(vec![film.key.clone()])
            .await
            .unwrap();
        assert!(
            kept.shared
                .iter()
                .any(|row| row.key == film.key && row.shared_with == ["Cut"]),
            "overlapping unticked cut is reported"
        );
        assert_eq!(session.count_local(0, session.length()), 5);
        // Keep only Cut on a peer so a new pin cannot accidentally restore the whole film.
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Corestore::open(peer_dir.path()).unwrap();
        let copy = peer.get(corestore::GetOptions::key(slot)).await.unwrap();
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(256);
        let info = |is_initiator| protomux::StreamInfo {
            is_initiator,
            handshake_hash: Some([9; 64]),
            remote_public_key: None,
        };
        let left = protomux::Mux::new(ar, aw, info(true));
        let right = protomux::Mux::new(br, bw, info(false));
        node.store().replicate(&left);
        peer.replicate(&right);
        copy.update(Some(Duration::from_secs(5))).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), copy.download(1, Some(3), true))
            .await
            .unwrap()
            .unwrap();
        let selected = vec![film.key, alias.key.clone()];
        let one = node.remove_saved_media(selected.clone()).await.unwrap();
        assert_eq!(one.cleared_bytes, a.len() as u64);
        assert_eq!(session.count_local(0, 3), 0);
        let mut played = Vec::new();
        for n in 3..5 {
            played.extend_from_slice(&session.core().get_local(n).unwrap().unwrap());
        }
        assert_eq!(played, b, "unticked film plays offline");
        node.pin(&alias.key, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), async {
            while session.count_local(1, 3) != 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("pin restores just Cut");
        left.destroy();
        right.destroy();
        peer.close().await;
        assert_eq!(session.count_local(0, 1), 0);
        node.remove_saved_media(vec![]).await.unwrap();
        assert_eq!(
            session.count_local(1, 3),
            2,
            "Remove without selections protects the fully restored Cut"
        );
        for i in 1..3 {
            assert_eq!(
                session.core().get_local(i).unwrap().unwrap().as_ref(),
                &a[i as usize * 65536..(i as usize + 1) * 65536]
            );
        }
        let all = node
            .remove_saved_media(selected.into_iter().chain([other.key]).collect())
            .await
            .unwrap();
        assert_eq!(all.cleared_bytes, (b.len() + 2 * 65536) as u64);
        assert_eq!(session.count_local(0, session.length()), 0);
        assert!(!node.net().content_topics().contains(&slot));
        node.close().await.unwrap();
    }

    fn removal_entry(key: &str) -> SavedCopy {
        SavedCopy {
            key: key.to_owned(),
            title: key.to_owned(),
            bytes: 1,
        }
    }

    /// App `test/remove-saved-media.test.js` ("Remove all saved media, scan not confirmed"):
    /// Remove all saved media frees a file only on a complete scan of what plays from it. A scan
    /// that timed out or read a view that was not caught up keeps the file, even when the entries
    /// the catalog still lists for it are all ticked: a newer entry may play from it.
    #[test]
    fn remove_frees_a_file_only_on_a_complete_scan() {
        let ticked: HashSet<String> = ["film".to_owned()].into_iter().collect();
        let film = || vec![removal_entry("film")];
        let rows: [(&str, RefScan, bool); 5] = [
            (
                "complete, every entry ticked",
                RefScan::Complete(film()),
                true,
            ),
            (
                "complete, another entry unticked",
                RefScan::Complete(vec![removal_entry("film"), removal_entry("alias")]),
                false,
            ),
            ("complete, no entry", RefScan::Complete(Vec::new()), false),
            ("timed out", RefScan::TimedOut(film()), false),
            ("partial", RefScan::Partial(film()), false),
        ];
        let got: Vec<(&str, bool)> = rows
            .iter()
            .map(|(name, refs, _)| (*name, remove_frees(refs, &ticked)))
            .collect();
        let want: Vec<(&str, bool)> = rows
            .iter()
            .map(|(name, _, frees)| (*name, *frees))
            .collect();
        assert_eq!(got, want, "whether each scan frees the file");
    }

    /// App `test/remove-saved-media.test.js` ("Remove all saved media, scan not confirmed: another
    /// entry is announced during the scan"): an announce of the file made while the remove holds
    /// the file's gate waits for it, so the remove cannot see it in the channel. The file is kept
    /// and reported as not confirmed, and the other entry plays from this device afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_keeps_a_file_announced_again_while_it_decides() {
        use std::time::Duration;
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(dir.path(), json!({ "streamServer": false })))
            .await
            .expect("node");
        let film = node
            .publish(
                BlobPutMeta {
                    id: "imdb:tt7700031".to_owned(),
                    title: "Film".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: Some(Some(3 * 65_536)),
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(vec![7u8; 3 * 65_536]),
            )
            .await
            .expect("publish");
        let key = parse_hex32(&film.announce.blobs).expect("blobs key");
        let gate = node.blobs().blob_gate(key).await;
        let waiters = |n: usize| {
            let gate = tokio::sync::OwnedMutexGuard::mutex(&gate).clone();
            async move {
                while Arc::strong_count(&gate) < n + 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        let removal = tokio::spawn({
            let node = node.clone();
            let include = vec![film.key.clone()];
            async move { node.remove_saved_media(include).await }
        });
        tokio::time::timeout(Duration::from_secs(10), waiters(1))
            .await
            .expect("the remove waits for the file's gate");
        let mut alias = serde_json::to_value(&film.announce).expect("announce json");
        alias["id"] = json!("imdb:tt7700033");
        alias["title"] = json!("Alias");
        let alias = tokio::spawn({
            let node = node.clone();
            async move { node.publish_channel(alias, None).await }
        });
        tokio::time::timeout(Duration::from_secs(10), waiters(2))
            .await
            .expect("the announce waits behind the remove");
        drop(gate);
        let removed = tokio::time::timeout(Duration::from_secs(60), removal)
            .await
            .expect("the remove finishes")
            .expect("join")
            .expect("remove");
        let alias = tokio::time::timeout(Duration::from_secs(30), alias)
            .await
            .expect("the announce lands")
            .expect("join")
            .expect("alias");

        let core = node.blob_core(&film.announce.blobs).await.expect("core");
        let end = film.announce.blob.block_offset + film.announce.blob.block_length;
        assert_eq!(core.count_local(0, end), end, "the file is kept");
        let listed = node
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        assert!(
            listed.iter().any(|row| row.key == alias.key && row.local),
            "the other entry plays from this device"
        );
        assert_eq!(
            serde_json::to_value(&removed).expect("result json")["unconfirmed"],
            json!([{ "key": film.key, "title": "Film", "bytes": film.announce.size }]),
            "kept: could not confirm"
        );
        node.close().await.expect("close");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_concurrent_pin_retains_an_owned_film() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(offline(dir.path(), json!({"streamServer":false})))
            .await
            .unwrap();
        let data = vec![31; 65536];
        let film = node
            .publish(
                removal_meta("imdb:tt7700031", "Film", 65536),
                NodeSource::bytes(data.clone()),
            )
            .await
            .unwrap();
        let key = parse_hex32(&film.announce.blobs).unwrap();
        let gate = node.blobs().blob_gate(key).await;
        let mutex = tokio::sync::OwnedMutexGuard::mutex(&gate).clone();
        let removing = tokio::spawn({
            let node = node.clone();
            let include = vec![film.key.clone()];
            async move { node.remove_saved_media(include).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&mutex) < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let pin = tokio::spawn({
            let node = node.clone();
            let key = film.key.clone();
            async move { node.pin(&key, true).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !pin.is_finished() && Arc::strong_count(&mutex) < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(gate);
        removing.await.unwrap().unwrap();
        assert!(pin.await.unwrap().unwrap().pinned);
        let core = node.blob_core(&film.announce.blobs).await.unwrap();
        assert_eq!(
            core.count_local(0, 1),
            1,
            "the successful pin must not lose its only source"
        );
        assert_eq!(core.core().get_local(0).unwrap().unwrap().as_ref(), &data);
        node.close().await.unwrap();
    }

    fn removal_meta(id: &str, title: &str, size: u64) -> BlobPutMeta {
        BlobPutMeta {
            id: id.to_owned(),
            title: title.to_owned(),
            private_entry: None,
            epoch: None,
            store: None,
            expected_size: Some(Some(size)),
            extra: serde_json::Map::new(),
        }
    }

    /// Remove all saved media waits for a file's gate only so long: a file whose gate stays busy
    /// is kept and reported as not confirmed, and the remove finishes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_keeps_a_file_whose_gate_stays_busy() {
        use std::time::Duration;
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(dir.path(), json!({ "streamServer": false })))
            .await
            .expect("node");
        let film = node
            .publish(
                removal_meta("imdb:tt7700041", "Film", 3 * 65_536),
                NodeSource::bytes(vec![7u8; 3 * 65_536]),
            )
            .await
            .expect("publish");
        let key = parse_hex32(&film.announce.blobs).expect("blobs key");
        let busy = node.blobs().blob_gate(key).await;

        let (removed, watch) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(30),
                node.remove_saved_media(vec![film.key.clone()]),
            ),
            tokio::time::timeout(
                Duration::from_secs(8),
                node.open_uri(&film.magnet_url, false)
            )
        );
        assert!(
            matches!(watch, Ok(Err(error)) if error.to_string().contains("retry opening")),
            "a busy file returns a retryable watch error"
        );
        assert!(
            removed.is_ok(),
            "Remove all saved media finishes while a file's gate stays busy"
        );
        drop(busy);
        let removed = removed.expect("finished").expect("remove");
        let core = node.blob_core(&film.announce.blobs).await.expect("core");
        let end = film.announce.blob.block_offset + film.announce.blob.block_length;
        assert_eq!(core.count_local(0, end), end, "the file is kept");
        assert_eq!(
            serde_json::to_value(&removed).expect("result json")["unconfirmed"],
            json!([{ "key": film.key, "title": "Film", "bytes": film.announce.size }]),
            "kept: could not confirm"
        );
        node.close().await.expect("close");
    }

    /// One row per way an announce meets Remove all saved media (the rule above
    /// `REMOVE_GATE_WAIT`), as in the app's `test/remove-saved-media.test.js` table "Remove all
    /// saved media and an announce".
    enum AnnounceRow {
        BlockedOnAnOfflinePeer,
        AliasQueuedDuringTheFree,
        AliasAfterTheFree,
        SaveThatTimedOut,
    }

    /// A device that is not a writer of the channel it follows, whose owner is offline: its
    /// announces wait for a grant no peer serves. It holds one file it has not announced yet.
    async fn offline_owner_holder() -> (tempfile::TempDir, Arc<CoreNode>, Announce) {
        let owner_dir = tempfile::tempdir().expect("tempdir");
        let owner = create_node(offline(owner_dir.path(), json!({})))
            .await
            .expect("owner");
        let channel = owner.status().await.channel;
        owner.close().await.expect("close owner");
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(offline(
            dir.path(),
            json!({ "tracker": channel, "streamServer": false }),
        ))
        .await
        .expect("follower");
        assert!(
            !node.status().await.writable,
            "the follower is not a writer"
        );
        let op = node
            .put(
                removal_meta("imdb:tt7700051", "Film", 3 * 65_536),
                NodeSource::bytes(vec![9u8; 3 * 65_536]),
            )
            .await
            .expect("put");
        (dir, node, op)
    }

    /// Whether `node` still holds every block of the file `op` announces.
    async fn held_here(node: &CoreNode, op: &Announce) -> bool {
        let core = node.blob_core(&op.blobs).await.expect("core");
        let end = op.blob.block_offset + op.blob.block_length;
        core.count_local(0, end) == end
    }

    async fn announce_row(row: AnnounceRow) {
        use std::time::Duration;
        match row {
            AnnounceRow::BlockedOnAnOfflinePeer => {
                let (_dir, node, op) = offline_owner_holder().await;
                let key = parse_hex32(&op.blobs).expect("blobs key");
                let announce = serde_json::to_value(&op).expect("announce json");
                let blocked = tokio::spawn({
                    let node = node.clone();
                    async move { node.append(announce).await }
                });
                let holds = tokio::time::timeout(Duration::from_secs(10), async {
                    while !node.blobs().announce_queued(&key) {
                        tokio::task::yield_now().await;
                    }
                    drop(node.blobs().blob_gate(key).await);
                })
                .await;
                assert!(holds.is_ok(), "the announce waits for the owner");
                let removed = tokio::time::timeout(
                    Duration::from_secs(30),
                    node.remove_saved_media(Vec::new()),
                )
                .await;
                assert!(removed.is_ok(), "Remove all saved media finishes");
                assert!(held_here(&node, &op).await, "the file is kept");
                blocked.abort();
                node.close().await.expect("close");
            }
            AnnounceRow::AliasQueuedDuringTheFree => {
                let dir = tempfile::tempdir().expect("tempdir");
                let node = create_node(offline(dir.path(), json!({ "streamServer": false })))
                    .await
                    .expect("node");
                let film = node
                    .publish(
                        removal_meta("imdb:tt7700031", "Film", 3 * 65_536),
                        NodeSource::bytes(vec![7u8; 3 * 65_536]),
                    )
                    .await
                    .expect("publish");
                let key = parse_hex32(&film.announce.blobs).expect("blobs key");
                // The test holds the gate as Remove does while it decides and frees the file.
                let gate = node.blobs().blob_gate(key).await;
                // The guard and this clone hold the gate's mutex; a waiter for it adds one.
                let mutex = tokio::sync::OwnedMutexGuard::mutex(&gate).clone();
                let mut alias = serde_json::to_value(&film.announce).expect("announce json");
                alias["id"] = json!("imdb:tt7700032");
                alias["title"] = json!("Alias");
                let alias = tokio::spawn({
                    let node = node.clone();
                    async move { node.publish_channel(alias, None).await }
                });
                let queued = tokio::time::timeout(Duration::from_secs(10), async {
                    while Arc::strong_count(&mutex) < 3 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await;
                assert!(queued.is_ok(), "the alias queues for the file's gate");
                node.blobs()
                    .release_owned_locked(&key)
                    .await
                    .expect("free the file");
                drop(gate);
                let alias = tokio::time::timeout(Duration::from_secs(30), alias)
                    .await
                    .expect("the alias settles")
                    .expect("join");
                assert_eq!(
                    alias.err().map(|error| error.to_string()),
                    Some("Blob core was freed on this device before announcement".to_owned()),
                    "an alias queued during the free is refused"
                );
                let listed = node
                    .search(None, SearchOptions::default())
                    .await
                    .expect("search");
                assert!(
                    !listed.iter().any(|row| row.id == "imdb:tt7700032"),
                    "a refused entry is not listed"
                );
                node.close().await.expect("close");
            }
            AnnounceRow::AliasAfterTheFree => {
                let dir = tempfile::tempdir().expect("tempdir");
                let node = create_node(offline(dir.path(), json!({ "streamServer": false })))
                    .await
                    .expect("node");
                let film = node
                    .publish(
                        removal_meta("imdb:tt7700033", "Film", 3 * 65_536),
                        NodeSource::bytes(vec![7u8; 3 * 65_536]),
                    )
                    .await
                    .expect("publish");
                tokio::time::timeout(
                    Duration::from_secs(30),
                    node.remove_saved_media(vec![film.key.clone()]),
                )
                .await
                .expect("the remove finishes")
                .expect("remove");
                assert!(
                    !held_here(&node, &film.announce).await,
                    "the file was freed"
                );
                let mut alias = serde_json::to_value(&film.announce).expect("announce json");
                alias["id"] = json!("imdb:tt7700034");
                alias["title"] = json!("Late alias");
                let alias = tokio::time::timeout(
                    Duration::from_secs(30),
                    node.publish_channel(alias, None),
                )
                .await
                .expect("the alias settles");
                assert_eq!(
                    alias.as_ref().err().map(ToString::to_string),
                    None,
                    "an alias after the free is accepted"
                );
                let alias = alias.expect("alias");
                let listed = node
                    .search(None, SearchOptions::default())
                    .await
                    .expect("search");
                assert!(
                    listed.iter().any(|row| row.key == alias.key),
                    "the alias is listed, to play from the peers that hold the file"
                );
                node.close().await.expect("close");
            }
            AnnounceRow::SaveThatTimedOut => {
                let (_dir, node, op) = offline_owner_holder().await;
                let key = parse_hex32(&op.blobs).expect("blobs key");
                let announce = serde_json::to_value(&op).expect("announce json");
                let waited = tokio::time::timeout(
                    Duration::from_secs(10),
                    node.append_within(announce, Duration::from_millis(200)),
                )
                .await
                .expect("the bounded append returns");
                assert!(waited.is_err(), "the save timed out");
                let free =
                    tokio::time::timeout(Duration::from_secs(2), node.blobs().blob_gate(key)).await;
                assert!(free.is_ok(), "the gate is free once the save timed out");
                drop(free);
                let removed = tokio::time::timeout(
                    Duration::from_secs(30),
                    node.remove_saved_media(Vec::new()),
                )
                .await;
                assert!(
                    removed.is_ok(),
                    "Remove all saved media finishes after the write's caller stopped waiting"
                );
                assert!(
                    held_here(&node, &op).await,
                    "the file the save still waits to list is kept"
                );
                node.close().await.expect("close");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_announce_blocked_on_an_offline_peer_does_not_hold_its_file_from_remove() {
        announce_row(AnnounceRow::BlockedOnAnOfflinePeer).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_alias_queued_during_the_free_is_refused() {
        announce_row(AnnounceRow::AliasQueuedDuringTheFree).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_alias_after_the_free_is_accepted() {
        announce_row(AnnounceRow::AliasAfterTheFree).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unadmitted_announce_does_not_hold_its_file_from_remove() {
        announce_row(AnnounceRow::SaveThatTimedOut).await;
    }
}
