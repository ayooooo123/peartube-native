//! The local-library migrator (`createMigrator`, `src/node/migrate.js`). After a device founds or
//! links an account, the videos it published under a previous channel of the same store (the
//! TV's `channel:guest`, the legacy `tracker` channel, or a channel it founded) move into the
//! running channel with no byte copied, videos in distinct legacy storage folders are streamed and
//! verified into the running store, and those channels' ghost sources go.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared as SharedRun};
use hypercore::Session;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWriteExt};
use zeroize::Zeroizing;

use super::PutSource;
use super::account::probe_local;
use super::api::{Blob, PutMeta};
use super::blobs::{BlobsError, announce_from_op};
use super::channel::{Channel, read_channel_announces};
use super::core::Shared;
use super::meta_helpers::parse_hex32;
use crate::app_settings::js_truthy;
use crate::external::store::find_quarantine_backup;
use crate::protocol::{hex_encode, is_hex64, js_trim};

/// `migrateLocalLibrary(opts)`: `legacyDirs` are storage folders of older installs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MigrateOptions {
    pub legacy_dirs: Vec<String>,
    pub cleanup_ghosts: bool,
    pub force: bool,
}

impl Default for MigrateOptions {
    fn default() -> Self {
        Self {
            legacy_dirs: Vec::new(),
            cleanup_ghosts: true,
            force: false,
        }
    }
}

/// Per-legacy-folder migration outcome used by `reclaimLegacyStorage`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyDirMigration {
    pub dir: String,
    pub complete: bool,
    pub locked: u64,
}

/// What `migrateLocalLibrary` moved into the running channel.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrateResult {
    pub migrated: u64,
    pub zero_copy: u64,
    pub copied: u64,
    pub skipped: u64,
    pub cleaned_sources: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dirs: Vec<LegacyDirMigration>,
}

/// Outcome of `reclaimLegacyStorage`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReclaimLegacyStorageResult {
    pub migrated: u64,
    pub removed: u64,
    pub freed_bytes: u64,
    pub kept: u64,
}

/// The running `migrateLocalLibrary` (`inflight`): a call while it runs gets its result.
pub type MigrateRun = SharedRun<BoxFuture<'static, Result<MigrateResult, String>>>;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn closing(shared: &Shared) -> bool {
    shared.closing.load(Ordering::Acquire)
}

/// `migrateLocalLibrary({ legacyDirs, cleanupGhosts, force })`. The run goes on when the caller
/// drops it, as a JS promise does.
pub async fn migrate_local_library(
    shared: Arc<Shared>,
    opts: MigrateOptions,
) -> Result<MigrateResult, String> {
    migrate(shared, opts, None).await
}

// Never share removal authority with a caller that joined an in-flight migration.
// Only the initiating reclaim request receives the guest views it actually scanned.
pub(super) type GuestViews = Arc<Mutex<HashMap<PathBuf, GuestView>>>;

pub(super) struct GuestView {
    key: [u8; 32],
    ops: Vec<Value>,
    root: std::fs::File,
    store: std::fs::File,
}

impl GuestView {
    fn same_dirs(&self, dir: &Path) -> bool {
        #[cfg(unix)]
        fn matches(file: &std::fs::File, path: &Path) -> bool {
            use std::os::unix::fs::MetadataExt;
            let (Ok(before), Ok(now)) = (file.metadata(), path.symlink_metadata()) else {
                return false;
            };
            now.is_dir() && before.dev() == now.dev() && before.ino() == now.ino()
        }
        #[cfg(not(unix))]
        fn matches(_: &std::fs::File, _: &Path) -> bool {
            false
        }
        matches(&self.root, dir) && matches(&self.store, &dir.join("corestore"))
    }
}

pub(super) async fn migrate(
    shared: Arc<Shared>,
    opts: MigrateOptions,
    views: Option<GuestViews>,
) -> Result<MigrateResult, String> {
    let run = {
        let mut slot = lock(&shared.migrate_inflight);
        match slot.as_ref() {
            Some(run) => run.clone(),
            None => {
                let owner = Arc::clone(&shared);
                let task = tokio::spawn(async move {
                    let res = run_migration(&owner, opts, views).await;
                    *lock(&owner.migrate_inflight) = None;
                    res
                });
                let run = async move {
                    task.await
                        .unwrap_or_else(|error| Err(format!("Library migration stopped: {error}")))
                }
                .boxed()
                .shared();
                *slot = Some(run.clone());
                run
            }
        }
    };
    run.await
}

async fn run_migration(
    shared: &Shared,
    opts: MigrateOptions,
    views: Option<GuestViews>,
) -> Result<MigrateResult, String> {
    if closing(shared) {
        return Ok(MigrateResult::default());
    }
    let (Some(channel), Some(catalog)) = (shared.channel.get(), shared.catalog.get()) else {
        return Err("Node is not open".to_owned());
    };
    catalog.refresh_primary(false).await?;
    let mut existing: HashSet<String> = catalog.with_primary_entries(|items| {
        items
            .iter()
            .map(|item| entry_fingerprint(&item.entry))
            .collect()
    });
    let mut migrated: Vec<[u8; 32]> = Vec::new();
    let mut failed_channels: HashSet<[u8; 32]> = HashSet::new();
    let mut unread: Vec<String> = Vec::new();
    let (zero_copy, mut skipped) = migrate_same_store(
        shared,
        channel,
        &mut existing,
        &mut migrated,
        &mut failed_channels,
        &mut unread,
    )
    .await?;

    let primary = channel.primary_key();
    let mut copied = 0u64;
    let mut failures: Vec<String> = Vec::new();
    let mut any_store_unreadable = false;
    let mut dirs: Vec<LegacyDirMigration> = Vec::new();
    if !closing(shared) {
        let legacy = legacy_dirs_needing_copy(shared.storage.path(), &opts.legacy_dirs);
        for dir in legacy {
            if closing(shared) {
                break;
            }
            match migrate_legacy_dir(
                shared,
                channel,
                Path::new(&dir),
                &mut existing,
                &mut migrated,
                views.as_ref(),
            )
            .await
            {
                Ok(report) => {
                    copied += report.copied;
                    skipped += report.skipped;
                    failed_channels.extend(report.failed_channels);
                    any_store_unreadable |= report.store_unreadable;
                    failures.extend(report.failures);
                    dirs.push(LegacyDirMigration {
                        dir: dir.clone(),
                        complete: report.complete,
                        locked: report.locked,
                    });
                }
                Err(error) => {
                    any_store_unreadable = true;
                    failures.push(format!("legacy folder {dir}: {error}"));
                    dirs.push(LegacyDirMigration {
                        dir: dir.clone(),
                        complete: false,
                        locked: 0,
                    });
                }
            }
        }
    }
    let clean_migrated: Vec<[u8; 32]> = if any_store_unreadable {
        Vec::new()
    } else {
        let mut seen = HashSet::new();
        migrated
            .into_iter()
            .filter(|key| !failed_channels.contains(key) && seen.insert(*key))
            .collect()
    };
    let cleaned_sources = if opts.cleanup_ghosts && !clean_migrated.is_empty() {
        cleanup_ghost_sources(shared, &primary, &clean_migrated).await
    } else {
        Vec::new()
    };
    let migrated_total = zero_copy + copied;
    if migrated_total > 0 || !cleaned_sources.is_empty() {
        shared.changed();
    }
    if !unread.is_empty() || !failures.is_empty() {
        let mut parts: Vec<String> = unread
            .iter()
            .map(|key| format!("channel {key} could not be read"))
            .collect();
        parts.extend(failures);
        return Err(format!(
            "Library migration is incomplete ({migrated_total} moved, {skipped} skipped, {} failed): {}",
            parts.len(),
            parts.join("; ")
        ));
    }
    Ok(MigrateResult {
        migrated: migrated_total,
        zero_copy,
        copied,
        skipped,
        cleaned_sources,
        dirs,
    })
}

/// `entryFingerprint(op)`: the same video announced in two channels.
fn entry_fingerprint(op: &Value) -> String {
    let text = |field: &str| op.get(field).and_then(Value::as_str).unwrap_or("");
    let size = op.get("size").and_then(Value::as_f64).unwrap_or(0.0);
    format!("{}\0{}\0{size}", text("id"), text("sha256"))
}

/// `discoverCandidateChannels(store, foundedHex, primaryKey)`: the channel this device founded, the
/// legacy `tracker` channel and the guest channel, each when it holds blocks and is not the running
/// one.
async fn discover_candidate_channels(
    store: &Corestore,
    founded: &str,
    primary: &str,
) -> Result<Vec<(String, [u8; 32])>, String> {
    fn add(found: &mut Vec<(String, [u8; 32])>, primary: &str, ns: &str, key: [u8; 32]) {
        if hex_encode(&key) != primary && !found.iter().any(|(_, seen)| *seen == key) {
            found.push((ns.to_owned(), key));
        }
    }
    let mut found = Vec::new();
    if founded != primary
        && let Some(founded_key) = parse_hex32(founded)
    {
        for ns in ["tracker".to_owned(), format!("channel:{founded}")] {
            let mut opts = StoreGetOptions::key(founded_key);
            opts.inactive = true;
            let core = store
                .namespace(&ns)
                .get(opts)
                .await
                .map_err(|error| error.to_string())?;
            let has_blocks = core.length() > 0;
            core.close();
            if has_blocks {
                add(&mut found, primary, &ns, founded_key);
                break;
            }
        }
    }

    let (local_hex, has_local, ref_hex) = probe_local(&store.namespace("tracker")).await?;
    let legacy_hex = if !ref_hex.is_empty() {
        ref_hex
    } else if has_local {
        local_hex
    } else {
        String::new()
    };
    if let Some(key) = parse_hex32(&legacy_hex) {
        add(&mut found, primary, "tracker", key);
    }

    let (guest_hex, guest_has_local, _) = probe_local(&store.namespace("channel:guest")).await?;
    if guest_has_local && let Some(key) = parse_hex32(&guest_hex) {
        add(&mut found, primary, "channel:guest", key);
    }
    Ok(found)
}

/// `migrateSameStore`: every announce of a candidate channel whose blob core this device wrote is
/// adopted and announced again in the running channel. Returns `(zeroCopy, skipped)`; a channel
/// that cannot be read lands in `unread`, and its ghost stays.
async fn migrate_same_store(
    shared: &Shared,
    channel: &Channel,
    existing: &mut HashSet<String>,
    migrated: &mut Vec<[u8; 32]>,
    failed_channels: &mut HashSet<[u8; 32]>,
    unread: &mut Vec<String>,
) -> Result<(u64, u64), String> {
    let (Some(blobs), Some(net)) = (shared.blobs.get(), shared.net.get()) else {
        return Err("Node is not open".to_owned());
    };
    let founded = shared
        .identity
        .lock()
        .await
        .as_ref()
        .map(|identity| identity.founded_key().to_owned())
        .unwrap_or_default();
    let store = shared.storage.store();
    let primary = channel.primary_key();
    let mut zero_copy = 0;
    let mut skipped = 0;
    for (ns, key) in discover_candidate_channels(store, &founded, &primary).await? {
        if closing(shared) {
            break;
        }
        let Ok(ops) = read_channel_announces(&store.namespace(&ns), key).await else {
            failed_channels.insert(key);
            unread.push(hex_encode(&key));
            continue;
        };
        for op in ops {
            if closing(shared) {
                break;
            }
            let fingerprint = entry_fingerprint(&op);
            if existing.contains(&fingerprint) || op.get("wrappedKey").is_some_and(js_truthy) {
                skipped += 1;
                continue;
            }
            let adopted = match announce_from_op(&op) {
                Some(entry) => blobs
                    .adopt_owned(&entry)
                    .await
                    .map_err(|error| error.to_string())?,
                None => false,
            };
            let Some(blob_key) = op
                .get("blobs")
                .and_then(Value::as_str)
                .and_then(parse_hex32)
                .filter(|_| adopted)
            else {
                skipped += 1;
                continue;
            };
            net.announce_content(blob_key);
            let before = channel.local_length();
            channel
                .append(Value::Object(next_announce(&op)))
                .await
                .map_err(|error| error.to_string())?;
            // `append` stops waiting on a writer that is not writable yet; the app's waits until
            // the write lands. A copy that did not land must not cost the old channel its ghost
            // source, so the call fails here, before the cleanup runs.
            if channel.local_length() <= before {
                return Err("Library migration stopped: a copied entry did not land".to_owned());
            }
            existing.insert(fingerprint);
            zero_copy += 1;
        }
        if !closing(shared) {
            migrated.push(key);
        }
    }
    Ok((zero_copy, skipped))
}

/// The announce the running channel gets: the old one's public fields, nothing it did not have.
fn next_announce(op: &Value) -> Map<String, Value> {
    let mut next = Map::new();
    next.insert("type".to_owned(), Value::from("announce"));
    for field in ["id", "title", "size", "sha256", "blobs", "blob"] {
        if let Some(value) = op.get(field) {
            next.insert(field.to_owned(), value.clone());
        }
    }
    if let Some(music) = op.get("music").filter(|music| js_truthy(music)) {
        next.insert("music".to_owned(), music.clone());
    }
    next
}

/// Node's `path.resolve(dir)`: absolute and lexically normal, symlinks kept.
fn resolve(dir: &Path) -> PathBuf {
    let absolute = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
    let mut out = PathBuf::new();
    for part in absolute.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// Distinguishes a genuinely absent path (`ErrorKind::NotFound`) from metadata I/O errors such as
/// `ENOTDIR` or `PermissionDenied`.
fn path_exists(path: &Path) -> Result<bool, std::io::Error> {
    match std::fs::metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// The `legacyDirs` that `migrateLegacyDir` would copy from: a folder with a store of its own (or
/// one whose metadata failed with a non-`NotFound` I/O error so the caller surfaces it and blocks
/// premature cleanup), not this node's folder. A marker records a past copy, not the
/// current account or contents. Even a normal (non-forced) migration must rescan.
fn legacy_dirs_needing_copy(storage: &Path, dirs: &[String]) -> Vec<String> {
    let mut seen = HashSet::from([resolve(storage)]);
    let mut out = Vec::new();
    for raw in dirs.iter().filter(|raw| !raw.is_empty()) {
        let dir = resolve(Path::new(raw));
        if !seen.insert(dir.clone()) {
            continue;
        }
        if path_exists(&dir.join("corestore")).unwrap_or(true) {
            out.push(dir.display().to_string());
        }
    }
    out
}

/// Reads the founded key for a legacy folder's candidate channels. A missing identity/vault is a
/// valid empty sentinel; a present-but-unreadable, corrupt, or malformed one is an error, and so is
/// a missing file with a `.corrupt-*` backup or a backup check that fails. The caller never mistakes
/// a read failure for "zero candidates" and never reclaims the dir.
fn read_founded_from_dir(dir: &Path) -> Result<String, String> {
    fn read_key(path: &Path, vault: bool) -> Result<String, String> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return match find_quarantine_backup(path) {
                    Ok(None) => Ok(String::new()),
                    Ok(Some(backup)) => Err(format!(
                        "missing, but quarantined earlier as {}",
                        backup.display()
                    )),
                    Err(err) => Err(format!("missing, and its backups cannot be checked: {err}")),
                };
            }
            Err(err) => return Err(err.to_string()),
        };
        let value: Value = serde_json::from_slice(&bytes).map_err(|err| err.to_string())?;
        if !value.is_object() {
            return Err("expected an object".to_owned());
        }
        if vault
            && (value["v"] != crate::vault::VAULT_VERSION
                || !value["nonce"].as_str().map(js_trim).is_some_and(|nonce| {
                    nonce.len() == 48 && nonce.bytes().all(|b| b.is_ascii_hexdigit())
                })
                || value["ct"].as_str().is_none_or(str::is_empty))
        {
            return Err("invalid vault envelope".to_owned());
        }
        match value.get("founded") {
            None => Ok(String::new()),
            Some(Value::String(key)) if key.is_empty() => Ok(String::new()),
            Some(Value::String(key)) => {
                let key = js_trim(key).to_ascii_lowercase();
                if is_hex64(&key) {
                    Ok(key)
                } else {
                    Err("invalid founded key".to_owned())
                }
            }
            Some(_) => Err("invalid founded key".to_owned()),
        }
    }

    // Even when identity supplies the preferred key, an unreadable vault blocks reclaim.
    let identity = read_key(&dir.join("identity.json"), false).map_err(|err| {
        format!(
            "legacy identity.json in {} read failed: {err}",
            dir.display()
        )
    })?;
    let vault = read_key(&dir.join("vault.enc"), true)
        .map_err(|err| format!("legacy vault.enc in {} read failed: {err}", dir.display()))?;
    Ok(if identity.is_empty() { vault } else { identity })
}

#[derive(Debug, PartialEq, Eq)]
enum LegacyOwner {
    CheckGuest,
    Active,
    Unknown,
}

/// A founded key survives account switches. Check the current account separately before
/// importing from that channel. An empty account record is not evidence of a guest.
/// A saved master seed proves the account by itself: a guest that a QR link moved to
/// this account keeps its empty founded key.
fn legacy_owner(dir: &Path, primary: &str, shared: &Shared) -> Result<LegacyOwner, String> {
    let founded = read_founded_from_dir(dir)?;
    let identity = dir.join("identity.json");
    let vault = dir.join("vault.enc");
    let encrypted = path_exists(&vault).map_err(|err| err.to_string())?;
    if founded.is_empty() && !encrypted && !path_exists(&identity).map_err(|err| err.to_string())? {
        return Ok(LegacyOwner::CheckGuest);
    }
    if shared.is_vault_locked() {
        return Ok(LegacyOwner::Unknown);
    }
    let founded_matches = founded == primary;
    let mut seed = None;
    if path_exists(&identity).map_err(|err| err.to_string())? {
        let data = Zeroizing::new(std::fs::read(identity).map_err(|err| err.to_string())?);
        let record: Value = serde_json::from_slice(&data).map_err(|err| err.to_string())?;
        if !crate::identity::validate_persisted_identity(&record) {
            return Ok(LegacyOwner::Unknown);
        }
        // A vault leaves a scrubbed identity. Never choose between two credentials.
        match (record.get("masterSeed"), record.get("mnemonic")) {
            (Some(Value::String(raw)), None) if !encrypted => {
                seed = parse_hex32(raw).map(Zeroizing::new);
            }
            (None, Some(Value::String(phrase))) if !encrypted && founded_matches => {
                let Ok(derived) = crate::mnemonic::mnemonic_to_master_seed(phrase) else {
                    return Ok(LegacyOwner::Unknown);
                };
                seed = Some(Zeroizing::new(derived));
            }
            (None, None) if encrypted => {}
            (Some(Value::String(raw)), None) if encrypted && raw.is_empty() => {}
            _ => return Ok(LegacyOwner::Unknown),
        }
    }
    if encrypted {
        if !founded_matches {
            return Ok(LegacyOwner::Unknown);
        }
        let data = std::fs::read(vault).map_err(|err| err.to_string())?;
        let record: Value = serde_json::from_slice(&data).map_err(|err| err.to_string())?;
        if record["channelKey"] != primary
            || record["founded"]
                .as_str()
                .is_some_and(|key| !key.is_empty() && key != primary)
        {
            return Ok(LegacyOwner::Unknown);
        }
    }
    let vault = lock(&shared.vault);
    let Some(active) = vault.as_ref().filter(|v| v.channel_key == primary) else {
        return Ok(LegacyOwner::Unknown);
    };
    if !encrypted && seed.as_deref() != Some(&active.master_seed) {
        return Ok(LegacyOwner::Unknown);
    }
    Ok(LegacyOwner::Active)
}

fn has_whole_blob(core: &Session, blob: &Blob) -> bool {
    if core.length() == 0 || blob.block_length == 0 {
        return false;
    }
    let Some(end) = blob.block_offset.checked_add(blob.block_length) else {
        return false;
    };
    if end > core.length() {
        return false;
    }
    (blob.block_offset..end).all(|index| core.has(index))
}

struct LegacyCoreSource {
    core: Arc<Session>,
    blob: Blob,
    closing: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for LegacyCoreSource {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl PutSource for LegacyCoreSource {
    type Error = BlobsError;

    async fn open(
        &mut self,
        _offset: u64,
        _meta: &mut PutMeta,
    ) -> Result<Pin<Box<dyn AsyncRead + Send>>, Self::Error> {
        let (reader, mut writer) = tokio::io::duplex(1024 * 1024);
        let core = Arc::clone(&self.core);
        let blob = self.blob.clone();
        let closing = Arc::clone(&self.closing);
        self.task = Some(tokio::spawn(async move {
            let start = blob.block_offset;
            let Some(end) = start.checked_add(blob.block_length) else {
                return;
            };
            let mut index = start;
            'outer: while index < end {
                if closing.load(Ordering::Acquire) {
                    return;
                }
                let batch_end = end.min(index + 32);
                for i in index..batch_end {
                    let block = core
                        .get(
                            i,
                            hypercore::GetOptions {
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
        }));
        Ok(Box::pin(reader))
    }

    fn on_data(&mut self, _bytes: u64) {}

    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {}
}

enum CopyOutcome {
    Copied,
    Skipped,
}

#[derive(Default)]
struct LegacyDirReport {
    copied: u64,
    skipped: u64,
    locked: u64,
    complete: bool,
    failures: Vec<String>,
    failed_channels: HashSet<[u8; 32]>,
    store_unreadable: bool,
}

async fn copy_entry_from_legacy_store(
    shared: &Shared,
    channel: &Channel,
    old_store: &Corestore,
    op: &Value,
) -> Result<CopyOutcome, String> {
    let (Some(blobs), Some(net)) = (shared.blobs.get(), shared.net.get()) else {
        return Err("Node is not open".to_owned());
    };
    let Some(entry) = announce_from_op(op) else {
        return Ok(CopyOutcome::Skipped);
    };
    let Some(blob_key) = parse_hex32(&entry.blobs) else {
        return Ok(CopyOutcome::Skipped);
    };
    let mut opts = StoreGetOptions::key(blob_key);
    opts.inactive = true;
    let core = Arc::new(
        old_store
            .get(opts)
            .await
            .map_err(|error| error.to_string())?,
    );
    if !has_whole_blob(&core, &entry.blob) {
        core.close();
        return Ok(CopyOutcome::Skipped);
    }
    let mut extra = Map::new();
    if let Some(music) = op.get("music").filter(|music| js_truthy(music)) {
        extra.insert("music".to_owned(), music.clone());
    }
    let meta = PutMeta {
        id: entry.id.clone(),
        title: entry.title.clone(),
        private_entry: None,
        epoch: None,
        store: None,
        expected_size: Some(Some(entry.size)),
        extra,
    };
    let source = LegacyCoreSource {
        core: Arc::clone(&core),
        blob: entry.blob,
        closing: Arc::clone(&shared.closing),
        task: None,
    };
    let put_res = blobs.put(meta, source).await;
    core.close();
    let new_op = put_res.map_err(|error| error.to_string())?;
    if !entry.sha256.is_empty() && new_op.sha256 != entry.sha256 {
        if let Some(new_key) = parse_hex32(&new_op.blobs) {
            net.leave_content(&new_key);
            let mut bad_opts = StoreGetOptions::key(new_key);
            bad_opts.inactive = true;
            if let Ok(bad) = shared.storage.store().get(bad_opts).await {
                let disc = *bad.discovery_key();
                bad.close();
                let _ = shared.storage.store().purge(&disc).await;
            }
        }
        return Err(format!(
            "SHA-256 mismatch copying {}: expected {}, got {}",
            entry.id, entry.sha256, new_op.sha256
        ));
    }
    let new_value = serde_json::to_value(&new_op).map_err(|error| error.to_string())?;
    let before = channel.local_length();
    channel
        .append(new_value)
        .await
        .map_err(|error| error.to_string())?;
    if channel.local_length() <= before {
        return Err(format!(
            "copied entry {} did not land in destination channel",
            entry.id
        ));
    }
    Ok(CopyOutcome::Copied)
}

async fn copy_channel_ops(
    shared: &Shared,
    channel: &Channel,
    old_store: &Corestore,
    ops: &[Value],
    existing: &mut HashSet<String>,
) -> (u64, u64, u64, Vec<String>) {
    let mut copied = 0u64;
    let mut skipped = 0u64;
    let mut locked = 0u64;
    let mut failures = Vec::new();
    for op in ops {
        if closing(shared) {
            break;
        }
        let fingerprint = entry_fingerprint(op);
        if op.get("wrappedKey").is_some_and(js_truthy) {
            locked += 1;
            skipped += 1;
            continue;
        }
        if existing.contains(&fingerprint) {
            skipped += 1;
            continue;
        }
        match copy_entry_from_legacy_store(shared, channel, old_store, op).await {
            Ok(CopyOutcome::Copied) => {
                existing.insert(fingerprint);
                copied += 1;
            }
            Ok(CopyOutcome::Skipped) => skipped += 1,
            Err(reason) => failures.push(reason),
        }
    }
    (copied, skipped, locked, failures)
}

async fn legacy_channel(
    store: &Corestore,
    owner: LegacyOwner,
    channel: &Channel,
    holds_active: bool,
) -> Result<Option<(String, [u8; 32])>, String> {
    let (local, populated, reference) = probe_local(&store.namespace("tracker")).await?;
    let tracker = if reference.is_empty() && populated {
        local
    } else {
        reference
    };
    match owner {
        LegacyOwner::Active if holds_active => {
            let primary = channel.primary_key();
            let ns = if tracker == primary {
                "tracker".to_owned()
            } else {
                format!("channel:{primary}")
            };
            Ok(Some((ns, channel.primary_buf())))
        }
        // A store of this account that never held its channel can still hold the guest
        // media that the device saved before a QR link.
        LegacyOwner::CheckGuest | LegacyOwner::Active if !holds_active && tracker.is_empty() => {
            let ns = "channel:guest";
            let (local, populated, reference) = probe_local(&store.namespace(ns)).await?;
            if populated && (reference.is_empty() || reference == local) {
                return Ok(parse_hex32(&local).map(|key| (ns.to_owned(), key)));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn holds_primary(store: &Corestore, channel: &Channel) -> Result<bool, String> {
    let disc = hypercore::crypto::discovery_key(&channel.primary_buf());
    let infos = store
        .store()
        .get_infos(
            &[disc],
            hypercore::storage::InfoOptions {
                auth: false,
                head: true,
                hints: false,
            },
        )
        .map_err(|error| error.to_string())?;
    let info = infos
        .into_iter()
        .next()
        .ok_or("missing primary lookup result")?;
    Ok(info
        .and_then(|info| info.head)
        .is_some_and(|head| head.length > 0))
}

fn open_legacy(shared: &Shared, path: &Path) -> Result<Corestore, String> {
    // A writable open initializes an empty database when CURRENT is missing.
    if !path
        .join("db/CURRENT")
        .symlink_metadata()
        .is_ok_and(|m| m.is_file())
    {
        return Err(format!("missing legacy database at {}", path.display()));
    }
    Corestore::open_with_options(
        path,
        hypercore::storage::StoreOptions {
            wal: !shared.storage.worklet(),
            ..Default::default()
        },
    )
    .map_err(|error| error.to_string())
}

/// `migrateLegacyDir`: copies locally held public videos from a distinct legacy storage folder
/// into the running store and channel, then writes `.migrated-to-<primary[0..16]>` on clean run.
async fn migrate_legacy_dir(
    shared: &Shared,
    channel: &Channel,
    legacy_dir: &Path,
    existing: &mut HashSet<String>,
    migrated: &mut Vec<[u8; 32]>,
    views: Option<&GuestViews>,
) -> Result<LegacyDirReport, String> {
    let primary = channel.primary_key();
    let marker = legacy_dir.join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    let cs_dir = legacy_dir.join("corestore");
    if !path_exists(&cs_dir)
        .map_err(|error| format!("inspecting legacy store {}: {error}", cs_dir.display()))?
    {
        return Ok(LegacyDirReport::default());
    }
    let owner = legacy_owner(legacy_dir, &primary, shared)?;
    if owner == LegacyOwner::Unknown
        || cs_dir
            .read_dir()
            .is_ok_and(|mut entries| entries.next().is_none())
    {
        return Ok(LegacyDirReport::default());
    }
    // Keep both directory identities alive until the final decision. A store
    // replaced by a clone may have exactly the same guest key and view.
    let dirs = views.and_then(|_| {
        if !isolated_guest_layout(legacy_dir) {
            return None;
        }
        Some((
            std::fs::File::open(legacy_dir).ok()?,
            std::fs::File::open(&cs_dir).ok()?,
        ))
    });
    let old_store = open_legacy(shared, &cs_dir)?;

    let holds_active = match holds_primary(&old_store, channel) {
        Ok(holds) => holds,
        Err(error) => {
            old_store.close().await;
            return Err(error);
        }
    };

    let mut copied = 0u64;
    let mut skipped = 0u64;
    let mut locked = 0u64;
    let mut failures = Vec::new();
    let mut failed_channels = HashSet::new();
    let mut store_unreadable = false;
    // Unlike same-store adoption, only the account's own channel or a proven guest is eligible.
    let candidate = legacy_channel(&old_store, owner, channel, holds_active).await;
    match candidate {
        Ok(Some((ns, key))) => match read_channel_announces(&old_store.namespace(&ns), key).await {
            Ok(ops) => {
                (copied, skipped, locked, failures) =
                    copy_channel_ops(shared, channel, &old_store, &ops, existing).await;
                if !failures.is_empty() {
                    failed_channels.insert(key);
                } else if !closing(shared) && !holds_active {
                    migrated.push(key);
                    if let Some(views) = views
                        && locked == 0
                        && !ops.is_empty()
                        && let Some((root, store)) = dirs
                    {
                        lock(views).insert(
                            legacy_dir.to_owned(),
                            GuestView {
                                key,
                                ops,
                                root,
                                store,
                            },
                        );
                    }
                }
            }
            Err(_) => {
                failed_channels.insert(key);
                failures.push("legacy channel could not be read".to_owned());
            }
        },
        Ok(None) => {
            old_store.close().await;
            return Ok(LegacyDirReport::default());
        }
        Err(error) => {
            store_unreadable = true;
            failures.push(error);
        }
    }
    old_store.close().await;

    let mut complete = false;
    if !closing(shared) && failures.is_empty() {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let payload = serde_json::json!({
            "version": 2,
            "to": primary,
            "at": now_ms,
            "copied": copied,
            "locked": locked,
            "holdsActive": holds_active,
        });
        match serde_json::to_vec(&payload) {
            Ok(bytes) => {
                if let Err(error) = std::fs::write(&marker, &bytes) {
                    failures.push(format!(
                        "writing migration marker {} failed: {error}",
                        marker.display()
                    ));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if let Err(error) =
                        std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o600))
                    {
                        failures.push(format!(
                            "setting permissions on {} failed: {error}",
                            marker.display()
                        ));
                    }
                }
            }
            Err(error) => failures.push(format!(
                "serializing migration marker {} failed: {error}",
                marker.display()
            )),
        }
        complete = !holds_active && failures.is_empty();
    }
    Ok(LegacyDirReport {
        copied,
        skipped,
        locked,
        complete,
        failures,
        failed_channels,
        store_unreadable,
    })
}

/// Reads a `version=2` migration marker written for `primary`. `None` means the marker is
/// unversioned (pre-fix), unreadable, unparseable, missing or ill-typed in a safety field, or
/// written for a different destination: the caller must rescan the legacy dir instead of trusting
/// it.
fn read_migration_marker(marker: &Path, primary: &str) -> Option<(u64, bool)> {
    let raw = std::fs::read_to_string(marker).ok()?;
    let parsed = serde_json::from_str::<Value>(&raw).ok()?;
    if parsed.get("version").and_then(Value::as_u64) != Some(2) {
        return None;
    }
    if parsed.get("to").and_then(Value::as_str) != Some(primary) {
        return None;
    }
    let locked = parsed.get("locked")?.as_u64().filter(|n| *n < 1 << 53)?;
    let holds_active = parsed.get("holdsActive").and_then(Value::as_bool)?;
    Some((locked, holds_active))
}

// A matching catalog fingerprint can be a remote listing or a partial cache.
// Read persisted blocks directly, without fetching, and require owned retention.
fn durable_copy(shared: &Shared, op: &Value) -> bool {
    let Some(entry) = announce_from_op(op) else {
        return false;
    };
    let Some(key) = parse_hex32(&entry.blobs) else {
        return false;
    };
    let blob = entry.blob;
    let Some(end) = blob.block_offset.checked_add(blob.block_length) else {
        return false;
    };
    if entry.size == 0
        || entry.size != blob.byte_length
        || entry.wrapped_key.is_some()
        || !shared
            .blobs
            .get()
            .is_some_and(|blobs| blobs.is_owned_blob(&key))
    {
        return false;
    }
    let disc = hypercore::crypto::discovery_key(&key);
    let Ok(Some(core)) = shared.storage.store().store().resume_core(&disc) else {
        return false;
    };
    let mut hash = Sha256::new();
    let mut remaining = entry.size;
    for index in blob.block_offset..end {
        if closing(shared) {
            return false;
        }
        let Ok(Some(block)) = core.get_block(index) else {
            return false;
        };
        let Some(left) = remaining.checked_sub(block.len() as u64) else {
            return false;
        };
        remaining = left;
        hash.update(&block);
    }
    remaining == 0 && hex_encode(&hash.finalize()) == entry.sha256
}

// A guest scan proves nothing about a separate account store or other files.
// A guest can have migrated to several destinations. Recognize their receipts
// as metadata, never as authority for the current decision.
fn guest_receipt(path: &Path) -> Option<()> {
    let prefix = path.file_name()?.to_str()?.strip_prefix(".migrated-to-")?;
    if prefix.len() != 16 || path.symlink_metadata().ok()?.len() > 1024 {
        return None;
    }
    let data: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let to = data["to"].as_str()?;
    (data.as_object()?.len() == 6
        && data["version"] == 2
        && parse_hex32(to).is_some()
        && to.starts_with(prefix)
        && data["at"].is_u64()
        && data["copied"].is_u64()
        && data["locked"].is_u64()
        && data["holdsActive"].is_boolean())
    .then_some(())
}

fn isolated_guest_layout(dir: &Path) -> bool {
    fn database_file(name: &str) -> bool {
        let numbered = |n: &str| n.len() >= 6 && n.bytes().all(|b| b.is_ascii_digit());
        matches!(name, "CURRENT" | "IDENTITY" | "LOCK")
            || name.strip_prefix("MANIFEST-").is_some_and(numbered)
            || name
                .split_once('.')
                .is_some_and(|(n, ext)| numbered(n) && matches!(ext, "log" | "sst" | "blob"))
    }

    let store = dir.join("corestore");
    let db = store.join("db");
    for path in [dir, &store, &db] {
        if !path.symlink_metadata().is_ok_and(|m| m.is_dir()) {
            return false;
        }
        let Ok(entries) = path.read_dir() else {
            return false;
        };
        for (index, entry) in entries.enumerate() {
            let Ok(entry) = entry else { return false };
            if index >= 4096 {
                return false;
            }
            let child = entry.path();
            if child == store || child == db {
                continue;
            }
            if !entry.file_type().is_ok_and(|kind| kind.is_file())
                || !((path == dir && guest_receipt(&child).is_some())
                    || (path == db && entry.file_name().to_str().is_some_and(database_file)))
            {
                return false;
            }
        }
    }
    true
}

pub(super) async fn with_verified_guest(
    shared: &Shared,
    dir: &Path,
    result: &MigrateResult,
    views: &GuestViews,
    action: impl FnOnce() -> bool,
) -> bool {
    let mut scans = result
        .dirs
        .iter()
        .filter(|entry| Path::new(&entry.dir) == dir);
    let Some(scan) = scans.next() else {
        return false;
    };
    if closing(shared) || scans.next().is_some() || !scan.complete || scan.locked != 0 {
        return false;
    }
    let Some(view) = lock(views).remove(dir) else {
        return false;
    };
    let Some(channel) = shared.channel.get() else {
        return false;
    };
    let primary = channel.primary_key();
    let marker = dir.join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    let guest = || {
        matches!(
            legacy_owner(dir, &primary, shared),
            Ok(LegacyOwner::CheckGuest)
        )
    };
    let path = dir.join("corestore");
    if !guest() || !view.same_dirs(dir) || !isolated_guest_layout(dir) {
        return false;
    }
    let destinations: HashMap<_, _> = channel
        .records()
        .await
        .into_iter()
        .filter(|(_, op)| op["type"] == "announce")
        .map(|(_, op)| (entry_fingerprint(&op), op))
        .collect();
    for op in &view.ops {
        let Some(dest) = destinations.get(&entry_fingerprint(op)) else {
            return false;
        };
        if !durable_copy(shared, dest) {
            return false;
        }
    }

    // The source may have been reopened or replaced while other roots migrated.
    // Require the same guest, not just another guest at the same path.
    let Ok(store) = open_legacy(shared, &path) else {
        return false;
    };
    let key = view.key;
    let unchanged = matches!(holds_primary(&store, channel), Ok(false))
        && matches!(legacy_channel(&store, LegacyOwner::CheckGuest, channel, false).await,
            Ok(Some((_, current))) if current == key)
        && read_channel_announces(&store.namespace("channel:guest"), key)
            .await
            .is_ok_and(|current| current == view.ops);
    // Do not release the database lock between verification and the action.
    let done = unchanged
        && !closing(shared)
        && guest()
        && read_migration_marker(&marker, &primary) == Some((0, false))
        && view.same_dirs(dir)
        && isolated_guest_layout(dir)
        && action();
    store.close().await;
    done
}

/// Copies owned media out of pre-unification legacy store folders, then deletes each folder whose
/// copy completed with zero private/locked entries left behind and no overlap with the active or
/// protected folders (`reclaimLegacyStorage`).
pub async fn reclaim_legacy_storage(
    shared: Arc<Shared>,
    legacy_dirs: Vec<String>,
    protect_dirs: Vec<String>,
) -> Result<ReclaimLegacyStorageResult, String> {
    let views = GuestViews::default();
    let res = migrate(
        Arc::clone(&shared),
        MigrateOptions {
            legacy_dirs: legacy_dirs.clone(),
            cleanup_ghosts: true,
            force: true,
        },
        Some(Arc::clone(&views)),
    )
    .await?;
    let mut guarded: Vec<PathBuf> = Vec::new();
    guarded.push(resolve(shared.storage.path()));
    for dir in protect_dirs {
        if !dir.is_empty() {
            guarded.push(resolve(Path::new(&dir)));
        }
    }
    let overlaps = |dir: &Path| {
        guarded
            .iter()
            .any(|g| g == dir || g.starts_with(dir) || dir.starts_with(g))
    };
    let mut seen = HashSet::new();
    let mut removed = 0u64;
    let mut kept = 0u64;
    let mut freed_bytes = 0u64;
    for raw in legacy_dirs.into_iter().filter(|s| !s.is_empty()) {
        let dir = resolve(Path::new(&raw));
        let is_root = dir.parent().is_none() || dir.parent() == Some(dir.as_path());
        if !seen.insert(dir.clone()) || overlaps(&dir) || is_root {
            continue;
        }
        let stats = super::safe_dir_scan::safe_dir_stats(&dir, 12);
        if stats.available
            && with_verified_guest(&shared, &dir, &res, &views, || {
                std::fs::remove_dir_all(&dir).is_ok()
            })
            .await
        {
            removed += 1;
            freed_bytes = freed_bytes.saturating_add(stats.bytes);
        } else {
            kept += 1;
        }
    }
    if res.migrated > 0 || removed > 0 {
        shared.changed();
    }
    Ok(ReclaimLegacyStorageResult {
        migrated: res.migrated,
        removed,
        freed_bytes,
        kept,
    })
}

/// `cleanupGhostSources`: the followed source and the account's `source:<key>` record of every
/// migrated channel go.
async fn cleanup_ghost_sources(
    shared: &Shared,
    primary: &str,
    migrated: &[[u8; 32]],
) -> Vec<String> {
    let account = shared.account.get();
    let has_vault = !shared.is_vault_locked() && lock(&shared.vault).is_some();
    let account_raw = match account {
        Some(account) if has_vault => account.state().await.ok().map(|state| state.raw),
        _ => None,
    };
    let sources = shared.sources.get();
    let followed: HashSet<String> = sources
        .map(|sources| sources.list(None).into_iter().map(|src| src.key).collect())
        .unwrap_or_default();
    let mut cleaned = Vec::new();
    for key in migrated {
        let hex = hex_encode(key);
        if hex == primary {
            continue;
        }
        let mut removed = false;
        if followed.contains(&hex)
            && let Some(sources) = sources
        {
            sources.remove(&hex).await;
            removed = true;
        }
        let record = format!("source:{hex}");
        if let (Some(raw), Some(account)) = (&account_raw, account)
            && raw.contains_key(&record)
        {
            let _ = account.del(&record).await;
            removed = true;
        }
        if removed {
            cleaned.push(hex);
        }
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_dirs_skip_self_duplicates_markers_and_folders_without_a_store() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("app");
        let legacy = root.path().join("default");
        let marked = root.path().join("channels-v2");
        let empty = root.path().join("linked");
        std::fs::create_dir_all(&marked).expect("marker folder");
        for dir in [&storage, &legacy] {
            std::fs::create_dir_all(dir.join("corestore")).expect("store dir");
        }
        std::fs::create_dir_all(&empty).expect("empty dir");
        let primary = "ab".repeat(32);
        // Even a genuine version-2 marker cannot prove the current contents.
        std::fs::write(
            marked.join(format!(".migrated-to-{}", "ab".repeat(8))),
            serde_json::json!({"version": 2, "to": primary, "locked": 0, "holdsActive": false})
                .to_string(),
        )
        .expect("marker");
        let dirs: Vec<String> = [&storage, &legacy, &legacy, &marked, &empty]
            .iter()
            .map(|dir| dir.display().to_string())
            .chain([String::new(), format!("{}/../default", empty.display())])
            .collect();

        let needing = legacy_dirs_needing_copy(&storage, &dirs);
        assert_eq!(needing, vec![legacy.display().to_string()]);

        // A marker by itself is not a store. Once a store appears under it, a
        // fresh scan is mandatory even if the caller did not request force.
        std::fs::create_dir(marked.join("corestore")).expect("new store");
        let forced = legacy_dirs_needing_copy(&storage, &dirs);
        assert_eq!(
            forced,
            vec![legacy.display().to_string(), marked.display().to_string()]
        );

        // A marker that shares the 16-char filename prefix but names a different destination is
        // not trusted: it falls through to a fresh scan.
        let wrong = root.path().join("wrong-dest");
        std::fs::create_dir_all(wrong.join("corestore")).expect("wrong store dir");
        std::fs::write(
            wrong.join(format!(".migrated-to-{}", "ab".repeat(8))),
            serde_json::json!({"version": 2, "to": "cd".repeat(32), "locked": 0, "holdsActive": false})
                .to_string(),
        )
        .expect("wrong marker");
        let rescanned = legacy_dirs_needing_copy(&storage, &[wrong.display().to_string()]);
        assert_eq!(rescanned, vec![wrong.display().to_string()]);

        // An unversioned pre-fix marker is also rescanned, never skipped.
        std::fs::write(wrong.join(format!(".migrated-to-{}", "ab".repeat(8))), "{}")
            .expect("unversioned marker");
        let rescanned_old = legacy_dirs_needing_copy(&storage, &[wrong.display().to_string()]);
        assert_eq!(rescanned_old, vec![wrong.display().to_string()]);

        // A non-NotFound metadata error (ENOTDIR via `<regular_file>/legacy-store`) must be
        // retained so `migrate_legacy_dir` surfaces the I/O failure and blocks ghost cleanup.
        let regular_file = root.path().join("not-a-directory");
        std::fs::write(&regular_file, b"file").expect("write blocker file");
        let unreadable = regular_file.join("legacy-store");
        let with_unreadable = legacy_dirs_needing_copy(
            &storage,
            &[
                empty.display().to_string(),
                unreadable.display().to_string(),
            ],
        );
        assert_eq!(with_unreadable, vec![unreadable.display().to_string()]);
    }

    #[test]
    fn next_announce_keeps_only_the_public_fields_the_op_had() {
        let op = serde_json::json!({
            "type": "announce",
            "id": "imdb:tt0000901",
            "title": "Guest Local Clip",
            "size": 25,
            "sha256": "cd".repeat(32),
            "blobs": "ef".repeat(32),
            "blob": {"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 25},
            "music": null,
            "file": "guest.mp4",
        });
        let next = Value::Object(next_announce(&op));
        let mut want = op.clone();
        if let Some(obj) = want.as_object_mut() {
            obj.remove("music");
            obj.remove("file");
        }
        assert_eq!(next, want);
        assert_eq!(entry_fingerprint(&next), entry_fingerprint(&op));
        assert_ne!(
            entry_fingerprint(&op),
            entry_fingerprint(
                &serde_json::json!({"id": "imdb:tt0000901", "sha256": "cd".repeat(32), "size": 26})
            )
        );
    }

    #[test]
    fn migration_marker_requires_version_2_and_destination() {
        let dir = tempfile::tempdir().expect("tempdir");
        let marker = dir.path().join(".migrated-to-abcd");
        let primary = "ab".repeat(32);

        // An unversioned pre-fix marker must not be trusted: it triggers a fresh scan.
        std::fs::write(&marker, "{}").expect("write unversioned marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // A version=2 marker for this destination is trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"to":primary,"locked":1,"holdsActive":false})
                .to_string(),
        )
        .expect("write versioned marker");
        assert_eq!(read_migration_marker(&marker, &primary), Some((1, false)));

        // A marker for a different destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"to":"cd".repeat(32),"locked":0,"holdsActive":false})
                .to_string(),
        )
        .expect("write wrong-destination marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // A version-2 marker with no destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"locked":0,"holdsActive":false}).to_string(),
        )
        .expect("write missing-to marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // Absent or ill-typed safety fields are never trusted: no silent 0/false default.
        for incomplete in [
            serde_json::json!({"version":2,"to":primary,"holdsActive":false}),
            serde_json::json!({"version":2,"to":primary,"locked":0}),
            serde_json::json!({"version":2,"to":primary,"locked":"0","holdsActive":false}),
            serde_json::json!({"version":2,"to":primary,"locked":0,"holdsActive":"false"}),
        ] {
            std::fs::write(&marker, incomplete.to_string()).expect("write incomplete marker");
            assert!(
                read_migration_marker(&marker, &primary).is_none(),
                "{incomplete}"
            );
        }

        // A corrupt marker is never trusted.
        std::fs::write(&marker, " { not json ").expect("write corrupt marker");
        assert!(read_migration_marker(&marker, &primary).is_none());
    }

    #[test]
    fn malformed_founded_metadata_is_an_error_not_zero_candidates() {
        let dir = tempfile::tempdir().expect("tempdir");

        // Missing identity and vault is the valid empty sentinel, not a read failure.
        assert_eq!(read_founded_from_dir(dir.path()).expect("missing"), "");

        // A present-but-corrupt identity.json is an error: it must block completion and reclaim,
        // never read as "zero candidates".
        std::fs::write(dir.path().join("identity.json"), "{ not json")
            .expect("write corrupt identity");
        assert!(read_founded_from_dir(dir.path()).is_err());

        // A valid founded key comes back lowercased.
        let founded = "ab".repeat(32);
        std::fs::write(
            dir.path().join("identity.json"),
            format!(r#"{{"founded":"{founded}"}}"#),
        )
        .expect("write identity");
        assert_eq!(read_founded_from_dir(dir.path()).expect("founded"), founded);

        let vault = dir.path().join("vault.enc");
        std::fs::write(&vault, r#"{"v":1,"nonce":"bad","ct":"x"}"#).expect("bad vault");
        assert!(read_founded_from_dir(dir.path()).is_err());
        let meta =
            serde_json::json!({"v":1,"nonce":"ff".repeat(24),"ct":"x","founded":"CD".repeat(32)});
        std::fs::write(&vault, meta.to_string()).expect("valid vault");
        assert_eq!(
            read_founded_from_dir(dir.path()).expect("preferred"),
            founded
        );
        for bad in [
            "null",
            "[]",
            r#"{"founded":42}"#,
            r#"{"founded":"invalid"}"#,
        ] {
            std::fs::write(dir.path().join("identity.json"), bad).expect("bad shape");
            assert!(read_founded_from_dir(dir.path()).is_err(), "{bad}");
        }
        std::fs::write(dir.path().join("identity.json"), "{}").expect("empty identity");
        assert_eq!(
            read_founded_from_dir(dir.path()).expect("vault"),
            "cd".repeat(32)
        );
    }

    #[test]
    fn a_quarantined_legacy_identity_is_an_error_not_zero_candidates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let identity = dir.path().join("identity.json");
        std::fs::write(
            dir.path().join("identity.json.corrupt-1"),
            r#"{"founded":"ab"#,
        )
        .expect("write backup");
        // Control: the live file is missing, so only the backup can block the empty result.
        assert!(!identity.exists());
        let err = read_founded_from_dir(dir.path()).expect_err("a quarantined identity blocks");
        assert!(err.contains("quarantined"), "{err}");

        // Control: once the backup is gone, a missing identity is the valid empty sentinel.
        std::fs::remove_file(dir.path().join("identity.json.corrupt-1")).expect("drop backup");
        assert_eq!(read_founded_from_dir(dir.path()).expect("empty"), "");
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_backup_check_for_a_missing_legacy_identity_is_an_error() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("legacy");
        std::fs::create_dir(&dir).expect("legacy dir");
        // Write and search, but no listing: the missing file reads as NotFound, but the backup
        // check cannot list the folder.
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300)).expect("chmod");
        let listing = std::fs::read_dir(&dir);
        let result = read_founded_from_dir(&dir);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).expect("restore");
        assert!(
            listing.is_err(),
            "control: the folder must refuse a listing"
        );
        let err = result.expect_err("a failed backup check blocks");
        assert!(err.contains("backups cannot be checked"), "{err}");
    }
}
