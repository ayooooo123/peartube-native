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
use tokio::io::{AsyncRead, AsyncWriteExt};

use super::PutSource;
use super::account::probe_local;
use super::api::{Blob, PutMeta};
use super::blobs::{BlobsError, announce_from_op};
use super::channel::{Channel, read_channel_announces};
use super::core::Shared;
use super::meta_helpers::parse_hex32;
use crate::app_settings::js_truthy;
use crate::external::store::{find_quarantine_backup, write_json_state};
use crate::protocol::{hex_encode, is_hex64, js_trim};
use crate::providers::staging::{ALBUM_PIN, MIRRORED_LIST};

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
    /// The folder held a valid `.migrated-to-` marker in this run, or this run wrote it. Not
    /// part of the result JS sees.
    #[serde(skip)]
    pub marked: bool,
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

/// `createOldStores` (`src/node/old-stores.js`): the bytes of the store folders an older version
/// left. A walk runs at the first read and after a migration or a storage inspection, never on each
/// status poll.
#[derive(Default)]
pub struct OldStores {
    handed: Mutex<HashSet<PathBuf>>,
    bytes: Mutex<Option<u64>>,
}

impl OldStores {
    /// Folders the host gives to the migration: counted for as long as they stay on disk.
    pub fn hand(&self, dirs: &[String]) {
        let dirs = dirs.iter().filter(|dir| !dir.is_empty());
        lock(&self.handed).extend(dirs.map(|dir| resolve(Path::new(dir))));
    }

    /// Measures again at the next read: a migration can delete a folder.
    pub fn forget(&self) {
        *lock(&self.bytes) = None;
    }

    pub fn measure(&self, storage: &Path) -> u64 {
        let active = resolve(storage);
        let mut dirs = lock(&self.handed).clone();
        dirs.retain(|dir| is_node_store(dir));
        dirs.extend(old_stores_beside(&active));
        dirs.retain(|dir| !active.starts_with(dir) && !dir.starts_with(&active));
        let bytes = dirs.iter().map(|dir| super::core::dir_bytes(dir)).sum();
        *lock(&self.bytes) = Some(bytes);
        bytes
    }

    pub fn bytes(&self, storage: &Path) -> u64 {
        let known = *lock(&self.bytes);
        known.unwrap_or_else(|| self.measure(storage))
    }
}

/// `oldStoresBeside(storageDir)`: the start adopts one of these, and the storage totals count the
/// ones that are left.
fn old_stores_beside(storage_dir: &Path) -> Vec<PathBuf> {
    let Some(root) = storage_dir.parent() else {
        return Vec::new();
    };
    if storage_dir.file_name().is_none_or(|name| name != "node") {
        return Vec::new();
    }
    let trackers = root.join("trackers");
    match std::fs::read_dir(&trackers) {
        Ok(entries) => entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|dir| is_node_store(dir))
            .collect(),
        Err(err) => {
            if err.kind() != std::io::ErrorKind::NotFound {
                eprintln!("reading {} failed: {err}", trackers.display());
            }
            Vec::new()
        }
    }
}

fn closing(shared: &Shared) -> bool {
    shared.closing.load(Ordering::Acquire)
}

/// `MIGRATION_MARKER_VERSION`. 3: a title the library only lists, without its bytes, counts as
/// unmigrated.
const MIGRATION_MARKER_VERSION: u64 = 3;

/// The entries the running library lists: fingerprint -> where each one says its bytes are.
type Listed = HashMap<String, Vec<([u8; 32], Blob)>>;

/// Records `op` as listed. An entry without a readable blob is listed too, with no place to look.
fn list_entry(listed: &mut Listed, op: &Value) {
    let places = listed.entry(entry_fingerprint(op)).or_default();
    if let Some(entry) = announce_from_op(op)
        && let Some(key) = parse_hex32(&entry.blobs)
    {
        places.push((key, entry.blob));
    }
}

/// `holdsOneWhole(ctx, entries)`: whether this store holds every byte of one of `places`. A listed
/// title can have its bytes on another device only.
async fn holds_one_whole(shared: &Shared, places: &[([u8; 32], Blob)]) -> Result<bool, String> {
    for (key, blob) in places {
        let mut opts = StoreGetOptions::key(*key);
        opts.inactive = true;
        let core = shared
            .storage
            .store()
            .get(opts)
            .await
            .map_err(|error| error.to_string())?;
        let whole = has_whole_blob(&core, blob);
        core.close();
        if whole {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `migrateLocalLibrary({ legacyDirs, cleanupGhosts, force })`. The run goes on when the caller
/// drops it, as a JS promise does.
pub async fn migrate_local_library(
    shared: Arc<Shared>,
    opts: MigrateOptions,
) -> Result<MigrateResult, String> {
    let run = {
        let mut slot = lock(&shared.migrate_inflight);
        match slot.as_ref() {
            Some(run) => run.clone(),
            None => {
                let owner = Arc::clone(&shared);
                let task = tokio::spawn(async move {
                    let res = run_migration(&owner, opts).await;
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

async fn run_migration(shared: &Shared, opts: MigrateOptions) -> Result<MigrateResult, String> {
    if closing(shared) {
        return Ok(MigrateResult::default());
    }
    let (Some(channel), Some(catalog)) = (shared.channel.get(), shared.catalog.get()) else {
        return Err("Node is not open".to_owned());
    };
    catalog.refresh_primary(false).await?;
    let mut existing = catalog.with_primary_entries(|items| {
        let mut listed = Listed::new();
        for item in items {
            list_entry(&mut listed, &item.entry);
        }
        listed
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
        let legacy = legacy_dirs_needing_copy(
            shared.storage.path(),
            &primary,
            &opts.legacy_dirs,
            opts.force,
        );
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
                opts.force,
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
                        marked: report.marked,
                    });
                }
                Err(error) => {
                    any_store_unreadable = true;
                    failures.push(format!("legacy folder {dir}: {error}"));
                    dirs.push(LegacyDirMigration {
                        dir: dir.clone(),
                        complete: false,
                        locked: 0,
                        marked: false,
                    });
                }
            }
        }
    }
    // Ghost sources must survive any run that did not finish clean: an unreadable store, an
    // unread channel, a copy failure, or a closing node all leave their sources in place.
    let clean_migrated: Vec<[u8; 32]> =
        if any_store_unreadable || closing(shared) || !unread.is_empty() || !failures.is_empty() {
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

/// `discoverCandidateChannels(store, foundedKeys, primaryKey)`: the channels this device founded
/// (the current one and those it replaced), the legacy `tracker` channel and the guest channel,
/// each when it holds blocks and is not the running one.
async fn discover_candidate_channels(
    store: &Corestore,
    founded_keys: &[String],
    primary: &str,
) -> Result<Vec<(String, [u8; 32])>, String> {
    fn add(found: &mut Vec<(String, [u8; 32])>, primary: &str, ns: &str, key: [u8; 32]) {
        if hex_encode(&key) != primary && !found.iter().any(|(_, seen)| *seen == key) {
            found.push((ns.to_owned(), key));
        }
    }
    let mut found = Vec::new();
    for founded in founded_keys {
        if !is_hex64(founded) || founded == primary {
            continue;
        }
        let Some(founded_key) = parse_hex32(founded) else {
            continue;
        };
        if found.iter().any(|(_, seen)| *seen == founded_key) {
            continue;
        }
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
    existing: &mut Listed,
    migrated: &mut Vec<[u8; 32]>,
    failed_channels: &mut HashSet<[u8; 32]>,
    unread: &mut Vec<String>,
) -> Result<(u64, u64), String> {
    let (Some(blobs), Some(net)) = (shared.blobs.get(), shared.net.get()) else {
        return Err("Node is not open".to_owned());
    };
    let founded: Vec<String> = shared
        .identity
        .lock()
        .await
        .as_ref()
        .map(|identity| {
            std::iter::once(identity.founded_key())
                .chain(identity.former_founded_keys().iter().map(String::as_str))
                .map(str::to_owned)
                .collect()
        })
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
            if existing.contains_key(&fingerprint) || op.get("wrappedKey").is_some_and(js_truthy) {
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
            // `append` returns without writing when its dry-run takes the op as a no-op. A copy
            // that did not land must not cost the old channel its ghost source, so the call fails
            // here, before the cleanup runs.
            if channel.local_length() <= before {
                return Err("Library migration stopped: a copied entry did not land".to_owned());
            }
            list_entry(existing, &op);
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

/// Whether `a` and `b` name the same folder once resolved as `path.resolve` does.
pub fn same_dir(a: &Path, b: &Path) -> bool {
    resolve(a) == resolve(b)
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
/// premature cleanup), not this node's folder, and with no `.migrated-to-<primary[0..16]>` marker
/// unless `force`.
fn legacy_dirs_needing_copy(
    storage: &Path,
    primary: &str,
    dirs: &[String],
    force: bool,
) -> Vec<String> {
    let marker = format!(".migrated-to-{}", primary.get(..16).unwrap_or(primary));
    let mut seen = HashSet::from([resolve(storage)]);
    let mut out = Vec::new();
    for raw in dirs.iter().filter(|raw| !raw.is_empty()) {
        let dir = resolve(Path::new(raw));
        if !seen.insert(dir.clone()) {
            continue;
        }
        // A marker for *this* destination only excuses a dir from rescan when it is a valid,
        // fully-typed current marker that records `unmigrated: 0`. Unversioned, older, ill-typed,
        // wrong-destination, or unproven markers fall through to `migrate_legacy_dir` for a fresh
        // scan.
        let marker_check = if force {
            Ok(false)
        } else {
            let path = dir.join(&marker);
            match path_exists(&path) {
                Ok(false) => Ok(false),
                Ok(true) => Ok(read_migration_marker(&path, primary).is_some()),
                Err(error) => Err(error),
            }
        };
        let store_check = path_exists(&dir.join("corestore"));
        let keep = match (marker_check, store_check) {
            (Err(_), _) | (_, Err(_)) => true,
            (Ok(true), _) => false,
            (Ok(false), Ok(has_store)) => has_store,
        };
        if keep {
            out.push(dir.display().to_string());
        }
    }
    out
}

/// The account a legacy store folder belonged to (`readLegacyIdentity`).
#[derive(Default)]
pub(crate) struct LegacyIdentity {
    /// The channel it founded, else `''`.
    pub founded: String,
    /// Channels it founded before `founded` replaced them.
    pub former_founded: Vec<String>,
    /// The channel of its vault header: a vaulted folder keeps its seed encrypted.
    pub channel_key: String,
    /// Its plaintext master seed (or the seed of the recovery phrase older builds saved), else `''`.
    pub seed: String,
    /// Why a file could not be read. Any entry means the folder's account is unknown.
    pub errors: Vec<String>,
}

impl Drop for LegacyIdentity {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.seed);
    }
}

impl LegacyIdentity {
    /// The read errors as one, for a caller that stops on the first unreadable folder.
    fn check(&self) -> Result<(), String> {
        if self.errors.is_empty() {
            Ok(())
        } else {
            Err(self.errors.join("; "))
        }
    }
}

/// Reads a legacy folder's `identity.json` and `vault.enc`. A missing file is a valid empty
/// sentinel; a present-but-unreadable, corrupt, or malformed one is an error, and so is a missing
/// file with a `.corrupt-*` backup or a backup check that fails. A caller never mistakes a read
/// failure for "zero candidates" or "another account" and never reclaims the dir.
pub(crate) fn read_legacy_identity(dir: &Path) -> LegacyIdentity {
    fn read_object(path: &Path, vault: bool) -> Result<Option<Map<String, Value>>, String> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return match find_quarantine_backup(path) {
                    Ok(None) => Ok(None),
                    Ok(Some(backup)) => Err(format!(
                        "missing, but quarantined earlier as {}",
                        backup.display()
                    )),
                    Err(err) => Err(format!(
                        "missing, and its backups cannot be checked: {}",
                        err.message()
                    )),
                };
            }
            Err(err) => return Err(err.to_string()),
        };
        let value: Value = serde_json::from_slice(&bytes).map_err(|err| err.to_string())?;
        let Value::Object(map) = value else {
            return Err("expected an object".to_owned());
        };
        if vault
            && (map.get("v") != Some(&Value::from(crate::vault::VAULT_VERSION))
                || !map
                    .get("nonce")
                    .and_then(Value::as_str)
                    .map(js_trim)
                    .is_some_and(|nonce| {
                        nonce.len() == 48 && nonce.bytes().all(|b| b.is_ascii_hexdigit())
                    })
                || map
                    .get("ct")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty))
        {
            return Err("invalid vault envelope".to_owned());
        }
        match map.get("founded") {
            None => {}
            Some(Value::String(key)) if js_trim(key).is_empty() => {}
            Some(Value::String(key)) if is_hex64(&js_trim(key).to_ascii_lowercase()) => {}
            Some(_) => return Err("invalid founded key".to_owned()),
        }
        // A malformed list keeps the folder, as a malformed `founded` does.
        if !vault
            && let Some(former) = map.get("formerFounded")
            && !former.as_array().is_some_and(|keys| {
                keys.iter().all(|key| {
                    key.as_str()
                        .is_some_and(|key| is_hex64(key) && key == key.to_ascii_lowercase())
                })
            })
        {
            return Err("invalid formerFounded keys".to_owned());
        }
        Ok(Some(map))
    }
    fn founded_of(map: &Map<String, Value>) -> String {
        map.get("founded")
            .and_then(Value::as_str)
            .map(|key| js_trim(key).to_ascii_lowercase())
            .unwrap_or_default()
    }

    let mut out = LegacyIdentity::default();
    match read_object(&dir.join("identity.json"), false) {
        Ok(Some(raw)) => {
            out.founded = founded_of(&raw);
            out.former_founded = raw
                .get("formerFounded")
                .and_then(Value::as_array)
                .map(|keys| {
                    keys.iter()
                        .filter_map(|key| key.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let raw_seed = raw
                .get("masterSeed")
                .and_then(Value::as_str)
                .map(|seed| js_trim(seed).to_lowercase())
                .unwrap_or_default();
            let phrase = raw
                .get("mnemonic")
                .and_then(Value::as_str)
                .map(crate::mnemonic::normalize_mnemonic)
                .unwrap_or_default();
            if is_hex64(&raw_seed) {
                out.seed = raw_seed;
            } else if !phrase.is_empty() && crate::mnemonic::validate_mnemonic(&phrase) {
                match crate::mnemonic::mnemonic_to_master_seed(&phrase) {
                    Ok(mut seed) => {
                        out.seed = hex_encode(&seed);
                        zeroize::Zeroize::zeroize(&mut seed);
                    }
                    Err(err) => out.errors.push(format!(
                        "legacy identity.json in {} read failed: {err}",
                        dir.display()
                    )),
                }
            } else if !phrase.is_empty() {
                out.errors.push(format!(
                    "legacy identity.json in {} holds a recovery phrase that is not valid",
                    dir.display()
                ));
            }
        }
        Ok(None) => {}
        Err(err) => out.errors.push(format!(
            "legacy identity.json in {} read failed: {err}",
            dir.display()
        )),
    }
    // Even when identity supplies the preferred key, an unreadable vault blocks reclaim.
    match read_object(&dir.join("vault.enc"), true) {
        Ok(Some(raw)) => {
            if out.founded.is_empty() {
                out.founded = founded_of(&raw);
            }
            let key = raw
                .get("channelKey")
                .and_then(Value::as_str)
                .map(|key| js_trim(key).to_lowercase())
                .unwrap_or_default();
            if is_hex64(&key) {
                out.channel_key = key;
            }
        }
        Ok(None) => {}
        Err(err) => out.errors.push(format!(
            "legacy vault.enc in {} read failed: {err}",
            dir.display()
        )),
    }
    out
}

/// The channel a master seed owns.
fn channel_key_of(seed: &str) -> Option<String> {
    let mut id = crate::mnemonic::derive_identity_from_seed_hex(seed).ok()?;
    let key = id.channel_key.clone();
    id.zeroize();
    Some(key)
}

/// `adoptLegacyNodeStore(storageDir, opts)`: builds before #769 kept the node in
/// `<root>/trackers/<folder>`; every host now starts it in `<root>/node`. On the first start after
/// that upgrade this moves the old folder into `node/` whole: a fresh seed cannot write to the
/// channel the settings name, a granted writer's access lives in its writer core, and a founder
/// appending from an empty genesis core forks the core its peers hold. Returns the folder it moved,
/// or `None` when `storage_dir` is in use or no old folder clearly belongs to this account. Refuses,
/// moving nothing, an old folder a newer engine wrote: it would become the node's folder.
pub fn adopt_legacy_node_store(
    storage_dir: &Path,
    tracker: &str,
    master_seed: &str,
    mnemonic: &str,
) -> Result<Option<PathBuf>, String> {
    if storage_dir.file_name().is_none_or(|name| name != "node") || !is_unused_dir(storage_dir) {
        return Ok(None);
    }
    let stores = old_stores_beside(storage_dir);
    let Some(dir) = pick_legacy_store(stores, tracker, master_seed, mnemonic) else {
        return Ok(None);
    };
    crate::storage_format::assert_storage_format(&dir).map_err(|err| err.to_string())?;
    let moved = match std::fs::remove_dir(storage_dir) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err),
        _ => std::fs::rename(&dir, storage_dir),
    };
    match moved {
        Ok(()) => {
            eprintln!(
                "moved the old node store {} to {}",
                dir.display(),
                storage_dir.display()
            );
            Ok(Some(dir))
        }
        Err(err) => {
            eprintln!("moving the old node store {} failed: {err}", dir.display());
            Ok(None)
        }
    }
}

/// `openStartStorage(storageDir, names)`: a start's node folder, through the one storage gate. A
/// folder a newer engine wrote is refused before anything writes in it. Only then, for a start given
/// `names` (its settings' account, if any: tracker, master seed, phrase), does an old store move in.
pub fn open_start_storage(
    storage_dir: &Path,
    names: Option<(&str, &str, &str)>,
) -> Result<(), String> {
    crate::storage_format::open_storage_folder(storage_dir, || match names {
        Some((tracker, master_seed, mnemonic)) => {
            adopt_legacy_node_store(storage_dir, tracker, master_seed, mnemonic).map(drop)
        }
        None => Ok(()),
    })
}

/// A missing folder, or an empty directory that is not a link.
fn is_unused_dir(dir: &Path) -> bool {
    match std::fs::symlink_metadata(dir) {
        Err(err) => err.kind() == std::io::ErrorKind::NotFound,
        Ok(stat) if !stat.is_dir() => false,
        Ok(_) => match std::fs::read_dir(dir) {
            Ok(mut entries) => entries.next().is_none(),
            Err(err) => {
                eprintln!("reading {} failed: {err}", dir.display());
                false
            }
        },
    }
}

/// The account the start names, as `(channel, seed)`: its channel (the tracker, else the channel of
/// its seed) and the seed the node will load (the master seed, else the recovery phrase's). Both
/// empty when it names none; `None` when a name is not valid, so no old folder moves for it.
fn named_account(tracker: &str, master_seed: &str, mnemonic: &str) -> Option<(String, String)> {
    let key = js_trim(tracker).to_lowercase();
    if !key.is_empty() && !is_hex64(&key) {
        return None;
    }
    let mut seed = js_trim(master_seed).to_lowercase();
    if !seed.is_empty() && !is_hex64(&seed) {
        return None;
    }
    if seed.is_empty() {
        let phrase = crate::mnemonic::normalize_mnemonic(mnemonic);
        if !phrase.is_empty() {
            if !crate::mnemonic::validate_mnemonic(&phrase) {
                return None;
            }
            let mut raw = crate::mnemonic::mnemonic_to_master_seed(&phrase).ok()?;
            seed = hex_encode(&raw);
            zeroize::Zeroize::zeroize(&mut raw);
        }
    }
    let channel = if !key.is_empty() {
        key
    } else if !seed.is_empty() {
        channel_key_of(&seed)?
    } else {
        String::new()
    };
    Some((channel, seed))
}

/// The old folder of the account the start names: the folder named after its channel, as builds
/// before #769 named it, or else the only one whose identity owns that channel. When the start
/// names no account, the only old folder that holds an identity. Never a folder whose saved seed
/// the start's seed would replace.
fn pick_legacy_store(
    stores: Vec<PathBuf>,
    tracker: &str,
    master_seed: &str,
    mnemonic: &str,
) -> Option<PathBuf> {
    let (channel, mut seed) = named_account(tracker, master_seed, mnemonic)?;
    let dir = find_legacy_store(stores, &channel);
    let refused = dir
        .as_deref()
        .is_some_and(|dir| !seed.is_empty() && !keeps_seed(dir, &seed));
    zeroize::Zeroize::zeroize(&mut seed);
    if refused {
        if let Some(dir) = &dir {
            eprintln!(
                "not moving the old node store {}: it holds another account's seed",
                dir.display()
            );
        }
        return None;
    }
    dir
}

fn find_legacy_store(stores: Vec<PathBuf>, owner: &str) -> Option<PathBuf> {
    let only = |mut found: Vec<PathBuf>| (found.len() == 1).then(|| found.remove(0));
    if !owner.is_empty() {
        if let Some(named) = stores
            .iter()
            .find(|dir| dir.file_name().is_some_and(|name| name == owner))
        {
            return Some(named.clone());
        }
        return only(
            stores
                .into_iter()
                .filter(|dir| owns_channel(dir, owner))
                .collect(),
        );
    }
    only(
        stores
            .into_iter()
            .filter(|dir| dir.join("identity.json").exists() || dir.join("vault.enc").exists())
            .collect(),
    )
}

fn is_node_store(dir: &Path) -> bool {
    if dir
        .file_name()
        .is_some_and(|name| name == "node" || name == "cast")
    {
        return false;
    }
    let is_dir = |path: &Path| std::fs::symlink_metadata(path).is_ok_and(|stat| stat.is_dir());
    is_dir(dir) && is_dir(&dir.join("corestore"))
}

/// The node loads the start's seed over the folder's own, so a folder keeps its account only when
/// it holds that same seed, a vault for the same channel, or no seed at all.
fn keeps_seed(dir: &Path, seed: &str) -> bool {
    let legacy = read_legacy_identity(dir);
    if !legacy.errors.is_empty() {
        return false;
    }
    if dir.join("vault.enc").exists() {
        return !legacy.channel_key.is_empty()
            && channel_key_of(seed).as_deref() == Some(legacy.channel_key.as_str());
    }
    legacy.seed.is_empty() || legacy.seed == seed
}

fn owns_channel(dir: &Path, key: &str) -> bool {
    let legacy = read_legacy_identity(dir);
    if !legacy.errors.is_empty() {
        return false;
    }
    legacy.founded == key
        || legacy.channel_key == key
        || (!legacy.seed.is_empty() && channel_key_of(&legacy.seed).as_deref() == Some(key))
}

/// Imports the Discover follows a legacy folder holds into the active store; `true` only once every
/// follow is durably saved there (`importDiscoverFollows(dir)`).
pub type FollowsImporter = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// True only when the folder's saved identity proves it belongs to the active account: an equal
/// master seed or, when either seed is unknown (vaulted folder, locked node), an equal founded
/// channel. A missing, unreadable, or different identity is another account's.
async fn is_active_account_dir(shared: &Shared, dir: &Path) -> bool {
    let legacy = read_legacy_identity(dir);
    if !legacy.errors.is_empty() {
        return false;
    }
    let mut active_seed = lock(&shared.vault)
        .as_ref()
        .map(|vault| vault.master_seed_hex())
        .unwrap_or_default();
    let verdict = if !legacy.seed.is_empty() && !active_seed.is_empty() {
        Some(legacy.seed == active_seed)
    } else {
        None
    };
    zeroize::Zeroize::zeroize(&mut active_seed);
    if let Some(verdict) = verdict {
        return verdict;
    }
    let active_founded = shared
        .identity
        .lock()
        .await
        .as_ref()
        .map(|identity| identity.founded_key().to_ascii_lowercase())
        .unwrap_or_default();
    !legacy.founded.is_empty() && legacy.founded == active_founded
}

/// True when `dir` holds no Discover follows, or all of them were durably imported.
fn discover_follows_moved(dir: &Path, import: Option<&FollowsImporter>) -> bool {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            eprintln!("legacy discover follows check failed: {err}");
            return false;
        }
    };
    let mut found = false;
    for entry in entries {
        let name = match entry {
            Ok(entry) => entry.file_name(),
            Err(err) => {
                eprintln!("legacy discover follows check failed: {err}");
                return false;
            }
        };
        let name = name.to_string_lossy();
        let Some(rest) = name.strip_prefix("discover.") else {
            continue;
        };
        let Some(tail) = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("enc"))
        else {
            continue;
        };
        if tail.is_empty() {
            found = true;
        } else if tail.starts_with('.') {
            // A quarantined copy or an interrupted write cannot be imported, so the folder stays.
            return false;
        }
    }
    !found || import.is_some_and(|import| import(dir))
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
    /// The announce that now lists the copy.
    Copied(Value),
    /// The announce's blob core does not hold every block locally, so nothing was copied; the
    /// dir must not be certified complete (or reclaimed) on the strength of this entry.
    Incomplete,
}

#[derive(Default)]
struct LegacyDirReport {
    copied: u64,
    skipped: u64,
    locked: u64,
    complete: bool,
    marked: bool,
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
        return Ok(CopyOutcome::Incomplete);
    };
    let Some(blob_key) = parse_hex32(&entry.blobs) else {
        return Ok(CopyOutcome::Incomplete);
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
        return Ok(CopyOutcome::Incomplete);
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
        .append(new_value.clone())
        .await
        .map_err(|error| error.to_string())?;
    if channel.local_length() <= before {
        return Err(format!(
            "copied entry {} did not land in destination channel",
            entry.id
        ));
    }
    Ok(CopyOutcome::Copied(new_value))
}

async fn copy_channel_ops(
    shared: &Shared,
    channel: &Channel,
    old_store: &Corestore,
    ops: &[Value],
    existing: &mut Listed,
) -> (u64, u64, u64, u64, Vec<String>) {
    let mut copied = 0u64;
    let mut skipped = 0u64;
    let mut locked = 0u64;
    let mut incomplete = 0u64;
    let mut failures = Vec::new();
    for op in ops {
        if closing(shared) {
            break;
        }
        if op.get("wrappedKey").is_some_and(js_truthy) {
            locked += 1;
            skipped += 1;
            continue;
        }
        if let Some(places) = existing.get(&entry_fingerprint(op)) {
            match holds_one_whole(shared, places).await {
                Ok(true) => {}
                Ok(false) => incomplete += 1,
                Err(reason) => failures.push(reason),
            }
            skipped += 1;
            continue;
        }
        match copy_entry_from_legacy_store(shared, channel, old_store, op).await {
            Ok(CopyOutcome::Copied(new_op)) => {
                list_entry(existing, &new_op);
                copied += 1;
            }
            Ok(CopyOutcome::Incomplete) => {
                skipped += 1;
                incomplete += 1;
            }
            Err(reason) => failures.push(reason),
        }
    }
    (copied, skipped, locked, incomplete, failures)
}

/// `migrateLegacyDir`: copies locally held public videos from a distinct legacy storage folder
/// into the running store and channel, then writes `.migrated-to-<primary[0..16]>` on clean run.
/// A folder whose own format this engine cannot read (a newer engine's, or an unreadable marker)
/// is kept as found, like another account's folder: never scanned, marked or deleted.
async fn migrate_legacy_dir(
    shared: &Shared,
    channel: &Channel,
    legacy_dir: &Path,
    existing: &mut Listed,
    migrated: &mut Vec<[u8; 32]>,
    force: bool,
) -> Result<LegacyDirReport, String> {
    // A bad path (e.g. ENOTDIR) must fail the scan, not look like a readable folder
    // whose format we intentionally leave alone. Probe metadata before reading any state.
    let cs_dir = legacy_dir.join("corestore");
    let has_store = path_exists(&cs_dir)
        .map_err(|error| format!("inspecting legacy store {}: {error}", cs_dir.display()))?;
    if let Err(err) = crate::storage_format::assert_storage_format(legacy_dir) {
        eprintln!(
            "legacy folder {} kept as found: {err}",
            legacy_dir.display()
        );
        return Ok(LegacyDirReport::default());
    }
    let primary = channel.primary_key();
    let marker = legacy_dir.join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    if !force
        && path_exists(&marker)
            .map_err(|error| format!("inspecting migration marker {}: {error}", marker.display()))?
        && let Some((locked, holds_active)) = read_migration_marker(&marker, &primary)
    {
        return Ok(LegacyDirReport {
            locked,
            complete: !holds_active,
            marked: true,
            ..LegacyDirReport::default()
        });
    }
    // Unversioned, ill-typed or unproven marker: fall through and rescan before any reclaim.
    if !has_store {
        return Ok(LegacyDirReport::default());
    }
    let legacy = read_legacy_identity(legacy_dir);
    legacy.check()?;
    let founded: Vec<String> = std::iter::once(&legacy.founded)
        .chain(&legacy.former_founded)
        .cloned()
        .collect();
    let old_store = Corestore::open_with_options(
        &cs_dir,
        hypercore::storage::StoreOptions {
            wal: !shared.storage.worklet(),
            ..Default::default()
        },
    )
    .map_err(|error| error.to_string())?;

    let mut probe_error: Option<String> = None;
    let holds_active = match parse_hex32(&primary) {
        Some(key) => {
            let disc = hypercore::crypto::discovery_key(&key);
            match old_store.store().get_infos(
                &[disc],
                hypercore::storage::InfoOptions {
                    auth: false,
                    head: true,
                    hints: false,
                },
            ) {
                Ok(infos) => infos
                    .into_iter()
                    .next()
                    .flatten()
                    .and_then(|info| info.head)
                    .is_some_and(|head| head.length > 0),
                // Fail closed: a probe we could not read must not certify the dir reclaimable.
                Err(error) => {
                    probe_error = Some(format!(
                        "inspecting active-channel metadata in {} failed: {error}",
                        legacy_dir.display()
                    ));
                    true
                }
            }
        }
        None => false,
    };

    let mut copied = 0u64;
    let mut skipped = 0u64;
    let mut locked = 0u64;
    let mut incomplete = 0u64;
    let mut failures = Vec::new();
    if let Some(error) = probe_error {
        failures.push(error);
    }
    let mut failed_channels = HashSet::new();
    let mut store_unreadable = false;
    match discover_candidate_channels(&old_store, &founded, &primary).await {
        Ok(candidates) => {
            for (ns, key) in candidates {
                if closing(shared) {
                    break;
                }
                let Ok(ops) = read_channel_announces(&old_store.namespace(&ns), key).await else {
                    failed_channels.insert(key);
                    failures.push(format!(
                        "legacy channel {} in {} could not be read",
                        hex_encode(&key),
                        legacy_dir.display()
                    ));
                    continue;
                };
                let (c, s, l, inc, channel_failures) =
                    copy_channel_ops(shared, channel, &old_store, &ops, existing).await;
                copied += c;
                skipped += s;
                locked += l;
                incomplete += inc;
                if channel_failures.is_empty() && inc == 0 && l == 0 {
                    if !closing(shared) {
                        migrated.push(key);
                    }
                } else {
                    failed_channels.insert(key);
                    failures.extend(channel_failures);
                }
            }
        }
        Err(error) => {
            store_unreadable = true;
            failures.push(format!(
                "discovering channels in {} failed: {error}",
                legacy_dir.display()
            ));
        }
    }
    old_store.close().await;

    let mut complete = false;
    let mut marked = false;
    // Certify a dir only when every entry was copied or a benign skip: locked (private) entries,
    // incomplete local blobs and errors all leave the dir unmarked so the next run rescans it.
    if !closing(shared) && failures.is_empty() && incomplete == 0 && locked == 0 {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let payload = serde_json::json!({
            "version": MIGRATION_MARKER_VERSION,
            "to": primary,
            "at": now_ms,
            "copied": copied,
            "locked": locked,
            "holdsActive": holds_active,
            "unmigrated": incomplete,
        });
        let mut bytes = payload.to_string();
        bytes.push('\n');
        match write_json_state(&marker, bytes.as_bytes()) {
            Ok(()) => {
                marked = true;
                complete = !holds_active;
            }
            Err(error) => failures.push(format!(
                "writing migration marker {} failed: {}",
                marker.display(),
                error.message()
            )),
        }
    }
    Ok(LegacyDirReport {
        copied,
        skipped,
        locked,
        complete,
        marked,
        failures,
        failed_channels,
        store_unreadable,
    })
}

/// Reads a current migration marker written for `primary`. `None` means the marker is unversioned
/// or older, unreadable, unparseable, missing or ill-typed in a safety field, written
/// for a different destination, or carries no `unmigrated: 0`: the caller must rescan the legacy
/// dir instead of trusting it. Version-2 markers were also written when the library only listed a
/// title without its bytes, so only a marker that proves every entry is held here may excuse a
/// rescan or authorize a reclaim.
fn read_migration_marker(marker: &Path, primary: &str) -> Option<(u64, bool)> {
    let raw = std::fs::read_to_string(marker).ok()?;
    let parsed = serde_json::from_str::<Value>(&raw).ok()?;
    if parsed.get("version").and_then(Value::as_u64) != Some(MIGRATION_MARKER_VERSION) {
        return None;
    }
    if parsed.get("to").and_then(Value::as_str) != Some(primary) {
        return None;
    }
    let locked = parsed.get("locked")?.as_u64().filter(|n| *n < 1 << 53)?;
    let holds_active = parsed.get("holdsActive").and_then(Value::as_bool)?;
    if parsed.get("unmigrated").and_then(Value::as_u64) != Some(0) {
        return None;
    }
    Some((locked, holds_active))
}

/// `holdsSavedFiles(dir)`: files the user saved that the migrator does not copy, which are
/// downloads kept from other channels and staged files. True as well when that cannot be read, so
/// the folder stays.
fn holds_saved_files(dir: &Path) -> bool {
    let probe = || -> std::io::Result<bool> {
        for list in ["pins.json", "kept-copies.json"] {
            let path = dir.join(list);
            if path.try_exists()?
                && serde_json::from_slice::<Value>(&std::fs::read(&path)?)?
                    .as_array()
                    .is_none_or(|rows| !rows.is_empty())
            {
                return Ok(true);
            }
        }
        let staging = dir.join("staging");
        Ok(staging.try_exists()? && holds_staged_file(&staging)?)
    };
    probe().unwrap_or_else(|error| {
        eprintln!(
            "legacy folder {} kept, its saved files are unreadable: {error}",
            dir.display()
        );
        true
    })
}

/// Whether `dir` holds a file other than the notes a mirror writes beside an album.
fn holds_staged_file(dir: &Path) -> std::io::Result<bool> {
    for item in std::fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name();
        let found = if item.file_type()?.is_dir() {
            holds_staged_file(&item.path())?
        } else {
            name != ALBUM_PIN && name != MIRRORED_LIST
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Copies owned media out of pre-unification legacy store folders, then deletes each folder whose
/// copy completed with nothing private or saved left behind and no overlap with the active or
/// protected folders (`reclaimLegacyStorage`). A folder of another or unproven account is never
/// deleted and its follows are never imported; a folder holding Discover follows goes only after
/// `import_follows` saved every one of them in the active store.
pub async fn reclaim_legacy_storage(
    shared: Arc<Shared>,
    legacy_dirs: Vec<String>,
    protect_dirs: Vec<String>,
    import_follows: Option<FollowsImporter>,
) -> Result<ReclaimLegacyStorageResult, String> {
    let res = migrate_local_library(
        Arc::clone(&shared),
        MigrateOptions {
            legacy_dirs: legacy_dirs.clone(),
            cleanup_ghosts: true,
            force: false,
        },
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
    let primary = shared
        .channel
        .get()
        .map(|c| c.primary_key())
        .unwrap_or_default();
    let marker_name = format!(".migrated-to-{}", primary.get(..16).unwrap_or(&primary));

    // Only the caller's directories can be removed, and only with a current, safe marker for this
    // destination: current version, `to == primary`, `locked == 0`, `holdsActive == false`, and
    // `unmigrated == 0`. A concurrent migration can return a shared result for a different set of
    // directories, so a scan result alone never authorizes removal, and an incomplete scan blocks
    // it.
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
        let scan = res
            .dirs
            .iter()
            .find(|entry| resolve(Path::new(&entry.dir)) == dir);
        // A shared scan may not cover this folder, so its own format is checked here as well.
        if closing(&shared)
            || crate::storage_format::assert_storage_format(&dir).is_err()
            || scan.is_some_and(|entry| !entry.complete || entry.locked > 0)
            || read_migration_marker(&dir.join(&marker_name), &primary) != Some((0, false))
            || !is_active_account_dir(&shared, &dir).await
            || holds_saved_files(&dir)
            || !discover_follows_moved(&dir, import_follows.as_ref())
        {
            kept += 1;
            continue;
        }
        let bytes = super::safe_dir_scan::safe_dir_stats(&dir, 12).bytes;
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {
                removed += 1;
                freed_bytes = freed_bytes.saturating_add(bytes);
            }
            Err(_) => {
                kept += 1;
            }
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

    /// App #878 (`test/legacy-node-store.test.js`, "without a channel folder, only the old folder
    /// of this account moves"): the start's seed, phrase or tracker picks the one old folder that
    /// belongs to it, and an unproven account's folder stays.
    #[test]
    fn only_the_old_folder_of_this_account_moves_into_node() {
        const SEED_A: &str = "abababababababababababababababababababababababababababababababab";
        const SEED_B: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
        const SEED_C: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";
        const PHRASE: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
        let followed_key = "12".repeat(32);
        let phrase_folder_key = "34".repeat(32);
        let root = tempfile::tempdir().expect("tempdir");
        let trackers = root.path().join("trackers");
        let old_store =
            |name: &str, identity: serde_json::Value, vault: Option<serde_json::Value>| {
                let dir = trackers.join(name);
                std::fs::create_dir_all(dir.join("corestore")).expect("store dir");
                std::fs::write(dir.join("identity.json"), identity.to_string()).expect("identity");
                if let Some(vault) = vault {
                    std::fs::write(dir.join("vault.enc"), vault.to_string()).expect("vault");
                }
                dir
            };
        let seeded = |seed: &str| serde_json::json!({ "masterSeed": seed, "founded": "" });
        let node_dir = root.path().join("node");
        let adopt = |tracker: &str, seed: &str, phrase: &str| {
            adopt_legacy_node_store(&node_dir, tracker, seed, phrase).expect("no newer folder")
        };
        let clear_node = || std::fs::remove_dir_all(&node_dir).expect("remove node/");

        let a = old_store("channels-v2", seeded(SEED_A), None);
        // A start that names another account never takes the one old folder.
        assert_eq!(adopt("", "", PHRASE), None);
        assert_eq!(adopt("", SEED_B, ""), None);
        assert_eq!(adopt("", "", "not a valid phrase"), None);
        // A store that is not node/ never takes an old folder.
        assert_eq!(
            adopt_legacy_node_store(&root.path().join("peer"), "", "", ""),
            Ok(None)
        );
        assert!(a.exists());

        let phrase_seed =
            hex_encode(&crate::mnemonic::mnemonic_to_master_seed(PHRASE).expect("seed"));
        let linked = old_store("linked", seeded(&phrase_seed), None);
        let vaulted_key = channel_key_of(SEED_C).expect("channel of SEED_C");
        let vaulted = old_store(
            "default",
            seeded(""),
            Some(serde_json::json!({
                "v": 1, "nonce": "0".repeat(48), "ct": "sealed", "founded": "",
                "channelKey": vaulted_key,
            })),
        );

        // Several accounts and nothing to choose by: no folder moves.
        assert_eq!(adopt("", "", ""), None);
        assert!(a.exists() && linked.exists() && vaulted.exists());

        // The recovery phrase names the account, not the folder.
        assert_eq!(adopt("", "", PHRASE), Some(linked.clone()));
        assert!(node_dir.join("corestore").exists());
        clear_node();

        // A vaulted folder keeps its seed encrypted; its vault header names the channel.
        assert_eq!(adopt(&vaulted_key, SEED_B, ""), None);
        assert!(vaulted.exists());
        assert_eq!(adopt(&vaulted_key, SEED_C, ""), Some(vaulted.clone()));
        clear_node();

        // The node loads the start's seed over the folder's own, so a folder with another seed
        // stays.
        let followed = old_store(&followed_key, seeded(SEED_A), None);
        assert_eq!(adopt(&followed_key, SEED_B, ""), None);
        assert_eq!(adopt(&followed_key, "", PHRASE), None);
        assert!(followed.exists());
        // Older builds saved the recovery phrase itself; its seed counts as the folder's seed.
        let phrase_only = old_store(
            &phrase_folder_key,
            serde_json::json!({ "mnemonic": PHRASE }),
            None,
        );
        assert_eq!(adopt(&phrase_folder_key, SEED_B, ""), None);
        assert_eq!(adopt(&phrase_folder_key, "", PHRASE), Some(phrase_only));
        clear_node();
        // A granted writer follows a channel that its own seed does not derive.
        assert_eq!(adopt(&followed_key, SEED_A, ""), Some(followed));
        clear_node();

        // With one old account left, it moves when the start names no account.
        assert_eq!(adopt("", "", ""), Some(a));
    }

    #[test]
    fn legacy_dirs_skip_self_duplicates_markers_and_folders_without_a_store() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("app");
        let legacy = root.path().join("default");
        let marked = root.path().join("channels-v2");
        let empty = root.path().join("linked");
        for dir in [&storage, &legacy, &marked] {
            std::fs::create_dir_all(dir.join("corestore")).expect("store dir");
        }
        std::fs::create_dir_all(&empty).expect("empty dir");
        let primary = "ab".repeat(32);
        // A valid version-2 marker for *this* destination excuses the dir from a fresh scan.
        std::fs::write(
            marked.join(format!(".migrated-to-{}", "ab".repeat(8))),
            serde_json::json!({
                "version": 3, "to": primary, "locked": 0, "holdsActive": false, "unmigrated": 0
            })
            .to_string(),
        )
        .expect("marker");
        let dirs: Vec<String> = [&storage, &legacy, &legacy, &marked, &empty]
            .iter()
            .map(|dir| dir.display().to_string())
            .chain([String::new(), format!("{}/../default", empty.display())])
            .collect();

        let needing = legacy_dirs_needing_copy(&storage, &primary, &dirs, false);
        assert_eq!(needing, vec![legacy.display().to_string()]);
        let forced = legacy_dirs_needing_copy(&storage, &primary, &dirs, true);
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
            serde_json::json!({
                "version": 3, "to": "cd".repeat(32), "locked": 0, "holdsActive": false,
                "unmigrated": 0
            })
            .to_string(),
        )
        .expect("wrong marker");
        let rescanned =
            legacy_dirs_needing_copy(&storage, &primary, &[wrong.display().to_string()], false);
        assert_eq!(rescanned, vec![wrong.display().to_string()]);

        // A version-2 marker with no `unmigrated: 0` may have been written after a blob was
        // skipped, so it is rescanned too.
        std::fs::write(
            wrong.join(format!(".migrated-to-{}", "ab".repeat(8))),
            serde_json::json!({"version": 3, "to": primary, "locked": 0, "holdsActive": false})
                .to_string(),
        )
        .expect("unproven marker");
        let rescanned_unproven =
            legacy_dirs_needing_copy(&storage, &primary, &[wrong.display().to_string()], false);
        assert_eq!(rescanned_unproven, vec![wrong.display().to_string()]);

        // An unversioned pre-fix marker is also rescanned, never skipped.
        std::fs::write(wrong.join(format!(".migrated-to-{}", "ab".repeat(8))), "{}")
            .expect("unversioned marker");
        let rescanned_old =
            legacy_dirs_needing_copy(&storage, &primary, &[wrong.display().to_string()], false);
        assert_eq!(rescanned_old, vec![wrong.display().to_string()]);

        // A non-NotFound metadata error (ENOTDIR via `<regular_file>/legacy-store`) must be
        // retained so `migrate_legacy_dir` surfaces the I/O failure and blocks ghost cleanup.
        let regular_file = root.path().join("not-a-directory");
        std::fs::write(&regular_file, b"file").expect("write blocker file");
        let unreadable = regular_file.join("legacy-store");
        let with_unreadable = legacy_dirs_needing_copy(
            &storage,
            &primary,
            &[
                empty.display().to_string(),
                unreadable.display().to_string(),
            ],
            false,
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
    fn migration_marker_requires_the_current_version_and_destination() {
        let dir = tempfile::tempdir().expect("tempdir");
        let marker = dir.path().join(".migrated-to-abcd");
        let primary = "ab".repeat(32);

        // An unversioned pre-fix marker must not be trusted: it triggers a fresh scan.
        std::fs::write(&marker, "{}").expect("write unversioned marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // A current marker for this destination that proves every entry was copied is trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":3,"to":primary,"locked":1,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write versioned marker");
        assert_eq!(read_migration_marker(&marker, &primary), Some((1, false)));

        // A marker for a different destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":3,"to":"cd".repeat(32),"locked":0,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write wrong-destination marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // A marker with no destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":3,"locked":0,"holdsActive":false}).to_string(),
        )
        .expect("write missing-to marker");
        assert!(read_migration_marker(&marker, &primary).is_none());

        // Absent or ill-typed safety fields are never trusted: no silent 0/false default. A marker
        // with no `unmigrated: 0` (as older builds wrote after skipping a blob that was not held
        // whole) or one that names uncopied entries is not trusted either.
        for incomplete in [
            serde_json::json!({"version":3,"to":primary,"holdsActive":false,"unmigrated":0}),
            serde_json::json!({"version":3,"to":primary,"locked":0,"unmigrated":0}),
            serde_json::json!({"version":3,"to":primary,"locked":"0","holdsActive":false,"unmigrated":0}),
            serde_json::json!({"version":3,"to":primary,"locked":0,"holdsActive":"false","unmigrated":0}),
            serde_json::json!({"version":3,"to":primary,"locked":0,"holdsActive":false}),
            serde_json::json!({"version":3,"to":primary,"locked":0,"holdsActive":false,"unmigrated":1}),
            serde_json::json!({"version":3,"to":primary,"locked":0,"holdsActive":false,"unmigrated":"0"}),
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

    fn read_founded_from_dir(dir: &Path) -> Result<String, String> {
        let legacy = read_legacy_identity(dir);
        legacy.check().map(|()| legacy.founded.clone())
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
