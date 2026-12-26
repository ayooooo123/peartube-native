//! The local-library migrator (`createMigrator`, `src/node/migrate.js`). After a device founds or
//! links an account, the videos it published under a previous channel of the same store (the
//! TV's `channel:guest`, the legacy `tracker` channel, or a channel it founded) move into the
//! running channel with no byte copied, videos in distinct legacy storage folders are streamed and
//! verified into the running store, and those channels' ghost sources go.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared as SharedRun};
use hypercore::{GetOptions as HypercoreGetOptions, Session};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWriteExt};

use super::PutSource;
use super::account::probe_local;
use super::api::{Blob, PutMeta};
use super::blobs::{BlobsError, announce_from_op};
use super::channel::{Channel, open_channel_announces, read_channel_announces};
use super::core::Shared;
use super::meta_helpers::parse_hex32;
use crate::app_settings::js_truthy;
use crate::cast::disk::free_disk_bytes_or_unbounded;
use crate::external::store::{find_quarantine_backup, write_json_state};
use crate::protocol::{decode_op, hex_encode, is_hex64, js_trim};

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

/// Per-legacy-folder migration outcome.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyDirMigration {
    pub dir: String,
    /// The folder's marker says that its copy finished.
    pub complete: bool,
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

/// Outcome of `reclaimLegacyStorage`. No folder is ever deleted, so `removed` and `freed_bytes`
/// are 0; `kept` and `kept_bytes` tell what stays on disk.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReclaimLegacyStorageResult {
    pub migrated: u64,
    pub removed: u64,
    pub freed_bytes: u64,
    pub kept: u64,
    pub kept_bytes: u64,
}

/// The running `migrateLocalLibrary` (`inflight`): a call while it runs gets its result.
pub type MigrateRun = SharedRun<BoxFuture<'static, Result<MigrateResult, String>>>;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn closing(shared: &Shared) -> bool {
    shared.closing.load(Ordering::Acquire)
}

/// `MIGRATION_MARKER_VERSION`. 3: the marker also exists while a copy is unfinished, and a
/// finished one can name titles it could not copy.
const MIGRATION_MARKER_VERSION: u64 = 3;

/// `Number.MAX_SAFE_INTEGER`: the largest count the app's `readMarker` accepts
/// (`Number.isSafeInteger`). A larger number proves nothing there, so this side rescans too.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// `COPY_FREE_MARGIN`: space a copy leaves free. The store still needs room for its log and its
/// compaction.
const COPY_FREE_MARGIN: u64 = 512 * 1024 * 1024;

/// Maximum local writer oplog blocks scanned when checking a changed legacy v2 marker.
const MAX_V2_LOG_BLOCKS: u64 = 100_000;

/// One regular file entry inside `<old>/corestore` for the cross-engine store stamp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreStampEntry {
    pub rel: String,
    pub size: u64,
    pub mtime_ms: i64,
}

/// Snapshot of `<old>/corestore` regular files (`readStoreStamp`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreStamp {
    pub hash: String,
    pub max_mtime_ms: i64,
}

/// Cross-engine SHA-256 over sorted `<rel>\0<size>\0<mtimeMs>\n` lines (`hashStoreEntries`).
pub fn hash_store_entries(entries: &[StoreStampEntry]) -> String {
    let mut sorted = entries.to_vec();
    sorted.sort_by(|a, b| a.rel.as_bytes().cmp(b.rel.as_bytes()));
    let mut hasher = Sha256::new();
    for entry in &sorted {
        hasher.update(format!("{}\0{}\0{}\n", entry.rel, entry.size, entry.mtime_ms).as_bytes());
    }
    hex_encode(&hasher.finalize())
}

fn system_time_to_mtime_ms(time: SystemTime) -> Option<i64> {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).ok(),
        Err(err) => {
            let ms = i64::try_from(err.duration().as_millis()).ok()?;
            ms.checked_neg()
        }
    }
}

fn collect_store_entries(base: &Path, prefix: &str, out: &mut Vec<StoreStampEntry>) -> Option<()> {
    let entries = std::fs::read_dir(base).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        let name = entry.file_name().into_string().ok()?;
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path).ok()?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_store_entries(&path, &rel, out)?;
        } else if meta.is_file() {
            let mtime_ms = system_time_to_mtime_ms(meta.modified().ok()?)?;
            out.push(StoreStampEntry {
                rel,
                size: meta.len(),
                mtime_ms,
            });
        }
    }
    Some(())
}

/// Cheap regular-file fingerprint of `<dir>/corestore` (`readStoreStamp`). Any I/O error returns
/// `None` so callers rescan rather than trusting a partial read.
pub fn read_store_stamp(dir: &Path) -> Option<StoreStamp> {
    let cs_dir = dir.join("corestore");
    let mut entries = Vec::new();
    collect_store_entries(&cs_dir, "", &mut entries)?;
    let max_mtime_ms = entries.iter().map(|e| e.mtime_ms).max().unwrap_or(0);
    Some(StoreStamp {
        hash: hash_store_entries(&entries),
        max_mtime_ms,
    })
}

/// What a copy run of an old folder reported.
struct CopyResult {
    copied: u64,
    locked: u64,
    unmigrated: u64,
    missing: Vec<Value>,
}

/// What the copy of an old folder into the channel `to` has done, saved in that folder
/// (`readMarker`). `titles` is kept in every marker state so a rescan never brings back a title
/// the user deleted. `finished` is true only when `unmigrated == 0` and the folder's `corestore`
/// has not changed since the marker was written. `follows`: its Discover follows were imported.
struct Marker {
    path: PathBuf,
    to: String,
    result: Option<CopyResult>,
    store: Option<String>,
    titles: BTreeSet<String>,
    follows: bool,
    finished: bool,
    legacy_v2: bool,
}

impl Marker {
    /// A damaged marker, an unfinished or retryable marker, or one whose old store changed since
    /// the marker was written means a new scan.
    fn read(dir: &Path, to: &str) -> Self {
        let mut marker = Self {
            path: dir.join(format!(".migrated-to-{}", to.get(..16).unwrap_or(to))),
            to: to.to_owned(),
            result: None,
            store: None,
            titles: BTreeSet::new(),
            follows: false,
            finished: false,
            legacy_v2: false,
        };
        let saved = match std::fs::read(&marker.path) {
            Ok(raw) => serde_json::from_slice::<Value>(&raw).map_err(|error| error.to_string()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return marker,
            Err(error) => Err(error.to_string()),
        };
        let saved = match saved {
            Ok(saved) => saved,
            Err(error) => {
                eprintln!("migration marker read failed; rescanning: {error}");
                return marker;
            }
        };
        if saved.get("to").and_then(Value::as_str) != Some(to) {
            return marker;
        }
        let number = |field: &str| saved.get(field).and_then(Value::as_u64);
        let rows = |field: &str| saved.get(field).and_then(Value::as_array);
        let current = number("version") == Some(MIGRATION_MARKER_VERSION);
        if current && let Some(titles) = rows("titles") {
            marker.titles = titles
                .iter()
                .filter_map(|title| title.as_str().map(str::to_owned))
                .collect();
        }
        marker.follows = current && saved.get("follows").and_then(Value::as_bool) == Some(true);
        let unmigrated = number("unmigrated").filter(|count| *count <= MAX_SAFE_INTEGER);
        if current && let Some(unmigrated) = unmigrated {
            let saved_store = saved
                .get("store")
                .and_then(Value::as_str)
                .filter(|s| is_hex64(s))
                .map(str::to_ascii_lowercase);
            marker.result = Some(CopyResult {
                copied: number("copied").unwrap_or(0),
                locked: number("locked").unwrap_or(0),
                unmigrated,
                missing: rows("missing").cloned().unwrap_or_default(),
            });
            marker.store = saved_store.clone();
            if unmigrated == 0
                && let (Some(want), Some(stamp)) = (saved_store.as_deref(), read_store_stamp(dir))
                && stamp.hash == want
            {
                marker.finished = true;
            }
        } else if number("version") == Some(2) && unmigrated == Some(0) {
            let saved_at = number("at").filter(|at| *at <= MAX_SAFE_INTEGER);
            let unchanged = matches!(
                (saved_at, read_store_stamp(dir)),
                (Some(at), Some(stamp)) if stamp.max_mtime_ms <= at as i64
            );
            if unchanged {
                marker.result = Some(CopyResult {
                    copied: number("copied").unwrap_or(0),
                    locked: number("locked").unwrap_or(0),
                    unmigrated: 0,
                    missing: rows("missing").cloned().unwrap_or_default(),
                });
                marker.finished = true;
            } else {
                marker.legacy_v2 = true;
            }
        }
        marker
    }

    fn save(&self) -> Result<(), String> {
        let at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut saved = serde_json::json!({
            "version": MIGRATION_MARKER_VERSION,
            "to": self.to.as_str(),
            "at": at,
            "titles": self.titles,
        });
        if let Some(result) = &self.result {
            saved["copied"] = result.copied.into();
            saved["locked"] = result.locked.into();
            saved["unmigrated"] = result.unmigrated.into();
            saved["missing"] = Value::Array(result.missing.clone());
            if result.unmigrated == 0
                && let Some(store) = &self.store
            {
                saved["store"] = store.as_str().into();
            }
        }
        if self.follows {
            saved["follows"] = true.into();
        }
        write_json_state(&self.path, format!("{saved}\n").as_bytes()).map_err(|error| {
            format!(
                "writing migration marker {} failed: {}",
                self.path.display(),
                error.message()
            )
        })
    }
}

/// Whether `dir` holds a finished marker for `primary` whose store stamp matches (`Marker::read`).
pub(crate) fn is_marker_finished(dir: &Path, primary: &str) -> bool {
    Marker::read(dir, primary).finished
}

/// `RECLAIM_HISTORY_FILE`: the marker's own history, kept beside the active store. The marker lives
/// in the old folder, which can refuse the write; this copy is then what stops a later start from
/// copying a deleted title back, or from importing a folder's follows again. Written only when the
/// marker write failed.
const RECLAIM_HISTORY_FILE: &str = ".reclaim-history.json";

/// `readReclaimHistory`: the titles and imported folders a refused marker write left beside the
/// active store. A file of another version, or one for another channel, is ignored.
fn read_reclaim_history(storage: &Path, to: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let saved = match std::fs::read(storage.join(RECLAIM_HISTORY_FILE)) {
        Ok(raw) => serde_json::from_slice::<Value>(&raw).map_err(|error| error.to_string()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return (BTreeSet::new(), BTreeSet::new());
        }
        Err(error) => Err(error.to_string()),
    };
    let saved = match saved {
        Ok(saved) => saved,
        Err(error) => {
            eprintln!("reclaim history read failed; ignoring it: {error}");
            return (BTreeSet::new(), BTreeSet::new());
        }
    };
    if saved.get("version").and_then(Value::as_u64) != Some(1)
        || saved.get("to").and_then(Value::as_str) != Some(to)
    {
        return (BTreeSet::new(), BTreeSet::new());
    }
    let strings = |field: &str| {
        saved
            .get(field)
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| row.as_str().map(str::to_owned))
                    .collect::<BTreeSet<String>>()
            })
            .unwrap_or_default()
    };
    (strings("titles"), strings("follows"))
}

/// `saveMarkerOrHistory`: the marker first. When the old folder refuses that write, the same
/// history is kept beside the active store instead, so a later start still knows the titles that
/// were in the library and whose follows were imported. The marker's error is returned either way.
fn save_marker_or_history(
    marker: &Marker,
    storage: &Path,
    keep_titles: &BTreeSet<String>,
    keep_follows: &[PathBuf],
) -> Result<(), String> {
    match marker.save() {
        Ok(()) => Ok(()),
        Err(error) => {
            let (mut titles, mut follows) = read_reclaim_history(storage, &marker.to);
            titles.extend(keep_titles.iter().cloned());
            follows.extend(keep_follows.iter().map(|dir| dir.display().to_string()));
            let at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let saved = serde_json::json!({
                "version": 1,
                "to": marker.to,
                "at": at,
                "titles": titles.into_iter().collect::<Vec<String>>(),
                "follows": follows.into_iter().collect::<Vec<String>>(),
            });
            if let Err(write) = write_json_state(
                &storage.join(RECLAIM_HISTORY_FILE),
                format!("{saved}\n").as_bytes(),
            ) {
                eprintln!("reclaim history not saved: {}", write.message());
            }
            Err(error)
        }
    }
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
                    failures.extend(report.failures);
                    dirs.push(LegacyDirMigration {
                        dir: dir.clone(),
                        complete: report.complete,
                    });
                }
                Err(error) => {
                    failures.push(format!("legacy folder {dir}: {error}"));
                    dirs.push(LegacyDirMigration {
                        dir: dir.clone(),
                        complete: false,
                    });
                }
            }
        }
    }
    // Ghost sources must survive any run that did not finish clean: an unreadable store, an
    // unread channel, a copy failure, or a closing node all leave their sources in place.
    let clean_migrated: Vec<[u8; 32]> =
        if closing(shared) || !unread.is_empty() || !failures.is_empty() {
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

struct Candidate {
    ns: String,
    key: [u8; 32],
    /// This device made the channel. An older build also kept the channel of another person under
    /// `tracker`.
    own: bool,
}

/// `discoverCandidateChannels(store, foundedKeys, primaryKey)`: the channels this device founded
/// (the current one and those it replaced), the legacy `tracker` channel and the guest channel,
/// each when it holds blocks and is not the running one.
async fn discover_candidate_channels(
    store: &Corestore,
    founded_keys: &[String],
    primary: &str,
) -> Result<Vec<Candidate>, String> {
    fn add(found: &mut Vec<Candidate>, primary: &str, ns: &str, key: [u8; 32], own: bool) {
        if hex_encode(&key) != primary && !found.iter().any(|seen| seen.key == key) {
            let ns = ns.to_owned();
            found.push(Candidate { ns, key, own });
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
        if found.iter().any(|seen: &Candidate| seen.key == founded_key) {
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
                add(&mut found, primary, &ns, founded_key, true);
                break;
            }
        }
    }

    let (local_hex, has_local, ref_hex) = probe_local(&store.namespace("tracker")).await?;
    let own = ref_hex.is_empty() || ref_hex == local_hex;
    let legacy_hex = if !ref_hex.is_empty() {
        ref_hex
    } else if has_local {
        local_hex
    } else {
        String::new()
    };
    if let Some(key) = parse_hex32(&legacy_hex) {
        add(&mut found, primary, "tracker", key, own);
    }

    let (guest_hex, guest_has_local, _) = probe_local(&store.namespace("channel:guest")).await?;
    if guest_has_local && let Some(key) = parse_hex32(&guest_hex) {
        add(&mut found, primary, "channel:guest", key, true);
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
    let sources = shared.sources.get();
    let followed: HashSet<String> = sources
        .map(|sources| sources.list(None))
        .unwrap_or_default()
        .into_iter()
        .map(|source| source.key)
        .collect();
    for Candidate { ns, key, own } in discover_candidate_channels(store, &founded, &primary).await?
    {
        if closing(shared) {
            break;
        }
        let hex = hex_encode(&key);
        let follows = followed.contains(&hex);
        // The follow already shows the titles of this channel.
        if !own && follows {
            continue;
        }
        // A second Autobee of an open channel waits for its writer lock until the source closes.
        let open = match sources.filter(|_| follows) {
            Some(sources) => sources.wake(&hex, true).await,
            None => None,
        };
        let read = match open {
            Some(bee) => open_channel_announces(&bee).await,
            None => read_channel_announces(&store.namespace(&ns), key).await,
        };
        let Ok(ops) = read else {
            failed_channels.insert(key);
            unread.push(hex_encode(&key));
            continue;
        };
        // `channelComplete` starts at `own`: only a channel this device made may lose its ghost
        // source. An entry this run did not copy — wrapped for another key, or one this store
        // cannot adopt — clears it, so `cleanupGhostSources` keeps the channel's follow.
        let mut complete = own;
        for op in ops {
            if closing(shared) {
                complete = false;
                break;
            }
            let fingerprint = entry_fingerprint(&op);
            if existing.contains(&fingerprint) {
                skipped += 1;
                continue;
            }
            if op.get("wrappedKey").is_some_and(js_truthy) {
                complete = false;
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
                complete = false;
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
            existing.insert(fingerprint);
            zero_copy += 1;
        }
        if complete && !closing(shared) {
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
/// of a finished copy unless `force`.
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
        let marker_check = if force {
            Ok(false)
        } else {
            let path = dir.join(&marker);
            match path_exists(&path) {
                Ok(false) => Ok(false),
                Ok(true) => Ok(Marker::read(&dir, primary).finished),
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
    let Some(parent) = storage_dir.parent() else {
        return Ok(None);
    };
    let Some(dir) = pick_legacy_store(&parent.join("trackers"), tracker, master_seed, mnemonic)
    else {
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
    trackers: &Path,
    tracker: &str,
    master_seed: &str,
    mnemonic: &str,
) -> Option<PathBuf> {
    let (channel, mut seed) = named_account(tracker, master_seed, mnemonic)?;
    let dir = find_legacy_store(trackers, &channel);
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

fn find_legacy_store(trackers: &Path, owner: &str) -> Option<PathBuf> {
    let entries = match std::fs::read_dir(trackers) {
        Ok(entries) => entries,
        Err(err) => {
            if err.kind() != std::io::ErrorKind::NotFound {
                eprintln!("reading {} failed: {err}", trackers.display());
            }
            return None;
        }
    };
    let stores: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|dir| is_node_store(dir))
        .collect();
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

/// Imports the Discover follows of an old folder of this account, once: a later import would bring
/// back a creator that the user unfollowed (`importFollowsOnce`). Marked only after `import(dir)`
/// returned true (every follow is saved).
async fn import_follows_once(shared: &Shared, dir: &Path, primary: &str, import: &FollowsImporter) {
    if crate::storage_format::assert_storage_format(dir).is_err()
        || !is_active_account_dir(shared, dir).await
    {
        return;
    }
    let mut marker = Marker::read(dir, primary);
    if marker.follows {
        return;
    }
    let storage = shared.storage.path();
    // `readReclaimHistory`: a folder whose follows were imported while the marker write failed is
    // not imported again, so a creator the user unfollowed does not come back.
    if read_reclaim_history(storage, primary)
        .1
        .contains(&dir.display().to_string())
    {
        return;
    }
    if !import(dir) {
        return;
    }
    marker.follows = true;
    if let Err(error) =
        save_marker_or_history(&marker, storage, &marker.titles, &[dir.to_path_buf()])
    {
        eprintln!("legacy discover follows import failed: {error}");
    }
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
    /// Nothing was copied, and a later try cannot do better: why, as the marker names it.
    Missing(&'static str),
}

#[derive(Default)]
struct LegacyDirReport {
    copied: u64,
    skipped: u64,
    complete: bool,
    failures: Vec<String>,
    failed_channels: HashSet<[u8; 32]>,
}

/// A title of an old folder that this device can copy.
struct PlannedCopy {
    fingerprint: String,
    op: Value,
    channel: [u8; 32],
    size: u64,
}

/// The titles of an old folder, sorted by what a copy can do with them.
#[derive(Default)]
struct OldTitles {
    plan: Vec<PlannedCopy>,
    /// Retryable titles (`incomplete` or `checksum`) that could not be copied on this pass.
    missing: Vec<(String, Value)>,
    /// Titles from a changed v2 marker whose history could not be proven (`unknown`).
    unknown: Vec<(String, Value)>,
    /// Channels with a title that stays only in the old folder.
    unclean: HashSet<[u8; 32]>,
    /// Complete active-channel oplog announce fingerprints when rescanning a changed v2 marker.
    known_history: Option<HashSet<String>>,
    /// True when rescanning a changed v2 marker whose local active-channel log is incomplete.
    v2_unknown: bool,
    locked: u64,
    skipped: u64,
    /// The marker does not yet list every title that the library holds.
    unsaved: bool,
}

fn missing_title(op: &Value, reason: &str) -> Value {
    serde_json::json!({ "id": op.get("id"), "title": op.get("title"), "reason": reason })
}

async fn read_writer_announces(
    core: &Session,
    target: u64,
    scanned: &mut u64,
    out: &mut HashSet<String>,
) -> bool {
    if core.length() < target || scanned.saturating_add(target) > MAX_V2_LOG_BLOCKS {
        return false;
    }
    if !(0..target).all(|index| core.has(index)) {
        return false;
    }
    for index in 0..target {
        let Ok(Some(buf)) = core
            .get(
                index,
                HypercoreGetOptions {
                    wait: false,
                    ..Default::default()
                },
            )
            .await
        else {
            return false;
        };
        let Ok(oplog) = autobee::encoding::decode_oplog(buf) else {
            return false;
        };
        if let Some(val) = oplog.value()
            && let Some(op) = decode_op(val.as_ref())
            && op.get("type").and_then(Value::as_str) == Some("announce")
        {
            out.insert(entry_fingerprint(&op));
        }
        *scanned += 1;
    }
    true
}

async fn bee_core_is_local(store: &Corestore, key: [u8; 32], length: u64) -> bool {
    if length == 0 {
        return true;
    }
    let mut opts = StoreGetOptions::key(key);
    opts.inactive = true;
    let Ok(core) = store.get(opts).await else {
        return false;
    };
    let len = core.length().max(length);
    let ok = core.writable() && (0..len).all(|i| core.has(i));
    core.close();
    ok
}

/// Reads every `announce` ever appended to the active channel's local writer logs, bounded and
/// strictly local. Returns `None` if the channel was fast-forwarded, any writer core is missing
/// blocks locally, any block fails to decode, or total blocks exceed `MAX_V2_LOG_BLOCKS`.
async fn read_primary_announce_history(channel: &Channel) -> Option<HashSet<String>> {
    let auto = channel.autobee();
    if auto.fast_forward_to().is_some() {
        return None;
    }
    let view_bee = auto.view.view();
    if !bee_core_is_local(&auto.store, view_bee.key(), view_bee.length()).await {
        return None;
    }
    let mut writers: BTreeMap<[u8; 32], u64> = BTreeMap::new();
    let local_key = *auto.local.key();
    writers.insert(local_key, auto.local.length());
    let (sys_key, sys_len) = {
        let system = auto.system.lock().await;
        let Ok(list) = system.list().await else {
            return None;
        };
        for info in list {
            let entry = writers.entry(info.key).or_insert(0);
            *entry = (*entry).max(info.length);
        }
        (system.bee.key(), system.bee.length())
    };
    if !bee_core_is_local(&auto.store, sys_key, sys_len).await {
        return None;
    }
    let mut fingerprints = HashSet::new();
    let mut scanned = 0u64;
    for (key, length) in writers {
        if key == local_key {
            let target = auto.local.length().max(length);
            let local_session = auto.local.session(false);
            let ok = read_writer_announces(&local_session, target, &mut scanned, &mut fingerprints)
                .await;
            local_session.close();
            if !ok {
                return None;
            }
            continue;
        }
        let mut opts = StoreGetOptions::key(key);
        opts.inactive = true;
        let Ok(core) = auto.store.get(opts).await else {
            return None;
        };
        let target = core.length().max(length);
        let ok = read_writer_announces(&core, target, &mut scanned, &mut fingerprints).await;
        core.close();
        if !ok {
            return None;
        }
    }
    Some(fingerprints)
}

/// `holdsWhole`: whether the old store holds every byte of a title.
async fn holds_whole(old_store: &Corestore, op: &Value) -> Result<bool, String> {
    let Some(entry) = announce_from_op(op) else {
        return Ok(false);
    };
    let Some(key) = parse_hex32(&entry.blobs) else {
        return Ok(false);
    };
    let mut opts = StoreGetOptions::key(key);
    opts.inactive = true;
    let core = old_store
        .get(opts)
        .await
        .map_err(|error| error.to_string())?;
    let whole = has_whole_blob(&core, &entry.blob);
    core.close();
    Ok(whole)
}

/// `sortTitles`: already known here, private, not whole, unknown (v2 incomplete log), or to copy.
async fn sort_titles(
    old_store: &Corestore,
    channel: [u8; 32],
    ops: Vec<Value>,
    existing: &HashSet<String>,
    marker: &mut Marker,
    found: &mut OldTitles,
) -> Result<(), String> {
    for op in ops {
        let fingerprint = entry_fingerprint(&op);
        if existing.contains(&fingerprint)
            || marker.titles.contains(&fingerprint)
            || found
                .known_history
                .as_ref()
                .is_some_and(|history| history.contains(&fingerprint))
        {
            found.unsaved |= marker.titles.insert(fingerprint);
            found.skipped += 1;
        } else if op.get("wrappedKey").is_some_and(js_truthy) {
            // Private entries are not copied: their key belongs to the old store's vault.
            found.locked += 1;
            found.skipped += 1;
            found.unclean.insert(channel);
        } else if found.v2_unknown {
            found.unsaved |= marker.titles.insert(fingerprint.clone());
            found
                .unknown
                .push((fingerprint, missing_title(&op, "unknown")));
            found.skipped += 1;
            found.unclean.insert(channel);
        } else if holds_whole(old_store, &op).await? {
            found.plan.push(PlannedCopy {
                size: op.get("size").and_then(Value::as_f64).unwrap_or(0.0) as u64,
                fingerprint,
                op,
                channel,
            });
        } else {
            found
                .missing
                .push((fingerprint, missing_title(&op, "incomplete")));
            found.skipped += 1;
            found.unclean.insert(channel);
        }
    }
    Ok(())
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
        return Ok(CopyOutcome::Missing("incomplete"));
    };
    let Some(blob_key) = parse_hex32(&entry.blobs) else {
        return Ok(CopyOutcome::Missing("incomplete"));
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
        return Ok(CopyOutcome::Missing("incomplete"));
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
        return Ok(CopyOutcome::Missing("checksum"));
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

struct PendingFinish {
    channels: Vec<[u8; 32]>,
    copied: u64,
    locked: u64,
    retryable: Vec<Value>,
    unknown: Vec<Value>,
}

fn save_finished_marker(
    shared: &Shared,
    legacy_dir: &Path,
    marker: &mut Marker,
    finish: PendingFinish,
    report: &mut LegacyDirReport,
) -> Result<Vec<[u8; 32]>, String> {
    let unmigrated = finish.retryable.len() as u64;
    let stamp = if unmigrated == 0 {
        read_store_stamp(legacy_dir)
    } else {
        None
    };
    let mut missing = finish.retryable;
    let unknown_count = finish.unknown.len();
    let unknown_ids: Vec<String> = finish
        .unknown
        .iter()
        .filter_map(|t| t.get("id").and_then(Value::as_str).map(str::to_owned))
        .collect();
    missing.extend(finish.unknown);
    marker.result = Some(CopyResult {
        copied: finish.copied,
        locked: finish.locked,
        unmigrated,
        missing,
    });
    marker.store = stamp.as_ref().map(|s| s.hash.clone());
    marker.finished = unmigrated == 0 && stamp.is_some();
    save_marker_or_history(marker, shared.storage.path(), &marker.titles, &[])?;
    report.complete = marker.finished;
    if unmigrated > 0 {
        eprintln!(
            "an old folder holds {unmigrated} titles that cannot be copied yet; its marker names them and a later start will retry"
        );
    }
    if unknown_count > 0 {
        eprintln!(
            "an old folder holds {unknown_count} titles whose history could not be proven from the local channel log; not listed: {}",
            unknown_ids.join(", ")
        );
    }
    Ok(finish.channels)
}

/// Copies the titles of an open old store that the library never had, all or none by free space.
async fn copy_old_titles(
    shared: &Shared,
    channel: &Channel,
    old_store: &Corestore,
    founded: &[String],
    marker: &mut Marker,
    existing: &mut HashSet<String>,
    report: &mut LegacyDirReport,
) -> Result<Option<PendingFinish>, String> {
    let candidates = discover_candidate_channels(old_store, founded, &marker.to)
        .await
        .map_err(|error| format!("discovering channels failed: {error}"))?;
    let mut found = OldTitles::default();
    if marker.legacy_v2 {
        match read_primary_announce_history(channel).await {
            Some(fps) => found.known_history = Some(fps),
            None => found.v2_unknown = true,
        }
    }
    let mut channels = Vec::new();
    for Candidate { ns, key, own } in candidates {
        if closing(shared) {
            return Ok(None);
        }
        let Ok(ops) = read_channel_announces(&old_store.namespace(&ns), key).await else {
            report.failed_channels.insert(key);
            report.failures.push(format!(
                "legacy channel {} could not be read",
                hex_encode(&key)
            ));
            continue;
        };
        if own {
            channels.push(key);
        }
        sort_titles(old_store, key, ops, existing, marker, &mut found).await?;
    }
    report.skipped = found.skipped;

    // Mid-copy checkpoints clear any prior finished result so an interrupted rescan retries.
    marker.result = None;
    marker.store = None;
    marker.finished = false;
    if found.unsaved {
        save_marker_or_history(marker, shared.storage.path(), &marker.titles, &[])?;
    }
    let mut left = found
        .plan
        .iter()
        .fold(0u64, |sum, title| sum.saturating_add(title.size));
    for title in &found.plan {
        if closing(shared) {
            return Ok(None);
        }
        let free = free_disk_bytes_or_unbounded(shared.storage.path());
        if free < left.saturating_add(COPY_FREE_MARGIN) {
            return Err(format!(
                "not enough free space to copy an old folder: {left} bytes to copy, {free} free"
            ));
        }
        left = left.saturating_sub(title.size);
        // The old folder can list one title in two channels.
        if marker.titles.contains(&title.fingerprint) {
            continue;
        }
        match copy_entry_from_legacy_store(shared, channel, old_store, &title.op).await {
            Ok(CopyOutcome::Copied) => {
                existing.insert(title.fingerprint.clone());
                report.copied += 1;
                // Only now: the library holds the title for good.
                marker.titles.insert(title.fingerprint.clone());
                save_marker_or_history(marker, shared.storage.path(), &marker.titles, &[])?;
            }
            Ok(CopyOutcome::Missing(reason)) => {
                let named = missing_title(&title.op, reason);
                found.missing.push((title.fingerprint.clone(), named));
                report.skipped += 1;
                found.unclean.insert(title.channel);
            }
            Err(reason) => {
                report.skipped += 1;
                report.failures.push(reason);
            }
        }
    }
    if closing(shared) || !report.failures.is_empty() {
        return Ok(None);
    }

    let mut named = HashSet::new();
    let retryable: Vec<Value> = found
        .missing
        .into_iter()
        .filter(|(title, _)| !marker.titles.contains(title) && named.insert(title.clone()))
        .map(|(_, title)| title)
        .collect();
    let mut named_unknown = HashSet::new();
    let unknown: Vec<Value> = found
        .unknown
        .into_iter()
        .filter(|(title, _)| named_unknown.insert(title.clone()))
        .map(|(_, title)| title)
        .collect();
    channels.retain(|key| !found.unclean.contains(key));
    report.failed_channels.extend(found.unclean);
    Ok(Some(PendingFinish {
        channels,
        copied: report.copied,
        locked: found.locked,
        retryable,
        unknown,
    }))
}

/// `migrateLegacyDir`: copies the user's own titles out of an old store folder. A folder whose own
/// format this engine cannot read (a newer engine's, or an unreadable marker) is left as found,
/// like another account's folder: never scanned or marked.
async fn migrate_legacy_dir(
    shared: &Shared,
    channel: &Channel,
    legacy_dir: &Path,
    existing: &mut HashSet<String>,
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
    let mut marker = Marker::read(legacy_dir, &channel.primary_key());
    if force {
        marker.result = None;
        marker.store = None;
        marker.finished = false;
        marker.legacy_v2 = false;
        marker.titles.clear();
    }
    if marker.finished {
        return Ok(LegacyDirReport {
            complete: true,
            ..LegacyDirReport::default()
        });
    }
    if !has_store {
        return Ok(LegacyDirReport::default());
    }
    // `readReclaimHistory`: a marker write that failed before this start left the same history
    // beside the active store. Take it in, so a title the user deleted is not copied back.
    marker
        .titles
        .extend(read_reclaim_history(shared.storage.path(), &marker.to).0);
    // Opening a store writes in it, so a full disk stops here.
    if free_disk_bytes_or_unbounded(shared.storage.path()) < COPY_FREE_MARGIN {
        return Err("not enough free space to open an old folder".to_owned());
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

    let mut report = LegacyDirReport::default();
    let moved = copy_old_titles(
        shared,
        channel,
        &old_store,
        &founded,
        &mut marker,
        existing,
        &mut report,
    )
    .await;
    // Stamp the old store only after closing it so our own open does not invalidate the stamp.
    old_store.close().await;
    match moved {
        Ok(Some(finish)) => {
            match save_finished_marker(shared, legacy_dir, &mut marker, finish, &mut report) {
                Ok(channels) => migrated.extend(channels),
                Err(error) => report
                    .failures
                    .push(format!("{}: {error}", legacy_dir.display())),
            }
        }
        Ok(None) => {}
        Err(error) => report
            .failures
            .push(format!("{}: {error}", legacy_dir.display())),
    }
    Ok(report)
}

/// `reclaimLegacyStorage`: older installs left whole store folders behind. Copies the user's titles
/// and follows out of each. No folder is ever deleted: it can hold user data that no engine copies.
pub async fn reclaim_legacy_storage(
    shared: Arc<Shared>,
    legacy_dirs: Vec<String>,
    import_follows: Option<FollowsImporter>,
) -> Result<ReclaimLegacyStorageResult, String> {
    let copy = migrate_local_library(
        Arc::clone(&shared),
        MigrateOptions {
            legacy_dirs: legacy_dirs.clone(),
            cleanup_ghosts: true,
            force: false,
        },
    )
    .await;
    let primary = shared
        .channel
        .get()
        .map(|channel| channel.primary_key())
        .unwrap_or_default();
    let mut seen = HashSet::from([resolve(shared.storage.path())]);
    let mut kept = 0u64;
    let mut kept_bytes = 0u64;
    for raw in legacy_dirs.iter().filter(|raw| !raw.is_empty()) {
        let dir = resolve(Path::new(raw));
        if !seen.insert(dir.clone()) {
            continue;
        }
        if let Some(import) = &import_follows
            && !closing(&shared)
        {
            import_follows_once(&shared, &dir, &primary, import).await;
        }
        kept += 1;
        kept_bytes += super::safe_dir_scan::safe_dir_stats(&dir, 12).bytes;
    }
    Ok(ReclaimLegacyStorageResult {
        migrated: copy?.migrated,
        kept,
        kept_bytes,
        ..ReclaimLegacyStorageResult::default()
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
        // A valid version-2 marker for *this* destination whose store has not changed since `at`
        // excuses the dir from a fresh scan.
        std::fs::write(
            marked.join(format!(".migrated-to-{}", "ab".repeat(8))),
            serde_json::json!({
                "version": 2,
                "to": primary,
                "at": 9007199254740000_u64,
                "locked": 0,
                "holdsActive": false,
                "unmigrated": 0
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
                "version": 2, "to": "cd".repeat(32), "locked": 0, "holdsActive": false,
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
            serde_json::json!({"version": 2, "to": primary, "locked": 0, "holdsActive": false})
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
    fn migration_marker_requires_version_2_and_destination() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary = "ab".repeat(32);
        let marker = dir.path().join(format!(".migrated-to-{}", "ab".repeat(8)));
        let finished = || Marker::read(dir.path(), &primary).result;

        // An unversioned pre-fix marker must not be trusted: it triggers a fresh scan.
        std::fs::write(&marker, "{}").expect("write unversioned marker");
        assert!(finished().is_none());

        // A version=2 marker without `at` or store cannot prove the store is unchanged.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"to":primary,"locked":1,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write versioned marker without at");
        assert!(finished().is_none());
        assert!(Marker::read(dir.path(), &primary).legacy_v2);

        // A version=2 marker with `at` covering an unchanged store is trusted.
        std::fs::create_dir_all(dir.path().join("corestore")).expect("corestore dir");
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"to":primary,"at":u64::from(u32::MAX) * 1000,"locked":1,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write unchanged v2 marker");
        assert_eq!(finished().map(|result| result.locked), Some(1));

        // A version=3 marker with matching store stamp is trusted.
        let store_hash = read_store_stamp(dir.path()).expect("stamp").hash;
        std::fs::write(
            &marker,
            serde_json::json!({"version":3,"to":primary,"at":1,"locked":2,"unmigrated":0,"store":store_hash})
                .to_string(),
        )
        .expect("write v3 marker");
        assert!(Marker::read(dir.path(), &primary).finished);
        assert_eq!(finished().map(|result| result.locked), Some(2));

        // A marker for a different destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"to":"cd".repeat(32),"locked":0,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write wrong-destination marker");
        assert!(finished().is_none());

        // A version-2 marker with no destination is never trusted.
        std::fs::write(
            &marker,
            serde_json::json!({"version":2,"locked":0,"holdsActive":false,"unmigrated":0})
                .to_string(),
        )
        .expect("write missing-to marker");
        assert!(finished().is_none());

        // A marker with no `unmigrated: 0` (as older builds wrote after skipping a blob that was
        // not held whole) or one that names uncopied entries is not trusted either.
        for incomplete in [
            serde_json::json!({"version":2,"to":primary,"locked":0,"holdsActive":false}),
            serde_json::json!({"version":2,"to":primary,"locked":0,"holdsActive":false,"unmigrated":1}),
            serde_json::json!({"version":2,"to":primary,"locked":0,"holdsActive":false,"unmigrated":"0"}),
        ] {
            std::fs::write(&marker, incomplete.to_string()).expect("write incomplete marker");
            assert!(finished().is_none(), "{incomplete}");
        }

        // A version-3 count is trusted only while `Number.isSafeInteger` holds on it, as the app's
        // `readMarker` requires: one past `MAX_SAFE_INTEGER` proves nothing and means a new scan.
        for (count, trusted) in [
            (serde_json::json!(9_007_199_254_740_991_u64), true),
            (serde_json::json!(9_007_199_254_740_992_u64), false),
        ] {
            let bounded = serde_json::json!({
                "version": 3, "to": primary, "locked": 0, "unmigrated": count, "missing": []
            });
            std::fs::write(&marker, bounded.to_string()).expect("write bounded marker");
            assert_eq!(finished().is_some(), trusted, "{bounded}");
        }

        // A corrupt marker is never trusted.
        std::fs::write(&marker, " { not json ").expect("write corrupt marker");
        assert!(finished().is_none());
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
