//! The local-library migrator (`createMigrator`, `src/node/migrate.js`). After a device founds or
//! links an account, the videos it published under a previous channel of the same store (the
//! TV's `channel:guest`, the legacy `tracker` channel, or a channel it founded) move into the
//! running channel with no byte copied, and that channel's ghost source goes.
//!
//! Not ported: the copy from a separate legacy storage folder (`migrateLegacyDir`). A legacy folder
//! that still holds a store fails the call with the folder's name, after the same-store part ran.

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};

use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared as SharedRun};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::account::probe_local;
use super::blobs::announce_from_op;
use super::channel::{Channel, read_channel_announces};
use super::core::Shared;
use super::meta_helpers::parse_hex32;
use crate::app_settings::js_truthy;
use crate::protocol::hex_encode;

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

/// What `migrateLocalLibrary` moved into the running channel.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrateResult {
    pub migrated: u64,
    pub zero_copy: u64,
    pub copied: u64,
    pub skipped: u64,
    pub cleaned_sources: Vec<String>,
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
    catalog.refresh_primary(false).await;
    let mut existing: HashSet<String> = catalog.with_primary_entries(|items| {
        items
            .iter()
            .map(|item| entry_fingerprint(&item.entry))
            .collect()
    });
    let mut migrated: Vec<[u8; 32]> = Vec::new();
    let mut unread: Vec<String> = Vec::new();
    let (zero_copy, skipped) =
        migrate_same_store(shared, channel, &mut existing, &mut migrated, &mut unread).await?;

    let primary = channel.primary_key();
    let legacy = if closing(shared) {
        Vec::new()
    } else {
        legacy_dirs_needing_copy(
            shared.storage.path(),
            &primary,
            &opts.legacy_dirs,
            opts.force,
        )
    };
    let cleaned_sources = if opts.cleanup_ghosts {
        cleanup_ghost_sources(shared, &primary, &migrated).await
    } else {
        Vec::new()
    };
    if zero_copy > 0 || !cleaned_sources.is_empty() {
        shared.changed();
    }
    if !unread.is_empty() || !legacy.is_empty() {
        let mut parts: Vec<String> = unread
            .iter()
            .map(|key| format!("channel {key} could not be read"))
            .collect();
        parts.extend(
            legacy.iter().map(|dir| {
                format!("legacy folder {dir} needs a copy, which this node cannot make")
            }),
        );
        return Err(format!(
            "Library migration is incomplete ({zero_copy} moved, {skipped} skipped): {}",
            parts.join("; ")
        ));
    }
    Ok(MigrateResult {
        migrated: zero_copy,
        zero_copy,
        copied: 0,
        skipped,
        cleaned_sources,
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
            unread.push(hex_encode(&key));
            continue;
        };
        migrated.push(key);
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

/// The `legacyDirs` that `migrateLegacyDir` would copy from: a folder with a store of its own, not
/// this node's folder, and with no `.migrated-to-<primary[0..16]>` marker unless `force`.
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
        if (force || !dir.join(&marker).exists()) && dir.join("corestore").exists() {
            out.push(dir.display().to_string());
        }
    }
    out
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
        for dir in [&storage, &legacy, &marked] {
            std::fs::create_dir_all(dir.join("corestore")).expect("store dir");
        }
        std::fs::create_dir_all(&empty).expect("empty dir");
        let primary = "ab".repeat(32);
        std::fs::write(
            marked.join(format!(".migrated-to-{}", "ab".repeat(8))),
            "{}",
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
}
