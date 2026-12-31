//! Saved copies are not cache. Check a clean empty list against local writer logs;
//! a missing or contradictory list needs a complete non-guest recovery.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use hyperbee::{Bee, RangeOptions, ReadOptions};
use hypercore::storage::{InfoOptions, Store};
use serde_json::Value;

use super::blobs::parse_hex32;
use crate::external::store::{clear_state_file_block, load_json_state, write_json_state};
use crate::protocol::{decode_op, hex_encode, is_hex64};

type Key = [u8; 32];
const LIST: &str = "kept-copies.json";
const BACKUP: &str = "kept-copies.json.bak";

fn missing(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}

pub(super) fn fresh_locked(store: &Store, storage: &Path) -> bool {
    missing(&storage.join(LIST))
        && missing(&storage.join(BACKUP))
        && store.cores().is_ok_and(|cores| cores.is_empty())
}

#[derive(PartialEq, Eq)]
enum DiskList {
    Missing,
    Read,
    Unreadable,
}

#[derive(Default)]
pub(super) struct KeptCopies {
    pub keys: HashSet<Key>,
    pub known: bool,
    pub reads_empty: bool,
    /// This start compared the list with the logs of this device. An earlier release could drop a name.
    pub checked: bool,
    /// After a refusal, automatic cleanup waits until then before it reads all logs again.
    pub retry_at: Option<tokio::time::Instant>,
}

impl KeptCopies {
    pub fn load(storage: &Path, fresh_locked: bool) -> Self {
        let mut kept = Self::default();
        let path = storage.join(LIST);
        let primary = kept.read(&path);
        kept.known = primary == DiskList::Read && !kept.keys.is_empty();
        // A save during a primary read failure can exist only in the backup.
        let backup = kept.read(&storage.join(BACKUP));
        kept.reads_empty =
            primary == DiskList::Read && kept.keys.is_empty() && backup != DiskList::Unreadable;
        if fresh_locked && primary == DiskList::Missing && backup == DiskList::Missing {
            match write_json_state(&path, b"[]\n") {
                Ok(()) => kept.known = true,
                Err(err) => eprintln!("saved files initialization failed: {}", err.message()),
            }
        }
        kept
    }

    fn read(&mut self, path: &Path) -> DiskList {
        let result = load_json_state(
            path,
            || None,
            |bytes| {
                let list: Vec<String> = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
                if !list.iter().all(|key| is_hex64(key)) {
                    return Err("invalid saved file key".to_owned());
                }
                Ok(Some(list))
            },
        );
        match result {
            Ok(Some(list)) => {
                self.keys
                    .extend(list.iter().filter_map(|key| parse_hex32(key)));
                DiskList::Read
            }
            Ok(None) if missing(path) => DiskList::Missing,
            Ok(None) => DiskList::Unreadable,
            Err(err) => {
                eprintln!("saved files load failed: {}", err.message());
                if let Some(backup) = err.quarantine_path(path) {
                    if let Ok(text) = std::fs::read_to_string(backup) {
                        self.keys
                            .extend(text.split('"').skip(1).step_by(2).filter_map(parse_hex32));
                    }
                    clear_state_file_block(path);
                }
                DiskList::Unreadable
            }
        }
    }

    pub fn set(&mut self, storage: &Path, key: Key, on: bool) -> Result<(), String> {
        // While unknown only the backup is written. Every opener merges it,
        // including when a temporarily unreadable primary becomes readable.
        let changed = if on {
            self.keys.insert(key)
        } else {
            self.keys.remove(&key)
        };
        // Even an existing key may have come from a scan that failed to persist.
        if (!changed && !on) || self.save(storage) {
            return Ok(());
        }
        if changed {
            if on {
                self.keys.remove(&key);
            } else {
                self.keys.insert(key);
            }
        }
        Err("Cannot persist the saved files list".into())
    }

    pub fn settle(&mut self, storage: &Path, found: HashSet<Key>) {
        self.keys.extend(found);
        self.known = true;
        self.checked = true;
        // A full disk may prevent persistence, but the in-memory result is complete.
        self.save(storage);
    }

    fn save(&self, storage: &Path) -> bool {
        let list: Vec<_> = self.keys.iter().map(|key| hex_encode(key)).collect();
        let Ok(mut bytes) = serde_json::to_vec(&list) else {
            return false;
        };
        bytes.push(b'\n');
        // While unknown, a partial list must never look authoritative on restart.
        if self.known
            && let Err(err) = write_json_state(&storage.join(LIST), &bytes)
        {
            eprintln!("saved files write failed: {}", err.message());
            return false;
        }
        if let Err(err) = write_json_state(&storage.join(BACKUP), &bytes) {
            eprintln!("saved files backup failed: {}", err.message());
            return self.known;
        }
        true
    }
}

/// A moved-aside file may name unfinished saves, even after jobs.json was recreated.
pub(super) fn add_job_copies(storage: &Path, copies: &mut HashSet<Key>) -> Option<()> {
    let path = storage.join("jobs.json");
    let jobs = match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice::<Vec<Value>>(&bytes).ok()?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && missing(&path) => Vec::new(),
        Err(_) => return None,
    };
    for entry in std::fs::read_dir(storage).ok()? {
        let name = entry.ok()?.file_name();
        let name = name.as_encoded_bytes();
        if name.starts_with(b"jobs.json.corrupt-")
            || name.starts_with(b"jobs.json.quarantine-stage-")
        {
            return None;
        }
    }
    for job in jobs {
        if !job.is_object() {
            return None;
        }
        if job["status"] == "cancelled" || crate::app_settings::js_truthy(&job["announcedVerified"])
        {
            continue;
        }
        for field in ["announce", "existing"] {
            let record = &job[field];
            if !record.is_null() {
                // A record without a whole name hides which file the save holds.
                copies.insert(record["blobs"].as_str().and_then(parse_hex32)?);
            }
        }
    }
    Some(())
}

/// The library of 0.4.42 and older, a Hyperbee.
const OLD_LIBRARY: &str = "bee";

/// `entry/<id>/<blobs>:<offset>`: the key names the file, also when the value no longer decodes.
fn old_entry_file(key: &[u8]) -> Option<Key> {
    let (id, file) = std::str::from_utf8(key)
        .ok()?
        .strip_prefix("entry/")?
        .split_once('/')?;
    let (blobs, offset) = file.split_once(':')?;
    let digits = !offset.is_empty() && offset.bytes().all(|b| b.is_ascii_digit());
    (!id.is_empty() && digits).then(|| parse_hex32(blobs))?
}

/// A plugin could repost another device's file into the old library, so its entries count like those of a log. An
/// entry that names no file, or a missing block, makes the whole answer unknown.
async fn read_old_library(
    cores: &Corestore,
    key: Key,
    copies: &mut HashMap<String, Key>,
) -> Option<()> {
    let options = StoreGetOptions {
        inactive: true,
        ..StoreGetOptions::key(key)
    };
    let session = std::sync::Arc::new(cores.get(options).await.ok()?);
    let read = async {
        let bee = Bee::from_session(cores, session.clone()).await.ok()?;
        let range = RangeOptions {
            gte: Some("entry/".into()),
            lt: Some(b"entry/\xff".as_slice().into()),
            ..RangeOptions::default()
        };
        let local = ReadOptions {
            wait: false,
            ..ReadOptions::default()
        };
        let mut entries = bee.range_with_options(range, local);
        while let Some(entry) = entries.next().await.ok()? {
            let op = decode_op(&entry.value).filter(|op| op["type"] == "announce");
            let listed = op.and_then(|op| op["blobs"].as_str().and_then(parse_hex32));
            let named = [old_entry_file(&entry.key), listed];
            if named == [None, None] {
                return None;
            }
            for file in named.into_iter().flatten() {
                copies.insert(format!("{OLD_LIBRARY}/{}", hex_encode(&file)), file);
            }
        }
        Some(())
    }
    .await;
    session.close();
    read
}

/// Only the name that a core was made with proves that it is no channel log.
fn not_a_log(name: &str) -> bool {
    let number = |n: &str| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit());
    // Artwork and search data, and announcements for seeding relays.
    if name
        .strip_prefix("shard-")
        .and_then(|n| n.split_once('-'))
        .is_some_and(|(a, b)| number(a) && number(b))
        || name.strip_prefix("search-snap-").is_some_and(number)
        || name.strip_prefix("hiverelay-beacon-").is_some_and(|n| {
            n == "blobs"
                || n.len() == 16 && n.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
    {
        return true;
    }
    if name == "blobs"
        || name.strip_prefix("blobs-").is_some_and(|n| {
            !n.is_empty() && !n.starts_with('0') && n.bytes().all(|b| b.is_ascii_digit())
        })
        || name
            .strip_prefix("video:")
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return true;
    }
    let Some((id, view)) = name
        .strip_prefix("autobee/")
        .and_then(|s| s.split_once('/'))
    else {
        return false;
    };
    id.len() == 52
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        // The app up to 0.4.37 named them without `view/`.
        && matches!(view, "view/system" | "view/view" | "system" | "view")
}

/// Read local storage directly: no peers, current account or unlocked vault required.
/// A missing block or failed read discards the *entire* candidate result.
pub(super) fn rebuild(
    cores: &Corestore,
    storage: &Path,
    closing: impl Fn() -> bool,
) -> Option<HashSet<Key>> {
    let store = cores.store();
    // A job can finish after we pass its writer but before we finish the scan.
    let mut copies = HashSet::new();
    add_job_copies(storage, &mut copies)?;
    let mut listed = HashMap::new();
    let mut removed = HashSet::new();
    let options = InfoOptions {
        auth: true,
        head: true,
        hints: false,
    };
    // Autobee names no channel on a log that it opened without a key: the log of a guest, and the
    // one app 0.4.42 and older made. That this store derives the signer proves who wrote it.
    let signers = ["channel:guest", "tracker"].map(|name| {
        let space = corestore::namespace_of(&corestore::DEFAULT_NAMESPACE, name.as_bytes());
        corestore::derive_key_pair(cores.primary_key(), &space, b"local").public_key
    });
    let discs = store.cores().ok()?;
    // This corestore records names in the alias table, not in the core row as the JS one does.
    let aliases: HashMap<_, _> = store
        .aliases()
        .ok()?
        .into_iter()
        .filter(|(alias, _)| alias.name == OLD_LIBRARY || not_a_log(&alias.name))
        .map(|(alias, disc)| (disc, alias))
        .collect();
    for batch in discs.chunks(256) {
        for info in store.get_infos(batch, options).ok()? {
            if closing() {
                return None;
            }
            let info = info?;
            let auth = info.auth?;
            let Some(pair) = auth.key_pair else { continue };
            let alias = info.core.alias.as_ref().or_else(|| {
                // An alias can point anywhere. Only trust a name that produced this signer.
                let alias = aliases.get(&info.discovery_key)?;
                let name = alias.name.as_bytes();
                let derived =
                    corestore::derive_key_pair(cores.primary_key(), &alias.namespace, name);
                (derived.public_key == pair.public_key).then_some(alias)
            });
            if alias.is_some_and(|alias| not_a_log(&alias.name)) {
                continue;
            }
            let Some(head) = info.head else { continue };
            if head.fork != 0 {
                return None;
            }
            if head.length == 0 {
                continue;
            }
            if alias.is_some_and(|alias| alias.name == OLD_LIBRARY) {
                // The scan runs on a blocking thread of the runtime.
                tokio::runtime::Handle::current().block_on(read_old_library(
                    cores,
                    auth.key,
                    &mut listed,
                ))?;
                continue;
            }
            let core = store.resume_core(&info.discovery_key).ok()??;
            if core.get_user_data("referrer").ok()?.is_none() && !signers.contains(&pair.public_key)
            {
                return None;
            }
            let writer = hex_encode(&auth.key);
            for seq in 0..head.length {
                let block = core.get_block(seq).ok()??;
                let Some(op) = autobee::encoding::decode_value(block)
                    .ok()?
                    .and_then(decode_op)
                else {
                    continue;
                };
                match op["type"].as_str() {
                    Some("remove") => {
                        removed.insert(op["key"].as_str()?.to_owned());
                    }
                    Some("announce") => {
                        let id = op["id"].as_str()?;
                        let blobs = op["blobs"].as_str()?;
                        let offset = op["blob"]["blockOffset"].as_u64()?;
                        let key = format!("{id}/{writer}/{blobs}:{offset}");
                        removed.remove(&key);
                        listed.insert(key, parse_hex32(blobs)?);
                    }
                    _ => {}
                }
            }
        }
    }
    for (key, blobs) in listed {
        if removed.contains(&key) || copies.contains(&blobs) {
            continue;
        }
        let auth = store
            .get_auth(&hypercore::crypto::discovery_key(&blobs))
            .ok()?;
        if auth.is_none_or(|a| a.key_pair.is_none()) {
            copies.insert(blobs);
        }
    }
    add_job_copies(storage, &mut copies)?;
    Some(copies)
}
