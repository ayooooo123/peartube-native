//! `src/node/kept-copies.js`: the list of files this device saved from other devices
//! (`kept-copies.json`). Cache cleanup must never delete them.
//!
//! A missing or damaged list is lost: any cached file may then be a saved one, so the blob store
//! deletes nothing until [`KeptCopies::settle`] has put the list together again from other evidence.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use hypercore::storage::{CoreStorage, InfoOptions, Store};
use serde_json::Value;

use super::blobs::{warn, write_private_atomic};
use super::meta_helpers::parse_hex32;
use crate::protocol::{decode_op, hex_encode, is_hex64};

type Key = [u8; 32];

/// What this device wrote to its channel logs.
#[derive(Default)]
pub(super) struct OwnLogs {
    /// Entry key and announce, in the order of the first listing. A later announce of the same
    /// entry replaces the earlier one in its place.
    listed: Vec<(String, Value)>,
    at: HashMap<String, usize>,
    removed: HashSet<String>,
}

impl OwnLogs {
    fn list(&mut self, entry: String, op: Value) {
        self.removed.remove(&entry);
        if let Some(&index) = self.at.get(&entry) {
            self.listed[index].1 = op;
        } else {
            self.at.insert(entry.clone(), self.listed.len());
            self.listed.push((entry, op));
        }
    }

    /// Every announce this device listed, also those it removed later.
    pub(super) fn announces(&self) -> impl Iterator<Item = &Value> {
        self.listed.iter().map(|(_, op)| op)
    }

    /// The announces that this device did not remove.
    fn current(&self) -> impl Iterator<Item = &Value> {
        self.listed
            .iter()
            .filter(|(entry, _)| !self.removed.contains(entry))
            .map(|(_, op)| op)
    }
}

/// Every entry this device listed in a channel, and the keys of those it removed. They come from
/// the logs this device wrote, one per channel it ever used. Those are whole on disk, so the
/// answer needs no peer and no vault key, and it also holds while the channel loads, while an
/// account moves, and after the device was paired again. An error means that a log could not be read.
pub(super) fn read_own_logs(store: &Store) -> Result<OwnLogs, String> {
    let mut logs = OwnLogs::default();
    for batch in store.cores().map_err(text)?.chunks(256) {
        let infos = store.get_infos(batch, INFO).map_err(text)?;
        for info in infos.into_iter().flatten() {
            let length = info.head.map_or(0, |head| head.length);
            let Some(auth) = info
                .auth
                .filter(|auth| auth.key_pair.is_some() && length > 0)
            else {
                continue;
            };
            let Some(core) = store.resume_core(&info.discovery_key).map_err(text)? else {
                continue;
            };
            if is_channel_log(&core)? {
                read_own_log(&core, &auth.key, length, &mut logs)?;
            }
        }
    }
    Ok(logs)
}

/// The files of other devices that this device listed in a channel and did not remove.
pub(super) fn listed_by_this_device(store: &Store) -> Result<Vec<Key>, String> {
    let logs = read_own_logs(store)?;
    let copies: HashSet<Key> = logs
        .current()
        .filter_map(|op| parse_hex32(op["blobs"].as_str()?))
        .collect();
    let mut found = Vec::with_capacity(copies.len());
    for key in copies {
        let info = store
            .get_infos(&[hypercore::crypto::discovery_key(&key)], INFO)
            .map_err(text)?
            .pop()
            .flatten();
        let writable = info
            .and_then(|info| info.auth)
            .is_some_and(|auth| auth.key_pair.is_some());
        if !writable {
            found.push(key);
        }
    }
    Ok(found)
}

const INFO: InfoOptions = InfoOptions {
    auth: true,
    head: true,
    hints: false,
};

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Autobee puts one of these names on each log this device writes; a media file has neither.
fn is_channel_log(core: &CoreStorage) -> Result<bool, String> {
    for name in ["referrer", "autobee/local"] {
        if core.get_user_data(name).map_err(text)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Applies the entries that this device wrote to one channel log.
fn read_own_log(
    core: &CoreStorage,
    key: &Key,
    length: u64,
    logs: &mut OwnLogs,
) -> Result<(), String> {
    let writer = hex_encode(key);
    for index in 0..length {
        // A missing block came from another device with this key: this one keeps all that it writes.
        let Some(block) = core.get_block(index).map_err(text)? else {
            continue;
        };
        let oplog = autobee::encoding::decode_oplog(block).map_err(text)?;
        let Some(op) = oplog.value().and_then(decode_op) else {
            continue;
        };
        if op["type"] == "remove" {
            logs.removed.extend(op["key"].as_str().map(str::to_owned));
        }
        if op["type"] == "announce"
            && let (Some(id), Some(blobs)) = (op["id"].as_str(), op["blobs"].as_str())
            && parse_hex32(blobs).is_some()
        {
            let offset = op["blob"]["blockOffset"].as_f64().unwrap_or(0.0) as u64;
            logs.list(format!("{id}/{writer}/{blobs}:{offset}"), op);
        }
    }
    Ok(())
}

/// Copies that unfinished saves in `jobs.json` took or were about to list. A damaged file names no
/// save that can go on.
pub(super) fn job_copies(storage: &Path) -> Vec<Key> {
    let jobs = match std::fs::read(storage.join("jobs.json")) {
        Ok(bytes) => serde_json::from_slice::<Vec<Value>>(&bytes).map_err(io::Error::from),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    };
    jobs.unwrap_or_else(|error| {
        warn("saved jobs unreadable", &error);
        Vec::new()
    })
    .iter()
    .filter(|job| job["status"] != "cancelled" && job["announcedVerified"] != true)
    .flat_map(|job| [&job["announce"]["blobs"], &job["existing"]["blobs"]])
    .filter_map(|blobs| parse_hex32(blobs.as_str()?))
    .collect()
}

pub(super) struct KeptCopies {
    file: ListFile,
    /// The same list, at most one write behind. While the list is lost only this file is written,
    /// because `file` would read as complete.
    backup: ListFile,
    keys: Vec<Key>,
    lost: bool,
}

struct ListFile {
    path: PathBuf,
    /// The file holds bytes that are not a list: they are copied aside before a write replaces them.
    damaged: bool,
}

enum Loaded {
    List(Vec<Key>),
    Missing,
    /// With the keys that can still be read: a list that was cut short names the copies before the cut.
    Damaged(Vec<Key>),
}

impl KeptCopies {
    pub(super) fn load(storage: &Path) -> Self {
        let mut kept = Self {
            file: ListFile::new(storage.join("kept-copies.json")),
            backup: ListFile::new(storage.join("kept-copies.json.bak")),
            keys: Vec::new(),
            lost: false,
        };
        let main = kept.file.load();
        let backup = kept.backup.load();
        if let Loaded::List(keys) = main {
            // A list from before backups existed, or a backup write that failed.
            if !matches!(&backup, Loaded::List(copy) if *copy == keys) {
                kept.write_backup(&keys);
            }
            kept.keys = keys;
            return kept;
        }
        kept.lost = true;
        for source in [main, backup] {
            if let Loaded::List(keys) | Loaded::Damaged(keys) = source {
                kept.keys = union(&kept.keys, keys);
            }
        }
        kept
    }

    pub(super) fn contains(&self, key: &Key) -> bool {
        self.keys.contains(key)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Key> {
        self.keys.iter()
    }

    pub(super) fn is_lost(&self) -> bool {
        self.lost
    }

    /// Persists first, then changes memory: a failed write leaves both as they were.
    pub(super) fn set(&mut self, key: Key, on: bool) -> io::Result<()> {
        if self.contains(&key) == on {
            return Ok(());
        }
        let mut next = self.keys.clone();
        if on {
            next.push(key);
        } else {
            next.retain(|kept| *kept != key);
        }
        if self.lost {
            self.backup.write(&next)?;
        } else {
            self.write(&next)?;
        }
        self.keys = next;
        Ok(())
    }

    /// `found` names every copy, so it counts at once. A full disk that refuses the file must not
    /// keep cleanup off; the next start puts the list together again.
    pub(super) fn settle(&mut self, found: impl IntoIterator<Item = Key>) {
        let next = union(&self.keys, found);
        self.lost = false;
        if let Err(error) = self.write(&next) {
            warn("saved files list not written", &error);
        }
        self.keys = next;
    }

    fn write(&mut self, keys: &[Key]) -> io::Result<()> {
        self.file.write(keys)?;
        self.write_backup(keys);
        Ok(())
    }

    fn write_backup(&mut self, keys: &[Key]) {
        if let Err(error) = self.backup.write(keys) {
            warn("saved files backup not written", &error);
        }
    }
}

impl ListFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            damaged: false,
        }
    }

    fn load(&mut self) -> Loaded {
        let bytes = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Loaded::Missing,
            Err(error) => {
                warn("saved files list unreadable", &error);
                self.damaged = true;
                return Loaded::Damaged(Vec::new());
            }
        };
        if let Some(keys) = parse(&bytes) {
            return Loaded::List(keys);
        }
        warn("saved files list damaged", &self.path.display());
        self.damaged = true;
        Loaded::Damaged(salvage(&bytes))
    }

    fn write(&mut self, keys: &[Key]) -> io::Result<()> {
        if self.damaged {
            copy_aside(&self.path)?;
            self.damaged = false;
        }
        let list: Vec<String> = keys.iter().map(|key| hex_encode(key)).collect();
        write_private_atomic(&self.path, &serde_json::to_vec(&list)?)?;
        #[cfg(unix)]
        if let Some(dir) = self.path.parent() {
            crate::external::store::sync_parent_dir(dir)?;
        }
        Ok(())
    }
}

fn parse(bytes: &[u8]) -> Option<Vec<Key>> {
    let list: Vec<String> = serde_json::from_slice(bytes).ok()?;
    let keys: Option<Vec<Key>> = list
        .iter()
        .map(|text| is_hex64(text).then(|| parse_hex32(text)).flatten())
        .collect();
    Some(union(&[], keys?))
}

/// Every complete quoted key in `bytes`.
fn salvage(bytes: &[u8]) -> Vec<Key> {
    let keys = bytes.windows(66).filter_map(|quoted| {
        let text = quoted.strip_prefix(b"\"")?.strip_suffix(b"\"")?;
        let text = std::str::from_utf8(text).ok()?;
        is_hex64(text).then(|| parse_hex32(text)).flatten()
    });
    union(&[], keys)
}

fn union(keys: &[Key], more: impl IntoIterator<Item = Key>) -> Vec<Key> {
    let mut out = keys.to_vec();
    let mut seen: HashSet<Key> = keys.iter().copied().collect();
    out.extend(more.into_iter().filter(|key| seen.insert(*key)));
    out
}

/// Copies `path` to a free `<path>.damaged-<unix ms>`.
fn copy_aside(path: &Path) -> io::Result<()> {
    let mut source = match std::fs::File::open(path) {
        Ok(source) => source,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis());
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    loop {
        let mut name = path.as_os_str().to_owned();
        name.push(format!(".damaged-{stamp}"));
        match options.open(&name) {
            Ok(mut copy) => {
                let copied = io::copy(&mut source, &mut copy).and_then(|_| copy.sync_all());
                if copied.is_err()
                    && let Err(error) = std::fs::remove_file(&name)
                {
                    warn("partial copy of the damaged list not removed", &error);
                }
                return copied;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => stamp += 1,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: Key = [0xaa; 32];
    const B: Key = [0xbb; 32];

    fn list(keys: &[Key]) -> String {
        let keys: Vec<String> = keys.iter().map(|key| hex_encode(key)).collect();
        serde_json::to_string(&keys).expect("test step")
    }

    fn read(dir: &Path, name: &str) -> Option<String> {
        std::fs::read_to_string(dir.join(name)).ok()
    }

    fn set_aside(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .expect("test step")
            .map(|entry| entry.expect("test step").path())
            .filter(|path| path.to_string_lossy().contains(".damaged-"))
            .collect()
    }

    #[test]
    fn a_failed_write_is_an_error_and_changes_nothing() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join("kept-copies.json"), list(&[A])).expect("test step");
        let mut kept = KeptCopies::load(dir.path());
        // The temp file cannot be made, as on a full disk.
        let blocked = dir.path().join("kept-copies.tmp");
        std::fs::create_dir(&blocked).expect("test step");
        assert!(kept.set(B, true).is_err());
        assert!(!kept.contains(&B));
        assert!(kept.set(A, false).is_err());
        assert!(kept.contains(&A));
        assert_eq!(read(dir.path(), "kept-copies.json"), Some(list(&[A])));

        std::fs::remove_dir(&blocked).expect("test step");
        kept.set(B, true).expect("test step");
        for name in ["kept-copies.json", "kept-copies.json.bak"] {
            assert_eq!(read(dir.path(), name), Some(list(&[A, B])), "{name}");
        }
    }

    #[test]
    fn a_failed_backup_write_does_not_fail_the_save() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join("kept-copies.json"), "[]").expect("test step");
        std::fs::create_dir(dir.path().join("kept-copies.json.bak")).expect("test step");
        let mut kept = KeptCopies::load(dir.path());
        kept.set(A, true).expect("test step");
        assert_eq!(read(dir.path(), "kept-copies.json"), Some(list(&[A])));
    }

    #[test]
    fn a_lost_list_writes_only_the_backup_and_sets_the_damaged_file_aside_when_it_settles() {
        let dir = tempfile::tempdir().expect("test step");
        let cut = &list(&[A, B])[..80];
        std::fs::write(dir.path().join("kept-copies.json"), cut).expect("test step");
        let mut kept = KeptCopies::load(dir.path());
        assert!(kept.is_lost() && kept.contains(&A) && !kept.contains(&B));

        kept.set(B, true).expect("test step");
        assert_eq!(read(dir.path(), "kept-copies.json").as_deref(), Some(cut));
        assert_eq!(
            read(dir.path(), "kept-copies.json.bak"),
            Some(list(&[A, B]))
        );
        assert!(set_aside(dir.path()).is_empty());

        kept.settle([B]);
        assert!(!kept.is_lost());
        assert_eq!(read(dir.path(), "kept-copies.json"), Some(list(&[A, B])));
        let aside = set_aside(dir.path());
        assert_eq!(aside.len(), 1);
        assert_eq!(std::fs::read_to_string(&aside[0]).expect("test step"), cut);
    }

    #[test]
    fn json_that_is_not_a_list_of_keys_is_lost() {
        for text in ["", "null", "{}", "[1]", "[\"ab\"]", "[null]"] {
            let dir = tempfile::tempdir().expect("test step");
            std::fs::write(dir.path().join("kept-copies.json"), text).expect("test step");
            assert!(KeptCopies::load(dir.path()).is_lost(), "{text:?}");
        }
    }
}
