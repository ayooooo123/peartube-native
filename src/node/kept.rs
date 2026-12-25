//! `src/node/kept-copies.js`: the list of files this device saved from other devices
//! (`kept-copies.json`). Cache cleanup must never delete them.
//!
//! While the list is lost, any cached file may be a saved one, so the blob store deletes nothing.
//! [`KeptCopies::settle`] adds the names that other evidence gives.
//! - No trace of a list: a first update from a version that wrote none. `settle` makes the list
//!   complete. A list that was deleted without a trace looks the same.
//! - Any trace (a damaged file, a file set aside, a second copy alone, or the marker
//!   `kept-copies.lost`): nothing proves that all names were found, so the list stays lost, also
//!   after a restart. Only the second copy then holds the names, because the file itself would
//!   read as complete. The marker is `true` once that copy has every name that can be found, and
//!   `false` before.
//!
//! The app's engine opens the same folder, so the file names and their content are the app's.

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

/// The files of other devices that this device listed in a channel and did not remove. They come
/// from the logs this device wrote, one per channel it ever used. Those are whole on disk, so the
/// answer needs no peer and no vault key, and it also holds while the channel loads, while an
/// account moves, and after the device was paired again. An error means that a log could not be read.
pub(super) fn listed_by_this_device(store: &Store) -> Result<Vec<Key>, String> {
    let mut listed = HashMap::new();
    let mut removed = HashSet::new();
    // The store records the name each core was made with. Media, views and the old Hyperbee have
    // their own names. A log has the name `local`, or none when it was made from a key.
    let other_cores: HashSet<Key> = store
        .aliases()
        .map_err(text)?
        .into_iter()
        .filter(|(alias, _)| alias.name != "local")
        .map(|(_, discovery_key)| discovery_key)
        .collect();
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
            // Autobee names the channel on each log this device writes. PearTube 0.4.42 used one
            // that did not.
            let unnamed = !has_user_data(&core, "referrer")?;
            if unnamed
                && other_cores.contains(&info.discovery_key)
                && !has_user_data(&core, "autobee/local")?
            {
                continue;
            }
            read_own_log(&core, &auth.key, length, unnamed, &mut listed, &mut removed)?;
        }
    }
    listed.retain(|entry, _| !removed.contains(entry));
    let copies: HashSet<Key> = listed.into_values().collect();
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

fn has_user_data(core: &CoreStorage, name: &str) -> Result<bool, String> {
    Ok(core.get_user_data(name).map_err(text)?.is_some())
}

/// Applies the entries that this device wrote to one channel log. An `unnamed` core counts as a
/// log only if it starts with a channel entry. Another one may be a log that cannot be read, so
/// the list cannot be known.
fn read_own_log(
    core: &CoreStorage,
    key: &Key,
    length: u64,
    unnamed: bool,
    listed: &mut HashMap<String, Key>,
    removed: &mut HashSet<String>,
) -> Result<(), String> {
    let writer = hex_encode(key);
    for index in 0..length {
        // A missing block came from another device with this key: this one keeps all that it writes.
        let op = match core.get_block(index).map_err(text)? {
            Some(block) => autobee::encoding::decode_oplog(block)
                .map_err(text)?
                .value()
                .and_then(decode_op),
            None => None,
        };
        let Some(op) = op else {
            if unnamed && index == 0 {
                return Err(format!("Core {writer} may be a channel log"));
            }
            continue;
        };
        if op["type"] == "remove" {
            removed.extend(op["key"].as_str().map(str::to_owned));
        }
        if op["type"] == "announce"
            && let (Some(id), Some(blobs)) = (op["id"].as_str(), op["blobs"].as_str())
            && let Some(blob_key) = parse_hex32(blobs)
        {
            let offset = op["blob"]["blockOffset"].as_f64().unwrap_or(0.0) as u64;
            let entry = format!("{id}/{writer}/{blobs}:{offset}");
            removed.remove(&entry);
            listed.insert(entry, blob_key);
        }
    }
    Ok(())
}

/// Every copy that the other evidence names: unfinished saves and this device's own logs. Jobs
/// come first: a save that ends in between is then in the log.
pub(super) fn found_copies(store: &Store, storage: &Path) -> Result<Vec<Key>, String> {
    let mut found = job_copies(storage);
    found.extend(listed_by_this_device(store)?);
    Ok(found)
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

const LIST: &str = "kept-copies.json";

pub(super) struct KeptCopies {
    file: ListFile,
    /// The second copy. While the list is lost only this file is written.
    backup: ListFile,
    marker: PathBuf,
    keys: Vec<Key>,
    /// Copies given back before the rebuild ran: it must not bring them back.
    released: HashSet<Key>,
    /// A trace of an earlier list was found: the list stays lost.
    damaged: bool,
    /// The marker says that a save came before the first rebuild: the list is not lost for good.
    first_update: bool,
    lost: bool,
    /// Memory has every name that can be found.
    rebuilt: bool,
    /// The disk has them too.
    stored: bool,
    /// The file was a whole list at the start. A lost list removes it.
    main_complete: bool,
}

struct ListFile {
    path: PathBuf,
    /// The path holds something that could not be read or moved away: it is not written over.
    blocked: bool,
}

/// One copy of the list, as read at the start.
struct ListCopy {
    list: Vec<Key>,
    complete: bool,
    damaged: bool,
}

impl KeptCopies {
    /// `is_new`: this start created the store.
    pub(super) fn load(storage: &Path, is_new: bool) -> Self {
        let mut file = ListFile::new(storage.join(LIST));
        let mut backup = ListFile::new(storage.join(format!("{LIST}.bak")));
        let marker_path = storage.join("kept-copies.lost");
        let had_file = file.path.exists();
        let main = file.read();
        let second = backup.read();
        let no_copy = [&main, &second]
            .iter()
            .all(|copy| !copy.complete && !copy.damaged);
        // In a store that this start created, a marker without any copy of a list, also none set
        // aside, is a stray one.
        if is_new
            && no_copy
            && let Err(error) = std::fs::remove_file(&marker_path)
            && error.kind() != io::ErrorKind::NotFound
        {
            warn("saved files marker not removed", &error);
        }
        let marker = read_marker(&marker_path);
        let first_update = marker == Some(Marker::FirstUpdate) && !main.damaged && !second.damaged;
        let damaged = !first_update && (marker.is_some() || (!main.complete && !no_copy));
        let rebuilt = marker == Some(Marker::Complete) && second.complete && !had_file;
        let mut keys = main.list;
        if first_update {
            keys = union(&keys, second.list);
        } else if damaged {
            let more = if rebuilt {
                second.list
            } else {
                salvage(storage)
            };
            keys = union(&keys, more);
        }
        let mut kept = Self {
            file,
            backup,
            marker: marker_path,
            keys,
            released: HashSet::new(),
            damaged,
            first_update,
            lost: first_update || damaged || !main.complete,
            rebuilt,
            stored: rebuilt,
            main_complete: main.complete,
        };
        if kept.damaged {
            if !kept.stored {
                kept.try_store_lost();
            }
        } else if kept.lost {
            if is_new {
                kept.settle([]);
            }
        } else if !second.complete {
            // From now on a missing list leaves a trace.
            kept.write_backup(&kept.keys.clone());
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

    /// True while [`Self::settle`] can still add names.
    pub(super) fn needs_rebuild(&self) -> bool {
        self.lost && !self.rebuilt
    }

    /// Persists first, then changes memory: a failed write leaves both as they were.
    ///
    /// A lost list is written to the second copy only, also when its rebuild failed: the next
    /// start then finds a trace and looks for the other names again.
    pub(super) fn set(&mut self, key: Key, on: bool) -> io::Result<()> {
        if self.needs_rebuild() {
            if on {
                self.released.remove(&key);
            } else {
                self.released.insert(key);
            }
        }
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
            if self.damaged && !self.stored {
                self.store_lost()?;
            }
            if !self.damaged && !self.first_update {
                self.mark(Marker::FirstUpdate)?;
                self.first_update = true;
            }
            self.backup.write(&next)?;
        } else {
            self.write(&next)?;
        }
        self.keys = next;
        Ok(())
    }

    /// `found` names every copy that the other evidence shows. A list without a trace is complete
    /// with them. A damaged list stays lost: nothing proves that these are all.
    pub(super) fn settle(&mut self, found: impl IntoIterator<Item = Key>) {
        // A second rebuild must not bring back a copy that was given back after the first.
        if !self.needs_rebuild() {
            return;
        }
        let released = std::mem::take(&mut self.released);
        let found = found.into_iter().filter(|key| !released.contains(key));
        self.keys = union(&self.keys, found);
        self.rebuilt = true;
        if self.damaged {
            self.stored = false;
            self.try_store_lost();
            return;
        }
        self.lost = false;
        // A full disk that refuses the file must not keep cleanup off.
        if let Err(error) = self.write(&self.keys.clone()) {
            warn("saved files list not written", &error);
        }
    }

    /// Puts the names of a lost list in the second copy. A failure at any step leaves the marker
    /// or another trace, and the next start looks for the names again.
    fn store_lost(&mut self) -> io::Result<()> {
        if !self.rebuilt {
            self.mark(Marker::Incomplete)?;
        }
        self.backup.write(&self.keys)?;
        if self.rebuilt {
            self.mark(Marker::Complete)?;
        }
        if self.main_complete {
            match std::fs::remove_file(&self.file.path) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        self.stored = true;
        Ok(())
    }

    fn try_store_lost(&mut self) {
        if let Err(error) = self.store_lost() {
            warn("lost list of saved files not stored", &error);
        }
    }

    fn mark(&self, marker: Marker) -> io::Result<()> {
        let text: &[u8] = match marker {
            Marker::Complete => b"true\n",
            Marker::Incomplete => b"false\n",
            Marker::FirstUpdate => b"\"first-update\"\n",
        };
        write_synced(&self.marker, text)
    }

    fn write(&mut self, keys: &[Key]) -> io::Result<()> {
        self.file.write(keys)?;
        self.write_backup(keys);
        // The marker goes last: until then the next start looks for the names again.
        if self.first_update {
            match std::fs::remove_file(&self.marker) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => {
                    warn("saved files marker not removed", &error);
                }
                _ => self.first_update = false,
            }
        }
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
            blocked: false,
        }
    }

    /// Reads this copy. A damaged file is moved to `<path>.corrupt-<unix ms>`. A missing copy is
    /// damaged too when a file set aside earlier proves that there was one.
    fn read(&mut self) -> ListCopy {
        let damaged = ListCopy {
            list: Vec::new(),
            complete: false,
            damaged: true,
        };
        let bytes = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return ListCopy {
                    damaged: has_set_aside_copy(&self.path),
                    ..damaged
                };
            }
            Err(error) => {
                warn("saved files list unreadable", &error);
                self.blocked = true;
                return damaged;
            }
        };
        if let Some(list) = parse(&bytes) {
            return ListCopy {
                list,
                complete: true,
                damaged: false,
            };
        }
        warn("saved files list damaged", &self.path.display());
        // Once the damaged file is moved away, a new one may take its place.
        if let Err(error) = move_aside(&self.path, &bytes) {
            warn("damaged list of saved files not moved away", &error);
            self.blocked = true;
        }
        damaged
    }

    fn write(&mut self, keys: &[Key]) -> io::Result<()> {
        if self.blocked {
            return Err(io::Error::other(
                "the file could not be read, so it is not written over",
            ));
        }
        let list: Vec<String> = keys.iter().map(|key| hex_encode(key)).collect();
        let mut text = serde_json::to_vec(&list)?;
        text.push(b'\n');
        write_synced(&self.path, &text)
    }
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_private_atomic(path, bytes)?;
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        crate::external::store::sync_parent_dir(dir)?;
    }
    Ok(())
}

fn parse(bytes: &[u8]) -> Option<Vec<Key>> {
    let list: Vec<String> = serde_json::from_slice(bytes).ok()?;
    let keys: Option<Vec<Key>> = list
        .iter()
        .map(|text| is_hex64(text).then(|| parse_hex32(text)).flatten())
        .collect();
    Some(union(&[], keys?))
}

/// What `kept-copies.lost` says.
#[derive(Clone, Copy, PartialEq)]
enum Marker {
    /// The second copy has every name that can be found.
    Complete,
    /// Names may be missing.
    Incomplete,
    /// A first update whose rebuild has not finished: the second copy has the saves made since. With
    /// both files whole or missing, the next start is still a first update.
    FirstUpdate,
}

/// `None` without a marker. A marker that cannot be read says that names may be missing.
fn read_marker(path: &Path) -> Option<Marker> {
    match std::fs::read(path) {
        Ok(bytes) => Some(match serde_json::from_slice::<Value>(&bytes) {
            Ok(value) if value == true => Marker::Complete,
            Ok(value) if value == "first-update" => Marker::FirstUpdate,
            _ => Marker::Incomplete,
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => {
            warn("saved files marker unreadable", &error);
            Some(Marker::Incomplete)
        }
    }
}

/// Tells whether a damaged `path` was moved aside before: `<file>.corrupt-*`, or the app's
/// `<file>.quarantine-stage-*` folder that stays when the move could not be finished.
fn has_set_aside_copy(path: &Path) -> bool {
    let (Some(dir), Some(name)) = (
        path.parent(),
        path.file_name().and_then(|name| name.to_str()),
    ) else {
        return false;
    };
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return false,
        Err(error) => {
            warn("saved files folder unreadable", &error);
            return true;
        }
    };
    entries.flatten().any(|entry| {
        entry
            .file_name()
            .to_str()
            .and_then(|entry| entry.strip_prefix(name))
            .is_some_and(|rest| {
                rest.starts_with(".corrupt-") || rest.starts_with(".quarantine-stage-")
            })
    })
}

/// The names in every file that is left of a list, also one set aside: a list that was cut short
/// still names the copies before the cut.
fn salvage(storage: &Path) -> Vec<Key> {
    let entries = match std::fs::read_dir(storage) {
        Ok(entries) => entries,
        Err(error) => {
            warn("saved files folder unreadable", &error);
            return Vec::new();
        }
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        if !entry.file_name().to_string_lossy().starts_with(LIST) {
            continue;
        }
        let mut path = entry.path();
        if path.is_dir() {
            path.push("data");
        }
        match std::fs::read(&path) {
            Ok(bytes) => found.extend(quoted_keys(&bytes)),
            Err(error) => warn("saved files list not searched for names", &error),
        }
    }
    union(&[], found)
}

/// Every complete quoted key in `bytes`.
fn quoted_keys(bytes: &[u8]) -> impl Iterator<Item = Key> + '_ {
    bytes.windows(66).filter_map(|quoted| {
        let text = quoted.strip_prefix(b"\"")?.strip_suffix(b"\"")?;
        let text = std::str::from_utf8(text).ok()?;
        is_hex64(text).then(|| parse_hex32(text)).flatten()
    })
}

fn union(keys: &[Key], more: impl IntoIterator<Item = Key>) -> Vec<Key> {
    let mut out = keys.to_vec();
    let mut seen: HashSet<Key> = keys.iter().copied().collect();
    out.extend(more.into_iter().filter(|key| seen.insert(*key)));
    out
}

/// Moves the damaged `path` to a free `<path>.corrupt-<unix ms>` (then `-1`, `-2`): the copy is
/// written from `bytes`, and after that the file is removed.
fn move_aside(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis());
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    for attempt in 0..=10_000 {
        let mut name = path.as_os_str().to_owned();
        name.push(format!(".corrupt-{stamp}"));
        if attempt > 0 {
            name.push(format!("-{attempt}"));
        }
        match options.open(&name) {
            Ok(mut copy) => {
                // After an error a partial copy stays: it is a trace, and its names are read again.
                copy.write_all(bytes)?;
                copy.sync_all()?;
                std::fs::remove_file(path)?;
                #[cfg(unix)]
                if let Some(dir) = path.parent() {
                    crate::external::store::sync_parent_dir(dir)?;
                }
                return Ok(());
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("no free name for the damaged list"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: Key = [0xaa; 32];
    const B: Key = [0xbb; 32];
    const BACKUP: &str = "kept-copies.json.bak";
    const MARKER: &str = "kept-copies.lost";

    fn list(keys: &[Key]) -> String {
        let keys: Vec<String> = keys.iter().map(|key| hex_encode(key)).collect();
        serde_json::to_string(&keys).expect("test step") + "\n"
    }

    fn read(dir: &Path, name: &str) -> Option<String> {
        std::fs::read_to_string(dir.join(name)).ok()
    }

    fn set_aside(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .expect("test step")
            .map(|entry| entry.expect("test step").path())
            .filter(|path| path.to_string_lossy().contains(".corrupt-"))
            .collect()
    }

    #[test]
    fn a_failed_write_is_an_error_and_changes_nothing() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join(LIST), list(&[A])).expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        // The temp file cannot be made, as on a full disk.
        let blocked = dir.path().join("kept-copies.tmp");
        std::fs::create_dir(&blocked).expect("test step");
        assert!(kept.set(B, true).is_err());
        assert!(!kept.contains(&B));
        assert!(kept.set(A, false).is_err());
        assert!(kept.contains(&A));
        assert_eq!(read(dir.path(), LIST), Some(list(&[A])));

        std::fs::remove_dir(&blocked).expect("test step");
        kept.set(B, true).expect("test step");
        for name in [LIST, BACKUP] {
            assert_eq!(read(dir.path(), name), Some(list(&[A, B])), "{name}");
        }
    }

    #[test]
    fn a_failed_backup_write_does_not_fail_the_save() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join(LIST), "[]").expect("test step");
        std::fs::create_dir(dir.path().join(BACKUP)).expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        assert!(!kept.is_lost());
        kept.set(A, true).expect("test step");
        assert_eq!(read(dir.path(), LIST), Some(list(&[A])));
    }

    #[test]
    fn a_damaged_list_stays_lost_and_only_the_second_copy_is_written() {
        let dir = tempfile::tempdir().expect("test step");
        let cut = &list(&[A, B])[..80];
        std::fs::write(dir.path().join(LIST), cut).expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && kept.needs_rebuild());
        assert!(kept.contains(&A) && !kept.contains(&B));
        let aside = set_aside(dir.path());
        assert_eq!(aside.len(), 1);
        assert_eq!(std::fs::read_to_string(&aside[0]).expect("test step"), cut);
        assert_eq!(read(dir.path(), MARKER).as_deref(), Some("false\n"));
        assert_eq!(read(dir.path(), BACKUP), Some(list(&[A])));

        kept.settle([B]);
        assert!(kept.is_lost() && !kept.needs_rebuild());
        assert_eq!(read(dir.path(), MARKER).as_deref(), Some("true\n"));
        assert_eq!(read(dir.path(), BACKUP), Some(list(&[A, B])));
        kept.set(A, false).expect("test step");
        assert_eq!(
            read(dir.path(), LIST),
            None,
            "the list would read as complete"
        );

        // The next start has every name, and has no rebuild to wait for.
        let kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && !kept.needs_rebuild());
        assert!(kept.contains(&B) && !kept.contains(&A));
    }

    #[test]
    fn each_trace_of_an_earlier_list_keeps_the_list_lost() {
        let traces: [(&str, &str); 5] = [
            (BACKUP, "[]\n"),
            (MARKER, "true\n"),
            (MARKER, "fal"),
            ("kept-copies.json.corrupt-1700000000000", ""),
            ("kept-copies.json.quarantine-stage-7-1/data", ""),
        ];
        for (name, text) in traces {
            let dir = tempfile::tempdir().expect("test step");
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().expect("test step")).expect("test step");
            std::fs::write(path, text).expect("test step");
            let mut kept = KeptCopies::load(dir.path(), false);
            kept.settle([A]);
            assert!(kept.is_lost(), "{name}");
            assert_eq!(read(dir.path(), LIST), None, "{name}");
            assert!(KeptCopies::load(dir.path(), false).is_lost(), "{name}");
        }
    }

    #[test]
    fn a_marker_with_a_whole_list_takes_the_list_away() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join(LIST), list(&[A])).expect("test step");
        std::fs::write(dir.path().join(MARKER), "false\n").expect("test step");
        let kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && kept.needs_rebuild() && kept.contains(&A));
        assert_eq!(read(dir.path(), LIST), None);
        assert_eq!(read(dir.path(), BACKUP), Some(list(&[A])));
    }

    #[test]
    fn no_trace_of_a_list_is_a_first_update() {
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && kept.needs_rebuild());
        assert_eq!(std::fs::read_dir(dir.path()).expect("test step").count(), 0);
        // The rebuild comes first, then the changes: each one is written at once.
        kept.settle([B]);
        assert!(!kept.is_lost() && !kept.needs_rebuild());
        kept.set(A, true).expect("test step");
        kept.set(B, false).expect("test step");
        for name in [LIST, BACKUP] {
            assert_eq!(read(dir.path(), name), Some(list(&[A])), "{name}");
        }
        assert_eq!(read(dir.path(), MARKER), None);
        assert!(set_aside(dir.path()).is_empty());
        let keys = starts_as_an_ordinary_store(dir.path(), &[], "after the rebuild");
        assert_eq!(keys, [A]);
    }

    #[test]
    fn a_second_rebuild_does_not_bring_back_a_copy_that_was_given_back() {
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        kept.settle([A, B]);
        kept.set(A, false).expect("test step");
        // A slower reader of the logs settles second, with what it read before the removal.
        kept.settle([A, B]);
        assert!(!kept.contains(&A) && kept.contains(&B));
        for name in [LIST, BACKUP] {
            assert_eq!(read(dir.path(), name), Some(list(&[B])), "{name}");
        }
        let kept = KeptCopies::load(dir.path(), false);
        assert!(!kept.is_lost() && !kept.contains(&A) && kept.contains(&B));
    }

    #[test]
    fn a_change_before_the_rebuild_goes_to_the_second_copy_and_the_list_stays_lost() {
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && kept.needs_rebuild());
        // The rebuild did not work. The second copy alone is a trace for the next start.
        kept.set(A, true).expect("test step");
        assert!(kept.is_lost() && kept.contains(&A));
        assert_eq!(read(dir.path(), BACKUP), Some(list(&[A])));
        assert_eq!(read(dir.path(), LIST), None);

        for start in ["second start", "third start"] {
            let kept = KeptCopies::load(dir.path(), false);
            assert!(kept.is_lost() && kept.contains(&A), "{start}");
            assert_eq!(read(dir.path(), LIST), None, "{start}");
            assert_eq!(read(dir.path(), BACKUP), Some(list(&[A])), "{start}");
        }
    }

    #[test]
    fn a_new_store_starts_with_a_whole_list_and_drops_a_stray_marker() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join(MARKER), "true\n").expect("test step");
        let kept = KeptCopies::load(dir.path(), true);
        assert!(!kept.is_lost());
        assert_eq!(read(dir.path(), LIST), Some(list(&[])));
        assert_eq!(read(dir.path(), MARKER), None);
    }

    /// Starts twice on `dir`. A first update without a list finds `found`. The store must not
    /// have a lost list, a marker or a file set aside. Returns the names after the second start.
    fn starts_as_an_ordinary_store(dir: &Path, found: &[Key], what: &str) -> Vec<Key> {
        let mut keys = Vec::new();
        for start in ["first start", "second start"] {
            let second_copy_alone = dir.join(BACKUP).exists() && !dir.join(LIST).exists();
            assert!(!second_copy_alone, "{what}, {start}: a second copy alone");
            let mut kept = KeptCopies::load(dir, false);
            if kept.needs_rebuild() {
                kept.settle(found.iter().copied());
            }
            assert!(!kept.is_lost(), "{what}, {start}: lost");
            assert_eq!(read(dir, MARKER), None, "{what}, {start}: marker");
            assert!(set_aside(dir).is_empty(), "{what}, {start}: set aside");
            keys = kept.iter().copied().collect();
            keys.sort_unstable();
        }
        keys
    }

    #[test]
    fn an_empty_list_with_or_without_a_line_feed_is_a_whole_list() {
        for text in ["[]", "[]\n"] {
            let dir = tempfile::tempdir().expect("test step");
            std::fs::write(dir.path().join(LIST), text).expect("test step");
            for start in ["first start", "second start"] {
                let kept = KeptCopies::load(dir.path(), false);
                assert!(!kept.is_lost(), "{text:?}, {start}: lost");
                assert!(!kept.needs_rebuild(), "{text:?}, {start}: rebuild");
                assert_eq!(kept.iter().count(), 0, "{text:?}, {start}");
                assert_eq!(read(dir.path(), MARKER), None, "{text:?}, {start}");
                assert!(set_aside(dir.path()).is_empty(), "{text:?}, {start}");
                assert_eq!(read(dir.path(), LIST).as_deref(), Some(text), "{start}");
            }
        }
    }

    #[test]
    fn a_second_copy_alone_keeps_the_names_that_it_has() {
        let dir = tempfile::tempdir().expect("test step");
        std::fs::write(dir.path().join(BACKUP), list(&[A])).expect("test step");
        let kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost() && kept.contains(&A));
    }

    /// The temp file of `kept-copies.json`, and that of `kept-copies.json.bak`.
    const LIST_TEMP: &str = "kept-copies.tmp";
    const BACKUP_TEMP: &str = "kept-copies.json.tmp";

    /// Puts a folder at `temp`, so that the write through it fails, runs `change`, and leaves a
    /// cut temp file there, as a kill during that write does.
    fn killed_at(dir: &Path, temp: &str, change: impl FnOnce()) {
        std::fs::create_dir(dir.join(temp)).expect("test step");
        change();
        std::fs::remove_dir(dir.join(temp)).expect("test step");
        std::fs::write(dir.join(temp), "[\"aa").expect("test step");
    }

    #[test]
    fn a_kill_at_each_step_of_a_save_or_a_removal_leaves_a_whole_list() {
        let changes: [(&str, Key, bool, &[Key]); 2] =
            [("save", B, true, &[A, B]), ("removal", A, false, &[])];
        for (what, key, on, after) in changes {
            let start = || {
                let dir = tempfile::tempdir().expect("test step");
                for name in [LIST, BACKUP] {
                    std::fs::write(dir.path().join(name), list(&[A])).expect("test step");
                }
                dir
            };

            // The list is not written.
            let dir = start();
            let mut kept = KeptCopies::load(dir.path(), false);
            killed_at(dir.path(), LIST_TEMP, || {
                assert!(kept.set(key, on).is_err(), "{what}");
            });
            for name in [LIST, BACKUP] {
                assert_eq!(read(dir.path(), name), Some(list(&[A])), "{what} {name}");
            }
            let keys = starts_as_an_ordinary_store(dir.path(), &[], what);
            assert_eq!(keys, [A], "{what}: the list is not written");

            // The list is written, and the second copy is not.
            let dir = start();
            let mut kept = KeptCopies::load(dir.path(), false);
            killed_at(dir.path(), BACKUP_TEMP, || {
                kept.set(key, on).expect("test step");
            });
            assert_eq!(read(dir.path(), LIST), Some(list(after)), "{what}");
            assert_eq!(read(dir.path(), BACKUP), Some(list(&[A])), "{what}");
            let keys = starts_as_an_ordinary_store(dir.path(), &[], what);
            assert_eq!(keys, after, "{what}: the second copy is not written");

            // Both are written.
            let dir = start();
            let mut kept = KeptCopies::load(dir.path(), false);
            kept.set(key, on).expect("test step");
            let keys = starts_as_an_ordinary_store(dir.path(), &[], what);
            assert_eq!(keys, after, "{what}: both are written");
        }
    }

    /// The first look for the names failed, and a save came after it.
    fn saved_before_the_rebuild() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        kept.set(A, true).expect("test step");
        dir
    }

    #[test]
    fn a_save_before_the_first_rebuild_leaves_a_list_that_a_later_rebuild_completes() {
        let dir = saved_before_the_rebuild();
        assert_eq!(
            read(dir.path(), MARKER).as_deref(),
            Some("\"first-update\"\n")
        );
        for start in ["first start", "second start"] {
            let kept = KeptCopies::load(dir.path(), false);
            assert!(kept.is_lost() && kept.needs_rebuild(), "{start}");
            assert!(kept.contains(&A), "{start}");
        }
        KeptCopies::load(dir.path(), false).settle([B]);
        assert_eq!(read(dir.path(), LIST), Some(list(&[A, B])));
        assert_eq!(read(dir.path(), BACKUP), Some(list(&[A, B])));
        assert_eq!(read(dir.path(), MARKER), None);
        assert!(!KeptCopies::load(dir.path(), false).is_lost());

        std::fs::remove_file(dir.path().join(LIST)).expect("test step");
        KeptCopies::load(dir.path(), false).settle([]);
        let kept = KeptCopies::load(dir.path(), false);
        assert!(kept.is_lost(), "a second copy without the marker");
    }

    #[test]
    fn a_list_damaged_after_the_first_update_finished_is_lost() {
        let dir = saved_before_the_rebuild();
        KeptCopies::load(dir.path(), false).settle([B]);
        let cut = format!("[\"{}\",\"bb", hex_encode(&A));
        std::fs::write(dir.path().join(LIST), cut).expect("test step");
        for start in ["first start", "second start"] {
            let mut kept = KeptCopies::load(dir.path(), false);
            kept.settle([]);
            assert!(kept.is_lost(), "{start}");
            assert!(kept.contains(&A) && kept.contains(&B), "{start}");
        }
    }

    #[test]
    fn while_the_list_is_lost_a_change_that_cannot_be_written_is_an_error() {
        for (text, rebuilt) in [(Some("["), true), (Some("["), false), (None, false)] {
            let what = format!("damaged: {}, rebuilt: {rebuilt}", text.is_some());
            let dir = tempfile::tempdir().expect("test step");
            if let Some(text) = text {
                std::fs::write(dir.path().join(LIST), text).expect("test step");
            }
            let mut kept = KeptCopies::load(dir.path(), false);
            if rebuilt {
                kept.settle([]);
            }
            kept.set(A, true).expect("test step");
            assert!(kept.is_lost(), "{what}");
            // The temp file of the second copy cannot be made, as on a full disk.
            let blocked = dir.path().join(BACKUP_TEMP);
            std::fs::create_dir(&blocked).expect("test step");
            assert!(kept.set(B, true).is_err(), "{what}: a save");
            assert!(kept.set(A, false).is_err(), "{what}: a removal");
            assert!(kept.contains(&A) && !kept.contains(&B), "{what}");

            std::fs::remove_dir(&blocked).expect("test step");
            let kept = KeptCopies::load(dir.path(), false);
            assert!(kept.contains(&A) && !kept.contains(&B), "{what}: restart");
        }
    }

    #[test]
    fn a_kill_around_a_save_before_the_first_rebuild_leaves_no_lost_list() {
        // The marker is written, and the save is not.
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        killed_at(dir.path(), BACKUP_TEMP, || {
            assert!(kept.set(A, true).is_err());
        });
        assert!(read(dir.path(), MARKER).is_some());
        let keys = starts_as_an_ordinary_store(dir.path(), &[B], "the marker alone");
        assert_eq!(keys, [B]);

        // The rebuild finds the names, and the list is not written.
        let dir = saved_before_the_rebuild();
        let mut kept = KeptCopies::load(dir.path(), false);
        killed_at(dir.path(), LIST_TEMP, || kept.settle([B]));
        assert!(read(dir.path(), MARKER).is_some());
        let kept = KeptCopies::load(dir.path(), false);
        assert!(kept.needs_rebuild() && kept.contains(&A));

        // Both are written, and the marker is still there.
        let dir = saved_before_the_rebuild();
        for name in [LIST, BACKUP] {
            std::fs::write(dir.path().join(name), list(&[A, B])).expect("test step");
        }
        let keys = starts_as_an_ordinary_store(dir.path(), &[B], "both are written");
        assert_eq!(keys, [A, B]);
    }

    #[test]
    fn a_file_damaged_before_the_first_rebuild_leaves_a_lost_list() {
        for name in [LIST, BACKUP, MARKER] {
            let dir = saved_before_the_rebuild();
            let text = format!("[\"{}\",\"bb", hex_encode(&A));
            std::fs::write(dir.path().join(name), text).expect("test step");
            for start in ["first start", "second start"] {
                let mut kept = KeptCopies::load(dir.path(), false);
                kept.settle([B]);
                assert!(kept.is_lost(), "{name}, {start}");
                assert!(kept.contains(&A) && kept.contains(&B), "{name}, {start}");
            }
        }
    }

    #[test]
    fn a_kill_at_each_step_of_a_first_update_without_a_list_leaves_no_lost_list() {
        // Nothing is written: the next start is a first update again.
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        killed_at(dir.path(), LIST_TEMP, || kept.settle([A]));
        assert!(!kept.is_lost());
        assert_eq!(read(dir.path(), LIST), None);
        assert_eq!(read(dir.path(), BACKUP), None);
        let keys = starts_as_an_ordinary_store(dir.path(), &[A], "nothing is written");
        assert_eq!(keys, [A]);

        // The list is written, and the second copy is not.
        let dir = tempfile::tempdir().expect("test step");
        let mut kept = KeptCopies::load(dir.path(), false);
        killed_at(dir.path(), BACKUP_TEMP, || kept.settle([A]));
        assert_eq!(read(dir.path(), LIST), Some(list(&[A])));
        assert_eq!(read(dir.path(), BACKUP), None);
        let keys = starts_as_an_ordinary_store(dir.path(), &[], "no second copy");
        assert_eq!(keys, [A]);

        // Both are written.
        let dir = tempfile::tempdir().expect("test step");
        KeptCopies::load(dir.path(), false).settle([A]);
        let keys = starts_as_an_ordinary_store(dir.path(), &[], "both are written");
        assert_eq!(keys, [A]);
    }

    #[test]
    fn json_that_is_not_a_list_of_keys_is_lost() {
        for text in ["", "null", "{}", "[1]", "[\"ab\"]", "[null]"] {
            let dir = tempfile::tempdir().expect("test step");
            std::fs::write(dir.path().join(LIST), text).expect("test step");
            assert!(KeptCopies::load(dir.path(), false).is_lost(), "{text:?}");
        }
    }
}
