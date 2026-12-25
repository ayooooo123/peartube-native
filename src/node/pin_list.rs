//! `src/node/pin-list.js`: the downloads the user asked for (`pins.json`).
//!
//! Nothing else on the device names them, so a second copy is written after each change. The first
//! start writes both files, also when they are empty: from then on a missing `pins.json` means that
//! the file was lost, and the second copy replaces it. When neither copy is complete, the list holds
//! the valid entries of both, and [`PinList::is_lost`] stays true, also after a restart
//! (`pins.lost`): any cached file may then be a download, so no cleanup may choose what to delete.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;

use super::blobs::warn;
use crate::external::store::{
    StateReadError, clear_state_file_block, has_set_aside_copy, load_json_state, write_json_state,
};
use crate::protocol::is_hex64;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PinBlob {
    pub block_offset: u64,
    pub block_length: u64,
    pub byte_length: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PinRecord {
    pub key: String,
    pub id: String,
    pub title: String,
    pub blobs: String,
    pub blob: PinBlob,
    pub size: u64,
    pub channel: String,
    pub at: u64,
}

impl PinRecord {
    /// `validPin`: only the entry key and the place of the file are required.
    fn from_value(pin: &Value) -> Option<Self> {
        let text = |field: &str| pin[field].as_str().unwrap_or_default().to_owned();
        let number = |value: &Value| value.as_f64().unwrap_or_default() as u64;
        let (key, blobs, blob) = (text("key"), text("blobs"), &pin["blob"]);
        if key.is_empty() || !is_hex64(&blobs) {
            return None;
        }
        Some(Self {
            key,
            id: text("id"),
            title: text("title"),
            blobs,
            blob: PinBlob {
                block_offset: blob["blockOffset"].as_u64()?,
                block_length: blob["blockLength"].as_u64()?,
                byte_length: number(&blob["byteLength"]),
            },
            size: number(&pin["size"]),
            channel: text("channel"),
            at: number(&pin["at"]),
        })
    }
}

/// One copy of the list, as it was found. Neither `complete` nor `damaged`: there was none.
struct Copy {
    /// Its valid entries.
    pins: Vec<PinRecord>,
    complete: bool,
    damaged: bool,
}

impl Copy {
    /// One bad entry makes the copy damaged, and the file is set aside. A missing copy is damaged
    /// too when a file set aside earlier proves that there was one.
    fn read(path: &Path) -> Self {
        let mut pins = Vec::new();
        let found = load_json_state(
            path,
            || false,
            |bytes| {
                let list = serde_json::from_slice::<Vec<Value>>(bytes)
                    .map_err(|error| error.to_string())?;
                pins.extend(list.iter().filter_map(PinRecord::from_value));
                if pins.len() < list.len() {
                    return Err("an entry is damaged".to_owned());
                }
                Ok(true)
            },
        )
        .and_then(|found| Ok((found, !found && has_set_aside_copy(path)?)));
        let (complete, damaged) = found.unwrap_or_else(|error| {
            warn("downloads list not read", &error.message());
            // Once the damaged file is moved away, a new one may take its place.
            if matches!(path.try_exists(), Ok(false)) {
                clear_state_file_block(path);
            }
            (false, true)
        });
        Self {
            pins,
            complete,
            damaged,
        }
    }
}

type Write = fn(&Path, &[u8]) -> Result<(), StateReadError>;

pub(super) struct PinList {
    file: PathBuf,
    backup: PathBuf,
    marker: PathBuf,
    lost: bool,
    write: Write,
}

impl PinList {
    /// Reads the list and repairs its files. In a store that this start created (`is_new`), a
    /// marker without any trace of a list is a leftover, so nothing is lost.
    pub fn load(storage: &Path, is_new: bool) -> (Self, Vec<PinRecord>) {
        Self::load_with(storage, is_new, write_json_state)
    }

    fn load_with(storage: &Path, is_new: bool, write: Write) -> (Self, Vec<PinRecord>) {
        let marker = storage.join("pins.lost");
        let mut list = Self {
            file: storage.join("pins.json"),
            backup: storage.join("pins.json.bak"),
            lost: marker.exists(),
            marker,
            write,
        };
        let main = Copy::read(&list.file);
        let second = Copy::read(&list.backup);
        let no_trace = [&main, &second]
            .iter()
            .all(|copy| !copy.complete && !copy.damaged);
        let mut pins = main.pins;
        if !main.complete {
            // A second copy without a download that the damaged list still names missed a change,
            // so it is not complete.
            let named: HashSet<&str> = second.pins.iter().map(|pin| pin.key.as_str()).collect();
            let restored =
                second.complete && pins.iter().all(|pin| named.contains(pin.key.as_str()));
            if restored {
                pins = second.pins;
            } else {
                list.lost |= main.damaged || second.damaged;
                let known: HashSet<String> = pins.iter().map(|pin| pin.key.clone()).collect();
                let more = second.pins.into_iter();
                pins.extend(more.filter(|pin| !known.contains(&pin.key)));
            }
        }
        if is_new && no_trace && list.lost {
            list.lost = false;
            if list.marker.exists()
                && let Err(error) = std::fs::remove_file(&list.marker)
            {
                warn("downloads list marker not removed", &error);
            }
        }
        if main.complete {
            list.save_backup(&pins);
        } else if let Err(error) = list.save(&pins) {
            warn("downloads list not repaired", &error.message());
        }
        (list, pins)
    }

    pub fn is_lost(&self) -> bool {
        self.lost
    }

    /// An error means that the list did not change.
    pub fn save(&self, pins: &impl Serialize) -> Result<(), StateReadError> {
        // The marker comes before the list: without it, the new list would read as complete at the
        // next start.
        if self.lost && !self.marker.exists() {
            (self.write)(&self.marker, b"true\n")?;
        }
        self.write_copy(&self.file, pins)?;
        self.save_backup(pins);
        Ok(())
    }

    fn save_backup(&self, pins: &impl Serialize) {
        if let Err(error) = self.write_copy(&self.backup, pins) {
            warn(
                "second copy of the downloads list not written",
                &error.message(),
            );
        }
    }

    fn write_copy(&self, path: &Path, pins: &impl Serialize) -> Result<(), StateReadError> {
        let mut bytes = serde_json::to_vec(pins).map_err(|error| StateReadError::Unreadable {
            source: error.into(),
        })?;
        bytes.push(b'\n');
        (self.write)(path, &bytes)
    }
}

/// The unit cases of the app's `test/pins-list-lost.test.js`.
#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::json;

    use super::*;

    const LIST: &str = "pins.json";
    const BACKUP: &str = "pins.json.bak";
    const MARKER: &str = "pins.lost";

    thread_local! {
        static DISK_FULL: Cell<bool> = const { Cell::new(false) };
    }

    fn full() -> StateReadError {
        StateReadError::Unreadable {
            source: std::io::Error::other("no space left on device"),
        }
    }

    fn write_unless_full(path: &Path, bytes: &[u8]) -> Result<(), StateReadError> {
        if DISK_FULL.get() {
            return Err(full());
        }
        write_json_state(path, bytes)
    }

    fn write_no_marker(path: &Path, bytes: &[u8]) -> Result<(), StateReadError> {
        if path.ends_with(MARKER) {
            return Err(full());
        }
        write_json_state(path, bytes)
    }

    fn pin(key: &str) -> Value {
        json!({
            "key": key, "blobs": format!("{:0>64}", hex_of(key)),
            "blob": { "blockOffset": 0, "blockLength": 1 }
        })
    }

    fn hex_of(key: &str) -> String {
        crate::protocol::hex_encode(key.as_bytes())
    }

    /// A store folder with these files; a string is written as it is.
    fn store(files: &[(&str, Value)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, value) in files {
            let text = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
            std::fs::write(dir.path().join(name), text).expect("write file");
        }
        dir
    }

    fn start(dir: &tempfile::TempDir) -> (bool, Vec<String>) {
        let (list, pins) = PinList::load_with(dir.path(), false, write_unless_full);
        (list.is_lost(), keys(&pins))
    }

    fn keys(pins: &[PinRecord]) -> Vec<String> {
        let mut keys: Vec<String> = pins.iter().map(|pin| pin.key.clone()).collect();
        keys.sort();
        keys
    }

    fn records(pins: &[Value]) -> Vec<PinRecord> {
        pins.iter().filter_map(PinRecord::from_value).collect()
    }

    fn on_disk(dir: &tempfile::TempDir, name: &str) -> Value {
        let text = std::fs::read_to_string(dir.path().join(name)).expect("read file");
        serde_json::from_str(&text).expect("json")
    }

    fn assert_set_aside(dir: &tempfile::TempDir, name: &str, value: &Value) {
        let aside: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read folder")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("name")
            })
            .filter(|entry| entry.starts_with(&format!("{name}.corrupt-")))
            .collect();
        assert_eq!(aside.len(), 1, "the damaged {name} is set aside");
        assert_eq!(&on_disk(dir, &aside[0]), value);
    }

    fn bad() -> Value {
        json!({ "key": "bad" })
    }

    /// Two starts give the same answer, and the damaged list is set aside once.
    fn damaged_list_gives(list: Value, backup: Option<Value>, lost: bool, listed: &[&str]) {
        let mut files = vec![(LIST, list.clone())];
        files.extend(backup.map(|backup| (BACKUP, backup)));
        let dir = store(&files);
        for start_no in 1..=2 {
            let (is_lost, kept) = start(&dir);
            assert_eq!(is_lost, lost, "start {start_no}: lost");
            assert_eq!(kept, listed, "start {start_no}: the entries");
        }
        assert_set_aside(&dir, LIST, &list);
    }

    #[test]
    fn all_entries_bad_and_no_second_copy_is_lost() {
        damaged_list_gives(json!([bad(), null]), None, true, &[]);
    }

    #[test]
    fn one_bad_entry_and_no_second_copy_keeps_the_good_ones_and_is_lost() {
        damaged_list_gives(json!([pin("a"), bad(), pin("b")]), None, true, &["a", "b"]);
    }

    #[test]
    fn a_bad_entry_in_both_copies_keeps_the_good_ones_of_both_and_is_lost() {
        let backup = json!([bad(), pin("b")]);
        damaged_list_gives(json!([pin("a"), bad()]), Some(backup), true, &["a", "b"]);
    }

    #[test]
    fn a_second_copy_without_a_download_that_the_damaged_list_has_is_not_complete() {
        let list = json!([pin("a"), bad(), pin("b")]);
        damaged_list_gives(list, Some(json!([pin("a")])), true, &["a", "b"]);
    }

    #[test]
    fn all_entries_bad_and_a_complete_second_copy_loses_nothing() {
        let backup = json!([pin("a"), pin("b"), pin("c")]);
        damaged_list_gives(json!([bad()]), Some(backup), false, &["a", "b", "c"]);
    }

    #[test]
    fn one_bad_entry_and_a_complete_second_copy_loses_nothing() {
        let list = json!([pin("a"), bad(), pin("b")]);
        let backup = json!([pin("a"), pin("b"), pin("c")]);
        damaged_list_gives(list, Some(backup), false, &["a", "b", "c"]);
    }

    #[test]
    fn two_damaged_copies_and_a_full_disk_are_still_lost_at_the_next_start() {
        let dir = store(&[(LIST, json!("[")), (BACKUP, json!("["))]);
        for (start_no, disk_full) in [true, true, false, false].into_iter().enumerate() {
            DISK_FULL.set(disk_full);
            assert!(start(&dir).0, "start {start_no}");
        }
        assert!(dir.path().join(MARKER).exists(), "the marker is written");
    }

    /// No copy of the list is there, and what is in the folder proves that there was one.
    fn is_lost_and_can_save(dir: &tempfile::TempDir) {
        let (list, _) = PinList::load(dir.path(), false);
        assert!(list.is_lost(), "a file set aside proves the loss");
        assert!(list.save(&records(&[pin("a")])).is_ok(), "a save works");
        assert_eq!(start(dir), (true, vec!["a".to_owned()]), "after a restart");
    }

    /// What a full disk leaves when the damaged file is moved but cannot get its final name.
    fn with_stage_folder(name: &str) -> tempfile::TempDir {
        let dir = store(&[]);
        let stage = dir.path().join(format!("{name}.quarantine-stage-4242-1"));
        std::fs::create_dir(&stage).expect("stage folder");
        std::fs::write(stage.join("data"), "[").expect("write file");
        dir
    }

    #[test]
    fn a_missing_list_beside_a_damaged_list_set_aside_is_lost() {
        is_lost_and_can_save(&store(&[("pins.json.corrupt-1700000000000", json!("["))]));
    }

    #[test]
    fn a_missing_list_beside_a_damaged_second_copy_set_aside_is_lost() {
        is_lost_and_can_save(&store(&[(
            "pins.json.bak.corrupt-1700000000000",
            json!("["),
        )]));
    }

    #[test]
    fn a_missing_list_whose_move_stopped_halfway_is_lost() {
        is_lost_and_can_save(&with_stage_folder(LIST));
    }

    #[test]
    fn a_missing_second_copy_whose_move_stopped_halfway_is_lost() {
        is_lost_and_can_save(&with_stage_folder(BACKUP));
    }

    fn save_after_a_full_disk_stays_lost(files: &[(&str, Value)]) {
        let dir = store(files);
        DISK_FULL.set(true);
        let (list, _) = PinList::load_with(dir.path(), false, write_unless_full);
        DISK_FULL.set(false);
        assert!(list.save(&records(&[pin("a")])).is_ok(), "the save works");
        assert_eq!(start(&dir), (true, vec!["a".to_owned()]), "after a restart");
    }

    #[test]
    fn a_download_saved_after_a_full_disk_does_not_hide_two_damaged_copies() {
        save_after_a_full_disk_stays_lost(&[(LIST, json!("[")), (BACKUP, json!("["))]);
    }

    #[test]
    fn a_download_saved_after_a_full_disk_does_not_hide_a_damaged_second_copy() {
        save_after_a_full_disk_stays_lost(&[(BACKUP, json!("["))]);
    }

    #[test]
    fn a_save_to_a_lost_list_fails_when_the_marker_cannot_be_written() {
        let dir = store(&[(BACKUP, json!("["))]);
        let (list, _) = PinList::load_with(dir.path(), false, write_no_marker);
        assert!(list.save(&records(&[pin("a")])).is_err());
        assert!(!dir.path().join(LIST).exists(), "the list is not written");
    }

    #[test]
    fn a_new_store_and_one_that_never_had_a_list_are_not_lost() {
        for is_new in [true, false] {
            let dir = store(&[]);
            assert!(!PinList::load(dir.path(), is_new).0.is_lost());
            assert!(!start(&dir).0, "also after a restart");
        }
    }

    #[test]
    fn a_stray_marker_in_a_new_store_is_cleared() {
        let dir = store(&[(MARKER, json!(true))]);
        assert!(!PinList::load(dir.path(), true).0.is_lost());
        assert!(!start(&dir).0, "and stays so");
    }

    #[test]
    fn two_damaged_copies_in_a_new_store_are_lost() {
        let dir = store(&[(LIST, json!("[")), (BACKUP, json!("["))]);
        for start_no in 1..=2 {
            let (list, _) = PinList::load(dir.path(), true);
            assert!(list.is_lost(), "start {start_no}");
        }
    }

    #[test]
    fn a_damaged_list_set_aside_in_a_new_store_is_lost() {
        let dir = store(&[("pins.json.corrupt-1700000000000", json!("["))]);
        assert!(PinList::load(dir.path(), true).0.is_lost());
    }

    #[test]
    fn a_damaged_second_copy_set_aside_in_a_new_store_is_lost() {
        let dir = store(&[("pins.json.bak.corrupt-1700000000000", json!("["))]);
        assert!(PinList::load(dir.path(), true).0.is_lost());
    }

    #[test]
    fn a_list_whose_move_stopped_halfway_in_a_new_store_is_lost() {
        let dir = with_stage_folder(LIST);
        assert!(PinList::load(dir.path(), true).0.is_lost());
    }

    #[test]
    fn a_second_copy_whose_move_stopped_halfway_in_a_new_store_is_lost() {
        let dir = with_stage_folder(BACKUP);
        assert!(PinList::load(dir.path(), true).0.is_lost());
    }

    #[test]
    fn a_list_restored_from_its_second_copy_stays_complete_beside_the_file_set_aside() {
        let dir = store(&[(LIST, json!("[")), (BACKUP, json!([pin("a"), pin("b")]))]);
        // The restored list cannot be written at first, so the next start needs the second copy
        // again.
        for disk_full in [true, false, false] {
            DISK_FULL.set(disk_full);
            assert_eq!(start(&dir), (false, vec!["a".to_owned(), "b".to_owned()]));
        }
        assert_eq!(on_disk(&dir, LIST).as_array().map(Vec::len), Some(2));
    }

    #[test]
    fn a_damaged_second_copy_is_replaced_from_a_complete_list() {
        let dir = store(&[(LIST, json!([pin("a")])), (BACKUP, json!("["))]);
        for disk_full in [true, false] {
            DISK_FULL.set(disk_full);
            assert!(!start(&dir).0);
        }
        assert_eq!(on_disk(&dir, BACKUP)[0]["key"], "a");
    }
}
