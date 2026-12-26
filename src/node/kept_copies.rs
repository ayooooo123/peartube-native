//! Saved copies are not cache. Only a complete scan of this device's writer logs
//! can replace a lost list; an empty file or old backup is not proof of absence.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use hypercore::storage::{InfoOptions, Store};
use serde_json::Value;

use super::blobs::parse_hex32;
use crate::external::store::{clear_state_file_block, load_json_state, write_json_state};
use crate::protocol::{decode_op, hex_encode, is_hex64};

type Key = [u8; 32];
const LIST: &str = "kept-copies.json";
const BACKUP: &str = "kept-copies.json.bak";

#[derive(Default)]
pub(super) struct KeptCopies {
    pub keys: HashSet<Key>,
    pub known: bool,
}

impl KeptCopies {
    pub fn load(storage: &Path) -> Self {
        let mut kept = Self::default();
        kept.known = kept.read(&storage.join(LIST)) && !kept.keys.is_empty();
        if !kept.known {
            kept.read(&storage.join(BACKUP));
        }
        kept
    }

    fn read(&mut self, path: &Path) -> bool {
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
                true
            }
            Ok(None) => false,
            Err(err) => {
                eprintln!("saved files load failed: {}", err.message());
                if let Some(backup) = err.quarantine_path(path) {
                    if let Ok(text) = std::fs::read_to_string(backup) {
                        self.keys
                            .extend(text.split('"').skip(1).step_by(2).filter_map(parse_hex32));
                    }
                    clear_state_file_block(path);
                }
                false
            }
        }
    }

    pub fn set(&mut self, storage: &Path, key: Key, on: bool) {
        if self.keys.contains(&key) == on {
            return;
        }
        if on {
            self.keys.insert(key);
        } else {
            self.keys.remove(&key);
        }
        if !self.save(storage) {
            if on {
                self.keys.remove(&key);
            } else {
                self.keys.insert(key);
            }
        }
    }

    pub fn settle(&mut self, storage: &Path, found: HashSet<Key>) {
        self.keys.extend(found);
        self.known = true;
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

/// Read local storage directly: no peers, current account or unlocked vault required.
/// A missing block or failed read discards the *entire* candidate result.
pub(super) fn rebuild(
    store: &Store,
    storage: &Path,
    closing: impl Fn() -> bool,
) -> Option<HashSet<Key>> {
    let mut listed = HashMap::new();
    let mut removed = HashSet::new();
    let options = InfoOptions {
        auth: true,
        head: true,
        hints: false,
    };
    for batch in store.cores().ok()?.chunks(256) {
        for info in store.get_infos(batch, options).ok()?.into_iter().flatten() {
            if closing() {
                return None;
            }
            let Some(auth) = info.auth.filter(|a| a.key_pair.is_some()) else {
                continue;
            };
            let Some(head) = info.head.filter(|h| h.length != 0) else {
                continue;
            };
            let core = store.resume_core(&info.discovery_key).ok()??;
            if core.get_user_data("referrer").ok()?.is_none() {
                continue;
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
    let mut copies = HashSet::new();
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
    if let Ok(bytes) = std::fs::read(storage.join("jobs.json"))
        && let Ok(jobs) = serde_json::from_slice::<Vec<Value>>(&bytes)
    {
        for job in jobs {
            if job["status"] == "cancelled" || job["announcedVerified"] == true {
                continue;
            }
            for field in ["announce", "existing"] {
                if let Some(key) = job[field]["blobs"].as_str().and_then(parse_hex32) {
                    copies.insert(key);
                }
            }
        }
    }
    Some(copies)
}
