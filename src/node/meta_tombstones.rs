//! Tombstones for removed metadata records, and the metadata disk caches with their size limits
//! (port of `src/node/meta-tombstones.js`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde::Serialize;
use serde_json::Value;

use crate::node::meta_helpers::{ArtDiskCache, CardDiskCache, DetailDiskCache, write_private_file};
use crate::protocol::is_hex64;

pub const DEFAULT_TOMBSTONE_MAX: usize = 5000;

const MIB: u64 = 1024 * 1024;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|err| err.into_inner())
}

fn is_meta_record_key(key: &str) -> bool {
    key.starts_with("card/") || key.starts_with("detail/")
}

fn clean_source(source_key: &str) -> Option<String> {
    let src = source_key.trim().to_ascii_lowercase();
    is_hex64(&src).then_some(src)
}

type Tombstone = (String, String);

#[derive(Default)]
struct TombstoneState {
    /// `(source key, record key)` to its insertion sequence.
    entries: HashMap<Tombstone, u64>,
    /// Insertion sequence to `(source key, record key)`. The smallest sequence is the oldest.
    order: BTreeMap<u64, Tombstone>,
    /// Record key to the sources that removed it.
    by_key: HashMap<String, HashSet<String>>,
    next_seq: u64,
}

impl TombstoneState {
    fn unlink_key(&mut self, source: &str, key: &str) {
        if let Some(sources) = self.by_key.get_mut(key) {
            sources.remove(source);
            if sources.is_empty() {
                self.by_key.remove(key);
            }
        }
    }

    fn add(&mut self, source: &str, key: &str, max_entries: usize) {
        let id = (source.to_owned(), key.to_owned());
        if let Some(seq) = self.entries.remove(&id) {
            self.order.remove(&seq);
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.order.insert(seq, id.clone());
        self.entries.insert(id, seq);
        self.by_key
            .entry(key.to_owned())
            .or_default()
            .insert(source.to_owned());
        while self.entries.len() > max_entries {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
            self.unlink_key(&oldest.0, &oldest.1);
        }
    }

    fn delete(&mut self, source: &str, key: &str) -> bool {
        let Some(seq) = self.entries.remove(&(source.to_owned(), key.to_owned())) else {
            return false;
        };
        self.order.remove(&seq);
        self.unlink_key(source, key);
        true
    }
}

/// The card and detail removals that each metadata source applied.
///
/// A removed record must not come back from the peer mesh, so the removals are kept in
/// `<storage>/meta-tombstones.json` as a JSON array of `[sourceKey, key]` pairs, oldest first.
pub struct TombstoneStore {
    path: PathBuf,
    max_entries: usize,
    tmp_seq: AtomicU64,
    state: Mutex<TombstoneState>,
}

impl TombstoneStore {
    /// Loads the stored removals. An unset or zero `max_entries` selects
    /// [`DEFAULT_TOMBSTONE_MAX`].
    pub fn open(path: PathBuf, max_entries: Option<usize>) -> Self {
        let max_entries = max_entries
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_TOMBSTONE_MAX);
        let mut state = TombstoneState::default();
        if let Ok(raw) = fs::read(&path)
            && let Ok(Value::Array(items)) = serde_json::from_slice::<Value>(&raw)
        {
            for item in &items {
                let Some([source, key]) = item.as_array().map(Vec::as_slice) else {
                    continue;
                };
                let (Some(source), Some(key)) = (source.as_str(), key.as_str()) else {
                    continue;
                };
                if let Some(source) = clean_source(source)
                    && is_meta_record_key(key)
                {
                    state.add(&source, key, max_entries);
                }
            }
        }
        Self {
            path,
            max_entries,
            tmp_seq: AtomicU64::new(0),
            state: Mutex::new(state),
        }
    }

    fn persist(&self, state: &TombstoneState) {
        let pairs: Vec<&Tombstone> = state.order.values().collect();
        let Ok(raw) = serde_json::to_vec(&pairs) else {
            return;
        };
        if let Some(dir) = self.path.parent() {
            let _ = fs::create_dir_all(dir);
        }
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut tmp = self.path.clone().into_os_string();
        tmp.push(format!(".tmp.{}.{seq}", std::process::id()));
        let tmp = PathBuf::from(tmp);
        if write_private_file(&tmp, &raw).is_err() || fs::rename(&tmp, &self.path).is_err() {
            let _ = fs::remove_file(&tmp);
        }
    }

    /// Whether a source that `is_active` accepts removed the record `key`.
    pub fn has(&self, key: &str, is_active: impl Fn(&str) -> bool) -> bool {
        let sources: Vec<String> = match lock(&self.state).by_key.get(key) {
            Some(sources) => sources.iter().cloned().collect(),
            None => return false,
        };
        sources.iter().any(|source| is_active(source))
    }

    /// Applies one batch of a source: a written record is no longer removed, and a removed record
    /// becomes a tombstone. Returns whether the stored removals changed.
    pub fn apply_batch(&self, source_key: &str, puts: &[String], removes: &[String]) -> bool {
        let Some(source) = clean_source(source_key) else {
            return false;
        };
        let mut state = lock(&self.state);
        let mut dirty = false;
        for key in puts {
            if is_meta_record_key(key) && state.delete(&source, key) {
                dirty = true;
            }
        }
        for key in removes {
            if is_meta_record_key(key) {
                state.add(&source, key, self.max_entries);
                dirty = true;
            }
        }
        if dirty {
            self.persist(&state);
        }
        dirty
    }

    /// Forgets every removal of one source. Returns whether the stored removals changed.
    pub fn clear_source(&self, source_key: &str) -> bool {
        let Some(source) = clean_source(source_key) else {
            return false;
        };
        let mut state = lock(&self.state);
        let stale: Vec<(u64, String)> = state
            .order
            .iter()
            .filter(|(_, (src, _))| *src == source)
            .map(|(seq, (_, key))| (*seq, key.clone()))
            .collect();
        if stale.is_empty() {
            return false;
        }
        for (seq, key) in stale {
            if let Some(id) = state.order.remove(&seq) {
                state.entries.remove(&id);
            }
            state.unlink_key(&source, &key);
        }
        self.persist(&state);
        true
    }

    pub fn len(&self) -> usize {
        lock(&self.state).entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn max_entries(&self) -> usize {
        self.max_entries
    }
}

/// Explicit cache sizes from the node options. An unset or zero value selects the built-in size.
#[derive(Debug, Clone, Copy, Default)]
pub struct MetaCacheOptions {
    pub art_cache_max_bytes: Option<u64>,
    pub card_cache_max: Option<usize>,
    pub detail_cache_max: Option<usize>,
    pub detail_cache_max_bytes: Option<u64>,
    pub tombstone_max: Option<usize>,
}

/// The limits the metadata disk caches run with (`meta.cacheLimits()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaCacheLimits {
    pub art_max_bytes: u64,
    pub card_max_entries: usize,
    pub detail_max_entries: usize,
    pub detail_max_bytes: u64,
}

fn pick<T: Copy + Ord + Default>(
    explicit: Option<T>,
    floor: T,
    sizes: (T, T),
    seed_full: bool,
) -> T {
    match explicit.filter(|n| *n > T::default()) {
        Some(n) => n.max(floor),
        None if seed_full => sizes.1,
        None => sizes.0,
    }
}

/// The limits for one mode. Each pair is `(normal, seed full)`; a device that seeds full metadata
/// keeps more, and a relay keeps four times what a worklet keeps.
fn desired_limits(worklet: bool, options: &MetaCacheOptions, seed_full: bool) -> MetaCacheLimits {
    let (art, cards, details, detail_bytes) = if worklet {
        (
            (64 * MIB, 256 * MIB),
            (2_000, 10_000),
            (1_000, 5_000),
            (32 * MIB, 128 * MIB),
        )
    } else {
        (
            (256 * MIB, 1024 * MIB),
            (8_000, 40_000),
            (4_000, 20_000),
            (128 * MIB, 512 * MIB),
        )
    };
    MetaCacheLimits {
        art_max_bytes: pick(options.art_cache_max_bytes, 1024, art, seed_full),
        card_max_entries: pick(options.card_cache_max, 1, cards, seed_full),
        detail_max_entries: pick(options.detail_cache_max, 1, details, seed_full),
        detail_max_bytes: pick(options.detail_cache_max_bytes, 512, detail_bytes, seed_full),
    }
}

/// The metadata disk caches of one node and the tombstones of its sources.
pub struct MetaCaches {
    pub art: Arc<ArtDiskCache>,
    pub cards: Arc<CardDiskCache>,
    pub details: Arc<DetailDiskCache>,
    pub removed: TombstoneStore,
    worklet: bool,
    options: MetaCacheOptions,
}

impl MetaCaches {
    pub fn open(
        storage_dir: &Path,
        worklet: bool,
        options: MetaCacheOptions,
        seed_full: bool,
    ) -> Self {
        let want = desired_limits(worklet, &options, seed_full);
        Self {
            art: ArtDiskCache::open(storage_dir.join("meta-art-cache"), want.art_max_bytes),
            cards: CardDiskCache::open(
                storage_dir.join("meta-card-cache"),
                want.card_max_entries,
                0,
            ),
            details: DetailDiskCache::open(
                storage_dir.join("meta-detail-cache"),
                want.detail_max_entries,
                want.detail_max_bytes,
            ),
            removed: TombstoneStore::open(
                storage_dir.join("meta-tombstones.json"),
                options.tombstone_max,
            ),
            worklet,
            options,
        }
    }

    /// Sets the limits for the seeding mode and evicts what no longer fits.
    pub fn apply_limits(&self, seed_full: bool) {
        let want = desired_limits(self.worklet, &self.options, seed_full);
        self.art.set_max_bytes(want.art_max_bytes);
        self.cards.set_max_entries(want.card_max_entries);
        self.details.set_max_entries(want.detail_max_entries);
        self.details.set_max_bytes(want.detail_max_bytes);
    }

    pub fn limits(&self) -> MetaCacheLimits {
        MetaCacheLimits {
            art_max_bytes: self.art.max_bytes(),
            card_max_entries: self.cards.max_entries(),
            detail_max_entries: self.details.max_entries(),
            detail_max_bytes: self.details.max_bytes(),
        }
    }

    /// Empties artwork, card, and detail disk caches, returning total bytes freed.
    pub fn clear_caches(&self) -> u64 {
        self.art
            .clear()
            .saturating_add(self.cards.clear())
            .saturating_add(self.details.clear())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRC_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const SRC_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn keys(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn removals_persist_per_source_and_a_put_clears_them() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta-tombstones.json");
        let store = TombstoneStore::open(path.clone(), None);
        assert_eq!(store.max_entries(), DEFAULT_TOMBSTONE_MAX);
        assert!(store.apply_batch(SRC_A, &[], &keys(&["card/tt1", "art/x", "detail/tt1"])));
        assert!(store.apply_batch(SRC_B, &[], &keys(&["card/tt1"])));
        assert_eq!(store.len(), 3);
        assert!(store.has("card/tt1", |_| true));
        assert!(!store.has("art/x", |_| true));
        // Only an active source keeps a record removed.
        assert!(store.has("detail/tt1", |src| src == SRC_A));
        assert!(!store.has("detail/tt1", |src| src == SRC_B));

        let stored: Vec<(String, String)> =
            serde_json::from_slice(&fs::read(&path).expect("tombstone file")).expect("pairs");
        assert_eq!(
            stored,
            vec![
                (SRC_A.to_owned(), "card/tt1".to_owned()),
                (SRC_A.to_owned(), "detail/tt1".to_owned()),
                (SRC_B.to_owned(), "card/tt1".to_owned()),
            ]
        );

        // A reopened store answers the same, and a later put of one source clears only its own
        // removal.
        let store = TombstoneStore::open(path.clone(), None);
        assert_eq!(store.len(), 3);
        assert!(store.apply_batch(SRC_A, &keys(&["card/tt1"]), &[]));
        assert!(!store.has("card/tt1", |src| src == SRC_A));
        assert!(store.has("card/tt1", |src| src == SRC_B));
        assert!(!store.apply_batch(SRC_A, &keys(&["card/tt1"]), &[]));
        assert!(!store.apply_batch("not-a-key", &[], &keys(&["card/tt2"])));

        assert!(store.clear_source(SRC_B));
        assert!(!store.clear_source(SRC_B));
        assert!(!store.has("card/tt1", |_| true));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn the_oldest_removal_is_dropped_over_the_limit() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = TombstoneStore::open(dir.path().join("meta-tombstones.json"), Some(2));
        store.apply_batch(SRC_A, &[], &keys(&["card/tt1", "card/tt2"]));
        // Removing tt1 again makes it the newest, so tt2 is the one that is dropped.
        store.apply_batch(SRC_A, &[], &keys(&["card/tt1", "card/tt3"]));
        assert_eq!(store.len(), 2);
        assert!(store.has("card/tt1", |_| true));
        assert!(!store.has("card/tt2", |_| true));
        assert!(store.has("card/tt3", |_| true));
    }

    #[test]
    fn limits_follow_the_mode_and_explicit_options() {
        let none = MetaCacheOptions::default();
        assert_eq!(
            desired_limits(true, &none, false),
            MetaCacheLimits {
                art_max_bytes: 64 * MIB,
                card_max_entries: 2_000,
                detail_max_entries: 1_000,
                detail_max_bytes: 32 * MIB,
            }
        );
        assert_eq!(
            desired_limits(false, &none, true),
            MetaCacheLimits {
                art_max_bytes: 1024 * MIB,
                card_max_entries: 40_000,
                detail_max_entries: 20_000,
                detail_max_bytes: 512 * MIB,
            }
        );
        let explicit = MetaCacheOptions {
            art_cache_max_bytes: Some(10),
            card_cache_max: Some(3),
            detail_cache_max: Some(0),
            detail_cache_max_bytes: Some(100),
            tombstone_max: None,
        };
        assert_eq!(
            desired_limits(true, &explicit, true),
            MetaCacheLimits {
                art_max_bytes: 1024,
                card_max_entries: 3,
                detail_max_entries: 5_000,
                detail_max_bytes: 512,
            }
        );
    }
}
