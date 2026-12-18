//! `src/node/storage.js`: the Corestore the whole node shares.
//!
//! The JS owns a `hypercore-storage` instance so compaction and core lookups go through it; the
//! Rust Corestore is the same engine (RocksDB in the hypercore-storage format), so only the folder
//! and the engine's maintenance calls are mirrored here. The worklet RocksDB tuning options map
//! onto the engine's own defaults.

use std::path::{Path, PathBuf};

use corestore::Corestore;
use hypercore::bitfield::BITS_PER_PAGE;
use hypercore::storage::{StorageError, Store};
pub use hypercore_storage::CfWriteOp;

use super::api::StoreSuspension;

use super::blobs::BlobsError;

/// Version of the `hypercore-storage` row layout readable without migration.
pub const STORE_VERSION: u64 = 2;

/// Dedicated column family in the shared Corestore RocksDB/TinyRocks instance for
/// local non-replicated indexes and incremental catalog projections.
pub const LOCAL_DB_CF: &str = "peartube/local-db";

/// Owned key/value entries returned by a column-family prefix scan.
pub type CfEntries = Vec<(Vec<u8>, Vec<u8>)>;

/// Non-migrating, read-only stats for a single Hypercore in RocksDB/TinyRocks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreStats {
    pub length: u64,
    pub byte_length: u64,
    pub blocks: u64,
}

fn flat_full_roots(length: u64) -> Vec<u64> {
    let mut roots = Vec::new();
    let mut rem = length;
    let mut offset = 0u64;
    while rem > 0 {
        let mut factor = 1u64;
        while factor.saturating_mul(2) <= rem {
            factor *= 2;
        }
        roots.push(offset + factor - 1);
        offset += 2 * factor;
        rem -= factor;
    }
    roots
}

fn count_bitfield_page_bits(page: &[u8], page_index: u64, total_length: u64) -> u64 {
    let Some(start_bit) = page_index.checked_mul(BITS_PER_PAGE) else {
        return 0;
    };
    if start_bit >= total_length {
        return 0;
    }
    let max_bits = ((page.len() as u64) * 8).min(total_length - start_bit);
    let full_bytes = (max_bits >> 3) as usize;
    let mut count = 0u64;
    for &byte in page.iter().take(full_bytes) {
        count += u64::from(byte.count_ones());
    }
    let rem_bits = (max_bits & 7) as u32;
    if rem_bits > 0
        && let Some(&byte) = page.get(full_bytes)
    {
        let mask = ((1u16 << rem_bits) - 1) as u8;
        count += u64::from((byte & mask).count_ones());
    }
    count
}

/// Reads length, byte length and local block count directly from `hypercore-storage`
/// without opening a `Corestore` session (zero `store.watch`, replication, or ghost-core side effects).
pub fn read_core_stats_from_store(store: &Store, discovery_key: &[u8; 32]) -> Option<CoreStats> {
    if store.is_closed() {
        return None;
    }
    let handle = store.resume_core(discovery_key).ok()??;
    let head = handle.get_head().ok()?;
    let length = head.map_or(0, |h| h.length);
    if length == 0 {
        return Some(CoreStats::default());
    }
    let root_indices = flat_full_roots(length);
    let roots = handle.get_tree_nodes(&root_indices).ok()?;
    let mut byte_length = 0u64;
    for root in roots {
        let node = root?;
        byte_length = byte_length.saturating_add(node.size);
    }
    let max_pages = length.div_ceil(BITS_PER_PAGE);
    let pages = handle.bitfield_pages().ok()?;
    let mut blocks = 0u64;
    for (page_index, page) in pages {
        if page_index >= max_pages {
            break;
        }
        blocks = blocks.saturating_add(count_bitfield_page_bits(&page, page_index, length));
    }
    Some(CoreStats {
        length,
        byte_length,
        blocks,
    })
}

/// Where the Corestore lives.
pub struct Storage {
    path: PathBuf,
    store: Corestore,
    worklet: bool,
    mobile_worklet: bool,
}

impl Storage {
    /// `createStorage(ctx)`: `corestore/` under the node folder, with the cores it already holds.
    pub fn open(path: impl AsRef<Path>, worklet: bool, wal: bool) -> Result<Self, BlobsError> {
        // Split large Hypercore replication want ranges into bounded 4096-block chunks.
        hypercore::enable_small_wants(true);
        let path = path.as_ref().to_path_buf();
        let store = Corestore::open_with_options(
            &path.join("corestore"),
            hypercore::storage::StoreOptions {
                wal,
                extra_column_families: vec![LOCAL_DB_CF.to_owned()],
                ..Default::default()
            },
        )?;
        let mobile_worklet = worklet && !cfg!(target_os = "macos");
        Ok(Self {
            path,
            store,
            worklet,
            mobile_worklet,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn store(&self) -> &Corestore {
        &self.store
    }

    pub fn worklet(&self) -> bool {
        self.worklet
    }

    /// `isMobileWorklet`: the phone worklet keeps small RocksDB caches.
    pub fn is_mobile_worklet(&self) -> bool {
        self.mobile_worklet
    }

    pub async fn close(&self) {
        self.store.close().await;
    }

    /// `coreStorage.flush()`: memtable to disk, so the size `clearCache` measures is real.
    pub fn flush(&self) {
        let _ = self.store.store().flush();
    }

    /// `coreStorage.compact(options)`: rewrite the SSTs and `.blob` files now, so bytes
    /// tombstoned by a cache clear leave the disk. Blocks; `relocate_blobs` is JS
    /// `blobGarbageCollectionPolicy: 1` (explicit full clear), else policy 2.
    pub fn compact(&self, relocate_blobs: bool) {
        if let Err(err) = self.store.store().compact(relocate_blobs) {
            eprintln!("storage: compact failed: {err}");
        }
        if relocate_blobs {
            for store in ["corestore", "account-store"] {
                let dir = self.path.join(store).join("db");
                if dir.is_symlink() || self.path.join(store).is_symlink() {
                    continue;
                }
                if let Ok(entries) = std::fs::read_dir(dir) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        if name
                            .to_str()
                            .and_then(|s| s.strip_prefix("LOG.old."))
                            .is_some_and(|suffix| {
                                !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
                            })
                            && entry.file_type().is_ok_and(|kind| kind.is_file())
                            && let Err(err) = std::fs::remove_file(entry.path())
                        {
                            eprintln!("storage: removing old info log failed: {err}");
                        }
                    }
                }
            }
        }
    }

    /// Targeted range compaction for a single core's cleared half-open block span
    /// (`data_pointer`, `[start_block, end_block)`). Converts to inclusive bounds for
    /// `hypercore-storage`'s `compact_core_blocks` and falls back to full compaction on error.
    pub fn compact_core_blocks(
        &self,
        data_pointer: u64,
        start_block: u64,
        end_block: u64,
        relocate_blobs: bool,
    ) {
        if end_block <= start_block {
            self.compact(relocate_blobs);
            return;
        }
        let inclusive_end = end_block - 1;
        if let Err(err) = self.store.store().compact_core_blocks(
            data_pointer,
            start_block,
            inclusive_end,
            relocate_blobs,
        ) {
            eprintln!(
                "storage: compact_core_blocks(dp={data_pointer}, {start_block}..={inclusive_end}) failed, falling back to full compact: {err}"
            );
            if let Err(fallback_err) = self.store.store().compact(relocate_blobs) {
                eprintln!("storage: fallback compact failed: {fallback_err}");
            }
        }
    }

    /// Targeted raw key-range compaction, falling back to full compaction on error.
    pub fn compact_range(&self, start: &[u8], end: &[u8], relocate_blobs: bool) {
        if let Err(err) = self.store.store().compact_range(start, end, relocate_blobs) {
            eprintln!("storage: compact_range failed, falling back to full compact: {err}");
            if let Err(fallback_err) = self.store.store().compact(relocate_blobs) {
                eprintln!("storage: fallback compact failed: {fallback_err}");
            }
        }
    }

    /// Non-migrating read-only core stats directly from `hypercore-storage`.
    pub fn read_core_stats(&self, discovery_key: &[u8; 32]) -> Option<CoreStats> {
        read_core_stats_from_store(self.store.store(), discovery_key)
    }

    /// Reads a key from the shared `"peartube/local-db"` column family.
    pub fn local_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.store.store().cf_get(LOCAL_DB_CF, key)
    }

    /// Writes a key/value pair to the shared `"peartube/local-db"` column family.
    pub fn local_put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.store.store().cf_put(LOCAL_DB_CF, key, value)
    }

    /// Deletes a key from the shared `"peartube/local-db"` column family.
    pub fn local_delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.store.store().cf_delete(LOCAL_DB_CF, key)
    }

    /// Atomically applies a batch of writes/deletes to `"peartube/local-db"`.
    pub fn local_write_batch(&self, ops: &[CfWriteOp]) -> Result<(), StorageError> {
        self.store.store().cf_write_batch(LOCAL_DB_CF, ops)
    }

    /// Scans all key/value pairs matching `prefix` in `"peartube/local-db"`.
    pub fn local_scan_prefix(&self, prefix: &[u8]) -> Result<CfEntries, StorageError> {
        self.store.store().cf_scan_prefix(LOCAL_DB_CF, prefix)
    }

    /// Flushes the `"peartube/local-db"` column family memtable to SST so old WAL files can be recycled.
    pub fn local_flush(&self) -> Result<(), StorageError> {
        self.store.store().cf_flush(LOCAL_DB_CF)
    }
}

/// `store.suspend()`/`store.resume()`: RocksDB is flushed and closed, and its accesses wait,
/// until the resume reopens it. A closed store has nothing to park or wake.
impl StoreSuspension for Corestore {
    fn suspend(&self) -> std::io::Result<()> {
        match self.store().suspend() {
            Err(_) if self.store().is_closed() => Ok(()),
            result => result.map_err(|error| std::io::Error::other(error.to_string())),
        }
    }

    fn resume(&self) -> std::io::Result<()> {
        match self.resume_blocking() {
            Err(_) if self.store().is_closed() => Ok(()),
            result => result.map_err(|error| std::io::Error::other(error.to_string())),
        }
    }

    fn close(&self) {
        self.store().close();
    }
}
