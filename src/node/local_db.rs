//! Incremental local RocksDB/TinyRocks projections stored in the shared `"peartube/local-db"`
//! column family alongside Hypercore's `"corestore"` CF.
//!
//! Stores per-channel catalog projections (`catalog/ch/<channelHex>`) and primary channel
//! snapshots (`catalog/primary`) using atomic per-channel batches instead of rewriting a
//! monolithic `catalog-cache.json` file. When a Recovery Vault is configured, every projection
//! is wrapped in an XSalsa20-Poly1305 vault envelope using the active VMK.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use hypercore::storage::{StorageError, Store};
use hypercore_storage::CfWriteOp;
use serde_json::{Value, json};
use zeroize::Zeroize;

use super::storage::LOCAL_DB_CF;
use crate::protocol::is_hex64;
use crate::vault::{decrypt_vault_payload, encrypt_vault_payload};

/// Key prefix for per-channel catalog projections (`catalog/ch/<channelHex>`).
pub const CHANNEL_KEY_PREFIX: &str = "catalog/ch/";
/// Key for the primary channel's cached projection.
pub const PRIMARY_CATALOG_KEY: &str = "catalog/primary";
/// Internal prefix covering all catalog projections (used during vault re-encryption).
const CATALOG_ROOT_PREFIX: &[u8] = b"catalog/";
/// Marker key recording that one-time legacy `catalog-cache.{json,enc}` import completed.
const LEGACY_IMPORTED_KEY: &[u8] = b"meta/legacy_imported";

/// Flush `"peartube/local-db"` after this many writes so its low-write memtable does not pin
/// old RocksDB WAL files written by the high-churn `"corestore"` CF.
const CF_FLUSH_WRITE_THRESHOLD: u64 = 32;
/// Flush `"peartube/local-db"` periodically when dirty (60 seconds).
const CF_FLUSH_INTERVAL_MS: u64 = 60_000;

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// Formats the column-family key for a followed channel projection.
pub fn channel_projection_key(channel_hex: &str) -> String {
    format!(
        "{CHANNEL_KEY_PREFIX}{}",
        channel_hex.trim().to_ascii_lowercase()
    )
}

/// Errors produced by [`LocalDb`] operations.
#[derive(Debug)]
pub enum LocalDbError {
    Storage(StorageError),
    Codec(String),
    VaultLocked,
    VaultCrypto(String),
    Io(std::io::Error),
}

impl fmt::Display for LocalDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(err) => write!(f, "local-db storage error: {err}"),
            Self::Codec(msg) => write!(f, "local-db codec error: {msg}"),
            Self::VaultLocked => f.write_str("local-db vault is locked"),
            Self::VaultCrypto(msg) => write!(f, "local-db vault crypto error: {msg}"),
            Self::Io(err) => write!(f, "local-db io error: {err}"),
        }
    }
}

impl std::error::Error for LocalDbError {}

impl From<StorageError> for LocalDbError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}

impl From<std::io::Error> for LocalDbError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

enum VaultCipherState {
    Plaintext,
    Locked,
    Unlocked([u8; 32]),
}

impl VaultCipherState {
    fn clear_key(&mut self) {
        if let Self::Unlocked(key) = self {
            key.zeroize();
        }
    }
}

impl Drop for VaultCipherState {
    fn drop(&mut self) {
        self.clear_key();
    }
}

/// Shared local index store backed by the `"peartube/local-db"` column family.
pub struct LocalDb {
    store: Store,
    cipher: Mutex<VaultCipherState>,
    dirty_since_cf_flush: AtomicBool,
    writes_since_cf_flush: AtomicU64,
    last_cf_flush_ms: AtomicU64,
}

impl LocalDb {
    /// Creates a new [`LocalDb`] wrapper over an already-opened [`Store`] that includes
    /// [`LOCAL_DB_CF`] in its column families.
    pub fn new(store: Store) -> Self {
        Self {
            store,
            cipher: Mutex::new(VaultCipherState::Plaintext),
            dirty_since_cf_flush: AtomicBool::new(false),
            writes_since_cf_flush: AtomicU64::new(0),
            last_cf_flush_ms: AtomicU64::new(now_ms()),
        }
    }

    /// Configures plaintext mode (when no Recovery Vault is configured).
    pub fn set_plaintext(&self) {
        let mut guard = lock(&self.cipher);
        guard.clear_key();
        *guard = VaultCipherState::Plaintext;
    }

    /// Configures locked-vault mode (zeroizes any cached VMK and refuses plaintext downgrades).
    pub fn set_locked(&self) {
        let mut guard = lock(&self.cipher);
        guard.clear_key();
        *guard = VaultCipherState::Locked;
    }

    /// Configures unlocked-vault mode with the 32-byte VMK.
    pub fn set_unlocked(&self, vmk: [u8; 32]) {
        let mut guard = lock(&self.cipher);
        guard.clear_key();
        *guard = VaultCipherState::Unlocked(vmk);
    }

    /// Returns true when a Recovery Vault is configured and currently locked.
    pub fn is_vault_locked(&self) -> bool {
        matches!(*lock(&self.cipher), VaultCipherState::Locked)
    }

    /// Returns true when a Recovery Vault is configured and currently unlocked.
    pub fn is_vault_encrypted(&self) -> bool {
        matches!(*lock(&self.cipher), VaultCipherState::Unlocked(_))
    }

    fn note_writes(&self, count: u64) {
        if count > 0 {
            self.dirty_since_cf_flush.store(true, Ordering::Release);
            self.writes_since_cf_flush
                .fetch_add(count, Ordering::AcqRel);
        }
    }

    /// Reads raw bytes from `"peartube/local-db"`.
    pub fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.store.cf_get(LOCAL_DB_CF, key)
    }

    /// Writes raw bytes to `"peartube/local-db"`.
    pub fn put_raw(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.store.cf_put(LOCAL_DB_CF, key, value)?;
        self.note_writes(1);
        Ok(())
    }

    /// Deletes a raw key from `"peartube/local-db"`.
    pub fn delete_raw(&self, key: &[u8]) -> Result<(), StorageError> {
        self.store.cf_delete(LOCAL_DB_CF, key)?;
        self.note_writes(1);
        Ok(())
    }

    /// Atomically applies a batch of writes/deletes to `"peartube/local-db"`.
    pub fn write_batch_raw(&self, ops: &[CfWriteOp]) -> Result<(), StorageError> {
        if ops.is_empty() {
            return Ok(());
        }
        self.store.cf_write_batch(LOCAL_DB_CF, ops)?;
        self.note_writes(ops.len() as u64);
        Ok(())
    }

    /// Scans all key/value pairs matching `prefix` in `"peartube/local-db"`.
    pub fn scan_prefix_raw(
        &self,
        prefix: &[u8],
    ) -> Result<crate::node::storage::CfEntries, StorageError> {
        self.store.cf_scan_prefix(LOCAL_DB_CF, prefix)
    }

    /// Flushes `"peartube/local-db"` memtable to SST so old WAL files can be recycled.
    pub fn flush_cf(&self) -> Result<(), StorageError> {
        if self.store.is_closed() {
            return Ok(());
        }
        self.store.cf_flush(LOCAL_DB_CF)?;
        self.dirty_since_cf_flush.store(false, Ordering::Release);
        self.writes_since_cf_flush.store(0, Ordering::Release);
        self.last_cf_flush_ms.store(now_ms(), Ordering::Release);
        Ok(())
    }

    /// Flushes `"peartube/local-db"` if dirty and either the write threshold or flush interval
    /// has elapsed. Returns `Ok(true)` if a flush was executed.
    pub fn maybe_flush_cf(&self) -> Result<bool, StorageError> {
        if !self.dirty_since_cf_flush.load(Ordering::Acquire) {
            return Ok(false);
        }
        let writes = self.writes_since_cf_flush.load(Ordering::Acquire);
        let elapsed = now_ms().saturating_sub(self.last_cf_flush_ms.load(Ordering::Acquire));
        if writes >= CF_FLUSH_WRITE_THRESHOLD || elapsed >= CF_FLUSH_INTERVAL_MS {
            self.flush_cf()?;
            return Ok(true);
        }
        Ok(false)
    }

    fn encode_value(&self, value: &Value) -> Result<Vec<u8>, LocalDbError> {
        let vmk = {
            let guard = lock(&self.cipher);
            match *guard {
                VaultCipherState::Plaintext => None,
                VaultCipherState::Locked => return Err(LocalDbError::VaultLocked),
                VaultCipherState::Unlocked(key) => Some(key),
            }
        };
        if let Some(mut key) = vmk {
            let encrypted = encrypt_vault_payload(value, &key, None);
            key.zeroize();
            let (nonce, ct) = encrypted.map_err(|e| LocalDbError::VaultCrypto(e.to_string()))?;
            let envelope = json!({
                "v": 1,
                "enc": true,
                "nonce": nonce,
                "ct": ct,
            });
            serde_json::to_vec(&envelope).map_err(|e| LocalDbError::Codec(e.to_string()))
        } else {
            serde_json::to_vec(value).map_err(|e| LocalDbError::Codec(e.to_string()))
        }
    }

    fn decode_value(&self, raw: &[u8]) -> Result<Option<Value>, LocalDbError> {
        let parsed: Value =
            serde_json::from_slice(raw).map_err(|e| LocalDbError::Codec(e.to_string()))?;
        let is_encrypted = parsed.get("enc").and_then(Value::as_bool) == Some(true);
        if !is_encrypted {
            return Ok(Some(parsed));
        }
        let (Some(nonce), Some(ct)) = (
            parsed.get("nonce").and_then(Value::as_str),
            parsed.get("ct").and_then(Value::as_str),
        ) else {
            return Ok(None);
        };
        let vmk = {
            let guard = lock(&self.cipher);
            match *guard {
                VaultCipherState::Unlocked(key) => Some(key),
                VaultCipherState::Locked | VaultCipherState::Plaintext => None,
            }
        };
        let Some(mut key) = vmk else {
            return Ok(None);
        };
        let decrypted = decrypt_vault_payload(nonce, ct, &key);
        key.zeroize();
        Ok(decrypted)
    }

    /// Reads and decodes (decrypting if needed) a JSON value at `key`.
    pub fn get_json(&self, key: &[u8]) -> Result<Option<Value>, LocalDbError> {
        let Some(raw) = self.get_raw(key)? else {
            return Ok(None);
        };
        self.decode_value(&raw)
    }

    /// Encodes (encrypting when a vault is unlocked) and writes a JSON value at `key`.
    pub fn put_json(&self, key: &[u8], value: &Value) -> Result<(), LocalDbError> {
        let encoded = self.encode_value(value)?;
        self.put_raw(key, &encoded)?;
        if let Err(err) = self.maybe_flush_cf() {
            eprintln!("local-db: periodic cf_flush failed: {err}");
        }
        Ok(())
    }

    /// Reads one followed channel's cached projection (`catalog/ch/<channelHex>`).
    pub fn get_channel(&self, channel_hex: &str) -> Result<Option<Value>, LocalDbError> {
        let key = channel_projection_key(channel_hex);
        self.get_json(key.as_bytes())
    }

    /// Persists one followed channel's projection (`catalog/ch/<channelHex>`).
    pub fn put_channel(&self, channel_hex: &str, projection: &Value) -> Result<(), LocalDbError> {
        let key = channel_projection_key(channel_hex);
        self.put_json(key.as_bytes(), projection)
    }

    /// Removes one followed channel's projection (`catalog/ch/<channelHex>`).
    pub fn delete_channel(&self, channel_hex: &str) -> Result<(), LocalDbError> {
        let key = channel_projection_key(channel_hex);
        self.delete_raw(key.as_bytes())?;
        if let Err(err) = self.maybe_flush_cf() {
            eprintln!("local-db: periodic cf_flush failed: {err}");
        }
        Ok(())
    }

    /// Loads every readable followed-channel projection under `catalog/ch/`.
    pub fn load_all_channels(&self) -> Result<HashMap<String, Value>, LocalDbError> {
        let rows = self.scan_prefix_raw(CHANNEL_KEY_PREFIX.as_bytes())?;
        let mut out = HashMap::with_capacity(rows.len());
        for (raw_key, raw_value) in rows {
            let Ok(key_str) = std::str::from_utf8(&raw_key) else {
                continue;
            };
            let Some(channel_hex) = key_str.strip_prefix(CHANNEL_KEY_PREFIX) else {
                continue;
            };
            if !is_hex64(channel_hex) {
                continue;
            }
            match self.decode_value(&raw_value) {
                Ok(Some(value)) => {
                    out.insert(channel_hex.to_owned(), value);
                }
                Ok(None) => {}
                Err(err) => {
                    eprintln!("local-db: skipping corrupt channel row {channel_hex}: {err}");
                }
            }
        }
        Ok(out)
    }

    /// Atomically persists a set of dirty channel projections and deleted channel keys in one batch.
    pub fn write_channel_batch(
        &self,
        puts: &[(String, Value)],
        deletes: &[String],
    ) -> Result<usize, LocalDbError> {
        if puts.is_empty() && deletes.is_empty() {
            return Ok(0);
        }
        let mut ops = Vec::with_capacity(puts.len() + deletes.len());
        for (channel_hex, projection) in puts {
            let clean = channel_hex.trim().to_ascii_lowercase();
            if !is_hex64(&clean) {
                continue;
            }
            let encoded = self.encode_value(projection)?;
            ops.push(CfWriteOp::Put(
                channel_projection_key(&clean).into_bytes(),
                encoded,
            ));
        }
        for channel_hex in deletes {
            let clean = channel_hex.trim().to_ascii_lowercase();
            if !is_hex64(&clean) {
                continue;
            }
            ops.push(CfWriteOp::Delete(
                channel_projection_key(&clean).into_bytes(),
            ));
        }
        let count = ops.len();
        if count > 0 {
            self.write_batch_raw(&ops)?;
            if let Err(err) = self.maybe_flush_cf() {
                eprintln!("local-db: periodic cf_flush failed: {err}");
            }
        }
        Ok(count)
    }

    /// Reads the primary channel's cached projection (`catalog/primary`).
    pub fn get_primary(&self) -> Result<Option<Value>, LocalDbError> {
        self.get_json(PRIMARY_CATALOG_KEY.as_bytes())
    }

    /// Persists the primary channel's cached projection (`catalog/primary`).
    pub fn put_primary(&self, projection: &Value) -> Result<(), LocalDbError> {
        self.put_json(PRIMARY_CATALOG_KEY.as_bytes(), projection)
    }

    /// Re-encrypts any plaintext rows under `catalog/` once a Recovery Vault is configured and
    /// unlocked, so existing projections are protected at rest immediately.
    pub fn reencrypt_all(&self) -> Result<usize, LocalDbError> {
        if !self.is_vault_encrypted() {
            return Ok(0);
        }
        let rows = self.scan_prefix_raw(CATALOG_ROOT_PREFIX)?;
        let mut ops = Vec::new();
        for (key, raw_value) in rows {
            let Ok(parsed) = serde_json::from_slice::<Value>(&raw_value) else {
                continue;
            };
            if parsed.get("enc").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let encoded = self.encode_value(&parsed)?;
            ops.push(CfWriteOp::Put(key, encoded));
        }
        let count = ops.len();
        if count > 0 {
            self.write_batch_raw(&ops)?;
            self.flush_cf()?;
        }
        Ok(count)
    }

    /// One-time import from legacy `catalog-cache.enc` / `catalog-cache.json` files on disk into
    /// `"peartube/local-db"`.
    ///
    /// If a Recovery Vault is configured and currently locked while a legacy file exists, this
    /// defers marking import complete so the import runs automatically upon `unlock_vault`.
    pub fn import_legacy_if_needed(&self, storage_dir: &Path) -> Result<usize, LocalDbError> {
        if self.get_raw(LEGACY_IMPORTED_KEY)?.is_some() {
            return Ok(0);
        }
        let enc_path = storage_dir.join("catalog-cache.enc");
        let json_path = storage_dir.join("catalog-cache.json");
        let has_enc = enc_path.exists();
        let has_json = json_path.exists();
        if !has_enc && !has_json {
            self.put_raw(LEGACY_IMPORTED_KEY, b"1")?;
            return Ok(0);
        }
        if self.is_vault_locked() {
            return Ok(0);
        }

        let payload = if has_enc {
            self.read_legacy_enc(&enc_path)?
        } else {
            None
        }
        .or_else(|| {
            if has_json {
                read_legacy_json(&json_path)
            } else {
                None
            }
        });

        let mut ops = Vec::new();
        let mut imported = 0usize;
        if let Some(mut doc) = payload {
            if let Some(channels) = doc.get_mut("channels").and_then(Value::as_object_mut) {
                for (channel_hex, projection) in std::mem::take(channels) {
                    let clean = channel_hex.trim().to_ascii_lowercase();
                    if !is_hex64(&clean) {
                        continue;
                    }
                    let encoded = self.encode_value(&projection)?;
                    ops.push(CfWriteOp::Put(
                        channel_projection_key(&clean).into_bytes(),
                        encoded,
                    ));
                    imported += 1;
                }
            }
            if let Some(primary) = doc.get("primary").filter(|v| v.is_object()) {
                let encoded = self.encode_value(primary)?;
                ops.push(CfWriteOp::Put(
                    PRIMARY_CATALOG_KEY.as_bytes().to_vec(),
                    encoded,
                ));
            }
        }
        ops.push(CfWriteOp::Put(LEGACY_IMPORTED_KEY.to_vec(), b"1".to_vec()));
        self.write_batch_raw(&ops)?;
        self.flush_cf()?;
        Ok(imported)
    }

    fn read_legacy_enc(&self, path: &Path) -> Result<Option<Value>, LocalDbError> {
        let raw = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(LocalDbError::Io(err)),
        };
        let Ok(envelope) = serde_json::from_str::<Value>(&raw) else {
            return Ok(None);
        };
        let (Some(nonce), Some(ct)) = (
            envelope.get("nonce").and_then(Value::as_str),
            envelope.get("ct").and_then(Value::as_str),
        ) else {
            return Ok(None);
        };
        let vmk = {
            let guard = lock(&self.cipher);
            match *guard {
                VaultCipherState::Unlocked(key) => Some(key),
                VaultCipherState::Locked | VaultCipherState::Plaintext => None,
            }
        };
        let Some(mut key) = vmk else {
            return Ok(None);
        };
        let decrypted = decrypt_vault_payload(nonce, ct, &key);
        key.zeroize();
        Ok(decrypted)
    }
}

fn read_legacy_json(path: &Path) -> Option<Value> {
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<Value>(&text).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hypercore::storage::StoreOptions;

    fn open_test_store(dir: &Path) -> Store {
        Store::open_with_options(
            dir,
            StoreOptions {
                wal: true,
                extra_column_families: vec![LOCAL_DB_CF.to_owned()],
                ..Default::default()
            },
        )
        .expect("open store with local-db CF")
    }

    #[test]
    fn crud_and_prefix_scan_round_trip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_dir = dir.path().join("corestore");
        {
            let store = open_test_store(&db_dir);
            let local_db = LocalDb::new(store.clone());

            assert_eq!(local_db.get_raw(b"k/1").expect("get missing"), None);
            local_db.put_raw(b"k/1", b"one").expect("put k/1");
            local_db.put_raw(b"k/2", b"two").expect("put k/2");
            local_db.put_raw(b"other/3", b"three").expect("put other/3");

            assert_eq!(
                local_db.get_raw(b"k/1").expect("get k/1"),
                Some(b"one".to_vec())
            );
            let scanned = local_db.scan_prefix_raw(b"k/").expect("scan k/");
            assert_eq!(
                scanned,
                vec![
                    (b"k/1".to_vec(), b"one".to_vec()),
                    (b"k/2".to_vec(), b"two".to_vec()),
                ]
            );

            local_db.delete_raw(b"k/1").expect("delete k/1");
            assert_eq!(local_db.get_raw(b"k/1").expect("get deleted"), None);
            local_db.flush_cf().expect("flush cf");
            store.close();
        }

        // Reopen and verify persistence across restart.
        let store = open_test_store(&db_dir);
        let local_db = LocalDb::new(store.clone());
        assert_eq!(local_db.get_raw(b"k/1").expect("reopen k/1"), None);
        assert_eq!(
            local_db.get_raw(b"k/2").expect("reopen k/2"),
            Some(b"two".to_vec())
        );
        store.close();
    }

    #[test]
    fn incremental_dirty_channel_batch_and_delete() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir.path().join("corestore"));
        let local_db = LocalDb::new(store.clone());

        let ch_a = "aa".repeat(32);
        let ch_b = "bb".repeat(32);
        let ch_c = "cc".repeat(32);

        let proj_a1 = json!({ "syncedAt": 1, "entries": [["id/a", { "title": "A1" }]] });
        let proj_b1 = json!({ "syncedAt": 2, "entries": [["id/b", { "title": "B1" }]] });
        let wrote = local_db
            .write_channel_batch(
                &[
                    (ch_a.clone(), proj_a1.clone()),
                    (ch_b.clone(), proj_b1.clone()),
                ],
                &[],
            )
            .expect("initial batch");
        assert_eq!(wrote, 2);

        // Incremental update: touch only ch_a and add ch_c, delete ch_b.
        let proj_a2 = json!({ "syncedAt": 3, "entries": [["id/a", { "title": "A2" }]] });
        let proj_c1 = json!({ "syncedAt": 4, "entries": [["id/c", { "title": "C1" }]] });
        let updated = local_db
            .write_channel_batch(
                &[
                    (ch_a.clone(), proj_a2.clone()),
                    (ch_c.clone(), proj_c1.clone()),
                ],
                std::slice::from_ref(&ch_b),
            )
            .expect("incremental batch");
        assert_eq!(updated, 3);

        let all = local_db.load_all_channels().expect("load all channels");
        assert_eq!(all.len(), 2);
        assert_eq!(all.get(&ch_a), Some(&proj_a2));
        assert_eq!(all.get(&ch_c), Some(&proj_c1));
        assert!(!all.contains_key(&ch_b));

        // Primary channel projection round-trip.
        let primary = json!({ "primaryKey": ch_a, "entries": [] });
        local_db.put_primary(&primary).expect("put primary");
        assert_eq!(local_db.get_primary().expect("get primary"), Some(primary));
        store.close();
    }

    #[test]
    fn vault_encryption_round_trip_and_locked_protection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir.path().join("corestore"));
        let local_db = LocalDb::new(store.clone());

        let ch_plain = "11".repeat(32);
        let ch_enc = "22".repeat(32);
        let secret_proj = json!({
            "syncedAt": 100,
            "entries": [["tt1", { "type": "announce", "title": "Secret Movie" }]]
        });

        // Write one plaintext projection before vault setup.
        local_db
            .put_channel(&ch_plain, &secret_proj)
            .expect("write plaintext");

        // Configure unlocked vault with a 32-byte VMK.
        let vmk = [0x5au8; 32];
        local_db.set_unlocked(vmk);
        local_db
            .put_channel(&ch_enc, &secret_proj)
            .expect("write encrypted");

        // Raw value on disk must be an encrypted envelope and must not leak plaintext.
        let raw_enc = local_db
            .get_raw(channel_projection_key(&ch_enc).as_bytes())
            .expect("raw get")
            .expect("encrypted row exists");
        let raw_text = String::from_utf8_lossy(&raw_enc);
        assert!(raw_text.contains("\"enc\":true"));
        assert!(!raw_text.contains("Secret Movie"));

        // Re-encrypt existing plaintext projections on vault setup.
        let upgraded = local_db.reencrypt_all().expect("reencrypt all");
        assert_eq!(upgraded, 1);
        let raw_plain_upgraded = local_db
            .get_raw(channel_projection_key(&ch_plain).as_bytes())
            .expect("raw upgraded get")
            .expect("upgraded row exists");
        assert!(!String::from_utf8_lossy(&raw_plain_upgraded).contains("Secret Movie"));

        // Decryption round-trip while unlocked.
        assert_eq!(
            local_db.get_channel(&ch_enc).expect("get decrypted"),
            Some(secret_proj.clone())
        );
        assert_eq!(
            local_db.get_channel(&ch_plain).expect("get upgraded"),
            Some(secret_proj.clone())
        );

        // Locking the vault prevents reading encrypted rows and blocks plaintext downgrades.
        local_db.set_locked();
        assert_eq!(
            local_db.get_channel(&ch_enc).expect("get while locked"),
            None
        );
        assert!(matches!(
            local_db.put_channel(&ch_enc, &secret_proj),
            Err(LocalDbError::VaultLocked)
        ));

        // Unlocking restores full access.
        local_db.set_unlocked(vmk);
        assert_eq!(
            local_db.get_channel(&ch_enc).expect("get after unlock"),
            Some(secret_proj)
        );
        store.close();
    }

    #[test]
    fn legacy_catalog_cache_json_and_enc_one_time_import() {
        // 1. Legacy plaintext `catalog-cache.json` import.
        let dir = tempfile::tempdir().expect("tempdir");
        let ch = "33".repeat(32);
        let legacy_entry = json!({
            "syncedAt": 42,
            "entries": [["id/1", { "type": "announce", "title": "Legacy Item" }]],
            "discovered": []
        });
        let legacy_path = dir.path().join("catalog-cache.json");
        std::fs::write(
            &legacy_path,
            serde_json::to_vec(&json!({
                "version": 1,
                "channels": { (ch.clone()): legacy_entry.clone() }
            }))
            .expect("serialize legacy json"),
        )
        .expect("write legacy json");

        let store = open_test_store(&dir.path().join("corestore"));
        let local_db = LocalDb::new(store.clone());
        assert_eq!(
            local_db
                .import_legacy_if_needed(dir.path())
                .expect("import json"),
            1
        );
        assert_eq!(
            local_db.get_channel(&ch).expect("get imported"),
            Some(legacy_entry)
        );
        // Second call is a no-op even if the legacy file changes.
        std::fs::write(&legacy_path, b"{\"version\":1,\"channels\":{}}")
            .expect("overwrite legacy json");
        assert_eq!(
            local_db
                .import_legacy_if_needed(dir.path())
                .expect("second import noop"),
            0
        );
        store.close();

        // 2. Legacy encrypted `catalog-cache.enc` deferred while locked, imported on unlock.
        let enc_dir = tempfile::tempdir().expect("enc tempdir");
        let vmk = [0x7bu8; 32];
        let ch_enc = "44".repeat(32);
        let enc_entry = json!({
            "syncedAt": 99,
            "entries": [["id/2", { "type": "announce", "title": "Vault Legacy" }]],
            "discovered": []
        });
        let (nonce, ct) = encrypt_vault_payload(
            &json!({
                "version": 1,
                "channels": { (ch_enc.clone()): enc_entry.clone() }
            }),
            &vmk,
            None,
        )
        .expect("encrypt legacy payload");
        std::fs::write(
            enc_dir.path().join("catalog-cache.enc"),
            serde_json::to_vec(&json!({ "v": 1, "nonce": nonce, "ct": ct }))
                .expect("serialize legacy enc"),
        )
        .expect("write legacy enc");

        let enc_store = open_test_store(&enc_dir.path().join("corestore"));
        let enc_db = LocalDb::new(enc_store.clone());
        enc_db.set_locked();
        assert_eq!(
            enc_db
                .import_legacy_if_needed(enc_dir.path())
                .expect("deferred while locked"),
            0
        );
        enc_db.set_unlocked(vmk);
        assert_eq!(
            enc_db
                .import_legacy_if_needed(enc_dir.path())
                .expect("import after unlock"),
            1
        );
        assert_eq!(
            enc_db.get_channel(&ch_enc).expect("get encrypted legacy"),
            Some(enc_entry)
        );
        enc_store.close();
    }
}
