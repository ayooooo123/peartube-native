//! Free-space helpers and the peer-storage probe from `src/cast.js`.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use hypercore::crypto::KeyPair;
use hypercore::storage::Store;
use hypercore::{Core, CoreOptions};

/// Free bytes for non-root users on the filesystem holding `dir`, as `statfsSync` reports
/// `bavail * bsize`. A syscall, not `df`: the relay image has no shell tools.
pub fn free_disk_bytes(dir: &Path) -> Option<u64> {
    let stat = rustix::fs::statvfs(dir).ok()?;
    Some(stat.f_bavail.saturating_mul(stat.f_frsize))
}

/// `freeDiskBytes` with the app's `Infinity` fallback.
pub fn free_disk_bytes_or_unbounded(dir: &Path) -> u64 {
    free_disk_bytes(dir).unwrap_or(u64::MAX)
}

/// Only an open node can distinguish saved copies from cache, even on a full disk.
pub fn open_receiver_storage(storage: &Path) -> Result<(), String> {
    crate::storage_format::open_storage_folder(storage, || Ok(()))
}

static PROBE_CACHE: LazyLock<Mutex<HashMap<PathBuf, bool>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn probe_cache() -> &'static Mutex<HashMap<PathBuf, bool>> {
    &PROBE_CACHE
}

/// `resolvePeerStorage`: trust an external path only once a real core has been written there.
///
/// The app probes with a RocksDB Corestore; the Rust store is hypercore-rs's own, so the probe
/// creates a throwaway core, appends one block and deletes the directory. The verdict is cached
/// for the process, like `probedPeerDirs`. A folder a newer engine wrote is refused before the
/// probe writes in it; a path that is not a folder falls back.
pub async fn resolve_peer_storage(
    candidate: Option<&Path>,
    fallback: &Path,
) -> Result<PathBuf, String> {
    let Some(candidate) = candidate else {
        return Ok(fallback.to_path_buf());
    };
    if candidate == fallback {
        return Ok(fallback.to_path_buf());
    }
    if candidate.is_dir() {
        crate::storage_format::assert_storage_format(candidate).map_err(|err| err.to_string())?;
    }
    if let Some(known) = probe_cache()
        .lock()
        .expect("cast probe cache")
        .get(candidate)
        .copied()
    {
        return Ok(if known {
            candidate.to_path_buf()
        } else {
            fallback.to_path_buf()
        });
    }
    let probe_dir = candidate.join(".rocksdb-probe");
    let _ = fs::remove_dir_all(&probe_dir);
    let ok = probe_storage(&probe_dir).await;
    let _ = fs::remove_dir_all(&probe_dir);
    probe_cache()
        .lock()
        .expect("cast probe cache")
        .insert(candidate.to_path_buf(), ok);
    Ok(if ok {
        candidate.to_path_buf()
    } else {
        fallback.to_path_buf()
    })
}

async fn probe_storage(dir: &Path) -> bool {
    if fs::create_dir_all(dir).is_err() {
        return false;
    }
    let Ok(store) = Store::open(dir) else {
        return false;
    };
    let key_pair = KeyPair::generate();
    let Ok(core) = Core::open(
        &store,
        CoreOptions {
            key_pair: Some(key_pair),
            manifest_version: 3,
            ..Default::default()
        },
    ) else {
        store.close();
        return false;
    };
    let ok = core.append(&[b"ok".as_slice()]).await.is_ok();
    core.close();
    store.close();
    ok
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn probe_accepts_a_writable_directory_and_rejects_a_file() {
        let root = tempfile::tempdir().expect("tempdir");
        let good = root.path().join("peer");
        assert_eq!(
            resolve_peer_storage(Some(&good), root.path()).await,
            Ok(good.clone())
        );
        assert!(!good.join(".rocksdb-probe").exists(), "probe cleans up");

        let blocked = root.path().join("blocked");
        fs::write(&blocked, b"not a directory").expect("write");
        assert_eq!(
            resolve_peer_storage(Some(&blocked), root.path()).await,
            Ok(root.path().to_path_buf()),
            "an unwritable candidate falls back"
        );
    }

    #[test]
    fn receiver_open_preserves_stores_and_refuses_newer_formats() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        for name in ["corestore", "peer-old"] {
            let dir = storage.join(name);
            fs::create_dir(&dir).expect("create store");
            fs::write(dir.join("saved"), b"film").expect("save film");
        }
        open_receiver_storage(storage).expect("open storage");
        let marker = storage.join(crate::storage_format::STORAGE_FORMAT_FILE);
        fs::write(&marker, br#"{"format":9999}"#).expect("write newer format");
        let error = open_receiver_storage(storage).unwrap_err();
        assert!(error.starts_with("STORAGE_FORMAT_TOO_NEW"));
        assert_eq!(fs::read(marker).expect("marker"), br#"{"format":9999}"#);
        for name in ["corestore", "peer-old"] {
            assert_eq!(fs::read(storage.join(name).join("saved")).unwrap(), b"film");
        }
    }

    #[test]
    fn free_disk_bytes_reads_the_filesystem() {
        let bytes = free_disk_bytes(Path::new(".")).expect("df");
        assert!(bytes > 0);
    }
}
