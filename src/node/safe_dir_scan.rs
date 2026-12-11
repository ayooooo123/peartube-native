//! TOCTOU-hardened directory sizing for storage inspection, ported from `src/node/safe-dir-scan.js`.
//!
//! Scans open the app's own storage directory with `O_DIRECTORY | O_NOFOLLOW` and walk downward
//! via `openat` / `statat(..., AT_SYMLINK_NOFOLLOW)` relative to open directory file descriptors,
//! so symlinked roots or children swapped mid-scan are never followed.

use std::path::Path;

use serde::{Deserialize, Serialize};

/// File-count and byte-size breakdown of `<storage>/corestore/db`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DbDirScan {
    pub available: bool,
    pub total_bytes: u64,
    pub blob_file_bytes: u64,
    pub blob_file_count: u64,
    pub sst_bytes: u64,
    pub sst_count: u64,
    pub wal_bytes: u64,
    pub wal_count: u64,
    pub other_bytes: u64,
    pub other_count: u64,
}

/// Byte/file count for one directory scanned safely.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SafeDirStats {
    pub available: bool,
    pub bytes: u64,
    pub files: u64,
}

/// One direct child of a scanned storage or trackers directory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectDirEntry {
    pub name: String,
    pub active: bool,
    pub bytes: u64,
    pub files: u64,
}

/// Direct children of a directory, plus whether safe fd-anchored scanning succeeded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DirectSubdirsScan {
    pub available: bool,
    pub entries: Vec<DirectDirEntry>,
}

#[cfg(unix)]
mod imp {
    use std::ffi::OsStr;
    use std::os::fd::OwnedFd;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    use rustix::fs::{
        AtFlags, CWD, Dir, FileType, Mode, OFlags, Stat, fstat, openat, statat, unlinkat,
    };

    use super::{DbDirScan, DirectDirEntry, DirectSubdirsScan, SafeDirStats};

    const DIR_FLAGS: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    fn same_dir_identity(a: &Stat, b: &Stat) -> bool {
        a.st_dev == b.st_dev && a.st_ino == b.st_ino
    }

    fn is_regular_file(stat: &Stat) -> bool {
        FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
    }

    fn is_directory(stat: &Stat) -> bool {
        FileType::from_raw_mode(stat.st_mode) == FileType::Directory
    }

    fn valid_child_name(name: &[u8]) -> bool {
        !name.is_empty() && name != b"." && name != b".." && !name.contains(&b'/')
    }

    fn open_anchored_dir(path: &Path) -> Option<(OwnedFd, Stat)> {
        let fd = openat(CWD, path, DIR_FLAGS, Mode::empty()).ok()?;
        let stat = fstat(&fd).ok()?;
        if !is_directory(&stat) {
            return None;
        }
        Some((fd, stat))
    }

    fn open_child_dir(parent: &OwnedFd, name: &OsStr) -> Option<OwnedFd> {
        if !valid_child_name(name.as_bytes()) {
            return None;
        }
        openat(parent, name, DIR_FLAGS, Mode::empty()).ok()
    }

    fn lstat_child(parent: &OwnedFd, name: &OsStr) -> Option<Stat> {
        if !valid_child_name(name.as_bytes()) {
            return None;
        }
        statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).ok()
    }

    fn read_entry_names(dir_fd: &OwnedFd) -> Vec<(Vec<u8>, Option<FileType>)> {
        let Ok(mut dir) = Dir::read_from(dir_fd) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        while let Some(Ok(entry)) = dir.next() {
            let name = entry.file_name().to_bytes();
            if !valid_child_name(name) {
                continue;
            }
            out.push((name.to_vec(), Some(entry.file_type())));
        }
        out
    }

    fn walk_open_fd(dir_fd: &OwnedFd, max_depth: usize, depth: usize) -> (u64, u64) {
        if depth > max_depth {
            return (0, 0);
        }
        let mut bytes = 0u64;
        let mut files = 0u64;
        for (raw_name, kind) in read_entry_names(dir_fd) {
            if matches!(kind, Some(FileType::Symlink)) {
                continue;
            }
            let name = OsStr::from_bytes(&raw_name);
            let is_dir = match kind {
                Some(FileType::Directory) => true,
                Some(FileType::RegularFile) => false,
                _ => lstat_child(dir_fd, name).is_some_and(|st| is_directory(&st)),
            };
            if is_dir {
                if let Some(child_fd) = open_child_dir(dir_fd, name) {
                    let (sub_bytes, sub_files) = walk_open_fd(&child_fd, max_depth, depth + 1);
                    bytes = bytes.saturating_add(sub_bytes);
                    files = files.saturating_add(sub_files);
                }
            } else if let Some(st) = lstat_child(dir_fd, name)
                && is_regular_file(&st)
            {
                bytes = bytes.saturating_add(u64::try_from(st.st_size).unwrap_or(0));
                files = files.saturating_add(1);
            }
        }
        (bytes, files)
    }

    pub fn safe_dir_stats(path: &Path, max_depth: usize) -> SafeDirStats {
        let Some((fd, _)) = open_anchored_dir(path) else {
            return SafeDirStats {
                available: true,
                bytes: 0,
                files: 0,
            };
        };
        let (bytes, files) = walk_open_fd(&fd, max_depth, 0);
        SafeDirStats {
            available: true,
            bytes,
            files,
        }
    }

    pub fn list_direct_subdirs(parent_dir: &Path, active_path: Option<&Path>) -> DirectSubdirsScan {
        let Some((parent_fd, _)) = open_anchored_dir(parent_dir) else {
            return DirectSubdirsScan {
                available: true,
                entries: Vec::new(),
            };
        };
        let active_stat = active_path.and_then(open_anchored_dir).map(|(_, st)| st);
        let mut entries = Vec::new();
        for (raw_name, kind) in read_entry_names(&parent_fd) {
            if matches!(kind, Some(FileType::Symlink)) {
                continue;
            }
            let name_os = OsStr::from_bytes(&raw_name);
            let name_str = String::from_utf8_lossy(&raw_name).into_owned();
            let is_dir = match kind {
                Some(FileType::Directory) => true,
                Some(FileType::RegularFile) => false,
                _ => lstat_child(&parent_fd, name_os).is_some_and(|st| is_directory(&st)),
            };
            if !is_dir {
                if let Some(st) = lstat_child(&parent_fd, name_os)
                    && is_regular_file(&st)
                {
                    entries.push(DirectDirEntry {
                        name: name_str,
                        active: false,
                        bytes: u64::try_from(st.st_size).unwrap_or(0),
                        files: 1,
                    });
                }
                continue;
            }
            let Some(child_fd) = open_child_dir(&parent_fd, name_os) else {
                continue;
            };
            let Ok(child_stat) = fstat(&child_fd) else {
                continue;
            };
            if !is_directory(&child_stat) {
                continue;
            }
            let (bytes, files) = walk_open_fd(&child_fd, 8, 0);
            let active = active_stat
                .as_ref()
                .is_some_and(|active_st| same_dir_identity(&child_stat, active_st));
            entries.push(DirectDirEntry {
                name: name_str,
                active,
                bytes,
                files,
            });
        }
        entries.sort_by_key(|a| std::cmp::Reverse(a.bytes));
        DirectSubdirsScan {
            available: true,
            entries,
        }
    }

    pub fn scan_db_dir(storage: &Path) -> DbDirScan {
        let mut stats = DbDirScan {
            available: true,
            ..DbDirScan::default()
        };
        let Some((storage_fd, _)) = open_anchored_dir(storage) else {
            return stats;
        };
        let Some(cs_fd) = open_child_dir(&storage_fd, OsStr::new("corestore")) else {
            return stats;
        };
        let Some(db_fd) = open_child_dir(&cs_fd, OsStr::new("db")) else {
            return stats;
        };
        for (raw_name, kind) in read_entry_names(&db_fd) {
            if matches!(kind, Some(FileType::Symlink)) {
                continue;
            }
            let name_os = OsStr::from_bytes(&raw_name);
            let Some(st) = lstat_child(&db_fd, name_os) else {
                continue;
            };
            if !is_regular_file(&st) {
                continue;
            }
            let size = u64::try_from(st.st_size).unwrap_or(0);
            stats.total_bytes = stats.total_bytes.saturating_add(size);
            if raw_name.ends_with(b".blob") {
                stats.blob_file_bytes = stats.blob_file_bytes.saturating_add(size);
                stats.blob_file_count = stats.blob_file_count.saturating_add(1);
            } else if raw_name.ends_with(b".sst") {
                stats.sst_bytes = stats.sst_bytes.saturating_add(size);
                stats.sst_count = stats.sst_count.saturating_add(1);
            } else if raw_name.ends_with(b".log") {
                stats.wal_bytes = stats.wal_bytes.saturating_add(size);
                stats.wal_count = stats.wal_count.saturating_add(1);
            } else {
                stats.other_bytes = stats.other_bytes.saturating_add(size);
                stats.other_count = stats.other_count.saturating_add(1);
            }
        }
        stats
    }

    fn walk_and_delete_fd(dir_fd: &OwnedFd, max_depth: usize, depth: usize) -> u64 {
        if depth > max_depth {
            return 0;
        }
        let mut freed = 0u64;
        for (raw_name, kind) in read_entry_names(dir_fd) {
            if matches!(kind, Some(FileType::Symlink)) {
                continue;
            }
            let name = OsStr::from_bytes(&raw_name);
            let Some(st) = lstat_child(dir_fd, name) else {
                continue;
            };
            if is_regular_file(&st) {
                if unlinkat(dir_fd, name, AtFlags::empty()).is_ok() {
                    freed = freed.saturating_add(u64::try_from(st.st_size).unwrap_or(0));
                }
            } else if is_directory(&st)
                && let Some(child_fd) = open_child_dir(dir_fd, name)
            {
                freed = freed.saturating_add(walk_and_delete_fd(&child_fd, max_depth, depth + 1));
                drop(child_fd);
                let _ = unlinkat(dir_fd, name, AtFlags::REMOVEDIR).ok();
            }
        }
        freed
    }

    pub fn purge_dir_contents_safe(path: &Path, max_depth: usize) -> u64 {
        let Some((fd, _)) = open_anchored_dir(path) else {
            return 0;
        };
        walk_and_delete_fd(&fd, max_depth, 0)
    }
}

#[cfg(not(unix))]
mod imp {
    use std::path::Path;

    use super::{DbDirScan, DirectSubdirsScan, SafeDirStats};

    pub fn safe_dir_stats(_path: &Path, _max_depth: usize) -> SafeDirStats {
        SafeDirStats::default()
    }

    pub fn list_direct_subdirs(
        _parent_dir: &Path,
        _active_path: Option<&Path>,
    ) -> DirectSubdirsScan {
        DirectSubdirsScan::default()
    }

    pub fn scan_db_dir(_storage: &Path) -> DbDirScan {
        DbDirScan::default()
    }

    fn walk_and_delete_path(dir: &Path, max_depth: usize, depth: usize) -> u64 {
        if depth > max_depth {
            return 0;
        }
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        let mut freed = 0u64;
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_file() {
                if std::fs::remove_file(&path).is_ok() {
                    freed = freed.saturating_add(meta.len());
                }
            } else if meta.is_dir() {
                freed = freed.saturating_add(walk_and_delete_path(&path, max_depth, depth + 1));
                let _ = std::fs::remove_dir(&path).ok();
            }
        }
        freed
    }

    pub fn purge_dir_contents_safe(path: &Path, max_depth: usize) -> u64 {
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            return 0;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return 0;
        }
        walk_and_delete_path(path, max_depth, 0)
    }
}

pub fn safe_dir_stats(path: &Path, max_depth: usize) -> SafeDirStats {
    imp::safe_dir_stats(path, max_depth)
}

pub fn list_direct_subdirs(parent_dir: &Path, active_path: Option<&Path>) -> DirectSubdirsScan {
    imp::list_direct_subdirs(parent_dir, active_path)
}

pub fn scan_db_dir(storage: &Path) -> DbDirScan {
    imp::scan_db_dir(storage)
}

/// Deletes regular files and real subdirectories inside `path` without following symlinks and
/// without removing `path` itself. Refuses symlinked roots. Returns bytes of deleted regular files.
pub fn purge_dir_contents_safe(path: &Path, max_depth: usize) -> u64 {
    imp::purge_dir_contents_safe(path, max_depth)
}
