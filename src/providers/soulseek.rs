//! Soulseek provider for PearTube relays, ported from `src/providers/soulseek.js`:
//!
//!   - Reads the user, password, server and listen port from the relay's settings; inert
//!     (`not configured`) until user and password are set.
//!   - Searches Soulseek peers, ranking candidates by open slots and empty queue, queue depth, and
//!     lossless depth and rate ([`rank`]).
//!   - Browses one peer's shared media (kept in memory for a few minutes) so a folder can be
//!     inspected before mirroring.
//!   - Downloads albums one folder deep into `<staging>/<Artist> - <Album> (<Year>)/` (the relay's
//!     swept import folder), never rewriting peer bytes; a caller-supplied release id pins the
//!     folder to that album. The files stay in a work folder until the host says no other import
//!     holds the import folder, then are placed and imported in one step. A single track lands in
//!     its album's folder as `NN - Title.ext`, or fails when nothing names its album ([`place`]).
//!   - Jobs report `queued` (waiting on the peer), `transferring` or `failed` with a plain reason;
//!     a peer that never answers or never connects back fails the job instead of leaving it at 0
//!     bytes.
//!
//! The client is the Rust crate the app's addon wraps ([`client`]). [`Provider`] knows nothing of
//! the node: the mirror host registers it as its `soulseek` plugin and hands it its `placeAndScan`.

pub mod client;
pub mod place;
pub mod rank;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::Shared;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use self::client::{
    Backend, Client, ClientFuture, ClientSetup, ClientState, Phase, Progress, ProgressFn,
};
use self::place::{LoneTrack, peer_folder_hint, place_single_track};
use self::rank::{Candidate, PeerFile, ShareList, rank, share_list};
use super::staging::{
    ALBUM_PIN, Cancelled, Place, PlaceAndScan, PlaceError, Scan, format_album_dir, free_path,
    free_paths, is_release_id, note_mirrored, placed_here, safe_segment, split_ext,
};
use crate::acquire::{OsRandom, RandomSource};
use crate::app_settings::{js_string, js_string_or_empty, js_truthy};
use crate::identify::js_num;
use crate::protocol::{MAX_TITLE, is_id, is_media_file, js_trim, truncate_utf16, utf16_len};
use crate::tags::{Tags, album_key, parse_tags};

/// Maximum normalised file candidates returned by `POST /v1/providers/soulseek/search` after ranking.
pub const SOULSEEK_SEARCH_CAP: usize = 200;
const DEFAULT_SERVER: &str = "vps.slsknet.org:2271";
/// Peers open file connections back to this TCP port; it must be published or forwarded for
/// downloads to arrive.
pub const DEFAULT_LISTEN_PORT: u16 = 50300;
pub const DEFAULT_SHARE_MAX_FILES: u32 = 2000;
const TAG_READ_LIMIT: u64 = 1024 * 1024;
const BROWSE_TIMEOUT_MS: u64 = 30_000;
const BROWSE_TTL_MS: u64 = 5 * 60_000;
const BROWSE_CACHE_MAX: usize = 16;
/// The client drops a closed session's pending replies, so calls still waiting on it end with this
/// reason and message instead (status 503), as soulseek.js's `SESSION_CLOSED` does.
const SESSION_CLOSED: &str = "session-closed";
const SESSION_CLOSED_MESSAGE: &str =
    "The Soulseek connection closed before the request finished. Try again.";
// A download whose peer never answers (no queue place, no transfer) or says "ready" but never opens
// the file connection is failed with the reason; a peer that reported a queue place is waited on.
const NO_ANSWER_MS: u64 = 3 * 60_000;
const NO_CONNECT_MS: u64 = 90_000;
/// Backoff delays (ms) between automatic retries of transient transfer/network failures in durable
/// mode: 5s -> 15s -> 45s -> 2m -> 5m (interruptible immediately by `wake_jobs()`).
const DURABLE_RETRY_BACKOFF_MS: [u64; 5] = [5_000, 15_000, 45_000, 120_000, 300_000];
/// Maximum automatic wake-driven retries of transient-failed jobs (manual `retry_job` is unlimited).
const MAX_AUTO_WAKE_RESUMES: u32 = 3;
/// Failed or finished durable jobs older than 7 days have their work directories purged on startup.
const STALE_JOB_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
const JOBS_FILENAME: &str = "soulseek-jobs.json";

// The temp folder a placement makes for itself in the import folder. Its `owner` file holds a
// random token that the job records before it makes the folder: a name alone does not make a folder
// the job's.
const PART_DIR_PREFIX: &str = ".slsk-part-";
const PART_OWNER: &str = "owner";
const PART_FILE: &str = "part";
/// `PART_INTO`: the note of a move across file systems ([`MoveNote`]).
const PART_INTO: &str = "into";

/// What [`move_into_place`] writes in the temp folder before it renames its copy onto `to`: the
/// source, `to` (both absolute), size and SHA-256 of the copy.
#[derive(Serialize, Deserialize)]
struct MoveNote {
    from: String,
    to: String,
    size: u64,
    sha256: Option<String>,
    /// The empty file at `to` is the move's own ([`publish_part`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reserved: bool,
    /// `reservedIdentity`: the identity of that empty file ([`file_identity`]).
    #[serde(
        rename = "reservedIdentity",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    reserved_identity: Option<String>,
}

/// Whether the noted name is still the empty file that the move reserved ([`publish_part`]).
fn holds_reservation(note: &MoveNote) -> std::io::Result<bool> {
    let to = Path::new(&note.to);
    let empty =
        found(std::fs::symlink_metadata(to))?.is_some_and(|meta| meta.is_file() && meta.len() == 0);
    Ok(empty && (note.reserved_identity.is_none() || identity_at(to)? == note.reserved_identity))
}

fn copy_digest(path: &Path) -> std::io::Result<String> {
    let mut hash = Sha256::new();
    std::io::copy(&mut std::fs::File::open(path)?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

/// Removes the file at `path`; a file that is not there is gone too (`rmSync` with `force`).
fn remove_if_there(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// `found`: what `result` read, `None` only when the path is not found. Any other failure (a
/// folder that denies access, a drive that fails) is an error: a recovery that cannot see a file
/// keeps what proves it, says why, and tries again at the next start.
fn found<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn placing_error(failure: &str) -> String {
    format!(
        "Moving the saved files into the import folder failed: {failure}. The app tries again when it restarts."
    )
}

/// `landedNote`: the note of the move whose copy landed in the placement's temp folder `record`.
/// A remaining part must be a second link to the published file: a stop can fall between link
/// and unlink. The destination must also have the noted size. No note, or one that a
/// stop cut: the copy did not land. A lookup that fails other than by a missing path ([`found`])
/// is an error, never a copy that did not land: the note stays.
fn landed_note(record: &PartDir) -> std::io::Result<Option<MoveNote>> {
    let Some(note) = move_note(record)? else {
        return Ok(None);
    };
    Ok(note_landed(record, &note)?.then_some(note))
}

/// The note of a move in the placement's temp folder `record`, or `None`.
fn move_note(record: &PartDir) -> std::io::Result<Option<MoveNote>> {
    let dir = Path::new(&record.dir);
    let Some(owner) = found(std::fs::read_to_string(dir.join(PART_OWNER)))? else {
        return Ok(None);
    };
    if owner != record.token {
        return Ok(None);
    }
    let Some(bytes) = found(std::fs::read(dir.join(PART_INTO)))? else {
        return Ok(None);
    };
    Ok(serde_json::from_slice::<MoveNote>(&bytes).ok())
}

/// Whether the copy of `note` landed ([`landed_note`]).
fn note_landed(record: &PartDir, note: &MoveNote) -> std::io::Result<bool> {
    let part = Path::new(&record.dir).join(PART_FILE);
    let stat = found(std::fs::symlink_metadata(&note.to))?;
    if part.try_exists()? {
        // A stop before the rename over the empty file that the move reserved ([`publish_part`]):
        // the copy is the part.
        if note.reserved {
            return holds_reservation(note);
        }
        let Some(identity) = identity_at(&part)? else {
            return Ok(false);
        };
        if identity_at(Path::new(&note.to))? != Some(identity) {
            return Ok(false);
        }
    }
    Ok(stat.is_some_and(|meta| meta.is_file() && meta.len() == note.size))
}

/// `PART_DIR_NAME`: `.slsk-part-` and six letters or digits.
fn is_part_dir_name(name: &str) -> bool {
    name.strip_prefix(PART_DIR_PREFIX)
        .is_some_and(|rest| rest.len() == 6 && rest.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// Moves one downloaded file into its album folder (`moveFile(from, to, partDir)`).
pub type MoveFile = Arc<dyn Fn(&Path, &Path, &Path) -> std::io::Result<()> + Send + Sync>;

/// `moveIntoPlace`: moves `from` to `to`, and never replaces a file at `to`. When `link` cannot
/// move it (another file system), it copies into `part_dir`, the placement's own temp folder on the
/// side of `to`, syncs the copy, and publishes it without replacing a racing file.
/// Before publication, a note in the temp folder
/// (`PART_INTO`) names the source, `to` and the copy's size: the copy is a new file, and until `to`
/// is on the list of mirrored files the note is the only proof that it is the download. A stop
/// after publication, or a source that does not go, leaves the note, and the next placement finds
/// by it that the copy landed ([`Placer::land_stopped_move`]). The note stays after the move: the
/// caller lets it go once `to` is on the list ([`list_placed`]), and a temp folder that still holds
/// a note takes no other move.
pub fn move_into_place(
    from: &Path,
    to: &Path,
    part_dir: &Path,
    link: &dyn Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    move_with_publish(from, to, part_dir, link, &publish_copy)
}

fn publish_copy(part: &Path, to: &Path) -> std::io::Result<()> {
    publish_part(
        part,
        to,
        |src, dst| std::fs::hard_link(src, dst),
        |src, dst| std::fs::rename(src, dst),
    )
}

/// `LINK_UNSUPPORTED`: a link that the volume does not support (exFAT, FAT, some network shares):
/// EXDEV, ENOTSUP, EOPNOTSUPP or EPERM.
fn link_unsupported(err: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const CODES: &[i32] = &[1, 18, 95];
    #[cfg(target_vendor = "apple")]
    const CODES: &[i32] = &[1, 18, 45, 102];
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    const CODES: &[i32] = &[];
    match err.raw_os_error() {
        Some(code) => CODES.contains(&code) || err.kind() == ErrorKind::CrossesDevices,
        None => matches!(
            err.kind(),
            ErrorKind::CrossesDevices | ErrorKind::Unsupported | ErrorKind::PermissionDenied
        ),
    }
}

/// `publishPart`: publishes the whole, synced copy `part` at `to`; a direct copy would expose
/// unfinished media to the scanner. A link fails on a file at `to`. A volume without links takes a
/// rename of the temp file on the same volume, over an empty file that holds the name for it: a
/// file at `to` keeps its bytes (`AlreadyExists`) and the note and the copy go. The note says
/// `reserved` once the empty file is ours, so a stop before the rename leaves an empty file that
/// the next start fills ([`Placer::land_stopped_move`]). A rename across volumes is never
/// replaced by a copy at `to`, and the job waits.
fn publish_part(
    part: &Path,
    to: &Path,
    link: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
    rename: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    match link(part, to) {
        Ok(()) => return std::fs::remove_file(part),
        Err(err) if !link_unsupported(&err) => return Err(err),
        Err(_) => {}
    }
    let name = to.file_name().unwrap_or_default().to_string_lossy();
    let into = part.parent().unwrap_or(Path::new("")).join(PART_INTO);
    let mut ours = match std::fs::File::create_new(to) {
        Ok(_) => true,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(err) => return Err(err),
    };
    if ours {
        let mut note: MoveNote =
            serde_json::from_slice(&std::fs::read(&into)?).map_err(std::io::Error::other)?;
        note.reserved = true;
        note.reserved_identity = file_identity(to);
        std::fs::write(
            &into,
            serde_json::to_vec(&note).map_err(std::io::Error::other)?,
        )?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&into)?
            .sync_all()?;
        #[cfg(test)]
        placement_step("after the note sync");
        // The name may have changed hands while the note synced.
        ours = holds_reservation(&note)?;
    }
    if !ours {
        // The note goes first: a note without its part copy says that the copy landed.
        remove_if_there(&into)?;
        remove_if_there(part)?;
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{name} is already in the folder"),
        ));
    }
    let dir = to.parent().unwrap_or(Path::new(""));
    if let Err(err) = rename(part, to) {
        if err.kind() != std::io::ErrorKind::CrossesDevices {
            return Err(err);
        }
        std::fs::remove_file(to)?;
        return Err(std::io::Error::new(
            err.kind(),
            format!("the temp folder is on another drive than {}", dir.display()),
        ));
    }
    crate::external::store::sync_parent_dir(dir)
}

fn move_with_publish(
    from: &Path,
    to: &Path,
    part_dir: &Path,
    link: &dyn Fn(&Path, &Path) -> std::io::Result<()>,
    publish: &dyn Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let free = || {
        if to.try_exists()? {
            let name = to.file_name().unwrap_or_default().to_string_lossy();
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{name} is already in the folder"),
            ));
        }
        Ok(())
    };
    free()?;
    #[cfg(test)]
    placement_step("after the check");
    // A link, unlike a rename, fails on a file that appears at `to` after the check.
    match link(from, to) {
        Ok(()) => return remove_if_there(from),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => free()?,
        Err(_) => {}
    }
    let part = part_dir.join(PART_FILE);
    let into = part_dir.join(PART_INTO);
    if into.try_exists()? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "an earlier move in the temp folder has not finished",
        ));
    }
    let size = std::fs::copy(from, &part)?;
    // The copy is on the disk before the source can go.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)?
        .sync_all()?;
    #[cfg(test)]
    placement_step("after the fsync");
    free()?;
    let note = MoveNote {
        from: resolve(from).to_string_lossy().into_owned(),
        to: resolve(to).to_string_lossy().into_owned(),
        size,
        sha256: Some(copy_digest(&part)?),
        reserved: false,
        reserved_identity: None,
    };
    std::fs::write(
        &into,
        serde_json::to_vec(&note).map_err(std::io::Error::other)?,
    )?;
    publish(&part, to)?;
    remove_if_there(from)
}

/// `writeSidecar`: writes `text`, the sidecar of the placed file `file` (`<file>.json`: the id and title of a clip
/// or film), unless one is there. The write is durable and whole (a temp file, its sync, a
/// rename, the folder's sync): the note of a move goes only after it, and a sidecar that a stop
/// cut would never be written again.
fn write_sidecar(file: &Path, text: &str) -> std::io::Result<()> {
    let mut path = file.as_os_str().to_owned();
    path.push(".json");
    let path = PathBuf::from(path);
    if !path.try_exists()? {
        crate::external::store::write_json_state_mode(&path, format!("{text}\n").as_bytes(), None)
            .map_err(|err| std::io::Error::other(err.message()))?;
    }
    #[cfg(test)]
    placement_step("after the sidecar");
    Ok(())
}

/// `listPlaced`: puts `name`, a file that a placement moved into `dir`, on the list of mirrored
/// files, which removal reads, then lets the note of its move in `part_dir` go
/// ([`move_into_place`]): a stop before the list holds the file finds the note.
fn list_placed(dir: &Path, name: String, part_dir: &Path) -> std::io::Result<()> {
    note_mirrored(dir, &[name])?;
    #[cfg(test)]
    placement_step("after the list");
    remove_if_there(&part_dir.join(PART_INTO))?;
    #[cfg(test)]
    placement_step("after the note removal");
    Ok(())
}

/// The move a provider uses unless its options name another.
pub(crate) fn default_move_file() -> MoveFile {
    Arc::new(|from, to, part_dir| {
        move_into_place(from, to, part_dir, &|from, to| std::fs::hard_link(from, to))
    })
}

/// One file of a placement plan, saved before the first file moves: `from` its name in the
/// download folder, `to` its path in the import folder.
#[derive(Clone, Serialize, Deserialize)]
struct Placing {
    from: String,
    to: String,
    /// The import folder at plan time (absolute): `to` is relative to it. A restart can sweep
    /// another folder (this one was read-only or gone), and the files still go here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sidecar: Option<String>,
    /// The download's SHA-256: a recovery claims a file at `to` as this download only while it
    /// holds these bytes ([`held_by_plan`]), since an edit in place keeps the identity. Written
    /// before `identity`, as the app writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    /// The download's [`file_identity`]: once `from` is gone, a file at `to` with this identity
    /// is this download, so a recovery can still put it on the list of mirrored files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identity: Option<String>,
}

/// The file at a path as it is read: identity, size, modification and change time. A new file or
/// an edit in place changes it.
type Stamp = (
    Option<String>,
    u64,
    std::time::SystemTime,
    Option<(i64, i64)>,
);

/// [`Stamp`] of the file at `path`.
fn stamp_at(path: &Path) -> std::io::Result<Stamp> {
    let meta = std::fs::symlink_metadata(path)?;
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        Some((meta.ctime(), meta.ctime_nsec()))
    };
    #[cfg(not(unix))]
    let changed: Option<(i64, i64)> = None;
    Ok((identity_at(path)?, meta.len(), meta.modified()?, changed))
}

/// `holdsCopy`: whether the file at `path` holds the bytes whose SHA-256 is `sha256`, unchanged
/// while they were read. An edit in place keeps a file's identity, so only its bytes show that it
/// is still the download. No `sha256` (a plan of an earlier version) proves nothing.
fn holds_copy(path: &Path, sha256: Option<&str>) -> std::io::Result<bool> {
    let Some(sha256) = sha256 else {
        return Ok(false);
    };
    let before = stamp_at(path)?;
    Ok(copy_digest(path)? == sha256 && stamp_at(path)? == before)
}

/// `heldByPlan`: whether the file at `planned` is the download of the plan entry `p`: it has the
/// identity in the plan and still the download's bytes ([`holds_copy`]). A file with the identity
/// and other bytes was edited in place: the plan forgets it, and keeps the download's SHA-256,
/// so a later start never takes the edited bytes as the download's.
fn held_by_plan(p: &mut Placing, planned: &Path) -> std::io::Result<bool> {
    if p.identity.is_none() || identity_at(planned)? != p.identity {
        return Ok(false);
    }
    if holds_copy(planned, p.sha256.as_deref())? {
        return Ok(true);
    }
    p.identity = None;
    Ok(false)
}

/// A file's identity on disk (`dev:ino`), `None` for anything but a plain file. A rename keeps it:
/// a placement that finds it at the planned name knows that the file there is its download.
fn file_identity(path: &Path) -> Option<String> {
    identity_at(path).ok().flatten()
}

/// [`file_identity`] for a recovery: a lookup that fails other than by a missing path ([`found`])
/// is an error, never another file.
#[cfg(unix)]
fn identity_at(path: &Path) -> std::io::Result<Option<String>> {
    use std::os::unix::fs::MetadataExt;
    Ok(found(std::fs::symlink_metadata(path))?
        .filter(std::fs::Metadata::is_file)
        .and_then(|meta| identity_of(meta.dev(), meta.ino())))
}

/// `dev:ino` in decimal, `None` past `Number.MAX_SAFE_INTEGER`: the app's stat cannot hold such a
/// number exactly and writes no identity for it (`fileIdentity`, `src/providers/soulseek.js`).
#[cfg(unix)]
fn identity_of(dev: u64, ino: u64) -> Option<String> {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    (dev <= MAX_SAFE_INTEGER && ino <= MAX_SAFE_INTEGER).then(|| format!("{dev}:{ino}"))
}

/// No identity off Unix: a recovery then lists only the files that it moves itself.
#[cfg(not(unix))]
fn identity_at(_path: &Path) -> std::io::Result<Option<String>> {
    Ok(None)
}

/// A placement's temp folder and the token in its `owner` file.
#[derive(Clone, Serialize, Deserialize)]
struct PartDir {
    dir: String,
    token: String,
}

/// `path` made absolute, with `.` and `..` taken out (`path.resolve`).
fn resolve(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
    let mut out = PathBuf::new();
    for part in absolute.components() {
        match part {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// What placements in the import folder `root` use.
struct Placer<'a> {
    root: &'a Path,
    move_file: &'a MoveFile,
    /// The relay's storage folder: its `staging` folder is never a mount.
    storage: &'a str,
}

impl Placer<'_> {
    /// The record of a new temp folder for one placement (`freePartDir`): a name that no file in
    /// the import folder takes, so that its copies are on the file system of the album folders.
    fn new_part_dir(&self) -> std::io::Result<PartDir> {
        std::fs::create_dir_all(self.root)?;
        // The OS's random, not the provider's job ids: a placement must not use up a job id.
        let dir = loop {
            let suffix: String = OsRandom
                .uuid_v4()
                .chars()
                .filter(char::is_ascii_alphanumeric)
                .take(6)
                .collect();
            let dir = self.root.join(format!("{PART_DIR_PREFIX}{suffix}"));
            if !dir.try_exists()? {
                break dir;
            }
        };
        Ok(PartDir {
            dir: dir.to_string_lossy().into_owned(),
            token: OsRandom.uuid_v4(),
        })
    }

    /// Makes the temp folder of `part` with its `owner` file. On an error, answers whether the
    /// folder is gone (`removeEmptyDir`): a folder that this call made goes again.
    fn make_part_dir(&self, part: &PartDir) -> Result<(), (std::io::Error, bool)> {
        #[cfg(test)]
        if REFUSE_PART_DIRS.get() {
            return Err((std::io::Error::other("no space left on device"), true));
        }
        let dir = Path::new(&part.dir);
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(dir).map_err(|error| (error, true))?;
        std::fs::write(dir.join(PART_OWNER), &part.token).map_err(|error| {
            let removed = match std::fs::remove_file(dir.join(PART_OWNER)) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
                _ => std::fs::remove_dir(dir),
            };
            if let Err(error) = &removed {
                eprintln!("soulseek temp folder removal failed: {error}");
            }
            (error, removed.is_ok())
        })
    }

    /// Removes the two files that a placement puts in its temp folder, then the folder if it is
    /// empty. A folder is the placement's only when it is directly in the import folder and its
    /// `owner` file holds the recorded token. Any other folder, and any other file in it, stays.
    /// Answers whether nothing of the placement can be left there: false while a file of the
    /// folder does not go, or the folder is not found without proof that the drive is there.
    fn remove_part_dir(&self, record: Option<&PartDir>) -> bool {
        let Some(record) = record else { return true };
        let dir = Path::new(&record.dir);
        if !self.part_dir_in(record) {
            return true;
        }
        let removed = (|| {
            if std::fs::read_to_string(dir.join(PART_OWNER))? != record.token {
                return Ok(());
            }
            // The note of a copy that landed is the only proof that the file at its name is that
            // download until the file is on the list of mirrored files: the folder and its record
            // stay until the source goes and the list holds the file
            // ([`Self::land_stopped_move`]), which lets the note go.
            if landed_note(record)?.is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ResourceBusy,
                    "a copy that landed is not on the list of mirrored files yet",
                ));
            }
            // The note goes first: a note without its part copy says that the copy landed.
            remove_if_there(&dir.join(PART_INTO))?;
            remove_if_there(&dir.join(PART_FILE))?;
            std::fs::remove_file(dir.join(PART_OWNER))?;
            std::fs::remove_dir(dir)
        })();
        match removed {
            Ok(()) => true,
            // A folder that is not found is gone only while the import folder is there
            // ([`Self::import_folder_up`]): an unmounted drive leaves no folder or an empty one,
            // and the drive still holds the temp folder.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.import_folder_up(self.root)
            }
            Err(error) => {
                eprintln!("soulseek temp folder removal failed: {error}");
                false
            }
        }
    }

    /// Moves one saved download `src` to its `planned` name, or to a free name ([`free_path`]) when
    /// a file or a sidecar in the folder, or a path in `reserved`, takes that name in any case or
    /// Unicode form; `renamed` takes that free name before the move, and an error keeps the
    /// download where it is. Returns where it went; `None` when `src` is gone: then only the
    /// plan's identity ([`file_identity`]) shows which file at the planned name is this download.
    fn place_saved(
        &self,
        src: &Path,
        planned: &Path,
        sha256: Option<&str>,
        reserved: &[PathBuf],
        part_dir: &Path,
        renamed: &mut dyn FnMut(&Path) -> std::io::Result<()>,
    ) -> std::io::Result<Option<PathBuf>> {
        if !src.try_exists()? {
            return Ok(None);
        }
        // A link that landed before its source could go (`move_with_publish`): the planned name is
        // this download while it holds the download's bytes. An edit in place changes both names:
        // `None` leaves the claim to [`held_by_plan`].
        if let Some(identity) = identity_at(src)?
            && identity_at(planned)? == Some(identity)
        {
            if !holds_copy(planned, sha256)? {
                return Ok(None);
            }
            std::fs::remove_file(src)?;
            return Ok(Some(planned.to_path_buf()));
        }
        let dir = planned.parent().unwrap_or(self.root);
        let name = planned.file_name().unwrap_or_default().to_string_lossy();
        let dst = free_path(dir, &name, reserved)?;
        if dst != planned {
            renamed(&dst)?;
        }
        std::fs::create_dir_all(dst.parent().unwrap_or(self.root))?;
        (self.move_file)(src, &dst, part_dir)?;
        Ok(Some(dst))
    }

    /// `partDirIn`: whether `record` names a temp folder directly in the import folder, with a
    /// temp folder's name.
    fn part_dir_in(&self, record: &PartDir) -> bool {
        let dir = Path::new(&record.dir);
        let name = dir.file_name().map(|name| name.to_string_lossy());
        resolve(dir).parent() == Some(resolve(self.root).as_path())
            && name.is_some_and(|name| is_part_dir_name(&name))
    }

    /// `removeStalePartDir`: removes the temp folder that a stopped placement of `placing` left,
    /// before the placement is tried again: its part copy can take the room that the new copy
    /// needs. The folder is in the import folder of the plan. A move across file systems that
    /// stopped after its copy landed is finished first ([`Self::land_stopped_move`]); a plan that
    /// forgot the file at the note's name is `save`d before the note goes. Answers whether the
    /// record can go.
    fn remove_stale_part_dir(
        &self,
        record: Option<&PartDir>,
        placing: Option<&mut [Placing]>,
        work_dir: &Path,
        save: &dyn Fn(&[Placing]) -> bool,
    ) -> bool {
        let root = placing
            .as_deref()
            .and_then(plan_root)
            .map_or_else(|| resolve(self.root), |root| resolve(Path::new(root)));
        let placer = Placer {
            root: &root,
            move_file: self.move_file,
            storage: self.storage,
        };
        if let (Some(record), Some(placing)) = (record, placing)
            && placer.land_stopped_move(record, placing, work_dir)
        {
            // The note proves that the saved identity is wrong: it stays while the plan that
            // forgot it is not saved.
            if !save(placing) {
                return false;
            }
            if let Err(error) = remove_if_there(&Path::new(&record.dir).join(PART_INTO)) {
                eprintln!("soulseek source removal failed: {error}");
                return false;
            }
        }
        placer.remove_part_dir(record)
    }

    /// `landStoppedMove`: a move across file systems ([`move_into_place`]) that stopped after the
    /// rename of its copy, whose source did not go, or whose copy is not on the list of mirrored
    /// files yet, left its note. When the temp folder holds the note of a copy that landed
    /// ([`landed_note`]) in the import folder, the source in the download folder `work_dir` goes,
    /// then the steps that follow a move: the sidecar and the list, which lets the note go. The
    /// plan entry names where the file is, so the placement does not copy it again. A source that
    /// does not go, or a list that is not written, keeps the note, and the placement waits.
    /// Answers whether the plan forgot which file at the note's name is this download: then the
    /// note may go once the plan is saved.
    fn land_stopped_move(
        &self,
        record: &PartDir,
        placing: &mut [Placing],
        work_dir: &Path,
    ) -> bool {
        if !self.part_dir_in(record) {
            return false;
        }
        let found_note = move_note(record).and_then(|note| {
            let Some(note) = note else { return Ok(None) };
            let published = !Path::new(&record.dir).join(PART_FILE).try_exists()?;
            Ok(Some((note_landed(record, &note)?, published, note)))
        });
        let (landed, published, note) = match found_note {
            Ok(Some(found)) => found,
            Ok(None) => return false,
            Err(error) => {
                eprintln!("soulseek finding a stopped move failed: {error}");
                return false;
            }
        };
        let root = resolve(self.root);
        let to = resolve(Path::new(&note.to));
        let Some(p) = placing.iter_mut().find(|p| {
            Path::new(&p.from)
                .file_name()
                .and_then(|name| name.to_str())
                == Some(p.from.as_str())
                && resolve(&work_dir.join(&p.from)) == Path::new(&note.from)
        }) else {
            return false;
        };
        let Some(rel) = to
            .strip_prefix(&root)
            .ok()
            .filter(|rel| !rel.as_os_str().is_empty())
        else {
            return false;
        };
        // The file at the name is not this download: the plan forgets it, and once the plan is
        // saved the note goes, so the temp folder can go and the download takes a free name. The
        // download stays.
        let not_ours = |p: &mut Placing| {
            p.identity = None;
            p.sha256 = None;
            true
        };
        // A published copy that is no longer whole at the name is not this download.
        if !landed {
            return published && not_ours(p);
        }
        // Old notes need the original download as proof. Never unlink a replacement source.
        let Ok(source) = found(copy_digest(Path::new(&note.from))) else {
            return false;
        };
        let Some(expected) = note.sha256.as_ref().or(source.as_ref()) else {
            return false;
        };
        let part = Path::new(&record.dir).join(PART_FILE);
        let held = note.reserved && part.try_exists().unwrap_or(false);
        let stamp = || stamp_at(&to);
        let Ok(before) = (if held { Ok(None) } else { stamp().map(Some) }) else {
            return false;
        };
        if source.as_ref().is_some_and(|hash| hash != expected) {
            return false;
        }
        match copy_digest(if held { &part } else { &to }) {
            Ok(hash) if &hash == expected => {}
            Ok(_) if !held => return not_ours(p),
            _ => return false,
        }
        #[cfg(test)]
        placement_step("after the hash");
        // The name may have changed hands while the files were read.
        if held && !holds_reservation(&note).unwrap_or(false) {
            return false;
        }
        if !held && stamp().ok() != before {
            return not_ours(p);
        }
        if held
            && let Err(error) = std::fs::rename(&part, &to).and_then(|()| {
                crate::external::store::sync_parent_dir(to.parent().unwrap_or(Path::new("")))
            })
        {
            eprintln!("soulseek finishing a stopped move failed: {error}");
            return false;
        }
        if let Err(error) = remove_if_there(Path::new(&note.from)) {
            eprintln!("soulseek source removal failed: {error}");
            return false;
        }
        p.to = rel.to_string_lossy().into_owned();
        p.identity = file_identity(&to);
        p.sha256 = Some(expected.clone());
        let followed = match &p.sidecar {
            Some(text) => write_sidecar(&to, text),
            None => Ok(()),
        }
        .and_then(|()| {
            let name = to.file_name().unwrap_or_default().to_string_lossy();
            list_placed(
                to.parent().unwrap_or(&root),
                name.into_owned(),
                Path::new(&record.dir),
            )
        });
        if let Err(error) = followed {
            eprintln!("soulseek finishing a stopped move failed: {error}");
        }
        false
    }

    /// `importFolderUp`: whether the import folder `root` is there. Only the storage's own
    /// `staging` folder is never a mount: it may be made. Any other import folder, the current one
    /// too, is not there while it is missing, cannot be read or holds no entry at all: an
    /// unmounted drive leaves no folder or an empty one, and files would go to the disk under it,
    /// where no import looks once the drive is back. The album folder of a plan is an entry, so a
    /// folder that holds it is there; so is a library that holds anything after its album folder
    /// was deleted. A read-only folder fails at the temp folder, and waits too.
    fn import_folder_up(&self, root: &Path) -> bool {
        let root = resolve(root);
        root == resolve(Path::new(&join(self.storage, "staging"))) || has_entries(&root)
    }

    /// The import folder that a plan the process did not finish places into, or why it waits.
    fn plan_import_root(&self, placing: &[Placing]) -> Result<PathBuf, String> {
        let root =
            plan_root(placing).map_or_else(|| resolve(self.root), |root| resolve(Path::new(root)));
        if !self.import_folder_up(&root) {
            return Err(format!(
                "the import folder {} is not available",
                root.display()
            ));
        }
        Ok(root)
    }

    /// `finishPlacing`, the moves: moves what of a plan that the process did not finish is still
    /// in the download folder into this import folder, through the recorded temp folder
    /// `part_dir`, so the next import finds every file and nothing is downloaded again. `None`
    /// once every file is in place, else the first error. `save` saves the plan with the job
    /// list, and answers whether it did.
    fn place_plan(
        &self,
        work_dir: &Path,
        placing: &mut [Placing],
        part_dir: &PartDir,
        save: &dyn Fn(&[Placing]) -> bool,
    ) -> Option<String> {
        let root = resolve(self.root);
        // Every planned destination, then the name each file moved to: a file moved to a new name
        // does not take a name that another file of the plan holds, in any case or Unicode form.
        let mut reserved: Vec<PathBuf> =
            placing.iter().map(|p| resolve(&root.join(&p.to))).collect();
        let mut failure: Option<String> = None;
        for i in 0..placing.len() {
            let planned = reserved[i].clone();
            let from = placing[i].from.clone();
            let plain =
                Path::new(&from).file_name().and_then(|name| name.to_str()) == Some(from.as_str());
            if planned == root || !planned.starts_with(&root) || !plain {
                continue;
            }
            // This file's own planned name is not reserved against itself.
            let others: Vec<PathBuf> = reserved
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, path)| path.clone())
                .collect();
            let sha256 = placing[i].sha256.clone();
            let moved = {
                // A new name goes into the plan before the move: after a stop past the rename,
                // the file at that name is this download by the identity in the plan, and the
                // next start lists it.
                let mut renamed = |free: &Path| {
                    let Ok(rel) = free.strip_prefix(&root) else {
                        return Ok(());
                    };
                    let to =
                        std::mem::replace(&mut placing[i].to, rel.to_string_lossy().into_owned());
                    if save(placing) {
                        return Ok(());
                    }
                    placing[i].to = to;
                    Err(std::io::Error::other(
                        "The job list could not be saved, so no file was moved. The download is kept.",
                    ))
                };
                self.place_saved(
                    &work_dir.join(&from),
                    &planned,
                    sha256.as_deref(),
                    &others,
                    Path::new(&part_dir.dir),
                    &mut renamed,
                )
            };
            let p = &mut placing[i];
            let placed = moved.and_then(|dst| {
                let dst = match dst {
                    Some(dst) => {
                        reserved[i] = dst.clone();
                        if let Ok(rel) = dst.strip_prefix(&root) {
                            p.to = rel.to_string_lossy().into_owned();
                        }
                        // A copy across file systems is a new file: a list write that fails
                        // below keeps the proof of which file at `to` is this download.
                        p.identity = file_identity(&dst);
                        dst
                    }
                    // The download moved before the stop, and the list write after it may not
                    // have landed ([`held_by_plan`]). A lookup that fails (an album folder that
                    // denies access) keeps the plan for the next start.
                    None => {
                        if !held_by_plan(p, &planned)? {
                            return Ok(());
                        }
                        planned
                    }
                };
                if let Some(text) = &p.sidecar {
                    write_sidecar(&dst, text)?;
                }
                let name = dst.file_name().unwrap_or_default().to_string_lossy();
                list_placed(
                    dst.parent().unwrap_or(&root),
                    name.into_owned(),
                    Path::new(&part_dir.dir),
                )
            });
            if let Err(error) = placed {
                let message = failure.get_or_insert_with(|| error.to_string());
                eprintln!("soulseek placement finish failed: {message}");
                // Listing a later entry must not clear this move's recovery note, nor one that
                // cannot be looked up.
                if !matches!(
                    Path::new(&part_dir.dir).join(PART_INTO).try_exists(),
                    Ok(false)
                ) {
                    break;
                }
            }
        }
        failure
    }
}

/// `hasEntries`: whether `path` is a folder that can be read and holds an entry. A missing,
/// unreadable or empty folder answers false.
fn has_entries(path: &Path) -> bool {
    std::fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_some())
}

/// The import folder that a plan was made in, when the plan records it.
fn plan_root(placing: &[Placing]) -> Option<&str> {
    placing.first().and_then(|p| p.root.as_deref())
}

/// A request the provider refuses or could not finish. `status` is the HTTP status the app's error
/// carries, when it carries one; `reason` tags a peer failure so `info` can flag the listen port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoulseekError {
    pub message: String,
    pub status: Option<u16>,
    pub reason: Option<&'static str>,
}

impl SoulseekError {
    fn status(status: u16, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: Some(status),
            reason: None,
        }
    }

    fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            reason: None,
        }
    }
}

impl std::fmt::Display for SoulseekError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SoulseekError {}

/// `createSoulseekPlugin`'s options.
pub struct Options {
    pub storage: String,
    /// The folder mirrors land in: the relay passes the root `watch-dir` sweeps; `None` is
    /// `<storage>/staging`.
    pub staging_root: Option<String>,
    /// That folder by kind only, for `/v1/plugins`, which is public and never names a path.
    pub staging_label: String,
    pub user: String,
    pub pass: String,
    pub server: String,
    pub search_timeout_ms: u64,
    /// 0 lets the system pick a port each start, which cannot be published.
    pub listen_port: u16,
    /// Advertise and serve the album folders to peers; the client caps the index at
    /// `share_max_files`.
    pub share: bool,
    pub share_max_files: u32,
    pub browse_timeout_ms: u64,
    pub no_answer_ms: u64,
    pub no_connect_ms: u64,
    /// Persist jobs to `<storage>/soulseek-jobs.json`, retain `.part` and completed tracks across
    /// failures and restarts, and retry transient network/peer errors with backoff.
    pub durable: bool,
    pub onchange: Option<Arc<dyn Fn() + Send + Sync>>,
    /// What makes clients; `None` is a relay with no Soulseek client, which reports `unavailable`.
    pub backend: Option<Arc<dyn Backend>>,
    pub random: Arc<dyn RandomSource>,
    pub now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Moves one downloaded file into its album folder ([`move_into_place`]).
    pub move_file: MoveFile,
}

impl Options {
    /// The app's defaults for a relay that keeps its files in `storage`.
    pub fn new(
        storage: impl Into<String>,
        backend: Option<Arc<dyn Backend>>,
        random: Arc<dyn RandomSource>,
        now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        Self {
            storage: storage.into(),
            staging_root: None,
            staging_label: "storage".to_owned(),
            user: String::new(),
            pass: String::new(),
            server: DEFAULT_SERVER.to_owned(),
            search_timeout_ms: 5000,
            listen_port: DEFAULT_LISTEN_PORT,
            share: false,
            share_max_files: DEFAULT_SHARE_MAX_FILES,
            browse_timeout_ms: BROWSE_TIMEOUT_MS,
            no_answer_ms: NO_ANSWER_MS,
            no_connect_ms: NO_CONNECT_MS,
            durable: false,
            onchange: None,
            backend,
            random,
            now_ms,
            move_file: default_move_file(),
        }
    }
}

struct Creds {
    user: String,
    pass: String,
    server: String,
}

impl Creds {
    fn configured(&self) -> bool {
        !self.user.is_empty() && !self.pass.is_empty()
    }

    /// What must never show in an error or a job: the password, then the user.
    fn secrets(&self) -> Vec<String> {
        [&self.pass, &self.user]
            .into_iter()
            .filter(|secret| !secret.is_empty())
            .cloned()
            .collect()
    }
}

/// Whether a client can be made: not asked yet, yes, or no.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Availability {
    Unknown,
    Available,
    Unavailable,
}

type LoginFuture =
    Shared<Pin<Box<dyn Future<Output = Result<Arc<dyn Client>, SoulseekError>> + Send>>>;
type BrowseFuture =
    Shared<Pin<Box<dyn Future<Output = Result<Arc<Browsed>, SoulseekError>> + Send>>>;

/// One peer's share list and when it was asked for.
struct Browsed {
    list: ShareList,
    at: u64,
}

struct KnownFile {
    filename: String,
    size: u64,
}

struct State {
    creds: Creds,
    availability: Availability,
    client: Option<Arc<dyn Client>>,
    client_key: String,
    login: Option<LoginFuture>,
    closed: bool,
    /// Jobs in the order they were made, for `/v1/jobs`.
    jobs: Vec<Arc<Job>>,
    /// Share lists by username, oldest first: the user, when the browse started, the browse's
    /// number (`browse_seq`) and its answer.
    browse_cache: Vec<(String, u64, u64, BrowseFuture)>,
    /// The number the next browse takes, so a failed browse removes only its own entry.
    browse_seq: u64,
    // Files this relay has seen a peer share (search hits, browse replies), so a mirror request
    // that names a file by its bare name, or without a size, still asks for the peer's real path
    // and can show a percentage from the start.
    seen_files: HashMap<String, Arc<KnownFile>>,
    // Evidence about the listen port this session: failures that mean "a peer could not reach us",
    // and transfers that moved bytes. The relay cannot probe its own public port, so the UI warns
    // from these.
    inbound_failures: u64,
    last_inbound_failure: Option<u64>,
    transfers_ok: u64,
}

struct Job {
    id: String,
    request: Request,
    items: Mutex<Vec<Item>>,
    work_dir: PathBuf,
    record: Mutex<JobRecord>,
}

/// One mirror, as `/v1/jobs` shows it.
struct JobRecord {
    release: Option<String>,
    title: String,
    /// `queued` (waiting on the peer), `transferring`, `announcing`, `done`, `failed` or `cancelled`.
    status: &'static str,
    created: u64,
    peer: String,
    file: String,
    file_index: usize,
    file_count: usize,
    /// The client's transfer phase.
    phase: &'static str,
    queue_place: Option<u32>,
    speed: u64,
    listen_port: u16,
    bytes: u64,
    total: Option<u64>,
    error: Option<String>,
    note: Option<String>,
    /// The size and the sha256 of each file the mirror added, once it is done.
    done: Option<(u64, Vec<Value>)>,
    cancelled: bool,
    progress_at: u64,
    /// Completed file names saved inside `work_dir` (for skipping finished tracks on resume).
    completed_files: Vec<String>,
    /// True while an async runner task owns this job (prevents duplicate runners on wake/retry).
    active_runner: bool,
    /// True when the last failure was transient (network/stall/disconnect) vs hard refusal.
    transient_failure: bool,
    /// Number of automatic wake-triggered resumes already attempted after a transient failure.
    auto_resumes: u32,
    /// Whether durable retry is enabled for this job.
    durable: bool,
    /// The files are in the import folder: the next import adds them, and Retry or a wake must not
    /// download and place them a second time.
    saved: bool,
    /// The placement plan, saved before the first file moves, until every file is in place.
    placing: Option<Vec<Placing>>,
    /// The temp folder of the placement that runs.
    part_dir: Option<PartDir>,
    /// True while a dismissal or a retry of this job's moves runs: another one leaves the job to it.
    dismissing: bool,
}

impl Job {
    /// The job without what only the provider needs. `idleMs`: how long a waiting or transferring
    /// job has gone without a phase change or a new byte, so a client can tell a slow peer from a
    /// stuck one without comparing clocks.
    fn view(&self, now: u64) -> Map<String, Value> {
        let record = self.record.lock().expect("soulseek job");
        let mut out = Map::new();
        out.insert("jobId".into(), json!(self.id));
        out.insert("id".into(), json!(record.release));
        out.insert("title".into(), json!(record.title));
        out.insert("plugin".into(), json!("soulseek"));
        out.insert("channel".into(), json!(true));
        out.insert("private".into(), json!(false));
        out.insert("status".into(), json!(record.status));
        out.insert("created".into(), json!(record.created));
        out.insert("peer".into(), json!(record.peer));
        out.insert("file".into(), json!(record.file));
        out.insert("fileIndex".into(), json!(record.file_index));
        out.insert("fileCount".into(), json!(record.file_count));
        out.insert("phase".into(), json!(record.phase));
        out.insert("queuePlace".into(), json!(record.queue_place));
        out.insert("speed".into(), json!(record.speed));
        out.insert("listenPort".into(), json!(record.listen_port));
        out.insert("bytes".into(), json!(record.bytes));
        out.insert("total".into(), json!(record.total));
        out.insert("error".into(), json!(record.error));
        if let Some(note) = &record.note {
            out.insert("note".into(), json!(note));
        }
        if record.saved {
            out.insert("saved".into(), json!(true));
        }
        if let Some((size, sha256s)) = &record.done {
            out.insert("size".into(), json!(size));
            out.insert("sha256s".into(), json!(sha256s));
        }
        if record.durable
            && record.status == "failed"
            && (!record.saved || record.placing.is_some())
        {
            out.insert("retryable".into(), json!(true));
        }
        let waiting = record.status == "queued" || record.status == "transferring";
        let idle = waiting.then(|| now.saturating_sub(record.progress_at));
        out.insert("idleMs".into(), json!(idle));
        out
    }

    fn status(&self) -> &'static str {
        self.record.lock().expect("soulseek job").status
    }

    fn cancelled(&self) -> bool {
        self.record.lock().expect("soulseek job").cancelled
    }
}

/// One file of a mirror request.
#[derive(Clone, Serialize, Deserialize)]
struct Item {
    /// The peer's path.
    filename: String,
    /// The name it is saved under.
    base: String,
    /// Its size, 0 until someone states it.
    #[serde(default)]
    size: u64,
}

/// What a mirror was asked for, read from its payload. Saved under the app's names
/// (`{ username, callerId, callerRelease, rawTitle, callerTrack }`); a job list that an earlier
/// port wrote under its own names (`caller_id`, `release`, `title`, `track`) still loads.
#[derive(Clone, Serialize, Deserialize)]
struct Request {
    username: String,
    /// The caller's id, lowercased, or empty.
    #[serde(rename = "callerId", alias = "caller_id", default)]
    caller_id: String,
    /// The album release the caller named.
    #[serde(rename = "callerRelease", alias = "release", default)]
    release: Option<String>,
    #[serde(rename = "rawTitle", alias = "title", default)]
    title: String,
    /// The track number in the caller's id (`mb:<release>:s01e05`).
    #[serde(rename = "callerTrack", alias = "track", default)]
    track: Option<u32>,
    /// Optional artist hint supplied by the caller when peer tags/folders omit it. The app's
    /// request has no such field: it is saved only when the caller gave one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    artist: String,
    /// Optional album hint supplied by the caller when peer tags/folders omit it; saved likewise.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    album: String,
}

/// On-disk snapshot of durable Soulseek jobs (`<storage>/soulseek-jobs.json`).
#[derive(Serialize, Deserialize)]
struct PersistedJobs {
    version: u8,
    jobs: Vec<PersistedJob>,
}

/// One saved job, written key for key as the app's `saveJobs` writes it, so either engine loads
/// the other's list. The snake_case names of an earlier port still load.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedJob {
    id: String,
    request: Request,
    items: Vec<Item>,
    #[serde(alias = "completed_files", default)]
    completed_files: Vec<String>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    created: u64,
    #[serde(default)]
    updated: u64,
    #[serde(default)]
    bytes: u64,
    #[serde(default)]
    total: Option<u64>,
    #[serde(default)]
    file: String,
    #[serde(alias = "file_index", default)]
    file_index: usize,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    saved: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    placing: Option<Vec<Placing>>,
    #[serde(alias = "part_dir", default, skip_serializing_if = "Option::is_none")]
    part_dir: Option<PartDir>,
    #[serde(alias = "transient_failure", default)]
    transient_failure: bool,
    #[serde(alias = "auto_resumes", default)]
    auto_resumes: u32,
}

/// What a download run keeps between progress reports.
struct Run {
    /// The bytes of the files already saved.
    completed: u64,
    last_notify: u64,
    rate_at: u64,
    rate_bytes: u64,
    /// The file the reports are about.
    index: usize,
}

struct Inner {
    storage: String,
    staging_root: String,
    staging_label: String,
    search_timeout_ms: u64,
    listen_port: u16,
    share: bool,
    share_max_files: u32,
    browse_timeout_ms: u64,
    no_answer_ms: u64,
    no_connect_ms: u64,
    durable: bool,
    onchange: Option<Arc<dyn Fn() + Send + Sync>>,
    backend: Option<Arc<dyn Backend>>,
    random: Arc<dyn RandomSource>,
    now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
    move_file: MoveFile,
    wake: Arc<Notify>,
    place_and_scan: Mutex<Option<PlaceAndScan>>,
    state: Mutex<State>,
    /// Held from a save's snapshot of the job list to its write, so the saves write in the
    /// order of their snapshots: an older snapshot never replaces a newer plan on disk.
    saving: Mutex<()>,
}

/// The provider (`createSoulseekPlugin`'s result).
#[derive(Clone)]
pub struct Provider(Arc<Inner>);

pub const NAME: &str = "soulseek";
pub const DESCRIPTION: &str =
    "Finds and mirrors lossless albums from Soulseek peers into the one-level album staging folder";

impl Provider {
    pub fn new(options: Options) -> Self {
        let server = js_trim(&options.server);
        let creds = Creds {
            user: js_trim(&options.user).to_owned(),
            pass: options.pass,
            server: if server.is_empty() {
                DEFAULT_SERVER
            } else {
                server
            }
            .to_owned(),
        };
        let configured = creds.configured();
        let durable = options.durable;
        let staging_root = options
            .staging_root
            .unwrap_or_else(|| join(&options.storage, "staging"));
        let restored = if durable {
            load_persisted_jobs(&options.storage, (options.now_ms)())
        } else {
            Vec::new()
        };
        let provider = Self(Arc::new(Inner {
            staging_root,
            storage: options.storage,
            staging_label: options.staging_label,
            search_timeout_ms: options.search_timeout_ms,
            listen_port: options.listen_port,
            share: options.share,
            share_max_files: options.share_max_files,
            browse_timeout_ms: options.browse_timeout_ms,
            no_answer_ms: options.no_answer_ms,
            no_connect_ms: options.no_connect_ms,
            durable,
            onchange: options.onchange,
            backend: options.backend,
            random: options.random,
            now_ms: options.now_ms,
            move_file: options.move_file,
            wake: Arc::new(Notify::new()),
            place_and_scan: Mutex::new(None),
            saving: Mutex::new(()),
            state: Mutex::new(State {
                creds,
                availability: Availability::Unknown,
                client: None,
                client_key: String::new(),
                login: None,
                closed: false,
                jobs: restored,
                browse_cache: Vec::new(),
                browse_seq: 0,
                seen_files: HashMap::new(),
                inbound_failures: 0,
                last_inbound_failure: None,
                transfers_ok: 0,
            }),
        }));
        if durable {
            // A plan is finished once every job is loaded: its temp folder goes on the saved job
            // list first.
            let restored = provider.state().jobs.clone();
            for job in restored {
                // The temp folder that a stopped placement left goes before the placement is tried
                // again. Its record stays while the folder does not go (the drive is offline or
                // read-only): it is the only way to find the copy that a stopped move left there.
                provider.remove_job_part_dir(&job);
                if let Some(failure) = provider.finish_job_placing(&job) {
                    job.record.lock().expect("soulseek job").error = Some(placing_error(&failure));
                }
            }
        }
        if durable && !provider.state().jobs.is_empty() {
            provider.save_jobs();
        }
        // Whether a client can be made is asked only once credentials are set, so `/v1/plugins`
        // stays inert without them and reports `unavailable` with them on a relay that has none.
        if configured {
            provider.probe();
            provider.changed();
        }
        provider
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.state.lock().expect("soulseek state")
    }

    /// `removeStalePartDir` for `job`, outside its lock: a plan that forgot the file at a stopped
    /// move's name is saved on the job list before the note goes. Drops the record of a temp
    /// folder that went. The caller keeps other placements of `job` out (`dismissing`, or a start).
    fn remove_job_part_dir(&self, job: &Job) {
        let (record, mut placing) = {
            let record = job.record.lock().expect("soulseek job");
            (record.part_dir.clone(), record.placing.clone())
        };
        let save = |plan: &[Placing]| {
            job.record.lock().expect("soulseek job").placing = Some(plan.to_vec());
            self.save_jobs()
        };
        let removed = self.placer().remove_stale_part_dir(
            record.as_ref(),
            placing.as_deref_mut(),
            &job.work_dir,
            &save,
        );
        let mut record = job.record.lock().expect("soulseek job");
        record.placing = placing;
        if removed {
            record.part_dir = None;
        }
    }

    fn placer(&self) -> Placer<'_> {
        self.placer_at(Path::new(&self.0.staging_root))
    }

    fn placer_at<'a>(&'a self, root: &'a Path) -> Placer<'a> {
        Placer {
            root,
            move_file: &self.0.move_file,
            storage: &self.0.storage,
        }
    }

    /// `recordPartDir`: saves the record of a new temp folder of a placement of `job` on the job
    /// list, with `plan` (the plan to save with it, which marks the job saved), then makes
    /// the folder, in the import folder `root`. A stop at any point leaves no temp folder without
    /// its record, and a stop in the middle of a copy leaves a part copy that a restart can find
    /// and remove. An error when the list cannot be saved or the folder cannot be made; then
    /// nothing of the placement is left, and the job is as it was.
    fn record_part_dir(
        &self,
        job: &Job,
        root: &Path,
        plan: Option<Vec<Placing>>,
    ) -> Result<PartDir, String> {
        let placer = self.placer_at(root);
        let part_dir = placer.new_part_dir().map_err(|error| error.to_string())?;
        let first = plan.is_some();
        let (part_before, placing_before, saved_before) = {
            let mut record = job.record.lock().expect("soulseek job");
            let part = record.part_dir.replace(part_dir.clone());
            match plan {
                Some(plan) => (
                    part,
                    record.placing.replace(plan),
                    std::mem::replace(&mut record.saved, true),
                ),
                None => (part, None, record.saved),
            }
        };
        let restore = || {
            let mut record = job.record.lock().expect("soulseek job");
            record.part_dir = part_before;
            if first {
                record.placing = placing_before;
                record.saved = saved_before;
            }
        };
        if !self.save_jobs() {
            restore();
            return Err(
                "The job list could not be saved, so no file was moved. The download is kept."
                    .to_owned(),
            );
        }
        match placer.make_part_dir(&part_dir) {
            Ok(()) => Ok(part_dir),
            Err((error, gone)) => {
                // The record goes with the folder. If this save fails, the record of a folder
                // that is not there goes at the next start that finds the import folder.
                if gone {
                    restore();
                    self.save_jobs();
                }
                Err(error.to_string())
            }
        }
    }

    /// `finishPlacing`: a placement of `job` that the process did not finish (`placing` was saved
    /// before the first file moved). Moves what is still in the download folder, so the next
    /// import finds every file and nothing is downloaded again. `None` once every file is in place
    /// (the plan goes) or the job has no plan, else the first error: then the plan and the
    /// download folder stay, because the download folder can hold the only full copy of a track.
    fn finish_job_placing(&self, job: &Job) -> Option<String> {
        let (mut placing, earlier) = {
            let record = job.record.lock().expect("soulseek job");
            (record.placing.clone()?, record.part_dir.clone())
        };
        // A temp folder of an earlier placement that did not go keeps the only record of its
        // copy: a new one would take the job's record.
        if let Some(earlier) = earlier {
            return Some(format!(
                "the temp folder {} of an earlier placement could not be removed",
                earlier.dir
            ));
        }
        let root = match self.placer().plan_import_root(&placing) {
            Ok(root) => root,
            Err(error) => return Some(error),
        };
        // A plan from before plans named their import folder takes the one it places into, in the
        // same save as the record of the temp folder: a later start that falls back to another
        // folder (the drive is offline) still looks for the temp folder, and places, there.
        // A plan entry without an identity or a SHA-256 (an earlier version wrote none) takes its
        // download's in the same save: a rename keeps both, so a stop after the move and before
        // the next save still finds which file at `to` is this download, and lists it as mirrored.
        let named = plan_root(&placing).is_some();
        let saved_root = root.to_string_lossy().into_owned();
        for p in &mut placing {
            if !named {
                p.root = Some(saved_root.clone());
            }
            let plain = Path::new(&p.from)
                .file_name()
                .and_then(|name| name.to_str())
                == Some(p.from.as_str());
            if !plain {
                continue;
            }
            let src = job.work_dir.join(&p.from);
            if p.identity.is_none() {
                p.identity = file_identity(&src);
            }
            if p.sha256.is_none() {
                match found(copy_digest(&src)) {
                    Ok(digest) => p.sha256 = digest,
                    Err(error) => return Some(error.to_string()),
                }
            }
        }
        let part_dir = match self.record_part_dir(job, &root, Some(placing.clone())) {
            Ok(part_dir) => part_dir,
            Err(error) => return Some(error),
        };
        let placer = self.placer_at(&root);
        let save = |plan: &[Placing]| {
            job.record.lock().expect("soulseek job").placing = Some(plan.to_vec());
            self.save_jobs()
        };
        let failure = placer.place_plan(&job.work_dir, &mut placing, &part_dir, &save);
        // A temp folder that does not go keeps its record, so a restart removes the copy that a
        // stopped move left.
        let removed = placer.remove_part_dir(Some(&part_dir));
        {
            let mut record = job.record.lock().expect("soulseek job");
            if removed {
                record.part_dir = None;
            }
            if failure.is_some() {
                record.placing = Some(placing);
                return failure;
            }
            record.placing = None;
        }
        let _ = std::fs::remove_dir_all(&job.work_dir);
        None
    }

    fn now(&self) -> u64 {
        (self.0.now_ms)()
    }

    fn changed(&self) {
        if let Some(onchange) = &self.0.onchange {
            onchange();
        }
    }

    /// Finds out whether a client can be made, once (`ensureAddon`).
    fn probe(&self) -> bool {
        let mut state = self.state();
        if state.availability == Availability::Unknown {
            state.availability = if self.0.backend.is_some() {
                Availability::Available
            } else {
                Availability::Unavailable
            };
        }
        state.availability == Availability::Available
    }

    fn close_client(state: &mut State) {
        state.login = None;
        state.client_key.clear();
        // A peer's cached browse came over the closed session: the next browse asks again.
        state.browse_cache.clear();
        if let Some(client) = state.client.take() {
            client.close();
        }
    }

    /// The signed-in client, signing in first when it is not (`ensureLoggedIn`). Callers that
    /// arrive while a sign-in runs wait for that one.
    async fn logged_in(&self) -> Result<Arc<dyn Client>, SoulseekError> {
        let login = {
            let mut state = self.state();
            if state.closed {
                return Err(SoulseekError::status(503, "Soulseek plugin is closed"));
            }
            if !state.creds.configured() {
                return Err(SoulseekError::status(
                    400,
                    "Soulseek credentials are not configured",
                ));
            }
            drop(state);
            let backend = self.0.backend.as_ref().filter(|_| self.probe());
            let Some(backend) = backend else {
                return Err(SoulseekError::status(
                    503,
                    "Soulseek addon is unavailable on this platform",
                ));
            };
            state = self.state();
            let (host, port) = parse_server(&state.creds.server);
            let want = format!("{host}:{port}\n{}\n{}", state.creds.user, state.creds.pass);
            if state.client.is_some() && state.client_key != want {
                Self::close_client(&mut state);
            }
            let client = match &state.client {
                Some(client) => client.clone(),
                None => {
                    let client: Arc<dyn Client> =
                        Arc::new(Closable::new(backend.client(ClientSetup {
                            listen_port: self.0.listen_port,
                            share: self.0.share,
                            share_max_files: self.0.share_max_files,
                        })));
                    state.client = Some(client.clone());
                    state.client_key = want;
                    client
                }
            };
            let now = client.state();
            if now.connected && now.logged_in {
                return Ok(client);
            }
            match &state.login {
                Some(login) => login.clone(),
                None => {
                    let this = self.clone();
                    let (user, pass) = (state.creds.user.clone(), state.creds.pass.clone());
                    let login: LoginFuture = async move {
                        let failure = match client.login(&host, port, &user, &pass).await {
                            Ok(true) => None,
                            Ok(false) => Some("Soulseek login rejected".to_owned()),
                            Err(message) => match session_closed(&message) {
                                Some(error) => return Err(error),
                                None if message.is_empty() => {
                                    Some("Soulseek login failed".to_owned())
                                }
                                None => Some(message),
                            },
                        };
                        let mut state = this.state();
                        // A sign-in outlived by its client (closed on a settings change) must not
                        // close the next client or drop its sign-in.
                        let current = state
                            .client
                            .as_ref()
                            .is_some_and(|now| Arc::ptr_eq(now, &client));
                        match failure {
                            None => {
                                if current {
                                    state.login = None;
                                }
                                Ok(client)
                            }
                            Some(message) => {
                                if current {
                                    Self::close_client(&mut state);
                                }
                                Err(SoulseekError::status(
                                    502,
                                    scrub(&message, &state.creds.secrets()),
                                ))
                            }
                        }
                    }
                    .boxed()
                    .shared();
                    state.login = Some(login.clone());
                    login
                }
            }
        };
        login.await
    }

    /// Refuses a call on a provider with no credentials, after asking whether a client can be
    /// made, so the next `info` says so.
    fn require_configured(&self) -> Result<(), SoulseekError> {
        if self.state().creds.configured() {
            return Ok(());
        }
        self.probe();
        Err(SoulseekError::status(400, "Soulseek is not configured"))
    }

    /// `search({ query, limit, timeoutMs })`: `{ candidates, cap, truncated }`.
    pub async fn search(&self, payload: &Value) -> Result<Value, SoulseekError> {
        self.require_configured()?;
        let query = js_string_or_empty(payload.get("query"));
        let query = js_trim(&query);
        if query.is_empty() {
            return Err(SoulseekError::status(400, "query is required"));
        }
        let client = self.logged_in().await?;
        let limit = js_num(payload.get("limit"));
        let cap = if limit.is_finite() && limit > 0.0 {
            (limit.trunc() as usize).min(SOULSEEK_SEARCH_CAP)
        } else {
            SOULSEEK_SEARCH_CAP
        };
        let timeout = js_num(payload.get("timeoutMs"));
        let wait_ms = if timeout.is_finite() && timeout >= 50.0 {
            (timeout.trunc() as u64).min(30_000)
        } else {
            self.0.search_timeout_ms
        };
        let hits = client.search(query, wait_ms).await.map_err(|message| {
            if let Some(error) = session_closed(&message) {
                return error;
            }
            let message = if message.is_empty() {
                "Soulseek search failed"
            } else {
                &message
            };
            SoulseekError::status(502, scrub(message, &self.state().creds.secrets()))
        })?;
        let found = hits.len();
        let candidates = rank(hits, cap);
        self.remember(&candidates);
        Ok(json!({
            "candidates": candidates,
            "cap": SOULSEEK_SEARCH_CAP,
            "truncated": found > candidates.len(),
        }))
    }

    /// The port peers are told to connect back to: the bound port once a client exists, else the
    /// configured one.
    fn advertised_port(&self) -> u16 {
        match &self.state().client {
            Some(client) => client.state().listen_port,
            None => self.0.listen_port,
        }
    }

    fn remember(&self, rows: &[Candidate]) {
        let mut state = self.state();
        if state.seen_files.len() > 50_000 {
            state.seen_files.clear();
        }
        for row in rows {
            let file = Arc::new(KnownFile {
                filename: row.filename.clone(),
                size: row.size,
            });
            state
                .seen_files
                .insert(format!("{}\n{}", row.username, row.filename), file.clone());
            let leaf = basename(&row.filename.replace('\\', "/")).to_lowercase();
            state
                .seen_files
                .insert(format!("{}\n{leaf}", row.username), file);
        }
    }

    /// The file `user` shares under `filename`: its full path, or its bare name in any case.
    fn known_file(&self, user: &str, filename: &str) -> Option<Arc<KnownFile>> {
        let state = self.state();
        if let Some(file) = state.seen_files.get(&format!("{user}\n{filename}")) {
            return Some(file.clone());
        }
        if filename.contains(['\\', '/']) {
            return None;
        }
        state
            .seen_files
            .get(&format!("{user}\n{}", filename.to_lowercase()))
            .cloned()
    }

    fn note_peer_failure(&self, error: &SoulseekError) {
        if !matches!(error.reason, Some("no-inbound" | "no-answer")) {
            return;
        }
        let now = self.now();
        let mut state = self.state();
        state.inbound_failures += 1;
        state.last_inbound_failure = Some(now);
    }

    /// `browse({ username, refresh })`: a peer's shared media as `{ username, files, tracks, size,
    /// at, cached }`, kept per username for five minutes. A second call while the first is on its
    /// way shares its answer.
    pub async fn browse(&self, payload: &Value) -> Result<Value, SoulseekError> {
        self.require_configured()?;
        let user = js_string_or_empty(payload.get("username"));
        let user = js_trim(&user);
        if user.is_empty() {
            return Err(SoulseekError::status(400, "username is required"));
        }
        let refresh = payload.get("refresh").is_some_and(js_truthy);
        let (browsed, cached) = self.browsed(user, refresh).await?;
        let mut out = match serde_json::to_value(&browsed.list) {
            Ok(Value::Object(out)) => out,
            _ => Map::new(),
        };
        out.insert("at".into(), json!(browsed.at));
        out.insert("cached".into(), json!(cached));
        Ok(Value::Object(out))
    }

    async fn browsed(
        &self,
        user: &str,
        refresh: bool,
    ) -> Result<(Arc<Browsed>, bool), SoulseekError> {
        let hit = {
            let state = self.state();
            let now = self.now();
            state
                .browse_cache
                .iter()
                .find(|(name, at, _, _)| {
                    name == user && !refresh && now.saturating_sub(*at) < BROWSE_TTL_MS
                })
                .map(|(_, _, _, answer)| answer.clone())
        };
        if let Some(answer) = hit {
            return Ok((answer.await?, true));
        }
        let client = self.logged_in().await?;
        let at = self.now();
        let seq = {
            let mut state = self.state();
            state.browse_seq += 1;
            state.browse_seq
        };
        let this = self.clone();
        let name = user.to_owned();
        let answer: BrowseFuture = async move {
            match client.browse(&name, this.0.browse_timeout_ms).await {
                Ok(records) => {
                    let list = share_list(records, &name);
                    this.remember(&list.files);
                    Ok(Arc::new(Browsed { list, at }))
                }
                Err(message) => {
                    // Only this browse's entry: a retry on a new client may already be cached.
                    this.state()
                        .browse_cache
                        .retain(|(_, _, other, _)| *other != seq);
                    if let Some(error) = session_closed(&message) {
                        return Err(error);
                    }
                    let port = this.advertised_port();
                    let secrets = this.state().creds.secrets();
                    let error = peer_error(&message, &name, port, &secrets);
                    this.note_peer_failure(&error);
                    this.changed();
                    Err(error)
                }
            }
        }
        .boxed()
        .shared();
        {
            let mut state = self.state();
            state.browse_cache.retain(|(name, _, _, _)| name != user);
            state
                .browse_cache
                .push((user.to_owned(), at, seq, answer.clone()));
            let over = state.browse_cache.len().saturating_sub(BROWSE_CACHE_MAX);
            state.browse_cache.drain(..over);
        }
        Ok((answer.await?, false))
    }

    fn trim_jobs(state: &mut State, durable: bool) {
        if state.jobs.len() <= 48 {
            return;
        }
        let mut left = state.jobs.len();
        state.jobs.retain(|job| {
            // A job with a pending `placing` holds the only full copy of its tracks in its
            // download folder.
            let (status, placing) = {
                let record = job.record.lock().expect("soulseek job");
                (record.status, record.placing.is_some())
            };
            let over = !placing && left > 32 && matches!(status, "done" | "failed" | "cancelled");
            if over {
                left -= 1;
                if durable {
                    let _ = std::fs::remove_dir_all(&job.work_dir);
                }
            }
            !over
        });
    }

    /// `mirror({ username, files, id, releaseId, title, wait })`: downloads the files into a work
    /// folder, then has the host place them in one album folder of the staging root and import it
    /// (`place_and_scan`; without one, a bare provider only places them). With `wait` the answer is
    /// the finished mirror; without, `{ queued, job }` at once while the download goes on.
    pub async fn mirror(
        &self,
        payload: &Value,
        place_and_scan: Option<PlaceAndScan>,
    ) -> Result<Value, SoulseekError> {
        self.require_configured()?;
        let username = js_string_or_empty(payload.get("username"));
        let username = js_trim(&username).to_owned();
        if username.is_empty() {
            return Err(SoulseekError::status(400, "username is required"));
        }
        let mut items = Vec::new();
        for entry in payload
            .get("files")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let named = match entry {
                Value::String(name) => name.clone(),
                other => js_string_or_empty(other.get("filename")),
            };
            let named = js_trim(&named);
            if named.is_empty() {
                continue;
            }
            let known = self.known_file(&username, named);
            let filename = known
                .as_ref()
                .map_or(named, |known| known.filename.as_str());
            let base = basename(&filename.replace('\\', "/")).to_owned();
            if base.is_empty() || !is_media_file(&base) {
                continue;
            }
            let stated = js_num(entry.get("size"));
            let size = if stated.is_finite() && stated > 0.0 {
                stated.trunc() as u64
            } else {
                known.as_ref().map_or(0, |known| known.size)
            };
            items.push(Item {
                filename: filename.to_owned(),
                base: safe_segment(&base, "track.flac"),
                size,
            });
        }
        if items.is_empty() {
            return Err(SoulseekError::status(
                400,
                "files must list at least one audio file",
            ));
        }

        let client = self.logged_in().await?;
        let caller_id = payload
            .get("id")
            .and_then(Value::as_str)
            .map(|id| js_trim(id).to_lowercase())
            .unwrap_or_default();
        let request = Request {
            release: parse_release(&caller_id).or_else(|| {
                payload
                    .get("releaseId")
                    .and_then(Value::as_str)
                    .and_then(parse_release)
            }),
            title: payload
                .get("title")
                .and_then(Value::as_str)
                .map(|title| truncate_utf16(js_trim(title), MAX_TITLE))
                .unwrap_or_default(),
            artist: payload
                .get("artist")
                .and_then(Value::as_str)
                .map(|artist| truncate_utf16(js_trim(artist), MAX_TITLE))
                .unwrap_or_default(),
            album: payload
                .get("album")
                .and_then(Value::as_str)
                .map(|album| truncate_utf16(js_trim(album), MAX_TITLE))
                .unwrap_or_default(),
            // A caller that names the track (`mb:<release>:s01e05`) gives its number to a lone file
            // with none of its own.
            track: track_of(&caller_id),
            caller_id,
            username,
        };

        let now = self.now();
        let listen_port = self.advertised_port();
        let job_id = self.0.random.uuid_v4();
        let work_dir = if self.0.durable {
            Path::new(&self.0.storage).join(format!(".slsk-job-{job_id}"))
        } else {
            Path::new(&self.0.storage).join(format!(".slsk-tmp-{job_id}"))
        };
        if let Some(host) = &place_and_scan {
            *self.0.place_and_scan.lock().expect("soulseek host") = Some(host.clone());
        }
        let job = Arc::new(Job {
            id: job_id,
            request: request.clone(),
            items: Mutex::new(items.clone()),
            work_dir: work_dir.clone(),
            record: Mutex::new(JobRecord {
                release: if is_id(&request.caller_id) {
                    Some(request.caller_id.clone())
                } else {
                    request.release.clone()
                },
                title: if !request.title.is_empty() {
                    request.title.clone()
                } else {
                    peer_folder_hint(&items[0].filename)
                        .map(|hint| hint.album)
                        .filter(|album| !album.is_empty())
                        .unwrap_or_else(|| "Album download".to_owned())
                },
                status: "queued",
                created: now,
                peer: request.username.clone(),
                file: basename(&items[0].filename.replace('\\', "/")).to_owned(),
                file_index: 1,
                file_count: items.len(),
                phase: Phase::Queued.as_str(),
                queue_place: None,
                speed: 0,
                listen_port,
                bytes: 0,
                total: album_total(&items),
                error: None,
                note: None,
                done: None,
                cancelled: false,
                progress_at: now,
                completed_files: Vec::new(),
                active_runner: true,
                transient_failure: false,
                auto_resumes: 0,
                durable: self.0.durable,
                saved: false,
                placing: None,
                part_dir: None,
                dismissing: false,
            }),
        });
        {
            let mut state = self.state();
            Self::trim_jobs(&mut state, self.0.durable);
            state.jobs.push(job.clone());
        }
        self.save_jobs();
        self.changed();

        make_private_dir(&work_dir).map_err(|error| SoulseekError::plain(error.to_string()))?;

        let wait = payload.get("wait") == Some(&Value::Bool(true));
        let run = self
            .clone()
            .run_download(Some(client), job.clone(), place_and_scan);
        if wait {
            return run.await;
        }
        tokio::spawn(run);
        Ok(json!({ "queued": true, "job": job.view(self.now()) }))
    }

    /// Downloads every file of a mirror, places them and has them imported; the job follows it.
    async fn run_download(
        self,
        initial_client: Option<Arc<dyn Client>>,
        job: Arc<Job>,
        place_and_scan: Option<PlaceAndScan>,
    ) -> Result<Value, SoulseekError> {
        let _ = make_private_dir(&job.work_dir);
        let client = match initial_client {
            Some(client) => Ok(client),
            None => self.login_with_backoff(&job).await,
        };
        let outcome = match client {
            Ok(client) => self.download_and_place(&client, &job, place_and_scan).await,
            Err(error) => Err(error),
        };
        {
            let mut record = job.record.lock().expect("soulseek job");
            record.active_runner = false;
        }
        let failure = match outcome {
            Ok(done) => {
                self.save_jobs();
                return Ok(done);
            }
            Err(failure) => failure,
        };
        let closing = self.state().closed;
        let cancelled = job.cancelled();
        if self.0.durable && closing && !cancelled {
            // App/relay is shutting down cleanly: preserve partial progress and keep job queued
            // so the next startup automatically resumes from the exact track and `.part` offset.
            {
                let mut record = job.record.lock().expect("soulseek job");
                record.status = "queued";
                record.phase = Phase::Queued.as_str();
                record.speed = 0;
                record.queue_place = None;
            }
            self.save_jobs();
            return Err(SoulseekError::plain("Cancelled"));
        }
        if !self.0.durable || cancelled {
            let _ = std::fs::remove_dir_all(&job.work_dir);
        }
        let transient = is_transient_error(&failure);
        let message = {
            let secrets = self.state().creds.secrets();
            let mut record = job.record.lock().expect("soulseek job");
            if !record.cancelled {
                record.status = "failed";
                record.phase = Phase::Failed.as_str();
                record.error = Some(scrub(&failure.message, &secrets));
                record.transient_failure = !record.saved && transient;
                if record.saved {
                    record.note = Some(
                        "The files are saved, and the next import tries them again.".to_owned(),
                    );
                } else if self.0.durable {
                    record.note = Some("Progress saved — tap Retry to continue.".to_owned());
                }
            }
            record.speed = 0;
            record.error.clone()
        };
        if !cancelled {
            self.note_peer_failure(&failure);
        }
        self.save_jobs();
        self.changed();
        Err(SoulseekError::status(
            failure.status.unwrap_or(502),
            message.unwrap_or_else(|| "Cancelled".to_owned()),
        ))
    }

    fn stopped(&self, job: &Job) -> bool {
        self.state().closed || job.cancelled()
    }

    /// Signs in for a resumed/retried durable job, retrying transient offline/network failures
    /// with backoff and waking immediately on `wake_jobs()`.
    async fn login_with_backoff(&self, job: &Arc<Job>) -> Result<Arc<dyn Client>, SoulseekError> {
        let max_attempts = if self.0.durable {
            DURABLE_RETRY_BACKOFF_MS.len()
        } else {
            0
        };
        for attempt in 0..=max_attempts {
            if self.stopped(job) {
                return Err(SoulseekError::plain("Cancelled"));
            }
            match self.logged_in().await {
                Ok(client) => return Ok(client),
                Err(err) => {
                    if attempt == max_attempts || self.stopped(job) || !is_transient_error(&err) {
                        return Err(err);
                    }
                    let wait_ms = retry_backoff_ms(true, attempt);
                    {
                        let mut record = job.record.lock().expect("soulseek job");
                        record.status = "queued";
                        record.phase = "retrying";
                        record.speed = 0;
                        record.queue_place = None;
                        record.note = Some(format!(
                            "Waiting for Soulseek connection — retrying in {}s ({}/{})…",
                            wait_ms / 1000,
                            attempt + 1,
                            max_attempts
                        ));
                        record.progress_at = self.now();
                    }
                    self.save_jobs();
                    self.changed();
                    self.wait_backoff(job, wait_ms).await?;
                }
            }
        }
        Err(SoulseekError::status(502, "Soulseek login failed"))
    }

    /// Waits up to `wait_ms` milliseconds, returning early if woken by `wake_jobs()` or erroring
    /// immediately if stopped/cancelled.
    async fn wait_backoff(&self, job: &Arc<Job>, wait_ms: u64) -> Result<(), SoulseekError> {
        let sleep = tokio::time::sleep(Duration::from_millis(wait_ms));
        tokio::pin!(sleep);
        let mut poll = tokio::time::interval(Duration::from_millis(200));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let notified = self.0.wake.notified();
        tokio::pin!(notified);
        loop {
            if self.stopped(job) {
                return Err(SoulseekError::plain("Cancelled"));
            }
            tokio::select! {
                () = &mut sleep => return Ok(()),
                () = &mut notified => {
                    if self.stopped(job) {
                        return Err(SoulseekError::plain("Cancelled"));
                    }
                    return Ok(());
                }
                _ = poll.tick() => {
                    if self.stopped(job) {
                        return Err(SoulseekError::plain("Cancelled"));
                    }
                }
            }
        }
    }

    async fn download_and_place(
        &self,
        client: &Arc<dyn Client>,
        job: &Arc<Job>,
        place_and_scan: Option<PlaceAndScan>,
    ) -> Result<Value, SoulseekError> {
        let cancelled = || SoulseekError::plain("Cancelled");
        let request = &job.request;
        let work_dir = &job.work_dir;
        let items = Arc::new(Mutex::new(
            job.items.lock().expect("soulseek items").clone(),
        ));
        let run = Arc::new(Mutex::new(Run {
            completed: 0,
            last_notify: 0,
            rate_at: 0,
            rate_bytes: 0,
            index: 0,
        }));
        // The name each file was saved under in the work folder, and its size.
        let mut downloaded: Vec<(String, PathBuf, u64)> = Vec::new();
        let count = items.lock().expect("soulseek items").len();
        let mut active_client = client.clone();
        for index in 0..count {
            if self.stopped(job) {
                return Err(cancelled());
            }
            let (filename, base, expected_size) = {
                let items = items.lock().expect("soulseek items");
                (
                    items[index].filename.clone(),
                    items[index].base.clone(),
                    items[index].size,
                )
            };
            let taken = downloaded
                .iter()
                .any(|(name, _, _)| name.to_lowercase() == base.to_lowercase());
            let dest_name = if taken {
                let (stem, ext) = split_ext(&base);
                format!("{:02} - {stem}{ext}", index + 1)
            } else {
                base
            };
            let tmp_dest = work_dir.join(&dest_name);

            // Durable resume: skip tracks that already completed and sit intact inside `work_dir`.
            if self.0.durable
                && let Ok(meta) = std::fs::metadata(&tmp_dest)
                && meta.is_file()
            {
                let recorded_done = job
                    .record
                    .lock()
                    .expect("soulseek job")
                    .completed_files
                    .iter()
                    .any(|name| name == &dest_name);
                let size_matches = expected_size > 0 && meta.len() == expected_size;
                if (recorded_done && meta.len() > 0) || size_matches {
                    let size = meta.len();
                    let completed = {
                        let mut run = run.lock().expect("soulseek run");
                        run.completed += size;
                        run.completed
                    };
                    {
                        let mut record = job.record.lock().expect("soulseek job");
                        record.bytes = completed;
                        record.file = basename(&filename.replace('\\', "/")).to_owned();
                        record.file_index = index + 1;
                        if record.total.is_some_and(|total| completed > total) {
                            record.total = Some(completed);
                        }
                    }
                    downloaded.push((dest_name, tmp_dest, size));
                    continue;
                }
            }

            let existing_part = if self.0.durable {
                part_len(&tmp_dest)
            } else {
                0
            };
            {
                let completed_so_far = run.lock().expect("soulseek run").completed;
                let mut record = job.record.lock().expect("soulseek job");
                record.status = "queued";
                record.phase = Phase::Queued.as_str();
                record.queue_place = None;
                record.speed = 0;
                if self.0.durable {
                    record.bytes = completed_so_far + existing_part;
                    record.note = None;
                }
                record.progress_at = self.now();
                record.file = basename(&filename.replace('\\', "/")).to_owned();
                record.file_index = index + 1;
            }
            {
                // Speed is measured here from bytes received over at least a second, smoothed.
                let mut run = run.lock().expect("soulseek run");
                run.rate_at = 0;
                run.rate_bytes = 0;
                run.index = index;
            }
            self.changed();
            let report = self.reporter(job.clone(), items.clone(), run.clone());
            let (size, next_client) = self
                .download_one(
                    &active_client,
                    job,
                    &request.username,
                    &filename,
                    &tmp_dest,
                    report,
                )
                .await?;
            active_client = next_client;
            let size = if size > 0 {
                size
            } else {
                std::fs::metadata(&tmp_dest)
                    .map_err(|error| SoulseekError::plain(error.to_string()))?
                    .len()
            };
            {
                let mut stored = job.items.lock().expect("soulseek items");
                if size > stored[index].size {
                    stored[index].size = size;
                }
            }
            let completed = {
                let mut run = run.lock().expect("soulseek run");
                run.completed += size;
                run.completed
            };
            if size > 0 {
                self.state().transfers_ok += 1;
            }
            {
                let mut record = job.record.lock().expect("soulseek job");
                record.bytes = completed;
                record.speed = 0;
                record.note = None;
                if record.total.is_some_and(|total| completed > total) {
                    record.total = Some(completed);
                }
                if !record.completed_files.iter().any(|name| name == &dest_name) {
                    record.completed_files.push(dest_name.clone());
                }
            }
            downloaded.push((dest_name, tmp_dest, size));
            self.save_jobs();
            self.changed();
        }

        if self.stopped(job) {
            return Err(cancelled());
        }
        // `waiting` until this album's own import starts: nothing is in the import folder yet and
        // Cancel works.
        {
            let mut record = job.record.lock().expect("soulseek job");
            record.status = "announcing";
            record.phase = "waiting";
        }
        self.changed();
        let completed = run.lock().expect("soulseek run").completed;
        let (first_filename, first_base) = {
            let items = items.lock().expect("soulseek items");
            (items[0].filename.clone(), items[0].base.clone())
        };

        // Name the folder from the peer's tags (or its folder name). Peer bytes are stored as
        // served: when the caller named the album, the folder is pinned to that release and the
        // importer announces every file under it. One track on its own (not a clip or film the
        // caller named) is placed as a track of its album instead.
        let tags: Vec<Option<Tags>> = downloaded
            .iter()
            .map(|(_, path, _)| read_head_tags(path))
            .collect();
        let named_other = is_id(&request.caller_id) && request.release.is_none();
        let single = if downloaded.len() == 1 && !named_other {
            let numbered = tags[0].as_ref().is_some_and(|tags| tags.track.is_some())
                || request.track.is_some()
                || leading_number(split_ext(&first_base).0);
            let position = if numbered {
                None
            } else {
                self.folder_position(&request.username, &first_filename)
                    .await
            };
            let placed = place_single_track(LoneTrack {
                tags: tags[0].as_ref(),
                filename: &first_filename,
                release: request.release.as_deref(),
                track: request.track,
                position,
                fallback_title: &request.title,
            })
            .map_err(|message| SoulseekError {
                message,
                status: Some(422),
                reason: Some("unplaced"),
            })?;
            Some(placed)
        } else {
            None
        };
        let said = |text: Option<&str>| text.filter(|text| !text.is_empty()).map(str::to_owned);
        let named = tags.iter().flatten().find(|tags| {
            [&tags.album, &tags.album_artist, &tags.artist]
                .into_iter()
                .any(|name| name.as_deref().is_some_and(|name| !name.is_empty()))
        });
        let hint = peer_folder_hint(&first_filename);
        let artist = said(named.and_then(|tags| tags.album_artist.as_deref()))
            .or_else(|| said(named.and_then(|tags| tags.artist.as_deref())))
            .or_else(|| said(hint.as_ref().map(|hint| hint.artist.as_str())))
            .or_else(|| said((!request.artist.is_empty()).then_some(request.artist.as_str())));
        let album = said(named.and_then(|tags| tags.album.as_deref()))
            .or_else(|| said(hint.as_ref().map(|hint| hint.album.as_str())))
            .or_else(|| said((!request.album.is_empty()).then_some(request.album.as_str())));
        let year = named
            .and_then(|tags| tags.year)
            .filter(|year| *year > 0)
            .or(hint.as_ref().and_then(|hint| hint.year));
        let folder_name = match &single {
            Some(single) => single.folder.clone(),
            None => format_album_dir(
                artist.as_deref().unwrap_or_default(),
                album.as_deref().unwrap_or_default(),
                year,
                &request.title,
            ),
        };
        // When a multi-track Soulseek rip has no parseable album tags (for example `.m4a`/`.wav`/
        // untagged files, or FLAC files with >1 MiB cover art before `VORBIS_COMMENT`), pin the
        // folder to a deterministic `album:` release so `watch-dir` imports it as a music album
        // rather than individual `clip:` videos.
        let has_tag_identity = tags.iter().flatten().any(|t| {
            t.album.as_deref().is_some_and(|a| !a.is_empty())
                || (t.track.is_some_and(|track| track > 0)
                    && (t.mbid.as_deref().is_some_and(|id| !id.is_empty())
                        || t.discogs.as_deref().is_some_and(|id| !id.is_empty())))
        });
        let has_caller_album_hint = !request.artist.is_empty() || !request.album.is_empty();
        let fallback_pin = if !has_tag_identity
            && has_caller_album_hint
            && request.release.is_none()
            && single.is_none()
            && !named_other
        {
            let pin_album = album.as_deref().unwrap_or(&folder_name);
            let key = album_key(artist.as_deref(), Some(pin_album), year);
            let hash: String = Sha256::digest(key.as_bytes())
                .iter()
                .take(10)
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let pin_title = joined_title(&[artist.as_deref().unwrap_or_default(), pin_album]);
            let mut obj = Map::new();
            obj.insert("release".into(), json!(format!("album:{hash}")));
            obj.insert(
                "title".into(),
                json!(if pin_title.is_empty() {
                    folder_name.clone()
                } else {
                    pin_title
                }),
            );
            if let Some(artist) = artist.as_deref().filter(|a| !a.is_empty()) {
                obj.insert("artist".into(), json!(artist));
            }
            Some(Value::Object(obj))
        } else {
            None
        };
        {
            let mut record = job.record.lock().expect("soulseek job");
            if let Some(single) = &single {
                if request.title.is_empty() {
                    record.title = joined_title(&[&single.track_title, &single.album_title]);
                }
                // Said on the job, so the owner knows the album came from a folder name and not
                // from the file itself.
                if single.from == "peer folder" {
                    record.note = Some(format!(
                        "No album tag: placed in “{folder_name}” from the peer's folder name."
                    ));
                }
            } else if request.title.is_empty()
                && let Some(album) = &album
            {
                let title = joined_title(&[artist.as_deref().unwrap_or_default(), album]);
                record.title = if title.is_empty() {
                    folder_name.clone()
                } else {
                    title
                };
            }
        }

        if self.stopped(job) {
            return Err(cancelled());
        }
        let album_dir = Path::new(&self.0.staging_root).join(&folder_name);
        let placed: Arc<Mutex<Vec<String>>> = Arc::default();
        // Runs only once no other import holds the folder (`place_and_scan`), in one step with
        // this album's own import: until then the files stay in the work folder, so a mirror that
        // is cancelled or gives up while it waits leaves nothing for a later scan to add.
        let place: Place = Box::new({
            let (provider, job, placed) = (self.clone(), job.clone(), placed.clone());
            let (release, single, fallback_pin) =
                (request.release.clone(), single.clone(), fallback_pin);
            let (caller_id, downloaded) = (request.caller_id.clone(), downloaded.clone());
            let work_dir = work_dir.to_owned();
            move || {
                let io = |error: std::io::Error| PlaceError {
                    message: error.to_string(),
                    status: None,
                };
                // The import starts in one step with the last check for a cancel, before anything
                // is written: a cancel that came after the host's check wins here, and one that
                // comes later finds the import started (`cancel_job`). A cancelled job is not
                // saved, so a placement for it would have no plan to finish after a stop.
                {
                    let mut record = job.record.lock().expect("soulseek job");
                    if record.cancelled {
                        return Err(PlaceError::cancelled());
                    }
                    record.phase = "importing";
                }
                std::fs::create_dir_all(&album_dir).map_err(io)?;
                // The list comes before the pin: a folder with a pin and no list counts every file
                // in it as mirrored, and a stop before the moves must not leave the files of
                // another program in such a folder.
                note_mirrored(&album_dir, &[]).map_err(io)?;
                // The pin goes in before the files. A lone track pins a new folder to its album; a
                // folder that already has a pin keeps it.
                let pin_path = album_dir.join(ALBUM_PIN);
                let pin = match (&release, &single) {
                    (Some(release), Some(single)) => {
                        Some(json!({ "release": release, "title": single.album_title }))
                    }
                    (Some(release), None) => Some(json!({ "release": release })),
                    (None, Some(single)) if !pin_path.exists() => {
                        Some(json!({ "release": single.release, "title": single.album_title }))
                    }
                    (None, None) if !pin_path.exists() => fallback_pin.clone(),
                    _ => None,
                };
                if let Some(pin) = pin {
                    std::fs::write(&pin_path, format!("{pin}\n")).map_err(io)?;
                }
                let title = job.record.lock().expect("soulseek job").title.clone();
                // A single file mirrored for a non-album id (a clip or film) carries that id in a
                // sidecar.
                let sidecar = (downloaded.len() == 1 && named_other)
                    .then(|| json!({ "id": caller_id, "title": title }).to_string());
                let wanted: Vec<String> = downloaded
                    .iter()
                    .map(|(name, _, _)| single.as_ref().map_or(name, |single| &single.file).clone())
                    .collect();
                let dests = free_paths(&album_dir, &wanted).map_err(io)?;
                let root = Path::new(&provider.0.staging_root);
                // The plan is saved before the first file moves: a process that stops between two
                // moves, or before the next save, comes back with `placing` and finishes the moves
                // (`finish_job_placing`). It must not download again: the next import adds the files.
                let plan = downloaded
                    .iter()
                    .zip(&dests)
                    .map(|((_, tmp_path, _), dest)| {
                        Ok(Placing {
                            from: tmp_path
                                .file_name()
                                .unwrap_or_default()
                                .to_string_lossy()
                                .into_owned(),
                            to: dest
                                .strip_prefix(root)
                                .unwrap_or(dest)
                                .to_string_lossy()
                                .into_owned(),
                            root: Some(resolve(root).to_string_lossy().into_owned()),
                            sidecar: sidecar.clone(),
                            identity: file_identity(tmp_path),
                            sha256: Some(copy_digest(tmp_path)?),
                        })
                    })
                    .collect::<std::io::Result<Vec<Placing>>>()
                    .map_err(io)?;
                // The plan, its temp folder and `saved` are saved in one step: a job with a plan is
                // saved, so it is never downloaded again (`retry_job`). A plan that is not saved
                // cannot finish after a stop between two moves: no file moves, the job keeps no
                // plan and may still be retried, and the downloads stay in the download folder.
                let part_dir =
                    provider
                        .record_part_dir(&job, root, Some(plan))
                        .map_err(|message| PlaceError {
                            message,
                            status: None,
                        })?;
                let mut names = placed.lock().expect("placed names");
                let moved = downloaded.iter().zip(&dests).enumerate().try_for_each(
                    |(i, ((_, tmp_path, _), dest))| {
                        let dest_name = dest
                            .file_name()
                            .map(|name| name.to_string_lossy().into_owned())
                            .unwrap_or_default();
                        if !names.contains(&dest_name) {
                            names.push(dest_name.clone());
                        }
                        (provider.0.move_file)(tmp_path, dest, Path::new(&part_dir.dir))?;
                        // A copy across file systems is a new file: the plan takes its identity,
                        // so a list write that fails below leaves the proof of which file at
                        // `to` is this download (the failed job's save writes the plan).
                        if let Some(planned) = job
                            .record
                            .lock()
                            .expect("soulseek job")
                            .placing
                            .as_mut()
                            .and_then(|plan| plan.get_mut(i))
                        {
                            planned.identity = file_identity(dest);
                        }
                        // The sidecar, then the list, before the note of a copy goes: once the
                        // note is gone, a recovery that finds this file's download gone skips
                        // it, so what it would write must be on the disk already. Each file goes
                        // on the list once it is in the folder, so only the list, or the
                        // identity in the plan, shows that removal may delete it.
                        if let Some(sidecar) = &sidecar {
                            write_sidecar(dest, sidecar)?;
                        }
                        list_placed(&album_dir, dest_name.clone(), Path::new(&part_dir.dir))?;
                        Ok(())
                    },
                );
                // A temp folder that does not go (the drive went offline) keeps its record, so a
                // restart removes the copy that a stopped move left in it.
                if provider.placer().remove_part_dir(Some(&part_dir)) {
                    job.record.lock().expect("soulseek job").part_dir = None;
                }
                moved.map_err(io)?;
                drop(names);
                job.record.lock().expect("soulseek job").placing = None;
                provider.save_jobs();
                let _ = std::fs::remove_dir_all(&work_dir);
                provider.changed();
                Ok(())
            }
        });
        let files = downloaded.len();

        let scanned = match &place_and_scan {
            Some(host) => {
                let stopped: Cancelled = Arc::new({
                    let (provider, job) = (self.clone(), job.clone());
                    move || provider.stopped(&job)
                });
                // The import's own wait for late writes would hold the album folder's next save:
                // a late write finishes the job below once it lands.
                host(place, stopped, false).await
            }
            // A bare provider has no host to import for it: the files are only placed.
            None => place().map(|()| Scan::empty()),
        }
        .map_err(|error| SoulseekError {
            message: error.message,
            status: error.status,
            reason: None,
        })?;
        let placed = placed.lock().expect("placed names").clone();
        let pending = self.finish_import(job, &scanned, &placed, &folder_name, completed)?;
        let note = job.record.lock().expect("soulseek job").note.clone();
        let mut out = Map::new();
        out.insert("jobId".into(), json!(job.id));
        out.insert("folder".into(), json!(folder_name));
        out.insert("files".into(), json!(files));
        out.insert("bytes".into(), json!(completed));
        let ingested = scanned
            .result
            .get("ingested")
            .filter(|count| js_truthy(count));
        out.insert("ingested".into(), ingested.cloned().unwrap_or(json!(0)));
        if pending > 0 {
            out.insert("pending".into(), json!(pending));
        }
        let items = scanned
            .result
            .get("items")
            .filter(|items| js_truthy(items))
            .cloned()
            .unwrap_or_else(|| json!([]));
        out.insert("items".into(), items);
        // Where a lone track went and what named its album: `tags`, `peer folder` or the caller's
        // `release`.
        if let Some(single) = &single {
            out.insert(
                "placed".into(),
                json!({
                    "file": placed.first(),
                    "from": single.from,
                    "release": single.release,
                    "note": note,
                }),
            );
        }
        Ok(Value::Object(out))
    }

    /// Settles a mirror after its import. A placed file counts only on evidence: this import's
    /// write of it landed (with the sha256 of the bytes written), or the ledger records it from an
    /// earlier import (`finishSave`). A track the import refused is not in the library: the job
    /// fails with the reason, never "done"; the files stay saved for the next import, and `saved`
    /// keeps Retry from downloading and placing them a second time. A write that ran past its
    /// limit holds the job (`announcing`, with the reason) until it lands. Returns how many writes
    /// still run.
    fn finish_import(
        &self,
        job: &Arc<Job>,
        scanned: &Scan,
        placed: &[String],
        folder_name: &str,
        completed: u64,
    ) -> Result<usize, SoulseekError> {
        let mine = |row: &Value| placed_here(row, placed, folder_name);
        let sha = |value: Option<&Value>| value.filter(|sha| js_truthy(sha)).map(js_string);
        let wrote: HashMap<&str, Option<String>> = scanned
            .rows("items")
            .iter()
            .filter(|row| mine(row))
            .filter_map(|row| Some((row.get("file")?.as_str()?, sha(row.get("sha256")))))
            .collect();
        let recorded = scanned.recorded.as_ref();
        let sha_of = |name: &str| {
            wrote.get(name).cloned().flatten().or_else(|| {
                recorded.and_then(|recorded| recorded(&format!("{folder_name}/{name}")))
            })
        };
        let own_rel = |file: &str, rel: &str| {
            placed.iter().any(|name| name == file)
                && rel
                    .strip_prefix(folder_name)
                    .and_then(|rest| rest.strip_prefix('/'))
                    == Some(file)
        };
        let pending: Vec<_> = scanned
            .late
            .iter()
            .filter(|late| own_rel(&late.file, &late.rel))
            .collect();
        let failed: Vec<&Value> = scanned
            .rows("failed")
            .iter()
            .filter(|row| mine(row))
            .collect();
        let open: HashSet<&str> = failed
            .iter()
            .filter_map(|row| row.get("file")?.as_str())
            .chain(pending.iter().map(|late| late.file.as_str()))
            .collect();
        // A placed file with no evidence is not in the library: the import stopped before it (at
        // a close), or another write of that path still ran.
        let missed: Vec<&String> = if recorded.is_some() {
            placed
                .iter()
                .filter(|name| !open.contains(name.as_str()) && sha_of(name).is_none())
                .collect()
        } else {
            Vec::new()
        };
        let mut refused: Vec<String> = failed
            .iter()
            .map(|row| js_string_or_empty(row.get("error")))
            .collect();
        refused.extend(
            missed
                .iter()
                .map(|_| "the import did not reach it".to_owned()),
        );
        let shas: Vec<Value> = placed
            .iter()
            .filter(|name| !open.contains(name.as_str()))
            .filter_map(|name| sha_of(name))
            .map(Value::from)
            .collect();
        let count = placed.len();
        let not_added = move |missing: usize, reason: &str| {
            if count == 1 {
                format!(
                    "The track was not added to the library: {reason}. The file is saved, and the next import tries it again."
                )
            } else {
                format!(
                    "{missing} of {count} tracks were not added to the library: {reason}. The files are saved, and the next import tries them again."
                )
            }
        };
        let finish = {
            let (provider, job) = (self.clone(), job.clone());
            move |sha256s: Vec<Value>| {
                {
                    let mut record = job.record.lock().expect("soulseek job");
                    record.status = "done";
                    record.error = None;
                    record.bytes = completed;
                    record.total = Some(completed);
                    record.done = Some((completed, sha256s));
                }
                provider.save_jobs();
                provider.changed();
            }
        };
        if let Some(first) = pending.first() {
            {
                let mut record = job.record.lock().expect("soulseek job");
                record.phase = "importing";
                record.error = Some(first.error.clone());
            }
            self.save_jobs();
            self.changed();
            let written: Vec<_> = pending.iter().map(|late| late.written.clone()).collect();
            let (provider, job) = (self.clone(), job.clone());
            tokio::spawn(async move {
                let ops = futures_util::future::join_all(written).await;
                if provider.stopped(&job) || job.status() != "announcing" {
                    return;
                }
                let lost = ops.iter().filter(|op| op.is_none()).count();
                if lost == 0 && refused.is_empty() {
                    let mut sha256s = shas;
                    sha256s.extend(
                        ops.iter()
                            .flatten()
                            .map(|op| op.get("sha256").cloned().unwrap_or(Value::Null)),
                    );
                    return finish(sha256s);
                }
                let reason = refused
                    .first()
                    .map_or("the library write failed", String::as_str);
                {
                    let mut record = job.record.lock().expect("soulseek job");
                    record.status = "failed";
                    record.phase = "failed";
                    record.error = Some(not_added(lost + refused.len(), reason));
                }
                provider.save_jobs();
                provider.changed();
            });
            return Ok(pending.len());
        }
        if let Some(reason) = refused.first() {
            return Err(SoulseekError::status(500, not_added(refused.len(), reason)));
        }
        finish(shas);
        Ok(0)
    }

    /// What takes the progress of the file a run is on: the job's phase, bytes, queue place and
    /// speed follow it.
    fn reporter(
        &self,
        job: Arc<Job>,
        items: Arc<Mutex<Vec<Item>>>,
        run: Arc<Mutex<Run>>,
    ) -> Arc<dyn Fn(Progress) + Send + Sync> {
        let this = self.clone();
        Arc::new(move |progress: Progress| {
            let now = this.now();
            let notify = {
                let mut run = run.lock().expect("soulseek run");
                let mut record = job.record.lock().expect("soulseek job");
                // The peer states the file's size when it starts sending; a larger or first-known
                // size updates the total.
                {
                    let mut items = items.lock().expect("soulseek items");
                    if progress.total > items[run.index].size {
                        items[run.index].size = progress.total;
                        if let Some(total) = album_total(&items) {
                            record.total = Some(record.total.unwrap_or(0).max(total));
                        }
                    }
                }
                let phase = progress.phase.as_str();
                let changed = record.phase != phase;
                let bytes = run.completed + progress.bytes;
                if changed || bytes > record.bytes {
                    record.progress_at = now;
                }
                record.phase = phase;
                record.status = match progress.phase {
                    Phase::Transferring | Phase::Completed => "transferring",
                    _ => "queued",
                };
                if progress.queue.is_some() {
                    record.queue_place = progress.queue;
                }
                record.bytes = bytes;
                if progress.phase != Phase::Transferring {
                    run.rate_at = 0;
                    record.speed = 0;
                } else if run.rate_at == 0 {
                    run.rate_at = now;
                    run.rate_bytes = bytes;
                } else if now - run.rate_at >= 1000 {
                    // The client's own figure jumps to impossible values between reports.
                    let rate = (bytes as f64 - run.rate_bytes as f64) * 1000.0
                        / (now - run.rate_at) as f64;
                    let smoothed = if record.speed > 0 {
                        record.speed as f64 * 0.5 + rate * 0.5
                    } else {
                        rate
                    };
                    record.speed = js_round(smoothed);
                    run.rate_at = now;
                    run.rate_bytes = bytes;
                }
                let notify = changed || now - run.last_notify >= 350;
                if notify {
                    run.last_notify = now;
                }
                notify
            };
            if notify {
                this.changed();
            }
        })
    }

    /// Drops the shared Soulseek client if it is still `failed`, the one the caller's download
    /// failed on, and no *other* job is actively transferring right now, so the next
    /// `logged_in()` opens a clean server/peer session after a stall or network switch. A client
    /// that a settings change already replaced is left alone: the new one serves other calls.
    fn reset_client_if_idle(&self, caller_job_id: &str, failed: &Arc<dyn Client>) {
        let now = self.now();
        let mut state = self.state();
        let current = state
            .client
            .as_ref()
            .is_some_and(|client| Arc::ptr_eq(client, failed));
        if !current {
            return;
        }
        let other_transferring = state.jobs.iter().any(|other| {
            if other.id == caller_job_id {
                return false;
            }
            let record = other.record.lock().expect("soulseek job");
            record.status == "transferring" && now.saturating_sub(record.progress_at) < 15_000
        });
        if !other_transferring {
            Self::close_client(&mut state);
        }
    }

    /// One file through the client, retrying transient drops while preserving `.part` resume and
    /// respecting cancellation, wake signals, and the peer watchdog.
    async fn download_one(
        &self,
        client: &Arc<dyn Client>,
        job: &Arc<Job>,
        username: &str,
        filename: &str,
        dest: &Path,
        report: Arc<dyn Fn(Progress) + Send + Sync>,
    ) -> Result<(u64, Arc<dyn Client>), SoulseekError> {
        let max_retries = if self.0.durable {
            DURABLE_RETRY_BACKOFF_MS.len()
        } else {
            3
        };
        let mut active_client = client.clone();
        let mut attempt = 0usize;
        let mut wake_kicks = 0usize;
        loop {
            let outcome = self
                .download_attempt(
                    &active_client,
                    job,
                    username,
                    filename,
                    dest,
                    report.clone(),
                )
                .await;
            let Err(err) = outcome else {
                return outcome.map(|size| (size, active_client));
            };
            let is_wake_recovery = err.reason == Some("wake-recovery");
            // A download cut off by a settings change starts again on the new connection.
            let retryable = err.reason == Some(SESSION_CLOSED)
                || if self.0.durable {
                    is_transient_error(&err)
                } else {
                    contains_ignore_case(&err.message, "server session disconnected")
                };
            if self.stopped(job) || !retryable {
                return Err(err);
            }
            let wait_ms = if is_wake_recovery && wake_kicks < 3 {
                wake_kicks += 1;
                500
            } else {
                if attempt >= max_retries {
                    return Err(err);
                }
                let delay = retry_backoff_ms(self.0.durable, attempt);
                attempt += 1;
                delay
            };
            {
                let mut record = job.record.lock().expect("soulseek job");
                record.status = "queued";
                record.phase = if self.0.durable {
                    "retrying"
                } else {
                    Phase::Queued.as_str()
                };
                record.queue_place = None;
                record.speed = 0;
                if self.0.durable {
                    record.note = Some(if is_wake_recovery {
                        "Reconnecting Soulseek transfer…".to_owned()
                    } else {
                        format!(
                            "Connection paused — retrying in {}s ({}/{})…",
                            wait_ms / 1000,
                            attempt,
                            max_retries
                        )
                    });
                }
                record.progress_at = self.now();
            }
            self.save_jobs();
            self.changed();
            self.wait_backoff(job, wait_ms).await?;
            // Reset a potentially wedged session on stall/no-answer/wake-recovery when no other
            // download is actively streaming, then re-authenticate (with backoff in durable mode).
            if self.0.durable
                && (is_wake_recovery
                    || attempt >= 1
                    || matches!(err.reason, Some("stalled" | "no-answer" | "no-inbound")))
            {
                self.reset_client_if_idle(&job.id, &active_client);
            }
            active_client = if self.0.durable {
                self.login_with_backoff(job).await?
            } else {
                match self.logged_in().await {
                    Ok(reconnected) => reconnected,
                    Err(_) => active_client,
                }
            };
        }
    }

    async fn download_attempt(
        &self,
        client: &Arc<dyn Client>,
        job: &Arc<Job>,
        username: &str,
        filename: &str,
        dest: &Path,
        report: Arc<dyn Fn(Progress) + Send + Sync>,
    ) -> Result<u64, SoulseekError> {
        struct Watch {
            phase: Phase,
            /// When the phase last changed, queue position moved, or a byte last arrived.
            since: u64,
            answered: bool,
            queue_place: Option<u32>,
            last_queue_reply: Option<u64>,
            bytes: u64,
            settled: bool,
        }
        let watch = Arc::new(Mutex::new(Watch {
            phase: Phase::Queued,
            since: self.now(),
            answered: false,
            queue_place: None,
            last_queue_reply: None,
            bytes: 0,
            settled: false,
        }));
        let port = self.advertised_port();
        let progress: ProgressFn = {
            let watch = watch.clone();
            let now_ms = self.0.now_ms.clone();
            Arc::new(move |progress: Progress| {
                {
                    let mut watch = watch.lock().expect("soulseek watch");
                    if watch.settled {
                        return;
                    }
                    let now = now_ms();
                    let queue_moved = progress.queue.is_some()
                        && watch.queue_place.is_some()
                        && progress.queue != watch.queue_place;
                    if progress.phase != watch.phase || progress.bytes > watch.bytes || queue_moved
                    {
                        watch.since = now;
                    }
                    watch.phase = progress.phase;
                    watch.bytes = watch.bytes.max(progress.bytes);
                    if progress.queue.is_some() {
                        watch.answered = true;
                        watch.queue_place = progress.queue;
                        watch.last_queue_reply = Some(now);
                    }
                }
                report(progress);
            })
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let download = client.download(username, filename, dest, cancel.clone(), progress);
        tokio::pin!(download);
        let second = Duration::from_secs(1);
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + second, second);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut wake = Box::pin(self.0.wake.notified());
        let shown = if port == 0 {
            "(none)".to_owned()
        } else {
            port.to_string()
        };
        let durable = self.0.durable;
        let connect_timeout_ms = if durable {
            self.0.no_connect_ms.min(45_000)
        } else {
            self.0.no_connect_ms
        };
        let unanswered_ms = if durable {
            self.0.no_answer_ms.min(90_000)
        } else {
            self.0.no_answer_ms
        };
        let transfer_stall_ms = if durable {
            self.0.no_answer_ms.min(60_000)
        } else {
            self.0.no_answer_ms
        };
        let outcome = loop {
            tokio::select! {
                done = &mut download => {
                    break done.map_err(|message| {
                        session_closed(&message).unwrap_or_else(|| {
                            peer_error(&message, username, port, &self.state().creds.secrets())
                        })
                    });
                }
                () = &mut wake, if durable => {
                    wake = Box::pin(self.0.wake.notified());
                    if self.stopped(job) {
                        break Err(SoulseekError::plain("Cancelled"));
                    }
                    let (phase, idle, answered, queue_place) = {
                        let watch = watch.lock().expect("soulseek watch");
                        (
                            watch.phase,
                            self.now().saturating_sub(watch.since),
                            watch.answered,
                            watch.queue_place,
                        )
                    };
                    let client_dead = !client.state().connected || !client.state().logged_in;
                    let stalled_on_wake = client_dead
                        || (idle >= 10_000
                            && (matches!(phase, Phase::Connecting | Phase::Transferring)
                                || (phase == Phase::Queued
                                    && (!answered || queue_place == Some(0)))));
                    if stalled_on_wake {
                        break Err(SoulseekError {
                            message: "Reconnecting stalled Soulseek transfer…".to_owned(),
                            status: None,
                            reason: Some("wake-recovery"),
                        });
                    }
                }
                _ = ticks.tick() => {
                    if self.stopped(job) {
                        break Err(SoulseekError::plain("Cancelled"));
                    }
                    let now = self.now();
                    let (phase, idle, answered, queue_place, last_queue_reply) = {
                        let watch = watch.lock().expect("soulseek watch");
                        (
                            watch.phase,
                            now.saturating_sub(watch.since),
                            watch.answered,
                            watch.queue_place,
                            watch.last_queue_reply,
                        )
                    };
                    let minutes = js_round(self.0.no_answer_ms as f64 / 60_000.0).max(1);
                    let failure = if phase == Phase::Connecting && idle > connect_timeout_ms {
                        Some((
                            format!("{username} was ready to send but could not connect to this relay on port {shown}."),
                            "no-inbound",
                        ))
                    } else if phase == Phase::Queued && !answered && idle > unanswered_ms {
                        Some((
                            format!("{username} never answered in {minutes} min: it may be offline, or unable to reach this relay on port {shown}."),
                            "no-answer",
                        ))
                    } else if durable
                        && phase == Phase::Queued
                        && answered
                        && queue_place == Some(0)
                        && idle > connect_timeout_ms
                    {
                        Some((
                            format!("{username} held queue spot 0 without starting the transfer."),
                            "stalled",
                        ))
                    } else if durable
                        && phase == Phase::Queued
                        && answered
                        && last_queue_reply
                            .is_some_and(|at| now.saturating_sub(at) > self.0.no_answer_ms)
                    {
                        Some((
                            format!("{username} stopped responding to queue checks."),
                            "stalled",
                        ))
                    } else if phase == Phase::Transferring && idle > transfer_stall_ms {
                        Some((
                            format!("{username} stopped sending: no data for {minutes} min."),
                            "stalled",
                        ))
                    } else {
                        None
                    };
                    if let Some((message, reason)) = failure {
                        break Err(SoulseekError { message, status: None, reason: Some(reason) });
                    }
                }
            }
        };
        watch.lock().expect("soulseek watch").settled = true;
        if outcome.is_err() {
            cancel.store(true, Ordering::SeqCst);
        }
        outcome
    }

    /// The place `filename` sorts at among the media files of its folder on the peer (1-based),
    /// from the peer's share list (kept after a browse, else asked for now), or `None`. Names sort
    /// the way a person reads them, so "A2" comes before "A10" and side A before side B.
    async fn folder_position(&self, username: &str, filename: &str) -> Option<u32> {
        let want = filename.replace('\\', "/");
        let dir = &want[..want.rfind('/').map_or(0, |slash| slash + 1)];
        let (browsed, _) = self.browsed(username, false).await.ok()?;
        let mut names: Vec<String> = browsed
            .list
            .files
            .iter()
            .map(|file| file.filename.replace('\\', "/"))
            .filter(|name| {
                name.strip_prefix(dir)
                    .is_some_and(|rest| !rest.contains('/'))
            })
            .collect();
        names.sort_by(|a, b| natural_order(a, b));
        let at = names.iter().position(|name| *name == want)?;
        u32::try_from(at + 1).ok()
    }

    /// `/v1/jobs`: every mirror this provider knows.
    pub fn list_jobs(&self) -> Vec<Value> {
        let jobs = self.state().jobs.clone();
        let now = self.now();
        jobs.iter()
            .map(|job| Value::Object(job.view(now)))
            .collect()
    }

    fn job(&self, job_id: &str) -> Option<Arc<Job>> {
        self.state()
            .jobs
            .iter()
            .find(|job| job.id == job_id)
            .cloned()
    }

    pub fn get_job(&self, job_id: &str) -> Option<Value> {
        let job = self.job(job_id)?;
        Some(Value::Object(job.view(self.now())))
    }

    /// Cancels a mirror that waits or transfers, or that waits for another import with nothing
    /// placed yet; one that is over is removed from the list instead (`status: "removed"`), and
    /// one whose own import has started is left alone.
    pub fn cancel_job(&self, job_id: &str) -> Option<Value> {
        let job = self.job(job_id)?;
        let status = {
            let mut record = job.record.lock().expect("soulseek job");
            if matches!(record.status, "queued" | "transferring")
                || (record.status == "announcing" && record.phase == "waiting")
            {
                record.cancelled = true;
                record.status = "cancelled";
                None
            } else {
                Some(record.status)
            }
        };
        match status {
            None => {
                self.0.wake.notify_waiters();
                // If no runner is currently alive (e.g. restored queued job before startup), clean
                // up work_dir directly so cancelled bytes never linger on disk.
                let has_runner = job.record.lock().expect("soulseek job").active_runner;
                if !has_runner && self.0.durable {
                    let _ = std::fs::remove_dir_all(&job.work_dir);
                }
                self.save_jobs();
                self.changed();
                Some(Value::Object(job.view(self.now())))
            }
            Some("announcing") => Some(Value::Object(job.view(self.now()))),
            Some(_) => {
                // A job with files not yet placed holds the only full copy: it goes only once the
                // moves succeed. One dismissal runs at a time: one that comes while the moves run
                // leaves the job to the first. The plan stays on the job until every file is in
                // place, so a save, the list trim and a second dismissal keep the download folder.
                let placing = {
                    let mut record = job.record.lock().expect("soulseek job");
                    if record.dismissing {
                        None
                    } else {
                        record.dismissing = true;
                        Some(record.placing.clone())
                    }
                };
                let Some(placing) = placing else {
                    return Some(Value::Object(job.view(self.now())));
                };
                if placing.is_some() {
                    // A temp folder that a restart could not remove goes first: its part copy can
                    // take the room that the moves need.
                    self.remove_job_part_dir(&job);
                    if let Some(failure) = self.finish_job_placing(&job) {
                        let mut record = job.record.lock().expect("soulseek job");
                        record.error = Some(placing_error(&failure));
                        record.dismissing = false;
                        drop(record);
                        self.save_jobs();
                        self.changed();
                        return Some(Value::Object(job.view(self.now())));
                    }
                }
                if self.0.durable {
                    let _ = std::fs::remove_dir_all(&job.work_dir);
                }
                self.state().jobs.retain(|other| other.id != job_id);
                self.save_jobs();
                self.changed();
                let mut view = job.view(self.now());
                view.insert("status".into(), json!("removed"));
                Some(Value::Object(view))
            }
        }
    }

    /// Manually retries a failed durable job, reusing its completed tracks and `.part` files.
    pub fn retry_job(&self, job_id: &str, place_and_scan: Option<PlaceAndScan>) -> Option<Value> {
        if !self.0.durable {
            return None;
        }
        if let Some(host) = &place_and_scan {
            *self.0.place_and_scan.lock().expect("soulseek host") = Some(host.clone());
        }
        let job = self.job(job_id)?;
        let (should_spawn, should_wake) = {
            let state = self.state();
            if state.closed {
                return Some(Value::Object(job.view(self.now())));
            }
            let mut guard = job.record.lock().expect("soulseek job");
            let record = &mut *guard;
            if record.active_runner {
                let can_kick = matches!(record.status, "queued" | "transferring");
                (false, can_kick)
            } else if record.status != "failed" {
                (false, false)
            } else if record.saved {
                // A saved job holds its downloads: a retry finishes their moves into the import
                // folder and never downloads again.
                drop(state);
                if record.dismissing || record.placing.is_none() {
                    drop(guard);
                    return Some(Value::Object(job.view(self.now())));
                }
                record.dismissing = true;
                drop(guard);
                // A temp folder that a restart could not remove goes first: its part copy can take
                // the room that the moves need.
                self.remove_job_part_dir(&job);
                let failure = self.finish_job_placing(&job);
                {
                    let mut record = job.record.lock().expect("soulseek job");
                    record.dismissing = false;
                    record.error = Some(match failure {
                        Some(failure) => placing_error(&failure),
                        None => {
                            "The files are in the import folder. The next import adds them.".into()
                        }
                    });
                }
                self.save_jobs();
                self.changed();
                return Some(Value::Object(job.view(self.now())));
            } else {
                record.status = "queued";
                record.phase = Phase::Queued.as_str();
                record.error = None;
                record.note = None;
                record.cancelled = false;
                record.transient_failure = false;
                record.auto_resumes = 0;
                record.speed = 0;
                record.queue_place = None;
                record.progress_at = self.now();
                record.active_runner = true;
                (true, false)
            }
        };
        if should_wake {
            self.0.wake.notify_waiters();
        }
        if should_spawn {
            let host = place_and_scan
                .or_else(|| self.0.place_and_scan.lock().expect("soulseek host").clone());
            self.save_jobs();
            self.changed();
            tokio::spawn(self.clone().run_download(None, job.clone(), host));
        }
        Some(Value::Object(job.view(self.now())))
    }

    /// Resumes durable jobs persisted across a restart once the host's `place_and_scan` is ready.
    pub fn resume_persisted(&self, place_and_scan: Option<PlaceAndScan>) {
        if let Some(host) = &place_and_scan {
            *self.0.place_and_scan.lock().expect("soulseek host") = Some(host.clone());
        }
        if !self.0.durable {
            return;
        }
        let to_spawn: Vec<Arc<Job>> = {
            let state = self.state();
            if state.closed || !state.creds.configured() {
                return;
            }
            state
                .jobs
                .iter()
                .filter(|job| {
                    let mut record = job.record.lock().expect("soulseek job");
                    if record.status == "queued" && !record.active_runner && !record.cancelled {
                        record.active_runner = true;
                        record.progress_at = self.now();
                        true
                    } else {
                        false
                    }
                })
                .cloned()
                .collect()
        };
        if to_spawn.is_empty() {
            return;
        }
        let host =
            place_and_scan.or_else(|| self.0.place_and_scan.lock().expect("soulseek host").clone());
        for job in to_spawn {
            tokio::spawn(self.clone().run_download(None, job, host.clone()));
        }
        self.changed();
    }

    /// Wakes all backing-off jobs immediately and auto-resumes transient-failed durable jobs
    /// (called on app foreground and network reconnect).
    pub fn wake_jobs(&self, place_and_scan: Option<PlaceAndScan>) -> usize {
        if let Some(host) = &place_and_scan {
            *self.0.place_and_scan.lock().expect("soulseek host") = Some(host.clone());
        }
        self.0.wake.notify_waiters();
        if !self.0.durable {
            return 0;
        }
        let (to_spawn, active_count) = {
            let state = self.state();
            if state.closed || !state.creds.configured() {
                return 0;
            }
            let mut spawn = Vec::new();
            let mut active = 0usize;
            for job in &state.jobs {
                let mut record = job.record.lock().expect("soulseek job");
                if record.cancelled {
                    continue;
                }
                if record.active_runner {
                    active += 1;
                    continue;
                }
                // A saved album is imported by the next scan; resuming it would download and
                // place it a second time.
                if record.saved {
                    continue;
                }
                let resume_queued = record.status == "queued";
                let resume_transient = record.status == "failed"
                    && record.transient_failure
                    && record.auto_resumes < MAX_AUTO_WAKE_RESUMES;
                if resume_queued || resume_transient {
                    if resume_transient {
                        record.auto_resumes += 1;
                    }
                    record.status = "queued";
                    record.phase = Phase::Queued.as_str();
                    record.error = None;
                    record.note = None;
                    record.speed = 0;
                    record.queue_place = None;
                    record.progress_at = self.now();
                    record.active_runner = true;
                    active += 1;
                    spawn.push(job.clone());
                }
            }
            (spawn, active)
        };
        if !to_spawn.is_empty() {
            let host = place_and_scan
                .or_else(|| self.0.place_and_scan.lock().expect("soulseek host").clone());
            self.save_jobs();
            for job in to_spawn {
                tokio::spawn(self.clone().run_download(None, job, host.clone()));
            }
            self.changed();
        }
        active_count
    }

    /// Writes the job list. `false` when the write failed (it logs a warning): only the save of a
    /// placement plan must hold up the work that follows it.
    fn save_jobs(&self) -> bool {
        if !self.0.durable {
            return true;
        }
        let _saving = self.0.saving.lock().expect("soulseek save");
        let now = self.now();
        let snapshot: Vec<PersistedJob> = {
            let state = self.state();
            state
                .jobs
                .iter()
                .filter_map(|job| {
                    let record = job.record.lock().expect("soulseek job");
                    if record.cancelled || record.status == "cancelled" {
                        return None;
                    }
                    let items = job.items.lock().expect("soulseek items").clone();
                    Some(PersistedJob {
                        id: job.id.clone(),
                        request: job.request.clone(),
                        items,
                        completed_files: record.completed_files.clone(),
                        status: record.status.to_owned(),
                        created: record.created,
                        updated: now,
                        bytes: record.bytes,
                        total: record.total,
                        file: record.file.clone(),
                        file_index: record.file_index.max(1),
                        error: record.error.clone().filter(|error| !error.is_empty()),
                        note: record.note.clone().filter(|note| !note.is_empty()),
                        saved: record.saved,
                        placing: record.placing.clone(),
                        part_dir: record.part_dir.clone(),
                        transient_failure: record.transient_failure,
                        auto_resumes: record.auto_resumes,
                    })
                })
                .collect()
        };
        #[cfg(test)]
        PAUSE_SAVE.with_borrow_mut(|pause| {
            if let Some((paused, release)) = pause.take() {
                paused.send(()).expect("the test waits for the snapshot");
                release.recv().expect("the test releases the save");
            }
        });
        #[cfg(test)]
        if REFUSE_PLAN_SAVES.get() && snapshot.iter().any(|job| job.placing.is_some()) {
            eprintln!("soulseek jobs save failed: no space left on device");
            return false;
        }
        let path = Path::new(&self.0.storage).join(JOBS_FILENAME);
        let payload = PersistedJobs {
            version: 1,
            jobs: snapshot,
        };
        let saved = serde_json::to_vec(&payload)
            .map_err(|error| error.to_string())
            .and_then(|mut bytes| {
                bytes.push(b'\n');
                #[cfg(test)]
                WATCH_SAVES.with_borrow_mut(|watch| {
                    if let Some(watch) = watch {
                        watch(&bytes, false);
                    }
                });
                crate::external::store::write_json_state(&path, &bytes)
                    .map_err(|error| error.message().to_string())?;
                #[cfg(test)]
                WATCH_SAVES.with_borrow_mut(|watch| {
                    if let Some(watch) = watch {
                        watch(&bytes, true);
                    }
                });
                Ok(())
            });
        match saved {
            Ok(()) => true,
            Err(message) => {
                eprintln!("soulseek jobs save failed: {message}");
                false
            }
        }
    }

    /// Live settings: a new user, password or server signs the client out; the next call signs in
    /// with them. `None` leaves a value as it is.
    pub fn configure(&self, user: Option<&str>, pass: Option<&str>, server: Option<&str>) {
        let probe = {
            let mut state = self.state();
            let mut changed = false;
            if let Some(user) = user.map(js_trim)
                && user != state.creds.user
            {
                state.creds.user = user.to_owned();
                changed = true;
            }
            if let Some(pass) = pass
                && pass != state.creds.pass
            {
                state.creds.pass = pass.to_owned();
                changed = true;
            }
            if let Some(server) = server.map(js_trim) {
                let server = if server.is_empty() {
                    DEFAULT_SERVER
                } else {
                    server
                };
                if server != state.creds.server {
                    state.creds.server = server.to_owned();
                    changed = true;
                }
            }
            if !changed {
                return;
            }
            Self::close_client(&mut state);
            state.creds.configured() && state.availability == Availability::Unknown
        };
        self.changed();
        if probe {
            self.probe();
            self.changed();
        }
        if self.0.durable {
            self.wake_jobs(None);
        }
    }

    /// What `/v1/plugins` shows of the provider.
    pub fn info(&self) -> Value {
        let state = self.state();
        let configured = state.creds.configured();
        let active = state
            .jobs
            .iter()
            .filter(|job| matches!(job.status(), "queued" | "transferring" | "announcing"))
            .count();
        if state.availability == Availability::Unavailable {
            return json!({
                "status": "unavailable",
                "available": false,
                "configured": configured,
                "connected": false,
                "activeJobs": active,
                "searchCap": SOULSEEK_SEARCH_CAP,
            });
        }
        let client = state.client.as_ref().map(|client| client.state());
        let logged_in = client.is_some_and(|client| client.logged_in);
        let status = if !configured {
            "not configured"
        } else if logged_in {
            "connected"
        } else {
            "configured"
        };
        json!({
            "status": status,
            "available": (state.availability == Availability::Available).then_some(true),
            "configured": configured,
            "connected": logged_in,
            "activeJobs": active,
            "searchCap": SOULSEEK_SEARCH_CAP,
            // Where mirrors land, by kind only ('import folder' | 'storage' …).
            "staging": self.0.staging_label,
            // Port peers connect back to: the bound port once signed in (0 = the configured port
            // could not be opened), null before the first sign-in. `listenPortSetting` 0 means
            // "the system picks one each start".
            "listenPort": client.map(|client| client.listen_port),
            "listenPortSetting": self.0.listen_port,
            // This session's evidence: peers that could not reach us against transfers that moved
            // bytes.
            "inboundFailures": state.inbound_failures,
            "lastInboundFailure": state.last_inbound_failure,
            "transfersOk": state.transfers_ok,
        })
    }

    /// Ends the provider: running mirrors are told to stop and the client signs out.
    pub fn stop(&self) {
        {
            let mut state = self.state();
            state.closed = true;
            for job in &state.jobs {
                let mut record = job.record.lock().expect("soulseek job");
                if self.0.durable {
                    // Durable jobs pause on shutdown rather than cancelling so the next startup
                    // resumes from the completed tracks and `.part` offset on disk.
                    if matches!(record.status, "queued" | "transferring")
                        || (record.status == "announcing" && record.phase == "waiting")
                    {
                        record.status = "queued";
                        record.phase = Phase::Queued.as_str();
                        record.speed = 0;
                        record.queue_place = None;
                    }
                } else {
                    if matches!(record.status, "queued" | "transferring") {
                        record.cancelled = true;
                    }
                    // A mirror waiting for another import has placed nothing: closing ends it as a
                    // cancel, not as a failure.
                    if record.status == "announcing" && record.phase == "waiting" {
                        record.cancelled = true;
                        record.status = "cancelled";
                    }
                }
            }
            Self::close_client(&mut state);
        }
        self.0.wake.notify_waiters();
        self.save_jobs();
    }

    /// The plugin's `run`: a browse, a search or a mirror by what the payload holds, else a
    /// sign-in that answers with `info`.
    pub async fn run(
        &self,
        payload: &Value,
        place_and_scan: Option<PlaceAndScan>,
    ) -> Result<Value, SoulseekError> {
        if !self.state().creds.configured() {
            let status = if self.probe() {
                "not configured"
            } else {
                "unavailable"
            };
            return Ok(json!({ "skipped": true, "status": status }));
        }
        let action = payload.get("action").and_then(Value::as_str);
        let files = payload.get("files").is_some_and(Value::is_array);
        if action == Some("browse") {
            return self.browse(payload).await;
        }
        if action == Some("search")
            || (payload.get("query").is_some_and(Value::is_string) && !files)
        {
            return self.search(payload).await;
        }
        if files {
            return self.mirror(payload, place_and_scan).await;
        }
        self.logged_in().await?;
        let mut out = Map::new();
        out.insert("ok".into(), json!(true));
        if let Value::Object(info) = self.info() {
            out.extend(info);
        }
        Ok(Value::Object(out))
    }
}

/// `Math.round` of a number that is not negative.
fn js_round(number: f64) -> u64 {
    (number + 0.5).floor() as u64
}

fn join(dir: &str, name: &str) -> String {
    Path::new(dir).join(name).to_string_lossy().into_owned()
}

/// The last segment of a path with `/` separators, as `basename` gives it.
fn basename(path: &str) -> &str {
    leaf_of(path.trim_end_matches('/'))
}

fn leaf_of(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or_default()
}

/// One to three digits at the start of `stem`, and no fourth.
fn leading_number(stem: &str) -> bool {
    (1..=3).contains(&stem.bytes().take_while(u8::is_ascii_digit).count())
}

/// The album's size once every file's size is known (from the caller, an earlier search or browse,
/// or the peer as each transfer starts); `None` until then, so a percentage is never computed
/// against a partial sum.
fn album_total(items: &[Item]) -> Option<u64> {
    items
        .iter()
        .all(|item| item.size > 0)
        .then(|| items.iter().map(|item| item.size).sum())
}

/// The names that say something, joined with ` · `, within a title's length.
fn joined_title(names: &[&str]) -> String {
    let said: Vec<&str> = names
        .iter()
        .copied()
        .filter(|name| !name.is_empty())
        .collect();
    truncate_utf16(&said.join(" · "), MAX_TITLE)
}

/// `text` without the secrets a client's error may repeat. A secret of one character is left: it
/// would blank half the message.
fn scrub(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_owned();
    for secret in secrets {
        if utf16_len(secret) >= 2 {
            out = out.replace(secret.as_str(), "[redacted]");
        }
    }
    out
}

fn contains_ignore_case(text: &str, phrase: &str) -> bool {
    find_ignore_case(text, phrase, 0).is_some()
}

/// Where `phrase` (ASCII) starts in `text` at or after `from`, letters in any case.
fn find_ignore_case(text: &str, phrase: &str, from: usize) -> Option<usize> {
    let (text, phrase) = (text.as_bytes(), phrase.as_bytes());
    (from..=text.len().checked_sub(phrase.len())?)
        .find(|at| text[*at..at + phrase.len()].eq_ignore_ascii_case(phrase))
}

/// Plain-English reason for a failed browse or download (`peerError`).
fn peer_error(message: &str, username: &str, port: u16, secrets: &[String]) -> SoulseekError {
    let at = if port == 0 {
        "its Soulseek port".to_owned()
    } else {
        format!("port {port}")
    };
    let failed = |status, reason, message| SoulseekError {
        message,
        status: Some(status),
        reason: Some(reason),
    };
    if contains_ignore_case(message, "indirect connection") {
        return failed(
            502,
            "no-inbound",
            format!(
                "Could not connect to {username}: it is offline, or behind a firewall while peers cannot reach this relay on {at}."
            ),
        );
    }
    if contains_ignore_case(message, "timed out") {
        return failed(
            504,
            "no-answer",
            format!(
                "{username} did not answer: it may be offline, or unable to reach this relay on {at}."
            ),
        );
    }
    // The peer's reason is the rest of the message, when the rest is one line.
    let phrase = "upload denied by peer: ";
    let mut from = 0;
    while let Some(found) = find_ignore_case(message, phrase, from) {
        let reason = &message[found + phrase.len()..];
        if !reason.contains(['\n', '\r', '\u{2028}', '\u{2029}']) {
            let reason = if reason.is_empty() {
                "no reason given"
            } else {
                reason
            };
            let reason = scrub(reason, secrets);
            return failed(
                502,
                "refused",
                format!(
                    "{username} refused the file: {}.",
                    reason.trim_end_matches('.')
                ),
            );
        }
        from = found + 1;
    }
    if contains_ignore_case(message, "upload failed") {
        return failed(
            502,
            "refused",
            format!("{username} could not send the file (upload failed on their side)."),
        );
    }
    let message = if message.is_empty() {
        "Soulseek request failed"
    } else {
        message
    };
    failed(502, "error", scrub(message, secrets))
}

/// The server's host and port from `host:port`; the default server when it is not that
/// (`parseServer`). The brackets of an IPv6 address go.
fn parse_server(raw: &str) -> (String, u16) {
    let default = || ("vps.slsknet.org".to_owned(), 2271);
    let clean = js_trim(raw);
    let clean = if clean.is_empty() {
        DEFAULT_SERVER
    } else {
        clean
    };
    let Some((host, port)) = clean.rsplit_once(':') else {
        return default();
    };
    let host_ok = (1..=253).contains(&host.len())
        && host.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b':' | b'[' | b']' | b'-')
        });
    let port_ok = (1..=5).contains(&port.len()) && port.bytes().all(|byte| byte.is_ascii_digit());
    match port.parse::<u16>() {
        Ok(port) if host_ok && port_ok && port >= 1 => {
            let host = host.strip_prefix('[').unwrap_or(host);
            let host = host.strip_suffix(']').unwrap_or(host);
            (host.to_owned(), port)
        }
        _ => default(),
    }
}

/// `sNNeNN` or `sNNeNNN`.
fn episode_number(suffix: &str) -> Option<&str> {
    let rest = suffix.strip_prefix('s')?;
    let (season, episode) = rest.split_once('e')?;
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    (season.len() == 2 && digits(season) && (2..=3).contains(&episode.len()) && digits(episode))
        .then_some(episode)
}

/// The track number at the end of a caller's id (`…:s01e05`), when it is not 0.
fn track_of(caller_id: &str) -> Option<u32> {
    let (_, suffix) = caller_id.rsplit_once(':')?;
    episode_number(suffix)?
        .parse()
        .ok()
        .filter(|track| *track > 0)
}

/// The album release a caller names (`parseRelease`): `mb:<32hex>`, `discogs:r<n>` or
/// `album:<20hex>`, bare or as a track id (`mb:<32hex>:s01e02`), or a bare or hyphenated
/// MusicBrainz release id.
fn parse_release(raw: &str) -> Option<String> {
    let clean = js_trim(raw).to_lowercase();
    if is_release_id(&clean) {
        return Some(clean);
    }
    if let Some((release, suffix)) = clean.rsplit_once(':')
        && is_release_id(release)
        && episode_number(suffix).is_some()
    {
        return Some(release.to_owned());
    }
    let id = clean.strip_prefix("mb:").unwrap_or(&clean).replace('-', "");
    let release = format!("mb:{id}");
    is_release_id(&release).then_some(release)
}

/// A folder only this user can read.
fn make_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

fn part_len(dest: &Path) -> u64 {
    let mut os = dest.as_os_str().to_os_string();
    os.push(".part");
    std::fs::metadata(PathBuf::from(os)).map_or(0, |meta| meta.len())
}

fn retry_backoff_ms(durable: bool, attempt: usize) -> u64 {
    if durable {
        DURABLE_RETRY_BACKOFF_MS
            .get(attempt)
            .copied()
            .unwrap_or(300_000)
    } else {
        2_000u64 * (attempt as u64 + 1)
    }
}

/// The typed error for a call that its client's close ended (`SESSION_CLOSED`).
fn session_closed(message: &str) -> Option<SoulseekError> {
    (message == SESSION_CLOSED_MESSAGE).then(|| SoulseekError {
        message: message.to_owned(),
        status: Some(503),
        reason: Some(SESSION_CLOSED),
    })
}

/// A client whose calls end with `SESSION_CLOSED_MESSAGE` once it is closed, whatever the backend
/// does with them (`whileOpen` in soulseek.js).
struct Closable {
    inner: Arc<dyn Client>,
    closed: tokio::sync::watch::Sender<bool>,
}

impl Closable {
    fn new(inner: Arc<dyn Client>) -> Self {
        Self {
            inner,
            closed: tokio::sync::watch::Sender::new(false),
        }
    }

    fn guard<'a, T: Send + 'a>(&self, call: ClientFuture<'a, T>) -> ClientFuture<'a, T> {
        let mut closed = self.closed.subscribe();
        Box::pin(async move {
            tokio::select! {
                out = call => out,
                _ = closed.wait_for(|closed| *closed) => Err(SESSION_CLOSED_MESSAGE.to_owned()),
            }
        })
    }
}

impl Client for Closable {
    fn state(&self) -> ClientState {
        self.inner.state()
    }

    fn login<'a>(
        &'a self,
        host: &'a str,
        port: u16,
        user: &'a str,
        pass: &'a str,
    ) -> ClientFuture<'a, bool> {
        self.guard(self.inner.login(host, port, user, pass))
    }

    fn search<'a>(&'a self, query: &'a str, wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
        self.guard(self.inner.search(query, wait_ms))
    }

    fn browse<'a>(&'a self, user: &'a str, timeout_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
        self.guard(self.inner.browse(user, timeout_ms))
    }

    fn download<'a>(
        &'a self,
        user: &'a str,
        filename: &'a str,
        dest: &'a Path,
        cancel: Arc<AtomicBool>,
        progress: ProgressFn,
    ) -> ClientFuture<'a, u64> {
        self.guard(self.inner.download(user, filename, dest, cancel, progress))
    }

    fn close(&self) {
        self.closed.send_replace(true);
        self.inner.close();
    }
}

fn is_transient_error(error: &SoulseekError) -> bool {
    !(error.message == "Cancelled"
        || error.reason == Some("unplaced")
        || matches!(error.status, Some(400 | 422))
        || error.message.contains("refused the file:")
        || contains_ignore_case(&error.message, "upload denied"))
}

fn load_persisted_jobs(storage: &str, now: u64) -> Vec<Arc<Job>> {
    let path = Path::new(storage).join(JOBS_FILENAME);
    // A corrupt snapshot is moved aside and later saves refuse, so a bad file never costs the
    // durable jobs it held. One bad entry is skipped; the others load.
    let entries = match crate::external::store::load_json_state(&path, Vec::new, |bytes| {
        match serde_json::from_slice::<Value>(bytes) {
            Ok(Value::Object(mut snapshot)) => match snapshot.remove("jobs") {
                Some(Value::Array(entries)) => Ok(entries),
                _ => Err("State file failed schema validation".to_owned()),
            },
            Ok(_) => Err("State file failed schema validation".to_owned()),
            Err(err) => Err(err.to_string()),
        }
    }) {
        Ok(entries) => entries,
        Err(error) => {
            eprintln!("soulseek jobs load failed: {}", error.message());
            return Vec::new();
        }
    };
    let mut jobs = Vec::new();
    for entry in entries {
        let Ok(entry) = serde_json::from_value::<PersistedJob>(entry) else {
            continue;
        };
        if entry.id.is_empty() || entry.request.username.is_empty() || entry.items.is_empty() {
            continue;
        }
        let work_dir = Path::new(storage).join(format!(".slsk-job-{}", entry.id));
        let stale = now.saturating_sub(entry.updated.max(entry.created)) > STALE_JOB_TTL_MS;
        // A job with a pending `placing` keeps its download folder at any age: it holds the only
        // full copy.
        if entry.placing.is_none() && stale && matches!(entry.status.as_str(), "done" | "failed") {
            let _ = std::fs::remove_dir_all(&work_dir);
            continue;
        }
        let mut status: &'static str = match entry.status.as_str() {
            "done" => "done",
            "failed" => "failed",
            "queued" | "transferring" | "announcing" => "queued",
            _ => continue,
        };
        // A saved album whose library write still ran at close: the next import adds its files;
        // a new download would place a second copy. A job with a plan is saved too, also one that
        // an earlier version left unsaved: the plan puts its files in the import folder.
        let had_placing = entry.placing.is_some();
        let saved = entry.saved || had_placing;
        let closed_while_saving = saved && status == "queued";
        if closed_while_saving {
            status = "failed";
        }
        // The temp folder that a stopped placement left goes once every job is loaded
        // (`Provider::new`).
        let part_dir = entry.part_dir;
        // A plan is finished once every job is loaded (`Provider::new`): its temp folder goes on
        // the saved job list first.
        let placing = entry.placing;
        let error = if closed_while_saving || had_placing {
            Some(
                "The app closed before the file reached the library. The next import adds it."
                    .to_owned(),
            )
        } else {
            entry.error
        };
        // Recompute on-disk progress (completed tracks + any `.part` bytes) so the UI reflects
        // real bytes saved before the transfer reconnects.
        let mut disk_bytes = 0u64;
        if status != "done" && work_dir.is_dir() {
            let mut seen_names: Vec<String> = Vec::new();
            for (index, item) in entry.items.iter().enumerate() {
                let taken = seen_names
                    .iter()
                    .any(|name| name.to_lowercase() == item.base.to_lowercase());
                let dest_name = if taken {
                    let (stem, ext) = split_ext(&item.base);
                    format!("{:02} - {stem}{ext}", index + 1)
                } else {
                    item.base.clone()
                };
                seen_names.push(dest_name.clone());
                let dest = work_dir.join(&dest_name);
                if let Ok(meta) = std::fs::metadata(&dest)
                    && meta.is_file()
                {
                    disk_bytes += meta.len();
                } else {
                    disk_bytes += part_len(&dest);
                }
            }
        }
        let bytes = if status == "done" {
            entry.bytes
        } else {
            disk_bytes.max(entry.bytes)
        };
        let release = if is_id(&entry.request.caller_id) {
            Some(entry.request.caller_id.clone())
        } else {
            entry.request.release.clone()
        };
        let title = if !entry.request.title.is_empty() {
            entry.request.title.clone()
        } else {
            peer_folder_hint(&entry.items[0].filename)
                .map(|hint| hint.album)
                .filter(|album| !album.is_empty())
                .unwrap_or_else(|| "Album download".to_owned())
        };
        let file = if !entry.file.is_empty() {
            entry.file
        } else {
            basename(&entry.items[0].filename.replace('\\', "/")).to_owned()
        };
        let file_count = entry.items.len();
        let file_index = entry.file_index.clamp(1, file_count);
        let peer = entry.request.username.clone();
        let total = entry.total.or_else(|| album_total(&entry.items));
        let done = (status == "done").then(|| (bytes, Vec::new()));
        jobs.push(Arc::new(Job {
            id: entry.id,
            request: entry.request,
            items: Mutex::new(entry.items),
            work_dir,
            record: Mutex::new(JobRecord {
                release,
                title,
                status,
                created: entry.created,
                peer,
                file,
                file_index,
                file_count,
                phase: if status == "failed" {
                    Phase::Failed.as_str()
                } else if status == "done" {
                    Phase::Completed.as_str()
                } else {
                    Phase::Queued.as_str()
                },
                queue_place: None,
                speed: 0,
                listen_port: 0,
                bytes,
                total,
                error,
                note: entry.note,
                done,
                cancelled: false,
                progress_at: now,
                completed_files: entry.completed_files,
                active_runner: false,
                transient_failure: entry.transient_failure,
                auto_resumes: entry.auto_resumes,
                durable: true,
                saved,
                placing,
                part_dir,
                dismissing: false,
            }),
        }));
    }
    jobs
}

/// The tags in the first megabyte of a file, when it has any.
fn read_head_tags(path: &Path) -> Option<Tags> {
    use std::io::Read;
    let mut head = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(TAG_READ_LIMIT)
        .read_to_end(&mut head)
        .ok()?;
    parse_tags(&head)
}

/// A name as text and numbers by turns ("a10b" is "a", 10, "b"), lowercased.
fn natural_parts(name: &str) -> Vec<Result<f64, Vec<u16>>> {
    let lower = name.to_lowercase();
    let mut parts = Vec::new();
    let mut rest = lower.as_str();
    loop {
        let (text, tail) = rest.split_at(
            rest.find(|c: char| c.is_ascii_digit())
                .unwrap_or(rest.len()),
        );
        parts.push(Err(text.encode_utf16().collect()));
        rest = tail;
        if rest.is_empty() {
            return parts;
        }
        let (digits, tail) = rest.split_at(
            rest.find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len()),
        );
        parts.push(Ok(digits.parse().unwrap_or(f64::INFINITY)));
        rest = tail;
    }
}

/// The order a person reads names in: numbers by value, text as the app compares strings.
fn natural_order(a: &str, b: &str) -> std::cmp::Ordering {
    let (a, b) = (natural_parts(a), natural_parts(b));
    for (x, y) in a.iter().zip(&b) {
        let order = match (x, y) {
            (Ok(x), Ok(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
            (Err(x), Err(y)) => x.cmp(y),
            // Both names start with text, so a number never meets text at the same place.
            _ => std::cmp::Ordering::Equal,
        };
        if order.is_ne() {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

/// Tests: a paused save's signal that it has its snapshot, and the test's release.
#[cfg(test)]
type SavePause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

/// Tests: what sees the job list of each save, and whether it is written yet.
#[cfg(test)]
type SaveWatch = Box<dyn FnMut(&[u8], bool)>;

/// Tests: what sees each step of a placement that a test can stop at ([`placement_step`]).
#[cfg(test)]
type StepWatch = Box<dyn FnMut(&str)>;

/// Tests: tells the watch of this thread, if any, that a placement is at `at`.
#[cfg(test)]
fn placement_step(at: &str) {
    PLACE_STEPS.with_borrow_mut(|watch| {
        if let Some(watch) = watch {
            watch(at);
        }
    });
}

#[cfg(test)]
thread_local! {
    /// Tests: each save of a job list that holds a placement plan fails on this thread, as on a full disk.
    static REFUSE_PLAN_SAVES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Tests: each new placement temp folder fails on this thread, as on a full disk.
    static REFUSE_PART_DIRS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Tests: the next save on this thread signals once it has its snapshot, then waits to be
    /// released before it writes.
    static PAUSE_SAVE: std::cell::RefCell<Option<SavePause>> = const { std::cell::RefCell::new(None) };
    /// Tests: sees each job list that a save on this thread writes, before (`false`) and after
    /// (`true`) the write.
    static WATCH_SAVES: std::cell::RefCell<Option<SaveWatch>> = const { std::cell::RefCell::new(None) };
    /// Tests: sees each step of a placement on this thread ([`placement_step`]).
    static PLACE_STEPS: std::cell::RefCell<Option<StepWatch>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
mod persisted_jobs_tests {
    use super::*;

    const NOW: u64 = 1_700_000_000_000;

    /// The saved jobs of `storage`, restored with the default mover and the storage dir as import root.
    fn load_jobs(storage: &str) -> Vec<Arc<Job>> {
        load_persisted_jobs(storage, NOW)
    }

    fn entry(id: &str, items: Value) -> Value {
        json!({
            "id": id,
            "request": { "username": "peer1", "caller_id": "", "release": null, "title": "T", "track": null },
            "items": items,
            "completed_files": [],
            "status": "failed",
            "created": NOW,
            "updated": NOW,
            "bytes": 0,
            "total": null,
            "file": "",
            "file_index": 0,
            "error": null,
            "note": null
        })
    }

    #[test]
    fn a_corrupt_jobs_file_is_moved_aside_and_later_saves_refuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(JOBS_FILENAME);
        std::fs::write(&path, b"{\"jobs\":[").expect("corrupt");
        let storage = dir.path().to_string_lossy().into_owned();
        assert!(load_jobs(&storage).is_empty());
        assert!(!path.exists(), "the corrupt snapshot is moved aside");
        let backup = crate::external::store::find_quarantine_backup(&path)
            .expect("scan")
            .expect("backup");
        assert_eq!(std::fs::read(backup).expect("backup bytes"), b"{\"jobs\":[");
        assert!(
            crate::external::store::write_json_state(&path, b"{\"version\":1,\"jobs\":[]}\n")
                .is_err(),
            "a save must not replace the quarantined snapshot"
        );
    }

    #[test]
    fn one_bad_entry_is_skipped_and_the_others_load() {
        let dir = tempfile::tempdir().expect("tempdir");
        let good = entry(
            "a1",
            json!([{ "filename": "Music\\01 - A.flac", "base": "01 - A.flac", "size": 1 }]),
        );
        let bad = entry(
            "b2",
            json!([{ "filename": 5, "base": "02 - B.flac", "size": 1 }]),
        );
        std::fs::write(
            dir.path().join(JOBS_FILENAME),
            json!({ "version": 1, "jobs": [bad, good] }).to_string(),
        )
        .expect("snapshot");
        let storage = dir.path().to_string_lossy().into_owned();
        let jobs = load_jobs(&storage);
        assert_eq!(jobs.len(), 1);
        assert!(
            dir.path().join(JOBS_FILENAME).exists(),
            "a valid snapshot stays in place"
        );
    }
}

// soulseek-placing-retention.test.js: a job with a pending `placing` holds the only full copy of its tracks in its
// download folder. Neither the seven-day expiry, the job-list trim, nor a dismissal may delete that folder; all still
// clean up finished jobs. A placement never puts one file over another, and a copy that stops part way is only in the
// placement's own temp folder.
#[cfg(test)]
mod placing_retention_tests {
    use std::collections::VecDeque;

    use super::client::{ClientFuture, ClientState};
    use super::rank::PeerFile;
    use super::*;
    use crate::acquire::OsRandom;
    use crate::providers::staging::MIRRORED_LIST;

    const NOW: u64 = 1_700_000_000_000;
    const DAY: u64 = 24 * 60 * 60 * 1000;

    fn track(seed: u8) -> Vec<u8> {
        let mut bytes = b"fLaC".to_vec();
        bytes.resize(4 + 64 * 1024, seed);
        bytes
    }

    fn sha(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn sha_at(path: &Path) -> String {
        assert!(path.exists(), "{} is there", path.display());
        sha(&std::fs::read(path).expect("read"))
    }

    /// The names in `dir`, sorted.
    fn names(dir: &Path) -> Vec<String> {
        let mut out: Vec<String> = std::fs::read_dir(dir)
            .expect("read dir")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        out.sort();
        out
    }

    fn part_dirs(staging: &Path) -> Vec<String> {
        names(staging)
            .into_iter()
            .filter(|name| name.starts_with(PART_DIR_PREFIX))
            .collect()
    }

    /// A file of another program, under the name that the copy of an earlier version wrote its part copy to.
    fn named_part(dir: &Path, name: &str) -> PathBuf {
        dir.join(format!(".{name}.slsk-part"))
    }

    /// `A (2).flac` to `A (<last>).flac`: the numbered names that `free_path` gives after `A.flac`.
    fn numbered(dir: &Path, stem: &str, last: u32) -> Vec<PathBuf> {
        (2..=last)
            .map(|n| dir.join(format!("{stem} ({n}).flac")))
            .collect()
    }

    /// A rename that cannot move a file out of a download folder, as between two file systems.
    fn cross_device_rename(from: &Path, to: &Path) -> std::io::Result<()> {
        if from.to_string_lossy().contains(".slsk-job-") {
            return Err(std::io::Error::other("cross-device link not permitted"));
        }
        std::fs::rename(from, to)
    }

    /// The bytes each peer file name gives, one entry per download; any other file gives `track(9)`.
    type Served = Arc<Mutex<HashMap<String, VecDeque<Vec<u8>>>>>;

    fn served(entries: &[(&str, &[&Vec<u8>])]) -> Served {
        Arc::new(Mutex::new(
            entries
                .iter()
                .map(|(name, data)| {
                    let queue = data.iter().map(|bytes| (*bytes).clone()).collect();
                    (format!("Music\\Artist - Album\\{name}"), queue)
                })
                .collect(),
        ))
    }

    struct ServingClient(Served);

    impl Client for ServingClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 0,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            _progress: ProgressFn,
        ) -> ClientFuture<'a, u64> {
            let data = self
                .0
                .lock()
                .expect("served")
                .get_mut(filename)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| track(9));
            let dest = dest.to_path_buf();
            Box::pin(async move {
                std::fs::write(&dest, &data).map_err(|error| error.to_string())?;
                Ok(data.len() as u64)
            })
        }

        fn close(&self) {}
    }

    struct ServingBackend(Served);

    impl Backend for ServingBackend {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(ServingClient(self.0.clone()))
        }
    }

    /// `fail`: moves out of the pending job's download folder fail, as on a full disk. `stop`: the process stops
    /// before the next move.
    #[derive(Default)]
    struct Moves {
        fail: AtomicBool,
        stop: AtomicBool,
    }

    fn rename_move() -> MoveFile {
        Arc::new(|from, to, _part_dir| std::fs::rename(from, to))
    }

    /// A durable provider over `storage`; `inner` is the move that runs when neither of `moves` applies.
    fn plugin(storage: &Path, moves: &Arc<Moves>, served: &Served, inner: MoveFile) -> Provider {
        plugin_in(storage, None, moves, served, inner)
    }

    /// `plugin` whose import folder is `root` when given, as the host passes a writable `watch-dir`.
    fn plugin_in(
        storage: &Path,
        root: Option<&Path>,
        moves: &Arc<Moves>,
        served: &Served,
        inner: MoveFile,
    ) -> Provider {
        let mut options = Options::new(
            storage.to_string_lossy(),
            Some(Arc::new(ServingBackend(served.clone()))),
            Arc::new(OsRandom),
            Arc::new(|| NOW),
        );
        options.user = "tester".into();
        options.pass = "secret".into();
        options.durable = true;
        options.staging_root = root.map(|root| root.to_string_lossy().into_owned());
        let moves = moves.clone();
        options.move_file = Arc::new(move |from, to, part_dir| {
            if moves.stop.load(Ordering::SeqCst) {
                return Err(std::io::Error::other("the process stopped"));
            }
            if moves.fail.load(Ordering::SeqCst)
                && from.to_string_lossy().contains(".slsk-job-pending")
            {
                return Err(std::io::Error::other("disk is full"));
            }
            inner(from, to, part_dir)
        });
        Provider::new(options)
    }

    fn plain(storage: &Path) -> Provider {
        plugin(storage, &Arc::default(), &served(&[]), rename_move())
    }

    /// A plugin whose import folder is `root`, as the host passes a writable `watch-dir`.
    fn plain_at(storage: &Path, root: &Path) -> Provider {
        let mut options = Options::new(
            storage.to_string_lossy(),
            Some(Arc::new(ServingBackend(served(&[])))),
            Arc::new(OsRandom),
            Arc::new(|| NOW),
        );
        options.user = "tester".into();
        options.pass = "secret".into();
        options.durable = true;
        options.staging_root = Some(root.to_string_lossy().into_owned());
        Provider::new(options)
    }

    fn failing_moves(storage: &Path) -> Provider {
        let moves = Arc::new(Moves::default());
        moves.fail.store(true, Ordering::SeqCst);
        plugin(storage, &moves, &served(&[]), rename_move())
    }

    /// Writes one job's download folder: `files` are the names and bytes left in it. Answers the saved entry and
    /// the folder.
    fn job_fixture(
        storage: &Path,
        id: &str,
        status: &str,
        age_ms: u64,
        files: &[(&str, &[u8])],
        placing: &[(&str, &str)],
        part_dir: Option<(&Path, &str)>,
    ) -> (Value, PathBuf) {
        let work_dir = storage.join(format!(".slsk-job-{id}"));
        std::fs::create_dir_all(&work_dir).expect("work dir");
        for (name, bytes) in files {
            std::fs::write(work_dir.join(name), bytes).expect("download");
        }
        let at = NOW - age_ms;
        let mut entry = json!({
            "id": id,
            "request": {
                "username": "peer", "caller_id": "", "release": null, "title": format!("Artist - {id}"),
                "track": null
            },
            "items": [{ "base": "01 - One.flac", "filename": format!("Music\\{id}\\01 - One.flac"), "size": 4 }],
            "completed_files": [],
            "status": status,
            "created": at,
            "updated": at,
            "bytes": 4,
            "total": 4,
            "file": "",
            "file_index": 0,
            "error": if status == "failed" { json!("earlier failure") } else { Value::Null },
            "note": null
        });
        if !placing.is_empty() {
            entry["saved"] = json!(true);
            entry["placing"] = placing
                .iter()
                .map(|(from, to)| json!({ "from": from, "to": to }))
                .collect();
        }
        if let Some((dir, token)) = part_dir {
            entry["part_dir"] = json!({ "dir": dir.to_string_lossy(), "token": token });
        }
        (entry, work_dir)
    }

    fn write_jobs(storage: &Path, entries: &[&Value]) {
        std::fs::write(
            storage.join(JOBS_FILENAME),
            json!({ "version": 1, "jobs": entries }).to_string(),
        )
        .expect("jobs file");
    }

    fn saved_jobs(storage: &Path) -> Vec<Value> {
        let text = std::fs::read_to_string(storage.join(JOBS_FILENAME)).expect("jobs file");
        serde_json::from_str::<Value>(&text).expect("json")["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    /// The sha256 of every track in each album folder of the import folder, sorted.
    fn staged_shas(storage: &Path) -> Vec<String> {
        let root = storage.join("staging");
        let mut out = Vec::new();
        for album in names(&root) {
            let dir = root.join(&album);
            if !dir.is_dir() {
                continue;
            }
            for name in names(&dir)
                .into_iter()
                .filter(|name| name.ends_with(".flac"))
            {
                out.push(sha_at(&dir.join(name)));
            }
        }
        out.sort();
        out
    }

    fn sorted_shas(tracks: &[&Vec<u8>]) -> Vec<String> {
        let mut out: Vec<String> = tracks.iter().map(|bytes| sha(bytes)).collect();
        out.sort();
        out
    }

    fn album_files(names: &[&str]) -> Vec<Value> {
        names
            .iter()
            .map(|name| json!({ "filename": format!("Music\\Artist - Album\\{name}"), "size": track(0).len() }))
            .collect()
    }

    async fn mirror_album(provider: &Provider, names: &[&str]) -> Result<Value, SoulseekError> {
        provider
            .mirror(
                &json!({
                    "username": "peer", "title": "Artist - Album (2024)", "wait": true,
                    "files": album_files(names)
                }),
                None,
            )
            .await
    }

    fn error_of(provider: &Provider, id: &str) -> String {
        provider
            .get_job(id)
            .and_then(|job| job["error"].as_str().map(str::to_owned))
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn a_dismissal_keeps_a_job_whose_files_are_not_placed_yet_until_the_moves_succeed() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let full = track(3);
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        let (finished, finished_dir) = job_fixture(
            storage,
            "finished",
            "failed",
            0,
            &[("leftover.part", b"x")],
            &[],
            None,
        );
        write_jobs(storage, &[&pending, &finished]);
        let moves = Arc::new(Moves::default());
        moves.fail.store(true, Ordering::SeqCst);
        let first = plugin(storage, &moves, &served(&[]), rename_move());

        let kept = first.cancel_job("pending").expect("job");
        assert_eq!(
            kept["status"], "failed",
            "the dismissal kept the job that holds the only copy"
        );
        let error = kept["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("import folder failed: disk is full"),
            "{error}"
        );
        assert!(first.get_job("pending").is_some());
        assert_eq!(sha_at(&pending_dir.join("01 - One.flac")), sha(&full));
        assert_eq!(
            first.cancel_job("finished").expect("job")["status"],
            "removed",
            "a finished job is dismissed"
        );
        assert!(!finished_dir.exists(), "with its download folder");

        // Once the move works, the dismissal places the file and removes the job.
        moves.fail.store(false, Ordering::SeqCst);
        assert_eq!(
            first.cancel_job("pending").expect("job")["status"],
            "removed"
        );
        let placed = storage.join("staging/Artist/Album/01 - One.flac");
        assert_eq!(sha_at(&placed), sha(&full), "with every byte");
        assert!(!pending_dir.exists());
        first.stop();

        let second = plain(storage);
        assert!(
            second.get_job("pending").is_none(),
            "the dismissal holds across a restart"
        );
        assert_eq!(sha_at(&placed), sha(&full));
        second.stop();
    }

    /// The names on an album folder's list of mirrored files, empty without a list.
    fn listed(album_dir: &Path) -> Vec<String> {
        let Ok(text) = std::fs::read_to_string(album_dir.join(MIRRORED_LIST)) else {
            return Vec::new();
        };
        let mut names: Vec<String> = serde_json::from_str(&text).expect("list");
        names.sort();
        names
    }

    /// A placement that stops after its first move lists the file it moved: the recovery skips
    /// that file (its download is gone), so only the list lets a removal delete it.
    #[tokio::test]
    async fn a_placement_that_fails_halfway_lists_each_file_it_moved() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let (one, two) = (track(72), track(73));
        let served = served(&[("One.flac", &[&one]), ("Two.flac", &[&two])]);
        let moved: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
        let second_fails: MoveFile = Arc::new({
            let moved = moved.clone();
            move |from, to, _part_dir| {
                let mut moved = moved.lock().expect("moved");
                if moved.len() == 1 {
                    return Err(std::io::Error::other("disk is full"));
                }
                moved.push(to.to_path_buf());
                std::fs::rename(from, to)
            }
        });
        let first = plugin(storage, &Arc::default(), &served, second_fails);
        mirror_album(&first, &["One.flac", "Two.flac"])
            .await
            .expect_err("the second move failed");
        let placed = moved.lock().expect("moved").clone();
        assert_eq!(placed.len(), 1, "one file moved");
        let album_dir = placed[0].parent().expect("album folder").to_path_buf();
        let name = placed[0]
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            listed(&album_dir),
            vec![name],
            "the moved file is on the list"
        );
        first.stop();

        // The restart finishes the placement: every track in the folder is on the list.
        let second = plugin(storage, &Arc::default(), &served, rename_move());
        let tracks: Vec<String> = names(&album_dir)
            .into_iter()
            .filter(|name| name.ends_with(".flac"))
            .collect();
        assert_eq!(tracks.len(), 2, "the restart moved the second file");
        assert_eq!(listed(&album_dir), tracks);
        second.stop();
    }

    /// A track that moved while the list write after it failed stays the mirror's: the restart
    /// finds it at its planned name by the identity in the plan and lists it, so a removal can
    /// delete it. Off Unix a file has no identity ([`file_identity`]): the restart cannot tell the
    /// moved track from another file at its name, so it leaves that file unlisted and lists only
    /// the track that it moves itself.
    #[tokio::test]
    async fn a_track_whose_list_write_failed_after_its_move_is_listed_by_the_restart() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let (one, two) = (track(74), track(75));
        let served = served(&[("One.flac", &[&one]), ("Two.flac", &[&two])]);
        let moved: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
        // The first move lands; then a folder takes the name of the list, so the list write after
        // the move fails.
        let full_after_move: MoveFile = Arc::new({
            let moved = moved.clone();
            move |from, to, _part_dir| {
                std::fs::rename(from, to)?;
                moved.lock().expect("moved").push(to.to_path_buf());
                let list = to.parent().expect("album folder").join(MIRRORED_LIST);
                match std::fs::remove_file(&list) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(error);
                    }
                    _ => {}
                }
                std::fs::create_dir_all(list.join("taken"))
            }
        });
        let first = plugin(storage, &Arc::default(), &served, full_after_move);
        let result = mirror_album(&first, &["One.flac", "Two.flac"]).await;
        let placed = moved.lock().expect("moved").clone();
        let album_dir = placed
            .first()
            .and_then(|path| path.parent())
            .expect("a track moved")
            .to_path_buf();
        // The folder goes, and the list's write block with it: the list can be written again.
        let list = album_dir.join(MIRRORED_LIST);
        std::fs::remove_dir_all(&list).expect("the folder at the list goes");
        crate::external::store::clear_state_file_block(&list);
        assert_eq!(placed.len(), 1, "one track moved");
        result.expect_err("the list write failed");
        assert!(
            listed(&album_dir).is_empty(),
            "the failed write listed nothing"
        );
        first.stop();

        let second = plugin(storage, &Arc::default(), &served, rename_move());
        let tracks: Vec<String> = names(&album_dir)
            .into_iter()
            .filter(|name| name.ends_with(".flac"))
            .collect();
        assert_eq!(tracks.len(), 2, "the restart moved the second track");
        if cfg!(unix) {
            assert_eq!(listed(&album_dir), tracks, "every track is on the list");
        } else {
            assert_eq!(
                listed(&album_dir),
                ["Two.flac"],
                "only the track that the restart moved is on the list"
            );
        }
        second.stop();
    }

    /// A cancel that lands after the host's last check, while the job still waits for the folder,
    /// wins: nothing is placed. A cancelled job is not saved, so a placement for it would have no
    /// plan to finish after a stop.
    #[tokio::test]
    async fn a_cancel_after_the_hosts_last_check_places_nothing() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let (one, two) = (track(76), track(77));
        let served = served(&[("One.flac", &[&one]), ("Two.flac", &[&two])]);
        let moved: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
        let recording: MoveFile = Arc::new({
            let moved = moved.clone();
            move |from, to, _part_dir| {
                moved.lock().expect("moved").push(to.to_path_buf());
                std::fs::rename(from, to)
            }
        });
        let provider = plugin(storage, &Arc::default(), &served, recording);
        let host: PlaceAndScan = Arc::new({
            let provider = provider.clone();
            move |place, cancelled, _await_late| {
                let provider = provider.clone();
                Box::pin(async move {
                    assert!(!cancelled(), "the host's last check passes");
                    let id = provider.list_jobs()[0]["jobId"]
                        .as_str()
                        .expect("job id")
                        .to_owned();
                    let view = provider.cancel_job(&id).expect("job");
                    assert_eq!(view["status"], "cancelled", "the job still waits");
                    place()?;
                    Ok(Scan::empty())
                })
            }
        });
        let result = provider
            .mirror(
                &json!({
                    "username": "peer", "title": "Artist - Album (2024)", "wait": true,
                    "files": album_files(&["One.flac", "Two.flac"])
                }),
                Some(host),
            )
            .await;
        assert!(moved.lock().expect("moved").is_empty(), "no file moved");
        assert!(
            !storage.join("staging").exists(),
            "nothing is written in the import folder"
        );
        let error = result.expect_err("the cancel won");
        assert!(error.message.contains("Cancelled"), "{}", error.message);
        provider.stop();
    }

    /// Two saves at once write in the order of their snapshots: an older snapshot never replaces
    /// a newer placement plan on disk.
    #[tokio::test]
    async fn a_save_with_an_older_snapshot_does_not_replace_a_newer_plan() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let (pending, _) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("01 - One.flac", &track(3))],
            &[],
            None,
        );
        write_jobs(storage, &[&pending]);
        let provider = plain(storage);
        let (paused_tx, paused_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let older = std::thread::spawn({
            let provider = provider.clone();
            move || {
                PAUSE_SAVE.set(Some((paused_tx, release_rx)));
                provider.save_jobs()
            }
        });
        paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the older save has its snapshot");
        provider
            .job("pending")
            .expect("job")
            .record
            .lock()
            .expect("soulseek job")
            .placing = Some(vec![Placing {
            from: "01 - One.flac".into(),
            to: "Artist/Album/01 - One.flac".into(),
            root: None,
            sidecar: None,
            identity: None,
            sha256: None,
        }]);
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let newer = std::thread::spawn({
            let provider = provider.clone();
            move || {
                let saved = provider.save_jobs();
                done_tx.send(()).expect("the test waits for the newer save");
                saved
            }
        });
        // Saves without an order let the newer one write first: it gets the chance here (a slow
        // disk sync can take a while). Ordered saves hold the newer one until the older writes.
        let newer_first = done_rx.recv_timeout(Duration::from_secs(2)).is_ok();
        release_tx.send(()).expect("release the older save");
        assert!(older.join().expect("older save"));
        assert!(newer.join().expect("newer save"));
        assert!(
            saved_jobs(storage)[0]["placing"].is_array(),
            "the newer plan is on disk (the newer save wrote first: {newer_first})"
        );
        provider.stop();
    }

    /// A second dismissal while the first one moves the files leaves the job to the first: it does
    /// not delete the download folder that holds the only copy, and a save meanwhile keeps the plan.
    #[tokio::test]
    async fn a_second_dismissal_while_the_first_moves_the_files_keeps_the_only_copy() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let full = track(3);
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        write_jobs(storage, &[&pending]);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(entered_tx);
        let release_rx = Mutex::new(release_rx);
        // Every move fails; the one armed move first waits for the test to release it.
        let armed = Arc::new(AtomicBool::new(false));
        let stalled: MoveFile = Arc::new({
            let armed = armed.clone();
            move |_from, _to, _part_dir| {
                if armed.swap(false, Ordering::SeqCst) {
                    entered_tx
                        .lock()
                        .expect("entered")
                        .send(())
                        .expect("the test waits for the move");
                    release_rx
                        .lock()
                        .expect("release")
                        .recv()
                        .expect("the test releases the move");
                }
                Err(std::io::Error::other("disk is full"))
            }
        });
        // The restore tries the moves once and keeps the job with its plan.
        let provider = plugin(storage, &Arc::default(), &served(&[]), stalled);
        assert!(provider.get_job("pending").is_some());
        armed.store(true, Ordering::SeqCst);

        let first = std::thread::spawn({
            let provider = provider.clone();
            move || provider.cancel_job("pending")
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the first dismissal moves the file");
        let second = provider
            .cancel_job("pending")
            .expect("the job is still listed");
        assert_eq!(
            second["status"], "failed",
            "a second dismissal leaves the job to the first"
        );
        assert!(
            pending_dir.join("01 - One.flac").exists(),
            "the only copy stays"
        );
        assert!(provider.save_jobs());
        assert!(
            saved_jobs(storage)[0]["placing"].is_array(),
            "a save while the files move keeps the plan"
        );

        release_tx.send(()).expect("release the move");
        let kept = first.join().expect("the first dismissal").expect("the job");
        assert_eq!(kept["status"], "failed", "the failed move keeps the job");
        assert_eq!(sha_at(&pending_dir.join("01 - One.flac")), sha(&full));
        assert!(provider.get_job("pending").is_some());
        assert!(saved_jobs(storage)[0]["placing"].is_array());
        provider.stop();
    }

    #[tokio::test]
    async fn a_placement_gives_each_file_its_own_name() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let [zero, old_one, new_one, new_two, two_one, two_two] =
            [10, 11, 12, 13, 14, 15].map(track);
        let served = served(&[
            ("Zero.flac", &[&zero]),
            ("One.flac", &[&old_one, &new_one, &two_one]),
            ("One (2).flac", &[&new_two, &two_two]),
        ]);
        let moves = Arc::new(Moves::default());
        let first = plugin(storage, &moves, &served, rename_move());
        mirror_album(&first, &["Zero.flac", "One.flac"])
            .await
            .expect("first mirror");
        mirror_album(&first, &["One.flac", "One (2).flac"])
            .await
            .expect("second mirror");
        assert_eq!(
            staged_shas(storage),
            sorted_shas(&[&zero, &old_one, &new_one, &new_two]),
            "every copy kept"
        );

        // The same album again, and the process stops after the plan is saved, before any file moves.
        moves.stop.store(true, Ordering::SeqCst);
        mirror_album(&first, &["One.flac", "One (2).flac"])
            .await
            .expect_err("the move stopped");
        first.stop();
        let second = plugin(storage, &Arc::default(), &served, rename_move());
        assert_eq!(
            staged_shas(storage),
            sorted_shas(&[&zero, &old_one, &new_one, &new_two, &two_one, &two_two]),
            "the restart placed both files, each under its own name"
        );
        second.stop();
    }

    /// A restart with an empty mount folder for the plan's import folder (an unmounted drive, its
    /// album folder missing) places nothing there and keeps the plan and the download, until the
    /// folder holds any entry.
    #[tokio::test]
    async fn a_plan_waits_while_its_import_folder_is_an_empty_mount_folder() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = root.path().join("watch");
        std::fs::create_dir(&watch).expect("empty mount folder");
        let full = track(82);
        let (mut entry, work_dir) = job_fixture(
            storage,
            "mount",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        plain(storage).stop();
        assert!(names(&watch).is_empty(), "nothing went to the mount folder");
        let saved = &saved_jobs(storage)[0];
        assert!(saved["placing"].is_array(), "the plan stays");
        let error = saved["error"].as_str().unwrap_or_default();
        assert!(error.contains("is not available"), "{error}");
        assert_eq!(sha_at(&work_dir.join("01 - One.flac")), sha(&full));

        // The drive is mounted: its folder holds something.
        std::fs::write(watch.join("library.txt"), "").expect("library entry");
        plain(storage).stop();
        let album = watch.join("Artist/Album");
        assert_eq!(sha_at(&album.join("01 - One.flac")), sha(&full));
        assert_eq!(listed(&album), ["01 - One.flac"]);
        assert_eq!(saved_jobs(storage)[0].get("placing"), None);
    }

    /// The host takes a writable empty mount folder (an unmounted drive) as the import folder: a
    /// restart places nothing there while the album folder of the plan is missing, and keeps the
    /// plan and the download until the folder holds any entry.
    #[tokio::test]
    async fn a_plan_waits_while_the_current_import_folder_is_an_empty_mount_folder() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = resolve(&root.path().join("watch"));
        std::fs::create_dir(&watch).expect("empty mount folder");
        let full = track(83);
        let (mut entry, work_dir) = job_fixture(
            storage,
            "current",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        plain_at(storage, &watch).stop();
        assert!(names(&watch).is_empty(), "nothing went to the mount folder");
        let saved = &saved_jobs(storage)[0];
        assert!(saved["placing"].is_array(), "the plan stays");
        let error = saved["error"].as_str().unwrap_or_default();
        assert!(error.contains("is not available"), "{error}");
        assert_eq!(sha_at(&work_dir.join("01 - One.flac")), sha(&full));

        // The drive is mounted: its folder holds something.
        std::fs::write(watch.join("library.txt"), "").expect("library entry");
        plain_at(storage, &watch).stop();
        let album = watch.join("Artist/Album");
        assert_eq!(sha_at(&album.join("01 - One.flac")), sha(&full));
        assert_eq!(saved_jobs(storage)[0].get("placing"), None);
    }

    /// The current import folder can go after the start (an unmounted drive): a restart and a
    /// dismissal wait and make no folder there, and the dismissal places the plan once the folder
    /// is back.
    #[tokio::test]
    async fn a_plan_waits_while_the_current_import_folder_is_gone_after_the_start() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = resolve(&root.path().join("watch"));
        let full = track(85);
        let (mut entry, work_dir) = job_fixture(
            storage,
            "gone",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        let first = plain_at(storage, &watch);
        assert!(!watch.exists(), "the restart made no import folder");

        let kept = first.cancel_job("gone").expect("job");
        assert_eq!(kept["status"], "failed", "the dismissal kept the job");
        let error = kept["error"].as_str().unwrap_or_default();
        assert!(error.contains("is not available"), "{error}");
        assert!(!watch.exists(), "the dismissal made no import folder");
        assert_eq!(sha_at(&work_dir.join("01 - One.flac")), sha(&full));

        // The drive is back: its folder holds something.
        std::fs::create_dir(&watch).expect("watch");
        std::fs::write(watch.join("library.txt"), "").expect("library entry");
        assert_eq!(first.cancel_job("gone").expect("job")["status"], "removed");
        assert_eq!(
            sha_at(&watch.join("Artist/Album/01 - One.flac")),
            sha(&full)
        );
        first.stop();
    }

    /// The storage's own `staging` folder is never a mount: a plan for it places even while it
    /// is empty and the import folder is another one.
    #[tokio::test]
    async fn an_empty_storage_staging_folder_still_takes_its_plan() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let staging = resolve(&storage.join("staging"));
        std::fs::create_dir(&staging).expect("empty staging folder");
        let watch = storage.join("watch");
        std::fs::create_dir(&watch).expect("import folder");
        std::fs::write(watch.join("library.txt"), "").expect("library entry");
        let full = track(84);
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "own",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(staging.to_string_lossy());
        write_jobs(storage, &[&entry]);
        plain_at(storage, &watch).stop();
        let placed = staging.join("Artist/Album/01 - One.flac");
        assert!(
            placed.exists(),
            "the plan placed into the storage's staging folder"
        );
        assert_eq!(sha_at(&placed), sha(&full));
        assert_eq!(saved_jobs(storage)[0].get("placing"), None);
    }

    /// An unmounted drive can leave an empty mount folder: a temp folder that is not found there
    /// is not proven gone, so the restart keeps its record.
    #[tokio::test]
    async fn an_empty_mount_folder_keeps_the_record_of_a_temp_folder() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = root.path().join("watch");
        std::fs::create_dir(&watch).expect("empty mount folder");
        let part = watch.join(".slsk-part-Abc123");
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "unmounted",
            "failed",
            0,
            &[("01 - One.flac", &track(80))],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            Some((&part, "token")),
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        plain(storage).stop();
        assert_eq!(
            saved_jobs(storage)[0].get("partDir"),
            Some(&json!({ "dir": part.to_string_lossy(), "token": "token" })),
            "the record of the temp folder stays"
        );
    }

    /// The temp folder that a stopped copy left goes before the placement is tried again: its
    /// part copy could take the room that the new copy needs.
    #[tokio::test]
    async fn a_stopped_copys_temp_folder_goes_before_the_placement_is_tried_again() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let staging = storage.join("staging");
        let part = staging.join(".slsk-part-Abc123");
        std::fs::create_dir_all(&part).expect("temp folder");
        std::fs::write(part.join(PART_OWNER), "token").expect("owner");
        std::fs::write(part.join(PART_FILE), b"half a copy").expect("part copy");
        let full = track(81);
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "stopped",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            Some((&part, "token")),
        );
        entry["placing"][0]["root"] = json!(resolve(&staging).to_string_lossy());
        write_jobs(storage, &[&entry]);
        let seen: Arc<Mutex<Vec<bool>>> = Arc::default();
        let watching: MoveFile = Arc::new({
            let (seen, part) = (seen.clone(), part.clone());
            move |from, to, _part_dir| {
                seen.lock().expect("seen").push(part.exists());
                std::fs::rename(from, to)
            }
        });
        plugin(storage, &Arc::default(), &served(&[]), watching).stop();
        assert_eq!(
            *seen.lock().expect("seen"),
            [false],
            "the old temp folder was gone when the move ran"
        );
        assert_eq!(
            sha_at(&staging.join("Artist/Album/01 - One.flac")),
            sha(&full)
        );
        assert_eq!(saved_jobs(storage)[0].get("partDir"), None);
    }

    /// A restart that finishes a plan saves the record of its new temp folder before it copies
    /// into it: a stop in the middle of that copy leaves a part copy that the next restart removes
    /// before it places the file.
    #[tokio::test]
    async fn a_recovery_stopped_in_the_middle_of_a_copy_leaves_a_part_copy_the_next_restart_removes()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let staging = storage.join("staging");
        let jobs_file = storage.join(JOBS_FILENAME);
        let full = track(86);
        let (entry, _work_dir) = job_fixture(
            storage,
            "stopped",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        write_jobs(storage, &[&entry]);
        // The process stops while it copies: the job list and the temp folder stay as they are at
        // that moment.
        let stop: Arc<Mutex<Option<(PathBuf, String)>>> = Arc::default();
        let stopping: MoveFile = Arc::new({
            let (stop, jobs_file, half) = (stop.clone(), jobs_file.clone(), full[..10].to_vec());
            move |_from, _to, part_dir| {
                std::fs::write(part_dir.join(PART_FILE), &half)?;
                let jobs = std::fs::read_to_string(&jobs_file)?;
                *stop.lock().expect("stop") = Some((part_dir.to_path_buf(), jobs));
                Err(std::io::Error::other("the process stopped"))
            }
        });
        plugin(storage, &Arc::default(), &served(&[]), stopping).stop();
        let (part, jobs) = stop
            .lock()
            .expect("stop")
            .clone()
            .expect("the recovery copied");
        let saved: Value = serde_json::from_str(&jobs).expect("json");
        let record = &saved["jobs"][0]["partDir"];
        assert_eq!(
            record["dir"].as_str(),
            Some(part.to_string_lossy().as_ref()),
            "the temp folder was on the job list before the copy"
        );
        std::fs::write(&jobs_file, &jobs).expect("jobs file");
        std::fs::create_dir_all(&part).expect("temp folder");
        std::fs::write(
            part.join(PART_OWNER),
            record["token"].as_str().expect("token"),
        )
        .expect("owner");
        std::fs::write(part.join(PART_FILE), &full[..10]).expect("part copy");

        let seen: Arc<Mutex<Vec<bool>>> = Arc::default();
        let watching: MoveFile = Arc::new({
            let (seen, part) = (seen.clone(), part.clone());
            move |from, to, _part_dir| {
                seen.lock().expect("seen").push(part.exists());
                std::fs::rename(from, to)
            }
        });
        plugin(storage, &Arc::default(), &served(&[]), watching).stop();
        assert_eq!(
            *seen.lock().expect("seen"),
            [false],
            "the part copy was gone when the move ran"
        );
        assert_eq!(
            sha_at(&staging.join("Artist/Album/01 - One.flac")),
            sha(&full)
        );
        assert_eq!(part_dirs(&staging), Vec::<String>::new());
        assert_eq!(saved_jobs(storage)[0].get("partDir"), None);
    }

    /// A plan from before plans named their import folder takes the one that its recovery places
    /// into, saved with the record of the temp folder: a later start that falls back to another
    /// folder while the drive is offline keeps both, and once the drive is back a start removes
    /// the part copy and places the file there.
    #[tokio::test]
    async fn a_recovery_of_a_plan_without_its_import_folder_saves_that_folder_with_its_temp_folder()
    {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = storage.join("watch");
        let offline = storage.join("watch-offline");
        let jobs_file = storage.join(JOBS_FILENAME);
        let full = track(87);
        std::fs::create_dir_all(&watch).expect("watch");
        std::fs::write(watch.join("library.txt"), "the library").expect("library");
        let (entry, work_dir) = job_fixture(
            storage,
            "legacy",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        write_jobs(storage, &[&entry]);
        // The process stops while it copies: the job list and the temp folder stay as they are at
        // that moment.
        let stop: Arc<Mutex<Option<(PathBuf, String)>>> = Arc::default();
        let stopping: MoveFile = Arc::new({
            let (stop, jobs_file, half) = (stop.clone(), jobs_file.clone(), full[..10].to_vec());
            move |_from, _to, part_dir| {
                std::fs::write(part_dir.join(PART_FILE), &half)?;
                let jobs = std::fs::read_to_string(&jobs_file)?;
                *stop.lock().expect("stop") = Some((part_dir.to_path_buf(), jobs));
                Err(std::io::Error::other("the process stopped"))
            }
        });
        let mut options = Options::new(
            storage.to_string_lossy(),
            Some(Arc::new(ServingBackend(served(&[])))),
            Arc::new(OsRandom),
            Arc::new(|| NOW),
        );
        options.user = "tester".into();
        options.pass = "secret".into();
        options.durable = true;
        options.staging_root = Some(watch.to_string_lossy().into_owned());
        options.move_file = stopping;
        Provider::new(options).stop();
        let (part, jobs) = stop
            .lock()
            .expect("stop")
            .clone()
            .expect("the recovery copied");
        let saved: Value = serde_json::from_str(&jobs).expect("json");
        let saved = &saved["jobs"][0];
        assert_eq!(
            saved["placing"][0]["root"].as_str(),
            Some(resolve(&watch).to_string_lossy().as_ref()),
            "the plan names the folder it places into"
        );
        assert_eq!(
            saved["partDir"]["dir"].as_str(),
            Some(part.to_string_lossy().as_ref()),
            "the temp folder was on the job list before the copy"
        );
        std::fs::write(&jobs_file, &jobs).expect("jobs file");
        std::fs::create_dir_all(&part).expect("temp folder");
        std::fs::write(
            part.join(PART_OWNER),
            saved["partDir"]["token"].as_str().expect("token"),
        )
        .expect("owner");
        std::fs::write(part.join(PART_FILE), &full[..10]).expect("part copy");

        // The drive is offline: the start falls back to the storage's own folder.
        std::fs::rename(&watch, &offline).expect("offline");
        plain(storage).stop();
        let waiting = &saved_jobs(storage)[0];
        assert_eq!(
            waiting["partDir"], saved["partDir"],
            "the record of the temp folder stays"
        );
        assert!(waiting["placing"].is_array(), "the plan stays");
        assert_eq!(
            sha_at(&work_dir.join("01 - One.flac")),
            sha(&full),
            "the download stays"
        );
        assert!(
            !storage.join("staging/Artist").exists(),
            "nothing went to the fallback folder"
        );

        // The drive is back; the start still falls back, and the plan's own folder is used.
        std::fs::rename(&offline, &watch).expect("back");
        plain(storage).stop();
        assert!(!part.exists(), "the temp folder and its copy are gone");
        assert_eq!(
            sha_at(&watch.join("Artist/Album/01 - One.flac")),
            sha(&full)
        );
        let placed = &saved_jobs(storage)[0];
        assert_eq!(placed.get("partDir"), None);
        assert_eq!(placed.get("placing"), None);
    }

    /// The steps where a placement can stop, in order, for each move: a rename (one file system)
    /// or a move across file systems ([`move_into_place`]: a copy into the temp folder, a rename
    /// onto the album folder, then the source goes). A source that does not go (`EACCES`) fails
    /// that placement, which then ends; one that keeps failing (`EBUSY`) fails the next start's
    /// placement too, until the drive is back. Only a clip has a sidecar: "after the sidecar" is a
    /// step of a clip's placement.
    const STOPS: [(&str, &[&str]); 2] = [
        (
            "rename",
            &[
                "before the record",
                "after the record",
                "before the copy",
                "mid-copy",
                "after the move",
                "after the sidecar",
                "after the list",
                "after the note removal",
                "before the last save",
                "after the last save",
            ],
        ),
        (
            "copy",
            &[
                "mid-copy",
                "after the fsync",
                "after the copy",
                "after the rename",
                "after the source removal",
                "source removal fails",
                "source removal keeps failing",
                "after the move",
                "after the sidecar",
                "after the list",
                "after the note removal",
                "before the last save",
                "after the last save",
            ],
        ),
    ];

    /// The sidecar of a clip: its id and title, which the import reads.
    const CLIP_SIDECAR: &str = r#"{"id":"yt:clip1","title":"Artist - Clip"}"#;

    /// Whether `file` has the sidecar `CLIP_SIDECAR`, with its id and title.
    fn has_clip_sidecar(file: &Path) -> bool {
        let mut path = file.as_os_str().to_owned();
        path.push(".json");
        std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .zip(serde_json::from_str::<Value>(CLIP_SIDECAR).ok())
            .is_some_and(|(found, clip)| found == clip)
    }

    /// Copies the files and folders of `from` into `to`.
    fn copy_tree(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).expect("copy folder");
        for entry in std::fs::read_dir(from).expect("read dir") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("file type").is_dir() {
                copy_tree(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).expect("copy");
            }
        }
    }

    /// Every file under `dir`; none when it is not there.
    fn files_under(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return out;
        };
        for entry in entries {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                out.extend(files_under(&path));
            } else {
                out.push(path);
            }
        }
        out
    }

    fn set_mode(path: &Path, mode: u32) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
        }
        #[cfg(not(unix))]
        {
            let mut permissions = std::fs::metadata(path).expect("metadata").permissions();
            permissions.set_readonly(mode & 0o200 == 0);
            std::fs::set_permissions(path, permissions).expect("chmod");
        }
    }

    /// Whether a folder without permissions is unreadable here (not as root, not off Unix).
    fn can_lock() -> bool {
        if !cfg!(unix) {
            return false;
        }
        let probe = tempfile::tempdir().expect("tempdir");
        set_mode(probe.path(), 0);
        let locked = std::fs::read_dir(probe.path()).is_err();
        set_mode(probe.path(), 0o755);
        locked
    }

    /// Makes the download folder of `download` writable again, if it is still there.
    fn allow_removals(download: &Path) {
        if let Some(dir) = download.parent().filter(|dir| dir.exists()) {
            set_mode(dir, 0o755);
        }
    }

    /// A durable provider whose import folder is `root`, with the move `move_file`.
    fn start_at(storage: &Path, root: &Path, move_file: MoveFile) -> Provider {
        let mut options = Options::new(
            storage.to_string_lossy(),
            Some(Arc::new(ServingBackend(served(&[])))),
            Arc::new(OsRandom),
            Arc::new(|| NOW),
        );
        options.user = "tester".into();
        options.pass = "secret".into();
        options.durable = true;
        options.staging_root = Some(root.to_string_lossy().into_owned());
        options.move_file = move_file;
        Provider::new(options)
    }

    /// Where the stopping placement is, and the snapshot it takes at `stop_at`.
    #[derive(Default)]
    struct Stage {
        taken: bool,
        moved: bool,
        recorded: bool,
        last: bool,
        at: Option<&'static str>,
    }

    struct Snapshot {
        storage: PathBuf,
        copy: PathBuf,
        stop_at: &'static str,
    }

    impl Snapshot {
        /// Takes the snapshot at `at`; answers whether it did.
        fn take(&self, stage: &mut Stage, at: &str) -> bool {
            if at != self.stop_at || stage.taken {
                return false;
            }
            stage.taken = true;
            copy_tree(&self.storage, &self.copy);
            true
        }

        /// Where `path` of the storage is in the snapshot: there a test makes the files of a
        /// moment between two calls that it sees.
        fn at(&self, path: &Path) -> PathBuf {
            self.copy
                .join(path.strip_prefix(&self.storage).expect("in the storage"))
        }
    }

    /// One cell of the placement matrix, after the stop.
    struct MatrixCell {
        jobs_file: PathBuf,
        watch: PathBuf,
        offline: PathBuf,
        staging: PathBuf,
        download: PathBuf,
        full: String,
        drive: &'static str,
        home_is_watch: bool,
        /// The move of the later starts.
        move_file: MoveFile,
        /// The move and the stop of the stopping placement.
        mode: &'static str,
        stop_at: &'static str,
        /// The plan places a clip, with its sidecar.
        clip: bool,
    }

    macro_rules! rule {
        ($cond:expr, $($message:tt)+) => {
            if !$cond {
                return Err(format!($($message)+));
            }
        };
    }

    impl MatrixCell {
        /// The start with the drive in its state (and a dismissal), then the drive is back.
        fn follow(&self, kind: &str, storage: &Path) -> Result<(), String> {
            self.down();
            let first_root = if self.drive == "up" || self.drive == "empty mount" {
                &self.watch
            } else {
                &self.staging
            };
            let first = start_at(storage, first_root, self.move_file.clone());
            if kind == "dismissal" {
                first.cancel_job("cell");
            }
            self.check(
                &format!("the start with the drive {}", self.drive),
                (self.drive == "up" || !self.home_is_watch) && !self.refusing(),
            )?;
            if kind == "dismissal" {
                self.back()?;
                first.cancel_job("cell");
                self.check("the dismissal once the drive is back", true)?;
            }
            first.stop();
            if kind == "restart" {
                self.back()?;
            }
            start_at(storage, &self.watch, self.move_file.clone()).stop();
            self.check("the start once the drive is back", true)
        }

        fn down(&self) {
            match self.drive {
                "up" => {}
                "unreadable" => set_mode(&self.watch, 0),
                drive => {
                    std::fs::rename(&self.watch, &self.offline).expect("offline");
                    if drive == "empty mount" {
                        std::fs::create_dir(&self.watch).expect("empty mount");
                    }
                }
            }
        }

        /// The download folder is read-only: no file in it can be removed.
        fn refusing(&self) -> bool {
            self.download.parent().is_some_and(|dir| {
                std::fs::metadata(dir).is_ok_and(|meta| meta.permissions().readonly())
            })
        }

        fn back(&self) -> Result<(), String> {
            allow_removals(&self.download);
            match self.drive {
                "up" => {}
                "unreadable" => set_mode(&self.watch, 0o755),
                drive => {
                    if drive == "empty mount" {
                        std::fs::remove_dir(&self.watch).map_err(|error| error.to_string())?;
                    }
                    std::fs::rename(&self.offline, &self.watch)
                        .map_err(|error| error.to_string())?;
                }
            }
            Ok(())
        }

        fn check(&self, phase: &str, placed: bool) -> Result<(), String> {
            let locked = self.drive == "unreadable"
                && self.watch.exists()
                && std::fs::read_dir(&self.watch).is_err();
            if locked {
                set_mode(&self.watch, 0o755);
            }
            let kept = self.rules(phase, placed);
            if locked {
                set_mode(&self.watch, 0);
            }
            kept
        }

        fn rules(&self, phase: &str, placed: bool) -> Result<(), String> {
            let saved = std::fs::read_to_string(&self.jobs_file)
                .ok()
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .and_then(|list| {
                    list["jobs"]
                        .as_array()?
                        .iter()
                        .find(|job| job["id"] == "cell")
                        .cloned()
                });
            let field = |name: &str| {
                saved
                    .as_ref()
                    .and_then(|job| job.get(name))
                    .filter(|value| !value.is_null())
                    .cloned()
            };
            let disk = if self.offline.exists() {
                &self.offline
            } else {
                &self.watch
            };
            // I1
            for (dir, named) in [(disk, &self.watch), (&self.staging, &self.staging)] {
                let found: Vec<String> = std::fs::read_dir(dir)
                    .map(|entries| {
                        entries
                            .map(|entry| {
                                entry
                                    .expect("entry")
                                    .file_name()
                                    .to_string_lossy()
                                    .into_owned()
                            })
                            .filter(|name| name.starts_with(PART_DIR_PREFIX))
                            .collect()
                    })
                    .unwrap_or_default();
                for name in found {
                    let record = field("partDir");
                    rule!(
                        record.as_ref().and_then(|record| record["dir"].as_str())
                            == Some(named.join(&name).to_string_lossy().as_ref()),
                        "{phase}: I1 {name} has its record"
                    );
                }
            }
            // I2
            let flacs = |dir: &Path| -> Vec<PathBuf> {
                files_under(dir)
                    .into_iter()
                    .filter(|path| {
                        let path = path.to_string_lossy();
                        path.ends_with(".flac") && !path.contains(PART_DIR_PREFIX)
                    })
                    .collect()
            };
            let outside = if self.home_is_watch {
                files_under(&self.staging)
            } else {
                flacs(disk)
            };
            rule!(
                outside.is_empty(),
                "{phase}: I2 nothing outside the plan's import folder: {outside:?}"
            );
            if *disk == self.offline && self.drive != "empty mount" {
                rule!(
                    !self.watch.exists(),
                    "{phase}: I2 no folder where the drive was"
                );
            }
            if *disk == self.offline && self.drive == "empty mount" {
                rule!(
                    names(&self.watch).is_empty(),
                    "{phase}: I2 nothing in the empty mount"
                );
            }
            // I3
            let home = if self.home_is_watch {
                disk
            } else {
                &self.staging
            };
            let copies: Vec<(PathBuf, String)> = flacs(home)
                .into_iter()
                .map(|path| {
                    let bytes = std::fs::read(&path).expect("copy");
                    let relative = path
                        .strip_prefix(home)
                        .expect("in the folder")
                        .to_path_buf();
                    (relative, sha(&bytes))
                })
                .collect();
            if !copies.iter().any(|(_, hash)| *hash == self.full) {
                rule!(
                    field("placing").is_some_and(|plan| plan.is_array()),
                    "{phase}: I3 the plan stays"
                );
                rule!(
                    std::fs::read(&self.download).is_ok_and(|bytes| sha(&bytes) == self.full),
                    "{phase}: I3 the download stays"
                );
            }
            // I4
            if placed {
                rule!(
                    copies
                        == [(
                            PathBuf::from("Artist/Album/01 - One.flac"),
                            self.full.clone()
                        )],
                    "{phase}: I4 the track is placed once: {copies:?}"
                );
                let parts: Vec<PathBuf> = files_under(disk)
                    .into_iter()
                    .chain(files_under(&self.staging))
                    .filter(|path| {
                        path.to_string_lossy().contains(PART_DIR_PREFIX)
                            || path.file_name().is_some_and(|name| name == PART_FILE)
                    })
                    .collect();
                rule!(
                    parts.is_empty(),
                    "{phase}: I4 no part copy is left: {parts:?}"
                );
                // The snapshot copies every file, so no file keeps its inode: after a rename, only
                // the plan's identity (`dev:ino`) proves which file at the planned name is the
                // download, and that proof cannot hold across the snapshot.
                // `a_restart_that_stops_after_a_rename_lists_the_file_that_it_moved` covers that
                // stop; `a_clip_whose_first_placement_stops_at_any_step_keeps_its_id_and_title_after_a_restart`
                // stops after a rename and its sidecar with the inodes kept.
                if self.mode == "copy"
                    || (self.stop_at != "after the move" && self.stop_at != "after the sidecar")
                {
                    let listed = std::fs::read(home.join("Artist/Album").join(MIRRORED_LIST))
                        .ok()
                        .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
                        .unwrap_or_default();
                    rule!(
                        listed == ["01 - One.flac"],
                        "{phase}: I4 the track is on the list of mirrored files: {listed:?}"
                    );
                    rule!(
                        !self.clip || has_clip_sidecar(&home.join("Artist/Album/01 - One.flac")),
                        "{phase}: I4 the clip keeps its id and title"
                    );
                }
                rule!(
                    self.download.parent().is_some_and(|dir| !dir.exists()),
                    "{phase}: I4 the download folder is gone"
                );
                rule!(field("placing").is_none(), "{phase}: I4 the plan is done");
                rule!(
                    field("partDir").is_none(),
                    "{phase}: I4 the temp folder record is done"
                );
            }
            Ok(())
        }
    }

    /// Runs one cell: a placement of `kind` stops at `stop_at`; the next start meets the drive
    /// `drive`; later the drive is back. Answers the first rule it breaks.
    fn placement_cell(
        kind: &str,
        mode: &str,
        stop_at: &'static str,
        drive: &'static str,
        clip: bool,
    ) -> Result<(), String> {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let snapshot_dir = tempfile::tempdir().expect("tempdir");
        let watch = storage.join("watch");
        let offline = storage.join("watch-offline");
        let staging = storage.join("staging");
        let full = track(88);
        let legacy = drive == "legacy";
        std::fs::create_dir_all(&watch).expect("watch");
        std::fs::write(watch.join("library.txt"), "the library").expect("library");
        let (mut entry, work_dir) = job_fixture(
            storage,
            "cell",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        if !legacy {
            entry["placing"][0]["root"] = json!(resolve(&watch).to_string_lossy());
        }
        if clip {
            entry["placing"][0]["sidecar"] = json!(CLIP_SIDECAR);
        }
        write_jobs(storage, &[&entry]);

        // The stopping placement. The process stops at `stop_at`: the files stay as they are at
        // that moment.
        let snapshot = Arc::new(Snapshot {
            storage: storage.to_path_buf(),
            copy: snapshot_dir.path().join("storage"),
            stop_at,
        });
        let stage: Arc<Mutex<Stage>> = Arc::default();
        let renaming: MoveFile = Arc::new({
            let (snapshot, stage, half) = (snapshot.clone(), stage.clone(), full[..10].to_vec());
            move |from, to, part_dir| {
                let mut stage = stage.lock().expect("stage");
                snapshot.take(&mut stage, "before the copy");
                std::fs::write(part_dir.join(PART_FILE), &half)?;
                snapshot.take(&mut stage, "mid-copy");
                std::fs::remove_file(part_dir.join(PART_FILE))?;
                std::fs::rename(from, to)?;
                stage.moved = true;
                snapshot.take(&mut stage, "after the move");
                Ok(())
            }
        });
        let copying: MoveFile = Arc::new({
            let (snapshot, stage, half) = (snapshot.clone(), stage.clone(), full[..10].to_vec());
            move |from, to, part_dir| {
                let copy = |_: &Path, _: &Path| {
                    let mut stage = stage.lock().expect("stage");
                    if snapshot.take(&mut stage, "mid-copy") {
                        std::fs::write(snapshot.at(&part_dir.join(PART_FILE)), &half)?;
                    }
                    Err(std::io::ErrorKind::CrossesDevices.into())
                };
                move_with_publish(from, to, part_dir, &copy, &|a, b| {
                    let mut stage = stage.lock().expect("stage");
                    snapshot.take(&mut stage, "after the copy");
                    publish_copy(a, b)?;
                    snapshot.take(&mut stage, "after the rename");
                    if snapshot.take(&mut stage, "after the source removal") {
                        std::fs::remove_file(snapshot.at(from))?;
                    }
                    Ok(())
                })?;
                let mut stage = stage.lock().expect("stage");
                stage.moved = true;
                snapshot.take(&mut stage, "after the move");
                Ok(())
            }
        });
        let (stopping, later) = if mode == "copy" {
            let later: MoveFile = Arc::new(|from, to, part_dir| {
                move_into_place(from, to, part_dir, &cross_device_rename)
            });
            (copying, later)
        } else {
            (renaming, rename_move())
        };
        if kind == "dismissal" {
            std::fs::rename(&watch, &offline).expect("offline");
        }
        // A source that cannot be removed, as a real one: its download folder is read-only, so
        // neither the move nor the job's cleanup can remove it.
        let download = work_dir.join("01 - One.flac");
        if stop_at.starts_with("source removal") {
            set_mode(&work_dir, 0o555);
        }
        // The steps after the move that the placement itself takes: the copy on the disk, the
        // list of mirrored files, the note that goes.
        PLACE_STEPS.set(Some(Box::new({
            let (snapshot, stage) = (snapshot.clone(), stage.clone());
            move |at: &str| {
                snapshot.take(&mut stage.lock().expect("stage"), at);
            }
        })));
        WATCH_SAVES.set(Some(Box::new({
            let (snapshot, stage) = (snapshot.clone(), stage.clone());
            move |bytes: &[u8], written: bool| {
                let mut stage = stage.lock().expect("stage");
                if written {
                    if let Some(at) = stage.at.take() {
                        snapshot.take(&mut stage, &format!("after the {at}"));
                    }
                    return;
                }
                let job = serde_json::from_slice::<Value>(bytes)
                    .ok()
                    .and_then(|list| {
                        list["jobs"]
                            .as_array()?
                            .iter()
                            .find(|job| job["id"] == "cell")
                            .cloned()
                    });
                let has = |name: &str| {
                    job.as_ref()
                        .and_then(|job| job.get(name))
                        .is_some_and(|value| !value.is_null())
                };
                stage.at = if !stage.recorded && has("partDir") {
                    stage.recorded = true;
                    Some("record")
                } else if stage.moved && !stage.last && !has("placing") {
                    stage.last = true;
                    Some("last save")
                } else {
                    None
                };
                if let Some(at) = stage.at {
                    snapshot.take(&mut stage, &format!("before the {at}"));
                }
            }
        })));
        if kind == "restart" {
            start_at(storage, &watch, stopping).stop();
        } else {
            // The start meets no import folder and waits; the drive is back, and the dismissal
            // places.
            let run = start_at(storage, &watch, stopping);
            std::fs::rename(&offline, &watch).expect("back");
            run.cancel_job("cell");
            run.stop();
        }
        WATCH_SAVES.set(None);
        PLACE_STEPS.set(None);
        {
            // A failed removal stops nothing: the files are as the placement left them.
            let mut stage = stage.lock().expect("stage");
            snapshot.take(&mut stage, "source removal fails");
            snapshot.take(&mut stage, "source removal keeps failing");
        }
        rule!(
            stage.lock().expect("stage").taken,
            "the placement reached \"{stop_at}\""
        );
        allow_removals(&download);
        std::fs::remove_dir_all(storage).expect("clear");
        copy_tree(&snapshot.copy, storage);
        if stop_at == "source removal keeps failing" {
            set_mode(&work_dir, 0o555);
        }

        let cell = MatrixCell {
            jobs_file: storage.join(JOBS_FILENAME),
            watch: watch.clone(),
            offline: offline.clone(),
            staging: staging.clone(),
            download,
            full: sha(&full),
            drive,
            home_is_watch: !(legacy && stop_at == "before the record"),
            move_file: later,
            mode: if mode == "copy" { "copy" } else { "rename" },
            stop_at,
            clip,
        };
        let kept = cell.follow(kind, storage);
        allow_removals(&cell.download);
        for dir in [&watch, &offline] {
            if dir.exists() {
                set_mode(dir, 0o755);
            }
        }
        kept
    }

    /// The placement matrix. A placement (a restart's recovery, or a dismissal) stops at each of
    /// its steps; the next start meets the plan's import folder in each state; later the drive is
    /// back. After every start and dismissal:
    /// (I1) a temp folder in an import folder has its record on the job list;
    /// (I2) nothing lands outside the plan's import folder: nothing in the fallback folder, nothing
    /// in an empty mount, and no folder made where an offline drive was;
    /// (I3) until the track is placed, the job, its plan and its download stay;
    /// (I4) once the drive is back, the track is placed once, its download folder is gone and no
    /// part copy is left; a clip keeps the id and title of its sidecar.
    /// Each row places an album track, and a clip.
    /// A plan saved before plans named their import folder (`legacy`) places into the folder of
    /// the start that recovers it. If the stop came before that folder was saved, the next start,
    /// with the drive offline, falls back and places there.
    #[tokio::test]
    async fn a_placement_that_stops_at_any_step_keeps_the_placement_rules_in_every_state_of_the_drive()
     {
        let locks = can_lock();
        let mut drives = vec!["up", "offline", "empty mount"];
        if locks {
            drives.push("unreadable");
        }
        drives.push("legacy");
        let mut failed = Vec::new();
        let mut table = format!(
            "{:<10}{:<7}{:<8}{:<26}",
            "placement", "item", "move", "stop"
        );
        for drive in &drives {
            table += &format!("{drive:<12}");
        }
        for kind in ["restart", "dismissal"] {
            for item in ["track", "clip"] {
                let clip = item == "clip";
                for (mode, stops) in STOPS {
                    // A source that cannot be removed is a read-only download folder: Unix, not
                    // as root.
                    for &stop_at in stops.iter().filter(|stop| {
                        (locks || !stop.starts_with("source removal"))
                            && (clip || **stop != "after the sidecar")
                    }) {
                        table += &format!("\n{kind:<10}{item:<7}{mode:<8}{stop_at:<26}");
                        for drive in &drives {
                            match placement_cell(kind, mode, stop_at, drive, clip) {
                                Ok(()) => table += &format!("{:<12}", "pass"),
                                Err(broken) => {
                                    table += &format!("{:<12}", "FAIL");
                                    failed.push(format!(
                                        "{kind} / {item} / {mode} / {stop_at} / {drive}: {broken}"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        eprintln!("{table}");
        assert!(
            failed.is_empty(),
            "every cell keeps the rules:\n{}",
            failed.join("\n")
        );
    }

    /// A restart while the drive of the plan's import folder is offline or read-only keeps the
    /// record of the temp folder that a stopped copy left there, and removes it once it can.
    #[tokio::test]
    async fn a_temp_folder_on_an_offline_drive_keeps_its_record() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = root.path().join("watch");
        let part = watch.join(".slsk-part-Abc123");
        let full = track(79);
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "offline",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            Some((&part, "token")),
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        let kept = |why: &str| {
            plain(storage).stop();
            assert_eq!(
                saved_jobs(storage)[0].get("partDir"),
                Some(&json!({ "dir": part.to_string_lossy(), "token": "token" })),
                "{why}: the record of the temp folder stays"
            );
        };

        kept("offline");
        // The drive is back, with the album folder that the placement made, and the temp folder
        // and the copy that the stopped move left.
        std::fs::create_dir_all(watch.join("Artist/Album")).expect("album folder");
        std::fs::create_dir_all(&part).expect("temp folder");
        std::fs::write(part.join(PART_OWNER), "token").expect("owner");
        std::fs::write(part.join(PART_FILE), &full[..10]).expect("part copy");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // A read-only drive: neither folder takes a change.
            for dir in [&part, &watch] {
                std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555))
                    .expect("read-only");
            }
            kept("read-only");
            assert!(part.join(PART_FILE).exists());
            for dir in [&watch, &part] {
                std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755))
                    .expect("writable");
            }
        }

        plain(storage).stop();
        assert!(!part.exists(), "the temp folder and its copy are gone");
        assert_eq!(
            sha_at(&watch.join("Artist/Album/01 - One.flac")),
            sha(&full)
        );
        assert_eq!(saved_jobs(storage)[0].get("partDir"), None);
    }

    /// A restart that sweeps another import folder (the one of the plan is gone or read-only)
    /// keeps the plan and the download until that folder is back, then places the files there.
    #[tokio::test]
    async fn a_plan_for_an_import_folder_that_is_gone_waits_for_it() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = root.path().join("watch");
        let full = track(76);
        let (mut entry, work_dir) = job_fixture(
            storage,
            "away",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(watch.to_string_lossy());
        write_jobs(storage, &[&entry]);
        let waits = |why: &str| {
            let provider = plain(storage);
            provider.stop();
            let saved = &saved_jobs(storage)[0];
            assert!(saved["placing"].is_array(), "{why}: the plan stays");
            assert_eq!(
                sha_at(&work_dir.join("01 - One.flac")),
                sha(&full),
                "{why}: the download stays"
            );
            assert!(
                !storage.join("staging/Artist").exists(),
                "{why}: nothing went to the folder of this start"
            );
            saved["error"].as_str().unwrap_or_default().to_owned()
        };

        let error = waits("gone");
        assert!(error.contains("is not available"), "{error}");
        std::fs::create_dir(&watch).expect("watch");
        // A mounted drive: its folder holds something.
        std::fs::write(watch.join("library.txt"), "").expect("library entry");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&watch, std::fs::Permissions::from_mode(0o555))
                .expect("read-only");
            waits("read-only");
            std::fs::set_permissions(&watch, std::fs::Permissions::from_mode(0o755))
                .expect("writable");
        }

        let back = plain(storage);
        back.stop();
        let album = watch.join("Artist/Album");
        assert_eq!(sha_at(&album.join("01 - One.flac")), sha(&full));
        assert_eq!(listed(&album), ["01 - One.flac"]);
        assert_eq!(saved_jobs(storage)[0].get("placing"), None);
        assert!(!work_dir.exists());
    }

    /// A plan without identities (an earlier version wrote none) whose recovery stops after a
    /// rename and before the next save: the download is gone from the download folder, and only
    /// the identity that the recovery saved with its temp folder shows which file at the planned
    /// name is the download, so the next start puts it on the list of mirrored files.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_that_stops_after_a_rename_lists_the_file_that_it_moved() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let watch = storage.join("watch");
        std::fs::create_dir_all(&watch).expect("watch");
        std::fs::write(watch.join("library.txt"), "the library").expect("library");
        let full = track(89);
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "renamed",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(resolve(&watch).to_string_lossy());
        write_jobs(storage, &[&entry]);
        // The process stops right after the rename: nothing after it runs.
        let stopping: MoveFile = Arc::new(|from, to, _part_dir| {
            std::fs::rename(from, to)?;
            Err(std::io::Error::other("the process stopped"))
        });
        start_at(storage, &watch, stopping).stop();
        start_at(storage, &watch, rename_move()).stop();
        let album = watch.join("Artist/Album");
        let tracks: Vec<String> = names(&album)
            .into_iter()
            .filter(|name| name.ends_with(".flac"))
            .collect();
        assert_eq!(tracks, ["01 - One.flac"]);
        let listed: Vec<String> = serde_json::from_slice(
            &std::fs::read(album.join(MIRRORED_LIST)).expect("the list of mirrored files"),
        )
        .expect("a list");
        assert_eq!(
            listed,
            ["01 - One.flac"],
            "the moved file is on the list of mirrored files"
        );
        assert_eq!(
            saved_jobs(storage)[0].get("placing"),
            None,
            "the plan is done"
        );
    }

    /// A placement whose temp folder cannot be made has set no plan: a restart does not move the
    /// download of a job that a retry may download again.
    #[tokio::test]
    async fn a_placement_whose_temp_folder_fails_keeps_no_plan() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let one = track(77);
        let served = served(&[("01 - One.flac", &[&one])]);
        let first = plugin(storage, &Arc::default(), &served, rename_move());
        REFUSE_PART_DIRS.set(true);
        let error = mirror_album(&first, &["01 - One.flac"])
            .await
            .expect_err("no temp folder");
        REFUSE_PART_DIRS.set(false);
        assert!(error.message.contains("no space left"), "{}", error.message);
        first.stop();
        let saved = &saved_jobs(storage)[0];
        assert_eq!(
            json!([
                saved["status"],
                saved.get("saved").cloned().unwrap_or(json!(false)),
                saved.get("placing").cloned().unwrap_or(Value::Null)
            ]),
            json!(["failed", false, null]),
            "the job keeps no plan and is not marked as saved"
        );

        let second = plugin(storage, &Arc::default(), &served, rename_move());
        second.stop();
        let work_dirs: Vec<String> = names(storage)
            .into_iter()
            .filter(|name| name.starts_with(".slsk-job-"))
            .collect();
        assert_eq!(work_dirs.len(), 1, "the download folder is still there");
        let work_dir = storage.join(&work_dirs[0]);
        let kept: Vec<String> = names(&work_dir)
            .iter()
            .map(|name| sha_at(&work_dir.join(name)))
            .collect();
        assert!(
            kept.contains(&sha(&one)),
            "the restart moved no track of a retryable job"
        );
    }

    /// A plan saved without `saved` (as an earlier version could) still marks its job saved: the
    /// restart places the files, so a retry would download them again.
    #[tokio::test]
    async fn a_restored_plan_is_never_downloaded_again() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let full = track(78);
        let (mut entry, _work_dir) = job_fixture(
            storage,
            "unsaved",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry
            .as_object_mut()
            .expect("entry")
            .remove("saved")
            .expect("saved");
        write_jobs(storage, &[&entry]);
        let provider = plain(storage);
        assert_eq!(
            sha_at(&storage.join("staging/Artist/Album/01 - One.flac")),
            sha(&full),
            "the restart placed the file"
        );
        let view = provider.retry_job("unsaved", None).expect("job");
        provider.stop();
        assert_eq!(view["status"], "failed", "the retry is refused");
        assert_eq!(saved_jobs(storage)[0]["saved"], true);
    }

    #[tokio::test]
    async fn a_placement_whose_plan_cannot_be_saved_moves_no_file_and_a_restart_keeps_the_download()
    {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let (one, two) = (track(70), track(71));
        let served = served(&[("One.flac", &[&one]), ("Two.flac", &[&two])]);
        let moved: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
        let recording: MoveFile = Arc::new({
            let moved = moved.clone();
            move |from, to, _part_dir| {
                moved.lock().expect("moved").push(to.to_path_buf());
                std::fs::rename(from, to)
            }
        });
        let first = plugin(storage, &Arc::default(), &served, recording);
        // Each save of the job list that holds a placement plan fails, as on a full disk; every other save works.
        REFUSE_PLAN_SAVES.set(true);
        let error = mirror_album(&first, &["One.flac", "Two.flac"])
            .await
            .expect_err("the plan was not saved");
        assert!(
            error
                .message
                .contains("could not be saved, so no file was moved"),
            "{}",
            error.message
        );
        assert!(moved.lock().expect("moved").is_empty(), "no file moved");
        // Before any restart: the placement removed its temp folder and its record.
        assert!(
            part_dirs(&storage.join("staging")).is_empty(),
            "the temp folder is gone before a restart"
        );
        assert_eq!(
            saved_jobs(storage)[0]
                .get("partDir")
                .cloned()
                .unwrap_or(Value::Null),
            Value::Null,
            "no temp folder is recorded"
        );
        first.stop();
        REFUSE_PLAN_SAVES.set(false);

        let second = plugin(storage, &Arc::default(), &served, rename_move());
        let work_dirs: Vec<String> = names(storage)
            .into_iter()
            .filter(|name| name.starts_with(".slsk-job-"))
            .collect();
        assert_eq!(work_dirs.len(), 1, "the download folder is still there");
        let work_dir = storage.join(&work_dirs[0]);
        let kept: Vec<String> = names(&work_dir)
            .iter()
            .map(|name| sha_at(&work_dir.join(name)))
            .collect();
        for (name, bytes) in [("one", &one), ("two", &two)] {
            assert!(
                kept.contains(&sha(bytes)),
                "the download of {name} keeps its bytes"
            );
        }
        assert!(
            staged_shas(storage).is_empty(),
            "no track is in an album folder"
        );
        let saved: Vec<Value> = saved_jobs(storage)
            .iter()
            .map(|job| {
                json!([
                    job["status"],
                    job.get("saved").cloned().unwrap_or(json!(false)),
                    job.get("placing").cloned().unwrap_or(Value::Null)
                ])
            })
            .collect();
        assert_eq!(
            saved,
            [json!(["failed", false, null])],
            "the job is kept as failed, with no plan and not marked as saved"
        );
        assert!(
            part_dirs(&storage.join("staging")).is_empty(),
            "the temp folder of the placement is gone"
        );
        second.stop();
    }

    #[tokio::test]
    async fn a_restore_keeps_every_file_it_did_not_put_at_a_planned_name_and_removes_only_its_own_temp_folder()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let [one, two, three, four] = [20, 21, 22, 23].map(track);
        let staging = storage.join("staging");
        let album_dir = staging.join("Artist/Album");
        std::fs::create_dir_all(&album_dir).expect("album");
        // Another file with the same size, a larger file, and a shorter file that holds exactly the start of ours.
        let same_size = track(30);
        let mut larger = track(31);
        larger.extend(std::iter::repeat_n(1u8, 1024));
        let shorter_prefix = three[..1000].to_vec();
        std::fs::write(album_dir.join("One.flac"), &same_size).expect("write");
        std::fs::write(album_dir.join("Two.flac"), &larger).expect("write");
        std::fs::write(album_dir.join("Three.flac"), &shorter_prefix).expect("write");
        // Four.flac moved before the stop, so its download folder no longer has it.
        std::fs::write(album_dir.join("Four.flac"), &four).expect("write");
        // Files of another program under part-copy names, next to a file that still moves and next to one that
        // moved.
        let [foreign_one, foreign_four, foreign_folder] = [40, 41, 42].map(track);
        std::fs::write(named_part(&album_dir, "One.flac"), &foreign_one).expect("write");
        std::fs::write(named_part(&album_dir, "Four.flac"), &foreign_four).expect("write");
        // The temp folder that the job recorded, with its token and a copy that stopped part way. Then two folders
        // with the same kind of name: one that no job recorded, and one that a job recorded but that holds the files
        // of another program.
        let recorded = staging.join(".slsk-part-Ab12Cd");
        let unrecorded = staging.join(".slsk-part-Zz99Yy");
        let replaced = staging.join(".slsk-part-Qr34St");
        for dir in [&recorded, &unrecorded, &replaced] {
            std::fs::create_dir(dir).expect("part dir");
        }
        std::fs::write(recorded.join("owner"), "token-of-the-pending-job").expect("write");
        std::fs::write(recorded.join("part"), &two[..1000]).expect("write");
        std::fs::write(unrecorded.join("part"), &foreign_folder).expect("write");
        std::fs::write(replaced.join("owner"), "another program").expect("write");
        std::fs::write(replaced.join("part"), &foreign_folder).expect("write");
        let plan: Vec<(&str, String)> = ["One.flac", "Two.flac", "Three.flac", "Four.flac"]
            .iter()
            .map(|name| (*name, format!("Artist/Album/{name}")))
            .collect();
        let plan: Vec<(&str, &str)> = plan.iter().map(|(from, to)| (*from, to.as_str())).collect();
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[
                ("One.flac", &one),
                ("Two.flac", &two),
                ("Three.flac", &three),
            ],
            &plan,
            Some((&recorded, "token-of-the-pending-job")),
        );
        let (other, _) = job_fixture(
            storage,
            "other",
            "failed",
            0,
            &[],
            &[],
            Some((&replaced, "token-of-the-other-job")),
        );
        write_jobs(storage, &[&pending, &other]);

        let restored = plain(storage);
        let sha_of = |name: &str| sha_at(&album_dir.join(name));
        assert_eq!(
            sha_of("One.flac"),
            sha(&same_size),
            "a file with the same size keeps its bytes"
        );
        assert_eq!(
            sha_of("One (2).flac"),
            sha(&one),
            "and the download takes a free name"
        );
        assert_eq!(
            sha_of("Two.flac"),
            sha(&larger),
            "a larger file keeps its bytes"
        );
        assert_eq!(sha_of("Two (2).flac"), sha(&two));
        assert_eq!(
            sha_of("Three.flac"),
            sha(&shorter_prefix),
            "a shorter file with the same start keeps its bytes"
        );
        assert_eq!(sha_of("Three (2).flac"), sha(&three));
        assert_eq!(
            sha_of("Four.flac"),
            sha(&four),
            "a file moved before the stop stays"
        );
        for (name, bytes) in [
            (".One.flac.slsk-part", &foreign_one),
            (".Four.flac.slsk-part", &foreign_four),
        ] {
            assert_eq!(
                sha_of(name),
                sha(bytes),
                "{name} of another program keeps its bytes"
            );
        }
        assert!(
            !recorded.exists(),
            "the temp folder that the job recorded was removed"
        );
        for dir in [&unrecorded, &replaced] {
            assert_eq!(
                sha_at(&dir.join("part")),
                sha(&foreign_folder),
                "{} holds no token of a job, so it keeps its files",
                dir.display()
            );
        }
        assert_eq!(sha_at(&replaced.join("owner")), sha(b"another program"));
        assert_eq!(
            part_dirs(&staging),
            [".slsk-part-Qr34St", ".slsk-part-Zz99Yy"],
            "the restore removed the temp folder that it made itself"
        );
        assert!(!album_dir.join("Four (2).flac").exists());
        assert!(
            !pending_dir.exists(),
            "every file moved, so the download folder went"
        );
        restored.stop();
    }

    #[tokio::test]
    async fn the_seven_day_expiry_keeps_a_job_whose_files_are_not_placed_yet_and_still_removes_finished_jobs()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let full = track(1);
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            8 * DAY,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        let (finished, finished_dir) = job_fixture(
            storage,
            "finished",
            "done",
            8 * DAY,
            &[("leftover.part", b"x")],
            &[],
            None,
        );
        write_jobs(storage, &[&pending, &finished]);

        // The first restart cannot move the file: the plan and the only full copy stay.
        let first = failing_moves(storage);
        let ids: Vec<Value> = first
            .list_jobs()
            .iter()
            .map(|job| job["jobId"].clone())
            .collect();
        assert!(
            ids.contains(&json!("pending")),
            "the expiry kept the job that holds the only copy"
        );
        assert!(
            !ids.contains(&json!("finished")),
            "the expiry removed the finished job"
        );
        assert!(!finished_dir.exists(), "and its download folder");
        let error = error_of(&first, "pending");
        assert!(
            error.contains("import folder failed: disk is full"),
            "{error}"
        );
        assert_eq!(
            sha_at(&pending_dir.join("01 - One.flac")),
            sha(&full),
            "the only full copy is kept"
        );
        first.stop();

        // The next restart moves it: every byte reaches the import folder.
        let second = plain(storage);
        let error = error_of(&second, "pending");
        assert!(
            error.contains("closed before the file reached the library"),
            "{error}"
        );
        let placed = storage.join("staging/Artist/Album/01 - One.flac");
        assert_eq!(
            sha_at(&placed),
            sha(&full),
            "the restart placed the file with every byte"
        );
        assert!(
            !pending_dir.exists(),
            "and then removed the empty download folder"
        );
        second.stop();
    }

    #[tokio::test]
    async fn the_job_list_trim_keeps_a_job_whose_files_are_not_placed_yet_and_still_removes_finished_jobs()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let full = track(2);
        // The pending job comes first, so the trim reaches it before any finished job.
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        let finished: Vec<(Value, PathBuf)> = (0..50)
            .map(|i| {
                job_fixture(
                    storage,
                    &format!("finished-{i}"),
                    "failed",
                    0,
                    &[("leftover.part", b"x")],
                    &[],
                    None,
                )
            })
            .collect();
        let mut entries = vec![&pending];
        entries.extend(finished.iter().map(|(entry, _)| entry));
        write_jobs(storage, &entries);

        let first = failing_moves(storage);
        assert_eq!(first.list_jobs().len(), 51);
        // A new mirror trims the job list.
        first
            .mirror(
                &json!({
                    "username": "peer", "title": "Artist - New (2024)", "wait": true,
                    "files": [{ "filename": "Music\\New\\01 - New.flac", "size": 4 }]
                }),
                None,
            )
            .await
            .expect("new mirror");
        let ids: Vec<Value> = first
            .list_jobs()
            .iter()
            .map(|job| job["jobId"].clone())
            .collect();
        assert!(
            ids.contains(&json!("pending")),
            "the trim kept the job that holds the only copy"
        );
        let trimmed: Vec<&(Value, PathBuf)> = finished
            .iter()
            .filter(|(entry, _)| !ids.contains(&entry["id"]))
            .collect();
        assert!(!trimmed.is_empty(), "the trim removed finished jobs");
        for (_, dir) in trimmed {
            assert!(!dir.exists(), "and their download folders");
        }
        assert_eq!(
            sha_at(&pending_dir.join("01 - One.flac")),
            sha(&full),
            "the only full copy is kept"
        );
        first.stop();

        let second = plain(storage);
        assert!(
            second.get_job("pending").is_some(),
            "the job is still in the saved job list"
        );
        let placed = storage.join("staging/Artist/Album/01 - One.flac");
        assert_eq!(
            sha_at(&placed),
            sha(&full),
            "the restart placed the file with every byte"
        );
        second.stop();
    }

    #[test]
    fn a_move_between_file_systems_copies_through_its_own_temp_folder_and_never_replaces_a_file() {
        let root = tempfile::tempdir().expect("tempdir");
        let root = root.path();
        let from = root.join(".slsk-job-x/One.flac");
        let album_dir = root.join("Album");
        std::fs::create_dir(from.parent().expect("part folder")).expect("work dir");
        std::fs::create_dir(&album_dir).expect("album");
        let part_dir = root.join(".slsk-part-x1Y2z3");
        std::fs::create_dir(&part_dir).expect("part dir");
        let [ours, other, held] = [50, 51, 52].map(track);
        std::fs::write(&from, &ours).expect("write");
        std::fs::write(named_part(&album_dir, "One.flac"), &other).expect("write");
        std::fs::write(album_dir.join("Two.flac"), &held).expect("write");

        move_into_place(
            &from,
            &album_dir.join("One.flac"),
            &part_dir,
            &cross_device_rename,
        )
        .expect("moved");
        assert_eq!(
            sha_at(&album_dir.join("One.flac")),
            sha(&ours),
            "the copy arrived whole"
        );
        assert_eq!(
            sha_at(&named_part(&album_dir, "One.flac")),
            sha(&other),
            "a file of another program under the part-copy name keeps its bytes"
        );
        assert!(!from.exists(), "the download moved");
        assert_eq!(
            names(&part_dir),
            [PART_INTO],
            "its note stays until the file is on the list of mirrored files"
        );
        list_placed(&album_dir, "One.flac".to_owned(), &part_dir).expect("listed");
        assert!(names(&part_dir).is_empty(), "and left the temp folder");

        // A file already at the destination stays, and so does the download, with a rename and with a copy.
        std::fs::write(&from, &ours).expect("write");
        let two = album_dir.join("Two.flac");
        let renamed = move_into_place(&from, &two, &part_dir, &|from, to| {
            std::fs::hard_link(from, to)
        });
        assert_eq!(
            renamed.expect_err("taken").kind(),
            std::io::ErrorKind::AlreadyExists
        );
        let copied = move_into_place(&from, &two, &part_dir, &cross_device_rename);
        assert_eq!(
            copied.expect_err("taken").kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            sha_at(&two),
            sha(&held),
            "the file at the destination keeps its bytes"
        );
        assert_eq!(sha_at(&from), sha(&ours), "the download keeps its bytes");
    }

    #[tokio::test]
    async fn a_mirror_between_file_systems_copies_through_a_temp_folder_that_it_makes_and_then_removes()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let staging = storage.join("staging");
        let [zero, nine, one, two, other] = [60, 63, 61, 64, 62].map(track);
        let served = served(&[
            ("Zero.flac", &[&zero]),
            ("Nine.flac", &[&nine]),
            ("One.flac", &[&one]),
            ("Two.flac", &[&two]),
        ]);
        let seen: Arc<Mutex<Vec<(PathBuf, bool)>>> = Arc::default();
        let crossing: MoveFile = Arc::new({
            let seen = seen.clone();
            move |from, to, part_dir| {
                seen.lock()
                    .expect("seen")
                    .push((part_dir.to_path_buf(), part_dir.exists()));
                move_into_place(from, to, part_dir, &cross_device_rename)
            }
        });
        let first = plugin(storage, &Arc::default(), &served, crossing);
        mirror_album(&first, &["Zero.flac", "Nine.flac"])
            .await
            .expect("first mirror");
        let album_name = names(&staging)
            .into_iter()
            .find(|name| !name.starts_with('.'))
            .expect("the first file has an album folder");
        let album_dir = staging.join(album_name);
        std::fs::write(named_part(&album_dir, "One.flac"), &other).expect("write");
        mirror_album(&first, &["One.flac", "Two.flac"])
            .await
            .expect("second mirror");
        first.stop();

        let seen = seen.lock().expect("seen").clone();
        assert_eq!(seen.len(), 4, "each file moved once");
        for (part_dir, existed) in seen {
            assert_eq!(
                part_dir.parent(),
                Some(staging.as_path()),
                "in a temp folder of the import folder"
            );
            assert!(existed, "that the placement made before the move");
        }
        assert!(
            part_dirs(&staging).is_empty(),
            "and removed after the moves"
        );
        let second = plugin(storage, &Arc::default(), &served, rename_move());
        let placed: Vec<String> = ["Zero.flac", "Nine.flac", "One.flac", "Two.flac"]
            .iter()
            .map(|name| sha_at(&album_dir.join(name)))
            .collect();
        assert_eq!(
            placed,
            [&zero, &nine, &one, &two].map(|bytes| sha(bytes)),
            "each copy arrived whole"
        );
        assert_eq!(
            sha_at(&named_part(&album_dir, "One.flac")),
            sha(&other),
            "a file of another program under the part-copy name keeps its bytes after a restart"
        );
        second.stop();
    }

    /// A move across file systems onto a volume without links (exFAT): every link fails with
    /// `kind`, and `rename` publishes the temp copy.
    fn move_without_links(
        kind: std::io::ErrorKind,
        rename: fn(&Path, &Path) -> std::io::Result<()>,
    ) -> MoveFile {
        Arc::new(move |from, to, dir| {
            move_with_publish(from, to, dir, &cross_device_rename, &|part, dest| {
                publish_part(part, dest, |_, _| Err(kind.into()), rename)
            })
        })
    }

    fn rename_part(from: &Path, to: &Path) -> std::io::Result<()> {
        std::fs::rename(from, to)
    }

    /// A job that moves `01 - One.flac` from its download folder into `staging`.
    fn one_track_job(storage: &Path, id: &str, part_dir: Option<(&Path, &str)>) -> PathBuf {
        let root = storage.join("staging");
        std::fs::create_dir_all(&root).expect("import folder");
        let name = "01 - One.flac";
        let (mut entry, work) = job_fixture(
            storage,
            id,
            "failed",
            0,
            &[(name, &track(1))],
            &[(name, name)],
            part_dir,
        );
        entry["placing"][0]["root"] = json!(root);
        write_jobs(storage, &[&entry]);
        work
    }

    #[tokio::test]
    async fn a_volume_without_links_publishes_the_copy_through_its_temp_folder()
    -> std::io::Result<()> {
        use std::io::ErrorKind;
        for kind in [
            ErrorKind::Unsupported,
            ErrorKind::PermissionDenied,
            ErrorKind::CrossesDevices,
        ] {
            let storage = tempfile::tempdir()?;
            let root = storage.path().join("staging");
            let name = "01 - One.flac";
            let work = one_track_job(storage.path(), "copy", None);
            let moves = move_without_links(kind, rename_part);
            plugin(storage.path(), &Arc::default(), &served(&[]), moves).stop();
            assert_eq!(std::fs::read(root.join(name))?, track(1), "{kind:?}: whole");
            assert!(
                !work.join(name).try_exists()?,
                "{kind:?}: the download moved"
            );
            assert!(
                part_dirs(&root).is_empty(),
                "{kind:?}: no temp folder is left"
            );
            assert!(saved_jobs(storage.path())[0]["placing"].is_null());
            assert!(!root.join("01 - One (2).flac").try_exists()?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_stop_between_the_copy_and_its_rename_publishes_once_after_a_restart_without_links()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join(PART_OWNER), "token")?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
        let from = work.join(name);
        let to = root.join(name);
        let err = move_without_links(std::io::ErrorKind::CrossesDevices, |_, _| {
            Err(std::io::Error::other("the process stopped"))
        })(&from, &to, &dir)
        .expect_err("stopped");
        assert_eq!(err.to_string(), "the process stopped");
        assert!(
            dir.join(PART_FILE).try_exists()?,
            "the stop left the synced copy"
        );
        assert_eq!(
            std::fs::metadata(&to)?.len(),
            0,
            "and the empty name holder"
        );
        let moves = move_without_links(std::io::ErrorKind::CrossesDevices, rename_part);
        plugin(storage.path(), &Arc::default(), &served(&[]), moves).stop();
        assert_eq!(
            std::fs::read(&to)?,
            track(1),
            "the restart published the download"
        );
        assert!(!root.join("01 - One (2).flac").try_exists()?, "once");
        assert!(!from.try_exists()?);
        assert!(part_dirs(&root).is_empty(), "the stale temp folder went");
        assert!(saved_jobs(storage.path())[0]["placing"].is_null());
        Ok(())
    }

    #[test]
    fn a_move_on_one_volume_never_replaces_a_file_that_appears_after_the_check()
    -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let from = root.path().join("One.flac");
        let to = root.path().join("Album").join("One.flac");
        std::fs::create_dir_all(root.path().join("Album"))?;
        std::fs::write(&from, track(1))?;
        let part_dir = root.path().join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir(&part_dir)?;
        PLACE_STEPS.set(Some(Box::new({
            let to = to.clone();
            // Another program makes the file just after the check.
            move |at: &str| {
                if at == "after the check" {
                    std::fs::write(&to, b"theirs").expect("theirs");
                }
            }
        })));
        let moved = default_move_file()(&from, &to, &part_dir);
        PLACE_STEPS.set(None);
        assert_eq!(
            moved.expect_err("taken").kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            std::fs::read(&to)?,
            b"theirs",
            "the file of the other program keeps its bytes"
        );
        assert_eq!(
            std::fs::read(&from)?,
            track(1),
            "the download keeps its bytes"
        );
        Ok(())
    }

    #[test]
    fn a_file_that_replaces_the_reserved_name_while_the_note_syncs_keeps_its_bytes()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let part_dir = dir.path().join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir(&part_dir)?;
        let from = dir.path().join(".slsk-job-copy");
        let to = dir.path().join("track.flac");
        std::fs::write(&from, b"ours")?;
        PLACE_STEPS.set(Some(Box::new({
            let to = to.clone();
            // Another program replaces the name while the note syncs.
            move |at: &str| {
                if at == "after the note sync" {
                    std::fs::remove_file(&to).expect("holder");
                    std::fs::write(&to, b"theirs").expect("theirs");
                }
            }
        })));
        let moved = move_without_links(std::io::ErrorKind::CrossesDevices, rename_part)(
            &from, &to, &part_dir,
        );
        PLACE_STEPS.set(None);
        assert_eq!(
            moved.expect_err("taken").kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            std::fs::read(&to)?,
            b"theirs",
            "the other file keeps its bytes"
        );
        assert_eq!(
            std::fs::read(&from)?,
            b"ours",
            "the download keeps its bytes"
        );
        assert!(
            names(&part_dir).is_empty(),
            "the temp copy and its note went"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_retry_finishes_a_move_whose_link_landed_before_its_source_could_go()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", None);
        let root = storage.path().join("staging");
        // The link lands, and the source does not go.
        let linked: MoveFile = Arc::new(|from, to, _| {
            std::fs::hard_link(from, to)?;
            Err(std::io::Error::other("the source could not be removed"))
        });
        plugin(storage.path(), &Arc::default(), &served(&[]), linked).stop();
        plugin(
            storage.path(),
            &Arc::default(),
            &served(&[]),
            default_move_file(),
        )
        .stop();
        assert_eq!(
            std::fs::read(root.join(name))?,
            track(1),
            "the download is at its name"
        );
        assert!(!root.join("01 - One (2).flac").exists(), "once");
        assert!(!work.join(name).exists(), "the source went");
        Ok(())
    }

    #[tokio::test]
    async fn a_restart_never_renames_the_copy_over_a_file_that_took_the_reserved_name()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join(PART_OWNER), "token")?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
        let (from, to) = (work.join(name), root.join(name));
        move_with_publish(&from, &to, &dir, &cross_device_rename, &|part, dest| {
            publish_part(
                part,
                dest,
                |_, _| Err(std::io::ErrorKind::CrossesDevices.into()),
                |_, _| Err(std::io::Error::other("the process stopped")),
            )
        })
        .expect_err("stopped");
        // While the restart reads the copy, another program puts its file at the name.
        PLACE_STEPS.set(Some(Box::new({
            let to = to.clone();
            move |at: &str| {
                if at == "after the hash" {
                    std::fs::remove_file(&to).expect("holder");
                    std::fs::write(&to, b"theirs").expect("theirs");
                }
            }
        })));
        let moves = move_without_links(std::io::ErrorKind::CrossesDevices, rename_part);
        plugin(storage.path(), &Arc::default(), &served(&[]), moves).stop();
        PLACE_STEPS.set(None);
        assert_eq!(
            std::fs::read(&to)?,
            b"theirs",
            "the file that took the name keeps its bytes"
        );
        assert_eq!(
            std::fs::read(root.join("01 - One (2).flac"))?,
            track(1),
            "the download takes a free name"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_never_removes_the_download_for_a_file_that_replaced_its_copy_while_it_was_read()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join(PART_OWNER), "token")?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
        let (from, to) = (work.join(name), root.join(name));
        // The move stops after it published the copy, before the download went.
        move_with_publish(&from, &to, &dir, &cross_device_rename, &|part, dest| {
            std::fs::hard_link(part, dest)?;
            std::fs::remove_file(part)?;
            Err(std::io::Error::other("the process stopped"))
        })
        .expect_err("stopped");
        // Another program edits the copy in place once the restart has read it: same size, same
        // file, and the times put back as a tag editor does, so only the change time tells.
        PLACE_STEPS.set(Some(Box::new({
            let to = to.clone();
            move |at: &str| {
                if at == "after the hash" {
                    let meta = std::fs::metadata(&to).expect("copy");
                    let times = std::fs::FileTimes::new()
                        .set_accessed(meta.accessed().expect("atime"))
                        .set_modified(meta.modified().expect("mtime"));
                    std::fs::write(&to, track(2)).expect("edit");
                    std::fs::File::options()
                        .write(true)
                        .open(&to)
                        .and_then(|file| file.set_times(times))
                        .expect("times put back");
                }
            }
        })));
        plugin(
            storage.path(),
            &Arc::default(),
            &served(&[]),
            default_move_file(),
        )
        .stop();
        PLACE_STEPS.set(None);
        assert_eq!(
            std::fs::read(&to)?,
            track(2),
            "the other file keeps its bytes"
        );
        assert_eq!(
            std::fs::read(root.join("01 - One (2).flac")).ok(),
            Some(track(1)),
            "the download takes a free name"
        );
        assert!(!dir.try_exists()?, "the temp folder goes");
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_retry_never_lists_a_copy_that_was_edited_in_place_after_its_list_write_failed()
    -> std::io::Result<()> {
        // Another program edits the copy in place: the same file, other bytes of the same length
        // or another length.
        for theirs in [track(2), [track(2), b"tags".to_vec()].concat()] {
            let storage = tempfile::tempdir()?;
            let root = storage.path().join("staging");
            let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
            std::fs::create_dir_all(&dir)?;
            std::fs::write(dir.join(PART_OWNER), "token")?;
            let name = "01 - One.flac";
            let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
            let (from, to) = (work.join(name), root.join(name));
            // The move stops after it published the copy, before the download went.
            move_with_publish(&from, &to, &dir, &cross_device_rename, &|part, dest| {
                std::fs::hard_link(part, dest)?;
                std::fs::remove_file(part)?;
                Err(std::io::Error::other("the process stopped"))
            })
            .expect_err("stopped");
            // The restart takes the copy as the download, and the list cannot be written.
            let list = root.join(MIRRORED_LIST);
            std::fs::create_dir_all(list.join("blocked"))?;
            let start = || {
                plugin(
                    storage.path(),
                    &Arc::default(),
                    &served(&[]),
                    default_move_file(),
                )
            };
            let provider = start();
            assert!(!from.try_exists()?, "the copy is the download");
            assert!(
                dir.join(PART_INTO).try_exists()?,
                "the note waits for the list"
            );
            // The folder goes, and the list's write block with it: the list can be written again.
            std::fs::remove_dir_all(&list)?;
            crate::external::store::clear_state_file_block(&list);
            std::fs::write(&to, &theirs)?;
            let listed = || -> std::io::Result<bool> {
                let names: Vec<String> = match std::fs::read(&list) {
                    Ok(bytes) => serde_json::from_slice(&bytes)?,
                    Err(_) => Vec::new(),
                };
                Ok(names.iter().any(|n| n == name))
            };
            // Neither the retry that finds the edit nor the next start lists it.
            provider.retry_job("copy", None).expect("job");
            provider.stop();
            assert!(!listed()?, "the retry does not list the edited file");
            start().stop();
            assert!(!listed()?, "the next start does not list the edited file");
            assert_eq!(std::fs::read(&to)?, theirs, "the other bytes stay");
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_never_claims_a_linked_track_that_was_edited_in_place_after_its_list_write_failed()
    -> std::io::Result<()> {
        // Another program edits the track in place: the same file, other bytes of the same length
        // or another length.
        for theirs in [track(2), [track(2), b"tags".to_vec()].concat()] {
            let storage = tempfile::tempdir()?;
            let root = storage.path().join("staging");
            let name = "01 - One.flac";
            let work = one_track_job(storage.path(), "linked", None);
            let (from, to) = (work.join(name), root.join(name));
            // The restart links the track into place on its own volume, and the list cannot be
            // written.
            let list = root.join(MIRRORED_LIST);
            std::fs::create_dir_all(list.join("blocked"))?;
            let start = || {
                plugin(
                    storage.path(),
                    &Arc::default(),
                    &served(&[]),
                    default_move_file(),
                )
                .stop();
            };
            start();
            assert!(!from.try_exists()?, "the track is in place");
            assert_eq!(std::fs::read(&to)?, track(1));
            std::fs::remove_dir_all(&list)?;
            crate::external::store::clear_state_file_block(&list);
            std::fs::write(&to, &theirs)?;
            start();
            assert_eq!(std::fs::read(&to)?, theirs, "the other bytes stay");
            let names: Vec<String> = match std::fs::read(&list) {
                Ok(bytes) => serde_json::from_slice(&bytes)?,
                Err(_) => Vec::new(),
            };
            assert!(
                !names.iter().any(|n| n == name),
                "the edited file is not listed as the download"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_restart_never_claims_a_track_whose_link_landed_before_its_download_went_once_it_is_edited()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        std::fs::create_dir_all(&root)?;
        let name = "01 - One.flac";
        let (mut entry, work) = job_fixture(
            storage.path(),
            "linked",
            "failed",
            0,
            &[(name, &track(1))],
            &[(name, name)],
            None,
        );
        entry["placing"][0]["root"] = json!(root);
        entry["placing"][0]["sha256"] = json!(copy_digest(&work.join(name))?);
        write_jobs(storage.path(), &[&entry]);
        // The link landed and the download did not go: both names are one file, and an edit in
        // place changes both.
        let to = root.join(name);
        std::fs::hard_link(work.join(name), &to)?;
        std::fs::write(&to, track(2))?;
        plugin(
            storage.path(),
            &Arc::default(),
            &served(&[]),
            default_move_file(),
        )
        .stop();
        assert_eq!(std::fs::read(&to)?, track(2), "the other bytes stay");
        assert!(
            !listed(&root).contains(&name.to_string()),
            "the edited file is not listed as the download"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_second_restart_or_a_retry_never_claims_an_edited_linked_track_while_another_track_fails()
    -> std::io::Result<()> {
        let mut claimed = Vec::new();
        for retry in [false, true] {
            let storage = tempfile::tempdir()?;
            // A watch folder of the host, not the storage's own staging folder.
            let root = storage.path().join("watch");
            std::fs::create_dir_all(&root)?;
            let (one, two) = ("01 - One.flac", "02 - Two.flac");
            let (mut entry, work) = job_fixture(
                storage.path(),
                "pending",
                "failed",
                0,
                &[(one, &track(1)), (two, &track(2))],
                &[(one, one), (two, two)],
                None,
            );
            for (i, name) in [one, two].into_iter().enumerate() {
                entry["placing"][i]["root"] = json!(root);
                entry["placing"][i]["sha256"] = json!(copy_digest(&work.join(name))?);
            }
            write_jobs(storage.path(), &[&entry]);
            let to = root.join(one);
            std::fs::hard_link(work.join(one), &to)?;
            std::fs::write(&to, track(3))?;
            // The first restart cannot move the other track (a full disk), so the plan stays.
            let moves = Arc::new(Moves::default());
            moves.fail.store(true, Ordering::SeqCst);
            let start = || {
                plugin_in(
                    storage.path(),
                    Some(&root),
                    &moves,
                    &served(&[]),
                    rename_move(),
                )
            };
            let provider = start();
            assert!(
                !listed(&root).contains(&one.to_string()),
                "the first restart does not list the edited file"
            );
            if retry {
                moves.fail.store(false, Ordering::SeqCst);
                provider.retry_job("pending", None).expect("job");
                assert_eq!(
                    std::fs::read(root.join(two))?,
                    track(2),
                    "the retry placed the other track"
                );
            }
            provider.stop();
            if !retry {
                start().stop();
            }
            assert_eq!(std::fs::read(&to)?, track(3), "the other bytes stay");
            if listed(&root).contains(&one.to_string()) {
                claimed.push(if retry { "retry" } else { "restart" });
            }
        }
        assert!(
            claimed.is_empty(),
            "the edited file is listed as the download after: {claimed:?}"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_that_is_not_ours_keeps_its_note_while_the_job_list_cannot_be_saved()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join(PART_OWNER), "token")?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
        let (from, to) = (work.join(name), root.join(name));
        // The move stops after it published the copy, before the download went; then the copy is
        // edited in place.
        move_with_publish(&from, &to, &dir, &cross_device_rename, &|part, dest| {
            std::fs::hard_link(part, dest)?;
            std::fs::remove_file(part)?;
            Err(std::io::Error::other("the process stopped"))
        })
        .expect_err("stopped");
        std::fs::write(&to, track(2))?;
        let start = || {
            plugin(
                storage.path(),
                &Arc::default(),
                &served(&[]),
                default_move_file(),
            )
            .stop();
        };
        REFUSE_PLAN_SAVES.set(true);
        start();
        REFUSE_PLAN_SAVES.set(false);
        assert!(
            dir.join(PART_INTO).try_exists()?,
            "the note stays while the job list holds the old identity"
        );
        start();
        assert_eq!(std::fs::read(&to)?, track(2), "the other bytes stay");
        let names: Vec<String> = match std::fs::read(root.join(MIRRORED_LIST)) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(_) => Vec::new(),
        };
        assert!(
            !names.iter().any(|n| n == name),
            "the edited file is not listed as the download"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_keeps_an_empty_file_that_the_move_never_reserved() -> std::io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let dir = root.join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join(PART_OWNER), "token")?;
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", Some((&dir, "token")));
        let (from, to) = (work.join(name), root.join(name));
        // A stop after the note and before the move holds the name; then another program makes
        // an empty file there.
        move_with_publish(&from, &to, &dir, &cross_device_rename, &|part, dest| {
            publish_part(
                part,
                dest,
                |_, _| Err(std::io::Error::other("the process stopped")),
                rename_part,
            )
        })
        .expect_err("stopped");
        std::fs::write(&to, b"")?;
        let ino = std::fs::metadata(&to)?.ino();
        let moves = move_without_links(std::io::ErrorKind::CrossesDevices, rename_part);
        plugin(storage.path(), &Arc::default(), &served(&[]), moves).stop();
        let after = std::fs::metadata(&to)?;
        assert_eq!(after.ino(), ino, "the empty file is the same file");
        assert_eq!(after.len(), 0, "and keeps its bytes");
        assert_eq!(
            std::fs::read(root.join("01 - One (2).flac"))?,
            track(1),
            "the download takes a free name, as for any file at its name"
        );
        Ok(())
    }

    #[test]
    fn a_file_that_appears_before_the_rename_keeps_its_bytes_and_the_temp_copy_goes()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let part_dir = dir.path().join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir(&part_dir)?;
        let from = dir.path().join(".slsk-job-copy");
        let to = dir.path().join("track.flac");
        std::fs::write(&from, b"ours")?;
        let publish = |part: &Path, dest: &Path| {
            publish_part(
                part,
                dest,
                |_, dst| {
                    std::fs::write(dst, b"theirs")?;
                    Err(std::io::ErrorKind::CrossesDevices.into())
                },
                rename_part,
            )
        };
        let err = move_with_publish(&from, &to, &part_dir, &cross_device_rename, &publish)
            .expect_err("collision");
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(
            std::fs::read(&to)?,
            b"theirs",
            "the other file keeps its bytes"
        );
        assert_eq!(
            std::fs::read(&from)?,
            b"ours",
            "the download keeps its bytes"
        );
        assert_eq!(
            std::fs::read_dir(&part_dir)?.count(),
            0,
            "the temp copy and note went"
        );
        Ok(())
    }

    #[test]
    fn a_file_that_another_writer_makes_after_the_check_is_never_replaced() -> std::io::Result<()> {
        use std::io::Write;
        let dir = tempfile::tempdir()?;
        let part_dir = dir.path().join(format!("{PART_DIR_PREFIX}Ab12Cd"));
        std::fs::create_dir(&part_dir)?;
        let from = dir.path().join(".slsk-job-copy");
        let to = dir.path().join("track.flac");
        std::fs::write(&from, b"ours")?;
        let theirs = std::cell::Cell::new(false);
        let publish = |part: &Path, dest: &Path| {
            publish_part(
                part,
                dest,
                |_, _| Err(std::io::ErrorKind::CrossesDevices.into()),
                |src, dst| {
                    // Another writer, which never replaces a file, takes the name while it is free.
                    if let Ok(mut file) = std::fs::File::create_new(dst) {
                        file.write_all(b"theirs")?;
                        theirs.set(true);
                    }
                    std::fs::rename(src, dst)
                },
            )
        };
        move_with_publish(&from, &to, &part_dir, &cross_device_rename, &publish)?;
        assert!(
            !theirs.get() || std::fs::read(&to)? == b"theirs",
            "a file another writer made keeps its bytes"
        );
        assert_eq!(
            std::fs::read(&to)?,
            b"ours",
            "the name was held for the copy"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_temp_folder_on_another_volume_than_the_album_keeps_the_job_pending()
    -> std::io::Result<()> {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "copy", None);
        let moves = move_without_links(std::io::ErrorKind::CrossesDevices, |_, _| {
            Err(std::io::ErrorKind::CrossesDevices.into())
        });
        plugin(storage.path(), &Arc::default(), &served(&[]), moves).stop();
        assert!(
            !root.join(name).try_exists()?,
            "nothing is written at the album name"
        );
        assert_eq!(
            std::fs::read(work.join(name))?,
            track(1),
            "the download is kept"
        );
        let saved = &saved_jobs(storage.path())[0];
        assert_eq!(saved["placing"][0]["to"], name, "the job stays pending");
        assert!(
            saved["error"]
                .as_str()
                .is_some_and(|e| e.contains("another drive")),
            "{saved}"
        );
        assert!(part_dirs(&root).is_empty(), "the temp copy went");
        Ok(())
    }

    #[tokio::test]
    async fn a_manual_retry_finishes_the_moves_of_a_saved_job_without_links() -> std::io::Result<()>
    {
        let storage = tempfile::tempdir()?;
        let root = storage.path().join("staging");
        let name = "01 - One.flac";
        let work = one_track_job(storage.path(), "pending", None);
        let moves = Arc::new(Moves::default());
        moves.fail.store(true, Ordering::SeqCst);
        let inner = move_without_links(std::io::ErrorKind::CrossesDevices, rename_part);
        let provider = plugin(storage.path(), &moves, &served(&[]), inner);
        assert!(
            !root.join(name).try_exists()?,
            "the start could not move it"
        );
        let before = provider.get_job("pending").expect("job");
        assert_eq!(
            before["retryable"], true,
            "a saved job with moves left can be retried"
        );
        moves.fail.store(false, Ordering::SeqCst);
        let after = provider.retry_job("pending", None).expect("job");
        provider.stop();
        assert!(after.get("retryable").is_none(), "no move is left");
        assert_eq!(
            std::fs::read(root.join(name))?,
            track(1),
            "the retry placed the file"
        );
        assert!(!work.join(name).try_exists()?);
        assert!(saved_jobs(storage.path())[0]["placing"].is_null());
        Ok(())
    }

    #[test]
    fn copy_collision_at_publish_preserves_both_files() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let from = dir.path().join(".slsk-job-source");
        let to = dir.path().join("track");
        std::fs::write(&from, b"ours")?;
        let publish = |src: &Path, dst: &Path| {
            std::fs::write(dst, b"theirs")?;
            publish_copy(src, dst)
        };
        let result = move_with_publish(&from, &to, dir.path(), &cross_device_rename, &publish);
        assert_eq!(std::fs::read(&to)?, b"theirs");
        assert_eq!(std::fs::read(&from)?, b"ours");
        assert_eq!(
            result.expect_err("collision").kind(),
            std::io::ErrorKind::AlreadyExists
        );
        Ok(())
    }

    #[tokio::test]
    async fn stopped_copy_checks_the_content_before_claiming_a_destination() -> std::io::Result<()>
    {
        for stage in ["replaced", "published", "linked"] {
            if stage == "linked" && !cfg!(unix) {
                continue;
            }
            let replaced = stage == "replaced";
            let storage = tempfile::tempdir()?;
            let root = storage.path().join("staging");
            let dir = root.join(".slsk-part-Ab1234");
            std::fs::create_dir_all(&dir)?;
            std::fs::write(dir.join("owner"), "token")?;
            let name = "01 - One.flac";
            let (mut entry, work) = job_fixture(
                storage.path(),
                "copy",
                "failed",
                0,
                &[(name, &track(1))],
                &[(name, name)],
                Some((&dir, "token")),
            );
            entry["placing"][0]["root"] = json!(root);
            write_jobs(storage.path(), &[&entry]);
            let from = work.join(name);
            let to = root.join(name);
            let interrupt = |src: &Path, dst: &Path| {
                if stage == "linked" {
                    std::fs::hard_link(src, dst)?;
                } else {
                    publish_copy(src, dst)?;
                }
                Err(std::io::Error::other("stop after publish"))
            };
            let err = move_with_publish(&from, &to, &dir, &cross_device_rename, &interrupt)
                .expect_err("interrupted move");
            assert_eq!(err.to_string(), "stop after publish");
            if replaced {
                std::fs::write(&to, track(2))?;
            }
            plugin(storage.path(), &Arc::default(), &served(&[]), rename_move()).stop();
            assert_eq!(sha_at(&to), sha(&track(if replaced { 2 } else { 1 })));
            let list = root.join(MIRRORED_LIST);
            let names: Vec<String> = if list.try_exists()? {
                serde_json::from_slice(&std::fs::read(list)?)?
            } else {
                Vec::new()
            };
            assert_eq!(names.iter().any(|n| n == name), !replaced);
            // The download is not the file at the name: it takes a free name, and the temp folder
            // goes.
            if replaced {
                assert_eq!(sha_at(&root.join("01 - One (2).flac")), sha(&track(1)));
            }
            assert!(!from.try_exists()?);
            assert!(!dir.try_exists()?, "the temp folder goes");
        }
        Ok(())
    }

    /// A mirror whose move across file systems stops right after the move: the download is gone,
    /// and the copy at the planned name is a new file that the saved plan does not know. Its note
    /// stays until the file is on the list of mirrored files, so the restart lists it, and removal
    /// can delete it.
    #[tokio::test]
    async fn a_mirror_whose_copy_across_file_systems_stops_after_the_move_lists_the_file_after_a_restart()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let staging = storage.join("staging");
        let one = track(66);
        let served = served(&[("01 - One.flac", &[&one])]);
        let stopping: MoveFile = Arc::new(|from, to, part_dir| {
            move_into_place(from, to, part_dir, &cross_device_rename)?;
            Err(std::io::Error::other("the process stopped"))
        });
        let first = plugin(storage, &Arc::default(), &served, stopping);
        mirror_album(&first, &["01 - One.flac"])
            .await
            .expect_err("the process stopped");
        first.stop();

        plugin(storage, &Arc::default(), &served, rename_move()).stop();
        let album_name = names(&staging)
            .into_iter()
            .find(|name| !name.starts_with('.'))
            .expect("the album folder");
        let album = staging.join(album_name);
        assert_eq!(
            sha_at(&album.join("01 - One.flac")),
            sha(&one),
            "placed whole"
        );
        let listed: Vec<String> = serde_json::from_slice(
            &std::fs::read(album.join(MIRRORED_LIST)).expect("the list of mirrored files"),
        )
        .expect("a list");
        assert_eq!(
            listed,
            ["01 - One.flac"],
            "the copy is on the list of mirrored files"
        );
        assert!(part_dirs(&staging).is_empty(), "no temp folder is left");
        let saved = &saved_jobs(storage)[0];
        assert_eq!(
            [saved.get("placing"), saved.get("partDir")],
            [None, None],
            "the plan and the temp folder record are done"
        );
    }

    /// Links every file of `from` into `to`, in the same folders: each file keeps its inode, so
    /// the identity in a plan (`dev:ino`) holds in the copy as it does after a real stop. Every
    /// later write replaces a file by a rename or adds one, so the files in `to` keep the bytes
    /// of the moment they were linked.
    fn link_tree(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).expect("folder");
        for entry in std::fs::read_dir(from).expect("read") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                link_tree(&entry.path(), &target);
            } else {
                std::fs::hard_link(entry.path(), &target).expect("link");
            }
        }
    }

    /// The first placement of a clip (`mode`: a rename or a move across file systems) stops at
    /// `stop_at`; a restart finishes it. `denied`: the album folder denies access at the first
    /// restart, and a second one after access returns finishes it. Answers the first rule it
    /// breaks.
    async fn clip_cell(mode: &str, stop_at: &'static str, denied: bool) -> Result<(), String> {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("storage");
        let stopped = root.path().join("stopped");
        let staging = storage.join("staging");
        std::fs::create_dir(&storage).expect("storage");
        let clip = track(67);
        let served = served(&[("Clip.flac", &[&clip])]);
        let moving: MoveFile = if mode == "copy" {
            Arc::new(|from, to, part_dir| move_into_place(from, to, part_dir, &cross_device_rename))
        } else {
            rename_move()
        };
        // The process stops at `stop_at`: the files stay as they are at that moment.
        let taken = Arc::new(AtomicBool::new(false));
        let take: Arc<dyn Fn(&str) + Send + Sync> = Arc::new({
            let (storage, stopped, taken) = (storage.clone(), stopped.clone(), taken.clone());
            move |at: &str| {
                if at == stop_at && !taken.swap(true, Ordering::SeqCst) {
                    link_tree(&storage, &stopped);
                }
            }
        });
        let moved = Arc::new(AtomicBool::new(false));
        let stopping: MoveFile = Arc::new({
            let (take, moved, moving) = (take.clone(), moved.clone(), moving.clone());
            move |from, to, part_dir| {
                moving(from, to, part_dir)?;
                moved.store(true, Ordering::SeqCst);
                take("after the move");
                Ok(())
            }
        });
        PLACE_STEPS.set(Some(Box::new({
            let take = take.clone();
            move |at: &str| take(at)
        })));
        WATCH_SAVES.set(Some(Box::new({
            let (take, moved) = (take.clone(), moved.clone());
            let mut recorded = false;
            move |bytes: &[u8], written: bool| {
                if !written {
                    return;
                }
                let job = serde_json::from_slice::<Value>(bytes)
                    .ok()
                    .and_then(|list| list["jobs"].get(0).cloned());
                let has = |name: &str| {
                    job.as_ref()
                        .and_then(|job| job.get(name))
                        .is_some_and(|value| !value.is_null())
                };
                if !recorded && has("partDir") {
                    recorded = true;
                    take("after the record");
                } else if moved.load(Ordering::SeqCst) && !has("placing") {
                    take("after the last save");
                }
            }
        })));
        let first = plugin(&storage, &Arc::default(), &served, stopping);
        let mirrored = first
            .mirror(
                &json!({
                    "username": "peer", "title": "Artist - Clip", "id": "yt:clip1", "wait": true,
                    "files": album_files(&["Clip.flac"])
                }),
                None,
            )
            .await;
        first.stop();
        WATCH_SAVES.set(None);
        PLACE_STEPS.set(None);
        rule!(
            mirrored.is_ok(),
            "the first mirror places the clip: {mirrored:?}"
        );
        rule!(
            taken.load(Ordering::SeqCst),
            "the placement reached \"{stop_at}\""
        );
        std::fs::remove_dir_all(&storage).expect("clear");
        std::fs::rename(&stopped, &storage).expect("the stopped files");

        if denied {
            // The import folder is writable, the album folder denies access at the next start,
            // and a start after access returns finishes the placement.
            let albums: Vec<PathBuf> = names(&staging)
                .into_iter()
                .filter(|name| !name.starts_with('.'))
                .map(|name| staging.join(name))
                .collect();
            for album in &albums {
                set_mode(album, 0);
            }
            plugin(&storage, &Arc::default(), &served, moving.clone()).stop();
            for album in &albums {
                set_mode(album, 0o755);
            }
        }
        plugin(&storage, &Arc::default(), &served, moving).stop();
        let albums: Vec<String> = names(&staging)
            .into_iter()
            .filter(|name| !name.starts_with('.'))
            .collect();
        rule!(albums.len() == 1, "one album folder: {albums:?}");
        let album = staging.join(&albums[0]);
        let flacs: Vec<String> = names(&album)
            .into_iter()
            .filter(|name| name.ends_with(".flac"))
            .collect();
        rule!(flacs == ["Clip.flac"], "the clip is placed once: {flacs:?}");
        rule!(
            sha_at(&album.join("Clip.flac")) == sha(&clip),
            "the clip is placed whole"
        );
        let sidecar = std::fs::read(album.join("Clip.flac.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        rule!(
            sidecar == Some(json!({ "id": "yt:clip1", "title": "Artist - Clip" })),
            "the clip keeps its id and title: {sidecar:?}"
        );
        let listed = std::fs::read(album.join(MIRRORED_LIST))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
            .unwrap_or_default();
        rule!(
            listed == ["Clip.flac"],
            "the clip is on the list of mirrored files: {listed:?}"
        );
        rule!(part_dirs(&staging).is_empty(), "no temp folder is left");
        let saved = &saved_jobs(&storage)[0];
        rule!(
            saved.get("placing").is_none() && saved.get("partDir").is_none(),
            "the plan and the temp folder record are done"
        );
        Ok(())
    }

    /// A clip's first placement stops at each of its steps, with a rename and with a move across
    /// file systems: the restart places the clip once, on the list of mirrored files, with the id
    /// and title of its sidecar. A stop after the note of a copy went, before its sidecar was
    /// written, left a clip that the restart could not find (the download gone, a new inode), and
    /// the import named it by its file name. Each stop runs again with an album folder that
    /// denies access at the first restart: a recovery took the failed lookup for a missing copy,
    /// let the note go and skipped the sidecar, and the start after access returned lost the id
    /// and title.
    #[tokio::test]
    async fn a_clip_whose_first_placement_stops_at_any_step_keeps_its_id_and_title_after_a_restart()
    {
        const CLIP_STOPS: [(&str, &[&str]); 2] = [
            (
                "rename",
                &[
                    "after the record",
                    "after the move",
                    "after the sidecar",
                    "after the list",
                    "after the note removal",
                    "after the last save",
                ],
            ),
            (
                "copy",
                &[
                    "after the record",
                    "after the fsync",
                    "after the move",
                    "after the sidecar",
                    "after the list",
                    "after the note removal",
                    "after the last save",
                ],
            ),
        ];
        let mut failed = Vec::new();
        let lockable = can_lock();
        for denied in [false, true] {
            if denied && !lockable {
                continue;
            }
            let access = if denied {
                "album folder denied, then a restart after access returns"
            } else {
                "a restart"
            };
            for (mode, stops) in CLIP_STOPS {
                for &stop_at in stops {
                    if let Err(broken) = clip_cell(mode, stop_at, denied).await {
                        failed.push(format!("{access} / {mode} / {stop_at}: {broken}"));
                    }
                }
            }
        }
        assert!(
            failed.is_empty(),
            "every stop keeps the clip:\n{}",
            failed.join("\n")
        );
    }

    /// A restart's recovery (`mode`: a rename or a move across file systems) finds another
    /// program's file at the planned name, so it moves the download to a numbered name, and stops
    /// at `stop_at`; the next start finishes it. Answers the first rule it breaks.
    fn numbered_cell(mode: &str, stop_at: &'static str) -> Result<(), String> {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("storage");
        let stopped = root.path().join("stopped");
        let watch = storage.join("watch");
        let album = watch.join("Artist/Album");
        std::fs::create_dir_all(&album).expect("album");
        let theirs = b"a file of another program".to_vec();
        std::fs::write(album.join("01 - One.flac"), &theirs).expect("theirs");
        let full = track(89);
        let (mut entry, work_dir) = job_fixture(
            &storage,
            "cell",
            "failed",
            0,
            &[("01 - One.flac", &full)],
            &[("01 - One.flac", "Artist/Album/01 - One.flac")],
            None,
        );
        entry["placing"][0]["root"] = json!(resolve(&watch).to_string_lossy());
        write_jobs(&storage, &[&entry]);
        let moving: MoveFile = if mode == "copy" {
            Arc::new(|from, to, part_dir| move_into_place(from, to, part_dir, &cross_device_rename))
        } else {
            rename_move()
        };
        // The process stops at `stop_at`: the files stay as they are at that moment.
        let taken = Arc::new(AtomicBool::new(false));
        let take: Arc<dyn Fn(&str) + Send + Sync> = Arc::new({
            let (storage, stopped, taken) = (storage.clone(), stopped.clone(), taken.clone());
            move |at: &str| {
                if at == stop_at && !taken.swap(true, Ordering::SeqCst) {
                    link_tree(&storage, &stopped);
                }
            }
        });
        let moved = Arc::new(AtomicBool::new(false));
        let stopping: MoveFile = Arc::new({
            let (take, moved, moving) = (take.clone(), moved.clone(), moving.clone());
            move |from, to, part_dir| {
                moving(from, to, part_dir)?;
                moved.store(true, Ordering::SeqCst);
                take("after the move");
                Ok(())
            }
        });
        PLACE_STEPS.set(Some(Box::new({
            let take = take.clone();
            move |at: &str| take(at)
        })));
        WATCH_SAVES.set(Some(Box::new({
            let (take, moved) = (take.clone(), moved.clone());
            let (mut recorded, mut named) = (false, false);
            move |bytes: &[u8], written: bool| {
                if !written {
                    return;
                }
                let job = serde_json::from_slice::<Value>(bytes)
                    .ok()
                    .and_then(|list| {
                        list["jobs"]
                            .as_array()?
                            .iter()
                            .find(|job| job["id"] == "cell")
                            .cloned()
                    });
                let field = |name: &str| {
                    job.as_ref()
                        .and_then(|job| job.get(name))
                        .filter(|value| !value.is_null())
                        .cloned()
                };
                let moved = moved.load(Ordering::SeqCst);
                if !recorded && field("partDir").is_some() {
                    recorded = true;
                    take("after the record");
                } else if !named
                    && !moved
                    && field("placing").is_some_and(|plan| {
                        plan[0]["to"]
                            .as_str()
                            .is_some_and(|to| to.ends_with("(2).flac"))
                    })
                {
                    named = true;
                    take("after the name save");
                } else if moved && field("placing").is_none() {
                    take("after the last save");
                }
            }
        })));
        start_at(&storage, &watch, stopping).stop();
        WATCH_SAVES.set(None);
        PLACE_STEPS.set(None);
        rule!(
            taken.load(Ordering::SeqCst),
            "the placement reached \"{stop_at}\""
        );
        std::fs::remove_dir_all(&storage).expect("clear");
        std::fs::rename(&stopped, &storage).expect("the stopped files");

        start_at(&storage, &watch, moving).stop();
        rule!(
            std::fs::read(album.join("01 - One.flac")).is_ok_and(|bytes| bytes == theirs),
            "their file keeps its bytes"
        );
        let mut flacs: Vec<String> = names(&album)
            .into_iter()
            .filter(|name| name.ends_with(".flac"))
            .collect();
        flacs.sort();
        rule!(
            flacs == ["01 - One (2).flac", "01 - One.flac"],
            "the track is placed once, at the numbered name: {flacs:?}"
        );
        rule!(
            sha_at(&album.join("01 - One (2).flac")) == sha(&full),
            "the track is placed whole"
        );
        let listed = std::fs::read(album.join(MIRRORED_LIST))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
            .unwrap_or_default();
        rule!(
            listed == ["01 - One (2).flac"],
            "the track, and not their file, is on the list of mirrored files: {listed:?}"
        );
        rule!(part_dirs(&watch).is_empty(), "no temp folder is left");
        rule!(!work_dir.exists(), "the download folder is gone");
        let saved = saved_jobs(&storage);
        let saved = saved.iter().find(|job| job["id"] == "cell");
        rule!(
            saved.is_some_and(|job| job.get("placing").is_none() && job.get("partDir").is_none()),
            "the plan and the temp folder record are done"
        );
        Ok(())
    }

    /// A restart's recovery that moves a download to a numbered name, because another program's
    /// file has the planned name, stops at each of its steps, with a rename and with a move across
    /// file systems: the next start places the track once, at the numbered name, and lists it.
    /// The numbered name goes into the plan before the move: before, a stop after the rename left
    /// a plan that named the other file, so the next start skipped the track and never listed it.
    #[tokio::test]
    async fn a_recovery_that_moves_a_file_to_a_numbered_name_and_stops_at_any_step_lists_it_after_a_restart()
     {
        const NUMBERED_STOPS: [(&str, &[&str]); 2] = [
            (
                "rename",
                &[
                    "after the record",
                    "after the name save",
                    "after the move",
                    "after the list",
                    "after the last save",
                ],
            ),
            (
                "copy",
                &[
                    "after the record",
                    "after the name save",
                    "after the fsync",
                    "after the move",
                    "after the list",
                    "after the note removal",
                    "after the last save",
                ],
            ),
        ];
        let mut failed = Vec::new();
        for (mode, stops) in NUMBERED_STOPS {
            for &stop_at in stops {
                if let Err(broken) = numbered_cell(mode, stop_at) {
                    failed.push(format!("{mode} / {stop_at}: {broken}"));
                }
            }
        }
        assert!(
            failed.is_empty(),
            "every stop lists the track:\n{}",
            failed.join("\n")
        );
    }

    #[test]
    fn a_free_name_is_not_beside_a_sidecar_of_another_program_at_the_given_name_or_a_numbered_one()
    {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path();
        std::fs::write(dir.join("A.flac"), "theirs").expect("write");
        std::fs::write(dir.join("A (2).flac.json"), r#"{"id":"theirs"}"#).expect("write");
        std::fs::write(dir.join("B.flac.json"), r#"{"id":"theirs"}"#).expect("write");
        assert_eq!(
            free_path(dir, "A.flac", &[]).expect("free"),
            dir.join("A (3).flac")
        );
        assert_eq!(
            free_path(dir, "B.flac", &[]).expect("free"),
            dir.join("B (2).flac")
        );
        assert_eq!(
            free_path(dir, "C.flac", &[]).expect("free"),
            dir.join("C.flac")
        );
    }

    #[test]
    fn a_free_name_checks_the_last_numbered_name_too_and_fails_when_every_name_is_taken() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path();
        let mut up_to_998 = vec![dir.join("A.flac")];
        up_to_998.extend(numbered(dir, "A", 998));
        assert_eq!(
            free_path(dir, "A.flac", &up_to_998).expect("a free last name"),
            dir.join("A (999).flac")
        );
        let mut every = up_to_998.clone();
        every.push(dir.join("A (999).flac"));
        let error =
            free_path(dir, "A.flac", &every).expect_err("a last name the same placement took");
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(
            error.to_string().contains("No free name for “A.flac”"),
            "{error}"
        );
        std::fs::write(dir.join("A (999).flac.json"), r#"{"id":"theirs"}"#).expect("write");
        let error = free_path(dir, "A.flac", &up_to_998).expect_err("a last name beside a sidecar");
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(
            std::fs::read_to_string(dir.join("A (999).flac.json")).expect("read"),
            r#"{"id":"theirs"}"#
        );
        assert_eq!(names(dir), ["A (999).flac.json"]);
    }

    /// A file of another program at `One.flac`, and a sidecar of another program at each numbered name: no name is
    /// free. Answers the check that every one of them is as it was.
    fn fill_names(album_dir: &Path) -> impl Fn() + use<> {
        std::fs::create_dir_all(album_dir).expect("album");
        let theirs = track(50);
        std::fs::write(album_dir.join("One.flac"), &theirs).expect("write");
        for path in numbered(album_dir, "One", 999) {
            std::fs::write(format!("{}.json", path.display()), r#"{"id":"theirs"}"#)
                .expect("write");
        }
        let album_dir = album_dir.to_path_buf();
        move || {
            assert_eq!(
                sha_at(&album_dir.join("One.flac")),
                sha(&theirs),
                "their file keeps its bytes"
            );
            for path in numbered(&album_dir, "One", 999) {
                assert!(!path.exists(), "nothing is placed at {}", path.display());
                assert_eq!(
                    std::fs::read_to_string(format!("{}.json", path.display())).expect("read"),
                    r#"{"id":"theirs"}"#
                );
            }
        }
    }

    #[tokio::test]
    async fn a_restore_and_a_dismissal_with_no_free_name_keep_the_job_and_its_download() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let check_theirs = fill_names(&storage.join("staging/Artist/Album"));
        let ours = track(51);
        let (pending, pending_dir) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("One.flac", &ours)],
            &[("One.flac", "Artist/Album/One.flac")],
            None,
        );
        write_jobs(storage, &[&pending]);

        let restored = plain(storage);
        let error = error_of(&restored, "pending");
        assert!(error.contains("No free name for “One.flac”"), "{error}");
        assert_eq!(
            sha_at(&pending_dir.join("One.flac")),
            sha(&ours),
            "the download stays"
        );
        let kept = restored.cancel_job("pending").expect("job");
        assert_eq!(kept["status"], "failed", "the dismissal keeps the job");
        let error = kept["error"].as_str().unwrap_or_default();
        assert!(error.contains("No free name"), "{error}");
        assert_eq!(
            sha_at(&pending_dir.join("One.flac")),
            sha(&ours),
            "and the download"
        );
        check_theirs();
        restored.stop();
        let plans: Vec<Value> = saved_jobs(storage)
            .iter()
            .map(|job| json!([job["id"], job["placing"].as_array().map(Vec::len)]))
            .collect();
        assert_eq!(plans, [json!(["pending", 1])], "the plan is still saved");
    }

    /// On Linux, `Clip.flac` and `clip.flac.json` are two files; on APFS or NTFS, the sidecar of another program
    /// pairs with `Clip.flac`. A restore and a dismissal compare names in every case and Unicode form.
    #[tokio::test]
    async fn a_dismissal_after_a_failed_restore_does_not_place_a_planned_name_beside_a_sidecar_in_another_case()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let album_dir = storage.join("staging/Artist/Album");
        std::fs::create_dir_all(&album_dir).expect("album");
        std::fs::write(album_dir.join("clip.flac.json"), r#"{"id":"theirs"}"#).expect("write");
        let ours = track(60);
        let (pending, _) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("Clip.flac", &ours)],
            &[("Clip.flac", "Artist/Album/Clip.flac")],
            None,
        );
        write_jobs(storage, &[&pending]);
        let moves = Arc::new(Moves::default());
        moves.fail.store(true, Ordering::SeqCst);
        let restored = plugin(storage, &moves, &served(&[]), rename_move());
        let error = error_of(&restored, "pending");
        assert!(
            error.contains("disk is full"),
            "the restore moved nothing: {error}"
        );

        moves.fail.store(false, Ordering::SeqCst);
        assert_eq!(
            restored.cancel_job("pending").expect("job")["status"],
            "removed"
        );
        let mut expected = vec![MIRRORED_LIST, "Clip (2).flac", "clip.flac.json"];
        expected.sort_unstable();
        assert_eq!(names(&album_dir), expected);
        assert_eq!(sha_at(&album_dir.join("Clip (2).flac")), sha(&ours));
        assert_eq!(
            std::fs::read_to_string(album_dir.join("clip.flac.json")).expect("read"),
            r#"{"id":"theirs"}"#
        );
        let listed: Value = serde_json::from_str(
            &std::fs::read_to_string(album_dir.join(MIRRORED_LIST)).expect("list"),
        )
        .expect("json");
        assert_eq!(listed, json!(["Clip (2).flac"]));
        restored.stop();
    }

    #[tokio::test]
    async fn a_restore_keeps_each_free_planned_name_a_plan_is_not_reserved_against_itself() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let album_dir = storage.join("staging/Artist/Album");
        let (clip, other) = (track(61), track(62));
        let (pending, _) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("Clip.flac", &clip), ("Other.flac", &other)],
            &[
                ("Clip.flac", "Artist/Album/Clip.flac"),
                ("Other.flac", "Artist/Album/Other.flac"),
            ],
            None,
        );
        write_jobs(storage, &[&pending]);

        let restored = plain(storage);
        assert_eq!(sha_at(&album_dir.join("Clip.flac")), sha(&clip));
        assert_eq!(sha_at(&album_dir.join("Other.flac")), sha(&other));
        let mut expected = vec![MIRRORED_LIST, "Clip.flac", "Other.flac"];
        expected.sort_unstable();
        assert_eq!(names(&album_dir), expected);
        restored.stop();
    }

    #[tokio::test]
    async fn a_restore_that_renames_a_file_skips_a_name_that_another_file_of_the_plan_holds_in_another_case()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        let album_dir = storage.join("staging/Artist/Album");
        std::fs::create_dir_all(&album_dir).expect("album");
        let theirs = track(63);
        std::fs::write(album_dir.join("Song.flac"), &theirs).expect("write");
        let (a, b) = (track(64), track(65));
        // `a.flac` finds its planned name taken; `b.flac` still holds `song (2).flac` in the plan.
        let (pending, _) = job_fixture(
            storage,
            "pending",
            "failed",
            0,
            &[("a.flac", &a), ("b.flac", &b)],
            &[
                ("a.flac", "Artist/Album/Song.flac"),
                ("b.flac", "Artist/Album/song (2).flac"),
            ],
            None,
        );
        write_jobs(storage, &[&pending]);

        let restored = plain(storage);
        assert_eq!(
            sha_at(&album_dir.join("Song.flac")),
            sha(&theirs),
            "their file keeps its bytes"
        );
        assert_eq!(sha_at(&album_dir.join("Song (3).flac")), sha(&a));
        assert_eq!(
            sha_at(&album_dir.join("song (2).flac")),
            sha(&b),
            "the other plan keeps its name"
        );
        let mut expected = vec![MIRRORED_LIST, "Song.flac", "Song (3).flac", "song (2).flac"];
        expected.sort_unstable();
        assert_eq!(names(&album_dir), expected);
        restored.stop();
    }

    #[tokio::test]
    async fn a_mirror_with_no_free_name_fails_before_it_moves_a_file_and_keeps_every_download() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path();
        // The mirror names the album folder after the folder on the peer.
        let album_dir = storage.join("staging/Artist - Album");
        let check_theirs = fill_names(&album_dir);
        let (zero, one) = (track(52), track(53));
        let served = served(&[("Zero.flac", &[&zero]), ("One.flac", &[&one])]);
        let provider = plugin(storage, &Arc::default(), &served, rename_move());
        let error = mirror_album(&provider, &["Zero.flac", "One.flac"])
            .await
            .expect_err("no free name");
        assert!(
            error.message.contains("No free name for “One.flac”"),
            "{}",
            error.message
        );
        assert_eq!(names(&storage.join("staging")), ["Artist - Album"]);
        assert!(!album_dir.join("Zero.flac").exists(), "no file moved");
        check_theirs();
        let work_dirs: Vec<String> = names(storage)
            .into_iter()
            .filter(|name| name.starts_with(".slsk-job-"))
            .collect();
        assert_eq!(work_dirs.len(), 1);
        let work_dir = storage.join(&work_dirs[0]);
        let mut kept: Vec<String> = names(&work_dir)
            .iter()
            .map(|name| sha_at(&work_dir.join(name)))
            .collect();
        kept.sort();
        assert_eq!(
            kept,
            sorted_shas(&[&zero, &one]),
            "both downloads stay in the download folder"
        );
        provider.stop();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use super::*;
    use crate::acquire::OsRandom;
    use crate::providers::soulseek::client::{ClientFuture, ClientSetup, ClientState};
    use crate::providers::soulseek::rank::PeerFile;

    #[cfg(unix)]
    #[test]
    fn an_identity_past_the_apps_safe_integers_is_left_out() {
        let max = (1u64 << 53) - 1;
        assert_eq!(
            identity_of(66306, max).as_deref(),
            Some("66306:9007199254740991")
        );
        assert_eq!(identity_of(66306, max + 1), None);
        assert_eq!(identity_of(max + 1, 12), None);
    }

    struct FlakySessionClient {
        attempts: Arc<AtomicU32>,
    }

    impl Client for FlakySessionClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 55_000,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            _filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            _progress: ProgressFn,
        ) -> ClientFuture<'a, u64> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            let dest = dest.to_path_buf();
            Box::pin(async move {
                if attempt == 0 {
                    return Err("disconnected: server session disconnected".to_owned());
                }
                std::fs::write(&dest, b"flac-data").map_err(|e| e.to_string())?;
                Ok(9)
            })
        }

        fn close(&self) {}
    }

    struct FlakyBackend(Arc<AtomicU32>);

    impl Backend for FlakyBackend {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(FlakySessionClient {
                attempts: self.0.clone(),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn mirror_retries_transient_server_session_disconnect() {
        let dir = tempfile::tempdir().expect("temp dir");
        let attempts = Arc::new(AtomicU32::new(0));
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(FlakyBackend(attempts.clone()))),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "tester".into();
        opts.pass = "secret".into();
        let provider = Provider::new(opts);
        let res = provider
            .mirror(
                &json!({
                    "username": "cameras",
                    "title": "Hypnotize (2005)",
                    "files": [
                        { "filename": "Music\\Hypnotize\\01 - Attack.flac", "size": 9 },
                        { "filename": "Music\\Hypnotize\\02 - Dreaming.flac", "size": 9 }
                    ],
                    "wait": true
                }),
                None,
            )
            .await
            .expect("transient server session disconnect should retry and succeed");
        assert_eq!(res["files"], 2);
        assert_eq!(res["bytes"], 18);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    /// The first client never answers, like the addon after `close()`; later ones answer at once.
    /// `calls` counts the calls each client took.
    struct ReconfigureClient {
        first: bool,
        search_pends: bool,
        calls: Arc<AtomicU32>,
    }

    impl Client for ReconfigureClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 55_000,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.search_pends {
                return Box::pin(std::future::pending());
            }
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.first {
                return Box::pin(std::future::pending());
            }
            let file = PeerFile {
                username: user.to_owned(),
                slots: true,
                filename: "Music\\Album\\01 - One.flac".to_owned(),
                size: 9,
                ..PeerFile::default()
            };
            Box::pin(async move { Ok(vec![file]) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            _filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            progress: ProgressFn,
        ) -> ClientFuture<'a, u64> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // A queue place counts as an answer, so the watchdog keeps waiting: only the close
            // can end the first client's download.
            progress(Progress {
                phase: Phase::Queued,
                bytes: 0,
                total: 9,
                queue: Some(3),
            });
            if self.first {
                return Box::pin(std::future::pending());
            }
            let dest = dest.to_path_buf();
            Box::pin(async move {
                std::fs::write(&dest, b"flac-data").map_err(|e| e.to_string())?;
                Ok(9)
            })
        }

        fn close(&self) {}
    }

    struct ReconfigureBackend {
        made: Arc<AtomicU32>,
        calls: [Arc<AtomicU32>; 2],
        /// Whether a later client's search waits for an answer that never comes, too.
        later_search_pends: bool,
    }

    impl Backend for ReconfigureBackend {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            let index = self.made.fetch_add(1, Ordering::SeqCst) as usize;
            Arc::new(ReconfigureClient {
                first: index == 0,
                search_pends: index == 0 || self.later_search_pends,
                calls: self.calls[index.min(1)].clone(),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_settings_change_ends_pending_calls_and_a_retry_asks_again() {
        let dir = tempfile::tempdir().expect("temp dir");
        let made = Arc::new(AtomicU32::new(0));
        let calls = [Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0))];
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(ReconfigureBackend {
                made: made.clone(),
                calls: calls.clone(),
                later_search_pends: false,
            })),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "alice".into();
        opts.pass = "secret".into();
        let provider = Provider::new(opts);
        let spawn = |payload: Value, action: &'static str| {
            let provider = provider.clone();
            tokio::spawn(async move {
                match action {
                    "browse" => provider.browse(&payload).await,
                    "search" => provider.search(&payload).await,
                    _ => provider.mirror(&payload, None).await,
                }
            })
        };
        let browsing = spawn(json!({ "username": "bob" }), "browse");
        let searching = spawn(json!({ "query": "album" }), "search");
        let mirroring = spawn(
            json!({
                "username": "bob",
                "title": "Album (2001)",
                "files": [{ "filename": "Music\\Album\\01 - One.flac", "size": 9 }],
                "wait": true
            }),
            "mirror",
        );
        for _ in 0..1000 {
            if calls[0].load(Ordering::SeqCst) == 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            calls[0].load(Ordering::SeqCst),
            3,
            "the browse, search and download reached the first client"
        );

        provider.configure(Some("carol"), Some("other"), None);
        for (name, call) in [("browse", browsing), ("search", searching)] {
            let error = tokio::time::timeout(Duration::from_secs(1), call)
                .await
                .expect("a call on the closed client ends within 1 s")
                .expect("task")
                .expect_err("a closed client's call fails");
            assert_eq!(error.reason, Some(SESSION_CLOSED), "{name}");
            assert_eq!(error.status, Some(503), "{name}");
        }

        let retry = tokio::time::timeout(
            Duration::from_secs(1),
            provider.browse(&json!({ "username": "bob" })),
        )
        .await
        .expect("a retried browse is not handed the closed client's request")
        .expect("retry");
        assert_eq!(retry["cached"], false);
        assert_eq!(retry["tracks"], 1);
        assert_eq!(
            made.load(Ordering::SeqCst),
            2,
            "the retry signs in on a new client"
        );

        let mirror = tokio::time::timeout(Duration::from_secs(10), mirroring)
            .await
            .expect("the download on the closed client does not hang the mirror")
            .expect("task");
        assert!(
            mirror.is_ok(),
            "mirror restarts on the new client: {mirror:?}"
        );
    }

    /// A durable download that a settings change cut off retries on the new client and does not
    /// close it: a search that the new client is running meanwhile goes on.
    #[tokio::test(start_paused = true)]
    async fn a_durable_retry_after_a_settings_change_keeps_the_new_client() {
        let dir = tempfile::tempdir().expect("temp dir");
        let made = Arc::new(AtomicU32::new(0));
        let calls = [Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0))];
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(ReconfigureBackend {
                made: made.clone(),
                calls: calls.clone(),
                later_search_pends: true,
            })),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "alice".into();
        opts.pass = "secret".into();
        opts.durable = true;
        let provider = Provider::new(opts);
        let mirroring = tokio::spawn({
            let provider = provider.clone();
            async move {
                provider
                    .mirror(
                        &json!({
                            "username": "bob",
                            "title": "Album (2001)",
                            "files": [{ "filename": "Music\\Album\\01 - One.flac", "size": 9 }],
                            "wait": true
                        }),
                        None,
                    )
                    .await
            }
        });
        for _ in 0..1000 {
            if calls[0].load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            calls[0].load(Ordering::SeqCst),
            1,
            "the download reached the first client"
        );

        provider.configure(Some("carol"), Some("other"), None);
        let searching = tokio::spawn({
            let provider = provider.clone();
            async move { provider.search(&json!({ "query": "album" })).await }
        });
        for _ in 0..1000 {
            if calls[1].load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            calls[1].load(Ordering::SeqCst),
            1,
            "the search reached the new client"
        );

        let mirror = tokio::time::timeout(Duration::from_secs(60), mirroring)
            .await
            .expect("the download retries on the new client")
            .expect("task");
        assert!(
            mirror.is_ok(),
            "mirror finishes on the new client: {mirror:?}"
        );
        assert_eq!(
            made.load(Ordering::SeqCst),
            2,
            "the retry signs in once, on the new client"
        );
        let search = tokio::time::timeout(Duration::from_secs(1), searching).await;
        assert!(
            search.is_err(),
            "the new client's search goes on: {search:?}"
        );
    }

    type ScriptMap = Arc<Mutex<HashMap<String, Vec<Result<Vec<u8>, String>>>>>;

    struct ScriptedDurableClient {
        calls: Arc<Mutex<Vec<String>>>,
        script: ScriptMap,
    }

    impl Client for ScriptedDurableClient {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 0,
            }
        }

        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }

        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn download<'a>(
            &'a self,
            _user: &'a str,
            filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            _progress: ProgressFn,
        ) -> ClientFuture<'a, u64> {
            let filename = filename.to_owned();
            let dest = dest.to_path_buf();
            self.calls.lock().expect("calls").push(filename.clone());
            let next = self
                .script
                .lock()
                .expect("script")
                .get_mut(&filename)
                .and_then(|queue| (!queue.is_empty()).then(|| queue.remove(0)));
            Box::pin(async move {
                match next {
                    Some(Ok(bytes)) => {
                        std::fs::write(&dest, &bytes).map_err(|e| e.to_string())?;
                        Ok(bytes.len() as u64)
                    }
                    Some(Err(err)) => Err(err),
                    None => Err("unexpected download call".to_owned()),
                }
            })
        }

        fn close(&self) {}
    }

    struct ScriptedDurableBackend {
        calls: Arc<Mutex<Vec<String>>>,
        script: ScriptMap,
    }

    impl Backend for ScriptedDurableBackend {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(ScriptedDurableClient {
                calls: self.calls.clone(),
                script: self.script.clone(),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn durable_job_keeps_progress_on_failure_and_resumes_across_restart_and_retry() {
        let dir = tempfile::tempdir().expect("temp dir");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut plan = HashMap::new();
        plan.insert(
            "Music\\Album\\01 - First.flac".to_owned(),
            vec![Ok(b"track-one-bytes".to_vec())],
        );
        plan.insert(
            "Music\\Album\\02 - Second.flac".to_owned(),
            vec![
                Err("upload denied by peer: temporarily unavailable".to_owned()),
                Ok(b"track-two-bytes!".to_vec()),
            ],
        );
        let script = Arc::new(Mutex::new(plan));

        let make_provider = |calls: Arc<Mutex<Vec<String>>>, script: ScriptMap| {
            let mut opts = Options::new(
                dir.path().to_string_lossy(),
                Some(Arc::new(ScriptedDurableBackend { calls, script })),
                Arc::new(OsRandom),
                Arc::new(|| 1_700_000_000_000),
            );
            opts.user = "tester".into();
            opts.pass = "secret".into();
            opts.durable = true;
            Provider::new(opts)
        };

        let first = make_provider(calls.clone(), script.clone());
        let err = first
            .mirror(
                &json!({
                    "username": "peer1",
                    "title": "Test Artist - Test Album (2024)",
                    "files": [
                        { "filename": "Music\\Album\\01 - First.flac", "size": 15 },
                        { "filename": "Music\\Album\\02 - Second.flac", "size": 16 }
                    ],
                    "wait": true
                }),
                None,
            )
            .await
            .expect_err("hard denial on track 2 should fail without wiping track 1");
        assert!(err.message.contains("refused the file"));

        let jobs = first.list_jobs();
        assert_eq!(jobs.len(), 1);
        let job_id = jobs[0]["jobId"].as_str().expect("jobId").to_owned();
        assert_eq!(jobs[0]["status"], "failed");
        assert_eq!(jobs[0]["retryable"], true);
        assert!(dir.path().join(format!(".slsk-job-{job_id}")).exists());
        assert!(dir.path().join(JOBS_FILENAME).exists());
        first.stop();

        // Simulate full app restart on the same storage directory.
        let second = make_provider(calls.clone(), script.clone());
        let restored = second.list_jobs();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0]["jobId"], job_id);
        assert_eq!(restored[0]["status"], "failed");
        assert_eq!(restored[0]["bytes"], 15);

        let retried = second
            .retry_job(&job_id, None)
            .expect("retry_job should restart failed durable job");
        assert_eq!(retried["status"], "queued");

        for _ in 0..20 {
            tokio::task::yield_now().await;
            if second
                .get_job(&job_id)
                .is_some_and(|j| j["status"] == "done")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let finished = second.get_job(&job_id).expect("finished job");
        assert_eq!(finished["status"], "done");
        assert_eq!(finished["bytes"], 31);
        assert!(!dir.path().join(format!(".slsk-job-{job_id}")).exists());

        // Track 1 must NOT have been re-downloaded on retry!
        let recorded_calls = calls.lock().expect("calls").clone();
        assert_eq!(
            recorded_calls,
            vec![
                "Music\\Album\\01 - First.flac",
                "Music\\Album\\02 - Second.flac",
                "Music\\Album\\02 - Second.flac",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn durable_job_retries_transient_error_and_wakes_immediately() {
        let dir = tempfile::tempdir().expect("temp dir");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut plan = HashMap::new();
        plan.insert(
            "Music\\Single\\01 - Wake.flac".to_owned(),
            vec![
                Err("peer stopped sending: stalled".to_owned()),
                Ok(b"resumed-audio".to_vec()),
            ],
        );
        let script = Arc::new(Mutex::new(plan));
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(ScriptedDurableBackend {
                calls: calls.clone(),
                script,
            })),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "tester".into();
        opts.pass = "secret".into();
        opts.durable = true;
        let provider = Provider::new(opts);

        let queued = provider
            .mirror(
                &json!({
                    "username": "peer2",
                    "title": "Wake Artist - Wake Album (2024)",
                    "files": [{ "filename": "Music\\Single\\01 - Wake.flac", "size": 13 }]
                }),
                None,
            )
            .await
            .expect("queued");
        let job_id = queued["job"]["jobId"].as_str().expect("jobId").to_owned();

        for _ in 0..20 {
            tokio::task::yield_now().await;
            if provider
                .get_job(&job_id)
                .is_some_and(|j| j["phase"] == "retrying")
            {
                break;
            }
        }
        assert_eq!(provider.get_job(&job_id).expect("job")["phase"], "retrying");

        // Wake immediately without waiting for the 5-second backoff timer.
        let active = provider.wake_jobs(None);
        assert_eq!(active, 1);
        for _ in 0..20 {
            tokio::task::yield_now().await;
            if provider
                .get_job(&job_id)
                .is_some_and(|j| j["status"] == "done")
            {
                break;
            }
        }
        let finished = provider.get_job(&job_id).expect("done");
        assert_eq!(finished["status"], "done");
        assert_eq!(calls.lock().expect("calls").len(), 2);
    }

    #[tokio::test]
    async fn untagged_multi_track_album_writes_fallback_album_pin() {
        let dir = tempfile::tempdir().expect("temp dir");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut plan = HashMap::new();
        plan.insert(
            "Toxicity\\01 - Prison Song.wav".to_owned(),
            vec![Ok(b"RIFF-untagged-track-1".to_vec())],
        );
        plan.insert(
            "Toxicity\\02 - Needles.wav".to_owned(),
            vec![Ok(b"RIFF-untagged-track-2".to_vec())],
        );
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(ScriptedDurableBackend {
                calls,
                script: Arc::new(Mutex::new(plan)),
            })),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "tester".into();
        opts.pass = "secret".into();
        let provider = Provider::new(opts);

        let result = provider
            .mirror(
                &json!({
                    "username": "peer3",
                    "artist": "System of a Down",
                    "album": "Toxicity",
                    "title": "System of a Down - Toxicity",
                    "wait": true,
                    "files": [
                        { "filename": "Toxicity\\01 - Prison Song.wav", "size": 21 },
                        { "filename": "Toxicity\\02 - Needles.wav", "size": 21 }
                    ]
                }),
                None,
            )
            .await
            .expect("mirror untagged album");
        let folder = result["folder"].as_str().expect("folder");
        let pin_path = dir.path().join("staging").join(folder).join(ALBUM_PIN);
        let raw = std::fs::read_to_string(&pin_path).expect("fallback album pin should exist");
        let pin: Value = serde_json::from_str(&raw).expect("valid pin json");
        let release = pin["release"].as_str().expect("release");
        assert!(release.starts_with("album:"));
        assert_eq!(release.len(), "album:".len() + 20);
        assert_eq!(pin["title"], "System of a Down · Toxicity");
        assert_eq!(pin["artist"], "System of a Down");
    }

    #[tokio::test]
    async fn zero_ingested_with_scan_failures_marks_job_failed() {
        let dir = tempfile::tempdir().expect("temp dir");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut plan = HashMap::new();
        plan.insert(
            "System of a Down - Toxicity\\01 - Prison Song.flac".to_owned(),
            vec![Ok(b"untagged-audio".to_vec())],
        );
        plan.insert(
            "System of a Down - Toxicity\\02 - Needles.flac".to_owned(),
            vec![Ok(b"untagged-audio".to_vec())],
        );
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(ScriptedDurableBackend {
                calls,
                script: Arc::new(Mutex::new(plan)),
            })),
            Arc::new(OsRandom),
            Arc::new(|| 1_700_000_000_000),
        );
        opts.user = "tester".into();
        opts.pass = "secret".into();
        let provider = Provider::new(opts);

        // The import refuses the placed track, named by its path inside the import folder.
        fn placed_folder(dir: &Path, name: &str) -> Option<String> {
            for entry in std::fs::read_dir(dir).ok()?.flatten() {
                let path = entry.path();
                let file_name = entry.file_name().to_string_lossy().into_owned();
                if file_name.starts_with('.') || !path.is_dir() {
                    continue;
                }
                if path.join(name).is_file() {
                    return Some(file_name);
                }
                if let Some(found) = placed_folder(&path, name) {
                    return Some(found);
                }
            }
            None
        }
        let root = dir.path().to_path_buf();
        let failing_host: PlaceAndScan = Arc::new(move |place, _cancelled, _await_late| {
            let root = root.clone();
            Box::pin(async move {
                place()?;
                let folder = placed_folder(&root, "01 - Prison Song.flac").expect("placed");
                Ok(Scan {
                    result: json!({
                        "scanned": 2,
                        "ingested": 0,
                        "failed": [{
                            "file": "01 - Prison Song.flac",
                            "rel": format!("{folder}/01 - Prison Song.flac"),
                            "error": "Channel write failed"
                        }],
                        "items": []
                    }),
                    late: Vec::new(),
                    recorded: None,
                })
            })
        });
        let err = provider
            .mirror(
                &json!({
                    "username": "peer4",
                    "wait": true,
                    "files": [
                        { "filename": "System of a Down - Toxicity\\01 - Prison Song.flac", "size": 14 },
                        { "filename": "System of a Down - Toxicity\\02 - Needles.flac", "size": 14 }
                    ]
                }),
                Some(failing_host),
            )
            .await
            .expect_err("scan failure with 0 ingested must fail job");
        assert!(
            err.message.contains("Channel write failed"),
            "got: {}",
            err.message
        );
    }

    #[tokio::test(start_paused = true)]
    async fn wake_jobs_recovers_stalled_in_flight_durable_download() {
        use std::sync::atomic::AtomicU64;

        struct StallingOnceBackend {
            attempts: Arc<Mutex<usize>>,
        }
        struct StallingOnceClient {
            attempts: Arc<Mutex<usize>>,
            connected: AtomicBool,
        }
        impl Backend for StallingOnceBackend {
            fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
                Arc::new(StallingOnceClient {
                    attempts: self.attempts.clone(),
                    connected: AtomicBool::new(false),
                })
            }
        }
        impl Client for StallingOnceClient {
            fn state(&self) -> ClientState {
                let on = self.connected.load(Ordering::SeqCst);
                ClientState {
                    connected: on,
                    logged_in: on,
                    listen_port: 0,
                }
            }
            fn login<'a>(
                &'a self,
                _host: &'a str,
                _port: u16,
                _user: &'a str,
                _pass: &'a str,
            ) -> ClientFuture<'a, bool> {
                self.connected.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            }
            fn search<'a>(&'a self, _q: &'a str, _wait: u64) -> ClientFuture<'a, Vec<PeerFile>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn browse<'a>(&'a self, _u: &'a str, _t: u64) -> ClientFuture<'a, Vec<PeerFile>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn download<'a>(
                &'a self,
                _user: &'a str,
                _filename: &'a str,
                dest: &'a Path,
                cancel: Arc<AtomicBool>,
                progress: ProgressFn,
            ) -> ClientFuture<'a, u64> {
                let attempts = self.attempts.clone();
                let dest = dest.to_path_buf();
                Box::pin(async move {
                    let n = {
                        let mut count = attempts.lock().expect("attempts");
                        *count += 1;
                        *count
                    };
                    if n == 1 {
                        // Simulate a peer stuck in Queued(place=0) until cancelled by wake_jobs.
                        progress(Progress {
                            phase: Phase::Queued,
                            bytes: 0,
                            total: 12,
                            queue: Some(0),
                        });
                        while !cancel.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        return Err("download cancelled".to_owned());
                    }
                    std::fs::write(&dest, b"recovered-ok").map_err(|e| e.to_string())?;
                    progress(Progress {
                        phase: Phase::Completed,
                        bytes: 12,
                        total: 12,
                        queue: None,
                    });
                    Ok(12)
                })
            }
            fn close(&self) {
                self.connected.store(false, Ordering::SeqCst);
            }
        }

        let dir = tempfile::tempdir().expect("temp dir");
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let attempts = Arc::new(Mutex::new(0usize));
        let mut opts = Options::new(
            dir.path().to_string_lossy(),
            Some(Arc::new(StallingOnceBackend {
                attempts: attempts.clone(),
            })),
            Arc::new(OsRandom),
            {
                let clock = clock.clone();
                Arc::new(move || clock.load(Ordering::SeqCst))
            },
        );
        opts.user = "tester".into();
        opts.pass = "secret".into();
        opts.durable = true;
        let provider = Provider::new(opts);

        let queued = provider
            .mirror(
                &json!({
                    "username": "peer5",
                    "title": "Stall Artist - Stall Album",
                    "files": [{ "filename": "Stall Artist - Stall Album\\01 - Track.flac", "size": 12 }]
                }),
                None,
            )
            .await
            .expect("queued");
        let job_id = queued["job"]["jobId"].as_str().expect("jobId").to_owned();

        // Let attempt 1 enter Queued(place=0), then advance clock past 10s idle and call wake_jobs.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        clock.fetch_add(15_000, Ordering::SeqCst);
        provider.wake_jobs(None);

        for _ in 0..30 {
            tokio::time::advance(Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
            if provider
                .get_job(&job_id)
                .is_some_and(|j| j["status"] == "done")
            {
                break;
            }
        }
        let finished = provider.get_job(&job_id).expect("done");
        assert_eq!(finished["status"], "done");
        assert_eq!(*attempts.lock().expect("attempts"), 2);
    }
}
