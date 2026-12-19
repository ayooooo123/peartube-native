//! What every source provider shares about the staging (import) folder: how an album folder is
//! named and pinned, and how the files a relay put there itself are told from the owner's
//! (`src/providers/staging.js`).
//!
//! A name cut at its length limit inside a surrogate pair ends in U+FFFD here; the app's string
//! holds half a pair until the file system call or `toWellFormed` replaces it with the same. Both
//! count as three bytes toward a name's byte limit.

pub(crate) mod save_jobs;

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

use futures_util::future::{BoxFuture, Shared};
use icu_normalizer::ComposingNormalizerBorrowed;
use serde_json::{Value, json};

use crate::external::store::{StateRead, read_state_bytes};
use crate::protocol::{is_js_space, js_trim, truncate_utf16};

/// A mirror told which album it fills pins its folder to that release in this dot file (skipped by
/// the media walk); the importer then announces every file in the folder under it, whatever the
/// peer's tags say. Peer bytes are never rewritten, so a mirrored file's sha256 is the hash of
/// exactly what the peer served.
pub const ALBUM_PIN: &str = ".peartube-album.json";
/// The files this relay mirrored into an album folder, by name, in this dot file. Deleting an
/// entry deletes its file only when the file is listed here (or sits in `<storage>/staging`, where
/// nothing else writes): a file the owner put in the import folder is theirs, and only its
/// announce goes.
pub const MIRRORED_LIST: &str = ".peartube-mirrored.json";

/// `RELEASE_ID`: `mb:<32 hex>`, `discogs:r<1 to 12 digits>`, `album:<20 hex>` or `yt:<20 hex>`.
/// `yt:` is the YouTube provider's namespace: an album saved from there never answers for an
/// `mb:`/`discogs:`/`album:` release, so nobody asking for a release is handed a lossy copy.
pub fn is_release_id(text: &str) -> bool {
    let hex = |text: &str, len: usize| {
        text.len() == len
            && text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    };
    if let Some(id) = text.strip_prefix("mb:") {
        return hex(id, 32);
    }
    if let Some(id) = text
        .strip_prefix("album:")
        .or_else(|| text.strip_prefix("yt:"))
        .or_else(|| text.strip_prefix("sc:"))
        .or_else(|| text.strip_prefix("rmb:"))
    {
        return hex(id, 20);
    }
    text.strip_prefix("discogs:r").is_some_and(|id| {
        (1..=12).contains(&id.len()) && id.bytes().all(|byte| byte.is_ascii_digit())
    })
}

/// `text` cut to at most `max` UTF-8 bytes, between characters (`clipBytes`). A file name is
/// limited in bytes (255 on most file systems), not in characters: 84 Chinese characters are 252
/// bytes.
pub fn clip_bytes(text: &str, max: usize) -> &str {
    let mut bytes = 0;
    for (at, c) in text.char_indices() {
        bytes += c.len_utf8();
        if bytes > max {
            return &text[..at];
        }
    }
    text
}

/// `path` made absolute, with `.` and `..` taken out (`path.resolve`).
pub(super) fn resolve(path: &Path) -> PathBuf {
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

/// Pin paths whose last read failed (`readJsonState` keeps such a path blocked): every later read
/// fails too, also with the pin gone, until a read finds a valid pin.
fn blocked_pins() -> MutexGuard<'static, HashSet<PathBuf>> {
    static BLOCKED: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(Mutex::default);
    BLOCKED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The release that the [`ALBUM_PIN`] of `dir` names, or `None` when `dir` has no pin
/// (`pinnedRelease`). Fails when a pin is there but cannot be read or names no release, or when
/// only a moved-aside copy of a pin is there: then nothing shows whose folder it is, so no save may
/// take it or write a new pin. The pin stays where it is (no quarantine).
pub(crate) fn pinned_release(dir: &Path) -> Result<Option<String>, String> {
    let path = dir.join(ALBUM_PIN);
    let bytes = match read_state_bytes(&path).map_err(|error| error.message())? {
        StateRead::Missing if blocked_pins().contains(&path) => {
            return Err(format!(
                "State file is quarantined awaiting recovery ({})",
                path.display()
            ));
        }
        StateRead::Missing => return Ok(None),
        StateRead::Loaded { bytes, .. } => bytes,
    };
    let release = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&crate::ipc::well_formed(text)).ok())
        .and_then(|pin| match pin.get("release") {
            Some(Value::String(release)) if !release.is_empty() => Some(release.clone()),
            _ => None,
        });
    match release {
        Some(release) => {
            blocked_pins().remove(&path);
            Ok(Some(release))
        }
        None => {
            blocked_pins().insert(path);
            Err("State file failed schema validation".to_owned())
        }
    }
}

/// Whether a file is at `path`, or its sidecar (`<path>.json`) is (`nameTaken`). A file placed
/// beside a sidecar another program wrote would pair with it: the import reads it as the file's
/// sidecar, and a removal of the file deletes it.
pub(crate) fn name_taken(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
        || std::fs::symlink_metadata(format!("{}.json", path.display())).is_ok()
}

/// The last numbered name [`free_path`] tries: `<stem> (999)<ext>`.
const LAST_FREE_NUMBER: u32 = 999;

/// The key by which a case-insensitive or normalization-insensitive volume (APFS, HFS+, NTFS,
/// exFAT) can compare two names (`nameKey`): `Clip` and `clip`, or `Café` in NFC and in NFD, can
/// be one file there. Two names with one key are never given to two files, on any host.
pub(crate) fn name_key(path: &str) -> String {
    let folded = path.to_uppercase().to_lowercase();
    ComposingNormalizerBorrowed::new_nfc()
        .normalize(&folded)
        .into_owned()
}

/// The keys of the paths in `taken` and of the names in `dir` (none when `dir` is not made yet).
fn taken_keys(dir: &Path, taken: &[PathBuf]) -> std::io::Result<HashSet<String>> {
    let mut keys: HashSet<String> = taken
        .iter()
        .map(|path| name_key(&path.to_string_lossy()))
        .collect();
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                keys.insert(name_key(&dir.join(entry?.file_name()).to_string_lossy()));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(keys)
}

/// `<dir>/<name>`, or `<stem> (2)<ext>` up to `<stem> (999)<ext>` when that name is taken: a mirror
/// never overwrites a file already there, or pairs with a sidecar already there. A name is taken
/// when its key ([`name_key`]) or the key of its sidecar is the key of a name in `dir` or of a path
/// in `taken` (paths already given to other files of the same placement, not on disk yet), or when
/// [`name_taken`] finds it. Fails (`EEXIST`) when every one of those names is taken.
pub(crate) fn free_path(dir: &Path, name: &str, taken: &[PathBuf]) -> std::io::Result<PathBuf> {
    first_free(dir, name, &taken_keys(dir, taken)?)
}

fn first_free(dir: &Path, name: &str, keys: &HashSet<String>) -> std::io::Result<PathBuf> {
    let (stem, ext) = split_ext(name);
    for n in 1..=LAST_FREE_NUMBER {
        let candidate = if n == 1 {
            dir.join(name)
        } else {
            dir.join(format!("{stem} ({n}){ext}"))
        };
        let key = name_key(&candidate.to_string_lossy());
        if !keys.contains(&key) && !keys.contains(&format!("{key}.json")) && !name_taken(&candidate)
        {
            return Ok(candidate);
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        format!(
            "No free name for “{name}” in its folder: “{stem} ({LAST_FREE_NUMBER}){ext}” and every name before it are taken"
        ),
    ))
}

/// A free path in `dir` for each of `names`, all chosen before the first file moves (`freePaths`):
/// two files never get the same name or two names with one key, and a folder with no free name for
/// one file fails the placement before it places any file.
pub(crate) fn free_paths(dir: &Path, names: &[String]) -> std::io::Result<Vec<PathBuf>> {
    let mut keys = taken_keys(dir, &[])?;
    names
        .iter()
        .map(|name| {
            let dest = first_free(dir, name, &keys)?;
            keys.insert(name_key(&dest.to_string_lossy()));
            Ok(dest)
        })
        .collect()
}

/// A file name as its stem and its extension with the dot (`basename(name, ext)` and
/// `extname(name)`): a name that only starts with its dot, and "..", have no extension.
pub(crate) fn split_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(dot) if dot > 0 && name != ".." => name.split_at(dot),
        _ => (name, ""),
    }
}

/// One folder or file name that every file system takes: no separators, reserved or control
/// characters, no leading dots or `@` (a hidden or system folder), at most 140 UTF-16 units and
/// 180 bytes (which leaves room for a track number, an extension, a `[YouTube]` marker and a
/// ` (2)` suffix under 255 bytes), no trailing dots or spaces (`safeSegment`). `fallback` when
/// nothing is left.
pub fn safe_segment(raw: &str, fallback: &str) -> String {
    let reserved = |c: char| {
        matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') || c <= '\u{1f}'
    };
    let spaced = one_space_for(raw, reserved);
    let shown = spaced.trim_start_matches(|c: char| c == '.' || c == '@' || is_js_space(c));
    let single = one_space_for(shown, is_js_space);
    let cut = truncate_utf16(js_trim(&single), 140);
    let clean = clip_bytes(&cut, 180).trim_end_matches(|c: char| c == '.' || is_js_space(c));
    if clean.is_empty() { fallback } else { clean }.to_owned()
}

/// `text` with every run of characters `matches` accepts replaced by one space.
fn one_space_for(text: &str, matches: impl Fn(char) -> bool) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_run = false;
    for c in text.chars() {
        let hit = matches(c);
        if !hit {
            out.push(c);
        } else if !in_run {
            out.push(' ');
        }
        in_run = hit;
    }
    out
}

/// The folder an album is mirrored into (`formatAlbumDir`): `Artist - Album (Year)`, else the
/// caller's title (its ` · ` as ` - `), else the album alone.
pub fn format_album_dir(
    artist: &str,
    album: &str,
    year: Option<u32>,
    fallback_title: &str,
) -> String {
    let dated = |name: String| match year {
        Some(year) => format!("{name} ({year})"),
        None => name,
    };
    if !artist.is_empty() && !album.is_empty() {
        return safe_segment(&dated(format!("{artist} - {album}")), "Mirrored Album");
    }
    if !fallback_title.is_empty() {
        // The app also takes the space around each dot; the segment's one-space rule does that here.
        return safe_segment(&fallback_title.replace('·', " - "), "Mirrored Album");
    }
    if !album.is_empty() {
        return safe_segment(&dated(album.to_owned()), "Mirrored Album");
    }
    "Unknown Artist - Mirrored Album".to_owned()
}

/// Adds `names` to the folder's list of files this relay mirrored ([`MIRRORED_LIST`]), which
/// deletion reads.
pub(crate) fn note_mirrored(dir: &Path, names: &[String]) -> std::io::Result<()> {
    let file = dir.join(MIRRORED_LIST);
    // A corrupt list is moved aside and never overwritten: deletion reads it to tell the files
    // this relay mirrored from the owner's.
    let listed = crate::external::store::load_json_state(&file, Vec::new, |bytes| {
        let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
        match serde_json::from_str::<Value>(&crate::ipc::well_formed(text)) {
            Ok(Value::Array(list)) => Ok(list),
            Ok(_) => Err("State file failed schema validation".to_owned()),
            Err(err) => Err(err.to_string()),
        }
    })
    .map_err(|err| std::io::Error::other(err.message()))?;
    let mut next: Vec<Value> = Vec::new();
    for name in listed
        .into_iter()
        .chain(names.iter().map(|name| json!(name)))
    {
        // A list or an object is never the same as another one, as in the app's `Set`.
        if name.is_array() || name.is_object() || !next.contains(&name) {
            next.push(name);
        }
    }
    let text = format!("{}\n", Value::Array(next));
    crate::external::store::write_json_state_mode(&file, text.as_bytes(), None)
        .map_err(|err| std::io::Error::other(err.message()))
}

/// A provider's finished files moving into the import folder (the app's `place`). The host runs
/// it at most once, and only while no other import holds the folder. What it refuses (a folder
/// that holds other files, 409) reaches the provider as the host's answer.
pub type Place = Box<dyn FnOnce() -> Result<(), PlaceError> + Send>;

/// Whether the save the files belong to was cancelled, or its provider stopped.
pub type Cancelled = Arc<dyn Fn() -> bool + Send + Sync>;

/// Why a host placed or imported nothing: the save was cancelled (`Cancelled`), another import
/// held the folder past the host's limit (503), or `place` itself failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaceError {
    pub message: String,
    pub status: Option<u16>,
}

impl PlaceError {
    /// The save was cancelled, its provider stopped or the host closed: nothing was placed.
    pub fn cancelled() -> Self {
        Self {
            message: "Cancelled".to_owned(),
            status: None,
        }
    }
}

/// A channel write that ran past its limit and still runs: settles with the op once it lands (and
/// the ledger is up to date), or `None` if it fails.
pub type LateOp = Shared<BoxFuture<'static, Option<Value>>>;

/// A file of an import whose channel write still runs (`scan.late`): not failed, not yet imported.
#[derive(Clone)]
pub struct LateFile {
    pub file: String,
    pub rel: String,
    pub error: String,
    pub written: LateOp,
}

/// The sha256 that the ledger records for a path inside the imported folder, when the record
/// matches the file as it now is (`scan.recorded`).
pub type Recorded = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// What one import answers (`scanFolder`'s result): `result` is `{ scanned, ingested, failed,
/// items }` as JSON; `late` lists the files whose write still runs; `recorded` reads the ledger.
#[derive(Clone)]
pub struct Scan {
    pub result: Value,
    pub late: Vec<LateFile>,
    pub recorded: Option<Recorded>,
}

impl Scan {
    /// What a provider with no host to import for it answers: nothing was imported.
    pub fn empty() -> Self {
        Self {
            result: json!({ "scanned": 0, "ingested": 0, "items": [] }),
            late: Vec::new(),
            recorded: None,
        }
    }

    /// The rows of `result[key]` (`items`, `failed`).
    pub fn rows(&self, key: &str) -> &[Value] {
        self.result
            .get(key)
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

/// What one import answers, or why nothing was placed.
pub type PlaceFuture = Pin<Box<dyn Future<Output = Result<Scan, PlaceError>> + Send>>;

/// The host's `placeAndScan`, as a provider is given it. `place` runs once no other import holds
/// the folder, and the import starts in the same step, so no other import sees a half-placed
/// album. While the host waits nothing is placed: a save that is cancelled, or that the host
/// gives up on, leaves nothing behind. With `await_late` (`awaitLate`) the host also waits, for
/// a bounded time, for the writes that ran past their limit; a caller that tracks `late` itself
/// passes false.
pub type PlaceAndScan = Arc<dyn Fn(Place, Cancelled, bool) -> PlaceFuture + Send + Sync>;

/// Whether a row of the import's answer is a file this save placed. By path inside the import
/// folder (the app's `rel === folder/file`): another album's file of the same name is not this
/// save's.
pub fn placed_here(row: &Value, placed: &[String], folder: &str) -> bool {
    let text = |key: &str| row.get(key).and_then(Value::as_str);
    text("file").is_some_and(|file| {
        placed.iter().any(|name| name == file)
            && text("rel")
                .and_then(|rel| rel.strip_prefix(folder))
                .and_then(|rest| rest.strip_prefix('/'))
                == Some(file)
    })
}

#[cfg(test)]
mod name_key_tests {
    use super::*;

    // staging-name-keys.test.js: names that one case-insensitive or normalization-insensitive
    // volume reads as one file get different numbers in one placement.
    fn plan(dir: &Path, names: &[&str]) -> Vec<String> {
        let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
        free_paths(dir, &names)
            .expect("plan")
            .iter()
            .map(|path| {
                path.file_name()
                    .expect("a file name")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    #[test]
    fn names_that_differ_only_in_case_get_different_numbers() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("Album");
        assert_eq!(
            plan(&dir, &["Clip.m4a", "clip.m4a", "CLIP.m4a"]),
            ["Clip.m4a", "clip (2).m4a", "CLIP (3).m4a"]
        );
    }

    #[test]
    fn nfc_and_nfd_forms_of_a_name_get_different_numbers() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("Album");
        assert_eq!(
            plan(&dir, &["Caf\u{e9}.m4a", "Cafe\u{301}.m4a", "CAF\u{c9}.m4a"]),
            ["Caf\u{e9}.m4a", "Cafe\u{301} (2).m4a", "CAF\u{c9} (3).m4a"]
        );
    }

    #[test]
    fn a_numbered_name_takes_that_number_for_every_case() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("Album");
        assert_eq!(
            plan(&dir, &["Clip (2).m4a", "clip.m4a", "CLIP.m4a"]),
            ["Clip (2).m4a", "clip.m4a", "CLIP (3).m4a"]
        );
    }

    #[test]
    fn a_planned_path_in_taken_takes_the_names_with_its_key() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("Album");
        assert_eq!(
            free_path(&dir, "clip.m4a", &[dir.join("Clip.m4a")]).expect("free"),
            dir.join("clip (2).m4a")
        );
    }

    #[test]
    fn a_file_or_sidecar_in_the_folder_takes_the_names_with_its_key() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path();
        std::fs::write(dir.join("Clip.m4a"), "the owner's clip").expect("file");
        std::fs::write(dir.join("clip (2).m4a.json"), "{\"id\":\"theirs\"}").expect("sidecar");
        assert_eq!(plan(dir, &["CLIP.m4a"]), ["CLIP (3).m4a"]);
        assert_eq!(
            std::fs::read_to_string(dir.join("Clip.m4a")).expect("kept"),
            "the owner's clip"
        );
    }

    // provider-placement-names.test.js: a pin that does not show whose folder it is blocks every
    // read, also once it is gone, until a valid pin is there; the pin is never moved aside.
    #[test]
    fn a_bad_pin_blocks_every_read_until_a_valid_pin_is_there() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path();
        assert_eq!(pinned_release(&dir.join("no folder")), Ok(None));
        let pin = dir.join(ALBUM_PIN);
        std::fs::write(&pin, r#"{"release":"yt:abc","title":"Album"}"#).expect("pin");
        assert_eq!(pinned_release(dir), Ok(Some("yt:abc".to_owned())));
        for text in [
            "{\"release\":\"yt:",
            "null\n",
            "{\"title\":\"Album\"}\n",
            "{\"release\":\"\"}\n",
        ] {
            std::fs::write(&pin, text).expect("bad pin");
            for _ in 0..2 {
                let error = pinned_release(dir).expect_err(text);
                assert!(error.to_lowercase().contains("state file"), "{error}");
            }
            assert_eq!(std::fs::read_to_string(&pin).expect("kept"), text);
        }
        std::fs::remove_file(&pin).expect("rm");
        assert!(
            pinned_release(dir).is_err(),
            "the pin is gone, the block stays"
        );
        std::fs::write(&pin, r#"{"release":"yt:abc"}"#).expect("pin");
        assert_eq!(pinned_release(dir), Ok(Some("yt:abc".to_owned())));
        std::fs::remove_file(&pin).expect("rm");
        assert_eq!(pinned_release(dir), Ok(None));
    }
}
