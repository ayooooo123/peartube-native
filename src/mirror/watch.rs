//! The `watch-dir` plugin (`scanFolder` and its helpers in `src/mirror.js`): a media file dropped
//! into the import folder is announced once, and a folder of music files becomes one album.
//!
//! Album folders are one level deep. An album's identity is decided once per folder, from every
//! file in it that has tags, before the first track is read: its release id when the tags carry
//! one, else a hash of its names and year. Each track is announced under `<release>:sNNeMM`, with
//! the album as its `title` and its own name in `music`. A folder pinned to a release
//! (`.peartube-album.json`, written by a mirror that was told which album it fills) takes that
//! release over anything its files' tags say.
//!
//! The same sweep runs over `<storage>/staging`, where a mirror puts its files when the import
//! folder cannot take them; its ledger rows carry the `staging:` prefix.

use std::collections::HashSet;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{Ctx, FileStat, IngestError, MirrorError, MirrorFiles, MirrorPlugin};
use crate::acquire::AcquireError;
use crate::app_settings::{js_string, js_truthy};
use crate::node::Node;
use crate::protocol::{MAX_TITLE, is_id, is_js_space, is_media_file, truncate_utf16};
use crate::providers::staging::{
    ALBUM_PIN, Cancelled, LateFile, LateOp, MIRRORED_LIST, Place, PlaceError, Recorded, Scan,
    is_release_id,
};
use crate::tags::{Tags, album_key, parse_tags};

/// The ledger prefix of a file under `<storage>/staging`.
const STAGED: &str = "staging:";
// The tag read is bounded and never through the blob server: a core must not be opened just to name
// a track, and the announce is written from the staged file before the core exists. 1 MiB covers a
// FLAC picture block plus every comment an album carries; a file whose tags sit past it falls back
// to its name.
const TAG_BYTES: usize = 1024 * 1024;

fn sha256_hex(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// `path.basename(path)`.
fn basename(file_path: &str) -> String {
    Path::new(file_path)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `path.basename(path, path.extname(path))`.
fn stem(file_path: &str) -> String {
    let name = basename(file_path);
    match name.rfind('.') {
        Some(index) if index > 0 => name[..index].to_owned(),
        _ => name,
    }
}

fn ascii_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// First `tt` + 6..=10 digits at a word boundary, as the lowercased match text.
fn find_imdb(stem: &str) -> Option<String> {
    let bytes = stem.as_bytes();
    let lower = stem.to_ascii_lowercase();
    let bytes_lower = lower.as_bytes();
    for index in 0..bytes.len() {
        if index > 0 && ascii_word(bytes[index - 1]) {
            continue;
        }
        if bytes_lower.get(index) != Some(&b't') || bytes_lower.get(index + 1) != Some(&b't') {
            continue;
        }
        let mut end = index + 2;
        while end < bytes_lower.len() && bytes_lower[end].is_ascii_digit() {
            end += 1;
        }
        if (6..=10).contains(&(end - index - 2)) {
            return Some(lower[index..end].to_owned());
        }
    }
    None
}

/// First `sNN(eNN)` at a word boundary, as `(NN, NN)`.
fn find_episode(stem: &str) -> Option<(String, String)> {
    let bytes = stem.as_bytes();
    let lower = stem.to_ascii_lowercase();
    let bytes_lower = lower.as_bytes();
    for index in 0..bytes.len() {
        if index > 0 && ascii_word(bytes[index - 1]) {
            continue;
        }
        if bytes_lower.get(index) != Some(&b's') {
            continue;
        }
        let Some(season) = bytes_lower.get(index + 1..index + 3) else {
            continue;
        };
        if !season.iter().all(u8::is_ascii_digit) || bytes_lower.get(index + 3) != Some(&b'e') {
            continue;
        }
        let mut end = index + 4;
        while end < bytes_lower.len() && bytes_lower[end].is_ascii_digit() {
            end += 1;
        }
        if !(2..=3).contains(&(end - index - 4)) {
            continue;
        }
        return Some((
            lower[index + 1..index + 3].to_owned(),
            lower[index + 4..end].to_owned(),
        ));
    }
    None
}

/// What a file is announced as.
#[derive(Debug, Clone, PartialEq)]
pub struct MediaMeta {
    pub id: String,
    pub title: String,
    /// A music track's own name and artist; `title` is then its album.
    pub music: Option<Value>,
}

/// One album folder's identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Album {
    /// `mb:<32 hex>`, `discogs:r<n>` or `album:<20 hex>`.
    pub release: String,
    pub title: String,
    /// The artist a pin names, for files with no tags the importer reads; empty when none does.
    pub artist: String,
    /// How many of its files say something about it.
    pub tracks: usize,
    /// The folder is pinned to the release.
    pub pinned: bool,
}

/// `inferMediaMeta`: a canonical PearTube id (`imdb:tt…:s01e02`, `mb:<release>:s01e03`,
/// `album:<hash>:s01e03`, `imdb:tt…` or `clip:<slug>`) from a file name, its own tags, or a
/// sidecar.
///
/// Music comes first when the file sits in an album folder: an album's identity is the release,
/// not the file name, and a folder of "01 - Intro.flac" files names nothing. The album is decided
/// once per folder and handed in, because a compilation names a different artist on every track
/// and a folder where only some rips carry a MusicBrainz id must still be one album. `position` is
/// the place the file sorts at in its folder.
pub fn infer_media_meta(
    file_path: &str,
    sidecar: Option<&Value>,
    tags: Option<&Tags>,
    album: Option<(&Album, usize)>,
) -> MediaMeta {
    let stem = stem(file_path);
    if let Some(id) = sidecar
        .and_then(|sidecar| sidecar.get("id"))
        .and_then(Value::as_str)
    {
        let id = id.to_lowercase();
        if is_id(&id) {
            let title = sidecar
                .and_then(|sidecar| sidecar.get("title"))
                .filter(|title| js_truthy(title))
                .map_or_else(|| stem.clone(), js_string);
            return MediaMeta {
                id,
                title: truncate_utf16(&title, MAX_TITLE),
                music: None,
            };
        }
    }
    if let Some((album, position)) = album
        && let Some(track) = album_track(&stem, tags, album, position)
    {
        return track;
    }
    if let Some(imdb) = find_imdb(&stem) {
        let episode = find_episode(&stem);
        let clean = |with_episode: bool| {
            let mut text = remove_pattern(&stem, &imdb);
            if with_episode && let Some((season, episode)) = &episode {
                text = remove_pattern(&text, &format!("s{season}e{episode}"));
            }
            let text = text
                .chars()
                .map(|ch| {
                    if matches!(ch, '.' | '_' | '-') {
                        ' '
                    } else {
                        ch
                    }
                })
                .collect::<String>();
            let text = collapse_spaces(&text);
            if text.is_empty() { stem.clone() } else { text }
        };
        let (id, title) = match &episode {
            Some((season, episode)) => (format!("imdb:{imdb}:s{season}e{episode}"), clean(true)),
            None => (format!("imdb:{imdb}"), clean(false)),
        };
        return MediaMeta {
            id,
            title,
            music: None,
        };
    }
    let slug: String = stem
        .to_lowercase()
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect();
    let suffix = if slug.len() >= 4 {
        slug.chars().take(24).collect()
    } else {
        sha256_hex(&stem)[..12].to_owned()
    };
    let title = collapse_spaces(
        &stem
            .chars()
            .map(|ch| if matches!(ch, '.' | '_') { ' ' } else { ch })
            .collect::<String>(),
    );
    let title = if title.is_empty() { stem } else { title };
    MediaMeta {
        id: format!("clip:{suffix}"),
        title,
        music: None,
    }
}

/// A file in an album folder as a track of that album. It joins the album even when its own tags
/// are missing or partial: its track number is its own, else the leading number in its name
/// ("03 - …"), else the place it sits at. A folder of untagged rips is exactly the case tags exist
/// to rescue, so it must not fall through to `clip:`; nor must a lone untagged track in a folder
/// pinned to its album (a single-track mirror). `None` when nothing gives a number, or when the
/// file is alone, untagged and unpinned.
fn album_track(
    stem: &str,
    tags: Option<&Tags>,
    album: &Album,
    position: usize,
) -> Option<MediaMeta> {
    if tags.is_none() && album.tracks <= 1 && !album.pinned {
        return None;
    }
    // The id suffix is `s<disc>e<track>`: an out-of-range number would make an id `decodeOp`
    // rejects, so it is clamped, and 0 means "not stated".
    let stated = |number: Option<u32>, most: u32| number.filter(|n| *n >= 1).map(|n| n.min(most));
    let track = stated(tags.and_then(|tags| tags.track), 999)
        .or_else(|| stated(leading_number(stem), 999))
        .or_else(|| stated(u32::try_from(position).ok(), 999))?;
    let disc = stated(tags.and_then(|tags| tags.disc), 99).unwrap_or(1);
    let said = |text: Option<&String>| text.filter(|text| !text.is_empty()).cloned();
    let named = said(tags.and_then(|tags| tags.title.as_ref()))
        .or_else(|| name_after_number(stem).map(str::to_owned))
        .unwrap_or_else(|| stem.to_owned());
    let mut music = Map::new();
    music.insert("title".into(), json!(named));
    // Who plays it: the file's own tags, else the artist its folder's pin names. With neither the
    // track names no artist at all.
    let artist = tags
        .and_then(|tags| said(tags.artist.as_ref()).or_else(|| said(tags.album_artist.as_ref())))
        .or_else(|| said(Some(&album.artist)));
    if let Some(artist) = artist {
        music.insert("artist".into(), json!(artist));
    }
    Some(MediaMeta {
        id: format!("{}:s{disc:02}e{track:02}", album.release),
        title: album.title.clone(),
        music: Some(Value::Object(music)),
    })
}

/// One to three digits at the start of `stem` that no letter, digit or underscore follows.
fn leading_number(stem: &str) -> Option<u32> {
    let digits = stem.bytes().take_while(u8::is_ascii_digit).count();
    let ends = stem
        .as_bytes()
        .get(digits)
        .is_none_or(|next| !ascii_word(*next));
    ((1..=3).contains(&digits) && ends)
        .then(|| stem[..digits].parse().ok())
        .flatten()
}

/// A track's name without its number: what follows one to three digits and at least one of
/// `-._ ` (spaces around them allowed), when something on one line does.
fn name_after_number(stem: &str) -> Option<&str> {
    let digits = stem.bytes().take_while(u8::is_ascii_digit).count();
    if !(1..=3).contains(&digits) {
        return None;
    }
    // The app's pattern is `\s*[-._ ]+\s*(.+)$`, greedy: each run gives back what the rest needs.
    let prefixes = |text: &str, matches: fn(char) -> bool| -> Vec<usize> {
        let mut ends = vec![0];
        for (at, c) in text.char_indices() {
            if !matches(c) {
                break;
            }
            ends.push(at + c.len_utf8());
        }
        ends
    };
    let separator = |c: char| matches!(c, '-' | '.' | '_' | ' ');
    let line_end = |c: char| matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}');
    let rest = &stem[digits..];
    for space in prefixes(rest, is_js_space).into_iter().rev() {
        let after_space = &rest[space..];
        for marks in prefixes(after_space, separator).into_iter().skip(1).rev() {
            let after_marks = &after_space[marks..];
            for more in prefixes(after_marks, is_js_space).into_iter().rev() {
                let name = &after_marks[more..];
                if !name.is_empty() && !name.contains(line_end) {
                    return Some(name);
                }
            }
        }
    }
    None
}

/// Remove every case-insensitive occurrence of `needle`.
fn remove_pattern(text: &str, needle: &str) -> String {
    let lower = text.to_lowercase();
    let needle_lower = needle.to_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    while let Some(found) = lower[cursor..].find(&needle_lower) {
        let start = cursor + found;
        out.push_str(&text[cursor..start]);
        cursor = start + needle_lower.len();
    }
    out.push_str(&text[cursor..]);
    out
}

fn collapse_spaces(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut space = false;
    for ch in text.trim().chars() {
        if ch == ' ' {
            space = true;
        } else {
            if space && !out.is_empty() {
                out.push(' ');
            }
            space = false;
            out.push(ch);
        }
    }
    out
}

/// One album's identity (`albumIdentity`), from every tagged file in its folder rather than from
/// any single one of them. Each entry is a file's tags and its path, or `None` for a file that has
/// none.
///
/// The release id wins when the folder agrees on one: it is what makes two rips of the same album
/// land on the same tracks, and it survives a rename. The convention tags only some files of a
/// folder, so one id from any file that has it is taken. Without one, the album's names and year
/// are hashed, and `albumKey` folds case, punctuation and accents so a differently-typed folder
/// still agrees.
fn album_identity(files: &[Option<(Tags, &str)>]) -> Option<Album> {
    fn said(text: &Option<String>) -> Option<&str> {
        text.as_deref().filter(|text| !text.is_empty())
    }
    let key_of = |tags: &Tags| {
        let artist = said(&tags.album_artist).or(said(&tags.artist));
        album_key(
            Some(artist.unwrap_or_default()),
            said(&tags.album),
            tags.year,
        )
    };
    let mut mbid = None;
    let mut discogs = None;
    // The albums the files name, in the order first seen, with how many files name each.
    let mut names: Vec<(String, usize)> = Vec::new();
    // Every tagged file names the album, numbered or not (a vinyl rip tags no track numbers); only
    // a numbered one, or a file already announced under a release, vouches for a release id.
    for (tags, _) in files.iter().flatten() {
        let numbered = tags.track.is_some_and(|track| track > 0);
        if mbid.is_none() && numbered {
            mbid = said(&tags.mbid);
        }
        if discogs.is_none() && numbered {
            discogs = said(&tags.discogs);
        }
        if said(&tags.album).is_some() {
            let key = key_of(tags);
            match names.iter_mut().find(|(name, _)| *name == key) {
                Some(entry) => entry.1 += 1,
                None => names.push((key, 1)),
            }
        }
    }
    // The most common album across the folder: a bonus track or a guest credit does not rename the
    // release. The first one named wins a tie.
    let best = names
        .iter()
        .fold(None::<&(String, usize)>, |best, entry| match best {
            Some(best) if best.1 >= entry.1 => Some(best),
            _ => Some(entry),
        })
        .map(|(key, _)| key.as_str());
    if best.is_none() && mbid.is_none() && discogs.is_none() {
        return None;
    }
    let named = files
        .iter()
        .flatten()
        .find(|(tags, _)| said(&tags.album).is_some() && Some(key_of(tags).as_str()) == best);
    let release = match (mbid, discogs, best) {
        (Some(mbid), _, _) => format!("mb:{mbid}"),
        (None, Some(discogs), _) => format!("discogs:r{discogs}"),
        (None, None, best) => format!("album:{}", &sha256_hex(best.unwrap_or_default())[..20]),
    };
    let names: Vec<&str> = named
        .iter()
        .flat_map(|(tags, _)| {
            [
                said(&tags.album_artist).or(said(&tags.artist)),
                said(&tags.album),
            ]
        })
        .flatten()
        .collect();
    let title = truncate_utf16(&names.join(" · "), MAX_TITLE);
    let title = if !title.is_empty() {
        title
    } else {
        Some(named.map(|(_, file)| basename(file)).unwrap_or_default())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "Untitled album".to_owned())
    };
    Some(Album {
        release,
        title,
        artist: String::new(),
        tracks: files.iter().flatten().count(),
        pinned: false,
    })
}

/// What a file already announced as a track of a release vouches for: that release, as tags that
/// name nothing else.
fn imported_release(id: &str) -> Option<Tags> {
    let (release, suffix) = id.rsplit_once(':')?;
    let (season, episode) = suffix.strip_prefix('s')?.split_once('e')?;
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    if !is_release_id(release)
        || season.len() != 2
        || !digits(season)
        || !(2..=3).contains(&episode.len())
        || !digits(episode)
    {
        return None;
    }
    Some(Tags {
        container: "",
        album_artist: None,
        album: None,
        artist: None,
        title: None,
        year: None,
        disc: None,
        track: Some(1),
        mbid: release.strip_prefix("mb:").map(str::to_owned),
        discogs: release.strip_prefix("discogs:r").map(str::to_owned),
    })
}

/// One media file under a scanned root.
struct Found {
    /// Its path from the root: `name`, or `folder/name` for a file of an album.
    rel: String,
    /// Its album folder.
    dir: Option<String>,
    full: String,
    stat: FileStat,
}

fn join(dir: &str, name: &str) -> String {
    Path::new(dir).join(name).to_string_lossy().into_owned()
}

/// `path.resolve(path)`: absolute, with `.` and `..` worked out.
fn resolve(path: &str) -> String {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| PathBuf::from(path));
    let mut out = PathBuf::new();
    for part in absolute.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out.to_string_lossy().into_owned()
}

/// The sweep flag while a provider's save holds it: given back when the save has been imported or
/// has given up, whichever way it leaves.
struct Holding<'a>(&'a AtomicBool);

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Shared state the `watch-dir` plugin keeps between runs.
pub struct WatchState {
    pub(super) ledger: Mutex<Map<String, Value>>,
    pub(super) state_file: String,
    /// One sweep at a time; a delete that follows the owner's removal waits on it too, and so does
    /// a provider's finished save.
    pub(super) scanning: AtomicBool,
    /// How long a provider's finished save waits for another import to finish before it gives up
    /// with nothing placed (`importWaitMs`).
    pub(super) import_wait_ms: u64,
    /// Ledger keys of files whose channel write ran past its limit and still runs: no sweep puts
    /// them a second time (`lateWrites`).
    pub(super) late_writes: Mutex<HashSet<String>>,
    pub(super) watch_dir: Mutex<Option<String>>,
    /// `<storage>/staging`.
    pub(super) staging_dir: String,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) files: Arc<dyn MirrorFiles>,
    pub(super) now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl WatchState {
    /// `mirror-watch.json`, as the app writes it: two spaces a level.
    fn save(&self) {
        let text = {
            let ledger = self.ledger.lock().expect("mirror ledger");
            // `writeJsonState` appends a trailing newline; keep the bytes byte-equal to the app's.
            let mut text = serde_json::to_string_pretty(&*ledger).unwrap_or_default();
            text.push('\n');
            text
        };
        if let Err(error) = self.files.write_state(&self.state_file, &text) {
            eprintln!("mirror watch save failed: {error}");
        }
    }

    pub(super) fn watch_dir(&self) -> Option<String> {
        self.watch_dir.lock().expect("watch dir").clone()
    }

    /// Whether `<storage>/staging` is there to sweep beside the import folder.
    fn has_staging(&self, watch_dir: Option<&str>) -> bool {
        self.files.exists(&self.staging_dir)
            && watch_dir.is_none_or(|dir| resolve(dir) != resolve(&self.staging_dir))
    }

    /// The prefix the ledger rows of a sweep of `dir` carry: none for the import folder.
    pub(super) fn prefix_of(&self, dir: &str) -> &'static str {
        match self.watch_dir() {
            Some(watch_dir) if resolve(&watch_dir) == resolve(dir) => "",
            _ => STAGED,
        }
    }

    /// The first megabyte of a file as tags.
    fn read_tags(&self, full: &str) -> Option<Tags> {
        parse_tags(&self.files.read_head(full, TAG_BYTES)?)
    }

    /// The media files under `root`, in name order, one level of folders deep. A link to a folder
    /// is skipped instead of publishing files from outside the import folder. Dot and `@` names
    /// are skipped, which keeps macOS `._01.flac` and Synology's `@eaDir` out.
    fn list_media(&self, root: &str) -> Vec<Found> {
        let entries = |dir: &str| {
            let mut entries = self.files.list_entries(dir);
            entries.sort_by(|a, b| a.name.encode_utf16().cmp(b.name.encode_utf16()));
            entries.retain(|entry| !entry.name.starts_with(['.', '@']));
            entries
        };
        let stat_of = |path: &str| {
            self.files
                .stat(path)
                .filter(|stat| stat.is_file && stat.size > 0)
        };
        let mut out = Vec::new();
        for entry in entries(root) {
            let full = join(root, &entry.name);
            if entry.is_dir {
                for kid in entries(&full) {
                    if kid.is_dir || !is_media_file(&kid.name) {
                        continue;
                    }
                    let path = join(&full, &kid.name);
                    if let Some(stat) = stat_of(&path) {
                        out.push(Found {
                            rel: format!("{}/{}", entry.name, kid.name),
                            dir: Some(entry.name.clone()),
                            full: path,
                            stat,
                        });
                    }
                }
            } else if is_media_file(&entry.name)
                && let Some(stat) = stat_of(&full)
            {
                out.push(Found {
                    rel: entry.name,
                    dir: None,
                    full,
                    stat,
                });
            }
        }
        out
    }

    /// The release a folder is pinned to (`<folder>/.peartube-album.json`
    /// `{ release, title?, artist? }`), with the title and the artist the pin names (empty when
    /// it names none).
    fn read_album_pin(&self, folder: &str) -> Option<(String, String, String)> {
        let text = self.files.read(&join(folder, ALBUM_PIN))?;
        let pin: Value = serde_json::from_str(&crate::ipc::well_formed(&text)).ok()?;
        let release = pin
            .get("release")?
            .as_str()
            .filter(|id| is_release_id(id))?;
        let named = |key: &str| {
            let text = pin.get(key).and_then(Value::as_str).unwrap_or_default();
            truncate_utf16(text, MAX_TITLE)
        };
        Some((release.to_owned(), named("title"), named("artist")))
    }

    /// One album's identity for the files of a folder (`albumFor`). Files already imported
    /// contribute the id they were stored with, so adding a track to an album that is already on
    /// the channel does not renumber its neighbours when the new file's tags read differently.
    fn album_for(&self, group: &[&Found], root: &str, prefix: &str) -> Option<Album> {
        let said: Vec<Option<(Tags, &str)>> = group
            .iter()
            .map(|file| {
                let imported = {
                    let ledger = self.ledger.lock().expect("mirror ledger");
                    ledger
                        .get(&format!("{prefix}{}", file.rel))
                        .and_then(|row| row.get("id"))
                        .and_then(Value::as_str)
                        .and_then(imported_release)
                };
                imported
                    .or_else(|| self.read_tags(&file.full))
                    .map(|tags| (tags, file.full.as_str()))
            })
            .collect();
        let identity = album_identity(&said);
        let folder = group[0].dir.as_deref().unwrap_or_default();
        let Some((release, title, artist)) = self.read_album_pin(&join(root, folder)) else {
            if identity.is_none() && prefix == STAGED && !folder.is_empty() && group.len() >= 2 {
                let hint = crate::providers::soulseek::place::peer_folder_hint(&format!(
                    "{folder}/track.flac"
                ));
                let artist = hint
                    .as_ref()
                    .map(|h| h.artist.clone())
                    .filter(|a| !a.is_empty())
                    .unwrap_or_default();
                let album_name = hint
                    .as_ref()
                    .map(|h| h.album.clone())
                    .filter(|a| !a.is_empty())
                    .unwrap_or_else(|| folder.to_owned());
                let year = hint.as_ref().and_then(|h| h.year);
                let key = album_key(
                    (!artist.is_empty()).then_some(artist.as_str()),
                    Some(&album_name),
                    year,
                );
                let release = format!("album:{}", &sha256_hex(&key)[..20]);
                let title = if !artist.is_empty() {
                    truncate_utf16(&format!("{artist} · {album_name}"), MAX_TITLE)
                } else {
                    truncate_utf16(&album_name, MAX_TITLE)
                };
                return Some(Album {
                    release,
                    title,
                    artist,
                    tracks: group.len(),
                    pinned: true,
                });
            }
            return identity;
        };
        let title = Some(title)
            .filter(|title| !title.is_empty())
            .or(identity.map(|album| album.title))
            .filter(|title| !title.is_empty())
            .unwrap_or_else(|| folder.to_owned());
        Some(Album {
            release,
            title,
            artist,
            tracks: group.len(),
            pinned: true,
        })
    }

    /// `scanFolder`: one sweep of `dir`, whose ledger rows carry `prefix`. A sweep asked for while
    /// another runs answers `busy` at once.
    pub(super) async fn scan<N>(
        self: &Arc<Self>,
        dir: Option<&str>,
        ctx: &Ctx<N>,
        prefix: &str,
    ) -> Value
    where
        N: Node + 'static,
        N::Error: From<AcquireError>,
    {
        let Some(dir) = dir.filter(|dir| self.files.exists(dir)) else {
            return empty_scan();
        };
        if self.scanning.swap(true, Ordering::SeqCst) {
            return json!({"scanned": 0, "ingested": 0, "busy": true, "items": []});
        }
        let result = self.scan_inner(dir, ctx, prefix).await;
        self.scanning.store(false, Ordering::SeqCst);
        result.result
    }

    /// `placeAndScan`: a provider's finished files and their import as one step. `place` moves the
    /// files into the import folder only once no other sweep holds it, and this sweep starts in
    /// the same step, so no other sweep sees a half-placed album. While it waits nothing is
    /// placed: a save that is cancelled, or that gives up after `import_wait_ms` (a first import
    /// of a large folder can run for hours), leaves nothing behind.
    ///
    /// `await_late`: wait for writes that ran past their limit (after the folder is free again),
    /// so a slow write is reported as imported once it lands, not as failed. A write that never
    /// lands must not hold this save, the saves queued behind it, or a stop: the wait ends after
    /// `import_wait_ms` more, or at a cancel or a close. A write that still runs then stays in
    /// `late`: no sweep puts its file again, and the ledger records it once it lands.
    pub(super) async fn place_and_scan<N>(
        self: &Arc<Self>,
        dir: &str,
        ctx: &Ctx<N>,
        prefix: &str,
        place: Place,
        cancelled: Cancelled,
        await_late: bool,
    ) -> Result<Scan, PlaceError>
    where
        N: Node + 'static,
        N::Error: From<AcquireError>,
    {
        let stopped = || self.closed.load(Ordering::SeqCst) || cancelled();
        let end = (self.now_ms)().saturating_add(self.import_wait_ms);
        // Taking the flag is what ends the wait, so no other sweep starts between that and `place`.
        while self.scanning.swap(true, Ordering::SeqCst) {
            if stopped() {
                return Err(PlaceError::cancelled());
            }
            if (self.now_ms)() >= end {
                return Err(PlaceError {
                    message: format!(
                        "Another import has held the folder for {} s. Nothing was saved; try again when it finishes.",
                        self.import_wait_ms.div_ceil(1000)
                    ),
                    status: Some(503),
                });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _held = Holding(&self.scanning);
        // The folder also comes free when the relay closes (the running import stops between
        // files) or the job was cancelled in the last moment of the wait: neither may place
        // anything.
        if stopped() {
            return Err(PlaceError::cancelled());
        }
        place()?;
        let mut scan = if self.files.exists(dir) {
            self.scan_inner(dir, ctx, prefix).await
        } else {
            Scan {
                result: empty_scan(),
                late: Vec::new(),
                recorded: None,
            }
        };
        drop(_held);
        // The sha256 that the ledger records for `rel` (in `dir`) when the record matches the file
        // as it now is. A sweep also skips a file whose write still runs: that file is not
        // recorded.
        let recorded: Recorded = Arc::new({
            let (state, dir, prefix) = (self.clone(), dir.to_owned(), prefix.to_owned());
            move |rel: &str| {
                let ledger = state.ledger.lock().expect("mirror ledger");
                let row = ledger.get(&format!("{prefix}{rel}"))?;
                let stat = state.files.stat(&join(&dir, rel))?;
                let same = row.get("size").and_then(Value::as_u64) == Some(stat.size)
                    && row.get("mtimeMs").and_then(Value::as_f64) == Some(stat.mtime_ms.trunc());
                same.then(|| row.get("sha256").and_then(Value::as_str).map(str::to_owned))
                    .flatten()
            }
        });
        scan.recorded = Some(recorded);
        if !await_late || scan.late.is_empty() {
            return Ok(scan);
        }
        let landed =
            futures_util::future::join_all(scan.late.iter().map(|late| late.written.clone()));
        let late_end = (self.now_ms)().saturating_add(self.import_wait_ms);
        let bound = async {
            while !self.closed.load(Ordering::SeqCst) && !cancelled() && (self.now_ms)() < late_end
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::select! {
            _ = landed => {}
            () = bound => {}
        }
        let mut items = scan.rows("items").to_vec();
        let mut failed = scan.rows("failed").to_vec();
        let mut late = Vec::new();
        for it in std::mem::take(&mut scan.late) {
            match it.written.clone().now_or_never() {
                Some(Some(op)) => items.push(ingested_item(&it.file, &it.rel, &op)),
                Some(None) => failed.push(
                    json!({ "file": it.file, "rel": it.rel, "error": "Adding to the library failed." }),
                ),
                None => late.push(it),
            }
        }
        if let Value::Object(result) = &mut scan.result {
            result.insert("ingested".into(), json!(items.len()));
            result.insert("failed".into(), Value::Array(failed));
            result.insert("items".into(), Value::Array(items));
        }
        scan.late = late;
        Ok(scan)
    }

    /// Records in the ledger that the file under `key`, as `stat` saw it, was imported as `op`.
    fn record_ingest(&self, key: &str, stat: FileStat, op: &Value) {
        let field = |key: &str| op.get(key).cloned().unwrap_or(Value::Null);
        let mut row = Map::new();
        row.insert("size".into(), json!(stat.size));
        row.insert("mtimeMs".into(), json!(stat.mtime_ms.trunc() as i64));
        row.insert("id".into(), field("id"));
        row.insert("blobs".into(), field("blobs"));
        row.insert("sha256".into(), field("sha256"));
        row.insert("ingestedAt".into(), json!((self.now_ms)()));
        self.ledger
            .lock()
            .expect("mirror ledger")
            .insert(key.to_owned(), Value::Object(row));
        self.save();
    }

    /// A write of `key`'s file that ran past its limit: once it lands, the ledger records the file
    /// while the file still holds the bytes that landed (`landedFile`). A file put under the name
    /// meanwhile is not recorded, so the next sweep adds it; a file whose mtime alone changed is
    /// not written again. Settles with the op once the ledger is up to date, or `None`.
    fn track_late(self: &Arc<Self>, key: String, full: String, late: LateOp) -> LateOp {
        self.late_writes
            .lock()
            .expect("late writes")
            .insert(key.clone());
        let state = self.clone();
        let task = tokio::spawn(async move {
            let op = late.await;
            if let Some(op) = &op {
                let sha256 = js_string(op.get("sha256").unwrap_or(&Value::Null));
                let files = state.files.clone();
                let read = tokio::task::spawn_blocking(move || files.landed_file(&full, &sha256))
                    .await
                    .ok()
                    .flatten();
                if let Some(stat) = read {
                    state.record_ingest(&key, stat, op);
                }
            }
            state.late_writes.lock().expect("late writes").remove(&key);
            op
        });
        async move { task.await.ok().flatten() }.boxed().shared()
    }

    async fn scan_inner<N>(self: &Arc<Self>, dir: &str, ctx: &Ctx<N>, prefix: &str) -> Scan
    where
        N: Node + 'static,
        N::Error: From<AcquireError>,
    {
        let root = resolve(dir);
        let files = self.list_media(&root);
        // Nested folders are albums, so each is identified once; root files are handled one at a
        // time.
        let mut albums: Vec<(&str, Vec<&Found>)> = Vec::new();
        for file in &files {
            let Some(dir) = file.dir.as_deref() else {
                continue;
            };
            match albums.iter_mut().find(|(name, _)| *name == dir) {
                Some((_, group)) => group.push(file),
                None => albums.push((dir, vec![file])),
            }
        }
        let unchanged = |file: &Found| {
            let key = format!("{prefix}{}", file.rel);
            if self.late_writes.lock().expect("late writes").contains(&key) {
                return true;
            }
            let ledger = self.ledger.lock().expect("mirror ledger");
            ledger.get(&key).is_some_and(|row| {
                row.get("size").and_then(Value::as_u64) == Some(file.stat.size)
                    && row.get("mtimeMs").and_then(Value::as_f64)
                        == Some(file.stat.mtime_ms.trunc())
            })
        };
        // An album is identified only when it has a file to import: reading every imported album's
        // tags on each poll would read a megabyte per file for nothing.
        let identities: Vec<(&str, Option<Album>)> = albums
            .iter()
            .filter(|(_, group)| !group.iter().all(|file| unchanged(file)))
            .map(|(name, group)| (*name, self.album_for(group, &root, prefix)))
            .collect();
        let mut scanned = 0u64;
        let mut ingested = Vec::new();
        let mut failed = Vec::new();
        let mut late = Vec::new();
        for file in &files {
            if self.closed.load(Ordering::SeqCst) {
                break;
            }
            scanned += 1;
            if unchanged(file) {
                continue;
            }
            let sidecar_path = format!("{}.json", file.full);
            let sidecar = if self.files.exists(&sidecar_path) {
                self.files
                    .read(&sidecar_path)
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            } else {
                None
            };
            // A file with no track number of its own takes the place it holds in the folder, so a
            // folder of untagged rips still numbers its tracks 1..n.
            let place = file.dir.as_deref().and_then(|dir| {
                let (_, group) = albums.iter().find(|(name, _)| *name == dir)?;
                let position = group.iter().position(|other| other.rel == file.rel)? + 1;
                let identity = identities.iter().find(|(name, _)| *name == dir)?;
                Some((identity.1.as_ref()?, position))
            });
            let tags = file.dir.as_ref().and_then(|_| self.read_tags(&file.full));
            let meta = infer_media_meta(&file.full, sidecar.as_ref(), tags.as_ref(), place);
            let name = basename(&file.rel);
            // One bad file must not stop the album or the scan: the failure is reported in the
            // result, not thrown.
            let op = match self.files.open_read(&file.full) {
                Ok(reader) => {
                    ctx.ingest_stream(&meta.id, &meta.title, reader, false, meta.music)
                        .await
                }
                Err(message) => Err(MirrorError::plain(message).into()),
            };
            let key = format!("{prefix}{}", file.rel);
            let op = match op {
                Ok(op) => op,
                // A write past its limit is recorded once it lands; one that fails leaves the file
                // for the next sweep.
                Err(IngestError {
                    error,
                    late: Some(written),
                }) => {
                    let written = self.track_late(key, file.full.clone(), written);
                    late.push(LateFile {
                        file: name,
                        rel: file.rel.clone(),
                        error: error.message,
                        written,
                    });
                    continue;
                }
                Err(IngestError { error, late: None }) => {
                    failed.push(json!({ "file": name, "rel": file.rel, "error": error.message }));
                    continue;
                }
            };
            self.record_ingest(&key, file.stat, &op);
            ingested.push(ingested_item(&name, &file.rel, &op));
        }
        Scan {
            result: json!({
                "scanned": scanned,
                "ingested": ingested.len(),
                "failed": failed,
                "items": ingested,
            }),
            late,
            recorded: None,
        }
    }

    /// Whether this relay mirrored `full`: its album folder's list names it, or that folder carries
    /// a pin (only a mirror writes one; mirrors made before the list existed have the pin and no
    /// list).
    fn mirrored_here(&self, full: &str, root: &str) -> bool {
        let folder = dirname(full);
        if resolve(&folder) == resolve(root) {
            return false;
        }
        let name = basename(full);
        // The app reads the list through `readJsonState(..., { validate: Array.isArray })`: a list
        // that is there decides, also when it does not name the file; one that cannot be read
        // keeps the file. Only a folder with no list falls back to its pin (mirrors made before
        // the list existed).
        let list = join(&folder, MIRRORED_LIST);
        if self.files.exists(&list) {
            return self
                .files
                .read(&list)
                .and_then(|text| {
                    serde_json::from_str::<Value>(&crate::ipc::well_formed(&text)).ok()
                })
                .and_then(|list| match list {
                    Value::Array(names) => {
                        Some(names.iter().any(|item| item.as_str() == Some(&name)))
                    }
                    _ => None,
                })
                .unwrap_or(false);
        }
        // A list that was moved aside as corrupt (`<list>.corrupt-*`) leaves no proof of which
        // files this relay mirrored, so the pin no longer decides: `readJsonState` throws for a
        // missing file with a backup, and the app keeps the file. The pin and the backup come from
        // one listing, so a folder that cannot be listed keeps its files too.
        let backup = format!("{MIRRORED_LIST}.corrupt-");
        let mut pinned = false;
        for entry in self.files.list_entries(&folder) {
            if entry.name.starts_with(&backup) {
                return false;
            }
            pinned |= entry.name == ALBUM_PIN;
        }
        pinned
    }

    /// Removes an album folder that has no files left, with its pin; a folder that still has some
    /// keeps a list of the mirrored ones that are still there.
    fn drop_empty_album_folder(&self, folder: &str, root: &str) {
        if resolve(folder) == resolve(root) {
            return;
        }
        let left: Vec<String> = self
            .files
            .list_entries(folder)
            .into_iter()
            .map(|entry| entry.name)
            .collect();
        if left
            .iter()
            .any(|name| name != ALBUM_PIN && name != MIRRORED_LIST)
        {
            let list = join(folder, MIRRORED_LIST);
            let listed = left
                .iter()
                .any(|name| name == MIRRORED_LIST)
                .then(|| self.files.read(&list))
                .flatten()
                .and_then(|text| {
                    serde_json::from_str::<Value>(&crate::ipc::well_formed(&text)).ok()
                });
            if let Some(Value::Array(listed)) = listed {
                let still: Vec<Value> = listed
                    .into_iter()
                    .filter(|item| left.iter().any(|name| item.as_str() == Some(name)))
                    .collect();
                let _ = self
                    .files
                    .write(&list, &format!("{}\n", Value::Array(still)));
            }
            return;
        }
        for name in &left {
            if self.files.remove_file(&join(folder, name)) != Ok(true) {
                return;
            }
        }
        self.files.remove_dir(folder);
    }

    /// After the owner removed announces: each `(id, sha256)` this relay imported from a folder
    /// loses its file and its ledger row when this relay mirrored that file, so the next scan has
    /// nothing to import again (`forgetImported`). Mirrored means: it sits in `<storage>/staging`,
    /// or [`Self::mirrored_here`]. A file the owner put in the import folder stays, and so does its
    /// row: the row matches the untouched file, which keeps the scan from importing it again until
    /// the file changes. Scans wait while this runs. Returns `id/sha256` with `deleted` or `kept`
    /// for each file it found.
    /// Counts staged media files in `<storage>/staging` and identifies verified duplicates whose
    /// catalog entry is local, whose on-disk SHA-256 matches (when `drop == true`), and whose
    /// Corestore blob holds every block locally. Deletes verified duplicates only when `drop == true`.
    pub(super) async fn staged_copies<N: Node>(
        &self,
        node: &N,
        drop: bool,
    ) -> Result<crate::node::api::StagedCopiesResult, String> {
        let mut out = crate::node::api::StagedCopiesResult::default();
        if !self.has_staging(self.watch_dir().as_deref()) {
            return Ok(out);
        }
        let staging_root = resolve(&self.staging_dir);
        let Ok(root_meta) = std::fs::symlink_metadata(&staging_root) else {
            return Ok(out);
        };
        if !root_meta.is_dir() {
            return Ok(out);
        }
        if self
            .scanning
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("An import is running; try again when it finishes.".to_owned());
        }
        let _held = Holding(&self.scanning);
        for file in self.list_media(&staging_root) {
            out.files += 1;
            out.bytes = out.bytes.saturating_add(file.stat.size);
            self.inspect_staged_file(node, &staging_root, &file, drop, &mut out)
                .await;
        }
        Ok(out)
    }

    async fn inspect_staged_file<N: Node>(
        &self,
        node: &N,
        staging_root: &str,
        file: &Found,
        drop: bool,
        out: &mut crate::node::api::StagedCopiesResult,
    ) {
        let ledger_key = format!("{STAGED}{}", file.rel);
        let row = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ledger_key)
            .cloned();
        let Some(row) = row else {
            return;
        };
        let row_size = row.get("size").and_then(Value::as_u64).unwrap_or(u64::MAX);
        let row_mtime = row
            .get("mtimeMs")
            .and_then(Value::as_f64)
            .map(|m| m.trunc() as u64);
        let Some(row_id) = row.get("id").and_then(Value::as_str) else {
            return;
        };
        let Some(row_sha256) = row.get("sha256").and_then(Value::as_str) else {
            return;
        };
        if row_size != file.stat.size || row_mtime != Some(file.stat.mtime_ms.trunc() as u64) {
            return;
        }
        let Ok(matches) = node
            .search(Some(row_id), crate::node::api::SearchOptions::default())
            .await
        else {
            return;
        };
        let Some(item) = matches.into_iter().find(|e| {
            e.id == row_id
                && e.sha256 == row_sha256
                && e.size == file.stat.size
                && e.local
                && !e.locked
        }) else {
            return;
        };
        let Ok(Some(op)) = node.find_entry(&item.key).await else {
            return;
        };
        let op_sha256 = op.get("sha256").and_then(Value::as_str).unwrap_or("");
        let op_size = op.get("size").and_then(Value::as_u64).unwrap_or(0);
        let Some(op_blobs) = op.get("blobs").and_then(Value::as_str) else {
            return;
        };
        let Some(op_blob) = op.get("blob") else {
            return;
        };
        let block_offset = op_blob.get("blockOffset").and_then(Value::as_u64);
        let block_length = op_blob.get("blockLength").and_then(Value::as_u64);
        let (Some(block_offset), Some(block_length)) = (block_offset, block_length) else {
            return;
        };
        if op_sha256 != row_sha256 || op_size != file.stat.size || block_length == 0 {
            return;
        }
        let pre_meta = if drop {
            let Ok(Some(meta)) = recorded_file(&file.full, &self.staging_dir, &row, sha256_file)
            else {
                return;
            };
            Some(meta)
        } else {
            None
        };
        if !node
            .has_blob_blocks(op_blobs, block_offset, block_length)
            .await
        {
            return;
        }
        out.copy_files += 1;
        out.copy_bytes = out.copy_bytes.saturating_add(file.stat.size);
        if !drop || !verify_unchanged_staged_file(staging_root, file, pre_meta.as_ref()) {
            return;
        }
        if std::fs::remove_file(&file.full).is_ok() {
            let sidecar = format!("{}.json", file.full);
            if std::path::Path::new(&sidecar).exists() {
                let _ = std::fs::remove_file(&sidecar).ok();
            }
            out.dropped_files += 1;
            out.dropped_bytes = out.dropped_bytes.saturating_add(file.stat.size);
            if file.dir.is_some()
                && let Some(parent) = std::path::Path::new(&file.full).parent()
                && let Some(parent_str) = parent.to_str()
            {
                self.drop_empty_album_folder(parent_str, staging_root);
            }
        }
    }

    pub(super) async fn forget_imported(
        &self,
        gone: &[(String, String)],
    ) -> Vec<(String, &'static str)> {
        let want: Vec<String> = gone
            .iter()
            .map(|(id, sha256)| format!("{id}/{sha256}"))
            .collect();
        let mut out: Vec<(String, &'static str)> = Vec::new();
        for _ in 0..600 {
            if !self.scanning.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.scanning.store(true, Ordering::SeqCst);
        let rows: Vec<(String, Value)> = {
            let ledger = self.ledger.lock().expect("mirror ledger");
            ledger
                .iter()
                .map(|(key, row)| (key.clone(), row.clone()))
                .collect()
        };
        let watch_dir = self.watch_dir();
        let mut changed = false;
        for (key, row) in rows {
            let text = |field: &str| row.get(field).map_or_else(|| "undefined".into(), js_string);
            let file_key = format!("{}/{}", text("id"), text("sha256"));
            if !want.contains(&file_key) {
                continue;
            }
            let keep = |out: &mut Vec<(String, &'static str)>| {
                if !out.iter().any(|(seen, _)| *seen == file_key) {
                    out.push((file_key.clone(), "kept"));
                }
            };
            let staged = key.strip_prefix(STAGED);
            let root = match staged {
                Some(_) => Some(self.staging_dir.as_str()),
                None => watch_dir.as_deref(),
            };
            // A row that names a path outside its root is never followed.
            let inside = root.and_then(|root| {
                let full = resolve(&join(root, staged.unwrap_or(&key)));
                let within = format!("{}{}", resolve(root), std::path::MAIN_SEPARATOR);
                full.starts_with(&within).then_some((full, root))
            });
            let Some((full, root)) =
                inside.filter(|(full, root)| staged.is_some() || self.mirrored_here(full, root))
            else {
                keep(&mut out);
                continue;
            };
            // Another file may have replaced the recorded one at this path; delete only the
            // recorded bytes.
            match recorded_file(&full, root, &row, sha256_file) {
                Ok(Some(_)) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                _ => {
                    keep(&mut out);
                    continue;
                }
            }
            if self.files.remove_file(&full).is_err() {
                keep(&mut out);
                continue;
            }
            let _ = self.files.remove_file(&format!("{full}.json"));
            self.ledger
                .lock()
                .expect("mirror ledger")
                .shift_remove(&key);
            changed = true;
            self.drop_empty_album_folder(&dirname(&full), root);
            match out.iter_mut().find(|(seen, _)| *seen == file_key) {
                Some(entry) => entry.1 = "deleted",
                None => out.push((file_key, "deleted")),
            }
        }
        if changed {
            self.save();
        }
        self.scanning.store(false, Ordering::SeqCst);
        out
    }

    /// Drops any `staging:` ledger row whose `sha256` is missing from the live catalog so the next
    /// staging sweep self-heals albums whose earlier channel append was dropped or unindexed.
    pub(super) fn forget_missing_staged(
        &self,
        present_sha256s: &std::collections::HashSet<String>,
    ) -> usize {
        let mut ledger = self.ledger.lock().expect("mirror ledger");
        let stale: Vec<String> = ledger
            .iter()
            .filter_map(|(key, row)| {
                if !key.starts_with(STAGED) {
                    return None;
                }
                let sha = row
                    .get("sha256")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if sha.is_empty() || !present_sha256s.contains(sha) {
                    Some(key.clone())
                } else {
                    None
                }
            })
            .collect();
        let count = stale.len();
        for key in stale {
            ledger.shift_remove(&key);
        }
        drop(ledger);
        if count > 0 {
            self.save();
        }
        count
    }
}

/// `path.dirname(path)`.
fn dirname(path: &str) -> String {
    Path::new(path)
        .parent()
        .map(|parent| parent.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn empty_scan() -> Value {
    json!({"scanned": 0, "ingested": 0, "items": []})
}

/// One file an import added, as its answer lists it.
fn ingested_item(file: &str, rel: &str, op: &Value) -> Value {
    let field = |key: &str| op.get(key).cloned().unwrap_or(Value::Null);
    json!({
        "file": file,
        "rel": rel,
        "id": field("id"),
        "title": field("title"),
        "size": field("size"),
        "sha256": field("sha256"),
    })
}

pub(super) struct WatchDirPlugin {
    pub(super) state: Arc<WatchState>,
}

impl WatchDirPlugin {
    /// One sweep of the import folder and of `<storage>/staging`, each when it is there; `None`
    /// when neither is.
    async fn sweep<N>(&self, ctx: &Ctx<N>) -> Option<(Option<Value>, Option<Value>)>
    where
        N: Node + 'static,
        N::Error: From<AcquireError>,
    {
        let watch_dir = self.state.watch_dir();
        let staging = self.state.has_staging(watch_dir.as_deref());
        if watch_dir.is_none() && !staging {
            return None;
        }
        let watched = match &watch_dir {
            Some(dir) => Some(self.state.scan(Some(dir), ctx, "").await),
            None => None,
        };
        let staged = match staging {
            true => {
                let dir = self.state.staging_dir.clone();
                Some(self.state.scan(Some(&dir), ctx, STAGED).await)
            }
            false => None,
        };
        Some((watched, staged))
    }
}

/// The two sweeps as one result: what each scanned and imported, added up.
fn merged(watched: Option<&Value>, staged: Option<&Value>, with_busy: bool) -> Value {
    let both = [watched, staged];
    let count = |key: &str| -> u64 {
        both.iter()
            .flatten()
            .filter_map(|scan| scan.get(key)?.as_u64())
            .sum()
    };
    let items: Vec<Value> = both
        .iter()
        .flatten()
        .filter_map(|scan| scan.get("items")?.as_array())
        .flatten()
        .cloned()
        .collect();
    let busy = both
        .iter()
        .flatten()
        .any(|scan| scan.get("busy") == Some(&Value::Bool(true)));
    let mut out = Map::new();
    out.insert("scanned".into(), json!(count("scanned")));
    out.insert("ingested".into(), json!(count("ingested")));
    if with_busy && busy {
        out.insert("busy".into(), json!(true));
    }
    out.insert("items".into(), Value::Array(items));
    Value::Object(out)
}

impl<N: Node + 'static> MirrorPlugin<N> for WatchDirPlugin
where
    N::Error: From<AcquireError>,
{
    fn name(&self) -> &str {
        "watch-dir"
    }

    fn description(&self) -> &str {
        "Ingests media files dropped into the import folder (PEARTUBE_WATCH_DIR) once, tracking fingerprints in mirror-watch.json"
    }

    fn run<'a>(
        &'a self,
        _payload: Value,
        ctx: &'a Ctx<N>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, MirrorError>> + Send + 'a>> {
        Box::pin(async move {
            match self.sweep(ctx).await {
                Some((watched, staged)) => Ok(merged(watched.as_ref(), staged.as_ref(), true)),
                None => Ok(json!({
                    "skipped": true,
                    "reason": "watch_dir_not_configured",
                    "scanned": 0,
                    "ingested": 0,
                    "items": []
                })),
            }
        })
    }

    fn poll<'a>(
        &'a self,
        ctx: &'a Ctx<N>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, MirrorError>> + Send + 'a>> {
        Box::pin(async move {
            if !ctx.node.status().await.writable {
                return Ok(None);
            }
            Ok(self
                .sweep(ctx)
                .await
                .map(|(watched, staged)| merged(watched.as_ref(), staged.as_ref(), false)))
        })
    }

    fn info(&self) -> Value {
        // `/v1/plugins` is public: say whether a folder is watched, never which.
        let tracked = self.state.ledger.lock().expect("mirror ledger").len();
        let watching = self.state.watch_dir().is_some();
        json!({"watching": watching, "trackedFiles": tracked})
    }
}

pub(super) fn load_ledger(files: &dyn MirrorFiles, storage: &str) -> Map<String, Value> {
    let path = format!("{storage}/mirror-watch.json");
    files
        .read_state(&path)
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default()
}

/// Whether files can be made in `dir` (made if missing): a read-only mount reports as present but
/// refuses writes.
pub(super) fn writable_dir(files: &dyn MirrorFiles, dir: &str, now_ms: u64) -> bool {
    let probe = join(
        dir,
        &format!(".peartube-write-{now_ms:x}{:x}", std::process::id()),
    );
    files.mkdirs(dir);
    files.write(&probe, "").is_ok() && files.remove_file(&probe) == Ok(true)
}

/// `isRecordedFile`: the metadata of `full` while it is still the file a ledger `row` recorded, a
/// plain file of its size, mtime and sha256 (`hash`, [`sha256_file`] but in tests), in a folder
/// that a link does not redirect out of `root`, and the same file after the hash as before it.
fn recorded_file(
    full: &str,
    root: &str,
    row: &Value,
    hash: impl FnOnce(&str) -> std::io::Result<String>,
) -> std::io::Result<Option<std::fs::Metadata>> {
    // The folder first: a missing file behind a redirected folder must not count as gone.
    if !std::fs::canonicalize(dirname(full))?.starts_with(std::fs::canonicalize(root)?) {
        return Ok(None);
    }
    let meta = std::fs::symlink_metadata(full)?;
    let stat = super::file_stat(&meta);
    let same = stat.is_file
        && row.get("size").and_then(Value::as_u64) == Some(stat.size)
        && row.get("mtimeMs").and_then(Value::as_f64) == Some(stat.mtime_ms.trunc())
        && row.get("sha256").and_then(Value::as_str) == Some(hash(full)?.as_str())
        && same_file(&std::fs::symlink_metadata(full)?, &meta);
    Ok(same.then_some(meta))
}

fn sha256_file(path: &str) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(crate::protocol::hex_encode(&hasher.finalize()))
}

fn verify_unchanged_staged_file(
    staging_root: &str,
    file: &Found,
    pre: Option<&std::fs::Metadata>,
) -> bool {
    let Ok(root_meta) = std::fs::symlink_metadata(staging_root) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    if file.dir.is_some()
        && let Some(parent) = std::path::Path::new(&file.full).parent()
        && !std::fs::symlink_metadata(parent).is_ok_and(|m| m.is_dir())
    {
        return false;
    }
    let Ok(cur) = std::fs::symlink_metadata(&file.full) else {
        return false;
    };
    cur.len() == file.stat.size && pre.is_some_and(|pre| same_file(&cur, pre))
}

/// `sameFile`: whether `cur` is the file of the earlier `pre`, unchanged.
fn same_file(cur: &std::fs::Metadata, pre: &std::fs::Metadata) -> bool {
    if !cur.is_file() || cur.len() != pre.len() || cur.modified().ok() != pre.modified().ok() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        cur.ino() == pre.ino()
            && cur.dev() == pre.dev()
            && cur.ctime() == pre.ctime()
            && cur.ctime_nsec() == pre.ctime_nsec()
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// `<storage>/staging`.
pub(super) fn staging_dir(storage: &str) -> String {
    join(storage, "staging")
}

/// `path.resolve`, for the host's choice of where mirrors land.
pub(super) fn resolved(path: &str) -> String {
    resolve(path)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex};

    use serde_json::{Map, json};

    use super::{
        ALBUM_PIN, MIRRORED_LIST, STAGED, WatchState, join, recorded_file, sha256_file, staging_dir,
    };
    use crate::mirror::LocalMirrorFiles;
    use crate::providers::staging::note_mirrored;

    /// A watch state over a real import folder at `watch` with one ledger row per `(key, id, sha)`.
    fn state(storage: &str, watch: &str, rows: &[(&str, &str, &str)]) -> WatchState {
        let mut ledger = Map::new();
        for (key, id, sha256) in rows {
            ledger.insert(
                (*key).to_owned(),
                json!({ "id": id, "sha256": sha256, "size": 1, "mtimeMs": 1 }),
            );
        }
        WatchState {
            ledger: Mutex::new(ledger),
            state_file: join(storage, "mirror-watch.json"),
            scanning: AtomicBool::new(false),
            import_wait_ms: 0,
            late_writes: Mutex::new(HashSet::new()),
            watch_dir: Mutex::new(Some(watch.to_owned())),
            staging_dir: staging_dir(storage),
            closed: Arc::new(AtomicBool::new(false)),
            files: Arc::new(LocalMirrorFiles),
            now_ms: Arc::new(|| 0),
        }
    }

    /// The owner's file sits in a pinned album folder whose mirrored list was corrupt and has been
    /// moved aside. With no list to prove which files the relay put there, a removal keeps the
    /// owner's file and its sidecar instead of trusting the pin.
    #[tokio::test]
    async fn a_removal_keeps_every_file_once_the_mirrored_list_was_moved_aside_as_corrupt() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("storage");
        let watch = root.path().join("watch");
        let album = watch.join("Artist - Album (2001)");
        std::fs::create_dir_all(&storage).expect("storage");
        std::fs::create_dir_all(&album).expect("album");
        std::fs::write(album.join(ALBUM_PIN), "{\"releaseId\":\"mb:x\"}\n").expect("pin");
        std::fs::write(album.join("Owner.flac"), b"owner bytes").expect("owner file");
        std::fs::write(album.join("Owner.flac.json"), "{\"id\":\"owner\"}").expect("sidecar");
        std::fs::write(album.join(MIRRORED_LIST), b"[\"Mirrored.flac\"").expect("corrupt list");
        assert!(
            note_mirrored(&album, &["Mirrored.flac".to_owned()]).is_err(),
            "a corrupt list is refused"
        );
        assert!(!album.join(MIRRORED_LIST).exists(), "and moved aside");

        let storage = storage.to_str().expect("utf8");
        let watch = watch.to_str().expect("utf8");
        let key = "Artist - Album (2001)/Owner.flac";
        let id = "a".repeat(64);
        let sha = "b".repeat(64);
        let watch_state = state(storage, watch, &[(key, &id, &sha)]);
        let out = watch_state
            .forget_imported(&[(id.clone(), sha.clone())])
            .await;

        assert_eq!(out, vec![(format!("{id}/{sha}"), "kept")]);
        assert_eq!(
            std::fs::read(album.join("Owner.flac")).expect("owner file stays"),
            b"owner bytes"
        );
        assert!(album.join("Owner.flac.json").exists(), "with its sidecar");
        assert!(
            watch_state.ledger.lock().expect("ledger").contains_key(key),
            "and its row"
        );
    }

    /// A file that replaced a staged copy at its path, and whose own import failed, leaves the old
    /// ledger row. Removing the old entry keeps the replacement and its sidecar, and says so; an
    /// unchanged staged copy still goes.
    #[tokio::test]
    async fn a_removal_keeps_a_different_file_that_replaced_the_staged_copy() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("storage");
        let staging = storage.join("staging");
        std::fs::create_dir_all(&staging).expect("staging");
        let storage = storage.to_str().expect("utf8");
        let watch_state = state(storage, storage, &[]);
        let mut gone = Vec::new();
        for (i, name) in ["resized.mp4", "rewritten.mp4", "same.mp4"]
            .iter()
            .enumerate()
        {
            let path = staging.join(name);
            std::fs::write(&path, vec![i as u8; 4096]).expect("staged copy");
            let full = path.to_str().expect("utf8");
            let stat = super::super::file_stat(&std::fs::symlink_metadata(full).expect("stat"));
            let (id, sha256) = (format!("{i}").repeat(64), sha256_file(full).expect("hash"));
            watch_state.ledger.lock().expect("ledger").insert(
                format!("{STAGED}{name}"),
                json!({ "id": id, "sha256": sha256, "size": stat.size, "mtimeMs": stat.mtime_ms.trunc() as i64 }),
            );
            gone.push((id, sha256));
        }
        // A different file now sits at each path, with its sidecar.
        let resized = staging.join("resized.mp4");
        std::fs::write(&resized, vec![9; 4097]).expect("replacement");
        let rewritten = staging.join("rewritten.mp4");
        let modified = std::fs::metadata(&rewritten)
            .and_then(|meta| meta.modified())
            .expect("mtime");
        std::fs::write(&rewritten, vec![9; 4096]).expect("replacement");
        // Same size and mtime, different bytes: only the hash tells them apart.
        std::fs::File::options()
            .write(true)
            .open(&rewritten)
            .and_then(|file| file.set_modified(modified))
            .expect("set mtime");
        for path in [&resized, &rewritten] {
            std::fs::write(path.with_extension("mp4.json"), "{}").expect("sidecar");
        }

        let out = watch_state.forget_imported(&gone).await;

        let fate = |i: usize| {
            let key = format!("{}/{}", gone[i].0, gone[i].1);
            out.iter()
                .find(|(seen, _)| *seen == key)
                .map(|(_, fate)| *fate)
        };
        assert_eq!(fate(0), Some("kept"), "a replacement of another size stays");
        assert_eq!(fate(1), Some("kept"), "a same-size replacement stays");
        assert_eq!(fate(2), Some("deleted"), "the unchanged copy goes");
        for path in [&resized, &rewritten] {
            assert_eq!(std::fs::read(path).expect("replacement")[0], 9);
            assert!(path.with_extension("mp4.json").exists(), "with its sidecar");
        }
        assert!(!staging.join("same.mp4").exists());
    }

    /// A staged album folder moved out of staging, with a link left at its path, is no longer
    /// staging: removal keeps the file the link leads to.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_removal_keeps_a_staged_copy_whose_album_folder_was_moved_out_and_linked_back() {
        let root = tempfile::tempdir().expect("tempdir");
        let storage = root.path().join("storage");
        let album = storage.join("staging").join("Album");
        std::fs::create_dir_all(&album).expect("album");
        let storage_dir = storage.to_str().expect("utf8");
        let watch_state = state(storage_dir, storage_dir, &[]);
        let mut gone = Vec::new();
        for (i, name) in ["moved.mp4", "missing.mp4"].iter().enumerate() {
            let path = album.join(name);
            std::fs::write(&path, vec![i as u8 + 1; 4096]).expect("staged copy");
            let full = path.to_str().expect("utf8");
            let stat = super::super::file_stat(&std::fs::symlink_metadata(full).expect("stat"));
            let (id, sha256) = (format!("{i}").repeat(64), sha256_file(full).expect("hash"));
            watch_state.ledger.lock().expect("ledger").insert(
                format!("{STAGED}Album/{name}"),
                json!({ "id": id, "sha256": sha256, "size": stat.size, "mtimeMs": stat.mtime_ms.trunc() as i64 }),
            );
            gone.push((id, sha256));
        }
        // The album folder moves out of staging, and a link takes its place.
        let outside = root.path().join("elsewhere");
        std::fs::rename(&album, &outside).expect("move out");
        std::os::unix::fs::symlink(&outside, &album).expect("link");
        // One file is gone from the moved folder; its sidecar is still there.
        std::fs::remove_file(outside.join("missing.mp4")).expect("missing");
        std::fs::write(outside.join("missing.mp4.json"), "{}").expect("sidecar");

        let out = watch_state.forget_imported(&gone).await;

        let kept: Vec<_> = gone
            .iter()
            .map(|(id, sha256)| (format!("{id}/{sha256}"), "kept"))
            .collect();
        assert_eq!(out, kept);
        assert!(
            outside.join("moved.mp4").exists(),
            "the file outside staging survives"
        );
        assert!(
            outside.join("missing.mp4.json").exists(),
            "the sidecar outside staging survives"
        );
    }

    /// A file that takes the path while removal hashes the recorded one is not the recorded file,
    /// so removal keeps it.
    #[test]
    fn a_file_that_replaced_the_staged_copy_while_it_was_hashed_is_kept() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("swapped.mp4");
        std::fs::write(&path, vec![1; 4096])?;
        let full = path.to_str().expect("utf8");
        let stat = super::super::file_stat(&std::fs::symlink_metadata(full)?);
        let row = json!({ "sha256": sha256_file(full)?, "size": stat.size, "mtimeMs": stat.mtime_ms.trunc() as i64 });
        let recorded = recorded_file(full, dir.path().to_str().expect("utf8"), &row, |p| {
            let digest = sha256_file(p);
            let new = dir.path().join("swapped.new");
            std::fs::write(&new, vec![2; 4096])?;
            std::fs::rename(&new, p)?;
            digest
        })?;
        assert!(recorded.is_none(), "removal keeps the replacement");
        Ok(())
    }
}
