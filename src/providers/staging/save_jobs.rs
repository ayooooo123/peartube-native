//! The save jobs of the YouTube, SoundCloud, and Rumble providers (`src/providers/save-jobs.js`):
//! one job as `/v1/jobs` lists it, the list kept in `<storage>/<name>-jobs.json` across restarts,
//! the move of the saved files into the import folder, and the result of their import.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, Weak};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use serde_json::{Map, Value, json};

use super::{ALBUM_PIN, PlaceError, Scan, free_paths, note_mirrored, pinned_release, placed_here};
use crate::app_settings::{js_string, js_truthy};
use crate::external::store::{Replacement, load_json_state, replace_json_state};
use crate::identify::Controller;
use crate::protocol::truncate_utf16;
use crate::providers::youtube::YoutubeError;

/// Above this many jobs, the oldest finished jobs go first…
const JOBS_MOST: usize = 48;
/// …down to this many.
const JOBS_KEPT: usize = 32;

/// What a file that the import did not reach shows (it stopped at a close, or another write of
/// that path still runs).
const NOT_REACHED: &str = "The import did not add this file. The next import adds it.";
/// What a file whose late library write failed shows.
const WRITE_FAILED: &str = "Adding to the library failed.";
/// A finished job stays in the list across restarts for this long.
const FINISHED_JOB_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// What a save shows that was placing or importing its files when the engine closed.
const CLOSED_WHILE_IMPORTING: &str = "The app closed while this album was being added to the library. The next import adds the files it placed.";
/// A save whose job list could not be written before its first file moved.
const LIST_NOT_SAVED: &str = "The job list could not be saved, so no file was moved.";
/// What did not happen when a request's change does not hold.
const NOT_STARTED: &str = "the save was not started";
const NOT_CANCELLED: &str = "the job was not cancelled";
const NOT_REMOVED: &str = "the job was not removed";
/// A save that placed its files while the list on disk still has it importing.
const PLACED_UNSAVED: &str = "The files were placed, but the job list could not be saved. The next import adds any file this save did not.";
/// The end of a failed save's error when the list on disk still has it runnable.
const RUNS_AGAIN: &str =
    "The job list could not record this, so the next start runs the save again.";

type Reply = Result<Value, YoutubeError>;
type Waiters = Mutex<Option<Vec<tokio::sync::oneshot::Sender<Reply>>>>;
type Turn = Shared<BoxFuture<'static, ()>>;

/// One save, as `/v1/jobs` lists it.
pub(crate) struct Job {
    pub id: String,
    /// Stored for reconciliation, never exposed in a job response.
    pub account_key: String,
    /// The provider's name (`plugin` and `source`).
    pub plugin: &'static str,
    /// Aborting it ends the running download; the save then ends as cancelled.
    pub controller: Controller,
    /// Only active runners accept waiters. An unclaimed restart job has no result to join.
    pub waiters: Waiters,
    pub record: Mutex<JobRecord>,
}

pub(crate) struct JobRecord {
    /// The release (or entry) the save fills (`id`).
    pub release: String,
    pub title: String,
    /// Rumble's `audio`: whether the save keeps only the sound. `None` for a provider without it.
    pub audio: Option<bool>,
    /// `queued` (behind another save), `transferring`, `announcing`, `done`, `failed` or
    /// `cancelled`.
    pub status: &'static str,
    pub phase: &'static str,
    pub created: u64,
    pub file: String,
    pub file_index: usize,
    pub file_count: usize,
    pub speed: u64,
    pub bytes: u64,
    /// A provider that does not state a size before the download has no percentage for the album.
    pub total: Option<u64>,
    pub error: Option<String>,
    /// Files that could not be saved or imported while the rest were: `{ track, title, error }`.
    pub skipped: Vec<Value>,
    pub note: Option<String>,
    /// Where `note` stands among the job's keys (`delete job.note`, then a later `job.note = …`).
    pub note_key: NoteKey,
    pub progress_at: u64,
    /// The size and the sha256 of each file the import added, once the import has answered.
    pub done: Option<(u64, Vec<Value>)>,
}

impl Job {
    pub fn record(&self) -> MutexGuard<'_, JobRecord> {
        self.record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn status(&self) -> &'static str {
        self.record().status
    }

    /// `publicJob`: `idleMs` is how long a waiting or transferring job has gone without a new byte.
    pub fn view(&self, now: u64) -> Map<String, Value> {
        self.fields(now, false)
    }

    fn fields(&self, now: u64, persisted: bool) -> Map<String, Value> {
        let record = self.record();
        let mut out = Map::new();
        out.insert("jobId".into(), json!(self.id));
        out.insert("id".into(), json!(record.release));
        out.insert("title".into(), json!(record.title));
        out.insert("plugin".into(), json!(self.plugin));
        out.insert("source".into(), json!(self.plugin));
        if let Some(audio) = record.audio {
            out.insert("audio".into(), json!(audio));
        }
        out.insert("channel".into(), json!(true));
        out.insert("private".into(), json!(false));
        out.insert("status".into(), json!(record.status));
        out.insert("phase".into(), json!(record.phase));
        out.insert("created".into(), json!(record.created));
        out.insert("peer".into(), Value::Null);
        out.insert("queuePlace".into(), Value::Null);
        out.insert("file".into(), json!(record.file));
        out.insert("fileIndex".into(), json!(record.file_index));
        out.insert("fileCount".into(), json!(record.file_count));
        if !persisted {
            out.insert("speed".into(), json!(record.speed));
        }
        out.insert("bytes".into(), json!(record.bytes));
        out.insert("total".into(), json!(record.total));
        out.insert("error".into(), json!(record.error));
        out.insert("skipped".into(), json!(record.skipped));
        if record.note_key == NoteKey::Initial {
            out.insert("note".into(), json!(record.note));
        }
        // `enqueue` adds the private account key before the import adds size and hashes.
        if persisted {
            out.insert("accountKey".into(), json!(self.account_key));
        }
        if let Some((size, sha256s)) = &record.done {
            out.insert("size".into(), json!(size));
            out.insert("sha256s".into(), json!(sha256s));
        }
        if record.note_key == NoteKey::Readded {
            out.insert("note".into(), json!(record.note));
        }
        if !persisted {
            let idle = matches!(record.status, "queued" | "transferring")
                .then(|| now.saturating_sub(record.progress_at));
            out.insert("idleMs".into(), json!(idle));
        }
        out
    }
}

/// The place of `note` among a job's keys: the app deletes the key when an answered import leaves
/// nothing to say, and a later note is added after `size` and `sha256s`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum NoteKey {
    #[default]
    Initial,
    Deleted,
    Readded,
}

/// `job.note` for the `skipped` files: "2 of 9 tracks not saved: …" (`skippedNote`).
pub(crate) fn skipped_note(skipped: &[Value], count: usize, noun: &str) -> String {
    let said: Vec<String> = skipped
        .iter()
        .map(|entry| {
            format!(
                "{} ({})",
                entry["title"].as_str().unwrap_or_default(),
                entry["error"].as_str().unwrap_or_default()
            )
        })
        .collect();
    truncate_utf16(
        &format!(
            "{} of {count} {noun} not saved: {}",
            skipped.len(),
            said.join("; ")
        ),
        600,
    )
}

/// One saved file on its way into the import folder (`{ path, name, sidecar }`).
pub(crate) struct PlaceFile {
    pub path: PathBuf,
    /// The name it is saved under, before a free name is chosen.
    pub name: String,
    /// The text of a `<name>.json` written beside the file.
    pub sidecar: Option<String>,
}

/// Moves the saved `files` into `final_dir` under free names, and lists them as mirrored
/// (`placeFiles`). `placed` gets the name of each file placed. With `pin` (`{ release, title,
/// artist }`), the folder must be empty or pinned to the same release: a pin written into a folder
/// of the owner's files would re-file them under the provider's release. A pin that cannot be read
/// fails the save, and stays as it is. Every name is chosen before the folder or the pin is
/// written: a folder with no free name for one file fails the save before it places any file. A
/// file placed before a failed move or sidecar write is in the mirrored list, so a removal of the
/// album deletes it.
pub(crate) fn place_files(
    final_dir: &Path,
    folder_name: &str,
    pin: Option<&Value>,
    files: &[PlaceFile],
    placed: &mut Vec<String>,
) -> Result<(), PlaceError> {
    let io = |error: std::io::Error| PlaceError {
        message: error.to_string(),
        status: None,
    };
    if let Some(pin) = pin {
        let pinned = pinned_release(final_dir).map_err(|_| PlaceError {
            message: format!("The folder “{folder_name}” holds an album pin that cannot be read"),
            status: Some(409),
        })?;
        let held = || {
            std::fs::read_dir(final_dir)
                .map(|entries| {
                    entries.flatten().any(|entry| {
                        let name = entry.file_name();
                        !name.to_string_lossy().starts_with(['.', '@'])
                    })
                })
                .unwrap_or(false)
        };
        let taken = match pinned {
            Some(pinned) => pin.get("release").and_then(Value::as_str) != Some(pinned.as_str()),
            None => held(),
        };
        if taken {
            return Err(PlaceError {
                message: format!("The folder “{folder_name}” already holds other files"),
                status: Some(409),
            });
        }
    }
    let names: Vec<String> = files.iter().map(|file| file.name.clone()).collect();
    let dests = free_paths(final_dir, &names).map_err(io)?;
    std::fs::create_dir_all(final_dir).map_err(io)?;
    if let Some(pin) = pin {
        std::fs::write(final_dir.join(ALBUM_PIN), format!("{pin}\n")).map_err(io)?;
    }
    let moved = files.iter().zip(&dests).try_for_each(|(file, dest)| {
        // Across file systems a rename fails: copy.
        if std::fs::rename(&file.path, dest).is_err() {
            std::fs::copy(&file.path, dest)?;
        }
        let name = dest
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !placed.contains(&name) {
            placed.push(name);
        }
        if let Some(sidecar) = &file.sidecar {
            std::fs::write(format!("{}.json", dest.display()), sidecar)?;
        }
        Ok(())
    });
    if !placed.is_empty() {
        note_mirrored(final_dir, placed).map_err(io)?;
    }
    moved.map_err(io)
}

/// One download of a save, as its import's answer names it: the name it was saved under and the
/// track it is.
#[derive(Clone)]
pub(crate) struct SavedFile {
    pub file: String,
    pub track: Option<u32>,
    pub title: String,
}

/// What a save counts and calls its files in what it shows.
pub(crate) struct Counted {
    pub count: usize,
    /// What the save counts ("tracks").
    pub noun: &'static str,
    /// What the error calls the files ("tracks", "media").
    pub saved: &'static str,
}

/// Puts `file` in the job's `skipped` list as not imported.
fn skip(record: &mut JobRecord, got: &[SavedFile], file: &str, error: &str) {
    let saved = got.iter().find(|saved| saved.file == file);
    record.skipped.push(json!({
        "track": saved.and_then(|saved| saved.track),
        "title": saved.map_or(file, |saved| saved.title.as_str()),
        "error": format!("Not imported: {}", truncate_utf16(error, 160)),
    }));
}

/// The state and the note of a job whose import has answered, for what is known now: `left` of
/// its files are still being added to the library.
fn show(record: &mut JobRecord, left: usize, counted: &Counted) {
    let mut notes = Vec::new();
    if !record.skipped.is_empty() {
        notes.push(skipped_note(&record.skipped, counted.count, counted.noun));
    }
    if left > 0 {
        notes.push(format!(
            "{left} of {} {} are still being added to the library.",
            counted.count, counted.noun
        ));
    }
    if notes.is_empty() {
        record.note = None;
        record.note_key = NoteKey::Deleted;
    } else {
        record.note = Some(truncate_utf16(&notes.join(" "), 600));
        if record.note_key == NoteKey::Deleted {
            record.note_key = NoteKey::Readded;
        }
    }
    (record.status, record.phase) = if left > 0 {
        ("announcing", "importing")
    } else {
        ("done", "done")
    };
}

/// Ends a save after the album's own import (`finishSave`): a placed file that the import refused
/// joins `skipped`, and the job is done. While a placed file's library write still runs
/// (`scan.late`), the job stays at "importing" and its note counts the file; each such write ends
/// that wait when it settles: a write that lands adds its file's sha256, a write that fails puts
/// its file in `skipped`. A placed file counts as imported only on evidence: this import's write
/// of it landed (`items`), or the ledger records it (`recorded`, from an earlier import). A file
/// that the import did not reach is skipped. Fails when the import took none of the placed files.
#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_save(
    job: &Arc<Job>,
    scan: &Scan,
    placed: &[String],
    folder_name: &str,
    got: &[SavedFile],
    done_bytes: u64,
    counted: Counted,
    changed: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<Value, PlaceError> {
    let rel_of = |name: &str| format!("{folder_name}/{name}");
    let mine = |row: &&Value| placed_here(row, placed, folder_name);
    let refused: Vec<(String, String)> = scan
        .rows("failed")
        .iter()
        .filter(mine)
        .map(|row| {
            (
                js_string(&row["file"]),
                row.get("error").map(js_string).unwrap_or_default(),
            )
        })
        .collect();
    let pending: Vec<_> = scan
        .late
        .iter()
        .filter(|late| placed.contains(&late.file) && late.rel == rel_of(&late.file))
        .cloned()
        .collect();
    let wrote: HashMap<String, String> = scan
        .rows("items")
        .iter()
        .filter(mine)
        .filter_map(|item| {
            let sha256 = item.get("sha256").and_then(Value::as_str)?;
            Some((js_string(&item["file"]), sha256.to_owned()))
        })
        .collect();
    let sha_of = |name: &str| {
        wrote.get(name).cloned().or_else(|| {
            scan.recorded
                .as_ref()
                .and_then(|recorded| recorded(&rel_of(name)))
        })
    };
    let open = |name: &String| {
        refused.iter().any(|(file, _)| file == name)
            || pending.iter().any(|late| &late.file == name)
    };
    let missed: Vec<&String> = if scan.recorded.is_some() {
        placed
            .iter()
            .filter(|name| !open(name) && sha_of(name).is_none())
            .collect()
    } else {
        Vec::new()
    };
    let imported = placed.len() - refused.len() - missed.len();
    {
        let mut record = job.record();
        for (file, error) in &refused {
            skip(&mut record, got, file, error);
        }
        for file in &missed {
            skip(&mut record, got, file, NOT_REACHED);
        }
    }
    if imported == 0 {
        let error = refused
            .first()
            .map_or(NOT_REACHED, |(_, error)| error.as_str());
        return Err(PlaceError {
            message: format!(
                "The relay could not import the saved {}: {error}",
                counted.saved
            ),
            status: Some(500),
        });
    }
    let sha256s: Vec<Value> = placed
        .iter()
        .filter_map(|name| sha_of(name))
        .map(Value::String)
        .collect();
    let skipped = {
        let mut record = job.record();
        record.bytes = done_bytes;
        record.total = Some(done_bytes);
        record.done = Some((done_bytes, sha256s));
        show(&mut record, pending.len(), &counted);
        record.skipped.clone()
    };
    let result = json!({
        "jobId": job.id,
        "id": job.record().release,
        "folder": folder_name,
        "files": imported,
        "bytes": done_bytes,
        "ingested": scan.result.get("ingested").filter(|count| js_truthy(count)).cloned().unwrap_or(json!(0)),
        "pending": pending.len(),
        "items": scan.rows("items"),
        "skipped": skipped,
    });
    if !pending.is_empty() {
        // How many writes still run, and how many placed files still count as imported.
        let tally = Arc::new(Mutex::new((pending.len(), imported)));
        let counted = Arc::new(counted);
        let got: Arc<[SavedFile]> = got.into();
        for late in pending {
            let (job, tally, counted, got, changed) = (
                job.clone(),
                tally.clone(),
                counted.clone(),
                got.clone(),
                changed.clone(),
            );
            tokio::spawn(async move {
                let op = late.written.await;
                {
                    let mut tally = tally
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let mut record = job.record();
                    tally.0 -= 1;
                    match &op {
                        Some(op) => {
                            if let Some((_, sha256s)) = record.done.as_mut() {
                                sha256s.push(op.get("sha256").cloned().unwrap_or(Value::Null));
                            }
                        }
                        None => {
                            skip(&mut record, &got, &late.file, WRITE_FAILED);
                            tally.1 -= 1;
                        }
                    }
                    show(&mut record, tally.0, &counted);
                    if tally.1 == 0 {
                        fail_save(
                            &mut record,
                            &format!(
                                "The relay could not import the saved {}: {WRITE_FAILED}",
                                counted.saved
                            ),
                            false,
                        );
                    }
                }
                changed();
            });
        }
    }
    // A done save that the list could not record fails, as the next start would show it.
    if !changed() {
        let record = job.record();
        if record.status == "failed" {
            return Err(PlaceError {
                message: record.error.clone().unwrap_or_default(),
                status: Some(503),
            });
        }
    }
    Ok(result)
}

/// Ends a run that failed or was cancelled (`failSave`); the message the save fails with.
pub(crate) fn fail_save(record: &mut JobRecord, message: &str, cancelled: bool) -> String {
    if cancelled {
        record.status = "cancelled";
        record.phase = "cancelled";
    } else {
        record.status = "failed";
        record.phase = "failed";
        record.error = Some(truncate_utf16(message, 300));
    }
    record.speed = 0;
    record
        .error
        .clone()
        .unwrap_or_else(|| "Cancelled".to_owned())
}

/// Starts each save that a restart brought back queued (`resume`): `start(request, resumed)` is
/// the provider's `mirror`, which replaces the queued job with a running one under the same id. A
/// job the provider can no longer run (the source is unavailable now, or the request is refused)
/// ends failed, with the reason. `job` finds a job of the provider by id.
pub(crate) fn resume_saves(
    store: &JobStore,
    job: impl Fn(&str) -> Option<Arc<Job>> + Send + 'static,
    start: impl Fn(Value, Arc<Job>) -> BoxFuture<'static, Result<(), String>> + Send + 'static,
    changed: impl Fn() + Send + 'static,
) {
    let restored = store.take_restored();
    if restored.is_empty() {
        return;
    }
    let list = store.kept.clone();
    // One after another, so the saves queue in the order they were asked for.
    tokio::spawn(async move {
        for (queued, request) in restored {
            if queued.status() != "queued" || queued.controller.is_aborted() {
                continue;
            }
            if let Err(message) = start(request, queued.clone()).await {
                // A failed admission cannot turn a shutdown or a concurrent Cancel into
                // a permanent failure. Check the same identity under the same lock here.
                let kept = list.lock().unwrap_or_else(|error| error.into_inner());
                if kept.retired
                    || kept.frozen.is_some()
                    || !job(&queued.id).is_some_and(|current| Arc::ptr_eq(&current, &queued))
                {
                    continue;
                }
                let mut record = queued.record();
                if record.status != "queued" || queued.controller.is_aborted() {
                    continue;
                }
                fail_save(
                    &mut record,
                    &format!("Could not start again after the app restarted: {message}"),
                    false,
                );
                drop(record);
                drop(kept);
                changed();
            }
        }
    });
}

/// Whether a save has placed nothing yet: it waits, downloads, or waits for another import
/// (`cancellable`).
fn cancellable(status: &str, phase: &str) -> bool {
    matches!(status, "queued" | "transferring") || (status == "announcing" && phase == "waiting")
}

/// A status or a phase that a saved list holds, as the provider's own word.
fn known_word(text: &str) -> Option<&'static str> {
    [
        "queued",
        "transferring",
        "announcing",
        "done",
        "failed",
        "cancelled",
        "downloading",
        "waiting",
        "importing",
    ]
    .into_iter()
    .find(|word| *word == text)
}

/// The save jobs' list on disk (`createSaveJobs({ storage, name })`): `<storage>/<name>-jobs.json`,
/// written when a job's state changes (not on byte progress), so an engine restart lists the jobs at
/// once. A job that had placed nothing (queued, downloading, or waiting for another import; its
/// downloads were in a scratch folder that the restart removes) comes back queued and starts again
/// from the request it was made with ([`JobStore::take_restored`]). A job that was placing or
/// importing its files is not run again, which would place a second copy: it ends failed, with the
/// reason. Finished jobs stay listed for [`FINISHED_JOB_TTL_MS`]; cancelled ones are not kept.
pub(crate) struct JobStore {
    /// `None` without a storage folder: nothing is kept.
    file: Option<PathBuf>,
    name: &'static str,
    pub loaded: bool,
    kept: Arc<Mutex<Kept>>,
}

#[derive(Default)]
struct Kept {
    /// The save chain drained, or a new provider successfully opened this list.
    retired: bool,
    /// The last replacement is visible, but its parent directory did not sync.
    uncertain: bool,
    /// The request each job was made with, by job id: what a restart runs again.
    requests: HashMap<String, Value>,
    /// Jobs that a restart brought back queued, waiting to run again.
    restored: Vec<Arc<Job>>,
    /// The jobs' states as last written, not their byte progress.
    written: Option<String>,
    /// Reuse the serialized buffer to recognize our own file after a failed replacement open.
    written_bytes: Vec<u8>,
    revalidate: bool,
    /// The list as it was when the engine began to close, by job id. The close ends running jobs
    /// as cancelled; the file keeps them as they were before it, so the next start runs them again.
    frozen: Option<HashMap<String, Value>>,
    /// Each job's status and phase in the file, as last written or loaded: what the next start
    /// reads.
    disk: HashMap<String, (&'static str, &'static str)>,
}

/// An entry's status and phase, when both are words a job has.
fn state_of(entry: &Map<String, Value>) -> Option<(&'static str, &'static str)> {
    let status = known_word(entry.get("status")?.as_str()?)?;
    let phase = entry
        .get("phase")
        .and_then(Value::as_str)
        .and_then(known_word)
        .unwrap_or(status);
    Some((status, phase))
}

impl JobStore {
    /// Opens the list of the provider `name` and answers the jobs it restores, in their order.
    pub fn open(storage: &str, name: &'static str, now: u64) -> (Self, Vec<Arc<Job>>) {
        let file = (!storage.is_empty())
            .then(|| super::resolve(Path::new(storage)).join(format!("{name}-jobs.json")));
        let mut store = Self {
            file,
            name,
            loaded: true,
            kept: Arc::default(),
        };
        let Some(file) = &store.file else {
            return (store, Vec::new());
        };

        // Hold the old writer through load and normalization. A failed open cannot take its
        // place, and an import finishing on it cannot slip in between the read and takeover.
        type Writer = Weak<Mutex<Kept>>;
        static WRITERS: LazyLock<Mutex<HashMap<PathBuf, Writer>>> = LazyLock::new(Mutex::default);
        let mut writers = WRITERS.lock().unwrap_or_else(|error| error.into_inner());
        writers.retain(|_, writer| writer.strong_count() != 0);
        let old = writers.get(file).and_then(Weak::upgrade);
        let mut old = old
            .as_ref()
            .map(|kept| kept.lock().unwrap_or_else(|error| error.into_inner()));
        let (jobs, opened) = store.load(file, now);
        if opened {
            if let Some(old) = &mut old {
                old.retired = true;
            }
            writers.insert(file.clone(), Arc::downgrade(&store.kept));
        } else {
            // A failed read blocks future writes even by the current owner. It must see its
            // exact list restored before a normal drain may save a completed import.
            if let Some(old) = &mut old {
                old.revalidate = true;
            }
            store.loaded = false;
            store.retire();
        }
        (store, jobs)
    }

    fn entries(bytes: &[u8]) -> Result<Vec<Value>, String> {
        let mut list = serde_json::from_slice::<Value>(bytes).map_err(|error| error.to_string())?;
        match list.as_object_mut().and_then(|list| list.remove("jobs")) {
            Some(Value::Array(entries)) => Ok(entries),
            _ => Err("State file failed schema validation".to_owned()),
        }
    }

    fn load(&self, file: &Path, now: u64) -> (Vec<Arc<Job>>, bool) {
        let name = self.name;
        let loaded = load_json_state(file, || None, |bytes| Self::entries(bytes).map(Some));
        let entries = match loaded {
            Ok(entries) => entries,
            Err(error) => {
                eprintln!("{name}: could not load the job list: {}", error.message());
                return (Vec::new(), false);
            }
        };
        let Some(entries) = entries else {
            return (Vec::new(), true);
        };
        let mut jobs: Vec<Arc<Job>> = Vec::new();
        let mut kept = self.kept();
        for entry in entries {
            let Value::Object(mut entry) = entry else {
                continue;
            };
            if let (Some(id), Some(state)) =
                (entry.get("jobId").and_then(Value::as_str), state_of(&entry))
                && !kept.disk.contains_key(id)
            {
                kept.disk.insert(id.to_owned(), state);
            }
            let request = entry.remove("request").filter(Value::is_object);
            let Some((job, restored)) = restore(&entry, name, request.is_some(), now) else {
                continue;
            };
            if jobs.iter().any(|other| other.id == job.id) {
                continue;
            }
            let job = Arc::new(job);
            if restored {
                kept.restored.push(job.clone());
            }
            if let Some(request) = request {
                kept.requests.insert(job.id.clone(), request);
            }
            jobs.push(job);
        }
        let opened = self.write(&mut kept, &jobs, now);
        (jobs, opened)
    }

    pub fn confirmed(&self, job: &Job, receipt: Value) -> Reply {
        if self.kept().uncertain {
            Err(YoutubeError::uncertain(&job.id))
        } else {
            Ok(receipt)
        }
    }

    /// The chain has drained. A late import receipt can still update the old in-memory view,
    /// but it no longer owns the file, even if the next host has not started yet.
    pub fn retire(&self) {
        self.kept().retired = true;
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Holds the list for a change that a request makes (a new job, a Cancel, a removal): no other
    /// write runs until the holder writes the changed jobs. The change holds only once that write
    /// works; when it fails, the holder undoes the change, so the jobs stay as the file has them.
    pub fn hold(&self) -> HeldList<'_> {
        HeldList {
            store: self,
            kept: self.kept(),
        }
    }

    /// Writes the list after a running job changed, when a job's state changed since the last
    /// write. `jobs` answers the provider's jobs; it is read while no other write runs, so an older
    /// list never replaces a newer one. When the write fails (it logs why), each job that ended
    /// shows what the next start makes of the file (`settleUnsaved`), and this answers false.
    pub fn save(&self, jobs: impl FnOnce() -> Vec<Arc<Job>>, now: u64) -> bool {
        if self.file.is_none() {
            return true;
        }
        let mut kept = self.kept();
        if kept.retired {
            // A notification on a retired host is not a failed save on the current host.
            return true;
        }
        let jobs = jobs();
        if self.write(&mut kept, &jobs, now) {
            return true;
        }
        for job in &jobs {
            settle_unsaved(job, kept.disk.get(&job.id).copied());
        }
        false
    }

    /// Before a job's first file moves: the job enters `importing` and the list is written. A
    /// list that is not written would bring the job back from its last written step after a
    /// restart and place its files a second time, so the job fails instead and nothing moves.
    pub fn before_placing(
        &self,
        job: &Job,
        jobs: impl FnOnce() -> Vec<Arc<Job>>,
        now: u64,
    ) -> Result<(), PlaceError> {
        let mut kept = self.kept();
        {
            // The folder wait's cancellation check can precede a concurrent Cancel's write.
            let mut record = job.record();
            if kept.frozen.is_some()
                || job.controller.is_aborted()
                || (record.status, record.phase) != ("announcing", "waiting")
            {
                return Err(PlaceError::cancelled());
            }
            record.phase = "importing";
        }
        let jobs = jobs();
        match self.write(&mut kept, &jobs, now) && !kept.uncertain {
            true => Ok(()),
            false => Err(PlaceError {
                message: LIST_NOT_SAVED.to_owned(),
                status: None,
            }),
        }
    }

    /// At the engine's close, before it ends the running jobs: the list is written as it is now,
    /// and from here on keeps each job as it is now, unless it ends done or failed. The next start
    /// runs again what the close cancels.
    pub fn freeze(&self, jobs: impl FnOnce() -> Vec<Arc<Job>>, now: u64) {
        let mut kept = self.kept();
        // A repeated stop must not replace the restart snapshot with shutdown cancellations.
        if kept.frozen.is_some() {
            return;
        }
        kept.restored.clear();
        let jobs = jobs();
        self.write(&mut kept, &jobs, now);
        let frozen = jobs
            .iter()
            .map(|job| (job.id.clone(), entry_of(job, &kept.requests, now)))
            .collect();
        kept.frozen = Some(frozen);
        // Mark every waiter stopped before the watcher can observe host shutdown. The
        // record then ends cancelled, but the file retains the pre-shutdown snapshot.
        for job in &jobs {
            let record = job.record();
            if cancellable(record.status, record.phase) {
                job.controller.abort();
            }
        }
    }

    /// The jobs that a restart brought back queued, each with its request, once: the provider runs
    /// them again.
    fn take_restored(&self) -> Vec<(Arc<Job>, Value)> {
        let mut kept = self.kept();
        let restored = std::mem::take(&mut kept.restored);
        restored
            .into_iter()
            .filter_map(|job| {
                let request = kept.requests.get(&job.id)?.clone();
                Some((job, request))
            })
            .collect()
    }

    /// `cancelJob`: cancels a save that has placed nothing yet, removes one that is over from the
    /// list, and leaves alone one whose own import has started. `jobs` answers the provider's jobs
    /// and `remove` takes the job out of them. Until replacement, a failure leaves the job alone.
    /// After replacement, even a sync failure must apply the visible change and report uncertainty.
    /// `None` for a job the provider does not have.
    pub fn cancel(
        &self,
        job_id: &str,
        jobs: impl FnOnce() -> Vec<Arc<Job>>,
        remove: impl FnOnce(),
        now: u64,
    ) -> Result<Option<(Arc<Job>, Cancel)>, String> {
        let mut kept = self.kept();
        let mut jobs = jobs();
        let Some(at) = jobs.iter().position(|job| job.id == job_id) else {
            return Ok(None);
        };
        let job = jobs[at].clone();
        let (status, phase) = {
            let record = job.record();
            (record.status, record.phase)
        };
        let cancel = cancellable(status, phase);
        if !cancel && status == "announcing" {
            return Ok(Some((job, Cancel::Left)));
        }
        let what = if cancel { NOT_CANCELLED } else { NOT_REMOVED };
        closing(&kept, what)?;
        // Cancelled jobs are absent from disk. Stage that omission without exposing a
        // provisional cancellation to a worker while the write can still fail.
        jobs.remove(at);
        if !self.write(&mut kept, &jobs, now) {
            return Err(unsaved(what));
        }
        let action = if cancel {
            job.controller.abort();
            let mut record = job.record();
            (record.status, record.phase) = ("cancelled", "cancelled");
            Cancel::Cancelled
        } else {
            kept.requests.remove(job_id);
            remove();
            Cancel::Removed
        };
        let outcome = if kept.uncertain {
            Cancel::Uncertain
        } else {
            action
        };
        Ok(Some((job, outcome)))
    }

    fn write(&self, kept: &mut Kept, jobs: &[Arc<Job>], now: u64) -> bool {
        if kept.retired {
            return false;
        }
        let Some(file) = &self.file else {
            return true;
        };
        // A job ended done or failed after the close is kept as it ended.
        let frozen_of = |job: &Job, kept: &Kept| -> Option<Value> {
            let frozen = kept.frozen.as_ref()?.get(&job.id)?;
            (!matches!(job.status(), "done" | "failed")).then(|| frozen.clone())
        };
        let mut state = String::new();
        for job in jobs {
            let (status, phase, note, skipped) = match frozen_of(job, kept) {
                Some(entry) => (
                    entry["status"].as_str().unwrap_or_default().to_owned(),
                    entry["phase"].as_str().unwrap_or_default().to_owned(),
                    entry["note"].as_str().map_or(0, str::len),
                    entry["skipped"].as_array().map_or(0, Vec::len),
                ),
                None => {
                    let record = job.record();
                    (
                        record.status.to_owned(),
                        record.phase.to_owned(),
                        record.note.as_deref().map_or(0, str::len),
                        record.skipped.len(),
                    )
                }
            };
            if status != "cancelled" {
                write!(state, "{}:{status}:{phase}:{note}:{skipped}|", job.id)
                    .expect("writing to a String cannot fail");
            }
        }
        if !kept.uncertain && kept.written.as_deref() == Some(state.as_str()) {
            return true;
        }
        if kept.revalidate {
            let restored = load_json_state(
                file,
                || false,
                |bytes| Self::entries(bytes).map(|_| bytes == kept.written_bytes),
            );
            if !matches!(restored, Ok(true)) {
                return false;
            }
            kept.revalidate = false;
        }
        let list: Vec<Value> = jobs
            .iter()
            .map(|job| frozen_of(job, kept).unwrap_or_else(|| entry_of(job, &kept.requests, now)))
            .filter(|entry| entry["status"] != "cancelled")
            .collect();
        let mut bytes = json!({ "version": 1, "jobs": list })
            .to_string()
            .into_bytes();
        bytes.push(b'\n');
        match replace_json_state(file, &bytes, Some(0o600)) {
            Ok(replacement) => {
                kept.uncertain = match replacement {
                    Replacement::Durable => false,
                    Replacement::Unsynced(error) => {
                        eprintln!(
                            "{}: could not sync the job list directory: {error}",
                            self.name
                        );
                        true
                    }
                };
                kept.written = Some(state);
                kept.written_bytes = bytes;
                kept.disk = list
                    .iter()
                    .filter_map(|entry| {
                        let entry = entry.as_object()?;
                        Some((entry.get("jobId")?.as_str()?.to_owned(), state_of(entry)?))
                    })
                    .collect();
                true
            }
            Err(error) => {
                eprintln!(
                    "{}: could not save the job list: {}",
                    self.name,
                    error.message()
                );
                false
            }
        }
    }
}

/// What [`JobStore::cancel`] did to a job.
pub(crate) enum Cancel {
    /// It had placed nothing yet: it ends cancelled.
    Cancelled,
    /// It was over: it left the list.
    Removed,
    /// Its own import has started: it runs on.
    Left,
    /// Cancel or removal is visible, but persistence across a crash is not certain.
    Uncertain,
}

/// The list held for a request's change ([`JobStore::hold`]).
pub(crate) struct HeldList<'a> {
    store: &'a JobStore,
    kept: MutexGuard<'a, Kept>,
}

pub(crate) enum Admission {
    Existing(Value),
    Waiting(tokio::sync::oneshot::Receiver<Reply>),
    Start {
        before: Turn,
        over: tokio::sync::oneshot::Sender<()>,
        uncertain: bool,
    },
}

impl Admission {
    /// A retry that waits joins the actual result, not a queued acknowledgement.
    fn retry(job: &Job, wait: bool, now: u64) -> Result<Self, YoutubeError> {
        let active = matches!(job.status(), "queued" | "transferring" | "announcing");
        if !wait {
            return Ok(Self::Existing(
                json!({ "queued": active, "job": job.view(now) }),
            ));
        }
        let mut waiters = job.waiters.lock().expect("save waiters");
        let Some(waiters) = waiters.as_mut() else {
            return Err(YoutubeError::job(
                409,
                if active {
                    "JOB_PENDING"
                } else {
                    "JOB_FINISHED"
                },
                &job.id,
                "check the job list for its status",
            ));
        };
        let (send, receive) = tokio::sync::oneshot::channel();
        waiters.push(send);
        Ok(Self::Waiting(receive))
    }

    pub async fn run(
        self,
        job: &Arc<Job>,
        wait: bool,
        now: u64,
        notify: impl FnOnce(),
        save: impl Future<Output = Reply> + Send + 'static,
    ) -> Reply {
        let (before, over, uncertain) = match self {
            Self::Existing(reply) => return Ok(reply),
            Self::Waiting(receiver) => {
                return receiver
                    .await
                    .map_err(|error| YoutubeError::plain(error.to_string()))?;
            }
            Self::Start {
                before,
                over,
                uncertain,
            } => (before, over, uncertain),
        };
        notify();
        // Detach the download from the caller: losing the response must never stop the save.
        let running = job.clone();
        let task = tokio::spawn(async move {
            let _over = over;
            before.await;
            let result = save.await;
            if let Some(waiters) = running.waiters.lock().expect("save waiters").take() {
                for waiter in waiters {
                    // A disconnected caller no longer needs a copy of the result.
                    if !waiter.is_closed() {
                        drop(waiter.send(result.clone()));
                    }
                }
            }
            result
        });
        if wait {
            return task
                .await
                .map_err(|error| YoutubeError::plain(error.to_string()))?;
        }
        if uncertain {
            return Err(YoutubeError::uncertain(&job.id));
        }
        Ok(json!({ "queued": true, "job": job.view(now) }))
    }
}

impl HeldList<'_> {
    /// Install the runner in the same list transaction as the file replacement. A request
    /// matching an existing active job never gets a second turn on the download chain.
    pub fn admit(
        &mut self,
        mut jobs: Vec<Arc<Job>>,
        job: &Arc<Job>,
        resumed: Option<&Arc<Job>>,
        payload: &Value,
        now: u64,
        install: impl FnOnce(Vec<Arc<Job>>, Turn) -> Turn,
    ) -> Result<Admission, YoutubeError> {
        closing(&self.kept, NOT_STARTED).map_err(|message| YoutubeError::status(503, message))?;
        let mut request = payload.clone();
        if let Value::Object(fields) = &mut request {
            fields.shift_remove("wait");
            fields.shift_remove("jobId");
        }
        if let Some(original) = resumed {
            let Some(slot) = jobs.iter_mut().find(|other| Arc::ptr_eq(other, original)) else {
                return Err(YoutubeError::cancelled());
            };
            if original.status() != "queued" || original.controller.is_aborted() {
                return Err(YoutubeError::cancelled());
            }
            *slot = job.clone();
        } else {
            let wait = payload["wait"] == true;
            if let Some(id) = payload["jobId"].as_str().filter(|id| !id.is_empty()) {
                let Some(existing) = jobs
                    .iter()
                    .find(|other| other.id == id && other.account_key == job.account_key)
                else {
                    return Err(YoutubeError::job(404, "JOB_NOT_FOUND", id, "not found"));
                };
                if self.kept.requests.get(id) != Some(&request) {
                    return Err(YoutubeError::job(
                        409,
                        "JOB_CONFLICT",
                        id,
                        "the request does not match",
                    ));
                }
                return Admission::retry(existing, wait, now);
            }
            if let Some(active) = jobs.iter().find(|other| {
                other.account_key == job.account_key
                    && matches!(other.status(), "queued" | "transferring" | "announcing")
                    && self.kept.requests.get(&other.id) == Some(&request)
            }) {
                return Admission::retry(active, wait, now);
            }
            if jobs.len() > JOBS_MOST {
                let mut left = jobs.len();
                jobs.retain(|other| {
                    let trim = left > JOBS_KEPT
                        && matches!(other.status(), "done" | "failed" | "cancelled");
                    if trim {
                        left -= 1;
                    }
                    !trim
                });
            }
            jobs.push(job.clone());
        }
        let before = self.kept.requests.insert(job.id.clone(), request);
        if !self.store.write(&mut self.kept, &jobs, now) {
            match before {
                Some(request) => self.kept.requests.insert(job.id.clone(), request),
                None => self.kept.requests.remove(&job.id),
            };
            return Err(YoutubeError::status(503, unsaved(NOT_STARTED)));
        }
        // Cancel omits a job from disk, but only removal or trimming ends retry matching.
        self.kept
            .requests
            .retain(|id, _| jobs.iter().any(|job| &job.id == id));
        let (over, done) = tokio::sync::oneshot::channel();
        // Dropping the runner's sender releases the next turn, even on abort.
        let turn = async move { done.await.unwrap_or_default() };
        Ok(Admission::Start {
            before: install(jobs, turn.boxed().shared()),
            over,
            uncertain: self.kept.uncertain,
        })
    }
}

/// A change that a request makes is refused while the engine closes: the file keeps
/// each job as it was at the close.
fn closing(kept: &Kept, what: &str) -> Result<(), String> {
    match kept.frozen {
        Some(_) => Err(format!(
            "The app is closing, so {what}. Try again once it has started."
        )),
        None => Ok(()),
    }
}

/// The error of a change that a request makes whose write failed.
fn unsaved(what: &str) -> String {
    format!("The job list could not be saved, so {what}. Try again.")
}

/// A job that ended (done or failed) while the list could not be written, against its entry in the
/// file (`disk`): it shows what the next start makes of the file. One that was placing its files
/// there comes back failed, so it is failed now; one that had placed nothing there runs again, and
/// its error says so.
fn settle_unsaved(job: &Job, disk: Option<(&'static str, &'static str)>) {
    let Some((was, was_phase)) = disk else {
        return;
    };
    let mut record = job.record();
    if !matches!(record.status, "done" | "failed") || was == record.status {
        return;
    }
    if was == "announcing" && was_phase != "waiting" {
        if record.status == "done" {
            (record.status, record.phase) = ("failed", "failed");
            record.error = Some(PLACED_UNSAVED.to_owned());
        }
    } else if record.status == "failed"
        && cancellable(was, was_phase)
        && !record
            .error
            .as_deref()
            .is_some_and(|error| error.ends_with(RUNS_AGAIN))
    {
        let error = record.error.as_deref().unwrap_or("Failed.");
        record.error = Some(format!("{error} {RUNS_AGAIN}"));
    }
}

/// A job as the list on disk keeps it: as `/v1/jobs` lists it, without its speed and idle time, with
/// the request it was made with (`entryOf`).
fn entry_of(job: &Job, requests: &HashMap<String, Value>, now: u64) -> Value {
    let mut entry = job.fields(now, true);
    entry.insert(
        "request".into(),
        requests.get(&job.id).cloned().unwrap_or(Value::Null),
    );
    Value::Object(entry)
}

/// A job of the list on disk as the restarted engine lists it, and whether it runs again; `None`
/// for one that is not kept: a cancelled job, a finished one past its time, or a running one that
/// has no request to run again.
fn restore(
    entry: &Map<String, Value>,
    plugin: &'static str,
    has_request: bool,
    now: u64,
) -> Option<(Job, bool)> {
    let id = entry.get("jobId")?.as_str().filter(|id| !id.is_empty())?;
    let status = known_word(entry.get("status")?.as_str()?)?;
    let phase = entry
        .get("phase")
        .and_then(Value::as_str)
        .and_then(known_word)
        .unwrap_or(status);
    let text = |key: &str| entry.get(key).and_then(Value::as_str).map(str::to_owned);
    let count = |key: &str| entry.get(key).and_then(Value::as_u64).unwrap_or(0);
    let created = count("created");
    let done = match (
        entry.get("size").and_then(Value::as_u64),
        entry.get("sha256s"),
    ) {
        (Some(size), Some(Value::Array(sha256s))) => Some((size, sha256s.clone())),
        _ => None,
    };
    let position = |key: &str| entry.keys().position(|other| other == key);
    let note_key = match (position("note"), position("sha256s")) {
        (None, _) => NoteKey::Deleted,
        (Some(note), Some(sha256s)) if note > sha256s => NoteKey::Readded,
        _ => NoteKey::Initial,
    };
    let mut record = JobRecord {
        release: text("id").unwrap_or_default(),
        title: text("title").unwrap_or_default(),
        audio: entry.get("audio").and_then(Value::as_bool),
        status,
        phase,
        created,
        file: text("file").unwrap_or_default(),
        file_index: count("fileIndex") as usize,
        file_count: count("fileCount") as usize,
        speed: 0,
        bytes: count("bytes"),
        total: entry.get("total").and_then(Value::as_u64),
        error: text("error"),
        skipped: entry
            .get("skipped")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        note: text("note"),
        note_key,
        progress_at: now,
        done,
    };
    let restored = match status {
        "done" | "failed" => {
            if now.saturating_sub(created) > FINISHED_JOB_TTL_MS {
                return None;
            }
            false
        }
        "announcing" if phase != "waiting" => {
            (record.status, record.phase) = ("failed", "failed");
            record.error = Some(CLOSED_WHILE_IMPORTING.to_owned());
            false
        }
        _ if cancellable(status, phase) && has_request => {
            (record.status, record.phase) = ("queued", "queued");
            record.bytes = 0;
            record.error = None;
            true
        }
        _ => return None,
    };
    let job = Job {
        id: id.to_owned(),
        account_key: entry
            .get("accountKey")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        plugin,
        controller: Controller::new(),
        waiters: Mutex::new(None),
        record: Mutex::new(record),
    };
    Some((job, restored))
}

/// Removes a scratch folder of downloads (`removeScratch`). A folder that stays is removed at the
/// next start of the relay.
pub(crate) fn remove_scratch(dir: &Path, source: &str) {
    if let Err(error) = std::fs::remove_dir_all(dir)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!(
            "{source}: could not remove the scratch folder {}: {error}",
            dir.display()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    use crate::external::store::fail_next_parent_sync;
    use crate::providers::youtube;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::mirror::startup_hold::HeldDownload;

    #[tokio::test]
    async fn a_job_list_sync_failure_after_rename_preserves_the_visible_change() {
        let dir = tempfile::tempdir().expect("storage");
        let file = dir.path().join("youtube-jobs.json");
        let downloads = Arc::new(HeldDownload(AtomicUsize::new(0)));
        let open = || {
            youtube::Provider::new(youtube::Options::new(
                dir.path().to_string_lossy(),
                Some(downloads.clone()),
                Arc::new(crate::acquire::OsRandom),
                Arc::new(|| 10),
            ))
        };
        let payload = json!({
            "artist": "An artist", "album": "A record",
            "tracks": [{ "videoId": "abcdefghij1", "title": "Song" }]
        });
        let first = open();
        fail_next_parent_sync(&file);
        let error = first.mirror(&payload, None).await.expect_err("uncertain");
        assert_eq!(error.status, Some(503));
        let listed = first.list_jobs();
        assert_eq!(listed.len(), 1, "the renamed job remains visible");
        let id = listed[0]["jobId"].as_str().expect("id");
        assert_eq!(error.job, Some(("JOB_DURABILITY_UNCERTAIN", id.to_owned())));
        assert!(error.message.contains(id), "{}", error.message);
        let retry = first.mirror(&payload, None).await.expect("same job");
        assert_eq!(retry["job"]["jobId"], id);
        first.stop().await;
        assert_eq!(downloads.0.load(Ordering::SeqCst), 0);

        let next = open();
        let mut explicit = payload;
        explicit["jobId"] = json!(id);
        let retry = next.mirror(&explicit, None).await.expect("restored job");
        assert_eq!(retry["job"]["jobId"], id);
        explicit["wait"] = json!(true);
        let pending = next.mirror(&explicit, None).await.expect_err("not running");
        assert_eq!(pending.status, Some(409));
        assert_eq!(pending.job, Some(("JOB_PENDING", id.to_owned())));
        next.resume_persisted(None);
        timeout(Duration::from_secs(5), async {
            while downloads.0.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the one resumed download");
        fail_next_parent_sync(&file);
        let error = next.cancel_job(id).expect_err("uncertain Cancel");
        assert_eq!(error.status, Some(503));
        assert_eq!(error.job, Some(("JOB_DURABILITY_UNCERTAIN", id.to_owned())));
        assert!(error.message.contains(id));
        assert_eq!(next.get_job(id).expect("cancelled")["status"], "cancelled");
        next.stop().await;
        assert_eq!(downloads.0.load(Ordering::SeqCst), 1);
        assert!(open().list_jobs().is_empty(), "the Cancel reached the file");
    }

    #[test]
    fn a_job_list_sync_failure_before_placement_permits_no_move() {
        let dir = tempfile::tempdir().expect("storage");
        let file = dir.path().join("youtube-jobs.json");
        let (store, _) = JobStore::open(&dir.path().to_string_lossy(), "youtube", 1);
        let entry = json!({"jobId": "waiting", "status": "queued"});
        let (job, _) =
            restore(entry.as_object().expect("entry"), "youtube", true, 1).expect("queued");
        let job = Arc::new(job);
        {
            let mut record = job.record();
            (record.status, record.phase) = ("announcing", "waiting");
        }
        assert!(store.save(|| vec![job.clone()], 1));
        fail_next_parent_sync(&file);
        assert!(store.before_placing(&job, || vec![job.clone()], 2).is_err());
        let (_, reopened) = JobStore::open(&dir.path().to_string_lossy(), "youtube", 3);
        assert_eq!(reopened[0].status(), "failed");
    }

    #[tokio::test]
    async fn a_delayed_cancel_write_decides_whether_a_waiting_import_can_place() {
        let limit = Duration::from_secs(5);
        for writable in [true, false] {
            let dir = tempfile::tempdir().expect("storage");
            let (store, _) = JobStore::open(&dir.path().to_string_lossy(), "youtube", 1);
            let store = Arc::new(store);
            let entry = json!({"jobId": "waiting", "status": "queued"});
            let (job, _) = restore(entry.as_object().expect("entry"), "youtube", true, 1)
                .expect("queued save");
            let job = Arc::new(job);
            {
                let mut record = job.record();
                (record.status, record.phase) = ("announcing", "waiting");
            }
            assert!(store.save(|| vec![job.clone()], 1));
            let (writing, started) = tokio::sync::oneshot::channel();
            let (release, proceed) = std::sync::mpsc::channel();
            let cancel = tokio::task::spawn_blocking({
                let (store, job) = (store.clone(), job.clone());
                move || {
                    store.cancel(
                        "waiting",
                        || {
                            writing.send(()).expect("the importer is waiting");
                            proceed.recv_timeout(limit).expect("release the write");
                            vec![job]
                        },
                        || unreachable!("a waiting job can be cancelled"),
                        2,
                    )
                }
            });
            timeout(limit, started)
                .await
                .expect("writer")
                .expect("lock");
            // The folder becomes available while Cancel owns the list, before it can abort.
            assert!(!job.controller.is_aborted());
            let file = dir.path().join("youtube-jobs.json");
            if !writable {
                std::fs::remove_file(&file).expect("move list aside");
                std::fs::create_dir(&file).expect("block the write");
            }
            release.send(()).expect("writer still owns the list");
            let placed = store.before_placing(&job, || vec![job.clone()], 3);
            let result = timeout(limit, cancel).await.expect("cancel").expect("task");
            if writable {
                assert!(matches!(result, Ok(Some((_, Cancel::Cancelled)))));
                assert_eq!(placed, Err(PlaceError::cancelled()));
                assert_eq!(job.record().phase, "cancelled");
            } else {
                assert!(result.is_err());
                assert_eq!(job.status(), "announcing");
                assert!(!job.controller.is_aborted());
                assert_eq!(placed.expect_err("blocked list").message, LIST_NOT_SAVED);
            }
        }
    }
}
