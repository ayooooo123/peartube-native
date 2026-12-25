//! The save jobs of the YouTube, SoundCloud, and Rumble providers (`src/providers/save-jobs.js`):
//! one job as `/v1/jobs` lists it, the move of the saved files into the import folder, and the
//! result of their import.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Map, Value, json};

use super::{ALBUM_PIN, PlaceError, Scan, free_paths, note_mirrored, pinned_release, placed_here};
use crate::app_settings::{js_string, js_truthy};
use crate::diagnostics::job_error;
use crate::identify::Controller;
use crate::protocol::truncate_utf16;

/// Above this many jobs, the oldest finished jobs go first…
pub(crate) const JOBS_MOST: usize = 48;
/// …down to this many.
pub(crate) const JOBS_KEPT: usize = 32;

/// What a file that the import did not reach shows (it stopped at a close, or another write of
/// that path still runs).
const NOT_REACHED: &str = "The import did not add this file. The next import adds it.";
/// What a file whose late library write failed shows.
const WRITE_FAILED: &str = "Adding to the library failed.";

/// One save, as `/v1/jobs` lists it.
pub(crate) struct Job {
    pub id: String,
    /// The provider's name (`plugin` and `source`).
    pub plugin: &'static str,
    /// Aborting it ends the running download; the save then ends as cancelled.
    pub controller: Controller,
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
        out.insert("speed".into(), json!(record.speed));
        out.insert("bytes".into(), json!(record.bytes));
        out.insert("total".into(), json!(record.total));
        out.insert("error".into(), json!(record.error));
        out.insert("skipped".into(), json!(record.skipped));
        if record.note_key == NoteKey::Initial {
            out.insert("note".into(), json!(record.note));
        }
        if let Some((size, sha256s)) = &record.done {
            out.insert("size".into(), json!(size));
            out.insert("sha256s".into(), json!(sha256s));
        }
        if record.note_key == NoteKey::Readded {
            out.insert("note".into(), json!(record.note));
        }
        let idle = matches!(record.status, "queued" | "transferring")
            .then(|| now.saturating_sub(record.progress_at));
        out.insert("idleMs".into(), json!(idle));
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
    changed: Arc<dyn Fn() + Send + Sync>,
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
    changed();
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
        record.error = Some(truncate_utf16(&job_error(message), 300));
    }
    record.speed = 0;
    record
        .error
        .clone()
        .unwrap_or_else(|| "Cancelled".to_owned())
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
