//! Port of the app's `src/node/storage-format.js`: the storage folder records the newest format an
//! engine wrote it with, and an engine older than that refuses to open it and writes nothing.

use std::fmt;
use std::path::Path;

use serde_json::{Map, Value};

use crate::external::store::{load_json_state_in_place, write_json_state};

/// The newest storage-folder format this engine reads and writes. Bump it with any change an older
/// engine would misread (an identity field it would mint over, a store it cannot open). The app has
/// the same constant; `fixtures/storage-format-reference.json` pins both.
pub const STORAGE_FORMAT: u64 = 1;
/// `STORAGE_FORMAT_FILE`: the marker, beside `identity.json`.
pub const STORAGE_FORMAT_FILE: &str = "storage-format.json";

/// A refused storage folder or identity. `message()` starts with `code()` and a colon, as the app's
/// error does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageError {
    code: &'static str,
    message: String,
}

impl StorageError {
    pub(crate) fn new(code: &'static str, detail: impl fmt::Display) -> Self {
        Self {
            code,
            message: format!("{code}: {detail}"),
        }
    }

    /// `STORAGE_FORMAT_TOO_NEW`, `STORAGE_FORMAT_UNREADABLE` or `IDENTITY_UNREADABLE`.
    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StorageError {}

/// `validMarker`: an object whose `format` is a positive safe integer.
fn marker_format(bytes: &[u8]) -> Result<u64, String> {
    let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    value
        .as_object()
        .and_then(|map| map.get("format"))
        .and_then(Value::as_u64)
        .filter(|format| (1..=9_007_199_254_740_991).contains(format))
        .ok_or_else(|| "state file failed schema validation".to_owned())
}

/// `assertStorageFormat`: the newest format the folder was written with (0: no marker, a folder
/// from before markers), or an error when this engine is older than the folder. Writes nothing.
pub fn assert_storage_format(storage: &Path) -> Result<u64, StorageError> {
    let file = storage.join(STORAGE_FORMAT_FILE);
    let folder_format = load_json_state_in_place(&file, || 0, marker_format).map_err(|err| {
        StorageError::new(
            "STORAGE_FORMAT_UNREADABLE",
            format_args!(
                "cannot read {} ({}); refusing to open the storage folder",
                file.display(),
                err.message()
            ),
        )
    })?;
    if folder_format > STORAGE_FORMAT {
        return Err(StorageError::new(
            "STORAGE_FORMAT_TOO_NEW",
            format_args!(
                "the storage folder was written with format {folder_format}, and this engine reads up to format {STORAGE_FORMAT}; update PearTube to open it"
            ),
        ));
    }
    Ok(folder_format)
}

/// `openStorageFolder`: the one way into a storage folder, and the first step of every open (a
/// start, the TV receiver's node, the cast controller and the relay). A folder a newer engine wrote
/// is refused before anything writes in it. Only then does `prepare` run (a start moving an old
/// store in, a TV freeing disk), and the folder is created (0700) when missing.
pub fn open_storage_folder(
    storage: &Path,
    prepare: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    assert_storage_format(storage).map_err(|err| err.to_string())?;
    prepare()?;
    create_private_dir(storage).map_err(|err| format!("storage {}: {err}", storage.display()))
}

/// `mkdirSync(storage, { recursive: true, mode: 0o700 })`: the mode applies to what it creates.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

/// `VAULT_PAYLOAD_FIELDS`: the `vault.enc` payload fields this engine reads.
pub const VAULT_PAYLOAD_FIELDS: [&str; 4] =
    ["masterSeed", "mnemonic", "previousSeeds", "accessKeys"];

/// `unknownFields`: the fields of a saved record that this engine does not read, a newer engine's,
/// to write back as found.
pub fn unknown_fields(record: &Value, known: &[&str]) -> Map<String, Value> {
    record
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(key, _)| !known.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// `markStorageFormat`: records this engine's format once the folder opened; the marker only ever
/// moves forward.
pub fn mark_storage_format(storage: &Path, folder_format: u64) -> Result<(), StorageError> {
    if folder_format >= STORAGE_FORMAT {
        return Ok(());
    }
    // `writeJsonState(file, { format }, { mode: 0o600 })`: two-space JSON and a trailing newline.
    let text = format!("{{\n  \"format\": {STORAGE_FORMAT}\n}}\n");
    write_json_state(&storage.join(STORAGE_FORMAT_FILE), text.as_bytes()).map_err(|err| {
        StorageError::new(
            "STORAGE_FORMAT_UNREADABLE",
            format_args!("cannot write {STORAGE_FORMAT_FILE}: {}", err.message()),
        )
    })
}
