//! `src/node/unlisted-files.js`: the media on this device that no loaded channel lists.

use std::collections::HashMap;

use hypercore::storage::Store;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::blobs::warn;
use super::kept::read_own_logs;
use super::storage_breakdown::{BreakdownContext, BucketKind, scan_cores};
use crate::protocol::{BlobPointer, WatchEntry, format_watch_uri, hex_encode};

type Key = [u8; 32];

/// Smaller cores are logs and metadata, not media.
const MIN_BYTES: u64 = 1_000_000;

/// One file of `unlistedFiles()`. `title` is `None` when no log of this device names the file.
/// `link` opens the file; a private one has neither, because only its channel holds the key. The
/// links name whole files: keep them out of reports that people share.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnlistedFile {
    pub title: Option<String>,
    pub size: u64,
    pub local_bytes: u64,
    pub last_used_at: u64,
    pub link: Option<String>,
}

/// A core that no loaded channel lists and that is large enough to be media.
pub(super) struct Unlisted {
    key: Key,
    length: u64,
    signed_bytes: u64,
    local_bytes: u64,
}

/// The unlisted media cores, largest first. `ctx.active_catalog_blobs` must hold the files that
/// the loaded channels list and not those of opened watch links: a link that was opened from
/// this list must not take its file off the list.
pub(super) fn scan_unlisted(ctx: &BreakdownContext<'_>) -> Vec<Unlisted> {
    if ctx.closing || ctx.store.is_closed() {
        return Vec::new();
    }
    let mut found = Vec::new();
    scan_cores(ctx, |rec| {
        let unlisted = matches!(
            rec.kind,
            BucketKind::CachedLruUnindexed | BucketKind::Unclassified | BucketKind::Kept
        );
        if let Some(key) = rec.key
            && unlisted
            && !ctx.active_catalog_blobs.contains(&key)
            && rec.local_bytes >= MIN_BYTES
        {
            found.push(Unlisted {
                key,
                length: rec.length,
                signed_bytes: rec.signed_bytes,
                local_bytes: rec.local_bytes,
            });
        }
    });
    // A stable sort: files of one size stay in the order of the scan.
    found.sort_by_key(|file| std::cmp::Reverse(file.local_bytes));
    found
}

/// The announce that names each file, from the logs this device wrote. The last one counts.
pub(super) fn names_from_logs(store: &Store) -> HashMap<Key, Value> {
    match read_own_logs(store) {
        Ok(logs) => logs
            .announces()
            .filter_map(|op| Some((parse_key(op)?, op.clone())))
            .collect(),
        Err(error) => {
            // A name is a help, not a condition: the files are still shown.
            warn("unlisted files names unavailable", &error);
            HashMap::new()
        }
    }
}

fn parse_key(op: &Value) -> Option<Key> {
    super::meta_helpers::parse_hex32(op["blobs"].as_str()?)
}

/// The answer of `unlistedFiles()` for the files of [`scan_unlisted`].
pub(super) fn describe(
    files: Vec<Unlisted>,
    names: &HashMap<Key, Value>,
    last_used_at: impl Fn(&Key) -> u64,
) -> Vec<UnlistedFile> {
    files
        .into_iter()
        .map(|file| {
            let op = names.get(&file.key);
            let locked = op.is_some_and(
                |op| matches!(op.get("wrappedKey"), Some(Value::String(key)) if !key.is_empty()),
            );
            let title = op
                .and_then(|op| op["title"].as_str())
                .filter(|title| !title.is_empty());
            let link = match op {
                _ if locked => None,
                // An announce that the link cannot carry gives no link.
                Some(op) => serde_json::from_value::<WatchEntry>(op.clone())
                    .ok()
                    .map(|entry| format_watch_uri(&entry, "", "")),
                None => Some(format_watch_uri(&unnamed(&file), "", "")),
            };
            UnlistedFile {
                title: title.filter(|_| !locked).map(str::to_owned),
                size: file.signed_bytes,
                local_bytes: file.local_bytes,
                last_used_at: last_used_at(&file.key),
                link,
            }
        })
        .collect()
}

/// The entry of a file that no log names: the whole core.
fn unnamed(file: &Unlisted) -> WatchEntry {
    let blobs = hex_encode(&file.key);
    WatchEntry {
        id: format!("clip:{}", &blobs[..12]),
        title: "Unnamed file".to_owned(),
        sha256: None,
        blobs,
        blob: Some(BlobPointer {
            block_offset: 0,
            block_length: file.length,
            byte_offset: 0,
            byte_length: file.signed_bytes,
        }),
        synthetic: false,
    }
}
