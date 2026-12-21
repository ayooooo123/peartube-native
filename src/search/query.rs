//! `src/search-query.js`: what global search reads from a query and a hit, and the relays that
//! answered each file.

use std::collections::HashSet;

use icu_normalizer::DecomposingNormalizerBorrowed;

use crate::node::api::Announce;
use crate::protocol::{BlobPointer, ParsedUri, WatchEntry, is_id, parse_uri};

/// UTF-8 bytes.
pub(super) const MAX_URI: usize = 2048;
const MAX_QUERY: usize = 120;
const MAX_WORDS: usize = 8;
const HOLDERS_PER_FILE: usize = 4;

fn is_accent_base(c: char) -> bool {
    matches!(
        c,
        'A'..='Z'
            | 'a'..='z'
            | '\u{00C0}'..='\u{024F}'
            | '\u{1E00}'..='\u{1EFF}'
            | '\u{2C60}'..='\u{2C7F}'
            | '\u{A720}'..='\u{A7FF}'
            | '\u{0370}'..='\u{03FF}'
            | '\u{1F00}'..='\u{1FFF}'
    )
}

/// A query and a title fold the same way (`fold`): case, width and the accents of Latin and
/// Greek letters go; a mark stays where its script uses it as a letter (Cyrillic й and ё, Indic,
/// Arabic). Turkish has two i's; both fold to i, and a Greek final sigma folds to σ.
pub fn fold(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut strip_marks = false;
    let lowered = s.to_lowercase();
    for c in DecomposingNormalizerBorrowed::new_nfkd().normalize_iter(lowered.chars()) {
        if matches!(c, '\u{0300}'..='\u{036F}') {
            if strip_marks {
                continue;
            }
            out.push(c);
            continue;
        }
        strip_marks = is_accent_base(c);
        out.push(match c {
            'ı' => 'i',
            'ς' => 'σ',
            _ => c,
        });
    }
    out
}

/// A query as words: folded, split at spaces and ASCII punctuation, at most 8 words of 2 or
/// more characters (`words`).
pub fn words(q: &str) -> Vec<String> {
    let cut: String = fold(q).chars().take(MAX_QUERY).collect();
    cut.split(|c: char| c.is_whitespace() || c.is_ascii_punctuation())
        .filter(|w| w.chars().count() >= 2)
        .take(MAX_WORDS)
        .map(str::to_owned)
        .collect()
}

/// `validId`: a lowercased catalog id of at most 80 characters.
pub(super) fn valid_id(mid: Option<&str>) -> Option<String> {
    let mid = mid?;
    let lower = mid.to_lowercase();
    (mid.chars().count() <= 80 && is_id(&lower)).then_some(lower)
}

/// The watch link's view of an announce a relay offers.
pub(super) fn watch_entry(entry: &Announce) -> WatchEntry {
    WatchEntry {
        id: entry.id.clone(),
        title: entry.title.clone(),
        sha256: Some(entry.sha256.clone()),
        blobs: entry.blobs.clone(),
        blob: Some(BlobPointer {
            block_offset: entry.blob.block_offset,
            block_length: entry.blob.block_length,
            byte_offset: entry.blob.byte_offset,
            byte_length: entry.blob.byte_length,
        }),
        synthetic: entry.extra.get("synthetic") == Some(&serde_json::Value::Bool(true)),
    }
}

/// A hit as the watch entry it names, or `None` (`checkHit`). Hits are a stranger's claims: only
/// the shape is checked here, and Hypercore checks every byte the link later reads.
pub(super) fn check_hit(uri: &str) -> Option<WatchEntry> {
    if uri.len() > MAX_URI {
        return None;
    }
    let ParsedUri::Watch { entry, .. } = parse_uri(uri).ok()? else {
        return None;
    };
    if entry.blob.byte_length == 0
        || entry.blob.block_length > 1 << 20
        || entry.sha256.bytes().all(|b| b == b'0')
    {
        return None;
    }
    Some(WatchEntry {
        id: entry.id,
        title: entry.title,
        sha256: Some(entry.sha256),
        blobs: entry.blobs,
        blob: Some(entry.blob),
        synthetic: entry.synthetic,
    })
}

/// One file a search found: the relays that answered with it, newest last.
pub(super) struct Row {
    pub key: String,
    pub entry: WatchEntry,
    pub size: u64,
    pub relays: Vec<String>,
    pub exact: bool,
}

impl Row {
    /// `<blobs>:<blockOffset>`, the file this row names.
    pub fn file(&self) -> String {
        format!(
            "{}:{}",
            self.entry.blobs,
            self.entry.blob.unwrap_or_default().block_offset
        )
    }

    /// A relay answered with this file: it moves to the newest place. True when it is new here.
    pub fn answered_by(&mut self, hex: &str) -> bool {
        let known = self.relays.iter().position(|kept| kept == hex);
        if let Some(index) = known {
            self.relays.remove(index);
        }
        self.relays.push(hex.to_owned());
        known.is_none()
    }
}

/// `holdersIn`: the relays that answered a hit for `file` (`<blobs>:<blockOffset>`) in the
/// searches kept (`runs`, newest last): those in `live` first, then the newest, at most 4. Every
/// result a search shows is a row of its run, so each keeps its relays as long as the search is
/// kept.
pub(super) fn holders_in<'a>(
    runs: impl DoubleEndedIterator<Item = &'a [Row]>,
    file: &str,
    live: &HashSet<String>,
) -> Vec<String> {
    let mut newest: Vec<&str> = Vec::new();
    for rows in runs.rev() {
        for row in rows.iter().filter(|row| row.file() == file) {
            for hex in row.relays.iter().rev() {
                if !newest.contains(&hex.as_str()) {
                    newest.push(hex);
                }
            }
        }
    }
    let (on, off): (Vec<&str>, Vec<&str>) = newest.into_iter().partition(|hex| live.contains(*hex));
    on.into_iter()
        .chain(off)
        .take(HOLDERS_PER_FILE)
        .map(str::to_owned)
        .collect()
}
