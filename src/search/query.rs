//! `src/search-query.js` and `src/search-rank.js` (`fold`, `words`, `matches`, `rankTitle`):
//! what global search reads from a query and a hit, and the relays that answered each file.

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

/// Spaces, ASCII punctuation, and the punctuation a phone keyboard types instead (’ “ ” – — …
/// « » · ¿ and CJK marks), so "Schindler’s List" splits like "Schindler's List" (`SEP`).
fn is_sep(c: char) -> bool {
    c.is_whitespace()
        || c.is_ascii_punctuation()
        || matches!(
            c,
            '\u{00A1}'..='\u{00BF}'
                | '\u{2010}'..='\u{2027}'
                | '\u{2030}'..='\u{205E}'
                | '\u{3000}'..='\u{303F}'
        )
}

fn split_words(folded: &str) -> impl Iterator<Item = &str> {
    folded.split(is_sep).filter(|w| w.chars().count() >= 2)
}

/// A query as words: folded, split at `is_sep`, at most 8 words of 2 or more characters
/// (`words`).
pub fn words(q: &str) -> Vec<String> {
    let cut: String = fold(q).chars().take(MAX_QUERY).collect();
    split_words(&cut)
        .take(MAX_WORDS)
        .map(str::to_owned)
        .collect()
}

// Relevance (`rankTitle`): a hit matches when every word of the query is in its folded text, in
// any order; a year (1900-2099) is optional unless the query is only years. Matches rank by how
// the title's words compare with the query's: exact, prefix, phrase, whole words, part. Year
// words stay out of that comparison; a query year in the title lifts it, only other years lower
// it; fewer extra words come first; a leading "the" or "an" does not count.
const EXACT: i64 = 5;
const PREFIX: i64 = 4;
const PHRASE: i64 = 3;
const WHOLE: i64 = 2;
const PART: i64 = 1;

fn is_year(w: &str) -> bool {
    let b = w.as_bytes();
    b.len() == 4
        && (b.starts_with(b"19") || b.starts_with(b"20"))
        && b[2..].iter().all(u8::is_ascii_digit)
}

fn required(ws: &[String]) -> Vec<&str> {
    let core: Vec<&str> = ws
        .iter()
        .map(String::as_str)
        .filter(|w| !is_year(w))
        .collect();
    if core.is_empty() {
        ws.iter().map(String::as_str).collect()
    } else {
        core
    }
}

fn bare<'a>(ws: &'a [&'a str]) -> &'a [&'a str] {
    if ws.len() > 1 && matches!(ws[0], "the" | "an") {
        &ws[1..]
    } else {
        ws
    }
}

fn starts_at(t: &[&str], q: &[&str], at: usize) -> bool {
    t.len() >= at + q.len() && t[at..at + q.len()] == *q
}

/// Whether folded `text` holds every required word of `ws` (`matches`).
pub fn matches_words(text: &str, ws: &[String]) -> bool {
    !ws.is_empty() && required(ws).iter().all(|w| text.contains(w))
}

/// How well `title` answers query words `ws` (`words`): higher first (`rankTitle`).
pub fn rank_title(title: &str, ws: &[String]) -> i64 {
    if ws.is_empty() {
        return 0;
    }
    let folded = fold(title);
    let all: Vec<&str> = split_words(&folded).collect();
    let core = required(ws);
    let only_years = ws.iter().all(|w| is_year(w));
    let filtered: Vec<&str> = if only_years {
        all.clone()
    } else {
        all.iter().copied().filter(|w| !is_year(w)).collect()
    };
    let t = bare(&filtered);
    let q = bare(&core);
    let level = if t.len() == q.len() && starts_at(t, q, 0) {
        EXACT
    } else if starts_at(t, q, 0) {
        PREFIX
    } else if (1..t.len()).any(|i| starts_at(t, q, i)) {
        PHRASE
    } else if q.iter().all(|w| t.contains(w)) {
        WHOLE
    } else {
        PART
    };
    let mut year = 0;
    if !only_years {
        let asked: Vec<&str> = ws
            .iter()
            .map(String::as_str)
            .filter(|w| is_year(w))
            .collect();
        if !asked.is_empty() {
            let mut has = all.iter().filter(|w| is_year(w)).peekable();
            if all.iter().any(|w| is_year(w) && asked.contains(w)) {
                year = 1;
            } else if has.peek().is_some() {
                year = -1;
            }
        }
    }
    let extra = t.len().saturating_sub(q.len()).min(99) as i64;
    level * 1000 + year * 100 - extra
}

#[cfg(test)]
mod relevance_tests {
    use super::*;

    fn rank(title: &str, q: &str) -> i64 {
        rank_title(title, &words(q))
    }

    /// The owner's `weeds` cases, levels as the JS rules (`rankTitle`) define them.
    #[test]
    fn weeds_levels_match_the_js_rules() {
        assert_eq!(rank("Weeds", "weeds"), 5000);
        assert_eq!(rank("Weeds S01E01", "weeds"), 3999);
        assert_eq!(rank("In the Weeds", "weeds"), 2998);
        assert_eq!(rank("Tumbleweeds", "weeds"), 1000);
        assert_eq!(rank("Weeds (2005)", "weeds 2005"), 5100);
        assert_eq!(rank("Weeds 2010", "weeds 2005"), 4900);
        assert_eq!(rank("The Office", "office"), 5000);
        assert_eq!(rank("Schindler’s List", "schindler's list"), 5000);
        assert!(matches_words(
            &fold("Weeds S01E01 imdb:tt0439100"),
            &words("weeds 2005")
        ));
        assert!(!matches_words(&fold("Tumbleweeds"), &words("weeds s01e01")));
    }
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
    /// `rank_title` of the title for the run's words.
    pub rank: i64,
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
