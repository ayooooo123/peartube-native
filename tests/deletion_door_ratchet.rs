//! Repo-wide deletion-door ratchet.
//!
//! WHAT THIS FILE PROVES: every destructive removal site in `src/` is NAMED below, with what it
//! removes and whether it settles the kept-copies ledger first. Adding, removing or editing one
//! without updating this list fails the check, so the set cannot grow unnoticed.
//!
//! WHAT THIS FILE DOES NOT PROVE: that a NAMED site settles the ledger correctly. Entries marked
//! UNGATED are a known-defect list, not a blessing. Runtime proof for each one belongs to the
//! change that closes it.
//!
//! WHY A RATCHET AND NOT "one helper": the one-shared-read premise is false today. There is a
//! guarded helper (`gc_unreferenced_slot_blob`) and a set of other removal paths, and at least
//! one of them reaches a purge with no ledger check at all.
//!
//! LIMITS OF THE SCAN, so its green is not read as more than it is. It is line-based, so it
//! matches a call written on one line; a call split across lines is invisible to it, and only
//! `keep_copy` has the joined-text cross-check that catches one. A comment-only line is not a
//! call. `(` must follow the name (whitespace allowed), so `.purge_with(` is not counted as
//! `.purge(`. A call written inside a string literal is still counted.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// A named site: `"relative/path.rs::trimmed source line"`, how many times it occurs, and why.
type Site = (&'static str, usize, &'static str);

/// A site that is present but not in the allowlist, or the other way round.
type Rows = Vec<(String, usize)>;

fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rs_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

fn sites_matching(matches: fn(&str) -> bool) -> BTreeMap<String, usize> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rs_files(&root.join("src"), &mut files);
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for path in files {
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .display()
            .to_string();
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        let code = without_comments(&text);
        let mut original = text.lines();
        for line in code.lines() {
            let t = line.trim();
            let key_line = original.next().unwrap_or_default().trim();
            if !matches(t) {
                continue;
            }
            *counts.entry(format!("{rel}::{key_line}")).or_default() += 1;
        }
    }
    counts
}

/// `text` with Rust comments replaced by spaces: `//` runs to the end of the line, and
/// `/* ... */` may span lines. String and char literals are left alone, so a `//` inside one is
/// not read as a comment. Line structure is kept, so a caller can still scan line by line.
fn without_comments(text: &str) -> String {
    let b = text.as_bytes();
    let mut out = b.to_vec();
    let mut i = 0;
    while i < b.len() {
        let n = b.get(i + 1).copied().unwrap_or(0);
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() {
                    match b[i] {
                        b'\\' => i += 2,
                        b'"' => break,
                        _ => i += 1,
                    }
                }
            }
            // A char literal is `'x'` or `'\n'`. A quote followed by anything else opens a
            // LIFETIME (`&'static str`), which is code, not a literal, and must not start a
            // scan that swallows the rest of the line looking for a closing quote.
            b'\'' if n == b'\\' || b.get(i + 2) == Some(&b'\'') => {
                i += 1;
                while i < b.len() {
                    match b[i] {
                        b'\\' => i += 2,
                        b'\'' => break,
                        _ => i += 1,
                    }
                }
            }
            b'/' if n == b'/' => {
                while i < b.len() && b[i] != b'\n' {
                    out[i] = b' ';
                    i += 1;
                }
                continue;
            }
            // Block comments nest in Rust, so `/* a /* b */ c */` is one comment and the scan
            // must not stop at the inner close.
            b'/' if n == b'*' => {
                let mut depth = 0usize;
                while i < b.len() {
                    if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        out[i] = b' ';
                        out[i + 1] = b' ';
                        i += 2;
                        continue;
                    }
                    if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        out[i] = b' ';
                        out[i + 1] = b' ';
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                        continue;
                    }
                    if b[i] != b'\n' {
                        out[i] = b' ';
                    }
                    i += 1;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// True when `needle` at byte offset `at` in `t` is a whole identifier: the character before it
/// is not part of one. So `not_keep_copy` and `my_purge_dir_contents_safe` do not match, while
/// `x.purge(` still does - a needle that starts with a non-identifier character is exempt,
/// because the receiver in front of it is not part of the name.
fn is_word_start(t: &str, at: usize, needle: &str) -> bool {
    if !needle.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
        return true;
    }
    !t.get(..at)
        .and_then(|head| head.chars().next_back())
        .is_some_and(|c| c.is_alphanumeric() || c == '_')
}

/// True when `needle` appears in `t` followed only by whitespace and then `(`.
fn call_after(t: &str, needle: &str) -> bool {
    let mut base = 0usize;
    while let Some(at) = t.get(base..).and_then(|rest| rest.find(needle)) {
        let at = base + at;
        if is_word_start(t, at, needle) {
            let after = t.get(at + needle.len()..).unwrap_or_default();
            if after.trim_start().starts_with('(') {
                return true;
            }
        }
        base = at + needle.len();
    }
    false
}

/// The argument list of a call to `name` in `t`, with nested parentheses skipped. The
/// parentheses are balanced rather than stopped at the first `)`, so `keep_copy(key.as_str(),
/// false)` reads its second argument and not the `)` of `as_str()`.
fn call_args<'a>(t: &'a str, name: &str) -> Option<&'a str> {
    let mut base = 0usize;
    while let Some(at) = t.get(base..).and_then(|rest| rest.find(name)) {
        let at = base + at;
        if is_word_start(t, at, name) {
            let after = t.get(at + name.len()..)?;
            if let Some(args) = args_of(after) {
                return Some(args);
            }
        }
        base = at + name.len();
    }
    None
}

/// The argument list of a call whose `(` follows immediately, when the list is balanced. Written
/// without a let chain so the file also builds under edition 2021.
fn args_of(after: &str) -> Option<&str> {
    let open = after.find('(')?;
    if !after.get(..open).is_some_and(|gap| gap.trim().is_empty()) {
        return None;
    }
    let args = after.get(open + 1..)?;
    let end = matching_close(args)?;
    Some(&args[..end])
}

/// The index of the `)` that closes an argument list, skipping nested parentheses.
fn matching_close(args: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (i, c) in args.char_indices() {
        match c {
            '(' => depth += 1,
            ')' if depth == 0 => return Some(i),
            ')' => depth -= 1,
            _ => {}
        }
    }
    None
}

/// The text of the second top-level argument, or `None` when there is no comma.
fn second_arg(args: &str) -> Option<&str> {
    let mut depth = 0usize;
    let mut commas = 0usize;
    let mut start = 0usize;
    for (i, c) in args.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                commas += 1;
                if commas == 1 {
                    start = i + 1;
                } else if commas == 2 {
                    return args.get(start..i);
                }
            }
            _ => {}
        }
    }
    if commas == 1 {
        return args.get(start..);
    }
    None
}

/// `keep_copy(<first>, false)`: a saved-copy hold released, read from the argument list. The
/// `true` calls, the definitions, and a later `, false)` on the same line are not matches.
fn keep_copy_release_in(t: &str) -> bool {
    call_args(t, "keep_copy")
        .and_then(second_arg)
        .is_some_and(|arg| without_comments(arg).trim() == "false")
}

/// True when the line is a call to `needle`. A comment-only line is not a call.
fn is_call(t: &str, needle: &str) -> bool {
    // Read the comment-stripped line: a `)` inside a comment must not close an argument list
    // early, and a call hidden behind a comment is still a call.
    let code = without_comments(t);
    let t = code.trim();
    !t.starts_with("//") && call_after(t, needle)
}

/// `.purge(` on a core store: the removal itself. `.purge_with(` does not match: the character
/// after `.purge` is `_`, not `(`.
fn is_purge(t: &str) -> bool {
    is_call(t, ".purge")
}

/// `keep_copy(<arg>, false)`: a saved-copy hold released. The `true` calls and the definitions
/// (`on: bool`) are deliberately not matched. The `, false)` must follow the call on the same
/// line, so `keep_copy(key, true); log(key, false);` is not a match.
fn is_keep_copy_release(t: &str) -> bool {
    let code = without_comments(t);
    let t = code.trim();
    !t.starts_with("//") && keep_copy_release_in(t)
}

/// The `keep_copy(..., false)` calls in one file's text with comment lines dropped and all
/// whitespace collapsed, so a call split across lines is counted. The line-based scan cannot
/// see those. The same argument-aware reader is used, so both agree on what a call is.
fn keep_copy_releases_in_joined_text(text: &str) -> usize {
    let joined = without_comments(text)
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join(" ");
    let mut n = 0;
    let mut rest = joined.as_str();
    while let Some(at) = rest.find("keep_copy") {
        let Some(after) = rest.get(at + "keep_copy".len()..) else {
            break;
        };
        if keep_copy_release_in(rest) {
            n += 1;
        }
        rest = after;
    }
    n
}

/// `.purge_with(`: the same removal as `.purge(`, with the force argument set. The force
/// argument closes a core another session still holds, so the removal goes through.
fn is_purge_with(t: &str) -> bool {
    is_call(t, ".purge_with")
}

/// `prune_unreferenced(`: the gap-clearing path that runs outside the catalog.
fn is_prune(t: &str) -> bool {
    is_call(t, "prune_unreferenced")
}

/// `purge_dir_contents_safe(`: a directory whose contents are deleted.
fn is_dir_purge(t: &str) -> bool {
    is_call(t, "purge_dir_contents_safe")
}

fn diff_sites(actual: &BTreeMap<String, usize>, named: &[Site]) -> (Rows, Rows) {
    let want: BTreeMap<String, usize> = named
        .iter()
        .map(|(k, n, _)| ((*k).to_owned(), *n))
        .collect();
    let missing = actual
        .iter()
        .filter(|(k, n)| want.get(*k) != Some(*n))
        .map(|(k, n)| (k.clone(), *n))
        .collect();
    let gone = want
        .iter()
        .filter(|(k, n)| actual.get(*k) != Some(*n))
        .map(|(k, n)| (k.clone(), *n))
        .collect();
    (missing, gone)
}

fn format(rows: &[(String, usize)]) -> String {
    rows.iter()
        .map(|(k, n)| {
            format!("  (\"{k}\", {n}, \"<what it removes, and whether it settles the ledger>\"),")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_named(what: &str, actual: BTreeMap<String, usize>, named: &[Site], hint: &str) {
    let (missing, gone) = diff_sites(&actual, named);
    assert!(
        missing.is_empty() && gone.is_empty(),
        "The set of {what} sites in src/ changed.\n{}{}{hint}\nDo not widen this list without stating the reason.",
        if missing.is_empty() {
            String::new()
        } else {
            format!(
                "\nNEW or CHANGED sites - each must be named with what it removes and whether it settles the ledger:\n{}\n",
                format(&missing)
            )
        },
        if gone.is_empty() {
            String::new()
        } else {
            format!(
                "\nSites that no longer match the allowlist:\n{}\n",
                format(&gone)
            )
        },
    );
}

// [ "relative/path.rs::trimmed source line", occurrences, reason ]
const PURGE_SITES: &[Site] = &[
    (
        "src/node/blobs.rs::self.inner.store.purge(victim.discovery_key()).await?;",
        2,
        "Two paths. gc_unreferenced_slot_blob drops a per-video core that no entry points at, after is_owned_blob and has_live_blob_reference. The other drops a re-chunked copy whose sha256 or size did not match the source. UNGATED: neither consults the kept-copies ledger.",
    ),
    (
        "src/node/channel.rs::let _ = self.store.purge(&discovery).await;",
        1,
        "channel.rs release_landing: an unfollowed channel's landing core, purged when it is released with purge=true. It IS gated - held_elsewhere skips a core another channel still holds. It removes a landing core, not saved media.",
    ),
    (
        "src/node/migrate.rs::let _ = shared.storage.store().purge(&disc).await;",
        1,
        "A migration's own bad copy: when the new copy's sha256 does not match the legacy entry, the new core is purged and the migration returns an error. It removes the copy this call just made, never the legacy source.",
    ),
];

const KEEP_COPY_RELEASES: &[Site] = &[
    (
        "src/acquire.rs::self.node.keep_copy(blobs, false);",
        2,
        "acquire.rs:2047 - the copy produced no announce, so the hold taken for it is released. acquire.rs:2562 - a cancelled or failed job that never announced releases its hold. UNGATED: neither checks another owner.",
    ),
    (
        "src/acquire.rs::self.node.keep_copy(&blobs, false);",
        1,
        "acquire.rs:2286 - the existing copy did not match, so the hold taken at :2261 is released. UNGATED: it consults no ledger.",
    ),
    (
        "src/acquire.rs::inner.node.keep_copy(&blobs, false);",
        1,
        "acquire.rs:2847: DELETE /v1/jobs/:id unsets an existing hold without checking another owner. UNGATED - the second door.",
    ),
    (
        "src/acquire.rs::inner.node.keep_copy(blobs, false);",
        1,
        "acquire.rs:2887: the same DELETE path's second release. UNGATED for the same reason.",
    ),
    (
        "src/node/core.rs::self.blobs().keep_copy(&previous.blobs, false);",
        1,
        "core.rs:3562, the REMOVE path: after a video's announce is removed and GC is attempted on its core (the result is ignored), its saved-copy hold is released. It consults no ledger - the third door.",
    ),
];

const PURGE_WITH_SITES: &[Site] = &[
    (
        "src/node/blobs.rs::let _ = store.purge_with(&discovery, true).await;",
        1,
        "purge_beacon: the hiverelay beacon core, found through the alias. The `true` argument forces the removal, so a beacon core another session still holds is closed and removed too. It removes the beacon record, not saved media.",
    ),
    (
        "src/node/blobs.rs::self.inner.store.purge_with(&discovery, true).await?;",
        4,
        "Four paths, each removing a core this call just created or found unusable: a core whose private key is missing, an empty or non-streamable announce's core, a failed put's core, and drop_store - the half-written core of a cancelled, dead-lettered or restarted job. These remove the job's own scratch core; the hold release is a separate call at acquire.rs:2844-47 and :2887.",
    ),
];

const PRUNE_SITES: &[Site] = &[
    (
        "src/replicate.rs::self.prune_unreferenced().await;",
        1,
        "The call at replicate.rs:346, from the p2p-replicate path. UNGATED: it clears gaps outside the current catalog spans with no saved-list gate - the first door.",
    ),
    (
        "src/replicate.rs::async fn prune_unreferenced(&self) {",
        1,
        "The body at replicate.rs:548: opens non-writable cores and clears gaps outside current catalog spans, with no saved-list gate.",
    ),
];

const DIR_PURGE_SITES: &[Site] = &[
    (
        "src/adapters.rs::freed.saturating_add(crate::node::safe_dir_scan::purge_dir_contents_safe(",
        1,
        "clearCache: a provider's work folders, emptied once no save is live.",
    ),
    (
        "src/external/torrent.rs::crate::node::safe_dir_scan::purge_dir_contents_safe(&dir, 8)",
        1,
        "clearCache: the torrent adapter's own directory, emptied with the rest of the cache.",
    ),
    (
        "src/node/meta.rs::freed = freed.saturating_add(super::safe_dir_scan::purge_dir_contents_safe(",
        1,
        "clearCache: the metadata work folder, emptied with the rest of the cache.",
    ),
    (
        "src/node/safe_dir_scan.rs::imp::purge_dir_contents_safe(path, max_depth)",
        1,
        "The dispatcher that calls the platform implementation. It decides nothing itself.",
    ),
    (
        "src/node/safe_dir_scan.rs::pub fn purge_dir_contents_safe(path: &Path, max_depth: usize) -> u64 {",
        3,
        "The two platform implementations and the public wrapper that calls them. Each walks a directory and deletes its contents, bounded by max_depth.",
    ),
];

#[test]
fn every_core_purge_site_is_named() {
    assert_named(
        ".purge(",
        sites_matching(is_purge),
        PURGE_SITES,
        "\nA removal path that consults no ledger is how a saved file gets deleted.",
    );
}

#[test]
fn every_saved_copy_hold_release_is_named() {
    assert_named(
        "keep_copy(..., false)",
        sites_matching(is_keep_copy_release),
        KEEP_COPY_RELEASES,
        "\nEach release drops a saved-copy hold. It must verify that the caller still owns the copy before releasing it.",
    );
}

#[test]
fn every_force_purge_site_is_named() {
    assert_named(
        ".purge_with(",
        sites_matching(is_purge_with),
        PURGE_WITH_SITES,
        "\nThis form removes a core and the alias under its name together.",
    );
}

#[test]
fn every_gap_pruning_site_is_named() {
    assert_named(
        "prune_unreferenced(",
        sites_matching(is_prune),
        PRUNE_SITES,
        "\nThis path clears gaps outside the catalog, so an omitted saved span is a loss.",
    );
}

#[test]
fn every_directory_purge_site_is_named() {
    assert_named(
        "purge_dir_contents_safe(",
        sites_matching(is_dir_purge),
        DIR_PURGE_SITES,
        "\nA directory purge deletes whatever is inside it.",
    );
}

/// The line-based families cannot see a `keep_copy(..., false)` split across lines, so this
/// compares the joined-text count against the line count for every file. A gap fails here.
#[test]
fn every_keep_copy_release_is_visible_to_the_line_scan() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rs_files(&root.join("src"), &mut files);
    let mut blind: Vec<String> = Vec::new();
    for path in &files {
        let Ok(text) = fs::read_to_string(path) else {
            continue;
        };
        let joined = keep_copy_releases_in_joined_text(&text);
        // Both sides read the comment-stripped text. Comparing a stripped joined text against
        // the raw lines would count a call inside a block comment as visible to the line scan
        // when the scan cannot see it either.
        let lines = without_comments(&text)
            .lines()
            .filter(|line| is_keep_copy_release(line.trim()))
            .count();
        if joined != lines {
            blind.push(format!(
                "{}: {joined} in the joined text, {lines} by line",
                path.strip_prefix(root).unwrap_or(path).display()
            ));
        }
    }
    assert!(
        blind.is_empty(),
        "keep_copy(..., false) calls the line scan cannot see:\n{}",
        blind.join("\n")
    );
}

#[test]
fn every_named_door_carries_a_reason() {
    for (key, _, why) in PURGE_SITES
        .iter()
        .chain(PURGE_WITH_SITES)
        .chain(KEEP_COPY_RELEASES)
        .chain(PRUNE_SITES)
        .chain(DIR_PURGE_SITES)
    {
        assert!(
            why.trim().len() >= 40,
            "{key} must carry a reason of at least 40 characters"
        );
    }
}

/// A comment inside an argument must not hide a release. `second_arg` reads the literal text, so
/// without stripping comments `keep_copy(key, /* release */ false)` reads as `/* release */ false`
/// and the site goes unnamed while the scan stays green.
#[test]
fn a_comment_inside_an_argument_does_not_hide_a_release() {
    assert!(
        is_keep_copy_release("self.node.keep_copy(key, /* release */ false);"),
        "a release with a comment in front of the flag is still a release"
    );
    assert!(
        is_keep_copy_release("self.node.keep_copy(key, /* x */ false);"),
        "the same, with a shorter comment"
    );
    assert!(
        !is_keep_copy_release("self.node.keep_copy(key, /* keep */ true);"),
        "a comment does not turn a keep into a release"
    );
}

/// A name that merely ends with a door name is not that door. Without the identifier boundary
/// `not_keep_copy`, `do_not_prune_unreferenced` and `my_purge_dir_contents_safe` each count as a
/// site and fail the check for a reason that is not there.
#[test]
fn an_identifier_that_ends_with_a_door_name_is_not_a_door() {
    assert!(!is_keep_copy_release("not_keep_copy(key, false);"));
    assert!(!is_prune("do_not_prune_unreferenced();"));
    assert!(!is_dir_purge("my_purge_dir_contents_safe(&dir, 8);"));
    assert!(!is_purge("self.store.not_purge(&discovery).await;"));
}

/// A receiver in front of a dotted call is not part of the name, so the call still matches.
#[test]
fn a_receiver_in_front_of_a_dotted_call_still_matches() {
    assert!(is_purge("self.store.purge(&discovery).await;"));
    assert!(is_purge_with("self.store.purge_with(&key, true);"));
    assert!(!is_purge("self.store.purge_with(&key, true);"));
}

/// A block comment that spans lines is removed before the file is scanned, so a call hidden
/// inside one is not counted and a call after one still is.
#[test]
fn a_multiline_block_comment_is_not_code() {
    let text = "let x = 1; /* keep_copy(key, false);\n   still a comment */ self.node.keep_copy(k, false);\n";
    let code = without_comments(text);
    assert!(!code.contains("/*"), "the opening marker is gone: {code:?}");
    assert!(
        code.contains("self.node.keep_copy(k, false);"),
        "code after the comment survives: {code:?}"
    );
    assert_eq!(
        keep_copy_releases_in_joined_text(text),
        1,
        "only the real call counts"
    );
}

/// A Rust lifetime is not a character literal. `&'static str` used to open a scan for a closing
/// quote, which then swallowed the rest of the line and hid a release behind a comment.
#[test]
fn a_lifetime_is_not_a_character_literal() {
    assert!(
        is_keep_copy_release("fn f(k: &'static str) { self.node.keep_copy(k, /* ) */ false); }"),
        "the release after a lifetime and a comment is still a release"
    );
    assert!(
        is_keep_copy_release("self.node.keep_copy('x', false);"),
        "a real char literal argument does not stop the reader"
    );
    assert!(
        !is_keep_copy_release("fn f(k: &'static str) { self.node.keep_copy(k, true); }"),
        "a keep behind a lifetime is still a keep"
    );
}

/// Rust block comments nest, so a scan that stops at the first `*/` reads the tail of a comment
/// as code and counts a call that is not there.
#[test]
fn a_nested_block_comment_is_one_comment() {
    let text = "/* outer /* nested */ store.purge(key); */\nlet x = 1;\n";
    let code = without_comments(text);
    assert!(
        !code.contains("store.purge"),
        "the nested comment is one comment: {code:?}"
    );
    assert!(
        code.contains("let x = 1;"),
        "code after the comment survives: {code:?}"
    );
}

#[test]
fn the_guarded_deletion_helpers_still_exist() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let blobs = fs::read_to_string(root.join("src/node/blobs.rs")).expect("read blobs.rs");
    assert!(
        blobs.contains("fn keep_copy("),
        "src/node/blobs.rs must still define keep_copy"
    );
    assert!(
        blobs.contains("fn gc_unreferenced_slot_blob("),
        "src/node/blobs.rs must still define gc_unreferenced_slot_blob, the guarded removal helper"
    );
}
