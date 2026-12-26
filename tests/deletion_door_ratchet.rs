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

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// A named site: `"relative/path.rs::trimmed source line"`, how many times it occurs, and why.
type Site = (&'static str, usize, &'static str);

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
        for line in text.lines() {
            let t = line.trim();
            if !matches(t) {
                continue;
            }
            *counts.entry(format!("{rel}::{t}")).or_default() += 1;
        }
    }
    counts
}

/// `.purge(` on a core store: the removal itself.
fn is_purge(t: &str) -> bool {
    t.contains(".purge(")
}

/// `keep_copy(<arg>, false)`: a saved-copy hold released. The `true` calls and the definitions
/// (`on: bool`) are deliberately not matched.
fn is_keep_copy_release(t: &str) -> bool {
    t.contains("keep_copy(") && t.contains(", false)")
}

/// `.purge_with(`: the same removal as `.purge(`, with the alias/beacon flag set.
fn is_purge_with(t: &str) -> bool {
    t.contains(".purge_with(")
}

/// `prune_unreferenced(`: the gap-clearing path that runs outside the catalog.
fn is_prune(t: &str) -> bool {
    t.contains("prune_unreferenced(")
}

/// `purge_dir_contents_safe(`: a directory whose contents are deleted.
fn is_dir_purge(t: &str) -> bool {
    t.contains("purge_dir_contents_safe(")
}

fn diff_sites(
    actual: &BTreeMap<String, usize>,
    named: &[Site],
) -> (Vec<(String, usize)>, Vec<(String, usize)>) {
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
        "src/node/blobs.rs::/// an empty core, and any session still on it is closed first (`store.purge(key, { force: true })`).",
        1,
        "Documentation only: a doc comment that quotes store.purge(key, { force: true }). It removes nothing.",
    ),
    (
        "src/node/channel.rs::let _ = self.store.purge(&discovery).await;",
        1,
        "A channel's discovery core, purged when the channel is closed or re-keyed. It removes the discovery core only, never the channel's saved blobs.",
    ),
    (
        "src/node/migrate.rs::let _ = shared.storage.store().purge(&disc).await;",
        1,
        "A legacy shared core whose contents a migration has already copied. It removes the source core after the copy, not the saved media.",
    ),
];

const KEEP_COPY_RELEASES: &[Site] = &[
    (
        "src/acquire.rs::self.node.keep_copy(blobs, false);",
        2,
        "The job-store releases at acquire.rs:2047 and :2562, when a job is discarded or fails. UNGATED: neither verifies that another owner still holds the copy.",
    ),
    (
        "src/acquire.rs::self.node.keep_copy(&blobs, false);",
        1,
        "acquire.rs:2286, a discarded job's release. UNGATED: it consults no ledger and verifies no current ownership.",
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
        "core.rs:3562, when a channel's announce is replaced: the previous blob is released after gc_unreferenced_slot_blob. UNGATED: that helper checks owned and live references but consults NO ledger - the third door.",
    ),
];

const PURGE_WITH_SITES: &[Site] = &[
    (
        "src/node/blobs.rs::let _ = store.purge_with(&discovery, true).await;",
        1,
        "The hiverelay beacon alias core, purged in a spawned task after get_alias. It removes the relay beacon record, not saved media, and only runs when the alias resolves.",
    ),
    (
        "src/node/blobs.rs::self.inner.store.purge_with(&discovery, true).await?;",
        4,
        "Four paths, all removing a core this call just created or found unusable: a core whose private key is missing, an empty or non-streamable announce's core, a failed put's core, and drop_store - the half-written core of a cancelled, dead-lettered or restarted job, which is the DELETE /v1/jobs/:id path. UNGATED: drop_store unsets an existing hold without checking another owner - the second door.",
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
        "A per-adapter scratch directory, emptied after its job ends. It removes job scratch, not saved media.",
    ),
    (
        "src/external/torrent.rs::crate::node::safe_dir_scan::purge_dir_contents_safe(&dir, 8)",
        1,
        "The torrent adapter's temporary directory, emptied when the download is abandoned. It removes scratch, not saved media.",
    ),
    (
        "src/node/meta.rs::freed = freed.saturating_add(super::safe_dir_scan::purge_dir_contents_safe(",
        1,
        "A metadata scratch directory, emptied after the scan that used it. It removes scratch, not saved media.",
    ),
    (
        "src/node/safe_dir_scan.rs::imp::purge_dir_contents_safe(path, max_depth)",
        1,
        "The dispatcher that calls the platform implementation. It decides nothing itself.",
    ),
    (
        "src/node/safe_dir_scan.rs::pub fn purge_dir_contents_safe(path: &Path, max_depth: usize) -> u64 {",
        3,
        "The three platform definitions of the directory purge (one per target). Each walks a directory and deletes its contents, bounded by max_depth.",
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
