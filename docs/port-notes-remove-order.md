# Remove order and the kept-copy gate: port notes for `src/node/blobs.js` and `src/node/channel.js`

Facts a reader of the Rust code needs but cannot see there:

- At a `remove` the app collects first and releases afterwards: `gcUnreferencedSlotBlob(prev)`, then
  `keepCopy(prev.blobs, false)` (`src/node/channel.js:399-407` at the pin). The port releases first:
  `release_copy(&previous.blobs)`, then `gc_unreferenced_slot_blob` (`src/node/core.rs:3560-3563`).
- The gc's contract is to spare blobs that are held, so the release is what lets a remove reclaim
  the bytes at all. Releasing first reclaims them in the same pass, names the caller's intent at the
  one place that knows it, and keeps one rule instead of two. It cannot lose data in either failure
  direction: if the release lands and the gc fails, the blob is unreferenced and a later pass takes
  it; if the gc ran first and spared, only space is held back.

Deviations from the JavaScript, both deliberate:

- Adding a kept copy is asynchronous (`Node::keep_copy`, `src/node/mod.rs`): the add takes the same
  per-blob gate as a purge or a removal, and a synchronous lock cannot span the asynchronous purge.
  Releasing stays synchronous (`Node::release_copy`), so a cancellation path can release without
  awaiting.
- A save queued behind an irreversible removal fails instead of reporting a false success. For an
  owned-core purge that is the whole key; a legacy slot shares one core, so the gate records the
  half-open cleared intervals: a requested `[a,b)` conflicts with a cleared `[c,d)` exactly when
  `max(a,c) < min(b,d)`, and adjacent ranges still save.

Tests that pin the behaviour (`tests/blobs.rs`): `remove_releases_the_hold_before_the_gc`,
`gc_spares_a_pin_saved_during_the_reference_scan`,
`queued_slot_pins_only_fail_for_blocks_the_purge_cleared`,
`saves_queued_behind_a_purge_do_not_report_missing_bytes_as_saved`.
