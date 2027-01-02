# `accountMergePlan` and `accountGet`: port notes

The Android and iOS apps bring a device in line with its account through the worker call `accountMergePlan`
(`syncFromAccount`): the phone sends what it holds and the plan answers what to add, change and remove. An
Android phone with a vault saves no followed channels of its own and gets them back through the plan. The port
answered `Unknown method accountMergePlan`, so on the Rust engine such a phone started with no followed channels
(their saved copies left the library), and the watch history, the music state, the followed Discover creators,
the Soulseek settings, the visited shelves, the network settings and the subscriber access keys of the account
never reached the app.

`src/account_sync.rs` ports `src/account-sync.js` and `src/account-discover.js`: the canonical form of a logical
key (`canonicalizeAccountKey`) and of the value written under it (`canonicalizeAccountWrite`), the grouped state
(`groupAccountRecords`) and the plan (`accountMergePlan`). `JS_REF` stays at `ac67c5d2a`: the port matches these
two files there, and app main `87f2b35d1` has the same `src`, `bin` and `worklet` files.

## Worker methods

| Method | Callers | Before | Now |
| --- | --- | --- | --- |
| `accountMergePlan` | Android `Worker.kt:200` (`AppModel.syncFromAccount`), iOS `Worker.swift:118` | `Unknown method accountMergePlan` | Ported; `localSnapshot`, or the older `local`, is the host's snapshot |
| `accountGet` | No app calls it (`worklet/node-methods.js:144`) | `Unknown method accountGet` | Ported; answers the record or `null` |

Every other `account*`, `vault*` and `pair*` method of `worklet/node-methods.js` already had its arm in
`lifecycle::dispatch`. The Android TV receiver (`ReceiverWorker.kt`) and the tvOS app call neither method.

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| `a.localeCompare(b)` orders the removed watch entries, Discover creators and access keys of a plan in the locale of the process. | `account_sync::locale_compare`: the root collation's order for ASCII (punctuation, digits, letters, lower case first on a tie); other characters follow in code point order. | The port carries no collation data. The order of a `remove` list changes no result: a host removes every entry in it. The `collation` section of the fixture holds every printable ASCII character. |
| `accountState()` always answers `externalConfig`, `devices` and `tombstones`. | The reply leaves each out when it is empty (`AccountState`, unchanged here). | The apps read a missing field as empty. The plan reads the full state inside the node, so it does not depend on the reply. |
| `write()` canonicalizes a value and then encrypts it. | `accountPut` now does the same (`canonicalize_account_write`); before, it wrote the value as given. | A record another device wrote in the app's form and one this port wrote now read the same in the plan. A record written by an older Rust build is canonicalized when it is read, as the app does (`groupAccountRecords`). |

## Not compared with the app

- No live interop test reads a Rust account through the JS `accountMergePlan` or the reverse: the plan is a pure
  function of the grouped state, which `fixtures/account-sync-reference.json` compares, and the account's
  replication has its own interop tests.
- The fixture's timestamps are fixed. A value with no `updatedAt` takes the clock (`Date.now()`), which the
  fixture passes in as `now`.

## Evidence

- 2026-12-24: `tests/account_merge_plan.rs` on `ad75048f6` fails with
  `Err("Unknown method accountMergePlan")`; it passes with the port.
- 2026-12-24: `PEARTUBE_APP=<app at ac67c5d2a> node fixtures/gen/check.mjs`: `account-sync-reference.json` is new
  (41 keys, 39 writes, 38 plans, 2 grouped states); the other references are unchanged.
