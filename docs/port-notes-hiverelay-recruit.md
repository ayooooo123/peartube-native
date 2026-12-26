# HiveRelay recruitment: port notes for app `0419131e7`

App `0419131e7` (in app PR #1034) changes `src/hiverelay.js`; `JS_REF` moves to `58c7d69b3`, which carries it.
`PARITY.md` records the change in the `src/hiverelay.js` row and the remaining gap in the `src/peer-api.js` row;
this note is the matching `docs/port-notes-*.md` for that `debt:` (step 4 of “How to bump JS_REF”).

## `wireAtStart` (matched)

`0419131e7` adds `wireAtStart` (default `true`) to the HiveRelay seeder: at construction it opens the
`hiverelay-seed` Protomux channel on every connection, and only the app's peer API passes `false`. A relay
marks every peer it shares that channel with as bulk, so before the change every viewer app was paced under
the HiveRelay upload cap, paused when the cap was hit, without read-ahead, and not counted as a viewer.

The port matches with no flag. It builds a seeder only on the relay (`relay.rs`), which always wires at
construction, and its app runs no seeder at all, so it never opened the channel on a connection. No Rust code
changes for this.

## The gap: recruiting settings

`debt:` the port's app ignores `hiverelays` and `hiverelayDiscover`; the app recruits HiveRelays when they are
set. The port's relay reads both settings (`relay.rs`, `hiverelayOpt()`: `relays`, `api_key`, `discover`,
`replicas`, `include_cached`) and recruits existing HiveRelays for the relay's own cores, but the port's app
reads neither setting and builds no seeder, so a viewer app set with HiveRelays recruits none.

## Not ported

- The app's recruitment of HiveRelays from the `hiverelays` and `hiverelayDiscover` settings in the app's own
  node: the port's app ignores both.

## Evidence

- `fixtures/settings-reference.json` holds the `hiverelays`, `hiverelayApiKey`, `hiverelayDiscover`,
  `hiverelayReplicas` and `hiverelayUploadMbps` keys; `fixtures/gen/hiverelay.mjs` regenerates
  `hiverelay-reference.json` from the app's own `src/hiverelay.js`.
- `tests/hiverelay.rs` runs the app's own `createHiverelaySeeder` beside this crate's seeder against one
  HiveRelay stand-in (identical `/seed-core` bodies and identical `hiverelay-seed` request bytes).
