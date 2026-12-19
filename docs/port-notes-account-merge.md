# Account merge plan: port notes for `accountMergePlan` and `src/account-library.js`

App PR #932 moves Liked Songs and followed artists out of the device-local library into the account: one
`like:<song id>` or `artist:<artist id>` record per item, so two devices that add or remove different items at
once both keep their change. A device syncs a collection by writing each add or remove to the account, then
asking for the merge plan of its own store against the account's state and applying it.

| JS | Rust | Notes |
| --- | --- | --- |
| `groupAccountRecords` (`likedSongs`, `followedArtists`) | `node::account::group_account_records` | always present, empty when the account holds none |
| `accountMergePlan` | `account_merge::account_merge_plan` | every namespace: sources, metadata sources, watch history, music state, discover creators, access keys, Soulseek, visited shelves, network prefs, external config, album art, Liked Songs, followed artists |
| `planLibrarySet` | `account_merge::plan_library_set` | `put` what the device lacks or holds older; `remove` a local-only item an account tombstone at or after its time removed; `upload` the rest |
| `node.accountMergePlan` | `Node::account_merge_plan` | the account's state against the given snapshot |
| `http.js` `POST /v1/account/merge-plan` | `http::Api` | owner route, body `{localSnapshot}` |
| `node-methods.js` `accountMergePlan` | `lifecycle` `accountMergePlan` | `localSnapshot`, or `local` from older hosts |

The logical key limit is 12,288 UTF-16 units for `like:` and `artist:` only, including the prefix.
This fits a song signature even when Unicode normalization expands both artist and title. The limit
applies to trimmed input and canonical library keys. Other keys retain the 512-unit limit. The
opaque account slot remains 64 hex characters.

A browser can bind a library request to the account that opened the page. On `POST /v1/account/merge-plan`
and `PUT` or `DELETE /v1/account/item`, a supplied `libraryChannel` query value must be nonempty and match
the request node's current channel exactly. Otherwise the server returns 409 `Library channel changed`
before reading or writing account records. Older clients may omit the parameter.

Proof: `fixtures/gen/account-merge.mjs` runs the app's `groupAccountRecords` and `accountMergePlan` over the
cases in `fixtures/account-merge-reference.json`, and `tests/account_merge_fixtures.rs` replays them, comparing
serialized output so field order counts. `tests/library_account_sync.rs` runs the app's
`test/library-account-sync.test.js` table on two Rust devices of one account over a local HyperDHT testnet,
through the owner HTTP routes.

## Deliberate differences

| Where | App | Port | Why |
| --- | --- | --- | --- |
| Order of the `sources`, `watchHistory` and `accessKeys` lists | `localeCompare` | UTF-16 code-unit order | `localeCompare` depends on the runtime's ICU data, so two app builds can already disagree. The order carries no meaning: a device applies the lists as sets. Source keys and `<channel>:<epoch>` ids are lowercase hex and digits, which order the same both ways; a watch entry key can hold mixed case or punctuation, where the two orders can differ. The fixtures use only keys that order the same both ways. Liked Songs and followed artists already sort by code unit in the app (`byText`). |
