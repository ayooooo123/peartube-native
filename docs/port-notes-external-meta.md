# External streams, metadata caches, title art and similar titles: port notes

Scope: the app's engine changes in `90c5542d5..509b7d9d7`. `JS_REF` now names the end of that range
(`509b7d9d7baf6020c7bf9d6ec5dea17303bccd58`). The range holds 10 app pull requests and 33 engine files (`src`,
`bin` and `worklet/worker.js`, without `src/ui.js`). `PARITY.md` has a row for each of the 33 files.

Status rule for those rows:

- A row that was `match` before this range stays `match` when the range adds no known difference.
- A new row is `match` only when a fixture or an interop test compares the module with the app.
- A new row whose module has Rust tests only says `debt:`. Each row with a missing behavior also says `debt:`.

## What was ported

| App change | App files | Rust modules |
| --- | --- | --- |
| #722 external HLS playback and forwarded upstream headers | `src/external/proxy.js`, `http-proxy.js`, `http-client.js`, `indexers.js`, `unified.js`, `manager.js`, `src/discover-formats.js`, `src/hls-ts.js` | `external::proxy`, `external::http_client`, `external::indexers`, `external::unified`, `external::release_parser`, `external`, `discover_video`, `virtual_webm` |
| #724, #725 browser user agent | `BROWSER_UA` in `src/external/http-client.js`, used by `src/art.js`, `src/discover-*.js` and `src/meta-mirror.js` | `external::http_client::BROWSER_UA`, `art`, `discover`, `discover_channels`, `discover_platforms`, `meta_mirror`, `mirror` |
| #733 connection pools for debrid calls | `src/external/debrid.js`, `http-client.js` | `external::debrid` (`DEBRID_POOLS`), `external::http_client` |
| #723 P2P metadata caches | `src/node/meta.js`, `meta-cache.js`, `meta-helpers.js`, `meta-tombstones.js`, `src/meta-peer.js`, `meta-peer-wire.js`, `src/meta-http.js`, `src/index.js`, `src/peer-api.js`, `worklet/worker.js`, `src/peer-commands.js`, `src/external/catalog.js` | `node::meta`, `node::meta_helpers`, `node::meta_tombstones` (new), `meta_peer`, `meta_http`, `node::core`, `adapters`, `relay`, `peer_commands`, `external::catalog` |
| #728 title art | `src/meta-http.js`, `src/peer-commands.js` | `meta_http` (`title_art`), `http` (`/v1/poster`, `/v1/backdrop`, `/v1/logo`), `peer_commands`, `art` |
| #720, #721, #732 similar titles | `src/external/similar.js`, `similar-jobs.js`, `similar-score.js`, `similar-series.js`, `src/http.js`, `src/peer-commands.js` | `external::similar`, `similar_jobs`, `similar_score`, `similar_series`, `GET /v1/catalog/similar/<id>`, peer command `catalog.similar` |
| #734 title lookup failures, optional title, announce job read from disk | `src/external/catalog.js`, `src/http.js`, `src/acquire.js` | `external::catalog` (`title_detail`), `http` (`?optional=1`), `acquire` |

The same change also ports the announce wait of app #645 (`59521d279`). That app change is older than the
range, but the Rust acquirer did not have it:

- A failed announce waits before the next attempt: 15 s when the error says that the vault is locked, else 3 s.
  The job shows the time as `retryAt`.
- `kick()` ends the wait of every job that announces. Three callers use it, as in the app:
  `POST /v1/jobs/resume`, the peer command `jobs.resume`, and the loopback API after the owner opens a locked
  vault.
- The peer command `jobs.resume` answers `{ "resumed": n }`, which the app's clients read. Before, it answered
  `{ "ok": true, "woken": n }`.

The cache limits equal the app's:

| Cache | Worklet | Worklet, full seeding | Relay | Relay, full seeding |
| --- | --- | --- | --- | --- |
| Art bytes | 64 MB | 256 MB | 256 MB | 1 GB |
| Cards | 2000 | 10 000 | 8000 | 40 000 |
| Details | 1000 | 5000 | 4000 | 20 000 |
| Detail bytes | 32 MB | 128 MB | 128 MB | 512 MB |

## How the port is compared with the app

- `fixtures/gen/similar.mjs` runs the app's `createSimilarEngine` on scripted Cinemeta, Wikidata and TMDB
  answers and writes `fixtures/similar-reference.json` (7 cases). `tests/similar_fixtures.rs` gives the Rust
  engine the same answers and compares every page and every request (URL, timeout, headers).
- `fixtures/gen/catalog-title.mjs` runs the app's HTTP API on scripted Cinemeta replies and writes
  `fixtures/catalog-title-reference.json` (51 cases; statuses 200, 204, 400, 404 and 502).
  `tests/catalog_title_fixtures.rs` gives the Rust API the same replies and compares the status, the headers
  and the JSON body. One more Rust test covers a source that refuses the connection; that case is not in the
  reference, because its message holds a port number.
- `fixtures/art-identify-reference.json` holds the request headers of the art lookups, so it compares the user
  agent.
- `tests/js/acquire-mirror-acquire.mjs` has an `announce-retry` scenario, and
  `tests/acquire_mirror.rs::acquirer_matches_the_app` runs the same steps on the Rust acquirer. The job starts
  with a saved `retryAt` that the load must drop (#734). The channel refuses two announces, the test calls
  `kick()` twice, and the third announce passes. The test compares the calls, the job list, `jobs.json` and the
  number of saves.
- Two tests in `tests/meta_http.rs` use values that were measured on the app at `509b7d9d7`: the title art
  routes (`?hash=`, the cached picture first, the redirect in a privacy mode), and `detail` in
  `POST /v1/meta/cache` (merge, removal by count and by bytes, persistence, a signed catalog record that wins).
  They are Rust tests: nothing measures the app again when the app changes.

No fixture or interop test compares these modules with the app: `discover`, `discover_channels`,
`discover_platforms`, `discover_video`, `external` (the manager), `external::debrid`, `external::indexers`,
`external::proxy`, `external::unified`, `node::meta_tombstones`, the cache files of `node::meta_helpers`, the
frames of `meta_peer`, and the answers of `peer_commands`.

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| The debrid pool allows 6 open sockets for each host (`maxSockets: 6`, `maxFreeSockets: 4`, `timeout: 30 s`). The other guarded agents allow 10. | `GuardedHttpPool` limits idle sockets only: 4 for each host and 30 s in the debrid pools, 6 and 90 s in the other pools. It does not limit open sockets. | A limit of open sockets needs a queue of waiting requests, and the pool has none. See “Not ported”. |
| The HLS session and the similar-title engine use an HTTPS-only agent (`createGuardedHttpsAgent`). A plain `http:` request opens a new socket each time. | The pool keeps connections by scheme, host and port, so it also uses a plain `http:` connection again. | One pool type serves the two schemes. The pool checks the host before each new connection, so the SSRF guard is the same. See “Not ported”. |
| `releaseProxiedStreamSession` calls the session's `close()`. The session clears its caches and destroys its agent, so a response that still streams loses its sockets. | `HlsSessionSlot::release` drops the slot's session. A response that already streams holds the session and its pool until the response ends. No later request reaches the released session. | The session is shared by reference count, and a response in progress owns a reference. A stream that the player still reads is not cut. |
| Requests that arrive during the creation of an HLS session share one promise. When the creation fails, each of them answers the failure. | The requests wait on the slot's lock. After a failed creation, the next request creates the session again. | The slot stores the session, not the creation in progress. One more attempt costs one playlist request and can pass. |
| The art cache is `<storage>/art-cache/<hash>.art`. | The art cache is `<storage>/meta-art-cache/<hash>.bin` with an `index.json`. | The Rust cache has had this layout since its first port (app `ed2bbf58c`). Peers fill a cache again, so the two engines do not need the same files. The card cache, the detail cache and `meta-tombstones.json` have the app's names. |
| The peer mesh keeps no record of a miss. | The mesh remembers for 60 s that no peer had a record, and answers the next read without a peer query. | Kept from an earlier Rust change (#66) that stopped repeated queries for the same absent record. |
| `GET /v1/meta/sources` answers `sources`, `p2pOnlyMetadata`, `seedFullMetadata` and `peerMesh`. | The answer also holds `privateRouting` and `failClosed`. | The answer holds each field of the app's answer; the two more fields are older than this range. |
| `POST /v1/meta/cache` with no id answers `400 Valid canonical metadata id is required`. Bad base64 art answers `400 Invalid posterBase64` (or `backdropBase64`). | With no id, the answer is `400 id is required`, before the art is decoded. Bad base64 art answers `400 posterBase64 must be a base64 string` or `400 Invalid base64 in posterBase64`. | The status is equal; only the text differs. The texts are from the first Rust port of this route (#75). |
| `POST /v1/meta/cache` converts a `detail` value of the wrong JSON type. A value that the record cannot hold answers `400` with the encoder's text, for example `season out of range (0..65535)`. | A text field of the wrong type counts as empty, and a list entry that is not text is dropped. `items` or `externalIds` with entries of the wrong type answer `400 Invalid metadata detail`. | The Rust input is typed. See “Not ported”. |
| The peer command `jobs.retry` answers `null` for a job that no provider knows. | It answers the error `Job not found`. | Older than this range; found when the command table was compared. |
| With no open node, `meta.sources.list`, `meta.search`, `meta.card`, `meta.detail` and `meta.list` answer the error `Metadata unavailable on this peer`. | `meta.sources.list` answers an empty list, `meta.search` answers no hits, and the other three answer `null`. | The commands run the code of the HTTP routes (`handle_meta_api_route`), which treats an absent node as a miss. The app's commands check the node first (`requireFeature`). |
| With clearnet metadata blocked, `browse()` answers an unexpired cached Cinemeta page first. Else it answers no items, source `p2p-only`. | `browse` never reads the Cinemeta cache while clearnet is blocked. A query (`q`) gets the hits of the requested type from the peers' search snapshots (`meta.search`), with source `p2p`, paged by `skip`, 60 for each page (up to 200 hits). A list or genre with no query, or a query with no hits, gets the app's empty `p2p-only` answer. | A switch to P2P-only mode showed old clearnet results, and a peer that held matching titles answered nothing. The response fields and the peer protocol are not changed. |
| The similar-title engine uses TMDB hits in the order in which the replies arrive. | It uses them in the order of the requests. | The request order gives the same result on each run. |
| A title lookup that fails quotes JSON from the source with `JSON.stringify`. | The text comes from `serde_json`. | The two differ for whole-number floats, for exponent forms and for the order of integer-like keys. The 51 fixture cases pass. |

## Edge cases recorded during the port

The port recorded these while the code was written. No test compares them with the app.

- Metadata caches: `POST /v1/meta/cache` ignores a year or a rating that is out of range. A source that fails
  to decode a record does not stop the search in the next source.
- Catalog write to the caches: browse cards are written on a blocking worker thread. A title whose episode
  numbers do not fit 16 bits is not written.
- Similar titles: the 2-hop check “already in the pool” uses the cleaned id. The TMDB `/find` request uses the
  IMDb id of the request. `Retry-After` as a date accepts only the IMF-fixdate form. The current year comes from
  the UTC clock. A TMDB `results` value that is not an array counts as empty.
- Title lookup: a reply counts as found only when its name is a text that is not empty.

## Not ported

- `repairUnannounced()` (`src/acquire.js`). At startup and on each `kick()`, the app looks at each finished job
  whose announce is not verified. It searches the channel for the entry, and announces the job again when the
  entry is absent. The function uses `node.adoptOwned`; the Rust node has it (`adopt_owned` in `node/blobs`, for
  the library migration), but the acquirer does not call it. Effect: a finished
  download whose announce did not reach the channel is not announced again. A job that is still in the state
  `announcing` tries its announce again, as in the app.
- The limit of open sockets for each host (`maxSockets`): 6 for a debrid host, 10 for the other guarded agents.
  Effect: many requests at the same time can open more connections to one host than the app opens.
- The HTTPS-only agent. Effect: a plain `http:` upstream keeps its connection between requests.
- The type conversion of `detail` values in `POST /v1/meta/cache`. Effect: a client that sends a wrong type gets
  `400 Invalid metadata detail`, or loses that entry, where the app stores a converted value.

## Evidence

- 2026-12-05: `PEARTUBE_APP=<app at 509b7d9d7> node fixtures/gen/check.mjs` reports all 15 references equal.
- 2026-12-05: CI run 47597287567 (commit `b833028a5`, before the port of the announce wait) passed on Linux
  (671 tests) and macOS (666 tests): fixture check, format, clippy and the tests with the ignored interop tests.
- 2026-12-05: two probe scripts started an app node and its API at `509b7d9d7` on a local testnet and measured
  the values for the two `tests/meta_http.rs` tests. The app at that commit also answers
  `404 {"error":"not found"}` for `GET /v1/meta/card/not-valid-id` (measured).
- The pull request that carries this note (#86) names the CI run of its last commit.
- Not run: the 3 s and 15 s timers with a real clock, and the vault unlock event with a real vault. The
  `announce-retry` scenario uses `kick()` to end the waits.
