# Tests

## Set up and run

Rust 1.90 or newer, Node.js and npm are required. Clone the sibling crates
alongside this repository, at the commits in [`STACK.lock`](../STACK.lock); the
[README](../README.md#build-and-test-from-source) has the commands. The app is the reference for
every JS-backed test: check out the PearTube app at the commit in [`JS_REF`](../JS_REF)
and install its dependencies (`npm ci` in that checkout). `PEARTUBE_APP` names
that checkout; without it the tests use the sibling `../peartube`. Fixture
generators read the app's own modules, so `fixtures/gen` has no copies and no
dependencies of its own; the interop harnesses need `tests/js` dependencies:

```sh
(cd tests/js && npm ci)
export PEARTUBE_APP=$PWD/../peartube   # the checkout at JS_REF
(cd fixtures/gen && node check.mjs)    # committed references vs that checkout
cargo test --workspace -- --include-ignored --test-threads=1
```

`node fixtures/gen/check.mjs` exits 1 when a committed `fixtures/*-reference.json`
is not what the app at `JS_REF` produces. It reports every reference that differs;
a reference is regenerated only together with the Rust port that catches up (see
[PARITY.md](../PARITY.md), "How to bump JS_REF"). Tests may report a skip when a
prerequisite is absent. LAN tests require working multicast and a usable
interface. The mixed network slices are run individually with
`-- --include-ignored --test-threads=1`; slice A documents a `PEARTUBE_ACQUIRE`
copy needed for the app's announcing-job restart bug. See
[the node contract](node-api.md) and the test sources for the harnesses.

## What CI runs

`.github/workflows/ci.yml` runs these commands on Linux and macOS, after `npm ci` in the app and in `tests/js`.
The `--skip` list names the LAN tests: CI runners have no LAN multicast.

```sh
node fixtures/gen/check.mjs
sh ffi/tests/no-build-paths.sh
cargo metadata --locked --format-version 1 > /dev/null
cargo fmt --check -p peartube-native -p peartube-native-ffi
cargo fmt --manifest-path crates/peartube-bt/Cargo.toml --check
cargo fmt --manifest-path crates/peartube-torrent/Cargo.toml --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --manifest-path crates/peartube-bt/Cargo.toml --all-targets -- -D warnings
cargo clippy --manifest-path crates/peartube-torrent/Cargo.toml --all-targets --all-features -- -D warnings
cargo test --workspace --no-fail-fast -- --include-ignored --test-threads=1 --skip mdns_interop_with_bonjour_service --skip over_the_lan --skip over_lan --skip lan_token_gating_and_dial_order --skip lan_reconnect_after_close --skip late_browsers_receive_every_advertisement_shard --skip a_direct_dial_carries_the_channel
cargo test --manifest-path crates/peartube-bt/Cargo.toml
cargo test --manifest-path crates/peartube-torrent/Cargo.toml --all-features
```

CI also compares some Clippy findings with a baseline. [Code rules](code-rules.md) describes the ast-grep and
test-weakening checks.

## What each test proves

The fixture tests replay outputs generated from app code; interop tests run the
real JS and Rust sides together. Both are tied to one app commit, the hash in
[`JS_REF`](../JS_REF): `fixtures/gen/*.mjs` import the app's own modules from that
checkout (no local copies) and write the committed references, and CI regenerates
them with `node fixtures/gen/check.mjs`, which fails when a committed reference is
not what `JS_REF` produces. `PARITY.md` maps the app's modules to their Rust
counterparts, with the status and the app commit last absorbed. Tests using fakes are
identified below rather than presented as live network parity.

- `tests/js_fixtures.rs`: protocol and mnemonic reference vectors, including JS opening Rust-wrapped keys.
- `tests/identity_fixtures.rs`, `tests/settings_fixtures.rs`: JS identity and settings results, file bytes and modes; JS reads Rust-written files.
- `tests/resolution_fixtures.rs`: JS media resolution fixture results, FLAC and MPEG audio included.
- `tests/tags_fixtures.rs`: JS tag-reader results for FLAC, Ogg and ID3 files, each also cut short at every length, and album keys. `tests/soulseek_fixtures.rs`: JS Soulseek placement, ranking and browse results.
- `tests/art_identify.rs`: JS artwork and identification results against scripted HTTP and fake `ubit`. An audio save through the embedded SDK must leave the relay's settings folder as it was.
- `tests/http.rs`: responses from the app and Rust API, including owner-only pictures, search errors and exact event frames. A client must receive the fast source's event before it releases the slow source.
- `tests/acquire_mirror.rs`: calls and results from both acquirers and mirror hosts. The library sessions compare album imports on real files, pinned names and artists, saved file hashes by relative path, cancellation during an import and each source's results before and after its deadline.
- `tests/soulseek_provider.rs`: the app's own `createSoulseekPlugin` beside the Rust provider on one scripted Soulseek client and clock, with real files: every call, job view and folder listing compared as JSON text.
- `tests/youtube_provider.rs`: the app and Rust search, save, cancel and fetch pictures against the same scripted extractor and clock. The test compares jobs, skipped tracks and files on disk without depending on live YouTube availability.
- `tests/apply.rs`: JS apply operations, host calls and view bytes on a real Hyperbee.
- `tests/blobs.rs`: JS blob operations, core keys, announce fields, encrypted and plain block bytes, cache decisions, and ingested SHA-256 checkpoint/resume in both directions with `sodium-native` (`tests/js/sha256-state.mjs`).
- `tests/cast.rs`: JS cast fixtures, the `peartube-cast/v2` Hyperschema channel over in-memory Protomux connections (pairing rules, state pushes, session control, old peers refused), and live JS↔Rust interop on a local testnet in both directions. `tests/cast_default.rs` casts between two default backends over the LAN, from pairing through exact bytes on the receiver's player port.
- `tests/hiverelay.rs`: JS relay wire vectors, secret-stream interop, and the app's own `createHiverelaySeeder` beside this crate's seeder against one HiveRelay stand-in: identical `/seed-core` bodies and identical `hiverelay-seed` request bytes.
- `tests/traffic.rs`: JS traffic-gate decisions, npm Protomux busy-channel interop, and a real hypercore transfer through a paused connection: no block arrives until it is resumed, and a held bulk connection serves nothing under its cap. `tests/blobs.rs` proves a claim counts only from a peer whose real download event named it.
- `tests/replicate.rs`: `p2p-replicate` pulls a followed channel's title on a local testnet and skips it under an unmet disk reserve. `tests/relay.rs`: the relay founds its channel and keeps it across restarts; `PEARTUBE_PRIVATE_RELAY` starts a guard with no storage folder and refuses channel flags.
- `tests/private_overlay.rs`: JS overlay vectors (v2 guard topics; route card, mutable signable and seal bytes unchanged) and the `peartube/private-guard/v2` guard on a fake DHT: typed requests and limits, the two role-separation cases, hostile frames against the serving guard, channel-scoped state, wire-order dispatch, and guards that refuse the channel or the endpoint leaving the client `UNAVAILABLE` with no dial around them. The live JS interop runs one JS and one Rust guard, so each endpoint goes through the other engine's guard, and runs the app's own `attemptDirectHopBypass` against the Rust guard. `tests/network_private.rs` checks private routing fails closed and public routing joins topics; it is not a JS comparison.
- `tests/lan_mdns.rs`: JS TXT records and parsing plus live Bonjour interop. `tests/lan_interop.rs`: JS/Rust and Rust/Rust isolated LAN discovery, streaming and connection rules.
- `tests/node_api_shapes.rs`: node JSON shape round trips. `tests/node_mixed.rs`: real JS/Rust publication, following, streaming and restart on a local HyperDHT testnet.
  Its opt-in `catalog_search_and_update_latency` case measures metadata-only local
  append/apply/list latency for 552 entries; this is not a replication latency test.
- `tests/network_mixed_a.rs`, `network_mixed_b.rs`, `network_mixed_c.rs`: mixed JS/Rust slices of the app's `network.test.js`. A covers acquisition, interrupted transfers, restart and HTTP resume; B covers ACL, malformed announces and convergence; C covers private-routing fail-closed, cache clearing and eviction. Roles are swapped where applicable.
- `tests/ipc.rs`: framing and a scripted `worker.js` scenario compared line for line, including JSON bytes, with identical fakes and clock. `tests/backend_default.rs` checks the real default backend's loopback API, LAN and shutdown rather than comparing JS.

## Cache ceiling test

`tests/blobs.rs::http_stream_survives_cache_ceiling` uses a real loopback JS
Corestore seeder, incompressible blocks, HTTP Range playback and disk reclamation;
only channel/swarm bookkeeping is scripted. It runs on two runtime workers, the
engine's minimum, paces the reader below 8 MiB/s, starts with an older cached
film, and reports the maximum chunk/read gap:

```sh
PEARTUBE_APP=/path/to/peartube CACHE_FREEZE_BUDGET=2147483648 \
  CACHE_FREEZE_MOVIE_BYTES=3221225472 RUSTC_WRAPPER= CARGO_BUILD_JOBS=4 \
  CARGO_TARGET_DIR=target/CacheFreeze nice -n 15 cargo test --release --test blobs \
  http_stream_survives_cache_ceiling -- --ignored --nocapture
```
Use `CACHE_FREEZE_BLOCK_BYTES=65536` with a 1 GiB ceiling to exercise more than
32768 cached tree nodes without needing a ten-gigabyte fixture.
