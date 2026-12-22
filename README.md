# peartube-native

The Rust backend of [PearTube](https://github.com/ayooooo123/peartube), a peer-to-peer video app: it replaces
the app's JavaScript (Bare) worker and also builds the headless relay, `peartube-relay`. It is for people who
run a relay, for hosts that embed the backend (Mac, Android, iOS), and for developers who port app changes to Rust.

It ports the worker, node, discovery, media and protocol logic onto the sibling Rust Hypercore stack. The
JavaScript app is the reference. Fixtures and mixed-node tests cover parity with one app commit, the hash in
[`JS_REF`](JS_REF). This is not a claim that every runtime behavior is identical: see
[known gaps](docs/known-gaps.md).

## Quickstart

### Run a relay

```sh
podman run -d --name relay --network host ghcr.io/ayooooo123/peartube-relay-rs:latest
curl -fsS http://127.0.0.1:8174/v1/status
podman stop -t 30 relay
```

The relay page is at `http://127.0.0.1:8174/`. The relay listens on all IPv4 interfaces unless
`PEARTUBE_API_HOST` names one. It keeps its store in `/data`, so mount a volume there to keep the store when you
replace the container. [docs/relay.md](docs/relay.md#image) has the image tags, how to pin one, the settings and the plugins.

### Build and test from source

You need Rust 1.90 or newer, Node.js 22 and npm. RocksDB also needs a C++ compiler and libclang. The sibling
Rust crates are path dependencies, so they must be next to this repository, at the commits in
[`STACK.lock`](STACK.lock). The app must be there too, at the commit in `JS_REF`.

```sh
mkdir peartube-stack && cd peartube-stack
git clone https://github.com/ayooooo123/peartube-native.git
while read -r repo sha; do
  git clone "https://github.com/ayooooo123/$repo.git"
  git -C "$repo" checkout "$sha"
done < peartube-native/STACK.lock
git clone https://github.com/ayooooo123/peartube.git
git -C peartube checkout "$(cat peartube-native/JS_REF)"

(cd peartube && npm ci)
(cd peartube-native/tests/js && npm ci)
cd peartube-native
node fixtures/gen/check.mjs
cargo test --workspace -- --include-ignored --test-threads=1
```

The LAN tests need a network interface with working multicast. CI skips them:
[docs/testing.md](docs/testing.md) has the exact CI commands.

## Architecture

```text
 Mac app            Android, iOS           relay users
    |                    |                      |
 AppHost /          ffi/ (C ABI)         peartube-relay
 NativeApp               |              (HTTP API, web page)
    |            backend, lifecycle             |
    +-------- app -------+                    relay
               |                                |
               +------------- node -------------+
                               |
     sibling Rust crates: Hypercore, Corestore, Hyperbee,
          Autobee, Protomux, peeroxide (HyperDHT)
```

- In-process Rust hosts call the typed `app::App` service. Other hosts send JSON lines or binary frames
  through the C ABI in [`ffi/`](ffi/README.md).
- `node` stores, replicates and streams channels and videos.
- `relay` is the port of the app's `bin/relay.js`: the same environment, settings files and HTTP API.

| Path | What it holds |
| --- | --- |
| `src/` | the backend library and the `peartube-relay` binary (`src/bin/`) |
| `ffi/` | the C ABI crate, its header and the release build |
| `crates/` | two BitTorrent crates, `peartube-bt` and `peartube-torrent`; they are not workspace members |
| `spec/` | the wire and IPC schemas that `build.rs` compiles |
| `fixtures/` | reference outputs of the app, and the generators that make them |
| `tests/` | fixture tests and mixed JS/Rust tests |
| `examples/` | benchmark programs, and an adapter that serves the benchmark's P2P test fixture to an external verifier |
| `ast-grep/`, `scripts/ci/` | code rules and the scripts that check them |

[docs/architecture.md](docs/architecture.md) maps the main Rust modules to their JavaScript sources and explains the
network, cache and memory behavior.

## Documentation

How-to:

- [Relay](docs/relay.md): run the relay or its image, settings, plugins, private guard
- [Tests](docs/testing.md): set up, run and understand the tests
- [Benchmarks](docs/benchmarks.md): compare JS and Rust throughput, and past results
- [FFI](ffi/README.md): build, release and call the C ABI from Kotlin and Swift

Reference:

- [Parity table](PARITY.md): the app's modules, their Rust modules and status; how to bump `JS_REF`
- [Known gaps](docs/known-gaps.md): where Rust differs from the app
- [Node contract](docs/node-api.md): the node API, JSON shapes and adapters
- [Code rules](docs/code-rules.md): the one way to do recurring work, and what CI checks

Explanation:

- [Architecture](docs/architecture.md)
- Port notes: [cast](docs/port-notes-cast.md), [LAN](docs/port-notes-lan.md),
  [external streams and metadata](docs/port-notes-external-meta.md),
  [identify and artwork](docs/port-notes-identify-art.md),
  [Discover storyboard](docs/port-notes-discover-storyboard.md),
  [Discover late-range probe](docs/port-notes-discover-late-probe.md),
  [IntroDB segments](docs/port-notes-introdb-segments.md),
  [catch-up to app `01269456c`](docs/port-notes-01269456c.md)

## Known gaps and differences

The list is in [docs/known-gaps.md](docs/known-gaps.md).

## Contributing

- Read [docs/code-rules.md](docs/code-rules.md) before you change code. Coding agents start at
  [AGENTS.md](AGENTS.md).
- When a change ports app behavior, update its row in [PARITY.md](PARITY.md) in the same pull request.
- The pull request template asks for the lead model, or `human`. Give each commit a `Model:` trailer.

## License

MIT ([LICENSE-MIT](LICENSE-MIT)) OR Apache-2.0 ([LICENSE-APACHE](LICENSE-APACHE)).
