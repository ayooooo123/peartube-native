# Benchmarks

Compare the throughput and CPU use of the JS and Rust backends. The results at the end are measurements of
their date, not of the current code.

## Run the comparison

`examples/download_ab.rs` and `tests/js/download-ab.mjs` consume the same explicit
UDX peers and blob range with a fresh private `/tmp` store. They assert HTTP 206,
byte count and the configured SHA-256, and report decimal MB/s and downloader
CPU-seconds/GiB, including the HTTP sink and validation hash but excluding setup,
shutdown and seeder CPU. `worklet` defaults to `true`, as in the actual desktop
app. Discovery is disabled so ambient LAN peers cannot change the comparison.
The optional `trace: true` JSON field samples status every 500 ms; leave it off
for timing.

Use a private copy of the JS app's `src` and `package.json`, with its installed
dependencies available read-only. In one terminal, keep a loopback JS seeder open:

```sh
PEARTUBE_APP=/tmp/peartube-reference nice -n 10 node tests/js/download-ab.mjs \
  seed 1073741824 /tmp/download-ab.json
```

In another, run the consumers back to back (never during compilation):

```sh
RUSTC_WRAPPER= CARGO_BUILD_JOBS=4 CARGO_TARGET_DIR=target/ThroughputAB \
  nice -n 10 cargo build --release --example download_ab
PEARTUBE_APP=/tmp/peartube-reference nice -n 10 node tests/js/download-ab.mjs \
  consume /tmp/download-ab.json
nice -n 10 target/ThroughputAB/release/examples/download_ab /tmp/download-ab.json
```

`--release` is the relay's build. The apps ship the `engine` profile (`Cargo.toml`): to
time that build, pass `--profile engine` and run `target/ThroughputAB/engine/examples/download_ab`.

For a real relay, provide its LAN `{host,port,publicKey}` in `peers`, the consumer's
interface address in `host`, an announce in `entry`, and byte `start`/`bytes`.
Confirm that the seeder actually holds that range before timing: an HTTP proxy
can fetch absent blocks, but a sparse P2P peer cannot serve blocks it lacks.
Capture `netstat -s -p udp` before/after each run; its full-socket-buffer delta
is machine-wide, not a per-process loss counter.

For the seeder side, `examples/seed_ab.rs <file> [workers]` and
`tests/js/seed-ab.js <file>` (run with `bare` from a JS app copy's `bin/`)
publish a file through their node's own `put`, as a relay's acquirer does, print
one JSON line with the loopback LAN peer and announce, and serve until stdin
closes. `workers` 0 selects Tokio's current-thread scheduler; the default is 4.
Build that line into a `download_ab` config (`host` `127.0.0.1`, `peers`
`[peer]`, `entry`, `start` 0, `bytes` the size, `sha256`) and run one or more
consumers against it; measure seeder CPU from outside (`ps`, `/proc/<pid>/stat`).

Linux x86-64 builds use `.cargo/config.toml` to enable SSE4.2 and CLMUL, so
RocksDB checks blob CRC32C in hardware; its portable build spent about 9 % of
a seeder's CPU in software CRC32C.

### 2026-11-10 seeder measurements

Linux: mini PC (i7-10710U), loopback, stores on tmpfs, seeder pinned to three cores
and N `download_ab` consumers (this build) on the other three; 1 GiB random file;
two interleaved rounds. JS is the relay image's `relay.js` stack under Bare.
Aggregate MB/s is all bytes over first-ready to last-result; CPU is the seeder's.

| Peers | JS MB/s | Rust MB/s | JS CPU-s/GiB | Rust CPU-s/GiB | JS / Rust peak RSS MB |
|---:|---:|---:|---:|---:|---|
| 1 | 80–82 | 115 | 12.6–13.2 | 4.7–4.9 | 313–350 / 148–153 |
| 2 | 99–102 | 172–181 | 12.2–12.6 | 6.2–6.3 | 342–343 / 179 |
| 4 | 109–110 | 183–184 | 12.0–12.2 | 7.2–7.4 | 376–383 / 174–194 |
| 6 | 109–114 | 176–179 | 11.8–12.5 | 7.9–8.1 | 374–407 / 203–207 |

Before this round, on the same setup with the old consumers, Rust seeded 63–66 MB/s
at 18–19 CPU-s/GiB to one peer and 103–108 MB/s at 29–31 to six. From four peers
up the consumers use about all six of their hardware threads while the Rust
seeder uses under one core, so 180 MB/s is this setup's ceiling, not the seeder's.

macOS loopback: one 1 GiB pull from the Rust seeder 56.6 MB/s at 20.2 CPU-s/GiB
(was 33.1 at 31.0); four peers 67.3 MB/s at 21.3 (38.8 at 74.5 with only the
bookkeeping fix: worker threads contended for the socket in `sendto`). The JS
seeder to the same consumers: 53.3 at 18.8 and 55.9 at 19.6.

### 2026-11-08 desktop-mode measurements

One back-to-back 1 GiB read per backend/path, fresh consumer stores, four Rust
workers, identical SHA-256 and one explicitly pinned JS seeder throughout.
LAN reads use a large film file at byte offset 8 GiB. Decimal MB/s:

| Seeder | JS | Rust before | Rust with UDX windows | CPU-s/GiB: JS / before / after |
|---|---:|---:|---:|---|
| Loopback | 37.35 | 37.24 | 38.36 | 30.28 / 45.89 / 44.61 |
| Mini PC, same subnet | 15.17 | 15.27 | 14.02 | 25.06 / 26.16 / 26.64 |
| NAS, routed LAN | 7.50 | 7.98 | 13.18 | 29.90 / 30.41 / 27.22 |

Rust incorrectly used JS's non-UDX three-times-minimum request window on UDX.
The mux now supplies live RTT, enabling JS's 50 ms/peer-count scaling. A separate
cold 64 MiB mini PC trace showed peak in-flight requests **16 / 48 / 16** and
**13.97 / 10.30 / 16.44 MB/s** for JS/before/after. The full-range NAS result
improved 65%, but the full-range mini PC after-run was 7.6% below JS: this is **not**
a universal throughput-win certification, and LAN variation remains material.
Loopback CPU remains higher than JS; sampled running stacks are dominated by
UDP ACK sends/receives. Socket-buffer enlargement and read coalescing were
tested and rejected for lack of repeatable wins. No ACK, pacing or wire changes.
