# Architecture

This page explains how the parts of the backend fit together and why they behave as they do.
[The node contract](node-api.md) has the exact API.

## Hosts

In-process Rust hosts call the typed async `app::App` service through `AppHost` /
`NativeApp` and subscribe to typed events. `lifecycle` adapts JSON lines to the
same service; `backend::Backend` owns its runtime thread and line callback.
[`ffi/`](../ffi/README.md) exposes that JSON-line backend through a C ABI for JNI
and Swift hosts, including suspend, resume and shutdown. See its header and
README for ownership and threading requirements.

The headless relay has [its own page](relay.md).

## Module map

Paths on the right are in the PearTube app unless otherwise stated.

| Rust | JavaScript reference / role |
| --- | --- |
| `app`, `lifecycle`, `backend`, `ipc` | `worklet/worker.js`: typed worker methods and events, JSON framing, serialized lifecycle and backend thread |
| `http` | `src/http.js`: loopback API, media and event endpoints |
| `acquire`, `mirror`, `mirror::watch` | `src/acquire.js`, `src/mirror.js`: acquisition jobs, mirror plugins, and the import folder (`watch-dir`: one announce for each media file, one album for each folder of music files) |
| `providers::soulseek` | `src/providers/soulseek.js`: the Soulseek provider (search ranking, browse, album and lone-track placement, mirror jobs). `providers::soulseek::client` is the `peartube-soulseek` client it drives |
| `providers::youtube`, `providers::staging`, `mirror::sources` | `src/providers/youtube.js`, `src/providers/staging.js`, `src/mirror.js`: audio saves, shared album names and pins, and search across providers |
| `tags` | `src/tags.js`: music tags (FLAC and Ogg comments, ID3v2.3/2.4) and the album key two rips of one album share |
| `cast` | `src/cast.js`, `src/cast-control.js`: controller, receiver, the cast channel on the peer connection, pairing and media serving |
| `lan` | `src/lan.js`: mDNS and isolated LAN DHT; worker host Bonjour events and interface selection |
| `hiverelay`, `hiverelay::seeder`, `traffic`, `private_overlay` | `src/hiverelay.js`, `src/traffic.js`, `src/private-overlay.js`: relay protocol and the `hiverelay-seed` seeder, traffic gate and private routing (the standalone guard is `bin/private-relay.js`) |
| `node/storage`, `network`, `channel`, `apply`, `sources`, `catalog`, `blobs` | Corresponding `src/node/*.js`: storage, replication, channel operations, source and catalog management, blob storage and streaming. `node/hash_state` is the libsodium-layout SHA-256 state `blobs` checkpoints a resumed ingest with |
| `node/core`, `node/factory` | `src/index.js`: compose and open the native node; default worker factory |
| `protocol`, `mnemonic`, `identity` | `src/protocol.js`, `src/mnemonic.js`, `src/node/identity.js`: wire formats, recovery and keys, identity storage |
| `settings`, `resolution` | App settings and media resolution selection |
| `art`, `identify` | `src/art.js`, `src/identify.js`: artwork lookup, media identification and baked-in `ubit` SDK (`UBIT_BIN` overrides the binary) |

The node contract, JSON shapes and adapter details are in [the node contract](node-api.md).

## Network behavior

Custom bootstrap names are resolved with peeroxide's IPv4-preferring DNS resolver before
selecting the DHT bind address. A loopback name therefore binds like its numeric address;
otherwise the Noise handshake advertises non-loopback interfaces and misses a local testnet.
The public DHT starts firewalled and probes reachability like JS. Isolated LAN
DHTs assume an open socket, and so does the private overlay on a loopback testnet. Neither worklet mode nor LAN discovery disables
public topic joins.
Watch links carry their channel, and opening one joins that channel's swarm
(`source-swarm:<channel>`, at most four held at a time) without following or
hydrating it: the peers that cached the film are there, since only its publisher
and relays announce the video itself. A private-routed node instead follows the
channel, because private discovery reaches only the channels it follows.
A node announces a video's DHT topic (its Hypercore discovery key) only when it
published that video, plus, as a relay (`announceCache`, which `peartube-relay`
sets), complete cached copies under the same 48-topic cap and 20-second rotation.
When a LAN peer looks up such a video outside the cap, the node announces it in one of
eight extra slots.
A complete legacy slot is announced once at boot, never rotated back in: the
rotation walks the per-video cores this node published.
The title being read is looked up as a client (at most four at once) and not
announced (except by a relay that holds a complete copy), so watching a film does not tell the DHT this address holds it.
`peersBusy` in the traffic gate counts a `peartube/bulk-busy` claim only from a
peer that served this node blocks (`isSourcePeer`, fed by each download event's
`from`); a peer's record is dropped with its last connection. The gate's
`pause`/`resume` stop and restart the mux reading that connection's inbound
stream, so a held bulk HiveRelay connection is capped on the wire and still
times out, resumes and closes normally.
Loopback `/v1/status` includes `connectedPeers`:
16-hex public-key prefixes, the discovery route (`public`, `lan`, `private`),
and the live transport address (null if unavailable). A public-DHT connection
can use a private address; its discovery route remains public. Cast counts
each connection once, and per-route rates retain independent sampling state.

The relay samples its public swarm once for each heartbeat (every 60 s) and prints the
result as `dht` in the heartbeat line; `/v1/status` shows the last sample. A relay once
kept announcing for 6.8 days with no public peer, and neither place showed it.

- `reachable`, `firewall`: whether other DHT nodes reach this node's socket, and the NAT
  class (`open`, `consistent`, `random`, `unknown`). `routingTableSize`: DHT nodes known.
  The three are `null` when the DHT does not answer within 2 s.
- `relayNodes`: DHT nodes that forward handshakes to this relay; with 0 no peer can dial
  it. `bootstrapNodes`: nodes the DHT was started from.
- `announcedTopics`, `topicsNeverAnnounced`, `lastAnnounceAt`, `stalestAnnounceAt`,
  `lastAnnounceFailedAt`: the topics joined as a server and their announce times (ms).
  The heartbeat line also has `topics`, the 16 that announced longest ago; `/v1/status`
  names none, because it answers anyone who reaches the API.
- `connections`: `dialed`, `connected` (dials that completed) and `inbound`, each counted
  since the sample before. `publicPeers`: public connections open now.
- `publicDeafSince`: set after 3 samples in a row with at least one announced topic and
  no public peer, to the time of the first of them; `null` again at the first sample
  with a public peer. A relay nobody follows yet also shows it. Nothing acts on it.

## Catalog snapshots and caches

Catalog snapshots keep one JSON copy of each followed entry: restored snapshots
are consumed during hydration, and persistence does not retain another in-memory
copy. RocksDB's runtime cache and memtable budgets are shared across Corestores
in a process (see `../hypercore-storage-rs/README.md`); the JS storage format is
unchanged.
Search reuses the fresh awake-source scan returned by snapshot refresh instead
of walking each view twice; sleeping sources still use their merged snapshot.
Snapshot refresh notifies only when the merged records actually change, avoiding
an update/refresh loop when the offline snapshot contains more rows than the live
view; unchanged rows keep their existing JSON allocation.
The primary channel caches a successful complete scan by applied view head (key
and length), shared by status, full-list and id lookups. A changed head or failed
walk forces another scan; a polling host does not repeatedly decode unchanged
metadata. This does not disable the eager system/view history mirror on landing.
Blob wake observers do not retain sessions: Corestore's peer/session-aware GC
can reclaim an owned or cached core after its last reader and peer leave.
Cache reclamation offloads both the blocking RocksDB flush and compaction from
the backend's runtime workers, so HTTP and replication keep polling.

## Memory of the cast receiver

The standalone cast receiver keeps its store on disk in `peer_dir/corestore`
as the app's receiver does. It sets `storageWal: false` to run without a write-ahead
log; the app has no such option. The store persists across restarts. A RAM store (RocksDB's memory env, since removed) kept
everything a cast received on a Pi 4 (4.1–4.5 GB on a 4K film), while the disk
store held 323–325 MB and played the same. `receiver.json` and `identity.json` stay beside
the store. The receiver's memory budget is `min(1.5 GB, MemTotal/4,
MemAvailable/2)` from `/proc/meminfo`, with a conservative 256 MiB fallback when
unavailable and a 64 MiB floor so zero available RAM cannot disable eviction.
The default cache ceiling (`set_cache_max_bytes`) is 40% of this budget.

Each stream has one read-ahead window, which its open responses share. The windows of all
streams together hold at most 75% of that default ceiling (`memory_window_budget`). A window takes the
bytes that are free in the pool, newest stream first; without any, a response fetches on
demand. A window gives its bytes back when it moves. Closing a response cancels the block
requests that it made.

The receiver trims watched blocks when free space is low: at most every 15 seconds, or every
three seconds below 1 GiB free. While the player buffers or has just seeked, it does not trim
unless less than 256 MiB is free. It keeps at least 64 MiB behind the playhead. A pass over the
cache ceiling keeps at most 64 MiB (one eighth of the ceiling, but at least 8 MiB), and small
block guards protect the start and the end of the file. Data further ahead of the playhead than
7/8 of the default ceiling is dropped, for example after a backwards seek. Seeks fetch discarded blocks
again. The TV app currently has no `onTrimMemory` hook; there is no claim of an OS-enforced
allocator hard limit.
