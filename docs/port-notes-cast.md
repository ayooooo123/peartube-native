# Cast: port notes for `src/cast.js` and `src/cast-control.js`

A cast runs over the peer connection the two nodes already share. The control channel is a
Protomux protocol paired on that connection (`src/cast-control.js`); there is no separate Noise
stream, no info handshake, no browser receiver, no thin mode and no HTTP video path. Receivers
advertise mDNS TXT `v=3` with the LAN DHT port (`lp`); other versions are listed but not current.
The receiver's HTTP is `/cast/v1/p2p/<token>` and `/cast/v1/info` on `127.0.0.1` only.

| JS | Rust | Notes |
| --- | --- | --- |
| `cast-control.js` `serveControl` / `openControl` | `src/cast/control.rs` | typed cast messages on the shared request/reply channel, and the cast-to-host field mapping |
| `createReceiver` | `src/cast/receiver.rs` (`Receiver::start`) | identity, the channel on every connection, the loopback player port, mDNS, media |
| `createCastController` | `src/cast/controller.rs` (`CastController::start`) | mDNS discovery, pairing, the cast session over the peer connection |
| `receiverKeyPair` | `src/cast/pairing.rs` `receiver_key_pair` | the seed in `receiver.json` becomes the receiver node's key pair |
| `qr.js` `qrSvg` | `src/cast/qr.rs` | versions 1–14, byte mode, ECC M, same mask choice, same SVG |

Shared modules: `state.rs` (the cast state document and its transitions), `pairing.rs`
(`receiver.json`, pair codes, the rate limit, `safeEqual`), `records.rs` (`cast-receivers.json`,
`pairedWith`, `receiverTarget`, `listReceivers`), `http.rs` (Range parsing, MIME, CORS, the
loopback server), `media.rs` (blob windowing, cached-byte accounting, the windowed P2P response),
`mdns.rs` (`peartube-cast` advertise/browse), `disk.rs` (free space, the low-disk reclaim, the
peer-storage probe), `traits.rs` (the seams the host fills).

## The channel

`peartube-cast/v2` uses one Protomux message on the existing connection. Each Hyperschema
frame carries `{kind, op, id, value}`. Op indexes are `pair` (0), `subscribe` (1), `command` (2)
and the `state` event (3). The shared envelope matches replies by `(op, id)`, reports handler
and codec errors, and closes only the channel after eight malformed inputs in ten seconds.
Each encoded frame is at most 65,536 bytes. It is queued only once; a backpressured subscriber
gets the newest intervening state after drain. An encode failure does not wait for drain.

Pairing rules are the receiver's, exactly as in the app:

- `pair` with the 6-character code answers `{deviceId, name, publicKey, token}`. Wrong codes count
  per link kind (LAN and everything else apart), six inside 15 s lock that kind out.
- An open receiver (`openAuth`) on a **LAN** link is trusted: `pair` needs no code and answers an
  **empty** token, never its permanent pair token; commands from that link need no token.
- Every other request needs the pair token (`Unauthorized; pair with this TV first`).
- `subscribe` registers the channel for state pushes; both `subscribe` and `command` return a
  bare `cast-state`. State decode restores absent fields to `null`; only the requested action's
  arguments reach the host. Positions and durations round to whole nonnegative milliseconds;
  skip deltas remain signed.

## The receiver

`Receiver::start` loads `receiver.json` (creating it on first run), joins the LAN topic
`hash('peartube-cast/v2')`, serves the channel on every connection the node has and will have,
binds the loopback player port (any-port fallback) and advertises mDNS:

```
v=3, proto=peartube-cast, id, name, h, pk, lp=<LAN DHT port>, auth=open|code
```

There is no `p2p` key and no receiver HTTP port in the record: a sender dials the node's LAN DHT
port, or joins it through the DHT. Like `refreshMdns`, a receiver with no LAN host advertises
nothing (the app's `h: '127.0.0.1'` fallback belongs to an adapter a host injects); one whose
LAN DHT did not start but that has a host advertises `lp=0` and the service port `RECEIVER_PORT`.
`info()` carries `protocol`, `deviceId`, `name`, `publicKey`,
`host`, `port` (the loopback player port), `authRequired`, `routes`, `storageFreeBytes`,
`externalStorage`, `state`, `pairCode` (`OPEN` when open) and `pairingUri`/`qrSvg`.

The loopback server answers the player and nothing else:

- `GET|HEAD /cast/v1/p2p/<32 hex>` — Range reads of a remembered load through that stream's one
  sliding download window (no prefetch per response).
- `GET /cast/v1/info` — the telemetry document (`deviceId`, `name`, `routes`, `state`).
- anything else — `404`.

A load keeps the last four streams addressable by token; the player's URL is
`http://127.0.0.1:<port>/cast/v1/p2p/<token>`. A reader past its first 2 MiB is held while the
film's cushion ahead is thin (2 s of it, 10 s before that reader's first cushion, for at most
20 s), which is the app's `holdIfThin`.

## The controller

`CastController::start` reads `cast-receivers.json`, browses mDNS for `_peartube-cast._tcp`,
merges the discovered receivers with the saved pairings (`listReceivers`, with `current` and
`transport`), and drives one session at a time. A session opens the controller's node to the
receiver (`connectPeer`: the open connection, else a LAN dial and a DHT join), opens the channel on
it, subscribes, and sends `load` (20 s) or `status` (10 s). The session records its transport
(`lan` or `p2p`), and the receiver's state pushes update it until it closes.

`startSession` retries once, on the new connection, when the connection closes during setup
(`Receiver connection closed`); the retry keeps the attempt its first try started with, so a newer
cast, attach or stop issued meanwhile wins and the retry refuses to install its connection.
`connectReceiver` itself opens one connection and one channel on it: a connection that is already
gone is reported, not redialed. As the app's `withReceiver` (app #919), each channel joins the
receiver's peer under an owner of its own (`cast:<n>`), so a pairing or a newer cast never leaves
the join of a live session to the same TV. The channel and its join live in one value
(`ReceiverLink`) that closes the channel and leaves the peer when dropped: an open that fails,
times out, is replaced by a newer cast or a stop, or is closed with the controller drops it; only
the session `claim` makes active keeps it, until a stop, a newer session or its channel's close
takes it out. As the app's `stillCurrent` (app #919 `1bec41660`), an open checks that its attempt
is still current after each wait (the dial and the channel open, the subscribe, the command), so a
stop or a newer cast during any of them sends the TV no load or status command; `claim` checks and
installs the session under the same lock used to retire it. Play records intent before resolving
or warming a film. Starting a relay listener does not publish the route: the controller checks
intent and switches or clears the route together. Stop retires the session before awaiting
the TV, so its reply cannot clear a later stream.

App #919 `9bb058abb` (2026-12-19): the worker records Play and Stop before LAN setup. A Stop
queued during setup prevents dispatch (`tests/ipc.rs`). The cast test holds a film in warm,
starts a replacement with and without an intervening Stop, then fetches the replacement's bytes
through its relay after the film resumes (`tests/cast_peer_release.rs`).

A `stop` resets the receiver's state as
`updateState(idleCastState())` does, spreading the idle fields over the old state (the player's
`videoDecoder` and `droppedFrames` survive it). When the channel closes under the active session,
the controller leaves that session's join and re-attaches to the TV on the link that is left.
Recovery keeps the dropped session's attempt. It can finish while the next film is being
looked up or warmed, but a Stop or replacement opening a new channel cancels it. A new Play
prevents an older Play from sending Load. Once the TV has received Load, a pending lookup
cannot take its controls or relay away (app #919 `863c72577`). `tests/cast_peer_release.rs`
covers both completion orders for lookup and recovery or Load reply, including a failed
lookup, replacement and Stop.
App #919 `f1b0e799d`: when a successful reply and close arrive together, the controller
asks for status once on a fresh channel instead of installing dead controls or replaying
Load. Both forms of playback Stop reach the TV on the channel that sent Load even when
its reply is outstanding. Detach and controller close leave the TV playing. The tests
batch the reply and close over Protomux and inspect the real receiver's playback state.
App #919 `70af0c6a1`: a queued Stop still needs the channel when the worker dispatches
it. A Load accepted before dispatch can claim the remote. A same-TV Play waiting to
open does not erase the prior Load's Stop target. After a reply plus close, Stop uses
the recovery channel before Subscribe or while it is outstanding, with one Stop-only
dial if acquisition failed. The entire recovery Stop has ten seconds, and a newer
session prevents late delivery. Unlike the app's synchronous holder join, a native
reconnect can overlap cleanup: each holder has its own owner and leaves a late join.
During either Stop, losing the link releases the old stream without reconnecting. A TV that
refuses a control Stop on a live link stays connected and can recover again (app #919
`728cd90af`). Native warm returns no error; the test cancels the request during warm instead.
App #919 `155523e95` (2026-12-19): `tests/cast_peer_release.rs` delays both kinds of Stop
reply until the next film is warming or playing. A refusal or a successful reply leaves the
new film alone. For a live relay the test reads the film bytes through the replacement URL.

Pairing: by a `peartube://receiver/<64-hex key>?token=…` link (the token is trusted as given), or
by the 64-hex key plus the code. A discovered receiver contributes its LAN address, display name
and `current`; a mismatched TXT version is not dialed. A saved or linked receiver on another
version refuses the channel before any secret is sent; the sender asks to update both devices.
The saved key wins over mDNS, which is unsigned.

`castPlay` resolves the entry, warms the film when this device holds it (the TV then fetches from
this node over their connection), and sends the load with the watch link plus its channel. A
receiver without a token, and not open, is refused before connecting:
`Pair with <name> using its 6-character TV code before casting`.

The relay (`bin/relay.js`) opens a controller with its node, gets `getNode` from the API's live
node and `getLanHost` from the relay's LAN address (the `lanHost` setting, else the detected
Wi-Fi/Ethernet IPv4), passes `onchange` through as the `cast` event, and calls `setLanHost` when
it opens and when `lan`/`lanHost` change. The controller is mounted as the API's `state.cast`, so
`/v1/cast/{status,pair,receivers/:id,play,control,stop}` answer while it is open and 404 between
opens, and a stop or reopen closes it before the node it drives.

## Integration seams

`src/cast/traits.rs` narrows the host to what the app's node API offers:

- `CastPeer` — `peerKey`, `privateRouting`, `hasLan`, `lanEndpoint`, `status`, `joinLanTopic`,
  `peerConnections`, `onConnection`, `connectPeer` and `leavePeer` (both with the join's owner),
  `openUri`, `blobCore`, `clearCache`,
  `evictBehind`, `findEntry`, `search`, `warm`, `close`.
- `PeerConnection` — `id`, `remotePublicKey`, `isLan` (`node.isLanConnection`), `destroyed`, `mux`
  (`Protomux.from(conn)`), `closed` and `close`.

`src/cast/adapters.rs` fills them for `CoreNode`: `NodePeer` wraps the node's catalog, blob cores,
connection set, LAN topic and cache trimming; `Conn` wraps a `ConnectionHandle`'s mux;
`Service`/`Factory` are the worker's `Cast`/`CastFactory`.

Node hooks added for this port:

- `createNode({ keyPair })` — `{ publicKey, secretKey }` hex (or the 64-hex seed), so a receiver's
  node runs under `receiverKeyPair(castStorage)` and senders find it after a restart.
  `Network::open_with_key` carries it; `Network::open` stays as the no-key form.
- `Network::join_lan_topic(id, topic)` — the LAN-only topic, re-joined when the LAN binding is
  replaced (`setLan`), never announced on the DHT.
- `isLanConnection`, `peerConnections` and `onConnection` already existed on the node; the cast
  adapter reads them directly (`node.net()`), so `Node` needed no new trait method.

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| `steerReadAhead` keeps one `core.download` window per stream, retargeted every second | the same: `Media::steer_window` holds one unpolled `Core::download` range per stream, retargeted by the receiver's one-second `steerStreams` tick with the same step rule; eviction still runs every 15 s (3 s on a tight disk) through `CastPeer::evict_behind` | hypercore-rs cancels a range when its future drops, so the range is held unpolled and replaced only when the playhead or the window end left its step |
| `serveWindowedStream` counts `core.download` blocks via `core.count` | `Media::cached_bytes` walks `core.has(i)` over the blob's block range, cached 3 s | hypercore-rs has no range count; the 3 s cache bounds the cost |
| `holdIfThin` pauses the response for a cushion | the same (`media::hold_for`): a reader past its first 2 MiB waits while 2 s (10 s before its first cushion) of film are not downloaded ahead, up to 20 s, then resumes | the response loop awaits the cushion instead of pausing a stream; a disconnected player ends the wait |
| `steerReadAhead`'s cache trim counts `cachedAhead` in bytes | `read_ahead_bytes` reserves 4/3 of new cached bytes | the storage engine gates blob relocation at 25% garbage, avoiding live-video rewrites while bounding retained garbage |
| `state` is a plain object; `reportState` may leave `videoDecoder: undefined` | the state map keeps the key with `null` and `state::to_json` drops a null `videoDecoder` | JSON has no `undefined`; the app's bytes and key order are preserved |
| `freeDiskBytes` via `statfsSync` | `df -kP <dir>` | `statvfs` needs `unsafe`, which the crate forbids; `df -kP` reports the same `bavail * 1024` |
| `resolvePeerStorage` probes with a RocksDB Corestore | probes with a hypercore-rs store and one appended block | the Rust backend's storage is hypercore-rs; the probe still proves lock+append works there |
| `bonjour-service` browse removes a service by TXT `id` | `mdns-sd` `ServiceRemoved` carries only the full name; the browse keeps a fullname→id index to remove the row | the index reproduces the app's removal |
| `interfaceAdapter`/`selfAddressAdapter` per host | one `mdns-sd` daemon per role, advertising the LAN IPv4 it was given | same simplification as the LAN port (see `docs/port-notes-lan.md`) |
| `os.hostname()` default receiver name | callers pass `name`; `ReceiverOptions::default()` uses `"PearTube TV"` | `std` has no `gethostname` without `unsafe`; the worker always passes the TV name |
| Physical disk reserve | read-ahead reserves 4/3 of new cached bytes and eviction budgets four rather than three logical windows | the storage engine gates blob relocation at 25% garbage, avoiding live-video rewrites while bounding retained garbage |
| `loadIdleMs` is a receiver option | `LOAD_IDLE` is fixed at 120 s, the app's default | the app sets the option only in tests, and a new field would change every `ReceiverOptions` literal |
| the idle load check compares `servedBytes` | it reads the stream's `last_reader_at` (moved by every HTTP read) and `stream_progress` | `Media` keeps its served bytes private |
| the left-holder watch belongs to the node | it belongs to the `NodePeer` that ran the casts (one per receiver or controller) and unregisters its connection listener when that peer drops | `cast/holders.rs` is reached only through `CastPeer::join_holder` |
| `castPlay`/`castAttach` await `ensureNode()` when the node is not up yet | `get_node` is synchronous, and with no node the cast fails at once (`P2P node is not started`) | no wait there, so the app's two `stop during ensure node` rows have no Rust row (`tests/cast_peer_release.rs` ports the other 11) |
| `startSession` returns a promise that runs whether or not the caller waits | `start_session` spawns its open; its settle removes the `opening` entry only while that entry is still its own | the same behavior without a caller-held future |
| Receiver-only cache writes | only `App::open_receiver_node` passes `storageWal: false`; ordinary app and writer nodes retain the WAL | re-fetchable verified blocks need one flash write rather than WAL plus blob writes |

## Not ported

- The app's `#1`/`#2` cast e2e scenarios around a 3rd peer seeding and private-routing casts are
  covered by the JS suite; the Rust tests cover pairing, the control channel, the data path and
  both interop directions.
- No interop test runs a JS relay that answered a global search against the Rust TV's `join_holder`
  (app #899); `cast/holders.rs` has Rust tests only.
