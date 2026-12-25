# Relay

This page is for people who run or change `peartube-relay`, the headless relay.

## Environment, files and plugins

`relay` and the `peartube-relay` binary are the headless relay (`bin/relay.js`): the
same `PEARTUBE_*` environment, `settings.json`, `sources.json`, `directory.json` and
`jobs.json` in `PEARTUBE_STORAGE`, and one port, `PEARTUBE_API_HOST:PEARTUBE_API_PORT`, for the
relay UI, the API and video (`/v1/blob`; the node's blob server stays on loopback). `PEARTUBE_CHANNEL`
(the `channel` setting) is the channel it serves; a pre-channel `settings.json` has its `tracker`
moved to `channel` and its `streamHost`/`streamPort` dropped at start. HTTPS runs on
`PEARTUBE_HTTPS_PORT` when `tls.crt`/`tls.key` exist. The acquirer comes with the
`http-acquire`, `channel-backfill`, `blob-rechunk`, `watch-dir`, `feed-mirror`, `soulseek`, `youtube`,
`soundcloud`, `rumble`, `media-check`, `p2p-replicate` and `hiverelay-seed` plugins. `watch-dir` sweeps the import folder
(`PEARTUBE_WATCH_DIR`) and `<storage>/staging`: a media file is announced once, and a folder
of music files becomes one album, each track announced as `<release>:sNNeMM` with its own
name in `music`. `soulseek` is the app's Soulseek provider (the `slsk*` settings):
`/v1/providers/soulseek/search`, `browse` and `mirror` find albums on Soulseek peers and
download them into the folder `watch-dir` sweeps, and `/v1/jobs` lists those mirrors with
the acquirer's jobs. Where the app loads the `peartube-soulseek-bare` addon, the relay links
the crate that addon wraps, `peartube-soulseek`.

Set `PEARTUBE_API_TOKEN`. A relay without it says so in its log at start and keeps settings, linking,
restoring, the vault, diagnostics and removals off, because a proxy or Docker can make a stranger look
like a device at home. Saves and follows from private addresses go on, except through a proxy.

## Image

`relay.Dockerfile` builds the image; the comment at its top has the build command and the folder layout
that it needs.

Each push to `main` whose tests pass publishes `ghcr.io/ayooooo123/peartube-relay-rs` for
linux/amd64 and linux/arm64, built from the `STACK.lock` crates and the app at `JS_REF`.
The JS relay stays at `ghcr.io/ayooooo123/peartube-relay`.

| Tag | Moves |
| --- | --- |
| `sha-<commit>` | never to another commit: use it to pin a relay or roll it back |
| `main`, `latest` | only when a person runs the "Promote relay image" workflow with a commit |

```sh
podman pull ghcr.io/ayooooo123/peartube-relay-rs:latest
podman image inspect -f '{{json .Labels}}' ghcr.io/ayooooo123/peartube-relay-rs:latest
```

The labels name the build: `org.opencontainers.image.revision` is this repo's commit and
`io.github.ayooooo123.peartube.js-ref` is the app commit.

## Search and save from Soulseek and YouTube

The owner can search Soulseek, YouTube, SoundCloud and Rumble together with `POST /v1/search/sources`.
The JSON reply groups rows in the requested source order and keeps each source's ranking.
With `stream: true`, each source sends an event as it finishes. The last event gives counts
and errors without sending the rows again. A source that times out does not hide other results.
The relay serves result pictures at `/v1/providers/<source>/thumb/<id>`; the browser does
not contact the picture host. The `youtube` plugin uses `ubit` to search and to download
audio. All four providers wait for a running import before placing any files. Cancelling a
waiting save leaves the folder unchanged. The owner can see the outcome in `/v1/jobs`.

## Open, restart and stop

An open, a restart, a settings change and the reopen of a recovery run one at a time. The
plugins start after the node answers, on their own task, so a folder import does not hold the
lifecycle lock. A restart or a stop closes the plugin host before the node. As app PR #581
requires, the host marks itself closed and starts every built-in plugin's stop before it
awaits any, so a save that waits for the import folder ends as a cancel instead of waiting
out its limit. A startup import ends between files, as the app's does: a restart waits for the
file in flight, and the next startup imports the rest. The startup backfill runs even when
the host closed before it, as the app's does; the work after it checks the closed host. A
guard step asked for after a shutdown signal refuses at once, and startup logs that refusal
like any other; a step admitted before the signal can still run when its turn comes.

## Replication and HiveRelay

`p2p-replicate` and `hiverelay-seed` share one `traffic` gate
(`peartube/bulk-busy`, `hiverelayUploadMbps`). The replica counts the blocks on disk
one core at a time. It opens the current core again for the download, including after
it prunes the cache. Connected peers get the first chance to serve the file. If no
block arrives for five seconds, the replica looks for peers on the core's topic until
that download ends. It does not announce the file to find peers.

`hiverelay-seed` recruits existing HiveRelays for this relay's own cores: `POST /seed-core` on the
`hiverelays` list (`=TOKEN` per relay, `hiverelayApiKey` as its default), and the
zero-key `hiverelay-discovery-v1` DHT (`hiverelayDiscover`, `PEARTUBE_HIVERELAY=1`)
with a wire-exact 2-core Hyperdrive v11/v13 beacon and signed
`hiverelay.seed-request.v3` requests over the `hiverelay-seed` Protomux channel
(`hiverelayReplicas`, 30-day TTL, `replicate` also offers cached copies).

## Private guard

The `privateGuard` setting runs the guard forwarder in-process on its own HyperDHT and port
(JS spawns `bin/private-relay.js`); `PEARTUBE_PRIVATE_RELAY` (or
`PEARTUBE_PRIVATE_RELAY_PORT`) makes the same binary the standalone Corestore-free guard
of `bin/private-relay.js`: no storage folder, no Corestore, and channel or content flags
are refused. A guard whose fixed port another socket holds does not start at startup: the
relay logs `private guard failed to start` and runs without it.

## Cast and web page

The cast stack (the app's `createCastController`) opens with the node and
answers `/v1/cast/*` from it, closing with a stop or reopen. `status.lan` reports
`{host, port}` and `status.peerKey` the key that answers there, as JS does. JS plugins from
`<storage>/plugins` do not load ([known gaps](known-gaps.md)).
The UI and web player come from `PEARTUBE_WEB_DIR` (default: `web/` beside the binary).
`relay.Dockerfile` builds the image from this stack and the app's `src/ui.js` and
`web/assets`.
