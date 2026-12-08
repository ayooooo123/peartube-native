# Discover storyboards: port notes for `src/discover-storyboard.js`

A storyboard is a set of sprite sheets with small frames of a video at a fixed interval. Clients
show the frames as chapter thumbnails. The port follows merged app PR #736 (`4466d6b04`, with
`requireStreams: false` from app PR #755 `e3534df5f`). That commit is ahead of `JS_REF`
(`509b7d9d7`), so the `PARITY.md` row is `debt:` until `JS_REF` reaches a commit that has the
module.

| JS | Rust | Notes |
| --- | --- | --- |
| `parseYoutubeStoryboard` | `discover_storyboard::parse_youtube_storyboard` | the widest level within 320 px that has no more than 200 sheets; an interval of 0 is the duration spread over the frames |
| `sheetTokens`, `rememberSheet`, `isStoryboardSheetToken` | `YoutubeStoryboards::is_sheet_token` | at most 4,096 tokens, the oldest leaves first |
| `youtubeStoryboardFromPlayer` | `YoutubeStoryboards::for_player` | each sheet URL goes through the thumb registry of the host |
| `createYoutubeStoryboardLookup` | `YoutubeStoryboards::lookup` | one player request per video id in ten minutes, at most 64 videos, a failed request is kept as "no storyboard" |
| `discover-youtube.js` `watchYoutube` | `DiscoverVideo::watch_youtube` | the reply carries `storyboard` when the player reply has a usable spec |
| `discover-video.js` `watch` | `DiscoverVideo::watch` | `storyboardOnly` answers `{storyboard}` only |
| `http.js` `POST /v1/discover/watch`, `GET /v1/discover/thumb/:token` | `http::Api` | the privacy check of the HTTP API |
| `peer-commands.js` `discover.watch`, art kind `discover-thumb` | `PeerCommands` | the privacy check of the IPC commands |

## The watch reply

A YouTube watch that InnerTube answers carries:

```
storyboard: { width, height, cols, rows, count, intervalMs, sheets }
```

Each entry of `sheets` is a `/v1/discover/thumb/<token>` path. A client never gets the upstream
URL. A watch that `ubit` answers has no `storyboard` key and does not wait for one. The client
then sends a second watch with `{url, storyboardOnly: true}`. That watch makes one InnerTube
player request and answers `{storyboard}` only (`null` when there is none). A second request for
the same video in ten minutes makes no new player request.

## Privacy

A storyboard is optional clearnet egress. `Api::clearnet_meta_blocked` is the app's
`isClearnetMetaBlocked(state)`: private routing of the node, else the `p2pOnlyMetadata` setting of
the metadata store, else the option of the host. The HTTP API and the IPC commands read it on
each request:

- A storyboard-only watch answers `{storyboard: null}` and makes no player request.
- A sheet token answers `204` (HTTP) or `found: false` (IPC) and makes no outbound request, also
  when the sheet is in the thumb cache.
- When the mode is off again, both answer as before.

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| the sheet-token set is one per process | sheet classification lives with each entry in `thumb_urls` and `thumb_cache` (plus the per-`DiscoverVideo` set) | a cached sheet picture can never outlive its privacy label when bounded sets churn |
| the 10-minute lookup cache keeps registered thumb paths | caches the parsed raw sheet URLs and refreshes thumb registrations on each hit | a cached storyboard never advertises paths evicted from the 2,048-entry URL registry |
| a size, grid or frame count above `Number.MAX_SAFE_INTEGER` is accepted | the level is skipped | the fields are `u64` whole numbers that a JS client reads exactly |
| an interval that is a fraction or `Infinity` is returned as it is | no storyboard | `intervalMs` is whole milliseconds; JSON has no `Infinity` |
| `String.replace` expands `$$` and `$&` of a name template when it fills `$N` | the name is inserted as it is | a name template is plain text |
| a `spec` that is not a string is converted with `String()` | no storyboard | InnerTube sends text |
| `lengthSeconds` of any JSON kind goes through `Number()` | a string or a number is read; other kinds are 0 | InnerTube sends the seconds as text |
| a lookup is a promise that always settles | a caller that is cancelled during its player request leaves no answer; the next caller asks again | a dropped future cannot fill the shared answer |
| the age of a lookup comes from `Date.now()` | from the monotonic clock | a clock change cannot extend the ten minutes |
| `sheets.map(registerThumb)` registers every sheet, then checks | stops at the first sheet that the registry refuses | the result is the same: no storyboard |
| `storyboard` comes after `subtitles` in the reply | after the last key, as `directUrl` | the key order of a JSON object has no meaning for a client |

An older difference of the thumb registry applies to sheets too: Rust accepts only a lower-case
`http://` or `https://` scheme, so a spec with an upper-case scheme gives no storyboard through
`for_player`.

## Not ported

- `src/discover-video-channel.js` and the rest of `src/discover-youtube.js`: the app moved code
  between files and changed no behaviour.
- `src/ui.js` (chapter bounds, watched marks, furthest position): client code. The furthest
  position is in the storage of each client (the web page keeps it in `localStorage` under
  `peartube-watch`). No engine store holds it. This repository does not embed the page: the relay
  serves the app's own file (see the `src/ui.js` row of `PARITY.md`).
- A JS-generated reference: CI checks out the app at `JS_REF`, which does not have the module.
  Add a generator in `fixtures/gen` when `JS_REF` reaches a commit that has it.

## Tests

The Rust tests follow the seven tests of the app's `test/discover-storyboard.test.js`:

- `src/discover_storyboard.rs`: the three parser tests with the app's vectors, and tests of the
  token cap, the lookup cap and the kept failure.
- `src/discover/storyboard_tests.rs`: a watch with a storyboard behind thumb tokens, a `ubit`
  watch that does not wait and its `storyboardOnly` follow-up, and the privacy check of the HTTP
  API and of the IPC commands (refused, then allowed again).

These tests differ in shape from the app's tests:

- A local server stands in for YouTube. The spec base URL, the format URL and the `ubit` reply
  point to it, so no request leaves the device.
- Both the app and the Rust engine try InnerTube first and fall back to `ubit` for five minutes
  after a failed player request. The Rust test reaches `ubit` through that five-minute bypass after
  a refused player request.
- The privacy mode in the tests is the `p2pOnlyMetadata` option of the host. The app's tests set
  `node.privateRouting`.
- The `ubit` watch test holds `/youtubei/v1/player` behind an explicit `tokio::sync::watch` gate
  and asserts the `ubit` watch completes while the gate stays closed and with zero extra player
  requests (no wall-clock race against a server sleep).

## Evidence

- 2026-12-06: the app's module at `15bff9773`, run with `node` on the inputs of the Rust unit
  tests, gave the values that those tests expect.
