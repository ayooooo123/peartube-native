# IntroDB segments port notes

## Scope and contract

`meta_segments`, `meta_http`, `meta_peer`, `node/meta`, and `peer_commands` implement skip-segment lookup and P2P caching in parallel with the JS app contract (ahead of the pinned `JS_REF`).

- **HTTP route:** `GET /v1/meta/segments?imdbId=<tt...>&season=<n>&episode=<n>` (or `&isMovie=1` / `&isMovie=true` for movies). `imdbId` must match `^tt[0-9]{5,12}$`. TV requests require positive integers for `season` and `episode`. Invalid parameters return HTTP 400.
- **IPC / peer command:** `meta.segments` accepts `{ imdbId, season?, episode?, isMovie? }` and routes through the same handler.
- **Normalized response (HTTP 200):** returns `{ imdbId, season, episode, isMovie, source, intro, recap, outro, postCredits, noIntro, noRecap, noOutro }` where `source` is `"p2p"`, `"introdb"`, or `"none"`, and each present segment is `{ startMs, endMs }` with `0 <= startMs < endMs`.
- **Upstream lookup:** keyless `GET https://api.introdb.app/segments?imdb_id=<imdbId>&season=<season>&episode=<episode>` (or `&is_movie=true` for movies) with a 5-second timeout, a 32 KiB response cap, and strict JSON validation. `http::Options::introdb` overrides the base URL and private-address allowlist for offline mock-server tests.

## Privacy rule

Clearnet IntroDB fetches skip only when `p2pOnlyMetadata` is active (returning a P2P cache hit or `source: "none"`). `privateRouting` does not block clearnet IntroDB fetches, because `privateRouting` governs sharing stored video blocks to peers.

## P2P caching and rebase note for PR #86

- **Cache key:** `segments:<imdbId>:s<season>e<episode>` for TV episodes, or `segments:<imdbId>:movie` for movies.
- **Lookup order:**
  1. Local disk LRU cache (`<storage>/meta-segments-cache/<blake2b(key)>.json`, bounded to `<= 4096` bytes per entry).
  2. Connected peer mesh over `peartube/meta-query/v1` using `KIND_SEGMENTS = 4` (older peers without `KIND_SEGMENTS` reply with `STATUS_BAD` and fall through cleanly). Valid peer answers write through into the local disk cache.
  3. Clearnet `api.introdb.app` on cache miss when `p2pOnlyMetadata` is false, writing valid responses through into the local disk cache (`<= 4096` bytes).
- **Rebase seam with PR #86 (`sync/js-ref-0e9ce63c5`):** all IntroDB parsing, validation, HTTP fetch, and disk LRU logic live in `src/meta_segments.rs`. When rebasing onto PR #86, keep `TtlLru::delete` / `TtlLru::remove` merged to one helper in `src/meta_peer.rs`, keep `MetaRouteCtx.introdb` in `src/meta_http.rs`, and keep `"meta.segments"` in `src/peer_commands.rs` alongside `"catalog.similar"`.

## Data attribution (ODbL)

Segment timestamps returned by `api.introdb.app` come from IntroDB community data, which is licensed under the Open Database License (ODbL) 1.0 (<https://opendatacommons.org/licenses/odbl/1-0/>). Keep IntroDB attribution intact in user-facing credits and documentation when shipping this feature.
