# IntroDB segments port notes

## Scope and contract

`meta_segments`, `meta_http`, `meta_peer`, `node/meta`, and `peer_commands` implement skip-segment lookup and P2P caching matching PearTube PR #742 (`1fb2af79b915968c39dc450026534c1ed259eb24`), ahead of the pinned `JS_REF`.

- **HTTP route:** `GET /v1/meta/segments?imdbId=<tt...>&season=<n>&episode=<n>` (or `&isMovie=1` / `&isMovie=true` for movies; `imdb_id` and `is_movie` aliases are accepted). `imdbId` is trimmed, lowercased, and validated against `^tt[0-9]{5,12}$`. TV requests require positive integers (`1..=9999`) for `season` and `episode`. Invalid parameters return HTTP 400.
- **IPC / peer command:** `meta.segments` accepts `{ imdbId, season?, episode?, isMovie? }` (and snake_case aliases) and routes through the same handler.
- **Normalized response (HTTP 200):** returns `{ imdbId, season, episode, isMovie, source, intro, recap, outro, postCredits, noIntro, noRecap, noOutro }` where `source` is `"p2p"`, `"introdb"`, or `"none"`, and each present segment is `{ startMs, endMs }` with `0 <= startMs < endMs <= 86400000`.
- **Upstream lookup:** keyless `GET https://api.introdb.app/segments?imdb_id=<imdbId>&season=<season>&episode=<episode>` (or `&is_movie=true` for movies) with a 5-second total timeout, a 64 KiB response cap, concurrent cold-request coalescing per canonical key, and SSRF validation. `PEARTUBE_INTRODB_URL` or `http::Options::introdb` overrides the base URL for offline mock-server tests.

## Privacy rule

Clearnet IntroDB fetches skip only when `p2pOnlyMetadata` is active (returning a local/P2P cache hit or `source: "none"`). Effective `p2pOnlyMetadata` is checked before the initial upstream request and before every HTTP redirect hop. `privateRouting` does not block clearnet IntroDB fetches, because `privateRouting` governs sharing stored video blocks to peers.

## P2P caching, v1 wire envelope, and rebase note for PR #86

- **Cache key:** `segments:<imdbId>:s<season>e<episode>` for TV episodes, or `segments:<imdbId>:movie` for movies.
- **Wire & disk envelope (`v: 1`, `<= 4096` bytes):** `{ v: 1, id, imdbId, season, episode, isMovie, intro, recap, outro, postCredits, noIntro, noRecap, noOutro, cachedAt, expiresAt }` stored as `<storage>/meta-segments-cache/<blake2b(key)>.seg`.
- **TTL & negative caching:**
  - Positive results cache for 7 days (`SEGMENTS_POSITIVE_TTL_MS = 604_800_000` ms) and are shared over `peartube/meta-query/v1` (`KIND_SEGMENTS = 4`). Peer write-through preserves the peer's original `expiresAt` without extending it, and rejects records whose `expiresAt` is expired or exceeds the 7-day max TTL, whose `id`/identity mismatches, whose absence flags are non-boolean, or whose payload has no data.
  - Normal IntroDB misses (`200` with all-null fields or `404`) cache **locally only** for 6 hours (`SEGMENTS_NEGATIVE_TTL_MS = 21_600_000` ms) and are never served to peers.
  - Transient upstream failures (`5xx`, timeout, malformed JSON, oversized body) are never persisted as 6-hour absence; they apply a short bounded in-memory retry delay (default 30 seconds).
- **Rebase seam with PR #86 (`sync/js-ref-0e9ce63c5`):** all IntroDB parsing, validation, HTTP fetch, coalescing, and disk LRU logic live in `src/meta_segments.rs`. When rebasing onto PR #86, keep `TtlLru::delete` / `TtlLru::remove` merged to one helper in `src/meta_peer.rs`, keep `MetaRouteCtx.introdb` in `src/meta_http.rs`, keep `segments_cache_limits` synced with `set_seed_full` in `src/node/meta.rs`, and keep `"meta.segments"` in `src/peer_commands.rs` alongside `"catalog.similar"`.

## Data attribution (ODbL)

Segment timestamps returned by `api.introdb.app` come from [IntroDB](https://introdb.app) community data, which is licensed under the [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Keep IntroDB attribution intact in user-facing credits and documentation when shipping this feature.
