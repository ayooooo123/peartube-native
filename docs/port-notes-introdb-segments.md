# IntroDB segments port notes

## Scope and contract

`meta_segments`, `meta_http`, `meta_peer`, `node/meta`, `http`, and `peer_commands` implement skip-segment lookup and P2P caching paired with PearTube PR #742, ahead of the pinned `JS_REF`.

- **HTTP route:** `GET /v1/meta/segments?imdbId=<tt...>&season=<n>&episode=<n>` (or `&isMovie=1` / `&isMovie=true` for movies; `imdb_id` and `is_movie` aliases are accepted). `imdbId` is trimmed, lowercased, and validated against `^tt[0-9]{5,12}$`. TV requests require positive integers (`1..=9999`) for `season` and `episode`. Invalid parameters return HTTP 400.
- **IPC / peer command:** `meta.segments` accepts `{ imdbId, season?, episode?, isMovie? }` (and snake_case aliases) and routes through the same handler and API-level coordinator.
- **Normalized response (HTTP 200):** returns `{ imdbId, season, episode, isMovie, source, intro, recap, outro, postCredits, noIntro, noRecap, noOutro }` where `source` is `"p2p"`, `"introdb"`, or `"none"`, and each present segment is `{ startMs, endMs }` with `0 <= startMs < endMs <= 86400000`.
- **Upstream lookup:** keyless `GET https://api.introdb.app/segments?imdb_id=<imdbId>&season=<season>&episode=<episode>` (or `&is_movie=true` for movies) with a 5-second total timeout, a 64 KiB response cap, strict identity/span/flag validation (normalizing IntroDB's documented movie `season: 0, episode: 0` sentinels to `null`), and SSRF validation. `PEARTUBE_INTRODB_URL` or `http::Options::introdb` overrides the base URL for offline mock-server tests.

## Privacy rule

Clearnet IntroDB fetches skip only when effective `p2pOnlyMetadata` is active (checking live `MetaStore::p2p_only()`, live `Options::p2p_only_metadata`, and persisted `Settings` on hop 0 and before every HTTP redirect hop). `privateRouting` does not block clearnet IntroDB fetches, because `privateRouting` governs sharing stored video blocks to peers.

## P2P caching, v1 wire envelope, coalescing, and rebase note for PR #86

- **Cache key:** `segments:<imdbId>:s<season>e<episode>` for TV episodes, or `segments:<imdbId>:movie` for movies.
- **Strict v1 wire & disk envelope (`<= 4096` bytes):** `{ v: 1, id, imdbId, season, episode, isMovie, intro, recap, outro, postCredits, noIntro, noRecap, noOutro, cachedAt, expiresAt }` stored as `<storage>/meta-segments-cache/<blake2b(key)>.seg`.
  - Readers require exact canonical `id` and `imdbId`, explicit `isMovie`, explicit `season: null, episode: null` for movies and explicit integer `season`/`episode` for TV, all four canonical camelCase span fields (`intro`, `recap`, `outro`, `postCredits`) present with strict integer `startMs`/`endMs` (no fractional rounding, no snake_case aliases), all three required canonical camelCase boolean flags (`noIntro`, `noRecap`, `noOutro`), explicit integer `cachedAt` (never synthesized), and both 7-day bounds (`expiresAt > cachedAt`, `expiresAt - cachedAt <= 7d`, `expiresAt > now`, `expiresAt <= now + 7d`).
  - Writers clamp outgoing `expiresAt` to at most `cachedAt + 7d` and preserve received peer `expiresAt` across hops without renewing TTL.
- **TTL & negative caching:**
  - Positive results cache for 7 days (`SEGMENTS_POSITIVE_TTL_MS = 604_800_000` ms) and are shared over `peartube/meta-query/v1` (`KIND_SEGMENTS = 4`).
  - Full documented all-null `200` responses (matching `imdb_id`, `media_type`, `is_movie`, integer coordinates with movie `0/0` normalized to `null`, all four `null` span fields, and all three `false` boolean `no_*` flags) cache **locally only** for 6 hours (`SEGMENTS_NEGATIVE_TTL_MS = 21_600_000` ms) and are never served to peers.
  - Unexpected `404`, `5xx`, `{}` / incomplete 3-null-only bodies, null-identity or contradictory-alias bodies, wrong-episode or malformed `200` bodies, timeouts, and oversized replies are treated as transient errors with a short bounded in-memory retry delay (default 30 seconds) and are never persisted as 6-hour absence.
- **Single-flight coalescing:** owned at the `Api` level (`SegmentsCoordinator`) so node-attached, no-node, HTTP, and IPC calls share coalescing (ahead of peer mesh lookup, distinguishing `p2p:` vs `full:` flight keys) and short error backoff.
- **Rebase seam with PR #86 (`sync/js-ref-0e9ce63c5`):** all IntroDB parsing, validation, HTTP fetch, coalescing, and disk LRU logic live in `src/meta_segments.rs`. When rebasing onto PR #86, keep `TtlLru::delete` / `TtlLru::remove` merged to one helper in `src/meta_peer.rs`, keep `MetaRouteCtx.introdb` / `p2p_only_fn` / `segments_coordinator` in `src/meta_http.rs`, keep `segments_cache_limits` synced with `set_seed_full` in `src/node/meta.rs`, and keep `"meta.segments"` in `src/peer_commands.rs` alongside `"catalog.similar"`.

## Data attribution (ODbL)

Segment timestamps returned by `api.introdb.app` come from [IntroDB](https://introdb.app) community data, which is licensed under the [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Keep IntroDB attribution intact in user-facing credits and documentation when shipping this feature.
