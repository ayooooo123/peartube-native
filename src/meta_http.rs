//! HTTP API surface for PearTube's P2P Metadata & Artwork Engine (`src/meta-http.js`).
//!
//! Serves:
//! - `GET`/`HEAD /v1/art/<64hex>`: immutable BLAKE2b-verified artwork with `ETag` + `304`.
//! - `title_art` / `title_art_hash`: the P2P art of an IMDb title, for `/v1/poster/:tt`,
//!   `/v1/backdrop/:tt`, `/v1/logo/:tt` and the `art.get` peer command.
//! - Public read endpoints: `/v1/meta/card/<id>`, `/v1/meta/detail/<id>`,
//!   `/v1/meta/list/<kind>/<slug>`, `/v1/meta/search`, `/v1/meta/segments`.
//! - Owner-guarded management endpoints: `GET`/`POST /v1/meta/sources`,
//!   `DELETE /v1/meta/sources/<64hex>`.

use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Empty, Full};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Response, StatusCode};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use url::Url;

use std::time::Duration;

use crate::http::{Art, Body, HttpError};
use crate::meta_segments::{
    CoalescedSegments, FlightSlot, IntroDbConfig, SegmentsCoordinator, SegmentsData, SegmentsQuery,
    SegmentsResponse, SegmentsSource, await_coalesced, fetch_introdb_segments,
    parse_segments_query,
};
use crate::meta_wire::{MetaCard, MetaDetail, MetaDetailItem, MetaExternalId, canonical_meta_id};
use crate::node::hash_state::base64_decode;
use crate::node::meta::MetaStore;
use crate::node::meta_helpers::{
    CacheLocalDetailInput, CacheLocalMetaInput, MetaListWithCards, MetaSearchHit, MetaSourceInfo,
    ResolvedArt,
};
use crate::settings::Settings;

const ART_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
pub const MAX_META_CACHE_BODY: usize = 768 * 1024;
const MAX_BASE64_ART_CHARS: usize = 400_000;

/// `state.onMetaSourcesChanged(sources, change)`: persists subscribed metadata channels. `sources` is the followed
/// list after the change; the change names the one source followed or unfollowed.
pub type OnMetaSourcesChanged = Arc<
    dyn Fn(Vec<MetaSourceInfo>, MetaSourceChange) -> BoxFuture<'static, Result<(), HttpError>>
        + Send
        + Sync,
>;

/// `{ added }` or `{ removed }`: the source key a follow or unfollow names, as the request gave it.
#[derive(Clone, Debug, Default)]
pub struct MetaSourceChange {
    pub added: Option<String>,
    pub removed: Option<String>,
}

/// Optional callback invoked after `DELETE /v1/meta/sources/<key>` with the removed key.
pub type OnMetaSourceRemoved = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

/// Live callback returning `p2pOnlyMetadata` fallback state.
pub type P2pOnlyFlag = Arc<dyn Fn() -> bool + Send + Sync>;

/// Context handed to [`handle_meta_api_route`] by [`crate::http::Api`].
pub struct MetaRouteCtx<'a> {
    pub method: &'a Method,
    pub url: &'a Url,
    pub has_node: bool,
    pub private_routing: bool,
    pub meta: Option<Arc<MetaStore>>,
    pub p2p_only_fn: Option<&'a P2pOnlyFlag>,
    pub settings: Option<&'a Arc<tokio::sync::Mutex<Settings>>>,
    pub introdb: Option<&'a IntroDbConfig>,
    pub segments_coordinator: &'a Arc<SegmentsCoordinator>,
    pub on_meta_sources_changed: Option<&'a OnMetaSourcesChanged>,
    pub on_meta_source_removed: Option<&'a OnMetaSourceRemoved>,
    pub notify_update: &'a (dyn Fn() + Send + Sync),
}

impl MetaRouteCtx<'_> {
    fn fallback_p2p_only(&self) -> bool {
        self.p2p_only_fn.is_some_and(|f| f())
    }
}

pub(crate) fn is_lower_hex64(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_hex64_ci(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit())
}

fn decode_part(raw: &str, label: &str) -> Result<String, HttpError> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%' {
            let Some(hi) = bytes.get(idx + 1).and_then(|&b| (b as char).to_digit(16)) else {
                return Err(HttpError::new(400, format!("Invalid {label}")));
            };
            let Some(lo) = bytes.get(idx + 2).and_then(|&b| (b as char).to_digit(16)) else {
                return Err(HttpError::new(400, format!("Invalid {label}")));
            };
            out.push(((hi << 4) | lo) as u8);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    String::from_utf8(out).map_err(|_| HttpError::new(400, format!("Invalid {label}")))
}

fn query_param(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

fn empty_body() -> Body {
    Empty::new().map_err(|e| match e {}).boxed_unsync()
}

fn full_body(bytes: Bytes) -> Body {
    Full::new(bytes).map_err(|e| match e {}).boxed_unsync()
}

fn add_public_cors(headers: &mut HeaderMap) {
    for (name, value) in [
        ("cross-origin-resource-policy", "cross-origin"),
        ("access-control-allow-origin", "*"),
        ("access-control-allow-methods", "GET, HEAD, OPTIONS"),
        (
            "access-control-allow-headers",
            "content-type, authorization, range",
        ),
        (
            "access-control-expose-headers",
            "content-length, content-range, accept-ranges, content-disposition",
        ),
    ] {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    }
}

fn json_error_cors(status: StatusCode, message: &str) -> Response<Body> {
    let text = serde_json::to_string(&json!({ "error": message }))
        .unwrap_or_else(|_| "{\"error\":\"bad request\"}".to_owned());
    let mut res = Response::new(full_body(Bytes::from(text)));
    *res.status_mut() = status;
    add_public_cors(res.headers_mut());
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    res
}

fn not_found_cors() -> Response<Body> {
    let mut res = Response::new(empty_body());
    *res.status_mut() = StatusCode::NOT_FOUND;
    add_public_cors(res.headers_mut());
    res
}

fn build_art_response(
    method: &Method,
    hash: &str,
    bytes: Vec<u8>,
    mime: &str,
    if_none_match: Option<&HeaderValue>,
) -> Response<Body> {
    let etag = format!("\"{hash}\"");
    let etag_val =
        HeaderValue::from_str(&etag).unwrap_or_else(|_| HeaderValue::from_static("\"\""));
    if if_none_match.and_then(|v| v.to_str().ok()) == Some(etag.as_str()) {
        let mut res = Response::new(empty_body());
        *res.status_mut() = StatusCode::NOT_MODIFIED;
        let headers = res.headers_mut();
        add_public_cors(headers);
        headers.insert(header::ETAG, etag_val);
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(ART_CACHE_CONTROL),
        );
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        return res;
    }

    let len = bytes.len();
    let body = if *method == Method::HEAD {
        empty_body()
    } else {
        full_body(Bytes::from(bytes))
    };
    let mut res = Response::new(body);
    let headers = res.headers_mut();
    add_public_cors(headers);
    let ct = if mime.is_empty() { "image/webp" } else { mime };
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(ct).unwrap_or_else(|_| HeaderValue::from_static("image/webp")),
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(ART_CACHE_CONTROL),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::ETAG, etag_val);
    res
}

/// Returns `true` when clearnet metadata or artwork fetches must be refused.
pub fn is_clearnet_meta_blocked(
    private_routing: bool,
    meta: Option<&MetaStore>,
    fallback_p2p_only: bool,
) -> bool {
    if private_routing {
        return true;
    }
    if let Some(meta) = meta {
        return meta.p2p_only();
    }
    fallback_p2p_only
}

/// Returns `true` when any live or persisted `p2pOnlyMetadata` source is active
/// (used for clearnet IntroDB gating).
///
/// Always checks all configured sources freshly (live `MetaStore`, live `p2p_only_fn`,
/// and persisted `Settings`), and intentionally excludes `privateRouting`.
pub async fn is_effective_p2p_only_metadata(
    meta: Option<&MetaStore>,
    p2p_only_fn: Option<&P2pOnlyFlag>,
    settings: Option<&Arc<tokio::sync::Mutex<Settings>>>,
) -> bool {
    if meta.is_some_and(MetaStore::p2p_only) {
        return true;
    }
    if p2p_only_fn.is_some_and(|f| f()) {
        return true;
    }
    if let Some(settings) = settings
        && settings
            .lock()
            .await
            .get("p2pOnlyMetadata")
            .as_bool()
            .unwrap_or(false)
    {
        return true;
    }
    false
}

/// Serializes a [`MetaCard`] with computed `posterUrl`, `backdropUrl`, and `source`.
pub fn serialize_card(card: &MetaCard, source: Option<&str>) -> Value {
    let mut map = match serde_json::to_value(card) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let poster_url = if card.poster_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", card.poster_hash))
    };
    let backdrop_url = if card.backdrop_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", card.backdrop_hash))
    };
    let src = source
        .filter(|s| !s.is_empty())
        .map_or(Value::Null, |s| Value::String(s.to_owned()));
    map.insert("posterUrl".to_owned(), poster_url);
    map.insert("backdropUrl".to_owned(), backdrop_url);
    map.insert("source".to_owned(), src);
    Value::Object(map)
}

/// Serializes a [`MetaDetail`] with computed `backdropUrl` and `source`.
pub fn serialize_detail(detail: &MetaDetail, source: Option<&str>) -> Value {
    let mut map = match serde_json::to_value(detail) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let backdrop_url = if detail.backdrop_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", detail.backdrop_hash))
    };
    let src = source
        .filter(|s| !s.is_empty())
        .map_or(Value::Null, |s| Value::String(s.to_owned()));
    map.insert("backdropUrl".to_owned(), backdrop_url);
    map.insert("source".to_owned(), src);
    Value::Object(map)
}

fn serialize_search_hit(item: &MetaSearchHit) -> Value {
    let mut map = match serde_json::to_value(item) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let poster_url = if item.hit.poster_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", item.hit.poster_hash))
    };
    map.insert("posterUrl".to_owned(), poster_url);
    Value::Object(map)
}

fn serialize_list(item: MetaListWithCards) -> Value {
    let mut map = match serde_json::to_value(&item.list) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let cards: Vec<Value> = item
        .cards
        .iter()
        .map(|c| {
            let src = if c.source.is_empty() {
                item.source.as_str()
            } else {
                c.source.as_str()
            };
            serialize_card(&c.card, Some(src))
        })
        .collect();
    map.insert("cards".to_owned(), Value::Array(cards));
    map.insert(
        "source".to_owned(),
        if item.source.is_empty() {
            Value::Null
        } else {
            Value::String(item.source)
        },
    );
    Value::Object(map)
}

fn sources_payload(
    meta: Option<&MetaStore>,
    private_routing: bool,
    fallback_p2p_only: bool,
    added: Option<MetaSourceInfo>,
) -> Map<String, Value> {
    let fail_closed = is_clearnet_meta_blocked(private_routing, meta, fallback_p2p_only);
    let mut out = Map::new();
    if let Some(src) = added {
        out.insert(
            "source".to_owned(),
            serde_json::to_value(src).unwrap_or(Value::Null),
        );
    }
    let sources = meta.map_or_else(Vec::new, MetaStore::list_sources);
    out.insert(
        "sources".to_owned(),
        serde_json::to_value(sources).unwrap_or_else(|_| Value::Array(Vec::new())),
    );
    out.insert("p2pOnlyMetadata".to_owned(), Value::Bool(fail_closed));
    out.insert(
        "seedFullMetadata".to_owned(),
        Value::Bool(meta.is_some_and(MetaStore::seed_full)),
    );
    out.insert("privateRouting".to_owned(), Value::Bool(private_routing));
    out.insert("failClosed".to_owned(), Value::Bool(fail_closed));
    out.insert(
        "peerMesh".to_owned(),
        meta.map_or(Value::Null, |m| {
            serde_json::to_value(m.peer_stats()).unwrap_or(Value::Null)
        }),
    );
    out
}

/// Handles `GET` and `HEAD /v1/art/<64hex>`. Returns `None` when the request path does not start
/// with `/v1/art/` or uses another HTTP method.
pub async fn handle_art_request(
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    meta: Option<&Arc<MetaStore>>,
) -> Option<Response<Body>> {
    if !matches!(*method, Method::GET | Method::HEAD) {
        return None;
    }
    let tail = path.strip_prefix("/v1/art/")?;
    if !is_lower_hex64(tail) {
        return Some(json_error_cors(
            StatusCode::BAD_REQUEST,
            "Invalid artwork hash",
        ));
    }
    let art = match meta {
        Some(store) => store.get_art(tail).await,
        None => None,
    };
    let Some(art) = art.filter(|a| !a.bytes.is_empty()) else {
        return Some(not_found_cors());
    };
    Some(build_art_response(
        method,
        tail,
        art.bytes,
        &art.mime,
        headers.get(header::IF_NONE_MATCH),
    ))
}

/// The art hash that the card of an IMDb title names for `kind`; empty when there is none.
///
/// A `local` read uses only the records that this device holds and never waits for a peer.
/// The card wire format has no logo hash, so a logo is found only through a caller's hash hint.
pub async fn title_art_hash(meta: Option<&MetaStore>, kind: Art, tt: &str, local: bool) -> String {
    let Some(meta) = meta else {
        return String::new();
    };
    if !crate::art::is_imdb_id(tt) {
        return String::new();
    }
    let id = format!("imdb:{tt}");
    let card = if local {
        meta.get_local_card(&id).await
    } else {
        meta.get_card(&id).await
    }
    .map(|hit| hit.card);
    let mut hash = match (kind, &card) {
        (Art::Poster, Some(card)) => card.poster_hash.clone(),
        (Art::Backdrop, Some(card)) => card.backdrop_hash.clone(),
        _ => String::new(),
    };
    if kind == Art::Backdrop && hash.is_empty() {
        let detail = if local {
            meta.get_local_detail(&id).await
        } else {
            meta.get_detail(&id).await
        };
        if let Some(detail) = detail {
            hash = detail.detail.backdrop_hash;
        }
    }
    if kind == Art::Backdrop
        && hash.is_empty()
        && let Some(card) = &card
    {
        hash = card.poster_hash.clone();
    }
    if is_lower_hex64(&hash) {
        hash
    } else {
        String::new()
    }
}

async fn art_by_hash(meta: &MetaStore, hash: &str, local: bool) -> Option<ResolvedArt> {
    if hash.is_empty() {
        return None;
    }
    let art = if local {
        meta.get_local_art(hash).await.ok().flatten()
    } else {
        meta.get_art(hash).await
    };
    let mut art = art.filter(|art| !art.bytes.is_empty())?;
    art.hash = hash.to_owned();
    Some(art)
}

/// The P2P art of an IMDb title: the bytes behind `hint` when it is a valid hash, else the bytes
/// behind the hash that the title's card names.
///
/// A `local` read uses only what this device holds, so a route with a clearnet fallback does
/// not wait for a peer.
pub async fn title_art(
    meta: Option<&MetaStore>,
    kind: Art,
    tt: &str,
    local: bool,
    hint: &str,
) -> Option<ResolvedArt> {
    let meta = meta?;
    let hint = if is_lower_hex64(hint) { hint } else { "" };
    if let Some(art) = art_by_hash(meta, hint, local).await {
        return Some(art);
    }
    let card_hash = title_art_hash(Some(meta), kind, tt, local).await;
    if card_hash == hint {
        return None;
    }
    art_by_hash(meta, &card_hash, local).await
}

async fn post_meta_sources(ctx: &MetaRouteCtx<'_>, payload: Value) -> Result<Value, HttpError> {
    if !ctx.has_node {
        return Err(HttpError::new(503, "Node still starting"));
    }
    let meta = ctx
        .meta
        .as_ref()
        .ok_or_else(|| HttpError::new(503, "Metadata subsystem unavailable"))?;

    let spec = payload
        .get("uri")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            payload
                .get("key")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        });
    let p2p_opt = payload.get("p2pOnlyMetadata").and_then(Value::as_bool);
    let seed_opt = payload.get("seedFullMetadata").and_then(Value::as_bool);
    if spec.is_none() && p2p_opt.is_none() && seed_opt.is_none() {
        return Err(HttpError::new(
            400,
            "uri, key, p2pOnlyMetadata, or seedFullMetadata is required",
        ));
    }

    let added = if let Some(spec) = spec {
        let alias = payload.get("alias").and_then(Value::as_str);
        let seed_full = payload.get("seedFull").and_then(Value::as_bool);
        let src = meta
            .add_source_with_options(spec, alias, seed_full)
            .await
            .map_err(|e| HttpError::new(400, e))?;
        Some(src)
    } else {
        None
    };

    if let Some(p2p) = p2p_opt {
        meta.set_p2p_only(p2p);
    }
    if let Some(seed) = seed_opt {
        meta.set_seed_full(seed);
    }
    if let Some(src) = &added
        && let Some(cb) = ctx.on_meta_sources_changed
    {
        let change = MetaSourceChange {
            added: Some(src.key.clone()),
            removed: None,
        };
        cb(meta.list_sources(), change).await?;
    }
    if (p2p_opt.is_some() || seed_opt.is_some())
        && let Some(settings) = ctx.settings
    {
        let mut patch = Map::new();
        if let Some(p2p) = p2p_opt {
            patch.insert("p2pOnlyMetadata".to_owned(), Value::Bool(p2p));
        }
        if let Some(seed) = seed_opt {
            patch.insert("seedFullMetadata".to_owned(), Value::Bool(seed));
        }
        let _ = settings.lock().await.update(&Value::Object(patch));
    }
    (ctx.notify_update)();
    Ok(Value::Object(sources_payload(
        Some(meta),
        ctx.private_routing,
        ctx.fallback_p2p_only(),
        added,
    )))
}

async fn delete_meta_source(ctx: &MetaRouteCtx<'_>, raw_key: &str) -> Result<Value, HttpError> {
    if !ctx.has_node {
        return Err(HttpError::new(503, "Node still starting"));
    }
    let meta = ctx
        .meta
        .as_ref()
        .ok_or_else(|| HttpError::new(503, "Metadata subsystem unavailable"))?;
    let key = raw_key.to_ascii_lowercase();
    let removed = meta
        .remove_source(&key)
        .await
        .map_err(|e| HttpError::new(400, e))?;
    let sources = meta.list_sources();
    if let Some(cb) = ctx.on_meta_sources_changed {
        let change = MetaSourceChange {
            added: None,
            removed: Some(key.clone()),
        };
        cb(sources, change).await?;
    }
    if let Some(cb) = ctx.on_meta_source_removed {
        cb(key).await;
    }
    (ctx.notify_update)();
    let mut out = Map::new();
    out.insert("removed".to_owned(), Value::Bool(removed));
    out.extend(sources_payload(
        Some(meta),
        ctx.private_routing,
        ctx.fallback_p2p_only(),
        None,
    ));
    Ok(Value::Object(out))
}

fn serialize_segments(resp: SegmentsResponse) -> Result<Value, HttpError> {
    serde_json::to_value(resp)
        .map_err(|e| HttpError::new(500, format!("Serialize segments response: {e}")))
}

async fn resolve_cold_segments_leader(
    ctx: &MetaRouteCtx<'_>,
    query: &SegmentsQuery,
    cfg: &IntroDbConfig,
    p2p_only_flight: bool,
) -> CoalescedSegments {
    if let Some(meta) = &ctx.meta {
        if let Some(local) = meta.local_get_segments(query) {
            let source = if local.has_any_data() {
                SegmentsSource::P2p
            } else {
                SegmentsSource::None
            };
            return CoalescedSegments {
                source,
                data: local.data(),
            };
        }
        if let Some(peer) = meta.query_peer_segments(query).await
            && peer.has_any_data()
        {
            return CoalescedSegments {
                source: SegmentsSource::P2p,
                data: peer.data(),
            };
        }
    }

    if p2p_only_flight
        || is_effective_p2p_only_metadata(ctx.meta.as_deref(), ctx.p2p_only_fn, ctx.settings).await
    {
        return CoalescedSegments {
            source: SegmentsSource::None,
            data: SegmentsData::default(),
        };
    }

    let key = query.cache_key();
    let coord = ctx.segments_coordinator;
    if coord.is_in_transient_backoff(&key) {
        return CoalescedSegments {
            source: SegmentsSource::None,
            data: SegmentsData::default(),
        };
    }

    let upstream = fetch_introdb_segments(query, cfg, || {
        is_effective_p2p_only_metadata(ctx.meta.as_deref(), ctx.p2p_only_fn, ctx.settings)
    })
    .await;

    if upstream.found {
        coord.clear_transient_failure(&key);
        if let Some(meta) = &ctx.meta {
            let _ = meta.put_segments(query, &upstream.data);
        }
        return CoalescedSegments {
            source: SegmentsSource::Introdb,
            data: upstream.data,
        };
    }
    if upstream.cache_negative {
        coord.clear_transient_failure(&key);
        if let Some(meta) = &ctx.meta {
            let _ = meta.put_segments(query, &SegmentsData::default());
        }
        return CoalescedSegments {
            source: SegmentsSource::None,
            data: SegmentsData::default(),
        };
    }
    if !upstream.blocked_by_privacy {
        coord.record_transient_failure(&key, cfg.transient_retry_delay);
    }
    CoalescedSegments {
        source: SegmentsSource::None,
        data: SegmentsData::default(),
    }
}

async fn handle_meta_segments(ctx: &MetaRouteCtx<'_>) -> Result<Value, HttpError> {
    let imdb_id = query_param(ctx.url, "imdbId").or_else(|| query_param(ctx.url, "imdb_id"));
    let season = query_param(ctx.url, "season");
    let episode = query_param(ctx.url, "episode");
    let is_movie = query_param(ctx.url, "isMovie").or_else(|| query_param(ctx.url, "is_movie"));
    let query = parse_segments_query(
        imdb_id.as_deref(),
        season.as_deref(),
        episode.as_deref(),
        is_movie.as_deref(),
    )
    .map_err(|msg| HttpError::new(400, msg))?;

    // Fast path: local disk cache hit requires no mesh or upstream I/O.
    if let Some(meta) = &ctx.meta
        && let Some(local) = meta.local_get_segments(&query)
    {
        let source = if local.has_any_data() {
            SegmentsSource::P2p
        } else {
            SegmentsSource::None
        };
        return serialize_segments(SegmentsResponse::from_data(&query, source, local.data()));
    }

    let p2p_only_now =
        is_effective_p2p_only_metadata(ctx.meta.as_deref(), ctx.p2p_only_fn, ctx.settings).await;
    let cache_key = query.cache_key();
    let flight_key = if p2p_only_now {
        format!("p2p:{cache_key}")
    } else {
        format!("full:{cache_key}")
    };

    let default_cfg = IntroDbConfig::default();
    let cfg = ctx.introdb.unwrap_or(&default_cfg);
    let outcome = match ctx.segments_coordinator.begin_or_join(&flight_key) {
        FlightSlot::Waiter(rx) => {
            // Cover both the 3s peer-mesh window and the upstream timeout.
            let wait_limit = cfg.timeout.saturating_add(Duration::from_secs(5));
            await_coalesced(rx, wait_limit)
                .await
                .unwrap_or(CoalescedSegments {
                    source: SegmentsSource::None,
                    data: SegmentsData::default(),
                })
        }
        FlightSlot::Leader(leader) => {
            let res = resolve_cold_segments_leader(ctx, &query, cfg, p2p_only_now).await;
            leader.finish(res.clone());
            res
        }
    };

    serialize_segments(SegmentsResponse::from_data(
        &query,
        outcome.source,
        outcome.data,
    ))
}

async fn handle_meta_read(ctx: &MetaRouteCtx<'_>, path: &str) -> Result<Option<Value>, HttpError> {
    if path == "/v1/meta/segments" {
        return handle_meta_segments(ctx).await.map(Some);
    }
    if path == "/v1/meta/search" {
        let kind = query_param(ctx.url, "kind")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        let q = query_param(ctx.url, "q").unwrap_or_default();
        let limit = query_param(ctx.url, "limit")
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|n| n.is_finite() && *n > 0.0)
            .map_or(20, |n| (n.floor() as usize).clamp(1, 64));
        let list = match &ctx.meta {
            Some(meta) => {
                meta.search(&q, (!kind.is_empty()).then_some(kind.as_str()), limit)
                    .await
            }
            None => Vec::new(),
        };
        let first_source = list
            .first()
            .filter(|h| !h.source.is_empty())
            .map_or(Value::Null, |h| Value::String(h.source.clone()));
        let hits: Vec<Value> = list.iter().map(serialize_search_hit).collect();
        return Ok(Some(json!({ "hits": hits, "source": first_source })));
    }
    if let Some(raw) = path
        .strip_prefix("/v1/meta/card/")
        .filter(|s| !s.is_empty())
    {
        let decoded = decode_part(raw, "metadata id")?;
        let (Some(id), Some(meta)) = (canonical_meta_id(&decoded), &ctx.meta) else {
            return Ok(None);
        };
        let Some(card) = meta.get_card(&id).await else {
            return Ok(None);
        };
        return Ok(Some(serialize_card(&card.card, Some(&card.source))));
    }
    if let Some(raw) = path
        .strip_prefix("/v1/meta/detail/")
        .filter(|s| !s.is_empty())
    {
        let decoded = decode_part(raw, "metadata id")?;
        let (Some(id), Some(meta)) = (canonical_meta_id(&decoded), &ctx.meta) else {
            return Ok(None);
        };
        let Some(detail) = meta.get_detail(&id).await else {
            return Ok(None);
        };
        return Ok(Some(serialize_detail(&detail.detail, Some(&detail.source))));
    }
    if let Some(rest) = path.strip_prefix("/v1/meta/list/")
        && let Some((raw_kind, raw_slug)) = rest.split_once('/')
    {
        let kind = decode_part(raw_kind, "metadata kind")?
            .trim()
            .to_ascii_lowercase();
        let slug = decode_part(raw_slug, "metadata slug")?
            .trim()
            .to_ascii_lowercase();
        if kind.is_empty() || slug.is_empty() {
            return Ok(None);
        }
        let Some(meta) = &ctx.meta else {
            return Ok(None);
        };
        let Some(list) = meta.get_list_with_cards(&kind, &slug).await else {
            return Ok(None);
        };
        return Ok(Some(serialize_list(list)));
    }
    Ok(None)
}

fn decode_opt_art_base64(raw: Option<&Value>, label: &str) -> Result<Option<Vec<u8>>, HttpError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(text) = val.as_str() else {
        return Err(HttpError::new(
            400,
            format!("{label} must be a base64 string"),
        ));
    };
    let clean: String = text.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    if clean.is_empty() {
        return Ok(None);
    }
    if clean.len() > MAX_BASE64_ART_CHARS {
        return Err(HttpError::new(413, format!("{label} exceeds size limit")));
    }
    let bytes = base64_decode(&clean)
        .ok_or_else(|| HttpError::new(400, format!("Invalid base64 in {label}")))?;
    if bytes.is_empty() {
        return Err(HttpError::new(400, format!("Empty {label}")));
    }
    Ok(Some(bytes))
}

/// The `detail` object of a `POST /v1/meta/cache` body.
fn cache_detail_input(detail: &Map<String, Value>) -> Result<CacheLocalDetailInput, HttpError> {
    let invalid = |_| HttpError::new(400, "Invalid metadata detail");
    let text = |name: &str| {
        detail
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let list = |name: &str| -> Vec<String> {
        detail
            .get(name)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    };
    let items = match detail.get("items") {
        Some(items @ Value::Array(_)) => {
            Vec::<MetaDetailItem>::deserialize(items).map_err(invalid)?
        }
        _ => Vec::new(),
    };
    let external_ids = match detail.get("externalIds") {
        Some(ids @ Value::Array(_)) => Vec::<MetaExternalId>::deserialize(ids).map_err(invalid)?,
        _ => Vec::new(),
    };
    Ok(CacheLocalDetailInput {
        synopsis: text("synopsis"),
        cast: list("cast"),
        directors: list("directors"),
        tags: list("tags"),
        items,
        external_ids,
        backdrop_hash: text("backdropHash"),
    })
}

fn post_meta_cache(ctx: &MetaRouteCtx<'_>, payload: Value) -> Result<Value, HttpError> {
    if !ctx.has_node {
        return Err(HttpError::new(503, "Node still starting"));
    }
    let meta = ctx
        .meta
        .as_ref()
        .ok_or_else(|| HttpError::new(503, "Metadata subsystem unavailable"))?;
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if id.is_empty() {
        return Err(HttpError::new(400, "id is required"));
    }
    let poster_bytes = decode_opt_art_base64(payload.get("posterBase64"), "posterBase64")?;
    let backdrop_bytes = decode_opt_art_base64(payload.get("backdropBase64"), "backdropBase64")?;
    let title = payload
        .get("title")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let has_title = title.as_deref().is_some_and(|t| !t.trim().is_empty());
    let detail = payload
        .get("detail")
        .and_then(Value::as_object)
        .map(cache_detail_input)
        .transpose()?;
    if poster_bytes.is_none() && backdrop_bytes.is_none() && !has_title && detail.is_none() {
        return Err(HttpError::new(
            400,
            "posterBase64, backdropBase64, title, or detail is required",
        ));
    }
    let year = payload
        .get("year")
        .and_then(Value::as_u64)
        .and_then(|n| u16::try_from(n).ok());
    let rating_x10 = payload
        .get("ratingX10")
        .and_then(Value::as_u64)
        .and_then(|n| u16::try_from(n).ok());
    let runtime_min = payload
        .get("runtimeMin")
        .and_then(Value::as_u64)
        .and_then(|n| u16::try_from(n).ok());
    let genres = payload.get("genres").and_then(Value::as_array).map(|arr| {
        arr.iter()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>()
    });
    let res = meta
        .cache_local(CacheLocalMetaInput {
            id: id.to_owned(),
            kind: payload
                .get("kind")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            title,
            subtitle: payload
                .get("subtitle")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            year,
            rating_x10,
            runtime_min,
            genres,
            poster_bytes,
            backdrop_bytes,
            detail,
        })
        .map_err(|(status, msg)| HttpError::new(status, msg))?;

    let poster_url = if res.poster_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", res.poster_hash))
    };
    let backdrop_url = if res.backdrop_hash.is_empty() {
        Value::Null
    } else {
        Value::String(format!("/v1/art/{}", res.backdrop_hash))
    };
    let mut out = json!({
        "cached": res.cached,
        "id": res.id,
        "posterHash": res.poster_hash,
        "posterUrl": poster_url,
        "backdropHash": res.backdrop_hash,
        "backdropUrl": backdrop_url,
        "card": res
            .card
            .as_ref()
            .map_or(Value::Null, |card| serialize_card(card, Some("local-cache"))),
    });
    if let Some(detail) = &res.detail {
        out["detail"] = serialize_detail(detail, Some("local-cache"));
    }
    Ok(out)
}

/// Dispatches `/v1/meta/*` JSON API routes.
///
/// Owner authorization for `/v1/meta/sources*` and `POST /v1/meta/cache` is enforced by
/// [`crate::http::Api`] before calling this function.
pub async fn handle_meta_api_route(
    ctx: &MetaRouteCtx<'_>,
    body: Option<Value>,
) -> Result<Option<Value>, HttpError> {
    let path = ctx.url.path();
    if !path.starts_with("/v1/meta/") {
        return Ok(None);
    }
    if *ctx.method == Method::GET && path == "/v1/meta/sources" {
        return Ok(Some(Value::Object(sources_payload(
            ctx.meta.as_deref(),
            ctx.private_routing,
            ctx.fallback_p2p_only(),
            None,
        ))));
    }
    if *ctx.method == Method::POST && path == "/v1/meta/sources" {
        let payload = body.unwrap_or_else(|| Value::Object(Map::new()));
        return post_meta_sources(ctx, payload).await.map(Some);
    }
    if *ctx.method == Method::POST && path == "/v1/meta/cache" {
        let payload = body.unwrap_or_else(|| Value::Object(Map::new()));
        return post_meta_cache(ctx, payload).map(Some);
    }
    if *ctx.method == Method::DELETE
        && let Some(raw_key) = path.strip_prefix("/v1/meta/sources/")
        && is_hex64_ci(raw_key)
    {
        return delete_meta_source(ctx, raw_key).await.map(Some);
    }
    if *ctx.method == Method::GET {
        return handle_meta_read(ctx, path).await;
    }
    Ok(None)
}
