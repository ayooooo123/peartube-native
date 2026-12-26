//! Unified movie & series catalog discovery and metadata details (`src/external/catalog.js`).
//!
//! Checks PearTube P2P metadata mesh (`ExternalMeta`) first, then Cinemeta, strictly honoring
//! `p2pOnlyMetadata` and `privateRouting`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, watch};

use crate::art::{CINEMETA_URL, is_imdb_id};
use crate::meta_wire::{MetaCard, MetaDetail, MetaDetailItem, MetaExternalId, MetaIndexHit};
use crate::node::api::{Entry, SearchOptions};
use crate::node::meta_helpers::{CacheLocalDetailInput, CacheLocalMetaInput};
use crate::protocol::{encode_uri_component, js_number, js_trim, truncate_utf16};

use super::http_client::{HttpFetchOptions, http_fetch_bytes, http_json};
use super::similar_score::truthy;
use super::{ExternalError, ExternalMeta, ExternalNode, ExternalSettings, NodeGetter, lock};

const CATALOG_TTL: Duration = Duration::from_secs(10 * 60);
const DETAIL_TTL: Duration = Duration::from_secs(15 * 60);
/// Library badges come from the last listing of the node's library, refreshed in the background
/// once it is this old. A listing walks every followed channel, and an unreachable one holds it up.
const LIBRARY_INDEX_TTL: Duration = Duration::from_secs(5);
/// With no listing yet, results wait this long for the first one, then go out without badges.
const LIBRARY_INDEX_GRACE: Duration = Duration::from_millis(250);
const MAX_CATALOG_CACHE: usize = 128;
const MAX_DETAIL_CACHE: usize = 256;
const MAX_BROWSE_ITEMS: usize = 60;
/// The largest picture that an art write-through keeps.
const MAX_WRITE_THROUGH_ART_BYTES: usize = 256 * 1024;
const ART_WRITE_THROUGH_TIMEOUT_MS: u64 = 5_000;
const MAX_ART_WRITEBACK_SEEN: usize = 512;
const MAX_WIRE_DETAIL_ITEMS: usize = 512;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CatalogBrowseQuery {
    #[serde(rename = "type")]
    pub media_type: String,
    pub list: String,
    pub genre: String,
    pub query: String,
    pub skip: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogItem {
    pub imdb_id: String,
    pub id: String,
    #[serde(rename = "type")]
    pub media_type: String,
    pub title: String,
    pub year: Option<u32>,
    pub rating: String,
    pub runtime: String,
    pub genres: Vec<String>,
    pub description: String,
    pub poster: String,
    pub backdrop: String,
    pub in_library: bool,
    pub saved_locally: bool,
    pub library_copies: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogBrowseResponse {
    pub items: Vec<CatalogItem>,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogEpisode {
    pub season: u32,
    pub episode: u32,
    pub title: String,
    pub overview: String,
    pub released: String,
    pub thumbnail: String,
    pub id: String,
    pub in_library: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TitleDetailResponse {
    pub imdb_id: String,
    pub id: String,
    #[serde(rename = "type")]
    pub media_type: String,
    pub title: String,
    pub year: Option<u32>,
    pub rating: String,
    pub runtime: String,
    pub genres: Vec<String>,
    pub description: String,
    pub cast: Vec<String>,
    pub director: Vec<String>,
    pub poster: String,
    pub backdrop: String,
    pub source: String,
    pub in_library: bool,
    pub saved_locally: bool,
    pub library_copies: usize,
    pub episodes: Vec<CatalogEpisode>,
}

#[derive(Clone)]
struct CachedBrowse {
    items: Vec<CatalogItem>,
    source: String,
    at: Instant,
}

#[derive(Clone)]
struct CachedDetail {
    meta: RawTitleMeta,
    source: String,
    at: Instant,
}

#[derive(Clone)]
struct RawTitleMeta {
    imdb_id: String,
    id: String,
    media_type: String,
    title: String,
    year: Option<u32>,
    rating: String,
    runtime: String,
    genres: Vec<String>,
    description: String,
    cast: Vec<String>,
    director: Vec<String>,
    poster: String,
    backdrop: String,
    episodes: Vec<RawEpisode>,
}

#[derive(Clone)]
struct RawEpisode {
    season: u32,
    episode: u32,
    title: String,
    overview: String,
    released: String,
    thumbnail: String,
}

#[derive(Default, Clone)]
struct LibraryBucket {
    count: usize,
    saved: bool,
    episodes: HashSet<String>,
}

pub(super) fn extract_year(text: &str) -> Option<u32> {
    let bytes = text.as_bytes();
    if bytes.len() < 4 {
        return None;
    }
    for i in 0..=bytes.len() - 4 {
        let lead = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        let trail = i + 4 == bytes.len() || !bytes[i + 4].is_ascii_alphanumeric();
        if lead
            && trail
            && let Some(chunk) = bytes.get(i..i + 4)
            && chunk.iter().all(|b| b.is_ascii_digit())
            && ((chunk[0] == b'1' && chunk[1] == b'9') || (chunk[0] == b'2' && chunk[1] == b'0'))
            && let Ok(s) = std::str::from_utf8(chunk)
            && let Ok(y) = s.parse::<u32>()
        {
            return Some(y);
        }
    }
    None
}

fn value_string(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn normalize_catalog_item(m: &Value, fallback_type: &str) -> Option<CatalogItem> {
    let raw_id = m
        .get("imdb_id")
        .or_else(|| m.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let imdb_id = js_trim(raw_id);
    if !is_imdb_id(imdb_id) {
        return None;
    }
    let m_type = m.get("type").and_then(Value::as_str).unwrap_or("");
    let media_type = if m_type == "series"
        || (m_type.is_empty() && fallback_type == "series")
        || fallback_type == "series" && m_type != "movie"
    {
        "series"
    } else {
        "movie"
    };
    let year_src = m
        .get("releaseInfo")
        .or_else(|| m.get("year"))
        .map(|v| value_string(Some(v)))
        .unwrap_or_default();
    let title_raw = m
        .get("name")
        .or_else(|| m.get("title"))
        .and_then(Value::as_str)
        .unwrap_or(imdb_id);
    let title = js_trim(title_raw);
    let title = if title.is_empty() {
        imdb_id.to_owned()
    } else {
        title.to_owned()
    };
    let rating = m
        .get("imdbRating")
        .filter(|v| !v.is_null() && v.as_str() != Some(""))
        .map(|v| value_string(Some(v)))
        .unwrap_or_default();
    let runtime = m
        .get("runtime")
        .filter(|v| !v.is_null() && v.as_str() != Some(""))
        .map(|v| value_string(Some(v)))
        .unwrap_or_default();
    let genres = m
        .get("genres")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|v| value_string(Some(v)))
                .filter(|s| !s.is_empty())
                .take(6)
                .collect()
        })
        .unwrap_or_default();
    let description = m
        .get("description")
        .and_then(Value::as_str)
        .map(|s| truncate_utf16(s, 1200))
        .unwrap_or_default();
    let poster = m
        .get("poster")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/v1/poster/{imdb_id}"));
    let backdrop = m
        .get("background")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/v1/backdrop/{imdb_id}"));

    Some(CatalogItem {
        imdb_id: imdb_id.to_owned(),
        id: format!("imdb:{imdb_id}"),
        media_type: media_type.to_owned(),
        title,
        year: extract_year(&year_src),
        rating,
        runtime,
        genres,
        description,
        poster,
        backdrop,
        in_library: false,
        saved_locally: false,
        library_copies: 0,
    })
}

fn normalize_episodes(videos: Option<&Value>) -> Vec<RawEpisode> {
    let Some(arr) = videos.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for v in arr {
        let Some(season) = v
            .get("season")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
        else {
            continue;
        };
        let Some(episode) = v
            .get("episode")
            .or_else(|| v.get("number"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&e| e >= 1)
        else {
            continue;
        };
        let title = v
            .get("name")
            .or_else(|| v.get("title"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Episode {episode}"));
        let overview = v
            .get("overview")
            .or_else(|| v.get("description"))
            .and_then(Value::as_str)
            .map(|s| truncate_utf16(s, 600))
            .unwrap_or_default();
        let released = v
            .get("released")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let thumbnail = v
            .get("thumbnail")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        out.push(RawEpisode {
            season,
            episode,
            title,
            overview,
            released,
            thumbnail,
        });
    }
    out.sort_by(|a, b| a.season.cmp(&b.season).then(a.episode.cmp(&b.episode)));
    out
}

/// One Cinemeta `meta/<type>/<id>.json` reply, as a title lookup counts it (the app's `titleDetail`).
enum TitleReply<'a> {
    /// A meta object with a name.
    Meta(&'a Value),
    /// Cinemeta does not know the title: `404`, or `200` with `{}`, `{ "meta": null }` or a meta without a name.
    Miss,
    /// Not an answer about the title: another status, a body that is not a JSON object, an error envelope, or
    /// a meta that is not an object. The text names the reason in the `502`.
    Failed(String),
}

fn title_reply(status: u16, data: Option<&Value>) -> TitleReply<'_> {
    if status == 404 {
        return TitleReply::Miss;
    }
    let Some(reply) = data.and_then(Value::as_object).filter(|_| status == 200) else {
        let shape = if data.is_some_and(truthy) {
            "not a JSON object"
        } else {
            "no JSON body"
        };
        return TitleReply::Failed(format!("HTTP {status}, {shape}"));
    };
    if let Some(error) = reply.get("error").filter(|error| !error.is_null()) {
        return TitleReply::Failed(format!("error reply: {}", json_head(error)));
    }
    let Some(meta) = reply.get("meta") else {
        return if reply.is_empty() {
            TitleReply::Miss
        } else {
            TitleReply::Failed(format!("malformed reply: {}", json_head(reply)))
        };
    };
    if meta.is_null() {
        return TitleReply::Miss;
    }
    if !meta.is_object() {
        return TitleReply::Failed("malformed reply: meta is not an object".to_owned());
    }
    let named = meta
        .get("name")
        .and_then(Value::as_str)
        .is_some_and(|name| !name.is_empty());
    if named {
        TitleReply::Meta(meta)
    } else {
        TitleReply::Miss
    }
}

/// `JSON.stringify(value).slice(0, 120)`: the start of a reply, for an error text.
fn json_head(value: &impl Serialize) -> String {
    truncate_utf16(&serde_json::to_string(value).unwrap_or_default(), 120)
}

fn parse_library_entry_id(id: &str) -> Option<(String, Option<String>)> {
    let lower = id.to_ascii_lowercase();
    let rest = lower.strip_prefix("imdb:")?;
    let mut parts = rest.split(':');
    let tt = parts.next()?;
    if !is_imdb_id(tt) {
        return None;
    }
    let ep_tag = parts.next().and_then(|seg| {
        let b = seg.as_bytes();
        if b.len() == 6
            && b[0] == b's'
            && b[1].is_ascii_digit()
            && b[2].is_ascii_digit()
            && b[3] == b'e'
            && b[4].is_ascii_digit()
            && b[5].is_ascii_digit()
        {
            Some(seg.to_owned())
        } else {
            None
        }
    });
    Some((tt.to_owned(), ep_tag))
}

fn library_index(entries: &[Entry]) -> HashMap<String, LibraryBucket> {
    let mut by_imdb: HashMap<String, LibraryBucket> = HashMap::new();
    for e in entries {
        let Some((tt, ep_tag)) = parse_library_entry_id(&e.id) else {
            continue;
        };
        let bucket = by_imdb.entry(tt).or_default();
        bucket.count += 1;
        if e.local || (e.size > 0 && e.cached_bytes >= e.size) {
            bucket.saved = true;
        }
        if let Some(tag) = ep_tag {
            bucket.episodes.insert(tag);
        }
    }
    by_imdb
}

type LibraryIndex = Arc<HashMap<String, LibraryBucket>>;

struct CachedLibraryIndex {
    node_id: usize,
    at: Instant,
    index: LibraryIndex,
}

/// A listing of one node's library that runs on its own task; `done` gets its index.
struct LibraryListing {
    node_id: usize,
    started: Instant,
    done: watch::Receiver<Option<LibraryIndex>>,
}

#[derive(Default)]
struct LibraryIndexState {
    cache: Mutex<Option<CachedLibraryIndex>>,
    listing: Mutex<Option<LibraryListing>>,
}

async fn listed(mut done: watch::Receiver<Option<LibraryIndex>>) -> LibraryIndex {
    done.wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|index| index.clone())
        .unwrap_or_default()
}

type BrowseInflightResult = Result<(Vec<CatalogItem>, String), String>;

struct BrowseInflightGuard<'a> {
    inflight: &'a Mutex<HashMap<String, broadcast::Sender<BrowseInflightResult>>>,
    key: String,
    armed: bool,
}

impl Drop for BrowseInflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            lock(self.inflight).remove(&self.key);
        }
    }
}

/// `isClearnetBlocked`: Private Routing and P2P-only metadata allow no clearnet metadata
/// request.
pub(super) fn clearnet_blocked(
    node: Option<&dyn ExternalNode>,
    settings: &dyn ExternalSettings,
) -> bool {
    node.is_some_and(|n| n.private_routing())
        || node
            .and_then(|n| n.meta())
            .map_or_else(|| settings.p2p_only_metadata(), |m| m.p2p_only())
}

/// The stable identity of a node across fresh wrapper allocations.
fn node_identity(node: &dyn ExternalNode) -> usize {
    node.identity()
}

/// `parseRatingX10`: a rating like `8.7` in tenths (0 to 100). 0 when it is no positive number.
fn parse_rating_x10(raw: &str) -> u16 {
    let n = js_number(raw);
    if n.is_finite() && n > 0.0 {
        (n * 10.0 + 0.5).floor().clamp(0.0, 100.0) as u16
    } else {
        0
    }
}

/// `parseRuntimeMin`: the first run of digits in a runtime like `136 min`, at most 65535.
fn parse_runtime_min(raw: &str) -> u16 {
    raw.bytes()
        .skip_while(|b| !b.is_ascii_digit())
        .take_while(u8::is_ascii_digit)
        .fold(0_u16, |acc, b| {
            acc.saturating_mul(10).saturating_add(u16::from(b - b'0'))
        })
}

/// `^https?://`, in any letter case.
fn is_http_url(url: &str) -> bool {
    ["http://", "https://"].iter().any(|scheme| {
        url.get(..scheme.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
    })
}

/// The card fields that every write-through of a title names.
fn local_card_input(id: &str, media_type: &str, title: &str) -> CacheLocalMetaInput {
    let kind = if media_type == "series" {
        "series"
    } else {
        "movie"
    };
    CacheLocalMetaInput {
        id: id.to_owned(),
        kind: Some(kind.to_owned()),
        title: Some(title.to_owned()),
        ..CacheLocalMetaInput::default()
    }
}

/// `writeThroughCard`: keeps the card of a browsed title in the node's own metadata cache, so
/// peers can get it over P2P. A failed write does not fail the browse.
fn write_through_card(store: &dyn ExternalMeta, item: &CatalogItem) {
    if item.id.is_empty() || item.title.is_empty() {
        return;
    }
    let _ = store.cache_local(CacheLocalMetaInput {
        year: item.year.and_then(|year| u16::try_from(year).ok()),
        rating_x10: Some(parse_rating_x10(&item.rating)),
        runtime_min: Some(parse_runtime_min(&item.runtime)),
        genres: Some(item.genres.clone()),
        ..local_card_input(&item.id, &item.media_type, &item.title)
    });
}

/// `toWireDetailItems`: the episodes of a title as detail items. `None` when a season or an
/// episode number does not fit the wire format.
fn wire_detail_items(imdb_id: &str, episodes: &[RawEpisode]) -> Option<Vec<MetaDetailItem>> {
    episodes
        .iter()
        .take(MAX_WIRE_DETAIL_ITEMS)
        .map(|ep| {
            Some(MetaDetailItem {
                label: if ep.title.is_empty() {
                    format!("Episode {}", ep.episode)
                } else {
                    ep.title.clone()
                },
                sub_id: format!("imdb:{imdb_id}:s{:02}e{:02}", ep.season, ep.episode),
                season: u16::try_from(ep.season).ok()?,
                number: u16::try_from(ep.episode).ok()?,
                runtime_min: 0,
            })
        })
        .collect()
}

/// `writeThroughTitle`: keeps the card and the detail of a title that Cinemeta described in
/// the node's own metadata cache. A failed write does not fail the request.
fn write_through_title(store: &dyn ExternalMeta, meta: &RawTitleMeta) {
    if meta.id.is_empty() || meta.title.is_empty() {
        return;
    }
    let Some(items) = wire_detail_items(&meta.imdb_id, &meta.episodes) else {
        return;
    };
    let _ = store.cache_local(CacheLocalMetaInput {
        year: meta.year.and_then(|year| u16::try_from(year).ok()),
        rating_x10: Some(parse_rating_x10(&meta.rating)),
        runtime_min: Some(parse_runtime_min(&meta.runtime)),
        genres: Some(meta.genres.clone()),
        detail: Some(CacheLocalDetailInput {
            synopsis: meta.description.clone(),
            cast: meta.cast.clone(),
            directors: meta.director.clone(),
            tags: meta.genres.clone(),
            items,
            external_ids: vec![MetaExternalId {
                key: "imdb".to_owned(),
                value: meta.imdb_id.clone(),
            }],
            backdrop_hash: String::new(),
        }),
        ..local_card_input(&meta.id, &meta.media_type, &meta.title)
    });
}

/// A browse card from a peer search hit. A hit without an IMDb id has no title page.
fn peer_catalog_item(hit: &MetaIndexHit, media_type: &str) -> Option<CatalogItem> {
    let imdb_id = hit.id.strip_prefix("imdb:").filter(|id| is_imdb_id(id))?;
    let poster = if hit.poster_hash.is_empty() {
        format!("/v1/poster/{imdb_id}")
    } else {
        format!("/v1/art/{}", hit.poster_hash)
    };
    Some(CatalogItem {
        imdb_id: imdb_id.to_owned(),
        id: format!("imdb:{imdb_id}"),
        media_type: media_type.to_owned(),
        title: if hit.title.is_empty() {
            imdb_id.to_owned()
        } else {
            hit.title.clone()
        },
        year: (hit.year > 0).then_some(u32::from(hit.year)),
        rating: String::new(),
        runtime: String::new(),
        genres: Vec::new(),
        description: hit.subtitle.clone(),
        poster,
        backdrop: format!("/v1/backdrop/{imdb_id}"),
        in_library: false,
        saved_locally: false,
        library_copies: 0,
    })
}

/// The title as the P2P metadata mesh knows it: from its card, its detail, or both.
fn p2p_title_meta(
    imdb_id: &str,
    card: Option<&MetaCard>,
    detail: Option<&MetaDetail>,
) -> RawTitleMeta {
    let art_route = |hash: Option<&String>, fallback: &str| match hash.filter(|h| !h.is_empty()) {
        Some(hash) => format!("/v1/art/{hash}"),
        None => format!("/v1/{fallback}/{imdb_id}"),
    };
    let genres = match card.map(|c| &c.genres).filter(|g| !g.is_empty()) {
        Some(genres) => genres.clone(),
        None => detail.map(|d| d.tags.clone()).unwrap_or_default(),
    };
    let description = detail
        .map(|d| d.synopsis.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| card.map(|c| c.subtitle.as_str()))
        .unwrap_or_default();
    let backdrop_hash = detail
        .map(|d| &d.backdrop_hash)
        .filter(|h| !h.is_empty())
        .or_else(|| card.map(|c| &c.backdrop_hash));
    let mut episodes: Vec<RawEpisode> = detail
        .map(|d| {
            d.items
                .iter()
                .filter(|it| it.number >= 1)
                .map(|it| RawEpisode {
                    season: u32::from(it.season),
                    episode: u32::from(it.number),
                    title: if it.label.is_empty() {
                        format!("Episode {}", it.number)
                    } else {
                        it.label.clone()
                    },
                    overview: String::new(),
                    released: String::new(),
                    thumbnail: String::new(),
                })
                .collect()
        })
        .unwrap_or_default();
    episodes.sort_by(|a, b| a.season.cmp(&b.season).then(a.episode.cmp(&b.episode)));

    let media_type = if card.is_some_and(|c| c.kind == "series") {
        "series"
    } else {
        "movie"
    };
    RawTitleMeta {
        imdb_id: imdb_id.to_owned(),
        id: format!("imdb:{imdb_id}"),
        media_type: media_type.to_owned(),
        title: card
            .map(|c| c.title.as_str())
            .filter(|title| !title.is_empty())
            .unwrap_or(imdb_id)
            .to_owned(),
        year: card.filter(|c| c.year > 0).map(|c| u32::from(c.year)),
        rating: card
            .filter(|c| c.rating_x10 > 0)
            .map(|c| format!("{:.1}", f64::from(c.rating_x10) / 10.0))
            .unwrap_or_default(),
        runtime: card
            .filter(|c| c.runtime_min > 0)
            .map(|c| format!("{} min", c.runtime_min))
            .unwrap_or_default(),
        genres,
        description: description.to_owned(),
        cast: detail.map(|d| d.cast.clone()).unwrap_or_default(),
        director: detail.map(|d| d.directors.clone()).unwrap_or_default(),
        poster: art_route(card.map(|c| &c.poster_hash), "poster"),
        backdrop: art_route(backdrop_hash, "backdrop"),
        episodes,
    }
}

/// The picture of a title that an art write-through fills.
#[derive(Clone, Copy)]
enum ArtSlot {
    Poster,
    Backdrop,
}

impl ArtSlot {
    fn name(self) -> &'static str {
        match self {
            Self::Poster => "poster",
            Self::Backdrop => "backdrop",
        }
    }
}

pub struct CatalogService {
    allow_private: bool,
    catalog_cache: Mutex<HashMap<String, CachedBrowse>>,
    browse_inflight: Mutex<HashMap<String, broadcast::Sender<BrowseInflightResult>>>,
    detail_cache: Mutex<HashMap<String, CachedDetail>>,
    library_index: Arc<LibraryIndexState>,
    /// Serializes listings that run inside the request (a service without a node getter).
    library_index_lock: tokio::sync::Mutex<()>,
    /// `<imdb id>:<slot>` of each picture that a write-through already asked for.
    art_writeback_seen: Mutex<HashSet<String>>,
    /// Tells a late art write-through whether its node is still the open one.
    current_node: Option<NodeGetter>,
    #[cfg(test)]
    art_writeback_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl CatalogService {
    pub fn new(allow_private: bool) -> Self {
        Self {
            allow_private,
            catalog_cache: Mutex::new(HashMap::new()),
            browse_inflight: Mutex::new(HashMap::new()),
            detail_cache: Mutex::new(HashMap::new()),
            library_index: Arc::default(),
            library_index_lock: tokio::sync::Mutex::new(()),
            art_writeback_seen: Mutex::new(HashSet::new()),
            current_node: None,
            #[cfg(test)]
            art_writeback_tasks: Mutex::new(Vec::new()),
        }
    }

    #[cfg(test)]
    fn track_art_writeback(&self, task: tokio::task::JoinHandle<()>) {
        lock(&self.art_writeback_tasks).push(task);
    }

    #[cfg(not(test))]
    fn track_art_writeback(&self, _task: tokio::task::JoinHandle<()>) {}

    #[cfg(test)]
    async fn drain_art_writebacks(&self) -> usize {
        let tasks = std::mem::take(&mut *lock(&self.art_writeback_tasks));
        let count = tasks.len();
        for task in tasks {
            task.await.expect("art writeback task panicked");
        }
        count
    }

    /// Gives the service the host's node getter, so a job that outlives a request can see that
    /// its node was replaced.
    pub fn with_node_getter(mut self, node: NodeGetter) -> Self {
        self.current_node = Some(node);
        self
    }

    fn clearnet_base(
        node: Option<&dyn ExternalNode>,
        settings: &dyn ExternalSettings,
    ) -> Option<String> {
        if clearnet_blocked(node, settings) {
            return None;
        }
        let raw = settings.cinemeta_url();
        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() {
            Some(CINEMETA_URL.to_owned())
        } else {
            Some(trimmed.to_owned())
        }
    }

    fn fresh_library_index(&self, node_id: usize) -> Option<LibraryIndex> {
        lock(&self.library_index.cache)
            .as_ref()
            .filter(|c| c.node_id == node_id && c.at.elapsed() < LIBRARY_INDEX_TTL)
            .map(|c| Arc::clone(&c.index))
    }

    /// Starts the listing of the node that the getter returns now on its own task, or joins the
    /// one that runs. One listing at a time per node; it outlives the request that started it,
    /// so a slow followed channel delays the badges of later searches, never their results.
    /// Returns the listing's index channel and when it started. `None` without a getter, or
    /// when the getter's node is not `node_id`.
    fn library_listing(
        &self,
        node_id: usize,
    ) -> Option<(watch::Receiver<Option<LibraryIndex>>, Instant)> {
        let getter = self.current_node.as_ref()?;
        let mut listing = lock(&self.library_index.listing);
        if let Some(running) = listing
            .as_ref()
            .filter(|l| l.node_id == node_id && l.done.has_changed().is_ok())
        {
            return Some((running.done.clone(), running.started));
        }
        let node = getter().filter(|n| node_identity(n.as_ref()) == node_id)?;
        let (tx, done) = watch::channel(None);
        let started = Instant::now();
        *listing = Some(LibraryListing {
            node_id,
            started,
            done: done.clone(),
        });
        let state = Arc::clone(&self.library_index);
        let ours = done.clone();
        tokio::spawn(async move {
            let index = match node.search(None, SearchOptions::default()).await {
                Ok(entries) => Some(Arc::new(library_index(&entries))),
                // A failed listing must not erase the last good index: leave the cache alone, and
                // clear the listing slot below so a later search lists again.
                Err(_) => None,
            };
            // Whether this listing still owns the node is decided under the listing lock alone,
            // and the cache is written under its own lock afterwards, so the two locks are never
            // nested and the cache -> listing order holds everywhere.
            let current = {
                let mut listing = lock(&state.listing);
                if listing.as_ref().is_some_and(|l| l.done.same_channel(&ours)) {
                    *listing = None;
                    true
                } else {
                    false
                }
            };
            // Only the listing that still owns the node publishes into the cache: a slow listing
            // for a node the caller has already left must not overwrite the index of the node
            // that replaced it.
            if current {
                if let Some(index) = &index {
                    *lock(&state.cache) = Some(CachedLibraryIndex {
                        node_id,
                        at: Instant::now(),
                        index: Arc::clone(index),
                    });
                }
            }
            tx.send_replace(Some(index.unwrap_or_default()));
        });
        Some((done, started))
    }

    /// The node's library index, listed now unless the last listing is fresh. Waits for the
    /// whole listing: title detail marks each episode from it.
    async fn get_library_index(&self, node: Option<&dyn ExternalNode>) -> LibraryIndex {
        let Some(n) = node else {
            return LibraryIndex::default();
        };
        let node_id = node_identity(n);
        if let Some(hit) = self.fresh_library_index(node_id) {
            return hit;
        }
        if let Some((done, _)) = self.library_listing(node_id) {
            return listed(done).await;
        }
        let _refresh_guard = self.library_index_lock.lock().await;
        if let Some(hit) = self.fresh_library_index(node_id) {
            return hit;
        }
        let entries = match n.search(None, SearchOptions::default()).await {
            Ok(entries) => entries,
            // A failed listing must not erase the last good index: leave the cache alone and answer empty.
            Err(_) => return LibraryIndex::default(),
        };
        let idx = Arc::new(library_index(&entries));
        *lock(&self.library_index.cache) = Some(CachedLibraryIndex {
            node_id,
            at: Instant::now(),
            index: Arc::clone(&idx),
        });
        idx
    }

    /// The index for result badges, which never hold results up: the last index answers at
    /// once (a stale one starts a background listing), and without one the results wait for the
    /// first listing until `LIBRARY_INDEX_GRACE` after it started. A listing stuck past that
    /// answers every later search at once, without badges.
    async fn current_library_index(&self, node: Option<&dyn ExternalNode>) -> LibraryIndex {
        let Some(n) = node else {
            return LibraryIndex::default();
        };
        let node_id = node_identity(n);
        let last = lock(&self.library_index.cache)
            .as_ref()
            .filter(|c| c.node_id == node_id)
            .map(|c| (Arc::clone(&c.index), c.at.elapsed() >= LIBRARY_INDEX_TTL));
        if let Some((index, stale)) = last
            && (!stale || self.library_listing(node_id).is_some())
        {
            return index;
        }
        let Some((done, started)) = self.library_listing(node_id) else {
            return tokio::time::timeout(LIBRARY_INDEX_GRACE, self.get_library_index(node))
                .await
                .unwrap_or_default();
        };
        let left = LIBRARY_INDEX_GRACE.saturating_sub(started.elapsed());
        if left.is_zero() {
            return LibraryIndex::default();
        }
        tokio::time::timeout(left, listed(done))
            .await
            .unwrap_or_default()
    }

    pub(super) async fn annotate(
        &self,
        items: Vec<CatalogItem>,
        node: Option<&dyn ExternalNode>,
    ) -> Vec<CatalogItem> {
        let idx = self.current_library_index(node).await;
        items
            .into_iter()
            .map(|mut item| {
                if let Some(hit) = idx.get(&item.imdb_id) {
                    item.in_library = true;
                    item.saved_locally = hit.saved;
                    item.library_copies = hit.count;
                }
                item
            })
            .collect()
    }

    /// `enqueueArtWriteThrough`: loads the poster and the backdrop that the node's card does
    /// not have yet, and keeps them in the node's own metadata cache. Each picture of a title
    /// loads once. The jobs run on their own and end with the time limit of the load.
    fn enqueue_art_write_through(
        &self,
        node: &dyn ExternalNode,
        store: &Arc<dyn ExternalMeta>,
        settings: &dyn ExternalSettings,
        meta: &RawTitleMeta,
        existing: Option<&MetaCard>,
    ) {
        if clearnet_blocked(Some(node), settings) {
            return;
        }
        let slots = [
            (
                ArtSlot::Poster,
                &meta.poster,
                existing.is_some_and(|c| !c.poster_hash.is_empty()),
            ),
            (
                ArtSlot::Backdrop,
                &meta.backdrop,
                existing.is_some_and(|c| !c.backdrop_hash.is_empty()),
            ),
        ];
        for (slot, url, have_hash) in slots {
            if have_hash || !is_http_url(url) {
                continue;
            }
            {
                let mut seen = lock(&self.art_writeback_seen);
                let key = format!("{}:{}", meta.imdb_id, slot.name());
                if seen.contains(&key) {
                    continue;
                }
                if seen.len() >= MAX_ART_WRITEBACK_SEEN {
                    seen.clear();
                }
                seen.insert(key);
            }
            let url = url.clone();
            let store = Arc::clone(store);
            let mut input = local_card_input(&meta.id, &meta.media_type, &meta.title);
            let allow_private = self.allow_private;
            let current_node = self.current_node.clone();
            self.track_art_writeback(tokio::spawn(async move {
                let opts = HttpFetchOptions {
                    timeout_ms: ART_WRITE_THROUGH_TIMEOUT_MS,
                    max_bytes: MAX_WRITE_THROUGH_ART_BYTES,
                    allow_private,
                    ..Default::default()
                };
                let Ok(res) = http_fetch_bytes(&url, opts).await else {
                    return;
                };
                if res.status != 200
                    || res.body.is_empty()
                    || res.body.len() > MAX_WRITE_THROUGH_ART_BYTES
                {
                    return;
                }
                // The node was replaced while the picture loaded: its cache is not the one to
                // fill. Compare the metadata store handle rather than the wrapper address, since
                // production getters construct a fresh `CoreExternalNode` on every call.
                let replaced = current_node.is_some_and(|current| {
                    !current()
                        .and_then(|now| now.meta())
                        .is_some_and(|now_store| Arc::ptr_eq(&now_store, &store))
                });
                if replaced {
                    return;
                }
                match slot {
                    ArtSlot::Poster => input.poster_bytes = Some(res.body),
                    ArtSlot::Backdrop => input.backdrop_bytes = Some(res.body),
                }
                let _ = store.cache_local(input);
            }));
        }
    }

    pub async fn browse(
        &self,
        query: CatalogBrowseQuery,
        node: Option<&dyn ExternalNode>,
        settings: &dyn ExternalSettings,
    ) -> CatalogBrowseResponse {
        let media_type = if query.media_type == "series" {
            "series"
        } else {
            "movie"
        };
        let catalog_id = if query.list == "popular" || query.list.is_empty() {
            "top"
        } else {
            query.list.as_str()
        };
        let key = format!(
            "{media_type}:{catalog_id}:{}:{}:{}",
            query.genre, query.query, query.skip
        );

        enum BrowseMode {
            Hit(Vec<CatalogItem>, String),
            Wait(broadcast::Receiver<BrowseInflightResult>),
            Fetch(broadcast::Sender<BrowseInflightResult>),
        }

        loop {
            // The cache holds Cinemeta answers only, so P2P-only mode must not read it. Checked on
            // every pass: a request that waited on another one's fetch may have to fetch itself,
            // and the user can turn P2P-only on while it waited.
            let Some(base) = Self::clearnet_base(node, settings) else {
                return self.browse_peer_index(&query, media_type, node).await;
            };
            let cached = {
                let guard = lock(&self.catalog_cache);
                guard.get(&key).and_then(|c| {
                    (c.at.elapsed() < CATALOG_TTL).then(|| (c.items.clone(), c.source.clone()))
                })
            };
            if let Some((items, source)) = cached {
                return CatalogBrowseResponse {
                    items: self.annotate(items, node).await,
                    source,
                    note: None,
                    error: None,
                };
            }

            let mode = {
                let mut inflight = lock(&self.browse_inflight);
                let cache_hit = {
                    let guard = lock(&self.catalog_cache);
                    guard.get(&key).and_then(|c| {
                        (c.at.elapsed() < CATALOG_TTL).then(|| (c.items.clone(), c.source.clone()))
                    })
                };
                if let Some((items, source)) = cache_hit {
                    BrowseMode::Hit(items, source)
                } else if let Some(tx) = inflight.get(&key) {
                    BrowseMode::Wait(tx.subscribe())
                } else {
                    let (tx, _) = broadcast::channel(1);
                    inflight.insert(key.clone(), tx.clone());
                    BrowseMode::Fetch(tx)
                }
            };

            match mode {
                BrowseMode::Hit(items, source) => {
                    return CatalogBrowseResponse {
                        items: self.annotate(items, node).await,
                        source,
                        note: None,
                        error: None,
                    };
                }
                BrowseMode::Wait(mut rx) => match rx.recv().await {
                    Ok(Ok((items, source))) => {
                        return CatalogBrowseResponse {
                            items: self.annotate(items, node).await,
                            source,
                            note: None,
                            error: None,
                        };
                    }
                    Ok(Err(err)) => {
                        return CatalogBrowseResponse {
                            items: Vec::new(),
                            source: "cinemeta".to_owned(),
                            note: None,
                            error: Some(err),
                        };
                    }
                    Err(
                        broadcast::error::RecvError::Closed
                        | broadcast::error::RecvError::Lagged(_),
                    ) => continue,
                },
                BrowseMode::Fetch(tx) => {
                    // Declared after `tx` so on cancel `guard` removes `key` before `tx` drops.
                    let mut guard = BrowseInflightGuard {
                        inflight: &self.browse_inflight,
                        key: key.clone(),
                        armed: true,
                    };

                    let mut extra = Vec::new();
                    let trimmed_q = js_trim(&query.query);
                    let trimmed_g = js_trim(&query.genre);
                    if !trimmed_q.is_empty() {
                        extra.push(format!("search={}", encode_uri_component(trimmed_q)));
                    } else if !trimmed_g.is_empty() {
                        extra.push(format!("genre={}", encode_uri_component(trimmed_g)));
                    }
                    if query.skip > 0 {
                        extra.push(format!("skip={}", query.skip));
                    }
                    let suffix = if extra.is_empty() {
                        ".json".to_owned()
                    } else {
                        format!("/{}.json", extra.join("&"))
                    };
                    let url = format!(
                        "{base}/catalog/{media_type}/{}{suffix}",
                        encode_uri_component(catalog_id)
                    );

                    let fetched: BrowseInflightResult = match http_json(
                        &url,
                        HttpFetchOptions {
                            timeout_ms: 10_000,
                            allow_private: self.allow_private,
                            ..Default::default()
                        },
                    )
                    .await
                    {
                        Ok(res) => {
                            let metas = res
                                .data
                                .as_ref()
                                .and_then(|d| d.get("metas"))
                                .and_then(Value::as_array);
                            if let Some(metas) = metas.filter(|_| res.status == 200) {
                                let items: Vec<CatalogItem> = metas
                                    .iter()
                                    .filter_map(|m| normalize_catalog_item(m, media_type))
                                    .take(MAX_BROWSE_ITEMS)
                                    .collect();
                                Ok((items, "cinemeta".to_owned()))
                            } else {
                                Err(format!("Catalog answered {}", res.status))
                            }
                        }
                        Err(err) => Err(err.message),
                    };

                    {
                        let mut inflight = lock(&self.browse_inflight);
                        if let Ok((ref items, ref source)) = fetched {
                            let mut cache = lock(&self.catalog_cache);
                            if cache.len() > MAX_CATALOG_CACHE {
                                cache.clear();
                            }
                            cache.insert(
                                key.clone(),
                                CachedBrowse {
                                    items: items.clone(),
                                    source: source.clone(),
                                    at: Instant::now(),
                                },
                            );
                        }
                        inflight.remove(&key);
                        guard.armed = false;
                    }
                    let _ = tx.send(fetched.clone());
                    if let Ok((items, _)) = &fetched
                        && let Some(store) = node.and_then(|n| n.meta())
                    {
                        // One small file per card: keep the writes off the async workers.
                        let items = items.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            for item in &items {
                                write_through_card(store.as_ref(), item);
                            }
                        })
                        .await;
                    }

                    return match fetched {
                        Ok((items, source)) => CatalogBrowseResponse {
                            items: self.annotate(items, node).await,
                            source,
                            note: None,
                            error: None,
                        },
                        Err(err) => CatalogBrowseResponse {
                            items: Vec::new(),
                            source: "cinemeta".to_owned(),
                            note: None,
                            error: Some(err),
                        },
                    };
                }
            }
        }
    }

    /// P2P-only browse: answers a text query from the search snapshots that metadata peers
    /// publish (`meta.search`), one page of `MAX_BROWSE_ITEMS` after `skip`. A list or genre
    /// without a query has no peer answer.
    async fn browse_peer_index(
        &self,
        query: &CatalogBrowseQuery,
        media_type: &str,
        node: Option<&dyn ExternalNode>,
    ) -> CatalogBrowseResponse {
        let text = js_trim(&query.query);
        let skip = usize::try_from(query.skip).unwrap_or(usize::MAX);
        let mut items = Vec::new();
        if let Some(store) = node.and_then(|n| n.meta()).filter(|_| !text.is_empty()) {
            let limit = skip.saturating_add(MAX_BROWSE_ITEMS);
            items = store
                .search(text, media_type, limit)
                .await
                .iter()
                .filter_map(|h| peer_catalog_item(&h.hit, media_type))
                .skip(skip)
                .take(MAX_BROWSE_ITEMS)
                .collect();
        }
        if items.is_empty() {
            return CatalogBrowseResponse {
                items,
                source: "p2p-only".to_owned(),
                note: Some("Clearnet metadata disabled".to_owned()),
                error: None,
            };
        }
        CatalogBrowseResponse {
            items: self.annotate(items, node).await,
            source: "p2p".to_owned(),
            note: None,
            error: None,
        }
    }

    pub async fn title_detail(
        &self,
        raw_id: &str,
        type_hint: &str,
        node: Option<&dyn ExternalNode>,
        settings: &dyn ExternalSettings,
    ) -> Result<TitleDetailResponse, ExternalError> {
        let trimmed = js_trim(raw_id);
        let without_prefix = if trimmed
            .as_bytes()
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"imdb:"))
        {
            trimmed.get(5..).unwrap_or("")
        } else {
            trimmed
        };
        let imdb_id = js_trim(without_prefix.split(':').next().unwrap_or(""));
        if !is_imdb_id(imdb_id) {
            return Err(ExternalError::bad_request("Invalid IMDb id"));
        }

        let idx = self.get_library_index(node).await;
        let lib_hit = idx.get(&imdb_id.to_ascii_lowercase());

        let mut meta: Option<RawTitleMeta> = None;
        let mut source = "p2p".to_owned();
        let meta_store = node.and_then(|n| n.meta());
        let mut p2p_card: Option<MetaCard> = None;
        let mut p2p_detail: Option<MetaDetail> = None;

        if let Some(store) = &meta_store {
            let key = format!("imdb:{imdb_id}");
            let (card, detail) = tokio::join!(store.get_card(&key), store.get_detail(&key));
            p2p_card = card.map(|c| c.card);
            p2p_detail = detail.map(|d| d.detail);
            if p2p_card.is_some() || p2p_detail.is_some() {
                meta = Some(p2p_title_meta(
                    imdb_id,
                    p2p_card.as_ref(),
                    p2p_detail.as_ref(),
                ));
            }
        }

        if meta.is_none() {
            let cached = {
                let guard = lock(&self.detail_cache);
                guard.get(imdb_id).and_then(|c| {
                    (c.at.elapsed() < DETAIL_TTL).then(|| (c.meta.clone(), c.source.clone()))
                })
            };
            if let Some((m, s)) = cached {
                meta = Some(m);
                source = s;
            }
        }

        // Absence (a 404, or a reply with no named meta) is "not found". A failed lookup is not: when no
        // source answered, it stays an error (502), so that `?optional=1` cannot hide an outage.
        let mut failure: Option<String> = None;
        // Without a P2P detail the title still needs its cast, synopsis and episodes.
        let needs_enrich = p2p_detail.is_none()
            || meta
                .as_ref()
                .is_none_or(|m| m.media_type == "series" && m.episodes.is_empty());

        if needs_enrich && let Some(base) = Self::clearnet_base(node, settings) {
            let types = if type_hint == "series" {
                ["series", "movie"]
            } else {
                ["movie", "series"]
            };
            for t in types {
                let res = match http_json(
                    &format!("{base}/meta/{t}/{imdb_id}.json"),
                    HttpFetchOptions {
                        timeout_ms: 10_000,
                        allow_private: self.allow_private,
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(res) => res,
                    Err(err) => {
                        failure = Some(err.message);
                        continue;
                    }
                };
                let m = match title_reply(res.status, res.data.as_ref()) {
                    TitleReply::Meta(m) => m,
                    TitleReply::Miss => continue,
                    TitleReply::Failed(detail) => {
                        failure = Some(detail);
                        continue;
                    }
                };
                let Some(norm) = normalize_catalog_item(m, t) else {
                    failure = Some("malformed reply: meta has no valid IMDb id".to_owned());
                    continue;
                };
                let cast = m
                    .get("cast")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .map(|v| value_string(Some(v)))
                            .filter(|s| !s.is_empty())
                            .take(12)
                            .collect()
                    })
                    .unwrap_or_default();
                let director = m
                    .get("director")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .map(|v| value_string(Some(v)))
                            .filter(|s| !s.is_empty())
                            .take(4)
                            .collect()
                    })
                    .unwrap_or_default();
                let enriched = RawTitleMeta {
                    imdb_id: norm.imdb_id,
                    id: norm.id,
                    media_type: norm.media_type,
                    title: norm.title,
                    year: norm.year,
                    rating: norm.rating,
                    runtime: norm.runtime,
                    genres: norm.genres,
                    description: norm.description,
                    cast,
                    director,
                    poster: norm.poster,
                    backdrop: norm.backdrop,
                    episodes: normalize_episodes(m.get("videos")),
                };
                if let (Some(node), Some(store)) = (node, &meta_store) {
                    write_through_title(store.as_ref(), &enriched);
                    self.enqueue_art_write_through(
                        node,
                        store,
                        settings,
                        &enriched,
                        p2p_card.as_ref(),
                    );
                }
                // Pictures that the P2P mesh already holds stay in front of Cinemeta's.
                let own_art = |hash: Option<&String>| {
                    hash.filter(|h| !h.is_empty())
                        .map(|h| format!("/v1/art/{h}"))
                };
                let mut merged = enriched;
                if let Some(poster) = own_art(p2p_card.as_ref().map(|c| &c.poster_hash)) {
                    merged.poster = poster;
                }
                let backdrop = own_art(p2p_detail.as_ref().map(|d| &d.backdrop_hash))
                    .or_else(|| own_art(p2p_card.as_ref().map(|c| &c.backdrop_hash)));
                if let Some(backdrop) = backdrop {
                    merged.backdrop = backdrop;
                }
                source = "cinemeta".to_owned();
                {
                    let mut guard = lock(&self.detail_cache);
                    if guard.len() > MAX_DETAIL_CACHE {
                        guard.clear();
                    }
                    guard.insert(
                        imdb_id.to_owned(),
                        CachedDetail {
                            meta: merged.clone(),
                            source: source.clone(),
                            at: Instant::now(),
                        },
                    );
                }
                meta = Some(merged);
                break;
            }
        }

        let Some(meta) = meta else {
            return Err(match failure {
                Some(failure) => {
                    ExternalError::bad_gateway(format!("Title metadata source failed: {failure}"))
                }
                None => ExternalError::not_found("Title metadata not found"),
            });
        };

        let episodes = meta
            .episodes
            .into_iter()
            .map(|ep| {
                let tag = format!("s{:02}e{:02}", ep.season, ep.episode);
                let in_lib = lib_hit.is_some_and(|h| h.episodes.contains(&tag));
                CatalogEpisode {
                    season: ep.season,
                    episode: ep.episode,
                    title: ep.title,
                    overview: ep.overview,
                    released: ep.released,
                    thumbnail: ep.thumbnail,
                    id: format!("imdb:{imdb_id}:{tag}"),
                    in_library: in_lib,
                }
            })
            .collect();

        Ok(TitleDetailResponse {
            imdb_id: meta.imdb_id,
            id: meta.id,
            media_type: meta.media_type,
            title: meta.title,
            year: meta.year,
            rating: meta.rating,
            runtime: meta.runtime,
            genres: meta.genres,
            description: meta.description,
            cast: meta.cast,
            director: meta.director,
            poster: meta.poster,
            backdrop: meta.backdrop,
            source,
            in_library: lib_hit.is_some(),
            saved_locally: lib_hit.is_some_and(|h| h.saved),
            library_copies: lib_hit.map_or(0, |h| h.count),
            episodes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta_wire::{MetaCard, MetaDetail, MetaDetailItem};
    use crate::node::account::AccountState;
    use crate::node::api::OpenUri;
    use crate::node::meta_helpers::{
        CacheLocalMetaResult, MetaCardWithSource, MetaDetailWithSource, MetaSearchHit,
    };
    use bytes::Bytes;
    use futures_util::future::BoxFuture;
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    struct MockMeta {
        p2p_only: bool,
        card: Option<MetaCardWithSource>,
        detail: Option<MetaDetailWithSource>,
        cached: Mutex<Vec<CacheLocalMetaInput>>,
    }

    impl super::super::ExternalMeta for MockMeta {
        fn p2p_only(&self) -> bool {
            self.p2p_only
        }
        fn get_card<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, Option<MetaCardWithSource>> {
            Box::pin(async { self.card.clone() })
        }
        fn get_detail<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, Option<MetaDetailWithSource>> {
            Box::pin(async { self.detail.clone() })
        }
        fn search<'a>(
            &'a self,
            _query: &'a str,
            _kind: &'a str,
            _limit: usize,
        ) -> BoxFuture<'a, Vec<MetaSearchHit>> {
            Box::pin(async { Vec::new() })
        }
        fn cache_local(
            &self,
            input: CacheLocalMetaInput,
        ) -> Result<CacheLocalMetaResult, (u16, String)> {
            let id = input.id.clone();
            lock(&self.cached).push(input);
            Ok(CacheLocalMetaResult {
                cached: true,
                id,
                poster_hash: String::new(),
                backdrop_hash: String::new(),
                card: None,
                detail: None,
            })
        }
    }

    struct MockNode {
        entries: Vec<Entry>,
        private: bool,
        meta: Option<Arc<dyn super::super::ExternalMeta>>,
    }

    impl ExternalNode for MockNode {
        fn search<'a>(
            &'a self,
            _id: Option<&'a str>,
            _opts: SearchOptions,
        ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
            Box::pin(async { Ok(self.entries.clone()) })
        }
        fn search_global<'a>(
            &'a self,
            _query: &'a str,
            _id: Option<&'a str>,
            _limit: usize,
            _background: bool,
        ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn open_uri<'a>(
            &'a self,
            _uri: &'a str,
            _join_source: bool,
        ) -> BoxFuture<'a, Result<OpenUri, String>> {
            Box::pin(async { Err("unused".to_owned()) })
        }
        fn private_routing(&self) -> bool {
            self.private
        }
        fn meta(&self) -> Option<Arc<dyn super::super::ExternalMeta>> {
            self.meta.clone()
        }
        fn vault_locked(&self) -> BoxFuture<'static, bool> {
            Box::pin(async { false })
        }
        fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
            Box::pin(async { Ok(AccountState::default()) })
        }
        fn account_put(
            &self,
            _key: String,
            _value: Value,
        ) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct StaticSettings {
        cinemeta: String,
        p2p_only: bool,
    }

    impl ExternalSettings for StaticSettings {
        fn cinemeta_url(&self) -> String {
            self.cinemeta.clone()
        }
        fn p2p_only_metadata(&self) -> bool {
            self.p2p_only
        }
    }

    fn mk_entry(id: &str, local: bool) -> Entry {
        Entry {
            availability: None,
            key: "k".to_owned(),
            id: id.to_owned(),
            title: "t".to_owned(),
            size: 100,
            sha256: String::new(),
            local,
            pinned: None,
            cached_bytes: 0,
            copy_bytes: 0,
            listed_bytes: None,
            private_entry: false,
            epoch: 0,
            locked: false,
            source: String::new(),
            source_kind: String::new(),
            music: None,
            season: None,
            episode: None,
            series_key: String::new(),
            base_title: String::new(),
            year: None,
            stream_url: String::new(),
            magnet_url: String::new(),
        }
    }

    #[tokio::test]
    async fn browse_and_detail_against_mock_cinemeta_with_library_annotation() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind cinemeta mock");
        let port = listener.local_addr().expect("addr").port();

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::Relaxed);
                            let resp = match req.uri().path() {
                                "/catalog/movie/top.json" => Response::new(Full::new(Bytes::from(
                                    json!({
                                        "metas": [
                                            { "id": "tt0903747", "type": "series", "name": "Breaking Bad", "releaseInfo": "2008-2013", "imdbRating": "9.5" },
                                            { "id": "tt0133093", "type": "movie", "name": "The Matrix", "releaseInfo": "1999" }
                                        ]
                                    })
                                    .to_string(),
                                ))),
                                "/meta/series/tt0903747.json" => Response::new(Full::new(Bytes::from(
                                    json!({
                                        "meta": {
                                            "id": "tt0903747",
                                            "type": "series",
                                            "name": "Breaking Bad",
                                            "releaseInfo": "2008",
                                            "videos": [
                                                { "season": 1, "episode": 2, "name": "Cat's in the Bag" },
                                                { "season": 1, "episode": 1, "name": "Pilot" }
                                            ]
                                        }
                                    })
                                    .to_string(),
                                ))),
                                _ => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .expect("resp"),
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let svc = CatalogService::new(true);
        let node = MockNode {
            entries: vec![mk_entry("imdb:tt0903747:s01e01", true)],
            private: false,
            meta: None,
        };
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };

        let browse = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.browse(CatalogBrowseQuery::default(), Some(&node), &settings),
        )
        .await
        .expect("browse timeout");
        assert_eq!(browse.source, "cinemeta");
        assert_eq!(browse.items.len(), 2);
        assert!(browse.items[0].in_library);
        assert!(browse.items[0].saved_locally);
        assert_eq!(browse.items[0].library_copies, 1);
        assert!(!browse.items[1].in_library);

        let detail = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.title_detail("imdb:tt0903747", "series", Some(&node), &settings),
        )
        .await
        .expect("detail timeout")
        .expect("detail ok");
        assert_eq!(detail.episodes.len(), 2);
        assert_eq!(detail.episodes[0].episode, 1);
        assert!(detail.episodes[0].in_library);
        assert_eq!(detail.episodes[1].episode, 2);
        assert!(!detail.episodes[1].in_library);

        // 400 and 404 cases, while the source answers: its 404 is an absent title. A source that
        // does not answer is a 502 (`tests/catalog_title_fixtures.rs`).
        assert_eq!(
            svc.title_detail("bad-id", "movie", Some(&node), &settings)
                .await
                .expect_err("invalid imdb")
                .status,
            400
        );
        assert_eq!(
            svc.title_detail("tt9999999", "movie", Some(&node), &settings)
                .await
                .expect_err("not found")
                .status,
            404
        );

        // Stop mock server; second call must hit cache without network
        handle.abort();
        let before = hits.load(Ordering::Relaxed);
        let browse_cached = svc
            .browse(CatalogBrowseQuery::default(), Some(&node), &settings)
            .await;
        let detail_cached = svc
            .title_detail("tt0903747", "series", Some(&node), &settings)
            .await
            .expect("cached detail");
        assert_eq!(hits.load(Ordering::Relaxed), before);
        assert_eq!(browse_cached.items.len(), 2);
        assert_eq!(detail_cached.episodes.len(), 2);
    }

    #[tokio::test]
    async fn p2p_meta_used_before_cinemeta_and_clearnet_block_respected() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        hits.fetch_add(1, Ordering::Relaxed);
                        async move {
                            Ok::<_, std::convert::Infallible>(Response::new(Full::new(
                                Bytes::from("{}"),
                            )))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let meta = Arc::new(MockMeta {
            cached: Mutex::default(),
            p2p_only: false,
            card: Some(MetaCardWithSource {
                card: MetaCard {
                    id: "imdb:tt0133093".to_owned(),
                    kind: "movie".to_owned(),
                    title: "The Matrix".to_owned(),
                    subtitle: String::new(),
                    year: 1999,
                    rating_x10: 87,
                    genres: vec!["Sci-Fi".to_owned()],
                    runtime_min: 136,
                    thumb_hash: Vec::new(),
                    poster_hash: "a".repeat(64),
                    backdrop_hash: String::new(),
                    updated_at: 1,
                },
                source: "peer:1".to_owned(),
            }),
            detail: Some(MetaDetailWithSource {
                detail: MetaDetail {
                    id: "imdb:tt0133093".to_owned(),
                    synopsis: "A computer hacker learns...".to_owned(),
                    cast: vec!["Keanu Reeves".to_owned()],
                    directors: vec!["Wachowski".to_owned()],
                    tags: Vec::new(),
                    backdrop_hash: "b".repeat(64),
                    items: Vec::<MetaDetailItem>::new(),
                    external_ids: Vec::new(),
                    updated_at: 1,
                },
                source: "peer:1".to_owned(),
            }),
        });

        let node = MockNode {
            entries: Vec::new(),
            private: false,
            meta: Some(meta),
        };
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };
        let svc = CatalogService::new(true);

        let detail = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.title_detail("imdb:tt0133093", "movie", Some(&node), &settings),
        )
        .await
        .expect("timeout")
        .expect("p2p detail");
        assert_eq!(detail.source, "p2p");
        assert_eq!(detail.rating, "8.7");
        assert_eq!(detail.runtime, "136 min");
        assert_eq!(detail.poster, format!("/v1/art/{}", "a".repeat(64)));
        assert_eq!(detail.backdrop, format!("/v1/art/{}", "b".repeat(64)));
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        // Private routing or p2p_only blocks clearnet browse
        let priv_node = MockNode {
            entries: Vec::new(),
            private: true,
            meta: None,
        };
        let blocked = svc
            .browse(CatalogBrowseQuery::default(), Some(&priv_node), &settings)
            .await;
        assert_eq!(blocked.source, "p2p-only");
        assert!(blocked.items.is_empty());

        let p2p_settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: true,
        };
        let blocked2 = svc
            .browse(CatalogBrowseQuery::default(), None, &p2p_settings)
            .await;
        assert_eq!(blocked2.source, "p2p-only");
        assert_eq!(hits.load(Ordering::Relaxed), 0);

        handle.abort();
    }

    /// A real node whose own metadata channel publishes a search snapshot: three Matrix
    /// movies and one Matrix series under the `mat` prefix, as a metadata peer serves them.
    async fn peer_index_node(dir: &std::path::Path) -> Arc<crate::node::core::CoreNode> {
        use crate::meta_wire::{MetaIndexBucket, MetaIndexHit, fold_prefix3};
        let core = crate::node::core::create_node(json!({
            "storage": dir, "bootstrap": ["127.0.0.1:9"], "worklet": false
        }))
        .await
        .expect("node");
        let meta = core.meta();
        let channel = meta.create_channel(None).await.expect("meta channel");
        let hit =
            |id: &str, title: &str, year: u16, score: u16, poster_hash: String| MetaIndexHit {
                id: format!("imdb:{id}"),
                title: title.to_owned(),
                subtitle: String::new(),
                year,
                score,
                thumb_hash: Vec::new(),
                poster_hash,
            };
        let bucket = |kind: &str, hits: Vec<MetaIndexHit>| MetaIndexBucket {
            kind: kind.to_owned(),
            prefix: fold_prefix3("matrix"),
            hits,
            updated_at: 1,
        };
        let movies = vec![
            hit("tt0133093", "The Matrix", 1999, 870, "a".repeat(64)),
            hit("tt0234215", "Matrix Reloaded", 2003, 720, String::new()),
            hit("tt0242653", "Matrix Revolutions", 2003, 680, String::new()),
        ];
        let series = vec![hit(
            "tt0900001",
            "Matrix Chronicles",
            2021,
            700,
            String::new(),
        )];
        meta.publish_search_snapshot(
            &channel.key,
            Vec::new(),
            vec![bucket("movie", movies), bucket("series", series)],
            4,
        )
        .await
        .expect("publish snapshot");
        core
    }

    fn matrix_query(media_type: &str, skip: u64) -> CatalogBrowseQuery {
        CatalogBrowseQuery {
            media_type: media_type.to_owned(),
            query: "matrix".to_owned(),
            skip,
            ..CatalogBrowseQuery::default()
        }
    }

    fn browse_ids(res: &CatalogBrowseResponse) -> Vec<&str> {
        res.items.iter().map(|i| i.imdb_id.as_str()).collect()
    }

    #[tokio::test]
    async fn p2p_only_browse_answers_a_query_from_the_peer_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let core = peer_index_node(dir.path()).await;
        core.meta().set_p2p_only(true);
        let node = super::super::bridge::CoreExternalNode(Arc::clone(&core));
        let settings = StaticSettings {
            cinemeta: "http://127.0.0.1:9".to_owned(),
            p2p_only: true,
        };
        let svc = CatalogService::new(true);

        let movies = svc
            .browse(matrix_query("movie", 0), Some(&node), &settings)
            .await;
        assert_eq!(movies.source, "p2p");
        assert_eq!(movies.note, None);
        // The exact title ranks first (app #1045), above higher-scored titles that only start
        // with the word.
        assert_eq!(browse_ids(&movies), ["tt0133093", "tt0234215", "tt0242653"]);
        let matrix = &movies.items[0];
        assert_eq!(matrix.id, "imdb:tt0133093");
        assert_eq!(matrix.media_type, "movie");
        assert_eq!(matrix.title, "The Matrix");
        assert_eq!(matrix.year, Some(1999));
        assert_eq!(matrix.poster, format!("/v1/art/{}", "a".repeat(64)));
        assert_eq!(movies.items[1].poster, "/v1/poster/tt0234215");

        // The movie or series filter picks the index bucket of that kind only.
        let series = svc
            .browse(matrix_query("series", 0), Some(&node), &settings)
            .await;
        assert_eq!(browse_ids(&series), ["tt0900001"]);
        assert_eq!(series.items[0].media_type, "series");

        // `skip` pages through the same ranked hits.
        let page = svc
            .browse(matrix_query("movie", 1), Some(&node), &settings)
            .await;
        assert_eq!(browse_ids(&page), ["tt0234215", "tt0242653"]);
        let past_end = svc
            .browse(matrix_query("movie", 3), Some(&node), &settings)
            .await;
        assert!(past_end.items.is_empty());
        assert_eq!(past_end.source, "p2p-only");

        // A list without a query has no peer answer yet.
        let top = svc
            .browse(CatalogBrowseQuery::default(), Some(&node), &settings)
            .await;
        assert_eq!(top.source, "p2p-only");
        assert!(top.items.is_empty());
        assert_eq!(top.note.as_deref(), Some("Clearnet metadata disabled"));
        core.close().await.expect("close node");
    }

    #[tokio::test]
    async fn switch_to_p2p_only_does_not_serve_cached_clearnet_browse() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let hits = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        hits.fetch_add(1, Ordering::Relaxed);
                        let body = json!({ "metas": [
                            { "id": "tt9999998", "type": "movie", "name": "Matrix Clearnet Only" }
                        ] });
                        async move {
                            Ok::<_, std::convert::Infallible>(Response::new(Full::new(
                                Bytes::from(body.to_string()),
                            )))
                        }
                    });
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        eprintln!("test server connection ended: {err}");
                    }
                });
            }
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let core = peer_index_node(dir.path()).await;
        let node = super::super::bridge::CoreExternalNode(Arc::clone(&core));
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };
        let svc = CatalogService::new(true);

        core.meta().set_p2p_only(false);
        let clearnet = svc
            .browse(matrix_query("movie", 0), Some(&node), &settings)
            .await;
        assert_eq!(clearnet.source, "cinemeta");
        assert_eq!(browse_ids(&clearnet), ["tt9999998"]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        core.meta().set_p2p_only(true);
        let p2p = svc
            .browse(matrix_query("movie", 0), Some(&node), &settings)
            .await;
        assert_eq!(
            p2p.source, "p2p",
            "P2P-only mode served the cached clearnet answer"
        );
        assert_eq!(browse_ids(&p2p), ["tt0133093", "tt0234215", "tt0242653"]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // Back on clearnet, the cached Cinemeta answer is still good.
        core.meta().set_p2p_only(false);
        let again = svc
            .browse(matrix_query("movie", 0), Some(&node), &settings)
            .await;
        assert_eq!(browse_ids(&again), ["tt9999998"]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        handle.abort();
        core.close().await.expect("close node");
    }

    #[tokio::test]
    async fn browse_coalesces_concurrent_requests_and_caches_library_index() {
        struct CountingNode {
            entries: Vec<Entry>,
            search_calls: AtomicUsize,
        }

        impl ExternalNode for CountingNode {
            fn search<'a>(
                &'a self,
                _id: Option<&'a str>,
                _opts: SearchOptions,
            ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
                self.search_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(self.entries.clone()) })
            }
            fn search_global<'a>(
                &'a self,
                _query: &'a str,
                _id: Option<&'a str>,
                _limit: usize,
                _background: bool,
            ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn open_uri<'a>(
                &'a self,
                _uri: &'a str,
                _join_source: bool,
            ) -> BoxFuture<'a, Result<OpenUri, String>> {
                Box::pin(async { Err("unused".to_owned()) })
            }
            fn private_routing(&self) -> bool {
                false
            }
            fn meta(&self) -> Option<Arc<dyn super::super::ExternalMeta>> {
                None
            }
            fn vault_locked(&self) -> BoxFuture<'static, bool> {
                Box::pin(async { false })
            }
            fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
                Box::pin(async { Ok(AccountState::default()) })
            }
            fn account_put(
                &self,
                _key: String,
                _value: Value,
            ) -> BoxFuture<'static, Result<(), String>> {
                Box::pin(async { Ok(()) })
            }
        }

        let http_hits = Arc::new(AtomicUsize::new(0));
        let http_hits_srv = Arc::clone(&http_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&http_hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(60)).await;
                            Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(
                                json!({
                                    "metas": [
                                        { "id": "tt0133093", "type": "movie", "name": "The Matrix", "releaseInfo": "1999" }
                                    ]
                                })
                                .to_string(),
                            ))))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let svc = CatalogService::new(true);
        let node = CountingNode {
            entries: vec![mk_entry("imdb:tt0133093", true)],
            search_calls: AtomicUsize::new(0),
        };
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };

        let futs =
            (0..8).map(|_| svc.browse(CatalogBrowseQuery::default(), Some(&node), &settings));
        let results = tokio::time::timeout(TEST_TIMEOUT, futures_util::future::join_all(futs))
            .await
            .expect("coalesced browse timeout");
        for r in &results {
            assert_eq!(r.items.len(), 1);
            assert!(r.items[0].in_library);
        }
        assert_eq!(
            http_hits.load(Ordering::SeqCst),
            1,
            "concurrent identical browse calls must coalesce to 1 Cinemeta HTTP request"
        );
        assert_eq!(
            node.search_calls.load(Ordering::SeqCst),
            1,
            "concurrent browse calls within 5s TTL must share 1 library_index scan"
        );

        handle.abort();
    }

    /// A node whose library listing waits for `release`, as one with an unreachable followed
    /// channel does.
    struct StalledListingNode {
        entries: Vec<Entry>,
        release: tokio::sync::watch::Receiver<bool>,
        search_calls: AtomicUsize,
    }

    impl ExternalNode for StalledListingNode {
        fn search<'a>(
            &'a self,
            _id: Option<&'a str>,
            _opts: SearchOptions,
        ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
            self.search_calls.fetch_add(1, Ordering::SeqCst);
            let mut release = self.release.clone();
            Box::pin(async move {
                release.wait_for(|released| *released).await.ok();
                Ok(self.entries.clone())
            })
        }
        fn search_global<'a>(
            &'a self,
            _query: &'a str,
            _id: Option<&'a str>,
            _limit: usize,
            _background: bool,
        ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn open_uri<'a>(
            &'a self,
            _uri: &'a str,
            _join_source: bool,
        ) -> BoxFuture<'a, Result<OpenUri, String>> {
            Box::pin(async { Err("unused".to_owned()) })
        }
        fn private_routing(&self) -> bool {
            false
        }
        fn meta(&self) -> Option<Arc<dyn super::super::ExternalMeta>> {
            None
        }
        fn vault_locked(&self) -> BoxFuture<'static, bool> {
            Box::pin(async { false })
        }
        fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
            Box::pin(async { Ok(AccountState::default()) })
        }
        fn account_put(
            &self,
            _key: String,
            _value: Value,
        ) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A Cinemeta stand-in that answers every request after 150 ms and records when.
    async fn delayed_cinemeta() -> (
        String,
        Arc<Mutex<Vec<Instant>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let answered = Arc::new(Mutex::new(Vec::new()));
        let answered_srv = Arc::clone(&answered);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let answered = Arc::clone(&answered_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let answered = Arc::clone(&answered);
                        async move {
                            tokio::time::sleep(Duration::from_millis(150)).await;
                            lock(&answered).push(Instant::now());
                            Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(
                                json!({
                                    "metas": [
                                        { "id": "tt0068149", "type": "series", "name": "The Waltons", "releaseInfo": "1972-1981" },
                                        { "id": "tt0133093", "type": "series", "name": "Saved Show" }
                                    ]
                                })
                                .to_string(),
                            ))))
                        }
                    });
                    http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                        .ok();
                });
            }
        });
        (format!("http://127.0.0.1:{port}"), answered, handle)
    }

    #[tokio::test]
    async fn catalog_results_arrive_within_a_second_while_the_library_listing_never_finishes() {
        let (cinemeta, answered, handle) = delayed_cinemeta().await;
        let (release, released) = tokio::sync::watch::channel(false);
        let node = Arc::new(StalledListingNode {
            entries: vec![mk_entry("imdb:tt0133093:s01e01", true)],
            release: released,
            search_calls: AtomicUsize::new(0),
        });
        let getter_node: Arc<dyn ExternalNode> = node.clone();
        let svc = CatalogService::new(true)
            .with_node_getter(Arc::new(move || Some(Arc::clone(&getter_node))));
        let settings = StaticSettings {
            cinemeta,
            p2p_only: false,
        };
        let query = || CatalogBrowseQuery {
            media_type: "series".to_owned(),
            query: "waltons".to_owned(),
            ..Default::default()
        };

        let fresh = tokio::time::timeout(
            Duration::from_secs(3),
            svc.browse(query(), Some(node.as_ref()), &settings),
        )
        .await
        .ok();
        let arrived = Instant::now();
        let fresh = fresh.expect("a fresh search must not wait for the library listing");
        let since_answer = arrived.duration_since(lock(&answered)[0]);
        assert!(
            since_answer < Duration::from_secs(1),
            "results came {since_answer:?} after the catalog answered"
        );
        assert_eq!(fresh.source, "cinemeta");
        assert_eq!(fresh.items[0].title, "The Waltons");
        assert!(
            !fresh.items[1].in_library,
            "no badge is invented without a listing"
        );

        let started = Instant::now();
        let cached = tokio::time::timeout(
            Duration::from_secs(3),
            svc.browse(query(), Some(node.as_ref()), &settings),
        )
        .await
        .expect("a cached search must not wait for the library listing");
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "a repeat search while the first listing is stuck returns at once"
        );
        assert_eq!(cached.items[0].title, "The Waltons");
        assert_eq!(
            node.search_calls.load(Ordering::SeqCst),
            1,
            "searches share the one listing that is still running"
        );

        // The listing lands later: the next search carries its badges.
        release.send_replace(true);
        let badged = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                let res = svc.browse(query(), Some(node.as_ref()), &settings).await;
                if res.items[1].in_library {
                    break res;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("badges from the finished listing");
        assert!(badged.items[1].saved_locally);
        assert_eq!(badged.items[1].library_copies, 1);

        handle.abort();
    }

    #[tokio::test]
    async fn a_listing_that_lost_its_node_does_not_evict_the_node_that_replaced_it() {
        let (cinemeta, _answered, handle) = delayed_cinemeta().await;
        // A's listing waits for its release, as one with an unreachable followed channel does.
        let (a_release, a_released) = tokio::sync::watch::channel(false);
        let a = Arc::new(StalledListingNode {
            entries: vec![mk_entry("imdb:tt0000001:s01e01", true)],
            release: a_released,
            search_calls: AtomicUsize::new(0),
        });
        // B answers at once, so its index reaches the cache while A is still stuck.
        let (_b_release, b_released) = tokio::sync::watch::channel(true);
        let b = Arc::new(StalledListingNode {
            entries: vec![mk_entry("imdb:tt0000002:s01e01", true)],
            release: b_released,
            search_calls: AtomicUsize::new(0),
        });
        let current: Arc<Mutex<Arc<dyn ExternalNode>>> = Arc::new(Mutex::new(a.clone()));
        let getter = Arc::clone(&current);
        let svc = CatalogService::new(true)
            .with_node_getter(Arc::new(move || Some(Arc::clone(&lock(&getter)))));
        let settings = StaticSettings {
            cinemeta,
            p2p_only: false,
        };
        let query = || CatalogBrowseQuery {
            media_type: "series".to_owned(),
            query: "waltons".to_owned(),
            ..Default::default()
        };

        // A's listing starts and stalls.
        let _ = svc.browse(query(), Some(a.as_ref()), &settings).await;
        tokio::time::timeout(TEST_TIMEOUT, async {
            while lock(&svc.library_index.listing).is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("A's listing registers");

        // The caller moves to B, whose listing finishes and fills the cache.
        *lock(&current) = b.clone();
        let _ = svc.browse(query(), Some(b.as_ref()), &settings).await;
        tokio::time::timeout(TEST_TIMEOUT, async {
            while svc.fresh_library_index(node_identity(b.as_ref())).is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("B's index reaches the cache");

        // A's stalled listing finishes after B's. It no longer owns the node, so it must not
        // overwrite the index that B published.
        a_release.send_replace(true);
        tokio::time::timeout(TEST_TIMEOUT, async {
            while a.search_calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("A's listing runs");
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            svc.fresh_library_index(node_identity(b.as_ref())).is_some(),
            "a listing that lost its node must not evict the node that replaced it"
        );

        handle.abort();
    }

    #[tokio::test]
    async fn cinemeta_titles_are_written_through_to_the_node_meta_cache() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let title = json!({
                            "id": "tt0903747",
                            "type": "series",
                            "name": "Breaking Bad",
                            "releaseInfo": "2008-2013",
                            "imdbRating": "9.5",
                            "runtime": "49 min",
                            "genres": ["Crime", "Drama"],
                            "description": "A chemistry teacher turns to crime.",
                            "cast": ["Bryan Cranston"],
                            "director": ["Vince Gilligan"],
                            "poster": format!("http://127.0.0.1:{port}/poster.jpg"),
                            "videos": [{ "season": 1, "episode": 1, "name": "Pilot" }]
                        });
                        let body = match req.uri().path() {
                            "/catalog/movie/top.json" => json!({ "metas": [title] }).to_string(),
                            "/meta/series/tt0903747.json" => json!({ "meta": title }).to_string(),
                            "/poster.jpg" => "poster-bytes".to_owned(),
                            _ => String::new(),
                        };
                        let status = if body.is_empty() {
                            StatusCode::NOT_FOUND
                        } else {
                            StatusCode::OK
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(status)
                                .body(Full::new(Bytes::from(body)))
                                .expect("resp"),
                        )
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let meta = Arc::new(MockMeta {
            p2p_only: false,
            card: None,
            detail: None,
            cached: Mutex::default(),
        });
        let node = MockNode {
            entries: Vec::new(),
            private: false,
            meta: Some(Arc::clone(&meta) as Arc<dyn super::super::ExternalMeta>),
        };
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };
        let svc = CatalogService::new(true);

        let browse = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.browse(CatalogBrowseQuery::default(), Some(&node), &settings),
        )
        .await
        .expect("browse timeout");
        assert_eq!(browse.items.len(), 1);
        {
            let cached = lock(&meta.cached);
            assert_eq!(cached.len(), 1, "one card for the one browsed title");
            let card = &cached[0];
            assert_eq!(card.id, "imdb:tt0903747");
            assert_eq!(card.kind.as_deref(), Some("series"));
            assert_eq!(card.title.as_deref(), Some("Breaking Bad"));
            assert_eq!(card.year, Some(2008));
            assert_eq!(card.rating_x10, Some(95));
            assert_eq!(card.runtime_min, Some(49));
            assert_eq!(
                card.genres,
                Some(vec!["Crime".to_owned(), "Drama".to_owned()])
            );
            assert!(card.detail.is_none());
        }

        let detail = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.title_detail("tt0903747", "series", Some(&node), &settings),
        )
        .await
        .expect("detail timeout")
        .expect("detail ok");
        assert_eq!(detail.source, "cinemeta");
        assert_eq!(detail.poster, format!("http://127.0.0.1:{port}/poster.jpg"));
        {
            let cached = lock(&meta.cached);
            let written = cached
                .iter()
                .find_map(|input| input.detail.as_ref())
                .expect("the title detail is written through");
            assert_eq!(written.synopsis, "A chemistry teacher turns to crime.");
            assert_eq!(written.cast, ["Bryan Cranston"]);
            assert_eq!(written.directors, ["Vince Gilligan"]);
            assert_eq!(written.tags, ["Crime", "Drama"]);
            assert_eq!(written.items.len(), 1);
            assert_eq!(written.items[0].label, "Pilot");
            assert_eq!(written.items[0].sub_id, "imdb:tt0903747:s01e01");
            assert_eq!(written.external_ids.len(), 1);
            assert_eq!(written.external_ids[0].key, "imdb");
            assert_eq!(written.external_ids[0].value, "tt0903747");
        }

        // The poster loads on its own after the answer. The backdrop has no URL of its own,
        // so nothing asks for it.
        let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
        loop {
            let poster = lock(&meta.cached)
                .iter()
                .find_map(|input| input.poster_bytes.clone());
            if let Some(poster) = poster {
                assert_eq!(poster, b"poster-bytes");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the poster was not written through"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            lock(&meta.cached)
                .iter()
                .all(|input| input.backdrop_bytes.is_none())
        );

        handle.abort();
    }

    #[test]
    fn write_through_fields_follow_the_js_parsers() {
        assert_eq!(parse_rating_x10("9.5"), 95);
        assert_eq!(parse_rating_x10("8.74"), 87);
        assert_eq!(parse_rating_x10("12"), 100);
        assert_eq!(parse_rating_x10(""), 0);
        assert_eq!(parse_rating_x10("n/a"), 0);
        assert_eq!(parse_rating_x10("-3"), 0);

        assert_eq!(parse_runtime_min("136 min"), 136);
        assert_eq!(parse_runtime_min("about 2h 5min"), 2);
        assert_eq!(parse_runtime_min("99999 min"), u16::MAX);
        assert_eq!(parse_runtime_min("unknown"), 0);

        assert!(is_http_url("http://example.test/a.jpg"));
        assert!(is_http_url("HTTPS://example.test/a.jpg"));
        assert!(!is_http_url("/v1/poster/tt0903747"));
        assert!(!is_http_url("ftp://example.test/a.jpg"));
        assert!(!is_http_url("http"));

        let episode = |season: u32, episode: u32, title: &str| RawEpisode {
            season,
            episode,
            title: title.to_owned(),
            overview: String::new(),
            released: String::new(),
            thumbnail: String::new(),
        };
        let items = wire_detail_items("tt0903747", &[episode(1, 2, ""), episode(12, 104, "End")])
            .expect("the numbers fit the wire format");
        assert_eq!(items[0].label, "Episode 2");
        assert_eq!(items[0].sub_id, "imdb:tt0903747:s01e02");
        assert_eq!(items[1].label, "End");
        assert_eq!(items[1].sub_id, "imdb:tt0903747:s12e104");
        assert_eq!((items[1].season, items[1].number), (12, 104));
        assert!(wire_detail_items("tt0903747", &[episode(70_000, 1, "")]).is_none());
    }

    fn test_png_bytes(tag: u8) -> Vec<u8> {
        let mut bytes = vec![
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, // PNG signature
            0x00, 0x00, 0x00, 0x0d, // IHDR length
            b'I', b'H', b'D', b'R', // IHDR
            0x00, 0x00, 0x00, 0x01, // width = 1
            0x00, 0x00, 0x00, 0x01, // height = 1
        ];
        bytes.push(tag);
        bytes
    }

    struct DiskMeta {
        art: Arc<crate::node::meta_helpers::ArtDiskCache>,
        cards: Arc<crate::node::meta_helpers::CardDiskCache>,
        details: Arc<crate::node::meta_helpers::DetailDiskCache>,
    }

    impl DiskMeta {
        fn open(dir: &std::path::Path) -> Arc<Self> {
            Arc::new(Self {
                art: crate::node::meta_helpers::ArtDiskCache::open(dir.join("art"), 1024 * 1024),
                cards: crate::node::meta_helpers::CardDiskCache::open(dir.join("cards"), 64, 0),
                details: crate::node::meta_helpers::DetailDiskCache::open(
                    dir.join("details"),
                    64,
                    1024 * 1024,
                ),
            })
        }
    }

    impl super::super::ExternalMeta for DiskMeta {
        fn p2p_only(&self) -> bool {
            false
        }
        fn get_card<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaCardWithSource>> {
            let card = self.cards.get(id).map(|card| MetaCardWithSource {
                card,
                source: "local-cache".to_owned(),
            });
            Box::pin(async move { card })
        }
        fn get_detail<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Option<MetaDetailWithSource>> {
            let detail = self.details.get(id).map(|detail| MetaDetailWithSource {
                detail,
                source: "local-cache".to_owned(),
            });
            Box::pin(async move { detail })
        }
        fn search<'a>(
            &'a self,
            _query: &'a str,
            _kind: &'a str,
            _limit: usize,
        ) -> BoxFuture<'a, Vec<MetaSearchHit>> {
            Box::pin(async { Vec::new() })
        }
        fn cache_local(
            &self,
            input: CacheLocalMetaInput,
        ) -> Result<CacheLocalMetaResult, (u16, String)> {
            crate::node::meta_helpers::cache_local_meta(
                &self.art,
                &self.cards,
                &self.details,
                input,
            )
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn art_write_through_survives_fresh_wrappers_merges_art_and_rejects_replaced_store() {
        let poster_bytes = test_png_bytes(1);
        let backdrop_bytes = test_png_bytes(2);
        let replaced_poster_bytes = test_png_bytes(3);
        let expected_poster = crate::meta_wire::art_hash_hex(&poster_bytes).expect("poster hash");
        let expected_backdrop =
            crate::meta_wire::art_hash_hex(&backdrop_bytes).expect("backdrop hash");
        let replaced_hash = crate::meta_wire::art_hash_hex(&replaced_poster_bytes).expect("hash");

        let art_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let replaced_started = Arc::new(tokio::sync::Notify::new());
        let allow_replaced = Arc::new(tokio::sync::Notify::new());

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let handle = {
            let poster = poster_bytes.clone();
            let backdrop = backdrop_bytes.clone();
            let replaced_poster = replaced_poster_bytes.clone();
            let art_barrier = Arc::clone(&art_barrier);
            let replaced_started = Arc::clone(&replaced_started);
            let allow_replaced = Arc::clone(&allow_replaced);
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let poster = poster.clone();
                    let backdrop = backdrop.clone();
                    let replaced_poster = replaced_poster.clone();
                    let art_barrier = Arc::clone(&art_barrier);
                    let replaced_started = Arc::clone(&replaced_started);
                    let allow_replaced = Arc::clone(&allow_replaced);
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let poster = poster.clone();
                            let backdrop = backdrop.clone();
                            let replaced_poster = replaced_poster.clone();
                            let art_barrier = Arc::clone(&art_barrier);
                            let replaced_started = Arc::clone(&replaced_started);
                            let allow_replaced = Arc::clone(&allow_replaced);
                            async move {
                                let (status, body) = match req.uri().path() {
                                    "/meta/movie/tt1111111.json" => (
                                        StatusCode::OK,
                                        Bytes::from(
                                            json!({
                                                "meta": {
                                                    "id": "tt1111111",
                                                    "type": "movie",
                                                    "name": "Dual Art",
                                                    "poster": format!("http://127.0.0.1:{port}/poster.png"),
                                                    "background": format!("http://127.0.0.1:{port}/backdrop.png"),
                                                }
                                            })
                                            .to_string(),
                                        ),
                                    ),
                                    "/meta/movie/tt2222222.json" => (
                                        StatusCode::OK,
                                        Bytes::from(
                                            json!({
                                                "meta": {
                                                    "id": "tt2222222",
                                                    "type": "movie",
                                                    "name": "Replaced Store",
                                                    "poster": format!("http://127.0.0.1:{port}/replaced.png"),
                                                }
                                            })
                                            .to_string(),
                                        ),
                                    ),
                                    "/poster.png" => {
                                        let _ = tokio::time::timeout(
                                            TEST_TIMEOUT,
                                            art_barrier.wait(),
                                        )
                                        .await;
                                        (StatusCode::OK, Bytes::from(poster))
                                    }
                                    "/backdrop.png" => {
                                        let _ = tokio::time::timeout(
                                            TEST_TIMEOUT,
                                            art_barrier.wait(),
                                        )
                                        .await;
                                        (StatusCode::OK, Bytes::from(backdrop))
                                    }
                                    "/replaced.png" => {
                                        replaced_started.notify_one();
                                        let _ = tokio::time::timeout(
                                            TEST_TIMEOUT,
                                            allow_replaced.notified(),
                                        )
                                        .await;
                                        (StatusCode::OK, Bytes::from(replaced_poster))
                                    }
                                    _ => (StatusCode::NOT_FOUND, Bytes::new()),
                                };
                                Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(status)
                                        .body(Full::new(body))
                                        .expect("resp"),
                                )
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            })
        };

        let dir1 = tempfile::tempdir().expect("tempdir1");
        let dir2 = tempfile::tempdir().expect("tempdir2");
        let store1 = DiskMeta::open(dir1.path());
        let store2 = DiskMeta::open(dir2.path());
        let active_store: Arc<Mutex<Arc<DiskMeta>>> = Arc::new(Mutex::new(Arc::clone(&store1)));

        let getter_calls = Arc::new(AtomicUsize::new(0));
        // Production getters construct a fresh wrapper on every call even for the same node.
        let getter: NodeGetter = {
            let active_store = Arc::clone(&active_store);
            let getter_calls = Arc::clone(&getter_calls);
            Arc::new(move || {
                getter_calls.fetch_add(1, Ordering::SeqCst);
                let store = Arc::clone(&lock(&active_store));
                Some(Arc::new(MockNode {
                    entries: Vec::new(),
                    private: false,
                    meta: Some(store as Arc<dyn super::super::ExternalMeta>),
                }) as Arc<dyn ExternalNode>)
            })
        };
        let settings = StaticSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: false,
        };
        let svc = CatalogService::new(true).with_node_getter(Arc::clone(&getter));

        // Keep the initial wrapper alive so every getter call must return a distinct address.
        let initial_wrapper = getter().expect("node wrapper");
        let detail = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.title_detail(
                "tt1111111",
                "movie",
                Some(initial_wrapper.as_ref()),
                &settings,
            ),
        )
        .await
        .expect("detail1 timeout")
        .expect("detail1 ok");
        assert_eq!(detail.title, "Dual Art");

        let initial_completed = tokio::time::timeout(TEST_TIMEOUT, svc.drain_art_writebacks())
            .await
            .expect("initial art writeback tasks must complete");
        assert_eq!(
            initial_completed, 2,
            "poster and backdrop write-through tasks must both run"
        );
        let card = store1
            .cards
            .get("imdb:tt1111111")
            .expect("overlapping poster and backdrop write-through must retain card");
        assert_eq!(card.poster_hash, expected_poster);
        assert_eq!(card.backdrop_hash, expected_backdrop);
        assert!(store1.art.get(&expected_poster).is_some());
        assert!(store1.art.get(&expected_backdrop).is_some());
        drop(initial_wrapper);

        // Now start a write-through on store1, replace the active store with store2 before the
        // image arrives, and confirm the late image is discarded.
        let wrapper_before_replace = getter().expect("node wrapper");
        let detail2 = tokio::time::timeout(
            TEST_TIMEOUT,
            svc.title_detail(
                "tt2222222",
                "movie",
                Some(wrapper_before_replace.as_ref()),
                &settings,
            ),
        )
        .await
        .expect("detail2 timeout")
        .expect("detail2 ok");
        assert_eq!(detail2.title, "Replaced Store");

        tokio::time::timeout(TEST_TIMEOUT, replaced_started.notified())
            .await
            .expect("replaced art fetch must start");
        *lock(&active_store) = Arc::clone(&store2);
        let getter_calls_after_swap = getter_calls.load(Ordering::SeqCst);
        allow_replaced.notify_one();
        let replaced_completed = tokio::time::timeout(TEST_TIMEOUT, svc.drain_art_writebacks())
            .await
            .expect("replaced art writeback task must finish");
        assert_eq!(
            replaced_completed, 1,
            "replacement art writeback task must run to completion"
        );
        assert_eq!(
            getter_calls.load(Ordering::SeqCst),
            getter_calls_after_swap + 1,
            "late art task must finish HTTP fetch and invoke current_node identity check after store swap"
        );

        let card1 = store1.cards.get("imdb:tt2222222").expect("card1 exists");
        assert!(
            card1.poster_hash.is_empty(),
            "late art must be discarded after store replacement"
        );
        assert!(store1.art.get(&replaced_hash).is_none());
        assert!(store2.cards.get("imdb:tt2222222").is_none());
        assert!(store2.art.get(&replaced_hash).is_none());

        handle.abort();
    }

    /// Settings whose P2P-only switch the test flips while a request waits.
    struct LiveSettings {
        cinemeta: String,
        p2p_only: std::sync::atomic::AtomicBool,
    }

    impl ExternalSettings for LiveSettings {
        fn cinemeta_url(&self) -> String {
            self.cinemeta.clone()
        }
        fn p2p_only_metadata(&self) -> bool {
            self.p2p_only.load(Ordering::SeqCst)
        }
    }

    /// A browse waiting on another request's fetch must not fetch from Cinemeta itself once the
    /// user turned P2P-only on: when the first request is cancelled, the waiter answers from the
    /// peer index instead of retrying through the public network.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_browse_rechecks_p2p_only_before_it_fetches() {
        let hits = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = {
            let hits = Arc::clone(&hits);
            let first_started = Arc::clone(&first_started);
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let hits = Arc::clone(&hits);
                    let first_started = Arc::clone(&first_started);
                    tokio::spawn(async move {
                        let svc = service_fn(move |_req: Request<Incoming>| {
                            let hits = Arc::clone(&hits);
                            let first_started = Arc::clone(&first_started);
                            async move {
                                // The first fetch hangs until it is cancelled; any later one
                                // answers at once.
                                if hits.fetch_add(1, Ordering::SeqCst) == 0 {
                                    first_started.notify_one();
                                    std::future::pending::<()>().await;
                                }
                                let body = json!({
                                    "metas": [{ "id": "tt0133093", "type": "movie", "name": "The Matrix" }]
                                });
                                Ok::<_, std::convert::Infallible>(Response::new(Full::new(
                                    Bytes::from(body.to_string()),
                                )))
                            }
                        });
                        if let Err(err) = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await
                        {
                            eprintln!("test server connection ended: {err}");
                        }
                    });
                }
            })
        };

        let svc = Arc::new(CatalogService::new(true));
        let settings = Arc::new(LiveSettings {
            cinemeta: format!("http://127.0.0.1:{port}"),
            p2p_only: std::sync::atomic::AtomicBool::new(false),
        });
        let browse = |svc: &Arc<CatalogService>, settings: &Arc<LiveSettings>| {
            let svc = Arc::clone(svc);
            let settings = Arc::clone(settings);
            tokio::spawn(async move {
                let node = MockNode {
                    entries: Vec::new(),
                    private: false,
                    meta: None,
                };
                svc.browse(
                    CatalogBrowseQuery::default(),
                    Some(&node),
                    settings.as_ref(),
                )
                .await
            })
        };

        let first = browse(&svc, &settings);
        tokio::time::timeout(TEST_TIMEOUT, first_started.notified())
            .await
            .expect("the first browse reaches Cinemeta");
        let waiter = browse(&svc, &settings);
        let key = "movie:top:::0";
        let deadline = Instant::now() + TEST_TIMEOUT;
        while lock(&svc.browse_inflight)
            .get(key)
            .is_none_or(|tx| tx.receiver_count() == 0)
        {
            assert!(Instant::now() < deadline, "the second browse never waited");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        settings.p2p_only.store(true, Ordering::SeqCst);
        first.abort();
        let answer = tokio::time::timeout(TEST_TIMEOUT, waiter)
            .await
            .expect("the waiting browse answers")
            .expect("the waiting browse task");

        assert_eq!(answer.source, "p2p-only");
        assert!(answer.items.is_empty());
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "no Cinemeta request after P2P-only was turned on"
        );
        server.abort();
    }
}
