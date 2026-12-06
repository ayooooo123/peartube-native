//! Multi-signal similar shows and movies engine (`src/external/similar.js`): Cinemeta without a
//! key, the Wikidata film series, and TMDB when the user has an API key.
//!
//! Every request honors the privacy gate (`p2pOnlyMetadata` / `privateRouting`) when it is sent
//! and on each redirect hop.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, join_all};
use serde::Serialize;
use serde_json::Value;
use tokio::time::Instant;

use crate::art::{CINEMETA_URL, is_imdb_id};
use crate::protocol::{encode_uri_component, js_number, js_trim};
use crate::virtual_webm::GuardedHttpPool;

use super::catalog::{CatalogItem, extract_year};
use super::http_client::{
    FetchExtras, HopPolicy, HttpFetchOptions, HttpJsonResponse, http_json_with,
};
use super::similar_jobs::{
    PoolEntry, SearchJob, collect_hop2_queries, genre_url, search_url, signal_priority, wave1_jobs,
};
use super::similar_score::{
    EXCLUDED_UNMATCHED_GENRES, MAX_FRANCHISE_HEAD, MAX_SERIES, RankCandidate, RankContext,
    SeedProfile, SimilarMeta, build_seed_profile, clean_imdb_id, js_number_text, js_string,
    number_or_zero, pick_text, rank_similar_candidates, truthy,
};
use super::similar_series::{SeriesAnswer, SeriesLookup, SeriesNet, series_only_items};
use super::{ExternalError, lock};

const META_TTL: Duration = Duration::from_secs(30 * 60);
const SIMILAR_TTL: Duration = Duration::from_secs(30 * 60);
/// A provisional result (built before a final film-series answer, or from degraded sources) is
/// kept briefly, so the next open picks up the series once the lookup cache holds it. Clients
/// get `provisional: true` and must not pin such a list.
const SIMILAR_PARTIAL_TTL: Duration = Duration::from_secs(60);
/// End-to-end wait for the series lookup when the seed's own metadata cannot load. A late
/// answer still fills the lookup cache for the next open.
const SERIES_FALLBACK_BUDGET: Duration = Duration::from_millis(1000);
const TMDB_BASE: &str = "https://api.themoviedb.org/3";
const PROLIFIC_CAST_THRESHOLD: usize = 16;
const SERIES_ENRICH_MAX: usize = 6;
const MAX_META_CACHE: usize = 512;
const MAX_GENRE_CACHE: usize = 128;
const MAX_SIMILAR_CACHE: usize = 128;
const MAX_TMDB_IMDB_CACHE: usize = 1024;
const MAX_RANKED: usize = 100;
const DEFAULT_TIMEOUT_MS: u64 = 4500;
const P2P_ONLY_NOTE: &str = "Clearnet metadata disabled";

/// `isClearnetBlocked`: true while the user allows no clearnet metadata request.
pub type Gate = Arc<dyn Fn() -> bool + Send + Sync>;

/// `httpJsonFn`: fetches a URL with a time limit in milliseconds and extra request headers.
/// `None` stands for a failed request.
pub type JsonFetch = Arc<
    dyn Fn(String, u64, Vec<(String, String)>) -> BoxFuture<'static, Option<HttpJsonResponse>>
        + Send
        + Sync,
>;

/// The network side of the engine: the privacy gate in front of every fetch.
struct SimilarNet {
    blocked: Gate,
    fetch: JsonFetch,
}

impl SimilarNet {
    /// `safeJson`: the JSON body of a 200 answer.
    async fn safe_json(&self, url: String, timeout_ms: u64) -> Option<Value> {
        let res = self.fetch_json(url, timeout_ms, Vec::new()).await?;
        if res.status != 200 {
            return None;
        }
        res.data
    }
}

impl SeriesNet for SimilarNet {
    fn blocked(&self) -> bool {
        (self.blocked)()
    }

    fn fetch_json(
        &self,
        url: String,
        timeout_ms: u64,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'static, Option<HttpJsonResponse>> {
        if self.blocked() {
            return Box::pin(std::future::ready(None));
        }
        (self.fetch)(url, timeout_ms, headers)
    }
}

/// The engine's real fetch: a guarded keep-alive pool, and the gate again before every redirect
/// hop and retry.
fn http_fetch(blocked: &Gate, allow_private: bool) -> JsonFetch {
    let gate = Arc::clone(blocked);
    let allow_hop: HopPolicy = Arc::new(move |_: &str| !gate());
    let extras = FetchExtras {
        allow_hop: Some(allow_hop),
        pool: Some(GuardedHttpPool::new(allow_private)),
    };
    Arc::new(
        move |url: String, timeout_ms: u64, headers: Vec<(String, String)>| {
            let extras = extras.clone();
            async move {
                let opts = HttpFetchOptions {
                    headers,
                    timeout_ms,
                    allow_private,
                    ..HttpFetchOptions::default()
                };
                http_json_with(&url, opts, &extras).await.ok()
            }
            .boxed()
        },
    )
}

/// `Number(searchParams.get(name))`: a missing or empty parameter is 0.
pub fn number_text(raw: Option<&str>) -> f64 {
    raw.map_or(0.0, js_number)
}

/// `Number(params[name])` of a peer command. A missing value is 0, which takes the default.
pub fn number_json(raw: Option<&Value>) -> f64 {
    match raw {
        None | Some(Value::Null) => 0.0,
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(s)) => js_number(s),
        Some(Value::Bool(b)) => f64::from(u8::from(*b)),
        Some(Value::Array(_) | Value::Object(_)) => f64::NAN,
    }
}

/// The type filter and the page of a similar request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimilarQuery {
    media_type: &'static str,
    skip: usize,
    limit: usize,
}

impl SimilarQuery {
    /// `media_type` counts only as `series` or `movie`. `skip` and `limit` are the request's
    /// numbers ([`number_text`], [`number_json`]): `skip` has a floor of 0, and `limit` is 24
    /// by default and stays within 1 to 60.
    pub fn new(media_type: &str, skip: f64, limit: f64) -> Self {
        let media_type = match media_type {
            "series" => "series",
            "movie" => "movie",
            _ => "",
        };
        let skip = if skip.is_nan() {
            0.0
        } else {
            skip.floor().max(0.0)
        };
        let limit = if limit.is_nan() || limit == 0.0 {
            24.0
        } else {
            limit.floor().clamp(1.0, 60.0)
        };
        Self {
            media_type,
            skip: skip as usize,
            limit: limit as usize,
        }
    }
}

/// The title that a similar list was built for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SimilarSeed {
    pub imdb_id: String,
    #[serde(rename = "type")]
    pub media_type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub genres: Option<Vec<String>>,
}

/// One page of a similar list.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SimilarResponse {
    pub items: Vec<CatalogItem>,
    /// Where the list comes from: `cinemeta`, `cinemeta+tmdb`, `cinemeta+wikidata`, `wikidata`
    /// or `p2p-only`.
    pub source: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<&'static str>,
    /// The list may still change, so a client must not pin it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub provisional: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<SimilarSeed>,
    pub total: usize,
    pub has_more: bool,
}

impl SimilarResponse {
    fn empty(source: &'static str) -> Self {
        Self {
            items: Vec::new(),
            source,
            note: None,
            provisional: false,
            error: None,
            seed: None,
            total: 0,
            has_more: false,
        }
    }

    fn p2p_only() -> Self {
        Self {
            note: Some(P2P_ONLY_NOTE),
            ..Self::empty("p2p-only")
        }
    }
}

/// The full ranked list of one seed, before paging.
struct Ranked {
    items: Vec<CatalogItem>,
    partial: bool,
    source: &'static str,
    seed: Option<SimilarSeed>,
}

/// A [`Ranked`] list in the cache.
struct CachedSimilar {
    ranked: Ranked,
    at: Instant,
    ttl: Duration,
}

/// The seed of one request, as every step of the pipeline reads it.
struct Seed<'a> {
    base: &'a str,
    imdb_id: &'a str,
    media_type: &'static str,
    meta: &'a SimilarMeta,
    profile: &'a SeedProfile,
}

/// The candidates of one request, in the order of discovery.
struct Pool {
    seed_id: String,
    entries: Vec<PoolEntry>,
    index: HashMap<String, usize>,
}

impl Pool {
    fn new(seed_id: &str) -> Self {
        Self {
            seed_id: seed_id.to_owned(),
            entries: Vec::new(),
            index: HashMap::new(),
        }
    }

    /// `upsert`: adds `signal` to the candidate of `meta`, and creates the candidate when it is
    /// new. Returns the candidate's place, or `None` for a record without a valid IMDb id and
    /// for the seed itself.
    fn upsert(&mut self, meta: &SimilarMeta, signal: &str, rank: usize) -> Option<usize> {
        let id = meta.imdb_id.as_str();
        if !is_imdb_id(id) || id == self.seed_id {
            return None;
        }
        let has_genres = !meta.genres.is_empty();
        let at = match self.index.get(id) {
            Some(&at) => at,
            None => {
                let at = self.entries.len();
                self.index.insert(id.to_owned(), at);
                self.entries.push(PoolEntry {
                    id: id.to_owned(),
                    meta: meta.clone(),
                    signals: Vec::new(),
                    best_rank: rank,
                    enriched: has_genres,
                });
                at
            }
        };
        let entry = self.entries.get_mut(at)?;
        if !entry.enriched && has_genres {
            entry.meta = meta.clone();
            entry.enriched = true;
        }
        if !entry.signals.iter().any(|s| s == signal) {
            entry.signals.push(signal.to_owned());
        }
        entry.best_rank = entry.best_rank.min(rank);
        Some(at)
    }

    fn get(&self, at: usize) -> Option<&PoolEntry> {
        self.entries.get(at)
    }
}

/// What discovery found for one seed.
struct Found {
    pool: Pool,
    prolific_cast: HashSet<String>,
    tmdb_hits: usize,
    /// The film-series answer was not final when the candidates were collected.
    partial: bool,
}

/// A TMDB recommendation with its IMDb id, as a record that stands in until Cinemeta answers.
struct TmdbHit {
    stub: SimilarMeta,
    signals: Vec<String>,
}

/// A TMDB row with the signals of the lists that name it.
struct TmdbPick<'a> {
    tmdb_id: String,
    row: &'a Value,
    signals: Vec<String>,
}

/// The `metas` list of a Cinemeta catalog answer.
fn read_metas(data: &Value) -> Option<Vec<SimilarMeta>> {
    let metas = data.get("metas")?.as_array()?;
    Some(metas.iter().map(SimilarMeta::from_value).collect())
}

/// Whether a direct hit with its full record really is of the seed's kind: it has genres, it
/// is no short and no unmatched excluded genre, its country fits, and it shares a genre.
fn verified_direct(entry: &PoolEntry, profile: &SeedProfile) -> bool {
    let genres: Vec<String> = entry.meta.genres.iter().map(|g| g.to_lowercase()).collect();
    let has = |genre: &str| genres.iter().any(|g| g == genre);
    if genres.is_empty() || has("short") {
        return false;
    }
    if EXCLUDED_UNMATCHED_GENRES
        .into_iter()
        .any(|genre| !profile.genre_set.contains(genre) && has(genre))
    {
        return false;
    }
    let countries = &entry.meta.countries;
    let country_ok = profile.countries.is_empty()
        || countries.is_empty()
        || countries.iter().any(|c| profile.countries.contains(c));
    country_ok && genres.iter().any(|g| profile.genre_set.contains(g))
}

/// The current year (UTC).
fn current_year() -> u32 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    // Civil date from the day count.
    let z = i64::try_from(secs / 86_400).unwrap_or(0) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let month_from_march = (5 * doy + 2) / 153;
    let year = yoe + era * 400 + i64::from(month_from_march >= 10);
    u32::try_from(year).unwrap_or(0)
}

/// Shared values by key, each with the time it was stored.
type TimedCache<T> = Mutex<HashMap<String, (Arc<T>, Instant)>>;

/// Similar titles for a seed. One engine keeps the caches of every request.
pub struct SimilarEngine {
    net: Arc<SimilarNet>,
    series: Arc<SeriesLookup>,
    /// Full records by `<type>:<id>` and `any:<id>`.
    meta_cache: TimedCache<SimilarMeta>,
    /// Genre catalogs by URL.
    genre_cache: TimedCache<Vec<SimilarMeta>>,
    /// Ranked lists by `<type or any>:<id>`.
    similar_cache: Mutex<HashMap<String, Arc<CachedSimilar>>>,
    /// IMDb ids by `<tmdb type>:<tmdb id>`.
    tmdb_imdb_cache: Mutex<HashMap<String, String>>,
}

impl SimilarEngine {
    /// An engine over the caller's gate and fetch.
    pub fn new(blocked: Gate, fetch: JsonFetch) -> Self {
        let net = Arc::new(SimilarNet { blocked, fetch });
        let series = SeriesLookup::new(Arc::clone(&net) as Arc<dyn SeriesNet>);
        Self {
            net,
            series,
            meta_cache: Mutex::default(),
            genre_cache: Mutex::default(),
            similar_cache: Mutex::default(),
            tmdb_imdb_cache: Mutex::default(),
        }
    }

    /// An engine that fetches over guarded HTTP.
    pub fn http(blocked: Gate, allow_private: bool) -> Self {
        let fetch = http_fetch(&blocked, allow_private);
        Self::new(blocked, fetch)
    }

    /// `similar`: one page of the titles similar to `raw_id` (an IMDb id, also as `imdb:<id>`
    /// or with a `:<season>:<episode>` tail). `cinemeta_url` and `tmdb_api_key` are the user's
    /// settings; both may be empty.
    pub async fn similar(
        &self,
        raw_id: &str,
        query: SimilarQuery,
        cinemeta_url: &str,
        tmdb_api_key: &str,
    ) -> Result<SimilarResponse, ExternalError> {
        let imdb_id = clean_imdb_id(raw_id).to_lowercase();
        if !is_imdb_id(&imdb_id) {
            return Err(ExternalError::bad_request("Invalid IMDb id"));
        }
        if self.net.blocked() {
            return Ok(SimilarResponse::p2p_only());
        }

        let kind = if query.media_type.is_empty() {
            "any"
        } else {
            query.media_type
        };
        let cache_key = format!("{kind}:{imdb_id}");
        let cached = lock(&self.similar_cache)
            .get(&cache_key)
            .filter(|entry| entry.at.elapsed() < entry.ttl)
            .cloned();
        let entry = match cached {
            Some(entry) => entry,
            None => {
                let computed = self
                    .compute(&imdb_id, query.media_type, cinemeta_url, tmdb_api_key)
                    .await;
                // Privacy turned on while the lookup ran: discard the work and cache nothing.
                if self.net.blocked() {
                    return Ok(SimilarResponse::p2p_only());
                }
                let ranked = match computed {
                    Ok(ranked) => ranked,
                    // Usually Cinemeta being unreachable: never final.
                    Err((source, error)) => {
                        return Ok(SimilarResponse {
                            provisional: true,
                            error: Some(error),
                            ..SimilarResponse::empty(source)
                        });
                    }
                };
                let ttl = if ranked.partial {
                    SIMILAR_PARTIAL_TTL
                } else {
                    SIMILAR_TTL
                };
                let entry = Arc::new(CachedSimilar {
                    ranked,
                    at: Instant::now(),
                    ttl,
                });
                let mut cache = lock(&self.similar_cache);
                if cache.len() > MAX_SIMILAR_CACHE {
                    cache.clear();
                }
                cache.insert(cache_key, Arc::clone(&entry));
                entry
            }
        };

        let ranked = &entry.ranked;
        let page: Vec<CatalogItem> = ranked
            .items
            .iter()
            .skip(query.skip)
            .take(query.limit)
            .cloned()
            .collect();
        let total = ranked.items.len();
        Ok(SimilarResponse {
            has_more: query.skip.saturating_add(page.len()) < total,
            items: page,
            source: ranked.source,
            note: None,
            provisional: ranked.partial,
            error: None,
            seed: ranked.seed.clone(),
            total,
        })
    }

    /// `clearnetBase`: the Cinemeta base URL, or `None` while the gate is closed.
    fn clearnet_base(&self, cinemeta_url: &str) -> Option<String> {
        if self.net.blocked() {
            return None;
        }
        let url = if cinemeta_url.is_empty() {
            CINEMETA_URL
        } else {
            cinemeta_url
        };
        let base = url.trim_end_matches('/');
        (!base.is_empty()).then(|| base.to_owned())
    }

    /// `safeGenreJson`: the titles of a genre catalog, cached by URL.
    async fn genre_metas(&self, url: String) -> Arc<Vec<SimilarMeta>> {
        let hit = lock(&self.genre_cache)
            .get(&url)
            .filter(|(_, at)| at.elapsed() < META_TTL)
            .map(|(metas, _)| Arc::clone(metas));
        if let Some(hit) = hit {
            return hit;
        }
        let data = self.net.safe_json(url.clone(), 2500).await;
        let Some(metas) = data.as_ref().and_then(read_metas) else {
            return Arc::default();
        };
        let metas = Arc::new(metas);
        let mut cache = lock(&self.genre_cache);
        if cache.len() > MAX_GENRE_CACHE {
            cache.clear();
        }
        cache.insert(url, (Arc::clone(&metas), Instant::now()));
        metas
    }

    /// The titles of a Cinemeta search.
    async fn search_metas(&self, url: String) -> Vec<SimilarMeta> {
        let data = self.net.safe_json(url, DEFAULT_TIMEOUT_MS).await;
        data.as_ref().and_then(read_metas).unwrap_or_default()
    }

    /// `fetchCinemetaMeta`: the full record of a title. Without `strict`, the other type is
    /// tried when the preferred one has no record.
    async fn fetch_cinemeta_meta(
        &self,
        base: &str,
        imdb_id: &str,
        preferred: &str,
        strict: bool,
    ) -> Option<Arc<SimilarMeta>> {
        let any_key = format!("any:{imdb_id}");
        let hit = {
            let cache = lock(&self.meta_cache);
            let typed = (!preferred.is_empty())
                .then(|| cache.get(&format!("{preferred}:{imdb_id}")))
                .flatten();
            typed
                .or_else(|| cache.get(&any_key))
                .filter(|(_, at)| at.elapsed() < META_TTL)
                .map(|(meta, _)| Arc::clone(meta))
        };
        if hit.is_some() {
            return hit;
        }

        let types: &[&str] = match (strict, preferred) {
            (true, "series") => &["series"],
            (true, "movie") => &["movie"],
            (_, "series") => &["series", "movie"],
            _ => &["movie", "series"],
        };
        for kind in types {
            let url = format!("{base}/meta/{kind}/{imdb_id}.json");
            let data = self.net.safe_json(url, 4000).await;
            let Some(record) = data.as_ref().and_then(|data| data.get("meta")) else {
                continue;
            };
            let mut meta = SimilarMeta::from_value(record);
            if meta.name.is_empty() {
                continue;
            }
            if meta.media_type.is_empty() {
                meta.media_type = (*kind).to_owned();
            }
            let meta = Arc::new(meta);
            let at = Instant::now();
            let mut cache = lock(&self.meta_cache);
            if cache.len() > MAX_META_CACHE {
                cache.clear();
            }
            cache.insert(format!("{kind}:{imdb_id}"), (Arc::clone(&meta), at));
            cache.insert(any_key, (Arc::clone(&meta), at));
            return Some(meta);
        }
        None
    }

    /// The IMDb id and the card fields of one TMDB pick.
    async fn tmdb_hit(&self, tmdb_type: &str, pick: &TmdbPick<'_>, key: &str) -> Option<TmdbHit> {
        let ext_key = format!("{tmdb_type}:{}", pick.tmdb_id);
        let cached = lock(&self.tmdb_imdb_cache).get(&ext_key).cloned();
        let imdb_id = match cached {
            Some(imdb_id) => imdb_id,
            None => {
                let url = format!(
                    "{TMDB_BASE}/{tmdb_type}/{}/external_ids?api_key={key}",
                    encode_uri_component(&pick.tmdb_id)
                );
                let ext = self.net.safe_json(url, 5000).await;
                let text = ext
                    .as_ref()
                    .map(|ext| pick_text(ext, &["imdb_id"]))
                    .unwrap_or_default();
                let imdb_id = js_trim(&text).to_owned();
                if !is_imdb_id(&imdb_id) {
                    return None;
                }
                let mut cache = lock(&self.tmdb_imdb_cache);
                if cache.len() > MAX_TMDB_IMDB_CACHE {
                    cache.clear();
                }
                cache.insert(ext_key, imdb_id.clone());
                imdb_id
            }
        };

        let row = pick.row;
        let title = pick_text(row, &["name", "title"]);
        let rating = row
            .get("vote_average")
            .filter(|vote| truthy(vote))
            .map(|vote| {
                let tenths = (number_or_zero(Some(vote)) * 10.0 + 0.5).floor();
                js_number_text(tenths / 10.0)
            })
            .unwrap_or_default();
        Some(TmdbHit {
            stub: SimilarMeta {
                name: if title.is_empty() {
                    imdb_id.clone()
                } else {
                    title
                },
                year: extract_year(&pick_text(row, &["first_air_date", "release_date"])),
                rating,
                description: pick_text(row, &["overview"]),
                imdb_id,
                ..SimilarMeta::default()
            },
            signals: pick.signals.clone(),
        })
    }

    /// `resolveTmdbCollaborative`: the titles that TMDB recommends for the seed or lists as
    /// similar, each with the IMDb id that TMDB knows.
    async fn tmdb_collaborative(&self, seed: &Seed<'_>, api_key: &str) -> Vec<TmdbHit> {
        let tmdb_type = if seed.media_type == "series" {
            "tv"
        } else {
            "movie"
        };
        let key = encode_uri_component(api_key);
        let mut tmdb_id = seed.meta.moviedb_id.clone();
        if tmdb_id.is_empty() {
            let url = format!(
                "{TMDB_BASE}/find/{}?external_source=imdb_id&api_key={key}",
                encode_uri_component(seed.imdb_id)
            );
            let found = self.net.safe_json(url, 6000).await;
            let results = if tmdb_type == "tv" {
                "tv_results"
            } else {
                "movie_results"
            };
            let first = found
                .as_ref()
                .and_then(|found| found.get(results))
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .and_then(|row| row.get("id"))
                .filter(|id| truthy(id));
            if let Some(id) = first {
                tmdb_id = js_string(id);
            }
        }
        if tmdb_id.is_empty() {
            return Vec::new();
        }

        let list = |kind: &str| {
            format!(
                "{TMDB_BASE}/{tmdb_type}/{}/{kind}?api_key={key}&page=1",
                encode_uri_component(&tmdb_id)
            )
        };
        let (recommended, similar) = tokio::join!(
            self.net.safe_json(list("recommendations"), 6000),
            self.net.safe_json(list("similar"), 6000)
        );

        let mut picks: Vec<TmdbPick<'_>> = Vec::new();
        for (data, kind, max) in [(&recommended, "rec", 14), (&similar, "sim", 12)] {
            let rows = data
                .as_ref()
                .and_then(|data| data.get("results"))
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            for (idx, row) in rows.iter().take(max).enumerate() {
                let Some(id) = row.get("id").filter(|id| truthy(id)) else {
                    continue;
                };
                let tmdb_id = js_string(id);
                let signal = format!("tmdb:{kind}:{idx}");
                match picks.iter_mut().find(|pick| pick.tmdb_id == tmdb_id) {
                    Some(pick) => pick.signals.push(signal),
                    None => picks.push(TmdbPick {
                        tmdb_id,
                        row,
                        signals: vec![signal],
                    }),
                }
            }
        }
        picks.truncate(18);

        let hits = join_all(
            picks
                .iter()
                .map(|pick| self.tmdb_hit(tmdb_type, pick, &key)),
        )
        .await;
        hits.into_iter().flatten().collect()
    }

    /// Replaces each picked candidate's record with its full Cinemeta record.
    async fn enrich(&self, pool: &mut Pool, picks: &[usize], seed: &Seed<'_>) {
        let details = join_all(picks.iter().map(|&at| {
            let id = pool.get(at).map(|entry| entry.id.as_str());
            async move {
                self.fetch_cinemeta_meta(seed.base, id?, seed.media_type, true)
                    .await
            }
        }))
        .await;
        for (&at, detail) in picks.iter().zip(details) {
            if let (Some(entry), Some(detail)) = (pool.entries.get_mut(at), detail) {
                entry.meta = SimilarMeta::clone(&detail);
                entry.enriched = true;
            }
        }
    }

    /// Search, TMDB and film-series discovery, the enrichment of the best candidates, and the
    /// 2-hop pass over what the verified direct hits share.
    async fn discover(
        &self,
        seed: &Seed<'_>,
        search_jobs: &[SearchJob],
        tmdb_key: &str,
        series_now: &Mutex<Option<SeriesAnswer>>,
    ) -> Found {
        let searches = join_all(
            search_jobs
                .iter()
                .map(|job| self.search_metas(search_url(seed.base, seed.media_type, &job.query))),
        );
        let tmdb = async {
            if tmdb_key.is_empty() {
                Vec::new()
            } else {
                self.tmdb_collaborative(seed, tmdb_key).await
            }
        };
        let (search_results, tmdb_hits) = tokio::join!(searches, tmdb);

        // Provisional until the series lookup gave a final answer (TV seeds never need one).
        let is_movie = seed.media_type == "movie";
        let series_answer = lock(series_now).clone();
        let partial = is_movie && !series_answer.as_ref().is_some_and(|a| a.is_final);
        let series_members = series_answer
            .filter(|_| is_movie)
            .map(|answer| answer.members)
            .unwrap_or_default();

        let mut pool = Pool::new(seed.imdb_id);
        let mut prolific_cast = HashSet::new();
        for (job, metas) in search_jobs.iter().zip(&search_results) {
            if job.kind == "cast" && metas.len() >= PROLIFIC_CAST_THRESHOLD {
                prolific_cast.insert(job.query.to_lowercase());
            }
            let signal = format!("{}:{}", job.kind, job.query);
            for (idx, meta) in metas.iter().take(12).enumerate() {
                pool.upsert(meta, &signal, idx);
            }
        }
        for (idx, hit) in tmdb_hits.iter().enumerate() {
            let stub = SimilarMeta {
                media_type: seed.media_type.to_owned(),
                ..hit.stub.clone()
            };
            for signal in &hit.signals {
                pool.upsert(&stub, signal, idx);
            }
        }
        // Same-series members (Wikidata P179) carry `series:<shared-cast weight 0..1>`.
        let mut series_entries = Vec::new();
        for (idx, member) in series_members.iter().enumerate() {
            let stub = member.stub(seed.media_type);
            if let Some(at) = pool.upsert(&stub, &member.signal(), idx) {
                series_entries.push(at);
            }
        }

        // Candidates without genres that a real signal found, the most promising first:
        // (place, has a franchise signal).
        let mut unenriched: Vec<(usize, u32, usize, bool)> = pool
            .entries
            .iter()
            .enumerate()
            .filter(|(_, e)| !e.enriched && e.signals.iter().any(|s| !s.starts_with("genre:")))
            .map(|(at, e)| {
                let franchise = e.signals.iter().any(|s| s.starts_with("franchise:"));
                (at, signal_priority(&e.signals), e.best_rank, franchise)
            })
            .collect();
        unenriched.sort_by(|a, b| b.1.cmp(&a.1).then(a.2.cmp(&b.2)));

        // Same-series titles enrich first: Cinemeta search hits carry no genres, so an entry
        // that is never enriched cannot score. Then keep places for cast and creator hits
        // outside the franchise, so franchise results cannot starve shared-universe titles.
        let mut to_enrich: Vec<usize> = Vec::new();
        for &at in &series_entries {
            if to_enrich.len() >= SERIES_ENRICH_MAX {
                break;
            }
            if pool.get(at).is_some_and(|e| !e.enriched) && !to_enrich.contains(&at) {
                to_enrich.push(at);
            }
        }
        let series_picked = to_enrich.len();
        for &(at, _, _, franchise) in &unenriched {
            if !franchise && to_enrich.len() < series_picked + 5 && !to_enrich.contains(&at) {
                to_enrich.push(at);
            }
        }
        for &(at, ..) in &unenriched {
            if to_enrich.len() >= series_picked + 12 {
                break;
            }
            if !to_enrich.contains(&at) {
                to_enrich.push(at);
            }
        }
        self.enrich(&mut pool, &to_enrich, seed).await;

        let verified: Vec<&PoolEntry> = to_enrich
            .iter()
            .filter_map(|&at| pool.get(at))
            .filter(|entry| verified_direct(entry, seed.profile))
            .collect();
        let hop2 = collect_hop2_queries(&verified, seed.profile, &prolific_cast);
        if !hop2.is_empty() {
            let results = join_all(hop2.iter().map(|(query, _)| {
                self.search_metas(search_url(seed.base, seed.media_type, query))
            }))
            .await;
            let mut hop2_new = Vec::new();
            for ((query, kind), metas) in hop2.iter().zip(&results) {
                let signal = format!("{kind}:{query}");
                for (idx, meta) in metas.iter().take(8).enumerate() {
                    let existed = pool.index.contains_key(&meta.imdb_id);
                    if let Some(at) = pool.upsert(meta, &signal, idx)
                        && !existed
                        && pool.get(at).is_some_and(|e| !e.enriched)
                    {
                        hop2_new.push(at);
                    }
                }
            }
            hop2_new.truncate(4);
            self.enrich(&mut pool, &hop2_new, seed).await;
        }

        Found {
            pool,
            prolific_cast,
            tmdb_hits: tmdb_hits.len(),
            partial,
        }
    }

    /// `computeRankedSimilar`: the full ranked list of a seed, or the source and the text of
    /// an error.
    async fn compute(
        &self,
        imdb_id: &str,
        preferred: &'static str,
        cinemeta_url: &str,
        tmdb_api_key: &str,
    ) -> Result<Ranked, (&'static str, &'static str)> {
        let Some(base) = self.clearnet_base(cinemeta_url) else {
            return Ok(Ranked {
                items: Vec::new(),
                partial: false,
                source: "p2p-only",
                seed: None,
            });
        };
        let series_only = |items: Vec<CatalogItem>| Ranked {
            items,
            partial: true,
            source: "wikidata",
            seed: Some(SimilarSeed {
                imdb_id: imdb_id.to_owned(),
                media_type: "movie",
                title: None,
                genres: None,
            }),
        };

        // Film series only (TV seeds skip it). The lookup runs beside the seed fetch, under the
        // privacy gate, and the normal path never waits for it, so a slow Wikidata answer
        // cannot delay the result. It runs to its end even when this request goes away, so the
        // answer fills the lookup cache for the next open.
        let started = Instant::now();
        let series_now = Arc::new(Mutex::new(None));
        let mut series_task = None;
        if preferred == "series" {
            *lock(&series_now) = Some(SeriesAnswer::none());
        } else {
            let lookup = Arc::clone(&self.series);
            let slot = Arc::clone(&series_now);
            let id = imdb_id.to_owned();
            series_task = Some(tokio::spawn(async move {
                let answer = lookup.lookup(&id).await;
                *lock(&slot) = Some(answer);
            }));
        }

        let Some(seed_meta) = self
            .fetch_cinemeta_meta(&base, imdb_id, preferred, false)
            .await
        else {
            // No seed metadata (Cinemeta down or unknown title): series members alone still
            // beat an empty list, which would push every client to its genre-row fallback.
            // Wait for the lookup only within one end-to-end budget.
            let waiting = lock(&series_now).is_none();
            let left = SERIES_FALLBACK_BUDGET.saturating_sub(started.elapsed());
            if let Some(task) = series_task.as_mut()
                && waiting
                && !left.is_zero()
            {
                let _ = tokio::time::timeout(left, task).await;
            }
            let answer = lock(&series_now).clone().unwrap_or_default();
            let items = series_only_items(&answer.members);
            return if items.is_empty() {
                Err(("cinemeta", "Title metadata not found"))
            } else {
                Ok(series_only(items))
            };
        };

        let media_type = if seed_meta.media_type == "series" {
            "series"
        } else {
            "movie"
        };
        let meta = SimilarMeta {
            imdb_id: imdb_id.to_owned(),
            media_type: media_type.to_owned(),
            ..SimilarMeta::clone(&seed_meta)
        };
        let profile = build_seed_profile(&meta);
        let seed = Seed {
            base: &base,
            imdb_id,
            media_type,
            meta: &meta,
            profile: &profile,
        };
        let (search_jobs, genre_jobs) = wave1_jobs(&profile);

        // Overlap the slow genre catalog downloads with the fast search, enrichment and 2-hop
        // discovery.
        let genres = join_all(
            genre_jobs
                .iter()
                .map(|job| self.genre_metas(genre_url(&base, media_type, job))),
        );
        let discovery = self.discover(&seed, &search_jobs, js_trim(tmdb_api_key), &series_now);
        let (genre_results, mut found) = tokio::join!(genres, discovery);
        for (job, metas) in genre_jobs.iter().zip(&genre_results) {
            let signal = format!("genre:{}:{}", job.genre, job.list);
            for (idx, m) in metas.iter().enumerate() {
                found.pool.upsert(m, &signal, 50 + idx);
            }
        }

        let candidates: Vec<RankCandidate<'_>> = found
            .pool
            .entries
            .iter()
            .map(|entry| RankCandidate {
                meta: &entry.meta,
                signals: &entry.signals,
            })
            .collect();
        let mut ranked = rank_similar_candidates(
            &meta,
            &candidates,
            &RankContext {
                prolific_cast: &found.prolific_cast,
                current_year: current_year(),
                max_series: MAX_SERIES,
                max_franchise_head: MAX_FRANCHISE_HEAD,
            },
        );
        ranked.truncate(MAX_RANKED);

        let seed_out = SimilarSeed {
            imdb_id: imdb_id.to_owned(),
            media_type,
            title: Some(profile.title.clone()),
            genres: Some(profile.genres.clone()),
        };
        // Candidate sources failed (search, enrichment) but the series is known: series stubs
        // carry no genres and cannot score. When no series member survived, put the series
        // first and mark the list provisional, even when genre rows still produced a list.
        // Read the lookup now: it may have answered while the slower genre catalogs ran.
        let known = if media_type == "movie" {
            lock(&series_now).clone().unwrap_or_default().members
        } else {
            Arc::default()
        };
        let survived = ranked
            .iter()
            .any(|item| known.iter().any(|m| m.imdb_id == item.imdb_id));
        let fallback = if survived {
            Vec::new()
        } else {
            series_only_items(&known)
        };
        if !fallback.is_empty() {
            if ranked.is_empty() {
                return Ok(series_only(fallback));
            }
            let mut items = fallback;
            items.extend(ranked);
            items.truncate(MAX_RANKED);
            return Ok(Ranked {
                items,
                partial: true,
                source: "cinemeta+wikidata",
                seed: Some(seed_out),
            });
        }
        Ok(Ranked {
            items: ranked,
            partial: found.partial,
            source: if found.tmdb_hits > 0 {
                "cinemeta+tmdb"
            } else {
                "cinemeta"
            },
            seed: Some(seed_out),
        })
    }
}
