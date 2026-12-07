//! Keyless film-series lookup of the similar engine (`src/external/similar-series.js`): the other
//! members of the seed's Wikidata "part of the series" (P179), matched by IMDb id (P345). It
//! needs no TMDB key and finds series whose titles share no words.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use serde::Serialize;
use serde_json::Value;
use tokio::time::Instant;

use crate::art::is_imdb_id;
use crate::protocol::{encode_uri_component, js_number, js_trim};

use super::catalog::CatalogItem;
use super::http_client::HttpJsonResponse;
use super::lock;
use super::similar_score::{SimilarMeta, normalize_similar_item, round2};

/// WDQS v2 endpoint.
const WIKIDATA_SPARQL: &str = "https://query-next.wikidata.org/sparql";
/// Wikimedia asks for a descriptive agent with a contact URL. An agent that names the app is
/// not allowed, so this one names the feature and the maintainer's public contact.
pub const WIKIDATA_USER_AGENT: &str = "FilmSeriesMetadata/1.0 (https://github.com/ayooooo123)";
const QUERY_TIMEOUT: &str = "3s";
const REQUEST_TIMEOUT_MS: u64 = 3500;
const MEMBER_LIMIT: usize = 24;
const CACHE_MAX: usize = 256;
const HIT_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// A failed lookup (transport error, 5xx) waits this long before the same title asks again.
const FAILURE_RETRY: Duration = Duration::from_secs(60);
const COOLDOWN_DEFAULT: Duration = Duration::from_secs(60);
const COOLDOWN_MIN: Duration = Duration::from_secs(1);
/// Stands in for a cooldown end that the clock cannot represent.
const COOLDOWN_FAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// Admission under the documented anonymous WDQS limit: at most `RATE_MAX` new lookups in any
/// `RATE_WINDOW`. A lookup over the limit is skipped, not queued, and stays provisional.
const RATE_MAX: usize = 4;
const RATE_WINDOW: Duration = Duration::from_millis(1000);
/// Upper bound on a list made of series members alone.
const SERIES_ONLY_MAX: usize = 6;

/// The network side that the engine gives the lookup: the privacy gate, and a JSON fetch that
/// enforces that gate when it sends and on every redirect.
pub trait SeriesNet: Send + Sync {
    fn blocked(&self) -> bool;
    fn fetch_json(
        &self,
        url: String,
        timeout_ms: u64,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'static, Option<HttpJsonResponse>>;
}

/// Another film of the seed's series.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesMember {
    pub imdb_id: String,
    pub title: String,
    pub year: Option<i64>,
    /// Credited cast that the member shares with the seed.
    pub shared_cast: i64,
    /// `shared_cast` relative to the best-linked member (0..1).
    pub weight: f64,
    /// Place in the series order: most shared cast first, then the closest release year.
    pub order: usize,
}

impl SeriesMember {
    /// The record that stands for the member until Cinemeta answers.
    pub fn stub(&self, media_type: &str) -> SimilarMeta {
        SimilarMeta {
            imdb_id: self.imdb_id.clone(),
            media_type: media_type.to_owned(),
            name: self.title.clone(),
            year: self
                .year
                .and_then(|year| u32::try_from(year).ok())
                .filter(|year| (1900..=2099).contains(year)),
            ..SimilarMeta::default()
        }
    }

    /// The discovery signal of the member (`series:<weight>:<order>`).
    pub fn signal(&self) -> String {
        format!("series:{}:{}", self.weight, self.order)
    }
}

/// What a lookup knows. `is_final` is true only for a real Wikidata answer, where no members
/// means "no film series". A skipped, blocked, cooling-down or failed lookup is not final, so
/// the caller must treat its own result as provisional.
#[derive(Debug, Clone, Default)]
pub struct SeriesAnswer {
    pub members: Arc<Vec<SeriesMember>>,
    pub is_final: bool,
}

impl SeriesAnswer {
    /// The answer for a seed that never needs the film series.
    pub fn none() -> Self {
        Self {
            members: Arc::default(),
            is_final: true,
        }
    }
}

/// The query for the other members of the series of `imdb_id`. The server orders and limits
/// the rows, so the cut is the same every time: most shared cast first, then the newest.
/// Labels in "mul" cover titles that are the same in every language.
fn series_members_query(imdb_id: &str) -> String {
    format!(
        "SELECT ?imdb (MIN(?lbl) AS ?label) (MIN(YEAR(?date)) AS ?year) \
         (MIN(YEAR(?seedDate)) AS ?seedYear) (COUNT(DISTINCT ?shared) AS ?sharedCast) WHERE {{\n  \
         ?seed wdt:P345 \"{imdb_id}\" ; wdt:P179 ?series .\n  \
         ?m wdt:P179 ?series ; wdt:P345 ?imdb .\n  \
         FILTER(?m != ?seed)\n  \
         OPTIONAL {{ ?seed wdt:P577 ?seedDate }}\n  \
         OPTIONAL {{ ?m rdfs:label ?lbl FILTER(LANG(?lbl) IN (\"en\", \"mul\")) }}\n  \
         OPTIONAL {{ ?m wdt:P577 ?date }}\n  \
         OPTIONAL {{ ?m wdt:P161 ?shared . ?seed wdt:P161 ?shared }}\n\
         }} GROUP BY ?imdb ORDER BY DESC(?sharedCast) DESC(?year) ?imdb LIMIT {MEMBER_LIMIT}"
    )
}

/// The request URL of a lookup.
pub fn series_lookup_url(imdb_id: &str) -> String {
    format!(
        "{WIKIDATA_SPARQL}?query={}&timeout={QUERY_TIMEOUT}",
        encode_uri_component(&series_members_query(imdb_id))
    )
}

/// The request headers of a lookup.
pub fn series_lookup_headers() -> Vec<(String, String)> {
    vec![
        ("user-agent".to_owned(), WIKIDATA_USER_AGENT.to_owned()),
        (
            "accept".to_owned(),
            "application/sparql-results+json".to_owned(),
        ),
    ]
}

/// `Number(binding.value)`.
fn binding_number(row: &Value, name: &str) -> f64 {
    match row.get(name).and_then(|binding| binding.get("value")) {
        Some(Value::String(s)) => js_number(s),
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        _ => f64::NAN,
    }
}

/// `Number(binding.value) || null` as a whole number.
fn binding_int(row: &Value, name: &str) -> Option<i64> {
    let n = binding_number(row, name);
    (n.is_finite() && n != 0.0).then_some(n as i64)
}

fn binding_text<'a>(row: &'a Value, name: &str) -> &'a str {
    js_trim(
        row.get(name)
            .and_then(|binding| binding.get("value"))
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )
}

/// `parseSeriesMembers`: the members of a SPARQL answer in series order. Members that share
/// more credited cast with the seed come first, then members closer in release year, so the
/// same-era films of a long series lead.
pub fn parse_series_members(data: &Value, seed_year: Option<i64>) -> Vec<SeriesMember> {
    let rows = data
        .get("results")
        .and_then(|results| results.get("bindings"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut seen = HashSet::new();
    let mut members = Vec::new();
    let mut year0 = seed_year.filter(|year| *year != 0);
    for row in rows {
        let imdb_id = binding_text(row, "imdb");
        if !is_imdb_id(imdb_id) || !seen.insert(imdb_id) {
            continue;
        }
        year0 = year0.or_else(|| binding_int(row, "seedYear"));
        members.push(SeriesMember {
            imdb_id: imdb_id.to_owned(),
            title: binding_text(row, "label").to_owned(),
            year: binding_int(row, "year"),
            shared_cast: binding_int(row, "sharedCast").unwrap_or(0),
            weight: 0.0,
            order: 0,
        });
    }
    let max_shared = members.iter().map(|m| m.shared_cast).fold(1, i64::max);
    let year_gap = |m: &SeriesMember| match (year0, m.year) {
        (Some(a), Some(b)) => a.abs_diff(b),
        _ => 999,
    };
    members.sort_by(|a, b| {
        b.shared_cast
            .cmp(&a.shared_cast)
            .then_with(|| year_gap(a).cmp(&year_gap(b)))
            .then_with(|| a.imdb_id.cmp(&b.imdb_id))
    });
    for (order, member) in members.iter_mut().enumerate() {
        member.weight = round2(member.shared_cast as f64 / max_shared as f64);
        member.order = order;
    }
    members
}

/// `seriesOnlyResult`: the cards of a list made of series members alone, in series order.
/// Empty when no member has a title.
pub fn series_only_items(members: &[SeriesMember]) -> Vec<CatalogItem> {
    members
        .iter()
        .take(SERIES_ONLY_MAX)
        .filter_map(|m| normalize_similar_item(&m.stub("movie"), ""))
        .filter(|item| item.title != item.imdb_id)
        .collect()
}

/// Days from 1970-01-01 to a date of the proleptic Gregorian calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Milliseconds since the epoch of an HTTP date in the preferred format
/// (`Sun, 06 Nov 1994 08:49:37 GMT`).
fn http_date_ms(raw: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mut parts = raw.split_ascii_whitespace();
    parts.next().filter(|weekday| weekday.ends_with(','))?;
    let day = parts.next()?.parse::<i64>().ok()?;
    let month_name = parts.next()?;
    let month = MONTHS.iter().position(|name| *name == month_name)? as i64 + 1;
    let year = parts.next()?.parse::<i64>().ok()?;
    let mut clock = parts.next()?.split(':').map(|x| x.parse::<i64>().ok());
    let (hours, minutes, seconds) = (clock.next()??, clock.next()??, clock.next()??);
    if parts.next()? != "GMT" || parts.next().is_some() || clock.next().is_some() {
        return None;
    }
    let in_range = (1..=31).contains(&day)
        && (0..=9999).contains(&year)
        && (0..24).contains(&hours)
        && (0..60).contains(&minutes)
        && (0..=60).contains(&seconds);
    in_range.then(|| {
        let days = days_from_civil(year, month, day);
        (days * 86_400 + hours * 3600 + minutes * 60 + seconds) * 1000
    })
}

/// How long a `Retry-After` value asks to wait. A valid value (delta seconds or an HTTP date)
/// counts in full, with a floor of 1 second. A missing or invalid value gives the default wait.
fn retry_after(value: Option<&str>, now: SystemTime) -> Duration {
    let raw = js_trim(value.unwrap_or_default());
    if raw.is_empty() {
        return COOLDOWN_DEFAULT;
    }
    if raw.bytes().all(|b| b.is_ascii_digit()) {
        let secs = raw.parse::<u64>().unwrap_or(u64::MAX);
        return Duration::from_secs(secs).max(COOLDOWN_MIN);
    }
    let Some(at_ms) = http_date_ms(raw) else {
        return COOLDOWN_DEFAULT;
    };
    let now_ms = now.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    });
    let wait_ms = u64::try_from(at_ms.saturating_sub(now_ms)).unwrap_or(0);
    Duration::from_millis(wait_ms).max(COOLDOWN_MIN)
}

/// A map with at most [`CACHE_MAX`] keys that drops its oldest key first. Setting a key again
/// makes it the newest.
struct Bounded<V> {
    entries: VecDeque<(String, V)>,
}

impl<V> Bounded<V> {
    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
        }
    }

    fn get(&self, key: &str) -> Option<&V> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    fn remove(&mut self, key: &str) {
        self.entries.retain(|(k, _)| k != key);
    }

    fn set(&mut self, key: &str, value: V) {
        self.remove(key);
        if self.entries.len() >= CACHE_MAX {
            self.entries.pop_front();
        }
        self.entries.push_back((key.to_owned(), value));
    }
}

type Pending = Shared<BoxFuture<'static, SeriesAnswer>>;

struct State {
    /// Members of a title and the time until which they count.
    cache: Bounded<(Arc<Vec<SeriesMember>>, Instant)>,
    failed_until: Bounded<Instant>,
    inflight: HashMap<String, Pending>,
    dispatch_times: VecDeque<Instant>,
    cooldown_until: Option<Instant>,
}

impl State {
    /// Cached members that still count.
    fn peek(&mut self, imdb_id: &str, now: Instant) -> Option<Arc<Vec<SeriesMember>>> {
        let (members, until) = self.cache.get(imdb_id)?;
        if now >= *until {
            self.cache.remove(imdb_id);
            return None;
        }
        Some(Arc::clone(members))
    }

    /// Sliding window over the last [`RATE_MAX`] dispatch times.
    fn admit(&mut self, now: Instant) -> bool {
        if self.dispatch_times.len() >= RATE_MAX {
            if self
                .dispatch_times
                .front()
                .is_some_and(|first| now.duration_since(*first) < RATE_WINDOW)
            {
                return false;
            }
            self.dispatch_times.pop_front();
        }
        self.dispatch_times.push_back(now);
        true
    }

    /// Whether a lookup of `imdb_id` must not go out now.
    fn held_back(&mut self, imdb_id: &str, now: Instant) -> bool {
        self.cooldown_until.is_some_and(|until| now < until)
            || self
                .failed_until
                .get(imdb_id)
                .is_some_and(|until| now < *until)
            || !self.admit(now)
    }
}

/// One lookup per engine: a bounded cache, one request per title at a time, the rate limit, and
/// a shared cooldown after HTTP 429 or 503 that honors `Retry-After`.
pub struct SeriesLookup {
    net: Arc<dyn SeriesNet>,
    state: Mutex<State>,
}

impl SeriesLookup {
    pub fn new(net: Arc<dyn SeriesNet>) -> Arc<Self> {
        Arc::new(Self {
            net,
            state: Mutex::new(State {
                cache: Bounded::new(),
                failed_until: Bounded::new(),
                inflight: HashMap::new(),
                dispatch_times: VecDeque::new(),
                cooldown_until: None,
            }),
        })
    }

    /// The other members of the film series of `imdb_id`.
    pub async fn lookup(self: &Arc<Self>, imdb_id: &str) -> SeriesAnswer {
        if !is_imdb_id(imdb_id) || self.net.blocked() {
            return SeriesAnswer::default();
        }
        let pending = {
            let mut state = lock(&self.state);
            let now = Instant::now();
            if let Some(members) = state.peek(imdb_id, now) {
                return SeriesAnswer {
                    members,
                    is_final: true,
                };
            }
            if let Some(pending) = state.inflight.get(imdb_id).cloned() {
                pending
            } else if state.held_back(imdb_id, now) {
                return SeriesAnswer::default();
            } else {
                let pending = Arc::clone(self).load(imdb_id.to_owned()).boxed().shared();
                state.inflight.insert(imdb_id.to_owned(), pending.clone());
                pending
            }
        };
        pending.await
    }

    async fn load(self: Arc<Self>, imdb_id: String) -> SeriesAnswer {
        let res = self
            .net
            .fetch_json(
                series_lookup_url(&imdb_id),
                REQUEST_TIMEOUT_MS,
                series_lookup_headers(),
            )
            .await;
        let blocked = self.net.blocked();
        let mut state = lock(&self.state);
        state.inflight.remove(&imdb_id);
        // Privacy turned on while the request ran: drop the answer and keep nothing.
        if blocked {
            return SeriesAnswer::default();
        }
        let now = Instant::now();
        if let Some(res) = res.as_ref().filter(|r| r.status == 429 || r.status == 503) {
            // Several outstanding answers may arrive: the longest wait wins.
            let wait = retry_after(res.header("retry-after"), SystemTime::now());
            let until = now.checked_add(wait).unwrap_or(now + COOLDOWN_FAR);
            state.cooldown_until = Some(state.cooldown_until.map_or(until, |cur| cur.max(until)));
            return SeriesAnswer::default();
        }
        let data = res
            .as_ref()
            .filter(|r| r.status == 200)
            .and_then(|r| r.data.as_ref())
            .filter(|data| {
                data.get("results")
                    .and_then(|results| results.get("bindings"))
                    .is_some_and(Value::is_array)
            });
        let Some(data) = data else {
            state.failed_until.set(&imdb_id, now + FAILURE_RETRY);
            return SeriesAnswer::default();
        };
        let members = Arc::new(parse_series_members(data, None));
        state
            .cache
            .set(&imdb_id, (Arc::clone(&members), now + HIT_TTL));
        state.failed_until.remove(&imdb_id);
        SeriesAnswer {
            members,
            is_final: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn retry_after_reads_delta_seconds_and_http_dates() {
        assert_eq!(retry_after(None, at(0)), COOLDOWN_DEFAULT);
        assert_eq!(retry_after(Some("  "), at(0)), COOLDOWN_DEFAULT);
        assert_eq!(retry_after(Some("120"), at(0)), Duration::from_secs(120));
        assert_eq!(retry_after(Some("0"), at(0)), COOLDOWN_MIN);
        assert_eq!(retry_after(Some("soon"), at(0)), COOLDOWN_DEFAULT);
        // 784111777 is Sun, 06 Nov 1994 08:49:37 GMT.
        let date = Some("Sun, 06 Nov 1994 08:49:37 GMT");
        assert_eq!(
            retry_after(date, at(784_111_777 - 90)),
            Duration::from_secs(90)
        );
        assert_eq!(retry_after(date, at(784_111_777 + 5)), COOLDOWN_MIN);
    }

    #[test]
    fn bounded_map_drops_the_oldest_key() {
        let mut map = Bounded::new();
        for i in 0..CACHE_MAX {
            map.set(&format!("k{i}"), i);
        }
        map.set("k0", 1000);
        map.set("new", 1);
        assert_eq!(map.get("k0"), Some(&1000));
        assert_eq!(map.get("k1"), None);
        assert_eq!(map.entries.len(), CACHE_MAX);
    }
}
