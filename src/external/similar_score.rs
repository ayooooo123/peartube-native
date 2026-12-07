//! Pure multi-signal similarity scoring for movies and series (`src/external/similar-score.js`).
//!
//! No I/O. A candidate earns points for film-series and title lineage, shared directors and
//! writers, shared cast (less when the actor is prolific), 2-hop shared-universe hits, genre
//! overlap, country and release-year distance, synopsis overlap, rating, popularity and TMDB
//! ranks. Tone and medium guards drop or lower titles of another kind.

use std::collections::HashSet;
use std::sync::LazyLock;

use serde::Serialize;
use serde_json::Value;

use crate::art::is_imdb_id;
use crate::protocol::{js_number, js_trim, js_trim_start, truncate_utf16};

use super::catalog::{CatalogItem, extract_year};

/// Words that carry no meaning in a title or a synopsis.
pub(super) static STOP_WORDS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    "the a an of and in on at to for with from by is are was were be as it its his her their \
     this that who into out up about over after before when while where must finds find life \
     lives young old back through against between under own only most more very just but not \
     also has have had can will would could they them him she you your our other some than then \
     now well way even many much make take get set help become becomes named called leads \
     double new series animated show movie film part chapter volume season episode adventures \
     story tales chronicles return returns rise beyond unlimited legacy reloaded revolutions \
     resurrections begins forever world city man men woman girl boy one two three all"
        .split(' ')
        .collect()
});

/// Single common English words that appear in many unrelated titles.
static GENERIC_SINGLE_TITLES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    "dark lost you from her him run home life love time fire gold king queen boys girls friends \
     crown wire shield flash arrow suits house office power evil see silo bones weeds scrubs \
     cheers wings ghosts shameless revenge castle fringe grimm elementary supernatural heroes \
     charmed titans legion prey drive heat rush crash signs split glass nope moon salt edge \
     fury glory grace truth trust faith angel devil beast alien blood black white green red \
     blue night day light shadow ghost dead alive gone away alone broken secret hidden silent \
     wild free true real big small little good bad last first next final"
        .split(' ')
        .collect()
});

/// A candidate of one of these genres is dropped unless the seed has the same genre.
pub(super) const EXCLUDED_UNMATCHED_GENRES: [&str; 5] = [
    "documentary",
    "reality-tv",
    "talk-show",
    "game-show",
    "news",
];

const RESONANCE_GENRES: [&str; 3] = ["sci-fi", "fantasy", "mystery"];

/// Default cap on film-series members in one ranked list.
pub const MAX_SERIES: usize = 6;
/// Default number of franchise rows that may lead a ranked list.
pub const MAX_FRANCHISE_HEAD: usize = 4;
/// `Number.MAX_SAFE_INTEGER`: the series order of a candidate that is not a series member.
const NO_SERIES_ORDER: f64 = 9_007_199_254_740_991.0;

/// JS truthiness of a JSON value.
pub(super) fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0 && !f.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// `String(number)` for the values this engine prints (ratings, weights, ranks, years).
pub(super) fn js_number_text(n: f64) -> String {
    if n.is_nan() {
        "NaN".to_owned()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else if n.fract() == 0.0 && n.abs() < 1e21 {
        format!("{n:.0}")
    } else {
        n.to_string()
    }
}

/// `String(value)`.
pub(super) fn js_string(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() => js_number_text(f),
            _ => n.to_string(),
        },
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|x| {
                if x.is_null() {
                    String::new()
                } else {
                    js_string(x)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
    }
}

/// `Number(value || 0)`.
pub(super) fn number_or_zero(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(s)) if !s.is_empty() => js_number(s),
        Some(Value::Bool(true)) => 1.0,
        Some(Value::Array(_) | Value::Object(_)) => f64::NAN,
        _ => 0.0,
    }
}

/// The first truthy field of `m` among `keys` (`m.a || m.b`).
fn pick<'a>(m: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().filter_map(|k| m.get(k)).find(|v| truthy(v))
}

/// `String(m.a || m.b || '')`.
pub(super) fn pick_text(m: &Value, keys: &[&str]) -> String {
    pick(m, keys).map(js_string).unwrap_or_default()
}

/// A field that counts only as a non-empty string.
fn plain_text(m: &Value, key: &str) -> String {
    m.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// `normList`: the trimmed, non-empty entries of an array. Any other value has no entries.
fn norm_list(v: Option<&Value>) -> Vec<String> {
    let Some(Value::Array(items)) = v else {
        return Vec::new();
    };
    items
        .iter()
        .filter(|x| truthy(x))
        .map(|x| js_trim(&js_string(x)).to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

/// `normCountries`: the lower-case country names of a `,` or `/` separated list.
fn norm_countries(raw: &str) -> Vec<String> {
    raw.split([',', '/'])
        .map(|s| js_trim(s).to_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

/// The IMDb id inside a record id: without an `imdb:` prefix and without a `:<episode>` tail.
pub(super) fn clean_imdb_id(raw: &str) -> &str {
    let rest = match raw.get(..5) {
        Some(prefix) if prefix.eq_ignore_ascii_case("imdb:") => raw.get(5..).unwrap_or_default(),
        _ => raw,
    };
    js_trim(rest.split(':').next().unwrap_or_default())
}

fn lower_all(list: &[String]) -> Vec<String> {
    list.iter().map(|x| x.to_lowercase()).collect()
}

/// The words of `text` in lower case: every run of ASCII letters and digits.
fn words(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit()))
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `normTitle`: lower case, with everything but ASCII letters and digits as one space.
fn norm_title(title: &str) -> String {
    words(js_trim(title)).join(" ")
}

/// `tokenize`: the words of a synopsis that have 3 or more characters and are not stop words.
fn tokenize(text: &str) -> Vec<String> {
    let mut out = words(text);
    out.retain(|w| w.len() >= 3 && !STOP_WORDS.contains(w.as_str()));
    out
}

/// Drops a leading `the`, `a` or `an` that is followed by white space.
fn strip_article(text: &str, ignore_case: bool) -> &str {
    for article in ["the", "an", "a"] {
        let Some(head) = text.get(..article.len()) else {
            continue;
        };
        let same = if ignore_case {
            head.eq_ignore_ascii_case(article)
        } else {
            head == article
        };
        if !same {
            continue;
        }
        let rest = text.get(article.len()..).unwrap_or_default();
        let after = js_trim_start(rest);
        if after.len() < rest.len() {
            return after;
        }
    }
    text
}

/// Whether `needle` is in `haystack` as whole words. Both are [`norm_title`] output.
fn has_words(haystack: &str, needle: &str) -> bool {
    format!(" {haystack} ").contains(&format!(" {needle} "))
}

/// `parseFloat`: the number at the start of `text`, or NaN.
fn parse_float(text: &str) -> f64 {
    let s = js_trim_start(text);
    let bytes = s.as_bytes();
    let digits_from = |mut i: usize| {
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        i
    };
    let start = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    if s.get(start..)
        .is_some_and(|rest| rest.starts_with("Infinity"))
    {
        return if bytes.first() == Some(&b'-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
    }
    let mut end = digits_from(start);
    let int_digits = end - start;
    let mut frac_digits = 0;
    if bytes.get(end) == Some(&b'.') {
        let frac_end = digits_from(end + 1);
        frac_digits = frac_end - (end + 1);
        if int_digits > 0 || frac_digits > 0 {
            end = frac_end;
        }
    }
    if int_digits == 0 && frac_digits == 0 {
        return f64::NAN;
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
        let exp_end = digits_from(end + 1 + sign);
        if exp_end > end + 1 + sign {
            end = exp_end;
        }
    }
    s.get(..end)
        .and_then(|num| num.parse::<f64>().ok())
        .unwrap_or(f64::NAN)
}

/// `Math.round(x * 100) / 100`.
pub(super) fn round2(x: f64) -> f64 {
    (x * 100.0 + 0.5).floor() / 100.0
}

/// The fields of a title record (Cinemeta `meta`, or a stub built from another source) that the
/// engine reads, each already read the way the reference reads it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SimilarMeta {
    /// `imdb_id`, `imdbId` or `id`, as a bare IMDb id.
    pub imdb_id: String,
    /// `type` when it is text.
    pub media_type: String,
    pub name: String,
    pub title: String,
    /// The first year in `releaseInfo` or `year`.
    pub year: Option<u32>,
    /// `imdbRating` or `rating` as text.
    pub rating: String,
    pub runtime: String,
    /// `genres` or `genre`.
    pub genres: Vec<String>,
    pub description: String,
    pub poster: String,
    pub background: String,
    pub backdrop: String,
    pub cast: Vec<String>,
    /// `writer` or `writers`.
    pub writers: Vec<String>,
    /// Whether the record has a `writer` field. The 2-hop pass reads only that field.
    pub has_writer_field: bool,
    /// `director` or `directors`.
    pub directors: Vec<String>,
    /// `country`, split and in lower case.
    pub countries: Vec<String>,
    /// `popularities.trakt + popularities.moviedb`.
    pub popularity: f64,
    pub moviedb_id: String,
}

impl SimilarMeta {
    /// Reads one record of a Cinemeta answer. A value that is not an object gives an empty
    /// record, which no step accepts because it has no IMDb id.
    pub fn from_value(m: &Value) -> Self {
        let popularities = m.get("popularities");
        let popularity = |key: &str| number_or_zero(popularities.and_then(|p| p.get(key)));
        Self {
            imdb_id: clean_imdb_id(&pick_text(m, &["imdb_id", "imdbId", "id"])).to_owned(),
            media_type: plain_text(m, "type"),
            name: pick_text(m, &["name"]),
            title: pick_text(m, &["title"]),
            year: extract_year(&pick_text(m, &["releaseInfo", "year"])),
            rating: pick_text(m, &["imdbRating", "rating"]),
            runtime: pick_text(m, &["runtime"]),
            genres: norm_list(pick(m, &["genres", "genre"])),
            description: pick_text(m, &["description"]),
            poster: plain_text(m, "poster"),
            background: plain_text(m, "background"),
            backdrop: plain_text(m, "backdrop"),
            cast: norm_list(m.get("cast")),
            writers: norm_list(pick(m, &["writer", "writers"])),
            has_writer_field: m.get("writer").is_some_and(truthy),
            directors: norm_list(pick(m, &["director", "directors"])),
            countries: norm_countries(&pick_text(m, &["country"])),
            popularity: popularity("trakt") + popularity("moviedb"),
            moviedb_id: js_trim(&pick_text(m, &["moviedb_id"])).to_owned(),
        }
    }

    /// `name || title`, which is empty when the record has neither.
    pub fn name_or_title(&self) -> &str {
        if self.name.is_empty() {
            &self.title
        } else {
            &self.name
        }
    }

    /// `String(name || title || imdbId).trim()`.
    fn display_title(&self) -> String {
        let text = self.name_or_title();
        js_trim(if text.is_empty() { &self.imdb_id } else { text }).to_owned()
    }
}

/// `normalizeSimilarItem`: the catalog card of a record, or `None` without a valid IMDb id.
pub fn normalize_similar_item(m: &SimilarMeta, fallback_type: &str) -> Option<CatalogItem> {
    let imdb_id = m.imdb_id.as_str();
    if !is_imdb_id(imdb_id) {
        return None;
    }
    let or_route = |url: &str, route: &str| {
        if url.is_empty() {
            format!("/v1/{route}/{imdb_id}")
        } else {
            url.to_owned()
        }
    };
    let media_type = if m.media_type == "series" || fallback_type == "series" {
        "series"
    } else {
        "movie"
    };
    Some(CatalogItem {
        imdb_id: imdb_id.to_owned(),
        id: format!("imdb:{imdb_id}"),
        media_type: media_type.to_owned(),
        title: m.display_title(),
        year: m.year,
        rating: m.rating.clone(),
        runtime: m.runtime.clone(),
        genres: m.genres.iter().take(6).cloned().collect(),
        description: truncate_utf16(&m.description, 1200),
        poster: or_route(&m.poster, "poster"),
        backdrop: or_route(
            if m.background.is_empty() {
                &m.backdrop
            } else {
                &m.background
            },
            "backdrop",
        ),
        in_library: false,
        saved_locally: false,
        library_copies: 0,
    })
}

/// How a title names its franchise (`extractFranchiseInfo`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FranchiseInfo {
    pub full_norm: String,
    pub full_no_article: String,
    /// The title has a `:` or a dash, so the text before it may name the franchise.
    pub has_subtitle: bool,
    pub root_norm: String,
    /// Search queries that find other titles of the franchise.
    pub queries: Vec<String>,
}

const SUBTITLE_MARKS: [char; 4] = [':', '-', '\u{2013}', '\u{2014}'];

/// The text before the first `:` or dash of a title, trimmed.
pub(super) fn before_subtitle(title: &str) -> &str {
    js_trim(title.split(SUBTITLE_MARKS).next().unwrap_or_default())
}

pub fn extract_franchise_info(title: &str) -> FranchiseInfo {
    let clean = js_trim(title);
    let full_norm = norm_title(clean);
    let full_no_article = js_trim(strip_article(&full_norm, false)).to_owned();
    let has_subtitle = clean.contains(SUBTITLE_MARKS);
    let root_raw = if has_subtitle {
        before_subtitle(clean)
    } else {
        clean
    };
    let root_norm = js_trim(strip_article(&norm_title(root_raw), false)).to_owned();
    let mut queries = Vec::new();
    if has_subtitle {
        if root_norm.len() >= 4 && !STOP_WORDS.contains(root_norm.as_str()) {
            queries.push(js_trim(strip_article(root_raw, true)).to_owned());
        }
    } else {
        let mut title_words = full_no_article.split(' ').filter(|w| !w.is_empty());
        let first = title_words.next();
        let single = title_words.next().is_none();
        match first {
            Some(word) if single && word.len() >= 4 && !GENERIC_SINGLE_TITLES.contains(word) => {
                queries.push(js_trim(strip_article(clean, true)).to_owned());
            }
            Some(word) if !single || word.len() >= 4 => queries.push(clean.to_owned()),
            _ => {}
        }
    }
    FranchiseInfo {
        full_norm,
        full_no_article,
        has_subtitle,
        root_norm,
        queries,
    }
}

/// What the engine compares every candidate against (`buildSeedProfile`).
#[derive(Debug, Clone, Default)]
pub struct SeedProfile {
    pub imdb_id: String,
    pub title: String,
    pub media_type: &'static str,
    pub genres: Vec<String>,
    pub genre_set: HashSet<String>,
    pub primary_genre: String,
    pub cast: Vec<String>,
    pub cast_set: HashSet<String>,
    pub writers: Vec<String>,
    pub writer_set: HashSet<String>,
    pub directors: Vec<String>,
    pub director_set: HashSet<String>,
    pub countries: HashSet<String>,
    pub year: Option<u32>,
    pub desc_tokens: HashSet<String>,
    pub franchise: FranchiseInfo,
}

pub fn build_seed_profile(seed: &SimilarMeta) -> SeedProfile {
    let lower_set = |list: &[String]| list.iter().map(|x| x.to_lowercase()).collect();
    SeedProfile {
        imdb_id: seed.imdb_id.clone(),
        title: seed.display_title(),
        media_type: if seed.media_type == "series" {
            "series"
        } else {
            "movie"
        },
        genre_set: lower_set(&seed.genres),
        primary_genre: seed
            .genres
            .first()
            .map(|g| g.to_lowercase())
            .unwrap_or_default(),
        genres: seed.genres.clone(),
        cast_set: lower_set(&seed.cast),
        cast: seed.cast.clone(),
        writer_set: lower_set(&seed.writers),
        writers: seed.writers.clone(),
        director_set: lower_set(&seed.directors),
        directors: seed.directors.clone(),
        countries: seed.countries.iter().cloned().collect(),
        year: seed.year,
        desc_tokens: tokenize(&seed.description).into_iter().collect(),
        franchise: extract_franchise_info(seed.name_or_title()),
    }
}

/// What the discovery signals of one candidate say (`parseSignals`).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Signals {
    pub writer_search_hit: bool,
    pub director_search_hit: bool,
    pub hop2_writer_hit: bool,
    pub hop2_stem_hit: bool,
    /// Best (lowest) rank in the TMDB recommendations.
    pub tmdb_rec_rank: Option<f64>,
    /// Best (lowest) rank in the TMDB similar list.
    pub tmdb_sim_rank: Option<f64>,
    /// Lower-case names of the cast searches that found the candidate.
    pub cast_search_names: Vec<String>,
    /// Highest film-series weight (`series:<weight 0..1>[:<order>]`).
    pub series_weight: Option<f64>,
    /// Lowest film-series order.
    pub series_order: Option<f64>,
}

fn keep_lower(slot: &mut Option<f64>, value: f64) {
    if slot.is_none_or(|cur| value < cur) {
        *slot = Some(value);
    }
}

pub fn parse_signals(signals: &[String]) -> Signals {
    let mut out = Signals::default();
    for s in signals {
        if s.starts_with("writer:") {
            out.writer_search_hit = true;
        } else if s.starts_with("director:") {
            out.director_search_hit = true;
        } else if let Some(name) = s.strip_prefix("cast:") {
            out.cast_search_names.push(name.to_lowercase());
        } else if s.starts_with("hop2-writer:") {
            out.hop2_writer_hit = true;
        } else if let Some(rest) = s.strip_prefix("series:") {
            let mut parts = rest.split(':').map(js_number);
            if let Some(weight) = parts.next().filter(|w| w.is_finite())
                && out.series_weight.is_none_or(|cur| weight > cur)
            {
                out.series_weight = Some(weight);
            }
            if let Some(order) = parts.next().filter(|o| o.is_finite() && o.fract() == 0.0) {
                keep_lower(&mut out.series_order, order);
            }
        } else if s.starts_with("hop2-stem:") {
            out.hop2_stem_hit = true;
        } else if let Some(rank) = s.strip_prefix("tmdb:rec:").map(js_number) {
            if rank.is_finite() {
                keep_lower(&mut out.tmdb_rec_rank, rank);
            }
        } else if let Some(rank) = s.strip_prefix("tmdb:sim:").map(js_number)
            && rank.is_finite()
        {
            keep_lower(&mut out.tmdb_sim_rank, rank);
        }
    }
    out
}

fn score_genre_alignment(seed: &SeedProfile, cand: &HashSet<String>, inter: usize) -> f64 {
    let union = seed.genre_set.len() + cand.len() - inter;
    let inter = inter as f64;
    let jaccard = if union > 0 { inter / union as f64 } else { 0.0 };
    let recall = if seed.genre_set.is_empty() {
        0.0
    } else {
        inter / seed.genre_set.len() as f64
    };
    let mut score = jaccard * 30.0 + recall * 14.0;

    let seed_has = |g: &str| seed.genre_set.contains(g);
    let cand_has = |g: &str| cand.contains(g);
    match (seed_has("animation"), cand_has("animation")) {
        (true, true) => score += 10.0,
        (true, false) => score -= 10.0,
        (false, true) => score -= 14.0,
        (false, false) => {}
    }
    match (seed_has("comedy"), cand_has("comedy")) {
        (false, true) => score -= 15.0,
        (true, false) => score -= 12.0,
        _ => {}
    }
    if !seed_has("horror") && cand_has("horror") {
        score -= 8.0;
    }
    for genre in RESONANCE_GENRES {
        if seed_has(genre) && cand_has(genre) {
            score += 3.0;
        }
    }
    score
}

/// How the candidate's title relates to the seed's franchise.
enum Lineage {
    /// The same title, or the seed's title followed by more words.
    Full,
    /// The seed's franchise root (the text before its subtitle) as whole words.
    Root,
    None,
}

fn lineage(seed: &SeedProfile, cand_title: &str) -> Lineage {
    let cand_norm = norm_title(cand_title);
    let cand_no_article = js_trim(strip_article(&cand_norm, false));
    let fr = &seed.franchise;
    if !fr.full_norm.is_empty()
        && (cand_norm == fr.full_norm || cand_no_article == fr.full_no_article)
    {
        return Lineage::Full;
    }
    if fr.full_no_article.len() >= 4
        && !GENERIC_SINGLE_TITLES.contains(fr.full_no_article.as_str())
        && (cand_norm.starts_with(&format!("{} ", fr.full_norm))
            || cand_no_article.starts_with(&format!("{} ", fr.full_no_article)))
    {
        return Lineage::Full;
    }
    if fr.has_subtitle && fr.root_norm.len() >= 4 && has_words(&cand_norm, &fr.root_norm) {
        return Lineage::Root;
    }
    Lineage::None
}

fn generic_root(seed: &SeedProfile) -> bool {
    GENERIC_SINGLE_TITLES.contains(seed.franchise.root_norm.as_str())
}

fn score_franchise_lineage(
    seed: &SeedProfile,
    cand_title: &str,
    has_creator_or_cast: bool,
    country_match: Option<bool>,
    primary_genre_match: bool,
) -> f64 {
    match lineage(seed, cand_title) {
        Lineage::Full => 24.0,
        Lineage::Root if has_creator_or_cast => 24.0,
        Lineage::Root
            if country_match != Some(false) && primary_genre_match && !generic_root(seed) =>
        {
            18.0
        }
        Lineage::Root | Lineage::None => 0.0,
    }
}

fn is_franchise_match(seed: &SeedProfile, cand: &SimilarMeta) -> bool {
    match lineage(seed, cand.name_or_title()) {
        Lineage::Full => true,
        Lineage::Root => !generic_root(seed),
        Lineage::None => false,
    }
}

fn score_quality_and_popularity(cand: &SimilarMeta, rating: f64, current_year: u32) -> f64 {
    let mut score = 0.0;
    if rating.is_finite() && rating > 0.0 {
        score += (rating - 6.5)
            * if rating >= 7.0 {
                4.5
            } else if rating >= 6.0 {
                4.0
            } else {
                9.0
            };
    } else {
        score -= 28.0;
    }
    if cand.year.is_some_and(|year| year > current_year) {
        score -= 12.0;
    }
    if cand.popularity > 0.0 {
        score += (cand.popularity + 1.0).log10().min(4.0) * 1.8;
    }
    score
}

/// What a score needs beyond the two records.
#[derive(Debug, Clone, Copy)]
pub struct ScoreContext<'a> {
    /// Discovery signals of the candidate.
    pub signals: &'a [String],
    /// Lower-case names of seed actors whose search found many titles.
    pub prolific_cast: &'a HashSet<String>,
    pub current_year: u32,
}

/// Whether every name is a prolific seed actor, whose shared credit says little.
fn all_prolific<'a>(mut names: impl Iterator<Item = &'a String>, ctx: &ScoreContext<'_>) -> bool {
    names.all(|name| ctx.prolific_cast.contains(name))
}

/// `scoreSimilarCandidate`: the score of one candidate, or `None` when a guard drops it.
pub fn score_similar_candidate(
    seed: &SeedProfile,
    cand: &SimilarMeta,
    ctx: &ScoreContext<'_>,
) -> Option<f64> {
    if !is_imdb_id(&cand.imdb_id) || cand.imdb_id == seed.imdb_id {
        return None;
    }
    let sig = parse_signals(ctx.signals);
    let genres: HashSet<String> = cand.genres.iter().map(|g| g.to_lowercase()).collect();
    if genres.is_empty() && sig.tmdb_rec_rank.is_none() && sig.tmdb_sim_rank.is_none() {
        return None;
    }
    let other_kind = |genre: &str| !seed.genre_set.contains(genre) && genres.contains(genre);
    if other_kind("short") || EXCLUDED_UNMATCHED_GENRES.into_iter().any(other_kind) {
        return None;
    }
    let inter = genres
        .iter()
        .filter(|g| seed.genre_set.contains(*g))
        .count();

    let cast = lower_all(&cand.cast);
    let shared_cast: Vec<&String> = cast.iter().filter(|x| seed.cast_set.contains(*x)).collect();
    let shared = |list: &[String], set: &HashSet<String>| {
        list.iter()
            .filter(|x| set.contains(&x.to_lowercase()))
            .count()
    };
    let shared_writers = shared(&cand.writers, &seed.writer_set);
    let shared_directors = shared(&cand.directors, &seed.director_set);
    if inter == 0
        && shared_writers == 0
        && shared_directors == 0
        && sig.tmdb_rec_rank.is_none()
        && sig.series_weight.is_none()
    {
        return None;
    }

    let mut score = score_genre_alignment(seed, &genres, inter);

    let mut country_match = None;
    if !seed.countries.is_empty() && !cand.countries.is_empty() {
        let same = cand.countries.iter().any(|c| seed.countries.contains(c));
        country_match = Some(same);
        score += if same { 7.0 } else { -6.0 };
    }

    let has_creator_or_cast = shared_writers > 0
        || shared_directors > 0
        || !shared_cast.is_empty()
        || sig.writer_search_hit
        || sig.director_search_hit
        || !sig.cast_search_names.is_empty();
    let primary_genre_match =
        !seed.primary_genre.is_empty() && genres.contains(&seed.primary_genre);
    let rating = parse_float(&cand.rating);
    let year_gap = seed
        .year
        .zip(cand.year)
        .map(|(a, b)| f64::from(a.abs_diff(b)));
    // A curated film-series link counts like a title-lineage match, so a series whose titles
    // share no words still ranks as one.
    let series_bonus = sig.series_weight.map_or(0.0, |weight| {
        let era = year_gap.map_or(0.0, |gap| (1.0 - gap / 20.0).max(0.0));
        16.0 + 12.0 * weight.clamp(0.0, 1.0) + 4.0 * era
    });
    let raw_franchise = series_bonus.max(score_franchise_lineage(
        seed,
        cand.name_or_title(),
        has_creator_or_cast,
        country_match,
        primary_genre_match,
    ));
    let franchise_bonus = if raw_franchise > 0.0 && rating.is_finite() && rating < 6.0 {
        raw_franchise * 0.35
    } else {
        raw_franchise
    };
    score += franchise_bonus;

    if shared_directors > 0 {
        score += 22.0 + (shared_directors - 1).min(1) as f64 * 10.0;
    } else if sig.director_search_hit {
        score += 14.0;
    }
    if shared_writers > 0 {
        score += 24.0 + (shared_writers - 1).min(2) as f64 * 18.0;
    } else if sig.writer_search_hit {
        score += 14.0;
    }

    let has_corroboration = franchise_bonus > 0.0
        || shared_writers > 0
        || shared_directors > 0
        || sig.writer_search_hit
        || sig.director_search_hit
        || sig.hop2_writer_hit
        || sig.hop2_stem_hit;
    if !shared_cast.is_empty() {
        let raw_cast = 14.0 + (shared_cast.len() - 1).min(2) as f64 * 7.0;
        let weak = !has_corroboration && all_prolific(shared_cast.iter().copied(), ctx);
        score += if weak { raw_cast * 0.45 } else { raw_cast };
    } else if !sig.cast_search_names.is_empty() {
        let weak = !has_corroboration && all_prolific(sig.cast_search_names.iter(), ctx);
        score += if weak { 3.5 } else { 8.0 };
    }

    if primary_genre_match && country_match != Some(false) {
        let hop2 = f64::from(u8::from(sig.hop2_writer_hit) + u8::from(sig.hop2_stem_hit)) * 14.0;
        score += hop2.min(26.0);
    }

    if let Some(gap) = year_gap {
        if gap <= 8.0 {
            score += 6.0;
        } else if gap <= 16.0 {
            score += 3.0;
        } else if gap > 35.0 {
            score -= 3.0;
        }
    }

    if !seed.desc_tokens.is_empty() && !cand.description.is_empty() {
        let hits: HashSet<String> = tokenize(&cand.description)
            .into_iter()
            .filter(|tok| seed.desc_tokens.contains(tok))
            .collect();
        score += hits.len().min(6) as f64 * 3.5;
    }

    score += score_quality_and_popularity(cand, rating, ctx.current_year);

    if let Some(rank) = sig.tmdb_rec_rank {
        score += (38.0 - rank * 0.8).max(18.0);
    }
    if let Some(rank) = sig.tmdb_sim_rank {
        score += (22.0 - rank * 0.5).max(10.0);
    }
    Some(round2(score))
}

/// One candidate of a ranking: its record and the signals that found it.
#[derive(Debug, Clone, Copy)]
pub struct RankCandidate<'a> {
    pub meta: &'a SimilarMeta,
    pub signals: &'a [String],
}

/// Options of [`rank_similar_candidates`].
#[derive(Debug, Clone, Copy)]
pub struct RankContext<'a> {
    pub prolific_cast: &'a HashSet<String>,
    pub current_year: u32,
    /// At most this many film-series members stay in the list.
    pub max_series: usize,
    /// At most this many franchise rows lead the list.
    pub max_franchise_head: usize,
}

struct RankedRow {
    item: CatalogItem,
    score: f64,
    series_member: bool,
    series_order: f64,
    franchise: bool,
}

/// `rankSimilarCandidates`: the cards of the candidates that pass the guards, best first.
pub fn rank_similar_candidates(
    seed: &SimilarMeta,
    candidates: &[RankCandidate<'_>],
    ctx: &RankContext<'_>,
) -> Vec<CatalogItem> {
    let profile = build_seed_profile(seed);
    let mut ranked = Vec::new();
    for cand in candidates {
        let score_ctx = ScoreContext {
            signals: cand.signals,
            prolific_cast: ctx.prolific_cast,
            current_year: ctx.current_year,
        };
        let Some(score) = score_similar_candidate(&profile, cand.meta, &score_ctx) else {
            continue;
        };
        let Some(item) = normalize_similar_item(cand.meta, profile.media_type) else {
            continue;
        };
        let sig = parse_signals(cand.signals);
        let series_member = sig.series_weight.is_some();
        ranked.push(RankedRow {
            item,
            score,
            series_member,
            series_order: sig.series_order.unwrap_or(NO_SERIES_ORDER),
            franchise: series_member || is_franchise_match(&profile, cand.meta),
        });
    }
    // Equal scores keep the film-series order (shared cast, then release-year distance).
    ranked.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(a.series_order.total_cmp(&b.series_order))
            .then_with(|| a.item.imdb_id.cmp(&b.item.imdb_id))
    });

    // A long film series must not fill the shelf: keep at most `max_series` members, and let
    // only the first `max_franchise_head` franchise rows lead.
    let mut head = Vec::new();
    let mut overflow_franchise = Vec::new();
    let mut series_seen = 0_usize;
    let mut franchise_kept = 0_usize;
    let mut non_franchise_kept = 0_usize;
    for row in ranked {
        if row.series_member {
            series_seen += 1;
            if series_seen > ctx.max_series {
                continue;
            }
        }
        if !row.franchise {
            non_franchise_kept += 1;
            head.push(row.item);
            if non_franchise_kept == 10 {
                head.append(&mut overflow_franchise);
            }
        } else if franchise_kept < ctx.max_franchise_head {
            franchise_kept += 1;
            head.push(row.item);
        } else {
            overflow_franchise.push(row.item);
        }
    }
    head.append(&mut overflow_franchise);
    head
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_float_reads_the_leading_number_like_js() {
        assert_eq!(parse_float("7.5"), 7.5);
        assert_eq!(parse_float(" 8.25/10"), 8.25);
        assert_eq!(parse_float("-3.e2x"), -300.0);
        assert_eq!(parse_float(".5"), 0.5);
        assert_eq!(parse_float("1e"), 1.0);
        assert!(parse_float("").is_nan());
        assert!(parse_float("n/a").is_nan());
        assert!(parse_float(".").is_nan());
    }

    #[test]
    fn article_needs_white_space_after_it() {
        assert_eq!(strip_article("the matrix", false), "matrix");
        assert_eq!(strip_article("an  education", false), "education");
        assert_eq!(strip_article("a", false), "a");
        assert_eq!(strip_article("theory", false), "theory");
        assert_eq!(strip_article("The Matrix", false), "The Matrix");
        assert_eq!(strip_article("The Matrix", true), "Matrix");
    }
}
