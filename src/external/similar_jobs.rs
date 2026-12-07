//! Candidate discovery helpers of the similar engine (`src/external/similar-jobs.js`): the
//! wave-1 Cinemeta search and genre jobs, the 2-hop queries, and the enrichment priority.

use std::collections::HashSet;

use crate::protocol::encode_uri_component;

use super::similar_score::{STOP_WORDS, SeedProfile, SimilarMeta, before_subtitle, parse_signals};

/// One candidate in the pool of a similar request.
#[derive(Debug, Clone)]
pub struct PoolEntry {
    pub id: String,
    pub meta: SimilarMeta,
    /// The discovery signals that found the title, in the order of discovery.
    pub signals: Vec<String>,
    pub best_rank: usize,
    /// The record has genres, so it can score.
    pub enriched: bool,
}

/// `signalPriority`: how early a candidate without genres gets its full record.
pub fn signal_priority(signals: &[String]) -> u32 {
    signals
        .iter()
        .map(|s| {
            if s.starts_with("tmdb:rec:") {
                6
            } else if s.starts_with("director:") || s.starts_with("writer:") {
                4
            } else if s.starts_with("franchise:") || s.starts_with("tmdb:sim:") {
                3
            } else if s.starts_with("cast:") {
                2
            } else {
                0
            }
        })
        .sum()
}

/// One wave-1 Cinemeta search. `kind` names the signal that its results get.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchJob {
    pub kind: &'static str,
    pub query: String,
}

/// One wave-1 genre catalog (`list` is `top` or `imdbRating`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenreJob {
    pub genre: String,
    pub list: &'static str,
}

/// `buildWave1Jobs`: the searches (franchise, first director, up to 2 writers, first actor) and
/// the genre catalogs (top 2 genres, the first one also by rating) of a seed.
pub fn wave1_jobs(profile: &SeedProfile) -> (Vec<SearchJob>, Vec<GenreJob>) {
    let job = |kind, query: &String| SearchJob {
        kind,
        query: query.clone(),
    };
    let mut search: Vec<SearchJob> = profile
        .franchise
        .queries
        .iter()
        .map(|q| job("franchise", q))
        .collect();
    let mut seen_creator = HashSet::new();
    if let Some(director) = profile.directors.first() {
        seen_creator.insert(director.to_lowercase());
        search.push(job("director", director));
    }
    let mut writer_jobs = 0;
    for writer in profile.writers.iter().take(4) {
        if writer_jobs >= 2 {
            break;
        }
        if seen_creator.insert(writer.to_lowercase()) {
            writer_jobs += 1;
            search.push(job("writer", writer));
        }
    }
    if let Some(actor) = profile.cast.first() {
        search.push(job("cast", actor));
    }

    let mut genre = Vec::new();
    for (i, g) in profile.genres.iter().take(2).enumerate() {
        genre.push(GenreJob {
            genre: g.clone(),
            list: "top",
        });
        if i == 0 {
            genre.push(GenreJob {
                genre: g.clone(),
                list: "imdbRating",
            });
        }
    }
    (search, genre)
}

/// The Cinemeta search catalog of `query`.
pub fn search_url(base: &str, media_type: &str, query: &str) -> String {
    format!(
        "{base}/catalog/{media_type}/top/search={}.json",
        encode_uri_component(query)
    )
}

/// The Cinemeta genre catalog of a [`GenreJob`].
pub fn genre_url(base: &str, media_type: &str, job: &GenreJob) -> String {
    format!(
        "{base}/catalog/{media_type}/{}/genre={}.json",
        job.list,
        encode_uri_component(&job.genre)
    )
}

/// Counts `key` in a list that keeps the order of first use.
fn count(counts: &mut Vec<(String, u32)>, key: &str) {
    match counts.iter_mut().find(|(k, _)| k == key) {
        Some((_, n)) => *n += 1,
        None => counts.push((key.to_owned(), 1)),
    }
}

/// The most counted key, the earliest one on a tie, when at least 2 entries name it.
fn top(counts: Vec<(String, u32)>) -> Option<String> {
    let mut best: Option<(String, u32)> = None;
    for (key, n) in counts {
        if best.as_ref().is_none_or(|(_, top)| n > *top) {
            best = Some((key, n));
        }
    }
    best.filter(|(_, n)| *n >= 2).map(|(key, _)| key)
}

/// `collectHop2Queries`: a writer and a two-word title stem that 2 or more verified direct hits
/// share, each with the signal kind of its search. They find shared-universe titles that no
/// search for the seed's own names returns.
pub fn collect_hop2_queries(
    verified_direct: &[&PoolEntry],
    profile: &SeedProfile,
    prolific_cast: &HashSet<String>,
) -> Vec<(String, &'static str)> {
    let seen_queries: HashSet<String> = profile
        .franchise
        .queries
        .iter()
        .chain(&profile.directors)
        .chain(&profile.writers)
        .chain(&profile.cast)
        .map(|x| x.to_lowercase())
        .collect();
    let root = profile.franchise.root_norm.as_str();

    let mut writer_counts = Vec::new();
    let mut stem_counts = Vec::new();
    for entry in verified_direct {
        let sig = parse_signals(&entry.signals);
        let has_franchise = entry.signals.iter().any(|s| s.starts_with("franchise:"));
        let prolific_cast_only = !sig.writer_search_hit
            && !sig.director_search_hit
            && !has_franchise
            && !sig.cast_search_names.is_empty()
            && sig
                .cast_search_names
                .iter()
                .all(|c| prolific_cast.contains(c));
        if prolific_cast_only {
            continue;
        }

        if entry.meta.has_writer_field {
            for writer in &entry.meta.writers {
                if !seen_queries.contains(&writer.to_lowercase()) {
                    count(&mut writer_counts, writer);
                }
            }
        }

        let mut title_words = before_subtitle(&entry.meta.name)
            .split(char::is_whitespace)
            .filter(|w| !w.is_empty());
        if let (Some(first), Some(second)) = (title_words.next(), title_words.next()) {
            let stem = format!("{first} {second}");
            let key = stem.to_lowercase();
            let non_stop = |w: &str| !STOP_WORDS.contains(w.to_lowercase().as_str());
            if non_stop(first)
                && non_stop(second)
                && !seen_queries.contains(&key)
                && (root.is_empty() || !key.contains(root))
            {
                count(&mut stem_counts, &stem);
            }
        }
    }

    let mut queries = Vec::new();
    if let Some(writer) = top(writer_counts) {
        queries.push((writer, "hop2-writer"));
    }
    if let Some(stem) = top(stem_counts) {
        // One query cannot run twice: the stem kind replaces the writer kind.
        match queries.iter_mut().find(|(q, _)| *q == stem) {
            Some(same) => same.1 = "hop2-stem",
            None => queries.push((stem, "hop2-stem")),
        }
    }
    queries
}
