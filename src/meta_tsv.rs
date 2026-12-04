//! Streaming async IMDb dataset TSV (`title.basics.tsv` + `title.ratings.tsv`) importer.
//!
//! Ported from `src/meta-tsv.js` using `tokio::io::BufReader` + `AsyncBufReadExt::read_line`.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::meta_wire::MetaCard;
use crate::protocol::clean_text;

/// Parsed IMDb rating entry from `title.ratings.tsv`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImdbRating {
    pub rating_x10: u16,
    pub votes: u64,
}

/// Options controlling streaming IMDb TSV import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImdbTsvOptions {
    pub min_votes: u64,
    pub limit: usize,
    pub updated_at: u64,
}

impl Default for ImdbTsvOptions {
    fn default() -> Self {
        Self {
            min_votes: 1000,
            limit: 50_000,
            updated_at: now_unix_ms(),
        }
    }
}

/// Summary returned by `stream_imdb_tsv_records`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImdbTsvSummary {
    pub imported: usize,
    pub skipped: usize,
}

/// Result of parsing a single `title.basics.tsv` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BasicsRow {
    Header,
    Skip,
    Card(Box<MetaCard>),
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u128::from(u64::MAX)) as u64)
}

fn clean_col(raw: Option<&str>) -> &str {
    let Some(s) = raw else {
        return "";
    };
    if s.is_empty() || s == "\\N" {
        return "";
    }
    s.trim()
}

fn is_imdb_tconst(s: &str) -> bool {
    let Some(digits) = s.strip_prefix("tt") else {
        return false;
    };
    (5..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
}

fn type_to_kind(title_type: &str) -> Option<&'static str> {
    match title_type {
        "movie" | "tvMovie" => Some("movie"),
        "tvSeries" | "tvMiniSeries" => Some("series"),
        _ => None,
    }
}

fn parse_rating_x10(raw: &str) -> u16 {
    match raw.parse::<f64>() {
        Ok(n) if n.is_finite() && n > 0.0 => ((n * 10.0) + 0.5).floor().clamp(0.0, 100.0) as u16,
        _ => 0,
    }
}

fn parse_year(raw: Option<&str>) -> u16 {
    let s = clean_col(raw);
    if s.len() == 4 && s.bytes().all(|b| b.is_ascii_digit()) {
        s.parse::<u16>().unwrap_or(0)
    } else {
        0
    }
}

fn parse_runtime_min(raw: Option<&str>) -> u16 {
    let s = clean_col(raw);
    if s.is_empty() {
        return 0;
    }
    match s.parse::<f64>() {
        Ok(n) if n.is_finite() && n > 0.0 => {
            (n + 0.5).floor().clamp(0.0, f64::from(u16::MAX)) as u16
        }
        _ => 0,
    }
}

fn parse_genres(raw: Option<&str>) -> Vec<String> {
    let s = clean_col(raw);
    if s.is_empty() {
        return Vec::new();
    }
    s.split(',')
        .map(|g| clean_text(Some(g), ""))
        .filter(|g| !g.is_empty())
        .take(16)
        .collect()
}

fn strip_line_end(line: &str, is_first: bool) -> &str {
    let no_eol = line.trim_end_matches(['\r', '\n']);
    if is_first {
        no_eol.strip_prefix('\u{feff}').unwrap_or(no_eol)
    } else {
        no_eol
    }
}

/// Stream and parse `title.ratings.tsv` into a map keyed by lowercase `tconst` (e.g. `"tt0133093"`).
pub async fn parse_imdb_ratings_tsv(
    ratings_path: &Path,
    min_votes: u64,
) -> Result<HashMap<String, ImdbRating>, String> {
    let file = File::open(ratings_path)
        .await
        .map_err(|e| format!("Failed to open IMDb ratings TSV: {e}"))?;
    let mut reader = BufReader::new(file);
    let mut ratings = HashMap::new();
    let mut buf = String::new();
    let mut first = true;

    loop {
        buf.clear();
        let n = reader
            .read_line(&mut buf)
            .await
            .map_err(|e| format!("Failed reading IMDb ratings TSV: {e}"))?;
        if n == 0 {
            break;
        }
        let line = strip_line_end(&buf, first);
        first = false;
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        if cols.len() < 3 || cols[0] == "tconst" {
            continue;
        }
        let tconst = clean_col(cols.first().copied()).to_lowercase();
        if !is_imdb_tconst(&tconst) {
            continue;
        }
        let votes_f = clean_col(cols.get(2).copied())
            .parse::<f64>()
            .unwrap_or(f64::NAN);
        if !votes_f.is_finite() || votes_f < (min_votes as f64) {
            continue;
        }
        let rating_x10 = parse_rating_x10(clean_col(cols.get(1).copied()));
        ratings.insert(
            tconst,
            ImdbRating {
                rating_x10,
                votes: votes_f.max(0.0) as u64,
            },
        );
    }
    Ok(ratings)
}

/// Parse one line from `title.basics.tsv` into a `MetaCard`, `Header`, or `Skip`.
pub fn parse_imdb_basics_line(
    line: &str,
    ratings: Option<&HashMap<String, ImdbRating>>,
    now_ms: u64,
) -> BasicsRow {
    let cols: Vec<&str> = line.split('\t').collect();
    if cols.len() < 3 {
        return BasicsRow::Skip;
    }
    let tconst_raw = clean_col(cols.first().copied());
    if tconst_raw == "tconst" {
        return BasicsRow::Header;
    }
    let tconst = tconst_raw.to_lowercase();
    if !is_imdb_tconst(&tconst) {
        return BasicsRow::Skip;
    }
    if clean_col(cols.get(4).copied()) == "1" {
        return BasicsRow::Skip;
    }
    let Some(kind) = type_to_kind(clean_col(cols.get(1).copied())) else {
        return BasicsRow::Skip;
    };
    let rating = match ratings {
        Some(map) => match map.get(&tconst) {
            Some(r) => Some(*r),
            None => return BasicsRow::Skip,
        },
        None => None,
    };
    let primary = clean_col(cols.get(2).copied());
    let original = clean_col(cols.get(3).copied());
    let title = clean_text(
        Some(if !primary.is_empty() {
            primary
        } else {
            original
        }),
        "",
    );
    if title.is_empty() {
        return BasicsRow::Skip;
    }
    let genres = parse_genres(cols.get(8).copied());
    let subtitle_joined = genres
        .iter()
        .take(2)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" · ");
    BasicsRow::Card(Box::new(MetaCard {
        id: format!("imdb:{tconst}"),
        kind: kind.to_owned(),
        title,
        subtitle: clean_text(Some(&subtitle_joined), ""),
        year: parse_year(cols.get(5).copied()),
        rating_x10: rating.map_or(0, |r| r.rating_x10),
        genres,
        runtime_min: parse_runtime_min(cols.get(7).copied()),
        thumb_hash: Vec::new(),
        poster_hash: String::new(),
        backdrop_hash: String::new(),
        updated_at: now_ms,
    }))
}

/// Stream `title.basics.tsv` into memory up to `opts.limit`, returning `(cards, skipped)`.
pub async fn parse_imdb_basics_tsv(
    basics_path: &Path,
    ratings: Option<&HashMap<String, ImdbRating>>,
    opts: &ImdbTsvOptions,
) -> Result<(Vec<MetaCard>, usize), String> {
    if opts.limit == 0 {
        return Ok((Vec::new(), 0));
    }
    let file = File::open(basics_path)
        .await
        .map_err(|e| format!("Failed to open IMDb basics TSV: {e}"))?;
    let mut reader = BufReader::new(file);
    let mut cards = Vec::new();
    let mut skipped = 0usize;
    let mut buf = String::new();
    let mut first = true;

    loop {
        buf.clear();
        let n = reader
            .read_line(&mut buf)
            .await
            .map_err(|e| format!("Failed reading IMDb basics TSV: {e}"))?;
        if n == 0 {
            break;
        }
        let line = strip_line_end(&buf, first);
        first = false;
        if line.is_empty() {
            continue;
        }
        match parse_imdb_basics_line(line, ratings, opts.updated_at) {
            BasicsRow::Header => continue,
            BasicsRow::Skip => skipped += 1,
            BasicsRow::Card(card) => {
                cards.push(*card);
                if cards.len() >= opts.limit {
                    break;
                }
            }
        }
    }
    Ok((cards, skipped))
}

/// Stream `title.basics.tsv` (optionally joined with `title.ratings.tsv`) and deliver each
/// accepted `MetaCard` to `on_card` without buffering the entire dataset in RAM.
pub async fn stream_imdb_tsv_records<F, Fut>(
    basics_path: &Path,
    ratings_path: Option<&Path>,
    opts: &ImdbTsvOptions,
    mut on_card: F,
) -> Result<ImdbTsvSummary, String>
where
    F: FnMut(MetaCard) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let ratings = match ratings_path {
        Some(path) => Some(parse_imdb_ratings_tsv(path, opts.min_votes).await?),
        None => None,
    };
    if opts.limit == 0 {
        return Ok(ImdbTsvSummary {
            imported: 0,
            skipped: 0,
        });
    }
    let file = File::open(basics_path)
        .await
        .map_err(|e| format!("Failed to open IMDb basics TSV: {e}"))?;
    let mut reader = BufReader::new(file);
    let mut imported = 0usize;
    let mut skipped = 0usize;
    let mut buf = String::new();
    let mut first = true;

    loop {
        buf.clear();
        let n = reader
            .read_line(&mut buf)
            .await
            .map_err(|e| format!("Failed reading IMDb basics TSV: {e}"))?;
        if n == 0 {
            break;
        }
        let line = strip_line_end(&buf, first);
        first = false;
        if line.is_empty() {
            continue;
        }
        match parse_imdb_basics_line(line, ratings.as_ref(), opts.updated_at) {
            BasicsRow::Header => continue,
            BasicsRow::Skip => skipped += 1,
            BasicsRow::Card(card) => {
                on_card(*card).await?;
                imported += 1;
                if imported >= opts.limit {
                    break;
                }
            }
        }
    }
    Ok(ImdbTsvSummary { imported, skipped })
}
