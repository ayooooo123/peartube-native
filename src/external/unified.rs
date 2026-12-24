//! Unified PearTube + P2P magnet index + external indexer search & candidate helpers.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::magnet_index::{MagnetHit, MagnetRecord, validate_tracker_url};
use crate::node::api::Entry;
use crate::protocol::js_trim;
use crate::search::words;

use super::CanonicalId;
use super::indexers::IndexerError;
use super::parse_canonical_id;
use super::release_parser::{
    Candidate, PublicCandidate, RankedCandidate, build_magnet, extract_info_hash, find_sxxeyy,
    parse_release,
};

const ZERO_HASH: &str = "0000000000000000000000000000000000000000";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchCounts {
    pub peartube: usize,
    pub p2p_magnets: usize,
    pub external_indexers: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedPublicCandidate {
    #[serde(flatten)]
    pub public: PublicCandidate,
    pub source_kind: String,
    pub provider_type: String,
    pub playable: bool,
    pub relays: usize,
    pub resolution: String,
    pub quality: String,
    pub exact: bool,
    pub imdb_id: String,
    pub media_type: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub trackers: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CandidateExtra {
    pub source_kind: String,
    pub provider_type: String,
    pub relays: usize,
    pub resolution: String,
    pub quality: String,
    pub exact: bool,
    pub imdb_id: String,
    pub media_type: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub trackers: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SearchRequestMeta {
    pub explicit_type: String,
    pub title: String,
    pub query: String,
    pub display_query: String,
    pub year: Option<u32>,
}

pub fn clip_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut out = String::with_capacity(max_bytes);
    for ch in s.chars() {
        if out.len() + ch.len_utf8() > max_bytes {
            break;
        }
        out.push(ch);
    }
    out
}

fn is_hex40_nonzero(s: &str) -> bool {
    s.len() == 40 && s != ZERO_HASH && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn looks_like_imdb_id(raw: &str) -> bool {
    let trimmed = js_trim(raw);
    let body = trimmed
        .strip_prefix("imdb:")
        .or_else(|| trimmed.strip_prefix("IMDB:"))
        .unwrap_or(trimmed);
    let (tt, _rest) = body.split_once(':').unwrap_or((body, ""));
    let lower = tt.to_ascii_lowercase();
    lower.strip_prefix("tt").is_some_and(|digits| {
        (5..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

pub fn prepare_search_request(req: &Value) -> (CanonicalId, SearchRequestMeta) {
    let raw_type = js_trim(
        req.get("type")
            .or_else(|| req.get("mediaType"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    )
    .to_ascii_lowercase();
    let mut explicit_type = match raw_type.as_str() {
        "series" | "show" | "tv" => "series".to_owned(),
        "movie" => "movie".to_owned(),
        _ => String::new(),
    };
    let req_title = js_trim(req.get("title").and_then(Value::as_str).unwrap_or("")).to_owned();
    let raw_query = js_trim(
        req.get("query")
            .or_else(|| req.get("q"))
            .or_else(|| req.get("title"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    )
    .to_owned();

    let mut normalized = req.clone();
    if let Some(obj) = normalized.as_object_mut() {
        if !explicit_type.is_empty() {
            obj.insert("type".to_owned(), Value::String(explicit_type.clone()));
        }
        if obj.get("query").is_none()
            && let Some(q) = req.get("q").and_then(Value::as_str)
        {
            obj.insert("query".to_owned(), Value::String(q.to_owned()));
        }
        let has_id = obj
            .get("id")
            .or_else(|| obj.get("imdbId"))
            .and_then(Value::as_str)
            .is_some_and(|s| !js_trim(s).is_empty());
        if !has_id && looks_like_imdb_id(&raw_query) {
            obj.insert("id".to_owned(), Value::String(raw_query.clone()));
        }
        // A free-text `Show S01E02` asks for that episode of a series (clients may send only
        // `query`).
        let has_id = obj
            .get("id")
            .or_else(|| obj.get("imdbId"))
            .is_some_and(|v| v.as_str().is_none_or(|s| !s.is_empty()) && !v.is_null());
        let season_given = obj
            .get("season")
            .is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
        if !has_id && let Some((Some(s), Some(e))) = find_sxxeyy(raw_query.as_bytes()) {
            if !season_given {
                obj.insert("season".to_owned(), Value::from(s));
                obj.insert("episode".to_owned(), Value::from(e));
                if explicit_type.is_empty() {
                    obj.insert("type".to_owned(), Value::String("series".to_owned()));
                }
            }
            if explicit_type.is_empty() {
                explicit_type = "series".to_owned();
            }
        }
    }

    let parsed = parse_canonical_id(&normalized);
    let display_query = if !raw_query.is_empty() {
        raw_query.clone()
    } else {
        parsed.id.clone()
    };
    let year = req.get("year").and_then(|v| match v {
        Value::Number(n) => n.as_u64().and_then(|u| u32::try_from(u).ok()),
        Value::String(s) => js_trim(s).parse::<u32>().ok(),
        _ => None,
    });

    (
        parsed,
        SearchRequestMeta {
            explicit_type,
            title: req_title,
            query: raw_query,
            display_query,
            year: year.filter(|&y| y > 0),
        },
    )
}

pub fn has_magnet_query(parsed: &CanonicalId, query_text: &str) -> bool {
    !parsed.imdb_id.is_empty() || !words(query_text).is_empty()
}

pub fn sanitize_trackers(raw_trackers: &[String], magnet: &str) -> Vec<String> {
    let mut all_raw: Vec<String> = raw_trackers.to_vec();
    if magnet.starts_with("magnet:?")
        && let Ok(parsed) = url::Url::parse(magnet)
    {
        for (k, v) in parsed.query_pairs() {
            if k == "tr" {
                all_raw.push(v.into_owned());
            }
        }
    }
    let mut seen = HashSet::new();
    let mut clean = Vec::new();
    for raw in all_raw {
        let stripped = js_trim(&raw);
        let without_prefix = if stripped
            .as_bytes()
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"tracker:"))
        {
            stripped.get(8..).unwrap_or("")
        } else {
            stripped
        };
        if let Some(valid) = validate_tracker_url(without_prefix)
            && seen.insert(valid.clone())
        {
            clean.push(valid);
            if clean.len() >= 8 {
                break;
            }
        }
    }
    clean
}

fn candidate_dedupe_key(c: &Candidate) -> String {
    let hash = {
        let h = extract_info_hash(&c.info_hash);
        if !h.is_empty() {
            h
        } else {
            extract_info_hash(&c.magnet)
        }
    };
    if !hash.is_empty() {
        let idx = c
            .file_idx
            .filter(|&i| i >= 0)
            .map(|i| i.to_string())
            .unwrap_or_default();
        return format!("ih:{hash}:{idx}");
    }
    if !c.nzb_url.is_empty() {
        return format!("nzb:{}", c.nzb_url);
    }
    let tail = if !c.direct_url.is_empty() {
        &c.direct_url
    } else {
        &c.id
    };
    format!("url:{tail}")
}

fn provider_type_of(kind: &str) -> String {
    match kind {
        "nzb" => "usenet".to_owned(),
        "direct" => "direct".to_owned(),
        _ => "torrent".to_owned(),
    }
}

fn merge_unique_strings(dst: &mut Vec<String>, src: Vec<String>) {
    for item in src {
        if !item.is_empty() && !dst.contains(&item) {
            dst.push(item);
        }
    }
}

fn p2p_hit_to_candidate(hit: MagnetHit) -> (Candidate, CandidateExtra) {
    let title = clip_utf8(&hit.title, 240);
    let magnet = if !hit.magnet.is_empty() {
        hit.magnet.clone()
    } else {
        build_magnet(&hit.info_hash, &title, &hit.trackers)
    };
    let indexers = if hit.indexers.is_empty() {
        vec!["PearTube P2P".to_owned()]
    } else {
        hit.indexers
    };
    let candidate = Candidate {
        id: hit.id,
        kind: "magnet".to_owned(),
        title,
        filename: hit.filename,
        release_name: clip_utf8(&hit.release_name, 300),
        info_hash: hit.info_hash,
        magnet,
        direct_url: String::new(),
        torrent_url: String::new(),
        nzb_url: String::new(),
        file_idx: hit.file_idx.filter(|&i| i != -1),
        size_bytes: hit.size_bytes,
        seeders: hit.seeders,
        cached: hit.cached,
        cached_hint: false,
        cached_providers: Vec::new(),
        indexers,
        provider_hint: String::new(),
        headers: Vec::new(),
    };
    let extra = CandidateExtra {
        source_kind: "p2p-magnet".to_owned(),
        provider_type: "torrent".to_owned(),
        relays: hit.relays,
        resolution: hit.resolution,
        quality: hit.quality,
        exact: hit.exact,
        imdb_id: hit.imdb_id,
        media_type: hit.media_type,
        season: hit.season.and_then(|v| u32::try_from(v).ok()),
        episode: hit.episode.and_then(|v| u32::try_from(v).ok()),
        trackers: hit.trackers,
    };
    (candidate, extra)
}

fn ext_candidate_extra(c: &Candidate) -> CandidateExtra {
    let parsed = parse_release(&c.title, &c.filename);
    CandidateExtra {
        source_kind: "external-indexer".to_owned(),
        provider_type: provider_type_of(&c.kind),
        relays: 0,
        resolution: parsed.resolution.clone(),
        quality: parsed.resolution,
        exact: false,
        imdb_id: String::new(),
        media_type: String::new(),
        season: parsed.season,
        episode: parsed.episode,
        trackers: sanitize_trackers(&[], &c.magnet),
    }
}

pub fn merge_and_dedupe_sources(
    p2p_hits: Vec<MagnetHit>,
    ext_hits: Vec<Candidate>,
) -> (Vec<Candidate>, HashMap<String, CandidateExtra>) {
    let mut order: Vec<String> = Vec::new();
    let mut cand_map: HashMap<String, Candidate> = HashMap::new();
    let mut extra_by_key: HashMap<String, CandidateExtra> = HashMap::new();

    for mut c in ext_hits {
        c.file_idx = c.file_idx.filter(|&i| i != -1);
        let key = candidate_dedupe_key(&c);
        let extra = ext_candidate_extra(&c);
        if let Some(prev) = cand_map.get_mut(&key) {
            merge_unique_strings(&mut prev.indexers, c.indexers);
            if c.seeders > prev.seeders {
                prev.seeders = c.seeders;
            }
            if prev.size_bytes == 0 && c.size_bytes > 0 {
                prev.size_bytes = c.size_bytes;
            }
            if prev.filename.is_empty() && !c.filename.is_empty() {
                prev.filename = c.filename;
            }
            prev.cached |= c.cached;
            prev.cached_hint |= c.cached_hint;
            if prev.direct_url.is_empty() && !c.direct_url.is_empty() {
                prev.direct_url = c.direct_url;
            }
            if prev.headers.is_empty() && !c.headers.is_empty() {
                prev.headers = c.headers;
            }
            if let Some(prev_ex) = extra_by_key.get_mut(&key) {
                merge_unique_strings(&mut prev_ex.trackers, extra.trackers);
            }
        } else {
            order.push(key.clone());
            cand_map.insert(key.clone(), c);
            extra_by_key.insert(key, extra);
        }
    }

    for hit in p2p_hits {
        let (c, extra) = p2p_hit_to_candidate(hit);
        let key = candidate_dedupe_key(&c);
        if let Some(prev) = cand_map.get_mut(&key) {
            merge_unique_strings(&mut prev.indexers, c.indexers);
            if c.seeders > prev.seeders {
                prev.seeders = c.seeders;
            }
            if prev.size_bytes == 0 && c.size_bytes > 0 {
                prev.size_bytes = c.size_bytes;
            }
            if prev.filename.is_empty() && !c.filename.is_empty() {
                prev.filename = c.filename;
            }
            if prev.release_name.is_empty() && !c.release_name.is_empty() {
                prev.release_name = c.release_name;
            }
            if prev.magnet.is_empty() && !c.magnet.is_empty() {
                prev.magnet = c.magnet;
            }
            if let Some(prev_ex) = extra_by_key.get_mut(&key) {
                prev_ex.relays = prev_ex.relays.max(extra.relays);
                prev_ex.exact |= extra.exact;
                if prev_ex.imdb_id.is_empty() {
                    prev_ex.imdb_id = extra.imdb_id;
                }
                if prev_ex.media_type.is_empty() {
                    prev_ex.media_type = extra.media_type;
                }
                merge_unique_strings(&mut prev_ex.trackers, extra.trackers);
            }
        } else {
            order.push(key.clone());
            cand_map.insert(key.clone(), c);
            extra_by_key.insert(key, extra);
        }
    }

    let mut out_cands = Vec::with_capacity(order.len());
    let mut extras_by_id: HashMap<String, CandidateExtra> = HashMap::new();
    for key in order {
        if let (Some(c), Some(ex)) = (cand_map.remove(&key), extra_by_key.remove(&key)) {
            extras_by_id.insert(c.id.clone(), ex);
            out_cands.push(c);
        }
    }
    (out_cands, extras_by_id)
}

pub fn to_unified_public(
    r: &RankedCandidate,
    extras_by_id: &HashMap<String, CandidateExtra>,
) -> UnifiedPublicCandidate {
    let mut public = r.to_public();
    public.file_idx = public.file_idx.filter(|&i| i != -1);
    public.title = clip_utf8(&public.title, 240);
    let extra = extras_by_id.get(&r.id).cloned().unwrap_or_default();
    let resolution = if !extra.resolution.is_empty() {
        extra.resolution
    } else {
        r.parsed.resolution.clone()
    };
    let quality = if !extra.quality.is_empty() {
        extra.quality
    } else {
        resolution.clone()
    };
    UnifiedPublicCandidate {
        public,
        source_kind: if extra.source_kind.is_empty() {
            "external-indexer".to_owned()
        } else {
            extra.source_kind
        },
        provider_type: if extra.provider_type.is_empty() {
            provider_type_of(&r.kind)
        } else {
            extra.provider_type
        },
        playable: !r.rejected,
        relays: extra.relays,
        resolution,
        quality,
        exact: extra.exact,
        imdb_id: extra.imdb_id,
        media_type: extra.media_type,
        season: extra.season.or(r.parsed.season),
        episode: extra.episode.or(r.parsed.episode),
        trackers: extra.trackers,
    }
}

pub fn build_publish_records(
    ranked: &[RankedCandidate],
    extras_by_id: &HashMap<String, CandidateExtra>,
    parsed: &CanonicalId,
    req_title: &str,
) -> Vec<MagnetRecord> {
    let mut records = Vec::new();
    for r in ranked {
        let is_ext = extras_by_id
            .get(&r.id)
            .is_none_or(|ex| ex.source_kind == "external-indexer");
        if !is_ext || r.kind != "magnet" || r.rejected {
            continue;
        }
        let info_hash = {
            let h = extract_info_hash(&r.info_hash);
            if !h.is_empty() {
                h
            } else {
                extract_info_hash(&r.magnet)
            }
        };
        if !is_hex40_nonzero(&info_hash) {
            continue;
        }
        let release_raw = if !r.filename.is_empty() {
            js_trim(&r.filename)
        } else {
            js_trim(&r.title)
        };
        let title_raw = if !req_title.is_empty() {
            req_title
        } else if !r.title.is_empty() {
            js_trim(&r.title)
        } else {
            release_raw
        };
        if title_raw.is_empty() && release_raw.is_empty() {
            continue;
        }
        let file_idx = r
            .file_idx
            .filter(|&i| (0..=4095).contains(&i))
            .unwrap_or(-1);
        let media_type = if !parsed.imdb_id.is_empty() {
            if parsed.media_type == "series" {
                "series".to_owned()
            } else {
                "movie".to_owned()
            }
        } else {
            String::new()
        };
        let extra_trackers = extras_by_id
            .get(&r.id)
            .map(|e| e.trackers.as_slice())
            .unwrap_or(&[]);
        let trackers = sanitize_trackers(extra_trackers, &r.magnet);
        let quality = clip_utf8(&r.parsed.resolution, 32);
        records.push(MagnetRecord {
            info_hash,
            file_idx,
            imdb_id: parsed.imdb_id.clone(),
            media_type,
            season: u64::from(parsed.season.unwrap_or(0)),
            episode: u64::from(parsed.episode.unwrap_or(0)),
            title: clip_utf8(title_raw, 240),
            release_name: clip_utf8(release_raw, 300),
            size_bytes: r.size_bytes,
            seeders: r.seeders,
            quality,
            trackers,
            updated_at: 0,
        });
    }
    records
}

pub fn format_peartube_hits(library: &[Entry], global: &[Value]) -> Vec<Value> {
    let mut hits = Vec::with_capacity(library.len() + global.len());
    for entry in library {
        if let Ok(mut val) = serde_json::to_value(entry)
            && let Some(obj) = val.as_object_mut()
        {
            obj.insert(
                "sourceKind".to_owned(),
                Value::String("peartube-library".to_owned()),
            );
            hits.push(val);
        }
    }
    for item in global {
        let mut val = item.clone();
        if let Some(obj) = val.as_object_mut() {
            obj.insert(
                "sourceKind".to_owned(),
                Value::String("peartube-global".to_owned()),
            );
            hits.push(val);
        }
    }
    hits
}

pub fn format_warnings(errors: &[IndexerError]) -> Vec<String> {
    errors
        .iter()
        .map(|e| format!("{}: {}", e.indexer, e.error))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::release_parser::{
        RankingConfig, build_match_spec, match_relevance, rank_candidates,
    };
    use super::*;

    fn weeds_hit() -> MagnetHit {
        MagnetHit {
            id: "p2p-1".to_owned(),
            kind: "magnet".to_owned(),
            source_kind: "p2p-magnet".to_owned(),
            provider_type: "torrent".to_owned(),
            playable: true,
            cached: false,
            info_hash: "6666666666666666666666666666666666666666".to_owned(),
            file_idx: None,
            imdb_id: String::new(),
            media_type: String::new(),
            season: None,
            episode: None,
            title: "Garden Hour".to_owned(),
            display_title: String::new(),
            release_name: "Weeds.S01E01.720p.WEB-DL.AAC2.0.H.264".to_owned(),
            filename: "video.mkv".to_owned(),
            size_bytes: 1,
            seeders: 1,
            quality: String::new(),
            resolution: String::new(),
            trackers: Vec::new(),
            magnet: String::new(),
            magnet_url: String::new(),
            updated_at: 0,
            relays: 1,
            exact: false,
            indexers: Vec::new(),
        }
    }

    /// A P2P hit is ranked by its release name first (`releaseName || title`), so a hit whose
    /// display title names another show still counts as the exact episode asked for.
    #[test]
    fn p2p_release_name_ranks_before_the_title() {
        let (candidate, _) = p2p_hit_to_candidate(weeds_hit());
        let spec = build_match_spec("Weeds S01E01", None, None, None, false);
        assert_eq!(match_relevance(&candidate, Some(&spec)), 15);
    }

    /// An indexer found the same torrent first: the merged candidate is the indexer's
    /// (`mergeTwoCandidates` spreads `prev` and has no `releaseName` line; externals enter the
    /// map first), so the P2P release name is not carried over.
    #[test]
    fn an_indexer_duplicate_keeps_its_own_release_name_in_a_merge() {
        let hit = weeds_hit();
        let ext = Candidate {
            id: "ext-1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Garden Hour".to_owned(),
            info_hash: hit.info_hash.clone(),
            ..Candidate::default()
        };
        let (merged, _) = merge_and_dedupe_sources(vec![hit], vec![ext]);
        assert_eq!(merged.len(), 1, "one torrent");
        assert_eq!(merged[0].release_name, "");
    }

    fn publish_one(c: Candidate) -> Vec<MagnetRecord> {
        let ranked = rank_candidates(vec![c], &RankingConfig::default(), None);
        build_publish_records(&ranked, &HashMap::new(), &CanonicalId::default(), "")
    }

    fn magnet_without_filename(release_name: String) -> Candidate {
        Candidate {
            id: "ext-1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Weeds".to_owned(),
            release_name,
            info_hash: "6666666666666666666666666666666666666666".to_owned(),
            ..Candidate::default()
        }
    }

    /// A published record names the release `filename || releaseName || title`
    /// (`src/external/unified.js:28`).
    #[test]
    fn a_published_record_falls_back_to_the_release_name_before_the_title() {
        let records = publish_one(magnet_without_filename(
            "Weeds.S01E01.720p.WEB-DL".to_owned(),
        ));
        assert_eq!(records.len(), 1, "one record");
        assert_eq!(records[0].release_name, "Weeds.S01E01.720p.WEB-DL");
    }

    /// The record's release name is clipped to 300 bytes on a character boundary
    /// (`clipUtf8(releaseRaw || titleRaw, 300)`, `src/external/unified.js:45`).
    #[test]
    fn a_published_release_name_is_clipped_to_300_bytes() {
        let mut c = magnet_without_filename(String::new());
        c.filename = "é".repeat(200);
        let records = publish_one(c);
        assert_eq!(records.len(), 1, "one record");
        assert_eq!(records[0].release_name, "é".repeat(150));
    }
}
