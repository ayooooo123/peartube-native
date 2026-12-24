//! Concurrent magnet / NZB / direct-stream indexer engine (`src/external/indexers.js`).
//!
//! Supports Stremio v3 addons, Torznab, Newznab, Zilean, and Nyaa using pure-Rust
//! XML/JSON scanners with zero `regex` or XML-crate dependencies.

use std::collections::HashMap;

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

use crate::protocol::{encode_uri_component, hex_encode, js_trim};

use super::http_client::{HttpFetchOptions, http_fetch, http_json, sanitize_proxy_headers};
use super::release_parser::{
    Candidate, MatchSpec, build_magnet, build_match_spec, extract_info_hash, find_sxxeyy,
    match_relevance, parse_size_bytes,
};
use super::store::IndexerConfig;
use super::{ExternalError, TestResult};

pub const DEFAULT_TIMEOUT_MS: u64 = 8_000;
// Rows read from one answer, then the MAX_PER_INDEXER most relevant to the search are kept: an
// indexer lists by date or seeders, so a cut before relevance drops exact matches.
const RAW_PER_INDEXER: usize = 500;
const MAX_PER_INDEXER: usize = 60;
const ZERO_HASH: &str = "0000000000000000000000000000000000000000";

fn clean_info_hash(inputs: &[&str]) -> String {
    for raw in inputs {
        let h = extract_info_hash(raw);
        if !h.is_empty() && h != ZERO_HASH {
            return h;
        }
    }
    String::new()
}

#[derive(Debug, Clone, Default)]
pub struct IndexerSearchRequest {
    pub imdb_id: String,
    pub media_type: String,
    pub title: String,
    pub query: String,
    pub year: Option<u32>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexerError {
    pub indexer: String,
    #[serde(rename = "type")]
    pub indexer_type: String,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct IndexerSearchResult {
    pub candidates: Vec<Candidate>,
    pub errors: Vec<IndexerError>,
}

/// Decodes CDATA wrappers and common XML entities (`&amp;`, `&lt;`, `&gt;`, `&quot;`,
/// `&#39;`, `&apos;`, numeric `&#...;` / `&#x...;`) without regex or direct `&s[a..b]` indexing.
pub(crate) fn decode_xml(raw: &str) -> String {
    let mut unwrapped = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(idx) = rest.find("<![CDATA[") {
        if let Some(before) = rest.get(..idx) {
            unwrapped.push_str(before);
        }
        let after_start = rest.get(idx + 9..).unwrap_or("");
        if let Some(end) = after_start.find("]]>") {
            if let Some(cdata) = after_start.get(..end) {
                unwrapped.push_str(cdata);
            }
            rest = after_start.get(end + 3..).unwrap_or("");
        } else {
            unwrapped.push_str("<![CDATA[");
            rest = after_start;
        }
    }
    unwrapped.push_str(rest);

    let mut out = String::with_capacity(unwrapped.len());
    let mut cursor = unwrapped.as_str();
    while let Some(amp) = cursor.find('&') {
        if let Some(prefix) = cursor.get(..amp) {
            out.push_str(prefix);
        }
        let after_amp = cursor.get(amp..).unwrap_or("");
        if let Some(semi) = after_amp.find(';').filter(|&idx| idx <= 16) {
            let entity = after_amp.get(1..semi).unwrap_or("");
            let decoded_char = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "#39" | "apos" => Some('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    let hex = entity.get(2..).unwrap_or("");
                    u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
                }
                _ if entity.starts_with('#') => {
                    let dec = entity.get(1..).unwrap_or("");
                    dec.parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            };
            if let Some(ch) = decoded_char {
                out.push(ch);
                cursor = after_amp.get(semi + 1..).unwrap_or("");
                continue;
            }
        }
        out.push('&');
        cursor = after_amp.get(1..).unwrap_or("");
    }
    out.push_str(cursor);
    js_trim(&out).to_owned()
}

/// Finds all `<tag ...>inner</tag>` elements (ASCII case-insensitive), returning `(attrs, inner)`
/// slices from `xml`. Because `to_ascii_lowercase()` preserves UTF-8 byte lengths and boundaries
/// for ASCII patterns, indices computed on `lower` are valid UTF-8 char boundaries in `xml`.
pub(crate) fn find_xml_elements<'a>(xml: &'a str, tag: &str) -> Vec<(&'a str, &'a str)> {
    let lower = xml.to_ascii_lowercase();
    let tag_lower = tag.to_ascii_lowercase();
    let open_pat = format!("<{tag_lower}");
    let close_pat = format!("</{tag_lower}>");
    let mut out = Vec::new();
    let mut pos = 0usize;

    while let Some(rel) = lower.get(pos..).and_then(|s| s.find(&open_pat)) {
        let start = pos + rel;
        let after_name = start + open_pat.len();
        let next_byte = lower.as_bytes().get(after_name).copied();
        if !matches!(next_byte, Some(b) if b == b'>' || b.is_ascii_whitespace()) {
            pos = after_name;
            continue;
        }
        let Some(gt_rel) = lower.get(after_name..).and_then(|s| s.find('>')) else {
            break;
        };
        let gt_pos = after_name + gt_rel;
        let attrs = xml.get(after_name..gt_pos).unwrap_or("");
        if attrs.trim_end().ends_with('/') {
            pos = gt_pos + 1;
            continue;
        }
        let body_start = gt_pos + 1;
        let Some(close_rel) = lower.get(body_start..).and_then(|s| s.find(&close_pat)) else {
            break;
        };
        let body_end = body_start + close_rel;
        let inner = xml.get(body_start..body_end).unwrap_or("");
        out.push((attrs, inner));
        pos = body_end + close_pat.len();
    }
    out
}

pub(crate) fn find_xml_blocks<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let lower = xml.to_ascii_lowercase();
    let tag_lower = tag.to_ascii_lowercase();
    let open_pat = format!("<{tag_lower}");
    let close_pat = format!("</{tag_lower}>");
    let mut out = Vec::new();
    let mut pos = 0usize;

    while let Some(rel) = lower.get(pos..).and_then(|s| s.find(&open_pat)) {
        let start = pos + rel;
        let after_name = start + open_pat.len();
        let next_byte = lower.as_bytes().get(after_name).copied();
        if !matches!(next_byte, Some(b) if b == b'>' || b.is_ascii_whitespace()) {
            pos = after_name;
            continue;
        }
        let Some(close_rel) = lower.get(after_name..).and_then(|s| s.find(&close_pat)) else {
            break;
        };
        let end = after_name + close_rel + close_pat.len();
        if let Some(block) = xml.get(start..end) {
            out.push(block);
        }
        pos = end;
    }
    out
}

pub(crate) fn parse_xml_attrs(open_tag_attrs: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut rest = open_tag_attrs;
    loop {
        rest = rest.trim_start();
        if rest.is_empty() || rest == "/" {
            break;
        }
        if let Some(stripped) = rest.strip_prefix('/') {
            rest = stripped;
            continue;
        }
        let mut name_end = 0usize;
        for (idx, ch) in rest.char_indices() {
            if ch == '=' || ch.is_ascii_whitespace() || ch == '>' || ch == '/' {
                break;
            }
            name_end = idx + ch.len_utf8();
        }
        if name_end == 0 {
            let skip = rest.chars().next().map_or(1, char::len_utf8);
            rest = rest.get(skip..).unwrap_or("");
            continue;
        }
        let name = rest.get(..name_end).unwrap_or("").to_ascii_lowercase();
        let after_name = rest.get(name_end..).unwrap_or("").trim_start();
        let Some(after_eq) = after_name.strip_prefix('=') else {
            rest = after_name;
            continue;
        };
        let after_eq = after_eq.trim_start();
        let quote = match after_eq.chars().next() {
            Some('"') => '"',
            Some('\'') => '\'',
            _ => {
                rest = after_eq;
                continue;
            }
        };
        let val_start = after_eq.get(1..).unwrap_or("");
        if let Some(q_end) = val_start.find(quote) {
            let val = decode_xml(val_start.get(..q_end).unwrap_or(""));
            out.push((name, val));
            rest = val_start.get(q_end + 1..).unwrap_or("");
        } else {
            break;
        }
    }
    out
}

pub(crate) fn extract_xml_attr(open_tag_attrs: &str, name: &str) -> String {
    let target = name.to_ascii_lowercase();
    parse_xml_attrs(open_tag_attrs)
        .into_iter()
        .find(|(k, _)| *k == target)
        .map(|(_, v)| v)
        .unwrap_or_default()
}

fn xml_tag(block: &str, tag: &str) -> String {
    find_xml_elements(block, tag)
        .into_iter()
        .next()
        .map(|(_, inner)| decode_xml(inner))
        .unwrap_or_default()
}

fn find_open_tags<'a>(block: &'a str, tag: &str) -> Vec<&'a str> {
    let lower = block.to_ascii_lowercase();
    let pat = format!("<{}", tag.to_ascii_lowercase());
    let mut out = Vec::new();
    let mut pos = 0usize;
    while let Some(rel) = lower.get(pos..).and_then(|s| s.find(&pat)) {
        let start = pos + rel;
        let after_name = start + pat.len();
        let next_byte = lower.as_bytes().get(after_name).copied();
        if !matches!(next_byte, Some(b) if b == b'>' || b == b'/' || b.is_ascii_whitespace()) {
            pos = after_name;
            continue;
        }
        let Some(gt_rel) = lower.get(after_name..).and_then(|s| s.find('>')) else {
            break;
        };
        let gt_pos = after_name + gt_rel;
        if let Some(attrs) = block.get(after_name..gt_pos) {
            out.push(attrs);
        }
        pos = gt_pos + 1;
    }
    out
}

fn xml_attrs(block: &str, prefix: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let tag = format!("{prefix}:attr");
    for attr_slice in find_open_tags(block, &tag) {
        let pairs = parse_xml_attrs(attr_slice);
        let name = pairs
            .iter()
            .find(|(k, _)| k == "name")
            .map(|(_, v)| v.to_ascii_lowercase());
        let val = pairs
            .iter()
            .find(|(k, _)| k == "value")
            .map(|(_, v)| v.clone());
        if let (Some(n), Some(v)) = (name, val)
            && !n.is_empty()
        {
            map.insert(n, v);
        }
    }
    map
}

fn candidate_id_for(kind: &str, key: &str) -> String {
    let digest = Sha256::digest(format!("{kind}:{key}").as_bytes());
    let hex = hex_encode(&digest);
    hex.get(..16).unwrap_or(&hex).to_owned()
}

fn extract_digits_after(text: &str, needle: &str, case_insensitive: bool) -> Option<u64> {
    let hay = if case_insensitive {
        text.to_ascii_lowercase()
    } else {
        text.to_owned()
    };
    let pat = if case_insensitive {
        needle.to_ascii_lowercase()
    } else {
        needle.to_owned()
    };
    let mut pos = 0usize;
    while let Some(rel) = hay.get(pos..).and_then(|s| s.find(&pat)) {
        let mut p = pos + rel + pat.len();
        if case_insensitive {
            if hay.get(p..).and_then(|s| s.chars().next()) == Some('s') {
                p += 1;
            }
            while hay
                .get(p..)
                .and_then(|s| s.chars().next())
                .is_some_and(|c| c.is_ascii_whitespace())
            {
                p += 1;
            }
            if hay.get(p..).and_then(|s| s.chars().next()) == Some(':') {
                p += 1;
            }
        }
        while hay
            .get(p..)
            .and_then(|s| s.chars().next())
            .is_some_and(|c| c.is_ascii_whitespace())
        {
            p += 1;
        }
        let d_start = p;
        let bytes = hay.as_bytes();
        while p < bytes.len() && bytes[p].is_ascii_digit() {
            p += 1;
        }
        if p > d_start
            && let Some(num_str) = hay.get(d_start..p)
            && let Ok(val) = num_str.parse::<u64>()
        {
            return Some(val);
        }
        pos += rel + pat.len();
    }
    None
}

fn parse_stremio_meta(stream: &Value) -> (String, String, u64, u64, bool) {
    let title_raw = stream
        .get("title")
        .or_else(|| stream.get("description"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let title_text = js_trim(title_raw);
    let name_text = js_trim(stream.get("name").and_then(Value::as_str).unwrap_or(""));
    let filename = stream
        .get("behaviorHints")
        .and_then(|b| b.get("filename"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let first_line = title_text
        .lines()
        .map(js_trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let release_title = if !filename.is_empty() {
        filename.clone()
    } else if !first_line.is_empty() {
        first_line.to_owned()
    } else if !name_text.is_empty() {
        name_text.to_owned()
    } else {
        "Stream".to_owned()
    };

    let seeders = extract_digits_after(title_text, "👤", false)
        .or_else(|| extract_digits_after(title_text, "seeder", true))
        .unwrap_or(0);

    let video_size = stream
        .get("behaviorHints")
        .and_then(|b| b.get("videoSize"))
        .and_then(Value::as_u64)
        .filter(|&n| n > 0);
    let size_bytes = video_size.unwrap_or_else(|| parse_size_bytes(title_text));

    let combined = format!("{name_text} {title_text}");
    let combined_lower = combined.to_ascii_lowercase();
    let cached_hint = combined.contains('⚡')
        || combined_lower.contains("[rd+]")
        || combined_lower.contains("[tb+]")
        || combined_lower.contains("[ad+]")
        || combined_lower.contains("[pm+]")
        || combined_lower.contains("[dl+]")
        || combined_lower.contains("cached");

    (release_title, filename, seeders, size_bytes, cached_hint)
}

fn clean_imdb_id(raw: &str) -> &str {
    let trimmed = js_trim(raw);
    let without_prefix = if trimmed
        .as_bytes()
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"imdb:"))
    {
        trimmed.get(5..).unwrap_or("")
    } else {
        trimmed
    };
    without_prefix.split(':').next().unwrap_or("")
}

fn stremio_stream_id(req: &IndexerSearchRequest) -> String {
    let imdb = clean_imdb_id(&req.imdb_id);
    if imdb.is_empty() {
        return String::new();
    }
    if req.media_type == "series"
        && let (Some(s), Some(e)) = (req.season, req.episode)
    {
        return format!("{imdb}:{s}:{e}");
    }
    imdb.to_owned()
}

fn strip_manifest_suffix(url: &str) -> &str {
    let trimmed = url.trim_end_matches('/');
    let suffix = "/manifest.json";
    if let Some(prefix_len) = trimmed.len().checked_sub(suffix.len())
        && let Some(tail) = trimmed.get(prefix_len..)
        && tail.eq_ignore_ascii_case(suffix)
    {
        return trimmed
            .get(..prefix_len)
            .unwrap_or("")
            .trim_end_matches('/');
    }
    trimmed
}

async fn query_stremio(
    indexer: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<Vec<Candidate>, String> {
    let stream_id = stremio_stream_id(req);
    if stream_id.is_empty() {
        return Ok(Vec::new());
    }
    let media_type = if req.media_type == "series" {
        "series"
    } else {
        "movie"
    };
    let base = strip_manifest_suffix(&indexer.url);
    let url = format!(
        "{base}/stream/{media_type}/{}.json",
        encode_uri_component(&stream_id)
    );
    let res = http_json(
        &url,
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await
    .map_err(|e| e.message)?;

    let streams = res
        .data
        .as_ref()
        .and_then(|d| d.get("streams"))
        .and_then(Value::as_array);
    let Some(streams) = streams else {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    };
    if !(200..300).contains(&res.status) {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    }

    let mut out = Vec::new();
    for s in streams.iter().take(RAW_PER_INDEXER) {
        let (release_title, filename, seeders, size_bytes, cached_hint) = parse_stremio_meta(s);
        let info_hash = clean_info_hash(&[
            s.get("infoHash").and_then(Value::as_str).unwrap_or(""),
            s.get("url").and_then(Value::as_str).unwrap_or(""),
        ]);
        let direct_url = match s.get("url").and_then(Value::as_str) {
            Some(u)
                if u.as_bytes()
                    .get(..7)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"))
                    || u.as_bytes()
                        .get(..8)
                        .is_some_and(|p| p.eq_ignore_ascii_case(b"https://")) =>
            {
                u.to_owned()
            }
            _ => String::new(),
        };
        if info_hash.is_empty() && direct_url.is_empty() {
            continue;
        }
        let kind = if !direct_url.is_empty() && info_hash.is_empty() {
            "direct"
        } else {
            "magnet"
        };
        let sources: Vec<String> = s
            .get("sources")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let magnet = if !info_hash.is_empty() {
            build_magnet(&info_hash, &release_title, &sources)
        } else {
            String::new()
        };
        let file_idx = s
            .get("fileIdx")
            .and_then(Value::as_i64)
            .filter(|&i| i != -1);
        let key_for_id = if !info_hash.is_empty() {
            if let Some(idx) = file_idx.filter(|&i| i >= 0) {
                format!("{info_hash}:{idx}")
            } else {
                info_hash.clone()
            }
        } else {
            direct_url.clone()
        };

        out.push(Candidate {
            id: candidate_id_for(kind, &key_for_id),
            kind: kind.to_owned(),
            title: release_title,
            filename,
            release_name: String::new(),
            info_hash,
            magnet,
            direct_url,
            torrent_url: String::new(),
            nzb_url: String::new(),
            file_idx,
            size_bytes,
            seeders,
            cached: cached_hint && kind == "direct",
            cached_hint,
            cached_providers: Vec::new(),
            indexers: vec![indexer.name.clone()],
            provider_hint: String::new(),
            headers: sanitize_proxy_headers(s.pointer("/behaviorHints/proxyHeaders/request")),
        });
    }
    Ok(out)
}

fn set_query_param(url: &mut Url, key: &str, val: &str) {
    let existing: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k != key)
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut qp = url.query_pairs_mut();
    qp.clear();
    for (k, v) in existing {
        qp.append_pair(&k, &v);
    }
    qp.append_pair(key, val);
}

fn build_nab_url(indexer: &IndexerConfig, req: &IndexerSearchRequest) -> Result<String, String> {
    let mut u = Url::parse(&indexer.url).map_err(|e| format!("{}: {e}", indexer.name))?;
    if !indexer.api_key.is_empty() {
        set_query_param(&mut u, "apikey", &indexer.api_key);
    }
    let clean = clean_imdb_id(&req.imdb_id);
    let imdb_digits = if clean
        .as_bytes()
        .get(..2)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"tt"))
    {
        clean.get(2..).unwrap_or("")
    } else {
        clean
    };

    if req.media_type == "series" && !imdb_digits.is_empty() {
        set_query_param(&mut u, "t", "tvsearch");
        set_query_param(&mut u, "imdbid", &format!("tt{imdb_digits}"));
        if let Some(s) = req.season {
            set_query_param(&mut u, "season", &s.to_string());
        }
        if let Some(e) = req.episode {
            set_query_param(&mut u, "ep", &e.to_string());
        }
    } else if req.media_type == "movie" && !imdb_digits.is_empty() {
        set_query_param(&mut u, "t", "movie");
        set_query_param(&mut u, "imdbid", &format!("tt{imdb_digits}"));
    } else {
        set_query_param(&mut u, "t", "search");
        set_query_param(&mut u, "q", &text_query(req, true));
    }
    if !indexer.categories.is_empty() {
        set_query_param(&mut u, "cat", &indexer.categories);
    }
    Ok(u.to_string())
}

/// `textQuery`: the query plus `SxxEyy` for an episode (or the year, when `with_year`), each only
/// when the query does not already say it. Indexers match every word, so a repeated `S01E01` or
/// year finds nothing on many.
fn text_query(req: &IndexerSearchRequest, with_year: bool) -> String {
    let base = js_trim(if req.query.is_empty() {
        &req.title
    } else {
        &req.query
    });
    if req.media_type == "series"
        && let (Some(s), Some(e)) = (req.season, req.episode)
    {
        if find_sxxeyy(base.as_bytes()).is_some() {
            return base.to_owned();
        }
        return js_trim(&format!("{base} S{s:02}E{e:02}")).to_owned();
    }
    if with_year
        && let Some(y) = req.year.filter(|&y| y > 0)
        && !has_whole_number(base, &y.to_string())
    {
        return js_trim(&format!("{base} {y}")).to_owned();
    }
    base.to_owned()
}

/// `\b<digits>\b`.
fn has_whole_number(text: &str, digits: &str) -> bool {
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let bytes = text.as_bytes();
    text.match_indices(digits).any(|(i, m)| {
        (i == 0 || !word(bytes[i - 1])) && bytes.get(i + m.len()).is_none_or(|&b| !word(b))
    })
}

fn is_http_url_ci(s: &str) -> bool {
    s.as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"))
        || s.as_bytes()
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"https://"))
}

async fn query_torznab(
    indexer: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<Vec<Candidate>, String> {
    let url = build_nab_url(indexer, req)?;
    let res = http_fetch(
        &url,
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await
    .map_err(|e| e.message)?;
    if !(200..300).contains(&res.status) {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    }

    let mut out = Vec::new();
    for block in find_xml_blocks(&res.body, "item")
        .into_iter()
        .take(RAW_PER_INDEXER)
    {
        let title = xml_tag(block, "title");
        if title.is_empty() {
            continue;
        }
        let attrs = xml_attrs(block, "torznab");
        let link = xml_tag(block, "link");
        let enc_attrs = find_open_tags(block, "enclosure")
            .into_iter()
            .next()
            .map(parse_xml_attrs)
            .unwrap_or_default();
        let enc_url = enc_attrs
            .iter()
            .find(|(k, _)| k == "url")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        let enc_len = enc_attrs
            .iter()
            .find(|(k, _)| k == "length")
            .and_then(|(_, v)| v.parse::<u64>().ok())
            .unwrap_or(0);

        let mut raw_magnet = attrs.get("magneturl").cloned().unwrap_or_default();
        if raw_magnet.is_empty() && link.starts_with("magnet:") {
            raw_magnet = link.clone();
        }
        if raw_magnet.is_empty() && enc_url.starts_with("magnet:") {
            raw_magnet = enc_url.clone();
        }
        let info_hash = clean_info_hash(&[
            attrs.get("infohash").map(String::as_str).unwrap_or(""),
            &raw_magnet,
        ]);
        let fallback_url = if !enc_url.is_empty() { &enc_url } else { &link };
        let torrent_url = if raw_magnet.is_empty() && is_http_url_ci(fallback_url) {
            fallback_url.to_owned()
        } else {
            String::new()
        };
        if info_hash.is_empty() && torrent_url.is_empty() {
            continue;
        }
        let magnet = if !raw_magnet.is_empty() && !info_hash.is_empty() {
            raw_magnet
        } else if !info_hash.is_empty() {
            build_magnet(&info_hash, &title, &[])
        } else {
            String::new()
        };

        let size_bytes = attrs
            .get("size")
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > 0)
            .or_else(|| {
                xml_tag(block, "size")
                    .parse::<u64>()
                    .ok()
                    .filter(|&n| n > 0)
            })
            .or((enc_len > 0).then_some(enc_len))
            .unwrap_or_else(|| parse_size_bytes(&title));
        let seeders = attrs
            .get("seeders")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let id_key = if !info_hash.is_empty() {
            &info_hash
        } else if !magnet.is_empty() {
            &magnet
        } else {
            &torrent_url
        };

        out.push(Candidate {
            id: candidate_id_for("magnet", id_key),
            kind: "magnet".to_owned(),
            title,
            filename: String::new(),
            release_name: String::new(),
            info_hash,
            magnet,
            torrent_url,
            direct_url: String::new(),
            nzb_url: String::new(),
            file_idx: None,
            size_bytes,
            seeders,
            cached: false,
            cached_hint: false,
            cached_providers: Vec::new(),
            indexers: vec![indexer.name.clone()],
            provider_hint: String::new(),
            headers: Vec::new(),
        });
    }
    Ok(out)
}

async fn query_newznab(
    indexer: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<Vec<Candidate>, String> {
    let url = build_nab_url(indexer, req)?;
    let res = http_fetch(
        &url,
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await
    .map_err(|e| e.message)?;
    if !(200..300).contains(&res.status) {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    }

    let mut out = Vec::new();
    for block in find_xml_blocks(&res.body, "item")
        .into_iter()
        .take(RAW_PER_INDEXER)
    {
        let title = xml_tag(block, "title");
        if title.is_empty() {
            continue;
        }
        let attrs = xml_attrs(block, "newznab");
        let link = xml_tag(block, "link");
        let enc_attrs = find_open_tags(block, "enclosure")
            .into_iter()
            .next()
            .map(parse_xml_attrs)
            .unwrap_or_default();
        let enc_url = enc_attrs
            .iter()
            .find(|(k, _)| k == "url")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        let nzb_url = if !enc_url.is_empty() { enc_url } else { link };
        if !is_http_url_ci(&nzb_url) {
            continue;
        }
        let enc_len = enc_attrs
            .iter()
            .find(|(k, _)| k == "length")
            .and_then(|(_, v)| v.parse::<u64>().ok())
            .unwrap_or(0);
        let size_bytes = attrs
            .get("size")
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > 0)
            .or_else(|| {
                xml_tag(block, "size")
                    .parse::<u64>()
                    .ok()
                    .filter(|&n| n > 0)
            })
            .or((enc_len > 0).then_some(enc_len))
            .unwrap_or_else(|| parse_size_bytes(&title));
        let seeders = attrs
            .get("grabs")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        out.push(Candidate {
            id: candidate_id_for("nzb", &nzb_url),
            kind: "nzb".to_owned(),
            title,
            filename: String::new(),
            release_name: String::new(),
            info_hash: String::new(),
            magnet: String::new(),
            torrent_url: String::new(),
            nzb_url,
            direct_url: String::new(),
            file_idx: None,
            size_bytes,
            seeders,
            cached: false,
            cached_hint: false,
            cached_providers: Vec::new(),
            indexers: vec![indexer.name.clone()],
            provider_hint: String::new(),
            headers: Vec::new(),
        });
    }
    Ok(out)
}

async fn query_zilean(
    indexer: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<Vec<Candidate>, String> {
    let base = indexer.url.trim_end_matches('/');
    let mut u = Url::parse(&format!("{base}/dmm/filtered"))
        .map_err(|e| format!("{}: {e}", indexer.name))?;
    let imdb = clean_imdb_id(&req.imdb_id);
    if !imdb.is_empty() {
        set_query_param(&mut u, "ImdbId", imdb);
    }
    let q = if !req.query.is_empty() {
        &req.query
    } else {
        &req.title
    };
    if !q.is_empty() {
        set_query_param(&mut u, "Query", q);
    }
    if let Some(s) = req.season {
        set_query_param(&mut u, "Season", &s.to_string());
    }
    if let Some(e) = req.episode {
        set_query_param(&mut u, "Episode", &e.to_string());
    }

    let res = http_json(
        u.as_str(),
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await
    .map_err(|e| e.message)?;
    let Some(rows) = res.data.as_ref().and_then(Value::as_array) else {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    };
    if !(200..300).contains(&res.status) {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    }

    let mut out = Vec::new();
    for row in rows.iter().take(RAW_PER_INDEXER) {
        let info_hash = clean_info_hash(&[
            row.get("info_hash").and_then(Value::as_str).unwrap_or(""),
            row.get("infoHash").and_then(Value::as_str).unwrap_or(""),
        ]);
        if info_hash.is_empty() {
            continue;
        }
        let title = row
            .get("raw_title")
            .or_else(|| row.get("parsed_title"))
            .and_then(Value::as_str)
            .unwrap_or(&info_hash)
            .to_owned();
        let size_bytes = row
            .get("size")
            .and_then(Value::as_u64)
            .filter(|&n| n > 0)
            .unwrap_or_else(|| parse_size_bytes(&title));
        let magnet = build_magnet(&info_hash, &title, &[]);

        out.push(Candidate {
            id: candidate_id_for("magnet", &info_hash),
            kind: "magnet".to_owned(),
            title,
            filename: String::new(),
            release_name: String::new(),
            info_hash,
            magnet,
            torrent_url: String::new(),
            nzb_url: String::new(),
            direct_url: String::new(),
            file_idx: None,
            size_bytes,
            seeders: 0,
            cached: false,
            cached_hint: false,
            cached_providers: Vec::new(),
            indexers: vec![indexer.name.clone()],
            provider_hint: String::new(),
            headers: Vec::new(),
        });
    }
    Ok(out)
}

async fn query_nyaa(
    indexer: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<Vec<Candidate>, String> {
    let q = text_query(req, false);
    if q.is_empty() {
        return Ok(Vec::new());
    }
    let base = if indexer.url.is_empty() {
        "https://nyaa.si"
    } else {
        indexer.url.trim_end_matches('/')
    };
    let url = format!("{base}/?page=rss&c=1_2&f=0&q={}", encode_uri_component(&q));
    let res = http_fetch(
        &url,
        HttpFetchOptions {
            timeout_ms,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await
    .map_err(|e| e.message)?;
    if !(200..300).contains(&res.status) {
        return Err(format!("{}: HTTP {}", indexer.name, res.status));
    }

    let mut out = Vec::new();
    for block in find_xml_blocks(&res.body, "item")
        .into_iter()
        .take(RAW_PER_INDEXER)
    {
        let title = xml_tag(block, "title");
        let info_hash = clean_info_hash(&[&xml_tag(block, "nyaa:infoHash")]);
        if title.is_empty() || info_hash.is_empty() {
            continue;
        }
        let size_str = xml_tag(block, "nyaa:size");
        let size_bytes = parse_size_bytes(if size_str.is_empty() {
            &title
        } else {
            &size_str
        });
        let seeders = xml_tag(block, "nyaa:seeders").parse::<u64>().unwrap_or(0);
        let magnet = build_magnet(&info_hash, &title, &[]);

        out.push(Candidate {
            id: candidate_id_for("magnet", &info_hash),
            kind: "magnet".to_owned(),
            title,
            filename: String::new(),
            release_name: String::new(),
            info_hash,
            magnet,
            torrent_url: String::new(),
            nzb_url: String::new(),
            direct_url: String::new(),
            file_idx: None,
            size_bytes,
            seeders,
            cached: false,
            cached_hint: false,
            cached_providers: Vec::new(),
            indexers: vec![indexer.name.clone()],
            provider_hint: String::new(),
            headers: Vec::new(),
        });
    }
    Ok(out)
}

pub fn dedupe_candidates(list: Vec<Candidate>) -> Vec<Candidate> {
    let mut order: Vec<String> = Vec::new();
    let mut map: HashMap<String, Candidate> = HashMap::new();

    for mut item in list {
        item.file_idx = item.file_idx.filter(|&i| i != -1);
        let key = if !item.info_hash.is_empty() {
            let fidx = item
                .file_idx
                .filter(|&i| i >= 0)
                .map(|i| i.to_string())
                .unwrap_or_default();
            format!("ih:{}:{fidx}", item.info_hash)
        } else if !item.nzb_url.is_empty() {
            format!("nzb:{}", item.nzb_url)
        } else {
            let d = if !item.direct_url.is_empty() {
                &item.direct_url
            } else {
                &item.id
            };
            format!("url:{d}")
        };
        if let Some(prev) = map.get_mut(&key) {
            for src in item.indexers {
                if !prev.indexers.contains(&src) {
                    prev.indexers.push(src);
                }
            }
            if item.seeders > prev.seeders {
                prev.seeders = item.seeders;
            }
            if prev.size_bytes == 0 && item.size_bytes > 0 {
                prev.size_bytes = item.size_bytes;
            }
            if prev.filename.is_empty() && !item.filename.is_empty() {
                prev.filename = item.filename;
            }
            if item.cached {
                prev.cached = true;
            }
            if item.cached_hint {
                prev.cached_hint = true;
            }
            if prev.direct_url.is_empty() && !item.direct_url.is_empty() {
                prev.direct_url = item.direct_url;
            }
            if prev.headers.is_empty() && !item.headers.is_empty() {
                prev.headers = item.headers;
            }
        } else {
            order.push(key.clone());
            map.insert(key, item);
        }
    }

    order.into_iter().filter_map(|k| map.remove(&k)).collect()
}

/// `activeIndexers`.
pub fn active_indexers(indexers: &[IndexerConfig]) -> Vec<&IndexerConfig> {
    indexers
        .iter()
        .filter(|ix| {
            ix.enabled
                && matches!(
                    ix.indexer_type.as_str(),
                    "stremio" | "torznab" | "newznab" | "zilean" | "nyaa"
                )
        })
        .collect()
}

/// `indexerMatchSpec`.
pub fn indexer_match_spec(req: &IndexerSearchRequest) -> MatchSpec {
    let query = if req.query.is_empty() {
        &req.title
    } else {
        &req.query
    };
    build_match_spec(
        query,
        req.year,
        req.season,
        req.episode,
        !req.imdb_id.is_empty(),
    )
}

/// `searchIndexer`: one indexer's MAX_PER_INDEXER rows most relevant to `req`, in answer order
/// among equals.
pub async fn search_indexer(
    ix: &IndexerConfig,
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
    spec: &MatchSpec,
) -> Result<Vec<Candidate>, String> {
    let timeout_ms = if timeout_ms == 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        timeout_ms
    };
    let rows = match ix.indexer_type.as_str() {
        "stremio" => query_stremio(ix, req, timeout_ms, allow_private).await,
        "torznab" => query_torznab(ix, req, timeout_ms, allow_private).await,
        "newznab" => query_newznab(ix, req, timeout_ms, allow_private).await,
        "zilean" => query_zilean(ix, req, timeout_ms, allow_private).await,
        "nyaa" => query_nyaa(ix, req, timeout_ms, allow_private).await,
        _ => Err("Unsupported indexer type".to_owned()),
    }?;
    if rows.len() <= MAX_PER_INDEXER {
        return Ok(rows);
    }
    let mut ranked: Vec<(u32, Candidate)> = rows
        .into_iter()
        .map(|row| (match_relevance(&row, Some(spec)), row))
        .collect();
    ranked.sort_by_key(|a| std::cmp::Reverse(a.0));
    Ok(ranked
        .into_iter()
        .take(MAX_PER_INDEXER)
        .map(|(_, row)| row)
        .collect())
}

pub async fn search_indexers(
    indexers: &[IndexerConfig],
    req: &IndexerSearchRequest,
    timeout_ms: u64,
    allow_private: bool,
) -> IndexerSearchResult {
    let active = active_indexers(indexers);
    let spec = indexer_match_spec(req);
    let futures = active
        .iter()
        .map(|ix| search_indexer(ix, req, timeout_ms, allow_private, &spec));

    let settled = join_all(futures).await;
    let mut raw = Vec::new();
    let mut errors = Vec::new();
    for (ix, res) in active.into_iter().zip(settled) {
        match res {
            Ok(rows) => raw.extend(rows),
            Err(error) => errors.push(IndexerError {
                indexer: ix.name.clone(),
                indexer_type: ix.indexer_type.clone(),
                error,
            }),
        }
    }

    IndexerSearchResult {
        candidates: dedupe_candidates(raw),
        errors,
    }
}

pub async fn test_indexer(
    indexer: &IndexerConfig,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<TestResult, ExternalError> {
    let effective_timeout = if timeout_ms == 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        timeout_ms
    };
    let base = indexer.url.trim_end_matches('/');
    match indexer.indexer_type.as_str() {
        "stremio" => {
            let manifest_url = if base.ends_with("/manifest.json") {
                base.to_owned()
            } else {
                format!("{base}/manifest.json")
            };
            let res = http_json(
                &manifest_url,
                HttpFetchOptions {
                    timeout_ms: effective_timeout,
                    allow_private,
                    allow_lan: true,
                    ..Default::default()
                },
            )
            .await?;
            let name = res
                .data
                .as_ref()
                .and_then(|d| d.get("name"))
                .and_then(Value::as_str);
            let Some(name) = name.filter(|s| !s.is_empty()) else {
                return Err(ExternalError::bad_gateway(format!(
                    "Manifest check failed (HTTP {})",
                    res.status
                )));
            };
            if res.status != 200 {
                return Err(ExternalError::bad_gateway(format!(
                    "Manifest check failed (HTTP {})",
                    res.status
                )));
            }
            let ver = res
                .data
                .as_ref()
                .and_then(|d| d.get("version"))
                .and_then(Value::as_str)
                .unwrap_or("?");
            Ok(TestResult {
                ok: true,
                detail: format!("{name} v{ver}"),
            })
        }
        "torznab" | "newznab" => {
            let mut u =
                Url::parse(base).map_err(|_| ExternalError::bad_request("Invalid indexer URL"))?;
            set_query_param(&mut u, "t", "caps");
            if !indexer.api_key.is_empty() {
                set_query_param(&mut u, "apikey", &indexer.api_key);
            }
            let res = http_fetch(
                u.as_str(),
                HttpFetchOptions {
                    timeout_ms: effective_timeout,
                    allow_private,
                    allow_lan: true,
                    ..Default::default()
                },
            )
            .await?;
            if res.status != 200 || !res.body.to_ascii_lowercase().contains("<caps") {
                return Err(ExternalError::bad_gateway(format!(
                    "Caps check failed (HTTP {})",
                    res.status
                )));
            }
            Ok(TestResult {
                ok: true,
                detail: "Caps verified".to_owned(),
            })
        }
        "zilean" => {
            let res = http_fetch(
                &format!("{base}/healthchecks/ping"),
                HttpFetchOptions {
                    timeout_ms: effective_timeout,
                    allow_private,
                    allow_lan: true,
                    ..Default::default()
                },
            )
            .await?;
            if !(200..300).contains(&res.status) {
                return Err(ExternalError::bad_gateway(format!(
                    "Zilean ping failed (HTTP {})",
                    res.status
                )));
            }
            Ok(TestResult {
                ok: true,
                detail: "Zilean reachable".to_owned(),
            })
        }
        "nyaa" => {
            let url_base = if base.is_empty() {
                "https://nyaa.si"
            } else {
                base
            };
            let res = http_fetch(
                &format!("{url_base}/?page=rss&q=test"),
                HttpFetchOptions {
                    timeout_ms: effective_timeout,
                    allow_private,
                    allow_lan: true,
                    ..Default::default()
                },
            )
            .await?;
            if !(200..300).contains(&res.status) {
                return Err(ExternalError::bad_gateway(format!(
                    "Nyaa RSS failed (HTTP {})",
                    res.status
                )));
            }
            Ok(TestResult {
                ok: true,
                detail: "Nyaa RSS reachable".to_owned(),
            })
        }
        _ => Err(ExternalError::bad_request("Unsupported indexer type")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    async fn spawn_mock_server<F, Fut>(handler: F) -> (u16, tokio::task::JoinHandle<()>)
    where
        F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let port = listener.local_addr().expect("addr").port();
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let h = Arc::clone(&handler);
                        async move { Ok::<_, std::convert::Infallible>(h(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, handle)
    }

    /// `Weeds S01E01` is sent once: a query that already names the episode gets no second tag.
    #[test]
    fn text_query_never_repeats_the_episode_or_year() {
        let ep = IndexerSearchRequest {
            media_type: "series".to_owned(),
            query: "Weeds S01E01".to_owned(),
            season: Some(1),
            episode: Some(1),
            ..Default::default()
        };
        assert_eq!(text_query(&ep, true), "Weeds S01E01");
        let year = IndexerSearchRequest {
            media_type: "movie".to_owned(),
            query: "Weeds 2005".to_owned(),
            year: Some(2005),
            ..Default::default()
        };
        assert_eq!(text_query(&year, true), "Weeds 2005");
    }

    #[test]
    fn xml_decoder_and_attribute_order() {
        let block = r#"
          <item>
            <title><![CDATA[Film &amp; Beyond &#39;2024&#x21; — 日本語]]></title>
            <torznab:attr value="42" name="seeders" />
            <torznab:attr name='size' value='1073741824'/>
          </item>
        "#;
        assert_eq!(xml_tag(block, "title"), "Film & Beyond '2024! — 日本語");
        let attrs = xml_attrs(block, "torznab");
        assert_eq!(attrs.get("seeders").map(String::as_str), Some("42"));
        assert_eq!(attrs.get("size").map(String::as_str), Some("1073741824"));
    }

    #[tokio::test]
    async fn all_five_indexers_fanout_dedupe_and_partial_failure() {
        let ih_shared = "1111111111111111111111111111111111111111";
        let ih_zilean = "2222222222222222222222222222222222222222";
        let ih_nyaa = "3333333333333333333333333333333333333333";

        let (port, handle) = spawn_mock_server(move |req| {
            let path = req.uri().path().to_owned();
            let query = req.uri().query().unwrap_or("").to_owned();
            async move {
                match path.as_str() {
                    "/stremio/stream/movie/tt0133093.json" => {
                        let body = serde_json::json!({
                            "streams": [
                                {
                                    "name": "Torrentio\n⚡ 1080p",
                                    "title": "The.Matrix.1999.1080p.BluRay\n👤 12 💾 2.0 GB",
                                    "infoHash": ih_shared,
                                    "fileIdx": 0
                                },
                                {
                                    "name": "Direct CDN",
                                    "title": "Direct.1080p.mkv ⚡",
                                    "url": "https://cdn.example.com/movie.mkv"
                                }
                            ]
                        });
                        Response::new(Full::new(Bytes::from(body.to_string())))
                    }
                    "/torznab" => {
                        let xml = format!(
                            r#"<rss><channel><item>
                                <title>The.Matrix.1999.1080p.BluRay</title>
                                <torznab:attr name="infohash" value="{ih_shared}"/>
                                <torznab:attr name="seeders" value="99"/>
                                <torznab:attr name="size" value="2147483648"/>
                            </item></channel></rss>"#
                        );
                        Response::new(Full::new(Bytes::from(xml)))
                    }
                    "/newznab" => {
                        let xml = r#"<rss><channel><item>
                                <title>The.Matrix.1999.2160p.REMUX</title>
                                <enclosure url="http://127.0.0.1/nzb/1.nzb" length="5000000000"/>
                                <newznab:attr name="grabs" value="77"/>
                            </item></channel></rss>"#
                            .to_owned();
                        Response::new(Full::new(Bytes::from(xml)))
                    }
                    "/zilean/dmm/filtered" => {
                        let body = serde_json::json!([{
                            "info_hash": ih_zilean,
                            "raw_title": "The.Matrix.1999.720p.WEB-DL",
                            "size": 1_000_000_000u64
                        }]);
                        Response::new(Full::new(Bytes::from(body.to_string())))
                    }
                    "/nyaa/" => {
                        let _ = query;
                        let xml = format!(
                            r#"<rss><channel><item>
                                <title>[Subs] Matrix.1999.1080p</title>
                                <nyaa:infoHash>{ih_nyaa}</nyaa:infoHash>
                                <nyaa:size>1.5 GiB</nyaa:size>
                                <nyaa:seeders>33</nyaa:seeders>
                            </item></channel></rss>"#
                        );
                        Response::new(Full::new(Bytes::from(xml)))
                    }
                    "/broken" => Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(Full::new(Bytes::from_static(b"fail")))
                        .expect("response"),
                    _ => Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::new()))
                        .expect("response"),
                }
            }
        })
        .await;

        let mk = |id: &str, t: &str, name: &str, url: String| IndexerConfig {
            id: id.to_owned(),
            indexer_type: t.to_owned(),
            preset: String::new(),
            name: name.to_owned(),
            enabled: true,
            priority: 0,
            url,
            api_key: String::new(),
            categories: String::new(),
        };

        let indexers = vec![
            mk(
                "1",
                "stremio",
                "Stremio",
                format!("http://127.0.0.1:{port}/stremio/manifest.json"),
            ),
            mk(
                "2",
                "torznab",
                "Torznab",
                format!("http://127.0.0.1:{port}/torznab"),
            ),
            mk(
                "3",
                "newznab",
                "Newznab",
                format!("http://127.0.0.1:{port}/newznab"),
            ),
            mk(
                "4",
                "zilean",
                "Zilean",
                format!("http://127.0.0.1:{port}/zilean"),
            ),
            mk("5", "nyaa", "Nyaa", format!("http://127.0.0.1:{port}/nyaa")),
            mk(
                "6",
                "zilean",
                "BrokenZilean",
                format!("http://127.0.0.1:{port}/broken"),
            ),
        ];

        let req = IndexerSearchRequest {
            imdb_id: "imdb:tt0133093".to_owned(),
            media_type: "movie".to_owned(),
            title: "The Matrix".to_owned(),
            query: "The Matrix".to_owned(),
            year: Some(1999),
            season: None,
            episode: None,
        };

        let res = tokio::time::timeout(TEST_TIMEOUT, search_indexers(&indexers, &req, 5_000, true))
            .await
            .expect("search timeout");

        assert_eq!(res.errors.len(), 1);
        assert_eq!(res.errors[0].indexer, "BrokenZilean");
        // Note: Stremio had fileIdx=0 for ih_shared while Torznab had fileIdx=None -> distinct dedupe keys!
        // Plus direct, newznab, zilean, nyaa = 6 candidates; if both had same fileIdx they merge.
        assert_eq!(res.candidates.len(), 6);
        assert!(
            res.candidates
                .iter()
                .any(|c| c.kind == "nzb" && c.seeders == 77)
        );
        assert!(
            res.candidates
                .iter()
                .any(|c| c.kind == "direct" && c.cached)
        );
        assert!(res.candidates.iter().any(|c| c.info_hash == ih_zilean));
        assert!(
            res.candidates
                .iter()
                .any(|c| c.info_hash == ih_nyaa && c.seeders == 33)
        );

        // Now verify dedupe merges when fileIdx matches (both None)
        let dup_res = tokio::time::timeout(
            TEST_TIMEOUT,
            search_indexers(
                &[
                    mk(
                        "a",
                        "torznab",
                        "T1",
                        format!("http://127.0.0.1:{port}/torznab"),
                    ),
                    mk(
                        "b",
                        "torznab",
                        "T2",
                        format!("http://127.0.0.1:{port}/torznab"),
                    ),
                ],
                &req,
                5_000,
                true,
            ),
        )
        .await
        .expect("dup timeout");
        assert_eq!(dup_res.candidates.len(), 1);
        assert_eq!(dup_res.candidates[0].indexers, vec!["T1", "T2"]);
        assert_eq!(dup_res.candidates[0].seeders, 99);

        handle.abort();
    }

    #[tokio::test]
    async fn test_indexer_all_types() {
        let (port, handle) = spawn_mock_server(move |req| {
            let path = req.uri().path().to_owned();
            let query = req.uri().query().unwrap_or("").to_owned();
            async move {
                match path.as_str() {
                    "/stremio/manifest.json" => Response::new(Full::new(Bytes::from(
                        r#"{"name":"MockStremio","version":"1.2.3"}"#,
                    ))),
                    "/nab" if query.contains("t=caps") => {
                        Response::new(Full::new(Bytes::from("<caps><server/></caps>")))
                    }
                    "/zilean/healthchecks/ping" => Response::new(Full::new(Bytes::from("pong"))),
                    "/nyaa/" if query.contains("page=rss") => {
                        Response::new(Full::new(Bytes::from("<rss/>")))
                    }
                    _ => Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::new()))
                        .expect("response"),
                }
            }
        })
        .await;

        let mk = |t: &str, url: String| IndexerConfig {
            id: "id".to_owned(),
            indexer_type: t.to_owned(),
            preset: String::new(),
            name: t.to_owned(),
            enabled: true,
            priority: 0,
            url,
            api_key: "key".to_owned(),
            categories: String::new(),
        };

        let r1 = tokio::time::timeout(
            TEST_TIMEOUT,
            test_indexer(
                &mk("stremio", format!("http://127.0.0.1:{port}/stremio")),
                5_000,
                true,
            ),
        )
        .await
        .expect("timeout")
        .expect("stremio test");
        assert_eq!(r1.detail, "MockStremio v1.2.3");

        let r2 = tokio::time::timeout(
            TEST_TIMEOUT,
            test_indexer(
                &mk("torznab", format!("http://127.0.0.1:{port}/nab")),
                5_000,
                true,
            ),
        )
        .await
        .expect("timeout")
        .expect("torznab test");
        assert_eq!(r2.detail, "Caps verified");

        let r3 = tokio::time::timeout(
            TEST_TIMEOUT,
            test_indexer(
                &mk("newznab", format!("http://127.0.0.1:{port}/nab")),
                5_000,
                true,
            ),
        )
        .await
        .expect("timeout")
        .expect("newznab test");
        assert_eq!(r3.detail, "Caps verified");

        let r4 = tokio::time::timeout(
            TEST_TIMEOUT,
            test_indexer(
                &mk("zilean", format!("http://127.0.0.1:{port}/zilean")),
                5_000,
                true,
            ),
        )
        .await
        .expect("timeout")
        .expect("zilean test");
        assert_eq!(r4.detail, "Zilean reachable");

        let r5 = tokio::time::timeout(
            TEST_TIMEOUT,
            test_indexer(
                &mk("nyaa", format!("http://127.0.0.1:{port}/nyaa")),
                5_000,
                true,
            ),
        )
        .await
        .expect("timeout")
        .expect("nyaa test");
        assert_eq!(r5.detail, "Nyaa RSS reachable");

        handle.abort();
    }
}
