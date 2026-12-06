//! Release title parser, magnet/infohash normalizer, and deterministic candidate ranker
//! (`src/external/release-parser.js`).
//!
//! Pure safe Rust with deterministic byte/word-boundary scanners (no `regex` crate, no direct
//! byte-range slicing on `str`/`String`).

use icu_collator::CollatorBorrowed;
use icu_collator::options::CollatorOptions;
use serde::{Deserialize, Serialize};

use crate::protocol::{encode_uri_component, js_trim};

use super::js_float;

const BASE32_ALPHA: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct RankingConfig {
    pub max_resolution: String,
    pub prefer_cached: bool,
    pub prefer_hdr: bool,
    pub prefer_remux: bool,
    #[serde(with = "js_float")]
    pub max_size_gb: f64,
    #[serde(with = "js_float")]
    pub min_size_mb: f64,
    pub exclude_cam: bool,
    pub exclude_3d: bool,
    pub preferred_terms: Vec<String>,
    pub excluded_terms: Vec<String>,
}

impl Default for RankingConfig {
    fn default() -> Self {
        Self {
            max_resolution: "2160p".to_owned(),
            prefer_cached: true,
            prefer_hdr: true,
            prefer_remux: false,
            max_size_gb: 0.0,
            min_size_mb: 0.0,
            exclude_cam: true,
            exclude_3d: true,
            preferred_terms: Vec::new(),
            excluded_terms: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedRelease {
    pub resolution: String,
    pub codec: String,
    pub hdr: String,
    pub source: String,
    pub audio: String,
    pub channels: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub year: Option<u32>,
    pub group: String,
    pub is_sample: bool,
    #[serde(rename = "is3d")]
    pub is_3d: bool,
    pub is_cam: bool,
    pub badges: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScoreBreakdownItem {
    pub label: String,
    pub points: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScoreResult {
    pub score: i64,
    pub rejected: bool,
    pub rejected_reason: String,
    pub breakdown: Vec<ScoreBreakdownItem>,
    pub parsed: ParsedRelease,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Candidate {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub filename: String,
    pub info_hash: String,
    #[serde(default)]
    pub magnet: String,
    #[serde(default)]
    pub direct_url: String,
    #[serde(default)]
    pub torrent_url: String,
    #[serde(default)]
    pub nzb_url: String,
    pub file_idx: Option<i64>,
    pub size_bytes: u64,
    pub seeders: u64,
    pub cached: bool,
    pub cached_hint: bool,
    #[serde(default)]
    pub cached_providers: Vec<String>,
    #[serde(default)]
    pub indexers: Vec<String>,
    #[serde(default)]
    pub provider_hint: String,
    /// The sanitized request headers that the upstream of `direct_url` needs (`headers`). A public candidate
    /// never carries them.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "proxy_headers_object"
    )]
    pub headers: Vec<(String, String)>,
}

/// A header list as the reference's JSON shape: an object from name to value, in the list's order.
mod proxy_headers_object {
    use std::fmt;

    use serde::de::{Deserializer, MapAccess, Visitor};
    use serde::ser::{SerializeMap, Serializer};

    pub fn serialize<S: Serializer>(
        headers: &[(String, String)],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(headers.len()))?;
        for (name, value) in headers {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<(String, String)>, D::Error> {
        struct Headers;
        impl<'de> Visitor<'de> for Headers {
            type Value = Vec<(String, String)>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object from header name to header value")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(entry) = map.next_entry::<String, String>()? {
                    out.push(entry);
                }
                Ok(out)
            }
        }
        deserializer.deserialize_map(Headers)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RankedCandidate {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub filename: String,
    pub info_hash: String,
    pub magnet: String,
    pub direct_url: String,
    pub torrent_url: String,
    pub nzb_url: String,
    pub file_idx: Option<i64>,
    pub size_bytes: u64,
    pub seeders: u64,
    pub cached: bool,
    pub cached_hint: bool,
    pub cached_providers: Vec<String>,
    pub indexers: Vec<String>,
    pub provider_hint: String,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "proxy_headers_object"
    )]
    pub headers: Vec<(String, String)>,
    pub parsed: ParsedRelease,
    pub badges: Vec<String>,
    pub score: i64,
    pub rejected: bool,
    pub rejected_reason: String,
    pub score_breakdown: Vec<ScoreBreakdownItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicCandidate {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub filename: String,
    pub info_hash: String,
    pub file_idx: Option<i64>,
    pub size_bytes: u64,
    pub seeders: u64,
    pub cached: bool,
    pub cached_hint: bool,
    pub cached_providers: Vec<String>,
    pub indexers: Vec<String>,
    pub provider_hint: String,
    pub parsed: ParsedRelease,
    pub badges: Vec<String>,
    pub score: i64,
    pub rejected: bool,
    pub rejected_reason: String,
    pub score_breakdown: Vec<ScoreBreakdownItem>,
}

impl RankedCandidate {
    pub fn to_public(&self) -> PublicCandidate {
        PublicCandidate {
            id: self.id.clone(),
            kind: self.kind.clone(),
            title: self.title.clone(),
            filename: self.filename.clone(),
            info_hash: self.info_hash.clone(),
            file_idx: self.file_idx,
            size_bytes: self.size_bytes,
            seeders: self.seeders,
            cached: self.cached,
            cached_hint: self.cached_hint,
            cached_providers: self.cached_providers.clone(),
            indexers: self.indexers.clone(),
            provider_hint: self.provider_hint.clone(),
            parsed: self.parsed.clone(),
            badges: self.badges.clone(),
            score: self.score,
            rejected: self.rejected,
            rejected_reason: self.rejected_reason.clone(),
            score_breakdown: self.score_breakdown.clone(),
        }
    }
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_base32_byte(b: u8) -> bool {
    matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7')
}

pub fn base32_to_hex(raw: &str) -> String {
    let upper = raw.to_ascii_uppercase();
    let trimmed = upper.trim_end_matches('=');
    let bytes = trimmed.as_bytes();
    if bytes.len() != 32 || !bytes.iter().all(|b| is_base32_byte(*b)) {
        return String::new();
    }
    let mut bits: u32 = 0;
    let mut value: u32 = 0;
    let mut out = String::with_capacity(40);
    for &b in bytes {
        let Some(idx) = BASE32_ALPHA.iter().position(|x| *x == b) else {
            return String::new();
        };
        value = (value << 5) | (idx as u32);
        bits += 5;
        while bits >= 8 {
            bits -= 8;
            let byte = ((value >> bits) & 0xff) as u8;
            out.push_str(&format!("{byte:02x}"));
        }
    }
    if out.len() == 40 { out } else { String::new() }
}

pub fn extract_info_hash(input: &str) -> String {
    let trimmed = js_trim(input);
    if trimmed.is_empty() {
        return String::new();
    }
    let bytes = trimmed.as_bytes();
    if bytes.len() == 40 && bytes.iter().all(|b| b.is_ascii_hexdigit()) {
        return trimmed.to_ascii_lowercase();
    }
    if bytes.len() == 32 && bytes.iter().all(|b| is_base32_byte(*b)) {
        return base32_to_hex(trimmed);
    }
    let start_ok = |idx: usize| {
        idx == 0
            || bytes.get(idx - 1).is_some_and(|b| {
                matches!(b, b'?' | b'&' | b'#' | b':' | b' ' | b'\t' | b'\r' | b'\n')
            })
    };
    let end_ok = |end: usize| {
        bytes
            .get(end)
            .is_none_or(|b| matches!(b, b'&' | b'#' | b' ' | b'\t' | b'\r' | b'\n'))
    };
    let mut i = 0;
    while i + 5 <= bytes.len() {
        if start_ok(i)
            && let Some(slice) = bytes.get(i..i + 5)
            && slice.eq_ignore_ascii_case(b"btih:")
        {
            let pos = i + 5;
            if let Some(hex40) = bytes.get(pos..pos + 40)
                && hex40.iter().all(|b| b.is_ascii_hexdigit())
                && end_ok(pos + 40)
            {
                return String::from_utf8_lossy(hex40).to_ascii_lowercase();
            }
            if let Some(b32) = bytes.get(pos..pos + 32)
                && b32.iter().all(|b| is_base32_byte(*b))
                && end_ok(pos + 32)
            {
                return base32_to_hex(&String::from_utf8_lossy(b32));
            }
        }
        i += 1;
    }
    String::new()
}

pub fn build_magnet(info_hash: &str, title: &str, trackers: &[String]) -> String {
    let hash = extract_info_hash(info_hash);
    if hash.is_empty() {
        return String::new();
    }
    let mut uri = format!("magnet:?xt=urn:btih:{hash}");
    let clean_title = js_trim(title);
    if !clean_title.is_empty() {
        uri.push_str("&dn=");
        uri.push_str(&encode_uri_component(clean_title));
    }
    let mut seen: Vec<String> = Vec::new();
    for tr in trackers {
        let trimmed = js_trim(tr);
        let without_prefix = if trimmed
            .as_bytes()
            .get(..8)
            .is_some_and(|b| b.eq_ignore_ascii_case(b"tracker:"))
        {
            trimmed.get(8..).unwrap_or("")
        } else {
            trimmed
        };
        let cleaned = js_trim(without_prefix);
        if cleaned.is_empty() || seen.iter().any(|s| s == cleaned) {
            continue;
        }
        seen.push(cleaned.to_owned());
        uri.push_str("&tr=");
        uri.push_str(&encode_uri_component(cleaned));
    }
    uri
}

pub fn parse_size_bytes(text: &str) -> u64 {
    let bytes = text.as_bytes();
    let units: [(&[u8], f64); 8] = [
        (b"tib", 1024.0 * 1024.0 * 1024.0 * 1024.0),
        (b"tb", 1024.0 * 1024.0 * 1024.0 * 1024.0),
        (b"gib", 1024.0 * 1024.0 * 1024.0),
        (b"gb", 1024.0 * 1024.0 * 1024.0),
        (b"mib", 1024.0 * 1024.0),
        (b"mb", 1024.0 * 1024.0),
        (b"kib", 1024.0),
        (b"kb", 1024.0),
    ];
    let mut i = 0;
    while i < bytes.len() {
        if !bytes[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'.' && bytes[i + 1].is_ascii_digit() {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
        let num_end = i;
        let mut ws = i;
        while ws < bytes.len() && bytes[ws].is_ascii_whitespace() {
            ws += 1;
        }
        let mut matched_mult: Option<(usize, f64)> = None;
        for &(unit, mult) in &units {
            let end = ws + unit.len();
            if let Some(cand) = bytes.get(ws..end)
                && cand.eq_ignore_ascii_case(unit)
                && (end == bytes.len() || !is_word_byte(bytes[end]))
            {
                matched_mult = Some((end, mult));
                break;
            }
        }
        if let Some((_, mult)) = matched_mult {
            let num_str = String::from_utf8_lossy(bytes.get(num_start..num_end).unwrap_or(&[]));
            if let Ok(val) = num_str.parse::<f64>()
                && val.is_finite()
                && val > 0.0
            {
                return (val * mult).round() as u64;
            }
            return 0;
        }
    }
    0
}

fn has_word(bytes: &[u8], pat: &[u8]) -> bool {
    if pat.is_empty() || bytes.len() < pat.len() {
        return false;
    }
    for idx in 0..=bytes.len() - pat.len() {
        let lead_ok = idx == 0 || !is_word_byte(bytes[idx - 1]);
        if !lead_ok {
            continue;
        }
        let end = idx + pat.len();
        let trail_ok = end == bytes.len() || !is_word_byte(bytes[end]);
        if trail_ok
            && bytes
                .get(idx..end)
                .is_some_and(|s| s.eq_ignore_ascii_case(pat))
        {
            return true;
        }
    }
    false
}

fn has_any_word(bytes: &[u8], pats: &[&[u8]]) -> bool {
    pats.iter().any(|p| has_word(bytes, p))
}

fn has_leading_word(bytes: &[u8], pat: &[u8]) -> bool {
    if pat.is_empty() || bytes.len() < pat.len() {
        return false;
    }
    for idx in 0..=bytes.len() - pat.len() {
        let lead_ok = idx == 0 || !is_word_byte(bytes[idx - 1]);
        if !lead_ok {
            continue;
        }
        if bytes
            .get(idx..idx + pat.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(pat))
        {
            return true;
        }
    }
    false
}

fn detect_resolution(bytes: &[u8]) -> &'static str {
    if has_any_word(bytes, &[b"2160p", b"4k", b"uhd"]) {
        "2160p"
    } else if has_any_word(bytes, &[b"1080p", b"1080i", b"fhd"]) {
        "1080p"
    } else if has_word(bytes, b"720p") {
        "720p"
    } else if has_any_word(bytes, &[b"480p", b"576p", b"sd"]) {
        "480p"
    } else {
        ""
    }
}

fn detect_codec(bytes: &[u8]) -> &'static str {
    if has_word(bytes, b"av1") {
        "AV1"
    } else if has_any_word(bytes, &[b"hevc", b"x265", b"h265", b"h.265"]) {
        "HEVC"
    } else if has_any_word(bytes, &[b"avc", b"x264", b"h264", b"h.264"]) {
        "H264"
    } else if has_any_word(bytes, &[b"vc1", b"vc-1"]) {
        "VC1"
    } else if has_any_word(bytes, &[b"xvid", b"divx", b"mpeg4"]) {
        "MPEG4"
    } else {
        ""
    }
}

fn detect_hdr(bytes: &[u8]) -> &'static str {
    if has_any_word(bytes, &[b"dolby.vision", b"dolby vision", b"dovi", b"dv"]) {
        "DV"
    } else if has_leading_word(bytes, b"hdr10+") {
        "HDR10+"
    } else if has_any_word(bytes, &[b"hdr10", b"hdr"]) {
        "HDR10"
    } else if has_word(bytes, b"hlg") {
        "HLG"
    } else {
        ""
    }
}

fn detect_source(bytes: &[u8]) -> &'static str {
    if has_any_word(
        bytes,
        &[
            b"cam",
            b"hdcam",
            b"ts",
            b"telesync",
            b"hdts",
            b"tc",
            b"telecine",
            b"scr",
            b"screener",
            b"r5",
        ],
    ) {
        "CAM"
    } else if has_word(bytes, b"remux") {
        "Remux"
    } else if has_any_word(
        bytes,
        &[b"blu-ray", b"bluray", b"bdrip", b"brrip", b"bdremux"],
    ) {
        "BluRay"
    } else if has_any_word(bytes, &[b"web-dl", b"webdl"]) {
        "WEB-DL"
    } else if has_any_word(bytes, &[b"web-rip", b"webrip", b"web"]) {
        "WEBRip"
    } else if has_word(bytes, b"hdtv") {
        "HDTV"
    } else if has_any_word(bytes, &[b"dvd", b"dvdrip"]) {
        "DVDRip"
    } else {
        ""
    }
}

fn detect_audio(bytes: &[u8]) -> &'static str {
    if has_word(bytes, b"atmos") {
        "Atmos"
    } else if has_word(bytes, b"truehd") {
        "TrueHD"
    } else if has_any_word(
        bytes,
        &[
            b"dts-hd.ma",
            b"dts-hd ma",
            b"dts-hdma",
            b"dts-hd",
            b"dtshd.ma",
            b"dtshdma",
            b"dtshd",
        ],
    ) {
        "DTS-HD"
    } else if has_any_word(bytes, &[b"dts-x", b"dtsx", b"dts"]) {
        "DTS"
    } else if has_any_word(bytes, &[b"ddp", b"e-ac-3", b"e-ac3", b"eac-3", b"eac3"])
        || has_leading_word(bytes, b"dd+")
    {
        "EAC3"
    } else if has_word(bytes, b"flac") {
        "FLAC"
    } else if has_any_word(bytes, &[b"dd5.1", b"ac-3", b"ac3"]) {
        "AC3"
    } else if has_word(bytes, b"aac") {
        "AAC"
    } else {
        ""
    }
}

fn detect_channels(bytes: &[u8]) -> &'static str {
    if has_word(bytes, b"7.1") {
        "7.1"
    } else if has_word(bytes, b"5.1") {
        "5.1"
    } else if has_word(bytes, b"2.0") {
        "2.0"
    } else {
        ""
    }
}

fn parse_u32_bytes(slice: &[u8]) -> Option<u32> {
    std::str::from_utf8(slice).ok()?.parse::<u32>().ok()
}

fn detect_season_episode(bytes: &[u8]) -> (Option<u32>, Option<u32>) {
    // 1) \bS(\d{1,2})E(\d{1,3})\b
    for idx in 0..bytes.len() {
        if (idx == 0 || !is_word_byte(bytes[idx - 1])) && matches!(bytes[idx], b's' | b'S') {
            let mut p = idx + 1;
            let s_start = p;
            while p < bytes.len() && p - s_start < 2 && bytes[p].is_ascii_digit() {
                p += 1;
            }
            if p > s_start && p < bytes.len() && matches!(bytes[p], b'e' | b'E') {
                p += 1;
                let e_start = p;
                while p < bytes.len() && p - e_start < 3 && bytes[p].is_ascii_digit() {
                    p += 1;
                }
                if p > e_start
                    && (p == bytes.len() || !is_word_byte(bytes[p]))
                    && let (Some(s), Some(e)) = (
                        parse_u32_bytes(bytes.get(s_start..p.min(s_start + 2)).unwrap_or(&[])),
                        parse_u32_bytes(bytes.get(e_start..p).unwrap_or(&[])),
                    )
                {
                    let _ = s;
                    if let Some(s_val) =
                        parse_u32_bytes(bytes.get(s_start..e_start - 1).unwrap_or(&[]))
                    {
                        return (Some(s_val), Some(e));
                    }
                }
            }
        }
    }

    // 2) \b(\d{1,2})x(\d{1,3})\b
    for idx in 0..bytes.len() {
        if (idx == 0 || !is_word_byte(bytes[idx - 1])) && bytes[idx].is_ascii_digit() {
            let mut p = idx;
            let s_start = p;
            while p < bytes.len() && p - s_start < 2 && bytes[p].is_ascii_digit() {
                p += 1;
            }
            if p > s_start && p < bytes.len() && matches!(bytes[p], b'x' | b'X') {
                let s_end = p;
                p += 1;
                let e_start = p;
                while p < bytes.len() && p - e_start < 3 && bytes[p].is_ascii_digit() {
                    p += 1;
                }
                if p > e_start
                    && (p == bytes.len() || !is_word_byte(bytes[p]))
                    && let (Some(s), Some(e)) = (
                        parse_u32_bytes(bytes.get(s_start..s_end).unwrap_or(&[])),
                        parse_u32_bytes(bytes.get(e_start..p).unwrap_or(&[])),
                    )
                {
                    return (Some(s), Some(e));
                }
            }
        }
    }

    // 3) \b(?:Season\s*|S)(\d{1,2})\b
    for idx in 0..bytes.len() {
        if idx > 0 && is_word_byte(bytes[idx - 1]) {
            continue;
        }
        let mut p = idx;
        if bytes
            .get(p..p + 6)
            .is_some_and(|s| s.eq_ignore_ascii_case(b"season"))
        {
            p += 6;
            while p < bytes.len() && bytes[p].is_ascii_whitespace() {
                p += 1;
            }
        } else if matches!(bytes[p], b's' | b'S') {
            p += 1;
        } else {
            continue;
        }
        let d_start = p;
        while p < bytes.len() && p - d_start < 2 && bytes[p].is_ascii_digit() {
            p += 1;
        }
        if p > d_start
            && (p == bytes.len() || !is_word_byte(bytes[p]))
            && let Some(s) = parse_u32_bytes(bytes.get(d_start..p).unwrap_or(&[]))
        {
            return (Some(s), None);
        }
    }

    (None, None)
}

fn detect_year(bytes: &[u8]) -> Option<u32> {
    if bytes.len() < 4 {
        return None;
    }
    for idx in 0..=bytes.len() - 4 {
        let lead_ok = idx == 0 || !is_word_byte(bytes[idx - 1]);
        let trail_ok = idx + 4 == bytes.len() || !is_word_byte(bytes[idx + 4]);
        if !lead_ok || !trail_ok {
            continue;
        }
        if let Some(chunk) = bytes.get(idx..idx + 4)
            && chunk.iter().all(|b| b.is_ascii_digit())
            && ((chunk[0] == b'1' && chunk[1] == b'9') || (chunk[0] == b'2' && chunk[1] == b'0'))
        {
            return parse_u32_bytes(chunk);
        }
    }
    None
}

fn detect_release_group(raw: &str) -> String {
    let trimmed = js_trim(raw);
    let mut clean = trimmed;
    for ext in [".mkv", ".mp4", ".avi", ".mov", ".m4v", ".webm", ".ts"] {
        if let Some(prefix_len) = clean.len().checked_sub(ext.len())
            && let Some(tail) = clean.get(prefix_len..)
            && tail.eq_ignore_ascii_case(ext)
        {
            clean = js_trim(clean.get(..prefix_len).unwrap_or(""));
            break;
        }
    }
    if clean.ends_with(']')
        && let Some(open) = clean.rfind('[')
        && !clean
            .get(open + 1..clean.len() - 1)
            .unwrap_or("")
            .contains(']')
    {
        clean = clean.get(..open).unwrap_or("");
    }
    let Some((_, group)) = clean.rsplit_once('-') else {
        return String::new();
    };
    let gb = group.as_bytes();
    if (2..=20).contains(&gb.len()) && gb.iter().all(|b| b.is_ascii_alphanumeric()) {
        group.to_owned()
    } else {
        String::new()
    }
}

pub fn parse_release(title: &str, extra: &str) -> ParsedRelease {
    let combined = format!("{title} {extra}");
    let text = js_trim(&combined);
    let bytes = text.as_bytes();

    let resolution = detect_resolution(bytes).to_owned();
    let codec = detect_codec(bytes).to_owned();
    let hdr = detect_hdr(bytes).to_owned();
    let source = detect_source(bytes).to_owned();
    let audio = detect_audio(bytes).to_owned();
    let channels = detect_channels(bytes).to_owned();
    let (season, episode) = detect_season_episode(bytes);
    let year = detect_year(bytes);
    let is_sample = has_word(bytes, b"sample");
    let is_3d = has_any_word(bytes, &[b"3d", b"hsbs", b"sbs", b"hou"]);
    let is_cam = source == "CAM";
    let group = detect_release_group(title);

    let badges: Vec<String> = [&resolution, &hdr, &source, &codec, &audio, &channels]
        .into_iter()
        .filter(|s| !s.is_empty())
        .map(|s| (*s).to_owned())
        .collect();

    ParsedRelease {
        resolution,
        codec,
        hdr,
        source,
        audio,
        channels,
        season,
        episode,
        year,
        group,
        is_sample,
        is_3d,
        is_cam,
        badges,
    }
}

fn contains_any_term(haystack_lower: &str, terms: &[String]) -> bool {
    terms.iter().any(|t| {
        let needle = js_trim(t).to_lowercase();
        !needle.is_empty() && haystack_lower.contains(&needle)
    })
}

fn res_rank(res: &str) -> i64 {
    match res {
        "2160p" => 4,
        "1080p" => 3,
        "720p" => 2,
        "480p" => 1,
        _ => 0,
    }
}

fn source_rank(source: &str) -> i64 {
    match source {
        "Remux" => 6,
        "BluRay" => 5,
        "WEB-DL" => 4,
        "WEBRip" => 3,
        "HDTV" => 2,
        "DVDRip" => 1,
        "CAM" => -4,
        _ => 0,
    }
}

fn hdr_rank(hdr: &str) -> i64 {
    match hdr {
        "DV" => 4,
        "HDR10+" => 3,
        "HDR10" => 2,
        "HLG" => 1,
        _ => 0,
    }
}

fn audio_rank(audio: &str) -> i64 {
    match audio {
        "Atmos" => 6,
        "TrueHD" => 5,
        "DTS-HD" => 4,
        "DTS" | "EAC3" | "FLAC" => 3,
        "AC3" => 2,
        "AAC" => 1,
        _ => 0,
    }
}

fn format_js_num(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e21 {
        format!("{:.0}", v)
    } else {
        v.to_string()
    }
}

pub fn score_candidate(candidate: &Candidate, ranking: &RankingConfig) -> ScoreResult {
    let parsed = parse_release(&candidate.title, &candidate.filename);
    let haystack_lower = format!("{} {}", candidate.title, candidate.filename).to_lowercase();
    let mut breakdown = Vec::new();
    let mut score: i64 = 0;
    let mut rejected_reason = String::new();

    if parsed.is_sample {
        rejected_reason = "Sample file".to_owned();
    } else if ranking.exclude_cam && parsed.is_cam {
        rejected_reason = "CAM/TS excluded".to_owned();
    } else if ranking.exclude_3d && parsed.is_3d {
        rejected_reason = "3D release excluded".to_owned();
    } else if contains_any_term(&haystack_lower, &ranking.excluded_terms) {
        rejected_reason = "Matches excluded term".to_owned();
    }

    let max_res_rank = match res_rank(&ranking.max_resolution) {
        0 => 4,
        r => r,
    };
    let r_rank = res_rank(&parsed.resolution);
    if rejected_reason.is_empty() && r_rank > max_res_rank {
        rejected_reason = format!("Above max resolution ({})", ranking.max_resolution);
    }

    let size_bytes = candidate.size_bytes as f64;
    if rejected_reason.is_empty()
        && ranking.max_size_gb > 0.0
        && size_bytes > ranking.max_size_gb * 1024.0 * 1024.0 * 1024.0
    {
        rejected_reason = format!("Larger than {} GB", format_js_num(ranking.max_size_gb));
    }
    if rejected_reason.is_empty()
        && ranking.min_size_mb > 0.0
        && candidate.size_bytes > 0
        && size_bytes < ranking.min_size_mb * 1024.0 * 1024.0
    {
        rejected_reason = format!("Smaller than {} MB", format_js_num(ranking.min_size_mb));
    }

    if candidate.cached {
        let pts = if ranking.prefer_cached { 500 } else { 120 };
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: "Instant cache".to_owned(),
            points: pts,
        });
    } else if candidate.kind == "direct" {
        score += 420;
        breakdown.push(ScoreBreakdownItem {
            label: "Direct stream".to_owned(),
            points: 420,
        });
    } else if candidate.kind == "nzb" {
        score += 360;
        breakdown.push(ScoreBreakdownItem {
            label: "Usenet NZB".to_owned(),
            points: 360,
        });
    }

    if r_rank > 0 {
        let pts = r_rank * 80;
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: parsed.resolution.clone(),
            points: pts,
        });
    }

    let s_rank = source_rank(&parsed.source);
    if s_rank != 0 {
        let pts = if parsed.source == "Remux" && !ranking.prefer_remux {
            70
        } else {
            s_rank * 20
        };
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: parsed.source.clone(),
            points: pts,
        });
    }

    if !parsed.hdr.is_empty() && ranking.prefer_hdr {
        let pts = hdr_rank(&parsed.hdr).max(1) * 18;
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: parsed.hdr.clone(),
            points: pts,
        });
    }

    if !parsed.audio.is_empty() {
        let pts = audio_rank(&parsed.audio).max(1) * 10;
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: parsed.audio.clone(),
            points: pts,
        });
    }

    if contains_any_term(&haystack_lower, &ranking.preferred_terms) {
        score += 90;
        breakdown.push(ScoreBreakdownItem {
            label: "Preferred term".to_owned(),
            points: 90,
        });
    }

    if candidate.seeders > 0 {
        let pts = ((candidate.seeders as f64 + 1.0).log2() * 10.0)
            .round()
            .min(60.0) as i64;
        score += pts;
        breakdown.push(ScoreBreakdownItem {
            label: format!("{} seeders", candidate.seeders),
            points: pts,
        });
    }

    let rejected = !rejected_reason.is_empty();
    if rejected {
        score -= 2000;
    }

    ScoreResult {
        score,
        rejected,
        rejected_reason,
        breakdown,
        parsed,
    }
}

pub fn rank_candidates(
    candidates: Vec<Candidate>,
    ranking: &RankingConfig,
) -> Vec<RankedCandidate> {
    let mut scored: Vec<RankedCandidate> = candidates
        .into_iter()
        .map(|c| {
            let s = score_candidate(&c, ranking);
            let badges = s.parsed.badges.clone();
            RankedCandidate {
                id: c.id,
                kind: c.kind,
                title: c.title,
                filename: c.filename,
                info_hash: c.info_hash,
                magnet: c.magnet,
                direct_url: c.direct_url,
                torrent_url: c.torrent_url,
                nzb_url: c.nzb_url,
                file_idx: c.file_idx,
                size_bytes: c.size_bytes,
                seeders: c.seeders,
                cached: c.cached,
                cached_hint: c.cached_hint,
                cached_providers: c.cached_providers,
                indexers: c.indexers,
                provider_hint: c.provider_hint,
                headers: c.headers,
                parsed: s.parsed,
                badges,
                score: s.score,
                rejected: s.rejected,
                rejected_reason: s.rejected_reason,
                score_breakdown: s.breakdown,
            }
        })
        .collect();

    let collator = CollatorBorrowed::try_new(Default::default(), CollatorOptions::default()).ok();
    scored.sort_by(|a, b| {
        a.rejected
            .cmp(&b.rejected)
            .then(b.score.cmp(&a.score))
            .then(b.seeders.cmp(&a.seeders))
            .then_with(|| match &collator {
                Some(col) => col.compare(&a.title, &b.title),
                None => a.title.cmp(&b.title),
            })
    });
    scored
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infohash_and_magnet_normalization() {
        let hex40 = "0123456789abcdef0123456789abcdef01234567";
        assert_eq!(extract_info_hash(&hex40.to_uppercase()), hex40);

        // 32-char base32 of 20 bytes 0x00..=0x13:
        let b32 = "AAQEAYEAUDAOCAJBIFQYDIOBENVGM33O";
        let expected_hex = base32_to_hex(b32);
        assert_eq!(expected_hex.len(), 40);
        assert_eq!(extract_info_hash(b32), expected_hex);
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{b32}&dn=Test")),
            expected_hex
        );
        // 40-char hex starting with base32 chars must match all 40 hex chars, not first 32!
        let hex_b32_prefix = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa12345678";
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{hex_b32_prefix}&tr=x")),
            hex_b32_prefix
        );

        let magnet = build_magnet(
            hex40,
            "Movie 2024",
            &[
                "tracker:udp://one.test:80".to_owned(),
                "udp://one.test:80".to_owned(),
                "udp://two.test:6969".to_owned(),
            ],
        );
        assert_eq!(
            magnet,
            format!(
                "magnet:?xt=urn:btih:{hex40}&dn=Movie%202024&tr=udp%3A%2F%2Fone.test%3A80&tr=udp%3A%2F%2Ftwo.test%3A6969"
            )
        );
    }

    #[test]
    fn extract_info_hash_rejects_unanchored_btih_prefixes() {
        let hex40 = "0123456789abcdef0123456789abcdef01234567";
        let b32 = "AAQEAYEAUDAOCAJBIFQYDIOBENVGM33O";
        let b32_hex = base32_to_hex(b32);
        let z40 = "z".repeat(40);

        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{z40}&dn=Bad")),
            ""
        );
        assert_eq!(extract_info_hash(&format!("magnet:?xt=urn:btih:{z40}")), "");
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{b32}123&dn=x")),
            ""
        );
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{b32}extra")),
            ""
        );
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{hex40}a&dn=x")),
            ""
        );
        assert_eq!(extract_info_hash(&format!("notbtih:{hex40}")), "");

        assert_eq!(
            extract_info_hash(&format!(
                "magnet:?xt=urn:btih:{}#frag",
                hex40.to_uppercase()
            )),
            hex40
        );
        assert_eq!(extract_info_hash(&format!("btih:{hex40}")), hex40);
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:{b32}")),
            b32_hex
        );
        assert_eq!(
            extract_info_hash(&format!("magnet:?xt=urn:btih:invalid&xt=urn:btih:{hex40}")),
            hex40
        );
    }

    #[test]
    fn parse_size_bytes_units() {
        assert_eq!(parse_size_bytes("2 TB"), 2 * 1024 * 1024 * 1024 * 1024);
        assert_eq!(parse_size_bytes("1.5 GiB"), 1_610_612_736);
        assert_eq!(parse_size_bytes("500 MB"), 500 * 1024 * 1024);
        assert_eq!(parse_size_bytes("128 KiB"), 128 * 1024);
        assert_eq!(parse_size_bytes("no size here"), 0);
    }

    #[test]
    fn parse_release_tokens() {
        let p = parse_release(
            "Dune.Part.Two.2024.2160p.UHD.BluRay.DV.HEVC.TrueHD.Atmos.7.1-GROUP[rartv].mkv",
            "",
        );
        assert_eq!(p.resolution, "2160p");
        assert_eq!(p.source, "BluRay");
        assert_eq!(p.hdr, "DV");
        assert_eq!(p.codec, "HEVC");
        assert_eq!(p.audio, "Atmos");
        assert_eq!(p.channels, "7.1");
        assert_eq!(p.year, Some(2024));
        assert_eq!(p.group, "GROUP");
        assert!(!p.is_sample);
        assert!(!p.is_cam);
        assert!(!p.is_3d);

        let ep = parse_release("Show.S02E105.1080p.WEB-DL.H.264.DD+5.1-NTb", "");
        assert_eq!(ep.season, Some(2));
        assert_eq!(ep.episode, Some(105));
        assert_eq!(ep.resolution, "1080p");
        assert_eq!(ep.source, "WEB-DL");
        assert_eq!(ep.codec, "H264");
        assert_eq!(ep.audio, "EAC3");
        assert_eq!(ep.channels, "5.1");
        assert_eq!(ep.group, "NTb");

        let x_ep = parse_release("Series.1x05.720p.HDTV.x265.DTS-HD.MA", "");
        assert_eq!(x_ep.season, Some(1));
        assert_eq!(x_ep.episode, Some(5));
        assert_eq!(x_ep.resolution, "720p");
        assert_eq!(x_ep.source, "HDTV");
        assert_eq!(x_ep.codec, "HEVC");
        assert_eq!(x_ep.audio, "DTS-HD");

        let s_only = parse_release("Show.Season 3.Complete.HDR10+.VC-1", "");
        assert_eq!(s_only.season, Some(3));
        assert_eq!(s_only.episode, None);
        assert_eq!(s_only.hdr, "HDR10+");
        assert_eq!(s_only.codec, "VC1");

        let cam = parse_release("Movie.2025.HDCAM.3D.HSBS.sample", "");
        assert!(cam.is_cam);
        assert!(cam.is_3d);
        assert!(cam.is_sample);
    }

    #[test]
    fn ranking_scores_and_rejections() {
        let base = Candidate {
            id: "1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2024.1080p.Remux.HEVC.AAC".to_owned(),
            cached: true,
            seeders: 15,
            size_bytes: 5 * 1024 * 1024 * 1024,
            ..Default::default()
        };
        let cfg = RankingConfig {
            preferred_terms: vec!["HEVC".to_owned()],
            ..Default::default()
        };
        let s1 = score_candidate(&base, &cfg);
        assert!(!s1.rejected);
        // 500 (cached) + 240 (1080p) + 70 (Remux, preferRemux=false) + 10 (AAC) + 90 (preferred) + 40 (log2(16)*10)
        assert_eq!(s1.score, 950);

        let cfg_remux = RankingConfig {
            prefer_remux: true,
            prefer_cached: false,
            ..Default::default()
        };
        let s2 = score_candidate(&base, &cfg_remux);
        // 120 (cached) + 240 + 120 (Remux) + 10 + 40 = 530
        assert_eq!(s2.score, 530);

        let cam = Candidate {
            id: "cam".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2025.TS.1080p".to_owned(),
            ..Default::default()
        };
        assert_eq!(
            score_candidate(&cam, &RankingConfig::default()).rejected_reason,
            "CAM/TS excluded"
        );

        let too_high = Candidate {
            id: "4k".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2024.2160p.WEB-DL".to_owned(),
            ..Default::default()
        };
        let cap_1080 = RankingConfig {
            max_resolution: "1080p".to_owned(),
            ..Default::default()
        };
        assert_eq!(
            score_candidate(&too_high, &cap_1080).rejected_reason,
            "Above max resolution (1080p)"
        );

        let too_big = Candidate {
            id: "big".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2024.1080p.WEB-DL".to_owned(),
            size_bytes: 3 * 1024 * 1024 * 1024,
            ..Default::default()
        };
        let cap_2gb = RankingConfig {
            max_size_gb: 2.0,
            ..Default::default()
        };
        assert_eq!(
            score_candidate(&too_big, &cap_2gb).rejected_reason,
            "Larger than 2 GB"
        );

        let ranked = rank_candidates(vec![cam, too_high, base], &RankingConfig::default());
        assert_eq!(ranked[0].id, "1");
        assert!(!ranked[0].rejected);
        assert!(ranked[2].rejected);
    }
}
