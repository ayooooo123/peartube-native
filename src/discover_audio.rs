//! Unified YouTube + Home Relay audio resolver with per-provider circuit breaking
//! (`POST /v1/discover/audio` / HRPC `discover.audio`).
//!
//! Resolves only the authentic YouTube track (direct InnerTube with NewPipe-aligned
//! `VISIONOS` 1.04 + `cpn` + HLS fallback, or the user's configured Home Relay).
//! Unverified third-party text-search fallbacks (Bandcamp, SoundCloud, Audius, Odysee)
//! are intentionally disabled so PearTube never plays a cover, stem, click track, or
//! remix while claiming to play the original recording.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper::Method;
use serde_json::{Value, json};

use crate::discover_platforms::{
    YoutubePlayerOptions, fetch_youtube_innertube_player_for_audio, is_youtube_video_id,
};
use crate::discover_video::{DiscoverVideo, pick_preferred_audio, value_as_u64};
use crate::external::http_client::{HttpFetchOptions, RequestBody, http_fetch_bytes};
use crate::http::HttpError;

const BROWSER_UA: &str = "Mozilla/5.0 (Linux; Android 15; Pixel 9 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36";
const YT_BOT_COOLDOWN_MS: u64 = 5 * 60_000;
const HOME_RELAY_COOLDOWN_MS: u64 = 2 * 60_000;
const BASE_FAIL_COOLDOWN_MS: u64 = 30_000;
const MAX_FAIL_COOLDOWN_MS: u64 = 5 * 60_000;
const STREAM_CACHE_TTL: Duration = Duration::from_secs(25 * 60);
const STREAM_CACHE_MAX: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioSource {
    YouTube,
    HomeRelay,
}

impl AudioSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::YouTube => "youtube",
            Self::HomeRelay => "home_relay",
        }
    }

    pub fn from_str_id(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "youtube" | "yt" | "ytm" => Some(Self::YouTube),
            "home_relay" | "homerelay" => Some(Self::HomeRelay),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedAudio {
    pub source: AudioSource,
    pub stream_url: String,
    pub watch_url: String,
    pub video_id: String,
    pub duration_ms: u64,
    pub user_agent: String,
    pub content_type: String,
    pub content_length: Option<u64>,
    pub is_hls: bool,
}

impl ResolvedAudio {
    fn to_json(&self) -> Value {
        json!({
            "source": self.source.as_str(),
            "streamUrl": self.stream_url,
            "watchUrl": self.watch_url,
            "videoId": self.video_id,
            "durationMs": self.duration_ms,
            "userAgent": self.user_agent,
            "contentType": self.content_type,
            "contentLength": self.content_length,
            "isHls": self.is_hls,
            "networkBlocked": false,
            "error": Value::Null,
        })
    }
}

#[derive(Debug, Default, Clone)]
struct SourceHealth {
    cooldown_until_ms: u64,
    consecutive_failures: u32,
    success_count: u64,
    bot_blocked: bool,
}

#[derive(Debug, Clone)]
struct CachedAudio {
    at: Instant,
    audio: ResolvedAudio,
    relay_signature: Option<String>,
}

static HEALTH: LazyLock<Mutex<HashMap<AudioSource, SourceHealth>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static AUDIO_CACHE: LazyLock<Mutex<HashMap<String, CachedAudio>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_source_available(source: AudioSource, now: u64) -> bool {
    HEALTH
        .lock()
        .ok()
        .and_then(|g| g.get(&source).map(|h| now >= h.cooldown_until_ms))
        .unwrap_or(true)
}

fn is_youtube_bot_blocked(now: u64) -> bool {
    HEALTH
        .lock()
        .ok()
        .and_then(|g| {
            g.get(&AudioSource::YouTube)
                .map(|h| h.bot_blocked && now < h.cooldown_until_ms)
        })
        .unwrap_or(false)
}

fn record_success(source: AudioSource) {
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.cooldown_until_ms = 0;
        entry.consecutive_failures = 0;
        entry.success_count = entry.success_count.saturating_add(1);
        entry.bot_blocked = false;
    }
}

fn record_bot_blocked(source: AudioSource) {
    let now = now_ms();
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.cooldown_until_ms = now.saturating_add(YT_BOT_COOLDOWN_MS);
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        entry.bot_blocked = true;
    }
}

fn record_failure(source: AudioSource) {
    let now = now_ms();
    if let Ok(mut g) = HEALTH.lock() {
        let entry = g.entry(source).or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        if source == AudioSource::HomeRelay {
            entry.cooldown_until_ms = now.saturating_add(HOME_RELAY_COOLDOWN_MS);
        } else if entry.consecutive_failures >= 2 {
            let shift = (entry.consecutive_failures - 2).min(4);
            let dur = (BASE_FAIL_COOLDOWN_MS << shift).min(MAX_FAIL_COOLDOWN_MS);
            entry.cooldown_until_ms = now.saturating_add(dur);
        }
    }
}

fn lookup_cache(
    key: &str,
    exclude: &HashSet<AudioSource>,
    active_relay_sig: Option<&str>,
) -> Option<ResolvedAudio> {
    let g = AUDIO_CACHE.lock().ok()?;
    let entry = g.get(key)?;
    if entry.at.elapsed() >= STREAM_CACHE_TTL || exclude.contains(&entry.audio.source) {
        return None;
    }
    if entry.audio.source == AudioSource::HomeRelay
        && (active_relay_sig.is_none() || entry.relay_signature.as_deref() != active_relay_sig)
    {
        return None;
    }
    Some(entry.audio.clone())
}

fn store_cache(key: &str, audio: &ResolvedAudio, active_relay_sig: Option<&str>) {
    if let Ok(mut g) = AUDIO_CACHE.lock() {
        if g.len() >= STREAM_CACHE_MAX && !g.contains_key(key) {
            g.retain(|_, v| v.at.elapsed() < STREAM_CACHE_TTL);
            if g.len() >= STREAM_CACHE_MAX {
                g.clear();
            }
        }
        let relay_signature = if audio.source == AudioSource::HomeRelay {
            active_relay_sig.map(str::to_owned)
        } else {
            None
        };
        g.insert(
            key.to_owned(),
            CachedAudio {
                at: Instant::now(),
                audio: audio.clone(),
                relay_signature,
            },
        );
    }
}

const UNWANTED_VARIANT_MARKERS: &[&str] = &[
    "drum solo",
    "drum cover",
    "guitar cover",
    "bass cover",
    "piano cover",
    "vocal cover",
    "cover",
    "covers",
    "karaoke",
    "instrumental",
    "instrumentals",
    "stems",
    "stem",
    "clicktrack",
    "click track",
    "backing track",
    "multitrack",
    "multi track",
    "acapella",
    "a cappella",
    "a capella",
    "vocals only",
    "vocal only",
    "drumless",
    "tutorial",
    "how to play",
    "lesson",
    "reaction",
    "nightcore",
    "night core",
    "sped up",
    "slowed",
    "8d audio",
    "8 bit",
    "lullaby",
    "remix",
    "remixes",
    "remixed",
    "re mixed",
    "mixed",
    "mix",
    "re mix",
    "rework",
    "reworked",
    "re work",
    "re worked",
    "beat edit",
    "club mix",
    "dub mix",
    "vip mix",
    "extended mix",
    "radio edit",
    "bootleg",
    "boot leg",
    "flip",
    "mashup",
    "mash up",
    "medley",
    "parody",
    "tribute",
    "full album",
    "live",
    "concert",
    "unplugged",
    "acoustic",
    "demo",
    "demos",
    "reprise",
    "excerpt",
    "preview",
    "snippet",
    "teaser",
    "orchestral",
    "symphonic",
    "string quartet",
    "lo fi",
    "lofi",
];

// Single-word variant markers that also occur in legitimate original artist names
// (e.g. "Little Mix", "Live", "Lil' Flip"). Still enforced on song titles and known
// artist/guest credits, but skipped only when checking an unspecified primary artist.
const AMBIGUOUS_ARTIST_NAME_MARKERS: &[&str] = &["mix", "mixed", "live", "flip"];

fn normalize_phrase_space(raw: &str) -> String {
    raw.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

const EDITION_ALLOWLIST: &[&str] = &[
    "official",
    "audio",
    "video",
    "music",
    "lyric",
    "lyrics",
    "visualizer",
    "remaster",
    "remastered",
    "hd",
    "hq",
    "4k",
    "version",
    "digital",
    "standard",
    "edition",
    "deluxe",
    "topic",
    "vevo",
];

fn is_edition_year_token(tok: &str) -> bool {
    tok.len() == 4
        && tok.bytes().all(|b| b.is_ascii_digit())
        && tok
            .parse::<u32>()
            .ok()
            .is_some_and(|y| (1900..=2099).contains(&y))
}

fn strip_edition_parens(raw: &str) -> String {
    // Strip parenthetical/bracketed qualifiers ONLY when every token inside is an
    // allowlisted release/edition word or a 4-digit year (1900..=2099). Never drop
    // meaningful qualifiers such as "(Official Vocals Only)", "(Official Piano Version)",
    // "(Official Remix)", "(C# Minor - Remastered)", or "(Part II - Remastered)".
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let open = chars[i];
        if open == '(' || open == '[' {
            let close = if open == '(' { ')' } else { ']' };
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close) {
                let inner: String = chars[i + 1..i + 1 + rel_end].iter().collect();
                let low = inner.to_lowercase();
                let norm = normalize_phrase_space(&inner);
                let toks: Vec<&str> = norm.split_whitespace().collect();
                let all_allowlisted = !low.contains(['#', '♯', '♭'])
                    && !toks.is_empty()
                    && toks
                        .iter()
                        .all(|t| EDITION_ALLOWLIST.contains(t) || is_edition_year_token(t));
                if all_allowlisted {
                    out.push(' ');
                    i += rel_end + 2;
                    continue;
                }
            }
        }
        out.push(open);
        i += 1;
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn strip_feat_prefix(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let low = trimmed.to_ascii_lowercase();
    for prefix in [
        "feat. ",
        "feat.",
        "feat ",
        "ft. ",
        "ft.",
        "ft ",
        "featuring ",
        "with ",
    ] {
        if low.starts_with(prefix) {
            return trimmed.get(prefix.len()..).map(str::trim);
        }
    }
    None
}

fn credits_equivalent(a: &str, b: &str) -> bool {
    a == b || strip_trailing_channel_suffixes(a, "") == strip_trailing_channel_suffixes(b, "")
}

fn merge_credit_multisets(base: &[String], extra: &[String]) -> Vec<String> {
    let mut out = base.to_vec();
    let mut extra_counts: Vec<(&str, usize)> = Vec::new();
    for seg in extra {
        if seg.is_empty() {
            continue;
        }
        if let Some((_, count)) = extra_counts
            .iter_mut()
            .find(|(s, _)| credits_equivalent(s, seg))
        {
            *count += 1;
        } else {
            extra_counts.push((seg.as_str(), 1));
        }
    }
    for (seg, needed) in extra_counts {
        let have = out.iter().filter(|s| credits_equivalent(s, seg)).count();
        for _ in have..needed {
            out.push(seg.to_owned());
        }
    }
    out
}

fn extract_featured_artists_from_title(raw: &str) -> (String, Vec<String>) {
    let after_edition = strip_edition_parens(raw);
    let chars: Vec<char> = after_edition.chars().collect();
    let mut out = String::with_capacity(after_edition.len());
    let mut featured = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let open = chars[i];
        if open == '(' || open == '[' {
            let close = if open == '(' { ')' } else { ']' };
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close) {
                let inner: String = chars[i + 1..i + 1 + rel_end].iter().collect();
                if let Some(guest) = strip_feat_prefix(&inner)
                    && !guest.is_empty()
                    && !guest.contains(" - ")
                    && !guest.contains(" – ")
                    && !guest.contains(" — ")
                {
                    let segs = split_artist_segments(&guest.to_lowercase(), false, true);
                    if !segs.is_empty() {
                        featured.extend(segs);
                        out.push(' ');
                        i += rel_end + 2;
                        continue;
                    }
                }
            }
        }
        out.push(open);
        i += 1;
    }
    let mut base = out.split_whitespace().collect::<Vec<_>>().join(" ");
    let base_low = base.to_ascii_lowercase();
    let trailing_feat = [" feat. ", " feat ", " ft. ", " ft ", " featuring "]
        .iter()
        .filter_map(|sep| base_low.find(sep).map(|idx| (idx, sep.len())))
        .min_by_key(|(idx, _)| *idx);
    if let Some((idx, sep_len)) = trailing_feat
        && idx > 0
        && let Some(head) = base.get(..idx)
        && let Some(tail) = base.get(idx + sep_len..)
    {
        let head_t = head.trim();
        let tail_t = tail.trim();
        if !head_t.is_empty()
            && !tail_t.is_empty()
            && !tail_t.contains('(')
            && !tail_t.contains('[')
            && !tail_t.contains(" - ")
            && !tail_t.contains(" – ")
            && !tail_t.contains(" — ")
        {
            let segs = split_artist_segments(&tail_t.to_lowercase(), false, true);
            if !segs.is_empty() {
                featured.extend(segs);
                base = head_t.to_owned();
            }
        }
    }
    (base, featured)
}

fn normalize_punct_title(raw: &str) -> String {
    raw.replace(['\u{2018}', '\u{2019}'], "'")
        .replace(['\u{201c}', '\u{201d}'], "\"")
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn remaining_paren_qualifiers(raw: &str) -> Vec<Vec<String>> {
    let cleaned = strip_edition_parens(raw);
    let chars: Vec<char> = cleaned.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let open = chars[i];
        if open == '(' || open == '[' {
            let close = if open == '(' { ')' } else { ']' };
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close) {
                let inner: String = chars[i + 1..i + 1 + rel_end].iter().collect();
                let normalized_keys = inner.replace(['#', '♯'], " sharp ").replace('♭', " flat ");
                let toks: Vec<String> = normalize_phrase_space(&normalized_keys)
                    .split_whitespace()
                    .filter(|t| !EDITION_ALLOWLIST.contains(t) && !is_edition_year_token(t))
                    .map(str::to_owned)
                    .collect();
                if !toks.is_empty() {
                    out.push(toks);
                }
                i += rel_end + 2;
                continue;
            }
        }
        i += 1;
    }
    out
}

const FEAT_ARTIST_DELIMS: &[&str] = &[" feat.", " feat ", " ft.", " ft ", " featuring ", " with "];

const PRIMARY_ARTIST_DELIMS: &[&str] = &[
    " feat.",
    " feat ",
    " ft.",
    " ft ",
    " featuring ",
    " with ",
    " / ",
    ",",
    ";",
    "•",
    "·",
];

const COLLAB_EXTRA_DELIMS: &[&str] = &[" and ", "&"];

fn is_channel_suffix_tail(raw: &str) -> bool {
    let mut words = raw.split_whitespace().peekable();
    words.peek().is_some()
        && words.all(|w| matches!(w, "topic" | "official" | "vevo" | "music" | "records"))
}

fn find_collab_x_sep(low: &str) -> Option<usize> {
    let mut offset = 0usize;
    while let Some(rel) = low.get(offset..)?.find(" x ") {
        let idx = offset + rel;
        let after = low.get(idx + 3..).unwrap_or("").trim_start();
        if idx >= 1
            && after.chars().next().is_some_and(char::is_alphanumeric)
            && !after.starts_with("and ")
            && !after.starts_with("x ")
            && !is_channel_suffix_tail(after)
        {
            return Some(idx);
        }
        offset = idx + 2;
    }
    None
}

fn extract_primary_artist(raw: &str) -> String {
    let (without_paren_feat, _) = extract_featured_artists_from_title(raw);
    let trimmed = without_paren_feat.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let low = trimmed.to_ascii_lowercase();
    // Prioritize explicit collaboration/featuring delimiters over standalone " x " so artist
    // names ending in X (e.g. "Lil Nas X feat. Billy Ray Cyrus") never split at " x ".
    let earliest = PRIMARY_ARTIST_DELIMS
        .iter()
        .filter_map(|sep| low.find(sep).filter(|&idx| idx >= 1))
        .min()
        .or_else(|| find_collab_x_sep(&low));
    if let Some(idx) = earliest
        && let Some(head) = trimmed.get(..idx)
        && !head.trim().is_empty()
    {
        return head.trim().to_owned();
    }
    trimmed.to_owned()
}

fn is_part_or_number_token(tok: &str) -> bool {
    if tok.is_empty() {
        return false;
    }
    if tok.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    matches!(
        tok,
        "i" | "ii" | "iii" | "iv" | "v" | "vi" | "vii" | "viii" | "ix" | "x" | "pt" | "part"
    )
}

fn title_tokens_and_parts(raw: &str) -> (Vec<String>, Vec<String>) {
    const TITLE_NOISE: &[&str] = &[
        "the",
        "a",
        "an",
        "and",
        "of",
        "feat",
        "ft",
        "featuring",
        "official",
        "audio",
        "video",
        "music",
        "lyric",
        "lyrics",
        "hd",
        "hq",
        "4k",
        "remaster",
        "remastered",
        "version",
        "topic",
        "vevo",
        "records",
    ];
    let normalized_keys = strip_edition_parens(raw)
        .replace(['#', '♯'], " sharp ")
        .replace('♭', " flat ");
    let cleaned = normalized_keys.to_lowercase();
    let mut out = Vec::new();
    let mut parts = Vec::new();
    let all_tokens: Vec<&str> = cleaned
        .split(|c: char| !c.is_alphanumeric())
        .filter(|tok| !tok.is_empty())
        .collect();
    for (idx, &tok) in all_tokens.iter().enumerate() {
        let prev = idx.checked_sub(1).map(|i| all_tokens[i]);
        let next = all_tokens.get(idx + 1).copied();
        let prev2 = idx.checked_sub(2).map(|i| all_tokens[i]);
        let prev_is_part_label = matches!(prev, Some("part" | "pt"));
        let is_key_note = matches!(tok, "a" | "b" | "c" | "d" | "e" | "f" | "g")
            && (matches!(prev, Some("in"))
                || matches!(next, Some("major" | "minor" | "flat" | "sharp")));
        let is_key_accidental = matches!(tok, "sharp" | "flat")
            && matches!(prev, Some("a" | "b" | "c" | "d" | "e" | "f" | "g"));
        let is_key_mode = matches!(tok, "major" | "minor")
            && (matches!(prev, Some("a" | "b" | "c" | "d" | "e" | "f" | "g"))
                || (matches!(prev, Some("sharp" | "flat"))
                    && matches!(prev2, Some("a" | "b" | "c" | "d" | "e" | "f" | "g"))));
        let is_part = is_part_or_number_token(tok)
            || (prev_is_part_label
                && tok.chars().count() == 1
                && tok.chars().all(char::is_alphabetic))
            || is_key_note
            || is_key_accidental
            || is_key_mode;
        if !is_part && TITLE_NOISE.contains(&tok) {
            continue;
        }
        // Keep all non-noise alphanumeric tokens with multiplicity (including single-letter
        // keys and repeated words) so distinguishing tokens such as "Piano" in
        // "Piano Man - Piano Version" or E vs B in musical keys never disappear.
        if is_part {
            parts.push(tok.to_owned());
        }
        out.push(tok.to_owned());
    }
    if out.is_empty() {
        // Preserve exact standalone single-letter or noise-only titles such as "A", "i", or "The".
        for &tok in &all_tokens {
            out.push(tok.to_owned());
        }
    }
    (out, parts)
}

fn matches_core_credits(
    cand_segs: &[String],
    core_target_segs: &[String],
    exact_len: bool,
) -> bool {
    if core_target_segs.is_empty() {
        return false;
    }
    if exact_len && cand_segs.len() != core_target_segs.len() {
        return false;
    }
    let mut used = vec![false; cand_segs.len()];
    for t_seg in core_target_segs {
        if let Some(pos) = cand_segs.iter().enumerate().position(|(i, c_seg)| {
            !used[i] && strip_trailing_channel_suffixes(c_seg, t_seg) == *t_seg
        }) {
            used[pos] = true;
        } else {
            return false;
        }
    }
    true
}

fn split_atomic_title_segments(raw: &str) -> Vec<String> {
    let mut segs = vec![raw.to_owned()];
    for sep in [" - ", " – ", " — ", " | ", ": "] {
        let mut next = Vec::new();
        for seg in segs {
            for part in seg.split(sep) {
                let p = part.trim();
                if !p.is_empty() {
                    next.push(p.to_owned());
                }
            }
        }
        segs = next;
    }
    segs
}

fn infer_artist_from_title(
    cand_title: &str,
    target_artist_id: &str,
    core_target_segs: &[String],
) -> String {
    let cleaned_title = strip_edition_parens(cand_title);
    let atomic_segs = split_atomic_title_segments(&cleaned_title);
    if atomic_segs.len() < 2 {
        return String::new();
    }
    let seg_matches = |side: &str| -> bool {
        let side_id = normalize_artist_identity(side);
        if !target_artist_id.is_empty()
            && (side_id == target_artist_id
                || strip_trailing_channel_suffixes(&side_id, target_artist_id) == target_artist_id)
        {
            return true;
        }
        let (side_primary, side_featured) = split_artist_primary_and_featured(&side_id);
        let mut segs = remove_overlapping_guests(&side_primary, &side_featured);
        segs.extend(side_featured.iter().cloned());
        matches_core_credits(&segs, core_target_segs, false)
    };
    for seg in &atomic_segs {
        if seg_matches(seg) {
            return seg.clone();
        }
    }
    String::new()
}

fn strip_artist_from_cand_title(
    cand_title: &str,
    full_artist: &str,
    primary_artist: &str,
    core_target_segs: &[String],
) -> (String, String) {
    let full_artist_id = normalize_artist_identity(full_artist);
    let primary_artist_id = normalize_artist_identity(primary_artist);
    if full_artist_id.is_empty() && primary_artist_id.is_empty() && core_target_segs.is_empty() {
        return (cand_title.to_owned(), String::new());
    }
    let matched_artist_raw = |raw_seg: &str| -> Option<String> {
        let seg_id = normalize_artist_identity(raw_seg);
        let cleaned_raw = strip_edition_parens(raw_seg);
        let cleaned_seg_id = normalize_artist_identity(&cleaned_raw);
        let stripped_seg_id = strip_trailing_channel_suffixes(&cleaned_raw, &full_artist_id);
        let (seg_primary, seg_featured) = split_artist_primary_and_featured(&cleaned_seg_id);
        let mut seg_segs = remove_overlapping_guests(&seg_primary, &seg_featured);
        seg_segs.extend(seg_featured.iter().cloned());
        if (!full_artist_id.is_empty()
            && (seg_id == full_artist_id
                || cleaned_seg_id == full_artist_id
                || stripped_seg_id == full_artist_id))
            || (!primary_artist_id.is_empty()
                && (seg_id == primary_artist_id
                    || cleaned_seg_id == primary_artist_id
                    || stripped_seg_id == primary_artist_id))
            || matches_core_credits(&seg_segs, core_target_segs, true)
        {
            Some(cleaned_seg_id)
        } else {
            None
        }
    };
    for sep in [" - ", " – ", " — ", " | ", ": "] {
        if let Some((left, right)) = cand_title.split_once(sep) {
            // Preserve punctuation in artist-segment matching so "+44" never strips "44 - ...",
            // and never strip a right-hand suffix that matches an unwanted variant marker
            // (e.g. band "Live" must not strip "- Live" from "Lightning Crashes - Live").
            if !right.trim().is_empty()
                && let Some(matched) = matched_artist_raw(left)
            {
                return (right.trim().to_owned(), matched);
            }
            let right_norm = normalize_phrase_space(right);
            let right_is_variant_marker = UNWANTED_VARIANT_MARKERS
                .iter()
                .any(|m| count_word_phrase(&right_norm, m) > 0);
            if !right_is_variant_marker
                && !left.trim().is_empty()
                && let Some(matched) = matched_artist_raw(right)
            {
                return (left.trim().to_owned(), matched);
            }
        }
    }
    (cand_title.to_owned(), String::new())
}

fn count_word_phrase(haystack: &str, phrase: &str) -> usize {
    let mut count = 0;
    let mut search = haystack;
    while let Some(idx) = search.find(phrase) {
        let before_ok = idx == 0
            || search
                .get(..idx)
                .and_then(|s| s.chars().next_back())
                .is_none_or(|c| !c.is_alphanumeric());
        let after_start = idx + phrase.len();
        let after_ok = search
            .get(after_start..)
            .and_then(|s| s.chars().next())
            .is_none_or(|c| !c.is_alphanumeric());
        if before_ok && after_ok {
            count += 1;
        }
        match search.get(after_start..) {
            Some(rest) if !rest.is_empty() => search = rest,
            _ => break,
        }
    }
    count
}

fn strip_channel_topic_suffix(raw: &str) -> &str {
    let trimmed = raw.trim();
    for suffix in [" - topic", " – topic", " — topic"] {
        if let Some(cut) = trimmed.len().checked_sub(suffix.len())
            && cut > 0
            && trimmed
                .get(cut..)
                .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
            && let Some(head) = trimmed.get(..cut)
        {
            return head.trim();
        }
    }
    trimmed
}

fn split_artist_segments(raw: &str, split_title_seps: bool, split_ampersand: bool) -> Vec<String> {
    let mut segs = vec![raw.to_owned()];
    if split_title_seps {
        for sep in [" - ", " – ", " — ", " | ", ": "] {
            let mut next = Vec::new();
            for seg in segs {
                for part in seg.split(sep) {
                    let p = part.trim();
                    if !p.is_empty() {
                        next.push(p.to_owned());
                    }
                }
            }
            segs = next;
        }
    }
    for delim in PRIMARY_ARTIST_DELIMS {
        let mut next = Vec::new();
        for seg in segs {
            for part in seg.split(delim) {
                let p = part.trim();
                if !p.is_empty() {
                    next.push(p.to_owned());
                }
            }
        }
        segs = next;
    }
    if split_ampersand {
        for delim in COLLAB_EXTRA_DELIMS {
            let mut next = Vec::new();
            for seg in segs {
                for part in seg.split(delim) {
                    let p = part.trim();
                    if !p.is_empty() {
                        next.push(p.to_owned());
                    }
                }
            }
            segs = next;
        }
    }
    // Split standalone " x " LAST (after "&", " and ", commas, etc.), skipping channel-suffix
    // tails such as "Lil Nas X Official" so artist names ending in X stay intact.
    let mut after_x = Vec::new();
    for seg in segs {
        let mut rest = seg.as_str();
        while let Some(idx) = find_collab_x_sep(&rest.to_ascii_lowercase()) {
            let left = rest.get(..idx).unwrap_or("").trim();
            if !left.is_empty() {
                after_x.push(left.to_owned());
            }
            rest = rest.get(idx + 3..).unwrap_or("").trim();
        }
        if !rest.is_empty() {
            after_x.push(rest.to_owned());
        }
    }
    after_x
}

fn split_artist_primary_and_featured(raw: &str) -> (Vec<String>, Vec<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (Vec::new(), Vec::new());
    }
    // Extract parenthesized/bracketed guest credits first (e.g. "Taylor Swift (feat. Kendrick Lamar)")
    // before scanning inline delimiters ("feat.", "ft.", "featuring", "with").
    let (without_paren_feat, paren_featured) = extract_featured_artists_from_title(trimmed);
    let head = without_paren_feat.trim();
    let low = head.to_ascii_lowercase();
    let earliest = FEAT_ARTIST_DELIMS
        .iter()
        .filter_map(|sep| {
            low.find(sep)
                .filter(|&idx| idx >= 1)
                .map(|idx| (idx, sep.len()))
        })
        .min_by_key(|(idx, _)| *idx);
    if let Some((idx, sep_len)) = earliest {
        let primary = split_artist_segments(head.get(..idx).unwrap_or(""), false, true);
        let inline_featured =
            split_artist_segments(head.get(idx + sep_len..).unwrap_or(""), false, true);
        let featured = merge_credit_multisets(&inline_featured, &paren_featured);
        (primary, featured)
    } else {
        (split_artist_segments(head, false, true), paren_featured)
    }
}

fn remove_overlapping_guests(primary: &[String], featured: &[String]) -> Vec<String> {
    if featured.is_empty() {
        return primary.to_vec();
    }
    let mut remaining_guests = featured.to_vec();
    let mut out = Vec::with_capacity(primary.len());
    for seg in primary {
        if let Some(pos) = remaining_guests
            .iter()
            .position(|g| credits_equivalent(seg, g))
        {
            remaining_guests.remove(pos);
            continue;
        }
        let parts = split_artist_segments(seg, false, true);
        if parts.len() > 1 {
            let mut trial = remaining_guests.clone();
            let mut all_found = true;
            for part in &parts {
                if let Some(pos) = trial.iter().position(|g| credits_equivalent(part, g)) {
                    trial.remove(pos);
                } else {
                    all_found = false;
                    break;
                }
            }
            if all_found {
                remaining_guests = trial;
                continue;
            }
        }
        out.push(seg.clone());
    }
    out
}

fn reconcile_linked_credits(raw_segs: &[String], linked: &[String]) -> Vec<String> {
    let mut remaining = raw_segs.to_vec();
    let mut order: Vec<(usize, Vec<String>)> = linked
        .iter()
        .enumerate()
        .map(|(idx, name)| (idx, split_artist_segments(name, false, true)))
        .filter(|(_, parts)| !parts.is_empty())
        .collect();
    order.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

    let mut matched_by_idx: Vec<(usize, String)> = Vec::new();
    for (idx, parts) in order {
        let mut trial = remaining.clone();
        let mut all_found = true;
        for part in &parts {
            if let Some(pos) = trial.iter().position(|s| credits_equivalent(s, part)) {
                trial.remove(pos);
            } else {
                all_found = false;
                break;
            }
        }
        if all_found {
            remaining = trial;
            matched_by_idx.push((idx, linked[idx].clone()));
        }
    }
    matched_by_idx.sort_by_key(|(idx, _)| *idx);
    let mut out: Vec<String> = matched_by_idx.into_iter().map(|(_, name)| name).collect();
    out.extend(remaining);
    out
}

fn strip_trailing_channel_suffixes(raw: &str, target_norm: &str) -> String {
    let mut s = strip_channel_topic_suffix(raw)
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    loop {
        let mut stripped = false;
        for suffix in [" topic", " official", " vevo", " music", " records"] {
            if let Some(prefix) = s.strip_suffix(suffix)
                && !prefix.is_empty()
                && !target_norm.ends_with(suffix)
            {
                s = prefix.trim_end().to_owned();
                stripped = true;
                break;
            }
        }
        if !stripped {
            break;
        }
    }
    s
}

fn normalize_artist_identity(raw: &str) -> String {
    strip_channel_topic_suffix(raw)
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn duration_matches(cand_duration_sec: u64, expected_duration_sec: u64) -> bool {
    if cand_duration_sec == 0 || expected_duration_sec == 0 {
        return true;
    }
    let min_dur = (((expected_duration_sec as f64) * 0.65).round() as u64).max(1);
    let max_dur =
        (((expected_duration_sec as f64) * 1.45).round() as u64).max(expected_duration_sec + 5);
    (min_dur..=max_dur).contains(&cand_duration_sec)
}

fn strict_punctuation_mismatch_duration_matches(
    cand_duration_sec: u64,
    expected_duration_sec: u64,
) -> bool {
    if cand_duration_sec == 0 || expected_duration_sec == 0 {
        return true;
    }
    let max_diff = (((expected_duration_sec as f64) * 0.12).round() as u64).clamp(3, 15);
    cand_duration_sec.abs_diff(expected_duration_sec) <= max_diff
}

fn resolved_duration_matches(
    resolved_dur_sec: u64,
    expected_duration_sec: u64,
    exact_punct_title: bool,
) -> bool {
    duration_matches(resolved_dur_sec, expected_duration_sec)
        && (exact_punct_title
            || strict_punctuation_mismatch_duration_matches(
                resolved_dur_sec,
                expected_duration_sec,
            ))
}

fn strip_own_artist_prefix(title: &str, artist: &str) -> (String, String) {
    let trimmed_artist = artist.trim();
    if trimmed_artist.is_empty() {
        return (title.to_owned(), String::new());
    }
    let primary_artist = extract_primary_artist(trimmed_artist);
    let effective_primary = if primary_artist.is_empty() {
        trimmed_artist
    } else {
        &primary_artist
    };
    let artist_id = normalize_artist_identity(trimmed_artist);
    let (artist_primary, artist_featured) = split_artist_primary_and_featured(&artist_id);
    let core_segs = merge_credit_multisets(&artist_primary, &artist_featured);
    let (mut stripped, mut prefix_raw) =
        strip_artist_from_cand_title(title, trimmed_artist, effective_primary, &core_segs);
    if prefix_raw.is_empty() && !artist_primary.is_empty() {
        (stripped, prefix_raw) =
            strip_artist_from_cand_title(title, trimmed_artist, effective_primary, &artist_primary);
    }
    if prefix_raw.is_empty() && !artist_primary.is_empty() {
        // Also strip a combined artist prefix whose parsed credits include every credit of
        // this side's primary artist (e.g. artist="Artist", title="Artist (feat. Guest) - Song"
        // or "Artist, Guest - Song") independently of the opposite side for full symmetry.
        let strip_unambiguous_channel = |raw: &str| -> String {
            let mut s = normalize_artist_identity(raw);
            loop {
                let mut changed = false;
                for suffix in [" topic", " official", " vevo"] {
                    if let Some(head) = s.strip_suffix(suffix)
                        && !head.trim().is_empty()
                    {
                        s = head.trim_end().to_owned();
                        changed = true;
                        break;
                    }
                }
                if !changed {
                    break;
                }
            }
            s
        };
        let norm_primary: Vec<String> = artist_primary
            .iter()
            .map(|s| strip_unambiguous_channel(s))
            .collect();
        for sep in [" - ", " – ", " — ", " | ", ": "] {
            if let Some((left, right)) = title.split_once(sep) {
                let check_side = |raw_seg: &str| -> Option<String> {
                    let cleaned_raw = strip_edition_parens(raw_seg);
                    let cleaned_seg_id = normalize_artist_identity(&cleaned_raw);
                    let (seg_p, seg_f) = split_artist_primary_and_featured(&cleaned_seg_id);
                    let mut seg_all = remove_overlapping_guests(&seg_p, &seg_f);
                    seg_all.extend(seg_f.iter().cloned());
                    if !seg_all.is_empty() && matches_core_credits(&seg_all, &norm_primary, false) {
                        Some(cleaned_seg_id)
                    } else {
                        None
                    }
                };
                if !right.trim().is_empty()
                    && let Some(matched) = check_side(left)
                {
                    return (right.trim().to_owned(), matched);
                }
                let right_norm = normalize_phrase_space(right);
                let right_is_variant_marker = UNWANTED_VARIANT_MARKERS
                    .iter()
                    .any(|m| count_word_phrase(&right_norm, m) > 0);
                if !right_is_variant_marker
                    && !left.trim().is_empty()
                    && let Some(matched) = check_side(right)
                {
                    return (left.trim().to_owned(), matched);
                }
            }
        }
    }
    (stripped, prefix_raw)
}

/// Evaluates whether a candidate strongly matches the target track, returning
/// `Some(exact_punct_title)` on a match so ranking and final duration checks reuse
/// the exact same cleaned-title comparison without drifting from matching.
fn evaluate_track_match(
    target_artist: &str,
    target_title: &str,
    cand_artist: &str,
    cand_title: &str,
    cand_duration_sec: u64,
    expected_duration_sec: u64,
) -> Option<bool> {
    evaluate_track_match_with_meta(
        target_artist,
        target_title,
        cand_artist,
        cand_title,
        cand_duration_sec,
        expected_duration_sec,
        &[],
    )
}

fn evaluate_track_match_with_meta(
    target_artist: &str,
    target_title: &str,
    cand_artist: &str,
    cand_title: &str,
    cand_duration_sec: u64,
    expected_duration_sec: u64,
    cand_linked_artists: &[String],
) -> Option<bool> {
    let c_title = cand_title.trim();
    if c_title.is_empty() {
        return None;
    }
    if !duration_matches(cand_duration_sec, expected_duration_sec) {
        return None;
    }

    // 1. Normalize artist credits and extract featured artists from both artist & title fields.
    // Parse target and non-empty candidate prefixes independently via strip_own_artist_prefix
    // so credit reconciliation is strictly symmetric regardless of input direction.
    let primary_artist = extract_primary_artist(target_artist);
    let effective_primary = if primary_artist.is_empty() {
        target_artist
    } else {
        &primary_artist
    };
    let target_artist_id = normalize_artist_identity(target_artist);
    let (target_artist_primary, target_artist_featured) =
        split_artist_primary_and_featured(&target_artist_id);
    let core_target_segs = merge_credit_multisets(&target_artist_primary, &target_artist_featured);

    let (stripped_t_title, stripped_t_prefix_raw) =
        strip_own_artist_prefix(target_title, target_artist);
    let (clean_t_title, target_title_featured) =
        extract_featured_artists_from_title(&stripped_t_title);
    let (t_prefix_primary, t_prefix_featured) =
        split_artist_primary_and_featured(&stripped_t_prefix_raw);
    let target_featured = merge_credit_multisets(
        &merge_credit_multisets(&target_artist_featured, &t_prefix_featured),
        &target_title_featured,
    );
    let target_primary_raw = if !t_prefix_primary.is_empty() {
        merge_credit_multisets(&t_prefix_primary, &target_artist_primary)
    } else {
        target_artist_primary
    };
    let target_primary = remove_overlapping_guests(&target_primary_raw, &target_featured);
    let mut target_all_segs = target_primary.clone();
    target_all_segs.extend(target_featured.iter().cloned());

    let effective_primary_norm = normalize_artist_identity(effective_primary);
    let effective_primary_is_featured = !effective_primary_norm.is_empty()
        && split_artist_segments(&effective_primary_norm, false, true)
            .iter()
            .all(|seg| target_featured.iter().any(|g| credits_equivalent(seg, g)));
    let reconciled_primary = if target_primary.is_empty() {
        ""
    } else if target_primary.len() == 1 || effective_primary_is_featured {
        target_primary[0].as_str()
    } else {
        effective_primary
    };

    let cand_artist_empty = cand_artist.trim().is_empty();
    let (mut stripped_c_title, mut stripped_c_prefix_raw) = if !cand_artist_empty {
        strip_own_artist_prefix(c_title, cand_artist)
    } else {
        (c_title.to_owned(), String::new())
    };
    if !cand_artist_empty
        && stripped_c_prefix_raw.is_empty()
        && let Some(first_linked) = cand_linked_artists.first()
        && !first_linked.trim().is_empty()
    {
        (stripped_c_title, stripped_c_prefix_raw) = strip_own_artist_prefix(c_title, first_linked);
    }
    if cand_artist_empty && stripped_c_prefix_raw.is_empty() {
        (stripped_c_title, stripped_c_prefix_raw) = strip_artist_from_cand_title(
            c_title,
            target_artist,
            reconciled_primary,
            &core_target_segs,
        );
        if stripped_c_prefix_raw.is_empty() && !target_primary.is_empty() {
            (stripped_c_title, stripped_c_prefix_raw) = strip_artist_from_cand_title(
                c_title,
                target_artist,
                reconciled_primary,
                &target_primary,
            );
        }
        if stripped_c_prefix_raw.is_empty() && target_all_segs.len() > core_target_segs.len() {
            (stripped_c_title, stripped_c_prefix_raw) = strip_artist_from_cand_title(
                c_title,
                target_artist,
                reconciled_primary,
                &target_all_segs,
            );
        }
    }
    let (clean_c_title, cand_title_featured) =
        extract_featured_artists_from_title(&stripped_c_title);
    let (prefix_primary, prefix_featured) =
        split_artist_primary_and_featured(&stripped_c_prefix_raw);

    let featured_only_target = target_primary.is_empty() && !target_featured.is_empty();
    let roles_compatible =
        |cand_primary_raw: &[String], cand_featured: &[String], combined: &[String]| -> bool {
            let cand_primary = remove_overlapping_guests(cand_primary_raw, cand_featured);
            if featured_only_target {
                return if !cand_featured.is_empty() {
                    cand_primary.len() == 1
                        && matches_core_credits(cand_featured, &target_featured, true)
                } else {
                    let Some((lead, rest)) = combined.split_first() else {
                        return false;
                    };
                    if rest.is_empty() {
                        return false;
                    }
                    let lead_segs = split_artist_segments(lead, false, true);
                    let lead_overlaps_guest =
                        target_all_segs.iter().any(|g| credits_equivalent(lead, g))
                            || (!lead_segs.is_empty()
                                && lead_segs.iter().all(|s| {
                                    target_all_segs.iter().any(|g| credits_equivalent(s, g))
                                }));
                    if lead_overlaps_guest {
                        return false;
                    }
                    if matches_core_credits(rest, &target_all_segs, true) {
                        return true;
                    }
                    let expanded_rest: Vec<String> = rest
                        .iter()
                        .flat_map(|seg| split_artist_segments(seg, false, true))
                        .collect();
                    matches_core_credits(&expanded_rest, &target_all_segs, true)
                };
            }
            if !cand_featured.is_empty() {
                if !target_featured.is_empty() {
                    if !matches_core_credits(&cand_primary, &target_primary, true)
                        || !matches_core_credits(cand_featured, &target_featured, true)
                    {
                        return false;
                    }
                } else if let Some(lead) = target_primary.first()
                    && !cand_primary.first().is_some_and(|cand_lead| {
                        strip_trailing_channel_suffixes(cand_lead, lead) == *lead
                    })
                {
                    return false;
                }
            } else if !target_featured.is_empty()
                && let Some(lead) = target_primary.first()
                && !cand_primary.first().is_some_and(|cand_lead| {
                    strip_trailing_channel_suffixes(cand_lead, lead) == *lead
                })
            {
                return false;
            }
            matches_core_credits(combined, &target_all_segs, true)
        };

    let (cand_all_segs, cand_primary_for_markers, cand_featured_for_markers) = if cand_artist_empty
    {
        let mut inferred = if !stripped_c_prefix_raw.is_empty() {
            stripped_c_prefix_raw.clone()
        } else {
            infer_artist_from_title(c_title, &target_artist_id, &target_all_segs)
        };
        if inferred.is_empty() && !cand_title_featured.is_empty() {
            let primary_id = normalize_artist_identity(reconciled_primary);
            let primary_segs = if !target_primary.is_empty() {
                target_primary.clone()
            } else {
                split_artist_segments(&primary_id, false, true)
            };
            inferred = infer_artist_from_title(c_title, &primary_id, &primary_segs);
        }
        if (!target_artist_id.is_empty() || !target_all_segs.is_empty()) && inferred.is_empty() {
            return None;
        }
        let inferred_norm = normalize_artist_identity(&inferred);
        let (inferred_primary, inferred_featured) =
            split_artist_primary_and_featured(&inferred_norm);
        let cand_primary_raw = if !prefix_primary.is_empty() {
            merge_credit_multisets(&prefix_primary, &inferred_primary)
        } else {
            inferred_primary
        };
        let cand_featured = merge_credit_multisets(
            &merge_credit_multisets(&inferred_featured, &prefix_featured),
            &cand_title_featured,
        );
        let cand_primary = remove_overlapping_guests(&cand_primary_raw, &cand_featured);
        let mut combined = cand_primary.clone();
        combined.extend(cand_featured.iter().cloned());
        if !target_artist_id.is_empty() || !target_all_segs.is_empty() {
            let exact_inferred = !target_artist_id.is_empty()
                && target_featured.is_empty()
                && stripped_t_prefix_raw.is_empty()
                && cand_featured.is_empty()
                && stripped_c_prefix_raw.is_empty()
                && (inferred_norm == target_artist_id
                    || strip_trailing_channel_suffixes(&inferred_norm, &target_artist_id)
                        == target_artist_id);
            let artist_ok =
                exact_inferred || roles_compatible(&cand_primary_raw, &cand_featured, &combined);
            if !artist_ok {
                return None;
            }
        } else if !cand_featured.is_empty() || combined.len() > 1 {
            return None;
        }
        (combined, cand_primary, cand_featured)
    } else {
        let artist_haystack = strip_channel_topic_suffix(cand_artist);
        let cand_artist_id = normalize_artist_identity(artist_haystack);
        let (artist_primary, artist_featured) = split_artist_primary_and_featured(&cand_artist_id);
        let preserve_linked_boundaries = target_primary.is_empty()
            && !cand_linked_artists.is_empty()
            && artist_featured.is_empty()
            && cand_linked_artists.iter().all(|a| {
                let norm = normalize_artist_identity(a);
                !norm.is_empty() && split_artist_primary_and_featured(&norm).1.is_empty()
            });
        let effective_artist_primary = if preserve_linked_boundaries {
            cand_linked_artists
                .iter()
                .map(|a| normalize_artist_identity(a))
                .collect()
        } else {
            artist_primary
        };
        let effective_prefix_primary = if preserve_linked_boundaries && !prefix_primary.is_empty() {
            if prefix_featured.is_empty()
                && (stripped_c_prefix_raw == cand_artist_id
                    || strip_trailing_channel_suffixes(&stripped_c_prefix_raw, &cand_artist_id)
                        == cand_artist_id)
            {
                effective_artist_primary.clone()
            } else {
                reconcile_linked_credits(&prefix_primary, &effective_artist_primary)
            }
        } else {
            prefix_primary
        };
        let cand_primary_raw = if !effective_prefix_primary.is_empty() {
            merge_credit_multisets(&effective_prefix_primary, &effective_artist_primary)
        } else {
            effective_artist_primary
        };
        let cand_featured = merge_credit_multisets(
            &merge_credit_multisets(&artist_featured, &prefix_featured),
            &cand_title_featured,
        );
        let cand_primary = remove_overlapping_guests(&cand_primary_raw, &cand_featured);
        let mut combined = cand_primary.clone();
        combined.extend(cand_featured.iter().cloned());
        if !target_artist_id.is_empty() || !target_all_segs.is_empty() {
            let exact_full_artist = !target_artist_id.is_empty()
                && target_featured.is_empty()
                && stripped_t_prefix_raw.is_empty()
                && cand_featured.is_empty()
                && stripped_c_prefix_raw.is_empty()
                && (cand_artist_id == target_artist_id
                    || strip_trailing_channel_suffixes(&cand_artist_id, &target_artist_id)
                        == target_artist_id);
            let artist_ok =
                exact_full_artist || roles_compatible(&cand_primary_raw, &cand_featured, &combined);
            if !artist_ok {
                return None;
            }
        } else if !cand_featured.is_empty() || combined.len() > 1 {
            return None;
        }
        (combined, cand_primary, cand_featured)
    };

    // Check recording-variant markers on the pure song titles (after removing artist prefixes
    // and verified featured-artist credits) and on the artist credit lists. When the request
    // omits a primary artist, compare reconciled guest credits symmetrically and still reject
    // unambiguous recording-variant primary channels (e.g. "Karaoke Version") while allowing
    // legitimate band names containing ambiguous single words (e.g. "Little Mix", "Live").
    let clean_t_norm = normalize_phrase_space(&clean_t_title);
    let clean_c_norm = normalize_phrase_space(&clean_c_title);
    let target_artist_norm = if target_primary.is_empty() {
        normalize_phrase_space(&target_featured.join(" "))
    } else {
        normalize_phrase_space(&target_all_segs.join(" "))
    };
    let (cand_unspecified_primary_norm, cand_artist_norm) = if target_primary.is_empty() {
        if !cand_featured_for_markers.is_empty() {
            (
                normalize_phrase_space(&cand_primary_for_markers.join(" ")),
                normalize_phrase_space(&cand_featured_for_markers.join(" ")),
            )
        } else if !target_featured.is_empty() && cand_all_segs.len() > 1 {
            (
                normalize_phrase_space(&cand_all_segs[..1].join(" ")),
                normalize_phrase_space(&cand_all_segs[1..].join(" ")),
            )
        } else {
            (
                normalize_phrase_space(&cand_all_segs.join(" ")),
                String::new(),
            )
        }
    } else {
        (
            String::new(),
            normalize_phrase_space(&cand_all_segs.join(" ")),
        )
    };
    for marker in UNWANTED_VARIANT_MARKERS {
        let title_unwanted =
            count_word_phrase(&clean_c_norm, marker) != count_word_phrase(&clean_t_norm, marker);
        let artist_unwanted = count_word_phrase(&cand_artist_norm, marker)
            != count_word_phrase(&target_artist_norm, marker);
        let unspecified_primary_unwanted = !cand_unspecified_primary_norm.is_empty()
            && !AMBIGUOUS_ARTIST_NAME_MARKERS.contains(marker)
            && count_word_phrase(&cand_unspecified_primary_norm, marker) > 0;
        if title_unwanted || artist_unwanted || unspecified_primary_unwanted {
            return None;
        }
    }

    // 2. Symmetric title verification against candidate title ONLY (after featured-credit sync).
    // Require any meaningful parenthetical qualifiers remaining after allowlisted edition
    // cleanup (e.g. "(Official Piano Version)", "(Part II)") to match before token comparison.
    if remaining_paren_qualifiers(&clean_t_title) != remaining_paren_qualifiers(&clean_c_title) {
        return None;
    }
    let target_punct_title = normalize_punct_title(&clean_t_title);
    let cand_punct_title = normalize_punct_title(&clean_c_title);
    // Detect symbol/punctuation-only titles BEFORE musical-key expansion ("#" -> "sharp")
    // so "#" never matches "Sharp", while exact symbol titles ("?", "❤️", "#") match verbatim.
    let target_has_alnum = clean_t_title.chars().any(char::is_alphanumeric);
    let cand_has_alnum = clean_c_title.chars().any(char::is_alphanumeric);
    if !target_has_alnum || !cand_has_alnum {
        if !target_has_alnum
            && !cand_has_alnum
            && !target_punct_title.is_empty()
            && target_punct_title == cand_punct_title
        {
            return Some(true);
        }
        return None;
    }
    let (target_t_tokens, target_parts) = title_tokens_and_parts(&clean_t_title);
    let (cand_t_tokens, raw_cand_parts) = title_tokens_and_parts(&clean_c_title);
    if target_t_tokens.is_empty() || cand_t_tokens.is_empty() {
        return None;
    }
    if target_parts != raw_cand_parts {
        return None;
    }
    // Compare meaningful title tokens directly with multiplicity so repeated words
    // (e.g. "Piano Man - Piano Version") or extra unparenthesized qualifiers never match.
    if target_t_tokens != cand_t_tokens {
        return None;
    }
    // Reject punctuation-mismatched candidates with materially different durations
    // (e.g. Pink Floyd "In the Flesh?" 196s vs "In the Flesh" 255s).
    let exact_punct_title = cand_punct_title == target_punct_title;
    if !exact_punct_title
        && !strict_punctuation_mismatch_duration_matches(cand_duration_sec, expected_duration_sec)
    {
        return None;
    }
    Some(exact_punct_title)
}

pub fn is_strong_track_match(
    target_artist: &str,
    target_title: &str,
    cand_artist: &str,
    cand_title: &str,
    cand_duration_sec: u64,
    expected_duration_sec: u64,
) -> bool {
    evaluate_track_match(
        target_artist,
        target_title,
        cand_artist,
        cand_title,
        cand_duration_sec,
        expected_duration_sec,
    )
    .is_some()
}

fn extract_ytm_text_from_runs(runs: &[Value]) -> String {
    runs.iter()
        .filter_map(|r| r.get("text").and_then(Value::as_str))
        .collect::<String>()
        .trim()
        .to_owned()
}

#[derive(Debug, Default)]
struct YtmArtistMeta {
    text: String,
    linked_artists: Vec<String>,
}

fn is_artist_separator_piece(piece: &str) -> bool {
    let trimmed = piece.trim();
    if trimmed.is_empty() {
        return true;
    }
    let low = trimmed.to_ascii_lowercase();
    matches!(low.as_str(), "," | "&" | "and" | "x" | "/" | ";")
}

fn extract_ytm_artist_meta_from_runs(runs: &[Value]) -> YtmArtistMeta {
    // Partition runs into bullet-delimited ("•" / "·") segments so separate linked artist
    // segments ("Song • Taylor Swift • Kendrick Lamar • 3:20") and partially linked segments
    // (linked "V" + " & " + unlinked "IU") preserve every credited artist while retaining
    // individual linked artist boundaries (e.g. ["Tyler, The Creator", "Kali Uchis"]).
    struct RunSeg<'a> {
        linked_artist_pieces: Vec<String>,
        has_unlinked_artist: bool,
        has_non_artist_link: bool,
        pieces: Vec<&'a str>,
    }
    let mut segments: Vec<RunSeg<'_>> = vec![RunSeg {
        linked_artist_pieces: Vec::new(),
        has_unlinked_artist: false,
        has_non_artist_link: false,
        pieces: Vec::new(),
    }];
    for r in runs {
        let Some(raw) = r.get("text").and_then(Value::as_str) else {
            continue;
        };
        let page_type = r
            .pointer("/navigationEndpoint/browseEndpoint/browseEndpointContextSupportedConfigs/browseEndpointContextMusicConfig/pageType")
            .and_then(Value::as_str)
            .unwrap_or("");
        let browse_id = r
            .pointer("/navigationEndpoint/browseEndpoint/browseId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let is_artist_link = page_type == "MUSIC_PAGE_TYPE_ARTIST" || browse_id.starts_with("UC");
        let has_nav_endpoint = r
            .get("navigationEndpoint")
            .and_then(Value::as_object)
            .is_some_and(|obj| !obj.is_empty());
        let is_non_artist_link = !is_artist_link && has_nav_endpoint;
        for (idx, piece) in raw.split(['•', '·']).enumerate() {
            if idx > 0 {
                segments.push(RunSeg {
                    linked_artist_pieces: Vec::new(),
                    has_unlinked_artist: false,
                    has_non_artist_link: false,
                    pieces: Vec::new(),
                });
            }
            if !piece.is_empty()
                && let Some(cur) = segments.last_mut()
            {
                if is_artist_link && !piece.trim().is_empty() {
                    cur.linked_artist_pieces.push(piece.trim().to_owned());
                    cur.pieces.push(piece);
                } else if is_non_artist_link && !piece.trim().is_empty() {
                    cur.has_non_artist_link = true;
                } else if !is_non_artist_link {
                    if !is_artist_separator_piece(piece) {
                        cur.has_unlinked_artist = true;
                    }
                    cur.pieces.push(piece);
                }
            }
        }
    }
    let join_segment = |pieces: &[&str]| -> String {
        let mut out = String::new();
        for piece in pieces {
            if out.is_empty() {
                out.push_str(piece);
            } else {
                let prev_end = out.chars().next_back();
                let next_start = piece.chars().next();
                if prev_end.is_some_and(char::is_alphanumeric)
                    && next_start.is_some_and(char::is_alphanumeric)
                {
                    out.push_str(", ");
                }
                out.push_str(piece);
            }
        }
        out.trim().to_owned()
    };
    let mut linked_texts = Vec::new();
    let mut all_linked_artists = Vec::new();
    let mut any_unlinked_artist = false;
    for seg in &segments {
        if !seg.linked_artist_pieces.is_empty() {
            let joined = join_segment(&seg.pieces);
            if !joined.is_empty() {
                linked_texts.push(joined);
                all_linked_artists.extend(seg.linked_artist_pieces.iter().cloned());
                if seg.has_unlinked_artist {
                    any_unlinked_artist = true;
                }
            }
        }
    }
    if !linked_texts.is_empty() {
        return YtmArtistMeta {
            text: linked_texts.join(", "),
            linked_artists: if any_unlinked_artist {
                Vec::new()
            } else {
                all_linked_artists
            },
        };
    }
    for seg in &segments {
        if seg.has_non_artist_link {
            continue;
        }
        let s = join_segment(&seg.pieces);
        if s.is_empty() || is_clock_duration_segment(&s) {
            continue;
        }
        let low = s.to_ascii_lowercase();
        if matches!(low.as_str(), "song" | "video" | "single" | "ep") {
            continue;
        }
        return YtmArtistMeta {
            text: s,
            linked_artists: Vec::new(),
        };
    }
    YtmArtistMeta::default()
}

#[cfg(test)]
fn extract_ytm_artist_from_runs(runs: &[Value]) -> String {
    extract_ytm_artist_meta_from_runs(runs).text
}

fn is_clock_duration_segment(seg: &str) -> bool {
    let trimmed = seg.trim();
    if !trimmed.contains(':') {
        return false;
    }
    let parts: Vec<&str> = trimmed.split(':').collect();
    (2..=3).contains(&parts.len())
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
}

fn extract_ytm_duration_from_runs(runs: &[Value]) -> u64 {
    // Parse the trailing clock segment (e.g. "Song • Artist • 3:00 • 0:30" -> 30s) so an
    // album or title that happens to look like a timestamp cannot override the real duration.
    let joined = runs
        .iter()
        .filter_map(|r| r.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("");
    for seg in joined.split(['•', '·']).rev() {
        let s = seg.trim();
        if !s.contains(':') {
            continue;
        }
        let nums: Option<Vec<u64>> = s.split(':').map(|p| p.parse::<u64>().ok()).collect();
        if let Some(parts) = nums {
            let sec = match parts.as_slice() {
                [m, s] if *s < 60 => m.saturating_mul(60).saturating_add(*s),
                [h, m, s] if *m < 60 && *s < 60 => h
                    .saturating_mul(3600)
                    .saturating_add(m.saturating_mul(60))
                    .saturating_add(*s),
                _ => 0,
            };
            if sec > 0 {
                return sec;
            }
        }
    }
    0
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct YtmCandidateMatch {
    video_id: String,
    exact_punct_title: bool,
}

async fn find_ytm_video_id(
    allow_private: bool,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
) -> Option<YtmCandidateMatch> {
    let cleaned = strip_edition_parens(title);
    let query = [artist.trim(), cleaned.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if query.is_empty() {
        return None;
    }
    let res = http_fetch_bytes(
        "https://music.youtube.com/youtubei/v1/search?prettyPrint=false",
        HttpFetchOptions {
            method: Method::POST,
            headers: vec![
                ("content-type".to_owned(), "application/json".to_owned()),
                ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                ("origin".to_owned(), "https://music.youtube.com".to_owned()),
            ],
            body: RequestBody::Json(json!({
                "query": query,
                "params": "EgWKAQIIAWoMEAMQBBAJEAoQBRAV",
                "context": {
                    "client": {
                        "clientName": "WEB_REMIX",
                        "clientVersion": "1.20260804.16.00",
                        "hl": "en",
                        "gl": "US"
                    }
                }
            })),
            timeout_ms: 5_000,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .ok()?;
    if !(200..300).contains(&res.status) {
        return None;
    }
    let root: Value = serde_json::from_slice(&res.body).ok()?;
    pick_best_ytm_video_id(&root, artist, title, expected_duration_sec)
}

fn pick_best_ytm_video_id(
    root: &Value,
    artist: &str,
    title: &str,
    expected_duration_sec: u64,
) -> Option<YtmCandidateMatch> {
    let mut best: Option<((u8, u8, u64, usize), YtmCandidateMatch)> = None;
    let mut order_idx = 0usize;
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        if let Some(obj) = node.as_object() {
            if let Some(item) = obj.get("musicResponsiveListItemRenderer") {
                let vid = item
                    .pointer("/playlistItemData/videoId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if is_youtube_video_id(vid) {
                    let cols = item.get("flexColumns").and_then(Value::as_array);
                    let cand_title = cols
                        .and_then(|c| c.first())
                        .and_then(|c| {
                            c.pointer("/musicResponsiveListItemFlexColumnRenderer/text/runs")
                        })
                        .and_then(Value::as_array)
                        .map(|runs| extract_ytm_text_from_runs(runs))
                        .unwrap_or_default();
                    let meta_runs = cols
                        .and_then(|c| c.get(1))
                        .and_then(|c| {
                            c.pointer("/musicResponsiveListItemFlexColumnRenderer/text/runs")
                        })
                        .and_then(Value::as_array);
                    let cand_artist_meta = meta_runs
                        .map(|runs| extract_ytm_artist_meta_from_runs(runs))
                        .unwrap_or_default();
                    let cand_duration_sec = meta_runs
                        .map(|runs| extract_ytm_duration_from_runs(runs))
                        .unwrap_or(0);
                    if let Some(exact_punct_title) = evaluate_track_match_with_meta(
                        artist,
                        title,
                        &cand_artist_meta.text,
                        &cand_title,
                        cand_duration_sec,
                        expected_duration_sec,
                        &cand_artist_meta.linked_artists,
                    ) {
                        let exact_title_rank = u8::from(!exact_punct_title);
                        let dur_known_rank =
                            u8::from(expected_duration_sec > 0 && cand_duration_sec == 0);
                        let dur_diff = if expected_duration_sec > 0 && cand_duration_sec > 0 {
                            cand_duration_sec.abs_diff(expected_duration_sec)
                        } else {
                            u64::MAX
                        };
                        let rank = (exact_title_rank, dur_known_rank, dur_diff, order_idx);
                        if best.as_ref().is_none_or(|(best_rank, _)| rank < *best_rank) {
                            best = Some((
                                rank,
                                YtmCandidateMatch {
                                    video_id: vid.to_owned(),
                                    exact_punct_title,
                                },
                            ));
                        }
                    }
                    order_idx += 1;
                }
            }
            for v in obj.values() {
                stack.push(v);
            }
        } else if let Some(arr) = node.as_array() {
            // Push in reverse so stack.pop() visits search results in forward order.
            for v in arr.iter().rev() {
                stack.push(v);
            }
        }
    }
    best.map(|(_, picked)| picked)
}

/// Pick the best YouTube adaptive audio format.
///
/// By default (`prefer_webm = false`), `audio/mp4` (AAC) wins so AVFoundation / Safari clients
/// never receive an unplayable WebM container. Clients whose player supports fast-start WebM Opus
/// (`oxideav-mkv` + `oxideav-opus`, e.g. Android) opt in with `preferWebm: true` so `audio/webm`
/// (itag 251) wins over fragmented `audio/mp4` (itag 140). Within each MIME tier, selection
/// delegates to `discover_video::pick_preferred_audio` to preserve original-language preference
/// and DRC deprioritization before comparing bitrate.
fn pick_best_youtube_audio_format(
    formats: &[Value],
    prefer_webm: bool,
) -> Option<(String, u64, String, Option<u64>)> {
    let mut webm: Vec<&Value> = Vec::new();
    let mut mp4: Vec<&Value> = Vec::new();
    let mut other: Vec<&Value> = Vec::new();
    for f in formats {
        let url = f.get("url").and_then(Value::as_str).unwrap_or("").trim();
        let mime = f
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let lower_mime = mime.to_ascii_lowercase();
        if url.is_empty() || !lower_mime.starts_with("audio/") {
            continue;
        }
        let ct = lower_mime.split(';').next().unwrap_or("").trim();
        match ct {
            "audio/webm" => webm.push(f),
            "audio/mp4" => mp4.push(f),
            _ => other.push(f),
        }
    }
    let tiers: [&[&Value]; 3] = if prefer_webm {
        [&webm, &mp4, &other]
    } else {
        // AVFoundation / Safari clients cannot play WebM; never return audio/webm when
        // prefer_webm is false so HLS fallback or the next InnerTube client can supply AAC/HLS.
        [&mp4, &other, &[]]
    };
    let picked = tiers
        .into_iter()
        .find_map(|tier| pick_preferred_audio(tier))?;
    let url = picked.get("url").and_then(Value::as_str)?.trim().to_owned();
    let ct = picked
        .get("mimeType")
        .and_then(Value::as_str)
        .unwrap_or("audio/mp4")
        .to_ascii_lowercase()
        .split(';')
        .next()
        .unwrap_or("audio/mp4")
        .trim()
        .to_owned();
    let dur_ms = value_as_u64(picked.get("approxDurationMs")).unwrap_or(0);
    let content_length = value_as_u64(picked.get("contentLength")).filter(|&len| len > 0);
    Some((url, dur_ms, ct, content_length))
}

fn pick_youtube_audio_stream_from_player(
    player_data: &Value,
    vid: &str,
    prefer_webm: bool,
) -> Option<ResolvedAudio> {
    let ua = player_data
        .get("_ytUserAgent")
        .and_then(Value::as_str)
        .unwrap_or(BROWSER_UA)
        .to_owned();
    let formats = player_data
        .pointer("/streamingData/adaptiveFormats")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let fallback_dur_ms = value_as_u64(player_data.pointer("/videoDetails/lengthSeconds"))
        .unwrap_or(0)
        .saturating_mul(1000);
    let hls_url = player_data
        .pointer("/streamingData/hlsManifestUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|u| u.starts_with("https://") || u.starts_with("http://"));

    if let Some((stream_url, dur_ms, content_type, content_length)) =
        pick_best_youtube_audio_format(formats, prefer_webm)
    {
        return Some(ResolvedAudio {
            source: AudioSource::YouTube,
            stream_url,
            watch_url: format!("https://www.youtube.com/watch?v={vid}"),
            video_id: vid.to_owned(),
            duration_ms: if dur_ms > 0 { dur_ms } else { fallback_dur_ms },
            user_agent: ua,
            content_type,
            content_length,
            is_hls: false,
        });
    }
    let hls_url = hls_url?;
    Some(ResolvedAudio {
        source: AudioSource::YouTube,
        stream_url: hls_url.to_owned(),
        watch_url: format!("https://www.youtube.com/watch?v={vid}"),
        video_id: vid.to_owned(),
        duration_ms: fallback_dur_ms,
        user_agent: ua,
        content_type: "application/vnd.apple.mpegurl".to_owned(),
        content_length: None,
        is_hls: true,
    })
}

async fn resolve_youtube_direct(
    video: &DiscoverVideo,
    vid: &str,
    prefer_webm: bool,
) -> Option<ResolvedAudio> {
    let cfg = video.config();
    match fetch_youtube_innertube_player_for_audio(
        vid,
        &cfg.youtube_api_base,
        cfg.allow_private_urls,
        YoutubePlayerOptions {
            force_refresh: false,
            require_streams: true,
            prefer_seekable: true,
        },
        prefer_webm,
    )
    .await
    {
        Ok(player_data) => {
            if let Some(resolved) =
                pick_youtube_audio_stream_from_player(&player_data, vid, prefer_webm)
            {
                record_success(AudioSource::YouTube);
                return Some(resolved);
            }
            None
        }
        Err(err) => {
            if err.status() == 415 {
                // Format incompatibility for this caller (e.g. WebM-only track requested with
                // preferWebm=false) is not a provider outage; do not trip the shared cooldown.
                return None;
            }
            if err.message().to_ascii_lowercase().contains("not a bot") {
                record_bot_blocked(AudioSource::YouTube);
            } else {
                record_failure(AudioSource::YouTube);
            }
            None
        }
    }
}

fn parse_home_relay_audio(
    data: &Value,
    video_id: &str,
    watch_url: &str,
    prefer_webm: bool,
) -> Option<ResolvedAudio> {
    let audio_q = data
        .get("qualities")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter().find(|q| {
                q.get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.eq_ignore_ascii_case("audio"))
            })
        })?;
    let stream_url = audio_q
        .get("streamUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_owned();
    if !stream_url.starts_with("http://") && !stream_url.starts_with("https://") {
        return None;
    }
    let codec = audio_q
        .get("codec")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let content_type = if codec == "opus" || codec == "webm" {
        if !prefer_webm {
            return None;
        }
        "audio/webm"
    } else if codec == "aac" || codec == "mp4a" || codec == "m4a" || codec == "mp4" {
        "audio/mp4"
    } else if codec == "mp3" {
        "audio/mpeg"
    } else {
        // Require explicit audio codec metadata; never mislabel an unknown/video stream as audio/mp4.
        return None;
    };
    let dur_ms = data
        .get("duration")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .saturating_mul(1000);
    Some(ResolvedAudio {
        source: AudioSource::HomeRelay,
        stream_url,
        watch_url: watch_url.to_owned(),
        video_id: video_id.to_owned(),
        duration_ms: dur_ms,
        user_agent: String::new(),
        content_type: content_type.to_owned(),
        content_length: None,
        is_hls: false,
    })
}

async fn resolve_home_relay(
    video: &DiscoverVideo,
    video_id: &str,
    prefer_webm: bool,
) -> Option<(ResolvedAudio, String)> {
    if !is_youtube_video_id(video_id) {
        return None;
    }
    let relay_cfg = video.active_home_relay_config()?;
    let watch_url = format!("https://www.youtube.com/watch?v={video_id}");
    match video
        .watch_via_home_relay_with_config(&relay_cfg, &watch_url, "audio", true)
        .await
    {
        Ok(data) => {
            let resolved = parse_home_relay_audio(&data, video_id, &watch_url, prefer_webm)?;
            record_success(AudioSource::HomeRelay);
            Some((resolved, relay_cfg.signature))
        }
        Err(_) => {
            record_failure(AudioSource::HomeRelay);
            None
        }
    }
}

fn build_audio_cache_key(
    video_id: &str,
    artist: &str,
    title: &str,
    duration_sec: u64,
    prefer_webm: bool,
) -> String {
    if is_youtube_video_id(video_id) {
        json!(["vid", video_id, prefer_webm]).to_string()
    } else {
        json!([
            "meta",
            artist.to_lowercase(),
            title.to_lowercase(),
            duration_sec,
            prefer_webm
        ])
        .to_string()
    }
}

/// Resolves the authentic YouTube audio stream directly or via the configured Home Relay.
pub async fn resolve_audio(video: &DiscoverVideo, payload: Value) -> Result<Value, HttpError> {
    let video_id = payload
        .get("videoId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let artist = payload
        .get("artist")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let title = payload
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let duration_sec = payload
        .get("durationSec")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let prefer_webm = payload
        .get("preferWebm")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut exclude: HashSet<AudioSource> = HashSet::new();
    if let Some(arr) = payload.get("excludeSources").and_then(Value::as_array) {
        for v in arr {
            if let Some(s) = v.as_str().and_then(AudioSource::from_str_id) {
                exclude.insert(s);
            }
        }
    }
    if video_id.is_empty() && artist.is_empty() && title.is_empty() {
        return Err(HttpError::new(400, "videoId, artist, or title is required"));
    }

    let active_relay_sig = video.active_home_relay_config().map(|c| c.signature);
    let cache_key = build_audio_cache_key(&video_id, &artist, &title, duration_sec, prefer_webm);
    if let Some(hit) = lookup_cache(&cache_key, &exclude, active_relay_sig.as_deref()) {
        return Ok(hit.to_json());
    }

    let now = now_ms();
    let yt_ok =
        !exclude.contains(&AudioSource::YouTube) && is_source_available(AudioSource::YouTube, now);
    let relay_ok = !exclude.contains(&AudioSource::HomeRelay)
        && active_relay_sig.is_some()
        && is_source_available(AudioSource::HomeRelay, now);

    let metadata_derived = !is_youtube_video_id(&video_id);
    // Allow YTM search whenever either direct YouTube OR Home Relay is eligible, so a
    // direct YouTube bot-check cooldown never blocks healthy Home Relay metadata playback.
    let (resolved_vid, ytm_exact_punct_title) = if !metadata_derived {
        (video_id.clone(), true)
    } else if yt_ok || relay_ok {
        let cfg = video.config();
        match find_ytm_video_id(cfg.allow_private_urls, &artist, &title, duration_sec).await {
            Some(picked) => (picked.video_id, picked.exact_punct_title),
            None => (String::new(), true),
        }
    } else {
        (String::new(), true)
    };

    let mut winner: Option<ResolvedAudio> = None;
    let mut winner_relay_sig: Option<String> = None;
    if is_youtube_video_id(&resolved_vid) {
        if yt_ok {
            winner = resolve_youtube_direct(video, &resolved_vid, prefer_webm).await;
        }
        if winner.is_none()
            && !exclude.contains(&AudioSource::HomeRelay)
            && is_source_available(AudioSource::HomeRelay, now)
        {
            if let Some((audio, used_sig)) =
                resolve_home_relay(video, &resolved_vid, prefer_webm).await
            {
                winner = Some(audio);
                winner_relay_sig = Some(used_sig);
            }
        }
    }

    if let Some(audio) = winner {
        let resolved_dur_sec = if audio.duration_ms > 0 {
            (audio.duration_ms + 500) / 1000
        } else {
            0
        };
        if !metadata_derived
            || resolved_duration_matches(resolved_dur_sec, duration_sec, ytm_exact_punct_title)
        {
            record_success(audio.source);
            store_cache(&cache_key, &audio, winner_relay_sig.as_deref());
            return Ok(audio.to_json());
        }
    }

    let failure_vid = if metadata_derived {
        ""
    } else {
        resolved_vid.as_str()
    };
    let bot_blocked = is_youtube_bot_blocked(now_ms());
    let msg = if bot_blocked {
        "YouTube is bot-checking this network — switch network or VPN, or play from your library / Soulseek."
    } else {
        "YouTube audio is unavailable right now — try your library or Soulseek."
    };
    Ok(json!({
        "source": Value::Null,
        "streamUrl": "",
        "watchUrl": "",
        "videoId": failure_vid,
        "durationMs": 0,
        "userAgent": "",
        "contentType": "",
        "contentLength": Value::Null,
        "isHls": false,
        "networkBlocked": bot_blocked,
        "error": msg,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_audio_format_respects_prefer_webm_over_bitrate() {
        let formats = vec![
            json!({
                "mimeType": "video/mp4; codecs=\"avc1.640028\"",
                "bitrate": 2_500_000,
                "url": "https://rr1.googlevideo.com/video",
            }),
            json!({
                "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
                "bitrate": 131_072,
                "approxDurationMs": "245120",
                "contentLength": "5818745",
                "url": "https://rr1.googlevideo.com/aac128",
            }),
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 128_000,
                "approxDurationMs": "245000",
                "contentLength": "5956710",
                "url": "https://rr1.googlevideo.com/opus128",
            }),
        ];
        let webm = pick_best_youtube_audio_format(&formats, true).expect("expected webm candidate");
        assert_eq!(webm.0, "https://rr1.googlevideo.com/opus128");
        assert_eq!(webm.1, 245_000);
        assert_eq!(webm.2, "audio/webm");
        assert_eq!(webm.3, Some(5_956_710));

        let mp4 = pick_best_youtube_audio_format(&formats, false).expect("expected mp4 candidate");
        assert_eq!(mp4.0, "https://rr1.googlevideo.com/aac128");
        assert_eq!(mp4.1, 245_120);
        assert_eq!(mp4.2, "audio/mp4");
        assert_eq!(mp4.3, Some(5_818_745));
    }

    #[test]
    fn youtube_audio_format_prefers_non_drc_original_and_falls_back_cleanly() {
        let formats = vec![
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 160_000,
                "isDrc": true,
                "approxDurationMs": "245000",
                "contentLength": 5_956_710u64,
                "url": "https://rr1.googlevideo.com/opus160-drc",
            }),
            json!({
                "mimeType": "audio/webm; codecs=\"opus\"",
                "bitrate": 140_000,
                "approxDurationMs": "245000",
                "contentLength": 5_100_000u64,
                "url": "https://rr1.googlevideo.com/opus140-orig",
            }),
        ];
        let picked = pick_best_youtube_audio_format(&formats, true).expect("expected non-drc webm");
        assert_eq!(picked.0, "https://rr1.googlevideo.com/opus140-orig");
        assert_eq!(picked.3, Some(5_100_000));

        let fallback_formats = vec![
            json!({
                "mimeType": "AUDIO/OGG; codecs=\"vorbis\"",
                "bitrate": 96_000,
                "contentLength": "0",
                "url": "https://rr1.googlevideo.com/ogg96",
            }),
            json!({
                "mimeType": "AUDIO/OGG; codecs=\"vorbis\"",
                "bitrate": 128_000,
                "contentLength": "not-a-number",
                "url": "https://rr1.googlevideo.com/ogg128",
            }),
        ];
        let picked_other =
            pick_best_youtube_audio_format(&fallback_formats, true).expect("expected ogg fallback");
        assert_eq!(picked_other.0, "https://rr1.googlevideo.com/ogg128");
        assert_eq!(picked_other.2, "audio/ogg");
        assert_eq!(picked_other.3, None);

        let zero_str = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "contentLength": "0",
            "url": "https://rr1.googlevideo.com/zero-str",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&zero_str, true)
                .expect("expected zero-str")
                .3,
            None
        );

        let zero_num = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "contentLength": 0u64,
            "url": "https://rr1.googlevideo.com/zero-num",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&zero_num, true)
                .expect("expected zero-num")
                .3,
            None
        );

        let missing_len = vec![json!({
            "mimeType": "audio/webm; codecs=\"opus\"",
            "bitrate": 128_000,
            "url": "https://rr1.googlevideo.com/no-len",
        })];
        assert_eq!(
            pick_best_youtube_audio_format(&missing_len, true)
                .expect("expected missing-len")
                .3,
            None
        );
    }

    #[test]
    fn youtube_audio_falls_back_to_hls_manifest_when_direct_formats_missing() {
        let player_data = json!({
            "_ytUserAgent": "com.google.visionos.youtube/1.04(RealityDevice17,1; U; CPU visionOS 26_6_0 like Mac OS X; US)",
            "videoDetails": { "lengthSeconds": "201" },
            "streamingData": {
                "adaptiveFormats": [],
                "hlsManifestUrl": "https://manifest.googlevideo.com/api/manifest/hls_variant/id/VQH8ZTgna3Q/file/index.m3u8"
            }
        });
        let resolved = pick_youtube_audio_stream_from_player(&player_data, "VQH8ZTgna3Q", true)
            .expect("expected hls fallback");
        assert_eq!(resolved.source, AudioSource::YouTube);
        assert!(resolved.is_hls);
        assert_eq!(resolved.content_type, "application/vnd.apple.mpegurl");
        assert_eq!(resolved.duration_ms, 201_000);
        assert!(resolved.stream_url.contains("hls_variant"));
        assert!(resolved.content_length.is_none());

        // When prefer_webm is false (Safari/AVFoundation) and only WebM + HLS are available,
        // HLS must win over unplayable WebM; when prefer_webm is true, WebM still wins.
        let webm_and_hls = json!({
            "_ytUserAgent": "com.google.visionos.youtube/1.04(RealityDevice17,1; U; CPU visionOS 26_6_0 like Mac OS X; US)",
            "videoDetails": { "lengthSeconds": "201" },
            "streamingData": {
                "adaptiveFormats": [{
                    "mimeType": "audio/webm; codecs=\"opus\"",
                    "bitrate": 140_000,
                    "url": "https://rr1.googlevideo.com/opus140"
                }],
                "hlsManifestUrl": "https://manifest.googlevideo.com/api/manifest/hls_variant/id/VQH8ZTgna3Q/file/index.m3u8"
            }
        });
        let safari_pick =
            pick_youtube_audio_stream_from_player(&webm_and_hls, "VQH8ZTgna3Q", false)
                .expect("expected hls for non-webm client");
        assert!(safari_pick.is_hls);
        assert_eq!(safari_pick.content_type, "application/vnd.apple.mpegurl");
        let webm_pick = pick_youtube_audio_stream_from_player(&webm_and_hls, "VQH8ZTgna3Q", true)
            .expect("expected webm for webm-capable client");
        assert!(!webm_pick.is_hls);
        assert_eq!(webm_pick.content_type, "audio/webm");

        // When prefer_webm is false and only WebM is present (no AAC, no HLS), return None
        // instead of handing Safari/AVFoundation an unplayable WebM container.
        let webm_only = json!({
            "videoDetails": { "lengthSeconds": "201" },
            "streamingData": {
                "adaptiveFormats": [{
                    "mimeType": "audio/webm; codecs=\"opus\"",
                    "bitrate": 140_000,
                    "url": "https://rr1.googlevideo.com/opus140"
                }]
            }
        });
        assert!(pick_youtube_audio_stream_from_player(&webm_only, "VQH8ZTgna3Q", false).is_none());
        assert!(pick_youtube_audio_stream_from_player(&webm_only, "VQH8ZTgna3Q", true).is_some());
    }

    #[test]
    fn strict_track_match_rejects_stems_remixes_and_mashup_edits() {
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Other Performer",
            "Linkin Park - Faint",
            162,
            162,
        ));
        assert!(!is_strong_track_match(
            "Arctic Monkeys",
            "R U Mine?",
            "Arctic Monkeys (First to Eleven Stems)",
            "R U Mine - Mix Stems Clicktrack",
            218,
            201,
        ));
        assert!(!is_strong_track_match(
            "Rammstein",
            "Ich Will",
            "Alex Santana / Rammstein",
            "Ich Will (Down Re-mix)",
            236,
            217,
        ));
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "DIGANTA",
            "Faint (Linkin Park) x Sinais (Bianca Oblivion & ONHELL) - POLAR BEAT EDIT",
            158,
            162,
        ));
        assert!(is_strong_track_match(
            "Arctic Monkeys",
            "R U Mine?",
            "Arctic Monkeys",
            "R U Mine?",
            201,
            201,
        ));
        assert!(is_strong_track_match(
            "Rammstein",
            "Ich Will",
            "Rammstein",
            "Ich Will",
            217,
            217,
        ));
        assert!(is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint",
            162,
            162,
        ));
        assert!(is_strong_track_match(
            "YOASOBI",
            "夜に駆ける",
            "YOASOBI",
            "夜に駆ける",
            261,
            261,
        ));
        assert!(!is_strong_track_match(
            "YOASOBI",
            "夜に駆ける",
            "Other Artist",
            "夜に駆ける",
            261,
            261,
        ));
        // Distinct Roman numeral parts (V vs X) must not match, and exact single-letter titles work.
        assert!(!is_strong_track_match(
            "Bach",
            "Suite Part V",
            "Bach",
            "Suite Part X",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Bach",
            "Suite Part V",
            "Bach",
            "Suite Part V",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Kendrick Lamar",
            "i",
            "Kendrick Lamar",
            "i",
            232,
            232,
        ));
        assert!(!is_strong_track_match(
            "Kendrick Lamar",
            "i",
            "Kendrick Lamar",
            "u",
            232,
            232,
        ));
        assert!(is_strong_track_match(
            "Artist", "A", "Artist", "A", 180, 180
        ));
        assert!(!is_strong_track_match(
            "Artist", "A", "Artist", "B", 180, 180
        ));
        assert!(is_strong_track_match(
            "V",
            "Slow Dancing",
            "V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            "Other Performer",
            "Slow Dancing",
            187,
            187,
        ));
        // Mixed YouTube Music metadata runs ("Song • V • Layover • 3:07" and album-name spoofing).
        let ytm_v_runs = vec![
            json!({"text": "Song"}),
            json!({"text": " • "}),
            json!({
                "text": "V",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC1234567890abcdef1234",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                            }
                        }
                    }
                }
            }),
            json!({"text": " • "}),
            json!({"text": "Layover"}),
            json!({"text": " • "}),
            json!({"text": "3:07"}),
        ];
        let extracted_v = extract_ytm_artist_from_runs(&ytm_v_runs);
        assert_eq!(extracted_v, "V");
        assert_eq!(extract_ytm_duration_from_runs(&ytm_v_runs), 187);
        assert!(is_strong_track_match(
            "V",
            "Slow Dancing",
            &extracted_v,
            "Slow Dancing",
            extract_ytm_duration_from_runs(&ytm_v_runs),
            187,
        ));
        // Single-letter artist "V" must NOT match "DJ V".
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            "DJ V",
            "Slow Dancing",
            187,
            187,
        ));
        // Multiple separate YTM artist runs ("V" + "IU") must keep segment boundaries.
        let collab_runs = vec![
            json!({"text": "Song"}),
            json!({"text": " • "}),
            json!({
                "text": "V",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC1234567890abcdef1234",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                            }
                        }
                    }
                }
            }),
            json!({"text": " & "}),
            json!({
                "text": "IU",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC9999999999abcdef1234",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                            }
                        }
                    }
                }
            }),
            json!({"text": " • "}),
            json!({"text": "3:00"}),
            json!({"text": " • "}),
            json!({"text": "0:30"}),
        ];
        let collab_artist = extract_ytm_artist_from_runs(&collab_runs);
        assert_eq!(collab_artist, "V & IU");
        // Solo request "V" must NOT accept a duet "V & IU"; exact duet "V, IU" matches.
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            &collab_artist,
            "Slow Dancing",
            187,
            187,
        ));
        // Partially linked YTM artist runs (linked "V" + " & " + unlinked "IU") must preserve
        // unlinked co-artists so solo "V" still rejects the duet.
        let partial_collab_runs = vec![
            json!({"text": "Song"}),
            json!({"text": " • "}),
            json!({
                "text": "V",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC1234567890abcdef1234",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                            }
                        }
                    }
                }
            }),
            json!({"text": " & "}),
            json!({"text": "IU"}),
            json!({"text": " • "}),
            json!({"text": "3:07"}),
        ];
        let partial_artist = extract_ytm_artist_from_runs(&partial_collab_runs);
        assert_eq!(partial_artist, "V & IU");
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            &partial_artist,
            "Slow Dancing",
            187,
            187,
        ));
        assert!(is_strong_track_match(
            "V, IU",
            "Slow Dancing",
            &partial_artist,
            "Slow Dancing",
            187,
            187,
        ));
        // Inverse collaboration case: target "V, IU" must extract primary artist "V" and reject sole "IU".
        assert_eq!(extract_primary_artist("V, IU"), "V");
        assert!(!is_strong_track_match(
            "V, IU",
            "Slow Dancing",
            "IU",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(is_strong_track_match(
            "V, IU",
            "Slow Dancing",
            &collab_artist,
            "Slow Dancing",
            187,
            187,
        ));
        // Identical artist-prefixed titles must match symmetrically, while distinct movements
        // with extra words before the separator must NOT be stripped into false matches.
        assert!(is_strong_track_match(
            "Bach",
            "Bach: Goldberg Variations",
            "Bach",
            "Bach: Goldberg Variations",
            240,
            240,
        ));
        assert!(!is_strong_track_match(
            "Bach",
            "Bach: Suite I - Prelude",
            "Bach",
            "Bach: Suite II - Prelude",
            240,
            240,
        ));
        assert!(!is_strong_track_match(
            "Bach",
            "Bach: I - Prelude",
            "Bach",
            "Bach: V - Prelude",
            240,
            240,
        ));
        // Ordered part identifiers prevent swapped numeric associations ("Suite 1 Part 2" vs "Suite 2 Part 1").
        assert!(!is_strong_track_match(
            "Bach",
            "Suite 1 Part 2",
            "Bach",
            "Suite 2 Part 1",
            200,
            200,
        ));
        // Remixed / mixed variant markers must be rejected when absent from the target.
        assert!(!is_strong_track_match(
            "Daft Punk",
            "One More Time",
            "Daft Punk",
            "One More Time (Remixed)",
            320,
            320,
        ));
        assert!(!is_strong_track_match(
            "Daft Punk",
            "One More Time",
            "Daft Punk",
            "One More Time (Mixed)",
            320,
            320,
        ));
        // Movement numbers inside remaster parens must be preserved ("No. 1" vs "No. 2").
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude (No. 1 - Remastered)",
            "Chopin",
            "Prelude (No. 2 - Remastered)",
            180,
            180,
        ));
        assert!(is_strong_track_match(
            "Chopin",
            "Prelude (No. 1 - Remastered)",
            "Chopin",
            "Prelude (No. 1 - Remastered)",
            180,
            180,
        ));
        // Multi-token artists must keep distinguishing single-letter tokens ("DJ V" != "DJ M").
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M",
            "Slow Dancing",
            187,
            187,
        ));
        // Artist prefix stripping must accept full artist names with stop words ("The Beatles").
        assert!(is_strong_track_match(
            "The Beatles",
            "The Beatles - Yesterday",
            "The Beatles",
            "Yesterday",
            125,
            125,
        ));
        // Artist name containing a variant word ("Little Mix") must not mask "(Mix)" in the title.
        assert!(!is_strong_track_match(
            "Little Mix",
            "Black Magic",
            "Little Mix",
            "Black Magic (Mix)",
            211,
            211,
        ));
        assert!(is_strong_track_match(
            "Little Mix",
            "Black Magic",
            "Little Mix",
            "Black Magic",
            211,
            211,
        ));
        // Distinct musical keys (E Minor vs B Minor, A Minor vs E Minor) must not match.
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude in E Minor",
            "Chopin",
            "Prelude in B Minor",
            180,
            180,
        ));
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude in A Minor",
            "Chopin",
            "Prelude in E Minor",
            180,
            180,
        ));
        // Separate candidate artists ("DJ M, V", "DJ M feat. V") must not combine to match "DJ V".
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M, V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M feat. V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ, V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M feat.V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M,V",
            "Slow Dancing",
            187,
            187,
        ));
        assert!(!is_strong_track_match(
            "DJ V",
            "Slow Dancing",
            "DJ M&V",
            "Slow Dancing",
            187,
            187,
        ));
        // Single-token primary artist must not match a different performer's full name.
        assert!(!is_strong_track_match(
            "Simon & Garfunkel",
            "The Sound of Silence",
            "Paul Simon",
            "The Sound of Silence",
            185,
            185,
        ));
        assert!(is_strong_track_match(
            "Simon & Garfunkel",
            "The Sound of Silence",
            "Simon & Garfunkel - Topic",
            "The Sound of Silence",
            185,
            185,
        ));
        // Official edition parens must never erase variant markers like "(Official Remix)".
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint - Linkin Park (Official Remix)",
            162,
            162,
        ));
        assert!(is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint - Linkin Park (Official Audio)",
            162,
            162,
        ));
        // Repeated variant markers (e.g. "Live and Let Die (Live)") must match in both directions.
        assert!(!is_strong_track_match(
            "Wings",
            "Live and Let Die",
            "Wings",
            "Live and Let Die (Live)",
            193,
            193,
        ));
        assert!(!is_strong_track_match(
            "Wings",
            "Live and Let Die (Live)",
            "Wings",
            "Live and Let Die",
            193,
            193,
        ));
        assert!(is_strong_track_match(
            "Wings",
            "Live and Let Die",
            "Wings",
            "Live and Let Die",
            193,
            193,
        ));
        assert!(is_strong_track_match(
            "Wings",
            "Live and Let Die (Live)",
            "Wings",
            "Live and Let Die (Live)",
            193,
            193,
        ));
        // Tribute bands containing the target artist name must be rejected.
        assert!(!is_strong_track_match(
            "Pink Floyd",
            "Money",
            "The Australian Pink Floyd Show",
            "Money",
            382,
            382,
        ));
        assert!(is_strong_track_match(
            "Pink Floyd",
            "Money",
            "Pink Floyd - Topic",
            "Money",
            382,
            382,
        ));
        // Punctuation in artist names (e.g. "+44" vs "44") must be preserved.
        assert!(!is_strong_track_match(
            "+44",
            "When Your Heart Stops Beating",
            "44",
            "When Your Heart Stops Beating",
            192,
            192,
        ));
        assert!(is_strong_track_match(
            "+44",
            "When Your Heart Stops Beating",
            "+44 - Topic",
            "When Your Heart Stops Beating",
            192,
            192,
        ));
        // Punctuation-only artists must never bypass verification.
        assert!(!is_strong_track_match(
            "!!!",
            "Me and Giuliani Down by the School Yard",
            "Other Artist",
            "Me and Giuliani Down by the School Yard",
            543,
            543,
        ));
        assert!(is_strong_track_match(
            "!!!",
            "Me and Giuliani Down by the School Yard",
            "!!!",
            "Me and Giuliani Down by the School Yard",
            543,
            543,
        ));
        // Unofficial artist qualifiers must never be stripped as edition noise.
        assert!(!is_strong_track_match(
            "Pink Floyd",
            "Money",
            "Pink Floyd (Unofficial Orchestra)",
            "Money",
            382,
            382,
        ));
        // Compound band names with commas or "&" must match every core segment,
        // and multi-artist collaborations ("V & IU") must match YTM comma-joined credits ("V, IU").
        assert!(!is_strong_track_match(
            "Simon & Garfunkel",
            "The Sound of Silence",
            "Simon & Garfunkel (Unofficial Orchestra)",
            "The Sound of Silence",
            185,
            185,
        ));
        assert!(!is_strong_track_match(
            "Earth, Wind & Fire",
            "September",
            "Earth, Wind & Fire (Unofficial Orchestra)",
            "September",
            215,
            215,
        ));
        assert!(is_strong_track_match(
            "Earth, Wind & Fire",
            "September",
            "Earth, Wind & Fire - Topic",
            "September",
            215,
            215,
        ));
        assert!(is_strong_track_match(
            "V & IU",
            "Love wins all",
            "V, IU",
            "Love wins all",
            271,
            271,
        ));
        assert!(!is_strong_track_match(
            "+44",
            "When Your Heart Stops Beating",
            "+44",
            "44 - When Your Heart Stops Beating",
            192,
            192,
        ));
        assert!(!is_strong_track_match(
            "Wings feat. Live",
            "Live and Let Die",
            "Wings",
            "Live and Let Die",
            193,
            193,
        ));
        assert!(!is_strong_track_match(
            "Wings feat. Live",
            "Live and Let Die",
            "",
            "Wings - Live and Let Die",
            193,
            193,
        ));
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint (Official Mash-Up)",
            162,
            162,
        ));
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint (Official Vocals Only)",
            162,
            162,
        ));
        assert!(is_strong_track_match(
            "V & IU",
            "Love wins all",
            "",
            "V, IU - Love wins all",
            271,
            271,
        ));
        assert!(is_strong_track_match(
            "V & IU",
            "Love wins all",
            "V, IU",
            "V, IU - Love wins all",
            271,
            271,
        ));
        assert!(is_strong_track_match(
            "V & IU",
            "Love wins all",
            "",
            "Love wins all - V, IU (Official Audio)",
            271,
            271,
        ));
        assert!(!is_strong_track_match(
            "Daft Punk",
            "One More Time",
            "Daft Punk",
            "One More Time (Official Piano Version)",
            320,
            320,
        ));
        assert!(!is_strong_track_match(
            "Daft Punk",
            "One More Time",
            "Daft Punk",
            "One More Time - Piano Version",
            320,
            320,
        ));
        assert!(!is_strong_track_match(
            "Daft Punk",
            "One More Time",
            "Daft Punk",
            "One More Time - Punk Version",
            320,
            320,
        ));
        assert!(!is_strong_track_match(
            "Years & Years",
            "King",
            "Years",
            "King",
            215,
            215,
        ));
        assert!(!is_strong_track_match(
            "Years & Years",
            "King",
            "",
            "Years - King - Years",
            215,
            215,
        ));
        assert!(!is_strong_track_match(
            "Years & Years",
            "Years of Love",
            "",
            "Years of Love - Years & Love - Love & Years",
            215,
            215,
        ));
        assert!(!is_strong_track_match(
            "Billy Joel",
            "Piano Man",
            "Billy Joel",
            "Piano Man - Piano Version",
            339,
            339,
        ));
        // Split YTM title runs must be concatenated before matching so variants are not dropped.
        let split_title_runs = vec![
            serde_json::json!({ "text": "Piano Man" }),
            serde_json::json!({ "text": " - Piano Version" }),
        ];
        assert_eq!(
            extract_ytm_text_from_runs(&split_title_runs),
            "Piano Man - Piano Version"
        );
        assert!(!is_strong_track_match(
            "Billy Joel",
            "Piano Man",
            "Billy Joel",
            &extract_ytm_text_from_runs(&split_title_runs),
            339,
            339,
        ));
        // Short tracks (e.g. 10s intro) must accept exact duration and reject 60s mismatches.
        assert!(is_strong_track_match(
            "Daft Punk",
            "Intro",
            "Daft Punk",
            "Intro",
            10,
            10,
        ));
        assert!(!is_strong_track_match(
            "Daft Punk",
            "Intro",
            "Daft Punk",
            "Intro",
            60,
            10,
        ));
        assert!(duration_matches(10, 10));
        assert!(!duration_matches(60, 10));
        // Explicitly requested featured artists must not match solo recordings.
        assert!(!is_strong_track_match(
            "Taylor Swift feat. Kendrick Lamar",
            "Bad Blood",
            "Taylor Swift",
            "Bad Blood",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Taylor Swift feat. Kendrick Lamar",
            "Bad Blood",
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            200,
            200,
        ));
        // Exact punctuation + duration match must win regardless of YTM result order
        // (e.g. Pink Floyd "In the Flesh?" 3:16 vs "In the Flesh" 4:15).
        let make_ytm_item = |vid: &str, t: &str, a: &str, dur: &str| {
            serde_json::json!({
                "musicResponsiveListItemRenderer": {
                    "playlistItemData": { "videoId": vid },
                    "flexColumns": [
                        { "musicResponsiveListItemFlexColumnRenderer": { "text": { "runs": [{ "text": t }] } } },
                        {
                            "musicResponsiveListItemFlexColumnRenderer": {
                                "text": {
                                    "runs": [
                                        {
                                            "text": a,
                                            "navigationEndpoint": {
                                                "browseEndpoint": {
                                                    "browseEndpointContextSupportedConfigs": {
                                                        "browseEndpointContextMusicConfig": {
                                                            "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                                                        }
                                                    }
                                                }
                                            }
                                        },
                                        { "text": " • " },
                                        { "text": dur }
                                    ]
                                }
                            }
                        }
                    ]
                }
            })
        };
        let item_q = make_ytm_item("fleshQ12345", "In the Flesh?", "Pink Floyd", "3:16");
        let item_plain = make_ytm_item("fleshP12345", "In the Flesh", "Pink Floyd", "4:15");
        let order_a = serde_json::json!({ "contents": [item_plain.clone(), item_q.clone()] });
        let order_b = serde_json::json!({ "contents": [item_q.clone(), item_plain.clone()] });
        assert_eq!(
            pick_best_ytm_video_id(&order_a, "Pink Floyd", "In the Flesh?", 196)
                .map(|m| m.video_id)
                .as_deref(),
            Some("fleshQ12345")
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_b, "Pink Floyd", "In the Flesh?", 196)
                .map(|m| m.video_id)
                .as_deref(),
            Some("fleshQ12345")
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_a, "Pink Floyd", "In the Flesh", 255)
                .map(|m| m.video_id)
                .as_deref(),
            Some("fleshP12345")
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_b, "Pink Floyd", "In the Flesh", 255)
                .map(|m| m.video_id)
                .as_deref(),
            Some("fleshP12345")
        );
        // Single-candidate punctuation mismatch with materially different duration must be
        // rejected in BOTH directions (including final resolved-duration validation).
        let only_plain = serde_json::json!({ "contents": [item_plain.clone()] });
        let only_q = serde_json::json!({ "contents": [item_q.clone()] });
        assert_eq!(
            pick_best_ytm_video_id(&only_plain, "Pink Floyd", "In the Flesh?", 196),
            None
        );
        assert_eq!(
            pick_best_ytm_video_id(&only_q, "Pink Floyd", "In the Flesh", 255),
            None
        );
        assert!(!resolved_duration_matches(255, 196, false));
        assert!(!resolved_duration_matches(196, 255, false));
        assert!(resolved_duration_matches(202, 201, false));
        // Artist-prefixed target titles must strip the prefix before punctuation ranking,
        // even when no expected duration is provided.
        assert_eq!(
            pick_best_ytm_video_id(&order_a, "Pink Floyd", "Pink Floyd - In the Flesh?", 0)
                .map(|m| (m.video_id, m.exact_punct_title)),
            Some(("fleshQ12345".to_owned(), true))
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_b, "Pink Floyd", "Pink Floyd - In the Flesh?", 0)
                .map(|m| (m.video_id, m.exact_punct_title)),
            Some(("fleshQ12345".to_owned(), true))
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_a, "Pink Floyd", "Pink Floyd - In the Flesh", 0)
                .map(|m| (m.video_id, m.exact_punct_title)),
            Some(("fleshP12345".to_owned(), true))
        );
        assert_eq!(
            pick_best_ytm_video_id(&order_b, "Pink Floyd", "Pink Floyd - In the Flesh", 0)
                .map(|m| (m.video_id, m.exact_punct_title)),
            Some(("fleshP12345".to_owned(), true))
        );
        // Equivalent featured-artist credits across artist and title fields must match,
        // while rejecting solo-vs-duet substitutions in both directions.
        assert!(is_strong_track_match(
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift",
            "Bad Blood",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Taylor Swift",
            "Bad Blood",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Taylor Swift",
            "Bad Blood",
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            200,
            200,
        ));
        // Featured artist whose name contains a variant word ("Little Mix") must match across
        // artist and title fields while still rejecting actual "(Mix)" recording variants.
        assert!(is_strong_track_match(
            "Nathan Dawe",
            "No Time for Tears (feat. Little Mix)",
            "Nathan Dawe, Little Mix",
            "No Time for Tears",
            196,
            196,
        ));
        assert!(is_strong_track_match(
            "Nathan Dawe, Little Mix",
            "No Time for Tears",
            "Nathan Dawe",
            "No Time for Tears (feat. Little Mix)",
            196,
            196,
        ));
        assert!(!is_strong_track_match(
            "Nathan Dawe",
            "No Time for Tears (feat. Little Mix)",
            "Nathan Dawe, Little Mix",
            "No Time for Tears (Mix)",
            196,
            196,
        ));
        // Featured-artist multiplicity ("Years & Years") must be preserved across fields.
        assert!(is_strong_track_match(
            "Jax Jones",
            "Play (feat. Years & Years)",
            "Jax Jones, Years & Years",
            "Play",
            186,
            186,
        ));
        assert!(!is_strong_track_match(
            "Jax Jones",
            "Play (feat. Years & Years)",
            "Jax Jones, Years",
            "Play",
            186,
            186,
        ));
        assert!(is_strong_track_match(
            "Jax Jones",
            "Play (feat. Years & Years)",
            "Jax Jones, Years & Years",
            "Play (feat. Years & Years)",
            186,
            186,
        ));
        // Combined artist prefixes in candidate title must preserve guest credits even when
        // the candidate artist column lists only the primary artist.
        assert!(is_strong_track_match(
            "Nathan Dawe",
            "No Time for Tears (feat. Little Mix)",
            "Nathan Dawe",
            "Nathan Dawe, Little Mix - No Time for Tears",
            196,
            196,
        ));
        assert!(!is_strong_track_match(
            "Nathan Dawe",
            "No Time for Tears (feat. Little Mix)",
            "Other Performer",
            "Nathan Dawe, Little Mix - No Time for Tears",
            196,
            196,
        ));
        // Clean vs Explicit qualifiers must NOT be stripped into identical titles during
        // matching or ranking.
        assert!(!is_strong_track_match(
            "Artist",
            "Song (Clean)",
            "Artist",
            "Song (Explicit)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (Clean)",
            "Artist",
            "Song (Clean)",
            200,
            200,
        ));
        // Channel-suffixed artist metadata ("Linkin Park Official") + artist-prefixed title
        // ("Linkin Park - Faint") must normalize equivalent credits before merging.
        assert!(is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park Official",
            "Linkin Park - Faint",
            162,
            162,
        ));
        assert!(is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park Official",
            "Linkin Park VEVO - Faint",
            162,
            162,
        ));
        // Title-only request with featured artist must require an additional primary artist
        // rather than letting the featured guest replace the primary artist.
        assert!(is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Kendrick Lamar",
            "Bad Blood",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Kendrick Lamar",
            "Bad Blood (feat. Taylor Swift)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Kendrick Lamar",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        // Reversed primary vs featured roles (in title OR artist fields) must not match,
        // while equivalent redundant credits must match.
        assert!(!is_strong_track_match(
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            "Kendrick Lamar",
            "Bad Blood (feat. Taylor Swift)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Taylor Swift feat. Kendrick Lamar",
            "Bad Blood",
            "Kendrick Lamar feat. Taylor Swift",
            "Bad Blood",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        // Artist names ending in X ("Lil Nas X") must strip channel suffixes and split explicit
        // collaboration separators before interpreting " x ".
        assert!(is_strong_track_match(
            "Lil Nas X",
            "Old Town Road",
            "Lil Nas X Official",
            "Lil Nas X - Old Town Road",
            157,
            157,
        ));
        assert!(is_strong_track_match(
            "Lil Nas X & Billy Ray Cyrus",
            "Old Town Road",
            "Lil Nas X, Billy Ray Cyrus",
            "Old Town Road",
            157,
            157,
        ));
        // Punctuation-only / symbol-only titles ("?", "❤️", "#") must match verbatim while
        // rejecting symbol-to-word collisions ("#" vs "Sharp") and mismatches ("?" vs "!").
        assert!(is_strong_track_match(
            "Artist", "?", "Artist", "?", 180, 180
        ));
        assert!(!is_strong_track_match(
            "Artist", "?", "Artist", "!", 180, 180
        ));
        assert!(is_strong_track_match(
            "Artist", "❤️", "Artist", "❤️", 180, 180
        ));
        assert!(!is_strong_track_match(
            "Artist", "#", "Artist", "Sharp", 180, 180
        ));
        assert!(is_strong_track_match(
            "Artist", "#", "Artist", "#", 180, 180
        ));
        // Target title prefixes must preserve explicit roles, and primary-artist parsing
        // must prioritize explicit delimiters over " x " ("Lil Nas X feat. Billy Ray Cyrus").
        assert!(!is_strong_track_match(
            "Kendrick Lamar, Taylor Swift",
            "Taylor Swift feat. Kendrick Lamar - Bad Blood",
            "Kendrick Lamar feat. Taylor Swift",
            "Bad Blood",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Kendrick Lamar, Taylor Swift",
            "Taylor Swift feat. Kendrick Lamar - Bad Blood",
            "Taylor Swift",
            "Taylor Swift - Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Kendrick Lamar, Taylor Swift",
            "Taylor Swift feat. Kendrick Lamar - Bad Blood",
            "",
            "Taylor Swift - Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        // Combined artist prefixes must match symmetrically in both directions, including when
        // an additional featured guest is declared in the title.
        assert!(is_strong_track_match(
            "Artist",
            "Artist, Guest - Song",
            "Artist",
            "Song (feat. Guest)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (feat. Guest)",
            "Artist",
            "Artist, Guest - Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Artist, Guest - Song (feat. Other)",
            "Artist, Guest",
            "Song (feat. Other)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist, Guest",
            "Song (feat. Other)",
            "Artist",
            "Artist, Guest - Song (feat. Other)",
            200,
            200,
        ));
        // Title-only requests without featured credits must reject unrequested featured duets.
        assert!(!is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            0,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift feat. Kendrick Lamar",
            "Bad Blood",
            200,
            0,
        ));
        assert!(is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift",
            "Bad Blood",
            200,
            0,
        ));
        // Clock durations ("Song • 3:20") and linked album segments ("Song • V (ALBUM) • 3:07")
        // must never be extracted as an artist name.
        let no_artist_runs = vec![
            serde_json::json!({ "text": "Song" }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({ "text": "3:20" }),
        ];
        assert_eq!(extract_ytm_artist_from_runs(&no_artist_runs), "");
        let album_only_runs = vec![
            serde_json::json!({ "text": "Song" }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({
                "text": "V",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "MPREb_12345",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ALBUM"
                            }
                        }
                    }
                }
            }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({ "text": "3:07" }),
        ];
        assert_eq!(extract_ytm_artist_from_runs(&album_only_runs), "");
        let watch_playlist_runs = vec![
            serde_json::json!({ "text": "Song" }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({
                "text": "V",
                "navigationEndpoint": {
                    "watchPlaylistEndpoint": { "playlistId": "OLAK5uy_test" }
                }
            }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({ "text": "3:07" }),
        ];
        assert_eq!(extract_ytm_artist_from_runs(&watch_playlist_runs), "");
        let mixed_nav_runs = vec![
            serde_json::json!({
                "text": "V",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC1234567890123456789012",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": {
                                "pageType": "MUSIC_PAGE_TYPE_ARTIST"
                            }
                        }
                    }
                }
            }),
            serde_json::json!({
                "text": " Mix",
                "navigationEndpoint": {
                    "watchPlaylistEndpoint": { "playlistId": "OLAK5uy_test" }
                }
            }),
        ];
        assert_eq!(extract_ytm_artist_from_runs(&mixed_nav_runs), "V");
        // Title-only requests must also reject unrequested comma-separated multi-artist credits,
        // parenthesized guest prefixes must match symmetrically, and consecutive X tokens
        // ("Lil Nas X x Billy Ray Cyrus") must preserve the terminal X.
        assert!(!is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift, Kendrick Lamar",
            "Bad Blood",
            200,
            0,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (feat. Guest)",
            "Artist",
            "Artist (feat. Guest) - Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Artist (feat. Guest) - Song",
            "Artist",
            "Song (feat. Guest)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Lil Nas X x Billy Ray Cyrus",
            "Old Town Road",
            "Lil Nas X, Billy Ray Cyrus",
            "Old Town Road",
            157,
            157,
        ));
        assert!(is_strong_track_match(
            "Lil Nas X, Billy Ray Cyrus",
            "Old Town Road",
            "Lil Nas X x Billy Ray Cyrus",
            "Old Town Road",
            157,
            157,
        ));
        // Equivalent guest prefixes must match symmetrically regardless of direction, and
        // 3-artist lead mismatches must reject symmetrically in both directions.
        assert!(is_strong_track_match(
            "Artist",
            "Artist (feat. Guest) - Song",
            "Artist",
            "Artist, Guest - Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Artist, Guest - Song",
            "Artist",
            "Artist (feat. Guest) - Song",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "A, B feat. C",
            "Song",
            "A",
            "B, A, C - Song",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "A",
            "B, A, C - Song",
            "A, B feat. C",
            "Song",
            200,
            200,
        ));
        // Separate bullet-delimited linked artists must ALL be collected so duets cannot
        // impersonate solo recordings, while a single linked artist with a comma in its name
        // ("Tyler, The Creator") must match title-only searches.
        let split_linked_duet_runs = vec![
            serde_json::json!({ "text": "Song" }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({
                "text": "Taylor Swift",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC1111111111111111111111",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" }
                        }
                    }
                }
            }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({
                "text": "Kendrick Lamar",
                "navigationEndpoint": {
                    "browseEndpoint": {
                        "browseId": "UC2222222222222222222222",
                        "browseEndpointContextSupportedConfigs": {
                            "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" }
                        }
                    }
                }
            }),
            serde_json::json!({ "text": " • " }),
            serde_json::json!({ "text": "3:20" }),
        ];
        assert_eq!(
            extract_ytm_artist_from_runs(&split_linked_duet_runs),
            "Taylor Swift, Kendrick Lamar"
        );
        let tyler_item = make_ytm_item("earfquake12", "EARFQUAKE", "Tyler, The Creator", "3:10");
        let tyler_root = serde_json::json!({ "contents": [tyler_item] });
        assert_eq!(
            pick_best_ytm_video_id(&tyler_root, "", "EARFQUAKE", 0)
                .map(|m| m.video_id)
                .as_deref(),
            Some("earfquake12")
        );
        // A requested duet in target title prefix must never resolve to a solo candidate,
        // and a single-linked artist whose title prefix adds a second artist must still be
        // rejected on title-only searches.
        assert!(!is_strong_track_match(
            "Artist",
            "Artist, Guest - Song",
            "Artist",
            "Song",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Artist",
            "Song",
            "Artist",
            "Artist, Guest - Song",
            200,
            200,
        ));
        let prefix_duet_item = make_ytm_item(
            "badbloodD12",
            "Taylor Swift, Kendrick Lamar - Bad Blood",
            "Taylor Swift",
            "3:20",
        );
        let prefix_duet_root = serde_json::json!({ "contents": [prefix_duet_item] });
        assert_eq!(
            pick_best_ytm_video_id(&prefix_duet_root, "", "Bad Blood", 0),
            None
        );
        // Single-linked artist with comma ("Tyler, The Creator") must also match featured-only
        // title requests ("See You Again (feat. Kali Uchis)"), and title-only requests must not
        // penalize legitimate artist names containing marker words ("Little Mix").
        let tyler_feat_item = make_ytm_item(
            "seeYouAg123",
            "See You Again (feat. Kali Uchis)",
            "Tyler, The Creator",
            "3:00",
        );
        let tyler_feat_root = serde_json::json!({ "contents": [tyler_feat_item] });
        assert_eq!(
            pick_best_ytm_video_id(&tyler_feat_root, "", "See You Again (feat. Kali Uchis)", 0)
                .map(|m| m.video_id)
                .as_deref(),
            Some("seeYouAg123")
        );
        assert!(is_strong_track_match(
            "",
            "Black Magic",
            "Little Mix",
            "Black Magic",
            211,
            0,
        ));
        assert!(!is_strong_track_match(
            "",
            "Black Magic",
            "Little Mix",
            "Black Magic (Remix)",
            211,
            0,
        ));
        // Featured-only requests with marker words in the guest ("Little Mix") must also match
        // flat-credit candidates, and multiple linked artists ("Tyler, The Creator" & "Kali Uchis")
        // must preserve individual artist boundaries.
        assert!(is_strong_track_match(
            "",
            "No Time for Tears (feat. Little Mix)",
            "Nathan Dawe, Little Mix",
            "No Time for Tears",
            196,
            196,
        ));
        let multi_linked_tyler = serde_json::json!({
            "contents": [{
                "musicResponsiveListItemRenderer": {
                    "playlistItemData": { "videoId": "seeYouLink1" },
                    "flexColumns": [
                        { "musicResponsiveListItemFlexColumnRenderer": { "text": { "runs": [{ "text": "See You Again" }] } } },
                        {
                            "musicResponsiveListItemFlexColumnRenderer": {
                                "text": {
                                    "runs": [
                                        { "text": "Tyler, The Creator", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC3333333333333333333333", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " & " },
                                        { "text": "Kali Uchis", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC4444444444444444444444", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " • " },
                                        { "text": "3:00" }
                                    ]
                                }
                            }
                        }
                    ]
                }
            }]
        });
        assert_eq!(
            pick_best_ytm_video_id(
                &multi_linked_tyler,
                "",
                "See You Again (feat. Kali Uchis)",
                0
            )
            .map(|m| m.video_id)
            .as_deref(),
            Some("seeYouLink1")
        );
        // Title-only searches must still reject unambiguous recording-variant primary channels
        // (e.g. "Karaoke Version") while preserving legitimate names ("Little Mix", "Live").
        assert!(!is_strong_track_match(
            "",
            "Faint",
            "Karaoke Version",
            "Faint",
            162,
            162,
        ));
        assert!(!is_strong_track_match(
            "",
            "No Time for Tears (feat. Little Mix)",
            "Karaoke Version, Little Mix",
            "No Time for Tears",
            196,
            196,
        ));
        assert!(is_strong_track_match(
            "",
            "Lightning Crashes",
            "Live",
            "Lightning Crashes",
            325,
            325,
        ));
        // Linked guest names containing delimiters ("Years & Years") must reconcile against
        // featured-only queries, and repeated multi-linked artist prefixes must preserve boundaries.
        let linked_years = serde_json::json!({
            "contents": [{
                "musicResponsiveListItemRenderer": {
                    "playlistItemData": { "videoId": "playYears01" },
                    "flexColumns": [
                        { "musicResponsiveListItemFlexColumnRenderer": { "text": { "runs": [{ "text": "Play" }] } } },
                        {
                            "musicResponsiveListItemFlexColumnRenderer": {
                                "text": {
                                    "runs": [
                                        { "text": "Jax Jones", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC5555555555555555555555", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " & " },
                                        { "text": "Years & Years", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC6666666666666666666666", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " • " },
                                        { "text": "3:06" }
                                    ]
                                }
                            }
                        }
                    ]
                }
            }]
        });
        assert_eq!(
            pick_best_ytm_video_id(&linked_years, "", "Play (feat. Years & Years)", 0)
                .map(|m| m.video_id)
                .as_deref(),
            Some("playYears01")
        );
        let multi_linked_tyler_prefixed = serde_json::json!({
            "contents": [{
                "musicResponsiveListItemRenderer": {
                    "playlistItemData": { "videoId": "seeYouLink2" },
                    "flexColumns": [
                        { "musicResponsiveListItemFlexColumnRenderer": { "text": { "runs": [{ "text": "Tyler, The Creator & Kali Uchis - See You Again" }] } } },
                        {
                            "musicResponsiveListItemFlexColumnRenderer": {
                                "text": {
                                    "runs": [
                                        { "text": "Tyler, The Creator", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC3333333333333333333333", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " & " },
                                        { "text": "Kali Uchis", "navigationEndpoint": { "browseEndpoint": { "browseId": "UC4444444444444444444444", "browseEndpointContextSupportedConfigs": { "browseEndpointContextMusicConfig": { "pageType": "MUSIC_PAGE_TYPE_ARTIST" } } } } },
                                        { "text": " • " },
                                        { "text": "3:00" }
                                    ]
                                }
                            }
                        }
                    ]
                }
            }]
        });
        assert_eq!(
            pick_best_ytm_video_id(
                &multi_linked_tyler_prefixed,
                "",
                "See You Again (feat. Kali Uchis)",
                0
            )
            .map(|m| m.video_id)
            .as_deref(),
            Some("seeYouLink2")
        );
        // Relay cache entries must bind to the active relay configuration and reject stale entries
        // when the relay is disabled or changed.
        let relay_key = "relay-cache-binding-test";
        let relay_audio = ResolvedAudio {
            source: AudioSource::HomeRelay,
            stream_url: "https://relay-a.example/stream".to_owned(),
            watch_url: "https://www.youtube.com/watch?v=dQw4w9WgXcQ".to_owned(),
            video_id: "dQw4w9WgXcQ".to_owned(),
            duration_ms: 212_000,
            user_agent: String::new(),
            content_type: "audio/mp4".to_owned(),
            content_length: None,
            is_hls: false,
        };
        let empty_excl = HashSet::new();
        store_cache(
            relay_key,
            &relay_audio,
            Some("https://relay-a.example|tokA"),
        );
        assert!(
            lookup_cache(relay_key, &empty_excl, Some("https://relay-a.example|tokA")).is_some()
        );
        assert!(lookup_cache(relay_key, &empty_excl, None).is_none());
        assert!(
            lookup_cache(relay_key, &empty_excl, Some("https://relay-b.example|tokB")).is_none()
        );
        // Parenthesized guest credits in artist fields (including "(with ...)") must be parsed
        // as featured credits, parenthesized artist credits must strip prefixes symmetrically,
        // primary-only candidate hints must strip combined target prefixes symmetrically,
        // reversed prefix lead credits must fail in both directions, and legitimate artist names
        // ending in channel words ("Roxy Music") or X ("Lil Nas X Official") must stay intact.
        assert!(!is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift (feat. Kendrick Lamar)",
            "Bad Blood",
            200,
            0,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood",
            "Taylor Swift (with Kendrick Lamar)",
            "Bad Blood",
            200,
            0,
        ));
        assert!(is_strong_track_match(
            "Artist (feat. Guest)",
            "Artist - Song",
            "Artist",
            "Song (feat. Guest)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (feat. Guest)",
            "Artist (feat. Guest)",
            "Artist - Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Artist, Guest - Song (feat. Other)",
            "Artist, Guest feat. Other",
            "Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist, Guest feat. Other",
            "Song",
            "Artist",
            "Artist, Guest - Song (feat. Other)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Artist",
            "Song (feat. Guest)",
            "Artist",
            "Guest, Artist - Song",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Artist",
            "Guest, Artist - Song",
            "Artist",
            "Song (feat. Guest)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (feat. Roxy Music)",
            "Artist, Roxy Music",
            "Song",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist, Roxy Music",
            "Song",
            "Artist",
            "Song (feat. Roxy Music)",
            200,
            200,
        ));
        // Featured-only title requests must reject candidates with extra featured guests,
        // including when credits repeat across artist and title fields.
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift, Kendrick Lamar, Another Guest",
            "Bad Blood (feat. Kendrick Lamar)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift feat. Kendrick Lamar & Another Guest",
            "Bad Blood",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift",
            "Bad Blood (feat. Kendrick Lamar & Another Guest)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "",
            "Bad Blood (feat. Kendrick Lamar)",
            "Taylor Swift, Kendrick Lamar, Another Guest",
            "Bad Blood",
            200,
            200,
        ));
        // Exact matches without expected duration must not reject legitimately long (> 900s)
        // or short (< 45s) recordings.
        assert!(is_strong_track_match(
            "Pink Floyd",
            "Echoes",
            "Pink Floyd",
            "Echoes",
            1412,
            0,
        ));
        assert!(is_strong_track_match(
            "The Beatles",
            "Her Majesty",
            "The Beatles",
            "Her Majesty",
            23,
            0,
        ));
        assert!(resolved_duration_matches(1412, 0, true));
        assert!(resolved_duration_matches(23, 0, true));
        assert_eq!(
            extract_primary_artist("Lil Nas X feat. Billy Ray Cyrus"),
            "Lil Nas X"
        );
        assert!(is_strong_track_match(
            "Lil Nas X feat. Billy Ray Cyrus",
            "Old Town Road",
            "Lil Nas X",
            "Lil Nas X - Old Town Road (feat. Billy Ray Cyrus)",
            157,
            157,
        ));
        // Redundant featured credits in the artist field must be reflexive (match themselves).
        assert!(is_strong_track_match(
            "Artist, Guest feat. Guest",
            "Song",
            "Artist, Guest feat. Guest",
            "Song",
            200,
            200,
        ));
        // Mono/Stereo and Single/Album qualifiers must stay distinct during matching and ranking.
        assert!(!is_strong_track_match(
            "Artist",
            "Song (Mono)",
            "Artist",
            "Song (Stereo)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (Mono)",
            "Artist",
            "Song (Mono)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Artist",
            "Song (Single Version)",
            "Artist",
            "Song (Album Version)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Artist",
            "Song (Single Version)",
            "Artist",
            "Song (Single Version)",
            200,
            200,
        ));
        let explicit_item = make_ytm_item("expl1234567", "Song (Explicit)", "Artist", "3:20");
        let clean_item = make_ytm_item("clen1234567", "Song (Clean)", "Artist", "3:20");
        let clean_order = serde_json::json!({ "contents": [explicit_item, clean_item] });
        assert_eq!(
            pick_best_ytm_video_id(&clean_order, "Artist", "Song (Clean)", 200),
            Some(YtmCandidateMatch {
                video_id: "clen1234567".to_owned(),
                exact_punct_title: true,
            })
        );
        // Ranking must reuse the matcher's cleaned-title punctuation check for combined prefixes.
        let combined_prefix_item = make_ytm_item(
            "tears123456",
            "Nathan Dawe, Little Mix - No Time for Tears",
            "Nathan Dawe, Little Mix",
            "3:16",
        );
        let combined_root = serde_json::json!({ "contents": [combined_prefix_item] });
        assert_eq!(
            pick_best_ytm_video_id(
                &combined_root,
                "Nathan Dawe",
                "No Time for Tears (feat. Little Mix)",
                196
            ),
            Some(YtmCandidateMatch {
                video_id: "tears123456".to_owned(),
                exact_punct_title: true,
            })
        );
        assert!(is_strong_track_match(
            "Years & Years",
            "King",
            "Years & Years - Topic",
            "King",
            215,
            215,
        ));
        // Variant-word band names ("Live") must not strip "- Live" suffix from candidate title.
        assert!(!is_strong_track_match(
            "Live",
            "Lightning Crashes",
            "Live",
            "Lightning Crashes - Live",
            325,
            325,
        ));
        assert!(is_strong_track_match(
            "Live",
            "Lightning Crashes",
            "Live",
            "Lightning Crashes",
            325,
            325,
        ));
        // Repeated-word artists ("The The") must not strip "- The Remix" as an artist suffix.
        assert!(!is_strong_track_match(
            "The The",
            "This Is the Day",
            "The The",
            "This Is the Day - The Remix",
            297,
            297,
        ));
        // Hyphenated variant markers inside official parens must not be stripped or missed.
        assert!(!is_strong_track_match(
            "Linkin Park",
            "Faint",
            "Linkin Park",
            "Faint (Official Click-Track Audio)",
            162,
            162,
        ));
        // Prefixed artist titles (including collaborations) containing variant words must not mask "(Mix)".
        assert!(!is_strong_track_match(
            "Little Mix",
            "Little Mix - Black Magic",
            "Little Mix",
            "Little Mix - Black Magic (Mix)",
            211,
            211,
        ));
        assert!(!is_strong_track_match(
            "Little Mix feat. Jason Derulo",
            "Little Mix feat. Jason Derulo - Secret Love Song",
            "Little Mix feat. Jason Derulo",
            "Little Mix feat. Jason Derulo - Secret Love Song (Mix)",
            249,
            249,
        ));
        // Musical accidentals (C Minor vs C# Minor / C Sharp Minor / parenthesized keys) must not match.
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude in C Minor",
            "Chopin",
            "Prelude in C# Minor",
            180,
            180,
        ));
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude (C Minor - Remastered)",
            "Chopin",
            "Prelude (C# Minor - Remastered)",
            180,
            180,
        ));
        assert!(!is_strong_track_match(
            "Chopin",
            "Prelude in C Minor",
            "Chopin",
            "Prelude in C Sharp Minor",
            180,
            180,
        ));
        // Artist names with punctuation ("AC/DC", "Simon & Garfunkel") must match themselves.
        assert!(is_strong_track_match(
            "AC/DC",
            "Back in Black",
            "AC/DC",
            "Back in Black",
            255,
            255,
        ));
        assert!(is_strong_track_match(
            "Simon & Garfunkel",
            "The Sound of Silence",
            "Simon & Garfunkel",
            "The Sound of Silence",
            185,
            185,
        ));
        // Mixed artist separators must select the earliest separator ("V, IU & SUGA" -> "V").
        assert_eq!(extract_primary_artist("V, IU & SUGA"), "V");
        assert!(!is_strong_track_match(
            "V, IU & SUGA",
            "Slow Dancing",
            "IU",
            "Slow Dancing",
            187,
            187,
        ));
        // Artist token matching a Roman numeral ("V") must NOT strip part "V" from titles.
        assert!(!is_strong_track_match(
            "V",
            "Suite Part",
            "V",
            "Suite Part V",
            200,
            200,
        ));
        // Structured metadata cache keys must never collide on delimiter characters or invalid IDs.
        assert_ne!(
            build_audio_cache_key("unknown", "A|B", "C", 180, false),
            build_audio_cache_key("unknown", "A", "B|C", 180, false)
        );
        // Trailing duration ("0:30") must win over an album named "3:00".
        assert_eq!(extract_ytm_duration_from_runs(&collab_runs), 30);
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            &collab_artist,
            "Slow Dancing",
            extract_ytm_duration_from_runs(&collab_runs),
            180,
        ));

        // Short 30-second snippet must be rejected against a 3-minute target.
        let short_runs = vec![
            json!({"text": "Song"}),
            json!({"text": " • "}),
            json!({"text": "V"}),
            json!({"text": " • "}),
            json!({"text": "0:30"}),
        ];
        assert_eq!(extract_ytm_duration_from_runs(&short_runs), 30);
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            &extract_ytm_artist_from_runs(&short_runs),
            "Slow Dancing",
            extract_ytm_duration_from_runs(&short_runs),
            187,
        ));
        let ytm_other_runs = vec![
            json!({"text": "Song"}),
            json!({"text": " • "}),
            json!({"text": "Other Performer"}),
            json!({"text": " • "}),
            json!({"text": "Album V"}),
            json!({"text": " • "}),
            json!({"text": "3:07"}),
        ];
        let extracted_other = extract_ytm_artist_from_runs(&ytm_other_runs);
        assert_eq!(extracted_other, "Other Performer");
        assert!(!is_strong_track_match(
            "V",
            "Slow Dancing",
            &extracted_other,
            "Slow Dancing",
            187,
            187,
        ));
        // Distinct lettered and parenthesized part identifiers (Part A/B, Pt. A/B, Part I vs Part).
        assert!(!is_strong_track_match(
            "Bach",
            "Suite Part A",
            "Bach",
            "Suite Part B",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Bach",
            "Suite Part A",
            "Bach",
            "Suite Part A",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Bach",
            "Suite (Part A - Remastered)",
            "Bach",
            "Suite (Part B - Remastered)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Bach",
            "Suite (Pt. A - Remastered)",
            "Bach",
            "Suite (Pt. B - Remastered)",
            200,
            200,
        ));
        assert!(is_strong_track_match(
            "Bach",
            "Suite (Pt. A - Remastered)",
            "Bach",
            "Suite (Pt. A - Remastered)",
            200,
            200,
        ));
        assert!(!is_strong_track_match(
            "Bach",
            "Suite Part I",
            "Bach",
            "Suite Part",
            200,
            200,
        ));
    }

    #[test]
    fn home_relay_audio_respects_prefer_webm_and_content_type() {
        let opus_reply = json!({
            "duration": 201,
            "qualities": [{
                "id": "audio",
                "codec": "opus",
                "streamUrl": "https://relay.example/v1/discover/stream/tok1"
            }]
        });
        assert!(
            parse_home_relay_audio(
                &opus_reply,
                "VQH8ZTgna3Q",
                "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
                false
            )
            .is_none()
        );
        let webm_ok = parse_home_relay_audio(
            &opus_reply,
            "VQH8ZTgna3Q",
            "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
            true,
        )
        .expect("expected webm relay stream");
        assert_eq!(webm_ok.content_type, "audio/webm");

        let aac_reply = json!({
            "duration": 201,
            "qualities": [{
                "id": "audio",
                "codec": "aac",
                "streamUrl": "https://relay.example/v1/discover/stream/tok2"
            }]
        });
        let aac_ok = parse_home_relay_audio(
            &aac_reply,
            "VQH8ZTgna3Q",
            "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
            false,
        )
        .expect("expected aac relay stream");
        assert_eq!(aac_ok.content_type, "audio/mp4");

        let mp4_reply = json!({
            "duration": 201,
            "qualities": [{
                "id": "audio",
                "codec": "mp4",
                "streamUrl": "https://relay.example/v1/discover/stream/tok3"
            }]
        });
        let mp4_ok = parse_home_relay_audio(
            &mp4_reply,
            "VQH8ZTgna3Q",
            "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
            false,
        )
        .expect("expected mp4 relay audio stream");
        assert_eq!(mp4_ok.content_type, "audio/mp4");

        // Video-only relay replies or missing audio codec metadata must be rejected, not
        // mislabeled as audio/mp4.
        let video_only_reply = json!({
            "duration": 201,
            "streamUrl": "https://relay.example/v1/discover/stream/video720",
            "qualities": [{
                "id": "720p",
                "codec": "h264+aac",
                "streamUrl": "https://relay.example/v1/discover/stream/video720"
            }]
        });
        assert!(
            parse_home_relay_audio(
                &video_only_reply,
                "VQH8ZTgna3Q",
                "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
                false
            )
            .is_none()
        );
        let missing_codec_reply = json!({
            "duration": 201,
            "qualities": [{
                "id": "audio",
                "streamUrl": "https://relay.example/v1/discover/stream/unknown"
            }]
        });
        assert!(
            parse_home_relay_audio(
                &missing_codec_reply,
                "VQH8ZTgna3Q",
                "https://www.youtube.com/watch?v=VQH8ZTgna3Q",
                false
            )
            .is_none()
        );
    }

    #[test]
    fn resolved_audio_json_includes_content_length_and_null_when_absent() {
        let resolved = ResolvedAudio {
            source: AudioSource::YouTube,
            stream_url: "https://rr1.googlevideo.com/opus160".to_owned(),
            watch_url: "https://www.youtube.com/watch?v=abc123XYZ89".to_owned(),
            video_id: "abc123XYZ89".to_owned(),
            duration_ms: 245_000,
            user_agent: "UA".to_owned(),
            content_type: "audio/webm".to_owned(),
            content_length: Some(5_956_710),
            is_hls: false,
        };
        let payload = resolved.to_json();
        assert_eq!(payload["contentType"], "audio/webm");
        assert_eq!(payload["contentLength"], 5_956_710);

        let no_len = ResolvedAudio {
            content_length: None,
            ..resolved
        };
        assert!(no_len.to_json()["contentLength"].is_null());
    }
}
