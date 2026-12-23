//! InnerTube YouTube search + channel browsing, plus native Rumble video playback
//! via Rumble's public oEmbed and embedJS endpoints (`src/discover-channels.js`).

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use futures_util::future::join_all;
use hyper::Method;
use serde_json::{Map, Value, json};

use crate::discover::normalize_creator_avatar_url;
use crate::discover_platforms::{
    DEFAULT_YT_API_BASE, DirectStream, DirectSubtitle, DirectVideoResolution, PlatformCreator,
    YoutubePlayerOptions, acquire_id_for, extract_youtube_video_id,
    fetch_youtube_innertube_player_with_opts, is_youtube_video_id,
};
use crate::external::http_client::{BROWSER_UA, HttpFetchOptions, RequestBody, http_fetch_bytes};
use crate::http::HttpError;
use crate::identify::ubit_info;

const YT_WEB_UA: &str = BROWSER_UA;
const YT_VIDEOS_TAB_PARAMS: &str = "EgZ2aWRlb3PyBgQKAjoA";
const YT_STREAMS_TAB_PARAMS: &str = "EgdzdHJlYW1z8gYECgJ6AA==";
const YT_SHORTS_TAB_PARAMS: &str = "EgZzaG9ydHPyBgUKA5oBAA==";
const TIMEOUT_MS: u64 = 12_000;

pub const DEFAULT_RUMBLE_SITE: &str = "https://rumble.com";
pub const RUMBLE_CHALLENGE_ERROR: &str = "Rumble search and channel pages are gated by a Cloudflare challenge. Paste or share any Rumble video link to play it directly.";

#[derive(Debug, Clone, Default)]
pub struct YoutubeSearchResult {
    pub creators: Vec<Value>,
    pub items: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct YoutubeChannelPage {
    pub creator: PlatformCreator,
    pub items: Vec<Value>,
    pub next_cursor: Option<String>,
    pub verified: bool,
}

fn parse_compact_count_text(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let token = s.split_whitespace().next().unwrap_or(s);
    let clean = token.replace(',', "");
    if clean.is_empty() {
        return None;
    }
    let last = clean.as_bytes().last().copied()?;
    let (num_str, mult) = match last.to_ascii_uppercase() {
        b'K' => (&clean[..clean.len() - 1], 1_000.0_f64),
        b'M' => (&clean[..clean.len() - 1], 1_000_000.0_f64),
        b'B' => (&clean[..clean.len() - 1], 1_000_000_000.0_f64),
        _ => (clean.as_str(), 1.0_f64),
    };
    let v = num_str.parse::<f64>().ok()?;
    if v.is_finite() && v >= 0.0 {
        Some((v * mult).round() as u64)
    } else {
        None
    }
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn text_runs(node: Option<&Value>) -> String {
    let Some(node) = node else {
        return String::new();
    };
    if let Some(s) = node.get("simpleText").and_then(Value::as_str) {
        return s.to_owned();
    }
    if let Some(runs) = node.get("runs").and_then(Value::as_array) {
        let mut out = String::new();
        for r in runs {
            if let Some(t) = r.get("text").and_then(Value::as_str) {
                out.push_str(t);
            }
        }
        return out;
    }
    String::new()
}

fn parse_clock_to_sec(raw: &str) -> Option<u64> {
    let parts: Vec<u64> = raw
        .trim()
        .split(':')
        .map(|p| p.parse::<u64>().ok())
        .collect::<Option<Vec<_>>>()?;
    if parts.len() < 2 || parts.len() > 3 {
        return None;
    }
    Some(parts.into_iter().fold(0u64, |acc, n| acc * 60 + n))
}

fn is_clock_text(s: &str) -> bool {
    let parts: Vec<&str> = s.split(':').collect();
    match parts.as_slice() {
        [m, sec] => {
            (1..=2).contains(&m.len())
                && m.bytes().all(|b| b.is_ascii_digit())
                && sec.len() == 2
                && sec.bytes().all(|b| b.is_ascii_digit())
        }
        [h, m, sec] => {
            (1..=2).contains(&h.len())
                && h.bytes().all(|b| b.is_ascii_digit())
                && m.len() == 2
                && m.bytes().all(|b| b.is_ascii_digit())
                && sec.len() == 2
                && sec.bytes().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

fn fix_url(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        String::new()
    } else if s.starts_with("//") {
        format!("https:{s}")
    } else {
        s.to_owned()
    }
}

fn is_uc_channel_id(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("UC") else {
        return false;
    };
    (20..=30).contains(&rest.len())
        && rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn value_as_u64(v: Option<&Value>) -> Option<u64> {
    match v? {
        Value::Number(n) => n.as_u64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite() && *f >= 0.0)
                .map(|f| f.round() as u64)
        }),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f.round() as u64),
        _ => None,
    }
}

/// Detects Cloudflare 403 challenge responses (header `cf-mitigated: challenge` or interstitial body).
pub fn is_cloudflare_challenge(status: u16, headers: &[(String, String)], body: &str) -> bool {
    if status != 403 {
        return false;
    }
    if headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("cf-mitigated") && v.to_ascii_lowercase().contains("challenge")
    }) {
        return true;
    }
    let prefix: String = body.chars().take(2048).collect();
    let low = prefix.to_ascii_lowercase();
    low.contains("just a moment")
        || low.contains("challenges.cloudflare.com")
        || low.contains("_cf_chl_opt")
}

async fn yt_post(
    endpoint: &str,
    mut payload: Map<String, Value>,
    api_base: &str,
    allow_private: bool,
) -> Result<Value, HttpError> {
    payload.insert(
        "context".to_owned(),
        json!({
            "client": {
                "clientName": "WEB",
                "clientVersion": "2.20260101.00.00",
                "hl": "en",
                "gl": "US"
            }
        }),
    );
    let url = format!(
        "{}/youtubei/v1/{endpoint}?prettyPrint=false",
        api_base.trim_end_matches('/')
    );
    let body_val = Value::Object(payload);
    let mut last_err: Option<HttpError> = None;
    for attempt in 0..2 {
        let res = match http_fetch_bytes(
            &url,
            HttpFetchOptions {
                method: Method::POST,
                headers: vec![
                    ("content-type".to_owned(), "application/json".to_owned()),
                    ("user-agent".to_owned(), YT_WEB_UA.to_owned()),
                    ("origin".to_owned(), "https://www.youtube.com".to_owned()),
                    ("referer".to_owned(), "https://www.youtube.com/".to_owned()),
                    ("x-youtube-client-name".to_owned(), "1".to_owned()),
                    (
                        "x-youtube-client-version".to_owned(),
                        "2.20260101.00.00".to_owned(),
                    ),
                ],
                body: RequestBody::Json(body_val.clone()),
                timeout_ms: TIMEOUT_MS,
                max_bytes: 4 * 1024 * 1024,
                allow_private,
                allow_lan: false,
            },
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                last_err = Some(HttpError::new(
                    if e.status > 0 { e.status } else { 502 },
                    e.message,
                ));
                if attempt == 0 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                break;
            }
        };

        if (200..300).contains(&res.status) {
            return serde_json::from_slice(&res.body).map_err(|_| {
                HttpError::new(502, format!("YouTube {endpoint} returned invalid JSON"))
            });
        }
        let transient = res.status == 429 || res.status >= 500;
        last_err = Some(HttpError::new(
            502,
            format!("YouTube {endpoint} answered {}", res.status),
        ));
        if transient && attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        }
        break;
    }
    Err(last_err.unwrap_or_else(|| HttpError::new(502, format!("YouTube {endpoint} failed"))))
}

fn parse_yt_channel_renderer(
    c: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Option<Value> {
    let c = c?;
    let cid = c.get("channelId").and_then(Value::as_str)?.trim();
    if !is_uc_channel_id(cid) {
        return None;
    }
    let title_raw = text_runs(c.get("title"));
    let name = truncate_chars(title_raw.trim(), 120);
    let name = if name.is_empty() {
        cid.to_owned()
    } else {
        name
    };
    let base = c
        .pointer("/navigationEndpoint/browseEndpoint/canonicalBaseUrl")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let sub_count_text = text_runs(c.get("subscriberCountText")).trim().to_owned();
    let handle = if let Some(rest) = base.strip_prefix("/@") {
        format!("@{rest}")
    } else if sub_count_text.starts_with('@') {
        sub_count_text.clone()
    } else {
        String::new()
    };
    let vid_count_text = text_runs(c.get("videoCountText")).trim().to_owned();
    let sub_raw = if !vid_count_text.is_empty() {
        vid_count_text
    } else {
        sub_count_text.clone()
    };
    let subscriber_text = if sub_raw.to_ascii_lowercase().contains("subscriber") {
        sub_raw
    } else if sub_count_text.to_ascii_lowercase().contains("subscriber") {
        sub_count_text
    } else {
        String::new()
    };
    let raw_avatar = fix_url(
        c.pointer("/thumbnail/thumbnails")
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|t| t.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let verified = c
        .get("ownerBadges")
        .and_then(Value::as_array)
        .is_some_and(|badges| {
            badges.iter().any(|b| {
                b.pointer("/metadataBadgeRenderer/style")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.contains("VERIFIED"))
            })
        });
    Some(json!({
        "id": format!("youtube:{cid}"),
        "source": "youtube",
        "handle": handle,
        "name": name,
        "url": format!("https://www.youtube.com/channel/{cid}"),
        "channelId": cid,
        "avatar": if raw_avatar.is_empty() { String::new() } else { register_thumb(&raw_avatar) },
        "avatarUrl": normalize_creator_avatar_url(&raw_avatar),
        "subscriberText": subscriber_text,
        "verified": verified,
        "followedAt": 0,
        "followed": false,
    }))
}

fn parse_yt_video_renderer(
    v: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    fallback_creator: Option<&PlatformCreator>,
) -> Option<Value> {
    let v = v?;
    let vid = v.get("videoId").and_then(Value::as_str)?.trim();
    if !is_youtube_video_id(vid) {
        return None;
    }
    let title_raw = text_runs(v.get("title"));
    let title = truncate_chars(title_raw.trim(), 300);
    let title = if title.is_empty() {
        vid.to_owned()
    } else {
        title
    };
    let owner_run = v
        .pointer("/ownerText/runs/0")
        .or_else(|| v.pointer("/longBylineText/runs/0"))
        .or_else(|| v.pointer("/shortBylineText/runs/0"));
    let cid = owner_run
        .and_then(|r| r.pointer("/navigationEndpoint/browseEndpoint/browseId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            fallback_creator
                .map(|c| c.channel_id.as_str())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("");
    let author = truncate_chars(
        owner_run
            .and_then(|r| r.get("text"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                fallback_creator
                    .map(|c| c.name.as_str())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("YouTube"),
        120,
    );
    let raw_thumb = fix_url(
        v.pointer("/thumbnail/thumbnails")
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|t| t.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(&format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")),
    );
    let url = format!("https://www.youtube.com/watch?v={vid}");
    let creator_url = if is_uc_channel_id(cid) {
        format!("https://www.youtube.com/channel/{cid}")
    } else if let Some(fc) = fallback_creator.filter(|c| !c.url.is_empty()) {
        fc.url.clone()
    } else {
        url.clone()
    };
    let creator_id = if !cid.is_empty() {
        format!("youtube:{cid}")
    } else if let Some(fc) = fallback_creator {
        fc.id.clone()
    } else {
        String::new()
    };
    let views_text = text_runs(
        v.get("shortViewCountText")
            .or_else(|| v.get("viewCountText")),
    )
    .trim()
    .to_owned();
    let view_count = parse_compact_count_text(&views_text);
    let published_text = text_runs(v.get("publishedTimeText")).trim().to_owned();
    let is_live = views_text.to_ascii_lowercase().contains("watching")
        || v.get("badges")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().any(|b| {
                    b.pointer("/metadataBadgeRenderer/style")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.contains("LIVE"))
                })
            });
    Some(json!({
        "id": format!("youtube:{vid}"),
        "source": "youtube",
        "kind": "video",
        "itemId": vid,
        "title": title,
        "creatorId": creator_id,
        "creatorName": author,
        "creatorUrl": creator_url,
        "url": url,
        "thumbnail": register_thumb(&raw_thumb),
        "duration": parse_clock_to_sec(&text_runs(v.get("lengthText"))),
        "publishedAt": 0,
        "publishedText": published_text,
        "viewCount": view_count,
        "viewsText": views_text,
        "isLive": is_live,
        "acquireId": acquire_id_for("youtube", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

fn parse_yt_channel_lockup(
    lm: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    creator: &PlatformCreator,
) -> Option<Value> {
    let lm = lm?;
    if let Some(ct) = lm.get("contentType").and_then(Value::as_str)
        && ct != "LOCKUP_CONTENT_TYPE_VIDEO"
    {
        return None;
    }
    let vid = lm.get("contentId").and_then(Value::as_str)?.trim();
    if !is_youtube_video_id(vid) {
        return None;
    }
    let title_raw = lm
        .pointer("/metadata/lockupMetadataViewModel/title/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title = if title_raw.is_empty() {
        vid.to_owned()
    } else {
        truncate_chars(title_raw, 300)
    };
    let raw_thumb = fix_url(
        lm.pointer("/contentImage/thumbnailViewModel/image/sources")
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|s| s.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(&format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")),
    );
    let mut dur_text = String::new();
    let mut is_live = false;
    if let Some(overlays) = lm
        .pointer("/contentImage/thumbnailViewModel/overlays")
        .and_then(Value::as_array)
    {
        for ov in overlays {
            let badges = ov
                .pointer("/thumbnailBottomOverlayViewModel/badges")
                .or_else(|| ov.pointer("/thumbnailOverlayBadgeViewModel/thumbnailBadges"))
                .and_then(Value::as_array);
            if let Some(badges) = badges {
                for b in badges {
                    let t = b
                        .pointer("/thumbnailBadgeViewModel/text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if dur_text.is_empty() && is_clock_text(t) {
                        dur_text = t.to_owned();
                    }
                    if t.eq_ignore_ascii_case("live") {
                        is_live = true;
                    }
                }
            }
        }
    }
    let mut views_text = String::new();
    let mut published_text = String::new();
    if let Some(rows) = lm
        .pointer("/metadata/lockupMetadataViewModel/metadata/contentMetadataViewModel/metadataRows")
        .and_then(Value::as_array)
    {
        for row in rows {
            if let Some(parts) = row.get("metadataParts").and_then(Value::as_array) {
                for part in parts {
                    let txt = part
                        .pointer("/text/content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let low = txt.to_ascii_lowercase();
                    if views_text.is_empty() && (low.contains("view") || low.contains("watching")) {
                        views_text = txt.to_owned();
                        if low.contains("watching") {
                            is_live = true;
                        }
                    } else if published_text.is_empty()
                        && (low.contains("ago")
                            || low.contains("streamed")
                            || low.contains("premiered")
                            || low.contains("scheduled"))
                    {
                        published_text = txt.to_owned();
                    }
                }
            }
        }
    }
    let view_count = parse_compact_count_text(&views_text);
    let watching_now = if is_live { view_count } else { None };
    let url = format!("https://www.youtube.com/watch?v={vid}");
    Some(json!({
        "id": format!("youtube:{vid}"),
        "source": "youtube",
        "kind": "video",
        "itemId": vid,
        "title": title,
        "creatorId": creator.id,
        "creatorName": creator.name,
        "creatorUrl": creator.url,
        "url": url,
        "thumbnail": register_thumb(&raw_thumb),
        "duration": parse_clock_to_sec(&dur_text),
        "publishedAt": 0,
        "publishedText": published_text,
        "viewCount": if is_live { None } else { view_count },
        "viewsText": views_text,
        "isLive": is_live,
        "watchingNow": watching_now,
        "acquireId": acquire_id_for("youtube", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

fn parse_yt_shorts_lockup(
    sm: Option<&Value>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    creator: &PlatformCreator,
) -> Option<Value> {
    let sm = sm?;
    let vid = sm
        .pointer("/onTap/innertubeCommand/reelWatchEndpoint/videoId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| is_youtube_video_id(v))?;
    let title_raw = sm
        .pointer("/overlayMetadata/primaryText/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title = if title_raw.is_empty() {
        vid.to_owned()
    } else {
        truncate_chars(title_raw, 300)
    };
    let views_text = sm
        .pointer("/overlayMetadata/secondaryText/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let view_count = parse_compact_count_text(&views_text);
    let raw_thumb = fix_url(
        sm.pointer("/thumbnailViewModel/thumbnailViewModel/image/sources")
            .or_else(|| sm.pointer("/thumbnail/sources"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|s| s.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(&format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")),
    );
    let url = format!("https://www.youtube.com/shorts/{vid}");
    Some(json!({
        "id": format!("youtube:{vid}"),
        "source": "youtube",
        "kind": "video",
        "itemId": vid,
        "title": title,
        "creatorId": creator.id,
        "creatorName": creator.name,
        "creatorUrl": creator.url,
        "url": url,
        "thumbnail": register_thumb(&raw_thumb),
        "duration": Value::Null,
        "publishedAt": 0,
        "publishedText": "",
        "viewCount": view_count,
        "viewsText": views_text,
        "isLive": false,
        "acquireId": acquire_id_for("youtube", &url),
        "audioOnly": false,
        "music": Value::Null,
        "inLibrary": false,
    }))
}

pub(crate) fn parse_youtube_search_json(
    data: &Value,
    limit: usize,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> YoutubeSearchResult {
    let sections = data
        .pointer(
            "/contents/twoColumnSearchResultsRenderer/primaryContents/sectionListRenderer/contents",
        )
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut creators = Vec::new();
    let mut items = Vec::new();
    let mut seen_ch = HashSet::new();
    let mut seen_vid = HashSet::new();

    for sec in sections {
        let entries = sec
            .pointer("/itemSectionRenderer/contents")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for entry in entries {
            if let Some(ch_node) = entry.get("channelRenderer") {
                if let Some(ch) = parse_yt_channel_renderer(Some(ch_node), register_thumb) {
                    let cid = ch
                        .get("channelId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    if !cid.is_empty() && seen_ch.insert(cid) {
                        creators.push(ch);
                    }
                }
            } else if let Some(vid_node) = entry.get("videoRenderer")
                && items.len() < limit
                && let Some(it) = parse_yt_video_renderer(Some(vid_node), register_thumb, None)
            {
                let item_id = it
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                if !item_id.is_empty() && seen_vid.insert(item_id) {
                    items.push(it);
                }
            }
        }
    }

    creators.truncate(8);
    YoutubeSearchResult { creators, items }
}

/// Searches YouTube via InnerTube `WEB` `search`, returning real `channelRenderer` creators and `videoRenderer` videos.
pub async fn search_youtube_innertube(
    query: &str,
    limit: usize,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<YoutubeSearchResult, HttpError> {
    let mut payload = Map::new();
    payload.insert("query".to_owned(), Value::String(query.to_owned()));
    let data = yt_post("search", payload, api_base, allow_private).await?;
    Ok(parse_youtube_search_json(&data, limit, register_thumb))
}

fn extract_channel_id_from_path(raw: &str) -> Option<String> {
    let low = raw.to_ascii_lowercase();
    let pos = low.find("/channel/")?;
    let start = pos + "/channel/".len();
    let rest = raw.get(start..)?;
    let end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
        .unwrap_or(rest.len());
    let cand = &rest[..end];
    is_uc_channel_id(cand).then(|| cand.to_owned())
}

/// Resolves any YouTube channel ID, `/channel/UC...`, `@handle`, vanity URL, or watch video link into a `UC...` channel ID.
pub async fn resolve_youtube_channel_id_innertube(
    raw_input: &str,
    api_base: &str,
    allow_private: bool,
) -> Result<String, HttpError> {
    let s = raw_input.trim();
    if is_uc_channel_id(s) {
        return Ok(s.to_owned());
    }
    if let Some(cid) = extract_channel_id_from_path(s) {
        return Ok(cid);
    }
    if let Some(vid) = extract_youtube_video_id(s) {
        let player = fetch_youtube_innertube_player_with_opts(
            &vid,
            api_base,
            allow_private,
            YoutubePlayerOptions {
                force_refresh: false,
                require_streams: false,
                prefer_seekable: false,
            },
        )
        .await?;
        if let Some(cid) = player
            .pointer("/videoDetails/channelId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| is_uc_channel_id(c))
        {
            return Ok(cid.to_owned());
        }
    }
    let target_url = if s.starts_with('@') {
        format!("{}/{s}", api_base.trim_end_matches('/'))
    } else if !s.contains("://") && !s.contains('/') {
        format!("{}/@{s}", api_base.trim_end_matches('/'))
    } else {
        s.to_owned()
    };
    let mut payload = Map::new();
    payload.insert("url".to_owned(), Value::String(target_url.clone()));
    if let Ok(resolved) = yt_post("navigation/resolve_url", payload, api_base, allow_private).await
        && let Some(cid) = resolved
            .pointer("/endpoint/browseEndpoint/browseId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| is_uc_channel_id(c))
    {
        return Ok(cid.to_owned());
    }
    if (target_url.starts_with("http://") || target_url.starts_with("https://"))
        && let Ok(res) = http_fetch_bytes(
            &target_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![
                    ("user-agent".to_owned(), YT_WEB_UA.to_owned()),
                    ("accept-language".to_owned(), "en-US,en;q=0.9".to_owned()),
                ],
                body: RequestBody::None,
                timeout_ms: TIMEOUT_MS,
                max_bytes: 2 * 1024 * 1024,
                allow_private,
                allow_lan: false,
            },
        )
        .await
        && (200..300).contains(&res.status)
    {
        let html = String::from_utf8_lossy(&res.body);
        for marker in ["\"channelId\":\"", "\"browseId\":\"", "/channel/"] {
            if let Some(pos) = html.find(marker) {
                let rest = &html[pos + marker.len()..];
                let end = rest
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                    .unwrap_or(rest.len());
                let cand = &rest[..end];
                if is_uc_channel_id(cand) {
                    return Ok(cand.to_owned());
                }
            }
        }
    }
    Err(HttpError::new(400, "Could not resolve YouTube channel ID"))
}

fn extract_page_header_meta(data: &Value) -> (String, String, String) {
    let ph = data.pointer("/header/pageHeaderRenderer/content/pageHeaderViewModel");
    let banner_url = fix_url(
        ph.and_then(|p| p.pointer("/banner/imageBannerViewModel/image/sources"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|s| s.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let mut handle = String::new();
    let mut subscriber_text = String::new();
    if let Some(rows) = ph
        .and_then(|p| p.pointer("/metadata/contentMetadataViewModel/metadataRows"))
        .and_then(Value::as_array)
    {
        for row in rows {
            if let Some(parts) = row.get("metadataParts").and_then(Value::as_array) {
                for part in parts {
                    let txt = part
                        .pointer("/text/content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if handle.is_empty() && txt.starts_with('@') {
                        handle = txt.to_owned();
                    }
                    if subscriber_text.is_empty() && txt.to_ascii_lowercase().contains("subscriber")
                    {
                        subscriber_text = txt.to_owned();
                    }
                }
            }
        }
    }
    (banner_url, handle, subscriber_text)
}

fn extract_vanity_handle(vanity: &str) -> String {
    let Some(pos) = vanity.find('@') else {
        return String::new();
    };
    let rest = vanity.get(pos..).unwrap_or("");
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    rest.get(..end).unwrap_or("").to_owned()
}

pub(crate) fn parse_youtube_channel_browse_json(
    channel_id: &str,
    data: &Value,
    limit: usize,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> YoutubeChannelPage {
    let meta = data.pointer("/metadata/channelMetadataRenderer");
    let (banner_url, hdr_handle, subscriber_text) = extract_page_header_meta(data);
    let vanity = meta
        .and_then(|m| m.get("vanityChannelUrl"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let handle = if !hdr_handle.is_empty() {
        hdr_handle
    } else {
        extract_vanity_handle(vanity)
    };
    let avatar_url = fix_url(
        meta.and_then(|m| m.pointer("/avatar/thumbnails"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
            .and_then(|t| t.get("url"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let name = truncate_chars(
        meta.and_then(|m| m.get("title"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| (!handle.is_empty()).then_some(handle.as_str()))
            .unwrap_or(channel_id),
        120,
    );
    let creator = PlatformCreator {
        id: format!("youtube:{channel_id}"),
        source: "youtube".to_owned(),
        handle,
        name,
        url: format!("https://www.youtube.com/channel/{channel_id}"),
        channel_id: channel_id.to_owned(),
        avatar_url,
        banner_url,
        description: truncate_chars(
            meta.and_then(|m| m.get("description"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim(),
            2000,
        ),
        subscriber_text,
    };

    let mut items = Vec::new();
    let mut seen = HashSet::new();
    let mut next_cursor: Option<String> = None;

    let collect_grid = |grid: &[Value],
                        items: &mut Vec<Value>,
                        seen: &mut HashSet<String>,
                        next_cursor: &mut Option<String>| {
        for entry in grid {
            if let Some(tok) = entry
                .pointer("/continuationItemRenderer/continuationEndpoint/continuationCommand/token")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                *next_cursor = Some(tok.to_owned());
                continue;
            }
            let content = entry.pointer("/richItemRenderer/content");
            let item = parse_yt_channel_lockup(
                content.and_then(|c| c.get("lockupViewModel")),
                register_thumb,
                &creator,
            )
            .or_else(|| {
                parse_yt_shorts_lockup(
                    content.and_then(|c| c.get("shortsLockupViewModel")),
                    register_thumb,
                    &creator,
                )
            })
            .or_else(|| {
                parse_yt_video_renderer(
                    content.and_then(|c| {
                        c.get("videoRenderer")
                            .or_else(|| c.get("gridVideoRenderer"))
                            .or_else(|| c.get("reelItemRenderer"))
                    }),
                    register_thumb,
                    Some(&creator),
                )
            });
            let Some(item) = item else {
                continue;
            };
            let item_id = item
                .get("itemId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if item_id.is_empty() || !seen.insert(item_id) {
                continue;
            }
            if items.len() < limit {
                items.push(item);
            }
        }
    };

    if let Some(actions) = data
        .get("onResponseReceivedActions")
        .and_then(Value::as_array)
    {
        for action in actions {
            if let Some(cont_items) = action
                .pointer("/appendContinuationItemsAction/continuationItems")
                .and_then(Value::as_array)
            {
                collect_grid(cont_items, &mut items, &mut seen, &mut next_cursor);
            }
        }
    }

    if items.is_empty() {
        let tabs = data
            .pointer("/contents/twoColumnBrowseResultsRenderer/tabs")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        for tab in tabs {
            let grid = tab
                .pointer("/tabRenderer/content/richGridRenderer/contents")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            collect_grid(grid, &mut items, &mut seen, &mut next_cursor);
            if !items.is_empty() {
                break;
            }
        }
    }

    let verified = data
        .pointer("/header/pageHeaderRenderer/content/pageHeaderViewModel/title/dynamicTextViewModel/text/attachmentRuns")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
        || data
            .pointer("/header/c4TabbedHeaderRenderer/badges")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().any(|b| {
                    b.pointer("/metadataBadgeRenderer/style")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.contains("VERIFIED"))
                })
            });

    YoutubeChannelPage {
        creator,
        items,
        next_cursor,
        verified,
    }
}

/// Fetches a YouTube channel's metadata (`banner`, `@handle`, `subscriberText`) and paginated Videos/Live/Shorts grid via InnerTube `browse`.
pub async fn fetch_youtube_channel_page(
    raw_input: &str,
    limit: usize,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<YoutubeChannelPage, HttpError> {
    fetch_youtube_channel_page_with_opts(
        raw_input,
        None,
        None,
        limit,
        api_base,
        allow_private,
        register_thumb,
    )
    .await
}

pub async fn fetch_youtube_channel_page_with_opts(
    raw_input: &str,
    tab: Option<&str>,
    cursor: Option<&str>,
    limit: usize,
    api_base: &str,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Result<YoutubeChannelPage, HttpError> {
    let channel_id =
        resolve_youtube_channel_id_innertube(raw_input, api_base, allow_private).await?;
    let mut payload = Map::new();
    let clean_cursor = cursor.map(str::trim).filter(|s| !s.is_empty());
    if let Some(tok) = clean_cursor {
        payload.insert("continuation".to_owned(), Value::String(tok.to_owned()));
    } else {
        let params = match tab.map(|t| t.trim().to_ascii_lowercase()).as_deref() {
            Some("streams" | "live" | "livestreams") => YT_STREAMS_TAB_PARAMS,
            Some("shorts") => YT_SHORTS_TAB_PARAMS,
            _ => YT_VIDEOS_TAB_PARAMS,
        };
        payload.insert("browseId".to_owned(), Value::String(channel_id.clone()));
        payload.insert("params".to_owned(), Value::String(params.to_owned()));
    }
    let data = yt_post("browse", payload, api_base, allow_private).await?;
    Ok(parse_youtube_channel_browse_json(
        &channel_id,
        &data,
        limit,
        register_thumb,
    ))
}

// --- Native Rumble Video Playback (oEmbed + embedJS) ---

pub(crate) fn extract_rumble_embed_id(text: &str) -> Option<String> {
    let low = text.to_ascii_lowercase();
    let mut cur = 0usize;
    while let Some(rel) = low.get(cur..).and_then(|s| s.find("/embed/")) {
        let start = cur + rel + "/embed/".len();
        cur = start;
        let Some(rest) = text.get(start..) else {
            break;
        };
        if !rest
            .as_bytes()
            .first()
            .is_some_and(|b| b.eq_ignore_ascii_case(&b'v'))
        {
            continue;
        }
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric())
            .unwrap_or(rest.len());
        if end >= 2 {
            return Some(rest[..end].to_owned());
        }
    }
    None
}

pub async fn resolve_rumble_video(
    raw_url: &str,
    site_origin: &str,
    allow_private: bool,
) -> Result<DirectVideoResolution, HttpError> {
    let origin = site_origin.trim_end_matches('/');
    let mut embed_id = extract_rumble_embed_id(raw_url).unwrap_or_default();
    let mut oembed: Option<Value> = None;

    if embed_id.is_empty() {
        let oe_url = format!(
            "{origin}/api/Media/oembed.json?url={}",
            percent_encode(raw_url)
        );
        let oe_res = http_fetch_bytes(
            &oe_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![("accept".to_owned(), "application/json".to_owned())],
                body: RequestBody::None,
                timeout_ms: TIMEOUT_MS,
                max_bytes: 512 * 1024,
                allow_private,
                allow_lan: false,
            },
        )
        .await
        .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

        let oe_text = String::from_utf8_lossy(&oe_res.body);
        if is_cloudflare_challenge(oe_res.status, &oe_res.headers, &oe_text) {
            return Err(HttpError::new(403, RUMBLE_CHALLENGE_ERROR));
        }
        if !(200..300).contains(&oe_res.status) {
            return Err(HttpError::new(
                if oe_res.status == 404 { 404 } else { 502 },
                format!("Rumble oEmbed answered {}", oe_res.status),
            ));
        }
        let parsed: Value = serde_json::from_slice(&oe_res.body).unwrap_or(Value::Null);
        if let Some(html) = parsed.get("html").and_then(Value::as_str)
            && let Some(found) = extract_rumble_embed_id(html)
        {
            embed_id = found;
        }
        oembed = Some(parsed);
    }

    if embed_id.is_empty() {
        return Err(HttpError::new(
            404,
            "Could not find a Rumble embed ID for that link",
        ));
    }

    let js_url = format!(
        "{origin}/embedJS/u3/?request=video&ver=2&v={}",
        percent_encode(&embed_id)
    );
    let res = http_fetch_bytes(
        &js_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: TIMEOUT_MS,
            max_bytes: 2 * 1024 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .map_err(|e| HttpError::new(if e.status > 0 { e.status } else { 502 }, e.message))?;

    let text = String::from_utf8_lossy(&res.body);
    if is_cloudflare_challenge(res.status, &res.headers, &text) {
        return Err(HttpError::new(403, RUMBLE_CHALLENGE_ERROR));
    }
    if !(200..300).contains(&res.status) {
        return Err(HttpError::new(
            502,
            format!("Rumble video API answered {}", res.status),
        ));
    }
    let data: Value = serde_json::from_slice(&res.body)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| HttpError::new(404, "Rumble video not found"))?;

    let data_h = value_as_u64(data.get("h")).unwrap_or(0) as u32;
    let mut streams: Vec<DirectStream> = Vec::new();
    let mut seen_h: HashSet<u32> = HashSet::new();
    let mut seen_hls: HashSet<u32> = HashSet::new();

    let normalize_stream_url = |entry: &Value| -> Option<String> {
        let raw = entry
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let url = if raw.starts_with("//") {
            format!("https:{raw}")
        } else {
            raw.to_owned()
        };
        (url.starts_with("http://") || url.starts_with("https://")).then_some(url)
    };

    {
        let mut add_mp4 = |entry: &Value, label_height: u32| {
            let Some(url) = normalize_stream_url(entry) else {
                return;
            };
            let h = value_as_u64(entry.pointer("/meta/h"))
                .map(|v| v as u32)
                .filter(|&v| v > 0)
                .or_else(|| (label_height > 0).then_some(label_height))
                .or_else(|| (data_h > 0).then_some(data_h))
                .unwrap_or(480);
            if !seen_h.insert(h) {
                return;
            }
            streams.push(DirectStream {
                id: format!("{h}p"),
                label: if h >= 2160 {
                    format!("{h}p (4K)")
                } else {
                    format!("{h}p")
                },
                height: h,
                codec: "mp4".to_owned(),
                url,
                filename: format!("{embed_id}_{h}p.mp4"),
                size_bytes: value_as_u64(entry.pointer("/meta/size")).unwrap_or(0),
                hls: false,
            });
        };

        if let Some(ua_mp4) = data.pointer("/ua/mp4").and_then(Value::as_object) {
            for (k, v) in ua_mp4 {
                let label_h = k.trim().parse::<u32>().unwrap_or(0);
                add_mp4(v, label_h);
            }
        }
        if let Some(u_mp4) = data.pointer("/u/mp4") {
            add_mp4(u_mp4, data_h);
        }
    }

    {
        let mut added_hls = false;
        let mut add_hls = |entry: &Value, label_height: u32| -> bool {
            let Some(url) = normalize_stream_url(entry) else {
                return false;
            };
            let h = value_as_u64(entry.pointer("/meta/h"))
                .map(|v| v as u32)
                .filter(|&v| v > 0)
                .or_else(|| (label_height > 0).then_some(label_height))
                .or_else(|| (data_h > 0).then_some(data_h))
                .unwrap_or(720);
            if !seen_hls.insert(h) {
                return false;
            }
            let id = if seen_h.contains(&h) {
                format!("{h}p-hls")
            } else {
                format!("{h}p")
            };
            seen_h.insert(h);
            streams.push(DirectStream {
                id,
                label: if h >= 2160 {
                    format!("{h}p (4K)")
                } else {
                    format!("{h}p")
                },
                height: h,
                codec: "mpegts".to_owned(),
                url,
                filename: String::new(),
                size_bytes: 0,
                hls: true,
            });
            true
        };

        if let Some(ua_hls) = data.pointer("/ua/hls").and_then(Value::as_object) {
            for (k, v) in ua_hls {
                if k.trim().eq_ignore_ascii_case("auto") {
                    continue;
                }
                let label_h = k.trim().parse::<u32>().unwrap_or(0);
                added_hls |= add_hls(v, label_h);
            }
            if !added_hls
                && let Some((_, auto_entry)) = ua_hls
                    .iter()
                    .find(|(k, _)| k.trim().eq_ignore_ascii_case("auto"))
            {
                added_hls |= add_hls(auto_entry, if data_h > 0 { data_h } else { 720 });
            }
        }
        if !added_hls && let Some(u_hls) = data.pointer("/u/hls") {
            add_hls(u_hls, if data_h > 0 { data_h } else { 720 });
        }
    }

    streams.sort_by_key(|b| std::cmp::Reverse(b.height));
    if streams.is_empty() {
        return Err(HttpError::new(
            502,
            "No playable streams available for this Rumble video",
        ));
    }

    let mut subtitles = Vec::new();
    if let Some(cc) = data.get("cc").and_then(Value::as_object) {
        for (lang, track) in cc {
            let path = track
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if path.starts_with("http://") || path.starts_with("https://") {
                let name = track
                    .get("language")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(lang)
                    .to_owned();
                subtitles.push(DirectSubtitle {
                    lang: lang.clone(),
                    name,
                    auto: false,
                    url: path.to_owned(),
                });
            }
        }
    }

    let author_name = truncate_chars(
        data.pointer("/author/name")
            .and_then(Value::as_str)
            .or_else(|| {
                oembed
                    .as_ref()
                    .and_then(|o| o.get("author_name"))
                    .and_then(Value::as_str)
            })
            .unwrap_or("Rumble")
            .trim(),
        120,
    );
    let author_url = data
        .pointer("/author/url")
        .and_then(Value::as_str)
        .or_else(|| {
            oembed
                .as_ref()
                .and_then(|o| o.get("author_url"))
                .and_then(Value::as_str)
        })
        .unwrap_or("")
        .trim()
        .to_owned();
    let dur = value_as_u64(data.get("duration")).filter(|&d| d > 0);
    let title = truncate_chars(
        data.get("title")
            .and_then(Value::as_str)
            .or_else(|| {
                oembed
                    .as_ref()
                    .and_then(|o| o.get("title"))
                    .and_then(Value::as_str)
            })
            .unwrap_or(&embed_id)
            .trim(),
        300,
    );
    let thumb_url = data
        .get("i")
        .and_then(Value::as_str)
        .or_else(|| {
            oembed
                .as_ref()
                .and_then(|o| o.get("thumbnail_url"))
                .and_then(Value::as_str)
        })
        .unwrap_or("")
        .trim()
        .to_owned();
    let webpage_url = data
        .get("share_url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(raw_url)
        .to_owned();
    let live_flag = value_as_u64(data.get("live")).unwrap_or(0);
    let is_live = live_flag == 2 || (live_flag > 0 && dur.is_none());

    Ok(DirectVideoResolution {
        id: format!("rumble:{embed_id}"),
        source: "rumble".to_owned(),
        title,
        description: String::new(),
        duration: dur,
        upload_date: data
            .get("pubDate")
            .and_then(Value::as_str)
            .map(|s| s.chars().take(10).collect())
            .unwrap_or_default(),
        view_count: None,
        is_live,
        thumbnail_url: thumb_url,
        webpage_url,
        creator: PlatformCreator {
            id: if author_url.is_empty() {
                String::new()
            } else {
                format!("rumble:{}", author_name.to_ascii_lowercase())
            },
            source: "rumble".to_owned(),
            name: author_name,
            handle: String::new(),
            url: author_url,
            channel_id: String::new(),
            avatar_url: String::new(),
            banner_url: String::new(),
            description: String::new(),
            subscriber_text: String::new(),
        },
        streams,
        chapters: Vec::new(),
        subtitles,
        related: Vec::new(),
    })
}

/// Parses a Rumble channel/user URL (`https://rumble.com/c/<slug>` or `/user/<slug>`) into
/// `(kind, slug, canonical_url)`.
pub fn parse_rumble_channel_url(raw_url: &str) -> Option<(String, String, String)> {
    let parsed = url::Url::parse(raw_url.trim()).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let host = host.strip_prefix("www.").unwrap_or(&host);
    let host = host.strip_prefix("m.").unwrap_or(host);
    if host != "rumble.com" {
        return None;
    }
    let mut segs = parsed.path().split('/').filter(|s| !s.is_empty());
    let kind = segs.next()?.to_ascii_lowercase();
    let slug = segs.next()?.trim().to_owned();
    if !matches!(kind.as_str(), "c" | "user") || slug.is_empty() {
        return None;
    }
    let canonical = format!("https://rumble.com/{kind}/{slug}");
    Some((kind, slug, canonical))
}

/// Fetches Rumble's lightweight public oEmbed JSON (`author_name`, `author_url`, `title`,
/// `thumbnail_url`). Non-fatal on error so video playback never blocks if oEmbed is unreachable.
pub async fn fetch_rumble_oembed(
    raw_url: &str,
    site_origin: &str,
    allow_private: bool,
) -> Option<Value> {
    let origin = site_origin.trim_end_matches('/');
    let oe_url = format!(
        "{origin}/api/Media/oembed.json?url={}",
        percent_encode(raw_url)
    );
    let oe_res = http_fetch_bytes(
        &oe_url,
        HttpFetchOptions {
            method: Method::GET,
            headers: vec![("accept".to_owned(), "application/json".to_owned())],
            body: RequestBody::None,
            timeout_ms: 4_000,
            max_bytes: 256 * 1024,
            allow_private,
            allow_lan: false,
        },
    )
    .await
    .ok()?;
    if !(200..300).contains(&oe_res.status) {
        return None;
    }
    serde_json::from_slice::<Value>(&oe_res.body)
        .ok()
        .filter(Value::is_object)
}

#[derive(Debug, Clone, Copy)]
pub struct RumbleCreatorSearchOptions<'a> {
    pub site_origin: &'a str,
    pub ubit_bin: &'a str,
    pub ubit_config_dir: &'a str,
    pub allow_private: bool,
    pub limit: usize,
}

struct RumbleVideoSample {
    url: String,
    author: String,
    thumbnail: String,
}

fn rumble_direct_slug(query: &str) -> Option<String> {
    let clean = query.trim().trim_start_matches('@');
    let slug: String = clean
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(*c, '_' | '-'))
        .collect();
    (3..=48).contains(&slug.len()).then_some(slug)
}

fn push_rumble_creator(out: &mut Vec<Value>, seen: &mut HashSet<String>, creator: Value) {
    let Some(id) = creator
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    if seen.insert(id.to_ascii_lowercase()) {
        out.push(creator);
    }
}

fn parse_rumble_channel_search_entries(
    info: &Value,
    limit: usize,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    out: &mut Vec<Value>,
    seen: &mut HashSet<String>,
) {
    let Some(entries) = info.get("entries").and_then(Value::as_array) else {
        return;
    };
    for entry in entries.iter().take(limit) {
        let cid = entry.get("id").and_then(Value::as_str).unwrap_or("").trim();
        let url = entry
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if cid.is_empty() || url.is_empty() {
            continue;
        }
        let slug = entry
            .get("author")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                cid.split('/')
                    .nth(1)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(cid)
            });
        let handle = if slug.is_empty() {
            String::new()
        } else if slug.starts_with('@') {
            slug.to_owned()
        } else {
            format!("@{slug}")
        };
        let name = truncate_chars(
            entry
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(slug),
            120,
        );
        let raw_avatar = entry
            .get("thumbnail")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        let avatar = if raw_avatar.is_empty() {
            String::new()
        } else {
            register_thumb(raw_avatar)
        };
        let subscriber_text = entry
            .get("subscriberText")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let verified = entry
            .get("verified")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        push_rumble_creator(
            out,
            seen,
            json!({
                "id": format!("rumble:{cid}"),
                "source": "rumble",
                "handle": handle,
                "name": name,
                "url": url,
                "channelId": cid,
                "avatar": avatar,
                "avatarUrl": normalize_creator_avatar_url(raw_avatar),
                "subscriberText": subscriber_text,
                "verified": verified,
                "followedAt": 0,
                "followed": false,
            }),
        );
    }
}

fn parse_rumble_direct_channel(
    direct: &Value,
    slug: &str,
    ch_url: &str,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Option<Value> {
    let entries = direct.get("entries").and_then(Value::as_array)?;
    let first = entries.first()?;
    let display_raw = first
        .get("author")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            direct
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or(slug);
    let raw_thumb = direct
        .get("thumbnail")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            first
                .get("thumbnail")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("");
    let avatar = if raw_thumb.is_empty() {
        String::new()
    } else {
        register_thumb(raw_thumb)
    };
    Some(json!({
        "id": format!("rumble:c/{}", slug.to_ascii_lowercase()),
        "source": "rumble",
        "handle": format!("@{slug}"),
        "name": truncate_chars(display_raw, 120),
        "url": ch_url,
        "channelId": format!("c/{slug}"),
        "avatar": avatar,
        "avatarUrl": normalize_creator_avatar_url(raw_thumb),
        "subscriberText": "",
        "verified": false,
        "followedAt": 0,
        "followed": false,
    }))
}

fn sample_unique_rumble_authors(vids: &Value, max: usize) -> Vec<RumbleVideoSample> {
    let Some(entries) = vids.get("entries").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut sample = Vec::new();
    let mut seen_author = HashSet::new();
    for entry in entries {
        let url = entry
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let author = entry
            .get("author")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if url.is_empty() || author.is_empty() || !seen_author.insert(author.to_ascii_lowercase()) {
            continue;
        }
        let thumbnail = entry
            .get("thumbnail")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        sample.push(RumbleVideoSample {
            url: url.to_owned(),
            author: author.to_owned(),
            thumbnail,
        });
        if sample.len() >= max {
            break;
        }
    }
    sample
}

fn rumble_creator_from_oembed(
    sample: &RumbleVideoSample,
    oembed: &Value,
    origin: &str,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Option<Value> {
    let author_url = oembed.get("author_url").and_then(Value::as_str)?;
    let (kind, slug, _) = parse_rumble_channel_url(author_url)?;
    let cid = format!("{kind}/{slug}");
    let name_raw = oembed
        .get("author_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| (!sample.author.is_empty()).then_some(sample.author.as_str()))
        .unwrap_or(&slug);
    let thumb_raw = if !sample.thumbnail.is_empty() {
        sample.thumbnail.as_str()
    } else {
        oembed
            .get("thumbnail_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
    };
    let avatar = if thumb_raw.is_empty() {
        String::new()
    } else {
        register_thumb(thumb_raw)
    };
    Some(json!({
        "id": format!("rumble:{}", cid.to_ascii_lowercase()),
        "source": "rumble",
        "handle": format!("@{slug}"),
        "name": truncate_chars(name_raw, 120),
        "url": format!("{origin}/{cid}"),
        "channelId": cid,
        "avatar": avatar,
        "avatarUrl": normalize_creator_avatar_url(thumb_raw),
        "subscriberText": "",
        "verified": false,
        "followedAt": 0,
        "followed": false,
    }))
}

async fn search_rumble_creators_with<F, Fut>(
    query: &str,
    site_origin: &str,
    limit: usize,
    allow_private: bool,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
    run_ubit: F,
) -> Vec<Value>
where
    F: Fn(String, Duration) -> Fut + Sync,
    Fut: Future<Output = Option<Value>> + Send,
{
    let trimmed_origin = site_origin.trim().trim_end_matches('/');
    let origin = if trimmed_origin.is_empty() {
        DEFAULT_RUMBLE_SITE
    } else {
        trimmed_origin
    };
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    let ch_search_url = format!("{origin}/search/channel?q={}", percent_encode(query));
    if let Some(info) = run_ubit(ch_search_url, Duration::from_secs(12)).await {
        parse_rumble_channel_search_entries(&info, limit, register_thumb, &mut out, &mut seen);
    }

    if out.is_empty()
        && limit > 0
        && let Some(slug) = rumble_direct_slug(query)
    {
        let ch_url = format!("{origin}/c/{slug}");
        if let Some(direct) = run_ubit(ch_url.clone(), Duration::from_secs(6)).await
            && let Some(creator) =
                parse_rumble_direct_channel(&direct, &slug, &ch_url, register_thumb)
        {
            push_rumble_creator(&mut out, &mut seen, creator);
        }
    }

    if out.len() < 3 && out.len() < limit {
        let vid_search_url = format!("{origin}/search/video?q={}", percent_encode(query));
        if let Some(vids) = run_ubit(vid_search_url, Duration::from_secs(10)).await {
            let samples = sample_unique_rumble_authors(&vids, 4);
            let resolved = join_all(samples.iter().map(|sample| async {
                let oe = fetch_rumble_oembed(&sample.url, origin, allow_private).await?;
                rumble_creator_from_oembed(sample, &oe, origin, register_thumb)
            }))
            .await;
            for creator in resolved.into_iter().flatten() {
                if out.len() >= limit {
                    break;
                }
                push_rumble_creator(&mut out, &mut seen, creator);
            }
        }
    }

    out
}

/// Searches Rumble creators via `ubit` on `/search/channel?q=...`, falling back to a direct
/// `/c/<slug>` probe and `/search/video?q=...` + Rumble's public oEmbed endpoint when channel
/// search fails or returns fewer than 3 creators (`searchRumbleCreatorsViaUbit` parity).
pub async fn search_rumble_creators_via_ubit(
    query: &str,
    opts: RumbleCreatorSearchOptions<'_>,
    register_thumb: &(dyn Fn(&str) -> String + Sync),
) -> Vec<Value> {
    let ubit_bin = opts.ubit_bin.to_owned();
    let ubit_config_dir = opts.ubit_config_dir.to_owned();
    search_rumble_creators_with(
        query,
        opts.site_origin,
        opts.limit,
        opts.allow_private,
        register_thumb,
        move |url, timeout| {
            let bin = ubit_bin.clone();
            let cfg = ubit_config_dir.clone();
            async move { ubit_info(&bin, &url, &cfg, timeout).await.ok() }
        },
    )
    .await
}

pub fn default_yt_api_base() -> &'static str {
    DEFAULT_YT_API_BASE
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
    use tokio::net::TcpListener;

    #[test]
    fn detects_cloudflare_403_challenge_header_and_body() {
        assert!(is_cloudflare_challenge(
            403,
            &[("cf-mitigated".to_owned(), "challenge".to_owned())],
            ""
        ));
        assert!(is_cloudflare_challenge(
            403,
            &[],
            "<html><title>Just a moment...</title></html>"
        ));
        assert!(is_cloudflare_challenge(
            403,
            &[],
            "<script src='https://challenges.cloudflare.com/turnstile'></script>"
        ));
        assert!(!is_cloudflare_challenge(
            200,
            &[("cf-mitigated".to_owned(), "challenge".to_owned())],
            "Just a moment"
        ));
        assert!(!is_cloudflare_challenge(403, &[], "Access denied"));
    }

    #[test]
    fn parses_youtube_innertube_search_channels_and_videos() {
        let payload = json!({
            "contents": {
                "twoColumnSearchResultsRenderer": {
                    "primaryContents": {
                        "sectionListRenderer": {
                            "contents": [{
                                "itemSectionRenderer": {
                                    "contents": [
                                        {
                                            "channelRenderer": {
                                                "channelId": "UC1234567890123456789012",
                                                "title": { "simpleText": "Veritasium" },
                                                "navigationEndpoint": {
                                                    "browseEndpoint": { "canonicalBaseUrl": "/@veritasium" }
                                                },
                                                "subscriberCountText": { "simpleText": "@veritasium" },
                                                "videoCountText": { "simpleText": "16M subscribers" },
                                                "thumbnail": { "thumbnails": [{ "url": "//yt3.ggpht.com/av.jpg" }] }
                                            }
                                        },
                                        {
                                            "videoRenderer": {
                                                "videoId": "dQw4w9WgXcQ",
                                                "title": { "runs": [{ "text": "Why Math Works" }] },
                                                "ownerText": {
                                                    "runs": [{
                                                        "text": "Veritasium",
                                                        "navigationEndpoint": {
                                                            "browseEndpoint": { "browseId": "UC1234567890123456789012" }
                                                        }
                                                    }]
                                                },
                                                "lengthText": { "simpleText": "18:05" },
                                                "thumbnail": { "thumbnails": [{ "url": "https://i.ytimg.com/vi/dQw4w9WgXcQ/hq.jpg" }] }
                                            }
                                        }
                                    ]
                                }
                            }]
                        }
                    }
                }
            }
        });

        let res = parse_youtube_search_json(&payload, 12, &|u| format!("/thumb?u={u}"));
        assert_eq!(res.creators.len(), 1);
        assert_eq!(res.creators[0]["id"], "youtube:UC1234567890123456789012");
        assert_eq!(res.creators[0]["handle"], "@veritasium");
        assert_eq!(res.creators[0]["subscriberText"], "16M subscribers");
        assert_eq!(
            res.creators[0]["url"],
            "https://www.youtube.com/channel/UC1234567890123456789012"
        );
        assert_eq!(
            res.creators[0]["avatar"],
            "/thumb?u=https://yt3.ggpht.com/av.jpg"
        );
        assert_eq!(res.creators[0]["avatarUrl"], "https://yt3.ggpht.com/av.jpg");

        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0]["id"], "youtube:dQw4w9WgXcQ");
        assert_eq!(
            res.items[0]["creatorId"],
            "youtube:UC1234567890123456789012"
        );
        assert_eq!(
            res.items[0]["creatorUrl"],
            "https://www.youtube.com/channel/UC1234567890123456789012"
        );
        assert_eq!(res.items[0]["duration"], 1085);
    }

    #[test]
    fn parses_youtube_channel_page_header_and_lockup_grid() {
        let payload = json!({
            "metadata": {
                "channelMetadataRenderer": {
                    "title": "Fireship",
                    "description": "High-intensity code tutorials",
                    "vanityChannelUrl": "http://www.youtube.com/@Fireship",
                    "avatar": { "thumbnails": [{ "url": "https://yt3.ggpht.com/fireship.jpg" }] }
                }
            },
            "header": {
                "pageHeaderRenderer": {
                    "content": {
                        "pageHeaderViewModel": {
                            "banner": {
                                "imageBannerViewModel": {
                                    "image": { "sources": [{ "url": "//yt3.ggpht.com/banner.jpg" }] }
                                }
                            },
                            "metadata": {
                                "contentMetadataViewModel": {
                                    "metadataRows": [
                                        { "metadataParts": [{ "text": { "content": "@Fireship" } }] },
                                        { "metadataParts": [{ "text": { "content": "3.5M subscribers" } }, { "text": { "content": "700 videos" } }] }
                                    ]
                                }
                            }
                        }
                    }
                }
            },
            "contents": {
                "twoColumnBrowseResultsRenderer": {
                    "tabs": [{
                        "tabRenderer": {
                            "content": {
                                "richGridRenderer": {
                                    "contents": [
                                        {
                                            "richItemRenderer": {
                                                "content": {
                                                    "lockupViewModel": {
                                                        "contentType": "LOCKUP_CONTENT_TYPE_VIDEO",
                                                        "contentId": "aaaaaaaaaaa",
                                                        "metadata": {
                                                            "lockupMetadataViewModel": {
                                                                "title": { "content": "Rust in 100 Seconds" }
                                                            }
                                                        },
                                                        "contentImage": {
                                                            "thumbnailViewModel": {
                                                                "image": { "sources": [{ "url": "https://i.ytimg.com/vi/aaaaaaaaaaa/hq.jpg" }] },
                                                                "overlays": [{
                                                                    "thumbnailOverlayBadgeViewModel": {
                                                                        "thumbnailBadges": [{ "thumbnailBadgeViewModel": { "text": "2:15" } }]
                                                                    }
                                                                }]
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        },
                                        {
                                            "richItemRenderer": {
                                                "content": {
                                                    "videoRenderer": {
                                                        "videoId": "bbbbbbbbbbb",
                                                        "title": { "simpleText": "Zig in 100 Seconds" },
                                                        "lengthText": { "simpleText": "2:30" }
                                                    }
                                                }
                                            }
                                        }
                                    ]
                                }
                            }
                        }
                    }]
                }
            }
        });

        let page =
            parse_youtube_channel_browse_json("UCsBjURrPoezykLs9EqgamOA", &payload, 30, &|u| {
                format!("/t/{}", u.len())
            });
        assert_eq!(page.creator.id, "youtube:UCsBjURrPoezykLs9EqgamOA");
        assert_eq!(page.creator.handle, "@Fireship");
        assert_eq!(page.creator.subscriber_text, "3.5M subscribers");
        assert_eq!(page.creator.banner_url, "https://yt3.ggpht.com/banner.jpg");
        assert_eq!(page.creator.description, "High-intensity code tutorials");
        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0]["id"], "youtube:aaaaaaaaaaa");
        assert_eq!(page.items[0]["title"], "Rust in 100 Seconds");
        assert_eq!(page.items[0]["duration"], 135);
        assert_eq!(page.items[1]["id"], "youtube:bbbbbbbbbbb");
        assert_eq!(page.items[1]["duration"], 150);
    }

    #[tokio::test]
    async fn resolves_rumble_video_via_oembed_and_embedjs_multi_quality() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let origin = format!("http://127.0.0.1:{port}");
        let origin_srv = origin.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let origin_srv = origin_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let origin_srv = origin_srv.clone();
                        async move {
                            let path = req.uri().path();
                            if path == "/api/Media/oembed.json" {
                                let body = json!({
                                    "title": "Oembed Title",
                                    "author_name": "Rumble Creator",
                                    "author_url": format!("{origin_srv}/c/RumbleCreator"),
                                    "html": format!("<iframe src=\"{origin_srv}/embed/v6abc12/\"></iframe>")
                                });
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(body.to_string())))
                                        .expect("resp"),
                                );
                            }
                            if path == "/embedJS/u3/" {
                                let body = json!({
                                    "title": "Full Rumble Video",
                                    "duration": 315,
                                    "pubDate": "2026-11-20T12:00:00+00:00",
                                    "i": "https://sp.rmbl.ws/thumb.jpg",
                                    "share_url": "https://rumble.com/v6abc12-video.html",
                                    "author": { "name": "Rumble Creator", "url": "https://rumble.com/c/RumbleCreator" },
                                    "ua": {
                                        "mp4": {
                                            "480": { "url": "https://cdn.rmbl.ws/480.mp4", "meta": { "h": 480, "size": 1000 } },
                                            "1080": { "url": "https://cdn.rmbl.ws/1080.mp4", "meta": { "h": 1080, "size": 5000 } }
                                        }
                                    },
                                    "u": {
                                        "mp4": { "url": "https://cdn.rmbl.ws/720.mp4", "meta": { "h": 720, "size": 2500 } }
                                    },
                                    "cc": {
                                        "en": { "path": "https://cdn.rmbl.ws/en.vtt", "language": "English" }
                                    }
                                });
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .expect("resp"));
                            }
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"))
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

        let resolved = resolve_rumble_video("https://rumble.com/v6abc12-video.html", &origin, true)
            .await
            .expect("resolve rumble");

        assert_eq!(resolved.id, "rumble:v6abc12");
        assert_eq!(resolved.title, "Full Rumble Video");
        assert_eq!(resolved.duration, Some(315));
        assert_eq!(resolved.upload_date, "2026-11-20");
        assert_eq!(resolved.streams.len(), 3);
        assert_eq!(resolved.streams[0].id, "1080p");
        assert_eq!(resolved.streams[1].id, "720p");
        assert_eq!(resolved.streams[2].id, "480p");
        assert_eq!(resolved.subtitles.len(), 1);
        assert_eq!(resolved.subtitles[0].lang, "en");

        srv.abort();
    }

    async fn spawn_rumble_oembed_server(
        routes: Vec<(&'static str, StatusCode, Value)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let origin = format!("http://127.0.0.1:{port}");
        let routes = std::sync::Arc::new(routes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let routes = routes.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let routes = routes.clone();
                        async move {
                            let path = req.uri().path();
                            let query = req.uri().query().unwrap_or("");
                            if path == "/api/Media/oembed.json" {
                                for (needle, status, body) in routes.iter() {
                                    if query.contains(needle) {
                                        return Ok::<_, std::convert::Infallible>(
                                            Response::builder()
                                                .status(*status)
                                                .header("content-type", "application/json")
                                                .body(Full::new(Bytes::from(body.to_string())))
                                                .expect("resp"),
                                        );
                                    }
                                }
                            }
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .expect("resp"))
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
        (origin, srv)
    }

    #[tokio::test]
    async fn rumble_creator_search_keeps_primary_channel_results_without_fallbacks() {
        let called = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let called_cb = called.clone();
        let creators = search_rumble_creators_with(
            "tech",
            "https://rumble.com",
            8,
            true,
            &|u| format!("/thumb?u={u}"),
            move |url, _timeout| {
                let called_cb = called_cb.clone();
                async move {
                    called_cb.lock().expect("lock").push(url.clone());
                    if url.contains("/search/channel?") {
                        return Some(json!({
                            "entries": [
                                {
                                    "id": "c/TechOne",
                                    "url": "https://rumble.com/c/TechOne",
                                    "title": "Tech One",
                                    "author": "TechOne",
                                    "thumbnail": "https://sp.rmbl.ws/t1.jpg",
                                    "subscriberText": "10K followers",
                                    "verified": true
                                },
                                {
                                    "id": "c/TechTwo",
                                    "url": "https://rumble.com/c/TechTwo",
                                    "title": "Tech Two"
                                },
                                {
                                    "id": "user/TechThree",
                                    "url": "https://rumble.com/user/TechThree",
                                    "title": "Tech Three",
                                    "author": "@TechThree"
                                }
                            ]
                        }));
                    }
                    None
                }
            },
        )
        .await;

        assert_eq!(creators.len(), 3);
        assert_eq!(creators[0]["id"], "rumble:c/TechOne");
        assert_eq!(creators[0]["handle"], "@TechOne");
        assert_eq!(creators[0]["avatar"], "/thumb?u=https://sp.rmbl.ws/t1.jpg");
        assert_eq!(creators[0]["subscriberText"], "10K followers");
        assert_eq!(creators[0]["verified"], true);
        assert_eq!(creators[1]["handle"], "@TechTwo");
        assert_eq!(creators[2]["handle"], "@TechThree");

        let urls = called.lock().expect("lock").clone();
        assert_eq!(urls, vec!["https://rumble.com/search/channel?q=tech"]);
    }

    #[tokio::test]
    async fn rumble_creator_search_falls_back_to_direct_slug_and_video_oembed_deduped() {
        let (origin, srv) = spawn_rumble_oembed_server(vec![
            (
                "v1dup",
                StatusCode::OK,
                json!({
                    "author_name": "The Dan Bongino Show",
                    "author_url": "https://rumble.com/c/DanBongino",
                    "thumbnail_url": "https://sp.rmbl.ws/oe1.jpg"
                }),
            ),
            (
                "v2user",
                StatusCode::OK,
                json!({
                    "author_name": "Bongino Clips",
                    "author_url": "https://www.rumble.com/user/BonginoClips/",
                    "thumbnail_url": "https://sp.rmbl.ws/oe2.jpg"
                }),
            ),
            (
                "v3chan",
                StatusCode::OK,
                json!({
                    "author_name": "News Desk",
                    "author_url": "https://m.rumble.com/c/News_Desk-1?ref=1",
                    "thumbnail_url": "https://sp.rmbl.ws/oe3.jpg"
                }),
            ),
            (
                "v4bad",
                StatusCode::OK,
                json!({
                    "author_name": "Other Host",
                    "author_url": "https://example.com/c/NotRumble"
                }),
            ),
            (
                "v5fifth",
                StatusCode::OK,
                json!({
                    "author_name": "Should Not Be Sampled",
                    "author_url": "https://rumble.com/c/FifthAuthor"
                }),
            ),
        ])
        .await;

        let called = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let called_cb = called.clone();
        let creators = tokio::time::timeout(
            Duration::from_secs(10),
            search_rumble_creators_with(
                "@Dan Bongino!",
                &origin,
                8,
                true,
                &|u| format!("/thumb?u={u}"),
                move |url, _timeout| {
                    let called_cb = called_cb.clone();
                    async move {
                        called_cb.lock().expect("lock").push(url.clone());
                        if url.contains("/search/channel?") {
                            return None; // Simulated Cloudflare 403 / empty error
                        }
                        if url.ends_with("/c/DanBongino") {
                            return Some(json!({
                                "title": "Dan Bongino Channel",
                                "thumbnail": "https://sp.rmbl.ws/direct-avatar.jpg",
                                "entries": [
                                    {
                                        "id": "v100",
                                        "author": "The Dan Bongino Show",
                                        "thumbnail": "https://sp.rmbl.ws/entry-thumb.jpg"
                                    }
                                ]
                            }));
                        }
                        if url.contains("/search/video?") {
                            return Some(json!({
                                "entries": [
                                    {
                                        "url": "https://rumble.com/v1dup-a.html",
                                        "author": "Dan Bongino",
                                        "thumbnail": "https://sp.rmbl.ws/v1.jpg"
                                    },
                                    {
                                        "url": "https://rumble.com/v1dup-b.html",
                                        "author": "dan bongino",
                                        "thumbnail": "https://sp.rmbl.ws/v1b.jpg"
                                    },
                                    {
                                        "url": "https://rumble.com/v2user-a.html",
                                        "author": "Bongino Clips"
                                    },
                                    {
                                        "url": "https://rumble.com/v3chan-a.html",
                                        "author": "News Desk",
                                        "thumbnail": "https://sp.rmbl.ws/v3.jpg"
                                    },
                                    {
                                        "url": "https://rumble.com/v4bad-a.html",
                                        "author": "Other Host"
                                    },
                                    {
                                        "url": "https://rumble.com/v5fifth-a.html",
                                        "author": "Fifth Author"
                                    }
                                ]
                            }));
                        }
                        None
                    }
                },
            ),
        )
        .await
        .expect("fallback search timeout");

        srv.abort();

        // Direct channel + 2 new oEmbed channels (v1dup deduplicated against direct, v4bad invalid host, v5fifth beyond 4-author cap)
        assert_eq!(creators.len(), 3);
        assert_eq!(creators[0]["id"], "rumble:c/danbongino");
        assert_eq!(creators[0]["channelId"], "c/DanBongino");
        assert_eq!(creators[0]["handle"], "@DanBongino");
        assert_eq!(creators[0]["name"], "The Dan Bongino Show");
        assert_eq!(creators[0]["url"], format!("{origin}/c/DanBongino"));
        assert_eq!(
            creators[0]["avatar"],
            "/thumb?u=https://sp.rmbl.ws/direct-avatar.jpg"
        );

        assert_eq!(creators[1]["id"], "rumble:user/bonginoclips");
        assert_eq!(creators[1]["channelId"], "user/BonginoClips");
        assert_eq!(creators[1]["handle"], "@BonginoClips");
        assert_eq!(creators[1]["name"], "Bongino Clips");
        assert_eq!(creators[1]["url"], format!("{origin}/user/BonginoClips"));
        assert_eq!(creators[1]["avatar"], "/thumb?u=https://sp.rmbl.ws/oe2.jpg");

        assert_eq!(creators[2]["id"], "rumble:c/news_desk-1");
        assert_eq!(creators[2]["channelId"], "c/News_Desk-1");
        assert_eq!(creators[2]["handle"], "@News_Desk-1");
        assert_eq!(creators[2]["name"], "News Desk");
        assert_eq!(creators[2]["avatar"], "/thumb?u=https://sp.rmbl.ws/v3.jpg");

        let urls = called.lock().expect("lock").clone();
        assert_eq!(urls.len(), 3);
        assert!(urls[0].contains("/search/channel?q="));
        assert_eq!(urls[1], format!("{origin}/c/DanBongino"));
        assert!(urls[2].contains("/search/video?q="));
    }

    #[tokio::test]
    async fn rumble_creator_search_skips_direct_probe_for_invalid_slug_and_supplements_partial_results()
     {
        let (origin, srv) = spawn_rumble_oembed_server(vec![
            (
                "va1",
                StatusCode::OK,
                json!({
                    "author_name": "Alpha Channel",
                    "author_url": "https://rumble.com/c/AlphaChannel"
                }),
            ),
            (
                "vb2",
                StatusCode::OK,
                json!({
                    "author_name": "Beta User",
                    "author_url": "https://rumble.com/user/BetaUser"
                }),
            ),
        ])
        .await;

        // 1. Short query ("ab" -> len 2) skips /c/ab and uses /search/video + oEmbed.
        let called_short = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let called_short_cb = called_short.clone();
        let short_res = tokio::time::timeout(
            Duration::from_secs(10),
            search_rumble_creators_with("ab", &origin, 8, true, &|_| String::new(), move |url, _| {
                let called_short_cb = called_short_cb.clone();
                async move {
                    called_short_cb.lock().expect("lock").push(url.clone());
                    if url.contains("/search/video?") {
                        return Some(json!({
                            "entries": [{ "url": "https://rumble.com/vb2.html", "author": "Beta" }]
                        }));
                    }
                    None
                }
            }),
        )
        .await
        .expect("short query timeout");
        assert_eq!(short_res.len(), 1);
        assert_eq!(short_res[0]["id"], "rumble:user/betauser");
        let short_urls = called_short.lock().expect("lock").clone();
        assert_eq!(short_urls.len(), 2);
        assert!(short_urls.iter().all(|u| !u.contains("/c/ab")));

        // 2. Partial primary result (< 3) skips /c/{slug} and supplements from /search/video + oEmbed without duplicating.
        let called_partial = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let called_partial_cb = called_partial.clone();
        let partial_res = tokio::time::timeout(
            Duration::from_secs(10),
            search_rumble_creators_with(
                "AlphaChannel",
                &origin,
                8,
                true,
                &|_| String::new(),
                move |url, _| {
                    let called_partial_cb = called_partial_cb.clone();
                    async move {
                        called_partial_cb.lock().expect("lock").push(url.clone());
                        if url.contains("/search/channel?") {
                            return Some(json!({
                                "entries": [{
                                    "id": "c/AlphaChannel",
                                    "url": "https://rumble.com/c/AlphaChannel",
                                    "title": "Alpha Channel"
                                }]
                            }));
                        }
                        if url.contains("/search/video?") {
                            return Some(json!({
                                "entries": [
                                    { "url": "https://rumble.com/va1.html", "author": "Alpha" },
                                    { "url": "https://rumble.com/vb2.html", "author": "Beta" }
                                ]
                            }));
                        }
                        None
                    }
                },
            ),
        )
        .await
        .expect("partial query timeout");

        srv.abort();

        assert_eq!(partial_res.len(), 2);
        assert_eq!(partial_res[0]["id"], "rumble:c/AlphaChannel");
        assert_eq!(partial_res[1]["id"], "rumble:user/betauser");
        let partial_urls = called_partial.lock().expect("lock").clone();
        assert_eq!(partial_urls.len(), 2);
        assert!(partial_urls.iter().all(|u| !u.contains("/c/AlphaChannel")));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rumble_creator_search_via_ubit_subprocess_end_to_end() {
        use std::os::unix::fs::PermissionsExt;

        let (origin, srv) = spawn_rumble_oembed_server(vec![(
            "v7oembed",
            StatusCode::OK,
            json!({
                "author_name": "Fallback Creator",
                "author_url": "https://rumble.com/user/FallbackCreator",
                "thumbnail_url": "https://sp.rmbl.ws/fb.jpg"
            }),
        )])
        .await;

        let dir = tempfile::tempdir().expect("tempdir");
        let script_path = dir.path().join("fake-ubit.sh");
        let script = r#"#!/bin/sh
url="$2"
case "$url" in
  */search/channel*)
    echo "ERROR: HTTP 403 Cloudflare" >&2
    exit 1
    ;;
  */c/MySlug)
    printf '{"title":"My Slug","entries":[{"id":"v1","author":"My Slug Official","thumbnail":"https://sp.rmbl.ws/s.jpg"}]}\n'
    exit 0
    ;;
  */search/video*)
    printf '{"entries":[{"url":"https://rumble.com/v7oembed-clip.html","author":"Fallback Creator"}]}\n'
    exit 0
    ;;
  *)
    exit 1
    ;;
esac
"#;
        std::fs::write(&script_path, script).expect("write script");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");

        let creators = tokio::time::timeout(
            Duration::from_secs(10),
            search_rumble_creators_via_ubit(
                "MySlug",
                RumbleCreatorSearchOptions {
                    site_origin: &origin,
                    ubit_bin: script_path.to_str().expect("path"),
                    ubit_config_dir: dir.path().to_str().expect("cfg"),
                    allow_private: true,
                    limit: 8,
                },
                &|u| format!("/thumb?u={u}"),
            ),
        )
        .await
        .expect("e2e timeout");

        srv.abort();

        assert_eq!(creators.len(), 2);
        assert_eq!(creators[0]["id"], "rumble:c/myslug");
        assert_eq!(creators[0]["name"], "My Slug Official");
        assert_eq!(creators[0]["avatar"], "/thumb?u=https://sp.rmbl.ws/s.jpg");
        assert_eq!(creators[1]["id"], "rumble:user/fallbackcreator");
        assert_eq!(creators[1]["name"], "Fallback Creator");
        assert_eq!(creators[1]["avatar"], "/thumb?u=https://sp.rmbl.ws/fb.jpg");
    }

    #[tokio::test]
    async fn resolves_live_rumble_hls_only_embedjs_and_distinguishes_past_vod_live_flag() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let origin = format!("http://127.0.0.1:{port}");
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let path = req.uri().path();
                        let query = req.uri().query().unwrap_or("");
                        if path == "/embedJS/u3/" {
                            let body = if query.contains("v=vlive123") {
                                json!({
                                    "title": "Rumble Live Broadcast",
                                    "duration": 0,
                                    "live": 2,
                                    "h": 1081,
                                    "author": { "name": "Live Host", "url": "https://rumble.com/c/LiveHost" },
                                    "ua": {
                                        "mp4": [],
                                        "hls": {
                                            "360": { "url": "https://cdn.rmbl.ws/live/360/chunklist_i0_DVR.m3u8", "meta": { "h": 360 } },
                                            "720": { "url": "https://cdn.rmbl.ws/live/720/chunklist_i0_DVR.m3u8", "meta": { "h": 720 } },
                                            "1081": { "url": "https://cdn.rmbl.ws/live/1081/chunklist_i0_DVR.m3u8", "meta": { "h": 1081 } },
                                            "auto": { "url": "https://cdn.rmbl.ws/live/playlist.m3u8" }
                                        }
                                    },
                                    "u": {
                                        "hls": { "url": "https://cdn.rmbl.ws/live/fallback.m3u8" }
                                    }
                                })
                            } else if query.contains("v=vauto456") {
                                json!({
                                    "title": "Rumble Live Auto Only",
                                    "duration": 0,
                                    "live": 1,
                                    "h": 720,
                                    "ua": {
                                        "mp4": [],
                                        "hls": {
                                            "auto": { "url": "https://cdn.rmbl.ws/live/auto.m3u8" }
                                        }
                                    }
                                })
                            } else if query.contains("v=vuhls789") {
                                json!({
                                    "title": "Rumble Live u.hls Fallback",
                                    "duration": 0,
                                    "live": 2,
                                    "u": {
                                        "hls": { "url": "https://cdn.rmbl.ws/live/u_hls.m3u8" }
                                    }
                                })
                            } else if query.contains("v=vpastvod") {
                                json!({
                                    "title": "Ended Livestream VOD",
                                    "duration": 3600,
                                    "live": 1,
                                    "ua": {
                                        "mp4": {
                                            "720": { "url": "https://cdn.rmbl.ws/vod/720.mp4", "meta": { "h": 720, "size": 9000 } }
                                        }
                                    }
                                })
                            } else {
                                Value::Null
                            };
                            return Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .expect("resp"),
                            );
                        }
                        Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .expect("resp"))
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

        let live = resolve_rumble_video("https://rumble.com/embed/vlive123/", &origin, true)
            .await
            .expect("resolve live hls-only rumble");
        assert!(live.is_live);
        assert_eq!(live.duration, None);
        assert_eq!(live.streams.len(), 3);
        assert_eq!(live.streams[0].id, "1081p");
        assert_eq!(live.streams[0].codec, "mpegts");
        assert!(live.streams[0].hls);
        assert_eq!(live.streams[1].id, "720p");
        assert!(live.streams[1].hls);
        assert_eq!(live.streams[2].id, "360p");
        assert!(live.streams[2].hls);

        let auto_only = resolve_rumble_video("https://rumble.com/embed/vauto456/", &origin, true)
            .await
            .expect("resolve auto-only hls rumble");
        assert!(auto_only.is_live);
        assert_eq!(auto_only.streams.len(), 1);
        assert!(auto_only.streams[0].hls);
        assert_eq!(
            auto_only.streams[0].url,
            "https://cdn.rmbl.ws/live/auto.m3u8"
        );

        let u_hls = resolve_rumble_video("https://rumble.com/embed/vuhls789/", &origin, true)
            .await
            .expect("resolve u.hls fallback rumble");
        assert!(u_hls.is_live);
        assert_eq!(u_hls.streams.len(), 1);
        assert!(u_hls.streams[0].hls);
        assert_eq!(u_hls.streams[0].url, "https://cdn.rmbl.ws/live/u_hls.m3u8");

        let past_vod = resolve_rumble_video("https://rumble.com/embed/vpastvod/", &origin, true)
            .await
            .expect("resolve past livestream vod");
        assert!(
            !past_vod.is_live,
            "live=1 with duration>0 is an ended VOD, not live"
        );
        assert_eq!(past_vod.duration, Some(3600));
        assert!(!past_vod.streams[0].hls);

        srv.abort();
    }
}
