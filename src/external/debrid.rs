//! Unified debrid client for Real-Debrid, TorBox, AllDebrid, Premiumize, Debrid-Link,
//! and Torrin (`src/external/debrid.js`).

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::future::join_all;
use hyper::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::protocol::encode_uri_component;
use crate::virtual_webm::GuardedHttpPool;

use super::http_client::{
    FetchExtras, HttpFetchOptions, HttpJsonResponse, RequestBody, http_json_with,
};
use super::release_parser::{Candidate, build_magnet, extract_info_hash};
use super::store::DebridProviderConfig;
use super::{ExternalError, TestResult};

/// `DEBRID_AGENT_OPTS`: the idle sockets kept per host, and how long an idle socket stays usable.
const DEBRID_POOL_MAX_IDLE_PER_HOST: usize = 4;
const DEBRID_POOL_IDLE_TTL: Duration = Duration::from_secs(30);
/// AllDebrid requires an `agent` parameter on every call; a browser-style one is sent.
const ALLDEBRID_AGENT: &str = "Mozilla/5.0";

/// `getDebridAgentPool`: one guarded keep-alive pool per `allowPrivate` value, so that the many small calls of one
/// resolve share a TLS session with the provider.
static DEBRID_POOLS: LazyLock<[Arc<GuardedHttpPool>; 2]> = LazyLock::new(|| {
    [false, true].map(|allow_private| {
        GuardedHttpPool::with_limits(
            allow_private,
            DEBRID_POOL_MAX_IDLE_PER_HOST,
            DEBRID_POOL_IDLE_TTL,
        )
    })
});

fn debrid_pool(allow_private: bool) -> Arc<GuardedHttpPool> {
    Arc::clone(&DEBRID_POOLS[usize::from(allow_private)])
}

const VIDEO_EXTS: [&str; 12] = [
    ".mkv", ".mp4", ".m4v", ".mov", ".avi", ".webm", ".ts", ".m2ts", ".wmv", ".flv", ".mpg",
    ".mpeg",
];

#[derive(Debug, Clone, Default)]
pub struct DebridSelection {
    pub file_idx: Option<i64>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub filename: Option<String>,
    pub expected_size: Option<u64>,
    pub avoid_provider: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebridFile {
    pub id: String,
    pub index: usize,
    pub name: String,
    pub size: u64,
    pub link: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedDebrid {
    pub url: String,
    pub filename: String,
    pub size_bytes: u64,
    pub provider: String,
    pub provider_id: String,
    pub provider_name: String,
}

fn is_video_ext(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    VIDEO_EXTS.iter().any(|ext| lower.ends_with(ext))
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn file_basename(name: &str) -> &str {
    name.rsplit(['/', '\\']).next().unwrap_or(name).trim()
}

fn is_sample_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    for pat in [
        b"sample".as_slice(),
        b"samples".as_slice(),
        b"trailer".as_slice(),
        b"trailers".as_slice(),
        b"extras".as_slice(),
        b"extra".as_slice(),
        b"featurette".as_slice(),
        b"featurettes".as_slice(),
    ] {
        if bytes.len() >= pat.len() {
            for idx in 0..=bytes.len() - pat.len() {
                let lead = idx == 0 || !is_word_byte(bytes[idx - 1]);
                let end = idx + pat.len();
                let trail = end == bytes.len() || !is_word_byte(bytes[end]);
                if lead
                    && trail
                    && bytes
                        .get(idx..end)
                        .is_some_and(|s| s.eq_ignore_ascii_case(pat))
                {
                    return true;
                }
            }
        }
    }
    false
}

fn matches_episode(name: &str, season: u32, episode: u32) -> bool {
    let bytes = name.as_bytes();
    let pats = [
        format!("s{season}e{episode}"),
        format!("s{season:02}e{episode}"),
        format!("s{season}e{episode:02}"),
        format!("s{season:02}e{episode:02}"),
        format!("{season}x{episode}"),
        format!("{season}x{episode:02}"),
    ];
    for pat in &pats {
        let pb = pat.as_bytes();
        if bytes.len() < pb.len() {
            continue;
        }
        for idx in 0..=bytes.len() - pb.len() {
            let end = idx + pb.len();
            let trail = end == bytes.len() || !is_word_byte(bytes[end]);
            if trail
                && bytes
                    .get(idx..end)
                    .is_some_and(|s| s.eq_ignore_ascii_case(pb))
            {
                return true;
            }
        }
    }
    false
}

pub fn pick_best_video_file(files: &[DebridFile], sel: &DebridSelection) -> Option<DebridFile> {
    if files.is_empty() {
        return None;
    }

    let non_sample_videos: Vec<&DebridFile> = files
        .iter()
        .filter(|f| is_video_ext(&f.name) && !is_sample_name(&f.name))
        .collect();
    let all_videos: Vec<&DebridFile> = files.iter().filter(|f| is_video_ext(&f.name)).collect();
    let pool: Vec<&DebridFile> = if !non_sample_videos.is_empty() {
        non_sample_videos.clone()
    } else if !all_videos.is_empty() {
        all_videos.clone()
    } else {
        files.iter().collect()
    };
    let max_pool_size = pool.iter().map(|f| f.size).max().unwrap_or(0);

    // 1. Prefer exact filename match (by normalized basename) when the indexer provided one.
    // Debrid providers (e.g. TorBox, AllDebrid, Premiumize) do not guarantee their `files`
    // array matches BitTorrent `.torrent` `fileIdx` ordering, so matching the target filename
    // directly avoids selecting `Sample.mkv` or the wrong episode from a reordered file list.
    if let Some(target_raw) = sel.filename.as_deref() {
        let target = file_basename(target_raw);
        if !target.is_empty() && is_video_ext(target) {
            let mut matched: Vec<&DebridFile> = all_videos
                .iter()
                .copied()
                .filter(|f| file_basename(&f.name).eq_ignore_ascii_case(target))
                .filter(|f| {
                    !is_sample_name(&f.name)
                        || non_sample_videos.is_empty()
                        || (max_pool_size > 0 && f.size.saturating_mul(5) >= max_pool_size)
                })
                .collect();
            if !matched.is_empty() {
                matched.sort_by_key(|b| std::cmp::Reverse(b.size));
                return matched.first().map(|f| (*f).clone());
            }
        }
    }

    // 2. Trust `file_idx` only when it still points to a plausible target video file:
    //    - never pick a sample/trailer/extra when a real video exists;
    //    - for episodes, never pick a mismatched episode when another file matches SxxEyy;
    //    - for movies (no season/episode), reject tiny bonus/clip files (< 20% of expected
    //      size or < 20% of the largest non-sample video in the torrent).
    if let Some(idx) = sel.file_idx
        && idx >= 0
        && let Some(f) = files.get(idx as usize)
        && is_video_ext(&f.name)
    {
        let sample_ok = !is_sample_name(&f.name) || non_sample_videos.is_empty();
        let episode_ok = match (sel.season, sel.episode) {
            (Some(season), Some(episode)) => {
                matches_episode(&f.name, season, episode)
                    || !pool
                        .iter()
                        .any(|c| matches_episode(&c.name, season, episode))
            }
            _ => true,
        };
        let movie_size_ok = if sel.season.is_none() && sel.episode.is_none() && f.size > 0 {
            let fits_largest = max_pool_size == 0 || f.size.saturating_mul(5) >= max_pool_size;
            let fits_expected = match sel.expected_size.filter(|&e| e > 0) {
                Some(exp) => {
                    f.size.saturating_mul(5) >= exp
                        || !pool.iter().any(|c| c.size.saturating_mul(2) >= exp)
                }
                None => true,
            };
            fits_largest && fits_expected
        } else {
            true
        };
        if sample_ok && episode_ok && movie_size_ok {
            return Some(f.clone());
        }
    }

    if let (Some(season), Some(episode)) = (sel.season, sel.episode) {
        let mut matched: Vec<&DebridFile> = pool
            .iter()
            .copied()
            .filter(|f| matches_episode(&f.name, season, episode))
            .collect();
        if !matched.is_empty() {
            matched.sort_by_key(|b| std::cmp::Reverse(b.size));
            return matched.first().map(|f| (*f).clone());
        }
    }

    let mut sorted = pool;
    sorted.sort_by_key(|b| std::cmp::Reverse(b.size));
    sorted.first().map(|f| (*f).clone())
}

fn json_id_string(val: Option<&Value>, fallback: usize) -> String {
    match val {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => fallback.to_string(),
    }
}

fn json_u64(val: Option<&Value>) -> u64 {
    match val {
        Some(Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().map(|f| f.max(0.0) as u64))
            .unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

async fn debrid_req(
    base: &str,
    path: &str,
    api_key: &str,
    method: Method,
    body: RequestBody,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<HttpJsonResponse, ExternalError> {
    let url = format!("{}{path}", base.trim_end_matches('/'));
    http_json_with(
        &url,
        HttpFetchOptions {
            method,
            headers: vec![("authorization".to_owned(), format!("Bearer {api_key}"))],
            body,
            timeout_ms: if timeout_ms == 0 { 15_000 } else { timeout_ms },
            allow_private,
            ..Default::default()
        },
        &FetchExtras {
            allow_hop: None,
            pool: Some(debrid_pool(allow_private)),
        },
    )
    .await
}

fn provider_base(cfg: &DebridProviderConfig) -> Result<String, ExternalError> {
    let default = match cfg.provider_type.as_str() {
        "realdebrid" => "https://api.real-debrid.com/rest/1.0",
        "torbox" => "https://api.torbox.app/v1/api",
        "alldebrid" => "https://api.alldebrid.com/v4",
        "premiumize" => "https://www.premiumize.me/api",
        "debridlink" => "https://debrid-link.com/api/v2",
        "torrin" => "https://api.torrin.app",
        other => {
            return Err(ExternalError::bad_request(format!(
                "Unsupported debrid provider: {}",
                if other.is_empty() { "unknown" } else { other }
            )));
        }
    };
    let chosen = if cfg.base_url.is_empty() {
        default
    } else {
        cfg.base_url.trim_end_matches('/')
    };
    Ok(chosen.to_owned())
}

fn validate_provider_cfg(cfg: &DebridProviderConfig) -> Result<String, ExternalError> {
    let base = provider_base(cfg)?;
    if cfg.api_key.is_empty() {
        let label = if cfg.name.is_empty() {
            cfg.provider_type.as_str()
        } else {
            cfg.name.as_str()
        };
        return Err(ExternalError::bad_request(format!(
            "{label} requires an API key"
        )));
    }
    Ok(base)
}

pub async fn test_debrid_account(
    cfg: &DebridProviderConfig,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<TestResult, ExternalError> {
    let base = validate_provider_cfg(cfg)?;
    let tmo = if timeout_ms == 0 { 15_000 } else { timeout_ms };
    match cfg.provider_type.as_str() {
        "realdebrid" => {
            let res = debrid_req(
                &base,
                "/user",
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let user = res
                .data
                .as_ref()
                .and_then(|d| d.get("username"))
                .and_then(Value::as_str);
            let Some(user) = user.filter(|s| !s.is_empty()) else {
                return Err(ExternalError::bad_gateway(format!(
                    "Real-Debrid HTTP {}",
                    res.status
                )));
            };
            if res.status != 200 {
                return Err(ExternalError::bad_gateway(format!(
                    "Real-Debrid HTTP {}",
                    res.status
                )));
            }
            let acct_type = res
                .data
                .as_ref()
                .and_then(|d| d.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("account");
            Ok(TestResult {
                ok: true,
                detail: format!("{user} ({acct_type})"),
            })
        }
        "torbox" => {
            let res = debrid_req(
                &base,
                "/user/me",
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let ok = res.status == 200
                && res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("success"))
                    .and_then(Value::as_bool)
                    == Some(true);
            if !ok {
                let msg = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("detail"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("TorBox HTTP {}", res.status));
                return Err(ExternalError::bad_gateway(msg));
            }
            let email = res
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("email"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("TorBox ready");
            Ok(TestResult {
                ok: true,
                detail: email.to_owned(),
            })
        }
        "alldebrid" => {
            let res = debrid_req(
                &base,
                &format!("/user?agent={ALLDEBRID_AGENT}"),
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let ok = res.status == 200
                && res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("status"))
                    .and_then(Value::as_str)
                    == Some("success");
            if !ok {
                let msg = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("error"))
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("AllDebrid HTTP {}", res.status));
                return Err(ExternalError::bad_gateway(msg));
            }
            let user = res
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("user"))
                .and_then(|u| u.get("username"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("AllDebrid ready");
            Ok(TestResult {
                ok: true,
                detail: user.to_owned(),
            })
        }
        "premiumize" => {
            let res = debrid_req(
                &base,
                "/account/info",
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let ok = res.status == 200
                && res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("status"))
                    .and_then(Value::as_str)
                    == Some("success");
            if !ok {
                let msg = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("Premiumize HTTP {}", res.status));
                return Err(ExternalError::bad_gateway(msg));
            }
            let cid = res
                .data
                .as_ref()
                .and_then(|d| d.get("customer_id"))
                .and_then(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "ready".to_owned());
            Ok(TestResult {
                ok: true,
                detail: format!("Customer {cid}"),
            })
        }
        "debridlink" => {
            let res = debrid_req(
                &base,
                "/account/infos",
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let ok = res.status == 200
                && res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("success"))
                    .and_then(Value::as_bool)
                    == Some(true);
            if !ok {
                return Err(ExternalError::bad_gateway(format!(
                    "Debrid-Link HTTP {}",
                    res.status
                )));
            }
            let user = res
                .data
                .as_ref()
                .and_then(|d| d.get("value"))
                .and_then(|v| v.get("username"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("Debrid-Link ready");
            Ok(TestResult {
                ok: true,
                detail: user.to_owned(),
            })
        }
        "torrin" => {
            let res = debrid_req(
                &base,
                "/api/account",
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            if !(200..300).contains(&res.status) {
                return Err(ExternalError::bad_gateway(format!(
                    "Torrin HTTP {}",
                    res.status
                )));
            }
            let email = res
                .data
                .as_ref()
                .and_then(|d| d.get("email"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("Torrin ready");
            Ok(TestResult {
                ok: true,
                detail: email.to_owned(),
            })
        }
        _ => Err(ExternalError::bad_request("Unsupported debrid provider")),
    }
}

async fn check_provider_cache(
    cfg: &DebridProviderConfig,
    hashes: &[String],
    timeout_ms: u64,
    allow_private: bool,
) -> HashSet<String> {
    let mut cached = HashSet::new();
    let Ok(base) = validate_provider_cfg(cfg) else {
        return cached;
    };
    if hashes.is_empty() {
        return cached;
    }
    let slice = &hashes[..hashes.len().min(50)];
    match cfg.provider_type.as_str() {
        "realdebrid" | "alldebrid" => {}
        "torbox" => {
            let joined = slice.join(",");
            let path = format!(
                "/torrents/checkcached?hash={}&format=object",
                encode_uri_component(&joined)
            );
            if let Ok(res) = debrid_req(
                &base,
                &path,
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                timeout_ms,
                allow_private,
            )
            .await
                && res.status == 200
                && let Some(data) = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("data"))
                    .and_then(Value::as_object)
            {
                for h in slice {
                    let low = h.to_ascii_lowercase();
                    if data
                        .get(h)
                        .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
                        || data
                            .get(&low)
                            .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
                    {
                        cached.insert(low);
                    }
                }
            }
        }
        "premiumize" => {
            let pairs: Vec<(String, String)> = slice
                .iter()
                .map(|h| ("items[]".to_owned(), h.clone()))
                .collect();
            if let Ok(res) = debrid_req(
                &base,
                "/cache/check",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(pairs),
                timeout_ms,
                allow_private,
            )
            .await
                && let Some(flags) = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("response"))
                    .and_then(Value::as_array)
            {
                for (i, flag) in flags.iter().enumerate() {
                    if flag.as_bool() == Some(true)
                        && let Some(h) = slice.get(i)
                    {
                        cached.insert(h.to_ascii_lowercase());
                    }
                }
            }
        }
        "debridlink" => {
            let path = format!(
                "/seedbox/cached?url={}",
                encode_uri_component(&slice.join(","))
            );
            if let Ok(res) = debrid_req(
                &base,
                &path,
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                timeout_ms,
                allow_private,
            )
            .await
                && let Some(val) = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("value"))
                    .and_then(Value::as_object)
            {
                for h in slice {
                    let low = h.to_ascii_lowercase();
                    if val
                        .get(h)
                        .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
                        || val
                            .get(&low)
                            .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
                    {
                        cached.insert(low);
                    }
                }
            }
        }
        "torrin" => {
            let body = RequestBody::Json(json!({ "info_hashes": slice }));
            if let Ok(res) = debrid_req(
                &base,
                "/api/availability",
                &cfg.api_key,
                Method::POST,
                body,
                timeout_ms,
                allow_private,
            )
            .await
                && let Some(items) = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("results").or(Some(d)))
                    .and_then(Value::as_object)
            {
                for h in slice {
                    let low = h.to_ascii_lowercase();
                    let entry = items.get(h).or_else(|| items.get(&low));
                    let is_hit = entry.is_some_and(|e| {
                        e == &Value::Bool(true)
                            || e.get("cached").and_then(Value::as_bool) == Some(true)
                            || e.get("available").and_then(Value::as_bool) == Some(true)
                    });
                    if is_hit {
                        cached.insert(low);
                    }
                }
            }
        }
        _ => {}
    }
    cached
}

pub async fn check_debrid_cache(
    providers: &[DebridProviderConfig],
    candidates: Vec<Candidate>,
    timeout_ms: u64,
    allow_private: bool,
) -> Vec<Candidate> {
    let active: Vec<&DebridProviderConfig> = providers
        .iter()
        .filter(|p| {
            p.enabled
                && !p.api_key.is_empty()
                && matches!(
                    p.provider_type.as_str(),
                    "realdebrid" | "torbox" | "alldebrid" | "premiumize" | "debridlink" | "torrin"
                )
        })
        .collect();

    let mut seen = HashSet::new();
    let mut hashes = Vec::new();
    for c in &candidates {
        if !c.info_hash.is_empty() && seen.insert(c.info_hash.clone()) {
            hashes.push(c.info_hash.clone());
        }
    }
    if active.is_empty() || hashes.is_empty() {
        return candidates;
    }

    let tmo = if timeout_ms == 0 { 4_000 } else { timeout_ms };
    let futs = active
        .iter()
        .map(|p| check_provider_cache(p, &hashes, tmo, allow_private));
    let maps = join_all(futs).await;

    let provider_maps: Vec<(&str, HashSet<String>)> = active
        .into_iter()
        .map(|p| p.provider_type.as_str())
        .zip(maps)
        .collect();

    candidates
        .into_iter()
        .map(|mut c| {
            if c.info_hash.is_empty() {
                return c;
            }
            let h = c.info_hash.to_ascii_lowercase();
            let mut hits = Vec::new();
            for (ptype, map) in &provider_maps {
                if map.contains(&h) {
                    hits.push((*ptype).to_owned());
                }
            }
            if !hits.is_empty() {
                c.cached = true;
                c.provider_hint = hits[0].clone();
                c.cached_providers = hits;
            }
            c
        })
        .collect()
}

fn parse_debrid_files(arr: &[Value], id_fallback_offset: usize) -> Vec<DebridFile> {
    arr.iter()
        .enumerate()
        .map(|(idx, f)| {
            let name = f
                .get("name")
                .or_else(|| f.get("path"))
                .or_else(|| f.get("short_name"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let size = json_u64(f.get("size").or_else(|| f.get("bytes")));
            let link = f
                .get("link")
                .or_else(|| f.get("stream_link"))
                .or_else(|| f.get("downloadUrl"))
                .or_else(|| f.get("download_url"))
                .or_else(|| f.get("url"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let id = json_id_string(f.get("id"), idx + id_fallback_offset);
            DebridFile {
                id,
                index: idx,
                name,
                size,
                link,
            }
        })
        .collect()
}

async fn resolve_with_provider(
    cfg: &DebridProviderConfig,
    magnet: &str,
    sel: &DebridSelection,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<ResolvedDebrid, ExternalError> {
    let base = validate_provider_cfg(cfg)?;
    let tmo = if timeout_ms == 0 { 15_000 } else { timeout_ms };
    let pname = if cfg.name.is_empty() {
        cfg.provider_type.clone()
    } else {
        cfg.name.clone()
    };

    match cfg.provider_type.as_str() {
        "realdebrid" => {
            let add = debrid_req(
                &base,
                "/torrents/addMagnet",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![("magnet".to_owned(), magnet.to_owned())]),
                tmo,
                allow_private,
            )
            .await?;
            let tid = add
                .data
                .as_ref()
                .and_then(|d| d.get("id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let Some(tid) = tid.filter(|_| (200..300).contains(&add.status)) else {
                let msg = add
                    .data
                    .as_ref()
                    .and_then(|d| d.get("error"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("Real-Debrid addMagnet failed ({})", add.status));
                return Err(ExternalError::bad_gateway(msg));
            };

            let info = debrid_req(
                &base,
                &format!("/torrents/info/{}", encode_uri_component(&tid)),
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            if info.status != 200 || info.data.is_none() {
                return Err(ExternalError::bad_gateway(format!(
                    "Real-Debrid info failed ({})",
                    info.status
                )));
            }
            let files = info
                .data
                .as_ref()
                .and_then(|d| d.get("files"))
                .and_then(Value::as_array)
                .map(|a| parse_debrid_files(a, 1))
                .unwrap_or_default();
            let picked = pick_best_video_file(&files, sel);
            let file_id = picked
                .as_ref()
                .map(|p| p.id.clone())
                .unwrap_or_else(|| "all".to_owned());

            let _ = debrid_req(
                &base,
                &format!("/torrents/selectFiles/{}", encode_uri_component(&tid)),
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![("files".to_owned(), file_id)]),
                tmo,
                allow_private,
            )
            .await?;

            let after = debrid_req(
                &base,
                &format!("/torrents/info/{}", encode_uri_component(&tid)),
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let link = after
                .data
                .as_ref()
                .and_then(|d| d.get("links"))
                .and_then(Value::as_array)
                .and_then(|a| a.first())
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if link.is_empty() {
                let st = after
                    .data
                    .as_ref()
                    .and_then(|d| d.get("status"))
                    .and_then(Value::as_str)
                    .unwrap_or("queued");
                return Err(ExternalError::with_code(
                    502,
                    "NOT_CACHED",
                    format!("Real-Debrid torrent not cached yet (status: {st})"),
                ));
            }

            let un = debrid_req(
                &base,
                "/unrestrict/link",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![("link".to_owned(), link)]),
                tmo,
                allow_private,
            )
            .await?;
            let dl = un
                .data
                .as_ref()
                .and_then(|d| d.get("download"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if un.status != 200 || dl.is_empty() {
                return Err(ExternalError::bad_gateway(format!(
                    "Real-Debrid unrestrict failed ({})",
                    un.status
                )));
            }
            let filename = un
                .data
                .as_ref()
                .and_then(|d| d.get("filename"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| picked.as_ref().map(|p| p.name.clone()))
                .unwrap_or_default();
            let size_bytes = un
                .data
                .as_ref()
                .and_then(|d| d.get("filesize"))
                .and_then(Value::as_u64)
                .filter(|&n| n > 0)
                .or_else(|| picked.as_ref().map(|p| p.size))
                .unwrap_or(0);

            Ok(ResolvedDebrid {
                url: dl,
                filename,
                size_bytes,
                provider: "realdebrid".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        "torbox" => {
            let add = debrid_req(
                &base,
                "/torrents/createtorrent",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![
                    ("magnet".to_owned(), magnet.to_owned()),
                    ("seed".to_owned(), "1".to_owned()),
                    ("allow_zip".to_owned(), "false".to_owned()),
                    ("add_only_if_cached".to_owned(), "true".to_owned()),
                ]),
                tmo,
                allow_private,
            )
            .await?;
            let add_error_code = add
                .data
                .as_ref()
                .and_then(|d| d.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let tid = add
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("torrent_id"))
                .and_then(|v| match v {
                    Value::String(s) if !s.is_empty() => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                });
            let Some(tid) = tid.filter(|_| (200..300).contains(&add.status)) else {
                let msg = add
                    .data
                    .as_ref()
                    .and_then(|d| d.get("detail"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("TorBox add failed ({})", add.status));
                if add.status == 404 || add_error_code.eq_ignore_ascii_case("DOWNLOAD_NOT_CACHED") {
                    return Err(ExternalError::with_code(502, "NOT_CACHED", msg));
                }
                return Err(ExternalError::bad_gateway(msg));
            };

            let list_path = format!(
                "/torrents/mylist?id={}&bypass_cache=true",
                encode_uri_component(&tid)
            );
            let mut list = debrid_req(
                &base,
                &list_path,
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            fn is_torbox_ready(it: &Value) -> bool {
                it.get("download_present").and_then(Value::as_bool) == Some(true)
                    || it.get("download_finished").and_then(Value::as_bool) == Some(true)
                    || it.get("cached").and_then(Value::as_bool) == Some(true)
                    || it.get("download_state").and_then(Value::as_str) == Some("cached")
            }
            fn extract_torbox_item(v: Option<&Value>) -> Option<&Value> {
                v.and_then(|d| d.get("data")).and_then(|d| {
                    if let Some(arr) = d.as_array() {
                        arr.first()
                    } else {
                        Some(d)
                    }
                })
            }
            if !extract_torbox_item(list.data.as_ref()).is_some_and(is_torbox_ready) {
                tokio::time::sleep(std::time::Duration::from_millis(350)).await;
                if let Ok(retried) = debrid_req(
                    &base,
                    &list_path,
                    &cfg.api_key,
                    Method::GET,
                    RequestBody::None,
                    tmo,
                    allow_private,
                )
                .await
                {
                    list = retried;
                }
            }
            let item = extract_torbox_item(list.data.as_ref());
            if !item.is_some_and(is_torbox_ready) {
                let st = item
                    .and_then(|it| it.get("download_state"))
                    .and_then(Value::as_str)
                    .unwrap_or("queued");
                return Err(ExternalError::with_code(
                    502,
                    "NOT_CACHED",
                    format!("TorBox torrent not cached yet ({st})"),
                ));
            }
            let files = item
                .and_then(|it| it.get("files"))
                .and_then(Value::as_array)
                .map(|a| parse_debrid_files(a, 1))
                .unwrap_or_default();
            let picked = pick_best_video_file(&files, sel);
            let fid = picked
                .as_ref()
                .map(|p| p.id.clone())
                .unwrap_or_else(|| "0".to_owned());
            let dl_path = format!(
                "/torrents/requestdl?token={}&torrent_id={}&file_id={}",
                encode_uri_component(&cfg.api_key),
                encode_uri_component(&tid),
                encode_uri_component(&fid)
            );
            let dl = debrid_req(
                &base,
                &dl_path,
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let url = dl
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let Some(url) = url.filter(|_| dl.status == 200) else {
                let msg = dl
                    .data
                    .as_ref()
                    .and_then(|d| d.get("detail"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("TorBox requestdl failed ({})", dl.status));
                return Err(ExternalError::bad_gateway(msg));
            };
            let filename = picked
                .as_ref()
                .map(|p| p.name.clone())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    item.and_then(|it| it.get("name"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            let size_bytes = picked
                .as_ref()
                .map(|p| p.size)
                .filter(|&s| s > 0)
                .or_else(|| item.map(|it| json_u64(it.get("size"))))
                .unwrap_or(0);

            Ok(ResolvedDebrid {
                url,
                filename,
                size_bytes,
                provider: "torbox".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        "alldebrid" => {
            let up = debrid_req(
                &base,
                "/magnet/upload",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![
                    ("agent".to_owned(), ALLDEBRID_AGENT.to_owned()),
                    ("magnets[]".to_owned(), magnet.to_owned()),
                ]),
                tmo,
                allow_private,
            )
            .await?;
            let m = up
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("magnets"))
                .and_then(Value::as_array)
                .and_then(|a| a.first());
            let Some(m) = m.filter(|m| m.get("error").is_none_or(Value::is_null)) else {
                let msg = m
                    .and_then(|m| m.get("error"))
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("AllDebrid upload failed ({})", up.status));
                return Err(ExternalError::bad_gateway(msg));
            };
            let mid = json_id_string(m.get("id"), 0);
            let st = debrid_req(
                &base,
                &format!(
                    "/magnet/status?agent={ALLDEBRID_AGENT}&id={}",
                    encode_uri_component(&mid)
                ),
                &cfg.api_key,
                Method::GET,
                RequestBody::None,
                tmo,
                allow_private,
            )
            .await?;
            let mag = st
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("magnets"))
                .and_then(|m| m.as_array().and_then(|a| a.first()).or(Some(m)));
            let raw_links = mag
                .and_then(|m| m.get("links"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if raw_links.is_empty() {
                return Err(ExternalError::with_code(
                    502,
                    "NOT_CACHED",
                    "AllDebrid magnet not ready yet",
                ));
            }
            let files: Vec<DebridFile> = raw_links
                .iter()
                .enumerate()
                .map(|(idx, l)| DebridFile {
                    id: idx.to_string(),
                    index: idx,
                    name: l
                        .get("filename")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    size: json_u64(l.get("size")),
                    link: l
                        .get("link")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                })
                .collect();
            let picked = pick_best_video_file(&files, sel)
                .filter(|p| !p.link.is_empty())
                .ok_or_else(|| {
                    ExternalError::bad_gateway("AllDebrid returned no playable file link")
                })?;

            let un = debrid_req(
                &base,
                "/link/unlock",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![
                    ("agent".to_owned(), ALLDEBRID_AGENT.to_owned()),
                    ("link".to_owned(), picked.link.clone()),
                ]),
                tmo,
                allow_private,
            )
            .await?;
            let url = un
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("link"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let Some(url) = url else {
                let msg = un
                    .data
                    .as_ref()
                    .and_then(|d| d.get("error"))
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("AllDebrid unlock failed");
                return Err(ExternalError::bad_gateway(msg));
            };
            let filename = un
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("filename"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or(picked.name);
            let size_bytes = un
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .and_then(|d| d.get("filesize"))
                .and_then(Value::as_u64)
                .filter(|&n| n > 0)
                .unwrap_or(picked.size);

            Ok(ResolvedDebrid {
                url,
                filename,
                size_bytes,
                provider: "alldebrid".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        "premiumize" => {
            let res = debrid_req(
                &base,
                "/transfer/directdl",
                &cfg.api_key,
                Method::POST,
                RequestBody::Form(vec![("src".to_owned(), magnet.to_owned())]),
                tmo,
                allow_private,
            )
            .await?;
            let ok = res.status == 200
                && res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("status"))
                    .and_then(Value::as_str)
                    == Some("success");
            if !ok {
                let msg = res
                    .data
                    .as_ref()
                    .and_then(|d| d.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("Premiumize directdl unavailable");
                return Err(ExternalError::with_code(502, "NOT_CACHED", msg));
            }
            let files = res
                .data
                .as_ref()
                .and_then(|d| d.get("content"))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .enumerate()
                        .map(|(idx, f)| DebridFile {
                            id: idx.to_string(),
                            index: idx,
                            name: f
                                .get("path")
                                .or_else(|| f.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                            size: json_u64(f.get("size")),
                            link: f
                                .get("stream_link")
                                .or_else(|| f.get("link"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let picked = pick_best_video_file(&files, sel)
                .filter(|p| !p.link.is_empty())
                .ok_or_else(|| {
                    ExternalError::bad_gateway("Premiumize returned no playable stream link")
                })?;

            Ok(ResolvedDebrid {
                url: picked.link,
                filename: picked.name,
                size_bytes: picked.size,
                provider: "premiumize".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        "debridlink" => {
            let add = debrid_req(
                &base,
                "/seedbox/add",
                &cfg.api_key,
                Method::POST,
                RequestBody::Json(json!({ "url": magnet, "async": true })),
                tmo,
                allow_private,
            )
            .await?;
            let val = add
                .data
                .as_ref()
                .filter(|d| d.get("success").and_then(Value::as_bool) == Some(true))
                .and_then(|d| d.get("value"))
                .filter(|v| v.get("id").is_some_and(|id| !id.is_null()));
            let Some(val) = val else {
                let msg = add
                    .data
                    .as_ref()
                    .and_then(|d| d.get("error"))
                    .and_then(Value::as_str)
                    .unwrap_or("Debrid-Link add failed");
                return Err(ExternalError::bad_gateway(msg));
            };
            let files = val
                .get("files")
                .and_then(Value::as_array)
                .map(|a| parse_debrid_files(a, 0))
                .unwrap_or_default();
            let picked = pick_best_video_file(&files, sel)
                .filter(|p| !p.link.is_empty())
                .ok_or_else(|| {
                    ExternalError::with_code(
                        502,
                        "NOT_CACHED",
                        "Debrid-Link torrent not cached yet",
                    )
                })?;

            Ok(ResolvedDebrid {
                url: picked.link,
                filename: picked.name,
                size_bytes: picked.size,
                provider: "debridlink".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        "torrin" => {
            let add = debrid_req(
                &base,
                "/api/jobs",
                &cfg.api_key,
                Method::POST,
                RequestBody::Json(json!({ "magnet": magnet })),
                tmo,
                allow_private,
            )
            .await?;
            let job = add
                .data
                .as_ref()
                .filter(|_| (200..300).contains(&add.status))
                .filter(|j| j.get("id").is_some_and(|id| !id.is_null()));
            let Some(job) = job else {
                return Err(ExternalError::bad_gateway(format!(
                    "Torrin job failed ({})",
                    add.status
                )));
            };
            let files = job
                .get("files")
                .and_then(Value::as_array)
                .map(|a| parse_debrid_files(a, 0))
                .unwrap_or_default();
            let picked = pick_best_video_file(&files, sel)
                .filter(|p| !p.link.is_empty())
                .ok_or_else(|| {
                    ExternalError::with_code(502, "NOT_CACHED", "Torrin job not cached yet")
                })?;

            Ok(ResolvedDebrid {
                url: picked.link,
                filename: picked.name,
                size_bytes: picked.size,
                provider: "torrin".to_owned(),
                provider_id: cfg.id.clone(),
                provider_name: pname,
            })
        }
        _ => Err(ExternalError::bad_request("Unsupported debrid provider")),
    }
}

pub async fn resolve_with_debrid(
    providers: &[DebridProviderConfig],
    candidate: &Candidate,
    sel: &DebridSelection,
    timeout_ms: u64,
    allow_private: bool,
) -> Result<ResolvedDebrid, ExternalError> {
    let mut active: Vec<&DebridProviderConfig> = providers
        .iter()
        .filter(|p| {
            p.enabled
                && !p.api_key.is_empty()
                && matches!(
                    p.provider_type.as_str(),
                    "realdebrid" | "torbox" | "alldebrid" | "premiumize" | "debridlink" | "torrin"
                )
        })
        .collect();
    active.sort_by_key(|p| p.priority);

    if active.is_empty() {
        return Err(ExternalError::bad_request("No debrid provider configured"));
    }

    let magnet = if !candidate.magnet.is_empty() {
        candidate.magnet.clone()
    } else {
        let ih = if !candidate.info_hash.is_empty() {
            candidate.info_hash.clone()
        } else {
            extract_info_hash(&candidate.magnet)
        };
        build_magnet(&ih, &candidate.title, &[])
    };
    if magnet.is_empty() {
        return Err(ExternalError::bad_request("Candidate has no magnet link"));
    }

    if !candidate.provider_hint.is_empty() {
        active.sort_by_key(|p| {
            if p.provider_type == candidate.provider_hint {
                0
            } else {
                1
            }
        });
    }

    if let Some(avoid) = sel
        .avoid_provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        active.sort_by_key(|p| {
            if p.provider_type.eq_ignore_ascii_case(avoid) || p.id.eq_ignore_ascii_case(avoid) {
                1
            } else {
                0
            }
        });
    }

    let merged_sel = DebridSelection {
        file_idx: candidate.file_idx,
        season: sel.season,
        episode: sel.episode,
        filename: if !candidate.filename.is_empty() {
            Some(candidate.filename.clone())
        } else {
            sel.filename.clone()
        },
        expected_size: if candidate.size_bytes > 0 {
            Some(candidate.size_bytes)
        } else {
            sel.expected_size
        },
        avoid_provider: sel.avoid_provider.clone(),
    };

    let mut errors = Vec::new();
    for p in active {
        match resolve_with_provider(p, &magnet, &merged_sel, timeout_ms, allow_private).await {
            Ok(resolved) => return Ok(resolved),
            Err(err) => {
                let label = if p.name.is_empty() {
                    p.provider_type.as_str()
                } else {
                    p.name.as_str()
                };
                errors.push(format!("{label}: {}", err.message));
            }
        }
    }

    Err(ExternalError::bad_gateway(format!(
        "All debrid providers failed: {}",
        errors.join("; ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::{Arc, Mutex};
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

    #[test]
    fn pick_best_video_file_rules() {
        let files = vec![
            DebridFile {
                id: "1".to_owned(),
                index: 0,
                name: "sample.mkv".to_owned(),
                size: 5_000_000_000,
                link: "l0".to_owned(),
            },
            DebridFile {
                id: "2".to_owned(),
                index: 1,
                name: "Show.S02E05.1080p.mkv".to_owned(),
                size: 1_000_000_000,
                link: "l1".to_owned(),
            },
            DebridFile {
                id: "3".to_owned(),
                index: 2,
                name: "Show.S02E06.1080p.mkv".to_owned(),
                size: 3_000_000_000,
                link: "l2".to_owned(),
            },
            DebridFile {
                id: "4".to_owned(),
                index: 3,
                name: "notes.txt".to_owned(),
                size: 9_000_000_000,
                link: "l3".to_owned(),
            },
        ];

        // file_idx selects exact video file
        let by_idx = pick_best_video_file(
            &files,
            &DebridSelection {
                file_idx: Some(2),
                ..Default::default()
            },
        )
        .expect("picked by idx");
        assert_eq!(by_idx.id, "3");

        // episode match beats larger other episode and skips sample
        let by_ep = pick_best_video_file(
            &files,
            &DebridSelection {
                season: Some(2),
                episode: Some(5),
                ..Default::default()
            },
        )
        .expect("picked by ep");
        assert_eq!(by_ep.id, "2");

        // largest non-sample video when no episode
        let largest = pick_best_video_file(&files, &DebridSelection::default()).expect("largest");
        assert_eq!(largest.id, "3");
    }

    #[test]
    fn pick_best_video_file_rejects_misaligned_file_idx_sample_and_wrong_episode() {
        // Exact Superman (2025) TorBox failure mode: Torrentio reports file_idx=1 and
        // filename="Superman.2025...mkv" (24.5 GB), but TorBox's `files` array puts
        // `Sample.mkv` (373 MB) at index 1 and the main movie at index 0.
        let movie_files = vec![
            DebridFile {
                id: "10".to_owned(),
                index: 0,
                name: "Superman.2025.Hybrid.2160p.WEB-DL.DV.HDR.DDP5.1.Atmos.H265-AOC/Superman.2025.Hybrid.2160p.WEB-DL.DV.HDR.DDP5.1.Atmos.H265-AOC.mkv".to_owned(),
                size: 24_492_051_005,
                link: "main".to_owned(),
            },
            DebridFile {
                id: "11".to_owned(),
                index: 1,
                name: "Superman.2025.Hybrid.2160p.WEB-DL.DV.HDR.DDP5.1.Atmos.H265-AOC/Sample.mkv".to_owned(),
                size: 373_794_299,
                link: "sample".to_owned(),
            },
            DebridFile {
                id: "12".to_owned(),
                index: 2,
                name: "Superman.2025.Hybrid.2160p.WEB-DL.DV.HDR.DDP5.1.Atmos.H265-AOC/Bonus/MakingOf.mkv".to_owned(),
                size: 350_000_000,
                link: "bonus".to_owned(),
            },
        ];

        // With filename + misaligned file_idx pointing to Sample.mkv -> picks main movie
        let with_name = pick_best_video_file(
            &movie_files,
            &DebridSelection {
                file_idx: Some(1),
                filename: Some(
                    "Superman.2025.Hybrid.2160p.WEB-DL.DV.HDR.DDP5.1.Atmos.H265-AOC.mkv".to_owned(),
                ),
                expected_size: Some(24_492_051_005),
                ..Default::default()
            },
        )
        .expect("picked main");
        assert_eq!(with_name.id, "10");

        // Even without filename, file_idx pointing to Sample.mkv is rejected -> picks main movie
        let no_name_sample = pick_best_video_file(
            &movie_files,
            &DebridSelection {
                file_idx: Some(1),
                ..Default::default()
            },
        )
        .expect("picked main over sample");
        assert_eq!(no_name_sample.id, "10");

        // Even without filename or "sample" keyword, file_idx pointing to tiny 350 MB bonus clip
        // in a 24.5 GB movie torrent is rejected -> picks main movie
        let no_name_bonus = pick_best_video_file(
            &movie_files,
            &DebridSelection {
                file_idx: Some(2),
                ..Default::default()
            },
        )
        .expect("picked main over bonus");
        assert_eq!(no_name_bonus.id, "10");

        // Reordered season pack: file_idx points to S02E06 while S02E05 was requested -> picks S02E05
        let pack_files = vec![
            DebridFile {
                id: "20".to_owned(),
                index: 0,
                name: "Show.S02E06.1080p.mkv".to_owned(),
                size: 2_000_000_000,
                link: "e6".to_owned(),
            },
            DebridFile {
                id: "21".to_owned(),
                index: 1,
                name: "Show.S02E05.1080p.mkv".to_owned(),
                size: 1_800_000_000,
                link: "e5".to_owned(),
            },
        ];
        let ep_pick = pick_best_video_file(
            &pack_files,
            &DebridSelection {
                file_idx: Some(0),
                season: Some(2),
                episode: Some(5),
                ..Default::default()
            },
        )
        .expect("picked right episode");
        assert_eq!(ep_pick.id, "21");
    }

    #[tokio::test]
    async fn all_six_providers_test_cache_and_resolve() {
        let call_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let log_srv = Arc::clone(&call_log);
        let ih = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

        let (port, handle) = spawn_mock_server(move |req| {
            let log = Arc::clone(&log_srv);
            let path = req.uri().path().to_owned();
            async move {
                log.lock().expect("lock").push(path.clone());
                let _ = req.into_body().collect().await;
                let body = match path.as_str() {
                    // Real-Debrid
                    "/rd/user" => json!({"username": "rduser", "type": "premium"}).to_string(),
                    "/rd/torrents/addMagnet" => json!({"id": "rd123"}).to_string(),
                    "/rd/torrents/info/rd123" => {
                        let count = log
                            .lock()
                            .expect("lock")
                            .iter()
                            .filter(|p| p.as_str() == "/rd/torrents/info/rd123")
                            .count();
                        if count == 1 {
                            json!({"files": [{"id": 1, "path": "/movie.mkv", "bytes": 1234}]}).to_string()
                        } else {
                            json!({"status": "downloaded", "links": ["https://rd.test/l1"]}).to_string()
                        }
                    }
                    "/rd/torrents/selectFiles/rd123" => "{}".to_owned(),
                    "/rd/unrestrict/link" => {
                        json!({"download": "https://cdn.rd.test/movie.mkv", "filename": "movie.mkv", "filesize": 1234}).to_string()
                    }
                    // TorBox
                    "/tb/user/me" => json!({"success": true, "data": {"email": "tb@test"}}).to_string(),
                    "/tb/torrents/checkcached" => json!({"data": { ih: {"name": "ok"} }}).to_string(),
                    "/tb/torrents/createtorrent" => json!({"data": {"torrent_id": 77}}).to_string(),
                    "/tb/torrents/mylist" => json!({"data": [{"download_present": true, "files": [{"id": 5, "name": "tb.mkv", "size": 555}]}]}).to_string(),
                    "/tb/torrents/requestdl" => json!({"data": "https://cdn.tb.test/tb.mkv"}).to_string(),
                    // AllDebrid
                    "/ad/user" => json!({"status": "success", "data": {"user": {"username": "aduser"}}}).to_string(),
                    "/ad/magnet/upload" => json!({"data": {"magnets": [{"id": 9}]}}).to_string(),
                    "/ad/magnet/status" => json!({"data": {"magnets": {"links": [{"filename": "ad.mkv", "size": 666, "link": "https://ad.test/locked"}]}}}).to_string(),
                    "/ad/link/unlock" => json!({"data": {"link": "https://cdn.ad.test/ad.mkv", "filename": "ad.mkv", "filesize": 666}}).to_string(),
                    // Premiumize
                    "/pm/account/info" => json!({"status": "success", "customer_id": 42}).to_string(),
                    "/pm/cache/check" => json!({"response": [true]}).to_string(),
                    "/pm/transfer/directdl" => json!({"status": "success", "content": [{"path": "pm.mkv", "size": 777, "stream_link": "https://cdn.pm.test/pm.mkv"}]}).to_string(),
                    // Debrid-Link
                    "/dl/account/infos" => json!({"success": true, "value": {"username": "dluser"}}).to_string(),
                    "/dl/seedbox/cached" => json!({"value": { ih: true }}).to_string(),
                    "/dl/seedbox/add" => json!({"success": true, "value": {"id": "dl1", "files": [{"id": "f1", "name": "dl.mkv", "size": 888, "downloadUrl": "https://cdn.dl.test/dl.mkv"}]}}).to_string(),
                    // Torrin
                    "/tr/api/account" => json!({"email": "tr@test"}).to_string(),
                    "/tr/api/availability" => json!({"results": { ih: {"cached": true} }}).to_string(),
                    "/tr/api/jobs" => json!({"id": "tr1", "files": [{"id": "f1", "name": "tr.mkv", "size": 999, "download_url": "https://cdn.tr.test/tr.mkv"}]}).to_string(),
                    // Uncached Torrin endpoint
                    "/tr_uncached/api/jobs" => json!({"id": "tr2", "files": []}).to_string(),
                    _ => return Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).expect("resp"),
                };
                Response::new(Full::new(Bytes::from(body)))
            }
        })
        .await;

        let mk = |ptype: &str, prefix: &str, prio: i64| DebridProviderConfig {
            id: format!("id-{ptype}"),
            provider_type: ptype.to_owned(),
            name: ptype.to_owned(),
            enabled: true,
            priority: prio,
            api_key: "secret-key".to_owned(),
            base_url: format!("http://127.0.0.1:{port}/{prefix}"),
            auto_clear_queue: false,
        };

        let all = vec![
            mk("realdebrid", "rd", 0),
            mk("torbox", "tb", 1),
            mk("alldebrid", "ad", 2),
            mk("premiumize", "pm", 3),
            mk("debridlink", "dl", 4),
            mk("torrin", "tr", 5),
        ];

        for p in &all {
            let res = tokio::time::timeout(TEST_TIMEOUT, test_debrid_account(p, 5_000, true))
                .await
                .expect("test timeout")
                .expect("account ok");
            assert!(res.ok);
        }

        let cand = Candidate {
            id: "c1".to_owned(),
            kind: "magnet".to_owned(),
            title: "Movie.2024".to_owned(),
            info_hash: ih.to_owned(),
            magnet: build_magnet(ih, "Movie.2024", &[]),
            ..Default::default()
        };

        let checked = tokio::time::timeout(
            TEST_TIMEOUT,
            check_debrid_cache(&all, vec![cand.clone()], 5_000, true),
        )
        .await
        .expect("cache timeout");
        assert!(checked[0].cached);
        assert_eq!(
            checked[0].cached_providers,
            vec!["torbox", "premiumize", "debridlink", "torrin"]
        );

        for p in &all {
            let resolved = tokio::time::timeout(
                TEST_TIMEOUT,
                resolve_with_debrid(
                    std::slice::from_ref(p),
                    &cand,
                    &DebridSelection::default(),
                    5_000,
                    true,
                ),
            )
            .await
            .expect("resolve timeout")
            .expect("resolve ok");
            assert_eq!(resolved.provider, p.provider_type);
            assert!(resolved.url.starts_with("https://cdn."));
        }

        // Verify fallback from NOT_CACHED provider #1 to provider #2, and provider_hint prioritization
        let mut hinted_cand = cand.clone();
        hinted_cand.provider_hint = "torbox".to_owned();
        let fallback_providers = vec![mk("torrin", "tr_uncached", 0), mk("torbox", "tb", 1)];
        let fallback_res = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_with_debrid(
                &fallback_providers,
                &hinted_cand,
                &DebridSelection::default(),
                5_000,
                true,
            ),
        )
        .await
        .expect("fallback timeout")
        .expect("fallback ok");
        assert_eq!(fallback_res.provider, "torbox");

        // Without hint, uncached torrin runs first and falls back to torbox
        let fallback_no_hint = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_with_debrid(
                &fallback_providers,
                &cand,
                &DebridSelection::default(),
                5_000,
                true,
            ),
        )
        .await
        .expect("fallback2 timeout")
        .expect("fallback2 ok");
        assert_eq!(fallback_no_hint.provider, "torbox");

        // avoid_provider demotes torbox behind another working provider even when torbox has
        // higher priority or provider_hint, while still falling back to torbox if others fail.
        let dual_providers = vec![mk("torbox", "tb", 0), mk("premiumize", "pm", 1)];
        let avoided = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_with_debrid(
                &dual_providers,
                &hinted_cand,
                &DebridSelection {
                    avoid_provider: Some("torbox".to_owned()),
                    ..Default::default()
                },
                5_000,
                true,
            ),
        )
        .await
        .expect("avoid timeout")
        .expect("avoid ok");
        assert_eq!(avoided.provider, "premiumize");

        let avoid_fallback = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_with_debrid(
                &fallback_providers,
                &hinted_cand,
                &DebridSelection {
                    avoid_provider: Some("torbox".to_owned()),
                    ..Default::default()
                },
                5_000,
                true,
            ),
        )
        .await
        .expect("avoid fallback timeout")
        .expect("avoid fallback ok");
        assert_eq!(avoid_fallback.provider, "torbox");

        handle.abort();
    }

    #[tokio::test]
    async fn torbox_sends_cached_only_and_bypass_cache_and_falls_back_on_404() {
        let ih = "fedcba0987654321fedcba0987654321fedcba09";
        let queries = Arc::new(Mutex::new(Vec::<String>::new()));
        let create_bodies = Arc::new(Mutex::new(Vec::<String>::new()));
        let queries_srv = Arc::clone(&queries);
        let bodies_srv = Arc::clone(&create_bodies);

        let (port, handle) = spawn_mock_server(move |req| {
            let queries_srv = Arc::clone(&queries_srv);
            let bodies_srv = Arc::clone(&bodies_srv);
            async move {
                let path = req.uri().path().to_owned();
                let query = req.uri().query().unwrap_or("").to_owned();
                queries_srv.lock().expect("lock").push(format!("{path}?{query}"));
                let body_bytes = req
                    .into_body()
                    .collect()
                    .await
                    .expect("collect")
                    .to_bytes();
                let body_str = String::from_utf8_lossy(&body_bytes).into_owned();
                if path.ends_with("/torrents/createtorrent") {
                    bodies_srv.lock().expect("lock").push(body_str);
                }
                match path.as_str() {
                    "/tb_miss/torrents/createtorrent" => Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::from(
                            json!({
                                "success": false,
                                "error": "DOWNLOAD_NOT_CACHED",
                                "detail": "This torrent is not cached on TorBox."
                            })
                            .to_string(),
                        )))
                        .expect("resp"),
                    "/tb_ok/torrents/createtorrent" => Response::new(Full::new(Bytes::from(
                        json!({"success": true, "data": {"torrent_id": 88}}).to_string(),
                    ))),
                    "/tb_ok/torrents/mylist" => Response::new(Full::new(Bytes::from(
                        json!({
                            "success": true,
                            "data": {"id": 88, "cached": true, "files": [{"id": 2, "name": "show.mkv", "size": 900}]}
                        })
                        .to_string(),
                    ))),
                    "/tb_ok/torrents/requestdl" => Response::new(Full::new(Bytes::from(
                        json!({"success": true, "data": "https://cdn.tb.test/show.mkv"}).to_string(),
                    ))),
                    _ => Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::new()))
                        .expect("resp"),
                }
            }
        })
        .await;

        let providers = vec![
            DebridProviderConfig {
                id: "tb-miss".to_owned(),
                provider_type: "torbox".to_owned(),
                name: "TorBox Primary".to_owned(),
                enabled: true,
                priority: 0,
                api_key: "key-1".to_owned(),
                base_url: format!("http://127.0.0.1:{port}/tb_miss"),
                auto_clear_queue: false,
            },
            DebridProviderConfig {
                id: "tb-ok".to_owned(),
                provider_type: "torbox".to_owned(),
                name: "TorBox Backup".to_owned(),
                enabled: true,
                priority: 1,
                api_key: "key-2".to_owned(),
                base_url: format!("http://127.0.0.1:{port}/tb_ok"),
                auto_clear_queue: false,
            },
        ];
        let cand = Candidate {
            id: "c-tb".to_owned(),
            kind: "magnet".to_owned(),
            title: "Show.S01E01".to_owned(),
            info_hash: ih.to_owned(),
            magnet: build_magnet(ih, "Show.S01E01", &[]),
            ..Candidate::default()
        };

        let resolved = tokio::time::timeout(
            TEST_TIMEOUT,
            resolve_with_debrid(&providers, &cand, &DebridSelection::default(), 5_000, true),
        )
        .await
        .expect("timeout")
        .expect("fallback ok");
        assert_eq!(resolved.url, "https://cdn.tb.test/show.mkv");
        assert_eq!(resolved.provider_id, "tb-ok");

        let bodies = create_bodies.lock().expect("lock");
        assert_eq!(bodies.len(), 2);
        assert!(bodies.iter().all(|b| b.contains("add_only_if_cached=true")));
        let seen_queries = queries.lock().expect("lock");
        assert!(
            seen_queries
                .iter()
                .any(|q| q.contains("/tb_ok/torrents/mylist") && q.contains("bypass_cache=true"))
        );

        handle.abort();
    }
}
