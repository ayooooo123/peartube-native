//! Creator discovery and feed controller (`src/discover.js` parity).
//!
//! Persists followed external creators (YouTube, SoundCloud, Rumble) privately in
//! `<storage>/discover.json` (`0600`), fetches public feeds through SSRF-guarded HTTP,
//! proxies thumbnails via `/v1/discover/thumb/:token`, and bridges on-demand browsing
//! through `MirrorHost::search_sources`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;
use hyper::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::art::{SendOptions, send_bytes};
use crate::discover_channels::{
    DEFAULT_RUMBLE_SITE, RUMBLE_CHALLENGE_ERROR, RumbleCreatorSearchOptions,
    fetch_youtube_channel_page, is_cloudflare_challenge, search_rumble_creators_via_ubit,
    search_youtube_innertube,
};
use crate::discover_platforms::{
    DEFAULT_ODYSEE_API_BASE, DEFAULT_ODYSEE_SEARCH_BASE, DEFAULT_ODYSEE_SITE,
    DEFAULT_SEPIA_CHANNEL_SEARCH_BASE, DEFAULT_SEPIA_SEARCH_BASE, DEFAULT_YT_API_BASE,
    PlatformCreator, fetch_odysee_channel_items, fetch_peertube_channel_items,
    parse_peertube_channel_path, parse_peertube_video_path, resolve_odysee_creator,
    resolve_peertube_creator, search_odysee, search_odysee_creators, search_peertube,
    search_peertube_creators,
};
use crate::discover_video::{
    DiscoverCreatorOps, DiscoverVideo, DiscoverVideoConfig, FollowedCreatorInfo,
    StreamTokenMetadata,
};
use crate::external::http_client::BROWSER_UA;
use crate::external::proxy::StreamProxyResponse;
use crate::external::store::{load_json_state, write_json_state};
use crate::http::{DiscoverBridge, HttpError};
use crate::identify::ubit_info;
use crate::mirror::MirrorHost;
use crate::node::Node as _;
use crate::node::api::SearchOptions;
use crate::node::core::CoreNode;
use crate::providers::youtube::Picture;
use crate::providers::{rumble, soundcloud};

#[cfg(test)]
mod storyboard_tests;

pub const DISCOVER_SOURCES: &[&str] = &["youtube", "soundcloud", "rumble", "odysee", "peertube"];
const MAX_CREATORS: usize = 200;
const FEED_TTL_MS: u64 = 10 * 60 * 1000;
const FETCH_TIMEOUT: Duration = Duration::from_secs(12);
const THUMB_TIMEOUT: Duration = Duration::from_secs(8);
const THUMB_MAX_BYTES: usize = 4 * 1024 * 1024;
const THUMB_URLS_MAX: usize = 2048;
const THUMB_CACHE_MAX: usize = 512;
const THUMB_ACCEPT: &str = "image/webp,image/png,image/jpeg,image/gif,*/*;q=0.8";

/// Permissive URL normalization for thumbnails and storyboard sheets. Private/loopback
/// addresses are allowed here because the fetch path enforces `allow_private_urls`.
fn normalize_thumb_url(raw: &str) -> String {
    let clean = raw.trim();
    if clean.starts_with("//") {
        return format!("https:{clean}");
    }
    let lower = clean.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        clean.to_owned()
    } else {
        String::new()
    }
}

/// `normalizeCreatorAvatarUrl` (`src/discover-store.js`): an external http(s) URL, `//` read as https.
pub(crate) fn normalize_creator_avatar_url(raw: &str) -> String {
    let clean = raw.trim();
    let normalized = if clean.starts_with("//") {
        format!("https:{clean}")
    } else {
        clean.to_owned()
    };
    let Ok(parsed) = Url::parse(&normalized) else {
        return String::new();
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return String::new();
    }
    let Some(host) = parsed.host() else {
        return String::new();
    };
    let loopback = match host {
        url::Host::Domain(domain) => {
            let host = domain.trim_end_matches('.').to_ascii_lowercase();
            host == "localhost" || host.ends_with(".localhost") || host == "peartube.ipc"
        }
        url::Host::Ipv4(ip) => ip.is_loopback() || ip.is_unspecified(),
        url::Host::Ipv6(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip
                    .to_ipv4_mapped()
                    .is_some_and(|v4| v4.is_loopback() || v4.is_unspecified())
        }
    };
    if loopback {
        return String::new();
    }
    normalized
}

pub(crate) fn sniff_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 8 && &bytes[..8] == b"\x89PNG\r\n\x1a\n" {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[0] == 0xff && bytes[1] == 0xd8 && bytes[2] == 0xff {
        return Some("image/jpeg");
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 6 && (&bytes[..6] == b"GIF87a" || &bytes[..6] == b"GIF89a") {
        return Some("image/gif");
    }
    None
}

pub(crate) fn resolve_image_mime(header_ct: Option<&str>, bytes: &[u8]) -> Option<String> {
    let raw = header_ct
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match raw.as_str() {
        "image/jpeg" | "image/jpg" => Some("image/jpeg".to_owned()),
        "image/png" => Some("image/png".to_owned()),
        "image/webp" => Some("image/webp".to_owned()),
        "image/gif" => Some("image/gif".to_owned()),
        _ => sniff_image_mime(bytes).map(str::to_owned),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SavedCreator {
    id: String,
    source: String,
    #[serde(default)]
    handle: String,
    #[serde(default)]
    name: String,
    url: String,
    #[serde(default)]
    channel_id: String,
    #[serde(default)]
    avatar_url: String,
    #[serde(default)]
    followed_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedFile {
    #[serde(default)]
    version: u32,
    creators: Vec<SavedCreator>,
}

#[derive(Debug, Clone)]
struct CachedFeed {
    at: u64,
    items: Vec<Value>,
}

struct ThumbUrlEntry {
    token: String,
    url: String,
    storyboard_sheet: bool,
}

struct CachedThumbEntry {
    token: String,
    picture: Picture,
    storyboard_sheet: bool,
}

#[derive(Default)]
struct State {
    creators: Vec<SavedCreator>,
    thumb_urls: Vec<ThumbUrlEntry>,
    thumb_cache: Vec<CachedThumbEntry>,
    feed_cache: HashMap<String, CachedFeed>,
    sc_client_id: Option<String>,
}

impl State {
    fn register_thumb(&mut self, raw_url: &str) -> String {
        self.register_thumb_with_kind(raw_url, false)
    }

    fn register_thumb_with_kind(&mut self, raw_url: &str, storyboard_sheet: bool) -> String {
        let normalized = normalize_thumb_url(raw_url);
        if normalized.is_empty() {
            return String::new();
        }
        let token = sha256_hex(&normalized);
        let token = token.get(..20).unwrap_or(&token).to_owned();
        let mut is_sheet = storyboard_sheet;
        if let Some(pos) = self.thumb_urls.iter().position(|e| e.token == token) {
            is_sheet |= self.thumb_urls.remove(pos).storyboard_sheet;
        }
        if let Some(cached) = self.thumb_cache.iter_mut().find(|e| e.token == token) {
            is_sheet |= cached.storyboard_sheet;
            cached.storyboard_sheet = is_sheet;
        }
        self.thumb_urls.push(ThumbUrlEntry {
            token: token.clone(),
            url: normalized,
            storyboard_sheet: is_sheet,
        });
        while self.thumb_urls.len() > THUMB_URLS_MAX {
            let _ = self.thumb_urls.remove(0);
        }
        format!("/v1/discover/thumb/{token}")
    }

    fn thumb_url(&self, token: &str) -> Option<String> {
        self.thumb_urls
            .iter()
            .find(|e| e.token == token)
            .map(|e| e.url.clone())
    }

    fn thumb_url_entry(&self, token: &str) -> Option<(String, bool)> {
        self.thumb_urls
            .iter()
            .find(|e| e.token == token)
            .map(|e| (e.url.clone(), e.storyboard_sheet))
    }

    fn cached_thumb(&self, token: &str) -> Option<Picture> {
        self.thumb_cache
            .iter()
            .find(|e| e.token == token)
            .map(|e| e.picture.clone())
    }

    fn is_storyboard_sheet_token(&self, token: &str) -> bool {
        self.thumb_cache
            .iter()
            .any(|e| e.token == token && e.storyboard_sheet)
            || self
                .thumb_urls
                .iter()
                .any(|e| e.token == token && e.storyboard_sheet)
    }

    fn insert_thumb(&mut self, token: String, pic: Picture, storyboard_sheet: bool) {
        let mut is_sheet = storyboard_sheet
            || self
                .thumb_urls
                .iter()
                .any(|e| e.token == token && e.storyboard_sheet);
        if let Some(pos) = self.thumb_cache.iter().position(|e| e.token == token) {
            is_sheet |= self.thumb_cache.remove(pos).storyboard_sheet;
        }
        self.thumb_cache.push(CachedThumbEntry {
            token,
            picture: pic,
            storyboard_sheet: is_sheet,
        });
        while self.thumb_cache.len() > THUMB_CACHE_MAX {
            let _ = self.thumb_cache.remove(0);
        }
    }

    fn hydrate_creator(&mut self, creator: &SavedCreator) -> Value {
        let avatar_url = normalize_creator_avatar_url(&creator.avatar_url);
        let avatar = if avatar_url.is_empty() {
            String::new()
        } else {
            self.register_thumb(&avatar_url)
        };
        json!({
            "id": creator.id,
            "source": creator.source,
            "handle": creator.handle,
            "name": if creator.name.is_empty() { &creator.id } else { &creator.name },
            "url": creator.url,
            "channelId": creator.channel_id,
            "avatar": avatar,
            "avatarUrl": avatar_url,
            "followedAt": creator.followed_at,
        })
    }

    fn list_hydrated(&mut self) -> Vec<Value> {
        let snapshot = self.creators.clone();
        snapshot.iter().map(|c| self.hydrate_creator(c)).collect()
    }
}

pub type GetNode = Arc<dyn Fn() -> Option<Arc<CoreNode>> + Send + Sync>;
pub type GetMirror = Arc<dyn Fn() -> Option<Arc<MirrorHost<CoreNode>>> + Send + Sync>;

pub struct DiscoverHost {
    file: PathBuf,
    allow_private_urls: bool,
    ubit_config_dir: String,
    ubit_bin: String,
    get_node: GetNode,
    get_mirror: GetMirror,
    state: Mutex<State>,
    video: DiscoverVideo,
}

impl DiscoverHost {
    pub fn open(
        storage: impl AsRef<Path>,
        allow_private_urls: bool,
        get_node: GetNode,
        get_mirror: GetMirror,
    ) -> Arc<Self> {
        let storage_path = storage.as_ref();
        let file = storage_path.join("discover.json");
        let creators = load_saved(&file);
        let mut state = State::default();
        for c in &creators {
            let avatar_url = normalize_creator_avatar_url(&c.avatar_url);
            if !avatar_url.is_empty() {
                let _ = state.register_thumb(&avatar_url);
            }
        }
        state.creators = creators;
        let mut video_cfg = DiscoverVideoConfig::new(allow_private_urls);
        let ubit_config_dir = storage_path.join("ubit").to_string_lossy().into_owned();
        let ubit_bin = video_cfg.ubit_bin.clone();
        video_cfg.ubit_config_dir = ubit_config_dir.clone();
        video_cfg.storage_dir = Some(storage_path.to_path_buf());
        Arc::new(Self {
            file,
            allow_private_urls,
            ubit_config_dir,
            ubit_bin,
            get_node,
            get_mirror,
            state: Mutex::new(state),
            video: DiscoverVideo::new(video_cfg),
        })
    }

    /// Look up a direct upstream URL for an active `/v1/discover/stream/<token>` when it does not
    /// require proxy-only muxing or custom request headers.
    pub fn direct_stream_info(&self, token: &str) -> Option<(String, String, bool)> {
        self.video.direct_stream_info(token)
    }

    /// Return rich metadata (container, codecs, HLS flag, contentType, title, source, kind, and
    /// optional passthrough URL) for an active `/v1/discover/stream/<token>`.
    pub fn describe_stream_token(&self, token: &str) -> Option<StreamTokenMetadata> {
        self.video.describe_stream_token(token)
    }

    /// `importLegacyFollows(dir)`: adds the follows saved in a pre-unification store folder to
    /// this list; on the same creator this list wins. True only once every one of them is durably
    /// saved here, so the caller may delete that folder.
    ///
    /// This engine never writes `discover.enc`, so a folder holding one (an older app's encrypted
    /// list) is never imported and stays.
    pub fn import_legacy_follows(&self, dir: &Path) -> bool {
        if dir.join("discover.enc").exists() {
            return false;
        }
        let Some(legacy) = read_saved(&dir.join("discover.json")) else {
            return false;
        };
        let mut state = self.lock_state();
        let have: HashSet<&str> = state.creators.iter().map(|c| c.id.as_str()).collect();
        let mut seen = HashSet::new();
        let missing: Vec<SavedCreator> = legacy
            .into_iter()
            .filter(|c| !have.contains(c.id.as_str()) && seen.insert(c.id.clone()))
            .collect();
        if missing.is_empty() {
            return true;
        }
        if state.creators.len() + missing.len() > MAX_CREATORS {
            return false;
        }
        let mut merged = state.creators.clone();
        merged.extend(missing.iter().cloned());
        if let Err(err) = self.persist_creators(&mut state, merged) {
            eprintln!("legacy discover follows import failed: {}", err.message());
            return false;
        }
        for creator in &missing {
            let avatar_url = normalize_creator_avatar_url(&creator.avatar_url);
            if !avatar_url.is_empty() {
                let _ = state.register_thumb(&avatar_url);
            }
        }
        true
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn persist_creators(
        &self,
        state: &mut State,
        creators: Vec<SavedCreator>,
    ) -> Result<(), HttpError> {
        let payload = SavedFile {
            version: 1,
            creators,
        };
        let mut bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|err| HttpError::new(500, err.to_string()))?;
        bytes.push(b'\n');
        write_json_state(&self.file, &bytes).map_err(|err| {
            eprintln!("discover.json save failed: {}", err.message());
            HttpError::new(503, "Failed to persist followed creators")
        })?;
        state.creators = payload.creators;
        Ok(())
    }

    fn backfill_creator_avatar(&self, payload: &Value) {
        let creator_obj = payload
            .get("creator")
            .filter(|v| v.is_object())
            .or_else(|| payload.get("author").filter(|v| v.is_object()));
        let Some(obj) = creator_obj else {
            return;
        };
        let avatar_field = obj
            .get("avatar")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if avatar_field.is_empty() {
            return;
        }
        let cid = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let curl = obj
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let cname = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let csource = obj
            .get("source")
            .and_then(Value::as_str)
            .or_else(|| payload.get("source").and_then(Value::as_str))
            .map(str::trim)
            .unwrap_or("");

        let mut state = self.lock_state();
        let raw_avatar = if let Some(tok) = avatar_field.strip_prefix("/v1/discover/thumb/") {
            state.thumb_url(tok).unwrap_or_default()
        } else if avatar_field.starts_with("http://") || avatar_field.starts_with("https://") {
            avatar_field.to_owned()
        } else {
            String::new()
        };
        let raw_avatar = normalize_creator_avatar_url(&raw_avatar);
        if raw_avatar.is_empty() {
            return;
        }
        let mut updated = None;
        for (index, saved) in state.creators.iter().enumerate() {
            if !saved.avatar_url.is_empty() {
                continue;
            }
            let id_match = !cid.is_empty() && saved.id.eq_ignore_ascii_case(cid);
            let url_match = !curl.is_empty()
                && saved
                    .url
                    .trim_end_matches('/')
                    .eq_ignore_ascii_case(curl.trim_end_matches('/'));
            let name_match = !cname.is_empty()
                && !csource.is_empty()
                && saved.source.eq_ignore_ascii_case(csource)
                && saved.name.eq_ignore_ascii_case(cname);
            if id_match || url_match || name_match {
                let creators = updated.get_or_insert_with(|| state.creators.clone());
                creators[index].avatar_url = raw_avatar.clone();
            }
        }
        if let Some(creators) = updated
            && self.persist_creators(&mut state, creators).is_ok()
        {
            let _ = state.register_thumb(&raw_avatar);
        }
    }

    async fn fetch_text_with_headers(
        &self,
        url: &str,
        max_bytes: u64,
        browser_headers: bool,
    ) -> Result<(u16, Vec<(String, String)>, String), HttpError> {
        let mut headers = Vec::new();
        if browser_headers {
            headers.push(("user-agent".to_owned(), BROWSER_UA.to_owned()));
            headers.push(("accept-language".to_owned(), "en-US,en;q=0.9".to_owned()));
            headers.push((
                "accept".to_owned(),
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8".to_owned(),
            ));
        }
        let reply = send_bytes(
            url,
            SendOptions {
                method: Method::GET,
                headers,
                timeout: FETCH_TIMEOUT,
                max_bytes: Some(max_bytes),
                redirects: 0,
                allow_private: self.allow_private_urls,
            },
        )
        .await
        .map_err(|e| HttpError::new(e.status().unwrap_or(502), e.to_string()))?;
        let text = String::from_utf8(reply.body)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
        Ok((reply.status, reply.headers, text))
    }

    async fn fetch_text(
        &self,
        url: &str,
        max_bytes: u64,
        browser_headers: bool,
    ) -> Result<(u16, String), HttpError> {
        let (status, _, text) = self
            .fetch_text_with_headers(url, max_bytes, browser_headers)
            .await?;
        Ok((status, text))
    }

    async fn ensure_sc_client_id(&self, force_refresh: bool) -> Result<String, HttpError> {
        if !force_refresh && let Some(cached) = self.lock_state().sc_client_id.clone() {
            return Ok(cached);
        }
        let (status, html) = self
            .fetch_text("https://soundcloud.com", 4 * 1024 * 1024, false)
            .await?;
        if !(200..300).contains(&status) {
            return Err(HttpError::new(
                502,
                format!("SoundCloud homepage answered {status}"),
            ));
        }
        if let Some(cid) = soundcloud::extract_client_id(&html) {
            self.lock_state().sc_client_id = Some(cid.clone());
            return Ok(cid);
        }
        for script_url in extract_sc_scripts(&html, "https://soundcloud.com")
            .into_iter()
            .rev()
            .take(8)
        {
            let Ok((s_status, body)) = self.fetch_text(&script_url, 6 * 1024 * 1024, false).await
            else {
                continue;
            };
            if s_status != 200 {
                continue;
            }
            if let Some(cid) = soundcloud::extract_client_id(&body) {
                self.lock_state().sc_client_id = Some(cid.clone());
                return Ok(cid);
            }
        }
        Err(HttpError::new(502, "Could not find a SoundCloud client_id"))
    }

    async fn sc_api_get(&self, path_and_query: &str) -> Result<Value, HttpError> {
        for attempt in 0..2 {
            let cid = self.ensure_sc_client_id(attempt > 0).await?;
            let sep = if path_and_query.contains('?') {
                '&'
            } else {
                '?'
            };
            let url = format!(
                "https://api-v2.soundcloud.com{path_and_query}{sep}client_id={}",
                percent_encode(&cid)
            );
            let (status, body) = self.fetch_text(&url, 2 * 1024 * 1024, false).await?;
            if (status == 401 || status == 403) && attempt == 0 {
                self.lock_state().sc_client_id = None;
                continue;
            }
            if !(200..300).contains(&status) {
                return Err(HttpError::new(502, format!("SoundCloud answered {status}")));
            }
            return serde_json::from_str(&body)
                .map_err(|_| HttpError::new(502, "SoundCloud returned invalid JSON"));
        }
        Err(HttpError::new(502, "SoundCloud authorization failed"))
    }

    async fn resolve_youtube(
        &self,
        raw_url: &str,
        initial_channel_id: String,
        initial_handle: String,
        fallback_name: &str,
        known_avatar_url: &str,
    ) -> Result<SavedCreator, HttpError> {
        let mut channel_id = initial_channel_id;
        let mut handle = initial_handle;
        let mut name = fallback_name.to_owned();
        let mut avatar_url = normalize_creator_avatar_url(known_avatar_url);

        if let Ok(parsed) = Url::parse(raw_url) {
            let path = parsed.path();
            if let Some(rest) = path.strip_prefix("/channel/") {
                let candidate = rest.split('/').next().unwrap_or("");
                if is_yt_channel_id(candidate) {
                    channel_id = candidate.to_owned();
                }
            }
            if let Some(rest) = path.strip_prefix("/@") {
                let slug = rest.split('/').next().unwrap_or("");
                if !slug.is_empty() {
                    handle = format!("@{slug}");
                }
            }
        }

        let is_watch = raw_url.contains("/watch") || raw_url.contains("youtu.be/");
        if channel_id.is_empty() || (!is_watch && (avatar_url.is_empty() || name.is_empty())) {
            match self.fetch_text(raw_url, 4 * 1024 * 1024, true).await {
                Ok((status, html)) if (200..300).contains(&status) => {
                    let resolved_id = if channel_id.is_empty() {
                        extract_youtube_channel_id(&html, is_watch).ok_or_else(|| {
                            HttpError::new(400, "Could not find a YouTube channel ID for that link")
                        })?
                    } else {
                        channel_id.clone()
                    };
                    channel_id = resolved_id;
                    if !is_watch {
                        if let Some(og_title) = meta_content(&html, "og:title") {
                            name = og_title;
                        }
                        if let Some(og_img) = meta_content(&html, "og:image")
                            && !normalize_creator_avatar_url(&og_img).is_empty()
                        {
                            avatar_url = normalize_creator_avatar_url(&og_img);
                        }
                    } else if let Some(author) = extract_video_details_author(&html) {
                        name = author;
                    }
                }
                Ok((status, _)) => {
                    if channel_id.is_empty() {
                        return Err(HttpError::new(502, format!("YouTube answered {status}")));
                    }
                }
                Err(err) => {
                    if channel_id.is_empty() {
                        return Err(err);
                    }
                }
            }
        }

        if name.is_empty() {
            let feed_url = format!(
                "https://www.youtube.com/feeds/videos.xml?channel_id={}",
                percent_encode(&channel_id)
            );
            if let Ok((status, xml)) = self.fetch_text(&feed_url, 1024 * 1024, false).await
                && (200..300).contains(&status)
            {
                let (feed_title, _) = parse_youtube_feed_xml(&xml, None, None);
                if !feed_title.is_empty() {
                    name = feed_title;
                }
            }
        }

        let display = if !name.is_empty() {
            name
        } else if !handle.is_empty() {
            handle.clone()
        } else {
            channel_id.clone()
        };
        Ok(SavedCreator {
            id: format!("youtube:{channel_id}"),
            source: "youtube".to_owned(),
            handle,
            name: truncate_chars(&display, 120),
            url: format!("https://www.youtube.com/channel/{channel_id}"),
            channel_id,
            avatar_url,
            followed_at: now_ms(),
        })
    }

    async fn resolve_soundcloud(
        &self,
        raw_url: &str,
        fallback_name: &str,
    ) -> Result<SavedCreator, HttpError> {
        let resolved = self
            .sc_api_get(&format!("/resolve?url={}", percent_encode(raw_url)))
            .await?;
        let user = if resolved.get("kind").and_then(Value::as_str) == Some("user") {
            &resolved
        } else {
            resolved.get("user").unwrap_or(&Value::Null)
        };
        let uid = match user.get("id") {
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::String(s)) => s.trim().to_owned(),
            _ => String::new(),
        };
        if uid.is_empty() {
            return Err(HttpError::new(
                400,
                "Could not resolve a SoundCloud artist from that link",
            ));
        }
        let permalink = user
            .get("permalink")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let name = user
            .get("username")
            .or_else(|| user.get("full_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(if fallback_name.is_empty() {
                &uid
            } else {
                fallback_name
            });
        let url = user
            .get("permalink_url")
            .and_then(Value::as_str)
            .filter(|u| u.starts_with("http://") || u.starts_with("https://"))
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let slug = if permalink.is_empty() {
                    &uid
                } else {
                    &permalink
                };
                format!("https://soundcloud.com/{slug}")
            });
        let avatar_url = user
            .get("avatar_url")
            .and_then(Value::as_str)
            .map(sc_artwork)
            .unwrap_or_default();
        Ok(SavedCreator {
            id: format!("soundcloud:{uid}"),
            source: "soundcloud".to_owned(),
            handle: if permalink.is_empty() {
                String::new()
            } else {
                format!("@{permalink}")
            },
            name: truncate_chars(name, 120),
            url,
            channel_id: uid,
            avatar_url,
            followed_at: now_ms(),
        })
    }

    async fn resolve_rumble(
        &self,
        raw_url: &str,
        fallback_name: &str,
    ) -> Result<SavedCreator, HttpError> {
        let parsed = Url::parse(raw_url).map_err(|_| {
            HttpError::new(
                400,
                "Use a Rumble channel link like https://rumble.com/c/<channel>",
            )
        })?;
        let mut segs = parsed.path().split('/').filter(|s| !s.is_empty());
        let kind = segs.next().unwrap_or("").to_ascii_lowercase();
        let slug = segs.next().unwrap_or("").to_owned();
        if !matches!(kind.as_str(), "c" | "user") || slug.is_empty() {
            return Err(HttpError::new(
                400,
                "Use a Rumble channel link like https://rumble.com/c/<channel>",
            ));
        }
        let canonical = format!("https://rumble.com/{kind}/{slug}");
        let mut name = if fallback_name.is_empty() {
            slug.clone()
        } else {
            fallback_name.to_owned()
        };
        let mut avatar_url = String::new();
        let mut named = false;
        if let Ok(info) = ubit_info(
            &self.ubit_bin,
            &canonical,
            &self.ubit_config_dir,
            Duration::from_secs(12),
        )
        .await
        {
            if let Some(first_author) = info
                .get("entries")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|e| e.get("author"))
                .and_then(Value::as_str)
                .map(str::trim)
                && !first_author.is_empty()
            {
                name = truncate_chars(first_author, 120);
                named = true;
            }
            if !named
                && let Some(t) = info.get("title").and_then(Value::as_str).map(str::trim)
                && !t.is_empty()
                && !t.eq_ignore_ascii_case("rumble channel")
                && !t.eq_ignore_ascii_case("rumble search")
            {
                name = truncate_chars(t, 120);
                named = true;
            }
            if let Some(thumb) = info
                .get("thumbnail")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|u| u.starts_with("http://") || u.starts_with("https://"))
            {
                avatar_url = thumb.to_owned();
            }
        }
        if let Ok((status, html)) = self.fetch_text(&canonical, 2 * 1024 * 1024, true).await
            && (200..300).contains(&status)
        {
            if !named && let Some(og) = meta_content(&html, "og:title") {
                let cleaned = og
                    .strip_suffix(" - Rumble")
                    .or_else(|| og.strip_suffix("- Rumble"))
                    .unwrap_or(&og)
                    .trim();
                if !cleaned.is_empty() {
                    name = cleaned.to_owned();
                }
            }
            if avatar_url.is_empty()
                && let Some(img) = meta_content(&html, "og:image")
                && !img.to_ascii_lowercase().contains("/i/logo")
            {
                avatar_url = img;
            }
        }
        Ok(SavedCreator {
            id: format!("rumble:{kind}/{}", slug.to_ascii_lowercase()),
            source: "rumble".to_owned(),
            handle: slug.clone(),
            name: truncate_chars(&name, 120),
            url: canonical,
            channel_id: format!("{kind}/{slug}"),
            avatar_url,
            followed_at: now_ms(),
        })
    }

    async fn fetch_creator_items(&self, creator: &SavedCreator) -> Result<Vec<Value>, String> {
        if creator.source == "youtube" {
            let mut rss_err: Option<String> = None;
            if is_yt_channel_id(&creator.channel_id) {
                let feed_url = format!(
                    "https://www.youtube.com/feeds/videos.xml?channel_id={}",
                    percent_encode(&creator.channel_id)
                );
                for attempt in 0..2 {
                    match self.fetch_text(&feed_url, 1024 * 1024, false).await {
                        Ok((status, xml)) if (200..300).contains(&status) => {
                            let mut thumb_pairs = Vec::new();
                            let (_, mut items) =
                                parse_youtube_feed_xml(&xml, Some(creator), Some(&mut thumb_pairs));
                            if !items.is_empty() {
                                let mut state = self.lock_state();
                                for (idx, raw_url) in thumb_pairs {
                                    if let Some(item) = items.get_mut(idx) {
                                        item["thumbnail"] =
                                            Value::String(state.register_thumb(&raw_url));
                                    }
                                }
                                return Ok(items);
                            }
                            rss_err = Some("YouTube feed returned no videos".to_owned());
                            break;
                        }
                        Ok((status, _)) => {
                            rss_err = Some(format!("YouTube feed answered {status}"));
                            if attempt == 0 && (status == 404 || status == 429 || status >= 500) {
                                tokio::time::sleep(Duration::from_millis(180)).await;
                                continue;
                            }
                            break;
                        }
                        Err(e) => {
                            rss_err = Some(e.message().to_owned());
                            if attempt == 0 {
                                tokio::time::sleep(Duration::from_millis(180)).await;
                                continue;
                            }
                            break;
                        }
                    }
                }
            }

            // Fallback to InnerTube channel browse whenever YouTube's legacy Atom RSS
            // returns spurious 404s or when channel_id is a handle/legacy slug.
            let mut refs: Vec<&str> = Vec::new();
            for cand in [
                creator.channel_id.as_str(),
                creator.url.as_str(),
                creator.handle.as_str(),
            ] {
                let clean = cand.trim();
                if !clean.is_empty() && !refs.contains(&clean) {
                    refs.push(clean);
                }
            }
            let reg = |u: &str| self.register_thumb(u);
            for cand in refs {
                if let Ok(yt) = fetch_youtube_channel_page(
                    cand,
                    30,
                    DEFAULT_YT_API_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                    && !yt.items.is_empty()
                {
                    return Ok(yt.items);
                }
            }
            return Err(
                rss_err.unwrap_or_else(|| "Could not load YouTube channel videos".to_owned())
            );
        }

        if creator.source == "soundcloud" {
            let data = self
                .sc_api_get(&format!(
                    "/users/{}/tracks?limit=12",
                    percent_encode(&creator.channel_id)
                ))
                .await
                .map_err(|e| e.message().to_owned())?;
            let list = data
                .get("collection")
                .and_then(Value::as_array)
                .or_else(|| data.as_array())
                .cloned()
                .unwrap_or_default();
            let mut state = self.lock_state();
            let mut items = Vec::new();
            for entry in list {
                let track_id = match entry.get("id") {
                    Some(Value::Number(n)) => n.to_string(),
                    Some(Value::String(s)) => s.trim().to_owned(),
                    _ => String::new(),
                };
                let url = entry
                    .get("permalink_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                if track_id.is_empty()
                    || !(url.starts_with("http://") || url.starts_with("https://"))
                {
                    continue;
                }
                let title = truncate_chars(
                    entry
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or(&track_id)
                        .trim(),
                    300,
                );
                let artist = truncate_chars(
                    entry
                        .pointer("/user/username")
                        .and_then(Value::as_str)
                        .unwrap_or(&creator.name)
                        .trim(),
                    120,
                );
                let dur_sec = entry
                    .get("duration")
                    .or_else(|| entry.get("full_duration"))
                    .and_then(Value::as_u64)
                    .filter(|&ms| ms > 0)
                    .map(|ms| (ms + 500) / 1000);
                let pub_ms = entry
                    .get("created_at")
                    .and_then(Value::as_str)
                    .and_then(parse_iso_timestamp_ms)
                    .unwrap_or(0);
                let raw_art = entry
                    .get("artwork_url")
                    .or_else(|| entry.pointer("/user/avatar_url"))
                    .and_then(Value::as_str)
                    .map(sc_artwork)
                    .unwrap_or_default();
                let thumb = if raw_art.is_empty() {
                    String::new()
                } else {
                    state.register_thumb(&raw_art)
                };
                let acq = acquire_id_for("soundcloud", &url);
                items.push(json!({
                    "id": format!("soundcloud:{track_id}"),
                    "source": "soundcloud",
                    "kind": "audio",
                    "itemId": track_id,
                    "title": title,
                    "creatorId": creator.id,
                    "creatorName": artist,
                    "creatorUrl": creator.url,
                    "url": url,
                    "thumbnail": thumb,
                    "duration": dur_sec,
                    "publishedAt": pub_ms,
                    "acquireId": acq,
                    "audioOnly": true,
                    "music": { "title": title, "artist": artist },
                    "inLibrary": false,
                }));
            }
            return Ok(items);
        }

        if creator.source == "odysee" {
            let reg = |u: &str| self.lock_state().register_thumb(u);
            return fetch_odysee_channel_items(
                &creator.channel_id,
                15,
                DEFAULT_ODYSEE_API_BASE,
                DEFAULT_ODYSEE_SITE,
                self.allow_private_urls,
                &reg,
            )
            .await
            .map_err(|e| e.message().to_owned());
        }

        if creator.source == "peertube" {
            let reg = |u: &str| self.lock_state().register_thumb(u);
            return fetch_peertube_channel_items(
                &creator.url,
                &creator.channel_id,
                &creator.handle,
                15,
                self.allow_private_urls,
                &reg,
            )
            .await
            .map_err(|e| e.message().to_owned());
        }

        if creator.source == "rumble"
            && let Ok(info) = ubit_info(
                &self.ubit_bin,
                &creator.url,
                &self.ubit_config_dir,
                Duration::from_secs(20),
            )
            .await
            && let Some(entries) = info.get("entries").and_then(Value::as_array)
            && !entries.is_empty()
        {
            let mut state = self.lock_state();
            let mut items = Vec::new();
            for entry in entries.iter().take(30) {
                let rmb_id = entry
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                let url = entry
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                if rmb_id.is_empty() || url.is_empty() {
                    continue;
                }
                let title = truncate_chars(
                    entry
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&rmb_id),
                    300,
                );
                let creator_name = truncate_chars(
                    entry
                        .get("author")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&creator.name),
                    120,
                );
                let thumb = entry
                    .get("thumbnail")
                    .and_then(Value::as_str)
                    .map(|u| state.register_thumb(u))
                    .unwrap_or_default();
                let duration = entry
                    .get("duration")
                    .and_then(Value::as_f64)
                    .filter(|d| d.is_finite() && *d > 0.0)
                    .map(|d| json!(d.round() as u64))
                    .unwrap_or(Value::Null);
                let published_at = entry
                    .get("uploadDate")
                    .and_then(Value::as_str)
                    .and_then(parse_iso_timestamp_ms)
                    .unwrap_or(0);
                let acq = acquire_id_for("rumble", &url);
                items.push(json!({
                    "id": format!("rumble:{rmb_id}"),
                    "source": "rumble",
                    "kind": "video",
                    "itemId": rmb_id,
                    "title": title,
                    "creatorId": creator.id,
                    "creatorName": creator_name,
                    "creatorUrl": creator.url,
                    "url": url,
                    "thumbnail": thumb,
                    "duration": duration,
                    "publishedAt": published_at,
                    "acquireId": acq,
                    "audioOnly": false,
                    "music": Value::Null,
                    "inLibrary": false,
                }));
            }
            if !items.is_empty() {
                return Ok(items);
            }
        }

        let (status, headers, body) = self
            .fetch_text_with_headers(&creator.url, 2 * 1024 * 1024, true)
            .await
            .map_err(|e| e.message().to_owned())?;
        if is_cloudflare_challenge(status, &headers, &body) {
            return Err(RUMBLE_CHALLENGE_ERROR.to_owned());
        }
        if !(200..300).contains(&status) {
            return Err(format!("Rumble answered {status}"));
        }
        let mut thumbs: HashMap<String, String> = HashMap::new();
        let mut on_thumb = |id: String, url: String| {
            thumbs.insert(id, url);
        };
        let rows = rumble::parse_search_html(&body, 15, "https://rumble.com", Some(&mut on_thumb));
        let mut state = self.lock_state();
        let mut items = Vec::new();
        for row in rows {
            let rmb_id = row
                .get("rumbleId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let url = row
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if rmb_id.is_empty() || url.is_empty() {
                continue;
            }
            let title = row
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or(&rmb_id)
                .to_owned();
            let creator_name = row
                .get("channel")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(&creator.name)
                .to_owned();
            let thumb = thumbs
                .get(&rmb_id)
                .map(|u| state.register_thumb(u))
                .unwrap_or_default();
            let acq = acquire_id_for("rumble", &url);
            items.push(json!({
                "id": format!("rumble:{rmb_id}"),
                "source": "rumble",
                "kind": "video",
                "itemId": rmb_id,
                "title": title,
                "creatorId": creator.id,
                "creatorName": creator_name,
                "creatorUrl": creator.url,
                "url": url,
                "thumbnail": thumb,
                "duration": row.get("length").cloned().unwrap_or(Value::Null),
                "publishedAt": 0,
                "acquireId": acq,
                "audioOnly": false,
                "music": Value::Null,
                "inLibrary": false,
            }));
        }
        Ok(items)
    }

    async fn library_matcher(&self) -> (HashSet<String>, HashSet<String>) {
        let mut ids = HashSet::new();
        let mut titles = HashSet::new();
        let Some(node) = (self.get_node)() else {
            return (ids, titles);
        };
        let entries = node
            .search(None, SearchOptions::default())
            .await
            .unwrap_or_default();
        for e in entries {
            if !e.id.is_empty() {
                ids.insert(e.id.to_ascii_lowercase());
            }
            let raw_title = e
                .music
                .as_ref()
                .and_then(|m| m.title.as_deref())
                .filter(|s| !s.is_empty())
                .unwrap_or(&e.title);
            let n = norm_text(raw_title);
            if !n.is_empty() {
                titles.insert(n);
            }
        }
        (ids, titles)
    }
}

fn saved_from_platform(c: PlatformCreator) -> SavedCreator {
    SavedCreator {
        id: c.id,
        source: c.source,
        handle: c.handle,
        name: c.name,
        url: c.url,
        channel_id: c.channel_id,
        avatar_url: c.avatar_url,
        followed_at: now_ms(),
    }
}

fn platform_from_saved(c: SavedCreator) -> PlatformCreator {
    PlatformCreator {
        id: c.id,
        source: c.source,
        handle: c.handle,
        name: c.name,
        url: c.url,
        channel_id: c.channel_id,
        avatar_url: c.avatar_url,
        banner_url: String::new(),
        description: String::new(),
        subscriber_text: String::new(),
    }
}

impl DiscoverCreatorOps for DiscoverHost {
    fn register_thumb(&self, raw_url: &str) -> String {
        self.lock_state().register_thumb(raw_url)
    }

    fn register_storyboard_sheet(&self, raw_url: &str) -> String {
        self.lock_state().register_thumb_with_kind(raw_url, true)
    }

    fn followed_creators(&self) -> Vec<FollowedCreatorInfo> {
        self.lock_state()
            .creators
            .iter()
            .map(|c| FollowedCreatorInfo {
                id: c.id.clone(),
                source: c.source.clone(),
                handle: c.handle.clone(),
                name: c.name.clone(),
                url: c.url.clone(),
                channel_id: c.channel_id.clone(),
                avatar_url: c.avatar_url.clone(),
            })
            .collect()
    }

    fn library_matcher<'a>(&'a self) -> BoxFuture<'a, (HashSet<String>, HashSet<String>)> {
        Box::pin(async move { DiscoverHost::library_matcher(self).await })
    }

    fn resolve_creator<'a>(
        &'a self,
        source: &'a str,
        url: &'a str,
        fallback_name: &'a str,
    ) -> BoxFuture<'a, Result<PlatformCreator, HttpError>> {
        Box::pin(async move {
            let detected = detect_source_from_input(url);
            let target_url = detected.as_ref().map(|d| d.url.as_str()).unwrap_or(url);
            let saved = match source {
                "youtube" => {
                    let cid = detected
                        .as_ref()
                        .map(|d| d.channel_id.clone())
                        .unwrap_or_default();
                    let handle = detected
                        .as_ref()
                        .map(|d| d.handle.clone())
                        .unwrap_or_default();
                    self.resolve_youtube(target_url, cid, handle, fallback_name, "")
                        .await?
                }
                "soundcloud" => self.resolve_soundcloud(target_url, fallback_name).await?,
                "rumble" => self.resolve_rumble(target_url, fallback_name).await?,
                _ => return Err(HttpError::new(400, "Unsupported channel URL")),
            };
            Ok(platform_from_saved(saved))
        })
    }

    fn fetch_creator_items<'a>(
        &'a self,
        creator: &'a PlatformCreator,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        Box::pin(async move {
            let saved = SavedCreator {
                id: creator.id.clone(),
                source: creator.source.clone(),
                handle: creator.handle.clone(),
                name: creator.name.clone(),
                url: creator.url.clone(),
                channel_id: creator.channel_id.clone(),
                avatar_url: creator.avatar_url.clone(),
                followed_at: 0,
            };
            DiscoverHost::fetch_creator_items(self, &saved).await
        })
    }
}

impl DiscoverBridge for DiscoverHost {
    fn list_creators(&self) -> Value {
        let creators = self.lock_state().list_hydrated();
        json!({ "creators": creators })
    }

    fn follow_creator<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let raw_url = payload
                .get("url")
                .or_else(|| payload.get("handle"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();
            let explicit_source = payload
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let fallback_name = truncate_chars(
                payload
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
                120,
            );
            let explicit_channel = payload
                .get("channelId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();

            let explicit_avatar_raw = payload
                .get("avatarUrl")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let explicit_avatar = normalize_creator_avatar_url(explicit_avatar_raw);

            let mut record = if DISCOVER_SOURCES.contains(&explicit_source.as_str())
                && !explicit_channel.is_empty()
                && !raw_url.is_empty()
            {
                SavedCreator {
                    id: format!("{explicit_source}:{explicit_channel}"),
                    source: explicit_source,
                    handle: truncate_chars(
                        payload
                            .get("handle")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim(),
                        80,
                    ),
                    name: if fallback_name.is_empty() {
                        explicit_channel.clone()
                    } else {
                        fallback_name
                    },
                    url: raw_url,
                    channel_id: explicit_channel,
                    avatar_url: explicit_avatar.clone(),
                    followed_at: now_ms(),
                }
            } else {
                let detected = detect_source_from_input(&raw_url).ok_or_else(|| {
                    HttpError::new(
                        400,
                        "Paste a YouTube (@handle or link), Rumble, Odysee, PeerTube, or SoundCloud creator link",
                    )
                })?;
                match detected.source {
                    "youtube" => {
                        self.resolve_youtube(
                            &detected.url,
                            detected.channel_id,
                            detected.handle,
                            &fallback_name,
                            &explicit_avatar,
                        )
                        .await?
                    }
                    "soundcloud" => {
                        self.resolve_soundcloud(&detected.url, &fallback_name)
                            .await?
                    }
                    "odysee" => saved_from_platform(
                        resolve_odysee_creator(
                            &detected.url,
                            DEFAULT_ODYSEE_API_BASE,
                            DEFAULT_ODYSEE_SITE,
                            self.allow_private_urls,
                        )
                        .await?,
                    ),
                    "peertube" => saved_from_platform(
                        resolve_peertube_creator(&detected.url, self.allow_private_urls).await?,
                    ),
                    _ => self.resolve_rumble(&detected.url, &fallback_name).await?,
                }
            };
            record.avatar_url = {
                let normalized = normalize_creator_avatar_url(&record.avatar_url);
                if normalized.is_empty() {
                    explicit_avatar
                } else {
                    normalized
                }
            };

            let mut state = self.lock_state();
            let mut creators = state.creators.clone();
            if let Some(existing) = creators.iter_mut().find(|c| c.id == record.id) {
                if existing.followed_at > 0 {
                    record.followed_at = existing.followed_at;
                }
                if record.avatar_url.is_empty() {
                    record.avatar_url =
                        normalize_creator_avatar_url(&std::mem::take(&mut existing.avatar_url));
                }
                *existing = record.clone();
            } else {
                if creators.len() >= MAX_CREATORS {
                    return Err(HttpError::new(
                        400,
                        format!("You can follow at most {MAX_CREATORS} creators"),
                    ));
                }
                creators.insert(0, record.clone());
            }
            self.persist_creators(&mut state, creators)?;
            state.feed_cache.remove(&record.id);
            Ok(
                json!({ "creator": state.hydrate_creator(&record), "creators": state.list_hydrated() }),
            )
        })
    }

    fn unfollow_creator(&self, raw_id: &str) -> Result<Value, HttpError> {
        let decoded = percent_decode(raw_id.trim());
        let mut state = self.lock_state();
        let removed = state.creators.iter().any(|c| c.id == decoded);
        if removed {
            let creators = state
                .creators
                .iter()
                .filter(|c| c.id != decoded)
                .cloned()
                .collect();
            self.persist_creators(&mut state, creators)?;
            state.feed_cache.remove(&decoded);
        }
        Ok(json!({ "removed": removed, "creators": state.list_hydrated() }))
    }

    fn feed<'a>(
        &'a self,
        source_filter: String,
        creator_filter: String,
        refresh: bool,
        limit: usize,
    ) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let src = source_filter.trim().to_ascii_lowercase();
            let cid = creator_filter.trim().to_owned();
            let cap = limit.clamp(1, 100);
            let selected: Vec<SavedCreator> = {
                let state = self.lock_state();
                state
                    .creators
                    .iter()
                    .filter(|c| {
                        (src.is_empty() || c.source == src) && (cid.is_empty() || c.id == cid)
                    })
                    .cloned()
                    .collect()
            };

            let t_now = now_ms();
            let mut errors: Vec<Value> = Vec::new();
            let mut merged: Vec<Value> = Vec::new();
            let mut seen: HashSet<String> = HashSet::new();

            let fetched: Vec<(Vec<Value>, Option<Value>)> = futures_util::stream::iter(selected)
                .map(|creator| async move {
                    let cached = self.lock_state().feed_cache.get(&creator.id).cloned();
                    if !refresh
                        && let Some(c) = cached.as_ref()
                        && t_now.saturating_sub(c.at) < FEED_TTL_MS
                    {
                        return (c.items.clone(), None);
                    }
                    match self.fetch_creator_items(&creator).await {
                        Ok(items) => {
                            self.lock_state().feed_cache.insert(
                                creator.id.clone(),
                                CachedFeed {
                                    at: t_now,
                                    items: items.clone(),
                                },
                            );
                            (items, None)
                        }
                        Err(msg) => {
                            let err = json!({
                                "creatorId": creator.id,
                                "source": creator.source,
                                "name": creator.name,
                                "message": truncate_chars(&msg, 200),
                            });
                            (cached.map(|c| c.items).unwrap_or_default(), Some(err))
                        }
                    }
                })
                .buffer_unordered(4)
                .collect()
                .await;

            for (batch, err) in fetched {
                if let Some(e) = err {
                    errors.push(e);
                }
                for item in batch {
                    let id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    if id.is_empty() || !seen.insert(id) {
                        continue;
                    }
                    merged.push(item);
                }
            }

            let (lib_ids, lib_titles) = self.library_matcher().await;
            for item in &mut merged {
                let acq = item
                    .get("acquireId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let t = norm_text(item.get("title").and_then(Value::as_str).unwrap_or(""));
                let in_lib = (!acq.is_empty() && lib_ids.contains(&acq))
                    || (!t.is_empty() && lib_titles.contains(&t));
                item["inLibrary"] = Value::Bool(in_lib);
            }
            merged.sort_by(|a, b| {
                let pa = a.get("publishedAt").and_then(Value::as_u64).unwrap_or(0);
                let pb = b.get("publishedAt").and_then(Value::as_u64).unwrap_or(0);
                pb.cmp(&pa).then_with(|| {
                    let ta = a.get("title").and_then(Value::as_str).unwrap_or("");
                    let tb = b.get("title").and_then(Value::as_str).unwrap_or("");
                    ta.cmp(tb)
                })
            });
            merged.truncate(cap);

            let creators_json = self.lock_state().list_hydrated();
            Ok(json!({
                "creators": creators_json,
                "items": merged,
                "errors": errors,
                "updatedAt": t_now,
            }))
        })
    }

    fn browse<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let query = truncate_chars(
                payload
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
                200,
            );
            if query.is_empty() {
                return Err(HttpError::new(400, "query is required"));
            }
            let picked: Vec<String> = payload
                .get("sources")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(|s| s.trim().to_ascii_lowercase())
                        .filter(|s| DISCOVER_SOURCES.contains(&s.as_str()))
                        .collect()
                })
                .unwrap_or_default();
            let active_sources: Vec<String> = if picked.is_empty() {
                DISCOVER_SOURCES.iter().map(|s| (*s).to_owned()).collect()
            } else {
                picked
            };
            let limit = payload
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(12)
                .clamp(1, 20);
            let use_yt_direct = active_sources.iter().any(|s| s == "youtube");
            let want_rumble = active_sources.iter().any(|s| s == "rumble");
            let mirror_sources: Vec<String> = active_sources
                .iter()
                .filter(|s| s.as_str() == "soundcloud")
                .cloned()
                .collect();
            let mirror = (self.get_mirror)();
            if !mirror_sources.is_empty()
                && active_sources.len() == mirror_sources.len()
                && mirror.is_none()
            {
                return Err(HttpError::new(
                    503,
                    "Source search is not available on this device",
                ));
            }

            let want_odysee = active_sources.iter().any(|s| s == "odysee");
            let want_peertube = active_sources.iter().any(|s| s == "peertube");

            let yt_direct_fut = async {
                if !use_yt_direct {
                    return (Vec::new(), Vec::new(), Vec::new());
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                match search_youtube_innertube(
                    &query,
                    limit as usize,
                    DEFAULT_YT_API_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                {
                    Ok(res) => (res.creators, res.items, Vec::new()),
                    Err(err) => {
                        if let Some(m) = mirror.as_ref() {
                            let fb_req = json!({
                                "query": query,
                                "sources": ["youtube"],
                                "limit": limit,
                            });
                            if let Ok(fb) = m.search_sources(fb_req, None).await
                                && !fb.results.is_empty()
                            {
                                return (Vec::new(), fb.results, Vec::new());
                            }
                        }
                        (
                            Vec::new(),
                            Vec::new(),
                            vec![json!({
                                "source": "youtube",
                                "status": err.status(),
                                "message": truncate_chars(err.message(), 200),
                            })],
                        )
                    }
                }
            };

            let mirror_fut = async {
                let Some(m) = mirror.as_ref() else {
                    return (Vec::new(), Vec::new());
                };
                if mirror_sources.is_empty() {
                    return (Vec::new(), Vec::new());
                }
                let search_req = json!({
                    "query": query,
                    "sources": mirror_sources,
                    "limit": limit,
                });
                match m.search_sources(search_req, None).await {
                    Ok(res) => {
                        let errs: Vec<Value> = res
                            .summary
                            .errors
                            .into_iter()
                            .filter_map(|e| serde_json::to_value(e).ok())
                            .map(|mut e| {
                                let is_rmb =
                                    e.get("source").and_then(Value::as_str) == Some("rumble");
                                let has_403 = e
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .is_some_and(|m| m.contains("403"));
                                if is_rmb && has_403 {
                                    e["message"] = Value::String(RUMBLE_CHALLENGE_ERROR.to_owned());
                                }
                                e
                            })
                            .collect();
                        let rows = res
                            .results
                            .into_iter()
                            .filter(|row| {
                                let s = row.get("source").and_then(Value::as_str).unwrap_or("");
                                let u = row.get("url").and_then(Value::as_str).unwrap_or("");
                                DISCOVER_SOURCES.contains(&s) && !u.is_empty()
                            })
                            .collect();
                        (rows, errs)
                    }
                    Err(err) => (
                        Vec::new(),
                        vec![json!({
                            "source": "mirror",
                            "message": truncate_chars(&err.message, 200),
                        })],
                    ),
                }
            };

            let odysee_fut = async {
                if !want_odysee {
                    return (Vec::new(), Vec::new());
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                match search_odysee(
                    &query,
                    limit as usize,
                    DEFAULT_ODYSEE_SEARCH_BASE,
                    DEFAULT_ODYSEE_API_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                {
                    Ok(rows) => (rows, Vec::new()),
                    Err(err) => (
                        Vec::new(),
                        vec![json!({
                            "source": "odysee",
                            "status": err.status(),
                            "message": truncate_chars(err.message(), 200),
                        })],
                    ),
                }
            };

            let peertube_fut = async {
                if !want_peertube {
                    return (Vec::new(), Vec::new());
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                match search_peertube(
                    &query,
                    limit as usize,
                    DEFAULT_SEPIA_SEARCH_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                {
                    Ok(rows) => (rows, Vec::new()),
                    Err(err) => (
                        Vec::new(),
                        vec![json!({
                            "source": "peertube",
                            "status": err.status(),
                            "message": truncate_chars(err.message(), 200),
                        })],
                    ),
                }
            };

            let rumble_direct_fut = async {
                if !want_rumble {
                    return (Vec::new(), Vec::new());
                }
                let search_url = format!(
                    "https://rumble.com/search/video?q={}",
                    percent_encode(&query)
                );
                match ubit_info(
                    &self.ubit_bin,
                    &search_url,
                    &self.ubit_config_dir,
                    Duration::from_secs(15),
                )
                .await
                {
                    Ok(info) => {
                        let entries = info
                            .get("entries")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        let mut state = self.lock_state();
                        let mut rows = Vec::new();
                        for entry in entries.into_iter().take(limit as usize) {
                            let rmb_id = entry
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_ascii_lowercase();
                            let url = entry
                                .get("url")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_owned();
                            if rmb_id.is_empty() || url.is_empty() {
                                continue;
                            }
                            let title = truncate_chars(
                                entry
                                    .get("title")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or(&rmb_id),
                                300,
                            );
                            let creator_name = truncate_chars(
                                entry
                                    .get("author")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or("Rumble"),
                                120,
                            );
                            let thumb = entry
                                .get("thumbnail")
                                .and_then(Value::as_str)
                                .map(|u| state.register_thumb(u))
                                .unwrap_or_default();
                            let duration = entry
                                .get("duration")
                                .and_then(Value::as_f64)
                                .filter(|d| d.is_finite() && *d > 0.0)
                                .map(|d| json!(d.round() as u64))
                                .unwrap_or(Value::Null);
                            let published_at = entry
                                .get("uploadDate")
                                .and_then(Value::as_str)
                                .and_then(parse_iso_timestamp_ms)
                                .unwrap_or(0);
                            let acq = acquire_id_for("rumble", &url);
                            rows.push(json!({
                                "id": format!("rumble:{rmb_id}"),
                                "source": "rumble",
                                "kind": "video",
                                "itemId": rmb_id,
                                "title": title,
                                "creatorId": "",
                                "creatorName": creator_name,
                                "creatorUrl": "",
                                "url": url,
                                "thumbnail": thumb,
                                "duration": duration,
                                "publishedAt": published_at,
                                "acquireId": acq,
                                "audioOnly": false,
                                "music": Value::Null,
                                "inLibrary": false,
                            }));
                        }
                        (rows, Vec::new())
                    }
                    Err(err) => {
                        if let Some(m) = mirror.as_ref() {
                            let fb_req = json!({
                                "query": query,
                                "sources": ["rumble"],
                                "limit": limit,
                            });
                            if let Ok(fb) = m.search_sources(fb_req, None).await
                                && !fb.results.is_empty()
                            {
                                return (fb.results, Vec::new());
                            }
                        }
                        (
                            Vec::new(),
                            vec![json!({
                                "source": "rumble",
                                "status": err.status().unwrap_or(502),
                                "message": truncate_chars(err.message(), 200),
                            })],
                        )
                    }
                }
            };

            let rumble_creators_fut = async {
                if !want_rumble {
                    return Vec::new();
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                search_rumble_creators_via_ubit(
                    &query,
                    RumbleCreatorSearchOptions {
                        site_origin: DEFAULT_RUMBLE_SITE,
                        ubit_bin: &self.ubit_bin,
                        ubit_config_dir: &self.ubit_config_dir,
                        allow_private: self.allow_private_urls,
                        limit: 8,
                    },
                    &reg,
                )
                .await
            };

            let odysee_creators_fut = async {
                if !want_odysee {
                    return Vec::new();
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                search_odysee_creators(
                    &query,
                    6,
                    DEFAULT_ODYSEE_SEARCH_BASE,
                    DEFAULT_ODYSEE_API_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                .unwrap_or_default()
            };

            let peertube_creators_fut = async {
                if !want_peertube {
                    return Vec::new();
                }
                let reg = |u: &str| self.lock_state().register_thumb(u);
                search_peertube_creators(
                    &query,
                    6,
                    DEFAULT_SEPIA_CHANNEL_SEARCH_BASE,
                    self.allow_private_urls,
                    &reg,
                )
                .await
                .unwrap_or_default()
            };

            let (
                (direct_creators, yt_rows, yt_errs),
                (rmb_rows, rmb_errs),
                (m_rows, m_errs),
                (o_rows, o_errs),
                (p_rows, p_errs),
                rmb_creators,
                odysee_creators,
                peertube_creators,
            ) = tokio::join!(
                yt_direct_fut,
                rumble_direct_fut,
                mirror_fut,
                odysee_fut,
                peertube_fut,
                rumble_creators_fut,
                odysee_creators_fut,
                peertube_creators_fut
            );

            let mut errors = Vec::new();
            errors.extend(yt_errs);
            errors.extend(rmb_errs);
            errors.extend(m_errs);
            errors.extend(o_errs);
            errors.extend(p_errs);

            let (lib_ids, lib_titles) = self.library_matcher().await;
            let (followed_urls, followed_names): (HashSet<String>, HashSet<String>) = {
                let state = self.lock_state();
                let urls = state
                    .creators
                    .iter()
                    .map(|c| c.url.to_ascii_lowercase())
                    .collect();
                let names = state
                    .creators
                    .iter()
                    .map(|c| format!("{}:{}", c.source, norm_text(&c.name)))
                    .collect();
                (urls, names)
            };

            let mut items = Vec::new();
            let mut seen_items: HashSet<String> = HashSet::new();
            let mut creators_out: Vec<Value> = Vec::new();
            let mut seen_creators: HashSet<String> = HashSet::new();
            let mut seen_creator_names: HashSet<String> = HashSet::new();

            for mut ch in rmb_creators
                .into_iter()
                .chain(direct_creators)
                .chain(odysee_creators)
                .chain(peertube_creators)
            {
                let source = ch.get("source").and_then(Value::as_str).unwrap_or("");
                let name = ch.get("name").and_then(Value::as_str).unwrap_or("");
                let cid = ch.get("channelId").and_then(Value::as_str).unwrap_or("");
                let url = ch.get("url").and_then(Value::as_str).unwrap_or("");
                let name_key = format!("{source}:{}", norm_text(name));
                let dedup_key = if !cid.is_empty() {
                    format!("{source}:{}", cid.to_ascii_lowercase())
                } else {
                    name_key.clone()
                };
                if creators_out.len() < 24 && seen_creators.insert(dedup_key) {
                    seen_creator_names.insert(name_key.clone());
                    let followed = followed_urls.contains(&url.to_ascii_lowercase())
                        || followed_names.contains(&name_key);
                    ch["followed"] = Value::Bool(followed);
                    creators_out.push(ch);
                }
            }

            for mut row in yt_rows
                .into_iter()
                .chain(rmb_rows)
                .chain(m_rows)
                .chain(o_rows)
                .chain(p_rows)
            {
                let item = if row
                    .get("itemId")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                    && row
                        .get("acquireId")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                {
                    let acq = row
                        .get("acquireId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    let title = row.get("title").and_then(Value::as_str).unwrap_or("");
                    let in_lib = lib_ids.contains(&acq) || lib_titles.contains(&norm_text(title));
                    row["inLibrary"] = Value::Bool(in_lib);
                    row
                } else {
                    let source = row
                        .get("source")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let url = row
                        .get("url")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    if !DISCOVER_SOURCES.contains(&source.as_str()) || url.is_empty() {
                        continue;
                    }
                    let item_id = row
                        .get("videoId")
                        .or_else(|| row.get("trackId"))
                        .or_else(|| row.get("rumbleId"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .unwrap_or_else(|| {
                            let h = sha256_hex(&url);
                            h.get(..12).unwrap_or(&h).to_owned()
                        });
                    let title = truncate_chars(
                        row.get("title")
                            .and_then(Value::as_str)
                            .unwrap_or(&item_id)
                            .trim(),
                        300,
                    );
                    let is_audio = source == "soundcloud";
                    let mut creator_name = truncate_chars(
                        row.get("artist")
                            .or_else(|| row.get("channel"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim(),
                        120,
                    );
                    let mut creator_url = String::new();
                    if source == "soundcloud" {
                        if let Ok(parsed) = Url::parse(&url)
                            && let Some(seg) = parsed.path().split('/').find(|s| !s.is_empty())
                        {
                            creator_url = format!("https://soundcloud.com/{seg}");
                            if creator_name.is_empty() {
                                creator_name = seg.to_owned();
                            }
                        }
                    } else if source == "youtube" {
                        creator_url = url.clone();
                    }
                    if creator_name.is_empty() {
                        creator_name = match source.as_str() {
                            "youtube" => "YouTube".to_owned(),
                            "soundcloud" => "SoundCloud".to_owned(),
                            "odysee" => "Odysee".to_owned(),
                            "peertube" => "PeerTube".to_owned(),
                            _ => "Rumble".to_owned(),
                        };
                    }
                    let creator_id = if creator_url.is_empty() {
                        String::new()
                    } else {
                        let h = sha256_hex(&creator_url);
                        format!("{source}:{}", h.get(..12).unwrap_or(&h))
                    };
                    let acq = acquire_id_for(&source, &url);
                    let in_lib = lib_ids.contains(&acq.to_ascii_lowercase())
                        || lib_titles.contains(&norm_text(&title));
                    let raw_thumb = row
                        .get("thumbnail")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let thumb =
                        if raw_thumb.starts_with("http://") || raw_thumb.starts_with("https://") {
                            self.lock_state().register_thumb(raw_thumb)
                        } else {
                            raw_thumb.to_owned()
                        };
                    let music = if is_audio {
                        json!({ "title": title, "artist": creator_name })
                    } else {
                        Value::Null
                    };
                    json!({
                        "id": format!("{source}:{item_id}"),
                        "source": source,
                        "kind": if is_audio { "audio" } else { "video" },
                        "itemId": item_id,
                        "title": title,
                        "creatorId": creator_id,
                        "creatorName": creator_name,
                        "creatorUrl": creator_url,
                        "url": url,
                        "thumbnail": thumb,
                        "duration": row.get("length").cloned().unwrap_or(Value::Null),
                        "publishedAt": 0,
                        "acquireId": acq,
                        "audioOnly": is_audio,
                        "music": music,
                        "inLibrary": in_lib,
                    })
                };

                let item_id_key = item
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                if item_id_key.is_empty() || !seen_items.insert(item_id_key) {
                    continue;
                }

                let source = item.get("source").and_then(Value::as_str).unwrap_or("");
                let creator_name = item
                    .get("creatorName")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let creator_url = item.get("creatorUrl").and_then(Value::as_str).unwrap_or("");
                let creator_id = item.get("creatorId").and_then(Value::as_str).unwrap_or("");
                let thumb = item.get("thumbnail").and_then(Value::as_str).unwrap_or("");
                let c_key = format!("{source}:{}", norm_text(creator_name));
                if !creator_url.is_empty()
                    && !matches!(creator_name, "YouTube" | "Rumble" | "Odysee" | "PeerTube")
                    && creators_out.len() < 24
                    && seen_creator_names.insert(c_key.clone())
                {
                    let followed = followed_urls.contains(&creator_url.to_ascii_lowercase())
                        || followed_names.contains(&c_key);
                    creators_out.push(json!({
                        "id": creator_id,
                        "source": source,
                        "handle": "",
                        "name": creator_name,
                        "url": creator_url,
                        "channelId": "",
                        "avatar": thumb,
                        "followedAt": 0,
                        "followed": followed,
                    }));
                }

                items.push(item);
            }

            Ok(json!({
                "query": query,
                "sources": active_sources,
                "creators": creators_out,
                "items": items,
                "errors": errors,
            }))
        })
    }

    fn thumb<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Option<Picture>, HttpError>> {
        Box::pin(async move {
            if !is_thumb_token(token) {
                return Ok(None);
            }
            if let Some(cached) = self.lock_state().cached_thumb(token) {
                return Ok(Some(cached));
            }
            let Some((url, is_sheet)) = self.lock_state().thumb_url_entry(token) else {
                return Ok(None);
            };
            let is_sheet = is_sheet || self.video.is_storyboard_sheet_token(token);
            let mut reply = None;
            for attempt in 0..2 {
                match send_bytes(
                    &url,
                    SendOptions {
                        method: Method::GET,
                        headers: vec![
                            ("user-agent".to_owned(), BROWSER_UA.to_owned()),
                            ("accept".to_owned(), THUMB_ACCEPT.to_owned()),
                        ],
                        timeout: THUMB_TIMEOUT,
                        max_bytes: Some(THUMB_MAX_BYTES as u64),
                        redirects: 3,
                        allow_private: self.allow_private_urls,
                    },
                )
                .await
                {
                    Ok(r) if r.status == 200 => {
                        reply = Some(r);
                        break;
                    }
                    Ok(r) if attempt == 0 && (r.status == 429 || r.status >= 500) => {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    Ok(_) => break,
                    Err(_) if attempt == 0 => {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    Err(_) => break,
                }
            }
            let Some(reply) = reply else {
                return Ok(None);
            };
            if reply.body.is_empty() || reply.body.len() > THUMB_MAX_BYTES {
                return Ok(None);
            }
            let Some(mime) = resolve_image_mime(reply.header("content-type"), &reply.body) else {
                return Ok(None);
            };
            let pic = Picture {
                content_type: mime,
                bytes: Bytes::from(reply.body),
            };
            self.lock_state()
                .insert_thumb(token.to_owned(), pic.clone(), is_sheet);
            Ok(Some(pic))
        })
    }

    fn is_storyboard_sheet_token(&self, token: &str) -> bool {
        self.lock_state().is_storyboard_sheet_token(token)
            || self.video.is_storyboard_sheet_token(token)
    }

    fn watch<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let res = self.video.watch(payload, self).await?;
            self.backfill_creator_avatar(&res);
            Ok(res)
        })
    }

    fn resolve_audio<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { crate::discover_audio::resolve_audio(&self.video, payload).await })
    }

    fn channel<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let res = self.video.channel(payload, self).await?;
            self.backfill_creator_avatar(&res);
            Ok(res)
        })
    }

    fn stream<'a>(
        &'a self,
        method: &'a Method,
        token: &'a str,
        range: Option<&'a str>,
    ) -> BoxFuture<'a, StreamProxyResponse> {
        Box::pin(async move { self.video.serve_stream(method, token, range).await })
    }

    fn subtitle<'a>(
        &'a self,
        method: &'a Method,
        token: &'a str,
    ) -> BoxFuture<'a, StreamProxyResponse> {
        Box::pin(async move { self.video.serve_subtitle(method, token).await })
    }

    fn describe_stream_token(&self, token: &str) -> Option<StreamTokenMetadata> {
        self.video.describe_stream_token(token)
    }
}

struct DetectedInput {
    source: &'static str,
    url: String,
    channel_id: String,
    handle: String,
}

fn detect_source_from_input(raw: &str) -> Option<DetectedInput> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('@') && !trimmed.chars().any(char::is_whitespace) {
        return Some(DetectedInput {
            source: "youtube",
            url: format!("https://www.youtube.com/{trimmed}"),
            channel_id: String::new(),
            handle: trimmed.to_owned(),
        });
    }
    if is_yt_channel_id(trimmed) {
        return Some(DetectedInput {
            source: "youtube",
            url: format!("https://www.youtube.com/channel/{trimmed}"),
            channel_id: trimmed.to_owned(),
            handle: String::new(),
        });
    }
    let parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let host = host.strip_prefix("www.").unwrap_or(&host);
    let host = host.strip_prefix("m.").unwrap_or(host);
    let source = match host {
        "youtube.com" | "youtu.be" | "music.youtube.com" => "youtube",
        "soundcloud.com" | "on.soundcloud.com" => "soundcloud",
        "rumble.com" => "rumble",
        "odysee.com" | "lbry.tv" => "odysee",
        _ if parse_peertube_channel_path(parsed.path()).is_some()
            || parse_peertube_video_path(parsed.path()).is_some() =>
        {
            "peertube"
        }
        _ => return None,
    };
    Some(DetectedInput {
        source,
        url: parsed.as_str().to_owned(),
        channel_id: String::new(),
        handle: String::new(),
    })
}

fn parse_youtube_feed_xml(
    xml: &str,
    creator: Option<&SavedCreator>,
    mut thumb_out: Option<&mut Vec<(usize, String)>>,
) -> (String, Vec<Value>) {
    let head = xml.split("<entry").next().unwrap_or("");
    let feed_title = xml_tag(head, "title");
    let mut items = Vec::new();
    let mut seen = HashSet::new();

    for part in xml.split("<entry").skip(1) {
        let Some(gt) = part.find('>') else {
            continue;
        };
        let Some(after) = part.get(gt + 1..) else {
            continue;
        };
        let entry = after.split("</entry>").next().unwrap_or(after);
        let video_id = xml_tag(entry, "yt:videoId");
        if !is_yt_video_id(&video_id) || !seen.insert(video_id.clone()) {
            continue;
        }
        let media_title = xml_tag(entry, "media:title");
        let title_raw = if !media_title.is_empty() {
            media_title
        } else {
            let t = xml_tag(entry, "title");
            if t.is_empty() { video_id.clone() } else { t }
        };
        let title = truncate_chars(&title_raw, 300);
        let author_tag = xml_tag(entry, "name");
        let author = if !author_tag.is_empty() {
            author_tag
        } else if let Some(c) = creator {
            c.name.clone()
        } else if !feed_title.is_empty() {
            feed_title.clone()
        } else {
            "YouTube creator".to_owned()
        };
        let pub_raw = {
            let p = xml_tag(entry, "published");
            if !p.is_empty() {
                p
            } else {
                xml_tag(entry, "updated")
            }
        };
        let pub_ms = parse_iso_timestamp_ms(&pub_raw).unwrap_or(0);
        let url = format!("https://www.youtube.com/watch?v={video_id}");
        let raw_thumb = {
            let attr = xml_attr(entry, "media:thumbnail", "url");
            if !attr.is_empty() {
                attr
            } else {
                format!("https://i.ytimg.com/vi/{video_id}/hqdefault.jpg")
            }
        };
        let chan_id = {
            let tag = xml_tag(entry, "yt:channelId");
            if !tag.is_empty() {
                tag
            } else {
                creator.map(|c| c.channel_id.clone()).unwrap_or_default()
            }
        };
        let creator_id = creator.map(|c| c.id.clone()).unwrap_or_else(|| {
            if chan_id.is_empty() {
                String::new()
            } else {
                format!("youtube:{chan_id}")
            }
        });
        let creator_url = creator.map(|c| c.url.clone()).unwrap_or_else(|| {
            if chan_id.is_empty() {
                String::new()
            } else {
                format!("https://www.youtube.com/channel/{chan_id}")
            }
        });
        let idx = items.len();
        if let Some(out) = thumb_out.as_mut() {
            out.push((idx, raw_thumb));
        }
        let acq = acquire_id_for("youtube", &url);
        items.push(json!({
            "id": format!("youtube:{video_id}"),
            "source": "youtube",
            "kind": "video",
            "itemId": video_id,
            "title": title,
            "creatorId": creator_id,
            "creatorName": truncate_chars(&author, 120),
            "creatorUrl": creator_url,
            "url": url,
            "thumbnail": "",
            "duration": Value::Null,
            "publishedAt": pub_ms,
            "acquireId": acq,
            "audioOnly": false,
            "music": Value::Null,
            "inLibrary": false,
        }));
    }
    (feed_title, items)
}

fn extract_youtube_channel_id(html: &str, is_watch: bool) -> Option<String> {
    if !is_watch {
        if let Some(cid) = find_uc_after(html, "youtube.com/channel/") {
            return Some(cid);
        }
        if let Some(cid) = find_uc_after(html, "\"externalId\":\"") {
            return Some(cid);
        }
    }
    if let Some(pos) = html.find("\"videoDetails\"")
        && let Some(slice) = html.get(pos..html.len().min(pos + 2400))
        && let Some(cid) = find_uc_after(slice, "\"channelId\":\"")
    {
        return Some(cid);
    }
    find_uc_after(html, "\"channelId\":\"").or_else(|| find_uc_after(html, "\"browseId\":\""))
}

fn extract_video_details_author(html: &str) -> Option<String> {
    let pos = html.find("\"videoDetails\"")?;
    let slice = html.get(pos..html.len().min(pos + 2400))?;
    let key = "\"author\":\"";
    let start = slice.find(key)? + key.len();
    let rest = slice.get(start..)?;
    let end = rest.find('"')?;
    let raw = rest.get(..end)?.trim();
    (!raw.is_empty()).then(|| raw.to_owned())
}

fn find_uc_after(haystack: &str, needle: &str) -> Option<String> {
    let mut cur = 0;
    while let Some(rel) = haystack.get(cur..).and_then(|s| s.find(needle)) {
        let start = cur + rel + needle.len();
        if let Some(candidate) = haystack.get(start..start + 24)
            && is_yt_channel_id(candidate)
        {
            return Some(candidate.to_owned());
        }
        cur = start;
    }
    None
}

fn meta_content(html: &str, prop: &str) -> Option<String> {
    let low = html.to_ascii_lowercase();
    let needle = format!("\"{}\"", prop.to_ascii_lowercase());
    let mut cur = 0;
    while let Some(rel) = low.get(cur..).and_then(|s| s.find(&needle)) {
        let pos = cur + rel;
        cur = pos + needle.len();
        let Some(tag_start) = low.get(..pos).and_then(|s| s.rfind("<meta")) else {
            continue;
        };
        let Some(tag_end_rel) = low.get(pos..).and_then(|s| s.find('>')) else {
            continue;
        };
        let Some(tag) = html.get(tag_start..pos + tag_end_rel + 1) else {
            continue;
        };
        if let Some(val) = attr_value(tag, "content")
            && !val.is_empty()
        {
            return Some(decode_entities(&val));
        }
    }
    None
}

fn attr_value(tag: &str, name: &str) -> Option<String> {
    let low = tag.to_ascii_lowercase();
    let needle = format!("{}=", name.to_ascii_lowercase());
    let rel = low.find(&needle)?;
    let rest = tag.get(rel + needle.len()..)?;
    let quote = rest.as_bytes().first().copied()?;
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let inner = rest.get(1..)?;
    let end = inner.find(quote as char)?;
    inner.get(..end).map(|s| s.trim().to_owned())
}

fn xml_tag(block: &str, tag: &str) -> String {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let Some(start) = block.find(&open) else {
        return String::new();
    };
    let Some(after_open) = block.get(start + open.len()..) else {
        return String::new();
    };
    let Some(gt) = after_open.find('>') else {
        return String::new();
    };
    let Some(rest) = after_open.get(gt + 1..) else {
        return String::new();
    };
    let Some(end) = rest.find(&close) else {
        return String::new();
    };
    decode_entities(rest.get(..end).unwrap_or(""))
        .trim()
        .to_owned()
}

fn xml_attr(block: &str, tag: &str, attr: &str) -> String {
    let open = format!("<{tag}");
    let Some(start) = block.find(&open) else {
        return String::new();
    };
    let Some(rest) = block.get(start..) else {
        return String::new();
    };
    let Some(gt) = rest.find('>') else {
        return String::new();
    };
    let Some(slice) = rest.get(..gt + 1) else {
        return String::new();
    };
    attr_value(slice, attr)
        .map(|s| decode_entities(&s))
        .unwrap_or_default()
}

fn decode_entities(raw: &str) -> String {
    let cleaned = raw
        .strip_prefix("<![CDATA[")
        .and_then(|s| s.strip_suffix("]]>"))
        .unwrap_or(raw);
    cleaned
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
}

fn extract_sc_scripts(html: &str, site_base: &str) -> Vec<String> {
    let Ok(base) = Url::parse(site_base) else {
        return Vec::new();
    };
    let low = html.to_ascii_lowercase();
    let mut urls = Vec::new();
    let mut seen = HashSet::new();
    let mut cur = 0;
    while let Some(rel) = low.get(cur..).and_then(|s| s.find("<script")) {
        let start = cur + rel;
        let Some(end_rel) = low.get(start..).and_then(|s| s.find('>')) else {
            break;
        };
        cur = start + end_rel + 1;
        let Some(tag) = html.get(start..cur) else {
            continue;
        };
        let Some(src) = attr_value(tag, "src") else {
            continue;
        };
        let Ok(resolved) = base.join(&src) else {
            continue;
        };
        let href = resolved.as_str();
        let low_href = href.to_ascii_lowercase();
        if (low_href.contains("sndcdn.com/assets/") || low_href.contains("/assets/"))
            && low_href.contains(".js")
            && seen.insert(href.to_owned())
        {
            urls.push(href.to_owned());
        }
    }
    urls
}

fn sc_artwork(raw: &str) -> String {
    let trimmed = raw.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return String::new();
    }
    if trimmed.to_ascii_lowercase().contains("sndcdn.com") {
        for ext in [".jpg", ".jpeg", ".png", ".webp"] {
            let suffix = format!("-large{ext}");
            if let Some(stem) = trimmed.strip_suffix(&suffix) {
                return format!("{stem}-t300x300{ext}");
            }
        }
    }
    trimmed.to_owned()
}

fn load_saved(file: &Path) -> Vec<SavedCreator> {
    read_saved(file).unwrap_or_default()
}

/// The saved follow list: empty when there is none, `None` (logged) when it cannot be read.
fn read_saved(file: &Path) -> Option<Vec<SavedCreator>> {
    let creators = load_json_state(file, Vec::new, |bytes| {
        if !bytes.trim_ascii_start().starts_with(b"{") {
            return Err("Expected a creator list object".to_owned());
        }
        serde_json::from_slice::<SavedFile>(bytes)
            .map(|file| file.creators)
            .map_err(|err| err.to_string())
    })
    .inspect_err(|err| eprintln!("discover.json load failed: {}", err.message()))
    .ok()?;
    Some(
        creators
            .into_iter()
            .filter(|c| {
                DISCOVER_SOURCES.contains(&c.source.as_str())
                    && !c.id.is_empty()
                    && !c.url.is_empty()
            })
            .collect(),
    )
}

fn acquire_id_for(source: &str, url: &str) -> String {
    let hex = sha256_hex(url);
    if source == "soundcloud" {
        format!("sc:{}:s01e01", hex.get(..12).unwrap_or(&hex))
    } else {
        format!("clip:{}", hex.get(..16).unwrap_or(&hex))
    }
}

fn sha256_hex(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn is_yt_channel_id(s: &str) -> bool {
    s.len() == 24
        && s.starts_with("UC")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_yt_video_id(s: &str) -> bool {
    s.len() == 11
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_thumb_token(s: &str) -> bool {
    s.len() == 20 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn norm_text(s: &str) -> String {
    let mut out = String::new();
    let mut prev_space = true;
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_space = false;
        } else if !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }
    out.trim().to_owned()
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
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

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Minimal ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ` or `+00:00`) parser -> epoch ms.
fn parse_iso_timestamp_ms(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.len() >= 19 && s.as_bytes().get(4) == Some(&b'-') && s.as_bytes().get(7) == Some(&b'-') {
        let y: i64 = s.get(0..4)?.parse().ok()?;
        let m: i64 = s.get(5..7)?.parse().ok()?;
        let d: i64 = s.get(8..10)?.parse().ok()?;
        let hh: i64 = s.get(11..13)?.parse().ok()?;
        let mm: i64 = s.get(14..16)?.parse().ok()?;
        let ss: i64 = s.get(17..19)?.parse().ok()?;
        if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 60 {
            return None;
        }
        let days = days_from_civil(y, m, d);
        let secs = days * 86_400 + hh * 3_600 + mm * 60 + ss;
        return u64::try_from(secs).ok().map(|v| v * 1000);
    }
    if s.len() >= 10 && s.as_bytes().get(4) == Some(&b'-') && s.as_bytes().get(7) == Some(&b'-') {
        let y: i64 = s.get(0..4)?.parse().ok()?;
        let m: i64 = s.get(5..7)?.parse().ok()?;
        let d: i64 = s.get(8..10)?.parse().ok()?;
        if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
            return None;
        }
        let secs = days_from_civil(y, m, d) * 86_400;
        return u64::try_from(secs).ok().map(|v| v * 1000);
    }
    if s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()) {
        let y: i64 = s.get(0..4)?.parse().ok()?;
        let m: i64 = s.get(4..6)?.parse().ok()?;
        let d: i64 = s.get(6..8)?.parse().ok()?;
        if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
            return None;
        }
        let secs = days_from_civil(y, m, d) * 86_400;
        return u64::try_from(secs).ok().map(|v| v * 1000);
    }
    None
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = m + if m > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_atom_xml_parses_entries() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns:yt="http://www.youtube.com/xml/schemas/2015" xmlns:media="http://search.yahoo.com/mrss/">
  <title>Lofi Girl</title>
  <entry>
    <yt:videoId>nx32Ue0AAA0</yt:videoId>
    <yt:channelId>UCSJ4gkVC6NrvII8umztf0Ow</yt:channelId>
    <title>rain &amp; chill</title>
    <author><name>Lofi Girl</name></author>
    <published>2026-11-18T19:00:10+00:00</published>
    <media:group><media:thumbnail url="https://i3.ytimg.com/vi/nx32Ue0AAA0/hqdefault.jpg"/></media:group>
  </entry>
</feed>"#;
        let mut thumbs = Vec::new();
        let (title, items) = parse_youtube_feed_xml(xml, None, Some(&mut thumbs));
        assert_eq!(title, "Lofi Girl");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["id"], "youtube:nx32Ue0AAA0");
        assert_eq!(items[0]["title"], "rain & chill");
        assert_eq!(items[0]["audioOnly"], false);
        assert!(items[0]["publishedAt"].as_u64().unwrap_or(0) > 1_700_000_000_000);
        assert_eq!(thumbs.len(), 1);
    }

    #[test]
    fn youtube_handle_prefers_canonical_channel_id() {
        let html = r#"<link rel="canonical" href="https://www.youtube.com/channel/UCSJ4gkVC6NrvII8umztf0Ow">
            {"channelId":"UCWRONG00000000000000000","externalId":"UCSJ4gkVC6NrvII8umztf0Ow"}"#;
        assert_eq!(
            extract_youtube_channel_id(html, false).as_deref(),
            Some("UCSJ4gkVC6NrvII8umztf0Ow")
        );
    }

    /// `creator(n)` in app `test/discover-follow-cap-retention.test.js`.
    fn saved_creator(n: u32) -> Value {
        let channel_id = format!("UC{n:022}");
        json!({
            "id": format!("youtube:{channel_id}"),
            "source": "youtube",
            "name": format!("Creator {n}"),
            "url": format!("https://www.youtube.com/channel/{channel_id}"),
            "channelId": channel_id,
            "avatarUrl": "",
            "followedAt": 1_000 + n,
        })
    }

    fn write_follows(dir: &Path, creators: Vec<Value>) {
        std::fs::write(
            dir.join("discover.json"),
            json!({ "version": 1, "creators": creators }).to_string(),
        )
        .expect("write discover.json");
    }

    fn listed_ids(host: &DiscoverHost) -> Vec<String> {
        let mut ids: Vec<String> = host.list_creators()["creators"]
            .as_array()
            .expect("creators")
            .iter()
            .filter_map(|c| c["id"].as_str().map(str::to_owned))
            .collect();
        ids.sort();
        ids
    }

    /// App #842 (`test/discover-follow-cap-retention.test.js`): a saved list past the follow cap
    /// keeps every follow through a load and a restart; the cap holds only for a new follow.
    #[test]
    fn a_saved_list_past_the_follow_cap_keeps_every_follow() {
        let dir = tempfile::tempdir().expect("tempdir");
        let creators: Vec<Value> = (0..200).chain([500]).map(saved_creator).collect();
        let mut expected: Vec<String> = creators
            .iter()
            .map(|c| c["id"].as_str().expect("id").to_owned())
            .collect();
        expected.sort();
        write_follows(dir.path(), creators);

        let host = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        assert_eq!(
            listed_ids(&host),
            expected,
            "every follow stays in the loaded list"
        );
        let rt = tokio::runtime::Runtime::new().expect("rt");
        assert!(
            rt.block_on(host.follow_creator(json!({
                "source": "youtube",
                "channelId": "UCSJ4gkVC6NrvII8umztf0Ow",
                "url": "https://www.youtube.com/channel/UCSJ4gkVC6NrvII8umztf0Ow",
                "name": "Lofi Girl"
            })))
            .is_err(),
            "a new follow past the cap is refused"
        );
        let reopened = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        assert_eq!(
            listed_ids(&reopened),
            expected,
            "every follow survives a restart"
        );
    }

    /// App #838 (`test/discover-upgrade-retention.test.js`): reclaim moves a legacy folder's
    /// follows into the current store; a creator followed in both keeps the current entry, and an
    /// import that would pass the follow cap moves nothing, so the folder stays.
    #[test]
    fn legacy_follows_import_keeps_newer_follows_and_the_cap() {
        let dir = tempfile::tempdir().expect("tempdir");
        let legacy = tempfile::tempdir().expect("legacy");
        let named = |n: u32, name: &str| {
            let mut creator = saved_creator(n);
            creator["name"] = json!(name);
            creator
        };
        write_follows(dir.path(), vec![named(1, "Newer A"), named(3, "Newer C")]);
        write_follows(
            legacy.path(),
            vec![named(1, "Legacy A"), named(2, "Legacy B")],
        );
        let host = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        assert!(host.import_legacy_follows(legacy.path()));

        let reopened = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        let names: std::collections::BTreeMap<String, String> =
            reopened.list_creators()["creators"]
                .as_array()
                .expect("creators")
                .iter()
                .map(|c| {
                    (
                        c["id"].as_str().unwrap_or_default().to_owned(),
                        c["name"].as_str().unwrap_or_default().to_owned(),
                    )
                })
                .collect();
        let id = |n: u32| saved_creator(n)["id"].as_str().expect("id").to_owned();
        assert_eq!(
            names,
            [
                (id(1), "Newer A".to_owned()),
                (id(2), "Legacy B".to_owned()),
                (id(3), "Newer C".to_owned()),
            ]
            .into_iter()
            .collect()
        );
        // The same folder again has nothing missing.
        assert!(reopened.import_legacy_follows(legacy.path()));

        let full = tempfile::tempdir().expect("full");
        write_follows(full.path(), (100..300).map(saved_creator).collect());
        assert!(
            !reopened.import_legacy_follows(full.path()),
            "an import past the follow cap moves nothing"
        );
        assert_eq!(listed_ids(&reopened).len(), 3);
    }

    #[test]
    fn discover_creators_persist_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let host = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        let rt = tokio::runtime::Runtime::new().expect("rt");
        let added = rt
            .block_on(host.follow_creator(json!({
                "source": "youtube",
                "channelId": "UCSJ4gkVC6NrvII8umztf0Ow",
                "url": "https://www.youtube.com/channel/UCSJ4gkVC6NrvII8umztf0Ow",
                "name": "Lofi Girl"
            })))
            .expect("follow");
        assert_eq!(added["creator"]["id"], "youtube:UCSJ4gkVC6NrvII8umztf0Ow");

        let reopened = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        let listed = reopened.list_creators();
        assert_eq!(listed["creators"].as_array().map(Vec::len), Some(1));
        let removed = reopened
            .unfollow_creator("youtube%3AUCSJ4gkVC6NrvII8umztf0Ow")
            .expect("unfollow");
        assert_eq!(removed["removed"], true);
        assert_eq!(removed["creators"].as_array().map(Vec::len), Some(0));
    }

    #[test]
    fn normalize_creator_avatar_url_keeps_only_external_http_urls() {
        assert_eq!(
            normalize_creator_avatar_url(" //yt3.ggpht.com/avatar=s88 "),
            "https://yt3.ggpht.com/avatar=s88"
        );
        assert_eq!(
            normalize_creator_avatar_url("https://img.example.test/av.jpg"),
            "https://img.example.test/av.jpg"
        );
        assert_eq!(
            normalize_creator_avatar_url("http://img.example.test/av.jpg"),
            "http://img.example.test/av.jpg"
        );
        assert_eq!(
            normalize_creator_avatar_url("/v1/discover/thumb/0123456789abcdef0123"),
            ""
        );
        for rejected in [
            "http://127.0.0.1:8174/v1/discover/thumb/0123456789abcdef0123",
            "http://127.1.2.3/avatar.jpg",
            "http://localhost:8174/avatar.jpg",
            "http://relay.localhost/avatar.jpg",
            "http://peartube.ipc/v1/discover/thumb/0123456789abcdef0123",
            "http://0.0.0.0/avatar.jpg",
            "http://[::1]:8174/avatar.jpg",
            "http://[::ffff:127.0.0.1]/avatar.jpg",
        ] {
            assert_eq!(normalize_creator_avatar_url(rejected), "", "{rejected}");
        }
        assert_eq!(normalize_creator_avatar_url("  "), "");
    }

    #[test]
    fn follow_creator_keeps_external_avatar_and_drops_proxy_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let host = DiscoverHost::open(dir.path(), false, Arc::new(|| None), Arc::new(|| None));
        let rt = tokio::runtime::Runtime::new().expect("rt");
        let added = rt
            .block_on(host.follow_creator(json!({
                "source": "youtube",
                "channelId": "UCSJ4gkVC6NrvII8umztf0Ow",
                "url": "https://www.youtube.com/channel/UCSJ4gkVC6NrvII8umztf0Ow",
                "name": "Lofi Girl",
                "avatarUrl": "//yt3.ggpht.com/avatar=s88"
            })))
            .expect("follow");
        assert_eq!(
            added["creator"]["avatarUrl"],
            "https://yt3.ggpht.com/avatar=s88"
        );
        assert!(
            added["creator"]["avatar"]
                .as_str()
                .unwrap_or("")
                .starts_with("/v1/discover/thumb/")
        );

        let dropped = rt
            .block_on(host.follow_creator(json!({
                "source": "youtube",
                "channelId": "UCWRONG00000000000000000",
                "url": "https://www.youtube.com/channel/UCWRONG00000000000000000",
                "name": "Other Channel",
                "avatarUrl": "/v1/discover/thumb/0123456789abcdef0123"
            })))
            .expect("follow");
        assert_eq!(dropped["creator"]["avatarUrl"], "");
        let listed = host.list_creators();
        let creators = listed["creators"].as_array().expect("creators");
        let lofi = creators
            .iter()
            .find(|c| c["id"] == "youtube:UCSJ4gkVC6NrvII8umztf0Ow")
            .expect("saved creator");
        assert_eq!(lofi["avatarUrl"], "https://yt3.ggpht.com/avatar=s88");
    }

    #[test]
    fn discover_sources_and_input_detection_include_odysee_and_peertube() {
        assert!(DISCOVER_SOURCES.contains(&"odysee"));
        assert!(DISCOVER_SOURCES.contains(&"peertube"));

        let ody = detect_source_from_input("https://odysee.com/@veritasium:f").expect("odysee");
        assert_eq!(ody.source, "odysee");

        let pt_ch = detect_source_from_input("https://tilvids.com/c/linux_channel").expect("pt ch");
        assert_eq!(pt_ch.source, "peertube");

        let pt_vid =
            detect_source_from_input("https://tilvids.com/w/abcd1234EFGH").expect("pt vid");
        assert_eq!(pt_vid.source, "peertube");
    }

    #[test]
    fn resolve_image_mime_normalizes_and_sniffs_magic_bytes() {
        let png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR";
        let jpg = b"\xff\xd8\xff\xe0\x00\x10JFIF";
        let webp = b"RIFF\x24\x00\x00\x00WEBPVP8 ";
        let gif = b"GIF89a\x01\x00\x01\x00";
        assert_eq!(
            resolve_image_mime(Some("image/jpg; charset=binary"), jpg).as_deref(),
            Some("image/jpeg")
        );
        assert_eq!(
            resolve_image_mime(Some("application/octet-stream"), png).as_deref(),
            Some("image/png")
        );
        assert_eq!(
            resolve_image_mime(None, webp).as_deref(),
            Some("image/webp")
        );
        assert_eq!(
            resolve_image_mime(Some("binary/octet-stream"), gif).as_deref(),
            Some("image/gif")
        );
        assert_eq!(
            resolve_image_mime(Some("text/html"), b"<html>not an image</html>"),
            None
        );
    }

    #[test]
    fn register_thumb_normalizes_protocol_relative_avatar_urls() {
        let mut state = State::default();
        let path = state.register_thumb("//yt3.ggpht.com/ytc/avatar=s88-c-k-c0x00ffffff-no-rj");
        assert!(path.starts_with("/v1/discover/thumb/"), "got: {path}");
        let token = path.strip_prefix("/v1/discover/thumb/").expect("token");
        assert_eq!(
            state.thumb_url(token).as_deref(),
            Some("https://yt3.ggpht.com/ytc/avatar=s88-c-k-c0x00ffffff-no-rj")
        );
    }

    #[tokio::test]
    async fn discover_thumb_follows_redirects_and_caches_avatar() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let png_bytes: &'static [u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR";
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let mut buf = [0u8; 2048];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("GET /avatar-redirect ") {
                    let loc = format!("http://{addr}/avatar-final.png");
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        png_bytes.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(png_bytes).await;
                }
            }
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let host = DiscoverHost::open(dir.path(), true, Arc::new(|| None), Arc::new(|| None));
        let path = host.register_thumb(&format!("http://{addr}/avatar-redirect"));
        let token = path.strip_prefix("/v1/discover/thumb/").expect("token");
        let pic = host
            .thumb(token)
            .await
            .expect("thumb ok")
            .expect("redirected avatar bytes");
        assert_eq!(pic.content_type, "image/png");
        assert_eq!(pic.bytes.as_ref(), png_bytes);
        let _ = server.await;
    }
}
