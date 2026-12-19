//! Metadata Mirror Worker (`src/meta-mirror.js`).
//!
//! Fetches rich movie/series/music metadata from Cinemeta, MusicBrainz, and Cover Art Archive
//! through the SSRF-guarded HTTP client (`crate::art::send_bytes`), optionally transcodes artwork
//! to WebP + ThumbHash (`crate::meta_transcode`), ingests offline IMDb TSV datasets
//! (`crate::meta_tsv`), and publishes immutable search snapshots into a writable `MetaStore`
//! channel.
//!
//! Fail-closed privacy: when `meta.p2p_only()` or `private_routing` is enabled, ALL clearnet HTTP
//! fetches are immediately refused with an error without opening any socket.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::art::{CINEMETA_URL, SendOptions, send_bytes_until};
use crate::external::http_client::BROWSER_UA;
use crate::meta_image::sniff_art_header;
use crate::meta_transcode::transcode_art_and_thumbhash;
use crate::meta_tsv::{ImdbTsvOptions, stream_imdb_tsv_records};
use crate::meta_wire::{
    ArtBlobPtr, MAX_ART_BYTES, MetaCard, MetaDetail, MetaDetailItem, MetaExternalId, MetaList,
    MetaSearchSnapshot, canonical_meta_id,
};
use crate::node::Node;
use crate::node::api::SearchOptions;
use crate::node::meta::MetaStore;
use crate::node::meta_helpers::{MAX_BUCKET_CAP, build_lists_and_buckets, now_unix_ms};
use crate::protocol::{clean_text, is_hex64};

pub const DEFAULT_MB_URL: &str = "https://musicbrainz.org";
pub const DEFAULT_CAA_URL: &str = "https://coverartarchive.org";
const MB_USER_AGENT: &str = BROWSER_UA;
const MAX_JSON_BYTES: u64 = 8 * 1024 * 1024;
const CLEARNET_BLOCKED_ERR: &str =
    "Clearnet metadata fetch refused in P2P-only or private routing mode";

/// Configuration for [`MetaMirror`].
#[derive(Debug, Clone, Default)]
pub struct MetaMirrorOptions {
    pub cinemeta_url: Option<String>,
    pub mb_url: Option<String>,
    pub caa_url: Option<String>,
    pub allow_private: bool,
    pub transcode: bool,
    pub ffmpeg_bin: Option<String>,
    pub private_routing: bool,
    /// `signal`: once set, the mirror starts no more outside requests and a catalog scan stops
    /// before its next record.
    pub stop: Option<Arc<AtomicBool>>,
}

const MIRROR_STOPPED_ERR: &str = "Metadata mirror stopped";

/// Stored artwork with dimensions, MIME, and optional ThumbHash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredArtWithMeta {
    pub hash: String,
    pub ptr: ArtBlobPtr,
    pub deduplicated: bool,
    pub mime: String,
    pub width: u16,
    pub height: u16,
    pub thumb_hash: Vec<u8>,
    pub transcoded: bool,
}

/// Output of `mirror_cinemeta_title` / `mirror_music_release`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorTitleResult {
    pub id: String,
    pub card: MetaCard,
    pub detail: MetaDetail,
    pub art_added: usize,
    pub art_deduped: usize,
}

/// Single failed title entry during `mirror_node_catalog`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorErrorItem {
    pub id: String,
    pub error: String,
}

/// Output of `mirror_node_catalog`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorCatalogResult {
    pub scanned: usize,
    pub mirrored: usize,
    pub art_added: usize,
    pub art_deduped: usize,
    pub errors: Vec<MirrorErrorItem>,
}

/// Input item for `ingest_records`.
#[derive(Debug, Clone)]
pub struct IngestRecord {
    pub card: MetaCard,
    pub detail: Option<MetaDetail>,
    pub poster_bytes: Option<Vec<u8>>,
    pub poster_url: Option<String>,
    pub backdrop_bytes: Option<Vec<u8>>,
    pub backdrop_url: Option<String>,
}

/// Summary returned by `ingest_records`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestResult {
    pub cards: usize,
    pub details: usize,
    pub art_added: usize,
    pub art_deduped: usize,
}

/// Summary returned by `rebuild_snapshot`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebuildSnapshotResult {
    pub snapshot: MetaSearchSnapshot,
    pub list_count: usize,
    pub bucket_count: usize,
    pub title_count: usize,
}

/// Summary returned by `ingest_imdb_tsv`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestImdbTsvResult {
    pub imported: usize,
    pub skipped: usize,
    pub snapshot: Option<RebuildSnapshotResult>,
}

#[derive(Default)]
struct ArtCounts {
    art_added: usize,
    art_deduped: usize,
}

fn trim_slash(url: &str) -> String {
    url.trim_end_matches('/').to_owned()
}

fn pad2(n: u16) -> String {
    format!("{n:02}")
}

fn parse_year(raw: Option<&Value>) -> u16 {
    let text = match raw {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.clone(),
        _ => return 0,
    };
    for token in text.split(|c: char| !c.is_ascii_digit()) {
        if token.len() == 4
            && let Ok(y) = token.parse::<u16>()
            && (1800..=2099).contains(&y)
        {
            return y;
        }
    }
    0
}

fn parse_runtime_min(raw: Option<&Value>) -> u16 {
    if let Some(n) = raw.and_then(Value::as_f64)
        && n.is_finite()
        && n > 0.0
    {
        return n.round().clamp(0.0, f64::from(u16::MAX)) as u16;
    }
    let Some(s) = raw.and_then(Value::as_str) else {
        return 0;
    };
    for token in s.split(|c: char| !c.is_ascii_digit()) {
        if !token.is_empty()
            && let Ok(v) = token.parse::<u32>()
        {
            return v.min(u32::from(u16::MAX)) as u16;
        }
    }
    0
}

fn parse_rating_x10(raw: Option<&Value>) -> u16 {
    let n = match raw {
        Some(Value::Number(num)) => num.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    match n {
        Some(v) if v.is_finite() && v > 0.0 => ((v * 10.0).round()).clamp(0.0, 100.0) as u16,
        _ => 0,
    }
}

fn strip_episode_suffix(s: &str) -> &str {
    let Some((head, tail)) = s.rsplit_once(':') else {
        return s;
    };
    let b = tail.as_bytes();
    let is_ep = (b.len() == 6 || b.len() == 7)
        && b[0] == b's'
        && b[3] == b'e'
        && b[1..3].iter().all(u8::is_ascii_digit)
        && b[4..].iter().all(u8::is_ascii_digit);
    if is_ep { head } else { s }
}

fn normalize_imdb(raw: &str) -> Result<(String, String), String> {
    let lower = raw.trim().to_ascii_lowercase();
    let stripped = lower.strip_prefix("imdb:").unwrap_or(&lower);
    let base = strip_episode_suffix(stripped);
    let Some(digits) = base.strip_prefix("tt") else {
        return Err(format!("Invalid IMDb ID: {raw}"));
    };
    if !(5..=10).contains(&digits.len()) || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("Invalid IMDb ID: {raw}"));
    }
    Ok((base.to_owned(), format!("imdb:{base}")))
}

fn normalize_mbid(raw: &str) -> Result<(String, String), String> {
    let lower = raw.trim().to_ascii_lowercase();
    let stripped = lower.strip_prefix("mb:").unwrap_or(&lower);
    let base = strip_episode_suffix(stripped);
    let id = canonical_meta_id(&format!("mb:{base}"))
        .filter(|c| c.starts_with("mb:"))
        .ok_or_else(|| format!("Invalid MusicBrainz ID: {raw}"))?;
    let uuid = id.strip_prefix("mb:").unwrap_or_default().to_owned();
    Ok((uuid, id))
}

fn extract_base_catalog_id(entry_id: &str) -> Option<String> {
    let lower = entry_id.trim().to_ascii_lowercase();
    let base = strip_episode_suffix(&lower);
    let cid = canonical_meta_id(base)?;
    (cid.starts_with("imdb:") || cid.starts_with("mb:")).then_some(cid)
}

fn string_list(raw: Option<&Value>, max: usize) -> Vec<String> {
    let Some(arr) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(Value::as_str)
        .map(|s| clean_text(Some(s), ""))
        .filter(|s| !s.is_empty())
        .take(max)
        .collect()
}

fn extract_directors(meta: &Value) -> Vec<String> {
    if let Some(arr) = meta.get("director").and_then(Value::as_array) {
        return arr
            .iter()
            .filter_map(Value::as_str)
            .map(|s| clean_text(Some(s), ""))
            .filter(|s| !s.is_empty())
            .take(64)
            .collect();
    }
    if let Some(arr) = meta.get("directors").and_then(Value::as_array) {
        return arr
            .iter()
            .filter_map(Value::as_str)
            .map(|s| clean_text(Some(s), ""))
            .filter(|s| !s.is_empty())
            .take(64)
            .collect();
    }
    if let Some(s) = meta.get("director").and_then(Value::as_str) {
        let cleaned = clean_text(Some(s), "");
        if !cleaned.is_empty() {
            return vec![cleaned];
        }
    }
    Vec::new()
}

fn build_cinemeta_records(
    id: &str,
    tt: &str,
    kind: &str,
    meta: &Value,
    poster_hash: String,
    backdrop_hash: String,
    thumb_hash: Vec<u8>,
) -> (MetaCard, MetaDetail) {
    let genres = string_list(meta.get("genres"), 16);
    let now = now_unix_ms();
    let title = meta
        .get("name")
        .or_else(|| meta.get("title"))
        .and_then(Value::as_str)
        .map(|s| clean_text(Some(s), tt))
        .unwrap_or_else(|| tt.to_owned());
    let fallback_sub = genres
        .iter()
        .take(2)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" · ");
    let subtitle = meta
        .get("tagline")
        .and_then(Value::as_str)
        .map(|s| clean_text(Some(s), &fallback_sub))
        .unwrap_or_else(|| clean_text(Some(&fallback_sub), ""));

    let card = MetaCard {
        id: id.to_owned(),
        kind: kind.to_owned(),
        title,
        subtitle,
        year: parse_year(meta.get("year").or_else(|| meta.get("releaseInfo"))),
        rating_x10: parse_rating_x10(meta.get("imdbRating")),
        genres: genres.clone(),
        runtime_min: parse_runtime_min(meta.get("runtime")),
        thumb_hash,
        poster_hash,
        backdrop_hash: backdrop_hash.clone(),
        updated_at: now,
    };

    let mut items = Vec::new();
    if let Some(videos) = meta.get("videos").and_then(Value::as_array) {
        for (idx, v) in videos.iter().take(512).enumerate() {
            let season = v
                .get("season")
                .and_then(Value::as_u64)
                .map_or(0, |n| n.min(u64::from(u16::MAX)) as u16);
            let number = v
                .get("episode")
                .or_else(|| v.get("number"))
                .and_then(Value::as_u64)
                .map_or((idx + 1).min(usize::from(u16::MAX)) as u16, |n| {
                    n.min(u64::from(u16::MAX)) as u16
                });
            let sub_id = if season > 0 && number > 0 {
                format!("{id}:s{}e{}", pad2(season), pad2(number))
            } else {
                clean_text(v.get("id").and_then(Value::as_str), "")
            };
            let fallback_label = format!("Episode {number}");
            let label = clean_text(
                v.get("title")
                    .or_else(|| v.get("name"))
                    .and_then(Value::as_str),
                &fallback_label,
            );
            items.push(MetaDetailItem {
                label,
                sub_id,
                season,
                number,
                runtime_min: parse_runtime_min(v.get("runtime")),
            });
        }
    }

    let mut external_ids = vec![MetaExternalId {
        key: "imdb".to_owned(),
        value: tt.to_owned(),
    }];
    if let Some(tmdb) = meta.get("moviedb_id").or_else(|| meta.get("tmdb_id")) {
        let tmdb_str = match tmdb {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.trim().to_owned(),
            _ => String::new(),
        };
        if !tmdb_str.is_empty() {
            external_ids.push(MetaExternalId {
                key: "tmdb".to_owned(),
                value: tmdb_str,
            });
        }
    }

    let synopsis = meta
        .get("description")
        .or_else(|| meta.get("synopsis"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let detail = MetaDetail {
        id: id.to_owned(),
        synopsis,
        cast: string_list(meta.get("cast"), 64),
        directors: extract_directors(meta),
        tags: genres.into_iter().take(32).collect(),
        backdrop_hash,
        items,
        external_ids,
        updated_at: now,
    };
    (card, detail)
}

fn collect_mb_genres(rel: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let sources = [
        rel.get("genres"),
        rel.get("tags"),
        rel.get("release-group").and_then(|rg| rg.get("tags")),
    ];
    for src in sources.into_iter().flatten() {
        let Some(arr) = src.as_array() else {
            continue;
        };
        for item in arr {
            let name = item
                .as_str()
                .or_else(|| item.get("name").and_then(Value::as_str));
            let cleaned = clean_text(name, "");
            if !cleaned.is_empty() && !out.contains(&cleaned) {
                out.push(cleaned);
                if out.len() >= 16 {
                    return out;
                }
            }
        }
    }
    out
}

fn build_music_records(
    id: &str,
    uuid: &str,
    rel: &Value,
    poster_hash: String,
    thumb_hash: Vec<u8>,
) -> (MetaCard, MetaDetail) {
    let mut artist_buf = String::new();
    if let Some(credits) = rel.get("artist-credit").and_then(Value::as_array) {
        for credit in credits {
            let name = credit
                .get("name")
                .or_else(|| credit.get("artist").and_then(|a| a.get("name")))
                .and_then(Value::as_str)
                .unwrap_or("");
            let join = credit
                .get("joinphrase")
                .and_then(Value::as_str)
                .unwrap_or("");
            artist_buf.push_str(name);
            artist_buf.push_str(join);
        }
    }
    let artist = clean_text(Some(&artist_buf), "");
    let genres = collect_mb_genres(rel);

    let mut items = Vec::new();
    let mut total_ms = 0u64;
    if let Some(media) = rel.get("media").and_then(Value::as_array) {
        for (m_idx, disc_obj) in media.iter().enumerate() {
            let disc = disc_obj
                .get("position")
                .and_then(Value::as_u64)
                .map_or((m_idx + 1).min(usize::from(u16::MAX)) as u16, |n| {
                    n.clamp(1, u64::from(u16::MAX)) as u16
                });
            let Some(tracks) = disc_obj.get("tracks").and_then(Value::as_array) else {
                continue;
            };
            for (t_idx, tr) in tracks.iter().enumerate() {
                if items.len() >= 512 {
                    break;
                }
                let num = tr
                    .get("position")
                    .or_else(|| tr.get("number"))
                    .and_then(Value::as_u64)
                    .map_or((t_idx + 1).min(usize::from(u16::MAX)) as u16, |n| {
                        n.clamp(1, u64::from(u16::MAX)) as u16
                    });
                let ms = tr
                    .get("length")
                    .or_else(|| tr.get("recording").and_then(|r| r.get("length")))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                total_ms = total_ms.saturating_add(ms);
                let fallback_label = format!("Track {num}");
                let label = clean_text(
                    tr.get("title")
                        .or_else(|| tr.get("recording").and_then(|r| r.get("title")))
                        .and_then(Value::as_str),
                    &fallback_label,
                );
                let runtime_min = if ms > 0 {
                    ((ms + 30_000) / 60_000).clamp(1, u64::from(u16::MAX)) as u16
                } else {
                    0
                };
                items.push(MetaDetailItem {
                    label,
                    sub_id: format!("{id}:s{}e{}", pad2(disc), pad2(num)),
                    season: disc,
                    number: num,
                    runtime_min,
                });
            }
        }
    }

    let now = now_unix_ms();
    let total_runtime = if total_ms > 0 {
        ((total_ms + 30_000) / 60_000).clamp(1, u64::from(u16::MAX)) as u16
    } else {
        0
    };
    let card = MetaCard {
        id: id.to_owned(),
        kind: "album".to_owned(),
        title: clean_text(rel.get("title").and_then(Value::as_str), uuid),
        subtitle: artist.clone(),
        year: parse_year(rel.get("date").or_else(|| {
            rel.get("release-group")
                .and_then(|rg| rg.get("first-release-date"))
        })),
        rating_x10: 0,
        genres: genres.clone(),
        runtime_min: total_runtime,
        thumb_hash,
        poster_hash,
        backdrop_hash: String::new(),
        updated_at: now,
    };
    let mut external_ids = vec![MetaExternalId {
        key: "musicbrainz".to_owned(),
        value: uuid.to_owned(),
    }];
    if let Some(rg_id) = rel
        .get("release-group")
        .and_then(|rg| rg.get("id"))
        .and_then(Value::as_str)
    {
        external_ids.push(MetaExternalId {
            key: "mb-release-group".to_owned(),
            value: rg_id.to_owned(),
        });
    }
    let detail = MetaDetail {
        id: id.to_owned(),
        synopsis: clean_text(rel.get("disambiguation").and_then(Value::as_str), ""),
        cast: if artist.is_empty() {
            Vec::new()
        } else {
            vec![artist]
        },
        directors: Vec::new(),
        tags: genres.into_iter().take(32).collect(),
        backdrop_hash: String::new(),
        items,
        external_ids,
        updated_at: now,
    };
    (card, detail)
}

/// Metadata mirroring worker targeting one writable metadata channel in a [`MetaStore`].
pub struct MetaMirror {
    meta: Arc<MetaStore>,
    meta_key: String,
    cinemeta_base: String,
    mb_base: String,
    caa_base: String,
    allow_private: bool,
    transcode: bool,
    ffmpeg_bin: Option<String>,
    private_routing: bool,
    stop: Option<Arc<AtomicBool>>,
}

impl MetaMirror {
    pub fn new(
        meta: Arc<MetaStore>,
        meta_key: &str,
        opts: MetaMirrorOptions,
    ) -> Result<Self, String> {
        let key = meta_key.trim().to_ascii_lowercase();
        if !is_hex64(&key) {
            return Err("MetaMirror requires a 64-hex metaKey".to_owned());
        }
        Ok(Self {
            meta,
            meta_key: key,
            cinemeta_base: trim_slash(opts.cinemeta_url.as_deref().unwrap_or(CINEMETA_URL)),
            mb_base: trim_slash(opts.mb_url.as_deref().unwrap_or(DEFAULT_MB_URL)),
            caa_base: trim_slash(opts.caa_url.as_deref().unwrap_or(DEFAULT_CAA_URL)),
            allow_private: opts.allow_private,
            transcode: opts.transcode,
            ffmpeg_bin: opts.ffmpeg_bin,
            private_routing: opts.private_routing,
            stop: opts.stop,
        })
    }

    fn stopped(&self) -> bool {
        self.stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Acquire))
    }

    pub fn meta_key(&self) -> &str {
        &self.meta_key
    }

    pub fn is_clearnet_blocked(&self) -> bool {
        self.private_routing || self.meta.p2p_only()
    }

    fn require_clearnet(&self) -> Result<(), String> {
        if self.is_clearnet_blocked() {
            Err(CLEARNET_BLOCKED_ERR.to_owned())
        } else {
            Ok(())
        }
    }

    async fn request_bytes(
        &self,
        url: &str,
        max_bytes: u64,
        headers: Vec<(String, String)>,
    ) -> Result<Vec<u8>, String> {
        if self.stopped() {
            return Err(MIRROR_STOPPED_ERR.to_owned());
        }
        self.require_clearnet()?;
        let res = send_bytes_until(
            url,
            SendOptions {
                headers,
                timeout: Duration::from_secs(10),
                max_bytes: Some(max_bytes),
                allow_private: self.allow_private,
                ..Default::default()
            },
            || self.stopped(),
        )
        .await;
        if self.stopped() {
            return Err(MIRROR_STOPPED_ERR.to_owned());
        }
        let res = res.map_err(|e| e.to_string())?;
        if !(200..300).contains(&res.status) {
            return Err(format!("HTTP {} fetching {url}", res.status));
        }
        Ok(res.body)
    }

    async fn request_json(
        &self,
        url: &str,
        headers: Vec<(String, String)>,
    ) -> Result<Option<Value>, String> {
        self.require_clearnet()?;
        match self.request_bytes(url, MAX_JSON_BYTES, headers).await {
            Ok(buf) => Ok(serde_json::from_slice::<Value>(&buf).ok()),
            Err(error) if error == MIRROR_STOPPED_ERR => Err(error),
            Err(_) => Ok(None),
        }
    }

    async fn store_art_bytes(
        &self,
        raw_bytes: &[u8],
        tier: &str,
    ) -> Result<StoredArtWithMeta, String> {
        let mut info = sniff_art_header(raw_bytes)
            .ok_or_else(|| "Invalid or unsupported artwork bytes".to_owned())?;
        let mut final_bytes = raw_bytes.to_vec();
        let mut thumb_hash = Vec::new();
        let mut transcoded = false;
        if self.transcode {
            let out =
                transcode_art_and_thumbhash(raw_bytes, tier, self.ffmpeg_bin.as_deref()).await?;
            final_bytes = out.bytes;
            info.mime = out.mime;
            info.width = out.width;
            info.height = out.height;
            thumb_hash = out.thumb_hash;
            transcoded = out.transcoded;
        }
        let put = self
            .meta
            .put_art(
                &self.meta_key,
                &final_bytes,
                Some(&info.mime),
                info.width,
                info.height,
            )
            .await?;
        Ok(StoredArtWithMeta {
            hash: put.hash,
            ptr: put.ptr,
            deduplicated: put.deduplicated,
            mime: info.mime,
            width: info.width,
            height: info.height,
            thumb_hash,
            transcoded,
        })
    }

    /// Fetches artwork from `url` via the SSRF-guarded client and stores it in the metadata channel.
    pub async fn mirror_art(&self, url: &str, tier: &str) -> Result<StoredArtWithMeta, String> {
        let headers = vec![
            ("user-agent".to_owned(), MB_USER_AGENT.to_owned()),
            (
                "accept".to_owned(),
                "image/webp,image/png,image/jpeg,image/gif,*/*;q=0.8".to_owned(),
            ),
        ];
        let bytes = self
            .request_bytes(url, MAX_ART_BYTES as u64, headers)
            .await?;
        self.store_art_bytes(&bytes, tier).await
    }

    async fn try_mirror_art(
        &self,
        url: Option<&str>,
        counts: &mut ArtCounts,
        tier: &str,
    ) -> Result<(String, Vec<u8>), String> {
        let Some(url) = url.filter(|u| !u.is_empty()) else {
            return Ok((String::new(), Vec::new()));
        };
        self.require_clearnet()?;
        match self.mirror_art(url, tier).await {
            Ok(art) => {
                if art.deduplicated {
                    counts.art_deduped += 1;
                } else {
                    counts.art_added += 1;
                }
                Ok((art.hash, art.thumb_hash))
            }
            Err(error) if error == MIRROR_STOPPED_ERR => Err(error),
            Err(_) => Ok((String::new(), Vec::new())),
        }
    }

    /// Mirrors one IMDb movie or series from Cinemeta (+ poster & backdrop artwork).
    pub async fn mirror_cinemeta_title(&self, imdb_id: &str) -> Result<MirrorTitleResult, String> {
        let (tt, id) = normalize_imdb(imdb_id)?;
        self.require_clearnet()?;

        let mut meta: Option<Value> = None;
        let mut kind = "movie";
        for kind_try in ["movie", "series"] {
            let url = format!("{}/meta/{kind_try}/{tt}.json", self.cinemeta_base);
            let Some(data) = self.request_json(&url, Vec::new()).await? else {
                continue;
            };
            let Some(m) = data.get("meta").filter(|v| v.is_object()) else {
                continue;
            };
            let has_name = m
                .get("name")
                .or_else(|| m.get("title"))
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            if !has_name {
                continue;
            }
            let is_series =
                m.get("type").and_then(Value::as_str) == Some("series") || kind_try == "series";
            kind = if is_series { "series" } else { "movie" };
            let has_rich = m
                .get("poster")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || m.get("videos").is_some_and(Value::is_array);
            meta = Some(m.clone());
            if has_rich {
                break;
            }
        }
        let meta = meta.ok_or_else(|| format!("Cinemeta metadata not found for {id}"))?;
        let mut counts = ArtCounts::default();
        let (poster_hash, thumb_hash) = self
            .try_mirror_art(
                meta.get("poster").and_then(Value::as_str),
                &mut counts,
                "poster",
            )
            .await?;
        let (backdrop_hash, _) = self
            .try_mirror_art(
                meta.get("background")
                    .or_else(|| meta.get("backdrop"))
                    .and_then(Value::as_str),
                &mut counts,
                "backdrop",
            )
            .await?;
        let (card, detail) = build_cinemeta_records(
            &id,
            &tt,
            kind,
            &meta,
            poster_hash,
            backdrop_hash,
            thumb_hash,
        );
        let saved_card = self.meta.put_card(&self.meta_key, card).await?;
        let saved_detail = self.meta.put_detail(&self.meta_key, detail).await?;
        Ok(MirrorTitleResult {
            id,
            card: saved_card,
            detail: saved_detail,
            art_added: counts.art_added,
            art_deduped: counts.art_deduped,
        })
    }

    /// Mirrors one MusicBrainz album release + Cover Art Archive front cover.
    pub async fn mirror_music_release(&self, mbid: &str) -> Result<MirrorTitleResult, String> {
        let (uuid, id) = normalize_mbid(mbid)?;
        self.require_clearnet()?;
        let url = format!(
            "{}/ws/2/release/{uuid}?inc=artists+recordings+release-groups&fmt=json",
            self.mb_base
        );
        let headers = vec![
            ("user-agent".to_owned(), MB_USER_AGENT.to_owned()),
            ("accept".to_owned(), "application/json".to_owned()),
        ];
        let rel = self
            .request_json(&url, headers)
            .await?
            .filter(|v| v.get("title").and_then(Value::as_str).is_some())
            .ok_or_else(|| format!("MusicBrainz release not found for {id}"))?;

        let mut counts = ArtCounts::default();
        let cover_url = format!("{}/release/{uuid}/front-500", self.caa_base);
        let (mut poster_hash, mut thumb_hash) = self
            .try_mirror_art(Some(&cover_url), &mut counts, "cover")
            .await?;
        if poster_hash.is_empty()
            && let Some(rg_id) = rel
                .pointer("/release-group/id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| s.len() == 36)
        {
            let rg_cover = format!("{}/release-group/{rg_id}/front-500", self.caa_base);
            let (rg_hash, rg_thumb) = self
                .try_mirror_art(Some(&rg_cover), &mut counts, "cover")
                .await?;
            if !rg_hash.is_empty() {
                poster_hash = rg_hash;
                thumb_hash = rg_thumb;
            }
        }
        let (card, detail) = build_music_records(&id, &uuid, &rel, poster_hash, thumb_hash);
        let saved_card = self.meta.put_card(&self.meta_key, card).await?;
        let saved_detail = self.meta.put_detail(&self.meta_key, detail).await?;
        Ok(MirrorTitleResult {
            id,
            card: saved_card,
            detail: saved_detail,
            art_added: counts.art_added,
            art_deduped: counts.art_deduped,
        })
    }

    /// Scans the node's media catalog and mirrors missing IMDb and MusicBrainz metadata.
    pub async fn mirror_node_catalog<N: Node>(
        &self,
        node: &N,
        limit: usize,
    ) -> Result<MirrorCatalogResult, String> {
        self.require_clearnet()?;
        let entries = node
            .search(None, SearchOptions::default())
            .await
            .map_err(|e| e.to_string())?;
        let mut unique_ids = Vec::new();
        let mut seen = HashSet::new();
        for entry in entries {
            if let Some(cid) = extract_base_catalog_id(&entry.id)
                && seen.insert(cid.clone())
            {
                unique_ids.push(cid);
            }
        }
        let scanned = unique_ids.len();
        let mut mirrored = 0usize;
        let mut art_added = 0usize;
        let mut art_deduped = 0usize;
        let mut errors = Vec::new();

        // A failed record counts toward the limit too, so a channel that refuses every write (or a
        // source that answers nothing) costs at most `limit` records of outside requests. A stop
        // ends the scan before the next request.
        for id in unique_ids {
            if mirrored + errors.len() >= limit || self.stopped() {
                break;
            }
            if self.meta.get_card(&id).await.is_some() {
                continue;
            }
            if self.stopped() {
                break;
            }
            let res = if id.starts_with("imdb:") {
                self.mirror_cinemeta_title(&id).await
            } else {
                self.mirror_music_release(&id).await
            };
            match res {
                Ok(out) => {
                    mirrored += 1;
                    art_added += out.art_added;
                    art_deduped += out.art_deduped;
                }
                Err(error) if error == MIRROR_STOPPED_ERR => break,
                Err(error) => errors.push(MirrorErrorItem { id, error }),
            }
        }
        Ok(MirrorCatalogResult {
            scanned,
            mirrored,
            art_added,
            art_deduped,
            errors,
        })
    }

    async fn ingest_art_slot(
        &self,
        bytes: Option<&[u8]>,
        url: Option<&str>,
        fallback: &str,
        tier: &str,
        counts: &mut ArtCounts,
    ) -> Result<(String, Vec<u8>), String> {
        if let Some(raw) = bytes {
            let art = self.store_art_bytes(raw, tier).await?;
            if art.deduplicated {
                counts.art_deduped += 1;
            } else {
                counts.art_added += 1;
            }
            return Ok((art.hash, art.thumb_hash));
        }
        if let Some(u) = url
            && !u.is_empty()
            && !self.is_clearnet_blocked()
        {
            let (hash, th) = self.try_mirror_art(Some(u), counts, tier).await?;
            let chosen = if hash.is_empty() {
                fallback.to_owned()
            } else {
                hash
            };
            return Ok((chosen, th));
        }
        Ok((fallback.to_owned(), Vec::new()))
    }

    /// Ingests pre-parsed cards, optional details, and optional inline or remote artwork.
    pub async fn ingest_records(&self, records: Vec<IngestRecord>) -> Result<IngestResult, String> {
        let mut result = IngestResult::default();
        let mut art_counts = ArtCounts::default();

        for mut rec in records {
            let tier = if rec.card.kind == "album" {
                "cover"
            } else {
                "poster"
            };
            let (poster_hash, poster_thumb) = self
                .ingest_art_slot(
                    rec.poster_bytes.as_deref(),
                    rec.poster_url.as_deref(),
                    &rec.card.poster_hash,
                    tier,
                    &mut art_counts,
                )
                .await?;
            let backdrop_fallback = if !rec.card.backdrop_hash.is_empty() {
                rec.card.backdrop_hash.clone()
            } else {
                rec.detail
                    .as_ref()
                    .map(|d| d.backdrop_hash.clone())
                    .unwrap_or_default()
            };
            let (backdrop_hash, _) = self
                .ingest_art_slot(
                    rec.backdrop_bytes.as_deref(),
                    rec.backdrop_url.as_deref(),
                    &backdrop_fallback,
                    "backdrop",
                    &mut art_counts,
                )
                .await?;

            if rec.card.thumb_hash.is_empty() && !poster_thumb.is_empty() {
                rec.card.thumb_hash = poster_thumb;
            }
            rec.card.poster_hash = poster_hash;
            rec.card.backdrop_hash = backdrop_hash.clone();
            let saved_card = self.meta.put_card(&self.meta_key, rec.card).await?;
            result.cards += 1;

            if let Some(mut detail) = rec.detail {
                if detail.id.is_empty() {
                    detail.id = saved_card.id;
                }
                detail.backdrop_hash = backdrop_hash;
                let _ = self.meta.put_detail(&self.meta_key, detail).await?;
                result.details += 1;
            }
        }
        result.art_added = art_counts.art_added;
        result.art_deduped = art_counts.art_deduped;
        Ok(result)
    }

    /// Rebuilds shelf lists + 3-char prefix buckets from the channel's cards and publishes a snapshot.
    pub async fn rebuild_snapshot(
        &self,
        extra_lists: Vec<MetaList>,
        max_hits_per_bucket: usize,
    ) -> Result<RebuildSnapshotResult, String> {
        let cards = self.meta.list_channel_cards(&self.meta_key).await?;
        let cap = if max_hits_per_bucket == 0 {
            MAX_BUCKET_CAP
        } else {
            max_hits_per_bucket
        };
        let (lists, buckets) = build_lists_and_buckets(&cards, &extra_lists, cap);
        let list_count = lists.len();
        let bucket_count = buckets.len();
        let title_count = cards.len();
        let snapshot = self
            .meta
            .publish_search_snapshot(
                &self.meta_key,
                lists,
                buckets,
                u32::try_from(title_count).unwrap_or(u32::MAX),
            )
            .await?;
        Ok(RebuildSnapshotResult {
            snapshot,
            list_count,
            bucket_count,
            title_count,
        })
    }

    /// Streams an offline IMDb `title.basics.tsv` (optionally joined with `title.ratings.tsv`)
    /// directly into the metadata channel and optionally rebuilds the immutable search snapshot.
    pub async fn ingest_imdb_tsv(
        &self,
        basics_path: &Path,
        ratings_path: Option<&Path>,
        opts: ImdbTsvOptions,
        rebuild_snapshot: bool,
    ) -> Result<IngestImdbTsvResult, String> {
        let meta = Arc::clone(&self.meta);
        let key = self.meta_key.clone();
        let summary = stream_imdb_tsv_records(basics_path, ratings_path, &opts, |card| {
            let meta = Arc::clone(&meta);
            let key = key.clone();
            async move {
                let _ = meta.put_card(&key, card).await?;
                Ok(())
            }
        })
        .await?;
        let snapshot = if rebuild_snapshot && summary.imported > 0 {
            Some(self.rebuild_snapshot(Vec::new(), MAX_BUCKET_CAP).await?)
        } else {
            None
        };
        Ok(IngestImdbTsvResult {
            imported: summary.imported,
            skipped: summary.skipped,
            snapshot,
        })
    }
}
