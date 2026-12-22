//! Device-aware format selection for Google Cast playback.
//!
//! Strictly selects playable renditions matching a target [`DeviceProfile`] without transcoding.
//! When no compatible format exists, fails closed with [`ResolveError`] (`"not playable on this
//! device"`) and the list of available formats so callers never send an unplayable `LOAD`.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use super::device_profile::DeviceProfile;
use crate::resolution::MediaInfo;

/// Canonical error text returned when no format matches a device's capability envelope.
pub const NOT_PLAYABLE_ERROR: &str = "not playable on this device";

/// One available stream candidate extracted from `ubit`, InnerTube, or a direct media URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormatCandidate {
    pub id: String,
    pub url: String,
    pub container: String,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
    pub height: u32,
    pub width: u32,
    pub fps: u32,
    pub bitrate: u64,
    pub filesize: u64,
    pub is_hls: bool,
    pub mime_type: String,
}

/// Summary of an inspected format included in [`ResolveError::formats`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormatSummary {
    pub id: String,
    pub container: String,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
    pub height: u32,
    pub fps: u32,
    pub is_hls: bool,
    pub reason: String,
}

/// Fail-closed resolution error returned before any Cast `LOAD` is attempted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveError {
    pub error: String,
    pub formats: Vec<FormatSummary>,
}

impl std::fmt::Display for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error)
    }
}

impl std::error::Error for ResolveError {}

/// A device-compatible rendition selected for Cast playback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedRendition {
    pub url: String,
    pub content_type: String,
    pub container: String,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
    pub height: u32,
    pub fps: u32,
    pub is_hls: bool,
    pub muxed: bool,
    pub video_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_id: Option<String>,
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

fn value_as_id(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.trim().to_owned(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn is_timeline_strip(id: &str) -> bool {
    id.to_ascii_lowercase().starts_with("timeline-")
}

/// Detect whether a URL or protocol hint identifies an HLS `.m3u8` stream.
pub fn is_hls_stream(url: &str, proto: Option<&str>, content_type: Option<&str>) -> bool {
    if proto.is_some_and(|p| {
        p.eq_ignore_ascii_case("hls")
            || p.eq_ignore_ascii_case("m3u8")
            || p.eq_ignore_ascii_case("m3u8_native")
    }) {
        return true;
    }
    if content_type.is_some_and(|ct| {
        let low = ct.to_ascii_lowercase();
        low.contains("mpegurl") || low.contains("vnd.apple.mpegurl")
    }) {
        return true;
    }
    let low = url.to_ascii_lowercase();
    let path = low.split('?').next().unwrap_or(&low);
    path.ends_with(".m3u8") || low.contains(".m3u8")
}

/// Normalize a container extension or MIME type to a canonical short token (`mp4`, `webm`, `ts`, `mkv`, ...).
pub fn normalize_container(
    ext: Option<&str>,
    mime: Option<&str>,
    url: &str,
    is_hls: bool,
) -> String {
    if is_hls {
        return "ts".to_owned();
    }
    if let Some(ext) = ext.map(str::trim).filter(|s| !s.is_empty()) {
        return match ext.to_ascii_lowercase().as_str() {
            "mp4" | "m4v" | "m4a" | "mov" | "f4v" => "mp4".to_owned(),
            "webm" => "webm".to_owned(),
            "ts" | "m2ts" | "mpegts" | "m3u8" | "hls" => "ts".to_owned(),
            "mkv" | "matroska" => "mkv".to_owned(),
            other => other.to_owned(),
        };
    }
    if let Some(mime) = mime.map(str::trim).filter(|s| !s.is_empty()) {
        let base = mime
            .split(';')
            .next()
            .unwrap_or(mime)
            .trim()
            .to_ascii_lowercase();
        if base.contains("mp4") || base == "audio/m4a" || base == "video/quicktime" {
            return "mp4".to_owned();
        }
        if base.contains("webm") {
            return "webm".to_owned();
        }
        if base.contains("mp2t") || base.contains("mpegurl") {
            return "ts".to_owned();
        }
        if base.contains("matroska") {
            return "mkv".to_owned();
        }
        if base == "audio/mpeg" {
            return "mp3".to_owned();
        }
        if base == "audio/ogg" {
            return "ogg".to_owned();
        }
    }
    if let Ok(parsed) = Url::parse(url) {
        let path = parsed.path().to_ascii_lowercase();
        if path.ends_with(".mp4") || path.ends_with(".m4v") || path.ends_with(".m4a") {
            return "mp4".to_owned();
        }
        if path.ends_with(".webm") {
            return "webm".to_owned();
        }
        if path.ends_with(".m3u8") || path.ends_with(".ts") || path.ends_with(".m2ts") {
            return "ts".to_owned();
        }
        if path.ends_with(".mkv") {
            return "mkv".to_owned();
        }
        if path.ends_with(".mp3") {
            return "mp3".to_owned();
        }
        if path.ends_with(".ogg") || path.ends_with(".opus") {
            return "ogg".to_owned();
        }
    }
    String::new()
}

/// Normalize a video codec string (`avc1.640028` -> `h264`, `vp09.00.31.08` -> `vp9`, etc.).
pub fn normalize_vcodec(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("none") {
        return None;
    }
    let low = raw.to_ascii_lowercase();
    if low.contains("avc1")
        || low.contains("avc3")
        || low.contains("h264")
        || low.contains("h.264")
        || low.contains("x264")
    {
        return Some("h264".to_owned());
    }
    if low.contains("vp09") || low.contains("vp9") {
        return Some("vp9".to_owned());
    }
    if low.contains("vp08") || low.contains("vp8") {
        return Some("vp8".to_owned());
    }
    if low.contains("av01") || low.contains("av1") {
        return Some("av1".to_owned());
    }
    if low.contains("hev1")
        || low.contains("hvc1")
        || low.contains("hevc")
        || low.contains("h265")
        || low.contains("h.265")
    {
        return Some("hevc".to_owned());
    }
    Some(low)
}

/// Normalize an audio codec string (`mp4a.40.2` -> `aac`, `opus` -> `opus`, etc.).
pub fn normalize_acodec(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("none") {
        return None;
    }
    let low = raw.to_ascii_lowercase();
    if low.contains("mp4a.6b") || low.contains("mp3") {
        return Some("mp3".to_owned());
    }
    if low.contains("mp4a") || low.contains("aac") {
        return Some("aac".to_owned());
    }
    if low.contains("opus") {
        return Some("opus".to_owned());
    }
    if low.contains("vorbis") {
        return Some("vorbis".to_owned());
    }
    if low.contains("ec-3") || low.contains("eac3") || low.contains("e-ac-3") {
        return Some("eac3".to_owned());
    }
    if low.contains("ac-3") || low.contains("ac3") {
        return Some("ac3".to_owned());
    }
    if low.contains("flac") {
        return Some("flac".to_owned());
    }
    Some(low)
}

fn parse_codecs_from_mime(mime: &str) -> (Option<String>, Option<String>) {
    let is_audio_mime = mime.trim().to_ascii_lowercase().starts_with("audio/");
    let is_video_mime = mime.trim().to_ascii_lowercase().starts_with("video/");
    let Some(pos) = mime.to_ascii_lowercase().find("codecs=") else {
        return (None, None);
    };
    let rest = mime[pos + 7..].trim();
    let codecs_str = if let Some(stripped) = rest.strip_prefix('"') {
        stripped.split('"').next().unwrap_or("")
    } else {
        rest.split(';').next().unwrap_or("")
    };
    let mut vcodec = None;
    let mut acodec = None;
    for part in codecs_str
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let low = part.to_ascii_lowercase();
        let looks_audio = low.starts_with("mp4a")
            || low.contains("aac")
            || low.contains("opus")
            || low.contains("vorbis")
            || low.contains("ac-3")
            || low.contains("ec-3")
            || low.contains("flac")
            || low.contains("mp3");
        let looks_video = low.starts_with("avc")
            || low.starts_with("vp")
            || low.starts_with("av01")
            || low.starts_with("hev")
            || low.starts_with("hvc")
            || low.contains("h264")
            || low.contains("h265");
        if looks_audio && !looks_video {
            if acodec.is_none() {
                acodec = normalize_acodec(Some(part));
            }
        } else if looks_video {
            if vcodec.is_none() {
                vcodec = normalize_vcodec(Some(part));
            }
        } else if is_audio_mime && acodec.is_none() {
            acodec = normalize_acodec(Some(part));
        } else if is_video_mime && vcodec.is_none() {
            vcodec = normalize_vcodec(Some(part));
        }
    }
    (vcodec, acodec)
}

fn content_type_for(container: &str, is_hls: bool, audio_only: bool) -> String {
    if is_hls {
        return "application/vnd.apple.mpegurl".to_owned();
    }
    match (container, audio_only) {
        ("mp4", true) => "audio/mp4".to_owned(),
        ("mp4", false) => "video/mp4".to_owned(),
        ("webm", true) => "audio/webm".to_owned(),
        ("webm", false) => "video/webm".to_owned(),
        ("ts", _) => "video/mp2t".to_owned(),
        ("mkv", _) => "video/x-matroska".to_owned(),
        ("mp3", _) => "audio/mpeg".to_owned(),
        ("ogg", _) => "audio/ogg".to_owned(),
        (_, true) => "audio/mp4".to_owned(),
        (_, false) => "video/mp4".to_owned(),
    }
}

struct ShorthandCodec {
    container: String,
    vcodec: Option<String>,
    acodec: Option<String>,
    is_hls: bool,
}

fn infer_from_shorthand_codec(codec_str: Option<&str>, url: &str) -> Option<ShorthandCodec> {
    let s = codec_str?.trim().to_ascii_lowercase();
    if s.is_empty() {
        return None;
    }
    let make = |c: &str, v: Option<&str>, a: Option<&str>, is_hls: bool| ShorthandCodec {
        container: c.to_owned(),
        vcodec: v.map(str::to_owned),
        acodec: a.map(str::to_owned),
        is_hls,
    };
    match s.as_str() {
        "h264+aac" | "mp4" => Some(make("mp4", Some("h264"), Some("aac"), false)),
        "vp9+opus" | "webm" => Some(make("webm", Some("vp9"), Some("opus"), false)),
        "av1+opus" => Some(make("webm", Some("av1"), Some("opus"), false)),
        "mpegts" | "hls-ts" | "hls" => Some(make("ts", Some("h264"), Some("aac"), true)),
        "aac" | "m4a" => Some(make("mp4", None, Some("aac"), false)),
        "opus" => Some(make("webm", None, Some("opus"), false)),
        _ => {
            let (v_part, a_part) = s.split_once('+')?;
            let cont = normalize_container(None, None, url, false);
            Some(ShorthandCodec {
                container: if cont.is_empty() {
                    "mp4".to_owned()
                } else {
                    cont
                },
                vcodec: normalize_vcodec(Some(v_part)),
                acodec: normalize_acodec(Some(a_part)),
                is_hls: false,
            })
        }
    }
}

fn non_empty_str(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn candidate_from_format_obj(f: &Value, default_muxed_video: bool) -> Option<FormatCandidate> {
    let url = non_empty_str(
        f.get("url")
            .or_else(|| f.get("directUrl"))
            .or_else(|| f.get("mediaUrl"))
            .or_else(|| f.get("streamUrl")),
    )?
    .to_owned();
    let id = {
        let raw = value_as_id(f.get("id").or_else(|| f.get("itag")));
        if raw.is_empty() { "0".to_owned() } else { raw }
    };
    if is_timeline_strip(&id) {
        return None;
    }

    let proto = non_empty_str(f.get("proto").or_else(|| f.get("protocol")));
    let mime = non_empty_str(
        f.get("mimeType")
            .or_else(|| f.get("mime_type"))
            .or_else(|| f.get("contentType")),
    );
    let ext = non_empty_str(f.get("ext").or_else(|| f.get("container")));
    let shorthand = infer_from_shorthand_codec(non_empty_str(f.get("codec")), &url);

    let is_hls = f
        .get("hls")
        .or_else(|| f.get("isHls"))
        .or_else(|| f.get("is_hls"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || shorthand.as_ref().is_some_and(|sh| sh.is_hls)
        || non_empty_str(f.get("kind")).is_some_and(|k| k.eq_ignore_ascii_case("hls-ts"))
        || ext.is_some_and(|e| e.eq_ignore_ascii_case("hls") || e.eq_ignore_ascii_case("m3u8"))
        || is_hls_stream(&url, proto, mime);

    let mut container = normalize_container(ext, mime, &url, is_hls);
    if container.is_empty()
        && let Some(ref sh) = shorthand
    {
        container = sh.container.clone();
    }
    let (mime_v, mime_a) = mime.map(parse_codecs_from_mime).unwrap_or((None, None));

    let raw_v = non_empty_str(f.get("vcodec")).or_else(|| non_empty_str(f.get("video")));
    let raw_a = non_empty_str(f.get("acodec"))
        .or_else(|| non_empty_str(f.get("audio")))
        .or_else(|| non_empty_str(f.get("audioCodec")));

    let mut vcodec = match raw_v {
        Some(v) => normalize_vcodec(Some(v)),
        None => mime_v.or_else(|| shorthand.as_ref().and_then(|sh| sh.vcodec.clone())),
    };
    let mut acodec = match raw_a {
        Some(a) => normalize_acodec(Some(a)),
        None => mime_a.or_else(|| shorthand.as_ref().and_then(|sh| sh.acodec.clone())),
    };

    // Infer missing codec tags for muxed/container-only entries (e.g., direct MP4/WebM/HLS links).
    let explicit_v_none = raw_v.is_some_and(|v| v.eq_ignore_ascii_case("none"));
    let explicit_a_none = raw_a.is_some_and(|a| a.eq_ignore_ascii_case("none"));
    let no_explicit_codecs = raw_v.is_none() && raw_a.is_none() && shorthand.is_none();
    let height = value_as_u64(f.get("height")).unwrap_or(0) as u32;
    let width = value_as_u64(f.get("width")).unwrap_or(0) as u32;
    let fps = value_as_u64(f.get("fps")).unwrap_or(0) as u32;
    let bitrate = value_as_u64(
        f.get("bitrate")
            .or_else(|| f.get("tbr"))
            .or_else(|| f.get("averageBitrate")),
    )
    .unwrap_or(0);
    let filesize = value_as_u64(f.get("filesize").or_else(|| f.get("contentLength"))).unwrap_or(0);

    let mime_is_audio = mime.is_some_and(|m| m.to_ascii_lowercase().starts_with("audio/"))
        || url.to_ascii_lowercase().ends_with(".m4a");
    if vcodec.is_none()
        && !explicit_v_none
        && !mime_is_audio
        && (default_muxed_video || no_explicit_codecs || height > 0)
    {
        vcodec = match container.as_str() {
            "mp4" | "ts" => Some("h264".to_owned()),
            "webm" => Some("vp9".to_owned()),
            _ => None,
        };
    }
    if acodec.is_none()
        && !explicit_a_none
        && (default_muxed_video || no_explicit_codecs || mime_is_audio)
    {
        acodec = match container.as_str() {
            "mp4" | "ts" => Some("aac".to_owned()),
            "webm" => Some("opus".to_owned()),
            _ => None,
        };
    }

    let mime_type = mime
        .map(|m| m.split(';').next().unwrap_or(m).trim().to_owned())
        .unwrap_or_else(|| content_type_for(&container, is_hls, vcodec.is_none()));

    Some(FormatCandidate {
        id,
        url,
        container,
        vcodec,
        acodec,
        height,
        width,
        fps,
        bitrate,
        filesize,
        is_hls,
        mime_type,
    })
}

/// Extract format candidates from a `ubit info --json` object (`{ "formats": [...] }`) or array.
pub fn candidates_from_ubit(value: &Value) -> Vec<FormatCandidate> {
    let arr = value
        .get("formats")
        .and_then(Value::as_array)
        .or_else(|| value.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    arr.iter()
        .filter_map(|item| candidate_from_format_obj(item, false))
        .collect()
}

/// Extract format candidates from a YouTube InnerTube player JSON payload (`streamingData`).
pub fn candidates_from_innertube(value: &Value) -> Vec<FormatCandidate> {
    let sd = value.get("streamingData").unwrap_or(value);
    let mut out = Vec::new();
    if let Some(muxed) = sd.get("formats").and_then(Value::as_array) {
        for item in muxed {
            if let Some(c) = candidate_from_format_obj(item, true) {
                out.push(c);
            }
        }
    }
    if let Some(adaptive) = sd.get("adaptiveFormats").and_then(Value::as_array) {
        for item in adaptive {
            if let Some(c) = candidate_from_format_obj(item, false) {
                out.push(c);
            }
        }
    }
    if let Some(hls_url) = sd
        .get("hlsManifestUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|u| !u.is_empty())
    {
        out.push(candidate_from_direct_url(
            hls_url,
            Some("application/vnd.apple.mpegurl"),
            Some("h264"),
            Some("aac"),
            None,
        ));
    }
    out
}

/// Extract format candidates from either an InnerTube payload, a `ubit` info payload, or a format array.
pub fn candidates_from_value(value: &Value) -> Vec<FormatCandidate> {
    if value.get("streamingData").is_some() || value.get("adaptiveFormats").is_some() {
        return candidates_from_innertube(value);
    }
    if value.get("formats").and_then(Value::as_array).is_some() || value.is_array() {
        return candidates_from_ubit(value);
    }
    if let Some(url) = value
        .get("url")
        .or_else(|| value.get("mediaUrl"))
        .or_else(|| value.get("streamUrl"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|u| !u.is_empty())
    {
        let ct = value
            .get("contentType")
            .or_else(|| value.get("mimeType"))
            .and_then(Value::as_str);
        let vc = value.get("vcodec").and_then(Value::as_str);
        let ac = value.get("acodec").and_then(Value::as_str);
        let height = value_as_u64(value.get("height")).map(|h| h as u32);
        return vec![candidate_from_direct_url(url, ct, vc, ac, height)];
    }
    Vec::new()
}

/// Build a single [`FormatCandidate`] from a direct media URL and optional metadata hints.
pub fn candidate_from_direct_url(
    url: &str,
    content_type: Option<&str>,
    vcodec: Option<&str>,
    acodec: Option<&str>,
    height: Option<u32>,
) -> FormatCandidate {
    let trimmed = url.trim();
    let is_hls = is_hls_stream(trimmed, None, content_type);
    let mut container = normalize_container(None, content_type, trimmed, is_hls);
    if container.is_empty() {
        // Local relay `/v1/blob?...` URLs without extension default to mp4 when no incompatible
        // container or MIME type is indicated, matching the receiver's `inferContentType`.
        container = "mp4".to_owned();
    }
    let (mime_v, mime_a) = content_type
        .map(parse_codecs_from_mime)
        .unwrap_or((None, None));
    let mime_is_audio =
        content_type.is_some_and(|m| m.trim().to_ascii_lowercase().starts_with("audio/"));
    let vcodec = vcodec.map(str::trim).filter(|s| !s.is_empty());
    let acodec = acodec.map(str::trim).filter(|s| !s.is_empty());
    let explicit_v_none = vcodec.is_some_and(|v| v.eq_ignore_ascii_case("none"));
    let explicit_a_none = acodec.is_some_and(|a| a.eq_ignore_ascii_case("none"));

    let resolved_v = match vcodec {
        Some(v) => normalize_vcodec(Some(v)),
        None => mime_v.or_else(|| {
            if explicit_v_none || mime_is_audio {
                None
            } else {
                match container.as_str() {
                    "mp4" | "ts" => Some("h264".to_owned()),
                    "webm" => Some("vp9".to_owned()),
                    "mkv" => Some("h264".to_owned()),
                    _ => None,
                }
            }
        }),
    };
    let resolved_a = match acodec {
        Some(a) => normalize_acodec(Some(a)),
        None => mime_a.or_else(|| {
            if explicit_a_none {
                None
            } else {
                match container.as_str() {
                    "mp4" | "ts" => Some("aac".to_owned()),
                    "webm" => Some("opus".to_owned()),
                    "mp3" => Some("mp3".to_owned()),
                    "ogg" => Some("vorbis".to_owned()),
                    _ => Some("aac".to_owned()),
                }
            }
        }),
    };
    let mime_type = content_type
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|m| m.split(';').next().unwrap_or(m).trim().to_owned())
        .unwrap_or_else(|| content_type_for(&container, is_hls, resolved_v.is_none()));

    FormatCandidate {
        id: "direct".to_owned(),
        url: trimmed.to_owned(),
        container,
        vcodec: resolved_v,
        acodec: resolved_a,
        height: height.unwrap_or(0),
        width: 0,
        fps: 0,
        bitrate: 0,
        filesize: 0,
        is_hls,
        mime_type,
    }
}

/// `normalizeFromMediaProbe` for a library file: its container, first tracks and height as
/// [`media_info`](crate::resolution::media_info) read them from the file. A file that the probe
/// could not read keeps an unknown container, so no profile takes it.
pub(crate) fn candidate_from_media_info(url: &str, info: Option<&MediaInfo>) -> FormatCandidate {
    let codec = |name: Option<String>| Some(name.unwrap_or_else(|| "unknown".to_owned()));
    let video = info.and_then(|info| info.video.first());
    let audio = info.and_then(|info| info.audio.first());
    let vcodec = video.and_then(|track| codec(normalize_vcodec(track.codec.as_deref())));
    let acodec = audio.and_then(|track| codec(normalize_acodec(track.codec.as_deref())));
    let container = match info.map(|info| info.container.as_str()) {
        None => "unknown".to_owned(),
        // `normalize_container` takes a .mov link for an MP4. The app refuses a QuickTime file.
        Some("mov") => "mov".to_owned(),
        Some(name) => normalize_container(Some(name), None, url, false),
    };
    FormatCandidate {
        id: "library".to_owned(),
        url: url.to_owned(),
        mime_type: content_type_for(&container, false, vcodec.is_none()),
        container,
        vcodec,
        acodec,
        height: video
            .and_then(|track| track.height)
            .and_then(|height| u32::try_from(height).ok())
            .unwrap_or(0),
        width: 0,
        fps: 0,
        bitrate: 0,
        filesize: 0,
        is_hls: false,
    }
}

fn check_candidate_compatibility(c: &FormatCandidate, profile: &DeviceProfile) -> Option<String> {
    if c.url.trim().is_empty() {
        return Some("missing url".to_owned());
    }
    if c.is_hls && !profile.hls {
        return Some("hls not supported on device".to_owned());
    }
    let container = if c.container.is_empty() {
        normalize_container(None, Some(&c.mime_type), &c.url, c.is_hls)
    } else {
        c.container.to_ascii_lowercase()
    };
    if !profile.supports_container(&container) {
        return Some(format!("unsupported container '{container}'"));
    }
    if let Some(ref vc) = c.vcodec {
        if !profile.supports_video(vc) {
            return Some(format!("unsupported video codec '{vc}'"));
        }
        if !profile.allows_height(c.height) {
            return Some(format!(
                "height {}p exceeds device max {}p",
                c.height, profile.max_height
            ));
        }
    }
    if let Some(ref ac) = c.acodec
        && !profile.supports_audio(ac)
    {
        return Some(format!("unsupported audio codec '{ac}'"));
    }
    if c.vcodec.is_none() && c.acodec.is_none() {
        return Some("no audio or video track".to_owned());
    }
    None
}

fn fps_rank(height: u32, fps: u32, max_height: u32) -> u64 {
    // 2nd-gen H.264 L4.1 prefers 1080p30 over 1080p60 and 720p60 at 720p.
    if max_height <= 1080 {
        if height >= 1080 {
            if fps == 0 || fps <= 31 {
                3
            } else if fps <= 61 {
                2
            } else {
                1
            }
        } else if height >= 720 {
            if fps <= 61 { 3 } else { 2 }
        } else if height >= 480 {
            2
        } else {
            1
        }
    } else if (50..=61).contains(&fps) {
        3
    } else {
        2
    }
}

fn video_score(c: &FormatCandidate, profile: &DeviceProfile) -> (u64, u64, u64, u64, u64, u64) {
    let direct_non_hls = u64::from(!c.is_hls);
    let container_pref = match c.container.as_str() {
        "mp4" => 3,
        "ts" => 2,
        _ => 1,
    };
    let codec_pref = match c.vcodec.as_deref() {
        Some("h264") => 3,
        Some("vp9") => 2,
        Some("av1") => 1,
        _ => 0,
    };
    let height = u64::from(c.height);
    let fps_r = fps_rank(c.height, c.fps, profile.max_height);
    (
        height,
        direct_non_hls,
        container_pref,
        codec_pref,
        fps_r,
        c.bitrate,
    )
}

fn audio_score(c: &FormatCandidate) -> (u64, u64, u64, u64, u64) {
    let is_itag_140 = u64::from(c.id == "140");
    let aac_mp4 = u64::from(c.acodec.as_deref() == Some("aac") && c.container == "mp4");
    let hi_bitrate = u64::from(c.bitrate >= 96_000);
    let non_hls = u64::from(!c.is_hls);
    (is_itag_140, aac_mp4, hi_bitrate, non_hls, c.bitrate)
}

fn summarize_formats(formats: &[FormatCandidate], profile: &DeviceProfile) -> Vec<FormatSummary> {
    formats
        .iter()
        .map(|f| {
            let reason = check_candidate_compatibility(f, profile)
                .unwrap_or_else(|| "compatible track missing pair".to_owned());
            FormatSummary {
                id: f.id.clone(),
                container: f.container.clone(),
                vcodec: f.vcodec.clone(),
                acodec: f.acodec.clone(),
                height: f.height,
                fps: f.fps,
                is_hls: f.is_hls,
                reason,
            }
        })
        .collect()
}

/// Strictly select the best playable rendition for `profile`, or fail closed with
/// `ResolveError { error: "not playable on this device", formats }`.
pub fn resolve_for_profile(
    formats: &[FormatCandidate],
    profile: &DeviceProfile,
) -> Result<ResolvedRendition, ResolveError> {
    if formats.is_empty() {
        return Err(ResolveError {
            error: NOT_PLAYABLE_ERROR.to_owned(),
            formats: Vec::new(),
        });
    }

    let has_any_video = formats.iter().any(|f| f.vcodec.is_some());
    let mut muxed_av: Vec<&FormatCandidate> = Vec::new();
    let mut video_only: Vec<&FormatCandidate> = Vec::new();
    let mut audio_only: Vec<&FormatCandidate> = Vec::new();

    for candidate in formats {
        if check_candidate_compatibility(candidate, profile).is_some() {
            continue;
        }
        match (&candidate.vcodec, &candidate.acodec) {
            (Some(_), Some(_)) => muxed_av.push(candidate),
            (Some(_), None) => video_only.push(candidate),
            (None, Some(_)) => audio_only.push(candidate),
            (None, None) => {}
        }
    }

    // 1. Prefer compatible muxed A/V (single URL directly playable by Cast <video> with no remux).
    if let Some(best) = muxed_av.into_iter().max_by_key(|c| video_score(c, profile)) {
        return Ok(ResolvedRendition {
            url: best.url.clone(),
            content_type: content_type_for(&best.container, best.is_hls, false),
            container: best.container.clone(),
            vcodec: best.vcodec.clone(),
            acodec: best.acodec.clone(),
            height: best.height,
            fps: best.fps,
            is_hls: best.is_hls,
            muxed: true,
            video_id: best.id.clone(),
            audio_url: None,
            audio_id: None,
        });
    }

    // 2. Compatible adaptive video + compatible audio pair (preferring MP4 H.264 + itag 140 AAC).
    if let (Some(best_v), Some(best_a)) = (
        video_only
            .into_iter()
            .max_by_key(|c| video_score(c, profile)),
        audio_only.iter().copied().max_by_key(|c| audio_score(c)),
    ) {
        return Ok(ResolvedRendition {
            url: best_v.url.clone(),
            content_type: content_type_for(&best_v.container, best_v.is_hls, false),
            container: best_v.container.clone(),
            vcodec: best_v.vcodec.clone(),
            acodec: best_a.acodec.clone(),
            height: best_v.height,
            fps: best_v.fps,
            is_hls: best_v.is_hls,
            muxed: false,
            video_id: best_v.id.clone(),
            audio_url: Some(best_a.url.clone()),
            audio_id: Some(best_a.id.clone()),
        });
    }

    // 3. Audio-only sources (when the source itself has no video tracks at all).
    if !has_any_video && let Some(best_a) = audio_only.into_iter().max_by_key(|c| audio_score(c)) {
        return Ok(ResolvedRendition {
            url: best_a.url.clone(),
            content_type: content_type_for(&best_a.container, best_a.is_hls, true),
            container: best_a.container.clone(),
            vcodec: None,
            acodec: best_a.acodec.clone(),
            height: 0,
            fps: 0,
            is_hls: best_a.is_hls,
            muxed: true,
            video_id: best_a.id.clone(),
            audio_url: None,
            audio_id: None,
        });
    }

    Err(ResolveError {
        error: NOT_PLAYABLE_ERROR.to_owned(),
        formats: summarize_formats(formats, profile),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn mixed_youtube_innertube_ladder_picks_mp4_h264_aac_on_gen2() {
        let payload = json!({
            "streamingData": {
                "formats": [
                    {
                        "itag": 18,
                        "url": "https://cdn.example/video-360p.mp4",
                        "mimeType": "video/mp4; codecs=\"avc1.42001E, mp4a.40.2\"",
                        "height": 360,
                        "fps": 30,
                        "bitrate": 500_000
                    },
                    {
                        "itag": 22,
                        "url": "https://cdn.example/video-720p.mp4",
                        "mimeType": "video/mp4; codecs=\"avc1.64001F, mp4a.40.2\"",
                        "height": 720,
                        "fps": 30,
                        "bitrate": 2_200_000
                    }
                ],
                "adaptiveFormats": [
                    {
                        "itag": 313,
                        "url": "https://cdn.example/video-2160p.webm",
                        "mimeType": "video/webm; codecs=\"vp09.00.51.08\"",
                        "height": 2160,
                        "fps": 30,
                        "bitrate": 14_000_000
                    },
                    {
                        "itag": 248,
                        "url": "https://cdn.example/video-1080p.webm",
                        "mimeType": "video/webm; codecs=\"vp09.00.40.08\"",
                        "height": 1080,
                        "fps": 30,
                        "bitrate": 3_500_000
                    },
                    {
                        "itag": 251,
                        "url": "https://cdn.example/audio.webm",
                        "mimeType": "audio/webm; codecs=\"opus\"",
                        "bitrate": 128_000
                    },
                    {
                        "itag": 140,
                        "url": "https://cdn.example/audio.m4a",
                        "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
                        "bitrate": 128_000
                    }
                ]
            }
        });
        let formats = candidates_from_value(&payload);
        let gen2 = DeviceProfile::legacy_cast();
        let picked = resolve_for_profile(&formats, &gen2).expect("compatible MP4 H.264/AAC");
        assert_eq!(picked.video_id, "22");
        assert_eq!(picked.container, "mp4");
        assert_eq!(picked.vcodec.as_deref(), Some("h264"));
        assert_eq!(picked.acodec.as_deref(), Some("aac"));
        assert_eq!(picked.height, 720);
        assert!(picked.muxed);
        assert!(!picked.is_hls);
    }

    #[test]
    fn adaptive_ubit_ladder_enforces_height_cap_and_prefers_itag_140() {
        let ubit_payload = json!({
            "formats": [
                {
                    "id": "timeline-0",
                    "url": "https://cdn.example/story.jpg",
                    "ext": "jpg",
                    "vcodec": "none",
                    "acodec": "none"
                },
                {
                    "id": "401",
                    "url": "https://cdn.example/av1-2160p.mp4",
                    "ext": "mp4",
                    "vcodec": "av01.0.12M.08",
                    "acodec": "none",
                    "height": 2160,
                    "fps": 30,
                    "bitrate": 12_000_000
                },
                {
                    "id": "299-4k",
                    "url": "https://cdn.example/h264-2160p.mp4",
                    "ext": "mp4",
                    "vcodec": "avc1.640033",
                    "acodec": "none",
                    "height": 2160,
                    "fps": 30,
                    "bitrate": 15_000_000
                },
                {
                    "id": "137",
                    "url": "https://cdn.example/h264-1080p.mp4",
                    "ext": "mp4",
                    "vcodec": "avc1.640028",
                    "acodec": "none",
                    "height": 1080,
                    "fps": 30,
                    "bitrate": 4_200_000
                },
                {
                    "id": "136",
                    "url": "https://cdn.example/h264-720p.mp4",
                    "ext": "mp4",
                    "vcodec": "avc1.4d401f",
                    "acodec": "none",
                    "height": 720,
                    "fps": 30,
                    "bitrate": 2_000_000
                },
                {
                    "id": "251",
                    "url": "https://cdn.example/opus.webm",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "bitrate": 160_000
                },
                {
                    "id": "139",
                    "url": "https://cdn.example/aac-low.m4a",
                    "ext": "m4a",
                    "vcodec": "none",
                    "acodec": "mp4a.40.5",
                    "bitrate": 48_000
                },
                {
                    "id": "140",
                    "url": "https://cdn.example/aac-140.m4a",
                    "ext": "m4a",
                    "vcodec": "none",
                    "acodec": "mp4a.40.2",
                    "bitrate": 128_000
                }
            ]
        });

        let formats = candidates_from_ubit(&ubit_payload);

        // 2nd-gen skips 2160p H.264 & AV1, picks 1080p H.264 + itag 140 AAC.
        let gen2 = DeviceProfile::legacy_cast();
        let picked_gen2 = resolve_for_profile(&formats, &gen2).expect("1080p H.264 + itag 140");
        assert_eq!(picked_gen2.video_id, "137");
        assert_eq!(picked_gen2.height, 1080);
        assert_eq!(picked_gen2.audio_id.as_deref(), Some("140"));
        assert_eq!(
            picked_gen2.audio_url.as_deref(),
            Some("https://cdn.example/aac-140.m4a")
        );

        // Ultra/4K accepts 2160p H.264 + itag 140 AAC.
        let ultra = DeviceProfile::ultra_4k();
        let picked_ultra = resolve_for_profile(&formats, &ultra).expect("2160p on ultra");
        assert_eq!(picked_ultra.video_id, "299-4k");
        assert_eq!(picked_ultra.height, 2160);
        assert_eq!(picked_ultra.audio_id.as_deref(), Some("140"));
    }

    #[test]
    fn webm_only_fails_closed_on_gen2() {
        let formats = candidates_from_ubit(&json!({
            "formats": [
                {
                    "id": "248",
                    "url": "https://cdn.example/video.webm",
                    "ext": "webm",
                    "vcodec": "vp09.00.40.08",
                    "acodec": "opus",
                    "height": 1080,
                    "fps": 30
                }
            ]
        }));
        let err = resolve_for_profile(&formats, &DeviceProfile::legacy_cast())
            .expect_err("WebM must fail closed on 2nd-gen");
        assert_eq!(err.error, NOT_PLAYABLE_ERROR);
        assert_eq!(err.formats.len(), 1);
        assert_eq!(err.formats[0].container, "webm");
    }

    #[test]
    fn hls_only_fails_closed_on_gen2_but_succeeds_on_4k() {
        let formats = candidates_from_ubit(&json!({
            "formats": [
                {
                    "id": "hls-1080",
                    "url": "https://cdn.example/master.m3u8",
                    "proto": "hls",
                    "ext": "mp4",
                    "vcodec": "avc1.640028",
                    "acodec": "mp4a.40.2",
                    "height": 1080,
                    "fps": 30
                }
            ]
        }));
        let err = resolve_for_profile(&formats, &DeviceProfile::legacy_cast())
            .expect_err("HLS must fail closed on 2nd-gen");
        assert_eq!(err.error, NOT_PLAYABLE_ERROR);
        assert!(!err.formats.is_empty());
        assert!(err.formats[0].is_hls);

        let ok = resolve_for_profile(&formats, &DeviceProfile::ultra_4k())
            .expect("HLS allowed on 4K/Ultra profile");
        assert!(ok.is_hls);
        assert_eq!(ok.container, "ts");
    }

    #[test]
    fn direct_webm_and_m3u8_urls_fail_closed_on_gen2() {
        let webm = vec![candidate_from_direct_url(
            "http://192.168.8.10:8174/media/clip.webm",
            None,
            None,
            None,
            Some(720),
        )];
        let err = resolve_for_profile(&webm, &DeviceProfile::legacy_cast()).unwrap_err();
        assert_eq!(err.error, NOT_PLAYABLE_ERROR);
        assert_eq!(err.formats.len(), 1);

        let hls = vec![candidate_from_direct_url(
            "https://cdn.example/live/index.m3u8",
            None,
            None,
            None,
            Some(1080),
        )];
        let err = resolve_for_profile(&hls, &DeviceProfile::legacy_cast()).unwrap_err();
        assert_eq!(err.error, NOT_PLAYABLE_ERROR);
        assert_eq!(err.formats.len(), 1);

        let mp4 = vec![candidate_from_direct_url(
            "http://192.168.8.10:8174/media/clip.mp4",
            None,
            None,
            None,
            Some(720),
        )];
        let ok = resolve_for_profile(&mp4, &DeviceProfile::legacy_cast()).unwrap();
        assert_eq!(ok.container, "mp4");
        assert_eq!(ok.content_type, "video/mp4");
    }

    #[test]
    fn height_cap_skips_2160p_and_picks_1080p_muxed() {
        let formats = candidates_from_ubit(&json!({
            "formats": [
                {
                    "id": "mp4-2160",
                    "url": "https://cdn.example/4k.mp4",
                    "ext": "mp4",
                    "vcodec": "avc1.640033",
                    "acodec": "mp4a.40.2",
                    "height": 2160,
                    "fps": 30
                },
                {
                    "id": "mp4-1080",
                    "url": "https://cdn.example/1080.mp4",
                    "ext": "mp4",
                    "vcodec": "avc1.640028",
                    "acodec": "mp4a.40.2",
                    "height": 1080,
                    "fps": 30
                }
            ]
        }));
        let picked = resolve_for_profile(&formats, &DeviceProfile::legacy_cast()).unwrap();
        assert_eq!(picked.video_id, "mp4-1080");
        assert_eq!(picked.height, 1080);
    }

    #[test]
    fn accepts_hls_container_with_empty_codecs_on_4k_and_shorthand_mp4_on_gen2() {
        let hls_formats = candidates_from_value(&json!({
            "formats": [{
                "url": "https://cdn.example/chunklist.m3u8",
                "container": "hls",
                "vcodec": "",
                "acodec": "",
                "hls": true,
                "height": 1080
            }]
        }));
        let hls_picked = resolve_for_profile(&hls_formats, &DeviceProfile::ultra_4k())
            .expect("HLS with empty vcodec/acodec must resolve on 4K");
        assert!(hls_picked.is_hls);
        assert_eq!(hls_picked.container, "ts");
        assert_eq!(hls_picked.vcodec.as_deref(), Some("h264"));
        assert_eq!(hls_picked.acodec.as_deref(), Some("aac"));
        assert_eq!(hls_picked.content_type, "application/vnd.apple.mpegurl");

        let mp4_formats = candidates_from_value(&json!({
            "formats": [{
                "id": "360p-mp4",
                "directUrl": "https://cdn.example/video.mp4",
                "codec": "h264+aac",
                "height": 360
            }]
        }));
        let mp4_picked = resolve_for_profile(&mp4_formats, &DeviceProfile::legacy_cast())
            .expect("shorthand h264+aac MP4 must resolve on gen-2");
        assert!(!mp4_picked.is_hls);
        assert_eq!(mp4_picked.container, "mp4");
        assert_eq!(mp4_picked.vcodec.as_deref(), Some("h264"));
        assert_eq!(mp4_picked.acodec.as_deref(), Some("aac"));
    }
}
