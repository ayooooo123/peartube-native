//! Optional `ffmpeg`-backed WebP artwork transcoding and ThumbHash generation with graceful
//! fallback when `ffmpeg` is unavailable or fails.
//!
//! Ported from `src/meta-transcode.js`.

use std::process::Stdio;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;

use crate::meta_image::{ArtHeader, encode_thumbhash, sniff_art_header};
use crate::meta_wire::MAX_ART_BYTES;

/// Target dimensions and WebP quality for a canonical artwork tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtTierSpec {
    pub w: u16,
    pub h: u16,
    pub q: u8,
}

pub const ART_TIER_POSTER: ArtTierSpec = ArtTierSpec {
    w: 300,
    h: 450,
    q: 80,
};
pub const ART_TIER_COVER: ArtTierSpec = ArtTierSpec {
    w: 500,
    h: 500,
    q: 82,
};
pub const ART_TIER_BACKDROP: ArtTierSpec = ArtTierSpec {
    w: 1280,
    h: 720,
    q: 78,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
const MIN_TIMEOUT: Duration = Duration::from_millis(100);

/// Resolve a tier name (`"poster"`, `"cover"`, `"backdrop"`) to its spec (defaults to poster).
pub fn art_tier_spec(tier: &str) -> ArtTierSpec {
    match tier {
        "cover" => ART_TIER_COVER,
        "backdrop" => ART_TIER_BACKDROP,
        _ => ART_TIER_POSTER,
    }
}

/// Output of `transcode_art_and_thumbhash`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscodeResult {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub width: u16,
    pub height: u16,
    pub thumb_hash: Vec<u8>,
    pub transcoded: bool,
}

fn thumb_dims(width: u16, height: u16) -> (usize, usize) {
    let max_dim = f64::from(width.max(height));
    let scale = (32.0 / max_dim).min(1.0);
    let tw = ((f64::from(width) * scale) + 0.5).floor().max(1.0) as usize;
    let th = ((f64::from(height) * scale) + 0.5).floor().max(1.0) as usize;
    (tw, th)
}

fn fallback_result(bytes: &[u8], sniffed: ArtHeader) -> TranscodeResult {
    TranscodeResult {
        bytes: bytes.to_vec(),
        mime: sniffed.mime,
        width: sniffed.width,
        height: sniffed.height,
        thumb_hash: Vec::new(),
        transcoded: false,
    }
}

async fn read_bounded(
    mut stdout: tokio::process::ChildStdout,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = stdout
            .read(&mut chunk)
            .await
            .map_err(|e| format!("ffmpeg stdout read failed: {e}"))?;
        if n == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(n) > max_bytes {
            return Err(format!("ffmpeg output exceeds {max_bytes} bytes"));
        }
        out.extend_from_slice(&chunk[..n]);
    }
}

async fn run_ffmpeg(
    bin: &str,
    args: &[String],
    input: &[u8],
    remaining: Duration,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    if remaining.is_zero() {
        return Err("ffmpeg timed out".to_owned());
    }
    let mut child = Command::new(bin)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("ffmpeg spawn failed: {e}"))?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "ffmpeg stdin unavailable".to_owned())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "ffmpeg stdout unavailable".to_owned())?;

    let work = async {
        let write_fut = async {
            let _ = stdin.write_all(input).await;
            let _ = stdin.shutdown().await;
            drop(stdin);
        };
        let ((), read_res) = tokio::join!(write_fut, read_bounded(stdout, max_bytes));
        let out = read_res?;
        let status = child
            .wait()
            .await
            .map_err(|e| format!("ffmpeg wait failed: {e}"))?;
        if !status.success() {
            return Err(format!("ffmpeg exited with status {status}"));
        }
        Ok(out)
    };

    match timeout(remaining, work).await {
        Ok(res) => res,
        Err(_) => {
            let _ = child.kill().await;
            Err("ffmpeg timed out".to_owned())
        }
    }
}

async fn transcode_inner(
    bytes: &[u8],
    sniffed: &ArtHeader,
    spec: ArtTierSpec,
    bin: &str,
    deadline: Instant,
) -> Result<TranscodeResult, String> {
    let webp_args = vec![
        "-hide_banner".to_owned(),
        "-loglevel".to_owned(),
        "error".to_owned(),
        "-i".to_owned(),
        "pipe:0".to_owned(),
        "-frames:v".to_owned(),
        "1".to_owned(),
        "-vf".to_owned(),
        format!(
            "scale={}:{}:force_original_aspect_ratio=decrease",
            spec.w, spec.h
        ),
        "-c:v".to_owned(),
        "libwebp".to_owned(),
        "-q:v".to_owned(),
        spec.q.to_string(),
        "-f".to_owned(),
        "webp".to_owned(),
        "pipe:1".to_owned(),
    ];
    let rem = deadline.saturating_duration_since(Instant::now());
    let webp_bytes = run_ffmpeg(bin, &webp_args, bytes, rem, MAX_ART_BYTES).await?;
    let out_info = sniff_art_header(&webp_bytes)
        .filter(|h| h.mime == "image/webp")
        .ok_or_else(|| "ffmpeg did not produce valid WebP".to_owned())?;

    let (tw, th) = thumb_dims(sniffed.width, sniffed.height);
    let expected_rgba = tw * th * 4;
    let rgba_args = vec![
        "-hide_banner".to_owned(),
        "-loglevel".to_owned(),
        "error".to_owned(),
        "-i".to_owned(),
        "pipe:0".to_owned(),
        "-frames:v".to_owned(),
        "1".to_owned(),
        "-vf".to_owned(),
        format!("scale={tw}:{th}"),
        "-f".to_owned(),
        "rawvideo".to_owned(),
        "-pix_fmt".to_owned(),
        "rgba".to_owned(),
        "pipe:1".to_owned(),
    ];
    let rem2 = deadline.saturating_duration_since(Instant::now());
    let rgba = run_ffmpeg(bin, &rgba_args, bytes, rem2, expected_rgba).await?;
    if rgba.len() != expected_rgba {
        return Err("ffmpeg returned wrong RGBA byte length".to_owned());
    }
    let thumb_hash = encode_thumbhash(tw, th, &rgba)?;
    Ok(TranscodeResult {
        bytes: webp_bytes,
        mime: "image/webp".to_owned(),
        width: out_info.width,
        height: out_info.height,
        thumb_hash,
        transcoded: true,
    })
}

/// Transcode artwork into a canonical WebP tier and compute its `<= 25`-byte ThumbHash.
///
/// Rejects invalid or oversized artwork inputs (`Err`). If `ffmpeg` is missing, times out, or
/// fails, gracefully returns `Ok` with the original verified image and `transcoded = false`.
pub async fn transcode_art_and_thumbhash(
    bytes: &[u8],
    kind: &str,
    ffmpeg_bin: Option<&str>,
) -> Result<TranscodeResult, String> {
    transcode_art_and_thumbhash_with_timeout(bytes, kind, ffmpeg_bin, DEFAULT_TIMEOUT).await
}

/// Same as `transcode_art_and_thumbhash`, with an explicit overall timeout.
pub async fn transcode_art_and_thumbhash_with_timeout(
    bytes: &[u8],
    kind: &str,
    ffmpeg_bin: Option<&str>,
    limit: Duration,
) -> Result<TranscodeResult, String> {
    let sniffed =
        sniff_art_header(bytes).ok_or_else(|| "Invalid or oversized artwork bytes".to_owned())?;
    let spec = art_tier_spec(kind);
    let env_bin = std::env::var("PEARTUBE_FFMPEG_BIN").ok();
    let bin = ffmpeg_bin
        .or(env_bin.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("ffmpeg");
    let effective = limit.max(MIN_TIMEOUT);
    let Some(deadline) = Instant::now().checked_add(effective) else {
        return Ok(fallback_result(bytes, sniffed));
    };

    match transcode_inner(bytes, &sniffed, spec, bin, deadline).await {
        Ok(res) => Ok(res),
        Err(_) => Ok(fallback_result(bytes, sniffed)),
    }
}
