//! Pure-Rust artwork header sniffer (WebP VP8X/VP8L/VP8, PNG IHDR, JPEG SOF0/1/2)
//! and ThumbHash encoder (Evan Wallace's compact specification, <= 25 bytes, zero deps).
//!
//! Ported from `src/meta-image.js` for byte-identical output.

use std::f64::consts::PI;

use serde::{Deserialize, Serialize};

use crate::meta_wire::{ART_MIME_JPEG, ART_MIME_PNG, ART_MIME_WEBP, MAX_ART_BYTES};

const PNG_SIG: [u8; 8] = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];

/// Sniffed artwork container MIME type and pixel dimensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtHeader {
    pub mime: String,
    pub mime_code: u8,
    pub width: u16,
    pub height: u16,
}

fn header_if_valid(mime: &str, mime_code: u8, width: u32, height: u32) -> Option<ArtHeader> {
    let w = u16::try_from(width).ok()?;
    let h = u16::try_from(height).ok()?;
    if w == 0 || h == 0 {
        return None;
    }
    Some(ArtHeader {
        mime: mime.to_owned(),
        mime_code,
        width: w,
        height: h,
    })
}

fn sniff_webp(buf: &[u8]) -> Option<ArtHeader> {
    if buf.len() < 16 || buf.get(0..4) != Some(b"RIFF") || buf.get(8..12) != Some(b"WEBP") {
        return None;
    }
    match buf.get(12..16)? {
        b"VP8X" => {
            if buf.len() < 30 {
                return None;
            }
            let width =
                1 + (u32::from(buf[24]) | (u32::from(buf[25]) << 8) | (u32::from(buf[26]) << 16));
            let height =
                1 + (u32::from(buf[27]) | (u32::from(buf[28]) << 8) | (u32::from(buf[29]) << 16));
            header_if_valid("image/webp", ART_MIME_WEBP, width, height)
        }
        b"VP8L" => {
            if buf.len() < 25 || buf[20] != 0x2f {
                return None;
            }
            let bits = u32::from_le_bytes([buf[21], buf[22], buf[23], buf[24]]);
            let width = (bits & 0x3fff) + 1;
            let height = ((bits >> 14) & 0x3fff) + 1;
            header_if_valid("image/webp", ART_MIME_WEBP, width, height)
        }
        b"VP8 " => {
            if buf.len() < 30 || (buf[20] & 1) != 0 {
                return None;
            }
            if buf[23] != 0x9d || buf[24] != 0x01 || buf[25] != 0x2a {
                return None;
            }
            let width = u32::from(u16::from_le_bytes([buf[26], buf[27]]) & 0x3fff);
            let height = u32::from(u16::from_le_bytes([buf[28], buf[29]]) & 0x3fff);
            header_if_valid("image/webp", ART_MIME_WEBP, width, height)
        }
        _ => None,
    }
}

fn sniff_png(buf: &[u8]) -> Option<ArtHeader> {
    if buf.len() < 24 || buf.get(0..8) != Some(&PNG_SIG[..]) || buf.get(12..16) != Some(b"IHDR") {
        return None;
    }
    let width = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]);
    let height = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);
    header_if_valid("image/png", ART_MIME_PNG, width, height)
}

fn is_standalone_jpeg_marker(marker: u8) -> bool {
    marker == 0x01 || (0xd0..=0xd8).contains(&marker)
}

fn sniff_jpeg(buf: &[u8]) -> Option<ArtHeader> {
    if buf.len() < 4 || buf[0] != 0xff || buf[1] != 0xd8 {
        return None;
    }
    let mut pos = 2;
    while pos < buf.len() {
        if buf[pos] != 0xff {
            return None;
        }
        while pos < buf.len() && buf[pos] == 0xff {
            pos += 1;
        }
        let marker = *buf.get(pos)?;
        pos += 1;
        if marker == 0xd9 || marker == 0xda {
            return None;
        }
        if is_standalone_jpeg_marker(marker) {
            continue;
        }
        let len_hi = *buf.get(pos)?;
        let len_lo = *buf.get(pos + 1)?;
        let seg_len = usize::from(u16::from_be_bytes([len_hi, len_lo]));
        if seg_len < 2 || pos.checked_add(seg_len)? > buf.len() {
            return None;
        }
        if matches!(marker, 0xc0..=0xc2) {
            if seg_len < 7 {
                return None;
            }
            let height = u32::from(u16::from_be_bytes([buf[pos + 3], buf[pos + 4]]));
            let width = u32::from(u16::from_be_bytes([buf[pos + 5], buf[pos + 6]]));
            return header_if_valid("image/jpeg", ART_MIME_JPEG, width, height);
        }
        pos += seg_len;
    }
    None
}

/// Sniff WebP (VP8X/VP8L/VP8), PNG (IHDR), or JPEG (SOF0/1/2) artwork headers.
///
/// Strictly rejects empty, truncated, non-image, zero-dimension, or oversized (`> MAX_ART_BYTES`)
/// buffers.
pub fn sniff_art_header(bytes: &[u8]) -> Option<ArtHeader> {
    if bytes.len() < 12 || bytes.len() > MAX_ART_BYTES {
        return None;
    }
    sniff_webp(bytes)
        .or_else(|| sniff_png(bytes))
        .or_else(|| sniff_jpeg(bytes))
}

// --- ThumbHash encoder ---

fn js_round_u32(x: f64) -> u32 {
    (x + 0.5).floor().max(0.0) as u32
}

fn dct_coeff(channel: &[f64], w: usize, h: usize, cx: usize, cy: usize) -> f64 {
    let wf = w as f64;
    let hf = h as f64;
    let mut fx = vec![0.0f64; w];
    for (x, slot) in fx.iter_mut().enumerate() {
        *slot = ((PI / wf) * (cx as f64) * (x as f64 + 0.5)).cos();
    }
    let mut sum = 0.0f64;
    for y in 0..h {
        let fy = ((PI / hf) * (cy as f64) * (y as f64 + 0.5)).cos();
        let row = y * w;
        for (x, &fxx) in fx.iter().enumerate() {
            sum += channel[row + x] * fxx * fy;
        }
    }
    sum / (wf * hf)
}

fn encode_dct_channel(
    channel: &[f64],
    w: usize,
    h: usize,
    nx: usize,
    ny: usize,
) -> (f64, Vec<f64>, f64) {
    let mut dc = 0.0f64;
    let mut ac = Vec::new();
    let mut scale = 0.0f64;
    for cy in 0..ny {
        let mut cx = 0;
        while cx * ny < nx * (ny - cy) {
            let f = dct_coeff(channel, w, h, cx, cy);
            if cx != 0 || cy != 0 {
                ac.push(f);
                scale = scale.max(f.abs());
            } else {
                dc = f;
            }
            cx += 1;
        }
    }
    if scale > 0.0 {
        for v in &mut ac {
            *v = 0.5 + (0.5 / scale) * *v;
        }
    }
    (dc, ac, scale)
}

struct LpqaChannels {
    l: Vec<f64>,
    p: Vec<f64>,
    q: Vec<f64>,
    a: Vec<f64>,
    has_alpha: bool,
}

fn rgba_to_lpqa(pixels: usize, rgba: &[u8]) -> LpqaChannels {
    let mut avg_r = 0.0f64;
    let mut avg_g = 0.0f64;
    let mut avg_b = 0.0f64;
    let mut avg_a = 0.0f64;
    for i in 0..pixels {
        let j = i * 4;
        let alpha = f64::from(rgba[j + 3]) / 255.0;
        avg_r += (alpha / 255.0) * f64::from(rgba[j]);
        avg_g += (alpha / 255.0) * f64::from(rgba[j + 1]);
        avg_b += (alpha / 255.0) * f64::from(rgba[j + 2]);
        avg_a += alpha;
    }
    if avg_a > 0.0 {
        avg_r /= avg_a;
        avg_g /= avg_a;
        avg_b /= avg_a;
    }
    let has_alpha = avg_a < (pixels as f64);
    let mut l = vec![0.0f64; pixels];
    let mut p = vec![0.0f64; pixels];
    let mut q = vec![0.0f64; pixels];
    let mut a = vec![0.0f64; pixels];
    for i in 0..pixels {
        let j = i * 4;
        let alpha = f64::from(rgba[j + 3]) / 255.0;
        let r = avg_r * (1.0 - alpha) + (alpha / 255.0) * f64::from(rgba[j]);
        let g = avg_g * (1.0 - alpha) + (alpha / 255.0) * f64::from(rgba[j + 1]);
        let b = avg_b * (1.0 - alpha) + (alpha / 255.0) * f64::from(rgba[j + 2]);
        l[i] = (r + g + b) / 3.0;
        p[i] = (r + g) / 2.0 - b;
        q[i] = r - g;
        a[i] = alpha;
    }
    LpqaChannels {
        l,
        p,
        q,
        a,
        has_alpha,
    }
}

/// Encode an RGBA image (`w` and `h` in `1..=100`) into a deterministic ThumbHash (`<= 25` bytes).
pub fn encode_thumbhash(w: usize, h: usize, rgba: &[u8]) -> Result<Vec<u8>, String> {
    if !(1..=100).contains(&w) || !(1..=100).contains(&h) {
        return Err("ThumbHash dimensions must be integers in 1..100".to_owned());
    }
    let pixels = w * h;
    if rgba.len() < pixels * 4 {
        return Err("ThumbHash RGBA buffer is too short for dimensions".to_owned());
    }

    let ch = rgba_to_lpqa(pixels, rgba);
    let l_limit = if ch.has_alpha { 5.0 } else { 7.0 };
    let max_dim = w.max(h) as f64;
    let lx = js_round_u32((l_limit * (w as f64)) / max_dim).max(1) as usize;
    let ly = js_round_u32((l_limit * (h as f64)) / max_dim).max(1) as usize;

    let (l_dc, l_ac, l_scale) = encode_dct_channel(&ch.l, w, h, lx.max(3), ly.max(3));
    let (p_dc, p_ac, p_scale) = encode_dct_channel(&ch.p, w, h, 3, 3);
    let (q_dc, q_ac, q_scale) = encode_dct_channel(&ch.q, w, h, 3, 3);
    let (a_dc, a_ac, a_scale) = if ch.has_alpha {
        encode_dct_channel(&ch.a, w, h, 5, 5)
    } else {
        (0.0, Vec::new(), 0.0)
    };

    let is_landscape = w > h;
    let header24 = js_round_u32(63.0 * l_dc)
        | (js_round_u32(31.5 + 31.5 * p_dc) << 6)
        | (js_round_u32(31.5 + 31.5 * q_dc) << 12)
        | (js_round_u32(31.0 * l_scale) << 18)
        | if ch.has_alpha { 1 << 23 } else { 0 };
    let header16 = (if is_landscape { ly } else { lx } as u32)
        | (js_round_u32(63.0 * p_scale) << 3)
        | (js_round_u32(63.0 * q_scale) << 9)
        | if is_landscape { 1 << 15 } else { 0 };

    let ac_lists: [&[f64]; 4] = [&l_ac, &p_ac, &q_ac, &a_ac];
    let nibble_count: usize = ac_lists.iter().map(|list| list.len()).sum();
    let ac_start = if ch.has_alpha { 6 } else { 5 };
    let mut out = vec![0u8; ac_start + nibble_count.div_ceil(2)];
    out[0] = (header24 & 0xff) as u8;
    out[1] = ((header24 >> 8) & 0xff) as u8;
    out[2] = ((header24 >> 16) & 0xff) as u8;
    out[3] = (header16 & 0xff) as u8;
    out[4] = ((header16 >> 8) & 0xff) as u8;
    if ch.has_alpha {
        out[5] = (js_round_u32(15.0 * a_dc) | (js_round_u32(15.0 * a_scale) << 4)) as u8;
    }

    let mut ac_index = 0usize;
    for list in ac_lists {
        for &f in list {
            let nibble = (js_round_u32(15.0 * f) as u8) << ((ac_index & 1) << 2);
            out[ac_start + (ac_index >> 1)] |= nibble;
            ac_index += 1;
        }
    }
    Ok(out)
}
