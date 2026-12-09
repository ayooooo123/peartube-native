//! Deterministic binary wire spec v0x01 for PearTube's P2P Metadata & Artwork Mirror.
//!
//! Uses `compact-encoding` primitives in fixed field order so JS (`src/meta-wire.js`) and Rust
//! (`peartube-native`) produce byte-identical records verified against `fixtures/meta-vectors.json`.

use bytes::Bytes;
use compact_encoding::{Reader, Writer};
use icu_normalizer::DecomposingNormalizerBorrowed;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::protocol::{ROLES, clean_text, hex_decode, hex_encode, is_hex64};

/// Current metadata binary wire format version.
pub const META_WIRE_VERSION: u8 = 0x01;
/// Block size used when storing artwork blobs in Hyperblobs shards.
pub const ART_BLOB_BLOCK_SIZE: usize = 65_536;
/// Number of artwork blob shards per writer.
pub const META_SHARDS_PER_WRITER: usize = 8;
/// Maximum size in bytes of a single artwork payload (2 MiB).
pub const MAX_ART_BYTES: usize = 2 * 1024 * 1024;

pub const MAX_GENRES: usize = 16;
pub const MAX_PEOPLE: usize = 64;
pub const MAX_TAGS: usize = 32;
pub const MAX_ITEMS: usize = 512;
pub const MAX_EXT_IDS: usize = 16;
pub const MAX_LIST_IDS: usize = 256;
pub const MAX_BUCKET_HITS: usize = 64;
pub const MAX_THUMBHASH: usize = 32;
pub const MAX_SYNOPSIS: usize = 8192;
pub const MAX_REMOVE_KEY: usize = 256;
pub const MAX_SAFE_UINT: u64 = (1 << 53) - 1;

/// Valid metadata entity kinds.
pub const META_KINDS: [&str; 4] = ["movie", "series", "album", "artist"];

pub const ART_MIME_WEBP: u8 = 1;
pub const ART_MIME_JPEG: u8 = 2;
pub const ART_MIME_PNG: u8 = 3;

const TOPIC_PREFIX: &[u8] = b"peartube-meta/v1/";

const OP_INIT: u8 = 1;
const OP_GRANT: u8 = 2;
const OP_REVOKE: u8 = 3;
const OP_PUT_SHARD: u8 = 4;
const OP_PUT_ART: u8 = 5;
const OP_PUT_CARD: u8 = 6;
const OP_PUT_DETAIL: u8 = 7;
const OP_SET_SNAPSHOT: u8 = 8;
const OP_REMOVE: u8 = 9;

/// Map a wire artwork MIME code (`1..=3`) to its MIME type string.
pub fn art_mime_from_code(code: u8) -> Option<&'static str> {
    match code {
        ART_MIME_WEBP => Some("image/webp"),
        ART_MIME_JPEG => Some("image/jpeg"),
        ART_MIME_PNG => Some("image/png"),
        _ => None,
    }
}

/// Map an artwork MIME type string (case-insensitive) to its wire code (`1..=3`).
pub fn art_mime_code(mime: &str) -> Option<u8> {
    if mime.eq_ignore_ascii_case("image/webp") {
        Some(ART_MIME_WEBP)
    } else if mime.eq_ignore_ascii_case("image/jpeg") {
        Some(ART_MIME_JPEG)
    } else if mime.eq_ignore_ascii_case("image/png") {
        Some(ART_MIME_PNG)
    } else {
        None
    }
}

/// Map a metadata kind string (trimmed, case-insensitive) to its wire code (`1..=4`).
pub fn meta_kind_to_code(kind: &str) -> Option<u8> {
    match kind.trim().to_ascii_lowercase().as_str() {
        "movie" => Some(1),
        "series" => Some(2),
        "album" => Some(3),
        "artist" => Some(4),
        _ => None,
    }
}

/// Map a metadata kind wire code (`1..=4`) to its canonical kind string.
pub fn meta_kind_from_code(code: u8) -> Option<&'static str> {
    match code {
        1 => Some("movie"),
        2 => Some("series"),
        3 => Some("album"),
        4 => Some("artist"),
        _ => None,
    }
}

fn is_lower_hex_or_dash(s: &str, min_len: usize, max_len: usize) -> bool {
    let len = s.len();
    (min_len..=max_len).contains(&len)
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
}

fn is_lower_hex_exact(s: &str, exact_len: usize) -> bool {
    s.len() == exact_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_ascii_digits_range(s: &str, min_len: usize, max_len: usize) -> bool {
    (min_len..=max_len).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_canonical_meta_id_body(s: &str) -> bool {
    if let Some(rest) = s.strip_prefix("imdb:tt") {
        return is_ascii_digits_range(rest, 5, 10);
    }
    if let Some(rest) = s.strip_prefix("mb:") {
        return is_lower_hex_or_dash(rest, 8, 64);
    }
    if let Some(rest) = s.strip_prefix("discogs:") {
        return is_ascii_digits_range(rest, 1, 16);
    }
    if let Some(rest) = s.strip_prefix("album:") {
        return is_lower_hex_exact(rest, 20);
    }
    if let Some(rest) = s.strip_prefix("artist:mb:") {
        return is_lower_hex_or_dash(rest, 8, 64);
    }
    if let Some(rest) = s.strip_prefix("artist:") {
        return is_lower_hex_exact(rest, 20);
    }
    false
}

/// Normalize and validate a canonical metadata ID (matches JS `canonicalMetaId`).
pub fn canonical_meta_id(raw: &str) -> Option<String> {
    let s = raw.trim().to_lowercase();
    if let Some(digits) = s.strip_prefix("tt")
        && is_ascii_digits_range(digits, 5, 10)
    {
        return Some(format!("imdb:{s}"));
    }
    is_canonical_meta_id_body(&s).then_some(s)
}

fn require_wire_meta_id(raw: &str) -> Result<String, String> {
    match canonical_meta_id(raw) {
        Some(id) if id == raw => Ok(id),
        _ => Err(format!("Non-canonical wire meta id: {raw}")),
    }
}

/// Validate a `MetaList` slug (`^[a-z0-9][a-z0-9/_-]{0,63}$`).
pub fn is_valid_slug(s: &str) -> bool {
    let bytes = s.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    if bytes.len() > 64 || !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.iter().skip(1).all(|&b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'/' || b == b'_' || b == b'-'
    })
}

/// Validate a `MetaIndexBucket` prefix (`^[a-z0-9]{1,3}$`).
pub fn is_valid_prefix3(s: &str) -> bool {
    let bytes = s.as_bytes();
    (1..=3).contains(&bytes.len())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

/// NFKD accent-stripping, ASCII lowercasing, and punctuation folding (matches JS `foldText`).
pub fn fold_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut pending_space = false;
    for ch in DecomposingNormalizerBorrowed::new_nfkd().normalize_iter(raw.chars()) {
        if ('\u{0300}'..='\u{036f}').contains(&ch) {
            continue;
        }
        for lc in ch.to_lowercase() {
            if lc.is_ascii_lowercase() || lc.is_ascii_digit() {
                if pending_space && !out.is_empty() {
                    out.push(' ');
                }
                pending_space = false;
                out.push(lc);
            } else if !out.is_empty() {
                pending_space = true;
            }
        }
    }
    out
}

/// Folded 1..=3 character search prefix (matches JS `foldPrefix3`).
pub fn fold_prefix3(raw: &str) -> String {
    fold_text(raw)
        .chars()
        .filter(|&c| c != ' ')
        .take(3)
        .collect()
}

/// Extract distinct 1..=3 character prefix tokens from folded words (useful for prefix indexing).
pub fn prefix_tokens(raw: &str) -> Vec<String> {
    let folded = fold_text(raw);
    let mut out = Vec::new();
    let mut push_unique = |tok: String| {
        if is_valid_prefix3(&tok) && !out.contains(&tok) {
            out.push(tok);
        }
    };
    let compact: String = folded.chars().filter(|&c| c != ' ').take(3).collect();
    if !compact.is_empty() {
        push_unique(compact);
    }
    for word in folded.split(' ') {
        let tok: String = word.chars().take(3).collect();
        if !tok.is_empty() {
            push_unique(tok);
        }
    }
    out
}

/// Discovery topic for a metadata channel key: `BLAKE2b-256("peartube-meta/v1/" || key)`.
pub fn meta_discovery_topic(meta_key: &[u8; 32]) -> [u8; 32] {
    hypercore::crypto::hash(&[TOPIC_PREFIX, meta_key])
}

/// Discovery topic from a 64-character hex metadata channel key.
pub fn meta_discovery_topic_hex(meta_key_hex: &str) -> Result<[u8; 32], String> {
    let key = decode_hex32(meta_key_hex, "Metadata channel key")?;
    Ok(meta_discovery_topic(&key))
}

/// BLAKE2b-256 hash of artwork bytes (`1..=MAX_ART_BYTES`).
pub fn art_hash(bytes: &[u8]) -> Result<[u8; 32], String> {
    if bytes.is_empty() || bytes.len() > MAX_ART_BYTES {
        return Err(format!("Artwork bytes must be 1..{MAX_ART_BYTES} bytes"));
    }
    Ok(hypercore::crypto::hash(&[bytes]))
}

/// Lowercase hex BLAKE2b-256 hash of artwork bytes (`1..=MAX_ART_BYTES`).
pub fn art_hash_hex(bytes: &[u8]) -> Result<String, String> {
    Ok(hex_encode(&art_hash(bytes)?))
}

/// Shard index (`0..8`) for a 32-byte artwork hash.
pub fn shard_index_for_hash_bytes(hash: &[u8; 32]) -> u8 {
    hash[0] & (META_SHARDS_PER_WRITER as u8 - 1)
}

/// Shard index (`0..8`) for a 64-character hex artwork hash.
pub fn shard_index_for_hash_hex(hash_hex: &str) -> Result<u8, String> {
    let key = decode_hex32(hash_hex, "Artwork hash")?;
    Ok(shard_index_for_hash_bytes(&key))
}

fn as_hex64(v: &str, label: &str) -> Result<String, String> {
    let s = v.trim().to_lowercase();
    if !is_hex64(&s) {
        return Err(format!("{label} must be 64 hex characters"));
    }
    Ok(s)
}

fn as_opt_hex64(v: &str, label: &str) -> Result<String, String> {
    if v.is_empty() {
        Ok(String::new())
    } else {
        as_hex64(v, label)
    }
}

fn decode_hex32(v: &str, label: &str) -> Result<[u8; 32], String> {
    let hex = as_hex64(v, label)?;
    let bytes = hex_decode(&hex).ok_or_else(|| format!("{label} must be 64 hex characters"))?;
    let mut out = [0u8; 32];
    if bytes.len() != 32 {
        return Err(format!("{label} must be 64 hex characters"));
    }
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn check_safe_uint(n: u64, label: &str) -> Result<u64, String> {
    if n > MAX_SAFE_UINT {
        return Err(format!("{label} out of range (0..{MAX_SAFE_UINT})"));
    }
    Ok(n)
}

fn truncate_utf16(s: &str, max_units: usize) -> String {
    let mut units = 0;
    let mut end = 0;
    for (idx, ch) in s.char_indices() {
        let len = ch.len_utf16();
        if units + len > max_units {
            break;
        }
        units += len;
        end = idx + ch.len_utf8();
    }
    s.get(..end).unwrap_or("").to_owned()
}

fn as_str_list(arr: &[String], max_items: usize, max_len: usize) -> Result<Vec<String>, String> {
    if arr.len() > max_items {
        return Err(format!("Array exceeds max {max_items} items"));
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let cleaned = truncate_utf16(item.trim(), max_len);
        if !cleaned.is_empty() {
            out.push(cleaned);
        }
    }
    Ok(out)
}

fn check_thumb_hash(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() > MAX_THUMBHASH {
        return Err(format!("thumbHash exceeds {MAX_THUMBHASH} bytes"));
    }
    Ok(bytes.to_vec())
}

// --- Standard base64 serde helper for thumbHash JSON parity with JS ---

pub(crate) fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = usize::from(chunk[0]);
        let b1 = usize::from(chunk.get(1).copied().unwrap_or(0));
        let b2 = usize::from(chunk.get(2).copied().unwrap_or(0));
        out.push(TABLE[b0 >> 2] as char);
        out.push(TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[b2 & 0x3f] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub(crate) fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut vals = Vec::with_capacity(trimmed.len());
    for b in trimmed.bytes() {
        if b == b'=' || b.is_ascii_whitespace() {
            continue;
        }
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err("Invalid base64 character".to_owned()),
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    for chunk in vals.chunks(4) {
        if chunk.len() < 2 {
            return Err("Truncated base64 input".to_owned());
        }
        out.push((chunk[0] << 2) | (chunk[1] >> 4));
        if chunk.len() > 2 {
            out.push((chunk[1] << 4) | (chunk[2] >> 2));
        }
        if chunk.len() > 3 {
            out.push((chunk[2] << 6) | chunk[3]);
        }
    }
    Ok(out)
}

mod base64_bytes {
    use super::*;

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&encode_base64(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        decode_base64(&s).map_err(serde::de::Error::custom)
    }
}

// --- Low-level compact-encoding helpers ---

fn map_ce(err: compact_encoding::Error) -> String {
    err.to_string()
}

fn begin_record_decode(buf: &[u8]) -> Result<Reader, String> {
    if buf.len() < 2 {
        return Err("Truncated metadata wire record".to_owned());
    }
    let mut r = Reader::new(Bytes::copy_from_slice(buf));
    let ver = r.uint8().map_err(map_ce)?;
    if ver != META_WIRE_VERSION {
        return Err(format!("Unsupported metadata wire version: {ver}"));
    }
    Ok(r)
}

fn finish_record_decode(r: &Reader) -> Result<(), String> {
    if !r.is_empty() {
        return Err("Trailing bytes in metadata wire record".to_owned());
    }
    Ok(())
}

fn write_hex32(w: &mut Writer, hex: &str, label: &str) -> Result<(), String> {
    let bytes = decode_hex32(hex, label)?;
    w.raw(&bytes);
    Ok(())
}

fn read_hex32(r: &mut Reader) -> Result<String, String> {
    let bytes: [u8; 32] = r.fixed().map_err(map_ce)?;
    Ok(hex_encode(&bytes))
}

fn write_opt_hash(w: &mut Writer, hex: &str, label: &str) -> Result<(), String> {
    if hex.is_empty() {
        w.uint8(0);
    } else {
        let bytes = decode_hex32(hex, label)?;
        w.uint8(1);
        w.raw(&bytes);
    }
    Ok(())
}

fn read_opt_hash(r: &mut Reader) -> Result<String, String> {
    let flag = r.uint8().map_err(map_ce)?;
    match flag {
        0 => Ok(String::new()),
        1 => read_hex32(r),
        other => Err(format!("Invalid optional hash flag: {other}")),
    }
}

fn read_kind(r: &mut Reader) -> Result<String, String> {
    let code = r.uint8().map_err(map_ce)?;
    meta_kind_from_code(code)
        .map(str::to_owned)
        .ok_or_else(|| "Invalid metadata kind code".to_owned())
}

fn read_thumb_buf(r: &mut Reader) -> Result<Vec<u8>, String> {
    let n = r.uint().map_err(map_ce)?;
    if n > MAX_THUMBHASH as u64 {
        return Err(format!("thumbHash exceeds {MAX_THUMBHASH} bytes"));
    }
    let bytes = r.fixed_bytes(n as usize).map_err(map_ce)?;
    Ok(bytes.to_vec())
}

fn read_bounded_count(r: &mut Reader, max_items: usize) -> Result<usize, String> {
    let n = r.uint().map_err(map_ce)?;
    if n > max_items as u64 {
        return Err(format!("Decoded array count {n} exceeds limit {max_items}"));
    }
    Ok(n as usize)
}

fn write_str_arr(w: &mut Writer, list: &[String]) {
    w.uint(list.len() as u64);
    for s in list {
        w.string(s);
    }
}

fn read_str_arr(r: &mut Reader, max_items: usize) -> Result<Vec<String>, String> {
    let n = read_bounded_count(r, max_items)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(r.string().map_err(map_ce)?);
    }
    Ok(out)
}

// --- Wire record structs & codecs ---

/// Pointer to an artwork blob stored in a writer's Hyperblobs shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtBlobPtr {
    pub shard_id: u16,
    pub block_offset: u64,
    pub block_length: u32,
    pub byte_offset: u32,
    pub byte_length: u32,
    pub width: u16,
    pub height: u16,
    pub mime: u8,
}

fn normalize_art_ptr(p: &ArtBlobPtr) -> Result<ArtBlobPtr, String> {
    if p.block_length == 0 || p.byte_length == 0 {
        return Err("ArtBlobPtr must have non-zero blockLength and byteLength".to_owned());
    }
    if p.byte_length as usize > MAX_ART_BYTES {
        return Err(format!("byteLength out of range (0..{MAX_ART_BYTES})"));
    }
    check_safe_uint(p.block_offset, "blockOffset")?;
    if art_mime_from_code(p.mime).is_none() {
        return Err(format!("Unsupported artwork mime: {}", p.mime));
    }
    Ok(p.clone())
}

pub fn encode_art_ptr(ptr: &ArtBlobPtr) -> Result<Vec<u8>, String> {
    let norm = normalize_art_ptr(ptr)?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.uint16(norm.shard_id);
    w.uint(norm.block_offset);
    w.uint32(norm.block_length);
    w.uint32(norm.byte_offset);
    w.uint32(norm.byte_length);
    w.uint16(norm.width);
    w.uint16(norm.height);
    w.uint8(norm.mime);
    Ok(w.into_vec())
}

pub fn decode_art_ptr(buf: &[u8]) -> Result<ArtBlobPtr, String> {
    let mut r = begin_record_decode(buf)?;
    let raw = ArtBlobPtr {
        shard_id: r.uint16().map_err(map_ce)?,
        block_offset: r.uint().map_err(map_ce)?,
        block_length: r.uint32().map_err(map_ce)?,
        byte_offset: r.uint32().map_err(map_ce)?,
        byte_length: r.uint32().map_err(map_ce)?,
        width: r.uint16().map_err(map_ce)?,
        height: r.uint16().map_err(map_ce)?,
        mime: r.uint8().map_err(map_ce)?,
    };
    finish_record_decode(&r)?;
    normalize_art_ptr(&raw)
}

/// Metadata artwork shard registration entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaShardEntry {
    pub shard_id: u16,
    pub writer: String,
    pub shard_idx: u8,
    pub generation: u16,
    pub core_key: String,
    pub retired: bool,
}

fn normalize_shard_entry(e: &MetaShardEntry) -> Result<MetaShardEntry, String> {
    let max_idx = (META_SHARDS_PER_WRITER - 1) as u8;
    if e.shard_idx > max_idx {
        return Err(format!("shardIdx out of range (0..{max_idx})"));
    }
    Ok(MetaShardEntry {
        shard_id: e.shard_id,
        writer: as_hex64(&e.writer, "writer")?,
        shard_idx: e.shard_idx,
        generation: e.generation,
        core_key: as_hex64(&e.core_key, "coreKey")?,
        retired: e.retired,
    })
}

pub fn encode_shard_entry(entry: &MetaShardEntry) -> Result<Vec<u8>, String> {
    let norm = normalize_shard_entry(entry)?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.uint16(norm.shard_id);
    write_hex32(&mut w, &norm.writer, "writer")?;
    w.uint8(norm.shard_idx);
    w.uint16(norm.generation);
    write_hex32(&mut w, &norm.core_key, "coreKey")?;
    w.bool(norm.retired);
    Ok(w.into_vec())
}

pub fn decode_shard_entry(buf: &[u8]) -> Result<MetaShardEntry, String> {
    let mut r = begin_record_decode(buf)?;
    let raw = MetaShardEntry {
        shard_id: r.uint16().map_err(map_ce)?,
        writer: read_hex32(&mut r)?,
        shard_idx: r.uint8().map_err(map_ce)?,
        generation: r.uint16().map_err(map_ce)?,
        core_key: read_hex32(&mut r)?,
        retired: r.bool().map_err(map_ce)?,
    };
    finish_record_decode(&r)?;
    normalize_shard_entry(&raw)
}

/// Pointer to a published read-only search/list snapshot Hyperbee core.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaSearchSnapshot {
    pub core_key: String,
    pub generation: u32,
    pub updated_at: u64,
    pub title_count: u32,
}

fn normalize_search_snapshot(s: &MetaSearchSnapshot) -> Result<MetaSearchSnapshot, String> {
    Ok(MetaSearchSnapshot {
        core_key: as_hex64(&s.core_key, "coreKey")?,
        generation: s.generation,
        updated_at: check_safe_uint(s.updated_at, "updatedAt")?,
        title_count: s.title_count,
    })
}

pub fn encode_search_snapshot(snapshot: &MetaSearchSnapshot) -> Result<Vec<u8>, String> {
    let norm = normalize_search_snapshot(snapshot)?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    write_hex32(&mut w, &norm.core_key, "coreKey")?;
    w.uint32(norm.generation);
    w.uint(norm.updated_at);
    w.uint32(norm.title_count);
    Ok(w.into_vec())
}

pub fn decode_search_snapshot(buf: &[u8]) -> Result<MetaSearchSnapshot, String> {
    let mut r = begin_record_decode(buf)?;
    let raw = MetaSearchSnapshot {
        core_key: read_hex32(&mut r)?,
        generation: r.uint32().map_err(map_ce)?,
        updated_at: r.uint().map_err(map_ce)?,
        title_count: r.uint32().map_err(map_ce)?,
    };
    finish_record_decode(&r)?;
    normalize_search_snapshot(&raw)
}

/// Compact metadata card stored under `card/<id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaCard {
    pub id: String,
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub subtitle: String,
    #[serde(default)]
    pub year: u16,
    #[serde(default)]
    pub rating_x10: u16,
    #[serde(default)]
    pub genres: Vec<String>,
    #[serde(default)]
    pub runtime_min: u16,
    #[serde(default, with = "base64_bytes")]
    pub thumb_hash: Vec<u8>,
    #[serde(default)]
    pub poster_hash: String,
    #[serde(default)]
    pub backdrop_hash: String,
    #[serde(default)]
    pub updated_at: u64,
}

fn normalize_card(v: &MetaCard) -> Result<MetaCard, String> {
    let id =
        canonical_meta_id(&v.id).ok_or_else(|| format!("Invalid canonical meta id: {}", v.id))?;
    let kind_code =
        meta_kind_to_code(&v.kind).ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?;
    let kind = meta_kind_from_code(kind_code)
        .ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?
        .to_owned();
    let title = clean_text(Some(&v.title), "");
    if title.is_empty() {
        return Err("MetaCard title is required".to_owned());
    }
    if v.rating_x10 > 100 {
        return Err("ratingX10 out of range (0..100)".to_owned());
    }
    Ok(MetaCard {
        id,
        kind,
        title,
        subtitle: clean_text(Some(&v.subtitle), ""),
        year: v.year,
        rating_x10: v.rating_x10,
        genres: as_str_list(&v.genres, MAX_GENRES, 48)?,
        runtime_min: v.runtime_min,
        thumb_hash: check_thumb_hash(&v.thumb_hash)?,
        poster_hash: as_opt_hex64(&v.poster_hash, "posterHash")?,
        backdrop_hash: as_opt_hex64(&v.backdrop_hash, "backdropHash")?,
        updated_at: check_safe_uint(v.updated_at, "updatedAt")?,
    })
}

pub fn encode_card(card: &MetaCard) -> Result<Vec<u8>, String> {
    let norm = normalize_card(card)?;
    let kind_code = meta_kind_to_code(&norm.kind)
        .ok_or_else(|| format!("Invalid metadata kind: {}", norm.kind))?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.string(&norm.id);
    w.uint8(kind_code);
    w.string(&norm.title);
    w.string(&norm.subtitle);
    w.uint16(norm.year);
    w.uint16(norm.rating_x10);
    write_str_arr(&mut w, &norm.genres);
    w.uint16(norm.runtime_min);
    w.buffer(&norm.thumb_hash);
    write_opt_hash(&mut w, &norm.poster_hash, "posterHash")?;
    write_opt_hash(&mut w, &norm.backdrop_hash, "backdropHash")?;
    w.uint(norm.updated_at);
    Ok(w.into_vec())
}

pub fn decode_card(buf: &[u8]) -> Result<MetaCard, String> {
    let mut r = begin_record_decode(buf)?;
    let id = require_wire_meta_id(&r.string().map_err(map_ce)?)?;
    let kind = read_kind(&mut r)?;
    let title = r.string().map_err(map_ce)?;
    let subtitle = r.string().map_err(map_ce)?;
    let year = r.uint16().map_err(map_ce)?;
    let rating_x10 = r.uint16().map_err(map_ce)?;
    let genres = read_str_arr(&mut r, MAX_GENRES)?;
    let runtime_min = r.uint16().map_err(map_ce)?;
    let thumb_hash = read_thumb_buf(&mut r)?;
    let poster_hash = read_opt_hash(&mut r)?;
    let backdrop_hash = read_opt_hash(&mut r)?;
    let updated_at = r.uint().map_err(map_ce)?;
    finish_record_decode(&r)?;
    normalize_card(&MetaCard {
        id,
        kind,
        title,
        subtitle,
        year,
        rating_x10,
        genres,
        runtime_min,
        thumb_hash,
        poster_hash,
        backdrop_hash,
        updated_at,
    })
}

/// Episode or track item inside a `MetaDetail` record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaDetailItem {
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub sub_id: String,
    #[serde(default)]
    pub season: u16,
    #[serde(default)]
    pub number: u16,
    #[serde(default)]
    pub runtime_min: u16,
}

/// External catalog ID pair (e.g. `tmdb`, `tvdb`) inside `MetaDetail`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaExternalId {
    pub key: String,
    pub value: String,
}

/// Extended metadata detail stored under `detail/<id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaDetail {
    pub id: String,
    #[serde(default)]
    pub synopsis: String,
    #[serde(default)]
    pub cast: Vec<String>,
    #[serde(default)]
    pub directors: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub backdrop_hash: String,
    #[serde(default)]
    pub items: Vec<MetaDetailItem>,
    #[serde(default)]
    pub external_ids: Vec<MetaExternalId>,
    #[serde(default)]
    pub updated_at: u64,
}

fn normalize_detail(v: &MetaDetail) -> Result<MetaDetail, String> {
    let id =
        canonical_meta_id(&v.id).ok_or_else(|| format!("Invalid canonical meta id: {}", v.id))?;
    if v.items.len() > MAX_ITEMS {
        return Err(format!("MetaDetail items exceed {MAX_ITEMS}"));
    }
    let items = v
        .items
        .iter()
        .map(|it| MetaDetailItem {
            label: clean_text(Some(&it.label), ""),
            sub_id: clean_text(Some(&it.sub_id), ""),
            season: it.season,
            number: it.number,
            runtime_min: it.runtime_min,
        })
        .collect();
    if v.external_ids.len() > MAX_EXT_IDS {
        return Err(format!("MetaDetail externalIds exceed {MAX_EXT_IDS}"));
    }
    let mut external_ids = Vec::with_capacity(v.external_ids.len());
    for ext in &v.external_ids {
        let key = truncate_utf16(&clean_text(Some(&ext.key), ""), 32);
        let value = truncate_utf16(&clean_text(Some(&ext.value), ""), 128);
        if !key.is_empty() && !value.is_empty() {
            external_ids.push(MetaExternalId { key, value });
        }
    }
    Ok(MetaDetail {
        id,
        synopsis: truncate_utf16(&v.synopsis, MAX_SYNOPSIS),
        cast: as_str_list(&v.cast, MAX_PEOPLE, 128)?,
        directors: as_str_list(&v.directors, MAX_PEOPLE, 128)?,
        tags: as_str_list(&v.tags, MAX_TAGS, 64)?,
        backdrop_hash: as_opt_hex64(&v.backdrop_hash, "backdropHash")?,
        items,
        external_ids,
        updated_at: check_safe_uint(v.updated_at, "updatedAt")?,
    })
}

pub fn encode_detail(detail: &MetaDetail) -> Result<Vec<u8>, String> {
    let norm = normalize_detail(detail)?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.string(&norm.id);
    w.string(&norm.synopsis);
    write_str_arr(&mut w, &norm.cast);
    write_str_arr(&mut w, &norm.directors);
    write_str_arr(&mut w, &norm.tags);
    write_opt_hash(&mut w, &norm.backdrop_hash, "backdropHash")?;
    w.uint(norm.items.len() as u64);
    for it in &norm.items {
        w.string(&it.label);
        w.string(&it.sub_id);
        w.uint16(it.season);
        w.uint16(it.number);
        w.uint16(it.runtime_min);
    }
    w.uint(norm.external_ids.len() as u64);
    for ext in &norm.external_ids {
        w.string(&ext.key);
        w.string(&ext.value);
    }
    w.uint(norm.updated_at);
    Ok(w.into_vec())
}

fn read_detail_items(r: &mut Reader) -> Result<Vec<MetaDetailItem>, String> {
    let n = read_bounded_count(r, MAX_ITEMS)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(MetaDetailItem {
            label: r.string().map_err(map_ce)?,
            sub_id: r.string().map_err(map_ce)?,
            season: r.uint16().map_err(map_ce)?,
            number: r.uint16().map_err(map_ce)?,
            runtime_min: r.uint16().map_err(map_ce)?,
        });
    }
    Ok(out)
}

fn read_external_ids(r: &mut Reader) -> Result<Vec<MetaExternalId>, String> {
    let n = read_bounded_count(r, MAX_EXT_IDS)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(MetaExternalId {
            key: r.string().map_err(map_ce)?,
            value: r.string().map_err(map_ce)?,
        });
    }
    Ok(out)
}

pub fn decode_detail(buf: &[u8]) -> Result<MetaDetail, String> {
    let mut r = begin_record_decode(buf)?;
    let id = require_wire_meta_id(&r.string().map_err(map_ce)?)?;
    let synopsis = r.string().map_err(map_ce)?;
    let cast = read_str_arr(&mut r, MAX_PEOPLE)?;
    let directors = read_str_arr(&mut r, MAX_PEOPLE)?;
    let tags = read_str_arr(&mut r, MAX_TAGS)?;
    let backdrop_hash = read_opt_hash(&mut r)?;
    let items = read_detail_items(&mut r)?;
    let external_ids = read_external_ids(&mut r)?;
    let updated_at = r.uint().map_err(map_ce)?;
    finish_record_decode(&r)?;
    normalize_detail(&MetaDetail {
        id,
        synopsis,
        cast,
        directors,
        tags,
        backdrop_hash,
        items,
        external_ids,
        updated_at,
    })
}

/// Curated or generated list stored in a snapshot under `list/<kind>/<slug>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaList {
    pub kind: String,
    pub slug: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub ids: Vec<String>,
    #[serde(default)]
    pub updated_at: u64,
}

fn normalize_list(v: &MetaList) -> Result<MetaList, String> {
    let slug = v.slug.trim().to_lowercase();
    if !is_valid_slug(&slug) {
        return Err(format!("Invalid MetaList slug: {}", v.slug));
    }
    if v.ids.len() > MAX_LIST_IDS {
        return Err(format!("MetaList ids exceed {MAX_LIST_IDS}"));
    }
    let mut ids = Vec::with_capacity(v.ids.len());
    for raw in &v.ids {
        let id = canonical_meta_id(raw)
            .ok_or_else(|| format!("Invalid MetaList canonical id: {raw}"))?;
        ids.push(id);
    }
    let kind_code =
        meta_kind_to_code(&v.kind).ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?;
    let kind = meta_kind_from_code(kind_code)
        .ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?
        .to_owned();
    Ok(MetaList {
        kind,
        title: clean_text(Some(&v.title), &slug),
        slug,
        ids,
        updated_at: check_safe_uint(v.updated_at, "updatedAt")?,
    })
}

pub fn encode_list(list: &MetaList) -> Result<Vec<u8>, String> {
    let norm = normalize_list(list)?;
    let kind_code = meta_kind_to_code(&norm.kind)
        .ok_or_else(|| format!("Invalid metadata kind: {}", norm.kind))?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.uint8(kind_code);
    w.string(&norm.slug);
    w.string(&norm.title);
    write_str_arr(&mut w, &norm.ids);
    w.uint(norm.updated_at);
    Ok(w.into_vec())
}

pub fn decode_list(buf: &[u8]) -> Result<MetaList, String> {
    let mut r = begin_record_decode(buf)?;
    let kind = read_kind(&mut r)?;
    let slug = r.string().map_err(map_ce)?;
    if !is_valid_slug(&slug) {
        return Err(format!("Invalid MetaList slug: {slug}"));
    }
    let title = r.string().map_err(map_ce)?;
    let n = read_bounded_count(&mut r, MAX_LIST_IDS)?;
    let mut ids = Vec::with_capacity(n);
    for _ in 0..n {
        let raw = r.string().map_err(map_ce)?;
        ids.push(require_wire_meta_id(&raw)?);
    }
    let updated_at = r.uint().map_err(map_ce)?;
    finish_record_decode(&r)?;
    normalize_list(&MetaList {
        kind,
        slug,
        title,
        ids,
        updated_at,
    })
}

/// Single search hit inside a `MetaIndexBucket`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaIndexHit {
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub subtitle: String,
    #[serde(default)]
    pub year: u16,
    #[serde(default)]
    pub score: u16,
    #[serde(default, with = "base64_bytes")]
    pub thumb_hash: Vec<u8>,
    #[serde(default)]
    pub poster_hash: String,
}

/// Prefix search bucket stored in a snapshot under `idx/<kind>/<prefix>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetaIndexBucket {
    pub kind: String,
    pub prefix: String,
    #[serde(default)]
    pub hits: Vec<MetaIndexHit>,
    #[serde(default)]
    pub updated_at: u64,
}

fn normalize_index_bucket(v: &MetaIndexBucket) -> Result<MetaIndexBucket, String> {
    let prefix = fold_prefix3(&v.prefix);
    if !is_valid_prefix3(&prefix) {
        return Err(format!("Invalid MetaIndexBucket prefix: {}", v.prefix));
    }
    if v.hits.len() > MAX_BUCKET_HITS {
        return Err(format!("MetaIndexBucket hits exceed {MAX_BUCKET_HITS}"));
    }
    let mut hits = Vec::with_capacity(v.hits.len());
    for h in &v.hits {
        let id = canonical_meta_id(&h.id)
            .ok_or_else(|| format!("Invalid MetaIndexBucket hit id: {}", h.id))?;
        hits.push(MetaIndexHit {
            title: clean_text(Some(&h.title), &id),
            subtitle: clean_text(Some(&h.subtitle), ""),
            id,
            year: h.year,
            score: h.score,
            thumb_hash: check_thumb_hash(&h.thumb_hash)?,
            poster_hash: as_opt_hex64(&h.poster_hash, "posterHash")?,
        });
    }
    let kind_code =
        meta_kind_to_code(&v.kind).ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?;
    let kind = meta_kind_from_code(kind_code)
        .ok_or_else(|| format!("Invalid metadata kind: {}", v.kind))?
        .to_owned();
    Ok(MetaIndexBucket {
        kind,
        prefix,
        hits,
        updated_at: check_safe_uint(v.updated_at, "updatedAt")?,
    })
}

pub fn encode_index_bucket(bucket: &MetaIndexBucket) -> Result<Vec<u8>, String> {
    let norm = normalize_index_bucket(bucket)?;
    let kind_code = meta_kind_to_code(&norm.kind)
        .ok_or_else(|| format!("Invalid metadata kind: {}", norm.kind))?;
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    w.uint8(kind_code);
    w.string(&norm.prefix);
    w.uint(norm.hits.len() as u64);
    for h in &norm.hits {
        w.string(&h.id);
        w.string(&h.title);
        w.string(&h.subtitle);
        w.uint16(h.year);
        w.uint16(h.score);
        w.buffer(&h.thumb_hash);
        write_opt_hash(&mut w, &h.poster_hash, "posterHash")?;
    }
    w.uint(norm.updated_at);
    Ok(w.into_vec())
}

fn read_index_hits(r: &mut Reader) -> Result<Vec<MetaIndexHit>, String> {
    let n = read_bounded_count(r, MAX_BUCKET_HITS)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let id = require_wire_meta_id(&r.string().map_err(map_ce)?)?;
        out.push(MetaIndexHit {
            id,
            title: r.string().map_err(map_ce)?,
            subtitle: r.string().map_err(map_ce)?,
            year: r.uint16().map_err(map_ce)?,
            score: r.uint16().map_err(map_ce)?,
            thumb_hash: read_thumb_buf(r)?,
            poster_hash: read_opt_hash(r)?,
        });
    }
    Ok(out)
}

pub fn decode_index_bucket(buf: &[u8]) -> Result<MetaIndexBucket, String> {
    let mut r = begin_record_decode(buf)?;
    let kind = read_kind(&mut r)?;
    let prefix = r.string().map_err(map_ce)?;
    if !is_valid_prefix3(&prefix) {
        return Err(format!("Invalid MetaIndexBucket prefix: {prefix}"));
    }
    let hits = read_index_hits(&mut r)?;
    let updated_at = r.uint().map_err(map_ce)?;
    finish_record_decode(&r)?;
    normalize_index_bucket(&MetaIndexBucket {
        kind,
        prefix,
        hits,
        updated_at,
    })
}

// --- Oplog envelope (`[version:u8][opCode:u8][payload...]`) ---

/// Decoded or encodable metadata Autobee oplog entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum MetaOp {
    Init {
        #[serde(default)]
        owner: String,
        #[serde(default)]
        alias: String,
    },
    Grant {
        writer: String,
        #[serde(default = "default_writer_role")]
        role: String,
        #[serde(default)]
        alias: String,
        #[serde(default)]
        indexer: bool,
    },
    Revoke {
        writer: String,
    },
    PutShard {
        shard: MetaShardEntry,
        #[serde(skip)]
        raw: Vec<u8>,
    },
    PutArt {
        hash: String,
        ptr: ArtBlobPtr,
        #[serde(skip)]
        raw: Vec<u8>,
    },
    PutCard {
        card: MetaCard,
        #[serde(skip)]
        raw: Vec<u8>,
    },
    PutDetail {
        detail: MetaDetail,
        #[serde(skip)]
        raw: Vec<u8>,
    },
    SetSnapshot {
        snapshot: MetaSearchSnapshot,
        #[serde(skip)]
        raw: Vec<u8>,
    },
    Remove {
        key: String,
    },
}

fn default_writer_role() -> String {
    "writer".to_owned()
}

pub fn encode_meta_op(op: &MetaOp) -> Result<Vec<u8>, String> {
    let mut w = Writer::new();
    w.uint8(META_WIRE_VERSION);
    match op {
        MetaOp::Init { owner, alias } => {
            w.uint8(OP_INIT);
            let owner = as_opt_hex64(owner, "owner")?;
            write_opt_hash(&mut w, &owner, "owner")?;
            w.string(&clean_text(Some(alias), ""));
        }
        MetaOp::Grant {
            writer,
            role,
            alias,
            indexer,
        } => {
            let role = if role.is_empty() {
                "writer"
            } else {
                role.as_str()
            };
            if !ROLES.contains(&role) {
                return Err(format!("Invalid meta grant role: {role}"));
            }
            w.uint8(OP_GRANT);
            write_hex32(&mut w, writer, "writer")?;
            w.string(role);
            w.string(&clean_text(Some(alias), ""));
            w.bool(*indexer);
        }
        MetaOp::Revoke { writer } => {
            w.uint8(OP_REVOKE);
            write_hex32(&mut w, writer, "writer")?;
        }
        MetaOp::PutShard { shard, .. } => {
            let payload = encode_shard_entry(shard)?;
            w.uint8(OP_PUT_SHARD);
            w.buffer(&payload);
        }
        MetaOp::PutArt { hash, ptr, .. } => {
            let payload = encode_art_ptr(ptr)?;
            w.uint8(OP_PUT_ART);
            write_hex32(&mut w, hash, "hash")?;
            w.buffer(&payload);
        }
        MetaOp::PutCard { card, .. } => {
            let payload = encode_card(card)?;
            w.uint8(OP_PUT_CARD);
            w.buffer(&payload);
        }
        MetaOp::PutDetail { detail, .. } => {
            let payload = encode_detail(detail)?;
            w.uint8(OP_PUT_DETAIL);
            w.buffer(&payload);
        }
        MetaOp::SetSnapshot { snapshot, .. } => {
            let payload = encode_search_snapshot(snapshot)?;
            w.uint8(OP_SET_SNAPSHOT);
            w.buffer(&payload);
        }
        MetaOp::Remove { key } => {
            let trimmed = key.trim();
            if trimmed.is_empty() || trimmed.encode_utf16().count() > MAX_REMOVE_KEY {
                return Err("Invalid remove key".to_owned());
            }
            w.uint8(OP_REMOVE);
            w.string(trimmed);
        }
    }
    Ok(w.into_vec())
}

fn decode_meta_op_inner(buf: &[u8]) -> Result<MetaOp, String> {
    let mut r = begin_record_decode(buf)?;
    let code = r.uint8().map_err(map_ce)?;
    let op = match code {
        OP_INIT => {
            let owner = read_opt_hash(&mut r)?;
            let alias = clean_text(Some(&r.string().map_err(map_ce)?), "");
            MetaOp::Init { owner, alias }
        }
        OP_GRANT => {
            let writer = read_hex32(&mut r)?;
            let role = r.string().map_err(map_ce)?;
            if !ROLES.contains(&role.as_str()) {
                return Err(format!("Invalid meta grant role: {role}"));
            }
            let alias = clean_text(Some(&r.string().map_err(map_ce)?), "");
            let indexer = r.bool().map_err(map_ce)?;
            MetaOp::Grant {
                writer,
                role,
                alias,
                indexer,
            }
        }
        OP_REVOKE => MetaOp::Revoke {
            writer: read_hex32(&mut r)?,
        },
        OP_PUT_SHARD => {
            let raw = r.buffer().map_err(map_ce)?.to_vec();
            let shard = decode_shard_entry(&raw)?;
            MetaOp::PutShard { shard, raw }
        }
        OP_PUT_ART => {
            let hash = read_hex32(&mut r)?;
            let raw = r.buffer().map_err(map_ce)?.to_vec();
            let ptr = decode_art_ptr(&raw)?;
            MetaOp::PutArt { hash, ptr, raw }
        }
        OP_PUT_CARD => {
            let raw = r.buffer().map_err(map_ce)?.to_vec();
            let card = decode_card(&raw)?;
            MetaOp::PutCard { card, raw }
        }
        OP_PUT_DETAIL => {
            let raw = r.buffer().map_err(map_ce)?.to_vec();
            let detail = decode_detail(&raw)?;
            MetaOp::PutDetail { detail, raw }
        }
        OP_SET_SNAPSHOT => {
            let raw = r.buffer().map_err(map_ce)?.to_vec();
            let snapshot = decode_search_snapshot(&raw)?;
            MetaOp::SetSnapshot { snapshot, raw }
        }
        OP_REMOVE => {
            let key = r.string().map_err(map_ce)?;
            if key.is_empty() || key.encode_utf16().count() > MAX_REMOVE_KEY {
                return Err("Invalid remove key".to_owned());
            }
            MetaOp::Remove { key }
        }
        other => return Err(format!("Unknown meta op code: {other}")),
    };
    finish_record_decode(&r)?;
    Ok(op)
}

/// Decode a metadata oplog entry, returning `None` cleanly on any malformed or hostile input.
pub fn decode_meta_op(buf: &[u8]) -> Option<MetaOp> {
    decode_meta_op_inner(buf).ok()
}
