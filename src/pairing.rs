//! Keet-style blind-pairing cryptographic primitives and invite encoding (`peartube/pair/v1`),
//! ported byte-for-byte from `src/pairing.js`.
//!
//! Pure functions with zero fs/network dependencies so JS and Rust stay byte-for-byte identical.

use serde_json::Value;
use sha2::{Digest, Sha256};
use xsalsa20poly1305::aead::{Aead, KeyInit};
use xsalsa20poly1305::{Nonce, XSalsa20Poly1305};
use zeroize::Zeroize;

use crate::protocol::{
    ParsedUri, clean_name, encode_uri_component, hex_encode, is_hex64, js_trim, parse_uri,
};
use crate::vault::hmac_sha256;
use crate::wire::peartube::{PairCandidateOfferAck, PairCandidateRevealAck};

/// Default ephemeral pairing invite lifetime (5 minutes).
pub const PAIR_DEFAULT_TTL_MS: u64 = 5 * 60 * 1000;
/// Time a candidate TV waits for `reveal` after it accepts an `offer`.
pub const PAIR_CANDIDATE_REVEAL_TIMEOUT_MS: u64 = 30 * 1000;
/// Valid offers one candidate session accepts; a second valid offer ends the session.
pub const PAIR_CANDIDATE_MAX_VALID_OFFERS: u32 = 1;
/// UTF-8 byte cap of `phoneName` and `deviceName` on `peartube/pair-candidate/v1`.
pub const PAIR_CANDIDATE_MAX_NAME_BYTES: usize = 128;
/// UTF-8 byte cap of `error` and `reason` on `peartube/pair-candidate/v1`.
pub const PAIR_CANDIDATE_MAX_ERROR_BYTES: usize = 256;
/// Byte cap of the sealed vault in a `deliver` request.
pub const PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES: usize = 4096;

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const SECRETBOX_MAC_BYTES: usize = 16;

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// `bytesToBase64Url`: unpadded RFC 4648 base64url encoding.
pub fn bytes_to_base64_url(buf: &[u8]) -> String {
    let mut out = String::with_capacity((buf.len() * 4).div_ceil(3));
    let mut i = 0;
    while i + 3 <= buf.len() {
        let n = (u32::from(buf[i]) << 16) | (u32::from(buf[i + 1]) << 8) | u32::from(buf[i + 2]);
        out.push(B64URL[((n >> 18) & 63) as usize] as char);
        out.push(B64URL[((n >> 12) & 63) as usize] as char);
        out.push(B64URL[((n >> 6) & 63) as usize] as char);
        out.push(B64URL[(n & 63) as usize] as char);
        i += 3;
    }
    let rem = buf.len() - i;
    if rem == 1 {
        let n = u32::from(buf[i]) << 16;
        out.push(B64URL[((n >> 18) & 63) as usize] as char);
        out.push(B64URL[((n >> 12) & 63) as usize] as char);
    } else if rem == 2 {
        let n = (u32::from(buf[i]) << 16) | (u32::from(buf[i + 1]) << 8);
        out.push(B64URL[((n >> 18) & 63) as usize] as char);
        out.push(B64URL[((n >> 12) & 63) as usize] as char);
        out.push(B64URL[((n >> 6) & 63) as usize] as char);
    }
    out
}

fn b64url_val(b: u8) -> Option<u32> {
    match b {
        b'A'..=b'Z' => Some(u32::from(b - b'A')),
        b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
        b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

/// `base64UrlToBytes`: decodes unpadded base64url, returning `None` on invalid characters.
pub fn base64_url_to_bytes(raw: &str) -> Option<Vec<u8>> {
    let clean = js_trim(raw);
    let bytes = clean.as_bytes();
    if bytes.is_empty() || bytes.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() * 3) / 4);
    let mut i = 0;
    while i + 4 <= bytes.len() {
        let n = (b64url_val(bytes[i])? << 18)
            | (b64url_val(bytes[i + 1])? << 12)
            | (b64url_val(bytes[i + 2])? << 6)
            | b64url_val(bytes[i + 3])?;
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
        i += 4;
    }
    let rem = bytes.len() - i;
    if rem == 2 {
        let n = (b64url_val(bytes[i])? << 18) | (b64url_val(bytes[i + 1])? << 12);
        out.push(((n >> 16) & 0xff) as u8);
    } else if rem == 3 {
        let n = (b64url_val(bytes[i])? << 18)
            | (b64url_val(bytes[i + 1])? << 12)
            | (b64url_val(bytes[i + 2])? << 6);
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
    }
    Some(out)
}

/// `encodeCrockford32`.
pub fn encode_crockford32(buf: &[u8]) -> String {
    let mut bits: u32 = 0;
    let mut value: u32 = 0;
    let mut out = String::with_capacity((buf.len() * 8).div_ceil(5));
    for &byte in buf {
        value = (value << 8) | u32::from(byte);
        bits += 8;
        while bits >= 5 {
            out.push(CROCKFORD[((value >> (bits - 5)) & 31) as usize] as char);
            bits -= 5;
        }
    }
    if bits > 0 {
        out.push(CROCKFORD[((value << (5 - bits)) & 31) as usize] as char);
    }
    out
}

fn crockford_val(b: u8) -> Option<u32> {
    match b {
        b'0' | b'O' => Some(0),
        b'1' | b'I' | b'L' => Some(1),
        b'2'..=b'9' => Some(u32::from(b - b'0')),
        b'A'..=b'H' => Some(u32::from(b - b'A' + 10)),
        b'J'..=b'K' => Some(u32::from(b - b'J' + 18)),
        b'M'..=b'N' => Some(u32::from(b - b'M' + 20)),
        b'P'..=b'T' => Some(u32::from(b - b'P' + 22)),
        b'V'..=b'Z' => Some(u32::from(b - b'V' + 27)),
        _ => None,
    }
}

/// `decodeCrockford32`.
pub fn decode_crockford32(raw: &str) -> Option<Vec<u8>> {
    let upper = raw.to_ascii_uppercase();
    let stripped = upper
        .strip_prefix("PT-")
        .or_else(|| upper.strip_prefix("PT"))
        .unwrap_or(upper.as_str());
    let clean: Vec<u8> = stripped
        .bytes()
        .filter(|b| b.is_ascii_alphanumeric())
        .collect();
    if clean.is_empty() {
        return None;
    }
    let mut bits: u32 = 0;
    let mut value: u32 = 0;
    let mut bytes = Vec::with_capacity((clean.len() * 5) / 8);
    for ch in clean {
        let idx = crockford_val(ch)?;
        value = (value << 5) | idx;
        bits += 5;
        if bits >= 8 {
            bytes.push(((value >> (bits - 8)) & 0xff) as u8);
            bits -= 8;
        }
    }
    Some(bytes)
}

/// `formatShortPairCode`: `PT-XXXX-XXXX-...` grouped in 4s.
pub fn format_short_pair_code(payload48: &[u8]) -> String {
    let raw = encode_crockford32(payload48);
    let mut out = String::with_capacity(3 + raw.len() + raw.len() / 4);
    out.push_str("PT-");
    for (idx, chunk) in raw.as_bytes().chunks(4).enumerate() {
        if idx > 0 {
            out.push('-');
        }
        out.push_str(std::str::from_utf8(chunk).expect("ASCII Crockford32"));
    }
    out
}

/// Ephemeral pairing invite generated by [`create_pair_invite`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairInvite {
    pub session_id: [u8; 16],
    pub invite_secret: [u8; 32],
    pub session_id_hex: String,
    pub uri: String,
    pub code: String,
}

impl PairInvite {
    pub fn zeroize(&mut self) {
        self.invite_secret.zeroize();
    }
}

/// `createPairInvite`: generates (or encodes provided) 16B `sessionId` + 32B `inviteSecret`
/// into both a `peartube://pair/...` URI and a short Crockford Base32 `PT-...` code.
pub fn create_pair_invite(
    session_id: Option<[u8; 16]>,
    invite_secret: Option<[u8; 32]>,
    peer_key: &str,
    lan_host: &str,
    lan_port: u16,
) -> PairInvite {
    let sid = session_id.unwrap_or_else(rand::random);
    let sec = invite_secret.unwrap_or_else(rand::random);
    let mut payload = [0u8; 48];
    payload[..16].copy_from_slice(&sid);
    payload[16..].copy_from_slice(&sec);
    let token = bytes_to_base64_url(&payload);
    let code = format_short_pair_code(&payload);
    payload.zeroize();

    let pk = js_trim(peer_key).to_lowercase();
    let mut q = Vec::new();
    if is_hex64(&pk) {
        q.push(format!("pk={pk}"));
    }
    if !lan_host.is_empty() && lan_port > 0 {
        q.push(format!(
            "lan={}",
            encode_uri_component(&format!("{lan_host}:{lan_port}"))
        ));
    }
    let uri = if q.is_empty() {
        format!("peartube://pair/{token}")
    } else {
        format!("peartube://pair/{token}?{}", q.join("&"))
    };
    PairInvite {
        session_id: sid,
        invite_secret: sec,
        session_id_hex: hex_encode(&sid),
        uri,
        code,
    }
}

/// Decoded invite parsed from either a `peartube://pair/...` URI or a `PT-...` Crockford code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPairInvite {
    /// `candidate` for a `?m=c` QR link, else `inviter`.
    pub mode: String,
    pub session_id: [u8; 16],
    pub invite_secret: [u8; 32],
    pub peer_key: String,
    pub lan_host: String,
    pub lan_port: u16,
}

impl ParsedPairInvite {
    pub fn zeroize(&mut self) {
        self.invite_secret.zeroize();
    }
}

/// `parsePairInvite`.
pub fn parse_pair_invite(raw: &str) -> Result<ParsedPairInvite, String> {
    let trimmed = js_trim(raw);
    if trimmed.is_empty() {
        return Err("Pairing link or invite code required".to_owned());
    }
    if has_peartube_scheme(trimmed) {
        let parsed = parse_uri(trimmed).map_err(|e| e.to_string())?;
        let ParsedUri::Pair {
            token,
            peer_key,
            lan_host,
            lan_port,
            mode,
        } = parsed
        else {
            return Err("Expected a peartube://pair/ invite link".to_owned());
        };
        let (session_id, invite_secret) = split_invite_payload(&token)
            .ok_or_else(|| "Malformed peartube://pair invite payload".to_owned())?;
        return Ok(ParsedPairInvite {
            mode,
            session_id,
            invite_secret,
            peer_key,
            lan_host,
            lan_port,
        });
    }
    let mut bytes = decode_crockford32(trimmed)
        .filter(|b| b.len() == 48)
        .ok_or_else(|| "Invalid PearTube pairing code".to_owned())?;
    let mut session_id = [0u8; 16];
    let mut invite_secret = [0u8; 32];
    session_id.copy_from_slice(&bytes[..16]);
    invite_secret.copy_from_slice(&bytes[16..48]);
    bytes.zeroize();
    Ok(ParsedPairInvite {
        mode: "inviter".to_owned(),
        session_id,
        invite_secret,
        peer_key: String::new(),
        lan_host: String::new(),
        lan_port: 0,
    })
}

/// `/^peartube:/i`.
fn has_peartube_scheme(text: &str) -> bool {
    text.get(..9)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("peartube:"))
}

/// Splits a base64url `sessionId || secret` token; `None` unless it is exactly 48 bytes.
fn split_invite_payload(token: &str) -> Option<([u8; 16], [u8; 32])> {
    let mut bytes = base64_url_to_bytes(token)?;
    let split = (bytes.len() == 48).then(|| {
        let mut session_id = [0u8; 16];
        let mut secret = [0u8; 32];
        session_id.copy_from_slice(&bytes[..16]);
        secret.copy_from_slice(&bytes[16..]);
        (session_id, secret)
    });
    bytes.zeroize();
    split
}

/// `capUtf8Bytes`: the longest run of whole characters from the start that fits `max_bytes`.
pub fn cap_utf8_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut out = String::with_capacity(max_bytes);
    for ch in text.chars() {
        if out.len() + ch.len_utf8() > max_bytes {
            break;
        }
        out.push(ch);
    }
    out
}

/// QR-only candidate invite from [`create_pair_candidate_invite`]. It has no short code: the
/// secret travels only in the QR, pinned to the TV's peer key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairCandidateInvite {
    pub session_id: [u8; 16],
    pub candidate_secret: [u8; 32],
    pub session_id_hex: String,
    pub peer_key: String,
    pub qr_payload: String,
}

impl PairCandidateInvite {
    pub fn zeroize(&mut self) {
        self.candidate_secret.zeroize();
    }
}

/// `createPairCandidateInvite`: `peartube://pair/<sid||secret>?m=c&pk=<tv key>[&lan=host:port]`.
pub fn create_pair_candidate_invite(
    session_id: Option<[u8; 16]>,
    candidate_secret: Option<[u8; 32]>,
    peer_key: &str,
    lan_host: &str,
    lan_port: u16,
) -> Result<PairCandidateInvite, String> {
    let pk = js_trim(peer_key).to_lowercase();
    if !is_hex64(&pk) {
        return Err("Candidate pairing requires a 64-hex peer key (pk)".to_owned());
    }
    let sid = session_id.unwrap_or_else(rand::random);
    let sec = candidate_secret.unwrap_or_else(rand::random);
    let mut payload = [0u8; 48];
    payload[..16].copy_from_slice(&sid);
    payload[16..].copy_from_slice(&sec);
    let mut token = bytes_to_base64_url(&payload);
    payload.zeroize();
    let mut qr_payload = format!("peartube://pair/{token}?m=c&pk={pk}");
    token.zeroize();
    if !lan_host.is_empty() && lan_port > 0 {
        qr_payload.push_str("&lan=");
        qr_payload.push_str(&encode_uri_component(&format!("{lan_host}:{lan_port}")));
    }
    Ok(PairCandidateInvite {
        session_id: sid,
        candidate_secret: sec,
        session_id_hex: hex_encode(&sid),
        peer_key: pk,
        qr_payload,
    })
}

/// Candidate invite decoded by [`parse_pair_candidate_invite`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPairCandidateInvite {
    pub session_id: [u8; 16],
    pub candidate_secret: [u8; 32],
    pub peer_key: String,
    pub lan_host: String,
    pub lan_port: u16,
}

impl ParsedPairCandidateInvite {
    pub fn zeroize(&mut self) {
        self.candidate_secret.zeroize();
    }
}

/// `parsePairCandidateInvite`: accepts only a pk-pinned `?m=c` QR link, never a short code.
pub fn parse_pair_candidate_invite(raw: &str) -> Result<ParsedPairCandidateInvite, String> {
    const NOT_CANDIDATE: &str = "Expected a candidate peartube://pair/?m=c link";
    let trimmed = js_trim(raw);
    if trimmed.is_empty() {
        return Err("Candidate pairing QR link required".to_owned());
    }
    if !has_peartube_scheme(trimmed) {
        return Err(
            "Candidate pairing requires a pk-pinned peartube://pair/?m=c QR link".to_owned(),
        );
    }
    let ParsedUri::Pair {
        token,
        peer_key,
        lan_host,
        lan_port,
        mode,
    } = parse_uri(trimmed).map_err(|e| e.to_string())?
    else {
        return Err(NOT_CANDIDATE.to_owned());
    };
    if mode != "candidate" {
        return Err(NOT_CANDIDATE.to_owned());
    }
    if !is_hex64(&peer_key) {
        return Err("Candidate pairing link must include a 64-hex peer key (pk)".to_owned());
    }
    let (session_id, candidate_secret) = split_invite_payload(&token)
        .ok_or_else(|| "Malformed peartube://pair candidate payload".to_owned())?;
    Ok(ParsedPairCandidateInvite {
        session_id,
        candidate_secret,
        peer_key,
        lan_host,
        lan_port,
    })
}

/// Ephemeral pairing keys derived from `inviteSecret`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairKeys {
    pub pair_topic: [u8; 32],
    pub invite_auth_key: [u8; 32],
    pub invite_enc_key: [u8; 32],
}

impl PairKeys {
    pub fn zeroize(&mut self) {
        self.invite_auth_key.zeroize();
        self.invite_enc_key.zeroize();
    }
}

/// `derivePairKeys`:
/// - `pairTopic = blake2b_256("peartube:pair-topic:v1:" || inviteSecret)`
/// - `inviteAuthKey = SHA256("peartube:pair-auth:v1:" || inviteSecret)`
/// - `inviteEncKey = SHA256("peartube:pair-enc:v1:" || inviteSecret)`
pub fn derive_pair_keys(invite_secret: &[u8; 32]) -> PairKeys {
    let pair_topic = hypercore::crypto::hash(&[b"peartube:pair-topic:v1:", invite_secret]);
    let invite_auth_key = sha256(&[b"peartube:pair-auth:v1:", invite_secret]);
    let invite_enc_key = sha256(&[b"peartube:pair-enc:v1:", invite_secret]);
    PairKeys {
        pair_topic,
        invite_auth_key,
        invite_enc_key,
    }
}

/// `derivePairCandidateKeys`: [`derive_pair_keys`] under the `:cand:v1:` labels.
pub fn derive_pair_candidate_keys(candidate_secret: &[u8; 32]) -> PairKeys {
    PairKeys {
        pair_topic: hypercore::crypto::hash(&[b"peartube:pair-topic:cand:v1:", candidate_secret]),
        invite_auth_key: sha256(&[b"peartube:pair-auth:cand:v1:", candidate_secret]),
        invite_enc_key: sha256(&[b"peartube:pair-enc:cand:v1:", candidate_secret]),
    }
}

/// `computePairRequestMac`.
pub fn compute_pair_request_mac(
    invite_auth_key: &[u8; 32],
    session_id: &[u8; 16],
    candidate_pub: &[u8; 32],
    inviter_pub: &[u8; 32],
    nonce_c: &[u8; 32],
    device_name: &str,
) -> [u8; 32] {
    let name = clean_name(Some(device_name), "PearTube Device");
    let mut msg = Vec::with_capacity(21 + 16 + 32 + 32 + 32 + name.len());
    msg.extend_from_slice(b"peartube:pair-req:v1:");
    msg.extend_from_slice(session_id);
    msg.extend_from_slice(candidate_pub);
    msg.extend_from_slice(inviter_pub);
    msg.extend_from_slice(nonce_c);
    msg.extend_from_slice(name.as_bytes());
    hmac_sha256(invite_auth_key, &msg)
}

/// `computePairNonceCommit`: the phone's commitment to `nonceO`, sent in `offer`.
pub fn compute_pair_nonce_commit(nonce_o: &[u8; 32]) -> [u8; 32] {
    sha256(&[b"peartube:pair-commit:cand:v1:", nonce_o])
}

/// `computePairCandidateOfferMac`.
pub fn compute_pair_candidate_offer_mac(
    invite_auth_key: &[u8; 32],
    session_id: &[u8; 16],
    owner_pub: &[u8; 32],
    candidate_pub: &[u8; 32],
    nonce_o_commit: &[u8; 32],
    phone_name: &str,
) -> [u8; 32] {
    let name = clean_name(Some(phone_name), "PearTube Phone");
    let mut msg = Vec::with_capacity(28 + 16 + 32 * 3 + name.len());
    msg.extend_from_slice(b"peartube:pair-offer:cand:v1:");
    msg.extend_from_slice(session_id);
    msg.extend_from_slice(owner_pub);
    msg.extend_from_slice(candidate_pub);
    msg.extend_from_slice(nonce_o_commit);
    msg.extend_from_slice(name.as_bytes());
    hmac_sha256(invite_auth_key, &msg)
}

/// Inputs of [`compute_pair_candidate_ack_mac`], named as the app names them.
pub struct PairCandidateAck<'a> {
    pub session_id: &'a [u8; 16],
    pub candidate_pub: &'a [u8; 32],
    pub owner_pub: &'a [u8; 32],
    pub nonce_o_commit: &'a [u8; 32],
    pub nonce_c: &'a [u8; 32],
    pub device_name: &'a str,
}

/// `computePairCandidateAckMac`.
pub fn compute_pair_candidate_ack_mac(
    invite_auth_key: &[u8; 32],
    ack: &PairCandidateAck,
) -> [u8; 32] {
    let name = clean_name(Some(ack.device_name), "PearTube TV");
    let mut msg = Vec::with_capacity(26 + 16 + 32 * 4 + name.len());
    msg.extend_from_slice(b"peartube:pair-ack:cand:v1:");
    msg.extend_from_slice(ack.session_id);
    msg.extend_from_slice(ack.candidate_pub);
    msg.extend_from_slice(ack.owner_pub);
    msg.extend_from_slice(ack.nonce_o_commit);
    msg.extend_from_slice(ack.nonce_c);
    msg.extend_from_slice(name.as_bytes());
    hmac_sha256(invite_auth_key, &msg)
}

/// `computePairSasCode`: 4-digit zero-padded human-verifiable SAS check code. `peer_pub` is the
/// inviter (`peartube/pair/v1`) or the owner phone (candidate). With `nonce_o` the code uses the
/// candidate commit-reveal label.
pub fn compute_pair_sas_code(
    invite_auth_key: &[u8; 32],
    session_id: &[u8; 16],
    candidate_pub: &[u8; 32],
    peer_pub: &[u8; 32],
    nonce_c: &[u8; 32],
    nonce_o: Option<&[u8; 32]>,
) -> String {
    let digest = match nonce_o {
        Some(nonce_o) => sha256(&[
            b"peartube:pair-sas:cand:v1:",
            invite_auth_key,
            session_id,
            candidate_pub,
            peer_pub,
            nonce_c,
            nonce_o,
        ]),
        None => sha256(&[
            b"peartube:pair-sas:v1:",
            invite_auth_key,
            session_id,
            candidate_pub,
            peer_pub,
            nonce_c,
        ]),
    };
    let num = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    format!("{:04}", num % 10_000)
}

/// `derivePairSessionKey`. With `nonce_o` the key uses the candidate commit-reveal label.
pub fn derive_pair_session_key(
    invite_enc_key: &[u8; 32],
    session_id: &[u8; 16],
    candidate_pub: &[u8; 32],
    nonce_c: &[u8; 32],
    nonce_o: Option<&[u8; 32]>,
) -> [u8; 32] {
    match nonce_o {
        Some(nonce_o) => sha256(&[
            b"peartube:pair-payload:cand:v1:",
            invite_enc_key,
            session_id,
            candidate_pub,
            nonce_c,
            nonce_o,
        ]),
        None => sha256(&[
            b"peartube:pair-payload:v1:",
            invite_enc_key,
            session_id,
            candidate_pub,
            nonce_c,
        ]),
    }
}

/// The phone's checks of the TV's `offer` answer, in the app's order: an `error` over
/// [`PAIR_CANDIDATE_MAX_ERROR_BYTES`], a refusal (its `error`, else `offer_rejected`), then a
/// `deviceName` over [`PAIR_CANDIDATE_MAX_NAME_BYTES`].
pub fn check_pair_candidate_offer_ack(ack: &PairCandidateOfferAck) -> Result<(), String> {
    if ack.error.len() > PAIR_CANDIDATE_MAX_ERROR_BYTES {
        return Err("error_too_long".to_owned());
    }
    if !ack.accepted {
        return Err(if ack.error.is_empty() {
            "offer_rejected".to_owned()
        } else {
            ack.error.clone()
        });
    }
    if ack.device_name.len() > PAIR_CANDIDATE_MAX_NAME_BYTES {
        return Err("name_too_long".to_owned());
    }
    Ok(())
}

/// The phone's checks of the TV's `reveal` answer: an over-long `error`, then a refusal (its
/// `error`, else `reveal_failed`).
pub fn check_pair_candidate_reveal_ack(ack: &PairCandidateRevealAck) -> Result<(), String> {
    if ack.error.len() > PAIR_CANDIDATE_MAX_ERROR_BYTES {
        return Err("error_too_long".to_owned());
    }
    if !ack.ok {
        return Err(if ack.error.is_empty() {
            "reveal_failed".to_owned()
        } else {
            ack.error.clone()
        });
    }
    Ok(())
}

/// The TV refuses an `offer` whose `phoneName` is over [`PAIR_CANDIDATE_MAX_NAME_BYTES`].
pub fn pair_candidate_phone_name_fits(phone_name: &str) -> bool {
    phone_name.len() <= PAIR_CANDIDATE_MAX_NAME_BYTES
}

/// Both sides refuse a sealed vault over [`PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES`].
pub fn pair_candidate_ciphertext_fits(ciphertext: &[u8]) -> bool {
    ciphertext.len() <= PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES
}

/// A `result` reason is cut, not refused: the app caps it with `capUtf8Bytes` on both sides.
pub fn cap_pair_candidate_reason(reason: &str) -> String {
    cap_utf8_bytes(reason, PAIR_CANDIDATE_MAX_ERROR_BYTES)
}

/// `encryptPairPayload`: XSalsa20-Poly1305 encryption of JSON payload with plaintext zeroization.
pub fn encrypt_pair_payload(
    session_key: &[u8; 32],
    payload: &Value,
    nonce: Option<&[u8; 24]>,
) -> Result<([u8; 24], Vec<u8>), String> {
    let mut msg = serde_json::to_vec(payload).map_err(|e| format!("JSON error: {e}"))?;
    let nonce_bytes: [u8; 24] = match nonce {
        Some(n) => *n,
        None => rand::random(),
    };
    let cipher = XSalsa20Poly1305::new_from_slice(session_key).expect("32-byte key");
    let res = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), msg.as_slice())
        .map_err(|_| "Failed to encrypt pairing payload".to_owned());
    msg.zeroize();
    Ok((nonce_bytes, res?))
}

/// `decryptPairPayload`: XSalsa20-Poly1305 decryption of JSON payload with plaintext zeroization.
pub fn decrypt_pair_payload(
    session_key: &[u8; 32],
    nonce: &[u8; 24],
    ciphertext: &[u8],
) -> Option<Value> {
    if ciphertext.len() < SECRETBOX_MAC_BYTES {
        return None;
    }
    let mut out = XSalsa20Poly1305::new_from_slice(session_key)
        .ok()?
        .decrypt(Nonce::from_slice(nonce), ciphertext)
        .ok()?;
    let parsed = serde_json::from_slice::<Value>(&out).ok();
    out.zeroize();
    parsed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::hex_decode;
    use serde_json::json;

    #[test]
    fn js_cross_engine_parity_vectors() {
        // Vectors generated directly from peartube/src/pairing.js and peartube/src/protocol.js.
        let session_id: [u8; 16] = hex_decode("00112233445566778899aabbccddeeff")
            .expect("session_id hex")
            .try_into()
            .expect("session_id len");
        let invite_secret: [u8; 32] =
            hex_decode("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20")
                .expect("invite_secret hex")
                .try_into()
                .expect("invite_secret len");
        let peer_key = "aa".repeat(32);

        let inv = create_pair_invite(
            Some(session_id),
            Some(invite_secret),
            &peer_key,
            "192.168.1.42",
            49152,
        );
        assert_eq!(
            inv.uri,
            "peartube://pair/ABEiM0RVZneImaq7zN3u_wECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8g?pk=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&lan=192.168.1.42%3A49152"
        );
        assert_eq!(
            inv.code,
            "PT-008J-4CT4-ANK7-F24S-NAXW-SQFE-ZW0G-40R4-0M30-E209-185G-R38E-1W81-24GK-2GAH-C5RR-34D1-P70X-3RFJ-0"
        );
        assert_eq!(inv.session_id_hex, "00112233445566778899aabbccddeeff");

        let parsed_uri = parse_pair_invite(&inv.uri).expect("parse uri");
        assert_eq!(parsed_uri.session_id, session_id);
        assert_eq!(parsed_uri.invite_secret, invite_secret);
        assert_eq!(parsed_uri.peer_key, peer_key);
        assert_eq!(parsed_uri.lan_host, "192.168.1.42");
        assert_eq!(parsed_uri.lan_port, 49152);

        let parsed_code = parse_pair_invite(&inv.code).expect("parse code");
        assert_eq!(parsed_code.session_id, session_id);
        assert_eq!(parsed_code.invite_secret, invite_secret);
        assert_eq!(parsed_code.peer_key, "");
        assert_eq!(parsed_code.lan_host, "");
        assert_eq!(parsed_code.lan_port, 0);

        let mut keys = derive_pair_keys(&invite_secret);
        assert_eq!(
            hex_encode(&keys.pair_topic),
            "27dfe86cecc3939e81f829f3c6cf990ee7da3ebe4e9587a99d1f930d5f2d0f33"
        );
        assert_eq!(
            hex_encode(&keys.invite_auth_key),
            "6c2dbaffc73d05038a186ee846c06dd1ec4e75858522d62665c9fca73eb9ee51"
        );
        assert_eq!(
            hex_encode(&keys.invite_enc_key),
            "bb65844027fee8d8a57428bb35933e8711392d9079d904caea1c8ea18f8873a8"
        );

        let candidate_pub = [0xbbu8; 32];
        let inviter_pub = [0xaau8; 32];
        let nonce_c = [0xccu8; 32];
        let mac = compute_pair_request_mac(
            &keys.invite_auth_key,
            &session_id,
            &candidate_pub,
            &inviter_pub,
            &nonce_c,
            "  Pixel 9  ",
        );
        assert_eq!(
            hex_encode(&mac),
            "178a3a687d152f700d61c20bcd0d305f7c57e6298c87337dbc920843af6c9333"
        );

        let sas_code = compute_pair_sas_code(
            &keys.invite_auth_key,
            &session_id,
            &candidate_pub,
            &inviter_pub,
            &nonce_c,
            None,
        );
        assert_eq!(sas_code, "8507");

        let mut session_key = derive_pair_session_key(
            &keys.invite_enc_key,
            &session_id,
            &candidate_pub,
            &nonce_c,
            None,
        );
        assert_eq!(
            hex_encode(&session_key),
            "039da42d1f74d9c9032fa64abd57cf6dec29a7e7b02c8a14ddc43f9140e37281"
        );

        let nonce = [0xddu8; 24];
        let payload = json!({
            "mnemonic": "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about",
            "channelKey": "11".repeat(32),
            "accountKey": "22".repeat(32),
            "inviterName": "Home Relay"
        });
        let (out_nonce, ct) =
            encrypt_pair_payload(&session_key, &payload, Some(&nonce)).expect("encrypt");
        assert_eq!(out_nonce, nonce);
        assert_eq!(
            hex_encode(&ct),
            "156bb6d9754d9a206f311a9768abd52326d7dd9b777b5f1f7458add5228a85f5ddc6bca6c438774d0f076bb3de3ea0d0e05a5529e558139a9dc7cff4618b4dffc2f731be6c93ac19dc09b31ccc3d8a4576d380988494b20ecd7cfa9e507e029b73c1d46d3a7a4d990761011c8778f5950b8150107959bc1e317daad79a6803601a2e30c1cebacc52ec5e046e07111b1b700e994b167154ded8250efd9f6035ed4bc8e9b3f720aa2834a7119955cd383a5ab78785a13d33848fd3b6515d2228ff8d5df428e9510b7b288e7cf7f5865f770eac2bdae73baffc48d5ec5afbf2638adb41d20bf6062a5d482282a24158bd569261649dc2214ed9da389dcf6b95c980142a5bb8b3267db58c5580f78110ab61085dacd440277ef9419b4c888d3c248f505268e11869c0ca2bae0089e945f667a4d5f2606f2cc4"
        );

        let opened = decrypt_pair_payload(&session_key, &out_nonce, &ct).expect("decrypt");
        assert_eq!(opened, payload);

        let mut wrong_key = session_key;
        wrong_key[0] ^= 1;
        assert_eq!(decrypt_pair_payload(&wrong_key, &out_nonce, &ct), None);

        keys.zeroize();
        session_key.zeroize();
        assert!(keys.invite_auth_key.iter().all(|&b| b == 0));
        assert!(keys.invite_enc_key.iter().all(|&b| b == 0));
        assert!(session_key.iter().all(|&b| b == 0));
    }

    #[test]
    fn crockford_accepts_ambiguous_letters_and_lowercase() {
        let raw = [0x01u8; 48];
        let code = format_short_pair_code(&raw);
        let fuzzy = code.to_lowercase().replace('0', "o").replace('1', "l");
        let parsed = parse_pair_invite(&fuzzy).expect("fuzzy decode");
        assert_eq!(parsed.session_id, [0x01u8; 16]);
        assert_eq!(parsed.invite_secret, [0x01u8; 32]);
    }

    fn hex32(text: &str) -> [u8; 32] {
        hex_decode(text)
            .and_then(|b| b.try_into().ok())
            .expect("32-byte hex")
    }

    // `PAIR_CANDIDATE_GOLDEN_VECTORS` from the app's test/tv-guest-and-pair-candidate.test.js.
    #[test]
    fn candidate_invite_and_cand_v1_vectors_match_the_app() {
        let sid = [0x11u8; 16];
        let sec = [0x22u8; 32];
        let cand_pub = [0x33u8; 32];
        let owner_pub = [0x44u8; 32];
        let nonce_o = [0x55u8; 32];
        let nonce_c = [0x66u8; 32];
        let payload_nonce = [0x77u8; 24];
        let cand_hex = "33".repeat(32);

        for bad in ["", "not-hex"] {
            let err = create_pair_candidate_invite(None, None, bad, "", 0).expect_err("pk");
            assert!(err.contains("peer key (pk)"), "{err}");
        }
        for short in ["ABCD-EFGH", "PT-AAAA-BBBB"] {
            let err = parse_pair_candidate_invite(short).expect_err("short code");
            assert!(err.contains("pk-pinned"), "{err}");
        }

        let inv =
            create_pair_candidate_invite(Some(sid), Some(sec), &cand_hex, "192.168.1.42", 45123)
                .expect("invite");
        assert_eq!(
            inv.qr_payload,
            "peartube://pair/ERERERERERERERERERERESIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIi?m=c&pk=3333333333333333333333333333333333333333333333333333333333333333&lan=192.168.1.42%3A45123"
        );
        let pair = match parse_uri(&inv.qr_payload) {
            Ok(ParsedUri::Pair {
                peer_key,
                lan_host,
                lan_port,
                mode,
                ..
            }) => Some((mode, peer_key, lan_host, lan_port)),
            _ => None,
        };
        let (mode, peer_key, lan_host, lan_port) = pair.expect("pair uri");
        assert_eq!(
            (
                mode.as_str(),
                peer_key.as_str(),
                lan_host.as_str(),
                lan_port
            ),
            ("candidate", cand_hex.as_str(), "192.168.1.42", 45123)
        );
        let parsed = parse_pair_candidate_invite(&inv.qr_payload).expect("parse qr");
        assert_eq!(
            (
                parsed.session_id,
                parsed.candidate_secret,
                parsed.peer_key.as_str()
            ),
            (sid, sec, cand_hex.as_str())
        );
        assert_eq!(
            parse_pair_invite(&inv.qr_payload).expect("v1 parse").mode,
            "candidate"
        );

        let token = inv
            .qr_payload
            .trim_start_matches("peartube://pair/")
            .split('?')
            .next()
            .expect("token");
        let err = parse_pair_candidate_invite(&format!("peartube://pair/{token}?m=c"))
            .expect_err("missing pk");
        assert!(err.contains("peer key (pk)"), "{err}");
        let err = parse_pair_candidate_invite(&format!("peartube://pair/{token}?pk={cand_hex}"))
            .expect_err("missing m=c");
        assert!(err.contains("m=c"), "{err}");

        let keys = derive_pair_candidate_keys(&sec);
        assert_eq!(
            keys.pair_topic,
            hex32("3c58686152ba73202690f71e36dda7ec2ba74d7ff8945504f279d488d89c9a36")
        );
        assert_eq!(
            keys.invite_auth_key,
            hex32("a09531f69094f17a98e887a98cbef06b478cf4d0a53aa3fd91211d2f1b0fabfc")
        );
        assert_eq!(
            keys.invite_enc_key,
            hex32("56a025b20d5f803138194e221bf8aa2a80f61c62dfc767fe403291715c68326f")
        );
        let commit = compute_pair_nonce_commit(&nonce_o);
        assert_eq!(
            commit,
            hex32("d653ac4d41878c5f395ab8e7508f4e74f31e7c47753d313e5828c1761eb0cca1")
        );
        let offer_mac = compute_pair_candidate_offer_mac(
            &keys.invite_auth_key,
            &sid,
            &owner_pub,
            &cand_pub,
            &commit,
            "Owner Phone",
        );
        assert_eq!(
            offer_mac,
            hex32("9ac02745e9110afab90eae5d5afd313aed9c9954f7ffa44dfe65302db4dcef76")
        );
        let ack = PairCandidateAck {
            session_id: &sid,
            candidate_pub: &cand_pub,
            owner_pub: &owner_pub,
            nonce_o_commit: &commit,
            nonce_c: &nonce_c,
            device_name: "Living Room TV",
        };
        assert_eq!(
            compute_pair_candidate_ack_mac(&keys.invite_auth_key, &ack),
            hex32("debc2286c12ba00fdb2fd32ab5391287edc2985a833a27d88a4f462171835a37")
        );
        let sas = compute_pair_sas_code(
            &keys.invite_auth_key,
            &sid,
            &cand_pub,
            &owner_pub,
            &nonce_c,
            Some(&nonce_o),
        );
        assert_eq!(sas, "4926");
        let v1_keys = derive_pair_keys(&sec);
        let v1_sas = compute_pair_sas_code(
            &v1_keys.invite_auth_key,
            &sid,
            &cand_pub,
            &owner_pub,
            &nonce_c,
            None,
        );
        assert_ne!(sas, v1_sas);

        let session_key = derive_pair_session_key(
            &keys.invite_enc_key,
            &sid,
            &cand_pub,
            &nonce_c,
            Some(&nonce_o),
        );
        assert_eq!(
            session_key,
            hex32("d6bf07b674e92a849876909035d8687c8b485376473c2ff72586489782dff1ae")
        );
        let payload = json!({
            "masterSeed": "aa".repeat(32),
            "channelKey": "bb".repeat(32),
            "accountKey": "cc".repeat(32),
            "inviterName": "Owner Phone",
        });
        let (_, ct) =
            encrypt_pair_payload(&session_key, &payload, Some(&payload_nonce)).expect("seal");
        assert_eq!(
            hex_encode(&ct),
            "62197eca184ef25e769f1af0db66471865205e6191130a59a3e28a1a7bfbd661bcd0ccd8a8acd02e26eae6b2501c81ab8dd2bec018ae09579a95158d23ed4160488b9b3ba2fd69877ed518c2a53ac6de1282f51bf3f74b123e8799cf06f7f7eb3265c868c95959b6821dbe69c6895661f4a0805e5f23e3b71afb6e277dfa2bb6d95add99a51c3754d746ac7bd7bd96e4aea3d00552894e02e7a68f765519c163cde027982143a30b33217dafaf8612a352f27c09746539bafc9c2f0e0bfb1cb7bd1dccdb6466b44a2e7350b377d23759559f5e7beee5de5eb6aca6cb9a88f24d33e6aba2542eb3d61176a683543c6d5640ca4347c0c925270051d4e790c200a8cb87ccad672dde49335964e2bc11378249485f6d9e6dd4a214aff6681d"
        );
    }

    // `capUtf8Bytes` cuts at a character, never inside one.
    #[test]
    fn cap_utf8_bytes_keeps_whole_characters() {
        assert_eq!(cap_utf8_bytes("abc", 3), "abc");
        assert_eq!(cap_utf8_bytes("aé", 2), "a");
        assert_eq!(cap_utf8_bytes("aé", 3), "aé");
        assert_eq!(cap_utf8_bytes("x🎬y", 4), "x");
        assert_eq!(cap_utf8_bytes("x🎬y", 5), "x🎬");
        assert_eq!(cap_pair_candidate_reason(&"é".repeat(200)).len(), 256);
    }
}
