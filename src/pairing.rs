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

/// Default ephemeral pairing invite lifetime (5 minutes).
pub const PAIR_DEFAULT_TTL_MS: u64 = 5 * 60 * 1000;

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
    if trimmed.len() >= 9 && trimmed.as_bytes()[..9].eq_ignore_ascii_case(b"peartube:") {
        let parsed = parse_uri(trimmed).map_err(|e| e.to_string())?;
        let ParsedUri::Pair {
            token,
            peer_key,
            lan_host,
            lan_port,
        } = parsed
        else {
            return Err("Expected a peartube://pair/ invite link".to_owned());
        };
        let mut bytes = base64_url_to_bytes(&token)
            .filter(|b| b.len() == 48)
            .ok_or_else(|| "Malformed peartube://pair invite payload".to_owned())?;
        let mut session_id = [0u8; 16];
        let mut invite_secret = [0u8; 32];
        session_id.copy_from_slice(&bytes[..16]);
        invite_secret.copy_from_slice(&bytes[16..48]);
        bytes.zeroize();
        return Ok(ParsedPairInvite {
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
        session_id,
        invite_secret,
        peer_key: String::new(),
        lan_host: String::new(),
        lan_port: 0,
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

/// `computePairSasCode`: 4-digit zero-padded human-verifiable SAS check code.
pub fn compute_pair_sas_code(
    invite_auth_key: &[u8; 32],
    session_id: &[u8; 16],
    candidate_pub: &[u8; 32],
    inviter_pub: &[u8; 32],
    nonce_c: &[u8; 32],
) -> String {
    let digest = sha256(&[
        b"peartube:pair-sas:v1:",
        invite_auth_key,
        session_id,
        candidate_pub,
        inviter_pub,
        nonce_c,
    ]);
    let num = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    format!("{:04}", num % 10_000)
}

/// `derivePairSessionKey`.
pub fn derive_pair_session_key(
    invite_enc_key: &[u8; 32],
    session_id: &[u8; 16],
    candidate_pub: &[u8; 32],
    nonce_c: &[u8; 32],
) -> [u8; 32] {
    sha256(&[
        b"peartube:pair-payload:v1:",
        invite_enc_key,
        session_id,
        candidate_pub,
        nonce_c,
    ])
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
        );
        assert_eq!(sas_code, "8507");

        let mut session_key =
            derive_pair_session_key(&keys.invite_enc_key, &session_id, &candidate_pub, &nonce_c);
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
}
