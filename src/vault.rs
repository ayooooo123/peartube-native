//! Encrypted at-rest vault (`vault.enc`, mode `0600`) and write-only sealed-box pending queue,
//! ported byte-for-byte from `src/vault.js`.

use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use xsalsa20poly1305::aead::{Aead, KeyInit};
use xsalsa20poly1305::{Nonce, XSalsa20Poly1305};
use zeroize::Zeroize;

use crate::app_settings::{js_number, js_string_or_empty};
use crate::external::store::{StateReadError, WriteError, write_json_state_read_back};
use crate::mnemonic::{seal_for_public_key, unseal_with_keypair};
use crate::protocol::{clean_text, hex_decode, hex_encode, is_hex64, is_hex144};
use crate::storage_format::{VAULT_PAYLOAD_FIELDS, unknown_fields};

pub const VAULT_VERSION: u32 = 1;
pub const DEFAULT_PBKDF2_ITERATIONS: u32 = 600_000;
pub const SLOT_KINDS: [&str; 4] = ["keychain", "passkey", "passphrase", "keyfile"];
const MAX_PENDING_BYTES: usize = 64 * 1024;
const SECRETBOX_MAC_BYTES: usize = 16;

/// Error returned by vault operations; its message matches `src/vault.js`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VaultError {
    message: String,
    replaced: bool,
}

impl VaultError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            replaced: false,
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The write failed, but the new `vault.enc` is in place all the same.
    pub fn replaced(&self) -> bool {
        self.replaced
    }
}

impl From<WriteError> for VaultError {
    fn from(failure: WriteError) -> Self {
        Self {
            message: failure.error.message(),
            replaced: failure.replaced,
        }
    }
}

impl fmt::Display for VaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for VaultError {}

fn is_hex48(s: &str) -> bool {
    s.len() == 48
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn random_uuid() -> String {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

fn slice_utf16(text: &str, max_units: usize) -> String {
    let units: Vec<u16> = text.encode_utf16().take(max_units).collect();
    String::from_utf16_lossy(&units)
}

fn parse_hex32(hex: &str) -> Option<[u8; 32]> {
    if !is_hex64(hex) {
        return None;
    }
    hex_decode(hex)?.try_into().ok()
}

/// `hmacSha256`.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let hashed;
    let block_key: &[u8] = if key.len() > 64 {
        hashed = sha256(&[key]);
        &hashed
    } else {
        key
    };
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for (i, &byte) in block_key.iter().enumerate() {
        ipad[i] ^= byte;
        opad[i] ^= byte;
    }
    let inner = sha256(&[&ipad, data]);
    sha256(&[&opad, &inner])
}

/// Pure SHA-256 `pbkdf2Sha256` matching `src/vault.js` byte-for-byte.
pub fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32, dk_len: usize) -> Vec<u8> {
    let iters = iterations.max(1);
    let blocks = dk_len.div_ceil(32);
    let mut out = Vec::with_capacity(blocks * 32);
    let mut salt_with_idx = Vec::with_capacity(salt.len() + 4);
    salt_with_idx.extend_from_slice(salt);
    salt_with_idx.extend_from_slice(&[0u8; 4]);
    for b in 1..=(blocks as u32) {
        let len = salt_with_idx.len();
        salt_with_idx[len - 4..].copy_from_slice(&b.to_be_bytes());
        let mut u = hmac_sha256(password, &salt_with_idx);
        let mut t = u;
        for _ in 1..iters {
            u = hmac_sha256(password, &u);
            for j in 0..32 {
                t[j] ^= u[j];
            }
        }
        out.extend_from_slice(&t);
    }
    out.truncate(dk_len);
    out
}

/// `derivePrfKek`: `SHA256("peartube:slot:webauthn-prf:v1:" || salt || prfOut)`.
pub fn derive_prf_kek(salt_hex: &str, prf_output_hex: &str) -> Result<[u8; 32], VaultError> {
    let s = salt_hex.trim().to_lowercase();
    let p = prf_output_hex.trim().to_lowercase();
    let (Some(salt_bytes), Some(prf_bytes)) = (parse_hex32(&s), parse_hex32(&p)) else {
        return Err(VaultError::new(
            "Passkey PRF salt and output must be 64 hex characters",
        ));
    };
    Ok(sha256(&[
        b"peartube:slot:webauthn-prf:v1:",
        &salt_bytes,
        &prf_bytes,
    ]))
}

/// `generateVmkHex`.
pub fn generate_vmk_hex() -> String {
    let mut key: [u8; 32] = rand::random();
    let hex = hex_encode(&key);
    key.zeroize();
    hex
}

/// `wrapSlotKey`: `hex(nonce || MAC || ct)` (144 hex chars).
pub fn wrap_slot_key(vmk: &[u8; 32], kek: &[u8; 32], nonce: Option<&[u8; 24]>) -> String {
    let nonce_bytes: [u8; 24] = match nonce {
        Some(n) => *n,
        None => rand::random(),
    };
    let cipher = XSalsa20Poly1305::new_from_slice(kek).expect("32-byte key");
    let boxed = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), vmk.as_slice())
        .expect("secretbox encrypt");
    let mut out = Vec::with_capacity(24 + boxed.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&boxed);
    hex_encode(&out)
}

/// `unwrapSlotKey`.
pub fn unwrap_slot_key(wrapped_hex: &str, kek: &[u8; 32]) -> Option<[u8; 32]> {
    let clean = wrapped_hex.trim().to_lowercase();
    if !is_hex144(&clean) {
        return None;
    }
    let raw = hex_decode(&clean)?;
    let opened = XSalsa20Poly1305::new_from_slice(kek)
        .ok()?
        .decrypt(Nonce::from_slice(&raw[..24]), &raw[24..])
        .ok()?;
    opened.try_into().ok()
}

/// `encryptVaultPayload`.
pub fn encrypt_vault_payload(
    payload: &Value,
    vmk: &[u8; 32],
    nonce: Option<&[u8; 24]>,
) -> Result<(String, String), VaultError> {
    let mut msg =
        serde_json::to_vec(payload).map_err(|e| VaultError::new(format!("JSON error: {e}")))?;
    let nonce_bytes: [u8; 24] = match nonce {
        Some(n) => *n,
        None => rand::random(),
    };
    let cipher = XSalsa20Poly1305::new_from_slice(vmk).expect("32-byte key");
    let boxed = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), msg.as_slice())
        .map_err(|_| VaultError::new("Failed to encrypt vault payload"))?;
    msg.zeroize();
    Ok((hex_encode(&nonce_bytes), hex_encode(&boxed)))
}

/// `{ ...payload, ...payloadExtras }`: the payload with the fields a newer engine sealed in it.
fn with_extras<'a>(payload: &'a Value, extras: &Map<String, Value>) -> std::borrow::Cow<'a, Value> {
    match payload {
        Value::Object(map) if !extras.is_empty() => {
            let mut sealed = map.clone();
            sealed.extend(extras.clone());
            std::borrow::Cow::Owned(Value::Object(sealed))
        }
        _ => std::borrow::Cow::Borrowed(payload),
    }
}

/// `decryptVaultPayload`.
pub fn decrypt_vault_payload(nonce_hex: &str, ct_hex: &str, vmk: &[u8; 32]) -> Option<Value> {
    let n_hex = nonce_hex.trim().to_lowercase();
    let c_hex = ct_hex.trim().to_lowercase();
    if !is_hex48(&n_hex) || c_hex.len() < SECRETBOX_MAC_BYTES * 2 || !c_hex.len().is_multiple_of(2)
    {
        return None;
    }
    if !c_hex
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let nonce = hex_decode(&n_hex)?;
    let boxed = hex_decode(&c_hex)?;
    let mut out = XSalsa20Poly1305::new_from_slice(vmk)
        .ok()?
        .decrypt(Nonce::from_slice(&nonce), boxed.as_slice())
        .ok()?;
    let parsed = serde_json::from_slice::<Value>(&out).ok();
    out.zeroize();
    parsed
}

/// One unlock slot stored in `vault.enc`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultSlot {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub created_at: u64,
    pub kdf: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub salt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iterations: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rp_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapped_vmk: Option<String>,
}

/// Public slot metadata (without `wrappedVmk`), returned by `status()` and `add_slot()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicVaultSlot {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub created_at: u64,
    pub kdf: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub salt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iterations: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rp_id: Option<String>,
}

impl From<&VaultSlot> for PublicVaultSlot {
    fn from(slot: &VaultSlot) -> Self {
        Self {
            id: slot.id.clone(),
            kind: slot.kind.clone(),
            label: slot.label.clone(),
            created_at: slot.created_at,
            kdf: slot.kdf.clone(),
            salt: slot.salt.clone().filter(|s| !s.is_empty()),
            iterations: slot.iterations.filter(|&n| n > 0),
            credential_id: slot.credential_id.clone().filter(|s| !s.is_empty()),
            rp_id: slot.rp_id.clone().filter(|s| !s.is_empty()),
        }
    }
}

/// On-disk `vault.enc` envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultEnvelope {
    pub v: u32,
    pub alg: String,
    #[serde(default)]
    pub channel_key: String,
    #[serde(default)]
    pub owner_public_key: String,
    #[serde(default)]
    pub founded: String,
    #[serde(default)]
    pub seal_public_key: String,
    pub nonce: String,
    pub ct: String,
    #[serde(default)]
    pub slots: Vec<VaultSlot>,
}

/// Non-secret metadata exposed from `vault.enc` even while locked.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultMetadata {
    pub channel_key: String,
    pub owner_public_key: String,
    pub founded: String,
    pub seal_public_key: String,
}

/// `vaultStatus()` reply shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultStatus {
    pub configured: bool,
    pub locked: bool,
    pub channel_key: String,
    pub owner_public_key: String,
    pub seal_public_key: String,
    pub slots: Vec<PublicVaultSlot>,
    pub pending_count: usize,
    /// `identity.json` still holds a readable seed beside the vault, or the write that empties it
    /// is not surely on disk. Only [`crate::identity::Identity`] knows; it is false here.
    pub seed_on_disk: bool,
}

/// `setupVault()` reply shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultSetupResult {
    pub vmk_hex: String,
    pub status: VaultStatus,
    /// The vault is in place, but a power cut can still undo it.
    #[serde(skip)]
    pub flush_error: Option<VaultError>,
}

/// `unlockVault()` reply shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultUnlockResult {
    pub status: VaultStatus,
    pub pending: Vec<Value>,
}

/// `removeVaultSlot()` reply shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultRemoveSlotResult {
    pub removed: bool,
    pub id: String,
    pub slots: Vec<PublicVaultSlot>,
}

/// `sealPending()` reply shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultSealPendingResult {
    pub queued: bool,
    pub pending_count: usize,
}

fn json_u64(value: Option<&Value>) -> Option<u64> {
    let v = value?;
    match v {
        Value::Number(n) => n
            .as_f64()
            .filter(|f| f.is_finite() && *f > 0.0)
            .map(|f| f.floor() as u64),
        Value::String(s) => {
            let n = js_number(s);
            (n.is_finite() && n > 0.0).then_some(n.floor() as u64)
        }
        _ => None,
    }
}

/// Puts `record` in `slots` and returns the slot that is there for it. A slot without a wrapped
/// key only names the holder of the vault key: it takes no other slot's place, and a retry does
/// not name it twice.
fn place_slot(slots: &mut Vec<VaultSlot>, record: VaultSlot) -> PublicVaultSlot {
    if record.wrapped_vmk.is_some() {
        slots.retain(|s| s.id != record.id);
    } else if let Some(kept) = slots
        .iter()
        .find(|s| s.id == record.id || (s.kind == record.kind && s.wrapped_vmk.is_none()))
    {
        return PublicVaultSlot::from(kept);
    }
    let public = PublicVaultSlot::from(&record);
    slots.push(record);
    public
}

fn build_slot_record(vmk: &[u8; 32], opts: &Value) -> Result<VaultSlot, VaultError> {
    let raw_kind = opts
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("keychain")
        .trim()
        .to_lowercase();
    let kind = if raw_kind.is_empty() {
        "keychain".to_owned()
    } else {
        raw_kind
    };
    if !SLOT_KINDS.contains(&kind.as_str()) {
        return Err(VaultError::new(format!(
            "Unsupported vault slot kind: {kind}"
        )));
    }
    let fallback_id = random_uuid();
    let id = slice_utf16(
        &clean_text(opts.get("id").and_then(Value::as_str), &fallback_id),
        64,
    );
    let label = slice_utf16(
        &clean_text(opts.get("label").and_then(Value::as_str), &kind),
        80,
    );
    let created_at = json_u64(opts.get("createdAt")).unwrap_or_else(now_ms);

    if kind == "passphrase" {
        let pass = js_string_or_empty(opts.get("passphrase"));
        if pass.encode_utf16().count() < 4 {
            return Err(VaultError::new("Passphrase must be at least 4 characters"));
        }
        let salt = opts
            .get("saltHex")
            .and_then(Value::as_str)
            .map(|s| s.to_lowercase())
            .filter(|s| is_hex64(s))
            .unwrap_or_else(generate_vmk_hex);
        let salt_bytes = parse_hex32(&salt).expect("64-hex salt");
        let iterations = json_u64(opts.get("iterations"))
            .map(|n| n.min(u64::from(u32::MAX)) as u32)
            .unwrap_or(DEFAULT_PBKDF2_ITERATIONS)
            .max(10_000);
        let mut kek_vec = pbkdf2_sha256(pass.as_bytes(), &salt_bytes, iterations, 32);
        let mut kek: [u8; 32] = kek_vec.as_slice().try_into().expect("32-byte dk");
        let wrapped = wrap_slot_key(vmk, &kek, None);
        kek.zeroize();
        kek_vec.zeroize();
        return Ok(VaultSlot {
            id,
            kind,
            label,
            created_at,
            kdf: "pbkdf2-sha256".to_owned(),
            salt: Some(salt),
            iterations: Some(iterations),
            credential_id: None,
            rp_id: None,
            wrapped_vmk: Some(wrapped),
        });
    }

    if kind == "passkey" {
        let credential_id = js_string_or_empty(opts.get("credentialId"))
            .trim()
            .to_owned();
        if credential_id.is_empty() || credential_id.encode_utf16().count() > 512 {
            return Err(VaultError::new("Passkey credentialId is required"));
        }
        let rp_id = slice_utf16(
            &clean_text(opts.get("rpId").and_then(Value::as_str), ""),
            128,
        );
        let salt = opts
            .get("saltHex")
            .and_then(Value::as_str)
            .map(|s| s.to_lowercase())
            .filter(|s| is_hex64(s))
            .unwrap_or_else(generate_vmk_hex);
        let prf_out = js_string_or_empty(opts.get("prfOutputHex"));
        let mut kek = derive_prf_kek(&salt, &prf_out)?;
        let wrapped = wrap_slot_key(vmk, &kek, None);
        kek.zeroize();
        return Ok(VaultSlot {
            id,
            kind,
            label,
            created_at,
            kdf: "webauthn-prf".to_owned(),
            salt: Some(salt),
            iterations: None,
            credential_id: Some(credential_id),
            rp_id: if rp_id.is_empty() { None } else { Some(rp_id) },
            wrapped_vmk: Some(wrapped),
        });
    }

    let raw_hex = js_string_or_empty(opts.get("rawKeyHex"))
        .trim()
        .to_lowercase();
    if !raw_hex.is_empty() && !is_hex64(&raw_hex) {
        return Err(VaultError::new("Raw slot key must be 64 hex characters"));
    }
    let wrapped_vmk = if raw_hex.is_empty() {
        None
    } else {
        let mut raw_key = parse_hex32(&raw_hex).expect("checked hex64");
        let wrapped = wrap_slot_key(vmk, &raw_key, None);
        raw_key.zeroize();
        Some(wrapped)
    };
    Ok(VaultSlot {
        id,
        kind,
        label,
        created_at,
        kdf: "raw".to_owned(),
        salt: None,
        iterations: None,
        credential_id: None,
        rp_id: None,
        wrapped_vmk,
    })
}

fn unwrap_from_slot(slot: &VaultSlot, creds: &Value) -> Option<[u8; 32]> {
    let wrapped = slot.wrapped_vmk.as_deref().filter(|s| !s.is_empty())?;
    if slot.kdf == "pbkdf2-sha256" {
        let passphrase = creds
            .get("passphrase")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())?;
        let salt_hex = slot.salt.as_deref()?;
        let salt = parse_hex32(&salt_hex.to_lowercase())?;
        let iterations = slot.iterations.unwrap_or(DEFAULT_PBKDF2_ITERATIONS);
        let mut kek_vec = pbkdf2_sha256(passphrase.as_bytes(), &salt, iterations, 32);
        let mut kek: [u8; 32] = kek_vec.as_slice().try_into().ok()?;
        let res = unwrap_slot_key(wrapped, &kek);
        kek.zeroize();
        kek_vec.zeroize();
        return res;
    }
    if slot.kdf == "webauthn-prf" {
        let prf_hex = creds
            .get("prfOutputHex")
            .and_then(Value::as_str)?
            .trim()
            .to_lowercase();
        if !is_hex64(&prf_hex) {
            return None;
        }
        let salt = slot.salt.as_deref()?;
        let mut kek = derive_prf_kek(salt, &prf_hex).ok()?;
        let res = unwrap_slot_key(wrapped, &kek);
        kek.zeroize();
        return res;
    }
    if slot.kdf == "raw" {
        let raw_hex = creds
            .get("rawKeyHex")
            .or_else(|| creds.get("vmkHex"))
            .and_then(Value::as_str)?
            .trim()
            .to_lowercase();
        let mut kek = parse_hex32(&raw_hex)?;
        let res = unwrap_slot_key(wrapped, &kek);
        kek.zeroize();
        return res;
    }
    None
}

/// Compares two vault keys in constant time.
fn same_key(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |diff, (x, y)| diff | (x ^ y)) == 0
}

fn write_atomic_0600(path: &Path, text: &str) -> Result<(), VaultError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| VaultError::new(e.to_string()))?;
    }
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let write = || -> std::io::Result<()> {
        let mut handle = options.open(&tmp)?;
        handle.write_all(text.as_bytes())?;
        drop(handle);
        fs::rename(&tmp, path)
    };
    write().map_err(|e| VaultError::new(e.to_string()))
}

fn append_0600(path: &Path, line: &str) -> Result<(), VaultError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| VaultError::new(e.to_string()))?;
    }
    let mut options = fs::OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut handle = options
        .open(path)
        .map_err(|e| VaultError::new(e.to_string()))?;
    handle
        .write_all(line.as_bytes())
        .map_err(|e| VaultError::new(e.to_string()))
}

/// Manages `<storage>/vault.enc` and `<storage>/sealed-pending.ndjson`.
pub struct VaultManager {
    vault_file: PathBuf,
    pending_file: PathBuf,
    envelope: Option<VaultEnvelope>,
    vmk: Option<[u8; 32]>,
    /// The unlocked payload's fields this engine does not read (a newer engine's), sealed again
    /// with every save.
    payload_extras: Map<String, Value>,
    /// The seal key whose last read of the queue opened no record; a new record resets it. The
    /// queue can keep lines of another identity, and each account change asks for a flush.
    nothing_sealed: Mutex<Option<[u8; 32]>>,
}

/// One queued record: the line in `sealed-pending.ndjson` and what it unseals to.
#[derive(Debug)]
pub struct SealedPending {
    pub line: String,
    pub item: Value,
}

impl Drop for VaultManager {
    fn drop(&mut self) {
        if let Some(mut vmk) = self.vmk.take() {
            vmk.zeroize();
        }
    }
}

impl VaultManager {
    pub fn new(storage: impl AsRef<Path>) -> Self {
        let storage = storage.as_ref();
        let mut mgr = Self {
            vault_file: storage.join("vault.enc"),
            pending_file: storage.join("sealed-pending.ndjson"),
            envelope: None,
            vmk: None,
            payload_extras: Map::new(),
            nothing_sealed: Mutex::new(None),
        };
        mgr.load_envelope();
        mgr
    }

    pub fn vault_file(&self) -> &Path {
        &self.vault_file
    }

    pub fn pending_file(&self) -> &Path {
        &self.pending_file
    }

    fn load_envelope(&mut self) {
        let Ok(text) = fs::read_to_string(&self.vault_file) else {
            self.envelope = None;
            return;
        };
        let Ok(parsed) = serde_json::from_str::<VaultEnvelope>(&text) else {
            self.envelope = None;
            return;
        };
        if parsed.v == VAULT_VERSION && is_hex48(&parsed.nonce.to_lowercase()) {
            self.envelope = Some(parsed);
        } else {
            self.envelope = None;
        }
    }

    /// The old file can hold the only copy of the seed, so a new one must open, and read back as
    /// written, before it takes its place.
    fn save_envelope(&mut self, next: VaultEnvelope) -> Result<(), WriteError> {
        let mut text = serde_json::to_string_pretty(&next)
            .map_err(|e| StateReadError::Unreadable { source: e.into() })?;
        text.push('\n');
        let opens = self
            .vmk
            .is_some_and(|vmk| decrypt_vault_payload(&next.nonce, &next.ct, &vmk).is_some());
        if !opens {
            let source = std::io::Error::other("the new vault.enc does not open");
            return Err(StateReadError::Unreadable { source }.into());
        }
        let saved = write_json_state_read_back(&self.vault_file, text.as_bytes());
        let in_place = match &saved {
            Ok(()) => true,
            Err(failure) => failure.replaced,
        };
        if in_place {
            self.envelope = Some(next);
        }
        saved
    }

    fn set_vmk(&mut self, key: [u8; 32]) {
        if let Some(mut old) = self.vmk.take() {
            old.zeroize();
        }
        self.vmk = Some(key);
    }

    pub fn pending_count(&self) -> usize {
        let Ok(raw) = fs::read_to_string(&self.pending_file) else {
            return 0;
        };
        raw.lines().filter(|line| !line.trim().is_empty()).count()
    }

    pub fn is_configured(&self) -> bool {
        self.envelope.is_some()
    }

    pub fn is_locked(&self) -> bool {
        self.envelope.is_some() && self.vmk.is_none()
    }

    pub fn vmk_hex(&self) -> Option<String> {
        self.vmk.as_ref().map(|vmk| hex_encode(vmk))
    }

    pub fn metadata(&self) -> Option<VaultMetadata> {
        let env = self.envelope.as_ref()?;
        Some(VaultMetadata {
            channel_key: env.channel_key.clone(),
            owner_public_key: env.owner_public_key.clone(),
            founded: env.founded.clone(),
            seal_public_key: env.seal_public_key.clone(),
        })
    }

    pub fn status(&self) -> VaultStatus {
        match &self.envelope {
            Some(env) => VaultStatus {
                configured: true,
                locked: self.vmk.is_none(),
                channel_key: env.channel_key.clone(),
                owner_public_key: env.owner_public_key.clone(),
                seal_public_key: env.seal_public_key.clone(),
                slots: env.slots.iter().map(PublicVaultSlot::from).collect(),
                pending_count: self.pending_count(),
                seed_on_disk: false,
            },
            None => VaultStatus {
                configured: false,
                locked: false,
                channel_key: String::new(),
                owner_public_key: String::new(),
                seal_public_key: String::new(),
                slots: Vec::new(),
                pending_count: self.pending_count(),
                seed_on_disk: false,
            },
        }
    }

    /// Makes the vault. One that is there keeps its key, which other sealed files and unlock slots
    /// need: a setup with the same key (a retry) saves the payload and adds a new slot, any other
    /// setup fails. Once the new `vault.enc` is in place setup has succeeded.
    pub fn setup(
        &mut self,
        payload: &Value,
        meta: VaultMetadata,
        vmk_hex: &str,
        slot: Option<&Value>,
    ) -> Result<VaultSetupResult, VaultError> {
        if self.envelope.is_none() && self.vault_file.exists() {
            return Err(VaultError::new(
                "The saved vault.enc cannot be read, so it was not replaced",
            ));
        }
        let clean_vmk = vmk_hex.trim().to_lowercase();
        let mut key_buf: [u8; 32] = if clean_vmk.is_empty() {
            rand::random()
        } else {
            parse_hex32(&clean_vmk)
                .ok_or_else(|| VaultError::new("Vault master key must be 64 hex characters"))?
        };
        let before = self.envelope.clone();
        let result = (|| {
            if before.is_some() && !self.vmk.is_some_and(|current| same_key(&current, &key_buf)) {
                return Err(VaultError::new(
                    "This device already has a vault, so nothing was changed",
                ));
            }
            let (nonce, ct) =
                encrypt_vault_payload(&with_extras(payload, &self.payload_extras), &key_buf, None)?;
            let record = slot
                .map(|opts| build_slot_record(&key_buf, opts))
                .transpose()?;
            let wrapped = record.as_ref().is_some_and(|r| r.wrapped_vmk.is_some());
            if clean_vmk.is_empty() && !wrapped {
                return Err(VaultError::new(
                    "A vault needs a key or an unlock slot that can open it",
                ));
            }
            let mut slots = before
                .as_ref()
                .map(|env| env.slots.clone())
                .unwrap_or_default();
            if let Some(record) = record {
                place_slot(&mut slots, record);
            }
            let next = VaultEnvelope {
                v: VAULT_VERSION,
                alg: "xsalsa20-poly1305".to_owned(),
                channel_key: meta.channel_key,
                owner_public_key: meta.owner_public_key,
                founded: meta.founded,
                seal_public_key: meta.seal_public_key,
                nonce,
                ct,
                slots,
            };
            if before.is_none() {
                self.set_vmk(key_buf);
            }
            let flush_error = match self.save_envelope(next) {
                Ok(()) => None,
                Err(failure) if failure.replaced => Some(VaultError::from(failure)),
                Err(failure) => {
                    if before.is_none() {
                        self.lock();
                    }
                    return Err(VaultError::from(failure));
                }
            };
            Ok(VaultSetupResult {
                vmk_hex: hex_encode(&key_buf),
                status: self.status(),
                flush_error,
            })
        })();
        key_buf.zeroize();
        result
    }

    pub fn unlock(&mut self, creds: &Value) -> Result<Value, VaultError> {
        let env = self
            .envelope
            .clone()
            .ok_or_else(|| VaultError::new("Vault is not configured"))?;
        let direct_hex = js_string_or_empty(creds.get("vmkHex"))
            .trim()
            .to_lowercase();
        if let Some(mut direct_buf) = parse_hex32(&direct_hex) {
            if let Some(payload) = decrypt_vault_payload(&env.nonce, &env.ct, &direct_buf) {
                self.set_vmk(direct_buf);
                direct_buf.zeroize();
                self.payload_extras = unknown_fields(&payload, &VAULT_PAYLOAD_FIELDS);
                return Ok(payload);
            }
            direct_buf.zeroize();
        }
        let slot_id = creds
            .get("slotId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        for slot in env
            .slots
            .iter()
            .filter(|s| slot_id.is_none_or(|id| s.id == id))
        {
            let Some(mut candidate) = unwrap_from_slot(slot, creds) else {
                continue;
            };
            if let Some(payload) = decrypt_vault_payload(&env.nonce, &env.ct, &candidate) {
                self.set_vmk(candidate);
                candidate.zeroize();
                self.payload_extras = unknown_fields(&payload, &VAULT_PAYLOAD_FIELDS);
                return Ok(payload);
            }
            candidate.zeroize();
        }
        Err(VaultError::new(
            "Could not unlock vault with the provided credentials",
        ))
    }

    pub fn save_unlocked(
        &mut self,
        payload: &Value,
        meta_patch: Option<VaultMetadata>,
    ) -> Result<VaultStatus, VaultError> {
        let (Some(mut next), Some(vmk)) = (self.envelope.clone(), self.vmk) else {
            return Err(VaultError::new("Vault is locked"));
        };
        let (nonce, ct) =
            encrypt_vault_payload(&with_extras(payload, &self.payload_extras), &vmk, None)?;
        if let Some(patch) = meta_patch {
            next.channel_key = patch.channel_key;
            next.owner_public_key = patch.owner_public_key;
            next.founded = patch.founded;
            next.seal_public_key = patch.seal_public_key;
        }
        next.nonce = nonce;
        next.ct = ct;
        self.save_envelope(next)?;
        Ok(self.status())
    }

    pub fn add_slot(&mut self, slot_opts: &Value) -> Result<PublicVaultSlot, VaultError> {
        let (Some(mut next), Some(vmk)) = (self.envelope.clone(), self.vmk) else {
            return Err(VaultError::new("Vault is locked"));
        };
        let record = build_slot_record(&vmk, slot_opts)?;
        let public = place_slot(&mut next.slots, record);
        self.save_envelope(next)?;
        Ok(public)
    }

    pub fn remove_slot(
        &mut self,
        slot_id: &str,
        force: bool,
    ) -> Result<VaultRemoveSlotResult, VaultError> {
        let (Some(mut next), Some(_)) = (self.envelope.clone(), self.vmk) else {
            return Err(VaultError::new("Vault is locked"));
        };
        let before = next.slots.len();
        next.slots.retain(|s| s.id != slot_id);
        if next.slots.len() == before {
            return Err(VaultError::new("Vault slot not found"));
        }
        if next.slots.is_empty() && !force {
            return Err(VaultError::new("Cannot remove the last unlock slot"));
        }
        let slots: Vec<PublicVaultSlot> = next.slots.iter().map(PublicVaultSlot::from).collect();
        self.save_envelope(next)?;
        Ok(VaultRemoveSlotResult {
            removed: true,
            id: slot_id.to_owned(),
            slots,
        })
    }

    pub fn lock(&mut self) -> VaultStatus {
        if let Some(mut vmk) = self.vmk.take() {
            vmk.zeroize();
        }
        self.payload_extras.clear();
        self.status()
    }

    /// Write-only sealed-box queue: works while locked with zero secret keys in RAM.
    pub fn seal_pending(
        &self,
        record: &Value,
        fallback_seal_pub_key: &str,
    ) -> Result<VaultSealPendingResult, VaultError> {
        let pub_key = self
            .envelope
            .as_ref()
            .map(|e| e.seal_public_key.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(fallback_seal_pub_key);
        if !is_hex64(&pub_key.to_lowercase()) {
            return Err(VaultError::new("No seal public key available"));
        }
        let raw = serde_json::to_string(&json!({ "ts": now_ms(), "record": record }))
            .map_err(|e| VaultError::new(e.to_string()))?;
        if raw.len() > MAX_PENDING_BYTES {
            return Err(VaultError::new(
                "Pending sealed record exceeds 64 KiB limit",
            ));
        }
        let sealed = seal_for_public_key(raw.as_bytes(), pub_key)
            .map_err(|_| VaultError::new("Invalid seal public key"))?;
        append_0600(&self.pending_file, &format!("{sealed}\n"))?;
        *self.nothing_sealed() = None;
        Ok(VaultSealPendingResult {
            queued: true,
            pending_count: self.pending_count(),
        })
    }

    fn nothing_sealed(&self) -> MutexGuard<'_, Option<[u8; 32]>> {
        self.nothing_sealed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// `readSealedPending(sealKeyPair)`: the records that this key opens. They stay queued until
    /// [`Self::clear_sealed_pending`] removes their lines.
    pub fn read_sealed_pending(
        &self,
        seal_pub: &[u8; 32],
        seal_sec: &[u8; 32],
    ) -> Vec<SealedPending> {
        if *self.nothing_sealed() == Some(*seal_pub) {
            return Vec::new();
        }
        let Ok(raw) = fs::read_to_string(&self.pending_file) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for hex in raw.lines().map(str::trim).filter(|hex| !hex.is_empty()) {
            let Some(mut buf) = unseal_with_keypair(hex, seal_pub, seal_sec) else {
                continue;
            };
            let parsed = serde_json::from_slice::<Value>(&buf);
            buf.zeroize();
            if let Ok(item) = parsed
                && item.is_object()
            {
                out.push(SealedPending {
                    line: hex.to_owned(),
                    item,
                });
            }
        }
        if out.is_empty() {
            *self.nothing_sealed() = Some(*seal_pub);
        }
        out
    }

    /// `clearSealedPending(consumedLines)`: removes exactly these lines. A line that another
    /// identity on this node sealed, or one sealed since the read, stays queued.
    pub fn clear_sealed_pending(&self, lines: &[String]) -> Result<(), VaultError> {
        let Ok(raw) = fs::read_to_string(&self.pending_file) else {
            return Ok(());
        };
        let mut kept = String::new();
        for hex in raw.lines().map(str::trim) {
            if !hex.is_empty() && !lines.iter().any(|line| line == hex) {
                kept.push_str(hex);
                kept.push('\n');
            }
        }
        if kept.is_empty() {
            fs::remove_file(&self.pending_file).map_err(|e| VaultError::new(e.to_string()))
        } else {
            write_atomic_0600(&self.pending_file, &kept)
        }
    }
}

/// `readRelayEnvVmk`: reads `PEARTUBE_VAULT_KEY` or `PEARTUBE_VAULT_KEY_FILE`.
pub fn read_relay_env_vmk(env: &HashMap<String, String>) -> Result<String, VaultError> {
    if let Some(direct) = env.get("PEARTUBE_VAULT_KEY") {
        let clean = direct.trim().to_lowercase();
        if is_hex64(&clean) {
            return Ok(clean);
        }
    }
    let Some(file) = env
        .get("PEARTUBE_VAULT_KEY_FILE")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return Ok(String::new());
    };
    let raw = fs::read_to_string(file)
        .map_err(|e| VaultError::new(e.to_string()))?
        .trim()
        .to_lowercase();
    if !is_hex64(&raw) {
        return Err(VaultError::new(
            "PEARTUBE_VAULT_KEY_FILE must contain 64 hex characters",
        ));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mnemonic::derive_identity;

    const PHRASE: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";

    /// App #832 (`test/vault-drain-owner.test.js`): B's flush keeps A's sealed records, and A
    /// takes them once after a restart.
    #[test]
    fn a_flush_keeps_the_records_another_identity_sealed() {
        let a = derive_identity(PHRASE).expect("derive A");
        let b = derive_identity(
            "legal winner thank year wave sausage worth useful legal winner thank yellow",
        )
        .expect("derive B");
        let dir = tempfile::tempdir().expect("tempdir");
        // No vault seal key: each record names the key that seals it.
        let queue = VaultManager::new(dir.path());
        let a_pub = hex_encode(&a.seal_public_key);
        let b_pub = hex_encode(&b.seal_public_key);
        for (id, position_ms, key) in [
            ("imdb:tt0832001", 42_000, &a_pub),
            ("imdb:tt0832002", 7_000, &b_pub),
            ("imdb:tt0832003", 9_000, &a_pub),
        ] {
            queue
                .seal_pending(
                    &json!({ "type": "watchProgress", "id": id, "positionMs": position_ms }),
                    key,
                )
                .expect("seal");
        }
        assert_eq!(queue.pending_count(), 3);
        let ids = |items: &[SealedPending]| -> Vec<String> {
            items
                .iter()
                .map(|sealed| {
                    sealed.item["record"]["id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned()
                })
                .collect()
        };
        let clear = |queue: &VaultManager, items: Vec<SealedPending>| {
            let lines: Vec<String> = items.into_iter().map(|sealed| sealed.line).collect();
            queue.clear_sealed_pending(&lines).expect("clear");
        };

        let read = queue.read_sealed_pending(&b.seal_public_key, &b.seal_secret_key);
        assert_eq!(ids(&read), ["imdb:tt0832002"]);
        assert_eq!(queue.pending_count(), 3, "a read removes nothing");
        clear(&queue, read);
        assert_eq!(
            queue.pending_count(),
            2,
            "A's sealed records stay after B's flush"
        );
        assert!(
            queue
                .read_sealed_pending(&b.seal_public_key, &b.seal_secret_key)
                .is_empty(),
            "a second read by B returns nothing"
        );
        assert_eq!(queue.pending_count(), 2);
        queue
            .seal_pending(
                &json!({ "type": "watchProgress", "id": "imdb:tt0832004" }),
                &b_pub,
            )
            .expect("seal");
        let read = queue.read_sealed_pending(&b.seal_public_key, &b.seal_secret_key);
        assert_eq!(
            ids(&read),
            ["imdb:tt0832004"],
            "a record sealed after an empty read"
        );
        clear(&queue, read);

        let restarted = VaultManager::new(dir.path());
        let read = restarted.read_sealed_pending(&a.seal_public_key, &a.seal_secret_key);
        assert_eq!(ids(&read), ["imdb:tt0832001", "imdb:tt0832003"]);
        clear(&restarted, read);
        assert_eq!(restarted.pending_count(), 0);
        assert!(
            restarted
                .read_sealed_pending(&a.seal_public_key, &a.seal_secret_key)
                .is_empty(),
            "A takes its records only once"
        );
    }

    #[test]
    fn primitives_match_rfc6070_and_js_vectors() {
        assert_eq!(
            hex_encode(&hmac_sha256(
                b"key",
                b"The quick brown fox jumps over the lazy dog"
            )),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        assert_eq!(
            hex_encode(&pbkdf2_sha256(b"password", b"salt", 1, 32)),
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
        assert_eq!(
            hex_encode(&pbkdf2_sha256(b"password", b"salt", 2, 32)),
            "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"
        );

        // Cross-engine vectors generated from peartube/src/vault.js.
        let prf_kek = derive_prf_kek(&"11".repeat(32), &"22".repeat(32)).expect("prf kek");
        assert_eq!(
            hex_encode(&prf_kek),
            "352a7fd4502274fc3337aa04ed6244ca26f086d86371989b890fd6f7944ba004"
        );

        let vmk = [0x33u8; 32];
        let nonce = [0x44u8; 24];
        let js_wrapped = "4444444444444444444444444444444444444444444444443fae4d237ea9fbf989b328a3ad02df343cef00342fbbd6febfd6aeedc0dfa0d12fd4e5da4e5e1a2d0fdfd3bafa1f62ca";
        assert_eq!(wrap_slot_key(&vmk, &prf_kek, Some(&nonce)), js_wrapped);
        assert_eq!(unwrap_slot_key(js_wrapped, &prf_kek), Some(vmk));
        assert_eq!(unwrap_slot_key(js_wrapped, &[9u8; 32]), None);

        let payload = json!({ "mnemonic": PHRASE, "accessKeys": { "a:1": "bb".repeat(32) } });
        let (n_hex, ct_hex) = encrypt_vault_payload(&payload, &vmk, Some(&nonce)).expect("enc");
        assert_eq!(n_hex, "444444444444444444444444444444444444444444444444");
        assert_eq!(
            ct_hex,
            "9dcf48812827830ca1c30de41e9e06b1c935922804358ed5123d5236e25653738b842fff32201e545fe7f924ee4ac6779b89655eed3e815cb9e18dd223ca433f043213e14c85ab389afca403df60897da082582c9f7dffa6d00acca7fe5ad8dee9f0103774fb0ce1f1fcc85d3204be1fcc28effc97eac467bbc0c6ad2e7f09c2cfeb09eac082bb1125d96b3e346cef9fc97a8b07382b9fad95f57aeb775c4a03767034b5ced3eb7572e20ecf2f4dbae8b944052d93beb0a02b604ce5158c4beb0207b810297c248014424c6a012273e73fc642ae"
        );
        assert_eq!(decrypt_vault_payload(&n_hex, &ct_hex, &vmk), Some(payload));
        assert_eq!(decrypt_vault_payload(&n_hex, &ct_hex, &[5u8; 32]), None);
    }

    #[test]
    fn a_new_vault_that_does_not_open_never_replaces_the_old_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut vm = VaultManager::new(dir.path());
        let payload = json!({ "masterSeed": "5a".repeat(32), "accessKeys": {} });
        vm.setup(&payload, VaultMetadata::default(), &"c1".repeat(32), None)
            .expect("setup");
        let before = fs::read(vm.vault_file()).expect("vault.enc");
        let mut next = vm.envelope.clone().expect("envelope");
        let other = if next.ct.starts_with('0') { "1" } else { "0" };
        next.ct.replace_range(..1, other);
        assert!(
            vm.save_envelope(next).is_err(),
            "the save says that it failed"
        );
        assert_eq!(fs::read(vm.vault_file()).expect("vault.enc"), before);
    }

    #[test]
    fn vault_manager_slots_lock_unlock_and_sealed_pending() {
        let dir = tempfile::tempdir().expect("tempdir");
        let id = derive_identity(PHRASE).expect("derive");
        let mut vm = VaultManager::new(dir.path());
        assert!(!vm.is_configured());
        assert!(!vm.is_locked());

        let salt_hex = "aa".repeat(32);
        let prf_hex = "bb".repeat(32);
        let setup_res = vm
            .setup(
                &json!({ "mnemonic": PHRASE, "accessKeys": {} }),
                VaultMetadata {
                    channel_key: id.channel_key.clone(),
                    owner_public_key: id.owner_public_key.clone(),
                    founded: id.channel_key.clone(),
                    seal_public_key: id.seal_public_key_hex.clone(),
                },
                "",
                Some(&json!({
                    "kind": "passphrase",
                    "label": "Main Pass",
                    "passphrase": "correct horse battery staple",
                    "iterations": 10_000
                })),
            )
            .expect("setup");
        assert_eq!(setup_res.vmk_hex.len(), 64);
        assert!(vm.is_configured());
        assert!(!vm.is_locked());

        let pk_slot = vm
            .add_slot(&json!({
                "kind": "passkey",
                "label": "YubiKey 5C",
                "credentialId": "Y3JlZC0x",
                "rpId": "localhost",
                "saltHex": salt_hex,
                "prfOutputHex": prf_hex,
            }))
            .expect("add passkey slot");
        assert_eq!(pk_slot.kind, "passkey");
        assert_eq!(vm.status().slots.len(), 2);

        let on_disk = fs::read_to_string(vm.vault_file()).expect("vault.enc");
        assert!(!on_disk.contains("abandon"));

        vm.lock();
        assert!(vm.is_locked());
        assert!(
            vm.add_slot(&json!({
                "kind": "passphrase",
                "passphrase": "other pass",
                "iterations": 10_000,
            }))
            .is_err()
        );

        let q1 = vm
            .seal_pending(
                &json!({ "type": "watchProgress", "id": "imdb:tt1", "posMs": 120_000 }),
                "",
            )
            .expect("seal 1");
        let q2 = vm
            .seal_pending(
                &json!({ "type": "watchProgress", "id": "imdb:tt2", "posMs": 30_000 }),
                "",
            )
            .expect("seal 2");
        assert_eq!(q1.pending_count, 1);
        assert_eq!(q2.pending_count, 2);
        let pending_raw = fs::read_to_string(vm.pending_file()).expect("pending");
        assert!(!pending_raw.contains("imdb:tt1"));

        assert!(vm.unlock(&json!({ "passphrase": "wrong pass" })).is_err());
        let unlocked = vm
            .unlock(&json!({ "slotId": pk_slot.id, "prfOutputHex": prf_hex }))
            .expect("unlock with passkey");
        assert_eq!(unlocked["mnemonic"], PHRASE);
        assert!(!vm.is_locked());

        let read = vm.read_sealed_pending(&id.seal_public_key, &id.seal_secret_key);
        assert_eq!(read.len(), 2);
        assert_eq!(read[0].item["record"]["id"], "imdb:tt1");
        assert_eq!(read[1].item["record"]["posMs"], 30_000);
        let lines: Vec<String> = read.into_iter().map(|sealed| sealed.line).collect();
        vm.clear_sealed_pending(&lines).expect("clear");
        assert_eq!(vm.pending_count(), 0);

        vm.remove_slot(&pk_slot.id, false).expect("remove slot");
        assert_eq!(vm.status().slots.len(), 1);
        let last_id = vm.status().slots[0].id.clone();
        assert!(vm.remove_slot(&last_id, false).is_err());

        let kf = dir.path().join("vmk.key");
        fs::write(&kf, format!("{}\n", setup_res.vmk_hex)).expect("write keyfile");
        let mut env_file = HashMap::new();
        env_file.insert(
            "PEARTUBE_VAULT_KEY_FILE".to_owned(),
            kf.display().to_string(),
        );
        assert_eq!(
            read_relay_env_vmk(&env_file).expect("keyfile"),
            setup_res.vmk_hex
        );
        let mut env_direct = HashMap::new();
        env_direct.insert("PEARTUBE_VAULT_KEY".to_owned(), setup_res.vmk_hex.clone());
        assert_eq!(
            read_relay_env_vmk(&env_direct).expect("env key"),
            setup_res.vmk_hex
        );
    }
}
