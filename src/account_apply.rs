//! Deterministic ACL gate and Opaque-Key AEAD codec for the private Account Sync Autobee,
//! ported byte-for-byte from `src/account-apply.js`.
//!
//! Pure functions with zero fs/network dependencies so JS and Rust stay byte-for-byte identical.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use autobee::apply_calls::{AddWriterOptions, ApplyCalls, BoxFuture, Error, Result as ApplyResult};
use autobee::apply_view::Handlers;
use autobee::types::{Key, Node};
use autobee::updates::Changes;
use bytes::Bytes;
use hyperbee::{Bee, ReadOptions};
use hypercore::crypto::{self, KeyPair};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use xsalsa20poly1305::aead::{Aead, KeyInit};
use xsalsa20poly1305::{Nonce, XSalsa20Poly1305};
use zeroize::Zeroize;

use crate::app_settings::js_truthy;
use crate::mnemonic::verify_claim;
use crate::protocol::{
    clean_text, hex_decode, hex_encode, is_hex64, is_hex128, js_trim, utf16_len,
};
use crate::vault::hmac_sha256;

const MAX_KEY_LEN: usize = 512;
const MAX_CT_HEX: usize = 512 * 1024;
const SECRETBOX_MAC_BYTES: usize = 16;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
const REFERENCE_TIMEOUT: Duration = Duration::from_millis(5_000);

/// Error returned by account-apply crypto helpers; its message matches `src/account-apply.js`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountApplyError {
    message: String,
}

impl AccountApplyError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for AccountApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for AccountApplyError {}

fn is_hex48(s: &str) -> bool {
    s.len() == 48
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// `accountTopic`: `blake2b_256("peartube:account-topic:v1:" || accountKeyHex)`.
pub fn account_topic(account_key_hex: &str) -> Result<[u8; 32], AccountApplyError> {
    let clean = js_trim(account_key_hex).to_lowercase();
    if !is_hex64(&clean) {
        return Err(AccountApplyError::new(
            "Account key must be 64 hex characters",
        ));
    }
    let preimage = format!("peartube:account-topic:v1:{clean}");
    Ok(crypto::hash(&[preimage.as_bytes()]))
}

/// `deriveAccountSlotKey`: `hex(hmac_sha256(enc_key, "peartube:account-key:v1:" || logicalKey))`.
pub fn derive_account_slot_key(
    account_encryption_key: &[u8; 32],
    logical_key: &str,
) -> Result<String, AccountApplyError> {
    let key = js_trim(logical_key);
    if key.is_empty() || utf16_len(key) > MAX_KEY_LEN {
        return Err(AccountApplyError::new("Invalid logical account key"));
    }
    let msg = format!("peartube:account-key:v1:{key}");
    Ok(hex_encode(&hmac_sha256(
        account_encryption_key,
        msg.as_bytes(),
    )))
}

/// `deriveAccountOpKey`: `sha256("peartube:account-op:v1:" || encKey || ":" || accountKey || ":" || slotKey || ":" || rev || ":" || ts)`.
pub fn derive_account_op_key(
    account_encryption_key: &[u8; 32],
    account_key_hex: &str,
    slot_key_hex: &str,
    rev: u64,
    ts: u64,
) -> [u8; 32] {
    let acc_lower = account_key_hex.to_lowercase();
    let slot_lower = slot_key_hex.to_lowercase();
    let rev_str = rev.to_string();
    let ts_str = ts.to_string();
    sha256(&[
        b"peartube:account-op:v1:",
        account_encryption_key,
        b":",
        acc_lower.as_bytes(),
        b":",
        slot_lower.as_bytes(),
        b":",
        rev_str.as_bytes(),
        b":",
        ts_str.as_bytes(),
    ])
}

/// Encrypted `set` op appended to the Account Sync Autobee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EncryptedAccountOp {
    #[serde(rename = "type")]
    pub kind: String,
    pub slot_key: String,
    pub rev: u64,
    pub ts: u64,
    pub nonce: String,
    pub ct: String,
}

/// Decrypted payload inside an account slot record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecryptedAccountValue {
    pub k: String,
    pub d: bool,
    pub v: Value,
}

/// `encryptAccountValue`: XSalsa20Poly1305 with per-op derived key and immediate zeroization.
#[allow(clippy::too_many_arguments)]
pub fn encrypt_account_value(
    account_encryption_key: &[u8; 32],
    account_key_hex: &str,
    logical_key: &str,
    deleted: bool,
    value: Option<&Value>,
    rev: u64,
    ts: u64,
    nonce_override: Option<&[u8; 24]>,
) -> Result<EncryptedAccountOp, AccountApplyError> {
    let slot_key = derive_account_slot_key(account_encryption_key, logical_key)?;
    let mut op_key =
        derive_account_op_key(account_encryption_key, account_key_hex, &slot_key, rev, ts);

    let mut payload = Map::new();
    payload.insert("k".to_owned(), Value::String(logical_key.to_owned()));
    payload.insert("d".to_owned(), Value::Bool(deleted));
    if !deleted {
        payload.insert("v".to_owned(), value.cloned().unwrap_or(Value::Null));
    }

    let mut msg = match serde_json::to_vec(&Value::Object(payload)) {
        Ok(bytes) => bytes,
        Err(err) => {
            op_key.zeroize();
            return Err(AccountApplyError::new(format!("JSON error: {err}")));
        }
    };

    let nonce_bytes: [u8; 24] = match nonce_override {
        Some(n) => *n,
        None => rand::random(),
    };

    let cipher = XSalsa20Poly1305::new_from_slice(&op_key).expect("32-byte op key");
    let boxed = cipher.encrypt(Nonce::from_slice(&nonce_bytes), msg.as_slice());
    msg.zeroize();
    op_key.zeroize();

    let boxed = boxed.map_err(|_| AccountApplyError::new("Failed to encrypt account value"))?;
    Ok(EncryptedAccountOp {
        kind: "set".to_owned(),
        slot_key,
        rev,
        ts,
        nonce: hex_encode(&nonce_bytes),
        ct: hex_encode(&boxed),
    })
}

/// `decryptAccountValue`: opens ciphertext with per-op derived key, verifies `slotKey` binding,
/// and zeroizes `op_key` and plaintext buffers before returning.
pub fn decrypt_account_value(
    account_encryption_key: &[u8; 32],
    account_key_hex: &str,
    slot_key: &str,
    rev: u64,
    ts: u64,
    nonce_hex: &str,
    ct_hex: &str,
) -> Option<DecryptedAccountValue> {
    let slot_clean = slot_key.to_lowercase();
    let nonce_clean = nonce_hex.to_lowercase();
    let ct_clean = ct_hex.to_lowercase();
    if !is_hex64(&slot_clean)
        || !is_hex48(&nonce_clean)
        || ct_clean.len() < SECRETBOX_MAC_BYTES * 2
        || !ct_clean.len().is_multiple_of(2)
        || !is_lower_hex(&ct_clean)
    {
        return None;
    }

    let mut op_key = derive_account_op_key(
        account_encryption_key,
        account_key_hex,
        &slot_clean,
        rev,
        ts,
    );
    let nonce = match hex_decode(&nonce_clean) {
        Some(b) => b,
        None => {
            op_key.zeroize();
            return None;
        }
    };
    let boxed = match hex_decode(&ct_clean) {
        Some(b) => b,
        None => {
            op_key.zeroize();
            return None;
        }
    };

    let mut out = match XSalsa20Poly1305::new_from_slice(&op_key)
        .ok()
        .and_then(|cipher| {
            cipher
                .decrypt(Nonce::from_slice(&nonce), boxed.as_slice())
                .ok()
        }) {
        Some(plain) => plain,
        None => {
            op_key.zeroize();
            return None;
        }
    };
    op_key.zeroize();

    let parsed = serde_json::from_slice::<Value>(&out).ok();
    out.zeroize();

    let Value::Object(map) = parsed? else {
        return None;
    };
    let k = map.get("k").and_then(Value::as_str)?.to_owned();
    // Verify slotKey binding against the decrypted logical key to block cross-key replay.
    if derive_account_slot_key(account_encryption_key, &k)
        .ok()
        .as_deref()
        != Some(slot_clean.as_str())
    {
        return None;
    }
    let d = map.get("d").is_some_and(js_truthy);
    let v = if d {
        Value::Null
    } else {
        map.get("v").cloned().unwrap_or(Value::Null)
    };
    Some(DecryptedAccountValue { k, d, v })
}

/// `computeAccountAuthMac`: `HMAC-SHA256(accountAuthKey, "peartube:account-auth:v1:<role>:" || initiatorPub || responderPub || nonceA || nonceB)`.
pub fn compute_account_auth_mac(
    account_auth_key: &[u8; 32],
    role: &str,
    initiator_pub: &[u8; 32],
    responder_pub: &[u8; 32],
    nonce_a: &[u8; 32],
    nonce_b: &[u8; 32],
) -> [u8; 32] {
    let prefix = format!("peartube:account-auth:v1:{role}:");
    let mut msg = Vec::with_capacity(prefix.len() + 128);
    msg.extend_from_slice(prefix.as_bytes());
    msg.extend_from_slice(initiator_pub);
    msg.extend_from_slice(responder_pub);
    msg.extend_from_slice(nonce_a);
    msg.extend_from_slice(nonce_b);
    hmac_sha256(account_auth_key, &msg)
}

fn str_matches(v: Option<&Value>, f: fn(&str) -> bool) -> bool {
    v.and_then(Value::as_str).is_some_and(f)
}

fn canonicalize_numbers(v: &mut Value) {
    match v {
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                if f == 0.0 {
                    *v = Value::from(0);
                } else if f.is_finite() && f.fract() == 0.0 && f.abs() <= MAX_SAFE_INTEGER {
                    *v = Value::from(f as i64);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(canonicalize_numbers),
        Value::Object(o) => o.values_mut().for_each(canonicalize_numbers),
        _ => {}
    }
}

fn safe_uint(v: Option<&Value>) -> Option<u64> {
    let n = v?.as_i64()?;
    if (0..=9_007_199_254_740_991).contains(&n) {
        Some(n as u64)
    } else {
        None
    }
}

/// `decodeAccountOp`: validates an account oplog entry matching `src/account-apply.js`.
pub fn decode_account_op(value: impl AsRef<[u8]>) -> Option<Value> {
    let text = String::from_utf8_lossy(value.as_ref());
    let mut op: Value = serde_json::from_str(&crate::ipc::well_formed(&text)).ok()?;
    canonicalize_numbers(&mut op);
    if !op.is_object() {
        return None;
    }
    if op.get("claim").is_some() && !str_matches(op.get("claim"), is_hex128) {
        return None;
    }
    match op.get("type").and_then(Value::as_str)? {
        "init" => {
            if op.get("owner").is_some() && !str_matches(op.get("owner"), is_hex64) {
                return None;
            }
            Some(op)
        }
        "owner" if str_matches(op.get("owner"), is_hex64) => Some(op),
        "claim" if str_matches(op.get("sig"), is_hex128) => Some(op),
        "revoke" if str_matches(op.get("writer"), is_hex64) => Some(op),
        "set" => {
            if !str_matches(op.get("slotKey"), is_hex64) || !str_matches(op.get("nonce"), is_hex48)
            {
                return None;
            }
            if safe_uint(op.get("rev")).is_none_or(|r| r < 1) {
                return None;
            }
            safe_uint(op.get("ts"))?;
            let ct = op.get("ct").and_then(Value::as_str)?;
            if ct.len() < 32
                || ct.len() > MAX_CT_HEX
                || !ct.len().is_multiple_of(2)
                || !is_lower_hex(ct)
            {
                return None;
            }
            Some(op)
        }
        _ => None,
    }
}

/// Canonical view record stored at `a/<slotKey>`, with exact JS key order:
/// `{"rev":<n>,"ts":<n>,"writer":"<64hex>","nonce":"<48hex>","ct":"<hex>"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotViewRecord {
    pub rev: u64,
    pub ts: u64,
    pub writer: String,
    pub nonce: String,
    pub ct: String,
}

fn is_newer_slot(rev: u64, ts: u64, writer: &str, cur: Option<&SlotViewRecord>) -> bool {
    let Some(cur) = cur else {
        return true;
    };
    if rev != cur.rev {
        return rev > cur.rev;
    }
    if ts != cur.ts {
        return ts > cur.ts;
    }
    writer > cur.writer.as_str()
}

enum Op {
    Put(Bytes, Bytes),
    Del(Bytes),
}

fn writer_record(role: &str, alias: &str, is_indexer: bool) -> Bytes {
    let mut record = Map::new();
    record.insert("role".to_owned(), Value::String(role.to_owned()));
    record.insert("alias".to_owned(), Value::String(alias.to_owned()));
    if is_indexer {
        record.insert("indexer".to_owned(), Value::Bool(true));
    }
    Bytes::from(serde_json::to_vec(&Value::Object(record)).expect("writer record serializes"))
}

fn js_text(value: Option<&Value>) -> String {
    let Some(v) = value.filter(|v| js_truthy(v)) else {
        return String::new();
    };
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                other => js_text(Some(other)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
        Value::Null => String::new(),
    }
}

fn host_error(error: hyperbee::Error) -> Error {
    Error::Host(Box::new(error))
}

/// Deterministic, blind `apply()` and `isTrusted()` handlers for the private Account Sync Autobee.
/// Only owner devices (genesis or verified 12-word claim) may write, and `apply()` never needs
/// `accountEncryptionKey`.
pub struct AccountApply {
    account: String,
    key_pair: Option<KeyPair>,
    on_update: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl AccountApply {
    pub fn new(account: impl Into<String>) -> Self {
        Self {
            account: account.into().to_lowercase(),
            key_pair: None,
            on_update: None,
        }
    }

    pub fn with_key_pair(mut self, key_pair: Option<KeyPair>) -> Self {
        self.key_pair = key_pair;
        self
    }

    pub fn with_update(mut self, on_update: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_update = Some(on_update);
        self
    }
}

async fn is_trusted_account(account: &str, key: &Key, reference: Option<&Bee>) -> bool {
    let hex = hex_encode(key);
    let Some(reference) = reference else {
        return hex == account;
    };
    let read = |path: String| {
        let reference = reference.clone();
        async move {
            let options = ReadOptions {
                timeout: Some(REFERENCE_TIMEOUT),
                ..ReadOptions::default()
            };
            reference.get_with_options(path.as_bytes(), options).await
        }
    };
    if !matches!(read(format!("revoked/{hex}")).await, Ok(None)) {
        return false;
    }
    if hex == account {
        return true;
    }
    let Ok(Some(record)) = read(format!("writer/{hex}")).await else {
        return false;
    };
    let Ok(parsed) = serde_json::from_slice::<Value>(&record.value) else {
        return false;
    };
    parsed.get("role").and_then(Value::as_str) == Some("owner")
}

struct ApplyContext<'a, 'b> {
    account: &'a str,
    view: &'a Bee,
    host: &'a ApplyCalls<'a, 'b>,
    ops: Vec<Op>,
    owners: HashMap<String, bool>,
    revoked: HashMap<String, bool>,
    slots: HashMap<String, Option<SlotViewRecord>>,
    owner_hex: Option<String>,
}

impl<'a, 'b> ApplyContext<'a, 'b> {
    async fn flush(&mut self) -> ApplyResult<()> {
        if self.ops.is_empty() {
            return Ok(());
        }
        let mut batch = self.view.batch();
        for op in self.ops.drain(..) {
            match op {
                Op::Put(key, value) => batch.put(key, value),
                Op::Del(key) => batch.del(key),
            }
        }
        batch.flush().await.map_err(host_error)
    }

    async fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.view
            .get(key)
            .await
            .ok()
            .flatten()
            .map(|entry| entry.value)
    }

    async fn get_owner(&mut self) -> String {
        if self.owner_hex.is_none() {
            let text = self
                .get(b"meta/owner")
                .await
                .map(|v| String::from_utf8_lossy(&v).into_owned())
                .unwrap_or_default();
            self.owner_hex = Some(text);
        }
        self.owner_hex.clone().unwrap_or_default()
    }

    async fn is_revoked(&mut self, writer: &str) -> bool {
        if let Some(r) = self.revoked.get(writer) {
            return *r;
        }
        let r = self
            .get(format!("revoked/{writer}").as_bytes())
            .await
            .is_some();
        self.revoked.insert(writer.to_owned(), r);
        r
    }

    async fn get_slot(&mut self, slot_key: &str) -> Option<SlotViewRecord> {
        if let Some(cached) = self.slots.get(slot_key) {
            return cached.clone();
        }
        let rec = self
            .get(format!("a/{slot_key}").as_bytes())
            .await
            .and_then(|v| serde_json::from_slice::<SlotViewRecord>(&v).ok());
        self.slots.insert(slot_key.to_owned(), rec.clone());
        rec
    }

    fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) {
        self.ops.push(Op::Put(key.into(), value.into()));
    }

    fn del(&mut self, key: impl Into<Bytes>) {
        self.ops.push(Op::Del(key.into()));
    }

    async fn run(&mut self, nodes: &[Node]) -> ApplyResult<()> {
        for node in nodes {
            let value = node.value.clone().unwrap_or_default();
            let Some(op) = decode_account_op(&value) else {
                continue;
            };
            let writer = hex_encode(&node.key);
            let op_type = op.get("type").and_then(Value::as_str).unwrap_or_default();
            let mut is_owner = if writer == self.account {
                if self.is_revoked(&writer).await {
                    self.owners.insert(writer.clone(), false);
                    Some(false)
                } else {
                    Some(true)
                }
            } else {
                self.owners.get(&writer).copied()
            };
            let mut claimed_here = false;
            if is_owner.is_none() {
                if let Some(rec) = self.get(format!("writer/{writer}").as_bytes()).await {
                    let ok = serde_json::from_slice::<Value>(&rec)
                        .ok()
                        .and_then(|v| v.get("role").and_then(Value::as_str).map(|r| r == "owner"))
                        .unwrap_or(false);
                    is_owner = Some(ok);
                }
                if is_owner == Some(true) {
                    self.owners.insert(writer.clone(), true);
                }
            }
            if is_owner != Some(true) {
                let cur_owner = self.get_owner().await;
                let claim_sig = if op_type == "claim" {
                    op.get("sig")
                } else {
                    op.get("claim")
                }
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
                if let Some(sig) = claim_sig
                    && !cur_owner.is_empty()
                    && !self.is_revoked(&writer).await
                    && verify_claim(self.account, &writer, &cur_owner, sig)
                {
                    self.host
                        .add_writer(node.key, AddWriterOptions::indexer())
                        .await?;
                    is_owner = Some(true);
                    self.owners.insert(writer.clone(), true);
                    claimed_here = true;
                } else {
                    self.owners.insert(writer.clone(), false);
                }
            }
            if is_owner != Some(true) {
                continue;
            }
            if claimed_here {
                let alias = clean_text(Some(&js_text(op.get("alias"))), "");
                self.put(
                    format!("writer/{writer}"),
                    writer_record("owner", &alias, true),
                );
                if op_type == "claim" {
                    continue;
                }
            }
            match op_type {
                "init" if writer == self.account => {
                    self.owners.insert(writer.clone(), true);
                    self.put(
                        format!("writer/{writer}"),
                        writer_record("owner", "primary", true),
                    );
                    if let Some(owner) = op
                        .get("owner")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.owner_hex = Some(owner.to_owned());
                        self.put("meta/owner", owner.to_owned());
                    }
                }
                "owner" if self.get_owner().await.is_empty() => {
                    let owner = op.get("owner").and_then(Value::as_str).unwrap_or_default();
                    self.owner_hex = Some(owner.to_owned());
                    self.put("meta/owner", owner.to_owned());
                }
                "revoke" => {
                    let target = op.get("writer").and_then(Value::as_str).unwrap_or_default();
                    if !target.is_empty() && target != writer {
                        let target_rec = self
                            .get(format!("writer/{target}").as_bytes())
                            .await
                            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
                        let target_was_indexer = target == self.account
                            || target_rec
                                .as_ref()
                                .and_then(|v| v.get("indexer"))
                                .and_then(Value::as_bool)
                                == Some(true);
                        if target_was_indexer {
                            let self_rec = self
                                .get(format!("writer/{writer}").as_bytes())
                                .await
                                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
                            let self_alias = self_rec
                                .as_ref()
                                .and_then(|v| v.get("alias"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            self.host
                                .add_writer(node.key, AddWriterOptions::indexer())
                                .await?;
                            self.put(
                                format!("writer/{writer}"),
                                writer_record("owner", self_alias, true),
                            );
                        }
                        self.host.remove_writer_id(target).await?;
                        self.owners.insert(target.to_owned(), false);
                        self.revoked.insert(target.to_owned(), true);
                        self.del(format!("writer/{target}"));
                        self.put(format!("revoked/{target}"), "1");
                    }
                }
                "set" => {
                    let slot_key = op
                        .get("slotKey")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let rev = safe_uint(op.get("rev")).unwrap_or(0);
                    let ts = safe_uint(op.get("ts")).unwrap_or(0);
                    let nonce = op.get("nonce").and_then(Value::as_str).unwrap_or_default();
                    let ct = op.get("ct").and_then(Value::as_str).unwrap_or_default();
                    let cur = self.get_slot(slot_key).await;
                    if is_newer_slot(rev, ts, &writer, cur.as_ref()) {
                        let next = SlotViewRecord {
                            rev,
                            ts,
                            writer: writer.clone(),
                            nonce: nonce.to_owned(),
                            ct: ct.to_owned(),
                        };
                        let encoded =
                            serde_json::to_vec(&next).expect("slot view record serializes");
                        self.slots.insert(slot_key.to_owned(), Some(next));
                        self.put(format!("a/{slot_key}"), encoded);
                    }
                }
                _ => {}
            }
        }
        self.flush().await
    }
}

impl Handlers for AccountApply {
    fn apply<'a, 'b>(
        &'a self,
        nodes: &'a [Node],
        view: &'a Bee,
        host: &'a ApplyCalls<'a, 'b>,
    ) -> BoxFuture<'a, ApplyResult<()>> {
        Box::pin(async move {
            let mut context = ApplyContext {
                account: &self.account,
                view,
                host,
                ops: Vec::new(),
                owners: HashMap::new(),
                revoked: HashMap::new(),
                slots: HashMap::new(),
                owner_hex: None,
            };
            context.run(nodes).await
        })
    }

    fn is_trusted<'a>(&'a self, key: &'a Key, reference: Option<&'a Bee>) -> BoxFuture<'a, bool> {
        Box::pin(is_trusted_account(&self.account, key, reference))
    }

    fn update<'a>(&'a self, view: &'a Bee, changes: &'a Changes) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let _ = (view, changes);
            if let Some(on_update) = &self.on_update {
                on_update();
            }
        })
    }

    fn has_update(&self) -> bool {
        self.on_update.is_some()
    }

    fn key_pair(&self) -> Option<KeyPair> {
        self.key_pair.clone()
    }

    fn optimistic(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mnemonic::derive_identity;
    use serde_json::json;

    const PHRASE: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";

    #[test]
    fn js_parity_account_apply_crypto_vectors() {
        // Vectors generated directly from peartube/src/account-apply.js with sodium-native.
        let id = derive_identity(PHRASE).expect("derive");
        assert_eq!(
            id.account_key,
            "7b762e5c18f6851383328bfc0a610f1a65eeee221d4552cd626049bfde22549e"
        );

        let topic = account_topic(&id.account_key).expect("topic");
        assert_eq!(
            hex_encode(&topic),
            "01b58ed52d27e85d39f6fa6424f71ebaf9ececd06658ae99569061a45464c05e"
        );
        assert!(account_topic("not-hex").is_err());

        let slot1 =
            derive_account_slot_key(&id.account_encryption_key, "source:aaaa").expect("slot1");
        let slot2 = derive_account_slot_key(&id.account_encryption_key, "watch:imdb:tt0000001")
            .expect("slot2");
        let slot3 =
            derive_account_slot_key(&id.account_encryption_key, "music:state").expect("slot3");
        assert_eq!(
            slot1,
            "ec52e0864ac0d1855ac408411c4850b9765678cfba8c9946150891f6d320559d"
        );
        assert_eq!(
            slot2,
            "9f8445324810b038ce35ec4e68e5a8477950e9e158156e2cb9e6513c2e397fa2"
        );
        assert_eq!(
            slot3,
            "a626a20e21d334097d59d48369dab2486e32aa59dd70e37d32c15c7aacc9e029"
        );
        assert!(derive_account_slot_key(&id.account_encryption_key, "   ").is_err());

        let op_key1 = derive_account_op_key(
            &id.account_encryption_key,
            &id.account_key,
            &slot1,
            1,
            1_700_000_000_000,
        );
        assert_eq!(
            hex_encode(&op_key1),
            "5845e76cb884b07348f48c4e00f601b85b898d6a0cf9a32c60b40ffc2343f8f9"
        );

        let nonce: [u8; 24] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
        ];
        let mut val_map = Map::new();
        val_map.insert("key".to_owned(), Value::String("aaaa".to_owned()));
        val_map.insert("alias".to_owned(), Value::String("Home".to_owned()));
        let val = Value::Object(val_map);

        let enc1 = encrypt_account_value(
            &id.account_encryption_key,
            &id.account_key,
            "source:aaaa",
            false,
            Some(&val),
            1,
            1_700_000_000_000,
            Some(&nonce),
        )
        .expect("encrypt set");
        assert_eq!(enc1.kind, "set");
        assert_eq!(enc1.slot_key, slot1);
        assert_eq!(
            enc1.nonce,
            "000102030405060708090a0b0c0d0e0f1011121314151617"
        );
        assert_eq!(
            enc1.ct,
            "1b5b68a0f84c87ebe722dcdc9308c56449087995c36f1b51612ad32d40c6a614dc5143412cd978f7779793e34b71c34f3145d5d820cee49b67a20c9b5fcb1fac175dbdda5055f700da66254b733dda"
        );

        let dec1 = decrypt_account_value(
            &id.account_encryption_key,
            &id.account_key,
            &enc1.slot_key,
            enc1.rev,
            enc1.ts,
            &enc1.nonce,
            &enc1.ct,
        )
        .expect("decrypt set");
        assert_eq!(dec1.k, "source:aaaa");
        assert!(!dec1.d);
        assert_eq!(dec1.v, val);

        // Tampered rev, ts, or slotKey must fail authentication.
        assert_eq!(
            decrypt_account_value(
                &id.account_encryption_key,
                &id.account_key,
                &enc1.slot_key,
                2,
                enc1.ts,
                &enc1.nonce,
                &enc1.ct,
            ),
            None
        );
        assert_eq!(
            decrypt_account_value(
                &id.account_encryption_key,
                &id.account_key,
                &slot2,
                enc1.rev,
                enc1.ts,
                &enc1.nonce,
                &enc1.ct,
            ),
            None
        );

        // Delete tombstone matches JS ciphertext byte-for-byte.
        let enc_del = encrypt_account_value(
            &id.account_encryption_key,
            &id.account_key,
            "source:aaaa",
            true,
            None,
            2,
            1_700_000_001_000,
            Some(&nonce),
        )
        .expect("encrypt del");
        assert_eq!(
            enc_del.ct,
            "f89b92f377a788b2a0cf7cbcf0c91248b5a07c84ab867701fd786ce01072b56758ccb2e3becc9601feedc0a9"
        );
        let dec_del = decrypt_account_value(
            &id.account_encryption_key,
            &id.account_key,
            &enc_del.slot_key,
            enc_del.rev,
            enc_del.ts,
            &enc_del.nonce,
            &enc_del.ct,
        )
        .expect("decrypt del");
        assert_eq!(dec_del.k, "source:aaaa");
        assert!(dec_del.d);
        assert_eq!(dec_del.v, Value::Null);

        // Mutual auth MAC matches JS byte-for-byte.
        let init_pub = [0x11u8; 32];
        let resp_pub = [0x22u8; 32];
        let nonce_a = [0x33u8; 32];
        let nonce_b = [0x44u8; 32];
        let mac_resp = compute_account_auth_mac(
            &id.account_auth_key,
            "resp",
            &init_pub,
            &resp_pub,
            &nonce_a,
            &nonce_b,
        );
        let mac_init = compute_account_auth_mac(
            &id.account_auth_key,
            "init",
            &init_pub,
            &resp_pub,
            &nonce_a,
            &nonce_b,
        );
        assert_eq!(
            hex_encode(&mac_resp),
            "c8f4d9abdb31913c3c094d297864ed0dbf92a4fa79ce460f8fecb17b06e331e1"
        );
        assert_eq!(
            hex_encode(&mac_init),
            "712117538fb77f46153f63547d8bc4bdd15424608c6aa23a13d710d9bb04788e"
        );

        // Claim signature matches JS byte-for-byte.
        assert_eq!(
            id.sign_claim(&id.account_key, &"aa".repeat(32)),
            "454cb0f07126aedf34870e21279b273d594aeeb3b6d5d44cc1628a4a18be4d60c106a10a2ed0d65996cb0a2e1ece7a1e1c8688e809669bca1254bb8ccd840e0b"
        );
    }

    #[test]
    fn decode_account_op_and_slot_ordering() {
        let slot = "aa".repeat(32);
        let nonce = "bb".repeat(24);
        let ct = "cc".repeat(32);
        let good = json!({
            "type": "set",
            "slotKey": slot,
            "rev": 1,
            "ts": 1000,
            "nonce": nonce,
            "ct": ct
        });
        assert!(decode_account_op(good.to_string()).is_some());
        assert!(
            decode_account_op(
                json!({
                    "type": "set",
                    "slotKey": slot,
                    "rev": 0,
                    "ts": 1000,
                    "nonce": nonce,
                    "ct": ct
                })
                .to_string()
            )
            .is_none()
        );
        assert!(
            decode_account_op(json!({ "type": "init", "owner": "11".repeat(32) }).to_string())
                .is_some()
        );
        assert!(decode_account_op(json!({ "type": "init", "owner": "bad" }).to_string()).is_none());
        assert!(
            decode_account_op(json!({ "type": "revoke", "writer": "22".repeat(32) }).to_string())
                .is_some()
        );
        assert!(decode_account_op(json!({ "type": "unknown" }).to_string()).is_none());

        let cur = SlotViewRecord {
            rev: 2,
            ts: 500,
            writer: "aa".repeat(32),
            nonce,
            ct,
        };
        assert!(is_newer_slot(3, 1, &"00".repeat(32), Some(&cur)));
        assert!(!is_newer_slot(1, 9999, &"ff".repeat(32), Some(&cur)));
        assert!(is_newer_slot(2, 501, &"00".repeat(32), Some(&cur)));
        assert!(is_newer_slot(2, 500, &"bb".repeat(32), Some(&cur)));
        assert!(!is_newer_slot(2, 500, &"aa".repeat(32), Some(&cur)));
    }
}
