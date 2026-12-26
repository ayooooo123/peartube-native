//! Account Sync's logical records, ported from `src/account-sync.js` and `src/account-discover.js`:
//! the canonical form of a logical key and of the value written under it, the grouped state
//! `accountState` answers with, and the plan `accountMergePlan` gives a host to bring its own
//! library, history and settings in line with the account.
//!
//! Everything here is a pure function of JSON a host or another device wrote, so it reads fields
//! the way the app does: a missing field is `undefined`, `||` is truthiness, `??` is nullishness.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Number, Value, json};

use crate::app_settings::{js_string, js_truthy};
use crate::mnemonic::format_access_uri;
use crate::node::account::AccountState;
use crate::protocol::{clean_text, is_hex64, js_number, js_trim, utf16_len};
use crate::settings::is_bootstrap_node;

const MAX_KEY_LEN: usize = 512;
const MAX_QUEUE_KEYS: usize = 500;
const MAX_VISITED_SHELVES: usize = 30;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

type Obj = Map<String, Value>;

/// What the app throws for a logical key or a value it refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountSyncError {
    KeyNotString,
    InvalidKey,
    SourceKey,
    WatchKey,
    DiscoverKey,
    AccessKey,
    ShelfKey,
    DeviceKey,
    AccessValueKey,
    AccessChannelMismatch,
    AccessEpochMismatch,
}

impl fmt::Display for AccountSyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::KeyNotString => "Account key must be a string",
            Self::InvalidKey => "Invalid logical account key",
            Self::SourceKey => "Account source key must be 64 hex characters",
            Self::WatchKey => "Account watch key requires an entryKey",
            Self::DiscoverKey => "Account discover key must be discover:<source>:<id>",
            Self::AccessKey => "Account access key must be access:<64hex>:<epoch>",
            Self::ShelfKey => "Account shelf key requires a peer",
            Self::DeviceKey => "Account device key must be 64 hex characters",
            Self::AccessValueKey => "Subscriber access key must be 64 hex characters",
            Self::AccessChannelMismatch => "Access pass channel mismatch",
            Self::AccessEpochMismatch => "Access pass epoch mismatch",
        })
    }
}

impl std::error::Error for AccountSyncError {}

// ---- JS value forms ----

fn get<'a>(obj: Option<&'a Obj>, name: &str) -> Option<&'a Value> {
    obj?.get(name)
}

fn truthy(value: Option<&Value>) -> bool {
    value.is_some_and(js_truthy)
}

/// `a ?? b`.
fn coalesce<'a>(a: Option<&'a Value>, b: Option<&'a Value>) -> Option<&'a Value> {
    match a {
        None | Some(Value::Null) => b,
        a => a,
    }
}

/// `Number(value)`.
fn number(value: Option<&Value>) -> f64 {
    match value {
        None | Some(Value::Object(_)) => f64::NAN,
        Some(Value::Null) => 0.0,
        Some(Value::Bool(flag)) => f64::from(u8::from(*flag)),
        Some(Value::Number(number)) => number.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(text)) => js_number(text),
        Some(list @ Value::Array(_)) => js_number(&js_string(list)),
    }
}

/// `String(value || fallback)`.
fn string_or(value: Option<&Value>, fallback: &str) -> String {
    match value {
        Some(Value::String(text)) if !text.is_empty() => text.clone(),
        Some(value) if js_truthy(value) => js_string(value),
        _ => fallback.to_owned(),
    }
}

/// `String(value || '').trim().toLowerCase()`.
fn lower_trim(value: Option<&Value>) -> String {
    js_trim(&string_or(value, "")).to_lowercase()
}

/// `typeof value === 'string' ? value.trim() : ''`.
fn trimmed_str(value: Option<&Value>) -> &str {
    match value {
        Some(Value::String(text)) => js_trim(text),
        _ => "",
    }
}

/// `cleanText(value || fallback)`.
fn clean(value: Option<&Value>, fallback: &str) -> String {
    clean_text(Some(&string_or(value, fallback)), "")
}

fn array(value: Option<&Value>) -> &[Value] {
    match value {
        Some(Value::Array(items)) => items,
        _ => &[],
    }
}

/// A JS number as JSON writes it: an integer without a fraction, `null` when not finite.
fn num(n: f64) -> Value {
    if n.is_finite() && n.fract() == 0.0 && n.abs() < 9.0e18 {
        Value::from(n as i64)
    } else {
        Number::from_f64(n).map_or(Value::Null, Value::Number)
    }
}

fn is_safe_integer(n: f64) -> bool {
    n.is_finite() && n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER
}

fn clamp_non_neg_int(value: Option<&Value>, fallback: f64) -> f64 {
    let n = number(value);
    if n.is_finite() && n >= 0.0 {
        n.floor()
    } else {
        fallback
    }
}

/// `normalizeTsMs`: a timestamp in milliseconds; one in seconds is scaled up.
pub fn normalize_ts_ms(ts: f64, fallback_ms: f64) -> f64 {
    if !ts.is_finite() || ts <= 0.0 {
        return fallback_ms;
    }
    if (1e9..1e11).contains(&ts) {
        return (ts * 1000.0).floor();
    }
    ts.floor()
}

fn ts(value: Option<&Value>, fallback_ms: f64) -> f64 {
    normalize_ts_ms(number(value), fallback_ms)
}

fn field_f64(obj: &Obj, name: &str) -> f64 {
    obj.get(name).and_then(Value::as_f64).unwrap_or(0.0)
}

fn field_str<'a>(obj: &'a Obj, name: &str) -> &'a str {
    obj.get(name).and_then(Value::as_str).unwrap_or("")
}

fn wall_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

/// `/^https?:\/\//i`.
fn is_http(text: &str) -> bool {
    let bytes = text.as_bytes();
    let starts = |scheme: &[u8]| {
        bytes
            .get(..scheme.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
    };
    starts(b"http://") || starts(b"https://")
}

/// `text.slice(units)` for a UTF-16 offset.
fn utf16_slice_from(text: &str, units: usize) -> &str {
    let mut seen = 0;
    for (at, c) in text.char_indices() {
        if seen >= units {
            return text.get(at..).unwrap_or("");
        }
        seen += c.len_utf16();
    }
    ""
}

const PUNCTUATION: &[u8] = b" _-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$";

const fn ascii_ranks() -> [u8; 128] {
    let mut ranks = [0u8; 128];
    let mut i = 0;
    while i < PUNCTUATION.len() {
        ranks[PUNCTUATION[i] as usize] = 1 + i as u8;
        i += 1;
    }
    let mut digit = 0;
    while digit < 10 {
        ranks[b'0' as usize + digit] = 40 + digit as u8;
        digit += 1;
    }
    let mut letter = 0;
    while letter < 26 {
        ranks[b'a' as usize + letter] = 60 + letter as u8;
        ranks[b'A' as usize + letter] = 60 + letter as u8;
        letter += 1;
    }
    ranks
}

static ASCII_RANKS: [u8; 128] = ascii_ranks();

fn collation_rank(c: char) -> u32 {
    match ASCII_RANKS.get(c as usize) {
        Some(rank) => u32::from(*rank),
        None => 128 + c as u32,
    }
}

/// `a.localeCompare(b)` in the root collation for ASCII text: punctuation, then digits, then
/// letters with case as the tie-break (lower first). Other characters follow in code point order,
/// which is not the root collation's order for them (`docs/port-notes-account-sync.md`).
pub fn locale_compare(a: &str, b: &str) -> Ordering {
    a.chars()
        .map(collation_rank)
        .cmp(b.chars().map(collation_rank))
        .then_with(|| {
            a.chars()
                .map(|c| c.is_ascii_uppercase())
                .cmp(b.chars().map(|c| c.is_ascii_uppercase()))
        })
        .then_with(|| a.cmp(b))
}

// ---- keys ----

/// `canonicalizeAccountKey` for the key of a call: anything but a string is refused.
pub fn canonicalize_account_key(logical_key: &Value) -> Result<String, AccountSyncError> {
    match logical_key {
        Value::String(key) => canonical_key(key),
        _ => Err(AccountSyncError::KeyNotString),
    }
}

/// `canonicalizeAccountKey`: the one spelling of a logical key, which its slot is derived from.
pub fn canonical_key(logical_key: &str) -> Result<String, AccountSyncError> {
    let trimmed = js_trim(logical_key);
    if trimmed.is_empty() || utf16_len(trimmed) > MAX_KEY_LEN {
        return Err(AccountSyncError::InvalidKey);
    }
    let lower = trimmed.to_lowercase();
    // The prefixes are ASCII and no other character lowercases to one of their letters, so a
    // prefix has the same length in `trimmed`.
    let after = |prefix: usize| trimmed.get(prefix..).unwrap_or("");
    if matches!(
        lower.as_str(),
        "music:state" | "soulseek:config" | "prefs:network"
    ) {
        return Ok(lower);
    }
    if let Some(rest) = lower.strip_prefix("source:") {
        let channel = js_trim(rest);
        if !is_hex64(channel) {
            return Err(AccountSyncError::SourceKey);
        }
        return Ok(format!("source:{channel}"));
    }
    if lower.starts_with("watch:") {
        let entry_key = js_trim(after(6));
        if entry_key.is_empty() {
            return Err(AccountSyncError::WatchKey);
        }
        return Ok(format!("watch:{entry_key}"));
    }
    if lower.starts_with("discover:") {
        let rest = after(9);
        let (source, id) = match rest.find(':') {
            Some(sep) if sep > 0 => (
                js_trim(&rest[..sep]).to_lowercase(),
                js_trim(&rest[sep + 1..]),
            ),
            _ => (String::new(), ""),
        };
        if source.is_empty() || id.is_empty() {
            return Err(AccountSyncError::DiscoverKey);
        }
        return Ok(format!("discover:{source}:{id}"));
    }
    if let Some(rest) = lower.strip_prefix("access:") {
        let parts: Vec<&str> = rest.split(':').collect();
        let channel = js_trim(parts[0]);
        let epoch = parts
            .get(1)
            .map_or(f64::NAN, |part| js_number(js_trim(part)));
        if parts.len() != 2 || !is_hex64(channel) || !is_safe_integer(epoch) || epoch < 1.0 {
            return Err(AccountSyncError::AccessKey);
        }
        return Ok(format!("access:{channel}:{}", epoch as u64));
    }
    if lower.starts_with("shelf:") {
        let peer = js_trim(after(6));
        if peer.is_empty() {
            return Err(AccountSyncError::ShelfKey);
        }
        return Ok(format!("shelf:{peer}"));
    }
    if let Some(rest) = lower.strip_prefix("device:") {
        let writer = js_trim(rest);
        if !is_hex64(writer) {
            return Err(AccountSyncError::DeviceKey);
        }
        return Ok(format!("device:{writer}"));
    }
    Ok(trimmed.to_owned())
}

// ---- values ----

fn normalize_music_order(raw: Option<&Value>, len: usize) -> Vec<usize> {
    if let Some(Value::Array(items)) = raw
        && items.len() == len
    {
        let mut seen = HashSet::with_capacity(len);
        let mut out = Vec::with_capacity(len);
        for item in items {
            let n = number(Some(item));
            if !is_safe_integer(n) || n < 0.0 || n >= len as f64 || !seen.insert(n as usize) {
                break;
            }
            out.push(n as usize);
        }
        if out.len() == len {
            return out;
        }
    }
    (0..len).collect()
}

fn normalize_watch(entry_key: &str, obj: Option<&Obj>, now: f64) -> Obj {
    let duration = clamp_non_neg_int(get(obj, "durationMs"), 0.0);
    let raw_pos = clamp_non_neg_int(coalesce(get(obj, "positionMs"), get(obj, "posMs")), 0.0);
    let position = if duration > 0.0 {
        raw_pos.min(duration)
    } else {
        raw_pos
    };
    let id = clean(get(obj, "id"), entry_key);
    let id = if id.is_empty() { entry_key } else { &id };
    let mut out = Obj::new();
    out.insert("key".into(), entry_key.into());
    out.insert("id".into(), id.into());
    out.insert("positionMs".into(), num(position));
    out.insert("durationMs".into(), num(duration));
    out.insert("updatedAt".into(), num(ts(get(obj, "updatedAt"), now)));
    out
}

fn normalize_music(obj: Option<&Obj>, now: f64) -> Obj {
    let track_key = trimmed_str(get(obj, "trackKey"));
    let mut queue_keys: Vec<&str> = array(get(obj, "queueKeys"))
        .iter()
        .map(|key| trimmed_str(Some(key)))
        .filter(|key| !key.is_empty())
        .take(MAX_QUEUE_KEYS)
        .collect();
    if queue_keys.is_empty() && !track_key.is_empty() {
        queue_keys.push(track_key);
    }
    let order = normalize_music_order(get(obj, "order"), queue_keys.len());
    let raw_index = number(get(obj, "index"));
    let raw_index = if raw_index.is_nan() {
        0.0
    } else {
        raw_index.floor()
    };
    let index = if order.is_empty() {
        0.0
    } else {
        raw_index.max(0.0).min((order.len() - 1) as f64)
    };
    let repeat_mode = match get(obj, "repeatMode") {
        Some(Value::String(mode)) if mode == "all" || mode == "one" => mode.as_str(),
        _ => "off",
    };
    let mut out = Obj::new();
    out.insert("trackKey".into(), track_key.into());
    out.insert("queueKeys".into(), Value::from(queue_keys));
    out.insert("order".into(), Value::from(order));
    out.insert("index".into(), num(index));
    out.insert(
        "positionMs".into(),
        num(clamp_non_neg_int(get(obj, "positionMs"), 0.0)),
    );
    out.insert(
        "sourceLabel".into(),
        clean(get(obj, "sourceLabel"), "").into(),
    );
    out.insert("shuffle".into(), truthy(get(obj, "shuffle")).into());
    out.insert("repeatMode".into(), repeat_mode.into());
    out.insert(
        "pausedForVideo".into(),
        truthy(get(obj, "pausedForVideo")).into(),
    );
    out.insert("finished".into(), truthy(get(obj, "finished")).into());
    out.insert("updatedAt".into(), num(ts(get(obj, "updatedAt"), now)));
    out
}

fn normalize_source(channel_hex: &str, obj: Option<&Obj>, now: f64) -> Obj {
    let kind = match get(obj, "kind") {
        Some(Value::String(kind)) if kind == "channel" || kind == "tracker" => "channel".to_owned(),
        kind if !truthy(kind) => "channel".to_owned(),
        kind => clean(kind, ""),
    };
    let mut out = Obj::new();
    out.insert("key".into(), channel_hex.into());
    out.insert("kind".into(), kind.into());
    out.insert("alias".into(), clean(get(obj, "alias"), "").into());
    out.insert(
        "addedAt".into(),
        num(ts(
            coalesce(get(obj, "addedAt"), get(obj, "updatedAt")),
            now,
        )),
    );
    out
}

/// `key` is canonical: `access:<64hex>:<epoch>`.
fn normalize_access(key: &str, obj: Option<&Obj>, now: f64) -> Result<Obj, AccountSyncError> {
    let (channel, epoch) = key
        .get(7..)
        .and_then(|rest| rest.split_once(':'))
        .ok_or(AccountSyncError::AccessKey)?;
    let epoch = js_number(epoch);
    let key_hex = lower_trim(if truthy(get(obj, "key")) {
        get(obj, "key")
    } else {
        get(obj, "epochKey")
    });
    if !is_hex64(&key_hex) {
        return Err(AccountSyncError::AccessValueKey);
    }
    if let Some(given) = get(obj, "channel")
        && js_trim(&js_string(given)).to_lowercase() != channel
    {
        return Err(AccountSyncError::AccessChannelMismatch);
    }
    if let Some(given) = get(obj, "epoch")
        && number(Some(given)) != epoch
    {
        return Err(AccountSyncError::AccessEpochMismatch);
    }
    let pass_uri = format_access_uri(channel, epoch as u64, &key_hex);
    let mut out = Obj::new();
    out.insert("channel".into(), channel.into());
    out.insert("epoch".into(), num(epoch));
    out.insert("key".into(), key_hex.into());
    out.insert("passUri".into(), pass_uri.into());
    out.insert(
        "updatedAt".into(),
        num(ts(
            coalesce(get(obj, "updatedAt"), get(obj, "addedAt")),
            now,
        )),
    );
    Ok(out)
}

fn normalize_soulseek(obj: Option<&Obj>, now: f64) -> Obj {
    let username = clean(coalesce(get(obj, "username"), get(obj, "user")), "");
    let mut out = Obj::new();
    out.insert("username".into(), js_trim(&username).into());
    if let Some(Value::String(password)) = get(obj, "password")
        && !password.is_empty()
    {
        out.insert("password".into(), password.as_str().into());
    }
    out.insert("server".into(), trimmed_str(get(obj, "server")).into());
    out.insert(
        "sharePublicMusic".into(),
        truthy(coalesce(get(obj, "sharePublicMusic"), get(obj, "share"))).into(),
    );
    out.insert("updatedAt".into(), num(ts(get(obj, "updatedAt"), now)));
    out
}

fn shelf_count(value: Option<&Value>) -> Option<Value> {
    let value = coalesce(value, None)?;
    let n = number(Some(value));
    (n.is_finite() && n >= 0.0).then(|| num(n.floor()))
}

fn normalize_shelf(key_peer: &str, obj: Option<&Obj>, now: f64) -> Obj {
    let peer = clean(get(obj, "peer"), key_peer);
    let peer = match js_trim(&peer) {
        "" => key_peer,
        peer => peer,
    };
    let mut out = Obj::new();
    out.insert("peer".into(), peer.into());
    out.insert("label".into(), clean(get(obj, "label"), peer).into());
    out.insert(
        "visitedAt".into(),
        num(ts(
            coalesce(get(obj, "visitedAt"), get(obj, "updatedAt")),
            now,
        )),
    );
    if let Some(count) = shelf_count(get(obj, "trackCount")) {
        out.insert("trackCount".into(), count);
    }
    if let Some(count) = shelf_count(get(obj, "folderCount")) {
        out.insert("folderCount".into(), count);
    }
    out
}

fn unique_filtered<'a>(
    list: Option<&'a Value>,
    map: impl Fn(&'a str) -> String,
    keep: impl Fn(&str) -> bool,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for raw in array(list) {
        let Value::String(raw) = raw else { continue };
        let text = map(js_trim(raw));
        if !text.is_empty() && keep(&text) && !out.contains(&text) {
            out.push(text);
        }
    }
    out
}

fn unique_hex64_list(list: Option<&Value>) -> Vec<String> {
    unique_filtered(list, str::to_lowercase, is_hex64)
}

fn unique_bootstrap_list(list: Option<&Value>) -> Vec<String> {
    unique_filtered(list, str::to_owned, is_bootstrap_node)
}

fn normalize_network_prefs(obj: Option<&Obj>, now: f64) -> Obj {
    let mut out = Obj::new();
    out.insert(
        "privateRouting".into(),
        truthy(get(obj, "privateRouting")).into(),
    );
    out.insert(
        "relayThrough".into(),
        unique_hex64_list(get(obj, "relayThrough")).into(),
    );
    out.insert(
        "bootstrap".into(),
        unique_bootstrap_list(get(obj, "bootstrap")).into(),
    );
    out.insert("updatedAt".into(), num(ts(get(obj, "updatedAt"), now)));
    out
}

fn normalize_device(writer_hex: &str, obj: Option<&Obj>, now: f64) -> Obj {
    let account_writer = trimmed_str(get(obj, "accountWriterKey")).to_lowercase();
    let mut out = Obj::new();
    out.insert("key".into(), writer_hex.into());
    out.insert("name".into(), clean(get(obj, "name"), "").into());
    if is_hex64(&account_writer) {
        out.insert("accountWriterKey".into(), account_writer.into());
    }
    out.insert("updatedAt".into(), num(ts(get(obj, "updatedAt"), now)));
    out
}

fn avatar_url(value: Option<&Value>) -> &str {
    let url = trimmed_str(value);
    if is_http(url) { url } else { "" }
}

/// The fields of a followed creator that a record and a plan's `follow` share, after `source` and
/// `id`.
fn discover_fields(out: &mut Obj, obj: Option<&Obj>, now: f64) {
    out.insert("name".into(), clean(get(obj, "name"), "").into());
    out.insert("url".into(), trimmed_str(get(obj, "url")).into());
    out.insert("handle".into(), clean(get(obj, "handle"), "").into());
    let channel_id = trimmed_str(get(obj, "channelId"));
    if !channel_id.is_empty() {
        out.insert("channelId".into(), channel_id.into());
    }
    let avatar = avatar_url(get(obj, "avatarUrl"));
    if !avatar.is_empty() {
        out.insert("avatarUrl".into(), avatar.into());
    }
    out.insert(
        "addedAt".into(),
        num(ts(
            coalesce(get(obj, "addedAt"), get(obj, "updatedAt")),
            now,
        )),
    );
}

/// `key` is canonical: `discover:<source>:<id>`.
fn normalize_discover(key: &str, obj: Option<&Obj>, now: f64) -> Obj {
    let rest = key.get(9..).unwrap_or("");
    let (key_source, key_id) = rest.split_once(':').unwrap_or((rest, ""));
    let source = js_trim(&string_or(get(obj, "source"), key_source)).to_lowercase();
    let id = string_or(get(obj, "id"), key_id);
    let mut out = Obj::new();
    out.insert(
        "source".into(),
        if source.is_empty() {
            key_source.into()
        } else {
            source.into()
        },
    );
    out.insert(
        "id".into(),
        match js_trim(&id) {
            "" => key_id.into(),
            id => id.into(),
        },
    );
    discover_fields(&mut out, obj, now);
    out
}

/// `canonicalizeAccountWrite`: the canonical key and the value stored under it. `now_ms` stands
/// in for a timestamp the value lacks; zero means the current time.
pub fn canonicalize_account_write(
    logical_key: &str,
    value: Option<&Value>,
    now_ms: f64,
) -> Result<(String, Value), AccountSyncError> {
    let key = canonical_key(logical_key)?;
    let now = normalize_ts_ms(now_ms, wall_ms());
    let plain = value.and_then(Value::as_object);
    let after = |prefix: &str| key.strip_prefix(prefix);
    let out = if let Some(entry_key) = after("watch:") {
        normalize_watch(entry_key, plain, now)
    } else if key == "music:state" {
        normalize_music(plain, now)
    } else if let Some(channel) = after("source:") {
        normalize_source(channel, plain, now)
    } else if key.starts_with("discover:") {
        normalize_discover(&key, plain, now)
    } else if key.starts_with("access:") {
        normalize_access(&key, plain, now)?
    } else if key == "soulseek:config" {
        normalize_soulseek(plain, now)
    } else if let Some(peer) = after("shelf:") {
        normalize_shelf(peer, plain, now)
    } else if let Some(writer) = after("device:") {
        normalize_device(writer, plain, now)
    } else if key == "prefs:network" {
        normalize_network_prefs(plain, now)
    } else if let Some(plain) = plain {
        let mut out = plain.clone();
        out.insert("updatedAt".into(), num(ts(plain.get("updatedAt"), now)));
        out
    } else {
        return Ok((key, value.cloned().unwrap_or(Value::Null)));
    };
    Ok((key, Value::Object(out)))
}

/// `normalizeTombstones`: deletion markers under their canonical keys.
pub fn normalize_tombstones(tombstones: Option<&Value>) -> Obj {
    let mut out = Obj::new();
    let Some(Value::Object(tombstones)) = tombstones else {
        return out;
    };
    for (raw_key, tomb) in tombstones {
        let Ok(key) = canonical_key(raw_key) else {
            continue;
        };
        let tomb = tomb.as_object();
        let rev = number(get(tomb, "rev"));
        let writer = match get(tomb, "writer") {
            Some(Value::String(writer)) => writer.as_str(),
            _ => "",
        };
        out.insert(
            key,
            json!({
                "rev": num(if rev.is_nan() { 0.0 } else { rev }),
                "ts": num(ts(get(tomb, "ts"), 0.0)),
                "writer": writer,
            }),
        );
    }
    out
}

fn tomb_ts(tombstones: &Obj, key: &str) -> Option<f64> {
    tombstones
        .get(key)
        .map(|tomb| tomb.get("ts").and_then(Value::as_f64).unwrap_or(0.0))
}

/// One decrypted record of the account view.
#[derive(Clone, Debug)]
pub struct DecryptedRecord {
    pub key: String,
    pub value: Value,
    pub rev: u64,
    pub ts: u64,
    pub writer: String,
}

/// `groupAccountRecords`: every record in canonical form, grouped by the namespace of its key. A
/// record whose key or value the app refuses is left out.
pub fn group_account_records(
    decrypted: impl IntoIterator<Item = DecryptedRecord>,
    tombstones: Obj,
) -> AccountState {
    let mut out = AccountState {
        tombstones: normalize_tombstones(Some(&Value::Object(tombstones))),
        ..AccountState::default()
    };
    for record in decrypted {
        let Ok((key, value)) =
            canonicalize_account_write(&record.key, Some(&record.value), record.ts as f64)
        else {
            continue;
        };
        out.raw.insert(
            key.clone(),
            json!({
                "value": value,
                "rev": record.rev,
                "ts": record.ts,
                "writer": record.writer,
            }),
        );
        if key.starts_with("source:") {
            out.sources.push(value);
        } else if key.starts_with("meta:") {
            out.meta_sources.push(value);
        } else if let Some(rest) = key.strip_prefix("watch:") {
            out.watch_history.insert(rest.to_owned(), value);
        } else if key == "music:state" {
            out.music_state = Some(value);
        } else if key.starts_with("discover:") {
            out.discover_creators.push(value);
        } else if let Some(rest) = key.strip_prefix("access:") {
            out.access_keys.insert(rest.to_owned(), value);
        } else if key == "soulseek:config" {
            out.soulseek = Some(value);
        } else if key.starts_with("shelf:") {
            out.visited_shelves.push(value);
        } else if key == "prefs:network" {
            out.network_prefs = Some(value);
        } else if key == "external:config" {
            out.external_config = Some(value);
        } else if let Some(rest) = key.strip_prefix("art:") {
            out.album_art.insert(rest.to_owned(), value);
        } else if let Some(rest) = key.strip_prefix("device:") {
            out.devices.insert(rest.to_owned(), value);
        }
    }
    out
}

// ---- the merge plan ----

fn plan_sources(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let own = lower_trim(get(local, "ownChannel"));
    let tracker = lower_trim(get(local, "trackerKey"));
    let skip = |key: &str| !is_hex64(key) || key == own || key == tracker;
    // Keys are lowercase hex, which sorts the same by bytes as by `localeCompare`.
    let mut local_aliases = BTreeMap::new();
    for source in array(get(local, "sources")) {
        let source = source.as_object();
        let key = lower_trim(get(source, "key"));
        if !skip(&key) {
            local_aliases.insert(key, clean(get(source, "alias"), ""));
        }
    }
    let mut remote_sources = BTreeMap::new();
    for source in array(get(remote, "sources")) {
        let source = source.as_object();
        let key = lower_trim(get(source, "key"));
        if !skip(&key) {
            let value = normalize_source(&key, source, 0.0);
            remote_sources.insert(key, value);
        }
    }
    let mut add = Vec::new();
    let mut update_alias = Vec::new();
    for (key, source) in &remote_sources {
        let alias = field_str(source, "alias");
        match local_aliases.get(key) {
            None => add.push(json!({ "key": key, "kind": source["kind"], "alias": alias })),
            Some(current) if !alias.is_empty() && alias != current => {
                update_alias.push(json!({ "key": key, "alias": alias }));
            }
            Some(_) => {}
        }
    }
    let remove: Vec<&String> = local_aliases
        .keys()
        .filter(|key| {
            !remote_sources.contains_key(*key) && tombstones.contains_key(&format!("source:{key}"))
        })
        .collect();
    json!({ "add": add, "updateAlias": update_alias, "remove": remove })
}

fn first_truthy<'a>(values: &[Option<&'a Value>]) -> Option<&'a Value> {
    values
        .iter()
        .copied()
        .flatten()
        .find(|value| truthy(Some(value)))
}

/// `collectLocalWatchMap`: when the host last updated each entry, from a list or a map of them.
fn collect_local_watch(raw: Option<&Value>) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    let mut entry = |map_key: &str, item: Option<&Obj>| {
        let named = first_truthy(&[get(item, "entryKey"), get(item, "key")]);
        let entry_key = string_or(named, map_key);
        let entry_key = js_trim(&entry_key);
        if !entry_key.is_empty() {
            out.insert(entry_key.to_owned(), ts(get(item, "updatedAt"), 0.0));
        }
    };
    match raw {
        Some(Value::Array(items)) => {
            for item in items {
                let item = item.as_object();
                let named =
                    first_truthy(&[get(item, "entryKey"), get(item, "key"), get(item, "id")]);
                entry(js_trim(&string_or(named, "")), item);
            }
        }
        Some(Value::Object(items)) => {
            for (map_key, item) in items {
                entry(map_key, item.as_object());
            }
        }
        _ => {}
    }
    out
}

fn plan_watch_history(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let local_updated = collect_local_watch(get(local, "watchHistory"));
    let mut remote_entries = Obj::new();
    if let Some(Value::Object(history)) = get(remote, "watchHistory") {
        for (raw_key, raw_value) in history {
            let raw_value = raw_value.as_object();
            let entry_key = string_or(get(raw_value, "key"), raw_key);
            let entry_key = js_trim(&entry_key);
            if !entry_key.is_empty() {
                let value = normalize_watch(entry_key, raw_value, 0.0);
                remote_entries.insert(entry_key.to_owned(), Value::Object(value));
            }
        }
    }
    let mut put: Vec<(&str, Value)> = Vec::new();
    for (entry_key, value) in &remote_entries {
        let Value::Object(value) = value else {
            continue;
        };
        let updated = field_f64(value, "updatedAt");
        if tomb_ts(tombstones, &format!("watch:{entry_key}")).is_some_and(|ts| ts > updated) {
            continue;
        }
        if local_updated
            .get(entry_key)
            .is_none_or(|current| updated > *current)
        {
            let mut row = Obj::new();
            row.insert("entryKey".into(), entry_key.as_str().into());
            row.extend(value.clone());
            put.push((entry_key, Value::Object(row)));
        }
    }
    let mut remove: Vec<&str> = Vec::new();
    for (tomb_key, tomb) in tombstones {
        let Some(entry_key) = tomb_key.strip_prefix("watch:") else {
            continue;
        };
        if remote_entries.contains_key(entry_key) {
            continue;
        }
        let Some(current) = local_updated.get(entry_key) else {
            continue;
        };
        let deleted = tomb.get("ts").and_then(Value::as_f64).unwrap_or(0.0);
        if deleted == 0.0 || *current == 0.0 || deleted >= *current {
            remove.push(entry_key);
        }
    }
    put.sort_by(|a, b| locale_compare(a.0, b.0));
    remove.sort_by(|a, b| locale_compare(a, b));
    let put: Vec<Value> = put.into_iter().map(|(_, row)| row).collect();
    json!({ "put": put, "remove": remove })
}

fn plan_music_state(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let none = |deferred: bool| json!({ "apply": null, "deferred": deferred });
    let state = get(remote, "musicState");
    if !truthy(state) {
        return none(false);
    }
    let remote_state = normalize_music(state.and_then(Value::as_object), 0.0);
    let updated = field_f64(&remote_state, "updatedAt");
    if tomb_ts(tombstones, "music:state").is_some_and(|ts| ts > updated) {
        return none(false);
    }
    let local_state = get(local, "musicState").and_then(Value::as_object);
    let local_updated = ts(
        coalesce(get(local_state, "updatedAt"), get(local, "musicUpdatedAt")),
        0.0,
    );
    if updated <= local_updated {
        return none(false);
    }
    if get(local, "musicPlaying") == Some(&Value::Bool(true)) {
        return none(true);
    }
    json!({ "apply": remote_state, "deferred": false })
}

fn plan_access_keys(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let applied: HashSet<String> = array(get(local, "appliedAccessKeyIds"))
        .iter()
        .map(|id| lower_trim(Some(id)))
        .filter(|id| !id.is_empty())
        .collect();
    let mut add: Vec<(String, Value)> = Vec::new();
    let mut remote_ids = HashSet::new();
    if let Some(Value::Object(keys)) = get(remote, "accessKeys") {
        for (raw_id, raw_value) in keys {
            let fields = raw_value.as_object();
            let candidate = match (get(fields, "channel"), get(fields, "epoch")) {
                (Some(channel), Some(epoch)) if js_truthy(channel) && js_truthy(epoch) => {
                    format!("access:{}:{}", js_string(channel), js_string(epoch))
                }
                _ => format!("access:{raw_id}"),
            };
            let Ok((_, Value::Object(value))) =
                canonicalize_account_write(&candidate, Some(raw_value), 0.0)
            else {
                continue;
            };
            let id = format!("{}:{}", field_str(&value, "channel"), value["epoch"]);
            remote_ids.insert(id.clone());
            if !applied.contains(&id) {
                let mut row = Obj::new();
                row.insert("id".into(), id.as_str().into());
                row.extend(value);
                add.push((id, Value::Object(row)));
            }
        }
    }
    let mut remove: Vec<String> = tombstones
        .keys()
        .filter_map(|key| key.strip_prefix("access:"))
        .map(|id| js_trim(id).to_lowercase())
        .filter(|id| !remote_ids.contains(id) && applied.contains(id))
        .collect();
    // An id is `<64hex>:<epoch>`, which sorts the same by bytes as by `localeCompare`.
    add.sort_by(|a, b| a.0.cmp(&b.0));
    remove.sort();
    let add: Vec<Value> = add.into_iter().map(|(_, row)| row).collect();
    json!({ "add": add, "remove": remove })
}

fn plan_network_prefs(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let none = || json!({ "apply": null, "restartNeeded": false });
    let prefs = get(remote, "networkPrefs");
    if !truthy(prefs) {
        return none();
    }
    let remote_prefs = normalize_network_prefs(prefs.and_then(Value::as_object), 0.0);
    let updated = field_f64(&remote_prefs, "updatedAt");
    if tomb_ts(tombstones, "prefs:network").is_some_and(|ts| ts > updated) {
        return none();
    }
    let local_prefs = get(local, "networkPrefs").and_then(Value::as_object);
    let local_updated = ts(get(local_prefs, "updatedAt"), 0.0);
    if local_updated > 0.0 && updated > 0.0 && updated < local_updated {
        return none();
    }
    let same = remote_prefs["privateRouting"] == truthy(get(local_prefs, "privateRouting"))
        && remote_prefs["relayThrough"]
            == Value::from(unique_hex64_list(get(local_prefs, "relayThrough")))
        && remote_prefs["bootstrap"]
            == Value::from(unique_bootstrap_list(get(local_prefs, "bootstrap")));
    if same {
        none()
    } else {
        json!({ "apply": remote_prefs, "restartNeeded": true })
    }
}

/// `stripDiscoverSourcePrefix`: an id written as `<source>:<id>` without that prefix.
fn strip_discover_source_prefix<'a>(source: &str, id: &'a str) -> &'a str {
    if source.is_empty() || id.is_empty() {
        return id;
    }
    let prefix = format!("{source}:");
    if id.to_lowercase().starts_with(&prefix) {
        js_trim(utf16_slice_from(id, utf16_len(&prefix)))
    } else {
        id
    }
}

#[derive(Default)]
struct LocalDiscover<'a> {
    by_key: HashMap<String, &'a Obj>,
    by_id: HashMap<String, &'a Obj>,
    by_url: HashMap<String, &'a Obj>,
}

fn index_local_discover(creators: &[Value]) -> LocalDiscover<'_> {
    let mut index = LocalDiscover::default();
    for raw in creators {
        let Some(raw) = raw.as_object() else {
            continue;
        };
        let source = lower_trim(raw.get("source"));
        let id = string_or(raw.get("id"), "");
        let id = js_trim(&id);
        let stripped = strip_discover_source_prefix(&source, id);
        let channel_id = string_or(raw.get("channelId"), "");
        let channel_id = js_trim(&channel_id);
        let url = trimmed_str(raw.get("url"));
        if !source.is_empty() {
            for id in [id, stripped, channel_id] {
                if !id.is_empty() {
                    index.by_key.insert(format!("discover:{source}:{id}"), raw);
                }
            }
        }
        for id in [id, stripped, channel_id] {
            if !id.is_empty() {
                index.by_id.insert(id.to_owned(), raw);
            }
        }
        if !url.is_empty() {
            index.by_url.insert(url.to_lowercase(), raw);
        }
    }
    index
}

fn plan_discover_creators(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let local_index = index_local_discover(array(get(local, "discoverCreators")));
    let mut follow = Vec::new();
    let mut seen_keys = HashSet::new();
    let mut seen_urls = HashSet::new();
    let mut remote_keys = HashSet::new();
    for raw in array(get(remote, "discoverCreators")) {
        let raw = raw.as_object();
        let source = lower_trim(get(raw, "source"));
        let id = string_or(get(raw, "id"), "");
        let id = js_trim(&id);
        let stripped = strip_discover_source_prefix(&source, id);
        let channel_id = trimmed_str(get(raw, "channelId"));
        let url = trimmed_str(get(raw, "url"));
        let discover_key = if source.is_empty() || id.is_empty() {
            String::new()
        } else {
            format!("discover:{source}:{id}")
        };
        let canonical_id = if channel_id.is_empty() {
            stripped
        } else {
            channel_id
        };
        let canonical = if source.is_empty() || canonical_id.is_empty() {
            discover_key.clone()
        } else {
            format!("discover:{source}:{canonical_id}")
        };
        let url_lower = url.to_lowercase();
        if !discover_key.is_empty() {
            remote_keys.insert(discover_key.clone());
        }
        if !canonical.is_empty() {
            remote_keys.insert(canonical.clone());
        }
        if url.is_empty() && discover_key.is_empty() {
            continue;
        }
        let has_local = (!discover_key.is_empty()
            && local_index.by_key.contains_key(&discover_key))
            || (!canonical.is_empty() && local_index.by_key.contains_key(&canonical))
            || [id, stripped, channel_id]
                .iter()
                .any(|id| !id.is_empty() && local_index.by_id.contains_key(*id))
            || (!url_lower.is_empty() && local_index.by_url.contains_key(&url_lower));
        if has_local
            || (!canonical.is_empty() && seen_keys.contains(&canonical))
            || (!url_lower.is_empty() && seen_urls.contains(&url_lower))
        {
            continue;
        }
        if !discover_key.is_empty() {
            seen_keys.insert(discover_key);
        }
        if !canonical.is_empty() {
            seen_keys.insert(canonical);
        }
        if !url_lower.is_empty() {
            seen_urls.insert(url_lower);
        }
        let mut row = Obj::new();
        row.insert("source".into(), source.as_str().into());
        row.insert("id".into(), id.into());
        discover_fields(&mut row, raw, 0.0);
        follow.push(Value::Object(row));
    }
    let mut remove = Vec::new();
    for tomb_key in tombstones.keys() {
        let Some(rest) = tomb_key.strip_prefix("discover:") else {
            continue;
        };
        if remote_keys.contains(tomb_key) {
            continue;
        }
        let (source, id) = match rest.find(':') {
            Some(sep) if sep > 0 => (&rest[..sep], &rest[sep + 1..]),
            _ => ("", ""),
        };
        let stripped = strip_discover_source_prefix(source, id);
        let by_stripped_key = || {
            (!source.is_empty() && !stripped.is_empty())
                .then(|| {
                    local_index
                        .by_key
                        .get(&format!("discover:{source}:{stripped}"))
                })
                .flatten()
        };
        let by_id = |id: &str| {
            (!id.is_empty())
                .then(|| local_index.by_id.get(id))
                .flatten()
        };
        let Some(matched) = local_index
            .by_key
            .get(tomb_key)
            .or_else(by_stripped_key)
            .or_else(|| by_id(id))
            .or_else(|| by_id(stripped))
        else {
            continue;
        };
        remove.push(json!({
            "key": tomb_key,
            "source": js_trim(&string_or(matched.get("source"), source)).to_lowercase(),
            "id": js_trim(&string_or(matched.get("id"), id)),
            "url": trimmed_str(matched.get("url")),
        }));
    }
    json!({ "follow": follow, "remove": remove })
}

fn shelf_order(a: &Obj, b: &Obj) -> Ordering {
    field_f64(b, "visitedAt")
        .total_cmp(&field_f64(a, "visitedAt"))
        .then_with(|| locale_compare(field_str(a, "peer"), field_str(b, "peer")))
}

fn shelves_equal(a: &[Obj], b: &[Obj]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            ["peer", "label", "visitedAt", "trackCount", "folderCount"]
                .iter()
                .all(|field| a.get(*field) == b.get(*field))
        })
}

/// `{ ...base, ...counts the base lacks and `other` has }`.
fn with_missing_counts(mut base: Obj, other: &Obj) -> Obj {
    for field in ["trackCount", "folderCount"] {
        if !base.contains_key(field)
            && let Some(count) = other.get(field)
        {
            base.insert(field.to_owned(), count.clone());
        }
    }
    base
}

fn merge_shelf_entry(current: Option<Obj>, item: Obj) -> Obj {
    let Some(current) = current else {
        return item;
    };
    let (item_at, current_at) = (
        field_f64(&item, "visitedAt"),
        field_f64(&current, "visitedAt"),
    );
    if item_at > current_at {
        with_missing_counts(item, &current)
    } else if item_at == current_at {
        with_missing_counts(current, &item)
    } else {
        current
    }
}

fn plan_visited_shelves(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let mut tomb_peers = HashMap::new();
    for (key, tomb) in tombstones {
        if let Some(peer) = key.strip_prefix("shelf:") {
            let deleted = tomb.get("ts").and_then(Value::as_f64).unwrap_or(0.0);
            tomb_peers.insert(js_trim(peer).to_lowercase(), deleted);
        }
    }
    let shelf = |raw: &Value| {
        let raw = raw.as_object();
        let peer = clean(get(raw, "peer"), "");
        let peer = js_trim(&peer);
        (!peer.is_empty()).then(|| (peer.to_lowercase(), normalize_shelf(peer, raw, 0.0)))
    };
    let mut local_shelves = Vec::new();
    // No two entries share a peer, so the order they are read in does not reach the sorted list.
    let mut merged: HashMap<String, Obj> = HashMap::new();
    for (peer, item) in array(get(local, "visitedShelves")).iter().filter_map(shelf) {
        let visited = field_f64(&item, "visitedAt");
        let kept = tomb_peers
            .get(&peer)
            .is_none_or(|deleted| visited > 0.0 && *deleted > 0.0 && visited > *deleted);
        if kept {
            merged.insert(peer, item.clone());
        }
        local_shelves.push(item);
    }
    local_shelves.sort_by(shelf_order);
    for (peer, item) in array(get(remote, "visitedShelves"))
        .iter()
        .filter_map(shelf)
    {
        let current = merged.remove(&peer);
        merged.insert(peer, merge_shelf_entry(current, item));
    }
    let mut list: Vec<Obj> = merged.into_values().collect();
    list.sort_by(shelf_order);
    list.truncate(MAX_VISITED_SHELVES);
    local_shelves.truncate(MAX_VISITED_SHELVES);
    let changed = !shelves_equal(&local_shelves, &list);
    json!({ "list": list, "changed": changed })
}

fn plan_soulseek(local: Option<&Obj>, remote: Option<&Obj>, tombstones: &Obj) -> Value {
    let none = || json!({ "apply": null });
    let config = get(remote, "soulseek");
    if !truthy(config) {
        return none();
    }
    let mut merged = normalize_soulseek(config.and_then(Value::as_object), 0.0);
    if field_str(&merged, "username").is_empty() {
        return none();
    }
    let updated = field_f64(&merged, "updatedAt");
    if tomb_ts(tombstones, "soulseek:config").is_some_and(|ts| ts > updated) {
        return none();
    }
    let local_config = get(local, "soulseek").and_then(Value::as_object);
    let local_updated = ts(get(local_config, "updatedAt"), 0.0);
    if local_updated > 0.0 && updated > 0.0 && updated < local_updated {
        return none();
    }
    let local_user = clean(
        coalesce(get(local_config, "username"), get(local_config, "user")),
        "",
    );
    let local_server = trimmed_str(get(local_config, "server"));
    let local_share = truthy(coalesce(
        get(local_config, "sharePublicMusic"),
        get(local_config, "share"),
    ));
    let local_pass = match get(local_config, "password") {
        Some(Value::String(password)) => password.as_str(),
        _ => "",
    };
    let local_pass_set = truthy(get(local_config, "passwordSet")) || !local_pass.is_empty();
    let pass_changed = match merged.get("password").and_then(Value::as_str) {
        Some(password) => !local_pass_set || (!local_pass.is_empty() && password != local_pass),
        None => {
            if !local_pass.is_empty() {
                merged.insert("password".into(), local_pass.into());
            }
            false
        }
    };
    if field_str(&merged, "username") == js_trim(&local_user)
        && field_str(&merged, "server") == local_server
        && merged["sharePublicMusic"] == local_share
        && !pass_changed
    {
        return none();
    }
    json!({ "apply": merged })
}

/// `accountMergePlan(localSnapshot, remoteState)`: what a host adds, updates and removes so that
/// what it holds matches the account. `remote_state` is the reply of `accountState`.
pub fn account_merge_plan(local_snapshot: &Value, remote_state: &Value) -> Value {
    let local = local_snapshot.as_object();
    let remote = remote_state.as_object();
    let tombstones = normalize_tombstones(get(remote, "tombstones"));
    let meta_sources = match get(remote, "metaSources") {
        Some(list @ Value::Array(_)) => list.clone(),
        _ => json!([]),
    };
    let external_config = match get(remote, "externalConfig") {
        Some(config @ Value::Object(_)) => config.clone(),
        _ => Value::Null,
    };
    let album_art = match get(remote, "albumArt") {
        Some(art @ Value::Object(_)) => art.clone(),
        _ => json!({}),
    };
    json!({
        "sources": plan_sources(local, remote, &tombstones),
        "metaSources": meta_sources,
        "watchHistory": plan_watch_history(local, remote, &tombstones),
        "musicState": plan_music_state(local, remote, &tombstones),
        "discoverCreators": plan_discover_creators(local, remote, &tombstones),
        "accessKeys": plan_access_keys(local, remote, &tombstones),
        "soulseek": plan_soulseek(local, remote, &tombstones),
        "visitedShelves": plan_visited_shelves(local, remote, &tombstones),
        "networkPrefs": plan_network_prefs(local, remote, &tombstones),
        "externalConfig": external_config,
        "albumArt": album_art,
    })
}
