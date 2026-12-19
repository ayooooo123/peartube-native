//! `canonicalizeAccountKey` and `canonicalizeAccountWrite` from the app's `src/account-sync.js`. Every Account Sync
//! write and read goes through them, so one follow, watch or pass always lands in one slot, whichever engine wrote
//! it. Only the known key types are accepted; a write of any other key is refused and a read skips it. The cases
//! both engines must agree on are `fixtures/account-canon-vectors.json`, shared verbatim with the app's
//! `spec/account-canon-vectors.json`.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

use crate::app_settings::{js_string, js_truthy};
use crate::mnemonic::format_access_uri;
use crate::protocol::{
    MAX_TITLE, is_hex64, is_js_space, js_number, js_trim, truncate_utf16, utf16_len,
};
use crate::settings::is_bootstrap_node;

/// The prefix counts toward the JavaScript string length. Only library ids need
/// room for the expanded artist and title after Unicode normalization.
pub(crate) fn valid_logical_key_length(key: &str) -> bool {
    let library = key.split_once(':').is_some_and(|(prefix, _)| {
        prefix.eq_ignore_ascii_case("like") || prefix.eq_ignore_ascii_case("artist")
    });
    !key.is_empty() && utf16_len(key) <= if library { 12_288 } else { 512 }
}

const MAX_QUEUE_KEYS: usize = 500;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
const UNKNOWN_ACCOUNT_KEY: &str = "Unknown account key: use source:, watch:, discover:, access:, shelf:, like:, artist:, device:, art:, meta:, music:state, soulseek:config, prefs:network or external:config";

/// `canonicalizeAccountKey`: the one spelling of a logical account key, or why it is refused.
pub fn canonicalize_account_key(logical_key: &str) -> Result<String, String> {
    let trimmed = js_trim(logical_key);
    if !valid_logical_key_length(trimmed) {
        return Err("Invalid logical account key".to_owned());
    }
    let lower = trimmed.to_lowercase();
    if matches!(
        lower.as_str(),
        "music:state" | "soulseek:config" | "prefs:network" | "external:config"
    ) {
        return Ok(lower);
    }
    // A matched prefix is ASCII in `trimmed` too: no other character lowercases to these letters, so the byte
    // offsets below are the app's UTF-16 offsets.
    let after = |n: usize| trimmed.get(n..).unwrap_or_default();
    if let Some(rest) = lower.strip_prefix("source:") {
        let ch = js_trim(rest);
        if !is_hex64(ch) {
            return Err("Account source key must be 64 hex characters".to_owned());
        }
        return Ok(format!("source:{ch}"));
    }
    if lower.starts_with("watch:") {
        let entry_key = js_trim(after(6));
        if entry_key.is_empty() {
            return Err("Account watch key requires an entryKey".to_owned());
        }
        return Ok(format!("watch:{entry_key}"));
    }
    if lower.starts_with("discover:") {
        let rest = after(9);
        let (src, id) = match rest.find(':') {
            Some(sep) if sep > 0 => (
                js_trim(&rest[..sep]).to_lowercase(),
                js_trim(&rest[sep + 1..]),
            ),
            _ => (String::new(), ""),
        };
        if src.is_empty() || id.is_empty() {
            return Err("Account discover key must be discover:<source>:<id>".to_owned());
        }
        return Ok(format!("discover:{src}:{id}"));
    }
    if let Some(rest) = lower.strip_prefix("access:") {
        let parts: Vec<&str> = rest.split(':').collect();
        let channel = parts.first().map_or("", |p| js_trim(p));
        let ep = parts.get(1).map_or(f64::NAN, |p| js_number(js_trim(p)));
        if parts.len() != 2 || !is_hex64(channel) || !is_safe_integer(ep) || ep < 1.0 {
            return Err("Account access key must be access:<64hex>:<epoch>".to_owned());
        }
        return Ok(format!("access:{channel}:{}", ep as u64));
    }
    if lower.starts_with("shelf:") {
        let peer = js_trim(after(6));
        if peer.is_empty() {
            return Err("Account shelf key requires a peer".to_owned());
        }
        return Ok(format!("shelf:{peer}"));
    }
    if let Some(key) = library_key(&lower, after) {
        let key = key?;
        if !valid_logical_key_length(&key) {
            return Err("Invalid logical account key".to_owned());
        }
        return Ok(key);
    }
    if let Some(rest) = lower.strip_prefix("device:") {
        let writer = js_trim(rest);
        if !is_hex64(writer) {
            return Err("Account device key must be 64 hex characters".to_owned());
        }
        return Ok(format!("device:{writer}"));
    }
    if let Some(rest) = lower.strip_prefix("art:") {
        let album = js_trim(rest);
        if album.is_empty() {
            return Err("Account art key requires an album".to_owned());
        }
        return Ok(format!("art:{album}"));
    }
    if let Some(rest) = lower.strip_prefix("meta:") {
        let ch = js_trim(rest);
        if !is_hex64(ch) {
            return Err("Account meta key must be 64 hex characters".to_owned());
        }
        return Ok(format!("meta:{ch}"));
    }
    Err(UNKNOWN_ACCOUNT_KEY.to_owned())
}

/// `canonicalizeAccountWrite`: the canonical key and the value as the app stores it. `now_ms` stamps values that
/// carry no time of their own; zero means now.
pub fn canonicalize_account_write(
    logical_key: &str,
    value: &Value,
    now_ms: u64,
) -> Result<(String, Value), String> {
    let key = canonicalize_account_key(logical_key)?;
    let now = normalize_ts_ms(Some(&json!(now_ms)), current_ms());
    let empty = Map::new();
    let obj = value.as_object().unwrap_or(&empty);
    let out = if let Some(entry_key) = key.strip_prefix("watch:") {
        watch_value(entry_key, obj, now)
    } else if key == "music:state" {
        music_value(obj, now)
    } else if let Some(ch) = key.strip_prefix("source:") {
        source_value(ch, obj, now)
    } else if key.starts_with("discover:") {
        discover_value(&key, obj, now)
    } else if key.starts_with("access:") {
        access_value(&key, obj, now)?
    } else if key == "soulseek:config" {
        soulseek_value(obj, now)
    } else if let Some(peer) = key.strip_prefix("shelf:") {
        shelf_value(peer, obj, now)
    } else if let Some(writer) = key.strip_prefix("device:") {
        device_value(writer, obj, now)
    } else if key == "prefs:network" {
        network_prefs_value(obj, now)
    } else if let Some(id) = key.strip_prefix("like:") {
        like_value(id, obj, now)
    } else if let Some(id) = key.strip_prefix("artist:") {
        followed_artist_value(id, obj, now)
    } else if let Some(map) = value.as_object() {
        let mut map = map.clone();
        let updated_at = num_value(normalize_ts_ms(map.get("updatedAt"), now));
        map.insert("updatedAt".to_owned(), updated_at);
        Value::Object(map)
    } else {
        value.clone()
    };
    Ok((key, out))
}

/// `normalizeTombstones` for one record: `{ rev, ts, writer }` with the app's number rules.
pub fn normalize_tombstone(t: &Value) -> Value {
    let rev = num(t.get("rev"));
    json!({
        "rev": num_value(if rev.is_nan() { 0.0 } else { rev }),
        "ts": num_value(normalize_ts_ms(t.get("ts"), 0.0)),
        "writer": t.get("writer").and_then(Value::as_str).unwrap_or_default(),
    })
}

fn current_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

fn is_safe_integer(n: f64) -> bool {
    n.is_finite() && n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER
}

/// `Number(value)`; a missing field is `undefined`, so NaN.
fn num(value: Option<&Value>) -> f64 {
    match value {
        None | Some(Value::Object(_)) => f64::NAN,
        Some(Value::Null) => 0.0,
        Some(Value::Bool(flag)) => f64::from(u8::from(*flag)),
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(text)) => js_number(text),
        Some(array @ Value::Array(_)) => js_number(&js_string(array)),
    }
}

/// A JS number as JSON: integers without a fraction, as `JSON.stringify` writes them.
pub(crate) fn num_value(n: f64) -> Value {
    if is_safe_integer(n) {
        json!(n as i64)
    } else {
        json!(n)
    }
}

pub(crate) fn truthy(value: Option<&Value>) -> bool {
    value.is_some_and(js_truthy)
}

/// `a ?? b`.
pub(crate) fn coalesce<'a>(a: Option<&'a Value>, b: Option<&'a Value>) -> Option<&'a Value> {
    match a {
        None | Some(Value::Null) => b,
        some => some,
    }
}

/// `String(value || fallback)`.
pub(crate) fn string_or(value: Option<&Value>, fallback: &str) -> String {
    match value {
        Some(v) if js_truthy(v) => js_string(v),
        _ => fallback.to_owned(),
    }
}

/// `cleanText(value || fallback)`: the first 300 UTF-16 units, made well-formed.
pub(crate) fn clean(value: Option<&Value>, fallback: &str) -> String {
    truncate_utf16(&string_or(value, fallback), MAX_TITLE)
}

/// `typeof v === 'string' ? v.trim() : ''`.
pub(crate) fn trimmed_str(value: Option<&Value>) -> &str {
    value.and_then(Value::as_str).map_or("", js_trim)
}

/// `normalizeTsMs`: seconds become milliseconds; anything not positive falls back.
pub(crate) fn normalize_ts_ms(ts: Option<&Value>, fallback: f64) -> f64 {
    let n = num(ts);
    if !n.is_finite() || n <= 0.0 {
        return fallback;
    }
    if (1e9..1e11).contains(&n) {
        (n * 1000.0).floor()
    } else {
        n.floor()
    }
}

/// `clampNonNegInt`.
fn clamp_non_neg_int(value: Option<&Value>, fallback: f64) -> f64 {
    let n = num(value);
    if n.is_finite() && n >= 0.0 {
        n.floor()
    } else {
        fallback
    }
}

pub(crate) fn watch_value(entry_key: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let duration = clamp_non_neg_int(obj.get("durationMs"), 0.0);
    let raw_pos = clamp_non_neg_int(coalesce(obj.get("positionMs"), obj.get("posMs")), 0.0);
    let position = if duration > 0.0 {
        raw_pos.min(duration)
    } else {
        raw_pos
    };
    let id = clean(obj.get("id"), entry_key);
    json!({
        "key": entry_key,
        "id": if id.is_empty() { entry_key.to_owned() } else { id },
        "positionMs": num_value(position),
        "durationMs": num_value(duration),
        "updatedAt": num_value(normalize_ts_ms(obj.get("updatedAt"), now)),
    })
}

fn music_order(raw: Option<&Value>, len: usize) -> Vec<usize> {
    if len == 0 {
        return Vec::new();
    }
    if let Some(items) = raw.and_then(Value::as_array)
        && items.len() == len
    {
        let mut seen = HashSet::new();
        let mut out = Vec::with_capacity(len);
        let valid = items.iter().all(|item| {
            let n = num(Some(item));
            if !is_safe_integer(n) || n < 0.0 || n >= len as f64 || !seen.insert(n as usize) {
                return false;
            }
            out.push(n as usize);
            true
        });
        if valid && seen.len() == len {
            return out;
        }
    }
    (0..len).collect()
}

pub(crate) fn music_value(obj: &Map<String, Value>, now: f64) -> Value {
    let track_key = trimmed_str(obj.get("trackKey"));
    let mut queue_keys: Vec<&str> = obj
        .get("queueKeys")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|k| trimmed_str(Some(k)))
                .filter(|k| !k.is_empty())
                .take(MAX_QUEUE_KEYS)
                .collect()
        })
        .unwrap_or_default();
    if queue_keys.is_empty() && !track_key.is_empty() {
        queue_keys.push(track_key);
    }
    let order = music_order(obj.get("order"), queue_keys.len());
    let raw_idx = match num(obj.get("index")) {
        n if n.is_nan() || n == 0.0 => 0.0,
        n => n.floor(),
    };
    let index = if order.is_empty() {
        0.0
    } else {
        raw_idx.max(0.0).min((order.len() - 1) as f64)
    };
    let repeat_mode = obj
        .get("repeatMode")
        .and_then(Value::as_str)
        .filter(|mode| matches!(*mode, "all" | "one"))
        .unwrap_or("off");
    json!({
        "trackKey": track_key,
        "queueKeys": queue_keys,
        "order": order,
        "index": num_value(index),
        "positionMs": num_value(clamp_non_neg_int(obj.get("positionMs"), 0.0)),
        "sourceLabel": clean(obj.get("sourceLabel"), ""),
        "shuffle": truthy(obj.get("shuffle")),
        "repeatMode": repeat_mode,
        "pausedForVideo": truthy(obj.get("pausedForVideo")),
        "finished": truthy(obj.get("finished")),
        "updatedAt": num_value(normalize_ts_ms(obj.get("updatedAt"), now)),
    })
}

pub(crate) fn source_value(channel: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let kind = obj.get("kind");
    let kind = match kind.and_then(Value::as_str) {
        Some("channel" | "tracker") => "channel".to_owned(),
        _ if !truthy(kind) => "channel".to_owned(),
        _ => clean(kind, ""),
    };
    json!({
        "key": channel,
        "kind": kind,
        "alias": clean(obj.get("alias"), ""),
        "addedAt": num_value(normalize_ts_ms(coalesce(obj.get("addedAt"), obj.get("updatedAt")), now)),
    })
}

fn discover_value(key: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let rest = key.get(9..).unwrap_or_default();
    let (key_source, key_id) = rest.split_once(':').unwrap_or((rest, ""));
    let source = js_trim(&string_or(obj.get("source"), key_source)).to_lowercase();
    let source = if source.is_empty() {
        key_source.to_owned()
    } else {
        source
    };
    let id = string_or(obj.get("id"), key_id);
    let id = match js_trim(&id) {
        "" => key_id,
        trimmed => trimmed,
    };
    let channel_id = trimmed_str(obj.get("channelId"));
    let avatar = trimmed_str(obj.get("avatarUrl"));
    let avatar_ok = ["http://", "https://"].iter().any(|scheme| {
        avatar
            .get(..scheme.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
    });
    let mut out = Map::new();
    out.insert("source".to_owned(), json!(source));
    out.insert("id".to_owned(), json!(id));
    out.insert("name".to_owned(), json!(clean(obj.get("name"), "")));
    out.insert("url".to_owned(), json!(trimmed_str(obj.get("url"))));
    out.insert("handle".to_owned(), json!(clean(obj.get("handle"), "")));
    if !channel_id.is_empty() {
        out.insert("channelId".to_owned(), json!(channel_id));
    }
    if avatar_ok {
        out.insert("avatarUrl".to_owned(), json!(avatar));
    }
    out.insert(
        "addedAt".to_owned(),
        num_value(normalize_ts_ms(
            coalesce(obj.get("addedAt"), obj.get("updatedAt")),
            now,
        )),
    );
    Value::Object(out)
}

fn access_value(key: &str, obj: &Map<String, Value>, now: f64) -> Result<Value, String> {
    let rest = key.get(7..).unwrap_or_default();
    let (channel, ep) = rest.split_once(':').unwrap_or((rest, ""));
    let epoch = js_number(ep);
    let key_src = if truthy(obj.get("key")) {
        obj.get("key")
    } else {
        obj.get("epochKey")
    };
    let key_hex = js_trim(&string_or(key_src, "")).to_lowercase();
    if !is_hex64(&key_hex) {
        return Err("Subscriber access key must be 64 hex characters".to_owned());
    }
    if let Some(ch) = obj.get("channel")
        && js_trim(&js_string(ch)).to_lowercase() != channel
    {
        return Err("Access pass channel mismatch".to_owned());
    }
    if let Some(ep) = obj.get("epoch")
        && num(Some(ep)) != epoch
    {
        return Err("Access pass epoch mismatch".to_owned());
    }
    Ok(json!({
        "channel": channel,
        "epoch": num_value(epoch),
        "key": key_hex,
        "passUri": format_access_uri(channel, epoch as u64, &key_hex),
        "updatedAt": num_value(normalize_ts_ms(coalesce(obj.get("updatedAt"), obj.get("addedAt")), now)),
    }))
}

pub(crate) fn soulseek_value(obj: &Map<String, Value>, now: f64) -> Value {
    let mut out = Map::new();
    out.insert(
        "username".to_owned(),
        json!(js_trim(&clean(
            coalesce(obj.get("username"), obj.get("user")),
            ""
        ))),
    );
    if let Some(password) = obj.get("password").and_then(Value::as_str)
        && !password.is_empty()
    {
        out.insert("password".to_owned(), json!(password));
    }
    out.insert("server".to_owned(), json!(trimmed_str(obj.get("server"))));
    out.insert(
        "sharePublicMusic".to_owned(),
        json!(truthy(coalesce(
            obj.get("sharePublicMusic"),
            obj.get("share")
        ))),
    );
    out.insert(
        "updatedAt".to_owned(),
        num_value(normalize_ts_ms(obj.get("updatedAt"), now)),
    );
    Value::Object(out)
}

pub(crate) fn shelf_value(key_peer: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let peer = clean(obj.get("peer"), key_peer);
    let peer = match js_trim(&peer) {
        "" => key_peer.to_owned(),
        trimmed => trimmed.to_owned(),
    };
    let label = clean(obj.get("label"), &peer);
    let mut out = Map::new();
    out.insert("peer".to_owned(), json!(peer));
    out.insert("label".to_owned(), json!(label));
    out.insert(
        "visitedAt".to_owned(),
        num_value(normalize_ts_ms(
            coalesce(obj.get("visitedAt"), obj.get("updatedAt")),
            now,
        )),
    );
    for field in ["trackCount", "folderCount"] {
        if let Some(v) = obj.get(field).filter(|v| !v.is_null()) {
            let n = num(Some(v));
            if n.is_finite() && n >= 0.0 {
                out.insert(field.to_owned(), num_value(n.floor()));
            }
        }
    }
    Value::Object(out)
}

/// `uniqueFiltered`: each string item mapped, kept when it passes, first occurrence only.
fn unique_strings(
    raw: Option<&Value>,
    map: impl Fn(&str) -> String,
    keep: impl Fn(&str) -> bool,
) -> Vec<String> {
    let mut seen = HashSet::new();
    raw.and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let s = item.as_str().map(&map).unwrap_or_default();
            (!s.is_empty() && keep(&s) && seen.insert(s.clone())).then_some(s)
        })
        .collect()
}

pub(crate) fn network_prefs_value(obj: &Map<String, Value>, now: f64) -> Value {
    json!({
        "privateRouting": truthy(obj.get("privateRouting")),
        "relayThrough": unique_strings(obj.get("relayThrough"), |s| js_trim(s).to_lowercase(), is_hex64),
        "bootstrap": unique_strings(obj.get("bootstrap"), |s| js_trim(s).to_owned(), is_bootstrap_node),
        "updatedAt": num_value(normalize_ts_ms(obj.get("updatedAt"), now)),
    })
}

/// `canonicalizeLibraryKey` (`src/account-library.js`): one record per Liked Songs item (`like:<song id>`, the id
/// as given) and per followed artist (`artist:<id>`, the id lowercased with its whitespace runs folded).
fn library_key<'a>(
    lower: &str,
    after: impl Fn(usize) -> &'a str,
) -> Option<Result<String, String>> {
    for (prefix, name) in [("like:", "like"), ("artist:", "artist")] {
        if !lower.starts_with(prefix) {
            continue;
        }
        let id = js_trim(after(prefix.len()));
        let id = if name == "artist" {
            fold_whitespace(&id.to_lowercase())
        } else {
            id.to_owned()
        };
        if id.is_empty() {
            return Some(Err(format!("Account {name} key requires an id")));
        }
        return Some(Ok(format!("{prefix}{id}")));
    }
    None
}

/// `s.replace(/\s+/g, ' ').trim()`.
pub(crate) fn fold_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut space = false;
    for c in s.chars() {
        if is_js_space(c) {
            space = true;
        } else {
            if space && !out.is_empty() {
                out.push(' ');
            }
            space = false;
            out.push(c);
        }
    }
    out
}

/// `cleanField`: a string's first 300 UTF-16 units, trimmed; anything else is empty.
fn clean_field(value: Option<&Value>) -> String {
    match value {
        Some(v @ Value::String(_)) => js_trim(&clean(Some(v), "")).to_owned(),
        _ => String::new(),
    }
}

/// `httpUrl`: a trimmed `http(s)://` URL, else empty.
pub(crate) fn http_url(value: Option<&Value>) -> &str {
    let url = trimmed_str(value);
    let scheme = url.get(..8).unwrap_or(url).to_ascii_lowercase();
    if scheme.starts_with("http://") || scheme.starts_with("https://") {
        url
    } else {
        ""
    }
}

/// `normalizeLikeValue`: a liked song's metadata, enough for every device to list it and find or stream a copy.
fn like_value(id: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let mut out = Map::new();
    out.insert("id".to_owned(), json!(id));
    for field in ["title", "artist", "album", "albumKey", "entryKey"] {
        out.insert(field.to_owned(), json!(clean_field(obj.get(field))));
    }
    out.insert("artUrl".to_owned(), json!(http_url(obj.get("artUrl"))));
    for field in ["albumBrowseId", "externalVideoId"] {
        out.insert(field.to_owned(), json!(clean_field(obj.get(field))));
    }
    let stream_source = clean_field(obj.get("externalStreamSource"));
    if !stream_source.is_empty() {
        out.insert("externalStreamSource".to_owned(), json!(stream_source));
    }
    let at = coalesce(
        coalesce(obj.get("likedAt"), obj.get("timestampMs")),
        obj.get("addedAt"),
    );
    out.insert("likedAt".to_owned(), num_value(normalize_ts_ms(at, now)));
    Value::Object(out)
}

/// `normalizeFollowedArtistValue`: its song list is a cache each device fetches again, so it never syncs.
fn followed_artist_value(id: &str, obj: &Map<String, Value>, now: f64) -> Value {
    json!({
        "id": id,
        "browseId": clean_field(obj.get("browseId")),
        "name": clean_field(obj.get("name")),
        "artUrl": http_url(obj.get("artUrl")),
        "followedAt": num_value(normalize_ts_ms(
            coalesce(obj.get("followedAt"), obj.get("favoritedAtMs")),
            now,
        )),
    })
}

fn device_value(writer: &str, obj: &Map<String, Value>, now: f64) -> Value {
    let acc = trimmed_str(obj.get("accountWriterKey")).to_lowercase();
    let mut out = Map::new();
    out.insert("key".to_owned(), json!(writer));
    out.insert("name".to_owned(), json!(clean(obj.get("name"), "")));
    if is_hex64(&acc) {
        out.insert("accountWriterKey".to_owned(), json!(acc));
    }
    out.insert(
        "updatedAt".to_owned(),
        num_value(normalize_ts_ms(obj.get("updatedAt"), now)),
    );
    Value::Object(out)
}
