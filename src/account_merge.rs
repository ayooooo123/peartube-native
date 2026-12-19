//! `accountMergePlan` from the app's `src/account-sync.js`, with the plans of `src/account-discover.js` and
//! `src/account-library.js`: what one device changes so its own copy matches the account. The device sends its
//! local snapshot; the plan says what to add, update, drop, apply and upload. Lists the app orders with
//! `localeCompare` are ordered by UTF-16 code unit here, as the app's library lists are (see
//! `docs/port-notes-account-merge.md`). The cases both engines must agree on are
//! `fixtures/account-merge-reference.json`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::account_sync::{
    canonicalize_account_key, canonicalize_account_write, clean, coalesce, fold_whitespace,
    http_url, music_value, network_prefs_value, normalize_tombstone, normalize_ts_ms, num_value,
    shelf_value, soulseek_value, source_value, string_or, trimmed_str, truthy, watch_value,
};
use crate::app_settings::js_string;
use crate::node::account::AccountState;
use crate::protocol::{is_hex64, js_trim};

/// The app keeps this many visited shelves.
const MAX_VISITED_SHELVES: usize = 30;

/// `accountMergePlan()` reply.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountMergePlan {
    pub sources: SourcesPlan,
    pub meta_sources: Vec<Value>,
    pub watch_history: WatchHistoryPlan,
    pub music_state: MusicStatePlan,
    pub discover_creators: DiscoverCreatorsPlan,
    pub access_keys: AccessKeysPlan,
    pub soulseek: SoulseekPlan,
    pub visited_shelves: VisitedShelvesPlan,
    pub network_prefs: NetworkPrefsPlan,
    pub external_config: Option<Value>,
    pub album_art: Map<String, Value>,
    pub liked_songs: LibraryPlan,
    pub followed_artists: LibraryPlan,
}

/// Followed channels: `add` and `updateAlias` items, `remove` channel keys.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SourcesPlan {
    pub add: Vec<Value>,
    pub update_alias: Vec<Value>,
    pub remove: Vec<String>,
}

/// Watch history: records to `put`, entry keys to `remove`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct WatchHistoryPlan {
    pub put: Vec<Value>,
    pub remove: Vec<String>,
}

/// The music player state to `apply`, or `deferred` while this device plays.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct MusicStatePlan {
    pub apply: Option<Value>,
    pub deferred: bool,
}

/// Discover creators to `follow` and to `remove`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct DiscoverCreatorsPlan {
    pub follow: Vec<Value>,
    pub remove: Vec<Value>,
}

/// Access passes to `add`, pass ids (`<channel>:<epoch>`) to `remove`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct AccessKeysPlan {
    pub add: Vec<Value>,
    pub remove: Vec<String>,
}

/// The Soulseek config to `apply`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SoulseekPlan {
    pub apply: Option<Value>,
}

/// The merged visited shelves, and whether they differ from this device's.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct VisitedShelvesPlan {
    pub list: Vec<Value>,
    pub changed: bool,
}

/// The network prefs to `apply`, and whether the node restarts for them.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPrefsPlan {
    pub apply: Option<Value>,
    pub restart_needed: bool,
}

/// One library collection: account records to `put`, ids to `remove`, ids only this device holds to `upload`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct LibraryPlan {
    pub put: Vec<Value>,
    pub remove: Vec<String>,
    pub upload: Vec<String>,
}

/// `LIBRARY_SETS`: one account record per item, under `<prefix><id>`.
struct LibrarySet {
    name: &'static str,
    prefix: &'static str,
    at: &'static str,
    id: fn(&str) -> String,
}

/// A song id is a stable id the apps derive and keeps its case.
fn song_id(raw: &str) -> String {
    js_trim(raw).to_owned()
}

/// An artist id is the artist's name: case and spacing fold.
fn artist_id(raw: &str) -> String {
    fold_whitespace(&raw.to_lowercase())
}

const LIKED_SONGS: LibrarySet = LibrarySet {
    name: "likedSongs",
    prefix: "like:",
    at: "likedAt",
    id: song_id,
};

const FOLLOWED_ARTISTS: LibrarySet = LibrarySet {
    name: "followedArtists",
    prefix: "artist:",
    at: "followedAt",
    id: artist_id,
};

/// `accountMergePlan`: `local` is the device's snapshot (anything but an object reads as empty), `remote` the
/// account's grouped state.
pub fn account_merge_plan(local: &Value, remote: &AccountState) -> AccountMergePlan {
    let empty = Map::new();
    let local = local.as_object().unwrap_or(&empty);
    let tombstones = normalize_tombstones(&remote.tombstones);
    AccountMergePlan {
        sources: plan_sources(local, remote, &tombstones),
        meta_sources: remote.meta_sources.clone(),
        watch_history: plan_watch_history(local, remote, &tombstones),
        music_state: plan_music_state(local, remote, &tombstones),
        discover_creators: plan_discover_creators(local, remote, &tombstones),
        access_keys: plan_access_keys(local, remote, &tombstones),
        soulseek: plan_soulseek(local, remote, &tombstones),
        visited_shelves: plan_visited_shelves(local, remote, &tombstones),
        network_prefs: plan_network_prefs(local, remote, &tombstones),
        external_config: remote.external_config.clone().filter(Value::is_object),
        album_art: remote.album_art.clone(),
        liked_songs: plan_library_set(
            &LIKED_SONGS,
            local.get(LIKED_SONGS.name),
            &remote.liked_songs,
            &tombstones,
        ),
        followed_artists: plan_library_set(
            &FOLLOWED_ARTISTS,
            local.get(FOLLOWED_ARTISTS.name),
            &remote.followed_artists,
            &tombstones,
        ),
    }
}

/// `normalizeTombstones`: each tombstone under its canonical key, a key the app refuses dropped.
pub(crate) fn normalize_tombstones(tombstones: &Map<String, Value>) -> Map<String, Value> {
    tombstones
        .iter()
        .filter_map(|(key, t)| Some((canonicalize_account_key(key).ok()?, normalize_tombstone(t))))
        .collect()
}

/// Strings in UTF-16 code unit order, as the app's `<` compares them.
fn by_units(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// A number field of a value the canonicaliser wrote.
fn field(value: &Value, name: &str) -> f64 {
    value.get(name).and_then(Value::as_f64).unwrap_or(0.0)
}

/// A string field of a value, or `""`.
fn text<'a>(value: &'a Value, name: &str) -> &'a str {
    value.get(name).and_then(Value::as_str).unwrap_or_default()
}

/// `a || b`.
fn or<'a>(a: Option<&'a Value>, b: Option<&'a Value>) -> Option<&'a Value> {
    if truthy(a) { a } else { b }
}

/// `String(value || '').trim().toLowerCase()`.
fn lower_text(value: Option<&Value>) -> String {
    js_trim(&string_or(value, "")).to_lowercase()
}

fn items(value: Option<&Value>) -> &[Value] {
    value
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn object(value: &Value) -> &Map<String, Value> {
    static EMPTY: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);
    value.as_object().unwrap_or(&EMPTY)
}

/// The tombstone's time, `0` for none.
fn tomb_ts(tombstones: &Map<String, Value>, key: &str) -> Option<f64> {
    tombstones.get(key).map(|t| field(t, "ts"))
}

fn plan_sources(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> SourcesPlan {
    let own = lower_text(local.get("ownChannel"));
    let tracker = lower_text(local.get("trackerKey"));
    let skip = |k: &str| !is_hex64(k) || k == own || k == tracker;
    let mut local_aliases = HashMap::new();
    for src in items(local.get("sources")) {
        let k = lower_text(src.get("key"));
        if !skip(&k) {
            local_aliases.insert(k, clean(src.get("alias"), ""));
        }
    }
    let mut remote_map = HashMap::new();
    for src in &remote.sources {
        let k = lower_text(src.get("key"));
        if !skip(&k) {
            let value = source_value(&k, object(src), 0.0);
            remote_map.insert(k, value);
        }
    }
    let mut plan = SourcesPlan::default();
    for (k, r) in &remote_map {
        let alias = text(r, "alias");
        match local_aliases.get(k) {
            None => plan
                .add
                .push(json!({ "key": k, "kind": r["kind"], "alias": alias })),
            Some(cur) if !alias.is_empty() && alias != cur.as_str() => {
                plan.update_alias.push(json!({ "key": k, "alias": alias }));
            }
            Some(_) => {}
        }
    }
    plan.remove = local_aliases
        .into_keys()
        .filter(|k| !remote_map.contains_key(k) && tombstones.contains_key(&format!("source:{k}")))
        .collect();
    plan.add
        .sort_by(|a, b| by_units(text(a, "key"), text(b, "key")));
    plan.update_alias
        .sort_by(|a, b| by_units(text(a, "key"), text(b, "key")));
    plan.remove.sort_by(|a, b| by_units(a, b));
    plan
}

/// `collectLocalWatchMap`: entry key to the time this device last watched it.
fn local_watch_times(raw: Option<&Value>) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    let mut add = |map_key: &str, item: &Value| {
        let picked = or(item.get("entryKey"), item.get("key"));
        let entry_key = if truthy(picked) {
            picked.map(js_string).unwrap_or_default()
        } else {
            map_key.to_owned()
        };
        let entry_key = js_trim(&entry_key);
        if !entry_key.is_empty() {
            out.insert(
                entry_key.to_owned(),
                normalize_ts_ms(item.get("updatedAt"), 0.0),
            );
        }
    };
    match raw {
        Some(Value::Array(list)) => {
            for item in list {
                let key = string_or(
                    or(or(item.get("entryKey"), item.get("key")), item.get("id")),
                    "",
                );
                add(js_trim(&key), item);
            }
        }
        Some(Value::Object(map)) => {
            for (key, item) in map {
                add(key, item);
            }
        }
        _ => {}
    }
    out
}

fn plan_watch_history(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> WatchHistoryPlan {
    let local_times = local_watch_times(local.get("watchHistory"));
    let mut remote_map = HashMap::new();
    for (raw_key, raw) in &remote.watch_history {
        let picked = raw.get("key").filter(|v| truthy(Some(v)));
        let entry_key = js_trim(&picked.map_or_else(|| raw_key.clone(), js_string)).to_owned();
        if !entry_key.is_empty() {
            let value = watch_value(&entry_key, object(raw), 0.0);
            remote_map.insert(entry_key, value);
        }
    }
    let mut plan = WatchHistoryPlan::default();
    for (entry_key, r) in &remote_map {
        let updated = field(r, "updatedAt");
        if tomb_ts(tombstones, &format!("watch:{entry_key}")).is_some_and(|ts| ts > updated) {
            continue;
        }
        if local_times.get(entry_key).is_none_or(|&cur| updated > cur) {
            let mut item = Map::new();
            item.insert("entryKey".to_owned(), json!(entry_key));
            item.extend(object(r).clone());
            plan.put.push(Value::Object(item));
        }
    }
    for (key, tomb) in tombstones {
        let Some(entry_key) = key.strip_prefix("watch:") else {
            continue;
        };
        if remote_map.contains_key(entry_key) {
            continue;
        }
        let ts = field(tomb, "ts");
        if let Some(&cur) = local_times.get(entry_key)
            && (ts == 0.0 || cur == 0.0 || ts >= cur)
        {
            plan.remove.push(entry_key.to_owned());
        }
    }
    plan.put
        .sort_by(|a, b| by_units(text(a, "entryKey"), text(b, "entryKey")));
    plan.remove.sort_by(|a, b| by_units(a, b));
    plan
}

fn plan_music_state(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> MusicStatePlan {
    let Some(raw) = remote.music_state.as_ref().filter(|v| truthy(Some(v))) else {
        return MusicStatePlan::default();
    };
    let rem = music_value(object(raw), 0.0);
    let updated = field(&rem, "updatedAt");
    if tomb_ts(tombstones, "music:state").is_some_and(|ts| ts > updated) {
        return MusicStatePlan::default();
    }
    let local_state = local.get("musicState").and_then(|m| m.get("updatedAt"));
    let local_updated = normalize_ts_ms(coalesce(local_state, local.get("musicUpdatedAt")), 0.0);
    if updated <= local_updated {
        return MusicStatePlan::default();
    }
    if local.get("musicPlaying") == Some(&Value::Bool(true)) {
        return MusicStatePlan {
            apply: None,
            deferred: true,
        };
    }
    MusicStatePlan {
        apply: Some(rem),
        deferred: false,
    }
}

/// `stripDiscoverSourcePrefix`: `youtube:UC1` under source `youtube` is `UC1`.
fn strip_source_prefix(source: &str, id: &str) -> String {
    if source.is_empty() || id.is_empty() {
        return id.to_owned();
    }
    let prefix = format!("{source}:");
    if !id.to_lowercase().starts_with(&prefix) {
        return id.to_owned();
    }
    let units: Vec<u16> = id
        .encode_utf16()
        .skip(prefix.encode_utf16().count())
        .collect();
    js_trim(&String::from_utf16_lossy(&units)).to_owned()
}

/// `indexLocalDiscover`: the device's creators by key, by id and by lowercase URL.
#[derive(Default)]
struct LocalDiscover<'a> {
    by_key: HashMap<String, &'a Value>,
    by_id: HashMap<String, &'a Value>,
    by_url: HashMap<String, &'a Value>,
}

impl<'a> LocalDiscover<'a> {
    fn new(creators: &'a [Value]) -> Self {
        let mut idx = Self::default();
        for raw in creators {
            let src = lower_text(raw.get("source"));
            let id = js_trim(&string_or(raw.get("id"), "")).to_owned();
            let stripped = strip_source_prefix(&src, &id);
            let channel_id = js_trim(&string_or(raw.get("channelId"), "")).to_owned();
            let url = trimmed_str(raw.get("url"));
            for k in [&id, &stripped, &channel_id] {
                if !src.is_empty() && !k.is_empty() {
                    idx.by_key.insert(format!("discover:{src}:{k}"), raw);
                }
            }
            for k in [id, stripped, channel_id] {
                if !k.is_empty() {
                    idx.by_id.insert(k, raw);
                }
            }
            if !url.is_empty() {
                idx.by_url.insert(url.to_lowercase(), raw);
            }
        }
        idx
    }
}

fn plan_discover_creators(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> DiscoverCreatorsPlan {
    let idx = LocalDiscover::new(items(local.get("discoverCreators")));
    let mut plan = DiscoverCreatorsPlan::default();
    let mut seen_keys = HashSet::new();
    let mut seen_urls = HashSet::new();
    let mut remote_keys = HashSet::new();
    for raw in &remote.discover_creators {
        let source = lower_text(raw.get("source"));
        let id = js_trim(&string_or(raw.get("id"), "")).to_owned();
        let stripped = strip_source_prefix(&source, &id);
        let channel_id = trimmed_str(raw.get("channelId"));
        let avatar = http_url(raw.get("avatarUrl"));
        let url = trimmed_str(raw.get("url"));
        let d_key = if source.is_empty() || id.is_empty() {
            String::new()
        } else {
            format!("discover:{source}:{id}")
        };
        let canon_id = if channel_id.is_empty() {
            stripped.as_str()
        } else {
            channel_id
        };
        let canon_key = if source.is_empty() || canon_id.is_empty() {
            d_key.clone()
        } else {
            format!("discover:{source}:{canon_id}")
        };
        let url_lower = url.to_lowercase();
        if !d_key.is_empty() {
            remote_keys.insert(d_key.clone());
        }
        if !canon_key.is_empty() {
            remote_keys.insert(canon_key.clone());
        }
        if url.is_empty() && d_key.is_empty() {
            continue;
        }
        let has = |map: &HashMap<String, &Value>, k: &str| !k.is_empty() && map.contains_key(k);
        let has_local = has(&idx.by_key, &d_key)
            || has(&idx.by_key, &canon_key)
            || has(&idx.by_id, &id)
            || has(&idx.by_id, &stripped)
            || has(&idx.by_id, channel_id)
            || has(&idx.by_url, &url_lower);
        if has_local
            || (!canon_key.is_empty() && seen_keys.contains(&canon_key))
            || (!url_lower.is_empty() && seen_urls.contains(&url_lower))
        {
            continue;
        }
        for k in [d_key, canon_key] {
            if !k.is_empty() {
                seen_keys.insert(k);
            }
        }
        if !url_lower.is_empty() {
            seen_urls.insert(url_lower);
        }
        let mut item = Map::new();
        item.insert("source".to_owned(), json!(source));
        item.insert("id".to_owned(), json!(id));
        item.insert("name".to_owned(), json!(clean(raw.get("name"), "")));
        item.insert("url".to_owned(), json!(url));
        item.insert("handle".to_owned(), json!(clean(raw.get("handle"), "")));
        if !channel_id.is_empty() {
            item.insert("channelId".to_owned(), json!(channel_id));
        }
        if !avatar.is_empty() {
            item.insert("avatarUrl".to_owned(), json!(avatar));
        }
        let added = coalesce(raw.get("addedAt"), raw.get("updatedAt"));
        item.insert("addedAt".to_owned(), num_value(normalize_ts_ms(added, 0.0)));
        plan.follow.push(Value::Object(item));
    }
    let mut seen_remove = HashSet::new();
    for key in tombstones.keys() {
        let Some(rest) = key.strip_prefix("discover:") else {
            continue;
        };
        if remote_keys.contains(key) || seen_remove.contains(key) {
            continue;
        }
        let (src, id) = match rest.find(':') {
            Some(sep) if sep > 0 => (&rest[..sep], &rest[sep + 1..]),
            _ => ("", ""),
        };
        let stripped = strip_source_prefix(src, id);
        let by_stripped_key = || {
            (!src.is_empty() && !stripped.is_empty())
                .then(|| idx.by_key.get(&format!("discover:{src}:{stripped}")))
                .flatten()
        };
        let by_id = |k: &str| (!k.is_empty()).then(|| idx.by_id.get(k)).flatten();
        let Some(matched) = idx
            .by_key
            .get(key)
            .or_else(by_stripped_key)
            .or_else(|| by_id(id))
            .or_else(|| by_id(&stripped))
        else {
            continue;
        };
        seen_remove.insert(key.clone());
        plan.remove.push(json!({
            "key": key,
            "source": js_trim(&string_or(matched.get("source"), src)).to_lowercase(),
            "id": js_trim(&string_or(matched.get("id"), id)),
            "url": trimmed_str(matched.get("url")),
        }));
    }
    plan
}

fn plan_access_keys(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> AccessKeysPlan {
    let applied: HashSet<String> = items(local.get("appliedAccessKeyIds"))
        .iter()
        .map(|id| lower_text(Some(id)))
        .filter(|id| !id.is_empty())
        .collect();
    let mut plan = AccessKeysPlan::default();
    let mut remote_ids = HashSet::new();
    for (raw_id, raw) in &remote.access_keys {
        let (channel, epoch) = (raw.get("channel"), raw.get("epoch"));
        let key = match (channel, epoch) {
            (Some(channel), Some(epoch)) if truthy(Some(channel)) && truthy(Some(epoch)) => {
                format!("access:{}:{}", js_string(channel), js_string(epoch))
            }
            _ => format!("access:{raw_id}"),
        };
        let Ok((_, value)) = canonicalize_account_write(&key, raw, 0) else {
            continue;
        };
        let id = format!(
            "{}:{}",
            text(&value, "channel"),
            value.get("epoch").map(js_string).unwrap_or_default()
        );
        remote_ids.insert(id.clone());
        if !applied.contains(&id) {
            let mut item = Map::new();
            item.insert("id".to_owned(), json!(id));
            item.extend(object(&value).clone());
            plan.add.push(Value::Object(item));
        }
    }
    for key in tombstones.keys() {
        let Some(rest) = key.strip_prefix("access:") else {
            continue;
        };
        let id = js_trim(rest).to_lowercase();
        if !remote_ids.contains(&id) && applied.contains(&id) {
            plan.remove.push(id);
        }
    }
    plan.add
        .sort_by(|a, b| by_units(text(a, "id"), text(b, "id")));
    plan.remove.sort_by(|a, b| by_units(a, b));
    plan
}

fn plan_soulseek(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> SoulseekPlan {
    let Some(raw) = remote.soulseek.as_ref().filter(|v| truthy(Some(v))) else {
        return SoulseekPlan::default();
    };
    let rem = soulseek_value(object(raw), 0.0);
    let username = text(&rem, "username");
    let updated = field(&rem, "updatedAt");
    if username.is_empty() || tomb_ts(tombstones, "soulseek:config").is_some_and(|ts| ts > updated)
    {
        return SoulseekPlan::default();
    }
    let loc = local.get("soulseek").unwrap_or(&Value::Null);
    let loc = object(loc);
    let loc_updated = normalize_ts_ms(loc.get("updatedAt"), 0.0);
    if loc_updated > 0.0 && updated > 0.0 && updated < loc_updated {
        return SoulseekPlan::default();
    }
    let loc_user = clean(coalesce(loc.get("username"), loc.get("user")), "");
    let loc_server = trimmed_str(loc.get("server"));
    let loc_share = truthy(coalesce(loc.get("sharePublicMusic"), loc.get("share")));
    let loc_pass = loc
        .get("password")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let loc_pass_set = truthy(loc.get("passwordSet")) || !loc_pass.is_empty();
    let rem_pass = text(&rem, "password");
    let pass_changed =
        !rem_pass.is_empty() && (!loc_pass_set || (!loc_pass.is_empty() && rem_pass != loc_pass));
    if username == js_trim(&loc_user)
        && text(&rem, "server") == loc_server
        && rem.get("sharePublicMusic") == Some(&Value::Bool(loc_share))
        && !pass_changed
    {
        return SoulseekPlan::default();
    }
    let keep_local_pass = rem_pass.is_empty() && !loc_pass.is_empty();
    let mut merged = rem;
    if keep_local_pass && let Some(map) = merged.as_object_mut() {
        map.insert("password".to_owned(), json!(loc_pass));
    }
    SoulseekPlan {
        apply: Some(merged),
    }
}

/// `mergeShelfEntry`: the newer visit wins; a count only one of the two knows is kept.
fn merge_shelf_entry(cur: Option<Value>, item: Value) -> Value {
    let Some(cur) = cur else {
        return item;
    };
    let carry = |mut into: Value, from: &Value| {
        for name in ["trackCount", "folderCount"] {
            if let (Some(map), Some(count)) = (into.as_object_mut(), from.get(name))
                && !map.contains_key(name)
            {
                map.insert(name.to_owned(), count.clone());
            }
        }
        into
    };
    let (item_at, cur_at) = (field(&item, "visitedAt"), field(&cur, "visitedAt"));
    if item_at > cur_at {
        carry(item, &cur)
    } else if item_at == cur_at {
        carry(cur, &item)
    } else {
        cur
    }
}

/// Most recent first, then by peer.
fn by_visit(a: &Value, b: &Value) -> Ordering {
    field(b, "visitedAt")
        .partial_cmp(&field(a, "visitedAt"))
        .unwrap_or(Ordering::Equal)
        .then_with(|| by_units(text(a, "peer"), text(b, "peer")))
}

fn shelves_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            ["peer", "label", "visitedAt", "trackCount", "folderCount"]
                .iter()
                .all(|name| x.get(name) == y.get(name))
        })
}

fn plan_visited_shelves(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> VisitedShelvesPlan {
    let mut tomb_peers = HashMap::new();
    for (key, t) in tombstones {
        if let Some(peer) = key.strip_prefix("shelf:") {
            tomb_peers.insert(js_trim(peer).to_lowercase(), field(t, "ts"));
        }
    }
    let shelf = |raw: &Value| {
        let peer = js_trim(&clean(raw.get("peer"), "")).to_owned();
        (!peer.is_empty()).then(|| (peer.to_lowercase(), shelf_value(&peer, object(raw), 0.0)))
    };
    let mut local_norm = Vec::new();
    let mut merged = HashMap::new();
    for (k, item) in items(local.get("visitedShelves")).iter().filter_map(shelf) {
        local_norm.push(item.clone());
        let at = field(&item, "visitedAt");
        let keep = tomb_peers
            .get(&k)
            .is_none_or(|&ts| at > 0.0 && ts > 0.0 && at > ts);
        if keep {
            merged.insert(k, item);
        }
    }
    local_norm.sort_by(by_visit);
    local_norm.truncate(MAX_VISITED_SHELVES);
    for (k, item) in remote.visited_shelves.iter().filter_map(shelf) {
        let next = merge_shelf_entry(merged.remove(&k), item);
        merged.insert(k, next);
    }
    let mut list: Vec<Value> = merged.into_values().collect();
    list.sort_by(by_visit);
    list.truncate(MAX_VISITED_SHELVES);
    let changed = !shelves_equal(&local_norm, &list);
    VisitedShelvesPlan { list, changed }
}

fn plan_network_prefs(
    local: &Map<String, Value>,
    remote: &AccountState,
    tombstones: &Map<String, Value>,
) -> NetworkPrefsPlan {
    let Some(raw) = remote.network_prefs.as_ref().filter(|v| truthy(Some(v))) else {
        return NetworkPrefsPlan::default();
    };
    let rem = network_prefs_value(object(raw), 0.0);
    let updated = field(&rem, "updatedAt");
    if tomb_ts(tombstones, "prefs:network").is_some_and(|ts| ts > updated) {
        return NetworkPrefsPlan::default();
    }
    let loc = network_prefs_value(
        object(local.get("networkPrefs").unwrap_or(&Value::Null)),
        0.0,
    );
    let loc_updated = field(&loc, "updatedAt");
    if loc_updated > 0.0 && updated > 0.0 && updated < loc_updated {
        return NetworkPrefsPlan::default();
    }
    let same = ["privateRouting", "relayThrough", "bootstrap"]
        .iter()
        .all(|name| rem.get(name) == loc.get(name));
    if same {
        return NetworkPrefsPlan::default();
    }
    NetworkPrefsPlan {
        apply: Some(rem),
        restart_needed: true,
    }
}

/// `planLibrarySet`: the account holds the latest put or delete of each item. `put`: account records this device
/// lacks or holds older; `remove`: items the account deleted after this device added them; `upload`: items only
/// this device holds, added before any delete.
fn plan_library_set(
    set: &LibrarySet,
    local_items: Option<&Value>,
    remote_items: &[Value],
    tombstones: &Map<String, Value>,
) -> LibraryPlan {
    let mut local = HashMap::new();
    for raw in items(local_items) {
        let id = raw
            .get("id")
            .and_then(Value::as_str)
            .map(set.id)
            .unwrap_or_default();
        if !id.is_empty() {
            local.insert(id, normalize_ts_ms(raw.get(set.at), 0.0));
        }
    }
    let mut plan = LibraryPlan::default();
    let mut remote = HashSet::new();
    for record in remote_items {
        let id = text(record, "id");
        if id.is_empty() || !remote.insert(id) {
            continue;
        }
        let newer = |&at: &f64| normalize_ts_ms(record.get(set.at), 0.0) > at;
        if local.get(id).is_none_or(newer) {
            plan.put.push(record.clone());
        }
    }
    for (id, at) in local {
        if remote.contains(id.as_str()) {
            continue;
        }
        let deleted =
            tomb_ts(tombstones, &format!("{}{id}", set.prefix)).is_some_and(|ts| at <= ts);
        if deleted {
            plan.remove.push(id);
        } else {
            plan.upload.push(id);
        }
    }
    plan.put
        .sort_by(|a, b| by_units(text(a, "id"), text(b, "id")));
    plan.remove.sort_by(|a, b| by_units(a, b));
    plan.upload.sort_by(|a, b| by_units(a, b));
    plan
}
