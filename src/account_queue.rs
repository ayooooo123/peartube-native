//! Rules for account writes that wait on this device until the account takes them, and for "Clear
//! history on all devices", ported from `src/account-queue.js` and `src/account-watch.js`. The app
//! runs the same cases (`fixtures/account-queue.json`).
//!
//! A clear is one record per clear, `watch-cleared:<at>` with the value `{ at, seen }`. The newest
//! time counts, so no clear can replace another. A watch row last watched at or before that time is
//! removed on every device. `seen` holds the times of the watch rows that the clearing device knew.
//! When `at` lies in the future, one of the two clocks is wrong and `at` cannot tell what was
//! watched after the clear. The device then removes the rows up to the newest time in `seen` that
//! is not in the future, and the rows with exactly a time in `seen`. That keeps too much rather
//! than too little. It stays with that answer, also when the wrong date comes.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{Map, Value, json};

use crate::app_settings::{js_number, js_string_or_empty};
use crate::protocol::{clean_text, is_hex64, js_trim, utf16_len};
use crate::vault::SealedPending;

const CLEAR_PREFIX: &str = "watch-cleared:";
const MAX_KEY_LEN: usize = 512;
const MAX_SEEN: usize = 500;
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
/// Clocks that differ by less than this count as right.
const CLOCK_SLACK_MS: u64 = 60_000;
/// 2026-12-01. Before this date a clock has not been set yet, as on a TV that just started: its
/// answer is not kept.
const CLOCK_SET_MS: u64 = 1_796_083_200_000;
/// A row this young was watched just now, whatever another device's clock says.
const FRESH_MS: u64 = 30_000;

/// One account write. `value` is `None` for a delete; `at` is the time the entry counts from.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AccountRow {
    pub key: String,
    pub value: Option<Value>,
    pub at: u64,
    /// When the row was sealed. Later rewrites of the file keep the sealed line.
    pub queued_at: u64,
    /// The line of the queue file, empty for a row that is not queued.
    pub line: String,
}

/// What history clears remove: rows up to `cleared_at`, and rows with a time in `times`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct WatchClear {
    pub cleared_at: u64,
    /// The newest clear whose own time counts.
    pub right_at: u64,
    pub times: Vec<u64>,
    /// The time of each other clear, and when this device first saw it.
    pub first_seen: BTreeMap<u64, u64>,
}

impl WatchClear {
    pub fn removes(&self, at: u64) -> bool {
        (self.cleared_at > 0 && at <= self.cleared_at) || self.times.contains(&at)
    }
}

/// The rows that still wait, the lines that need not wait any more, and what the clears remove.
#[derive(Debug, Default)]
pub(crate) struct WaitingRows {
    pub rows: Vec<AccountRow>,
    pub gone: Vec<String>,
    pub clear: WatchClear,
    pub clear_waiting: bool,
}

fn number(value: Option<&Value>) -> f64 {
    match value {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(s)) => js_number(s),
        Some(Value::Bool(b)) => f64::from(u8::from(*b)),
        Some(Value::Null) => 0.0,
        _ => f64::NAN,
    }
}

/// `normalizeTsMs`: a time in ms; a time in seconds is converted.
fn time_ms(value: Option<&Value>, fallback: u64) -> u64 {
    let n = number(value);
    if !n.is_finite() || n <= 0.0 {
        fallback
    } else if (1e9..1e11).contains(&n) {
        (n * 1000.0) as u64
    } else {
        n as u64
    }
}

/// `value[a] ?? value[b]`.
fn either<'a>(value: &'a Map<String, Value>, a: &str, b: &str) -> Option<&'a Value> {
    value
        .get(a)
        .filter(|found| !found.is_null())
        .or_else(|| value.get(b))
}

/// The time in a clear key, or 0 for any other key.
pub(crate) fn watch_clear_time(key: &str) -> u64 {
    key.strip_prefix(CLEAR_PREFIX)
        .map(js_number)
        .filter(|at| at.fract() == 0.0 && *at > 0.0 && *at <= MAX_SAFE_INTEGER as f64)
        .map_or(0, |at| at as u64)
}

/// `canonicalizeAccountKey`: one spelling per entry, so that one entry has one waiting row.
pub(crate) fn canonical_key(logical_key: &str) -> Result<String, String> {
    let trimmed = js_trim(logical_key);
    if trimmed.is_empty() || utf16_len(trimmed) > MAX_KEY_LEN {
        return Err("Invalid logical account key".to_owned());
    }
    let lower = trimmed.to_lowercase();
    // The part after `prefix`, in the case of the caller.
    let rest = |prefix: &str| {
        trimmed
            .get(..prefix.len())
            .filter(|head| head.eq_ignore_ascii_case(prefix))
            .map(|_| js_trim(&trimmed[prefix.len()..]))
    };
    if matches!(
        lower.as_str(),
        "music:state" | "soulseek:config" | "prefs:network"
    ) {
        return Ok(lower);
    }
    if let Some(channel) = rest("source:").map(str::to_lowercase) {
        return is_hex64(&channel)
            .then(|| format!("source:{channel}"))
            .ok_or_else(|| "Account source key must be 64 hex characters".to_owned());
    }
    if let Some(entry_key) = rest("watch:") {
        return (!entry_key.is_empty())
            .then(|| format!("watch:{entry_key}"))
            .ok_or_else(|| "Account watch key requires an entryKey".to_owned());
    }
    if lower.starts_with(CLEAR_PREFIX) {
        let at = watch_clear_time(&lower);
        return (at > 0)
            .then(|| format!("{CLEAR_PREFIX}{at}"))
            .ok_or_else(|| "Account clear key must be watch-cleared:<ms>".to_owned());
    }
    if let Some(rest) = rest("discover:") {
        return rest
            .split_once(':')
            .map(|(source, id)| (js_trim(source).to_lowercase(), js_trim(id)))
            .filter(|(source, id)| !source.is_empty() && !id.is_empty())
            .map(|(source, id)| format!("discover:{source}:{id}"))
            .ok_or_else(|| "Account discover key must be discover:<source>:<id>".to_owned());
    }
    if let Some(rest) = rest("access:") {
        let lower = rest.to_lowercase();
        return lower
            .split_once(':')
            .map(|(channel, epoch)| (js_trim(channel), js_number(epoch)))
            .filter(|(channel, epoch)| {
                is_hex64(channel)
                    && epoch.fract() == 0.0
                    && (1.0..=MAX_SAFE_INTEGER as f64).contains(epoch)
            })
            .map(|(channel, epoch)| format!("access:{channel}:{}", epoch as u64))
            .ok_or_else(|| "Account access key must be access:<64hex>:<epoch>".to_owned());
    }
    if let Some(peer) = rest("shelf:") {
        return (!peer.is_empty())
            .then(|| format!("shelf:{peer}"))
            .ok_or_else(|| "Account shelf key requires a peer".to_owned());
    }
    if let Some(writer) = rest("device:").map(str::to_lowercase) {
        return is_hex64(&writer)
            .then(|| format!("device:{writer}"))
            .ok_or_else(|| "Account device key must be 64 hex characters".to_owned());
    }
    Ok(trimmed.to_owned())
}

fn watch_value(entry_key: &str, value: &Map<String, Value>, now: u64) -> Value {
    let count = |value: Option<&Value>| {
        let n = number(value);
        if n.is_finite() && n >= 0.0 {
            n as u64
        } else {
            0
        }
    };
    let duration = count(value.get("durationMs"));
    let position = count(either(value, "positionMs", "posMs"));
    json!({
        "key": entry_key,
        "id": clean_text(Some(&js_string_or_empty(value.get("id"))), entry_key),
        "positionMs": if duration > 0 { position.min(duration) } else { position },
        "durationMs": duration,
        "updatedAt": time_ms(value.get("updatedAt"), now),
    })
}

/// `normalizeWatchClear`. A clear without `seen` was made while the vault was locked; the first
/// unlock adds it.
pub(crate) fn watch_clear_value(at: u64, seen: Option<BTreeSet<u64>>) -> Value {
    match seen {
        None => json!({ "at": at }),
        Some(seen) => {
            let newest: Vec<u64> = seen
                .into_iter()
                .rev()
                .filter(|time| (1..=at).contains(time))
                .take(MAX_SEEN)
                .collect();
            json!({ "at": at, "seen": newest })
        }
    }
}

/// The times in the `seen` list of a clear's value, or `None` when it has no list.
pub(crate) fn seen_times(value: &Value) -> Option<BTreeSet<u64>> {
    let seen = value.get("seen")?.as_array()?;
    Some(seen.iter().filter_map(Value::as_u64).collect())
}

/// `canonicalizeAccountWrite` for the entries whose time and merge depend on it. Other values stay
/// as they came.
pub(crate) fn canonical_write(
    logical_key: &str,
    value: Value,
    now: u64,
) -> Result<(String, Value), String> {
    let key = canonical_key(logical_key)?;
    let value = if let Some(entry_key) = key.strip_prefix("watch:") {
        watch_value(entry_key, value.as_object().unwrap_or(&Map::new()), now)
    } else {
        match watch_clear_time(&key) {
            0 => value,
            at => watch_clear_value(at, seen_times(&value)),
        }
    };
    Ok((key, value))
}

fn time_field(key: &str) -> &'static str {
    if key.starts_with("source:") || key.starts_with("discover:") {
        "addedAt"
    } else if key.starts_with("shelf:") {
        "visitedAt"
    } else {
        "updatedAt"
    }
}

/// When the person made the entry, not when a device sent it. `ts` is for deletes and for values
/// without a time.
pub(crate) fn entry_time(key: &str, value: Option<&Value>, ts: u64) -> u64 {
    let ts = time_ms(Some(&json!(ts)), 0);
    let Some(value) = value else {
        return ts;
    };
    match watch_clear_time(key) {
        0 => time_ms(value.get(time_field(key)), ts),
        at => at,
    }
}

/// The time for a write made on this device now. `floor` is the newest time already known for the
/// key; when a clock that is ahead wrote it, a write made just now still comes after it. A row that
/// is older than that keeps its own time.
pub(crate) fn stamp_time(at: u64, deleted: bool, floor: u64, now: u64) -> u64 {
    if deleted {
        at.max(floor + 1)
    } else if floor >= at && floor >= now && at + FRESH_MS >= now {
        floor + 1
    } else {
        at
    }
}

impl AccountRow {
    /// Whether this write replaces the entry the account holds: the newest entry counts. An edit can
    /// keep its time (a new name for a channel followed long ago), so at the same time another value
    /// is written. A delete stays, and so does a clear.
    pub fn replaces(&self, held_at: u64, held: Option<&Value>) -> bool {
        if self.at != held_at {
            return self.at > held_at;
        }
        let (Some(value), Some(held)) = (&self.value, held) else {
            return false;
        };
        self.clear_time() == 0
            && canonical_write(&self.key, held.clone(), held_at)
                .is_ok_and(|(_, held)| held != *value)
    }

    /// What this waiting row writes over the entry the account holds, or `None` for nothing. A time
    /// in the future comes from a clock that is ahead, so it does not show that the entry is newer:
    /// a row that was queued when it was made takes the time after it. An old copy was queued long
    /// after its own time, and keeps that.
    pub fn to_send(&self, held_at: u64, held: Option<&Value>, now: u64) -> Option<AccountRow> {
        let mut row = self.clone();
        let made_when_queued = self.queued_at.abs_diff(self.at) <= FRESH_MS;
        if made_when_queued && held_at > now && held_at >= self.at && self.clear_time() == 0 {
            if self.value.is_none() && held.is_none() {
                return None;
            }
            // At the time of the entry only another value counts.
            row.set_time(held_at);
            if row.value.is_some() && held.is_some() && !row.replaces(held_at, held) {
                return None;
            }
            row.set_time(held_at + 1);
            return Some(row);
        }
        row.replaces(held_at, held).then_some(row)
    }

    pub fn is_watch(&self) -> bool {
        self.key.starts_with("watch:")
    }

    /// The time of this clear, or 0 for any other write.
    pub fn clear_time(&self) -> u64 {
        self.value
            .as_ref()
            .map_or(0, |_| watch_clear_time(&self.key))
    }

    /// Moves the entry to a later time.
    pub fn set_time(&mut self, at: u64) {
        self.at = at;
        if watch_clear_time(&self.key) == 0
            && let Some(Value::Object(value)) = &mut self.value
        {
            value.insert(time_field(&self.key).to_owned(), json!(at));
        }
    }

    /// The record that waits in the queue.
    pub fn record(&self) -> Value {
        match &self.value {
            Some(value) => json!({ "type": "put", "key": self.key, "value": value }),
            None => json!({ "type": "del", "key": self.key, "ts": self.at }),
        }
    }
}

/// The account write in one queue item, or `None` when this build cannot read it: `record.type`
/// names its format, and a type this build does not know stays in the queue for a build that does.
pub(crate) fn pending_write(item: &Value) -> Option<AccountRow> {
    let record = item.get("record")?.as_object()?;
    let text = |name: &str| {
        record
            .get(name)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    let ts = time_ms(item.get("ts"), 0);
    let (key, value) = match text("type")? {
        "put" => (
            text("key")?.to_owned(),
            record.get("value").cloned().unwrap_or(Value::Null),
        ),
        "visitedShelf" => (text("key")?.to_owned(), Value::Object(record.clone())),
        "watchProgress" | "history" => {
            let entry_key = text("entryKey")
                .or_else(|| text("key"))
                .or_else(|| text("id"))?;
            (format!("watch:{entry_key}"), Value::Object(record.clone()))
        }
        "del" => {
            return Some(AccountRow {
                key: canonical_key(text("key")?).ok()?,
                value: None,
                at: time_ms(record.get("ts"), ts),
                queued_at: ts,
                line: String::new(),
            });
        }
        _ => return None,
    };
    let (key, value) = canonical_write(&key, value, ts).ok()?;
    let at = entry_time(&key, Some(&value), ts);
    Some(AccountRow {
        key,
        value: Some(value),
        at,
        queued_at: ts,
        line: String::new(),
    })
}

/// One row per key, the newest by entry time, and the lines it replaces. Of two rows with one time,
/// the later in the queue counts.
pub(crate) fn newest_per_key(items: &[SealedPending]) -> (Vec<AccountRow>, Vec<String>) {
    let mut rows: Vec<Option<AccountRow>> = Vec::new();
    let mut newest: HashMap<String, usize> = HashMap::new();
    let mut replaced = Vec::new();
    for SealedPending { line, item } in items {
        let Some(mut row) = pending_write(item) else {
            continue;
        };
        row.line.clone_from(line);
        if let Some(&index) = newest.get(&row.key) {
            if rows[index].as_ref().is_some_and(|cur| cur.at > row.at) {
                replaced.push(row.line);
                continue;
            }
            replaced.extend(rows[index].take().map(|cur| cur.line));
        }
        newest.insert(row.key.clone(), rows.len());
        rows.push(Some(row));
    }
    (rows.into_iter().flatten().collect(), replaced)
}

/// What all clears in `records` remove. `base` holds what is known already.
pub(crate) fn watch_clear_of<'a>(
    records: impl IntoIterator<Item = (&'a str, &'a Value)>,
    now: u64,
    base: WatchClear,
) -> WatchClear {
    let mut out = base;
    for (key, value) in records {
        let at = watch_clear_time(key);
        if at == 0 {
            continue;
        }
        let mut saw_at = out.first_seen.get(&at).copied();
        if saw_at.is_none() && at > now + CLOCK_SLACK_MS {
            saw_at = Some(now);
            if now >= CLOCK_SET_MS {
                out.first_seen.insert(at, now);
            }
        }
        let Some(saw_at) = saw_at else {
            out.right_at = out.right_at.max(at);
            out.cleared_at = out.cleared_at.max(at);
            continue;
        };
        let mut seen: Vec<u64> = seen_times(value)
            .unwrap_or_default()
            .into_iter()
            .rev()
            .filter(|time| (1..=at).contains(time))
            .take(MAX_SEEN)
            .collect();
        // A full list leaves out only rows that are older than all in it.
        let oldest = (seen.len() == MAX_SEEN)
            .then(|| seen.last().copied())
            .flatten();
        let up_to = seen
            .iter()
            .copied()
            .find(|time| *time <= saw_at + CLOCK_SLACK_MS)
            .or(oldest)
            .unwrap_or(0);
        out.cleared_at = out.cleared_at.max(up_to);
        seen.retain(|time| *time > up_to);
        out.times.extend(seen);
    }
    out
}

/// What still waits, after every clear this device knows. `account_clear` is what the account's own
/// clears remove.
pub(crate) fn plan_waiting(
    items: &[SealedPending],
    account_clear: WatchClear,
    now: u64,
) -> WaitingRows {
    let (rows, mut gone) = newest_per_key(items);
    let clear = watch_clear_of(
        rows.iter()
            .filter_map(|row| Some((row.key.as_str(), row.value.as_ref()?))),
        now,
        account_clear,
    );
    let clear_waiting = rows.iter().any(|row| row.clear_time() > 0);
    let (expired, rows): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|row| row.is_watch() && clear.removes(row.at));
    gone.extend(expired.into_iter().map(|row| row.line));
    WaitingRows {
        rows,
        gone,
        clear,
        clear_waiting,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The app's test/fixtures/account-queue.json; `fixtures/gen/check.mjs` compares the two.
    fn cases(group: &str) -> Vec<Value> {
        let all: Value = serde_json::from_str(include_str!("../fixtures/account-queue.json"))
            .expect("shared cases");
        let cases = all[group].as_array().expect("group").clone();
        assert!(!cases.is_empty());
        cases
    }

    fn times(value: &Value) -> Vec<u64> {
        value
            .as_array()
            .expect("times")
            .iter()
            .map(|time| time.as_u64().expect("time"))
            .collect()
    }

    #[test]
    fn a_write_gets_the_time_of_the_shared_cases() {
        for case in cases("stamp") {
            let time = |name: &str| case[name].as_u64().expect("time");
            assert_eq!(
                stamp_time(
                    time("at"),
                    case["deleted"] == true,
                    time("floor"),
                    time("now")
                ),
                time("expect"),
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn a_history_clear_removes_what_the_shared_cases_say() {
        for case in cases("clear") {
            let name = &case["name"];
            let clears = case["clears"].as_object().expect("clears");
            let base = WatchClear {
                first_seen: serde_json::from_value(case["firstSeen"].clone()).expect("first seen"),
                ..WatchClear::default()
            };
            let got = watch_clear_of(
                clears.iter().map(|(key, value)| (key.as_str(), value)),
                case["now"].as_u64().expect("now"),
                base,
            );
            let mut gone = times(&case["rows"]);
            gone.retain(|at| got.removes(*at));
            assert_eq!(gone, times(&case["gone"]), "{name}");
            assert_eq!(json!(got.cleared_at), case["clearedAt"], "{name}");
            assert_eq!(json!(got.first_seen), case["keeps"], "{name}");
        }
    }

    /// The app lays the rows over the account in its merge plan, which this engine does not have:
    /// the plan of a case tells which rows replace the entry that the account holds.
    #[test]
    fn a_row_replaces_the_entry_of_the_shared_cases() {
        for case in cases("plan") {
            for item in case["rows"].as_array().expect("rows") {
                let key = item["key"].as_str().expect("key");
                let row = AccountRow {
                    key: key.to_owned(),
                    value: item
                        .get("value")
                        .map(|value| canonical_write(key, value.clone(), 0).expect("value").1),
                    at: item["at"].as_u64().expect("at"),
                    queued_at: 0,
                    line: String::new(),
                };
                let held = case["account"].get(key);
                let held_at = held.map_or(&case["deleted"][key], |held| &held["ts"]);
                let shown = case["put"].get(key.trim_start_matches("watch:"));
                let want = shown == item.get("value").map(|value| &value["positionMs"]);
                assert_eq!(
                    row.replaces(
                        held_at.as_u64().expect("held at"),
                        held.map(|held| &held["value"])
                    ),
                    want,
                    "{}: {key}",
                    case["name"]
                );
            }
        }
    }

    #[test]
    fn a_waiting_row_is_sent_as_the_shared_cases_say() {
        for case in cases("send") {
            let key = case["key"].as_str().expect("key");
            let time = |entry: &str, name: &str| case[entry][name].as_u64().expect("time");
            let value = |entry: &str, at: u64| {
                let value = case[entry].get("value")?.clone();
                Some(canonical_write(key, value, at).expect("value").1)
            };
            let row = AccountRow {
                key: key.to_owned(),
                value: value("row", time("row", "at")),
                at: time("row", "at"),
                queued_at: time("row", "queuedAt"),
                line: String::new(),
            };
            let held_at = time("held", "at");
            let held = value("held", held_at);
            let now = case["now"].as_u64().expect("now");
            let got = row.to_send(held_at, held.as_ref(), now);
            let name = &case["name"];
            assert_eq!(
                json!(got.as_ref().map(|row| row.at)),
                case["expect"],
                "{name}"
            );
            if let Some(AccountRow {
                value: Some(value),
                at,
                ..
            }) = got
            {
                assert_eq!(value[time_field(key)], json!(at), "{name}");
            }
        }
    }

    #[test]
    fn the_waiting_rows_are_those_of_the_shared_cases() {
        for case in cases("waiting") {
            let name = &case["name"];
            let items: Vec<SealedPending> = case["items"]
                .as_array()
                .expect("items")
                .iter()
                .map(|item| SealedPending {
                    line: item["line"].as_str().expect("line").to_owned(),
                    item: item.clone(),
                })
                .collect();
            let account_clear = WatchClear {
                cleared_at: case["clear"].as_u64().expect("clear"),
                ..WatchClear::default()
            };
            let got = plan_waiting(&items, account_clear, 1_800_000_000_000);
            let rows: Vec<Value> = got
                .rows
                .iter()
                .map(|row| {
                    json!({
                        "line": row.line,
                        "key": row.key,
                        "at": row.at,
                        "deleted": row.value.is_none(),
                    })
                })
                .collect();
            assert_eq!(json!(rows), case["rows"], "{name}");
            assert_eq!(json!(got.gone), case["gone"], "{name}");
            assert_eq!(json!(got.clear.cleared_at), case["clearedAt"], "{name}");
            assert_eq!(json!(got.clear_waiting), case["clearWaiting"], "{name}");
        }
    }

    #[test]
    fn an_account_key_has_one_spelling() {
        let hex = "Ab".repeat(32);
        let lower = hex.to_lowercase();
        for (given, want) in [
            (" WATCH: Film ".to_owned(), "watch:Film".to_owned()),
            (format!("Source:{hex}"), format!("source:{lower}")),
            (format!("access:{hex}:07"), format!("access:{lower}:7")),
            (
                "Discover:YouTube: UC1".to_owned(),
                "discover:youtube:UC1".to_owned(),
            ),
            (
                "watch-cleared:1800000000000".to_owned(),
                "watch-cleared:1800000000000".to_owned(),
            ),
            ("external:config".to_owned(), "external:config".to_owned()),
        ] {
            assert_eq!(canonical_key(&given), Ok(want), "{given}");
        }
        for bad in [
            "",
            "watch:",
            "watch-cleared:soon",
            "source:ab",
            "discover:x",
        ] {
            assert!(canonical_key(bad).is_err(), "{bad}");
        }
    }
}
