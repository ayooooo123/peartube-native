//! In-app diagnostics (`src/diagnostics.js`): every teed log line and structured event lands,
//! redacted, in a bounded ring and a size-capped JSON-lines file in the node storage dir, so a
//! release build can export what went wrong in one tap.
//!
//! The Android app reads the file itself when the engine is stuck (`DiagnosticsExport.kt`), so
//! its name ([`LOG_FILE`], rotated to `.1`) and its line shape (`{ts, level, area, msg, fields?}`)
//! are a contract. Like the JS module, the state is process-wide: one ring per engine process.

use std::collections::VecDeque;
use std::fmt::Display;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::node::api::Status;
use crate::protocol::is_js_space;

/// The log file's name in the node storage dir. Android reads it (and its `.1`) by this name.
pub const LOG_FILE: &str = "diagnostics.log";
const RING_MAX: usize = 500;
const FILE_MAX: u64 = 256 * 1024;
const MSG_MAX: usize = 2000;
const FIELD_MAX: usize = 500;
const FLUSH_MS: u64 = 1000;
/// Object entries and array items a field keeps (`slice(0, 20)`).
const FIELDS_MAX: usize = 20;

/// The levels the ring keeps. Debug stays out: it is the chattiest level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Info,
    Warn,
    Error,
}

/// One line of the log: `{ts, level, area, msg, fields?}`, already redacted.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Event {
    pub ts: String,
    pub level: Level,
    pub area: String,
    pub msg: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<Value>,
}

struct State {
    ring: VecDeque<Event>,
    file: Option<PathBuf>,
    file_bytes: u64,
    file_error: Option<String>,
    pending: Vec<String>,
    flush_scheduled: bool,
}

static STATE: Mutex<State> = Mutex::new(State::new());

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|error| error.into_inner())
}

impl State {
    const fn new() -> Self {
        Self {
            ring: VecDeque::new(),
            file: None,
            file_bytes: 0,
            file_error: None,
            pending: Vec::new(),
            flush_scheduled: false,
        }
    }

    /// Keeps `event` in the ring and queues its line; true when the line waits for a flush.
    fn push(&mut self, event: Event) -> bool {
        let queued = self.file.is_some().then(|| line(&event));
        self.ring.push_back(event);
        if self.ring.len() > RING_MAX {
            self.ring.pop_front();
        }
        match queued {
            Some(line) => {
                self.pending.push(line);
                true
            }
            None => false,
        }
    }

    fn flush(&mut self) {
        self.flush_scheduled = false;
        if self.pending.is_empty() {
            return;
        }
        let Some(path) = self.file.clone() else {
            return;
        };
        let lines = std::mem::take(&mut self.pending);
        // A burst bigger than the cap keeps its newest whole lines. The cap counts bytes on disk.
        let mut bytes = 0u64;
        let mut from = lines.len();
        while from > 0 {
            let n = lines[from - 1].len() as u64;
            if bytes + n > FILE_MAX {
                break;
            }
            bytes += n;
            from -= 1;
        }
        let written = (|| -> io::Result<()> {
            if self.file_bytes + bytes > FILE_MAX {
                fs::rename(&path, rotated(&path))?;
                self.file_bytes = 0;
            }
            let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
            for line in &lines[from..] {
                file.write_all(line.as_bytes())?;
            }
            Ok(())
        })();
        match written {
            Ok(()) => self.file_bytes += bytes,
            // A removed or full storage dir: the ring keeps going, and the report says why the
            // file stopped.
            Err(error) => {
                self.file_error = Some(redact(&error.to_string()));
                self.file = None;
            }
        }
    }

    fn attach(&mut self, dir: &Path) {
        self.flush();
        let next = dir.join(LOG_FILE);
        if self.file.as_deref() == Some(next.as_path()) {
            return;
        }
        let size = fs::create_dir_all(dir).and_then(|()| match fs::metadata(&next) {
            Ok(meta) => Ok(meta.len()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error),
        });
        match size {
            Ok(size) => self.file_bytes = size,
            Err(error) => {
                self.file_error = Some(redact(&error.to_string()));
                return;
            }
        }
        self.file = Some(next);
        self.file_error = None;
        self.pending = self.ring.iter().map(line).collect();
        self.flush();
    }
}

/// The event `record` keeps: redacted, stamped now.
fn new_event(level: Level, area: &str, msg: &str, fields: Option<Value>) -> Event {
    let fields = fields.and_then(|fields| match &fields {
        Value::Object(map) if !map.is_empty() => Some(redact_fields(fields, 0)),
        Value::Array(items) if !items.is_empty() => Some(redact_fields(fields, 0)),
        _ => None,
    });
    Event {
        ts: iso_time(SystemTime::now()),
        level,
        area: area.to_owned(),
        msg: clip(redact(msg), MSG_MAX),
        fields,
    }
}

/// `record(level, area, msg, fields)`: keeps one redacted event in the ring and queues it for the
/// log file. An error is written at once (the next thing may be the process dying); the rest
/// within [`FLUSH_MS`].
pub fn record(level: Level, area: &str, msg: &str, fields: Option<Value>) -> Event {
    let event = new_event(level, area, msg, fields);
    let mut st = state();
    if !st.push(event.clone()) {
        return event;
    }
    if level == Level::Error {
        st.flush();
    } else if !st.flush_scheduled {
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                st.flush_scheduled = true;
                runtime.spawn(async {
                    tokio::time::sleep(Duration::from_millis(FLUSH_MS)).await;
                    flush();
                });
            }
            // No runtime to wait on: a caller off the engine's threads gets its line written now.
            Err(_) => st.flush(),
        }
    }
    event
}

/// `logger.event(level, area, msg, fields)`: a structured event a support reader can filter on.
/// Only a warning or an error also reaches stderr.
pub fn event(level: Level, area: &str, msg: &str, fields: Option<Value>) {
    let event = record(level, area, msg, fields);
    if level != Level::Info {
        match &event.fields {
            Some(fields) => eprintln!("[{area}] {} {fields}", event.msg),
            None => eprintln!("[{area}] {}", event.msg),
        }
    }
}

/// The logger tee (`withDiagnostics(sink)`): writes `msg` to stderr as before and keeps it in the
/// ring under area `log`.
pub fn log(level: Level, msg: impl Display) {
    let msg = msg.to_string();
    eprintln!("{msg}");
    record(level, "log", &msg, None);
}

/// Writes the queued lines to the log file now.
pub fn flush() {
    state().flush();
}

fn rotated(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".1");
    PathBuf::from(name)
}

fn line(event: &Event) -> String {
    let mut line = serde_json::to_string(event).unwrap_or_default();
    line.push('\n');
    line
}

/// `attachLogFile(dir)`: called once a node's storage dir is open. Events from before (a failed
/// start, an init error) are written too.
pub fn attach_log_file(dir: &Path) {
    state().attach(dir);
}

/// `recentLog()`: the ring, oldest first.
pub fn recent_log() -> Vec<Event> {
    state().ring.iter().cloned().collect()
}

/// The `channel` part of a report: what the node says about this device's write access.
pub fn channel(status: &Status) -> Value {
    json!({ "writable": status.writable, "guest": status.guest, "peers": status.peers })
}

/// `diagnosticsReport(state, extra)`: the `diagnostics` RPC / `GET /v1/diagnostics` reply.
/// `channel` is [`channel`] of the node, if one is open; `jobs` are the acquirer's and the
/// providers' jobs; `extra` is host context (`nodeOwner`, `suspended`), redacted like a field.
pub fn report(channel: Option<Value>, jobs: &[Value], extra: Value) -> Value {
    let (active, error) = {
        let mut st = state();
        st.flush();
        (st.file.is_some(), st.file_error.clone())
    };
    let mut out = Map::new();
    out.insert("format".to_owned(), json!(1));
    out.insert("generatedAt".to_owned(), json!(iso_time(SystemTime::now())));
    out.insert(
        "engine".to_owned(),
        json!({
            "runtime": { "name": "rust", "version": env!("CARGO_PKG_VERSION"), "versions": {} },
            "platform": platform(),
            "arch": arch(),
        }),
    );
    if let Value::Object(extra) = redact_fields(extra, 0) {
        out.extend(extra);
    }
    out.insert("channel".to_owned(), channel.unwrap_or(Value::Null));
    out.insert(
        "jobs".to_owned(),
        Value::Array(jobs.iter().map(job_summary).collect()),
    );
    out.insert(
        "logFile".to_owned(),
        json!({ "active": active, "error": error }),
    );
    out.insert(
        "log".to_owned(),
        serde_json::to_value(recent_log()).unwrap_or(Value::Array(Vec::new())),
    );
    Value::Object(out)
}

/// `os.platform()`'s names.
fn platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// `os.arch()`'s names.
fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "ia32",
        other => other,
    }
}

fn job_summary(job: &Value) -> Value {
    let get = |key: &str| job.get(key).cloned().unwrap_or(Value::Null);
    let or = |key: &str, fallback: Value| {
        let value = get(key);
        if js_truthy(&value) { value } else { fallback }
    };
    let total = get("total");
    redact_fields(
        json!({
            "jobId": get("jobId"),
            "status": get("status"),
            "error": or("error", Value::Null),
            "attempts": or("attempts", json!(0)),
            "retryAt": or("retryAt", json!(0)),
            "bytes": or("bytes", json!(0)),
            "total": total,
            "plugin": or("plugin", Value::Null),
        }),
        0,
    )
}

fn js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

// --------------------------------------------------------------------------------------------
// Redaction

/// Field names whose text value is never kept (`SECRET_KEY`).
fn secret_key(key: &str) -> bool {
    const WORDS: [&str; 12] = [
        "seed",
        "mnemonic",
        "phrase",
        "secret",
        "token",
        "password",
        "passkey",
        "private",
        "vaultkey",
        "encryptionkey",
        "auth",
        "cookie",
    ];
    let key = key.to_ascii_lowercase();
    WORDS.iter().any(|word| key.contains(word))
}

fn redact_value(key: &str, value: Value, depth: usize) -> Value {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value,
        _ if secret_key(key) => json!("<redacted>"),
        Value::String(text) => Value::String(clip(redact(&text), FIELD_MAX)),
        Value::Array(_) | Value::Object(_) if depth < 2 => redact_fields(value, depth + 1),
        Value::Array(_) | Value::Object(_) => json!("[object]"),
    }
}

fn redact_fields(fields: Value, depth: usize) -> Value {
    match fields {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .take(FIELDS_MAX)
                .map(|item| redact_value("", item, depth))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .take(FIELDS_MAX)
                .map(|(key, value)| {
                    let value = redact_value(&key, value, depth);
                    (key, value)
                })
                .collect(),
        ),
        other => other,
    }
}

/// Cuts `text` past `max` UTF-16 units (JS string length), ending it with `…`. A cut never
/// splits a surrogate pair.
fn clip(mut text: String, max: usize) -> String {
    let mut units = 0;
    let cut = text.char_indices().find_map(|(at, c)| {
        units += c.len_utf16();
        (units > max).then_some(at)
    });
    if let Some(at) = cut {
        text.truncate(at);
        text.push('…');
    }
    text
}

/// Text that may name a user, a device or a credential, replaced before anything is kept. Order
/// matters: paths go before the long-run rule, or a home path's user name would survive as a
/// short segment.
pub fn redact(text: &str) -> String {
    let mut s: Vec<char> = text.chars().collect();
    for rule in RULES {
        s = pass(&s, rule);
    }
    let mut out: String = s.into_iter().collect();
    // After the fixed rules: a phone's home can be a bare `/data`, which must not shadow `<app>`.
    if let Some(home) = HOME.as_ref().filter(|home| home.chars().count() > 1)
        && out.contains(home.as_str())
    {
        out = out.replace(home.as_str(), "~");
    }
    let s: Vec<char> = out.chars().collect();
    pass(&s, ipv6).into_iter().collect()
}

/// The error text that a job shows and stores: [`redact`], and of each link only its host, as the rest can hold a
/// token.
pub(crate) fn job_error(text: &str) -> String {
    let ends_link = |c: char| is_js_space(c) || "\"'<>".contains(c);
    let mut out = String::with_capacity(text.len());
    let mut in_word = false;
    let mut chars = text.chars();
    loop {
        let rest = chars.as_str();
        let Some(c) = chars.next() else { break };
        let starts_word = !in_word;
        in_word = c.is_ascii_alphanumeric() || c == '_';
        let link = if starts_word && in_word {
            rest.split(ends_link).next().unwrap_or(rest)
        } else {
            ""
        };
        let Some(name) = link_name(link) else {
            out.push(c);
            continue;
        };
        out.push_str(if name.is_empty() { "link" } else { name });
        if name.is_empty() || !link.ends_with(name) {
            let bare = link.trim_end_matches([')', '.', ',', ':', ';', ']']);
            out.push_str(link.strip_prefix(bare).unwrap_or_default());
        }
        chars = rest.strip_prefix(link).unwrap_or_default().chars();
    }
    redact(&out)
}

/// The host of an `http(s)` link, `magnet` for a magnet link, nothing for a percent-encoded link; `None` for text
/// that is not a link.
fn link_name(link: &str) -> Option<&str> {
    let starts = |prefix: &str| {
        link.get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    };
    if starts("magnet:?") {
        return link.split(':').next();
    }
    if starts("http%3a%2f%2f") || starts("https%3a%2f%2f") {
        return Some("");
    }
    if !starts("http://") && !starts("https://") {
        return None;
    }
    let (_, rest) = link.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    Some(authority.rsplit('@').next().unwrap_or(authority))
}

/// `os.homedir()`.
static HOME: LazyLock<Option<String>> = LazyLock::new(|| {
    let var = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    std::env::var(var).ok().filter(|home| !home.is_empty())
});

/// What one rule does at a position.
enum Step {
    /// The text up to the index matched, and becomes this.
    Replace(usize, String),
    /// Nothing at this position matches; the text up to the index is kept as it is.
    Keep(usize),
}

type Rule = fn(&[char], usize) -> Step;

const RULES: [Rule; 11] = [
    windows_home,
    unix_home,
    android_app,
    sdcard,
    ios_app,
    bearer,
    query_secret,
    email,
    phrase,
    long_run,
    ipv4,
];

/// A global `replace`: each match is found in `s` (never in the replaced text), leftmost first.
fn pass(s: &[char], rule: Rule) -> Vec<char> {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        match rule(s, i) {
            Step::Replace(end, to) => {
                out.extend(to.chars());
                i = end;
            }
            Step::Keep(next) => {
                out.extend_from_slice(&s[i..next]);
                i = next;
            }
        }
    }
    out
}

/// `\w`.
fn word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// `\s`.
fn space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// `\b` before a word character at `i`.
fn word_start(s: &[char], i: usize) -> bool {
    i == 0 || !word(s[i - 1])
}

fn at(s: &[char], i: usize, lit: &str) -> bool {
    lit.chars().zip(i..).all(|(c, j)| s.get(j) == Some(&c))
}

fn at_ci(s: &[char], i: usize, lit: &str) -> bool {
    let mut j = i;
    for c in lit.chars() {
        match s.get(j) {
            Some(d) if d.eq_ignore_ascii_case(&c) => j += 1,
            _ => return false,
        }
    }
    true
}

/// The end of the run of `class` characters from `i`.
fn run(s: &[char], i: usize, class: impl Fn(char) -> bool) -> usize {
    let mut j = i;
    while j < s.len() && class(s[j]) {
        j += 1;
    }
    j
}

/// `[^/\s"']`: one path segment.
fn segment(c: char) -> bool {
    c != '/' && c != '"' && c != '\'' && !space(c)
}

/// `prefix` then a nonempty run of `class`, as `to`.
fn prefixed(s: &[char], i: usize, prefix: &str, class: fn(char) -> bool, to: &str) -> Step {
    if at(s, i, prefix) {
        let from = i + prefix.chars().count();
        let end = run(s, from, class);
        if end > from {
            return Step::Replace(end, to.to_owned());
        }
    }
    Step::Keep(i + 1)
}

/// `\b[A-Z]:\\Users\\[^\\\s"']+` (any case) → `~`.
fn windows_home(s: &[char], i: usize) -> Step {
    if s[i].is_ascii_alphabetic()
        && word_start(s, i)
        && at(s, i + 1, ":\\")
        && at_ci(s, i + 3, "users\\")
    {
        let end = run(s, i + 9, |c| {
            c != '\\' && c != '"' && c != '\'' && !space(c)
        });
        if end > i + 9 {
            return Step::Replace(end, "~".to_owned());
        }
    }
    Step::Keep(i + 1)
}

/// `/(?:Users|home)/[^/\s"']+` → `~`.
fn unix_home(s: &[char], i: usize) -> Step {
    match prefixed(s, i, "/Users/", segment, "~") {
        Step::Keep(_) => prefixed(s, i, "/home/", segment, "~"),
        found => found,
    }
}

/// `/data/(?:user/\d+|data)/[^/\s"']+` → `<app>`.
fn android_app(s: &[char], i: usize) -> Step {
    if at(s, i, "/data/user/") {
        let digits = run(s, i + 11, |c| c.is_ascii_digit());
        if digits > i + 11 && s.get(digits) == Some(&'/') {
            let end = run(s, digits + 1, segment);
            if end > digits + 1 {
                return Step::Replace(end, "<app>".to_owned());
            }
        }
        return Step::Keep(i + 1);
    }
    prefixed(s, i, "/data/data/", segment, "<app>")
}

/// `/storage/emulated/\d+` → `<sdcard>`.
fn sdcard(s: &[char], i: usize) -> Step {
    prefixed(
        s,
        i,
        "/storage/emulated/",
        |c| c.is_ascii_digit(),
        "<sdcard>",
    )
}

/// `/var/mobile/Containers/Data/Application/[^/\s"']+` → `<app>`.
fn ios_app(s: &[char], i: usize) -> Step {
    prefixed(
        s,
        i,
        "/var/mobile/Containers/Data/Application/",
        segment,
        "<app>",
    )
}

/// `\bbearer\s+[^\s"']+` (any case) → `Bearer <secret>`.
fn bearer(s: &[char], i: usize) -> Step {
    if word_start(s, i) && at_ci(s, i, "bearer") {
        let gap = run(s, i + 6, space);
        if gap > i + 6 {
            let end = run(s, gap, |c| c != '"' && c != '\'' && !space(c));
            if end > gap {
                return Step::Replace(end, "Bearer <secret>".to_owned());
            }
        }
    }
    Step::Keep(i + 1)
}

/// `([?&;](?:token|key|…)[^=&\s]*=)[^&\s"']+` (any case) → `$1<secret>`.
fn query_secret(s: &[char], i: usize) -> Step {
    const NAMES: [&str; 10] = [
        "token",
        "key",
        "secret",
        "auth",
        "sig",
        "signature",
        "password",
        "apikey",
        "api_key",
        "access_token",
    ];
    if matches!(s[i], '?' | '&' | ';') && NAMES.iter().any(|name| at_ci(s, i + 1, name)) {
        let eq = run(s, i + 1, |c| c != '=' && c != '&' && !space(c));
        if s.get(eq) == Some(&'=') {
            let end = run(s, eq + 1, |c| {
                c != '&' && c != '"' && c != '\'' && !space(c)
            });
            if end > eq + 1 {
                let mut to: String = s[i..=eq].iter().collect();
                to.push_str("<secret>");
                return Step::Replace(end, to);
            }
        }
    }
    Step::Keep(i + 1)
}

/// `[\w.+-]+@[\w-]+\.[\w.-]+` → `<email>`.
fn email(s: &[char], i: usize) -> Step {
    let local = |c: char| word(c) || matches!(c, '.' | '+' | '-');
    if !local(s[i]) {
        return Step::Keep(i + 1);
    }
    // Every start inside this run reaches the same `@`, so one try covers the run.
    let at_sign = run(s, i, local);
    if s.get(at_sign) == Some(&'@') {
        let host = run(s, at_sign + 1, |c| word(c) || c == '-');
        if host > at_sign + 1 && s.get(host) == Some(&'.') {
            let end = run(s, host + 1, |c| word(c) || c == '.' || c == '-');
            if end > host + 1 {
                return Step::Replace(end, "<email>".to_owned());
            }
        }
    }
    Step::Keep(at_sign)
}

/// `\b(?:[a-z]{3,8}[\s,]+){11,}[a-z]{3,8}\b` (any case) → `<phrase>`: 12/24-word recovery
/// phrases. BIP-39 English words are 3-8 letters, and prose of 12 such words always has a
/// shorter one.
fn phrase(s: &[char], i: usize) -> Step {
    if !s[i].is_ascii_alphabetic() || !word_start(s, i) {
        return Step::Keep(i + 1);
    }
    let mut p = i;
    let mut words = 0;
    let mut end = i;
    loop {
        let letters = run(s, p, |c| c.is_ascii_alphabetic());
        if !(3..=8).contains(&(letters - p)) {
            break;
        }
        let gap = run(s, letters, |c| c == ',' || space(c));
        if gap > letters {
            words += 1;
            end = letters;
            p = gap;
            continue;
        }
        // The last word: it needs a word boundary after it.
        if letters == s.len() || !word(s[letters]) {
            words += 1;
            end = letters;
        }
        break;
    }
    if words >= 12 {
        Step::Replace(end, "<phrase>".to_owned())
    } else {
        Step::Keep(i + 1)
    }
}

/// `(?=[\w+=-]*\d)(?=[\w+=-]*[a-z])[\w+=-]{32,}` (any case) → `<secret>`: keys, seeds,
/// discovery keys, hashes and tokens. No `/` in the run, so a stack frame's module path is not
/// mistaken for one. Job ids (UUIDs) stay.
fn long_run(s: &[char], i: usize) -> Step {
    let class = |c: char| word(c) || matches!(c, '+' | '=' | '-');
    if !class(s[i]) {
        return Step::Keep(i + 1);
    }
    // A later start in the run sees a shorter run with no more digits or letters.
    let end = run(s, i, class);
    let found = &s[i..end];
    if found.len() >= 32
        && found.iter().any(char::is_ascii_digit)
        && found.iter().any(char::is_ascii_alphabetic)
        && !uuid(found)
    {
        return Step::Replace(end, "<secret>".to_owned());
    }
    Step::Keep(end)
}

fn uuid(s: &[char]) -> bool {
    s.len() == 36
        && s.iter().enumerate().all(|(at, c)| match at {
            8 | 13 | 18 | 23 => *c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

/// `\b(?!127\.)(?:\d{1,3}\.){3}\d{1,3}\b` → `<ip>`.
fn ipv4(s: &[char], i: usize) -> Step {
    if !s[i].is_ascii_digit() || !word_start(s, i) || at(s, i, "127.") {
        return Step::Keep(i + 1);
    }
    let mut p = i;
    for octet in 0..4 {
        let digits = run(s, p, |c| c.is_ascii_digit());
        if !(1..=3).contains(&(digits - p)) {
            return Step::Keep(i + 1);
        }
        if octet < 3 {
            if s.get(digits) != Some(&'.') {
                return Step::Keep(i + 1);
            }
            p = digits + 1;
        } else if digits < s.len() && word(s[digits]) {
            return Step::Keep(i + 1);
        } else {
            p = digits;
        }
    }
    Step::Replace(p, "<ip>".to_owned())
}

/// IPv6 (and MAC) addresses: `(?<![\w:])(?:[0-9a-f]{0,4}:){2,7}[0-9a-f]{0,4}(?![\w:])` with 3+
/// colons or a `::`, never `::1`. Clock times (12:34:56) have 2 colons and stay.
fn ipv6(s: &[char], i: usize) -> Step {
    if i > 0 && (word(s[i - 1]) || s[i - 1] == ':') {
        return Step::Keep(i + 1);
    }
    let hex = |c: char| c.is_ascii_hexdigit();
    let mut p = i;
    let mut groups = 0;
    while groups < 7 {
        let digits = run(s, p, hex);
        if digits - p > 4 || s.get(digits) != Some(&':') {
            break;
        }
        p = digits + 1;
        groups += 1;
    }
    let end = run(s, p, hex);
    if groups < 2 || end - p > 4 || (end < s.len() && (word(s[end]) || s[end] == ':')) {
        return Step::Keep(i + 1);
    }
    let found = &s[i..end];
    let colons = found.iter().filter(|c| **c == ':').count();
    let double = found.windows(2).any(|pair| pair == [':', ':']);
    if found == [':', ':', '1'] || (colons < 3 && !double) {
        Step::Keep(end)
    } else {
        Step::Replace(end, "<ip>".to_owned())
    }
}

// --------------------------------------------------------------------------------------------
// Time

/// `new Date().toISOString()`: `2026-12-16T11:52:17.123Z`.
fn iso_time(time: SystemTime) -> String {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs();
    let (year, month, day) = civil(secs / 86_400);
    let rest = secs % 86_400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60,
        since.subsec_millis()
    )
}

/// The date part of [`iso_time`] for a time in milliseconds.
pub(crate) fn iso_date(at_ms: u64) -> String {
    let (year, month, day) = civil(at_ms / 86_400_000);
    format!("{year:04}-{month:02}-{day:02}")
}

/// The proleptic Gregorian date `days` after 1970-01-01.
fn civil(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Vectors from the app's test/diagnostics.test.js.
    const KEY: &str = "3f9a1c7e5b2d4f60a8c1e3b5d7f90a2c4e6b8d0f1a3c5e7b9d2f4a6c8e0b1d3f";
    const SEED: &str = "8e2c4a6f0b1d3e5a7c9f2b4d6e8a0c1f3b5d7e9a2c4f6b8d0e1a3c5f7b9d2e4a";
    #[test]
    fn a_job_error_names_the_host_and_never_the_link() {
        for (text, want) in [
            (
                "The link https://user:tok3nZq81@cdn.example.com/dl/tok3nZq81?sig=tok3nZq81 answered 403",
                "The link cdn.example.com answered 403",
            ),
            (
                "\"https://cdn.example.com/tok3nZq81\" failed",
                "\"cdn.example.com\" failed",
            ),
            ("(HTTPS://cdn.example.com/tok3nZq81).", "(cdn.example.com)."),
            (
                "bad magnet:?xt=urn:btih:tok3nZq81, stop",
                "bad magnet, stop",
            ),
            ("in https%3A%2F%2Fcdn.example.com%2Ftok3nZq81", "in link"),
            ("Source stalled", "Source stalled"),
        ] {
            assert_eq!(job_error(text), want);
        }
    }

    const TOKEN: &str = "5d1f7a3c9e0b2d4f6a8c0e1b3d5f7a9c";
    const PHRASE: &str =
        "legal winner thank year wave sausage worth useful legal winner thank yellow";
    const JOB: &str = "0b9d4c3e-1111-4a2b-9c3d-5e6f7a8b9c0d";

    fn assert_clean(text: &str, phrase24: &str, place: &str) {
        for secret in [
            KEY,
            SEED,
            TOKEN,
            PHRASE,
            phrase24,
            "/Users/alice",
            "192.168.1.20",
            "fe80::1c2b:3a4d:5e6f:7a8b",
        ] {
            assert!(!text.contains(secret), "{place} leaks {secret}: {text}");
        }
    }

    #[test]
    fn the_log_never_keeps_a_key_phrase_token_home_path_or_lan_address() {
        let phrase24 = crate::mnemonic::generate_mnemonic(24);
        let cases = [
            (
                format!("vault restore failed for seed {SEED} with phrase {PHRASE}"),
                "vault restore failed for seed <secret> <phrase>".to_owned(),
            ),
            (
                format!(
                    "pair join from fe80::1c2b:3a4d:5e6f:7a8b via 127.0.0.1:9000 failed: Error: open /Users/alice/Library/peartube/{KEY}/db failed"
                ),
                "pair join from <ip> via 127.0.0.1:9000 failed: Error: open ~/Library/peartube/<secret>/db failed".to_owned(),
            ),
            (format!("imported words: {phrase24}"), "imported words: <phrase>".to_owned()),
            (
                format!("GET https://debrid.example/dl?token={TOKEN} with Bearer {TOKEN}"),
                "GET https://debrid.example/dl?token=<secret> with Bearer <secret>".to_owned(),
            ),
            (
                format!("channel {KEY} refused this writer (peer 192.168.1.20:49737)"),
                "channel <secret> refused this writer (peer <ip>:49737)".to_owned(),
            ),
        ];
        for (input, want) in &cases {
            let got = redact(input);
            assert_eq!(&got, want);
            assert_clean(&got, &phrase24, "a log line");
        }
    }

    #[test]
    fn redaction_keeps_job_ids_clock_times_and_loopback() {
        for kept in [
            format!("job {JOB} failed"),
            "at 12:34:56 on ::1 and 127.0.0.1:9000".to_owned(),
            "the quick brown fox".to_owned(),
        ] {
            assert_eq!(redact(&kept), kept);
        }
        for (input, want) in [
            (
                "open /data/user/0/com.peartube.app/files/x",
                "open <app>/files/x",
            ),
            ("open /data/data/com.peartube.app/node", "open <app>/node"),
            ("in /storage/emulated/0/Movies", "in <sdcard>/Movies"),
            (
                "at /var/mobile/Containers/Data/Application/ABC-1/Library",
                "at <app>/Library",
            ),
            ("C:\\Users\\alice\\AppData", "~\\AppData"),
            ("/home/alice/.config", "~/.config"),
            ("mail jo.doe+pt@example.co.uk now", "mail <email> now"),
            (
                "GET /x?a=1&api_key=abc&b=2",
                "GET /x?a=1&api_key=<secret>&b=2",
            ),
            ("lan 10.0.0.5 up", "lan <ip> up"),
            ("mac 3c:22:fb:01:02:03", "mac <ip>"),
        ] {
            assert_eq!(redact(input), want, "{input}");
        }
    }

    #[test]
    fn fields_drop_secret_names_and_keep_numbers() {
        let event = new_event(
            Level::Warn,
            "acquire",
            "job failed",
            Some(json!({
                "jobId": JOB,
                "code": "CHANNEL_NOT_WRITABLE",
                "http": 403,
                "seedHex": SEED,
                "apiToken": 7,
                "reason": format!("channel {KEY} refused this writer (peer 192.168.1.20:49737)"),
                "deep": { "a": { "b": { "c": 1 } } },
            })),
        );
        assert_eq!(
            event.fields,
            Some(json!({
                "jobId": JOB,
                "code": "CHANNEL_NOT_WRITABLE",
                "http": 403,
                "seedHex": "<redacted>",
                "apiToken": 7,
                "reason": "channel <secret> refused this writer (peer <ip>:49737)",
                "deep": { "a": { "b": "[object]" } },
            }))
        );
        assert_eq!(
            new_event(Level::Info, "node", "open", Some(json!({}))).fields,
            None
        );
        let long = new_event(Level::Info, "log", &"x ".repeat(1500), None);
        assert_eq!(long.msg.encode_utf16().count(), MSG_MAX + 1);
        assert!(long.msg.ends_with('…'));
    }

    #[test]
    fn the_log_file_holds_the_ring_and_rotates_under_its_cap() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut st = State::new();
        st.push(new_event(
            Level::Warn,
            "acquire",
            "job failed",
            Some(json!({ "jobId": JOB, "reason": format!("channel {KEY} refused") })),
        ));
        st.attach(dir.path());
        let file = dir.path().join(LOG_FILE);
        let text = fs::read_to_string(&file).expect("log file");
        assert!(!text.contains(KEY));
        let first: Value =
            serde_json::from_str(text.lines().next().expect("a first line")).expect("json line");
        assert_eq!(first["msg"], "job failed");
        assert_eq!(first["fields"]["jobId"], JOB);
        assert_eq!(
            first
                .as_object()
                .expect("an object")
                .keys()
                .collect::<Vec<_>>(),
            ["ts", "level", "area", "msg", "fields"]
        );

        // Two flushes of 200 filler lines: the second no longer fits beside the first.
        for i in 0..400 {
            let event = new_event(
                Level::Info,
                "log",
                &format!("filler {i} {}", "x".repeat(1000)),
                None,
            );
            st.push(event);
            if i == 199 {
                st.flush();
                assert!(!dir.path().join(format!("{LOG_FILE}.1")).exists());
            }
        }
        st.flush();
        let rotated = dir.path().join(format!("{LOG_FILE}.1"));
        assert!(rotated.exists(), "the full file rotated");
        assert!(fs::metadata(&file).expect("log file").len() <= FILE_MAX);
        assert!(fs::metadata(&rotated).expect("rotated file").len() <= FILE_MAX);
    }

    #[test]
    fn the_ring_keeps_the_newest_events() {
        let mut st = State::new();
        for i in 0..RING_MAX + 10 {
            st.push(new_event(Level::Info, "log", &format!("line {i}"), None));
        }
        assert_eq!(st.ring.len(), RING_MAX);
        assert_eq!(st.ring.front().map(|e| e.msg.as_str()), Some("line 10"));
    }

    #[test]
    fn a_multibyte_burst_keeps_the_file_under_its_cap() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut st = State::new();
        st.attach(dir.path());
        for i in 0..150 {
            st.push(new_event(
                Level::Warn,
                "test",
                &format!("{i} {}", "字幕".repeat(750)),
                None,
            ));
        }
        st.flush();
        for name in [LOG_FILE.to_owned(), format!("{LOG_FILE}.1")] {
            let path = dir.path().join(name);
            if !path.exists() {
                continue;
            }
            assert!(fs::metadata(&path).expect("log file").len() <= FILE_MAX);
            for line in fs::read_to_string(&path).expect("log file").lines() {
                serde_json::from_str::<Value>(line).expect("every line is json");
            }
        }
        let text = fs::read_to_string(dir.path().join(LOG_FILE)).expect("log file");
        assert!(text.contains("\"149 字幕"));
    }

    #[test]
    fn a_first_start_creates_the_log_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = dir.path().join("node");
        let mut st = State::new();
        st.attach(&node);
        st.push(new_event(Level::Warn, "test", "first start", None));
        st.flush();
        assert!(st.file.is_some() && st.file_error.is_none());
        let text = fs::read_to_string(node.join(LOG_FILE)).expect("log file");
        assert!(text.contains("first start"));
    }

    #[test]
    fn iso_time_matches_to_iso_string() {
        let at = UNIX_EPOCH + Duration::from_millis(1_797_421_937_123);
        assert_eq!(iso_time(at), "2026-12-16T11:52:17.123Z");
        assert_eq!(
            iso_time(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00.000Z"
        );
    }
}
