//! YouTube storyboards (`src/discover-storyboard.js`): sprite sheets of small frames at a fixed
//! interval, which clients show as chapter frames.
//!
//! Sheet URLs go through the host's thumb registry, so a client fetches a sheet through
//! `/v1/discover/thumb/:token` and never from YouTube itself. A storyboard is optional clearnet
//! egress: the HTTP API and the IPC commands ask [`YoutubeStoryboards::is_sheet_token`] on each
//! request and refuse a sheet while a privacy mode is on.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::http::HttpError;
use crate::protocol::js_number;

/// The widest frame a client gets.
pub const MAX_WIDTH: u64 = 320;
/// The most sheets one storyboard has; a level that needs more gives way to a smaller level.
pub const MAX_SHEETS: u64 = 200;
const SHEET_TOKENS_MAX: usize = 4096;
const LOOKUP_TTL: Duration = Duration::from_secs(10 * 60);
const LOOKUP_MAX: usize = 64;
/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// One storyboard level: the size of a frame, the grid of a sheet, the number of frames, the time
/// between two frames and the sheets in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Storyboard {
    pub width: u64,
    pub height: u64,
    pub cols: u64,
    pub rows: u64,
    pub count: u64,
    pub interval_ms: u64,
    pub sheets: Vec<String>,
}

impl Storyboard {
    /// The `storyboard` object of a watch reply.
    pub fn to_json(&self) -> Value {
        json!({
            "width": self.width,
            "height": self.height,
            "cols": self.cols,
            "rows": self.rows,
            "count": self.count,
            "intervalMs": self.interval_ms,
            "sheets": self.sheets,
        })
    }
}

/// One `w#h#count#cols#rows#intervalMs#nameTemplate#sigh` part of a spec.
struct Level<'a> {
    /// The 0-based position in the spec, which fills `$L`.
    index: usize,
    width: u64,
    height: u64,
    count: u64,
    cols: u64,
    rows: u64,
    /// As the spec gives it: a value that is not above 0 means "spread over the duration".
    interval_ms: f64,
    /// Fills `$N`; a `$M` in it is the sheet index.
    name: &'a str,
    sigh: &'a str,
    sheet_count: u64,
}

impl<'a> Level<'a> {
    /// `None` for a level that a client cannot draw: a size, a grid or a frame count that is not
    /// a whole number above 0, no name template, or one sheet with more frames than its grid holds.
    fn parse(index: usize, part: &'a str) -> Option<Self> {
        let mut fields = part.split('#');
        let mut whole = || fields.next().map(js_number).and_then(whole_number);
        let width = whole()?;
        let height = whole()?;
        let count = whole()?;
        let cols = whole()?;
        let rows = whole()?;
        let interval_ms = fields.next().map_or(f64::NAN, js_number);
        let name = fields.next().filter(|name| !name.is_empty())?;
        let sigh = fields.next().unwrap_or_default();
        let grid = cols.saturating_mul(rows);
        let sheet_count = if name.contains("$M") {
            count.div_ceil(grid)
        } else {
            1
        };
        (sheet_count > 1 || count <= grid).then_some(Self {
            index,
            width,
            height,
            count,
            cols,
            rows,
            interval_ms,
            name,
            sigh,
            sheet_count,
        })
    }

    /// The time between two frames: the value of the spec, or the duration spread evenly over
    /// the frames when the spec gives 0.
    fn frame_interval_ms(&self, duration_sec: f64) -> Option<u64> {
        let interval = if self.interval_ms > 0.0 {
            self.interval_ms
        } else {
            (duration_sec * 1000.0 / self.count as f64).round()
        };
        whole_number(interval)
    }

    fn sheet_url(&self, level_base: &str, sheet: u64) -> String {
        let name = self.name.replacen("$M", &sheet.to_string(), 1);
        let mut url = level_base.replacen("$N", &name, 1);
        if !self.sigh.is_empty() {
            url.push(if url.contains('?') { '&' } else { '?' });
            url.push_str("sigh=");
            url.push_str(self.sigh);
        }
        url
    }
}

/// A whole number from 1 to `Number.MAX_SAFE_INTEGER`.
fn whole_number(value: f64) -> Option<u64> {
    ((1.0..=MAX_SAFE_INTEGER).contains(&value) && value.fract() == 0.0).then_some(value as u64)
}

/// `/^https?:\/\//i`.
fn is_http_url(text: &str) -> bool {
    ["http://", "https://"].iter().any(|scheme| {
        text.get(..scheme.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(scheme))
    })
}

/// Parses the InnerTube `storyboards.playerStoryboardSpecRenderer.spec` text:
///
/// ```text
/// baseUrl|w#h#count#cols#rows#intervalMs#nameTemplate#sigh|w#h#...
/// ```
///
/// Level N (0-based, in spec order) fills `$L` in the base URL. The name template of the level
/// fills `$N`, and a `$M` in the template is the sheet index. The result is the widest level that
/// is not wider than `max_width` and has no more than `max_sheets` sheets. A level with interval 0
/// spreads its frames evenly over `duration_sec`. The result is `None` when the spec is malformed
/// or no level fits.
pub fn parse_youtube_storyboard(
    spec: &str,
    duration_sec: f64,
    max_width: u64,
    max_sheets: u64,
) -> Option<Storyboard> {
    let mut parts = spec.split('|');
    let base = parts.next().filter(|base| is_http_url(base))?;
    // Of two levels with the same width, the first one in the spec wins.
    let mut pick: Option<Level<'_>> = None;
    for (index, part) in parts.enumerate() {
        let Some(level) = Level::parse(index, part) else {
            continue;
        };
        let fits = level.width <= max_width && level.sheet_count <= max_sheets;
        if fits && pick.as_ref().is_none_or(|best| level.width > best.width) {
            pick = Some(level);
        }
    }
    let pick = pick?;
    let interval_ms = pick.frame_interval_ms(duration_sec)?;
    let level_base = base.replacen("$L", &pick.index.to_string(), 1);
    let sheets = (0..pick.sheet_count)
        .map(|sheet| pick.sheet_url(&level_base, sheet))
        .collect();
    Some(Storyboard {
        width: pick.width,
        height: pick.height,
        cols: pick.cols,
        rows: pick.rows,
        count: pick.count,
        interval_ms,
        sheets,
    })
}

/// `Number(player.videoDetails.lengthSeconds) || 0`. InnerTube sends the seconds as text.
fn duration_seconds(player: &Value) -> f64 {
    let seconds = match player.pointer("/videoDetails/lengthSeconds") {
        Some(Value::String(text)) => js_number(text),
        Some(Value::Number(number)) => number.as_f64().unwrap_or(0.0),
        _ => 0.0,
    };
    if seconds.is_nan() { 0.0 } else { seconds }
}

/// The raw parsed storyboard of one lookup (carrying upstream sheet URLs before thumb
/// registration). The first caller fills it; a caller that comes during that work waits for the
/// same parsed storyboard, and every caller refreshes thumb registrations from it.
type Answer = Arc<OnceCell<Option<Arc<Storyboard>>>>;

/// One answer per video id, which the callers of one video share.
struct Lookup {
    video_id: String,
    at: Instant,
    storyboard: Answer,
}

#[derive(Default)]
struct State {
    /// The thumb tokens of storyboard sheets.
    sheet_tokens: HashSet<Arc<str>>,
    /// The same tokens, oldest first.
    sheet_order: VecDeque<Arc<str>>,
    /// Oldest first.
    lookups: VecDeque<Lookup>,
}

impl State {
    /// `rememberSheet`: the token is the last segment of the thumb path. A token that is already
    /// known becomes the newest one.
    fn remember_sheet(&mut self, path: &str) {
        let token = path.rsplit_once('/').map_or(path, |(_, token)| token);
        if self.sheet_tokens.contains(token) {
            if let Some(at) = self.sheet_order.iter().position(|known| &**known == token)
                && let Some(known) = self.sheet_order.remove(at)
            {
                self.sheet_order.push_back(known);
            }
            return;
        }
        let token: Arc<str> = Arc::from(token);
        self.sheet_tokens.insert(Arc::clone(&token));
        self.sheet_order.push_back(token);
        while self.sheet_order.len() > SHEET_TOKENS_MAX {
            if let Some(oldest) = self.sheet_order.pop_front() {
                self.sheet_tokens.remove(&oldest);
            }
        }
    }
}

/// The storyboards that one Discover instance gave to clients: the thumb tokens that are sheets,
/// and one lookup per video id for ten minutes.
#[derive(Default)]
pub struct YoutubeStoryboards {
    state: Mutex<State>,
}

impl YoutubeStoryboards {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// `isStoryboardSheetToken`: true for the thumb token of a sheet that this instance gave to a
    /// client.
    pub fn is_sheet_token(&self, token: &str) -> bool {
        self.lock().sheet_tokens.contains(token)
    }

    #[cfg(test)]
    pub(crate) fn remember_sheet_token_for_test(&self, path: &str) {
        self.lock().remember_sheet(path);
    }

    /// Registers every raw sheet URL of `raw` with the host's thumb registry and records their
    /// tokens. Returns `None` if `register_thumb` refuses any sheet URL.
    fn register_storyboard(
        &self,
        raw: &Storyboard,
        register_thumb: &(dyn Fn(&str) -> String + Sync),
    ) -> Option<Storyboard> {
        let mut sheets = Vec::with_capacity(raw.sheets.len());
        for raw_url in &raw.sheets {
            let path = register_thumb(raw_url);
            if path.is_empty() {
                return None;
            }
            sheets.push(path);
        }
        let mut state = self.lock();
        for sheet in &sheets {
            state.remember_sheet(sheet);
        }
        Some(Storyboard {
            width: raw.width,
            height: raw.height,
            cols: raw.cols,
            rows: raw.rows,
            count: raw.count,
            interval_ms: raw.interval_ms,
            sheets,
        })
    }

    /// `youtubeStoryboardFromPlayer`: the storyboard of an InnerTube player reply, with each sheet
    /// behind a thumb token. `None` when the reply has no usable spec or `register_thumb` refuses
    /// a sheet URL.
    pub(crate) fn for_player(
        &self,
        player: &Value,
        duration_sec: f64,
        register_thumb: &(dyn Fn(&str) -> String + Sync),
    ) -> Option<Storyboard> {
        let spec = player
            .pointer("/storyboards/playerStoryboardSpecRenderer/spec")?
            .as_str()?;
        let raw = parse_youtube_storyboard(spec, duration_sec, MAX_WIDTH, MAX_SHEETS)?;
        self.register_storyboard(&raw, register_thumb)
    }

    /// `createYoutubeStoryboardLookup`: the storyboard of one video, from one player request per
    /// video id in ten minutes. `fetch_player` runs only when there is no answer to share. A
    /// failed request is an answer too: no storyboard. Cache hits re-register each sheet URL so
    /// a storyboard never advertises paths evicted from the host's thumb URL registry.
    pub(crate) async fn lookup<F>(
        &self,
        video_id: &str,
        fetch_player: F,
        register_thumb: &(dyn Fn(&str) -> String + Sync),
    ) -> Option<Arc<Storyboard>>
    where
        F: Future<Output = Result<Value, HttpError>>,
    {
        let shared = self.shared_lookup(video_id);
        let raw = shared
            .get_or_init(|| async move {
                let player = fetch_player.await.ok()?;
                let spec = player
                    .pointer("/storyboards/playerStoryboardSpecRenderer/spec")?
                    .as_str()?;
                parse_youtube_storyboard(spec, duration_seconds(&player), MAX_WIDTH, MAX_SHEETS)
                    .map(Arc::new)
            })
            .await
            .as_ref()?;
        self.register_storyboard(raw, register_thumb).map(Arc::new)
    }

    /// The answer for `video_id` when it is less than ten minutes old, else a new empty one.
    fn shared_lookup(&self, video_id: &str) -> Answer {
        let mut state = self.lock();
        let now = Instant::now();
        if let Some(known) = state.lookups.iter().find(|l| l.video_id == video_id)
            && now.duration_since(known.at) < LOOKUP_TTL
        {
            return Arc::clone(&known.storyboard);
        }
        state.lookups.retain(|l| l.video_id != video_id);
        let storyboard = Arc::new(OnceCell::new());
        state.lookups.push_back(Lookup {
            video_id: video_id.to_owned(),
            at: now,
            storyboard: Arc::clone(&storyboard),
        });
        while state.lookups.len() > LOOKUP_MAX {
            state.lookups.pop_front();
        }
        storyboard
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const SB_BASE: &str = "https://i.ytimg.com/sb/AbCdEfGh123/storyboard3_L$L/$N.jpg?sqp=abc";
    const L0: &str = "48#27#100#10#10#0#default#rs$zero";

    /// L0: one 48 px sheet. L1: 80 px, 2 sheets. L2: 160 px, a 5x5 grid and 60 frames, so 3
    /// sheets. L3: 640 px, which is too wide.
    fn spec() -> String {
        [
            SB_BASE,
            L0,
            "80#45#120#10#10#5000#M$M#rs$one",
            "160#90#60#5#5#10000#M$M#rs$two",
            "640#360#60#2#2#10000#M$M#rs$big",
        ]
        .join("|")
    }

    fn parse(spec: &str, duration_sec: f64) -> Option<Storyboard> {
        parse_youtube_storyboard(spec, duration_sec, MAX_WIDTH, MAX_SHEETS)
    }

    /// A stand-in for the thumb registry of the host: the token is the name of the sheet.
    fn thumb_path(raw_url: &str) -> String {
        let file = raw_url.rsplit_once('/').map_or(raw_url, |(_, file)| file);
        let name = file.split_once('.').map_or(file, |(name, _)| name);
        format!("/v1/discover/thumb/{name}")
    }

    async fn player_reply(requests: &AtomicUsize) -> Result<Value, HttpError> {
        requests.fetch_add(1, Ordering::SeqCst);
        Ok(json!({
            "videoDetails": { "lengthSeconds": "500" },
            "storyboards": {
                "playerStoryboardSpecRenderer": { "spec": format!("{SB_BASE}|{L0}") }
            }
        }))
    }

    async fn refused_request(requests: &AtomicUsize) -> Result<Value, HttpError> {
        requests.fetch_add(1, Ordering::SeqCst);
        Err(HttpError::new(403, "bot gate"))
    }

    #[test]
    fn picks_the_widest_level_within_320_px_and_builds_signed_sheet_urls() {
        assert_eq!(
            parse(&spec(), 600.0),
            Some(Storyboard {
                width: 160,
                height: 90,
                cols: 5,
                rows: 5,
                count: 60,
                interval_ms: 10000,
                sheets: vec![
                    "https://i.ytimg.com/sb/AbCdEfGh123/storyboard3_L2/M0.jpg?sqp=abc&sigh=rs$two"
                        .to_owned(),
                    "https://i.ytimg.com/sb/AbCdEfGh123/storyboard3_L2/M1.jpg?sqp=abc&sigh=rs$two"
                        .to_owned(),
                    "https://i.ytimg.com/sb/AbCdEfGh123/storyboard3_L2/M2.jpg?sqp=abc&sigh=rs$two"
                        .to_owned(),
                ],
            })
        );
    }

    #[test]
    fn drops_to_a_smaller_level_above_the_sheet_cap_and_derives_a_zero_interval_from_duration() {
        let capped =
            parse_youtube_storyboard(&spec(), 600.0, MAX_WIDTH, 2).expect("a level fits 2 sheets");
        assert_eq!(capped.width, 80, "L2 needs 3 sheets, so L1 (2 sheets) wins");
        assert_eq!(capped.sheets.len(), 2);

        let single = parse(&format!("{SB_BASE}|{L0}"), 500.0).expect("the single-sheet level");
        assert_eq!(
            single.interval_ms, 5000,
            "interval 0 means duration / count"
        );
        assert_eq!(
            single.sheets,
            ["https://i.ytimg.com/sb/AbCdEfGh123/storyboard3_L0/default.jpg?sqp=abc&sigh=rs$zero"]
        );
        assert_eq!(
            parse(&format!("{SB_BASE}|{L0}"), 0.0),
            None,
            "no interval and no duration gives no storyboard"
        );
    }

    #[test]
    fn rejects_malformed_specs() {
        assert_eq!(parse("", 600.0), None);
        assert_eq!(parse(SB_BASE, 600.0), None, "a base without a level");
        assert_eq!(parse("not-a-url|160#90#60#5#5#10000#M$M#x", 600.0), None);
        assert_eq!(
            parse(&format!("{SB_BASE}|160#90#x#5#5#10000#M$M#x"), 600.0),
            None
        );
        assert_eq!(
            parse(&format!("{SB_BASE}|160#90#60#5#5#10000##x"), 600.0),
            None,
            "a level without a name template is skipped"
        );
        assert_eq!(
            parse(&format!("{SB_BASE}|160#90#60#5#5#10000#single#x"), 600.0),
            None,
            "one sheet cannot hold 60 frames in a 5x5 grid"
        );
        assert_eq!(
            parse(&format!("{SB_BASE}|160#90#60.5#5#5#10000#M$M#x"), 600.0),
            None,
            "a frame count must be a whole number"
        );
    }

    #[test]
    fn reads_the_fields_as_the_app_does() {
        // The scheme is not case-sensitive, a number can have spaces around it, an empty interval
        // is 0, a level can omit its signature, and the first of two levels with the same width
        // wins.
        let parsed = parse(
            "HTTPS://img.example/$L/$N.jpg| 160 #90#50#5#5##M$M|160#90#25#5#5#2000#other",
            150.0,
        )
        .expect("the first 160 px level");
        assert_eq!(parsed.count, 50);
        assert_eq!(parsed.interval_ms, 3000, "150 s over 50 frames");
        assert_eq!(
            parsed.sheets,
            [
                "HTTPS://img.example/0/M0.jpg",
                "HTTPS://img.example/0/M1.jpg"
            ]
        );
    }

    #[test]
    fn a_player_reply_gives_registered_sheets_and_marks_their_tokens() {
        let storyboards = YoutubeStoryboards::default();
        let player = json!({
            "storyboards": { "playerStoryboardSpecRenderer": { "spec": spec() } }
        });
        let storyboard = storyboards
            .for_player(&player, 600.0, &thumb_path)
            .expect("a storyboard");
        assert_eq!(
            storyboard.to_json(),
            json!({
                "width": 160,
                "height": 90,
                "cols": 5,
                "rows": 5,
                "count": 60,
                "intervalMs": 10000,
                "sheets": [
                    "/v1/discover/thumb/M0",
                    "/v1/discover/thumb/M1",
                    "/v1/discover/thumb/M2",
                ],
            })
        );
        assert!(storyboards.is_sheet_token("M1"));
        assert!(!storyboards.is_sheet_token("M3"));
        assert!(!storyboards.is_sheet_token(""));

        assert_eq!(
            storyboards.for_player(&player, 600.0, &|_| String::new()),
            None,
            "a sheet that cannot be registered gives no storyboard"
        );
        assert_eq!(storyboards.for_player(&json!({}), 600.0, &thumb_path), None);
    }

    #[test]
    fn the_oldest_sheet_tokens_leave_above_the_cap() {
        let storyboards = YoutubeStoryboards::default();
        {
            let mut state = storyboards.lock();
            for n in 0..SHEET_TOKENS_MAX {
                state.remember_sheet(&format!("/v1/discover/thumb/{n}"));
            }
            // Token 0 becomes the newest one, so token 1 is now the oldest.
            state.remember_sheet("/v1/discover/thumb/0");
            state.remember_sheet("/v1/discover/thumb/new");
            assert_eq!(state.sheet_order.len(), SHEET_TOKENS_MAX);
            assert_eq!(state.sheet_tokens.len(), SHEET_TOKENS_MAX);
        }
        assert!(storyboards.is_sheet_token("0"));
        assert!(!storyboards.is_sheet_token("1"));
        assert!(storyboards.is_sheet_token("2"));
        assert!(storyboards.is_sheet_token("new"));
    }

    #[tokio::test]
    async fn one_player_request_answers_every_lookup_of_a_video_and_a_failure_is_kept() {
        let storyboards = YoutubeStoryboards::default();
        let requests = AtomicUsize::new(0);
        let first = storyboards
            .lookup("AbCdEfGh123", player_reply(&requests), &thumb_path)
            .await;
        let second = storyboards
            .lookup("AbCdEfGh123", player_reply(&requests), &thumb_path)
            .await;
        assert_eq!(
            first.as_ref().map(|storyboard| storyboard.interval_ms),
            Some(5000),
            "the duration of the player reply fills a zero interval"
        );
        assert_eq!(first, second);
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        let refused = storyboards
            .lookup("other", refused_request(&requests), &thumb_path)
            .await;
        assert_eq!(refused, None);
        let kept = storyboards
            .lookup("other", player_reply(&requests), &thumb_path)
            .await;
        assert_eq!(kept, None, "the failure is the answer for ten minutes");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn the_oldest_lookups_leave_above_the_cap() {
        let storyboards = YoutubeStoryboards::default();
        let first = storyboards.shared_lookup("0");
        assert!(Arc::ptr_eq(&first, &storyboards.shared_lookup("0")));
        for n in 1..=LOOKUP_MAX {
            storyboards.shared_lookup(&n.to_string());
        }
        assert_eq!(storyboards.lock().lookups.len(), LOOKUP_MAX);
        assert!(!Arc::ptr_eq(&first, &storyboards.shared_lookup("0")));
    }

    #[tokio::test]
    async fn cached_lookup_refreshes_thumb_registrations_without_new_player_request() {
        let storyboards = YoutubeStoryboards::default();
        let requests = AtomicUsize::new(0);
        let registrations = AtomicUsize::new(0);
        let register = |url: &str| {
            registrations.fetch_add(1, Ordering::SeqCst);
            thumb_path(url)
        };
        let first = storyboards
            .lookup("AbCdEfGh123", player_reply(&requests), &register)
            .await
            .expect("initial lookup returns storyboard");
        let second = storyboards
            .lookup("AbCdEfGh123", player_reply(&requests), &register)
            .await
            .expect("cached lookup returns storyboard");
        assert_eq!(first, second);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            registrations.load(Ordering::SeqCst),
            2,
            "cache hit must re-register sheet URLs so evicted tokens recover"
        );
    }
}
