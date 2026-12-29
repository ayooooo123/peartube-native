//! `test/search-foreground.test.js`: the user's search and a prewarm share one live run per words
//! and id. Tokio's clock is paused; `age` moves the ages a search checks.

use super::*;
use tokio::task::JoinHandle;
use tokio::time::sleep;

const SELECTED: &str = "harbour light";
const ID: &str = "imdb:tt1234567";
const OTHERS: [&str; 8] = [
    "aa episode",
    "bb episode",
    "cc episode",
    "dd episode",
    "ee episode",
    "ff episode",
    "gg episode",
    "hh episode",
];

use SearchMode::{Cached, Foreground, Prewarm};

fn other(mode: SearchMode) -> SearchMode {
    if mode == Foreground {
        Prewarm
    } else {
        Foreground
    }
}

async fn search(gs: &GlobalSearch, query: &str, id: Option<&str>, mode: SearchMode) -> Vec<Value> {
    let id = id.map(|id| json!(id));
    gs.search_with_mode(query, id.as_ref(), 0, mode)
        .await
        .expect("the call settles")
}

/// Makes every run, the last refresh and every refusal `by` older; no timer fires.
pub(super) fn age(gs: &GlobalSearch, by: Duration) {
    let mut state = lock(&gs.inner.state);
    for run in state.held_runs() {
        lock(run).at -= by;
    }
    state.last_refresh = state.last_refresh.map(|at| at - by);
    for until in state.refused_conns.values_mut() {
        *until -= by;
    }
}

/// The search of `SELECTED` with its id, as the titles it returned.
async fn selected(gs: &GlobalSearch, mode: SearchMode) -> Vec<String> {
    titles(&search(gs, SELECTED, Some(ID), mode).await)
}

fn start(gs: &GlobalSearch, mode: SearchMode) -> JoinHandle<Vec<String>> {
    let gs = gs.clone();
    tokio::spawn(async move { selected(&gs, mode).await })
}

/// `start` for other words, without an id.
fn start_words(
    gs: &GlobalSearch,
    query: &'static str,
    mode: SearchMode,
) -> JoinHandle<Vec<String>> {
    let gs = gs.clone();
    tokio::spawn(async move { titles(&search(&gs, query, None, mode).await) })
}

fn titles(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|row| row["title"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn hit() -> Vec<String> {
    vec!["Harbour Light".to_owned()]
}

fn file() -> String {
    format!("{}:0", "b".repeat(64))
}

/// Eight other prewarms: they fill the cache and take the prewarm slot.
async fn fill(gs: &GlobalSearch) {
    futures_util::future::join_all(OTHERS.map(|query| search(gs, query, None, Prewarm))).await;
}

pub(super) fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// A relay that holds Harbour Light while `has`, and never answers while `silent`.
struct Relay {
    _server: ServeHandle,
    queries: Arc<Mutex<Vec<String>>>,
    has: Arc<AtomicBool>,
    silent: Arc<AtomicBool>,
}

impl Relay {
    fn connect(host: &FakeHost, gs: &GlobalSearch, delay: Duration, has: bool) -> Self {
        let (client, server) = mux_pair();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let has = Arc::new(AtomicBool::new(has));
        let silent = Arc::new(AtomicBool::new(false));
        let uri = format_watch_uri(
            &WatchEntry {
                id: "harbour-light".to_owned(),
                title: "Harbour Light".to_owned(),
                sha256: Some("a".repeat(64)),
                blobs: "b".repeat(64),
                synthetic: false,
                blob: Some(BlobPointer {
                    block_offset: 0,
                    block_length: 10,
                    byte_offset: 0,
                    byte_length: 5000,
                }),
            },
            "",
            "",
        );
        let (log, holds, mute) = (queries.clone(), has.clone(), silent.clone());
        let on_request: RequestHandler = Arc::new(move |_, message, _| {
            let (log, holds, mute, uri) = (log.clone(), holds.clone(), mute.clone(), uri.clone());
            Box::pin(async move {
                let Body::SearchQuery(query) = message else {
                    return Err("not a search query".into());
                };
                lock(&log).push(query.q.clone());
                if mute.load(Ordering::Acquire) {
                    std::future::pending::<()>().await;
                }
                sleep(delay).await;
                let found = holds.load(Ordering::Acquire) && SELECTED.contains(&query.q);
                let hits = found.then_some(SearchHit { uri }).into_iter().collect();
                Ok(SearchHits { hits }.into())
            })
        });
        let handle = serve_channel(
            &server,
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(on_request),
                on_event: None,
                on_open: None,
                on_close: None,
            },
        );
        server.ready();
        client.ready();
        let peer = 0x11 + lock(&host.conns).len() as u8;
        let conn = ConnectionHandle::for_test([peer; 32], client, true, Vec::new());
        lock(&host.conns).push(conn.clone());
        gs.connected(conn);
        Self {
            _server: handle,
            queries,
            has,
            silent,
        }
    }

    fn queries(&self) -> Vec<String> {
        lock(&self.queries).clone()
    }

    /// How often this relay was asked for `SELECTED`.
    fn asks(&self) -> usize {
        lock(&self.queries)
            .iter()
            .filter(|q| *q == SELECTED)
            .count()
    }
}

async fn setup() -> (Arc<FakeHost>, GlobalSearch) {
    let host = FakeHost::new().await;
    let gs = GlobalSearch::new(host.clone());
    (host, gs)
}

fn updates(host: &FakeHost) -> usize {
    host.updates.load(Ordering::Acquire)
}

#[tokio::test(start_paused = true)]
async fn a_late_relay_is_asked_once_and_its_late_hit_is_shown() {
    let (host, gs) = setup().await;
    assert!(selected(&gs, Foreground).await.is_empty());
    sleep(ms(1000)).await;
    let relay = Relay::connect(&host, &gs, ms(800), true);
    sleep(ms(300)).await;
    let refreshed = selected(&gs, Foreground).await;
    assert_eq!(
        refreshed,
        hit(),
        "a refresh waits for the relay still asked"
    );
    assert!(updates(&host) >= 1, "the late hit pushes an update");
    assert_eq!(selected(&gs, Cached).await, hit());
    assert!(search(&gs, "older query", None, Cached).await.is_empty());
    assert_eq!(relay.queries(), [SELECTED]);
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn a_late_relay_is_asked_the_selected_search_then_the_prewarm() {
    let (host, gs) = setup().await;
    let first = start(&gs, Foreground);
    sleep(ms(20)).await;
    let warm = start_words(&gs, "harbour", Prewarm);
    sleep(ms(500)).await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(first.await.expect("the call settles"), hit());
    assert_eq!(warm.await.expect("the call settles"), hit());
    assert_eq!(relay.queries(), [SELECTED, "harbour"]);
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn typed_prefixes_do_not_use_up_a_late_relay() {
    let (host, gs) = setup().await;
    let prefixes = ["ha", "har", "harb", "harbo"].map(|query| start_words(&gs, query, Foreground));
    sleep(ms(1)).await;
    let first = start(&gs, Foreground);
    sleep(ms(200)).await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(first.await.expect("the call settles"), hit());
    for prefix in prefixes {
        prefix.await.expect("the call settles");
    }
    assert_eq!(relay.queries(), [SELECTED]);
    gs.close();
}

/// When the relay connects, and when 8 other prewarms fill the cache.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    Never,
    Before,
    Between,
    After,
}

#[derive(Clone, Copy, Debug)]
struct Cell {
    first: SearchMode,
    /// The first call returned before the second starts.
    returned: bool,
    peer: When,
    evict: When,
}

/// What each caller got, how often the relay was asked, the rows a cached read shows, and the
/// relays a cast link names.
type Outcome = (Vec<String>, Vec<String>, usize, Vec<String>, usize);

async fn run_cell(cell: Cell) -> Outcome {
    let (host, gs) = setup().await;
    let connect = || Relay::connect(&host, &gs, ms(450), true);
    let mut relay = (cell.peer == When::Before).then(connect);
    let mut a = start(&gs, cell.first);
    let mut got_a = None;
    if cell.returned {
        got_a = Some((&mut a).await.expect("the call settles"));
    } else {
        sleep(ms(50)).await;
    }
    let filled = (cell.evict == When::Between).then(|| {
        let gs = gs.clone();
        tokio::spawn(async move { fill(&gs).await })
    });
    sleep(ms(1)).await;
    if cell.peer == When::Between {
        relay = Some(connect());
    }
    let b = start(&gs, other(cell.first));
    sleep(ms(50)).await;
    let relay = relay.unwrap_or_else(connect);
    let got_a = match got_a {
        Some(titles) => titles,
        None => a.await.expect("the call settles"),
    };
    let got_b = b.await.expect("the call settles");
    if let Some(filled) = filled {
        filled.await.expect("the call settles");
    }
    if cell.evict == When::After {
        fill(&gs).await;
    }
    let shown = selected(&gs, Cached).await;
    let holders = gs.holders_of(&file()).len();
    gs.close();
    (got_a, got_b, relay.asks(), shown, holders)
}

/// Every order of: the two callers starting, the first one returning, the relay connecting, and
/// 8 other prewarms filling the cache between the two or after.
#[tokio::test(start_paused = true)]
async fn a_search_and_a_prewarm_share_one_run_in_every_order() {
    use When::{After, Before, Between, Never};
    let mut wrong = Vec::new();
    for first in [Foreground, Prewarm] {
        for returned in [false, true] {
            for peer in [Before, Between, After] {
                for evict in [Never, Between, After] {
                    let cell = Cell {
                        first,
                        returned,
                        peer,
                        evict,
                    };
                    let before_any_relay = returned && peer != Before;
                    let a = if before_any_relay { Vec::new() } else { hit() };
                    // A prewarm that returned and left the cache has ended: the search after it
                    // is a new run.
                    let ended = first == Prewarm && returned && peer == Before && evict == Between;
                    let want = (a, hit(), if ended { 2 } else { 1 }, hit(), 1);
                    let got = run_cell(cell).await;
                    if got != want {
                        wrong.push((cell, got));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} cells: {wrong:#?}", wrong.len());
}

/// Eight other searches push a run a call still waits on out of the cache and out of the prewarm
/// slot: the same search still joins it.
#[tokio::test(start_paused = true)]
async fn a_live_run_pushed_out_of_the_cache_is_still_shared() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(1500), true);
    let a = start(&gs, Prewarm);
    sleep(ms(50)).await;
    let filling = gs.clone();
    let filled = tokio::spawn(async move { fill(&filling).await });
    sleep(ms(50)).await;
    let key = format!("{SELECTED}\n{ID}");
    let kept = lock(&gs.inner.state).runs.iter().any(|(k, _)| *k == key);
    assert!(!kept, "the run left the cache");
    let b = start(&gs, Foreground);
    assert_eq!(a.await.expect("the call settles"), hit());
    assert_eq!(b.await.expect("the call settles"), hit());
    filled.await.expect("the call settles");
    assert_eq!(relay.asks(), 1, "one live run asks the relay once");
    gs.close();
}

/// One relay answers empty at once, one answers with the hit after the second caller joined: both
/// callers get it, on a first and on a renewed run.
#[tokio::test(start_paused = true)]
async fn both_callers_get_the_hit_of_a_slow_relay_after_another_answered_empty() {
    for renewed in [false, true] {
        for first in [Foreground, Prewarm] {
            for join in [50, 300] {
                let (host, gs) = setup().await;
                let empty = Relay::connect(&host, &gs, ms(0), false);
                let holder = Relay::connect(&host, &gs, ms(400), true);
                if renewed {
                    assert_eq!(selected(&gs, Foreground).await, hit());
                    age(&gs, ms(10_500));
                }
                let a = start(&gs, first);
                sleep(ms(join)).await;
                let b = start(&gs, other(first));
                let cell = (renewed, first, join);
                assert_eq!(
                    b.await.expect("the call settles"),
                    hit(),
                    "second caller {cell:?}"
                );
                assert_eq!(
                    a.await.expect("the call settles"),
                    hit(),
                    "first caller {cell:?}"
                );
                let each = if renewed { 2 } else { 1 };
                assert_eq!([empty.asks(), holder.asks()], [each; 2], "{cell:?}");
                gs.close();
            }
        }
    }
}

/// With no rows, a second caller waits for a relay still asked, and no longer than the collect
/// limit; with rows in hand it returns at once.
#[tokio::test(start_paused = true)]
async fn a_joining_caller_waits_only_without_rows_and_within_the_collect_limit() {
    for has in [false, true] {
        let (host, gs) = setup().await;
        let _answers = Relay::connect(&host, &gs, ms(0), has);
        let silent = Relay::connect(&host, &gs, ms(0), true);
        silent.silent.store(true, Ordering::Release);
        let a = start(&gs, Foreground);
        sleep(ms(50)).await;
        let started = tokio::time::Instant::now();
        let got = selected(&gs, Prewarm).await;
        let waited = started.elapsed();
        if has {
            assert_eq!(got, hit());
            assert!(waited < ms(20), "rows in hand return at once: {waited:?}");
        } else {
            assert!(got.is_empty());
            let limit = COLLECT..COLLECT + ms(50);
            assert!(limit.contains(&waited), "{waited:?}");
        }
        a.await.expect("the call settles");
        gs.close();
    }
}

/// A renewal that finds nothing: the second caller returned once both relays answered, the first
/// (the handle) waits on for a new relay.
async fn shared_renewal() -> (GlobalSearch, JoinHandle<Vec<String>>, [Relay; 2]) {
    let (host, gs) = setup().await;
    let empty = Relay::connect(&host, &gs, ms(0), false);
    let holder = Relay::connect(&host, &gs, ms(300), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    holder.has.store(false, Ordering::Release);
    age(&gs, ms(10_500));
    let first = start(&gs, Foreground);
    sleep(ms(50)).await;
    assert!(selected(&gs, Prewarm).await.is_empty());
    assert!(!first.is_finished(), "the first caller still waits");
    (gs, first, [empty, holder])
}

#[tokio::test(start_paused = true)]
async fn old_holders_stay_until_the_last_caller_of_a_renewal_returns() {
    let (gs, first, _relays) = shared_renewal().await;
    assert_eq!(gs.holders_of(&file()).len(), 1, "one caller still waits");
    assert!(first.await.expect("the call settles").is_empty());
    assert!(
        gs.holders_of(&file()).is_empty(),
        "the last caller returned"
    );
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn old_holders_of_a_waiting_renewal_last_at_most_sixty_seconds() {
    let (gs, first, _relays) = shared_renewal().await;
    assert_eq!(gs.holders_of(&file()).len(), 1);
    age(&gs, IDLE);
    assert!(gs.holders_of(&file()).is_empty());
    assert!(!first.is_finished());
    first.await.expect("the call settles");
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn old_holders_of_a_waiting_renewal_go_when_the_lookup_ends() {
    let (gs, first, _relays) = shared_renewal().await;
    assert_eq!(gs.holders_of(&file()).len(), 1);
    gs.suspend();
    let left = gs.holders_of(&file());
    assert!(left.is_empty(), "before the caller settles: {left:?}");
    assert!(first.await.expect("the call settles").is_empty());
    gs.close();
}

/// A relay asked by the replaced run can answer after the renewal started: its row is on no
/// screen, but a cast of the same file still shown finds that relay too, as long as the others.
/// The first hits end a search at once (app #1043), so the renewal here waits only because the
/// fast relay no longer answers.
#[tokio::test(start_paused = true)]
async fn a_late_answer_to_the_replaced_run_is_a_cast_holder_during_the_renewal() {
    let (host, gs) = setup().await;
    let fast_relay = Relay::connect(&host, &gs, ms(0), true);
    let _slow = Relay::connect(&host, &gs, ms(2500), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    sleep(ms(2000)).await;
    age(&gs, ms(10_500));
    fast_relay.silent.store(true, Ordering::Release);
    let renewal = start(&gs, Prewarm);
    sleep(ms(200)).await;
    let (fast, slow) = ("11".repeat(32), "12".repeat(32));
    assert_eq!(gs.holders_of(&file()), [fast.as_str()], "one answered yet");
    sleep(ms(500)).await;
    assert!(!renewal.is_finished(), "the renewal still waits");
    let mut held = gs.holders_of(&file());
    held.sort();
    assert_eq!(held, [fast.as_str(), &slow], "the late relay is a holder");
    // The silent relay never answers the renewal and the slow one answers after the window.
    assert!(renewal.await.expect("the call settles").is_empty());
    sleep(ms(600)).await;
    assert_eq!(gs.holders_of(&file()), [slow], "the renewal's own relay");
    gs.close();
}

/// JS callers settle in a `finally`; a Rust caller can also be dropped while it waits.
#[tokio::test(start_paused = true)]
async fn a_cancelled_caller_releases_its_share_of_the_run() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    relay.silent.store(true, Ordering::Release);
    age(&gs, ms(10_500));
    let a = start(&gs, Foreground);
    sleep(ms(50)).await;
    let b = start(&gs, Prewarm);
    sleep(ms(50)).await;
    assert_eq!(relay.asks(), 2);
    a.abort();
    assert!(a.await.unwrap_err().is_cancelled());
    assert_eq!(gs.holders_of(&file()).len(), 1, "the other caller waits");
    b.abort();
    assert!(b.await.unwrap_err().is_cancelled());
    assert!(gs.holders_of(&file()).is_empty(), "no caller waits");
    // Nothing keeps the cancelled run alive: past 10 s the same search is a new run.
    relay.silent.store(false, Ordering::Release);
    sleep(ASK_TIMEOUT + ms(100)).await;
    age(&gs, ms(10_500));
    assert_eq!(selected(&gs, Foreground).await, hit());
    assert_eq!(relay.asks(), 3);
    gs.close();
}

/// A caller can time out before its relays answer. The search is still the one on screen, so a
/// late hit reaches it; a cancelled prewarm is not asked of relays that connect later.
#[tokio::test(start_paused = true)]
async fn a_cancelled_search_still_shows_its_late_hit() {
    let (host, gs) = setup().await;
    let first = start(&gs, Foreground);
    let warm = start_words(&gs, "harbour", Prewarm);
    sleep(ms(50)).await;
    first.abort();
    warm.abort();
    assert!(first.await.is_err() && warm.await.is_err());
    let relay = Relay::connect(&host, &gs, ms(0), true);
    sleep(ms(50)).await;
    assert_eq!(relay.queries(), [SELECTED]);
    assert_eq!(updates(&host), 1);
    assert_eq!(selected(&gs, Cached).await, hit());
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn asked_again_after_an_empty_answer_the_relay_is_asked_again() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(0), false);
    assert!(selected(&gs, Foreground).await.is_empty());
    relay.has.store(true, Ordering::Release);
    assert_eq!(selected(&gs, Prewarm).await, hit());
    assert_eq!(relay.asks(), 2);
    assert_eq!(selected(&gs, Cached).await, hit());
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn a_renewing_prewarm_asks_a_new_relay_once_for_both_slots() {
    let (host, gs) = setup().await;
    let first = Relay::connect(&host, &gs, ms(300), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    age(&gs, ms(10_500));
    let warm = start(&gs, Prewarm);
    sleep(ms(50)).await;
    let second = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(warm.await.expect("the call settles"), hit());
    assert_eq!([first.asks(), second.asks()], [2, 1]);
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_renewal_shows_nothing_old_but_keeps_the_cast_holder() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    relay.silent.store(true, Ordering::Release);
    age(&gs, ms(10_500));
    let renewal = start(&gs, Prewarm);
    sleep(ms(100)).await;
    assert_eq!(relay.asks(), 2);
    let shown = selected(&gs, Cached).await;
    assert!(shown.is_empty(), "no old hit in the new run");
    assert_eq!(gs.holders_of(&file()), ["11".repeat(32)]);
    assert!(renewal.await.expect("the call settles").is_empty());
    assert!(gs.holders_of(&file()).is_empty());
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn an_empty_answer_of_one_relay_keeps_the_holder_while_another_is_asked() {
    let (host, gs) = setup().await;
    let empty = Relay::connect(&host, &gs, ms(0), false);
    let holder = Relay::connect(&host, &gs, ms(300), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    holder.has.store(false, Ordering::Release);
    age(&gs, ms(10_500));
    let renewal = start(&gs, Foreground);
    sleep(ms(100)).await;
    assert_eq!(empty.asks(), 2);
    assert_eq!(gs.holders_of(&file()).len(), 1);
    assert!(renewal.await.expect("the call settles").is_empty());
    assert_eq!(holder.asks(), 2);
    assert!(gs.holders_of(&file()).is_empty());
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn a_search_after_an_empty_renewal_brings_back_no_old_hit_or_relay() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(selected(&gs, Foreground).await, hit());
    relay.has.store(false, Ordering::Release);
    age(&gs, ms(10_500));
    assert!(selected(&gs, Foreground).await.is_empty());
    relay.silent.store(true, Ordering::Release);
    let again = start(&gs, Foreground);
    sleep(ms(100)).await;
    assert_eq!(relay.asks(), 3);
    assert!(selected(&gs, Cached).await.is_empty());
    assert!(gs.holders_of(&file()).is_empty());
    again.abort();
    gs.close();
}

/// The lookup ends by a suspend, by its idle time, or by a suspend while a renewal waits behind
/// another search; 61 s later no old hit or relay comes back.
#[tokio::test(start_paused = true)]
async fn a_search_after_the_lookup_ended_brings_back_no_old_hit_or_relay() {
    for end in ["suspend", "idle", "another search, then suspend"] {
        let (host, gs) = setup().await;
        let relay = Relay::connect(&host, &gs, ms(0), true);
        assert_eq!(selected(&gs, Foreground).await, hit());
        relay.silent.store(true, Ordering::Release);
        if end == "another search, then suspend" {
            age(&gs, ms(10_500));
            let _renewal = start(&gs, Foreground);
            sleep(ms(100)).await;
            let _other = start_words(&gs, "other film", Foreground);
            sleep(ms(100)).await;
        }
        if end == "idle" {
            sleep(IDLE + ms(100)).await;
        } else {
            gs.suspend();
        }
        sleep(ms(100)).await;
        age(&gs, ms(61_000));
        let _again = start(&gs, Foreground);
        sleep(ms(100)).await;
        assert!(relay.asks() >= 2, "{end}");
        assert!(selected(&gs, Cached).await.is_empty(), "{end}");
        assert!(gs.holders_of(&file()).is_empty(), "{end}");
        gs.close();
    }
}

#[tokio::test(start_paused = true)]
async fn the_search_on_screen_stays_readable_for_sixty_seconds_others_for_ten() {
    let (host, gs) = setup().await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    let older = search(&gs, "harbour", None, Foreground).await;
    assert_eq!(titles(&older), hit());
    assert_eq!(selected(&gs, Foreground).await, hit());
    assert_eq!(titles(&search(&gs, "harbour", None, Cached).await), hit());
    age(&gs, ms(10_500));
    let older = search(&gs, "harbour", None, Cached).await;
    assert!(older.is_empty(), "off screen: 10 s");
    let id = ID.to_uppercase();
    let shown = search(&gs, "HARBOUR-light", Some(&id), Cached).await;
    assert_eq!(titles(&shown), hit(), "found by normalized words and id");
    let other_id = search(&gs, SELECTED, None, Cached).await;
    assert!(other_id.is_empty());
    sleep(IDLE + ms(100)).await;
    assert!(selected(&gs, Cached).await.is_empty(), "the lookup ended");
    assert_eq!(relay.queries(), ["harbour", SELECTED]);
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn prewarms_that_fill_the_cache_keep_the_late_hit_on_screen() {
    let (host, gs) = setup().await;
    assert!(selected(&gs, Foreground).await.is_empty());
    fill(&gs).await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    sleep(ms(50)).await;
    assert_eq!(relay.queries(), [SELECTED]);
    assert_eq!(updates(&host), 1);
    assert_eq!(selected(&gs, Cached).await, hit());
    assert_eq!(gs.holders_of(&file()), ["11".repeat(32)]);
    gs.close();
}

#[tokio::test(start_paused = true)]
async fn after_a_suspend_a_new_relay_is_asked_only_the_new_search() {
    let (host, gs) = setup().await;
    let old = start_words(&gs, "old harbour", Foreground);
    let old_prewarm = start_words(&gs, "old light", Prewarm);
    sleep(ms(50)).await;
    gs.suspend();
    old.await.expect("the call settles");
    old_prewarm.await.expect("the call settles");
    let fresh = start(&gs, Foreground);
    sleep(ms(200)).await;
    let relay = Relay::connect(&host, &gs, ms(0), true);
    assert_eq!(fresh.await.expect("the call settles"), hit());
    assert_eq!(relay.queries(), [SELECTED]);
    gs.close();
}
