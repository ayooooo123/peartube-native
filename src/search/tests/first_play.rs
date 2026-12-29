//! App `test/first-play.test.js`: the first press of Play plays a film that a late relay holds. The
//! real Play path and the real search, where the test connects the relays. Tokio's clock is paused
//! and `run_clock` moves the ages a search checks with it, so no limit depends on the machine.

use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;

use super::foreground::{age, ms};
use super::*;
use crate::external::torrent::{NativeTorrentResolver, ResolvedTorrent, TorrentResolveOptions};
use crate::external::{
    ExternalError, ExternalHost, ExternalMeta, ExternalNode, ExternalOptions, PlayResponse,
};
use crate::magnet_index::{MagnetHit, MagnetQuery};
use crate::node::account::AccountState;
use crate::node::api::{Entry, OpenUri, SearchOptions};
use crate::protocol::{ParsedUri, parse_uri};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

#[derive(Clone, Copy)]
struct Film {
    id: &'static str,
    title: &'static str,
    hex: &'static str,
}

const SALT: Film = Film {
    id: "imdb:tt9900001",
    title: "Salt Meridian (2021)",
    hex: "a",
};
const HARBOUR: Film = Film {
    id: "imdb:tt9900004",
    title: "Harbour Light",
    hex: "b",
};
const FERN: Film = Film {
    id: "imdb:tt9900005",
    title: "Copper Fern",
    hex: "c",
};
const ORCHARD: Film = Film {
    id: "imdb:tt9900003",
    title: "Glass Orchard (2019)",
    hex: "d",
};
const NOT_FOUND: &str = "404 No streams found on PearTube or configured external indexers";
/// Fails a test whose Play or search never settles; no wait of the code under test is this long.
const LIMIT: Duration = Duration::from_secs(120);

/// A device: the real search, a torrent index with `release`, and a note of each opened link.
struct Device {
    gs: GlobalSearch,
    opened: Mutex<Vec<String>>,
    release: Option<MagnetHit>,
    private: AtomicBool,
    /// How long the magnet index takes to answer, in ms.
    magnets: AtomicU64,
    /// How long a link takes to open, in ms.
    opening: AtomicU64,
}

impl ExternalNode for Device {
    fn search<'a>(
        &'a self,
        _id: Option<&'a str>,
        _options: SearchOptions,
    ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn search_global<'a>(
        &'a self,
        query: &'a str,
        id: Option<&'a str>,
        limit: usize,
        background: bool,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        let mode = if background {
            SearchMode::Prewarm
        } else {
            SearchMode::Foreground
        };
        Box::pin(async move {
            let id = id.map(|id| json!(id));
            self.gs
                .search_with_mode(query, id.as_ref(), limit, mode)
                .await
        })
    }

    fn search_for_play<'a>(
        &'a self,
        query: &'a str,
        id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<PlayRows, String>> {
        Box::pin(self.gs.search_for_play(query, id, limit))
    }

    fn open_uri<'a>(
        &'a self,
        uri: &'a str,
        _join_source: bool,
    ) -> BoxFuture<'a, Result<OpenUri, String>> {
        Box::pin(async move {
            lock(&self.opened).push(uri.to_owned());
            sleep(ms(self.opening.load(Ordering::Acquire))).await;
            let Ok(ParsedUri::Watch { entry, .. }) = parse_uri(uri) else {
                return Err("not a watch link".to_owned());
            };
            Ok(OpenUri::Watch {
                entry: Entry {
                    availability: None,
                    key: "k1".to_owned(),
                    id: entry.id,
                    title: entry.title,
                    size: 5000,
                    sha256: String::new(),
                    local: false,
                    pinned: None,
                    cached_bytes: 0,
                    copy_bytes: 0,
                    listed_bytes: None,
                    private_entry: false,
                    epoch: 0,
                    locked: false,
                    source: String::new(),
                    source_kind: String::new(),
                    music: None,
                    season: None,
                    episode: None,
                    series_key: String::new(),
                    base_title: String::new(),
                    year: None,
                    stream_url: "/v1/blob".to_owned(),
                    magnet_url: String::new(),
                },
            })
        })
    }

    fn private_routing(&self) -> bool {
        self.private.load(Ordering::Acquire)
    }

    fn meta(&self) -> Option<Arc<dyn ExternalMeta>> {
        None
    }

    fn vault_locked(&self) -> BoxFuture<'static, bool> {
        Box::pin(async { false })
    }

    fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
        Box::pin(async { Ok(AccountState::default()) })
    }

    fn account_put(&self, _key: String, _value: Value) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn search_magnets<'a>(
        &'a self,
        _query: MagnetQuery,
    ) -> BoxFuture<'a, Result<Vec<MagnetHit>, String>> {
        Box::pin(async {
            sleep(ms(self.magnets.load(Ordering::Acquire))).await;
            Ok(self.release.clone().into_iter().collect())
        })
    }
}

/// The torrent engine: every release plays, or none does.
struct Torrents {
    plays: bool,
    /// How long a release takes to resolve or to fail, in ms.
    takes: AtomicU64,
}

impl NativeTorrentResolver for Torrents {
    fn resolve_magnet<'a>(
        &'a self,
        _magnet: &'a str,
        _opts: TorrentResolveOptions,
    ) -> BoxFuture<'a, Result<ResolvedTorrent, ExternalError>> {
        Box::pin(async {
            sleep(ms(self.takes.load(Ordering::Acquire))).await;
            if !self.plays {
                return Err(ExternalError::new(502, "no peers"));
            }
            Ok(ResolvedTorrent {
                url: String::new(),
                session_id: Some("sess-1".to_owned()),
                filename: "salt.mkv".to_owned(),
                size_bytes: 1024,
                provider: "bittorrent".to_owned(),
            })
        })
    }
}

/// A release of the film in the torrent index.
fn release() -> MagnetHit {
    let hash = "e".repeat(40);
    MagnetHit {
        id: "p2p-1".to_owned(),
        kind: "magnet".to_owned(),
        source_kind: "p2p-magnet".to_owned(),
        provider_type: "magnet-index".to_owned(),
        playable: true,
        cached: false,
        info_hash: hash.clone(),
        file_idx: Some(0),
        imdb_id: "tt9900001".to_owned(),
        media_type: "movie".to_owned(),
        season: None,
        episode: None,
        title: "Salt Meridian".to_owned(),
        display_title: "Salt Meridian".to_owned(),
        release_name: "Salt.Meridian.2021.1080p.BluRay.x264-GRP".to_owned(),
        filename: "salt.mkv".to_owned(),
        size_bytes: 1024,
        seeders: 50,
        quality: "1080p".to_owned(),
        resolution: "1080p".to_owned(),
        trackers: Vec::new(),
        magnet: format!("magnet:?xt=urn:btih:{hash}"),
        magnet_url: format!("magnet:?xt=urn:btih:{hash}"),
        updated_at: 0,
        relays: 1,
        exact: true,
        indexers: Vec::new(),
    }
}

/// How a relay is found and answers.
#[derive(Default)]
struct How {
    films: &'static [Film],
    delay: u64,
    /// Found on the LAN, not on the search topic.
    lan: bool,
    /// With a real relay's limit on questions.
    real: bool,
}

/// What a relay was asked: the id, or the words of a search without one.
type Asked = Arc<Mutex<Vec<String>>>;

struct Stage {
    host: Arc<FakeHost>,
    torrents: Arc<Torrents>,
    gs: GlobalSearch,
    device: Arc<Device>,
    external: Arc<ExternalHost>,
    served: Vec<ServeHandle>,
    _dir: tempfile::TempDir,
}

async fn stage_with(release: Option<MagnetHit>, plays: bool) -> Stage {
    let host = FakeHost::new().await;
    let gs = GlobalSearch::new(host.clone());
    let device = Arc::new(Device {
        gs: gs.clone(),
        opened: Mutex::new(Vec::new()),
        release,
        private: AtomicBool::new(false),
        magnets: AtomicU64::new(0),
        opening: AtomicU64::new(0),
    });
    let torrents = Arc::new(Torrents {
        plays,
        takes: AtomicU64::new(0),
    });
    let dir = tempfile::tempdir().expect("tempdir");
    let node: Arc<dyn ExternalNode> = device.clone();
    let external = ExternalHost::open(ExternalOptions {
        node: Arc::new(move || Some(node.clone())),
        native_torrent_resolver: Some(torrents.clone()),
        ..ExternalOptions::with_defaults(dir.path().join("external"))
    });
    Stage {
        host,
        torrents,
        gs,
        device,
        external,
        served: Vec::new(),
        _dir: dir,
    }
}

/// A stage without releases, on a clock that `sleep` moves.
async fn stage() -> Stage {
    let stage = stage_with(None, true).await;
    run_clock(&stage.gs);
    stage
}

fn run_clock(gs: &GlobalSearch) {
    let gs = gs.clone();
    tokio::spawn(async move {
        loop {
            sleep(ms(20)).await;
            age(&gs, ms(20));
        }
    });
}

impl Stage {
    fn connect(&mut self, how: How) -> Asked {
        let (client, server) = mux_pair();
        let asked = Asked::default();
        let log = asked.clone();
        let stamps = Arc::new(Mutex::new(VecDeque::new()));
        let on_request: RequestHandler = Arc::new(move |_, message, _| {
            let (log, stamps) = (log.clone(), stamps.clone());
            let How {
                films, delay, real, ..
            } = how;
            Box::pin(async move {
                let Body::SearchQuery(query) = message else {
                    return Err("not a search query".into());
                };
                let by_id = !query.mid.is_empty();
                let question = if by_id { &query.mid } else { &query.q };
                lock(&log).push(question.clone());
                let now = tokio::time::Instant::now().into_std();
                if real && over_limit(&mut lock(&stamps), PER_CHANNEL, now) {
                    return Err("busy".into());
                }
                sleep(ms(delay)).await;
                let hits = films
                    .iter()
                    .filter(|film| {
                        if by_id {
                            film.id == query.mid
                        } else {
                            film.title.to_lowercase().contains(&query.q)
                        }
                    })
                    .map(|film| SearchHit { uri: uri_of(film) })
                    .collect();
                Ok(SearchHits { hits }.into())
            })
        });
        self.served.push(serve_channel(
            &server,
            &SEARCH,
            ControlHandlers {
                handled: 1,
                on_request: Some(on_request),
                on_event: None,
                on_open: None,
                on_close: None,
            },
        ));
        server.ready();
        client.ready();
        let peer = 0x11 + self.served.len() as u8;
        let topics = if how.lan {
            Vec::new()
        } else {
            vec![*SEARCH_TOPIC]
        };
        let conn = ConnectionHandle::for_test([peer; 32], client, how.lan, topics);
        lock(&self.host.conns).push(conn.clone());
        self.gs.connected(conn);
        asked
    }

    /// Four relays that lack every film: as many as one search asks.
    fn connect_four(&mut self) {
        for _ in 0..4 {
            self.connect(How::default());
        }
    }

    fn press(&self) -> Press {
        self.press_for(&SALT)
    }

    /// One press of Play: what it ends with, and after how long.
    fn press_for(&self, film: &Film) -> Press {
        let gone = Arc::new(AtomicBool::new(false));
        let (external, left) = (self.external.clone(), gone.clone());
        let request = json!({ "id": film.id, "title": base_title(film) });
        let task = tokio::spawn(async move {
            let from = tokio::time::Instant::now();
            let gone = move || left.load(Ordering::Acquire);
            let out = match external.resolve_play_until(request, &gone).await {
                Ok(PlayResponse::PearTube { entry, .. }) => entry.title,
                Ok(PlayResponse::External { provider, .. }) => provider,
                Err(error) => format!("{} {}", error.status, error.message),
            };
            (out, from.elapsed().as_millis() as u64)
        });
        Press { task, gone }
    }

    /// The titles that a search for the words of `film` returns.
    async fn search(&self, film: &Film) -> Vec<String> {
        settle(self.start_search(film, None)).await
    }

    fn start_search(&self, film: &Film, id: Option<&'static str>) -> JoinHandle<Vec<String>> {
        let (gs, words) = (self.gs.clone(), base_title(film));
        tokio::spawn(async move {
            let id = id.map(|id| json!(id));
            gs.search_with_mode(&words, id.as_ref(), 0, SearchMode::Foreground)
                .await
                .unwrap_or_default()
                .iter()
                .map(|row| row["title"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
    }

    /// An app that has searched before, as after a minute of use.
    async fn warm_up(&self) {
        let _ = self
            .gs
            .search_global("something else", None, 0)
            .await
            .expect("a first search");
        sleep(ms(5000)).await;
    }

    fn opened(&self) -> usize {
        lock(&self.device.opened).len()
    }

    fn lookups(&self) -> usize {
        self.gs.inner.lookups.load(Ordering::Acquire)
    }
}

struct Press {
    task: JoinHandle<(String, u64)>,
    /// Set once the caller has gone.
    gone: Arc<AtomicBool>,
}

impl Press {
    fn cancel(&self) {
        self.gone.store(true, Ordering::Release);
    }

    async fn end(self) -> (String, u64) {
        settle(self.task).await
    }
}

async fn settle<T>(task: JoinHandle<T>) -> T {
    timeout(LIMIT, task)
        .await
        .expect("the call settles")
        .expect("the call does not panic")
}

/// The title as a player asks for it: without the year.
fn base_title(film: &Film) -> String {
    film.title.split(" (").next().unwrap_or_default().to_owned()
}

fn uri_of(film: &Film) -> String {
    format_watch_uri(
        &WatchEntry {
            id: film.id.to_owned(),
            title: film.title.to_owned(),
            sha256: Some(film.hex.repeat(64)),
            blobs: film.hex.repeat(64),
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
    )
}

fn asked(log: &Asked) -> Vec<String> {
    lock(log).clone()
}

#[track_caller]
fn between(took: u64, from: u64, to: u64) {
    assert!(
        (from..=to).contains(&took),
        "expected {from} to {to} ms, took {took} ms"
    );
}

async fn a_late_peer_plays_at_once(lan: bool) {
    let mut stage = stage().await;
    let playing = stage.press();
    sleep(ms(2500)).await;
    let log = stage.connect(How {
        films: &[SALT],
        lan,
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, 2500, 2800);
    assert_eq!(asked(&log), [SALT.id], "asked once");
    assert_eq!(stage.opened(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_relay_that_comes_online_after_the_search_plays_at_once() {
    a_late_peer_plays_at_once(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_lan_peer_that_comes_online_after_the_search_plays_at_once() {
    a_late_peer_plays_at_once(true).await;
}

async fn a_slow_answer_plays(connected_before: bool) {
    let slow = || How {
        films: &[SALT],
        delay: 2600,
        ..How::default()
    };
    let mut stage = stage().await;
    let mut log = None;
    if connected_before {
        stage.warm_up().await;
        log = Some(stage.connect(slow()));
        sleep(ms(5000)).await;
    }
    let before = log.as_ref().map_or(0, |log| asked(log).len());
    let playing = stage.press();
    let log = log.unwrap_or_else(|| stage.connect(slow()));
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, 2600, 2900);
    assert_eq!(asked(&log)[before..], [SALT.id], "asked once");
}

#[tokio::test(start_paused = true)]
async fn a_relay_that_connects_at_the_press_and_answers_late_plays() {
    a_slow_answer_plays(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_relay_connected_before_the_press_that_answers_late_plays() {
    a_slow_answer_plays(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_relay_plays_when_the_release_found_elsewhere_fails() {
    let mut stage = stage_with(Some(release()), false).await;
    run_clock(&stage.gs);
    let playing = stage.press();
    sleep(ms(2500)).await;
    stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    assert_eq!(playing.end().await.0, SALT.title);
}

#[tokio::test(start_paused = true)]
async fn a_release_that_fails_with_no_late_relay_still_says_why() {
    let stage = stage_with(Some(release()), false).await;
    run_clock(&stage.gs);
    let (out, _) = stage.press().end().await;
    assert!(out.starts_with("502 "), "{out}");
    assert!(out.contains("no peers"), "{out}");
}

/// A search asks four relays, and more only while a Play waits.
async fn a_fifth_relay_plays(at: u64) {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect_four();
    sleep(ms(at)).await;
    let log = stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, at.max(1980), at.max(1980) + 300);
    assert_eq!(asked(&log), [SALT.id], "asked once");
}

#[tokio::test(start_paused = true)]
async fn a_fifth_relay_that_connects_during_the_search_plays() {
    a_fifth_relay_plays(500).await;
}

#[tokio::test(start_paused = true)]
async fn a_fifth_relay_that_connects_during_the_wait_plays() {
    a_fifth_relay_plays(2500).await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_answer_of_a_fifth_connected_relay_is_not_taken_for_a_no() {
    let mut stage = stage().await;
    stage.warm_up().await;
    stage.connect_four();
    stage.connect(How {
        films: &[SALT],
        delay: 2600,
        ..How::default()
    });
    sleep(ms(11_000)).await;
    let (out, took) = stage.press().end().await;
    assert_eq!(out, SALT.title);
    between(took, 2600, 2900);
}

#[tokio::test(start_paused = true)]
async fn a_film_that_opens_slowly_does_not_keep_the_extra_relays() {
    let mut stage = stage().await;
    stage.device.opening.store(1000, Ordering::Release);
    let playing = stage.press();
    stage.connect_four();
    sleep(ms(2400)).await;
    stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    sleep(ms(500)).await;
    assert_eq!(stage.opened(), 1, "the film is opening");
    let log = stage.connect(How::default());
    assert_eq!(playing.end().await.0, SALT.title);
    assert!(asked(&log).is_empty(), "the wait is over");
}

/// A magnet index that finds nothing takes 2 s. The app asks it after the relays, so its one more
/// lookup comes 4 s after the press, and the wait ends 3 s later.
async fn stage_with_slow_magnets() -> Stage {
    let stage = stage().await;
    stage.device.magnets.store(2000, Ordering::Release);
    stage
}

#[tokio::test(start_paused = true)]
async fn the_one_more_lookup_comes_4_s_after_the_press() {
    let stage = stage_with_slow_magnets().await;
    let playing = stage.press();
    sleep(ms(3900)).await;
    assert_eq!(stage.lookups(), 1, "too early");
    sleep(ms(200)).await;
    assert_eq!(stage.lookups(), 2, "too late");
    let (out, took) = playing.end().await;
    assert_eq!(out, NOT_FOUND);
    between(took, 6980, 7200);
    assert_eq!(stage.lookups(), 2, "one more, not two");
}

/// The app looks again only after the releases failed: 2 s, 2 s and 1.5 s after the press.
#[tokio::test(start_paused = true)]
async fn the_one_more_lookup_comes_after_a_release_that_fails_slowly() {
    let stage = stage_with(Some(release()), false).await;
    run_clock(&stage.gs);
    stage.device.magnets.store(2000, Ordering::Release);
    stage.torrents.takes.store(1500, Ordering::Release);
    let playing = stage.press();
    sleep(ms(5400)).await;
    assert_eq!(stage.lookups(), 1, "too early");
    sleep(ms(200)).await;
    assert_eq!(stage.lookups(), 2, "too late");
    let (out, took) = playing.end().await;
    assert!(out.starts_with("502 "), "{out}");
    between(took, 8480, 8700);
    assert_eq!(stage.lookups(), 2, "one more, not two");
}

#[tokio::test(start_paused = true)]
async fn a_relay_that_the_one_more_lookup_finds_has_time_to_answer() {
    let mut stage = stage_with_slow_magnets().await;
    let playing = stage.press();
    sleep(ms(4300)).await;
    stage.connect(How {
        films: &[SALT],
        delay: 2400,
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, 6700, 6900);
}

#[tokio::test(start_paused = true)]
async fn a_relay_that_connects_before_the_one_more_lookup_plays_at_once() {
    let mut stage = stage_with_slow_magnets().await;
    let playing = stage.press();
    stage.connect_four();
    sleep(ms(2500)).await;
    stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, 2500, 2800);
}

/// The search itself takes 2 s, as before, then Play waits 3 s.
async fn a_film_nobody_has(relay: Option<How>) {
    let mut stage = stage().await;
    let playing = stage.press();
    let log = relay.map(|how| stage.connect(how));
    let (out, took) = playing.end().await;
    assert_eq!(out, NOT_FOUND);
    between(took, 4980, 5200);
    assert_eq!(stage.lookups(), 2);
    sleep(ms(10_000)).await;
    assert_eq!(stage.lookups(), 2, "and nothing looks later");
    if let Some(log) = log {
        assert_eq!(asked(&log), [SALT.id], "asked once");
    }
}

#[tokio::test(start_paused = true)]
async fn a_film_nobody_has_with_no_relay_ends_after_one_more_lookup() {
    a_film_nobody_has(None).await;
}

#[tokio::test(start_paused = true)]
async fn a_film_nobody_has_with_a_relay_that_lacks_it_ends_after_one_more_lookup() {
    a_film_nobody_has(Some(How::default())).await;
}

#[tokio::test(start_paused = true)]
async fn a_film_nobody_has_with_a_silent_relay_ends_after_one_more_lookup() {
    a_film_nobody_has(Some(How {
        delay: 60_000,
        ..How::default()
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn two_quick_presses_share_one_more_lookup() {
    let stage = stage().await;
    let first = stage.press();
    sleep(ms(100)).await;
    let second = stage.press();
    first.end().await;
    second.end().await;
    assert_eq!(stage.lookups(), 2);
}

#[tokio::test(start_paused = true)]
async fn another_search_during_the_wait_still_looks_for_new_relays() {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect(How::default());
    sleep(ms(2900)).await;
    let before = stage.lookups();
    let other = stage.start_search(&HARBOUR, None);
    sleep(ms(200)).await;
    stage.connect(How {
        films: &[HARBOUR],
        real: true,
        ..How::default()
    });
    assert_eq!(settle(other).await, [HARBOUR.title]);
    assert_eq!(stage.lookups(), before + 1);
    let (_, took) = playing.end().await;
    between(took, 2900, 3000);
}

#[tokio::test(start_paused = true)]
async fn a_newer_search_ends_the_wait_and_keeps_the_late_relay() {
    let mut stage = stage().await;
    let playing = stage.press();
    sleep(ms(2500)).await;
    let other = stage.start_search(&HARBOUR, None);
    sleep(ms(500)).await;
    let log = stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, NOT_FOUND);
    between(took, 2500, 2600);
    settle(other).await;
    sleep(ms(10_000)).await;
    assert!(!asked(&log).contains(&SALT.id.to_owned()));
    assert_eq!(stage.opened(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_play_leaves_the_relay_free_for_two_searches_and_a_third_film() {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect(How {
        films: &[HARBOUR, FERN, ORCHARD],
        real: true,
        ..How::default()
    });
    assert_eq!(playing.end().await.0, NOT_FOUND);
    for film in [HARBOUR, FERN] {
        assert_eq!(stage.search(&film).await, [film.title]);
    }
    assert_eq!(stage.press_for(&ORCHARD).end().await.0, ORCHARD.title);
}

/// A relay answers four questions in 10 s, so the Play that ended must not ask one that connects
/// later.
async fn an_ended_play_asks_no_new_relay(cancel: bool) {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect_four();
    sleep(ms(2400)).await;
    if cancel {
        playing.cancel();
    }
    assert_eq!(playing.end().await.0, NOT_FOUND);
    for conn in std::mem::take(&mut *lock(&stage.host.conns)) {
        conn.mux().destroy();
    }
    sleep(ms(100)).await;
    stage.connect(How {
        films: &[HARBOUR, FERN, ORCHARD],
        real: true,
        ..How::default()
    });
    for film in [HARBOUR, FERN, ORCHARD] {
        assert_eq!(stage.search(&film).await, [film.title]);
    }
    assert_eq!(stage.press_for(&ORCHARD).end().await.0, ORCHARD.title);
}

#[tokio::test(start_paused = true)]
async fn after_the_404_a_new_relay_is_free_for_three_searches_and_a_play() {
    an_ended_play_asks_no_new_relay(false).await;
}

#[tokio::test(start_paused = true)]
async fn after_a_cancel_a_new_relay_is_free_for_three_searches_and_a_play() {
    an_ended_play_asks_no_new_relay(true).await;
}

/// Two presses share one search; the first is cancelled, then a fifth relay connects.
#[tokio::test(start_paused = true)]
async fn the_second_press_still_plays_a_fifth_relay_once_the_first_ended() {
    let mut stage = stage().await;
    let first = stage.press();
    stage.connect_four();
    sleep(ms(600)).await;
    let second = stage.press();
    sleep(ms(1900)).await;
    first.cancel();
    assert_eq!(first.end().await.0, NOT_FOUND);
    sleep(ms(500)).await;
    let log = stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    assert_eq!(second.end().await.0, SALT.title);
    assert_eq!(asked(&log), [SALT.id], "asked once");
}

/// The answer that comes after the end is not opened.
async fn the_wait_ends(end: impl FnOnce(&Stage, &Press)) {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect(How {
        films: &[SALT],
        delay: 2800,
        ..How::default()
    });
    sleep(ms(2400)).await;
    end(&stage, &playing);
    let (out, took) = playing.end().await;
    assert_eq!(out, NOT_FOUND);
    between(took, 2400, 2500);
    sleep(ms(10_000)).await;
    assert_eq!(stage.opened(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_wait() {
    the_wait_ends(|_, playing| playing.cancel()).await;
}

#[tokio::test(start_paused = true)]
async fn a_close_ends_the_wait() {
    the_wait_ends(|stage, _| stage.gs.close()).await;
}

/// The node closes its search only after its store and its vault.
#[tokio::test(start_paused = true)]
async fn a_node_that_starts_to_close_ends_the_wait() {
    the_wait_ends(|stage, _| stage.host.closing.store(true, Ordering::Release)).await;
}

#[tokio::test(start_paused = true)]
async fn a_suspend_ends_the_wait() {
    the_wait_ends(|stage, _| stage.gs.suspend()).await;
}

#[tokio::test(start_paused = true)]
async fn a_press_before_a_suspend_stays_ended_when_the_same_search_goes_on() {
    let mut stage = stage().await;
    let playing = stage.press();
    let log = stage.connect(How {
        films: &[SALT],
        delay: 2800,
        lan: true,
        ..How::default()
    });
    // Between two reads of the wait, so that the same search is on again at the next one.
    sleep(ms(2420)).await;
    stage.gs.suspend();
    let same = stage.start_search(&SALT, Some(SALT.id));
    assert_eq!(playing.end().await.0, NOT_FOUND);
    assert_eq!(settle(same).await, [SALT.title]);
    assert_eq!(asked(&log), [SALT.id], "on the question that was open");
    sleep(ms(10_000)).await;
    assert_eq!(stage.opened(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_press_before_a_suspend_stays_ended_and_a_new_press_plays() {
    let mut stage = stage().await;
    let playing = stage.press();
    sleep(ms(2400)).await;
    stage.gs.suspend();
    sleep(ms(600)).await;
    let again = stage.press();
    sleep(ms(500)).await;
    stage.connect(How {
        films: &[SALT],
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, NOT_FOUND);
    between(took, 2400, 2500);
    assert_eq!(again.end().await.0, SALT.title);
    sleep(ms(10_000)).await;
    assert_eq!(stage.opened(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_relay_that_answers_at_once_is_not_slower() {
    let mut stage = stage().await;
    let playing = stage.press();
    stage.connect(How {
        films: &[SALT],
        delay: 100,
        ..How::default()
    });
    let (out, took) = playing.end().await;
    assert_eq!(out, SALT.title);
    between(took, 100, 400);
}

#[tokio::test(start_paused = true)]
async fn a_release_found_elsewhere_does_not_wait_for_the_relays() {
    let stage = stage_with(Some(release()), true).await;
    run_clock(&stage.gs);
    let (out, took) = stage.press().end().await;
    assert_eq!(out, "bittorrent");
    between(took, 1980, 2100);
}

#[tokio::test(start_paused = true)]
async fn a_prewarm_does_not_wait_for_late_relays() {
    let mut stage = stage().await;
    let from = tokio::time::Instant::now();
    let external = stage.external.clone();
    let warming = tokio::spawn(async move {
        external
            .prewarm_play(json!({ "id": SALT.id, "title": base_title(&SALT) }))
            .await
            .ok
    });
    sleep(ms(1)).await;
    let log = stage.connect(How::default());
    assert!(!settle(warming).await);
    between(from.elapsed().as_millis() as u64, 1980, 2100);
    assert_eq!(asked(&log), [SALT.id]);
}

#[tokio::test(start_paused = true)]
async fn a_play_with_private_routing_asks_no_relay_and_does_not_wait() {
    let mut stage = stage().await;
    stage.device.private.store(true, Ordering::Release);
    let log = stage.connect(How::default());
    let (out, took) = stage.press().end().await;
    assert!(out.starts_with("403 "), "{out}");
    between(took, 0, 100);
    assert!(asked(&log).is_empty());
}

/// Sends Play over HTTP to `stage`, on a connection that the caller holds.
async fn play_over_http(stage: &Stage) -> (crate::http::ApiServer, tokio::net::TcpStream) {
    let api = Arc::new(crate::http::Api::<crate::node::core::CoreNode>::new(
        crate::http::Options {
            external: Some(stage.external.clone()),
            ..Default::default()
        },
    ));
    let server = api
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind the API");
    let mut client = tokio::net::TcpStream::connect(server.addr())
        .await
        .expect("connect");
    let body = json!({ "id": SALT.id, "title": base_title(&SALT) }).to_string();
    let request = format!(
        "POST /v1/external/play HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    client.write_all(request.as_bytes()).await.expect("send");
    (server, client)
}

/// On the real clock, because the requests go over real sockets.
#[tokio::test]
async fn play_over_http_stops_waiting_when_its_client_leaves() {
    // After the 2 s of the search, and before the 3 s limit of a question: 500 ms from both.
    let slow = || How {
        films: &[SALT],
        delay: 2500,
        ..How::default()
    };
    let (mut kept, mut left) = (stage_with(None, true).await, stage_with(None, true).await);
    let (_kept_server, mut kept_client) = play_over_http(&kept).await;
    let (_left_server, left_client) = play_over_http(&left).await;
    for stage in [&kept, &left] {
        timeout(LIMIT, async {
            while lock(&stage.gs.inner.state).current.is_none() {
                sleep(ms(5)).await;
            }
        })
        .await
        .expect("Play searches");
    }
    kept.connect(slow());
    left.connect(slow());
    sleep(ms(1000)).await;
    drop(left_client);
    let mut reply = String::new();
    timeout(LIMIT, kept_client.read_to_string(&mut reply))
        .await
        .expect("a reply")
        .expect("read the reply");
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert_eq!(kept.opened(), 1);
    sleep(ms(1000)).await;
    assert_eq!(left.opened(), 0, "nobody waits for this film");
}
