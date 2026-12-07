//! The tests of the app's `test/discover-storyboard.test.js` that need a Discover host: a watch
//! that carries a storyboard, the `storyboardOnly` follow-up, and the privacy check of the HTTP
//! API and of the IPC commands.
//!
//! A local server stands in for YouTube and records each request, so a test can prove that a
//! refused request made no outbound request.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;

use super::*;
use crate::http::{Api, ApiServer, Options};
use crate::ipc_schema::peartube_ipc::{ArtGetReq, ArtGetRes};
use crate::peer_commands::PeerCommands;

const VIDEO_URL: &str = "https://www.youtube.com/watch?v=AbCdEfGh123";
/// The longest wait for one reply, so a stuck server fails the test and not the test run.
const LIMIT: Duration = Duration::from_secs(20);

/// What the stand-in for YouTube saw, and how it answers a player request.
#[derive(Default)]
struct Seen {
    player_requests: AtomicUsize,
    /// The path and query of each storyboard sheet request.
    sheet_requests: Mutex<Vec<String>>,
    /// While set, a player request gets the 403 of the bot gate.
    player_refused: AtomicBool,
    /// While set, a player reply omits `streamingData` so only metadata and storyboards return.
    player_omit_streams: AtomicBool,
    /// How long the stand-in holds a player reply, in milliseconds.
    player_delay_ms: AtomicU64,
}

/// A local HTTP server that answers as YouTube does for one video with chapters.
struct FakeYoutube {
    base: String,
    seen: Arc<Seen>,
    accept: tokio::task::JoinHandle<()>,
}

impl Drop for FakeYoutube {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

impl FakeYoutube {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the stand-in server binds a local port");
        let port = listener
            .local_addr()
            .expect("the stand-in server has an address")
            .port();
        let base = format!("http://127.0.0.1:{port}");
        let seen = Arc::new(Seen::default());
        let accept = tokio::spawn({
            let base = base.clone();
            let seen = Arc::clone(&seen);
            async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let base = base.clone();
                    let seen = Arc::clone(&seen);
                    tokio::spawn(async move {
                        let service = service_fn(move |request: Request<Incoming>| {
                            answer(Arc::clone(&seen), base.clone(), request)
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        });
        Self { base, seen, accept }
    }

    fn player_requests(&self) -> usize {
        self.seen.player_requests.load(Ordering::SeqCst)
    }

    fn sheet_requests(&self) -> Vec<String> {
        self.seen
            .sheet_requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

/// The storyboard spec of the video. L0: one 48 px sheet. L1: 80 px, 2 sheets. L2: 160 px, a 5x5
/// grid and 60 frames, so 3 sheets. L3: 640 px, which is too wide. The sheets are on the stand-in
/// server, so a sheet request never leaves this device.
fn spec(base: &str) -> String {
    let sheets = format!("{base}/sb/AbCdEfGh123/storyboard3_L$L/$N.jpg?sqp=abc");
    [
        sheets.as_str(),
        "48#27#100#10#10#0#default#rs$zero",
        "80#45#120#10#10#5000#M$M#rs$one",
        "160#90#60#5#5#10000#M$M#rs$two",
        "640#360#60#2#2#10000#M$M#rs$big",
    ]
    .join("|")
}

fn player_reply(base: &str) -> Value {
    json!({
        "playabilityStatus": { "status": "OK" },
        "videoDetails": {
            "videoId": "AbCdEfGh123",
            "title": "Chaptered Video",
            "author": "Creator",
            "lengthSeconds": "600",
            "shortDescription": "0:00 Intro\n2:00 Middle\n8:00 Credits",
        },
        "streamingData": {
            "formats": [{
                "itag": 18,
                "height": 360,
                "url": format!("{base}/v.mp4"),
                "contentLength": "100",
                "mimeType": "video/mp4",
            }],
        },
        "storyboards": { "playerStoryboardSpecRenderer": { "spec": spec(base) } },
    })
}

fn reply(status: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(Full::new(body.into()))
        .expect("the stand-in server builds a valid reply")
}

async fn answer(
    seen: Arc<Seen>,
    base: String,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    if path == "/youtubei/v1/player" {
        seen.player_requests.fetch_add(1, Ordering::SeqCst);
        if seen.player_refused.load(Ordering::SeqCst) {
            return Ok(reply(StatusCode::FORBIDDEN, "text/plain", "bot gate"));
        }
        let delay = Duration::from_millis(seen.player_delay_ms.load(Ordering::SeqCst));
        tokio::time::sleep(delay).await;
        let mut player = player_reply(&base);
        if seen.player_omit_streams.load(Ordering::SeqCst)
            && let Some(obj) = player.as_object_mut()
        {
            obj.remove("streamingData");
        }
        return Ok(reply(
            StatusCode::OK,
            "application/json",
            player.to_string(),
        ));
    }
    if path == "/youtubei/v1/next" {
        return Ok(reply(StatusCode::OK, "application/json", "{}"));
    }
    if path.starts_with("/sb/") {
        let asked = request
            .uri()
            .path_and_query()
            .map_or(path.as_str(), |full| full.as_str())
            .to_owned();
        seen.sheet_requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(asked);
        return Ok(reply(StatusCode::OK, "image/webp", "RIFF0000WEBPVP8 "));
    }
    Ok(reply(StatusCode::NOT_FOUND, "text/plain", ""))
}

/// A Discover host whose YouTube requests go to the stand-in server. `ubit` is the path of the
/// ubit program, or empty for none.
fn host(storage: &Path, youtube: &FakeYoutube, ubit: &str) -> Arc<DiscoverHost> {
    let mut config = DiscoverVideoConfig::new(true);
    config.youtube_api_base = youtube.base.clone();
    config.ubit_bin = ubit.to_owned();
    Arc::new(DiscoverHost {
        file: storage.join("discover.json"),
        allow_private_urls: true,
        ubit_config_dir: String::new(),
        ubit_bin: ubit.to_owned(),
        get_node: Arc::new(|| None),
        get_mirror: Arc::new(|| None),
        state: Mutex::new(State::default()),
        video: DiscoverVideo::new(config),
    })
}

/// The API of a relay that has no node yet. `blocked` stands for its P2P-only metadata setting,
/// which is one of the two privacy modes.
fn api(discover: Arc<DiscoverHost>, blocked: &Arc<AtomicBool>) -> Arc<Api<CoreNode>> {
    let blocked = Arc::clone(blocked);
    Arc::new(Api::new(Options {
        discover: Some(discover),
        p2p_only_metadata: Some(Arc::new(move || blocked.load(Ordering::SeqCst))),
        ..Default::default()
    }))
}

/// One watch of the host, under the time limit.
async fn watch(discover: &DiscoverHost, payload: Value) -> Value {
    tokio::time::timeout(LIMIT, discover.watch(payload))
        .await
        .expect("the watch answers in time")
        .expect("the watch succeeds")
}

/// The sheet paths of the storyboard in a watch reply.
fn sheets_of(reply: &Value) -> Vec<String> {
    reply["storyboard"]["sheets"]
        .as_array()
        .map(|sheets| {
            sheets
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// The thumb token at the end of a sheet path.
fn token_of(sheet: &str) -> &str {
    sheet.rsplit('/').next().unwrap_or(sheet)
}

struct ApiReply {
    status: StatusCode,
    content_type: String,
    body: Bytes,
}

/// One request to the API from this device, as the page of the app sends it.
async fn call(server: &ApiServer, method: Method, path: &str, body: Option<Value>) -> ApiReply {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut request = Request::builder()
        .method(method)
        .uri(format!("{}{path}", server.url()));
    let payload = match body {
        Some(value) => {
            request = request.header("content-type", "application/json");
            Bytes::from(value.to_string())
        }
        None => Bytes::new(),
    };
    let request = request
        .body(Full::new(payload))
        .expect("the request is valid");
    tokio::time::timeout(LIMIT, async {
        let reply = client.request(request).await.expect("the API answers");
        let status = reply.status();
        let content_type = reply
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let body = reply
            .into_body()
            .collect()
            .await
            .expect("the API sends its full reply")
            .to_bytes();
        ApiReply {
            status,
            content_type,
            body,
        }
    })
    .await
    .expect("the API answers in time")
}

/// One `POST /v1/discover/watch`, and its JSON reply.
async fn post_watch(server: &ApiServer, payload: Value) -> Value {
    let reply = call(server, Method::POST, "/v1/discover/watch", Some(payload)).await;
    assert_eq!(reply.status, StatusCode::OK);
    serde_json::from_slice(&reply.body).expect("the watch reply is JSON")
}

/// One `discover.watch` control command, under the time limit.
async fn control_watch(commands: &PeerCommands, params: Value) -> Value {
    tokio::time::timeout(LIMIT, commands.dispatch_control("discover.watch", params))
        .await
        .expect("the command answers in time")
        .expect("the command succeeds")
}

/// One `discover-thumb` art request, under the time limit.
async fn art(commands: &PeerCommands, id: &str) -> ArtGetRes {
    let request = ArtGetReq {
        kind: "discover-thumb".to_owned(),
        id: id.to_owned(),
        provider: String::new(),
    };
    tokio::time::timeout(LIMIT, commands.get_art(request))
        .await
        .expect("the art request answers in time")
}

#[tokio::test]
async fn youtube_watch_returns_a_storyboard_whose_sheets_are_private_thumb_tokens() {
    let youtube = FakeYoutube::start().await;
    let storage = tempfile::tempdir().expect("a temporary storage directory");
    let discover = host(storage.path(), &youtube, "");

    let watched = watch(&discover, json!({ "url": VIDEO_URL })).await;
    let sheets = sheets_of(&watched);
    assert_eq!(
        watched["storyboard"],
        json!({
            "width": 160,
            "height": 90,
            "cols": 5,
            "rows": 5,
            "count": 60,
            "intervalMs": 10000,
            "sheets": sheets,
        })
    );
    assert_eq!(sheets.len(), 3);
    for sheet in &sheets {
        let token = sheet
            .strip_prefix("/v1/discover/thumb/")
            .expect("a sheet URL is a private thumb path, never the upstream URL");
        assert!(
            token.len() == 20
                && token
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "{sheet} does not end in a thumb token"
        );
    }

    let picture = tokio::time::timeout(LIMIT, discover.thumb(token_of(&sheets[1])))
        .await
        .expect("the sheet answers in time")
        .expect("the sheet request succeeds")
        .expect("the thumb token gives the sheet");
    assert_eq!(picture.content_type, "image/webp");
    assert_eq!(
        youtube.sheet_requests(),
        ["/sb/AbCdEfGh123/storyboard3_L2/M1.jpg?sqp=abc&sigh=rs$two"],
        "the thumb token fetches the signed sheet URL"
    );
}

/// Reaches ubit through the 5-minute bypass window in which the engine sets InnerTube aside
/// after a refused player request.
#[cfg(unix)]
#[tokio::test]
async fn ubit_watch_replies_at_once_and_a_storyboard_only_follow_up_brings_the_frames() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::Instant;

    /// How long the stand-in holds the player reply that the watch must not wait for.
    const PLAYER_DELAY_MS: u64 = 3000;

    let youtube = FakeYoutube::start().await;
    let storage = tempfile::tempdir().expect("a temporary storage directory");
    let info = storage.path().join("ubit-info.json");
    let ubit_reply = json!({
        "id": "AbCdEfGh123",
        "site": "youtube",
        "title": "Chaptered Video",
        "duration": 600,
        "webpageURL": VIDEO_URL,
        "formats": [{
            "id": "18",
            "height": 360,
            "ext": "mp4",
            "proto": "http",
            "vcodec": "avc1",
            "acodec": "mp4a",
            "url": format!("{}/v.mp4", youtube.base),
        }],
    });
    fs::write(&info, ubit_reply.to_string()).expect("write the ubit reply");
    let ubit = storage.path().join("mock-ubit.sh");
    fs::write(&ubit, format!("#!/bin/sh\ncat '{}'\n", info.display()))
        .expect("write the ubit stand-in");
    fs::set_permissions(&ubit, fs::Permissions::from_mode(0o755))
        .expect("make the ubit stand-in executable");
    let discover = host(storage.path(), &youtube, &ubit.to_string_lossy());

    youtube.seen.player_refused.store(true, Ordering::SeqCst);
    let first = watch(&discover, json!({ "url": VIDEO_URL })).await;
    assert_eq!(first["title"], "Chaptered Video");
    assert_eq!(
        youtube.player_requests(),
        1,
        "the refused InnerTube watch asked the player one time"
    );

    youtube.seen.player_refused.store(false, Ordering::SeqCst);
    youtube
        .seen
        .player_delay_ms
        .store(PLAYER_DELAY_MS, Ordering::SeqCst);
    let started = Instant::now();
    let watched = watch(&discover, json!({ "url": VIDEO_URL })).await;
    let waited = started.elapsed();
    assert_eq!(watched["title"], "Chaptered Video");
    assert!(
        waited < Duration::from_millis(PLAYER_DELAY_MS),
        "the watch reply must not wait for the storyboard (waited {waited:?})"
    );
    assert_eq!(
        youtube.player_requests(),
        1,
        "the watch itself makes no optional InnerTube request"
    );
    assert!(
        watched.get("storyboard").is_none(),
        "a ubit watch reply has no storyboard"
    );

    youtube.seen.player_delay_ms.store(0, Ordering::SeqCst);
    let follow_up = json!({ "url": VIDEO_URL, "storyboardOnly": true });
    let late = watch(&discover, follow_up.clone()).await;
    assert_eq!(
        late["storyboard"]["width"], 160,
        "the follow-up returns the storyboard"
    );
    assert_eq!(
        late.as_object().map(|reply| reply.len()),
        Some(1),
        "the follow-up is not a second watch"
    );
    assert_eq!(youtube.player_requests(), 2);

    let again = watch(&discover, follow_up).await;
    assert_eq!(again, late);
    assert_eq!(
        youtube.player_requests(),
        2,
        "a second follow-up for the same video makes no new player request"
    );
}

#[tokio::test]
async fn http_storyboard_egress_is_checked_against_the_privacy_modes_at_request_time() {
    let youtube = FakeYoutube::start().await;
    let storage = tempfile::tempdir().expect("a temporary storage directory");
    let blocked = Arc::new(AtomicBool::new(false));
    let server = api(host(storage.path(), &youtube, ""), &blocked)
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("the API binds a local port");
    let follow_up = json!({ "url": VIDEO_URL, "storyboardOnly": true });

    let watched = post_watch(&server, json!({ "url": VIDEO_URL })).await;
    let sheets = sheets_of(&watched);
    let sheet = sheets
        .first()
        .expect("the watch reply carries storyboard sheets");

    blocked.store(true, Ordering::SeqCst);
    let players = youtube.player_requests();
    let refused = call(&server, Method::GET, sheet, None).await;
    assert_eq!(
        refused.status,
        StatusCode::NO_CONTENT,
        "a sheet is refused once a privacy mode is on"
    );
    assert!(
        youtube.sheet_requests().is_empty(),
        "no sheet request leaves the relay"
    );
    assert_eq!(
        post_watch(&server, follow_up.clone()).await,
        json!({ "storyboard": null })
    );
    assert_eq!(
        youtube.player_requests(),
        players,
        "no player lookup leaves the relay"
    );

    blocked.store(false, Ordering::SeqCst);
    let allowed = call(&server, Method::GET, sheet, None).await;
    assert_eq!(
        allowed.status,
        StatusCode::OK,
        "the sheet loads again once the mode is off"
    );
    assert_eq!(allowed.content_type, "image/webp");
    assert_eq!(youtube.sheet_requests().len(), 1);
    let again = post_watch(&server, follow_up).await;
    assert!(
        !sheets_of(&again).is_empty(),
        "the storyboardOnly follow-up answers once the mode is off"
    );

    tokio::time::timeout(LIMIT, server.close())
        .await
        .expect("the API closes in time");
}

#[tokio::test]
async fn ipc_storyboard_egress_is_checked_against_the_privacy_modes_at_request_time() {
    let youtube = FakeYoutube::start().await;
    let storage = tempfile::tempdir().expect("a temporary storage directory");
    let blocked = Arc::new(AtomicBool::new(false));
    let commands = PeerCommands::new();
    commands.set_api(Some(api(host(storage.path(), &youtube, ""), &blocked)));
    let follow_up = json!({ "url": VIDEO_URL, "storyboardOnly": true });

    let watched = control_watch(&commands, json!({ "url": VIDEO_URL })).await;
    let sheets = sheets_of(&watched);
    let id = token_of(
        sheets
            .first()
            .expect("the watch reply carries storyboard sheets"),
    );

    blocked.store(true, Ordering::SeqCst);
    let players = youtube.player_requests();
    let refused = art(&commands, id).await;
    assert!(!refused.found, "a privacy mode refuses the sheet");
    assert!(
        youtube.sheet_requests().is_empty(),
        "no sheet request leaves the device"
    );
    assert_eq!(
        control_watch(&commands, follow_up.clone()).await,
        json!({ "storyboard": null })
    );
    assert_eq!(
        youtube.player_requests(),
        players,
        "no player lookup leaves the device"
    );

    blocked.store(false, Ordering::SeqCst);
    let allowed = art(&commands, id).await;
    assert!(allowed.found, "the sheet loads again once the mode is off");
    assert_eq!(allowed.mime, "image/webp");
    let again = control_watch(&commands, follow_up).await;
    assert!(
        !sheets_of(&again).is_empty(),
        "the storyboardOnly follow-up answers once the mode is off"
    );
}

#[tokio::test]
async fn storyboard_only_accepts_streamless_player_reply() {
    let youtube = FakeYoutube::start().await;
    youtube
        .seen
        .player_omit_streams
        .store(true, Ordering::SeqCst);
    let storage = tempfile::tempdir().expect("a temporary storage directory");
    let discover = host(storage.path(), &youtube, "");

    let reply = watch(
        &discover,
        json!({ "url": VIDEO_URL, "storyboardOnly": true }),
    )
    .await;
    assert_eq!(reply["storyboard"]["width"], 160);
    assert_eq!(sheets_of(&reply).len(), 3);
    assert_eq!(youtube.player_requests(), 1);
}
