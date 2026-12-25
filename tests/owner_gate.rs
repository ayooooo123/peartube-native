//! A relay without `PEARTUBE_API_TOKEN` (app `test/owner-gate.test.js`): a request that came through
//! a proxy never owns it, its secrets and every removal are off over the network, loopback included,
//! and saves go on. No route returns the recovery words, whoever asks.

use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use peartube_native::mnemonic::{derive_identity, generate_mnemonic};
use peartube_native::relay::Relay;
use serde_json::{Value, json};

const TOKEN: &str = "synthetic";
const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const JOB: &str = "11111111-1111-4111-8111-111111111111";
/// What a proxy in front of the relay adds.
const PROXY: [(&str, &str); 6] = [
    ("x-forwarded-for", "203.0.113.9"),
    ("x-forwarded-host", "relay.example"),
    ("x-forwarded-proto", "https"),
    ("x-real-ip", "203.0.113.9"),
    ("forwarded", "for=203.0.113.9"),
    ("via", "1.1 proxy"),
];
/// `{key}` stands for [`KEY`].
const NEEDS_TOKEN: [(&str, &str); 42] = [
    ("GET", "/v1/settings"),
    ("PUT", "/v1/settings"),
    ("POST", "/v1/restart"),
    ("GET", "/v1/diagnostics"),
    ("GET", "/v1/identity"),
    ("GET", "/v1/identity?reveal=1"),
    ("POST", "/v1/identity/generate-phrase"),
    ("POST", "/v1/identity/ensure-vault"),
    ("POST", "/v1/identity/epoch"),
    ("POST", "/v1/identity/recover"),
    ("POST", "/v1/identity/writers"),
    ("PATCH", "/v1/identity/writers/{key}"),
    ("DELETE", "/v1/identity/writers/{key}"),
    ("GET", "/v1/vault/status"),
    ("POST", "/v1/vault/passkey/challenge"),
    ("POST", "/v1/vault/setup"),
    ("POST", "/v1/vault/unlock"),
    ("POST", "/v1/vault/lock"),
    ("POST", "/v1/vault/slots"),
    ("DELETE", "/v1/vault/slots/s1"),
    ("GET", "/v1/account/status"),
    ("GET", "/v1/account/state"),
    ("PUT", "/v1/account/item"),
    ("DELETE", "/v1/account/item"),
    ("GET", "/v1/pair/status"),
    ("POST", "/v1/pair/start"),
    ("POST", "/v1/pair/cancel"),
    ("POST", "/v1/pair/accept"),
    ("POST", "/v1/pair/approve"),
    ("POST", "/v1/pair/deny"),
    ("POST", "/v1/pair/join"),
    ("GET", "/v1/external/config"),
    ("PUT", "/v1/external/config"),
    ("POST", "/v1/external/test"),
    ("POST", "/v1/entries/remove"),
    ("POST", "/v1/channel/publish"),
    ("POST", "/v1/cache/clear"),
    ("DELETE", "/v1/sources/{key}"),
    ("DELETE", "/v1/channel/sources/{key}"),
    ("DELETE", "/v1/meta/sources/{key}"),
    ("DELETE", "/v1/discover/creators/c1"),
    ("DELETE", "/v1/cast/receivers/tv1"),
];
/// Bodies the handlers refuse or answer without the internet: what counts is that the gate lets
/// them through.
const STAYS: [(&str, &str, &str); 9] = [
    ("POST", "/v1/acquire", "{}"),
    ("POST", "/v1/mirror", r#"{"plugin":"none"}"#),
    ("POST", "/v1/sources", "{}"),
    ("POST", "/v1/discover/watch", "{}"),
    ("POST", "/v1/external/play", "{}"),
    ("POST", "/v1/cast/play", "{}"),
    ("POST", "/v1/cast/stop", "{}"),
    ("POST", "/v1/chromecast/stop", "{}"),
    (
        "DELETE",
        "/v1/jobs/11111111-1111-4111-8111-111111111111",
        "",
    ),
];

fn env(storage: &std::path::Path, token: Option<&str>) -> HashMap<String, String> {
    let storage = storage.display().to_string();
    [
        ("PEARTUBE_STORAGE", storage.as_str()),
        ("PEARTUBE_API_HOST", "127.0.0.1"),
        ("PEARTUBE_API_PORT", "0"),
        ("PEARTUBE_STREAM_HOST", "127.0.0.1"),
        ("PEARTUBE_STREAM_PORT", "0"),
        ("PEARTUBE_HTTPS_PORT", "0"),
        ("PEARTUBE_BOOTSTRAP", "127.0.0.1:9"),
        ("PEARTUBE_LAN", "0"),
        ("PEARTUBE_CINEMETA_URL", "http://127.0.0.1:9"),
        ("PEARTUBE_ALLOW_PRIVATE_URLS", "1"),
        ("PEARTUBE_CACHE_MAX_GB", "3"),
    ]
    .into_iter()
    .chain(token.map(|t| ("PEARTUBE_API_TOKEN", t)))
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

async fn relay(storage: &std::path::Path, token: Option<&str>) -> (Relay, SocketAddr) {
    let relay = Relay::listen(env(storage, token)).await.expect("listens");
    relay.start().await.expect("node opens");
    let addr = relay.addresses()[0];
    (relay, addr)
}

/// The status and the whole answer, headers included. Status 0: no answer within `wait`. An answer
/// that is still open then (events) is read up to there.
fn send_within(
    addr: SocketAddr,
    (method, path): (&str, &str),
    headers: &[(&str, &str)],
    body: &str,
    wait: Duration,
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).expect("api listens");
    stream.set_read_timeout(Some(wait)).unwrap();
    let extra: String = headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let status = String::from_utf8_lossy(raw.get(9..12).unwrap_or_default())
        .parse()
        .unwrap_or(0);
    (status, raw)
}

fn send(
    addr: SocketAddr,
    route: (&str, &str),
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, Value) {
    let (status, raw) = send_within(addr, route, headers, body, Duration::from_secs(30));
    let text = String::from_utf8_lossy(&raw);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

fn says_how(answer: &Value) -> bool {
    answer["error"]
        .as_str()
        .is_some_and(|error| error.contains("Set PEARTUBE_API_TOKEN"))
}

/// The requests of a test block, so they run beside the relay's own workers.
async fn blocking(run: impl FnOnce() + Send + 'static) {
    if let Err(error) = tokio::task::spawn_blocking(run).await {
        std::panic::resume_unwind(error.into_panic());
    }
}

/// Loopback is refused too: a forwarder on this machine that adds no header (nginx without header
/// lines, a container port) hands a stranger over with the address and `Host` of the owner's curl.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_token_secrets_and_removals_are_off_even_on_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let (relay, addr) = relay(dir.path(), None).await;
    blocking(move || {
        for (method, path) in NEEDS_TOKEN {
            let path = path.replace("{key}", KEY);
            let (status, answer) = send(addr, (method, &path), &[], "{}");
            assert_eq!(status, 403, "{method} {path}: {answer}");
            assert!(says_how(&answer), "{method} {path}: {answer}");
        }
        let (_, status) = send(addr, ("GET", "/v1/status"), &[], "");
        assert_eq!(status["settingsOpen"], false);
        assert_eq!(status["build"], Value::Null, "a stranger learns no build");
        for (method, path, body) in STAYS {
            let (status, answer) = send(addr, (method, path), &[], body);
            assert!(
                status != 0 && status != 401 && status != 403,
                "{method} {path}: {status} {answer}"
            );
        }
    })
    .await;
    relay.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_token_a_request_through_a_proxy_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (relay, addr) = relay(dir.path(), None).await;
    blocking(move || {
        for header in PROXY {
            for (method, path, body) in STAYS {
                let (status, answer) = send(addr, (method, path), &[header], body);
                assert_eq!(status, 403, "{method} {path} with {}: {answer}", header.0);
                assert!(says_how(&answer), "{method} {path}: {answer}");
            }
            let (status, _) = send(addr, ("GET", "/v1/entries"), &[header], "");
            assert_eq!(status, 200, "a read with {}", header.0);
        }
    })
    .await;
    relay.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_a_token_the_owner_passes_through_a_proxy_and_reads_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let (relay, addr) = relay(dir.path(), Some(TOKEN)).await;
    blocking(move || {
        let bearer = format!("Bearer {TOKEN}");
        let mut headers = PROXY.to_vec();
        assert_eq!(send(addr, ("GET", "/v1/settings"), &headers, "").0, 401);
        let (_, status) = send(addr, ("GET", "/v1/status"), &headers, "");
        assert_eq!(status["build"], Value::Null, "a stranger learns no build");
        headers.push(("authorization", &bearer));
        assert_eq!(send(addr, ("GET", "/v1/settings"), &headers, "").0, 200);
        let (_, status) = send(addr, ("GET", "/v1/status"), &headers, "");
        assert_eq!(status["build"]["engine"], "rust");
        assert_eq!(status["build"]["version"], env!("CARGO_PKG_VERSION"));
    })
    .await;
    relay.shutdown().await;
}

/// Serves `file`, whole or by range, to every request.
fn file_server(file: &'static [u8]) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut range = None;
            let mut head_only = false;
            let reader = BufReader::new(stream.try_clone().unwrap());
            for line in reader.lines().map_while(Result::ok) {
                let line = line.to_ascii_lowercase();
                head_only |= line.starts_with("head ");
                if let Some(value) = line.strip_prefix("range: bytes=") {
                    range = value.split_once('-').map(|(from, to)| {
                        let last = file.len() - 1;
                        (
                            from.parse().unwrap_or(0),
                            to.trim().parse().unwrap_or(last).min(last),
                        )
                    });
                }
                if line.is_empty() {
                    break;
                }
            }
            let (from, to) = range.unwrap_or((0, file.len() - 1));
            let state = match range {
                Some(_) => format!(
                    "206 Partial Content\r\nContent-Range: bytes {from}-{to}/{}",
                    file.len()
                ),
                None => "200 OK".to_owned(),
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {state}\r\nContent-Type: video/mp4\r\nAccept-Ranges: bytes\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                to - from + 1
            );
            if !head_only {
                let _ = stream.write_all(&file[from..=to]);
            }
        }
    });
    addr
}

/// The relay an owner updates from v0.5.0 without a token.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_token_a_relay_saves_plays_and_keeps_a_finished_file() {
    let file: &'static [u8] = Vec::leak(b"synthetic video ".repeat(20_000));
    let source = file_server(file);
    let dir = tempfile::tempdir().unwrap();
    let (relay, addr) = relay(dir.path(), None).await;
    blocking(move || {
        let api = |method: &str, path: &str, body: Value| {
            let body = if body.is_null() { String::new() } else { body.to_string() };
            send(addr, (method, path), &[], &body)
        };
        let (_, status) = api("GET", "/v1/status", Value::Null);
        assert_eq!(status["cacheMaxBytes"], 3_000_000_000_u64, "the cache limit needs no token");

        let save = json!({ "id": "clip:one", "title": "One", "source": { "url": format!("http://{source}/one.mp4") } });
        let (status, job) = api("POST", "/v1/acquire", save);
        assert_eq!(status, 200, "{job}");
        let row = format!("/v1/jobs/{}", job["jobId"].as_str().unwrap());
        let mut state = Value::Null;
        for _ in 0..300 {
            state = api("GET", &row, Value::Null).1;
            assert_ne!(state["status"], "failed", "{state}");
            if state["status"] == "done" {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(state["status"], "done", "{state}");
        let library = || api("GET", "/v1/entries", Value::Null).1["results"].clone();
        let entry = library()[0].clone();
        let stream = entry["streamUrl"].as_str().unwrap().to_owned();
        let path = stream.split_once("/v1/").map(|(_, tail)| format!("/v1/{tail}")).unwrap();
        let play = || {
            let (status, raw) =
                send_within(addr, ("GET", &path), &[], "", Duration::from_secs(30));
            assert_eq!(status, 200);
            assert!(raw.ends_with(file), "the saved bytes play");
        };
        play();

        let (status, gone) = api("DELETE", &row, Value::Null);
        assert_eq!((status, gone["status"].as_str()), (200, Some("removed")));
        assert_eq!(library()[0]["key"], entry["key"], "the entry stays");
        play();

        let (status, answer) = api("POST", "/v1/entries/remove", json!({ "key": entry["key"] }));
        assert_eq!(status, 403, "{answer}");
        assert_eq!(library().as_array().map(Vec::len), Some(1));
    })
    .await;
    relay.shutdown().await;
}

/// Standard output of the relay process up to its first start step.
fn start_lines(token: Option<&str>) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_peartube-relay"))
        .env_clear()
        .envs(env(dir.path(), token))
        .env("HOME", dir.path())
        .env("TMPDIR", dir.path())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = Vec::new();
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let Ok(line) = serde_json::from_str::<Value>(&line.unwrap()) else {
            continue;
        };
        let ready = line["msg"] == "relay ready";
        lines.push(line);
        if ready {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    lines
}

#[test]
fn the_start_log_names_the_build_and_says_when_there_is_no_token() {
    let warned = |lines: &[Value]| {
        lines
            .iter()
            .filter(|line| line["msg"] == "no PEARTUBE_API_TOKEN")
            .map(|line| line["note"].as_str().unwrap_or_default().to_owned())
            .collect::<Vec<_>>()
    };
    let open = start_lines(None);
    let notes = warned(&open);
    assert_eq!(notes.len(), 1, "{open:?}");
    assert!(
        notes[0].contains(
            "everybody who can reach this port can add videos to your channel in your name"
        ),
        "{notes:?}"
    );
    assert_eq!(open.last().unwrap()["build"]["engine"], "rust");
    assert_eq!(warned(&start_lines(Some(TOKEN))), Vec::<String>::new());
}

/// Every path the server's source names, so that a new route is walked too. One that ends in `/`
/// takes an id: it needs a sample here.
fn all_paths() -> BTreeSet<String> {
    let token = "a".repeat(48);
    let samples = [
        format!("/v1/identity/writers/{KEY}"),
        "/v1/vault/slots/s1".into(),
        "/v1/discover/creators/c1".into(),
        "/v1/catalog/title/tt1234567".into(),
        "/v1/catalog/similar/tt1234567".into(),
        format!("/v1/sources/{KEY}"),
        format!("/v1/channel/sources/{KEY}"),
        format!("/v1/jobs/{JOB}"),
        format!("/v1/jobs/{JOB}/retry"),
        "/v1/plugins/none/run".into(),
        "/v1/providers/youtube/search".into(),
        "/v1/providers/youtube/thumb/a1".into(),
        "/v1/cast/receivers/tv1".into(),
        "/catalog/movie/peartube.json".into(),
        "/stream/movie/tt1234567.json".into(),
        format!("/v1/external/stream/{token}"),
        format!("/v1/discover/stream/{token}"),
        format!("/v1/discover/sub/{token}"),
        format!("/v1/discover/thumb/{}", "a".repeat(20)),
        format!("/v1/art/{KEY}"),
        "/v1/poster/tt1234567".into(),
        "/v1/backdrop/tt1234567".into(),
        "/v1/logo/tt1234567".into(),
        "/v1/meta/card/tt1234567".into(),
        "/v1/meta/detail/tt1234567".into(),
        "/v1/meta/list/movie/top".into(),
        format!("/v1/meta/sources/{KEY}"),
        "/web/player-worker.js".into(),
    ];
    let mut paths = BTreeSet::new();
    for source in [
        include_str!("../src/http.rs"),
        include_str!("../src/meta_http.rs"),
    ] {
        let code = source
            .split_once("\n#[cfg(test)]\nmod ")
            .map_or(source, |(code, _)| code);
        for text in code
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(|line| line.split('"').skip(1).step_by(2))
        {
            let named = text.strip_prefix('/').is_some_and(|tail| {
                tail.starts_with(|c: char| c.is_ascii_lowercase())
                    && tail
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b))
            });
            if !named {
                continue;
            }
            if text.ends_with('/') {
                assert!(
                    samples.iter().any(|sample| sample.starts_with(text)),
                    "add a sample path for the route {text}"
                );
            } else {
                paths.insert(text.to_owned());
            }
        }
    }
    assert!(paths.len() > 60, "{} routes found", paths.len());
    paths.extend(samples);
    paths
}

#[tokio::test(flavor = "multi_thread")]
async fn no_route_returns_the_recovery_words_or_the_master_seed() {
    let words = generate_mnemonic(12);
    let seed = derive_identity(&words).unwrap().master_seed_hex();
    let dir = tempfile::tempdir().unwrap();
    let (relay, addr) = relay(dir.path(), Some(TOKEN)).await;
    blocking(move || {
        let bearer = format!("Bearer {TOKEN}");
        let headers = [("authorization", bearer.as_str())];
        let body = json!({ "mnemonic": words }).to_string();
        let (status, answer) = send(addr, ("POST", "/v1/identity/recover"), &headers, &body);
        assert_eq!(status, 200, "{answer}");

        let tokens: Vec<&str> = words.split(' ').collect();
        // Three of the words in a row, whatever stands between them (a list, a sentence).
        let holds = |text: &str| {
            let text = text.to_lowercase();
            let found: Vec<&str> = text
                .split(|c: char| !c.is_ascii_lowercase())
                .filter(|word| !word.is_empty())
                .collect();
            text.contains(&seed)
                || tokens
                    .windows(3)
                    .any(|run| found.windows(3).any(|seen| seen == run))
        };
        assert!(holds(&words) && holds(&json!(tokens).to_string()) && holds(&seed));

        // The reads first: a later write may lock or reopen the node.
        let paths = all_paths();
        let mut answered = 0;
        for method in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
            for path in &paths {
                let target = format!("{path}?reveal=1&revealMnemonic=1&mnemonic=1");
                let body = if method == "GET" { "" } else { body.as_str() };
                let wait = Duration::from_millis(if path == "/v1/events" { 500 } else { 20_000 });
                let (status, raw) = send_within(addr, (method, &target), &headers, body, wait);
                assert_ne!(status, 0, "{method} {path} did not answer");
                assert_ne!(status, 401, "{method} {path}");
                answered += usize::from(status == 200);
                assert!(
                    !holds(&String::from_utf8_lossy(&raw)),
                    "{method} {path} returned the words"
                );
            }
        }
        assert!(answered > 25, "{answered} replies with content");
    })
    .await;
    relay.shutdown().await;
}
