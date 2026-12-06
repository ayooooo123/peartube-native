//! The app's `test/tv-guest-and-pair-candidate.test.js` on the Rust node. A TV boots as a guest,
//! founds its own channel or links to a phone's account through the QR-only
//! `peartube/pair-candidate/v1` protocol, and keeps the videos that it published as a guest. The
//! wire tests play a broken or hostile phone by hand.
//!
//! The app's test 2 (the invite and the `:cand:v1` vectors) is the `pairing` unit test
//! `candidate_invite_and_cand_v1_vectors_match_the_app`. Of its test 12, only the TTL end is
//! visible on a node; the buffer and topic checks read JS internals.

use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use peartube_native::control_channel::{
    Control, ControlHandlers, RequestFuture, Spec, open_channel, serve_channel,
};
use peartube_native::control_protocol::{Body, PAIR_CANDIDATE};
use peartube_native::http::{Api, Options};
use peartube_native::mnemonic::derive_identity;
use peartube_native::node::Node;
use peartube_native::node::api::{
    MigrateOptions, PairAcceptOptions, PairLinkCheck, PairStartOptions, PairStatus, PutMeta,
    SearchOptions, SourceSpec, VerifyLink,
};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::meta_helpers::parse_hex32;
use peartube_native::node::network::ConnectionHandle;
use peartube_native::pairing::{
    PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES, PAIR_CANDIDATE_MAX_NAME_BYTES, PAIR_DEFAULT_TTL_MS,
    PairCandidateAck, PairKeys, compute_pair_candidate_ack_mac, compute_pair_candidate_offer_mac,
    compute_pair_nonce_commit, compute_pair_request_mac, compute_pair_sas_code,
    create_pair_candidate_invite, derive_pair_candidate_keys, derive_pair_keys,
    derive_pair_session_key, encrypt_pair_payload, parse_pair_candidate_invite,
};
use peartube_native::peer_commands::PeerCommands;
use peartube_native::traffic::Connection as _;
use peartube_native::wire::peartube::{
    PairCandidateDeliver, PairCandidateOffer, PairCandidateOfferAck, PairCandidateResult,
    PairCandidateReveal, PairCandidateRevealAck,
};
use peeroxide::JoinOpts;
use serde_json::{Value, json};

const PHRASE_PHONE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const PHRASE_TV_OLD: &str = "zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo wrong";
const TV_PASSPHRASE: &str = "tv-vault-passphrase";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
/// The longest wait for one step over the test network.
const WAIT: Duration = Duration::from_secs(90);
/// The longest wait for one hand-made request on the pairing channel.
const CALL: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(100);
/// Time for a closed pairing channel to reach the TV before the next session starts.
const SETTLE: Duration = Duration::from_millis(300);

const OP_OFFER: u64 = 0;
const OP_REVEAL: u64 = 1;
const OP_DELIVER: u64 = 2;

/// The protocol as the app test's hand-driven phone opens it.
static CANDIDATE: Spec = Spec {
    protocol: &PAIR_CANDIDATE,
    label: "DevicePairCandidate",
    refused: "refused",
    duplicate: "duplicate",
    timed_out: "timedOut",
};

/// Polls `$probe` until it gives `Some`, for at most [`WAIT`].
macro_rules! wait_for {
    ($label:expr, $probe:expr) => {{
        let label = $label;
        tokio::time::timeout(WAIT, async {
            loop {
                if let Some(found) = $probe {
                    break found;
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
    }};
}

/// Polls `$cond` until it holds, for at most [`WAIT`].
macro_rules! wait_until {
    ($label:expr, $cond:expr) => {
        wait_for!($label, ($cond).then_some(()))
    };
}

async fn within<T>(label: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, work)
        .await
        .unwrap_or_else(|_| panic!("timed out: {label}"))
}

async fn testnet(udx: &libudx::UdxRuntime) -> Value {
    let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
    config.dht.bootstrap = Vec::new();
    config.dht.host = "127.0.0.1".to_owned();
    config.dht.port = 0;
    config.dht.firewalled = false;
    let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(udx, config)
        .await
        .expect("testnet node");
    let port = handle.local_port().await.expect("testnet port");
    // The handle and task live for the test.
    std::mem::forget((task, handle));
    json!([format!("127.0.0.1:{port}")])
}

fn storage(dir: &Path) -> String {
    dir.display().to_string()
}

async fn open(options: Value) -> Arc<CoreNode> {
    within("a node to open", create_node(options))
        .await
        .expect("node opens")
}

async fn guest(dir: &Path, bootstrap: &Value) -> Arc<CoreNode> {
    open(json!({ "storage": storage(dir), "guest": true, "bootstrap": bootstrap })).await
}

async fn seeded(dir: &Path, phrase: &str, bootstrap: &Value) -> Arc<CoreNode> {
    open(json!({ "storage": storage(dir), "mnemonic": phrase, "bootstrap": bootstrap })).await
}

fn now_ms() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after 1970");
    u64::try_from(since.as_millis()).expect("milliseconds fit u64")
}

fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// Publishes `bytes` as one video and returns the channel that holds it.
async fn publish(node: &CoreNode, id: &str, title: &str, bytes: &[u8]) -> String {
    let meta = PutMeta {
        id: id.to_owned(),
        title: title.to_owned(),
        private_entry: None,
        epoch: None,
        store: None,
        expected_size: Some(Some(bytes.len() as u64)),
        extra: serde_json::Map::new(),
    };
    node.publish(meta, NodeSource::bytes(bytes))
        .await
        .expect("publish")
        .channel
}

fn candidate(device_name: &str) -> PairStartOptions {
    PairStartOptions {
        mode: Some("candidate".to_owned()),
        device_name: Some(device_name.to_owned()),
        ..PairStartOptions::default()
    }
}

fn accept(uri: String) -> PairAcceptOptions {
    PairAcceptOptions {
        uri,
        phone_name: "Owner Phone".to_owned(),
        device_name: String::new(),
        timeout_ms: Some(30_000),
    }
}

fn qr_of(status: &PairStatus) -> String {
    status.qr_payload.clone().expect("candidate QR")
}

async fn unlock(node: &CoreNode, passphrase: &str) {
    node.unlock_vault(json!({ "passphrase": passphrase }))
        .await
        .expect("unlock vault");
}

/// A `verifyLink` that runs `check` and ignores what the TV passes in.
fn verify_link<F, Fut>(check: F) -> VerifyLink
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    VerifyLink(Arc::new(
        move |_link: PairLinkCheck| -> BoxFuture<'static, Result<(), String>> { Box::pin(check()) },
    ))
}

type Events = Arc<Mutex<Vec<Value>>>;

/// Every pairing event of `node` from now on.
fn record_events(node: &CoreNode) -> Events {
    let events: Events = Arc::default();
    let sink = Arc::clone(&events);
    let mut rx = node.on_pair_event();
    tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_secs(600), rx.recv()).await {
                Ok(Ok(event)) => sink.lock().expect("events").push(event),
                Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) | Err(_) => break,
            }
        }
    });
    events
}

fn events_of(events: &Events, kind: &str) -> Vec<Value> {
    events
        .lock()
        .expect("events")
        .iter()
        .filter(|event| event["type"] == kind)
        .cloned()
        .collect()
}

fn event_types(events: &Events) -> Vec<String> {
    events
        .lock()
        .expect("events")
        .iter()
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// The open connection from `node` to `peer`, once there is one.
async fn existing_connection(node: &CoreNode, peer: &str) -> ConnectionHandle {
    wait_for!(
        format!("a connection to {peer}"),
        node.net()
            .connections()
            .into_iter()
            .find(|conn| conn.remote_public_key() == peer && !conn.destroyed())
    )
}

/// `connectPeer(peer)`: dials `peer` and waits for the connection.
async fn connection(node: &CoreNode, peer: &str) -> ConnectionHandle {
    node.join_peer(peer, false).await;
    existing_connection(node, peer).await
}

/// Whether a DHT lookup from `node` finds `peer` announcing `topic`. The lookup is the DHT's, not
/// the swarm's, so the swarm never dials what it finds.
async fn announces(node: &CoreNode, topic: [u8; 32], peer: [u8; 32]) -> bool {
    let Ok(Ok(found)) = tokio::time::timeout(CALL, node.net().dht().lookup(topic)).await else {
        return false;
    };
    found
        .iter()
        .any(|result| result.peers.iter().any(|record| record.public_key == peer))
}

async fn open_candidate(conn: &ConnectionHandle) -> Control {
    wait_for!(
        "the TV to serve the candidate channel",
        open_channel(conn.mux(), &CANDIDATE, ControlHandlers::default(), CALL)
            .await
            .ok()
    )
}

/// One candidate session as a hand-driven phone sees it: the QR's secrets and both keys.
struct RawSession {
    session_id: [u8; 16],
    secret: [u8; 32],
    keys: PairKeys,
    tv_pub: [u8; 32],
    owner_pub: [u8; 32],
}

impl RawSession {
    fn new(qr: &str, owner_pub: [u8; 32]) -> Self {
        let invite = parse_pair_candidate_invite(qr).expect("candidate QR");
        Self {
            session_id: invite.session_id,
            secret: invite.candidate_secret,
            keys: derive_pair_candidate_keys(&invite.candidate_secret),
            tv_pub: parse_hex32(&invite.peer_key).expect("pk"),
            owner_pub,
        }
    }

    /// An `offer` from `owner_pub` with its MAC under `auth_key`.
    fn offer_as(
        &self,
        auth_key: &[u8; 32],
        owner_pub: [u8; 32],
        nonce_o_commit: [u8; 32],
        phone_name: &str,
    ) -> PairCandidateOffer {
        let mac = compute_pair_candidate_offer_mac(
            auth_key,
            &self.session_id,
            &owner_pub,
            &self.tv_pub,
            &nonce_o_commit,
            phone_name,
        );
        PairCandidateOffer {
            session_id: self.session_id,
            owner_pub,
            nonce_o_commit,
            mac,
            phone_name: phone_name.to_owned(),
        }
    }

    /// The valid `offer` of this phone, committed to `nonce_o`.
    fn offer(&self, nonce_o: &[u8; 32], phone_name: &str) -> PairCandidateOffer {
        self.offer_as(
            &self.keys.invite_auth_key,
            self.owner_pub,
            compute_pair_nonce_commit(nonce_o),
            phone_name,
        )
    }

    /// A `deliver` of `payload`, sealed as the phone seals its vault.
    fn seal(
        &self,
        nonce_c: &[u8; 32],
        nonce_o: &[u8; 32],
        payload: &Value,
    ) -> PairCandidateDeliver {
        let key = derive_pair_session_key(
            &self.keys.invite_enc_key,
            &self.session_id,
            &self.tv_pub,
            nonce_c,
            Some(nonce_o),
        );
        let (nonce, ciphertext) = encrypt_pair_payload(&key, payload, None).expect("seal");
        PairCandidateDeliver {
            session_id: self.session_id,
            nonce,
            ciphertext: Bytes::from(ciphertext),
        }
    }
}

async fn offer(ctrl: &Control, offer: PairCandidateOffer) -> Result<PairCandidateOfferAck, String> {
    match ctrl.call(OP_OFFER, offer.into(), CALL).await {
        Ok(Body::PairCandidateOfferAck(ack)) => Ok(ack),
        Ok(_) => panic!("offer answered with another struct"),
        Err(error) => Err(error.message),
    }
}

async fn reveal(
    ctrl: &Control,
    session: &RawSession,
    nonce_o: [u8; 32],
) -> Result<PairCandidateRevealAck, String> {
    let body = PairCandidateReveal {
        session_id: session.session_id,
        nonce_o,
    };
    match ctrl.call(OP_REVEAL, body.into(), CALL).await {
        Ok(Body::PairCandidateRevealAck(ack)) => Ok(ack),
        Ok(_) => panic!("reveal answered with another struct"),
        Err(error) => Err(error.message),
    }
}

async fn deliver(
    ctrl: &Control,
    deliver: PairCandidateDeliver,
) -> Result<PairCandidateResult, String> {
    match ctrl.call(OP_DELIVER, deliver.into(), CALL).await {
        Ok(Body::PairCandidateResult(result)) => Ok(result),
        Ok(_) => panic!("deliver answered with another struct"),
        Err(error) => Err(error.message),
    }
}

fn http_client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build_http()
}

async fn post(addr: SocketAddr, token: &str, path: &str, body: &Value) -> (u16, Value) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}{path}"))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("request");
    within(path, async {
        let response = http_client().request(request).await.expect("response");
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, serde_json::from_slice(&bytes).expect("JSON body"))
    })
    .await
}

async fn fetch(url: &str) -> (u16, Vec<u8>) {
    let request = Request::builder()
        .method(Method::GET)
        .uri(url)
        .body(Full::new(Bytes::new()))
        .expect("request");
    within(url, async {
        let response = http_client().request(request).await.expect("response");
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, bytes.to_vec())
    })
    .await
}

/// The app's test 1: a guest saves no seed, publishes, founds a channel and keeps its video.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_tv_founds_a_channel_and_keeps_its_videos() {
    let dir = tempfile::tempdir().expect("dir");
    let identity_file = dir.path().join("identity.json");
    let offline = json!([OFFLINE]);
    let tv = guest(dir.path(), &offline).await;
    assert!(!identity_file.exists(), "a guest boot saves no seed");
    assert!(
        !dir.path().join("account-store").exists(),
        "a guest boot opens no account"
    );
    let st = tv.status().await;
    assert!(st.guest);
    assert!(st.channel.is_empty());
    assert!(st.tracker.is_empty());
    assert!(!st.writable);
    assert!(st.sources.is_empty());
    let id = tv.identity(false).await.expect("identity");
    assert!(id.guest);
    assert!(id.channel.is_empty());
    assert!(id.founded.is_empty());
    assert!(!id.mnemonic_set);
    assert_eq!(id.role, None);
    assert!(!id.writable);
    assert!(id.writers.is_empty());

    let commands = PeerCommands::new();
    commands.set_api(Some(Arc::new(Api::with_node(
        Options::default(),
        Arc::clone(&tv),
    ))));
    let remote = commands
        .dispatch_control("identity.get", json!({}))
        .await
        .expect("identity.get");
    assert_eq!(remote["guest"], true);
    commands.set_api(None);

    let clip: &[u8] = b"guest-local-video-payload";
    let guest_key = publish(&tv, "imdb:tt0000901", "Guest Local Clip", clip).await;
    assert_eq!(guest_key.len(), 64, "{guest_key}");
    assert!(!identity_file.exists(), "a guest publish saves no seed");

    let ensured = tv.ensure_vault().await.expect("ensure vault");
    assert_eq!(ensured.channel_key.len(), 64);
    assert!(ensured.reopen_needed);
    let saved: Value =
        serde_json::from_slice(&std::fs::read(&identity_file).expect("identity.json"))
            .expect("identity JSON");
    assert_eq!(
        saved["founded"], "",
        "the channel is founded only when it opens"
    );
    tv.close().await.expect("close guest");
    drop(tv);

    let founded = open(json!({
        "storage": storage(dir.path()),
        "guest": false,
        "join": false,
        "bootstrap": offline,
    }))
    .await;
    let st = founded.status().await;
    assert!(!st.guest);
    assert_eq!(st.channel, ensured.channel_key);
    assert!(st.writable);
    let id = founded.identity(false).await.expect("identity");
    assert!(!id.guest);
    assert_eq!(id.founded, ensured.channel_key);

    // The guest channel, followed as a source, is a ghost once its video moved.
    founded
        .add_source(SourceSpec::Uri(guest_key.clone()), false)
        .await
        .expect("follow the guest channel");
    let migrated = founded
        .migrate_local_library(MigrateOptions::default())
        .await
        .expect("migrate");
    assert_eq!(
        migrated.zero_copy, 1,
        "the guest video moves without a copy"
    );
    assert_eq!(migrated.copied, 0);
    assert_eq!(migrated.cleaned_sources, vec![guest_key.clone()]);
    assert!(
        founded
            .list_sources()
            .await
            .iter()
            .all(|source| source.key != guest_key),
        "the ghost source is gone"
    );
    let rows = wait_for!(
        "the moved video in the founded channel",
        founded
            .search(Some("imdb:tt0000901"), SearchOptions::default())
            .await
            .ok()
            .filter(|rows| rows.len() == 1)
    );
    assert_eq!(rows[0].title, "Guest Local Clip");
    let (status, body) = fetch(&rows[0].stream_url).await;
    assert!(matches!(status, 200 | 206), "stream status {status}");
    assert_eq!(body, clip, "the moved video still plays");

    // This node cannot copy a legacy folder: the run says so instead of reporting success.
    let legacy = tempfile::tempdir().expect("legacy dir");
    std::fs::create_dir(legacy.path().join("corestore")).expect("legacy store");
    let refused = founded
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(legacy.path())],
            ..MigrateOptions::default()
        })
        .await
        .expect_err("a legacy copy is not ported");
    assert!(refused.contains("needs a copy"), "{refused}");
    founded.close().await.expect("close founded");
}

/// The app's test 11: `guest: true` on a node that has a seed changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_guest_flag_keeps_the_seeded_channel() {
    let dir = tempfile::tempdir().expect("dir");
    let offline = json!([OFFLINE]);
    let first = seeded(dir.path(), PHRASE_TV_OLD, &offline).await;
    let st = first.status().await;
    assert!(!st.guest);
    assert!(st.writable);
    let channel = st.channel;
    first.close().await.expect("close");
    drop(first);

    let again = guest(dir.path(), &offline).await;
    let st = again.status().await;
    assert!(!st.guest, "a stale guest flag must not hide the saved seed");
    assert_eq!(st.channel, channel);
    assert!(st.writable);
    let id = again.identity(false).await.expect("identity");
    assert!(!id.guest);
    assert_eq!(id.channel, channel);
    assert!(id.mnemonic_set);
    again.close().await.expect("close");
}

/// The visible part of the app's test 12: a QR session ends at its TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_qr_ends_at_its_ttl() {
    let dir = tempfile::tempdir().expect("dir");
    let tv = guest(dir.path(), &json!([OFFLINE])).await;
    let events = record_events(&tv);
    let started = tv
        .pair_start(PairStartOptions {
            ttl_ms: Some(1_000),
            ..candidate("Timeout TV")
        })
        .await
        .expect("start");
    assert!(started.active);
    wait_until!("the QR to expire", !tv.pair_status().await.active);
    wait_until!(
        "the expiry event",
        events_of(&events, "failed")
            .iter()
            .any(|event| event["reason"] == "expired" && event["step"] == "timeout")
    );
    tv.close().await.expect("close");
}

/// The app's test 3: the QR, the check code and the phone's approval over HTTP link a guest TV,
/// which then syncs the owner's catalog and account and keeps its guest video.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_qr_link_over_http_moves_the_guest_tv_to_the_phone_account() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    publish(
        &phone,
        "imdb:tt0000777",
        "Owner Phone Movie",
        b"owner-phone-video-bytes",
    )
    .await;
    phone
        .account_put(
            "watch:imdb:tt0000777",
            json!({
                "key": "imdb:tt0000777",
                "id": "imdb:tt0000777",
                "positionMs": 42_000,
                "durationMs": 600_000,
                "updatedAt": 9000,
            }),
        )
        .await
        .expect("watch history");

    let tv = guest(tv_dir.path(), &bootstrap).await;
    let clip: &[u8] = b"tv-guest-video-bytes";
    let guest_key = publish(&tv, "imdb:tt0000888", "TV Guest Clip", clip).await;
    assert!(!tv_dir.path().join("identity.json").exists());
    let events = record_events(&tv);
    let tv_api = Api::with_node(
        Options {
            api_token: Some("tv-tok".to_owned()),
            ..Options::default()
        },
        Arc::clone(&tv),
    )
    .bind(loopback())
    .await
    .expect("TV API");
    let phone_api = Api::with_node(
        Options {
            api_token: Some("phone-tok".to_owned()),
            ..Options::default()
        },
        Arc::clone(&phone),
    )
    .bind(loopback())
    .await
    .expect("phone API");

    let before = now_ms();
    let (status, started) = post(
        tv_api.addr(),
        "tv-tok",
        "/v1/pair/start",
        &json!({ "mode": "candidate", "deviceName": "Living Room TV" }),
    )
    .await;
    assert_eq!(status, 200, "{started}");
    assert_eq!(started["active"], true);
    assert_eq!(started["mode"], "candidate");
    let qr = started["qrPayload"].as_str().expect("qrPayload").to_owned();
    assert!(qr.starts_with("peartube://pair/"), "{qr}");
    assert!(qr.contains("m=c"), "{qr}");
    assert!(qr.contains(&format!("pk={}", tv.peer_key())), "{qr}");
    assert!(started.get("shortCode").is_none(), "{started}");
    assert!(
        started["qrSvg"]
            .as_str()
            .is_some_and(|svg| svg.contains("<svg")),
        "{started}"
    );
    let expires_at = started["expiresAt"].as_u64().expect("expiresAt");
    assert!(
        expires_at >= before + PAIR_DEFAULT_TTL_MS - 5_000,
        "{expires_at}"
    );

    let (status, accepted) = post(
        phone_api.addr(),
        "phone-tok",
        "/v1/pair/accept",
        &json!({ "uri": qr, "phoneName": "Owner Phone", "timeoutMs": 30_000 }),
    )
    .await;
    assert_eq!(status, 200, "{accepted}");
    assert_eq!(accepted["mode"], "candidate");
    let sas = accepted["sasCode"].as_str().expect("sasCode").to_owned();
    assert!(
        sas.len() == 4 && sas.bytes().all(|b| b.is_ascii_digit()),
        "{sas}"
    );
    assert_eq!(accepted["deviceName"], "Living Room TV");

    let connected = wait_for!(
        "the TV's phoneConnected event",
        events_of(&events, "phoneConnected").into_iter().next()
    );
    let shown = wait_for!(
        "the TV's sas event",
        events_of(&events, "sas").into_iter().next()
    );
    assert_eq!(connected["phoneName"], "Owner Phone");
    assert_eq!(shown["code"], sas.as_str());
    assert_eq!(tv.pair_status().await.sas_code, Some(sas.clone()));

    let request_id = accepted["requestId"].as_str().expect("requestId");
    let (status, approved) = post(
        phone_api.addr(),
        "phone-tok",
        "/v1/pair/approve",
        &json!({ "requestId": request_id }),
    )
    .await;
    assert_eq!(status, 200, "{approved}");
    assert_eq!(approved["linked"], true);
    assert_eq!(approved["approved"], true);
    assert_eq!(approved["reason"], "");
    assert_eq!(approved["rolledBack"], false);

    wait_until!(
        "the TV's linked event",
        !events_of(&events, "linked").is_empty()
    );
    let types = event_types(&events);
    let at = |kind: &str| {
        types
            .iter()
            .position(|t| t == kind)
            .unwrap_or_else(|| panic!("no {kind} event in {types:?}"))
    };
    assert!(at("phoneConnected") < at("sas"), "{types:?}");
    assert!(at("reopening") < at("verifying"), "{types:?}");
    assert!(at("verifying") < at("refreshing"), "{types:?}");
    assert!(at("refreshing") < at("linked"), "{types:?}");
    assert!(!tv.pair_status().await.active);

    // The TV reopens on the same folder as a member of the phone's account.
    tv_api.close().await;
    tv.close().await.expect("close guest TV");
    drop(tv);
    let tv = open(json!({
        "storage": storage(tv_dir.path()),
        "guest": false,
        "join": true,
        "bootstrap": bootstrap,
    }))
    .await;
    let st = tv.status().await;
    assert!(!st.guest);
    assert_eq!(st.channel, phone.status().await.channel);
    connection(&tv, &phone.peer_key()).await;
    let synced = wait_for!(
        "the owner's catalog on the linked TV",
        tv.search(Some("imdb:tt0000777"), SearchOptions::default())
            .await
            .ok()
            .filter(|rows| !rows.is_empty())
    );
    assert_eq!(synced[0].title, "Owner Phone Movie");

    tv.add_source(SourceSpec::Uri(guest_key.clone()), false)
        .await
        .expect("follow the guest channel");
    let migrated = tv
        .migrate_local_library(MigrateOptions::default())
        .await
        .expect("migrate");
    assert_eq!(
        migrated.zero_copy, 1,
        "the guest video moves without a copy after the link"
    );
    assert!(
        migrated.cleaned_sources.contains(&guest_key),
        "{migrated:?}"
    );
    assert!(
        tv.list_sources()
            .await
            .iter()
            .all(|source| source.key != guest_key),
        "the ghost source is gone"
    );
    let moved = wait_for!(
        "the guest video in the linked channel",
        tv.search(Some("imdb:tt0000888"), SearchOptions::default())
            .await
            .ok()
            .filter(|rows| !rows.is_empty())
    );
    assert_eq!(moved[0].title, "TV Guest Clip");
    let (status, body) = fetch(&moved[0].stream_url).await;
    assert!(matches!(status, 200 | 206), "stream status {status}");
    assert_eq!(body, clip, "the moved video still plays");

    wait_until!(
        "the owner's watch history on the linked TV",
        tv.account_state().await.is_ok_and(|state| {
            state
                .watch_history
                .get("imdb:tt0000777")
                .and_then(|watch| watch.get("positionMs"))
                .and_then(Value::as_u64)
                == Some(42_000)
        })
    );

    phone_api.close().await;
    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// The app's test 5: a deny on the phone and a cancel on the TV end both sides; no seed is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deny_or_a_cancel_ends_the_session_without_a_seed() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv = guest(tv_dir.path(), &bootstrap).await;
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let identity_file = tv_dir.path().join("identity.json");
    let events = record_events(&tv);

    // The phone denies after it sees the check code.
    let started = tv.pair_start(candidate("Guest TV")).await.expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    assert_eq!(
        tv.pair_status().await.sas_code,
        Some(accepted.sas_code.clone())
    );
    let denied = phone
        .pair_deny(&accepted.request_id, "denied")
        .await
        .expect("deny");
    assert!(denied.denied);
    wait_until!(
        "the TV to end the denied session",
        !tv.pair_status().await.active
    );
    wait_until!(
        "the TV's denied event",
        events_of(&events, "failed")
            .iter()
            .any(|event| event["reason"] == "denied")
    );
    assert!(!identity_file.exists(), "a deny saves no seed");

    // The TV cancels (the codes differ) while the phone waits to approve.
    let started = tv.pair_start(candidate("Guest TV")).await.expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    assert_eq!(
        tv.pair_status().await.sas_code,
        Some(accepted.sas_code.clone())
    );
    assert!(!tv.pair_cancel("sas_mismatch").await.active);
    wait_until!(
        "the phone to drop the cancelled session",
        phone.pair_status().await.accepting.is_none()
    );
    let refused = phone
        .pair_approve(&accepted.request_id)
        .await
        .expect_err("nothing left to approve");
    assert!(
        refused.message.contains("No matching") && refused.message.contains("pairing"),
        "{}",
        refused.message
    );
    assert!(!identity_file.exists(), "a cancel saves no seed");

    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// The app's test 7b: a failed `verifyLink` after the switch puts the guest back as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_link_check_rolls_the_guest_back() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv = guest(tv_dir.path(), &bootstrap).await;
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let events = record_events(&tv);

    let unreachable = verify_link(|| async { Err("channel_unreachable".to_owned()) });
    let started = tv
        .pair_start(PairStartOptions {
            verify_link: Some(unreachable),
            ..candidate("Verify Fail TV")
        })
        .await
        .expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    let res = within(
        "the phone's approve",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve");
    assert_eq!(res.linked, Some(false));
    assert_eq!(res.reason.as_deref(), Some("channel_unreachable"));
    assert_eq!(res.rolled_back, Some(true));
    wait_until!(
        "the TV's rollback event",
        events_of(&events, "failed").iter().any(|event| {
            event["step"] == "verifying"
                && event["reason"] == "channel_unreachable"
                && event["rolledBack"] == true
        })
    );
    assert!(!tv_dir.path().join("identity.json").exists());
    let id = tv.identity(false).await.expect("identity");
    assert!(id.guest);
    assert!(!id.mnemonic_set);

    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// The app's test 6: a locked vault refuses a new QR, stops a deliver before the switch, and
/// rolls back a switch that it interrupts; a locked phone refuses the QR.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_locked_vault_stops_pairing_and_rolls_back_a_switch() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv = seeded(tv_dir.path(), PHRASE_TV_OLD, &bootstrap).await;
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let old_channel = tv.status().await.channel;
    assert_ne!(old_channel, phone.status().await.channel);

    tv.setup_vault(json!({ "passphrase": TV_PASSPHRASE, "iterations": 10_000 }))
        .await
        .expect("set up the TV vault");
    tv.lock_vault().await;
    let refused = tv
        .pair_start(candidate("Vault TV"))
        .await
        .expect_err("a locked vault");
    assert_eq!(refused.code.as_deref(), Some("vault_locked"));
    assert!(
        refused.message.contains("vault_locked"),
        "{}",
        refused.message
    );
    assert!(!tv.pair_status().await.active);
    let api = Api::with_node(
        Options {
            api_token: Some("lock-tok".to_owned()),
            ..Options::default()
        },
        Arc::clone(&tv),
    )
    .bind(loopback())
    .await
    .expect("TV API");
    let (status, body) = post(
        api.addr(),
        "lock-tok",
        "/v1/pair/start",
        &json!({ "mode": "candidate" }),
    )
    .await;
    assert_eq!(status, 423, "{body}");
    assert_eq!(body["code"], "vault_locked");

    // The vault locks after the phone saw the code and before it approves.
    unlock(&tv, TV_PASSPHRASE).await;
    let started = tv.pair_start(candidate("Vault TV")).await.expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    tv.lock_vault().await;
    let res = within(
        "the phone's approve",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve");
    assert_eq!(res.linked, Some(false));
    assert_eq!(res.reason.as_deref(), Some("vault_locked"));
    assert_eq!(res.rolled_back, Some(false));

    // The vault locks inside verifyLink, after the switch wrote vault.enc.
    unlock(&tv, TV_PASSPHRASE).await;
    let locker = {
        let tv = Arc::downgrade(&tv);
        verify_link(move || {
            let tv = tv.clone();
            async move {
                if let Some(tv) = tv.upgrade() {
                    tv.lock_vault().await;
                }
                Ok(())
            }
        })
    };
    let started = tv
        .pair_start(PairStartOptions {
            verify_link: Some(locker),
            ..candidate("Vault TV")
        })
        .await
        .expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    let res = within(
        "the phone's approve",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve");
    assert_eq!(res.linked, Some(false));
    assert_eq!(res.reason.as_deref(), Some("vault_locked"));
    assert_eq!(res.rolled_back, Some(true));
    let vault = tv.vault_status().await;
    assert!(vault.locked);
    assert_eq!(vault.channel_key, old_channel);
    let id = tv.identity(false).await.expect("identity");
    assert_eq!(id.vault_locked, Some(true));
    assert_eq!(id.epoch_key, None);
    assert_eq!(id.access_uri, None);

    unlock(&tv, TV_PASSPHRASE).await;
    assert_eq!(tv.status().await.channel, old_channel);
    assert_eq!(
        tv.identity(false).await.expect("identity").channel,
        old_channel
    );
    assert_eq!(tv.vault_status().await.channel_key, old_channel);

    // A locked phone refuses the QR at once.
    phone
        .setup_vault(json!({ "passphrase": "phone-vault-passphrase", "iterations": 10_000 }))
        .await
        .expect("set up the phone vault");
    phone.lock_vault().await;
    let started = tv.pair_start(candidate("Vault TV")).await.expect("start");
    let refused = within(
        "the locked phone's accept",
        phone.pair_accept(PairAcceptOptions {
            phone_name: "Locked Phone".to_owned(),
            ..accept(qr_of(&started))
        }),
    )
    .await
    .expect_err("a locked phone");
    assert_eq!(refused.code.as_deref(), Some("vault_locked"));

    api.close().await;
    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// The app's test 8: a cancelled QR stops working at once, and an old QR fails on a new session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_qr_stops_working_at_once() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv = guest(tv_dir.path(), &bootstrap).await;
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let quick = |status: &PairStatus| PairAcceptOptions {
        timeout_ms: Some(5_000),
        ..accept(qr_of(status))
    };

    let old = tv.pair_start(candidate("Cancel TV")).await.expect("start");
    assert!(!tv.pair_cancel("cancelled").await.active);
    let original = connection(&phone, &tv.peer_key()).await;
    // A later connection between the phone and the TV would replace the first one, at any step
    // of the test: count each one that the phone opens or accepts, up to the end of the approve.
    // `wire` lists a connection before it calls the listeners, so the first connection can still
    // reach this listener; its id leaves it out.
    let later_connections = Arc::new(AtomicUsize::new(0));
    let original_id = original.id();
    let stop_counting = phone.net().on_connection({
        let (count, tv_key) = (later_connections.clone(), tv.peer_key());
        Arc::new(move |conn: ConnectionHandle| {
            if conn.id() != original_id && conn.remote_public_key() == tv_key {
                count.fetch_add(1, Ordering::SeqCst);
            }
        })
    });
    let refused = within("the cancelled QR", phone.pair_accept(quick(&old)))
        .await
        .expect_err("a cancelled QR");
    let text = refused.message.to_lowercase();
    assert!(
        [
            "not currently accepting",
            "refused",
            "expired",
            "invalid_session"
        ]
        .iter()
        .any(|known| text.contains(known)),
        "{}",
        refused.message
    );

    let fresh = tv.pair_start(candidate("Cancel TV")).await.expect("start");
    assert_ne!(fresh.session_id, old.session_id);
    let refused = within("the old QR", phone.pair_accept(quick(&old)))
        .await
        .expect_err("an old QR");
    assert!(
        refused.message.to_lowercase().contains("invalid_session"),
        "{}",
        refused.message
    );

    // The new QR still works.
    let accepted = within("the fresh QR", phone.pair_accept(accept(qr_of(&fresh))))
        .await
        .expect("accept");
    assert_eq!(
        tv.pair_status().await.sas_code,
        Some(accepted.sas_code.clone())
    );
    // The accept joined the pair topic as a client. Once the DHT shows the TV's announcement, a
    // lookup of the topic finds the TV. The phone must keep its connection to the TV: a second
    // dial would make the TV's swarm close the first connection, and the session with it. The
    // test joins the topic too, so that the swarm holds it, lets the first lookup end, and then
    // starts a new one, which runs after the announcement and whose dials the second flush
    // waits for.
    let pair_topic = derive_pair_candidate_keys(
        &parse_pair_candidate_invite(&qr_of(&fresh))
            .expect("candidate QR")
            .candidate_secret,
    )
    .pair_topic;
    let tv_pub = parse_hex32(&tv.peer_key()).expect("TV key");
    wait_until!(
        "the TV's announcement of the pair topic",
        announces(&phone, pair_topic, tv_pub).await
    );
    let mut client = JoinOpts::default();
    client.server = false;
    client.client = true;
    within(
        "the phone's join",
        phone.net().swarm().join(pair_topic, client),
    )
    .await
    .expect("join");
    within("the phone's first lookup", phone.net().swarm().flush())
        .await
        .expect("flush");
    within(
        "the phone's new lookup",
        phone.net().swarm().refresh(pair_topic),
    )
    .await
    .expect("refresh");
    within("the phone's dials", phone.net().swarm().flush())
        .await
        .expect("flush");
    assert!(
        !original.destroyed(),
        "the phone keeps its first connection to the TV through both QR refusals, the accept \
         and the lookups"
    );
    let linked = within(
        "the phone's approve",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve");
    assert_eq!(linked.linked, Some(true));
    stop_counting();
    assert_eq!(
        later_connections.load(Ordering::SeqCst),
        0,
        "the phone has no second connection to the TV from the cancelled QR through the approve"
    );

    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// The app's tests 4, 7a, 9 and 10: a hand-driven phone sends what the real one never sends. The
/// TV refuses each before any check code shows or any seed switch, and the phone refuses a TV
/// whose answer breaks a cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tv_refuses_bad_offers_reveals_and_delivers_before_any_switch() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv = seeded(tv_dir.path(), PHRASE_TV_OLD, &bootstrap).await;
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let old_channel = tv.status().await.channel;
    let identity_file = tv_dir.path().join("identity.json");
    let old_identity = std::fs::read(&identity_file).expect("identity.json");
    let events = record_events(&tv);
    let owner_pub = parse_hex32(&phone.peer_key()).expect("phone key");
    let conn = connection(&phone, &tv.peer_key()).await;

    // Test 4 and 10a: offers that break the name cap, the peer check or the MAC. None counts as
    // the one valid offer, and four bad MACs stay under the limit of five.
    let started = tv
        .pair_start(candidate("Protected TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    let nonce_o: [u8; 32] = rand::random();
    let commit = compute_pair_nonce_commit(&nonce_o);
    let rejected = |ack: PairCandidateOfferAck| {
        assert!(!ack.accepted);
        assert_eq!(ack.nonce_c, [0; 32]);
        assert_eq!(ack.mac, [0; 32]);
        assert!(ack.device_name.is_empty());
        ack.error
    };

    let long_name = PairCandidateOffer {
        mac: [0; 32],
        ..session.offer(&nonce_o, &"A".repeat(PAIR_CANDIDATE_MAX_NAME_BYTES + 1))
    };
    let ack = offer(&ctrl, long_name).await.expect("offer");
    assert_eq!(rejected(ack), "name_too_long");

    let fake_pub = session.offer_as(
        &session.keys.invite_auth_key,
        [0x11; 32],
        commit,
        "Wrong OwnerPub",
    );
    let ack = offer(&ctrl, fake_pub).await.expect("offer");
    assert_eq!(rejected(ack), "invalid_peer");

    let wrong_secret = session.offer_as(
        &derive_pair_candidate_keys(&[0x99; 32]).invite_auth_key,
        owner_pub,
        commit,
        "Bad Secret",
    );
    let ack = offer(&ctrl, wrong_secret).await.expect("offer");
    assert_eq!(rejected(ack), "auth_failed");

    let mut tampered = session.offer(&nonce_o, "Tampered");
    tampered.mac[0] ^= 0x01;
    let ack = offer(&ctrl, tampered).await.expect("offer");
    assert_eq!(rejected(ack), "auth_failed");

    for (auth_key, name) in [
        (
            derive_pair_keys(&session.secret).invite_auth_key,
            "V1 Replay",
        ),
        (session.keys.invite_auth_key, "V1 Label Replay"),
    ] {
        let v1_mac = compute_pair_request_mac(
            &auth_key,
            &session.session_id,
            &owner_pub,
            &session.tv_pub,
            &commit,
            name,
        );
        let replay = PairCandidateOffer {
            mac: v1_mac,
            ..session.offer(&nonce_o, name)
        };
        let ack = offer(&ctrl, replay).await.expect("offer");
        assert_eq!(rejected(ack), "auth_failed", "{name}");
    }

    // The valid offer gets a signed answer, but no check code shows before the reveal.
    let ack = offer(&ctrl, session.offer(&nonce_o, "Commit Probe"))
        .await
        .expect("offer");
    assert!(ack.accepted, "{}", ack.error);
    assert_eq!(ack.device_name, "Protected TV");
    let ack_mac = compute_pair_candidate_ack_mac(
        &session.keys.invite_auth_key,
        &PairCandidateAck {
            session_id: &session.session_id,
            candidate_pub: &session.tv_pub,
            owner_pub: &owner_pub,
            nonce_o_commit: &commit,
            nonce_c: &ack.nonce_c,
            device_name: &ack.device_name,
        },
    );
    assert_eq!(ack.mac, ack_mac);
    assert_eq!(tv.pair_status().await.sas_code.as_deref(), Some(""));
    assert!(events_of(&events, "sas").is_empty());

    let early = deliver(
        &ctrl,
        PairCandidateDeliver {
            session_id: session.session_id,
            nonce: [0; 24],
            ciphertext: Bytes::from(vec![0u8; 32]),
        },
    )
    .await
    .expect("deliver");
    assert!(!early.linked);
    assert_eq!(early.reason, "not_revealed");

    let mut bad_nonce = nonce_o;
    bad_nonce[0] ^= 0xff;
    let revealed = reveal(&ctrl, &session, bad_nonce).await.expect("reveal");
    assert!(!revealed.ok);
    assert_eq!(revealed.error, "commit_mismatch");
    assert!(events_of(&events, "sas").is_empty());
    assert!(!tv.pair_status().await.active);
    assert_eq!(tv.status().await.channel, old_channel);
    assert_eq!(
        std::fs::read(&identity_file).expect("identity.json"),
        old_identity
    );
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 10b: an accepted offer that never reveals ends at the reveal timeout.
    let started = tv
        .pair_start(PairStartOptions {
            reveal_timeout_ms: Some(250),
            ..candidate("Caps TV")
        })
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    let ack = offer(&ctrl, session.offer(&rand::random(), "Slow Phone"))
        .await
        .expect("offer");
    assert!(ack.accepted, "{}", ack.error);
    wait_until!(
        "the unrevealed offer to time out",
        !tv.pair_status().await.active
    );
    wait_until!(
        "the TV's reveal_timeout event",
        events_of(&events, "failed")
            .iter()
            .any(|event| event["reason"] == "reveal_timeout")
    );
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 10c: after a good reveal, a sealed vault over the cap ends the session.
    let started = tv.pair_start(candidate("Caps TV")).await.expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    let nonce_o: [u8; 32] = rand::random();
    let ack = offer(&ctrl, session.offer(&nonce_o, "Owner Phone"))
        .await
        .expect("offer");
    assert!(ack.accepted, "{}", ack.error);
    let revealed = reveal(&ctrl, &session, nonce_o).await.expect("reveal");
    assert!(revealed.ok, "{}", revealed.error);
    let sas = compute_pair_sas_code(
        &session.keys.invite_auth_key,
        &session.session_id,
        &session.tv_pub,
        &owner_pub,
        &ack.nonce_c,
        Some(&nonce_o),
    );
    assert_eq!(tv.pair_status().await.sas_code, Some(sas.clone()));
    let shown = wait_for!(
        "the TV's sas event",
        events_of(&events, "sas").into_iter().next()
    );
    assert_eq!(shown["code"], sas.as_str());
    let big = deliver(
        &ctrl,
        PairCandidateDeliver {
            session_id: session.session_id,
            nonce: [0; 24],
            ciphertext: Bytes::from(vec![0xab; PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES + 1]),
        },
    )
    .await
    .expect("deliver");
    assert!(!big.linked);
    assert_eq!(big.reason, "ciphertext_too_large");
    assert!(!big.rolled_back);
    wait_until!(
        "the TV's ciphertext_too_large event",
        events_of(&events, "failed").iter().any(|event| {
            event["reason"] == "ciphertext_too_large" && event["step"] == "decrypt"
        })
    );
    assert!(!tv.pair_status().await.active);
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 9: a second valid offer ends the session.
    let started = tv
        .pair_start(candidate("One-Offer TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    let first = offer(&ctrl, session.offer(&rand::random(), "Phone 1"))
        .await
        .expect("offer");
    assert!(first.accepted, "{}", first.error);
    assert!(tv.pair_status().await.active);
    match offer(&ctrl, session.offer(&rand::random(), "Phone 1 Retry")).await {
        Ok(second) => {
            assert!(!second.accepted);
            assert_eq!(second.error, "offer_limit_exceeded");
        }
        Err(message) => assert!(message.to_lowercase().contains("closed"), "{message}"),
    }
    assert!(
        !tv.pair_status().await.active,
        "a second valid offer ends the session"
    );
    wait_until!(
        "the TV's offer_limit_exceeded event",
        events_of(&events, "failed")
            .iter()
            .any(|event| event["reason"] == "offer_limit_exceeded")
    );
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 4's limit: four bad MACs leave the session up, and the fifth ends it.
    let started = tv
        .pair_start(candidate("MAC Limit TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    for attempt in 1..=5 {
        let mut tampered = session.offer(&rand::random(), "Tampered");
        tampered.mac[0] ^= 0x01;
        let ack = offer(&ctrl, tampered).await.expect("offer");
        assert_eq!(rejected(ack), "auth_failed", "bad MAC {attempt}");
        assert_eq!(
            tv.pair_status().await.active,
            attempt < 5,
            "after bad MAC {attempt}"
        );
    }
    wait_until!(
        "the TV's auth_failed event",
        events_of(&events, "failed")
            .iter()
            .any(|event| event["reason"] == "auth_failed" && event["step"] == "offer")
    );
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 7a: a vault for another channel fails before the TV switches its seed.
    let started = tv
        .pair_start(candidate("Mismatch TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let ctrl = open_candidate(&conn).await;
    let nonce_o: [u8; 32] = rand::random();
    let ack = offer(&ctrl, session.offer(&nonce_o, "Owner Phone"))
        .await
        .expect("offer");
    assert!(ack.accepted, "{}", ack.error);
    let revealed = reveal(&ctrl, &session, nonce_o).await.expect("reveal");
    assert!(revealed.ok, "{}", revealed.error);
    let phone_id = derive_identity(PHRASE_PHONE).expect("phone phrase");
    let sealed = session.seal(
        &ack.nonce_c,
        &nonce_o,
        &json!({
            "masterSeed": phone_id.master_seed_hex(),
            "channelKey": "ff".repeat(32),
            "accountKey": phone_id.account_key,
            "inviterName": "Owner Phone",
        }),
    );
    let res = deliver(&ctrl, sealed).await.expect("deliver");
    assert!(!res.linked);
    assert_eq!(res.reason, "channel_mismatch");
    assert!(!res.rolled_back);
    wait_until!(
        "the TV's channel_mismatch event",
        events_of(&events, "failed")
            .iter()
            .any(|event| { event["reason"] == "channel_mismatch" && event["rolledBack"] == false })
    );
    assert!(
        events_of(&events, "reopening").is_empty(),
        "the TV checks the channel before it switches"
    );
    assert_eq!(tv.status().await.channel, old_channel);
    assert_eq!(
        std::fs::read(&identity_file).expect("identity.json"),
        old_identity
    );
    ctrl.close();
    tokio::time::sleep(SETTLE).await;

    // Test 10d: a TV that answers with a 129-byte name. The phone refuses it before the MAC.
    let tv_side = existing_connection(&tv, &phone.peer_key()).await;
    let answer = |_op: u64, _body: Body, _ctrl: Control| -> RequestFuture {
        Box::pin(async {
            Ok(Body::from(PairCandidateOfferAck {
                accepted: true,
                nonce_c: rand::random(),
                mac: [0; 32],
                device_name: "T".repeat(PAIR_CANDIDATE_MAX_NAME_BYTES + 1),
                error: String::new(),
            }))
        })
    };
    let fake = serve_channel(
        tv_side.mux(),
        &CANDIDATE,
        ControlHandlers {
            handled: 0b1111,
            on_request: Some(Arc::new(answer)),
            ..ControlHandlers::default()
        },
    );
    let invite = create_pair_candidate_invite(None, None, &tv.peer_key(), "", 0).expect("invite");
    let refused = within(
        "the phone's accept",
        phone.pair_accept(PairAcceptOptions {
            uri: invite.qr_payload,
            phone_name: "Phone".to_owned(),
            device_name: String::new(),
            timeout_ms: Some(10_000),
        }),
    )
    .await
    .expect_err("an over-long TV name");
    assert_eq!(
        refused.code.as_deref(),
        Some("name_too_long"),
        "{}",
        refused.message
    );
    drop(fake);

    tv.close().await.expect("close TV");
    phone.close().await.expect("close phone");
}

/// One run of the app's test 13: the TV's connection to the phone goes while `verifyLink` runs,
/// between the phone's `deliver` and the TV's answer.
async fn drop_mid_deliver(bootstrap: &Value, phone: &Arc<CoreNode>, verify_passes: bool) {
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let tv = guest(tv_dir.path(), bootstrap).await;
    let events = record_events(&tv);
    let verified = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let check = {
        let tv = Arc::downgrade(&tv);
        let phone_key = phone.peer_key();
        let verified = Arc::clone(&verified);
        let dropped = Arc::clone(&dropped);
        verify_link(move || {
            let tv = tv.clone();
            let phone_key = phone_key.clone();
            let verified = Arc::clone(&verified);
            let dropped = Arc::clone(&dropped);
            async move {
                if let Some(tv) = tv.upgrade() {
                    for conn in tv.net().connections() {
                        if conn.remote_public_key() == phone_key {
                            // `close()` only takes a public connection off the list; destroying
                            // its mux ends the stream, as the app's `sa.destroy()` does.
                            conn.close();
                            conn.mux().destroy();
                            if tokio::time::timeout(Duration::from_secs(5), conn.mux().closed())
                                .await
                                .is_ok()
                            {
                                dropped.store(true, Ordering::Release);
                            }
                        }
                    }
                }
                tokio::time::sleep(POLL).await;
                verified.store(true, Ordering::Release);
                if verify_passes {
                    Ok(())
                } else {
                    Err("mid_deliver_verify_failed".to_owned())
                }
            }
        })
    };
    let started = tv
        .pair_start(PairStartOptions {
            verify_link: Some(check),
            ..candidate("Drop Race TV")
        })
        .await
        .expect("start");
    let accepted = within(
        "the phone's accept",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept");
    assert_eq!(
        tv.pair_status().await.sas_code,
        Some(accepted.sas_code.clone())
    );
    // The phone may never get an answer: its connection goes before the TV sends one.
    let approving = {
        let phone = Arc::clone(phone);
        let request_id = accepted.request_id.clone();
        tokio::spawn(async move { phone.pair_approve(&request_id).await })
    };
    wait_until!(
        "the TV to finish the deliver after the drop",
        !tv.pair_status().await.active && verified.load(Ordering::Acquire)
    );
    assert!(
        dropped.load(Ordering::Acquire),
        "the TV's connection to the phone closed mid-deliver"
    );
    tokio::time::sleep(POLL).await;
    approving.abort();

    let terminal: Vec<Value> = events
        .lock()
        .expect("events")
        .iter()
        .filter(|event| event["type"] == "linked" || event["type"] == "failed")
        .cloned()
        .collect();
    assert_eq!(terminal.len(), 1, "{terminal:?}");
    let phone_id = derive_identity(PHRASE_PHONE).expect("phone phrase");
    if verify_passes {
        assert_eq!(terminal[0]["type"], "linked");
        assert_eq!(terminal[0]["channelKey"], phone_id.channel_key.as_str());
        assert_eq!(terminal[0]["accountKey"], phone_id.account_key.as_str());
        let disk: Value = serde_json::from_slice(
            &std::fs::read(tv_dir.path().join("identity.json")).expect("identity.json"),
        )
        .expect("identity JSON");
        assert_eq!(disk["masterSeed"], phone_id.master_seed_hex().as_str());
        assert!(tv.identity(false).await.expect("identity").mnemonic_set);
    } else {
        assert_eq!(terminal[0]["type"], "failed");
        assert_eq!(terminal[0]["reason"], "mid_deliver_verify_failed");
        assert_eq!(terminal[0]["step"], "verifying");
        assert_eq!(terminal[0]["rolledBack"], true);
        assert!(!tv_dir.path().join("identity.json").exists());
        let id = tv.identity(false).await.expect("identity");
        assert!(id.guest);
        assert!(!id.mnemonic_set);
    }
    tv.close().await.expect("close TV");
}

/// The app's test 13 (the 3f456b9ad guard): a drop mid-deliver ends with exactly one event, and
/// the identity matches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_mid_deliver_ends_with_one_event_and_a_matching_identity() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    drop_mid_deliver(&bootstrap, &phone, true).await;
    drop_mid_deliver(&bootstrap, &phone, false).await;
    phone.close().await.expect("close phone");
}

/// QR links under `privateRouting`, which the private overlay alone carries.
#[cfg(feature = "peeroxide-dht")]
mod private_routing {
    use super::*;
    use peartube_native::private_overlay::dht::DhtOptions;
    use peartube_native::private_overlay::peeroxide::open_dht;
    use peartube_native::private_overlay::{GuardOptions, PrivateGuard, create_private_guard};

    /// One private guard on the test network, as a relay runs it.
    async fn guard(bootstrap: &Value) -> PrivateGuard {
        let bootstrap: Vec<String> =
            serde_json::from_value(bootstrap.clone()).expect("bootstrap list");
        let dht = open_dht(DhtOptions {
            host: Some("127.0.0.1".to_owned()),
            port: 0,
            bootstrap: bootstrap.clone(),
        })
        .await
        .expect("guard dht");
        create_private_guard(
            dht,
            GuardOptions {
                host: Some("127.0.0.1".to_owned()),
                bootstrap,
                allow_loopback: Some(true),
                ..GuardOptions::default()
            },
        )
        .await
        .expect("private guard")
    }

    /// The app's QR link (#735) with private routing (#644): the phone links to the TV with no
    /// connection between them before, and neither node makes a public or LAN connection. The
    /// phone's session also dials the TV's key, so this test does not show that the phone found
    /// the TV through the pair topic; `topic_sessions_meet_with_no_prior_connection` in
    /// `tests/private_overlay.rs` covers the topic sessions.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_private_routed_qr_link_meets_through_the_overlay_alone() {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let bootstrap = testnet(&udx).await;
        let guards = [guard(&bootstrap).await, guard(&bootstrap).await];
        let tv_dir = tempfile::tempdir().expect("tv dir");
        let phone_dir = tempfile::tempdir().expect("phone dir");
        let tv = open(json!({
            "storage": storage(tv_dir.path()),
            "guest": true,
            "bootstrap": bootstrap,
            "privateRouting": true,
        }))
        .await;
        let phone = open(json!({
            "storage": storage(phone_dir.path()),
            "mnemonic": PHRASE_PHONE,
            "bootstrap": bootstrap,
            "privateRouting": true,
        }))
        .await;
        wait_until!(
            "a route at a guard for both nodes",
            guards
                .iter()
                .map(|guard| guard.stats().registered_routes)
                .sum::<usize>()
                >= 2
        );
        assert!(
            tv.net().connections().is_empty(),
            "the TV starts unconnected"
        );
        assert!(
            phone.net().connections().is_empty(),
            "the phone starts unconnected"
        );
        let events = record_events(&tv);

        let started = tv.pair_start(candidate("Private TV")).await.expect("start");
        let accepted = within(
            "the phone's accept over the overlay",
            phone.pair_accept(PairAcceptOptions {
                timeout_ms: Some(80_000),
                ..accept(qr_of(&started))
            }),
        )
        .await
        .expect("accept");
        assert_eq!(accepted.device_name, "Private TV");
        assert_eq!(accepted.peer_key, tv.peer_key());
        for node in [&tv, &phone] {
            let connections = node.net().connections();
            assert!(!connections.is_empty());
            assert!(
                connections.iter().all(ConnectionHandle::is_private),
                "only overlay connections"
            );
            let routes = node.net().sample().routes;
            assert_eq!((routes.public.peers, routes.lan.peers), (0, 0));
            assert!(routes.private.peers > 0);
        }

        let approved = within(
            "the phone's approve",
            phone.pair_approve(&accepted.request_id),
        )
        .await
        .expect("approve");
        assert_eq!(approved.linked, Some(true), "{approved:?}");
        wait_until!(
            "the TV's linked event",
            !events_of(&events, "linked").is_empty()
        );

        tv.close().await.expect("close TV");
        phone.close().await.expect("close phone");
        for guard in &guards {
            guard.close().await.expect("close guard");
        }
    }
}
