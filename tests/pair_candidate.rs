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
use peartube_native::adapters::LoopbackApi;
use peartube_native::backend::Backend;
use peartube_native::control_channel::{
    Control, ControlHandlers, RequestFuture, Spec, open_channel, serve_channel,
};
use peartube_native::control_protocol::{Body, PAIR_CANDIDATE};
use peartube_native::external::bridge::CoreExternalNode;
use peartube_native::external::store::ExternalStore;
use peartube_native::external::{ExternalHost, ExternalMeta, ExternalNode, ExternalOptions};
use peartube_native::http::{Api, Options};
use peartube_native::mnemonic::{derive_identity, generate_recovery_phrase};
use peartube_native::node::Node;
use peartube_native::node::account::AccountState;
use peartube_native::node::api::{
    ApiServer as _, Entry, MigrateOptions, OpenUri, PairAcceptOptions, PairJoinOptions,
    PairLinkCheck, PairStartOptions, PairStatus, PutMeta, SearchOptions, SourceSpec, VerifyLink,
};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::meta_helpers::parse_hex32;
use peartube_native::node::network::ConnectionHandle;
use peartube_native::pairing::{
    PAIR_CANDIDATE_MAX_CIPHERTEXT_BYTES, PAIR_CANDIDATE_MAX_NAME_BYTES, PAIR_DEFAULT_TTL_MS,
    PairCandidateAck, PairKeys, compute_pair_candidate_ack_mac, compute_pair_candidate_offer_mac,
    compute_pair_nonce_commit, compute_pair_request_mac, compute_pair_sas_code,
    create_pair_candidate_invite, create_pair_invite, derive_pair_candidate_keys, derive_pair_keys,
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

/// Closes the hand-driven candidate control channel and waits for both the local mux and the
/// TV's `on_peer_close` callback to finish before the next attempt opens a channel.
async fn close_candidate_and_wait(
    ctrl: &Control,
    conn: &ConnectionHandle,
    peer_close_rx: &mut tokio::sync::watch::Receiver<u64>,
    before_close: u64,
) {
    ctrl.close();
    tokio::time::timeout(CALL, ctrl.closed())
        .await
        .expect("local candidate control channel closed");
    tokio::time::timeout(CALL, peer_close_rx.wait_for(|&count| count > before_close))
        .await
        .expect("TV peer close callback ran")
        .expect("TV peer close watch open");
    wait_until!(
        "candidate protocol channel detached from phone mux",
        !conn.mux().is_opened(CANDIDATE.protocol.name, None)
    );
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

    // A distinct legacy folder with its own guest media copies into the founded channel.
    let legacy = tempfile::tempdir().expect("legacy dir");
    let legacy_clip: &[u8] = b"legacy-folder-guest-clip-bytes";
    {
        let old_guest = guest(legacy.path(), &offline).await;
        publish(
            &old_guest,
            "imdb:tt0000902",
            "Legacy Guest Clip",
            legacy_clip,
        )
        .await;
        old_guest.close().await.expect("close legacy guest");
    }
    let copied = founded
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(legacy.path())],
            ..MigrateOptions::default()
        })
        .await
        .expect("cross-store legacy copy succeeds");
    assert_eq!(copied.migrated, 1, "{copied:?}");
    assert_eq!(copied.copied, 1, "{copied:?}");
    assert_eq!(copied.zero_copy, 0, "{copied:?}");
    let legacy_rows = wait_for!(
        "the copied legacy video in the founded channel",
        founded
            .search(Some("imdb:tt0000902"), SearchOptions::default())
            .await
            .ok()
            .filter(|rows| rows.len() == 1)
    );
    assert_eq!(legacy_rows[0].title, "Legacy Guest Clip");
    let (legacy_status, legacy_body) = fetch(&legacy_rows[0].stream_url).await;
    assert!(
        matches!(legacy_status, 200 | 206),
        "legacy stream status {legacy_status}"
    );
    assert_eq!(legacy_body, legacy_clip, "the copied legacy video plays");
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

/// Two `pairJoin` attempts side by side (a retry with another code while the first still
/// waits): the one that fails clears only its own state. It cleared the verification code of the
/// attempt still waiting for the owner, so the joining device showed none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_join_keeps_the_code_of_the_join_beside_it() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let device_dir = tempfile::tempdir().expect("device dir");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let device = guest(device_dir.path(), &bootstrap).await;

    let started = owner
        .pair_start(PairStartOptions {
            device_name: Some("Owner".to_owned()),
            ..PairStartOptions::default()
        })
        .await
        .expect("start");
    let joining = tokio::spawn({
        let (device, uri) = (Arc::clone(&device), started.uri.clone());
        async move {
            device
                .pair_join(PairJoinOptions {
                    uri,
                    device_name: Some("New Device".to_owned()),
                    timeout_ms: Some(60_000),
                    apply_now: Some(false),
                    ..PairJoinOptions::default()
                })
                .await
        }
    });
    // The code the device shows and the request the owner holds, once they match. A request whose
    // connection the swarm dropped goes again with a new code, which replaces both.
    let shown_request = async || {
        for _ in 0..100 {
            let shown = device.pair_status().await.joining.map(|j| j.sas_code);
            if let Some(request) = owner.pair_status().await.pending_request
                && shown.as_deref() == Some(request.sas_code.as_str())
            {
                return Some(request);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        None
    };
    wait_for!(
        "the owner to see the join's request",
        owner.pair_status().await.pending_request
    );
    assert!(
        shown_request().await.is_some(),
        "the device shows no code of its request"
    );

    // An invite of a device that is nowhere: this join fails once it looked for it.
    let nowhere = create_pair_invite(None, None, &"ab".repeat(32), "", 0);
    let failed = within(
        "the join of a device that is nowhere",
        device.pair_join(PairJoinOptions {
            uri: Some(nowhere.uri.clone()),
            timeout_ms: Some(1_000),
            ..PairJoinOptions::default()
        }),
    )
    .await;
    assert!(failed.is_err(), "{failed:?}");
    let request = shown_request().await;
    assert!(
        request.is_some(),
        "the failed join cleared the code of the join still waiting"
    );
    let request = request.expect("the request the device shows");

    owner
        .pair_deny(&request.request_id, "denied")
        .await
        .expect("deny");
    let denied = within("the denied join", joining).await.expect("join task");
    assert!(denied.is_err(), "{denied:?}");
    assert!(device.pair_status().await.joining.is_none());

    device.close().await.expect("close device");
    owner.close().await.expect("close owner");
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
    let mut peer_close_rx = tv.on_pair_peer_close();
    let owner_pub = parse_hex32(&phone.peer_key()).expect("phone key");
    let conn = connection(&phone, &tv.peer_key()).await;

    // Test 4 and 10a: offers that break the name cap, the peer check or the MAC. None counts as
    // the one valid offer, and four bad MACs stay under the limit of five.
    let started = tv
        .pair_start(candidate("Protected TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

    // Test 10b: an accepted offer that never reveals ends at the reveal timeout.
    let started = tv
        .pair_start(PairStartOptions {
            reveal_timeout_ms: Some(250),
            ..candidate("Caps TV")
        })
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

    // Test 10c: after a good reveal, a sealed vault over the cap ends the session.
    let started = tv.pair_start(candidate("Caps TV")).await.expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

    // Test 9: a second valid offer ends the session.
    let started = tv
        .pair_start(candidate("One-Offer TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

    // Test 4's limit: four bad MACs leave the session up, and the fifth ends it.
    let started = tv
        .pair_start(candidate("MAC Limit TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

    // Test 7a: a vault for another channel fails before the TV switches its seed.
    let started = tv
        .pair_start(candidate("Mismatch TV"))
        .await
        .expect("start");
    let session = RawSession::new(&qr_of(&started), owner_pub);
    let before_close = *peer_close_rx.borrow_and_update();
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
    close_candidate_and_wait(&ctrl, &conn, &mut peer_close_rx, before_close).await;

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
    let mut event_rx = tv.on_pair_event();
    let peer_close_rx = tv.on_pair_peer_close();
    let verified = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let active_after_close = Arc::new(AtomicBool::new(false));
    let check = {
        let tv = Arc::downgrade(&tv);
        let phone_key = phone.peer_key();
        let verified = Arc::clone(&verified);
        let dropped = Arc::clone(&dropped);
        let active_after_close = Arc::clone(&active_after_close);
        let peer_close_rx = Arc::new(tokio::sync::Mutex::new(peer_close_rx));
        verify_link(move || {
            let tv = tv.clone();
            let phone_key = phone_key.clone();
            let verified = Arc::clone(&verified);
            let dropped = Arc::clone(&dropped);
            let active_after_close = Arc::clone(&active_after_close);
            let peer_close_rx = Arc::clone(&peer_close_rx);
            async move {
                if let Some(tv) = tv.upgrade() {
                    let mut rx = peer_close_rx.lock().await;
                    let before_close = *rx.borrow_and_update();
                    for conn in tv.net().connections() {
                        if conn.remote_public_key() == phone_key {
                            // `close()` only takes a public connection off the list; destroying
                            // its mux ends the stream, as the app's `sa.destroy()` does.
                            conn.close();
                            conn.mux().destroy();
                            tokio::time::timeout(Duration::from_secs(5), conn.mux().closed())
                                .await
                                .expect("mux closed mid-deliver");
                        }
                    }
                    // Wait for `CandidateHost::on_peer_close` itself to run while `delivering` is
                    // still true; removing `!cur.delivering` fails both this active check and the
                    // terminal event assertion below.
                    tokio::time::timeout(CALL, rx.wait_for(|&count| count > before_close))
                        .await
                        .expect("TV on_peer_close callback ran during verifyLink")
                        .expect("peer close watch open");
                    dropped.store(true, Ordering::Release);
                    active_after_close.store(tv.pair_status().await.active, Ordering::Release);
                }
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
    let observed_terminal = tokio::time::timeout(WAIT, async {
        loop {
            match event_rx.recv().await {
                Ok(ev) if ev["type"] == "linked" || ev["type"] == "failed" => break ev,
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    panic!("pair event stream closed before terminal event");
                }
            }
        }
    })
    .await
    .expect("timed out waiting for TV terminal pair event");
    wait_until!(
        "the TV to finish the deliver after the drop",
        !tv.pair_status().await.active && verified.load(Ordering::Acquire)
    );
    assert!(
        dropped.load(Ordering::Acquire),
        "the TV's connection to the phone closed mid-deliver"
    );
    assert!(
        active_after_close.load(Ordering::Acquire),
        "mid-deliver peer close callback must keep the active delivering session alive"
    );
    approving.abort();

    let mut terminal = vec![observed_terminal];
    while let Ok(ev) = event_rx.try_recv() {
        if ev["type"] == "linked" || ev["type"] == "failed" {
            terminal.push(ev);
        }
    }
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

/// Guest cannot grant writer roles (via node API or HTTP), while guest-local media publishing
/// continues to work and a linked owner can grant writer roles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guest_cannot_grant_writer_roles_while_linked_owner_can() {
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let offline = json!([OFFLINE]);
    let guest_tv = guest(tv_dir.path(), &offline).await;
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;

    // Guest-local media writes must still work.
    let clip = b"guest-local-media-bytes".repeat(128);
    publish(
        &guest_tv,
        "imdb:tt0000951",
        "Guest Local Still Works",
        &clip,
    )
    .await;
    let found = guest_tv
        .search(Some("imdb:tt0000951"), SearchOptions::default())
        .await
        .expect("guest search");
    assert_eq!(found.len(), 1);

    let target_writer = "ab".repeat(32);
    let len_before = guest_tv.channel().local_length();
    let denied = guest_tv
        .grant_writer(&target_writer, "writer", "Blocked Guest Grant")
        .await
        .expect_err("guest grant_writer must fail");
    assert!(
        denied.to_string().to_lowercase().contains("guest"),
        "expected guest error, got: {denied}"
    );
    assert_eq!(
        guest_tv.channel().local_length(),
        len_before,
        "guest grant denial must reject before appending"
    );

    let guest_token = "guest-writer-test-token";
    let guest_api = Api::with_node(
        Options {
            api_token: Some(guest_token.to_owned()),
            ..Options::default()
        },
        Arc::clone(&guest_tv),
    )
    .bind(loopback())
    .await
    .expect("guest api");
    let (status, body) = post(
        guest_api.addr(),
        guest_token,
        "/v1/identity/writers",
        &json!({ "writer": target_writer, "role": "writer", "alias": "HTTP Blocked" }),
    )
    .await;
    assert_eq!(status, 400, "HTTP guest grant must fail: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .to_lowercase()
            .contains("guest"),
        "{body}"
    );
    assert_eq!(
        guest_tv.channel().local_length(),
        len_before,
        "HTTP guest grant denial must not append"
    );
    assert!(
        guest_tv
            .identity(false)
            .await
            .expect("guest id")
            .writers
            .is_empty(),
        "guest must expose no granted writers"
    );

    // Positive control: a linked owner succeeds via both node API and HTTP.
    let owner_grant = owner
        .grant_writer(&target_writer, "writer", "Owner Granted")
        .await
        .expect("owner grant_writer must succeed");
    assert!(owner_grant.granted);
    assert_eq!(owner_grant.writer, target_writer);

    let second_writer = "cd".repeat(32);
    let owner_token = "owner-writer-test-token";
    let owner_api = Api::with_node(
        Options {
            api_token: Some(owner_token.to_owned()),
            ..Options::default()
        },
        Arc::clone(&owner),
    )
    .bind(loopback())
    .await
    .expect("owner api");
    let (owner_status, owner_body) = post(
        owner_api.addr(),
        owner_token,
        "/v1/identity/writers",
        &json!({ "writer": second_writer, "role": "mod", "alias": "HTTP Owner Granted" }),
    )
    .await;
    assert_eq!(
        owner_status, 200,
        "HTTP owner grant must succeed: {owner_body}"
    );
    assert_eq!(owner_body["granted"], true);
    let owner_writers = owner.identity(false).await.expect("owner id").writers;
    assert!(
        owner_writers
            .iter()
            .any(|w| w.key == target_writer && w.role == "writer"),
        "{owner_writers:?}"
    );
    assert!(
        owner_writers
            .iter()
            .any(|w| w.key == second_writer && w.role == "mod"),
        "{owner_writers:?}"
    );

    guest_api.close().await;
    owner_api.close().await;
    guest_tv.close().await.expect("close guest");
    owner.close().await.expect("close owner");
}

/// Failed candidate verification must roll back Account Sync as well as identity files:
/// closed for a former guest, and restored to the preceding account for a previously linked node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_link_rolls_back_account_sync_for_guest_and_linked_node() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let phone_id = derive_identity(PHRASE_PHONE).expect("phone phrase");

    // Case 1: former guest -> candidate Account Sync opens during verify_link, then closes on rollback.
    let guest_dir = tempfile::tempdir().expect("guest dir");
    let tv_guest = guest(guest_dir.path(), &bootstrap).await;
    assert!(!tv_guest.account_sync_status().await.open);
    let saw_candidate_account = Arc::new(AtomicBool::new(false));
    let guest_check = {
        let tv = Arc::downgrade(&tv_guest);
        let expected_acc = phone_id.account_key.clone();
        let saw = Arc::clone(&saw_candidate_account);
        verify_link(move || {
            let tv = tv.clone();
            let expected_acc = expected_acc.clone();
            let saw = Arc::clone(&saw);
            async move {
                if let Some(tv) = tv.upgrade() {
                    let st = tv.account_sync_status().await;
                    if st.open && st.account_key == expected_acc {
                        saw.store(true, Ordering::Release);
                    }
                }
                Err("reject_guest_candidate".to_owned())
            }
        })
    };
    let started = tv_guest
        .pair_start(PairStartOptions {
            verify_link: Some(guest_check),
            ..candidate("Rollback Guest TV")
        })
        .await
        .expect("start guest");
    let accepted = within(
        "phone accept guest",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept guest");
    let approved = within(
        "phone approve guest",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve guest");
    assert_eq!(approved.linked, Some(false));
    assert_eq!(approved.rolled_back, Some(true));
    assert!(
        saw_candidate_account.load(Ordering::Acquire),
        "verify_link should observe the candidate Account Sync session open before failing"
    );
    let after_guest = tv_guest.account_sync_status().await;
    assert!(
        !after_guest.open,
        "former guest Account Sync must be closed after rollback: {after_guest:?}"
    );
    assert!(
        after_guest.account_key.is_empty(),
        "former guest must not expose candidate account_key after rollback: {after_guest:?}"
    );
    tv_guest.close().await.expect("close guest");

    // Case 2: previously linked node -> Account Sync returns to its preceding account after rollback.
    let linked_dir = tempfile::tempdir().expect("linked dir");
    let tv_linked = seeded(linked_dir.path(), PHRASE_TV_OLD, &bootstrap).await;
    let old_id = derive_identity(PHRASE_TV_OLD).expect("old tv phrase");
    let before_linked = tv_linked.account_sync_status().await;
    assert!(before_linked.open, "seeded TV opens its own Account Sync");
    assert_eq!(before_linked.account_key, old_id.account_key);

    let saw_linked_candidate = Arc::new(AtomicBool::new(false));
    let linked_check = {
        let tv = Arc::downgrade(&tv_linked);
        let expected_acc = phone_id.account_key.clone();
        let saw = Arc::clone(&saw_linked_candidate);
        verify_link(move || {
            let tv = tv.clone();
            let expected_acc = expected_acc.clone();
            let saw = Arc::clone(&saw);
            async move {
                if let Some(tv) = tv.upgrade() {
                    let st = tv.account_sync_status().await;
                    if st.open && st.account_key == expected_acc {
                        saw.store(true, Ordering::Release);
                    }
                }
                Err("reject_relink_candidate".to_owned())
            }
        })
    };
    let started = tv_linked
        .pair_start(PairStartOptions {
            verify_link: Some(linked_check),
            ..candidate("Rollback Linked TV")
        })
        .await
        .expect("start linked");
    let accepted = within(
        "phone accept linked",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept linked");
    let approved = within(
        "phone approve linked",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve linked");
    assert_eq!(approved.linked, Some(false));
    assert_eq!(approved.rolled_back, Some(true));
    assert!(
        saw_linked_candidate.load(Ordering::Acquire),
        "verify_link should observe candidate Account Sync before rollback"
    );
    let after_linked = tv_linked.account_sync_status().await;
    assert!(
        after_linked.open,
        "previously linked node must reopen its prior Account Sync after rollback: {after_linked:?}"
    );
    assert_eq!(
        after_linked.account_key, old_id.account_key,
        "Account Sync must return to the preceding account, not the candidate"
    );

    tv_linked.close().await.expect("close linked");
    phone.close().await.expect("close phone");
}

/// Guest receiver boots in its peer store with local media, links via QR, and then starts the
/// linked node in a distinct tracker store: guest media migrates across stores and stays readable
/// even after the original receiver store is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guest_receiver_qr_link_migrates_media_across_distinct_stores() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let phone_id = derive_identity(PHRASE_PHONE).expect("phone phrase");
    publish(
        &phone,
        "imdb:tt0000954",
        "Phone Owner Movie",
        &b"phone-owner-movie".repeat(256),
    )
    .await;

    let root = tempfile::tempdir().expect("tv root");
    let cast_dir = root.path().join("cast");
    let receiver_dir = root.path().join("receiver-peer");
    let trackers_dir = root.path().join("trackers");
    std::fs::create_dir_all(&cast_dir).expect("cast dir");
    std::fs::create_dir_all(&receiver_dir).expect("receiver dir");
    std::fs::create_dir_all(&trackers_dir).expect("trackers dir");

    // Seed guest media inside the receiver's peer store before launching the TV backend.
    let guest_bytes = b"guest-receiver-cross-store-video-payload-".repeat(400);
    {
        let tv_seed = guest(&receiver_dir, &bootstrap).await;
        publish(
            &tv_seed,
            "imdb:tt0000955",
            "Receiver Guest Video",
            &guest_bytes,
        )
        .await;
        tv_seed.close().await.expect("close seeded guest receiver");
    }

    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
        if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
            let _ = line_tx.send(val);
        }
    })
    .expect("spawn backend");
    let events: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let next_id = AtomicUsize::new(1);

    async fn backend_rpc(
        backend: &Backend,
        next_id: &AtomicUsize,
        events: &Arc<Mutex<Vec<Value>>>,
        line_rx: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
        method: &str,
        params: Value,
    ) -> Value {
        let id = next_id.fetch_add(1, Ordering::Relaxed);
        backend
            .send(&json!({ "id": id, "method": method, "params": params }).to_string())
            .expect("send rpc");
        tokio::time::timeout(WAIT, async {
            loop {
                let msg = line_rx.recv().await.expect("backend channel open");
                if msg.get("id").and_then(Value::as_u64) == Some(id as u64) {
                    if let Some(err) = msg.get("error").and_then(Value::as_str) {
                        panic!("backend RPC {id} ({method}) failed: {err}");
                    }
                    break msg.get("result").cloned().unwrap_or(Value::Null);
                }
                events.lock().expect("events").push(msg);
            }
        })
        .await
        .expect("backend RPC timeout")
    }

    let _ = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "init",
        json!({ "castStorage": cast_dir.display().to_string() }),
    )
    .await;
    let recv = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "receiverStart",
        json!({
            "guest": true,
            "peerStorage": receiver_dir.display().to_string(),
            "settings": { "bootstrap": bootstrap, "lanDiscovery": false }
        }),
    )
    .await;
    assert!(
        recv.get("apiUrl")
            .and_then(Value::as_str)
            .is_some_and(|u| u.starts_with("http://")),
        "receiverStart apiUrl: {recv}"
    );

    // Pair the guest receiver with the phone via QR.
    let started = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "pairStart",
        json!({ "mode": "candidate", "deviceName": "Distinct Store TV" }),
    )
    .await;
    let qr_payload = started["qrPayload"].as_str().expect("qrPayload").to_owned();
    let accepted = within(
        "phone accept receiver",
        phone.pair_accept(accept(qr_payload)),
    )
    .await
    .expect("accept receiver");
    let approved = within(
        "phone approve receiver",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve receiver");
    assert_eq!(approved.linked, Some(true), "{approved:?}");

    // The TV host starts the linked node on the worker's `linked` pair event
    // (TvFirstRunState.kt `finalizeCandidateLink`), which also records the guest handoff. The
    // phone's approval can return before the TV has seen it.
    tokio::time::timeout(WAIT, async {
        loop {
            let linked = events.lock().expect("events").iter().any(|ev| {
                ev.get("event").and_then(Value::as_str) == Some("pairEvent")
                    && ev
                        .get("pairEvent")
                        .and_then(|d| d.get("type"))
                        .and_then(Value::as_str)
                        == Some("linked")
            });
            if linked {
                break;
            }
            let msg = line_rx.recv().await.expect("backend open");
            events.lock().expect("events").push(msg);
        }
    })
    .await
    .expect("backend linked pair event");

    // Start the linked node under a distinct trackers dir (selecting `trackers/linked`, != receiver_dir).
    let started_linked = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "start",
        json!({
            "trackersDir": trackers_dir.display().to_string(),
            "defaultFolder": "default",
            "masterSeed": phone_id.master_seed_hex(),
            "settings": {
                "masterSeed": phone_id.master_seed_hex(),
                "bootstrap": bootstrap,
                "lanDiscovery": false
            }
        }),
    )
    .await;
    assert_eq!(started_linked["guest"], false);
    assert_eq!(started_linked["channel"], phone_id.channel_key.as_str());
    let linked_dir = trackers_dir.join("default");
    assert!(
        linked_dir.join("corestore").exists(),
        "linked start must open its distinct canonical store under trackers/default"
    );
    assert_ne!(linked_dir, receiver_dir);

    // Wait for automatic post-start migration to copy the guest video across stores into linked_dir.
    let migrated_entry = tokio::time::timeout(WAIT, async {
        loop {
            let rows = backend_rpc(
                &backend,
                &next_id,
                &events,
                &mut line_rx,
                "search",
                json!({ "id": "imdb:tt0000955" }),
            )
            .await;
            if let Some(first) = rows.as_array().and_then(|arr| arr.first()).cloned() {
                break first;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("guest video migrated automatically into distinct linked store");
    assert_eq!(migrated_entry["title"], "Receiver Guest Video");

    let marker_prefix = phone_id
        .channel_key
        .get(..16)
        .unwrap_or(&phone_id.channel_key);
    let marker = receiver_dir.join(format!(".migrated-to-{marker_prefix}"));
    wait_until!(
        "cross-store migration completion marker written",
        marker.exists()
    );

    // Delete the original receiver store completely so streaming proves bytes live in linked_dir.
    std::fs::remove_dir_all(&receiver_dir).expect("delete original receiver store");
    let media_url = migrated_entry["downloadUrl"]
        .as_str()
        .or_else(|| migrated_entry["streamUrl"].as_str())
        .expect("migrated entry URL");
    let (status, body) = fetch(media_url).await;
    assert!(matches!(status, 200 | 206), "migrated media HTTP {status}");
    assert_eq!(
        body, guest_bytes,
        "migrated video bytes must match original guest media after receiver store removal"
    );

    // A follow-up explicit migration is a clean no-op. The automatic run can still be finishing
    // after it wrote the marker, and a call during a run shares that run and its result
    // (`migrateLocalLibrary` coalesces, as `if (inflight) return inflight` does in the app's
    // src/node/migrate.js), so the call after that one is the fresh run.
    let _ = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "migrateLocalLibrary",
        json!({}),
    )
    .await;
    let rerun = backend_rpc(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "migrateLocalLibrary",
        json!({}),
    )
    .await;
    assert_eq!(rerun["migrated"], 0, "{rerun}");
    assert_eq!(rerun["copied"], 0, "{rerun}");

    backend.shutdown();
    phone.close().await.expect("close phone");
}

/// Negative control for receiver migration scoping: a non-guest receiver on Account A with local
/// public media followed by a normal start for Account B in a distinct store must NOT copy A's
/// media into B or mark A's receiver store as migrated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrelated_account_start_does_not_migrate_prior_receiver_media() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let acct_a = derive_identity(PHRASE_TV_OLD).expect("account A phrase");
    let acct_b = derive_identity(PHRASE_PHONE).expect("account B phrase");

    let root = tempfile::tempdir().expect("tv root");
    let cast_dir = root.path().join("cast");
    let receiver_dir = root.path().join("receiver-acct-a");
    let trackers_dir = root.path().join("trackers");
    std::fs::create_dir_all(&cast_dir).expect("cast dir");
    std::fs::create_dir_all(&receiver_dir).expect("receiver dir");
    std::fs::create_dir_all(&trackers_dir).expect("trackers dir");

    // Seed Account A's local public video in the receiver store.
    {
        let node_a = seeded(&receiver_dir, PHRASE_TV_OLD, &bootstrap).await;
        publish(
            &node_a,
            "imdb:tt0000956",
            "Account A Receiver Video",
            &b"account-a-video-bytes".repeat(128),
        )
        .await;
        node_a.close().await.expect("close seeded account A");
    }

    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
        if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
            let _ = line_tx.send(val);
        }
    })
    .expect("spawn backend");
    let next_id = AtomicUsize::new(1);

    async fn call_rpc(
        backend: &Backend,
        next_id: &AtomicUsize,
        line_rx: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
        method: &str,
        params: Value,
    ) -> Value {
        let id = next_id.fetch_add(1, Ordering::Relaxed);
        backend
            .send(&json!({ "id": id, "method": method, "params": params }).to_string())
            .expect("send rpc");
        tokio::time::timeout(WAIT, async {
            loop {
                let msg = line_rx.recv().await.expect("backend channel open");
                if msg.get("id").and_then(Value::as_u64) == Some(id as u64) {
                    if let Some(err) = msg.get("error").and_then(Value::as_str) {
                        panic!("backend RPC {id} ({method}) failed: {err}");
                    }
                    break msg.get("result").cloned().unwrap_or(Value::Null);
                }
            }
        })
        .await
        .expect("backend RPC timeout")
    }

    let _ = call_rpc(
        &backend,
        &next_id,
        &mut line_rx,
        "init",
        json!({ "castStorage": cast_dir.display().to_string() }),
    )
    .await;
    let _ = call_rpc(
        &backend,
        &next_id,
        &mut line_rx,
        "receiverStart",
        json!({
            "guest": false,
            "peerStorage": receiver_dir.display().to_string(),
            "masterSeed": acct_a.master_seed_hex(),
            "settings": {
                "masterSeed": acct_a.master_seed_hex(),
                "bootstrap": bootstrap,
                "lanDiscovery": false
            }
        }),
    )
    .await;

    // Normal start for unrelated Account B in a distinct store (no guest QR link handoff).
    let started_b = call_rpc(
        &backend,
        &next_id,
        &mut line_rx,
        "start",
        json!({
            "trackersDir": trackers_dir.display().to_string(),
            "defaultFolder": "default",
            "masterSeed": acct_b.master_seed_hex(),
            "settings": {
                "masterSeed": acct_b.master_seed_hex(),
                "bootstrap": bootstrap,
                "lanDiscovery": false
            }
        }),
    )
    .await;
    assert_eq!(started_b["channel"], acct_b.channel_key.as_str());

    // Explicitly invoking migrateLocalLibrary must NOT include Account A's receiver store.
    let mig = call_rpc(
        &backend,
        &next_id,
        &mut line_rx,
        "migrateLocalLibrary",
        json!({}),
    )
    .await;
    assert_eq!(mig["migrated"], 0, "{mig}");
    assert_eq!(mig["copied"], 0, "{mig}");

    let rows = call_rpc(
        &backend,
        &next_id,
        &mut line_rx,
        "search",
        json!({ "id": "imdb:tt0000956" }),
    )
    .await;
    assert_eq!(
        rows.as_array().map(Vec::len),
        Some(0),
        "Account B must not receive Account A's receiver media: {rows}"
    );
    let b_prefix = acct_b.channel_key.get(..16).unwrap_or(&acct_b.channel_key);
    assert!(
        !receiver_dir
            .join(format!(".migrated-to-{b_prefix}"))
            .exists(),
        "Account A's receiver store must not be marked migrated into Account B"
    );

    backend.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_rescans_old_markers_and_keeps_incomplete_blobs_and_their_source() {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;
    let primary = owner.status().await.channel;
    let marker = format!(".migrated-to-{}", primary.get(..16).expect("prefix"));
    let full = tempfile::tempdir().expect("complete");
    let partial = tempfile::tempdir().expect("partial");
    let good = guest(full.path(), &offline).await;
    publish(&good, "imdb:tt0000911", "Complete", b"complete clip").await;
    good.close().await.expect("close complete");
    std::fs::write(full.path().join(&marker), "{}").expect("old marker");
    std::fs::write(
        full.path().join("identity.json"),
        json!({ "mnemonic": PHRASE_PHONE }).to_string(),
    )
    .expect("legacy identity");

    let missing = guest(partial.path(), &offline).await;
    let key = missing.channel().primary_key();
    missing
        .channel()
        .append(json!({
            "type":"announce","id":"imdb:tt0000912","title":"Incomplete","size":10,
            "sha256":"aa".repeat(32),"blobs":"bb".repeat(32),
            "blob":{"blockOffset":0,"blockLength":1,"byteOffset":0,"byteLength":10}
        }))
        .await
        .expect("announce without local blocks");
    missing.close().await.expect("close partial");
    owner
        .add_source(SourceSpec::Uri(key.clone()), false)
        .await
        .expect("follow");
    let invalid = json!({"version":2,"to":primary,"locked":"0","holdsActive":false});
    let path = partial.path().join(&marker);
    std::fs::write(&path, invalid.to_string()).expect("ill-typed marker");

    let result = within(
        "reclaim",
        owner.reclaim_legacy_storage(vec![storage(full.path()), storage(partial.path())], None),
    )
    .await
    .expect("rescan");
    assert_eq!((result.migrated, result.removed), (1, 0), "{result:?}");
    assert!(full.path().join("corestore").exists());
    assert_names_the_missing_title(&path, "imdb:tt0000912");
    assert!(owner.list_sources().await.iter().any(|src| src.key == key));
    owner.close().await.expect("close owner");
}

/// A finished marker names a title that the folder does not hold whole, and why.
fn assert_names_the_missing_title(marker: &Path, id: &str) {
    let marker = std::fs::read_to_string(marker).expect("marker");
    let marker: Value = serde_json::from_str(&marker).expect("marker json");
    assert_eq!(marker["unmigrated"], 1, "{marker}");
    assert_eq!(
        marker["missing"],
        json!([{ "id": id, "title": "Incomplete", "reason": "incomplete" }])
    );
}

/// A store an older build left behind: one film of the [`PHRASE_PHONE`] account, then `files`
/// beside it. Returns the folder and the film's announce.
async fn old_folder(id: &str, files: &[(&str, &[u8])]) -> (tempfile::TempDir, Value) {
    let dir = tempfile::tempdir().expect("old folder");
    let old = guest(dir.path(), &json!([OFFLINE])).await;
    let meta = PutMeta {
        id: id.to_owned(),
        title: "Old Film".to_owned(),
        private_entry: None,
        epoch: None,
        store: None,
        expected_size: None,
        extra: serde_json::Map::new(),
    };
    let film = old
        .put(meta, NodeSource::bytes(b"old film bytes"))
        .await
        .expect("put");
    let film = serde_json::to_value(&film).expect("announce");
    old.channel().append(film.clone()).await.expect("announce");
    old.close().await.expect("close old");
    let identity = json!({ "mnemonic": PHRASE_PHONE }).to_string();
    std::fs::write(dir.path().join("identity.json"), identity).expect("legacy identity");
    for (name, body) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, body).expect("saved file");
    }
    (dir, film)
}

/// Reclaim copies only the user's own titles, so the other saved files must stay as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_keeps_an_old_folder_that_still_holds_saved_files() {
    let kept = json!(["ab".repeat(32)]).to_string();
    let pins = json!([{ "key": "kept-from-another-channel" }]).to_string();
    let cases: [(&str, &[u8]); 5] = [
        ("jobs.json", b"[{\"jobId\":\"1\",\"status\":\"running\"}]"),
        ("pins.json", pins.as_bytes()),
        ("kept-copies.json", kept.as_bytes()),
        ("staging/Artist - Album (2020)/01 - Song.flac", b"flac"),
        ("pins.json", b"[{\"key\":"),
    ];
    for (name, body) in cases {
        let (old, _) = old_folder("imdb:tt9400001", &[(name, body)]).await;
        let owner_dir = tempfile::tempdir().expect("owner");
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        // The second call reads the marker that the first one wrote.
        for migrated in [1, 0] {
            let res = owner
                .reclaim_legacy_storage(vec![storage(old.path())], None)
                .await
                .expect("reclaim");
            assert_eq!(
                (res.migrated, res.removed, res.kept),
                (migrated, 0, 1),
                "{name}: {res:?}"
            );
            assert_eq!((res.freed_bytes, res.kept_bytes > 0), (0, true), "{res:?}");
            let saved = std::fs::read(old.path().join(name)).expect("still there");
            assert_eq!(saved, body, "{name}");
        }
        owner.close().await.expect("close owner");
    }
}

/// The library can list a title whose bytes only the old folder holds. An older build certified
/// such a folder with a complete version-2 marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_keeps_the_only_copy_of_a_title_the_library_lists_without_its_bytes() {
    let (old, film) = old_folder("imdb:tt9400002", &[]).await;
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    owner.channel().append(film).await.expect("list the film");
    let primary = owner.status().await.channel;
    let marker = json!({
        "version": 2, "to": primary, "at": 1, "copied": 0, "locked": 0, "holdsActive": false,
        "unmigrated": 0
    });
    std::fs::write(
        old.path().join(format!(
            ".migrated-to-{}",
            primary.get(..16).expect("prefix")
        )),
        marker.to_string(),
    )
    .expect("old marker");
    for _ in 0..2 {
        let res = owner
            .reclaim_legacy_storage(vec![storage(old.path())], None)
            .await
            .expect("reclaim");
        assert_eq!((res.removed, res.kept), (0, 1), "{res:?}");
    }
    assert!(old.path().join("corestore").exists());
    owner.close().await.expect("close owner");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_title_deleted_after_the_copy_stays_deleted_and_follows_are_imported_once() {
    let (old, _) = old_folder("imdb:tt9400003", &[]).await;
    let owner_dir = tempfile::tempdir().expect("owner");
    let imports = Arc::new(AtomicUsize::new(0));
    for (start, migrated) in [1, 0, 0].into_iter().enumerate() {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let calls = Arc::clone(&imports);
        // The first import cannot save the follows, so the second start tries again.
        let import = Arc::new(move |_: &Path| calls.fetch_add(1, Ordering::SeqCst) > 0);
        let res = owner
            .reclaim_legacy_storage(vec![storage(old.path())], Some(import))
            .await
            .expect("reclaim");
        assert_eq!((res.migrated, res.removed), (migrated, 0), "{res:?}");
        let rows = owner
            .search(Some("imdb:tt9400003"), SearchOptions::default())
            .await
            .expect("search");
        assert_eq!(rows.len() as u64, migrated, "start {start}: {rows:?}");
        for film in rows {
            assert!(film.local, "{film:?}");
            owner.remove(&film.key).await.expect("remove");
        }
        owner.close().await.expect("close owner");
    }
    assert_eq!(imports.load(Ordering::SeqCst), 2);
}

/// Both engines read each other's marker: the table is the app's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_folder_marker_means_the_same_as_in_the_app() {
    let table: Value =
        serde_json::from_str(include_str!("../fixtures/storage-format-reference.json"))
            .expect("storage-format-reference.json");
    let rows = table["legacy"]["markers"].as_array().expect("markers");
    assert!(!rows.is_empty());
    for row in rows {
        let name = &row["name"];
        let (old, film) = old_folder("imdb:tt9400004", &[]).await;
        let owner_dir = tempfile::tempdir().expect("owner");
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let to = owner.status().await.channel;
        let title = format!(
            "{}\\u0000{}\\u0000{}",
            film["id"].as_str().expect("id"),
            film["sha256"].as_str().expect("sha256"),
            film["size"]
        );
        let store = peartube_native::node::migrate::read_store_stamp(old.path())
            .expect("store stamp")
            .hash;
        let text = match &row["marker"] {
            Value::String(text) => text.clone(),
            marker => marker.to_string(),
        }
        .replace("$to", &to)
        .replace("$store", &store)
        .replace("$title", &title);
        let path = old
            .path()
            .join(format!(".migrated-to-{}", to.get(..16).expect("prefix")));
        std::fs::write(&path, &text).expect("marker");
        let res = owner
            .reclaim_legacy_storage(vec![storage(old.path())], None)
            .await
            .expect("reclaim");
        assert_eq!(json!(res.migrated), row["migrated"], "{name}: {res:?}");
        let after = std::fs::read_to_string(&path).expect("marker stays");
        if row["finished"] == true {
            assert_eq!(after, text, "{name}: not scanned");
        } else {
            let after: Value = serde_json::from_str(&after).expect("marker json");
            assert_eq!(
                (&after["version"], &after["unmigrated"]),
                (&json!(3), &json!(0)),
                "{name}: scanned, then finished"
            );
            assert!(
                after["store"].as_str().is_some_and(|s| s.len() == 64),
                "{name}: finished marker carries store stamp: {after}"
            );
        }
        owner.close().await.expect("close owner");
    }
}

/// Builds before `unmigrated` was recorded wrote a well-typed version-2 marker even after skipping a
/// blob the folder did not hold whole. Reclaim must rescan such a folder of the active account.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_rescans_a_version_2_marker_without_unmigrated_and_keeps_an_incomplete_blob() {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;
    let primary = owner.status().await.channel;
    let marker = format!(".migrated-to-{}", primary.get(..16).expect("prefix"));
    let partial = tempfile::tempdir().expect("partial");
    let missing = guest(partial.path(), &offline).await;
    let key = missing.channel().primary_key();
    missing
        .channel()
        .append(json!({
            "type":"announce","id":"imdb:tt0000913","title":"Incomplete","size":10,
            "sha256":"aa".repeat(32),"blobs":"cc".repeat(32),
            "blob":{"blockOffset":0,"blockLength":1,"byteOffset":0,"byteLength":10}
        }))
        .await
        .expect("announce without local blocks");
    missing.close().await.expect("close partial");
    std::fs::write(
        partial.path().join("identity.json"),
        json!({ "mnemonic": PHRASE_PHONE }).to_string(),
    )
    .expect("legacy identity");
    owner
        .add_source(SourceSpec::Uri(key.clone()), false)
        .await
        .expect("follow");
    let unproven =
        json!({"version":2,"to":primary,"at":1,"copied":0,"locked":0,"holdsActive":false});
    let path = partial.path().join(&marker);
    std::fs::write(&path, unproven.to_string()).expect("old version-2 marker");

    let result = within(
        "reclaim",
        owner.reclaim_legacy_storage(vec![storage(partial.path())], None),
    )
    .await
    .expect("rescan");
    assert_eq!(result.removed, 0, "{result:?}");
    assert!(
        partial.path().join("corestore").exists(),
        "the folder that still holds an uncopied entry stays"
    );
    assert_names_the_missing_title(&path, "imdb:tt0000913");
    assert!(owner.list_sources().await.iter().any(|src| src.key == key));
    owner.close().await.expect("close owner");
}

/// A legacy store that cannot be opened must return an error, keep its channels followed, and stay
/// unmarked for a retry. A title whose bytes do not match its SHA-256 fails at every try, so the
/// marker names it once; its channel stays followed too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_legacy_migration_reports_error_keeps_source_followed_and_leaves_unmarked() {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;
    let owner_channel = owner.status().await.channel;
    let prefix = owner_channel.get(..16).unwrap_or(&owner_channel);

    // Case A: locked legacy store -> open fails -> Err returned, ghost stays followed, no marker,
    // and retry after closing the lock holder succeeds cleanly.
    let locked_dir = tempfile::tempdir().expect("locked legacy dir");
    let holder = guest(locked_dir.path(), &offline).await;
    let guest_bytes = b"retryable-legacy-guest-clip".repeat(128);
    let guest_key = publish(
        &holder,
        "imdb:tt0000957",
        "Locked Legacy Clip",
        &guest_bytes,
    )
    .await;
    owner
        .add_source(SourceSpec::Uri(guest_key.clone()), false)
        .await
        .expect("follow locked guest channel");

    let open_err = owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(locked_dir.path())],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect_err("locked legacy store must return an error, not silent Ok");
    assert!(
        open_err.contains("incomplete") && open_err.contains("failed"),
        "{open_err}"
    );
    assert!(
        owner
            .list_sources()
            .await
            .iter()
            .any(|src| src.key == guest_key),
        "failed legacy channel must stay followed"
    );
    let locked_marker = locked_dir.path().join(format!(".migrated-to-{prefix}"));
    assert!(
        !locked_marker.exists(),
        "failed legacy store must not be marked migrated"
    );

    // Release the lock and retry: migration succeeds, unfollows ghost, and writes marker.
    holder.close().await.expect("close lock holder");
    let retried = owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(locked_dir.path())],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect("retry after lock release succeeds");
    assert_eq!(retried.copied, 1, "{retried:?}");
    assert_eq!(retried.migrated, 1, "{retried:?}");
    assert!(retried.cleaned_sources.contains(&guest_key), "{retried:?}");
    assert!(
        locked_marker.exists(),
        "clean retry writes completion marker"
    );

    // Case B: SHA-256 mismatch in legacy store -> named in the marker, keeps ghost followed.
    let bad_dir = tempfile::tempdir().expect("bad hash dir");
    let bad_guest_key = {
        let bad_guest = guest(bad_dir.path(), &offline).await;
        let bad_key = bad_guest.channel().primary_key();
        let data = b"payload-with-tampered-sha256".repeat(64);
        let published = bad_guest
            .publish(
                PutMeta {
                    id: "imdb:tt0000958".to_owned(),
                    title: "Valid Clip".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: Some(Some(data.len() as u64)),
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(data),
            )
            .await
            .expect("publish blob");
        let mut tampered = serde_json::to_value(&published.announce).expect("announce json");
        tampered["id"] = json!("imdb:tt0000959");
        tampered["title"] = json!("Tampered Hash Clip");
        tampered["sha256"] = json!("00".repeat(32));
        bad_guest
            .channel()
            .append(tampered)
            .await
            .expect("append tampered announce");
        bad_guest.close().await.expect("close bad hash guest");
        bad_key
    };
    owner
        .add_source(SourceSpec::Uri(bad_guest_key.clone()), false)
        .await
        .expect("follow tampered guest channel");

    owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(bad_dir.path())],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect("the other titles are copied");
    let rows = owner
        .search(Some("imdb:tt0000959"), SearchOptions::default())
        .await
        .expect("search");
    assert!(rows.is_empty(), "wrong bytes are never listed: {rows:?}");
    assert!(
        owner
            .list_sources()
            .await
            .iter()
            .any(|src| src.key == bad_guest_key),
        "channel with hash mismatch failure must remain followed"
    );
    let marker = std::fs::read_to_string(bad_dir.path().join(format!(".migrated-to-{prefix}")))
        .expect("marker");
    let marker: Value = serde_json::from_str(&marker).expect("marker json");
    assert_eq!(
        marker["missing"],
        json!([{
            "id": "imdb:tt0000959", "title": "Tampered Hash Clip", "reason": "checksum"
        }])
    );

    owner.close().await.expect("close owner");
}

/// Candidate Account Sync opened during pre-verdict verification must NOT publish updates to the
/// live loopback provider sync until pairing commits: rejecting leaves seeded local TorBox/indexer
/// keys intact on disk, while accepting applies and persists the newer candidate update.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provisional_candidate_account_does_not_overwrite_provider_keys_until_commit() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;

    let tv_dir = tempfile::tempdir().expect("tv dir");
    let tv_config_dir = tempfile::tempdir().expect("tv external config dir");
    let now_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64;

    // Seed local TorBox + indexer keys on the TV's stable external config store.
    let seeded_store = ExternalStore::open(tv_config_dir.path());
    seeded_store
        .update(&json!({
            "debrid": [{ "id": "tb-local", "type": "torbox", "apiKey": "local-torbox-secret" }],
            "indexers": [{
                "id": "ix-local",
                "type": "torznab",
                "url": "https://local.ix.test",
                "apiKey": "local-ix-secret"
            }],
            "updatedAt": now_ts
        }))
        .expect("seed local TV provider keys");
    drop(seeded_store);

    // Publish a deliberately NEWER candidate `external:config` on the phone that explicitly clears
    // debrid keys and replaces the indexer.
    let candidate_ts = now_ts + 60_000;
    phone
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-candidate",
                    "type": "torznab",
                    "url": "https://candidate.ix.test",
                    "apiKey": "candidate-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": candidate_ts
            }),
        )
        .await
        .expect("phone puts newer external:config");

    let tv = guest(tv_dir.path(), &bootstrap).await;
    let loopback = LoopbackApi::new(0);
    loopback
        .sync_external_storage(Some(tv_config_dir.path().to_path_buf()), Vec::new())
        .await
        .expect("pin external config dir");
    let _api_url = loopback
        .start(Arc::clone(&tv), Arc::new(|_| {}))
        .await
        .expect("start loopback api");

    // Part 1: REJECTED pairing — wait inside verify_link until the candidate `external:config`
    // actually replicates onto the provisional Account Sync session, assert provisional flag is
    // active, then reject. Local provider keys must remain intact on disk!
    let saw_replicated_config = Arc::new(AtomicBool::new(false));
    let saw_provisional = Arc::new(AtomicBool::new(false));
    let reject_check = {
        let tv = Arc::downgrade(&tv);
        let saw_cfg = Arc::clone(&saw_replicated_config);
        let saw_prov = Arc::clone(&saw_provisional);
        verify_link(move || {
            let tv = tv.clone();
            let saw_cfg = Arc::clone(&saw_cfg);
            let saw_prov = Arc::clone(&saw_prov);
            async move {
                if let Some(tv) = tv.upgrade() {
                    saw_prov.store(tv.is_account_provisional(), Ordering::Release);
                    let got = tokio::time::timeout(Duration::from_secs(20), async {
                        loop {
                            if let Ok(state) = tv.account_state().await
                                && state
                                    .raw
                                    .get("external:config")
                                    .and_then(|v| v.get("value"))
                                    .and_then(|v| v.get("updatedAt"))
                                    .and_then(Value::as_u64)
                                    == Some(candidate_ts)
                            {
                                break true;
                            }
                            tokio::time::sleep(POLL).await;
                        }
                    })
                    .await
                    .unwrap_or(false);
                    saw_cfg.store(got, Ordering::Release);
                }
                Err("reject_candidate_provider_sync".to_owned())
            }
        })
    };

    let started = tv
        .pair_start(PairStartOptions {
            verify_link: Some(reject_check),
            ..candidate("Provider Guard TV")
        })
        .await
        .expect("start reject pair");
    let accepted = within(
        "phone accept reject pair",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept reject pair");
    let approved = within(
        "phone approve reject pair",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve reject pair");
    assert_eq!(approved.linked, Some(false));
    assert_eq!(approved.rolled_back, Some(true));
    assert!(
        saw_provisional.load(Ordering::Acquire),
        "Account Sync must be provisional during verify_link"
    );
    assert!(
        saw_replicated_config.load(Ordering::Acquire),
        "candidate external:config must replicate during verify_link to prove guard blocked import"
    );
    assert!(
        !tv.is_account_provisional(),
        "provisional flag must clear after rollback"
    );

    // Reopen ExternalStore from disk: seeded local TorBox + indexer keys must be 100% untouched.
    let reopened_after_reject = ExternalStore::open(tv_config_dir.path()).get();
    assert_eq!(reopened_after_reject.debrid.len(), 1);
    assert_eq!(
        reopened_after_reject.debrid[0].api_key,
        "local-torbox-secret"
    );
    assert!(!reopened_after_reject.debrid_cleared);
    assert_eq!(reopened_after_reject.indexers.len(), 1);
    assert_eq!(reopened_after_reject.indexers[0].api_key, "local-ix-secret");

    // Part 2: ACCEPTED pairing — once pairing commits, the deferred Account Sync notification
    // publishes the candidate update and persists it to disk.
    let started_ok = tv
        .pair_start(candidate("Provider Guard TV"))
        .await
        .expect("start accept pair");
    let accepted_ok = within(
        "phone accept ok pair",
        phone.pair_accept(accept(qr_of(&started_ok))),
    )
    .await
    .expect("accept ok pair");
    let approved_ok = within(
        "phone approve ok pair",
        phone.pair_approve(&accepted_ok.request_id),
    )
    .await
    .expect("approve ok pair");
    assert_eq!(approved_ok.linked, Some(true), "{approved_ok:?}");
    assert!(!tv.is_account_provisional());

    wait_until!(
        "accepted candidate external:config persisted to disk",
        ExternalStore::open(tv_config_dir.path()).get().updated_at == candidate_ts
    );
    let reopened_after_accept = ExternalStore::open(tv_config_dir.path()).get();
    assert!(
        reopened_after_accept.debrid.is_empty() && reopened_after_accept.debrid_cleared,
        "accepted newer debrid clear must apply: {reopened_after_accept:?}"
    );
    assert_eq!(reopened_after_accept.indexers.len(), 1);
    assert_eq!(
        reopened_after_accept.indexers[0].api_key,
        "candidate-ix-secret"
    );

    loopback.close().await;
    tv.close().await.expect("close tv");
    phone.close().await.expect("close phone");
}

struct PausedVaultExternalNode {
    inner: CoreExternalNode,
    entered: tokio::sync::watch::Sender<usize>,
    release: tokio::sync::watch::Receiver<bool>,
}

impl ExternalNode for PausedVaultExternalNode {
    fn search<'a>(
        &'a self,
        id: Option<&'a str>,
        options: SearchOptions,
    ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
        self.inner.search(id, options)
    }

    fn search_global<'a>(
        &'a self,
        query: &'a str,
        id: Option<&'a str>,
        limit: usize,
        background: bool,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        self.inner.search_global(query, id, limit, background)
    }

    fn open_uri<'a>(
        &'a self,
        uri: &'a str,
        join_source: bool,
    ) -> BoxFuture<'a, Result<OpenUri, String>> {
        self.inner.open_uri(uri, join_source)
    }

    fn private_routing(&self) -> bool {
        self.inner.private_routing()
    }

    fn meta(&self) -> Option<Arc<dyn ExternalMeta>> {
        self.inner.meta()
    }

    fn vault_locked(&self) -> BoxFuture<'static, bool> {
        let inner = CoreExternalNode(Arc::clone(&self.inner.0));
        let entered = self.entered.clone();
        let mut release = self.release.clone();
        Box::pin(async move {
            let locked = inner.vault_locked().await;
            entered.send_modify(|n| *n += 1);
            while !*release.borrow() {
                tokio::time::timeout(WAIT, release.changed())
                    .await
                    .expect("release timeout")
                    .expect("release channel open");
            }
            locked
        })
    }

    fn committed_account_generation(&self) -> Option<u64> {
        self.inner.committed_account_generation()
    }

    fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
        self.inner.account_state()
    }

    fn account_state_committed(
        &self,
        expected_generation: u64,
    ) -> BoxFuture<'static, Result<AccountState, String>> {
        self.inner.account_state_committed(expected_generation)
    }

    fn account_put(&self, key: String, value: Value) -> BoxFuture<'static, Result<(), String>> {
        self.inner.account_put(key, value)
    }

    fn account_put_committed(
        &self,
        expected_generation: u64,
        key: String,
        value: Value,
    ) -> BoxFuture<'static, Result<(), String>> {
        self.inner
            .account_put_committed(expected_generation, key, value)
    }
}

/// An in-flight `sync_from_account` and `push_config_to_account_sync` that already passed the
/// initial committed-generation check before pairing started must abort when pairing switches the
/// node into a provisional candidate account, leaving local disk untouched and leaking nothing to
/// the provisional account.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inflight_provider_sync_aborts_across_provisional_candidate_switch() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let tv_config_dir = tempfile::tempdir().expect("tv config dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let tv = seeded(tv_dir.path(), PHRASE_TV_OLD, &bootstrap).await;

    let now_ts = now_ms();
    let seeded_store = ExternalStore::open(tv_config_dir.path());
    seeded_store
        .update(&json!({
            "debrid": [{ "id": "tb-local", "type": "torbox", "apiKey": "local-torbox-secret" }],
            "indexers": [{
                "id": "ix-local",
                "type": "torznab",
                "url": "https://local.ix.test",
                "apiKey": "local-ix-secret"
            }],
            "updatedAt": now_ts
        }))
        .expect("seed local TV provider keys");
    drop(seeded_store);

    let candidate_ts = now_ts + 60_000;
    phone
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-candidate",
                    "type": "torznab",
                    "url": "https://candidate.ix.test",
                    "apiKey": "candidate-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": candidate_ts
            }),
        )
        .await
        .expect("phone puts newer external:config");

    let gen_before = tv
        .committed_account_generation()
        .expect("committed generation before pairing");
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0usize);
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);

    let paused_node: Arc<dyn ExternalNode> = Arc::new(PausedVaultExternalNode {
        inner: CoreExternalNode(Arc::clone(&tv)),
        entered: entered_tx,
        release: release_rx,
    });
    let mut opts = ExternalOptions::with_defaults(tv_config_dir.path());
    opts.node = Arc::new(move || Some(Arc::clone(&paused_node)));
    let host = ExternalHost::open(opts);

    // Launch both inbound (`sync_from_account`) and outbound (`update_config` ->
    // `push_config_to_account_sync`) BEFORE pairing starts so both capture `gen_before` and pause
    // inside `vault_locked()`.
    let inbound_host = Arc::clone(&host);
    let inbound_task = tokio::spawn(async move { inbound_host.sync_from_account().await });

    let outbound_host = Arc::clone(&host);
    let outbound_task = tokio::spawn(async move {
        outbound_host
            .update_config(json!({
                "debrid": [{ "id": "tb-local", "type": "torbox", "apiKey": "inflight-local-torbox-secret" }],
                "updatedAt": now_ts + 1000
            }))
            .await
    });

    while *entered_rx.borrow() < 2 {
        tokio::time::timeout(WAIT, entered_rx.changed())
            .await
            .expect("both in-flight provider sync calls reach gate")
            .expect("entered channel open");
    }

    let inbound_slot = Arc::new(tokio::sync::Mutex::new(Some(inbound_task)));
    let outbound_slot = Arc::new(tokio::sync::Mutex::new(Some(outbound_task)));
    let tv_for_verify = Arc::clone(&tv);
    let release_for_verify = release_tx.clone();
    let cfg_path = tv_config_dir.path().to_path_buf();

    let started = tv
        .pair_start(PairStartOptions {
            verify_link: Some(verify_link(move || {
                let tv = Arc::clone(&tv_for_verify);
                let release_tx = release_for_verify.clone();
                let inbound_slot = Arc::clone(&inbound_slot);
                let outbound_slot = Arc::clone(&outbound_slot);
                let cfg_path = cfg_path.clone();
                async move {
                    wait_until!(
                        "candidate external:config replicated while provisional",
                        tv.account_state()
                            .await
                            .ok()
                            .and_then(|st| st.external_config)
                            .and_then(|v| v.get("updatedAt").and_then(Value::as_u64))
                            == Some(candidate_ts)
                    );
                    assert!(tv.is_account_provisional());
                    assert_eq!(tv.committed_account_generation(), None);
                    assert!(
                        tv.account_state_committed(gen_before).await.is_err(),
                        "committed read must reject provisional session"
                    );
                    assert!(
                        tv.account_put_committed(
                            gen_before,
                            "external:config",
                            json!({ "leaked": true })
                        )
                        .await
                        .is_err(),
                        "committed write must reject provisional session"
                    );

                    // Release both paused in-flight tasks right while the provisional candidate
                    // account is active and wait for them to finish before rolling back.
                    let _ = release_tx.send(true);
                    let inbound_res = within(
                        "paused sync_from_account completes",
                        inbound_slot.lock().await.take().expect("inbound task"),
                    )
                    .await
                    .expect("inbound join");
                    assert!(
                        !inbound_res,
                        "in-flight sync_from_account must abort across provisional switch"
                    );
                    let outbound_res = within(
                        "paused update_config completes",
                        outbound_slot.lock().await.take().expect("outbound task"),
                    )
                    .await
                    .expect("outbound join");
                    assert!(outbound_res.is_ok(), "{outbound_res:?}");

                    // Local disk must NOT have been overwritten by the candidate's newer clear.
                    let on_disk = ExternalStore::open(&cfg_path).get();
                    assert_eq!(on_disk.debrid.len(), 1, "{on_disk:?}");
                    assert_eq!(on_disk.debrid[0].api_key, "inflight-local-torbox-secret");
                    assert!(!on_disk.debrid_cleared);
                    assert_eq!(on_disk.indexers.len(), 1);
                    assert_eq!(on_disk.indexers[0].api_key, "local-ix-secret");

                    // Provisional candidate account must NOT have received leaked local keys.
                    let prov_cfg = tv
                        .account_state()
                        .await
                        .expect("provisional state")
                        .external_config
                        .expect("candidate external:config");
                    assert_eq!(prov_cfg["updatedAt"].as_u64(), Some(candidate_ts));
                    assert_eq!(prov_cfg["debridCleared"].as_bool(), Some(true));
                    assert_eq!(
                        prov_cfg["indexers"][0]["apiKey"].as_str(),
                        Some("candidate-ix-secret")
                    );

                    Err("reject provisional candidate after straddle".to_owned())
                }
            })),
            ..candidate("Straddle Guard TV")
        })
        .await
        .expect("start straddle pair");

    let accepted = within(
        "phone accept straddle pair",
        phone.pair_accept(accept(qr_of(&started))),
    )
    .await
    .expect("accept straddle pair");
    let rejected = within(
        "phone approve rejected straddle pair",
        phone.pair_approve(&accepted.request_id),
    )
    .await
    .expect("approve returns rejected verdict");
    assert_eq!(rejected.linked, Some(false), "{rejected:?}");

    wait_until!(
        "tv rolls back provisional flag after straddle rejection",
        !tv.is_account_provisional()
    );
    let gen_after = tv
        .committed_account_generation()
        .expect("committed generation restored after rollback");
    assert_ne!(
        gen_after, gen_before,
        "rollback must advance committed generation so stale tokens stay invalid"
    );
    assert!(
        tv.account_state_committed(gen_before).await.is_err(),
        "stale pre-pairing generation must remain rejected after rollback"
    );
    assert!(
        tv.account_put_committed(gen_before, "external:config", json!({ "stale": true }))
            .await
            .is_err(),
        "stale pre-pairing generation write must remain rejected after rollback"
    );

    // Phone's own account remains completely free of leaked local TV keys.
    let phone_cfg = phone
        .account_state()
        .await
        .expect("phone account state")
        .external_config
        .expect("phone external:config");
    assert_eq!(phone_cfg["updatedAt"].as_u64(), Some(candidate_ts));
    assert_eq!(phone_cfg["debridCleared"].as_bool(), Some(true));
    assert_eq!(
        phone_cfg["indexers"][0]["apiKey"].as_str(),
        Some("candidate-ix-secret")
    );

    let final_disk = ExternalStore::open(tv_config_dir.path()).get();
    assert_eq!(final_disk.debrid.len(), 1);
    assert_eq!(final_disk.debrid[0].api_key, "inflight-local-torbox-secret");
    assert!(!final_disk.debrid_cleared);
    assert_eq!(final_disk.indexers.len(), 1);
    assert_eq!(final_disk.indexers[0].api_key, "local-ix-secret");

    host.shutdown().await;
    tv.close().await.expect("close tv");
    phone.close().await.expect("close phone");
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create dst dir");
    for entry in std::fs::read_dir(src).expect("read src dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir_recursive(&path, &target);
        } else {
            std::fs::copy(&path, &target).expect("copy file");
        }
    }
}

/// A store of this device that holds the channel of another person as an older build left it: with
/// that person's blocks, and under `tracker` a writer of this device that points to the channel.
async fn followed_store(titles: usize) -> (tempfile::TempDir, String) {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let (phrase, _, _) = generate_recovery_phrase(12);
    let owner = seeded(owner_dir.path(), &phrase, &offline).await;
    let key = owner.status().await.channel;
    for n in 0..titles {
        publish(&owner, &format!("imdb:tt{n}"), "Film", &[7; 9000]).await;
    }
    owner.close().await.expect("close owner");
    let dir = tempfile::tempdir().expect("followed dir");
    let store_dir = dir.path().join("corestore");
    copy_dir_recursive(&owner_dir.path().join("corestore"), &store_dir);
    let store = corestore::Corestore::open(&store_dir).expect("followed store");
    let local = store
        .namespace("tracker")
        .get(corestore::GetOptions::name("local"))
        .await
        .expect("local writer");
    let referrer = parse_hex32(&key).expect("channel key");
    local
        .set_user_data("referrer", Some(&referrer))
        .await
        .expect("referrer");
    local.close();
    store.close().await;
    (dir, key)
}

/// The app's `test/migrate-followed-channel.test.js`: an old build kept a followed channel under
/// `tracker` too. The migration must not end that follow on every device of the account.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_folder_of_a_followed_channel_does_not_end_the_follow() {
    for titles in [0, 2] {
        let (old, key) = followed_store(titles).await;
        let dir = tempfile::tempdir().expect("dir");
        let node = seeded(dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        node.add_source(SourceSpec::Uri(key.clone()), false)
            .await
            .expect("follow");
        let record = format!("source:{key}");
        node.account_put(&record, json!({ "key": key, "name": "A friend" }))
            .await
            .expect("account record");
        let res = within(
            "the migration",
            node.migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            }),
        )
        .await
        .expect("migrate");
        assert_eq!(res.copied, titles as u64, "the old folder was read");
        assert!(res.cleaned_sources.is_empty(), "{res:?}");
        assert!(node.list_sources().await.iter().any(|src| src.key == key));
        let account = node.account_state().await.expect("account");
        assert!(account.raw.contains_key(&record));
        node.close().await.expect("close");
    }
}

/// An open source holds the writer lock of its channel, so the migration must not open the channel
/// a second time: it would wait for that lock until the source closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_source_in_the_same_store_does_not_block_the_migration() {
    let offline = json!([OFFLINE]);
    let options = || MigrateOptions {
        cleanup_ghosts: true,
        ..MigrateOptions::default()
    };
    let migrate = Duration::from_secs(20);

    let (dir, friend) = followed_store(1).await;
    let node = seeded(dir.path(), PHRASE_PHONE, &offline).await;
    node.add_source(SourceSpec::Uri(friend.clone()), true)
        .await
        .expect("follow a friend");
    let res = tokio::time::timeout(migrate, node.migrate_local_library(options()))
        .await
        .expect("the migration ends with a friend's channel open")
        .expect("migrate");
    assert_eq!((res.zero_copy, res.cleaned_sources.len()), (0, 0));
    assert!(
        node.list_sources()
            .await
            .iter()
            .any(|src| src.key == friend)
    );
    node.close().await.expect("close");

    let dir = tempfile::tempdir().expect("dir");
    let first = guest(dir.path(), &offline).await;
    let own = publish(&first, "imdb:tt1", "Film", &[7; 9000]).await;
    first.close().await.expect("close guest");
    let node = seeded(dir.path(), PHRASE_PHONE, &offline).await;
    node.add_source(SourceSpec::Uri(own.clone()), true)
        .await
        .expect("follow the first channel");
    let res = tokio::time::timeout(migrate, node.migrate_local_library(options()))
        .await
        .expect("the migration ends with the old channel open")
        .expect("migrate");
    assert_eq!((res.zero_copy, res.cleaned_sources), (1, vec![own]));
    node.close().await.expect("close");
}

/// `channelComplete`: a channel of this device whose entry the run could not copy — wrapped for
/// another key, or one whose blocks this store does not hold — did not finish migrating, so
/// `cleanupGhostSources` must leave its follow and its Account Sync record in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_store_channel_with_an_uncopied_entry_keeps_its_follow() {
    let offline = json!([OFFLINE]);
    for wrapped in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let first = guest(dir.path(), &offline).await;
        let own = publish(&first, "imdb:tt1", "Film", &[7; 9000]).await;
        let mut uncopied = json!({
            "type": "announce",
            "id": "imdb:tt2",
            "title": "Uncopied",
            "size": 10,
            "sha256": "aa".repeat(32),
            "blobs": "cc".repeat(32),
            "blob": {"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 10}
        });
        if wrapped {
            uncopied["wrappedKey"] = json!("dd".repeat(72));
        }
        first
            .channel()
            .append(uncopied)
            .await
            .expect("append an entry the copy cannot take");
        first.close().await.expect("close guest");

        let node = seeded(dir.path(), PHRASE_PHONE, &offline).await;
        node.add_source(SourceSpec::Uri(own.clone()), true)
            .await
            .expect("follow the channel");
        let record = format!("source:{own}");
        node.account_put(&record, json!({ "key": own, "name": "Mine" }))
            .await
            .expect("account record");
        let res = within(
            "the migration",
            node.migrate_local_library(MigrateOptions {
                cleanup_ghosts: true,
                ..MigrateOptions::default()
            }),
        )
        .await
        .expect("migrate");
        assert!(
            res.cleaned_sources.is_empty(),
            "wrapped={wrapped}: an uncopied entry keeps the ghost source: {res:?}"
        );
        assert!(
            node.list_sources().await.iter().any(|src| src.key == own),
            "wrapped={wrapped}: the channel stays followed"
        );
        assert!(
            node.account_state()
                .await
                .expect("account")
                .raw
                .contains_key(&record),
            "wrapped={wrapped}: the account record stays"
        );
        node.close().await.expect("close");
    }
}

/// The user deletes a title while the old folder refuses its marker: the title must not come back,
/// whether this run copied it or the library held it before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_title_deleted_after_a_refused_marker_write_stays_deleted() {
    for held_before in [false, true] {
        let (old, _) = old_folder("imdb:tt9400005", &[]).await;
        let owner_dir = tempfile::tempdir().expect("owner");
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let primary = owner.status().await.channel;
        let marker = old.path().join(format!(
            ".migrated-to-{}",
            primary.get(..16).expect("prefix")
        ));
        let options = || MigrateOptions {
            legacy_dirs: vec![storage(old.path())],
            cleanup_ghosts: true,
            force: false,
        };
        if held_before {
            let copy = owner.migrate_local_library(options()).await.expect("copy");
            assert_eq!(copy.copied, 1, "{copy:?}");
            std::fs::remove_file(&marker).expect("drop the marker");
        }
        // A directory sits where the marker file goes.
        std::fs::create_dir_all(&marker).expect("marker dir");
        for (run, expected) in [1, 0, 0].into_iter().enumerate() {
            let res = owner.migrate_local_library(options()).await;
            assert!(res.is_err(), "the marker write is refused: {res:?}");
            let rows = owner
                .search(Some("imdb:tt9400005"), SearchOptions::default())
                .await
                .expect("search");
            assert_eq!(
                rows.len(),
                expected,
                "held before: {held_before}, run {run}: {rows:?}"
            );
            for film in rows {
                owner.remove(&film.key).await.expect("remove");
            }
        }
        owner.close().await.expect("close owner");
    }
}

/// App #1056: a plan with nothing to copy still writes the marker, so a title that is in the
/// library but not in the marker is not lost when the write is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_copy_plan_still_keeps_the_history_when_the_marker_write_is_refused() {
    let (old, _key) = followed_store(2).await;
    let dir = tempfile::tempdir().expect("dir");
    let active = dir.path().to_path_buf();
    let node = seeded(dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = node.status().await.channel;
    let marker = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    let options = || MigrateOptions {
        legacy_dirs: vec![storage(old.path())],
        cleanup_ghosts: true,
        force: false,
    };
    let first = node
        .migrate_local_library(options())
        .await
        .expect("first run");
    assert_eq!(first.copied, 2, "{first:?}");
    // The marker is dropped, as it is when the user deletes the titles, and the next write refused.
    std::fs::remove_file(&marker).expect("drop the marker");
    std::fs::create_dir_all(&marker).expect("marker dir");
    let second = node.migrate_local_library(options()).await;
    assert!(
        second.is_err(),
        "a refused marker write ends the run: {second:?}"
    );
    let history: Value = serde_json::from_slice(
        &std::fs::read(active.join(".reclaim-history.json")).expect("history beside the store"),
    )
    .expect("history json");
    assert_eq!(history["version"], json!(1), "{history}");
    assert_eq!(
        history["titles"].as_array().expect("titles").len(),
        2,
        "the library's own titles are in the history: {history}"
    );
    node.close().await.expect("close");
}

/// A run that cannot read one channel of the old folder stops before its finishing save. The
/// titles that the library already holds must be saved by then, also when there is nothing to
/// copy: else a title that the user deletes next is copied back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_copy_plan_that_stops_early_still_keeps_a_deleted_title_deleted() {
    const FILM: &str = "imdb:tt9400006";
    let (old, _) = old_folder(FILM, &[]).await;
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = owner.status().await.channel;
    let options = || MigrateOptions {
        legacy_dirs: vec![storage(old.path())],
        cleanup_ghosts: true,
        force: false,
    };
    let copy = owner.migrate_local_library(options()).await.expect("copy");
    assert_eq!(copy.copied, 1, "{copy:?}");
    let marker = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).expect("prefix")
    ));
    std::fs::remove_file(&marker).expect("drop the marker");

    // The folder also names a channel whose head record is damaged.
    let store = corestore::Corestore::open(&old.path().join("corestore")).expect("old store");
    let damaged = store
        .namespace("damaged")
        .get(corestore::GetOptions::name("local"))
        .await
        .expect("damaged channel");
    damaged
        .append(&[b"entry".as_slice()])
        .await
        .expect("a block");
    let key = *damaged.key();
    damaged
        .set_user_data("autobee/local", Some(&key))
        .await
        .expect("local writer");
    damaged
        .set_user_data("autobee/head", Some(&[0xff]))
        .await
        .expect("damaged head");
    damaged.close();
    store.close().await;
    let founded: String = key.iter().map(|byte| format!("{byte:02x}")).collect();
    std::fs::write(
        old.path().join("identity.json"),
        json!({ "mnemonic": PHRASE_PHONE, "founded": founded }).to_string(),
    )
    .expect("legacy identity");

    for (run, expected) in [1, 0].into_iter().enumerate() {
        let stopped = owner
            .migrate_local_library(options())
            .await
            .expect_err("a channel that cannot be read stops the run");
        assert!(
            stopped.contains(&format!("legacy channel {founded} could not be read")),
            "{stopped}"
        );
        let rows = owner
            .search(Some(FILM), SearchOptions::default())
            .await
            .expect("search");
        assert_eq!(rows.len(), expected, "run {run}: {rows:?}");
        for film in rows {
            owner.remove(&film.key).await.expect("remove");
        }
    }
    owner.close().await.expect("close owner");
}

/// `saveMarkerOrHistory`: an old folder that refuses the marker write leaves the same history
/// beside the active store, so a later start still knows what the copy had reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_marker_write_keeps_the_history_beside_the_store() {
    let (old, _key) = followed_store(2).await;
    let dir = tempfile::tempdir().expect("dir");
    let active = dir.path().to_path_buf();
    let node = seeded(dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = node.status().await.channel;
    let marker = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    // The old folder refuses the marker write: a directory sits where the marker file goes.
    std::fs::create_dir_all(&marker).expect("marker dir");
    let options = || MigrateOptions {
        legacy_dirs: vec![storage(old.path())],
        cleanup_ghosts: true,
        force: false,
    };
    let first = node.migrate_local_library(options()).await;
    assert!(
        first.is_err(),
        "a refused marker write ends the run: {first:?}"
    );
    assert!(!marker.is_file(), "the marker was refused");
    let history: Value = serde_json::from_slice(
        &std::fs::read(active.join(".reclaim-history.json")).expect("history beside the store"),
    )
    .expect("history json");
    assert_eq!(history["version"], json!(1), "{history}");
    assert_eq!(history["to"], json!(primary), "{history}");
    node.close().await.expect("close");
}

/// `saveMarkerOrHistory` in `importFollowsOnce`: a folder whose follows were imported while the
/// marker write failed is not imported again, so a creator the user unfollowed does not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_follows_marker_keeps_the_folder_in_the_history() {
    const ACCOUNT: &str = "44";
    let account = ACCOUNT.repeat(32);
    let (old, _key) = followed_store(0).await;
    std::fs::write(
        old.path().join("identity.json"),
        json!({ "masterSeed": account }).to_string(),
    )
    .expect("legacy identity");
    let dir = tempfile::tempdir().expect("dir");
    let active = dir.path().to_path_buf();
    let node = create_node(json!({
        "storage": active,
        "bootstrap": [OFFLINE],
        "worklet": true,
        "streamServer": false,
        "masterSeed": account
    }))
    .await
    .expect("create_node");
    let primary = node.status().await.channel;
    let marker = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).unwrap_or(&primary)
    ));
    let saved = old.path().join("completed-marker");
    let target = marker.clone();
    let backup = saved.clone();
    let log = active.join("follows-imported.log");
    let seen = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&seen);
    let import: peartube_native::node::migrate::FollowsImporter = Arc::new(move |_dir: &Path| {
        use std::io::Write as _;
        if counted.fetch_add(1, Ordering::SeqCst) == 0 {
            // Refuse only the follows write, after the title scan has finished.
            std::fs::rename(&target, &backup).expect("completed marker");
            std::fs::create_dir(&target).expect("block the follows marker");
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .expect("import log");
        writeln!(file, "imported").expect("import log line");
        true
    });
    let dirs = || vec![storage(old.path())];
    node.reclaim_legacy_storage(dirs(), Some(Arc::clone(&import)))
        .await
        .expect("first reclaim");
    assert_eq!(seen.load(Ordering::SeqCst), 1, "the follows were imported");
    assert!(marker.is_dir(), "the follows marker could not be written");
    std::fs::remove_dir(&marker).expect("unblock the marker");
    std::fs::rename(&saved, &marker).expect("restore the completed marker");
    let completed: Value =
        serde_json::from_slice(&std::fs::read(&marker).expect("marker")).expect("marker json");
    assert_eq!(completed["unmigrated"], json!(0), "{completed}");
    assert_ne!(completed["follows"], json!(true), "{completed}");
    let history: Value = serde_json::from_slice(
        &std::fs::read(active.join(".reclaim-history.json")).expect("history beside the store"),
    )
    .expect("history json");
    assert_eq!(history["version"], json!(1), "{history}");
    assert_eq!(
        history["follows"],
        json!([storage(old.path())]),
        "{history}"
    );
    node.reclaim_legacy_storage(dirs(), Some(Arc::clone(&import)))
        .await
        .expect("second reclaim");
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "the history keeps the import from running again"
    );
    node.close().await.expect("close");
}

/// When the same legacy channel appears in two stores and store 1 migrates cleanly while store 2
/// has a title that fails a SHA-256 check, the marker of store 2 names that title, and the channel
/// stays followed and present in Account Sync records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_legacy_stores_same_channel_partial_failure_preserves_follow_and_account_record() {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let store1_dir = tempfile::tempdir().expect("store 1 dir");
    let store2_dir = tempfile::tempdir().expect("store 2 dir");

    let guest_key = {
        let g1 = guest(store1_dir.path(), &offline).await;
        let key = g1.channel().primary_key();
        let clip1 = b"first-clean-snapshot-clip".repeat(32);
        publish(&g1, "imdb:tt0000960", "Clean Snapshot Clip", &clip1).await;
        g1.close().await.expect("close guest 1");
        key
    };

    // Clone store 1 into store 2 so both stores hold the exact same guest channel key, then add a
    // newer tampered announce with a bad SHA-256 to store 2.
    copy_dir_recursive(store1_dir.path(), store2_dir.path());
    {
        let g2 = guest(store2_dir.path(), &offline).await;
        assert_eq!(
            g2.channel().primary_key(),
            guest_key,
            "cloned legacy store must share the exact same channel key"
        );
        let clip2 = b"second-snapshot-clip-for-tamper".repeat(32);
        let published = g2
            .publish(
                PutMeta {
                    id: "imdb:tt0000961".to_owned(),
                    title: "Second Snapshot Valid Clip".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: Some(Some(clip2.len() as u64)),
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(clip2),
            )
            .await
            .expect("publish clip 2");
        let mut tampered = serde_json::to_value(&published.announce).expect("announce json");
        tampered["id"] = json!("imdb:tt0000962");
        tampered["title"] = json!("Tampered Snapshot Clip");
        tampered["sha256"] = json!("00".repeat(32));
        g2.channel()
            .append(tampered)
            .await
            .expect("append tampered announce");
        g2.close().await.expect("close guest 2");
    }

    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;
    let owner_channel = owner.status().await.channel;
    let prefix = owner_channel.get(..16).unwrap_or(&owner_channel);
    let source_record_key = format!("source:{guest_key}");

    owner
        .add_source(SourceSpec::Uri(guest_key.clone()), false)
        .await
        .expect("follow legacy guest channel");
    owner
        .account_put(
            &source_record_key,
            json!({ "key": guest_key, "name": "Guest Channel" }),
        )
        .await
        .expect("record guest source in account sync");
    assert!(
        owner
            .account_state()
            .await
            .expect("account state before migration")
            .raw
            .contains_key(&source_record_key),
        "source record must exist in Account Sync before migration"
    );

    owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(store1_dir.path()), storage(store2_dir.path())],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect("the other titles are copied");
    let rows = owner
        .search(Some("imdb:tt0000962"), SearchOptions::default())
        .await
        .expect("search");
    assert!(rows.is_empty(), "wrong bytes are never listed: {rows:?}");
    assert!(
        owner
            .list_sources()
            .await
            .iter()
            .any(|src| src.key == guest_key),
        "channel that failed in store 2 must stay followed even though store 1 succeeded"
    );
    assert!(
        owner
            .account_state()
            .await
            .expect("account state after migration")
            .raw
            .contains_key(&source_record_key),
        "channel that failed in store 2 must retain its Account Sync source record"
    );
    assert!(
        store1_dir
            .path()
            .join(format!(".migrated-to-{prefix}"))
            .exists(),
        "clean store 1 should still be marked migrated"
    );
    let marker = std::fs::read_to_string(store2_dir.path().join(format!(".migrated-to-{prefix}")))
        .expect("marker");
    let marker: Value = serde_json::from_str(&marker).expect("marker json");
    assert_eq!(
        marker["missing"],
        json!([{
            "id": "imdb:tt0000962", "title": "Tampered Snapshot Clip", "reason": "checksum"
        }])
    );

    owner.close().await.expect("close owner");
}

/// After a guest QR link, starting a distinct destination store whose matching account vault is
/// locked must preserve the pending guest handoff so unlocking and running `migrateLocalLibrary`
/// with default arguments still copies the receiver store's media.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn locked_matching_destination_preserves_guest_handoff_until_unlock() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let phone_dir = tempfile::tempdir().expect("phone dir");
    let phone = seeded(phone_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let phone_channel = phone.status().await.channel;

    // Pre-populate the guest receiver store with a locally published clip.
    let receiver_dir = tempfile::tempdir().expect("receiver dir");
    let expected_bytes = b"locked-dest-handoff-video-bytes-".repeat(64);
    {
        let pre = guest(receiver_dir.path(), &bootstrap).await;
        publish(
            &pre,
            "imdb:tt0000965",
            "Locked Handoff Video",
            &expected_bytes,
        )
        .await;
        pre.close().await.expect("close pre-populated guest");
    }

    // Pre-create a distinct destination store holding an existing LOCKED vault for the same account.
    let trackers_dir = tempfile::tempdir().expect("trackers dir");
    let dest_dir = trackers_dir.path().join("default");
    std::fs::create_dir_all(&dest_dir).expect("create dest dir");
    {
        let setup = seeded(&dest_dir, PHRASE_PHONE, &bootstrap).await;
        assert_eq!(setup.status().await.channel, phone_channel);
        setup
            .setup_vault(json!({ "passphrase": TV_PASSPHRASE, "iterations": 10_000 }))
            .await
            .expect("setup locked destination vault");
        setup.close().await.expect("close locked vault setup node");
    }

    let cast_dir = tempfile::tempdir().expect("cast dir");
    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
        if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
            let _ = line_tx.send(val);
        }
    })
    .expect("spawn backend");
    let next_id = AtomicUsize::new(1);
    let events: Arc<Mutex<Vec<Value>>> = Arc::default();

    async fn call_backend(
        backend: &Backend,
        next_id: &AtomicUsize,
        events: &Arc<Mutex<Vec<Value>>>,
        line_rx: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
        method: &str,
        params: Value,
    ) -> Value {
        let id = next_id.fetch_add(1, Ordering::Relaxed);
        backend
            .send(&json!({ "id": id, "method": method, "params": params }).to_string())
            .expect("send rpc");
        tokio::time::timeout(WAIT, async {
            loop {
                let msg = line_rx.recv().await.expect("backend channel open");
                if msg.get("id").and_then(Value::as_u64) == Some(id as u64) {
                    if let Some(err) = msg.get("error").and_then(Value::as_str) {
                        panic!("backend RPC {id} ({method}) failed: {err}");
                    }
                    break msg.get("result").cloned().unwrap_or(Value::Null);
                }
                events.lock().expect("events").push(msg);
            }
        })
        .await
        .expect("backend RPC timeout")
    }

    let _ = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "init",
        json!({ "castStorage": storage(cast_dir.path()) }),
    )
    .await;
    let _ = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "receiverStart",
        json!({
            "guest": true,
            "peerStorage": storage(receiver_dir.path()),
            "settings": { "bootstrap": bootstrap, "lanDiscovery": false }
        }),
    )
    .await;

    // Pair the guest receiver with the phone via QR.
    let pair_started = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "pairStart",
        json!({ "mode": "candidate", "deviceName": "Locked Dest TV" }),
    )
    .await;
    let qr_payload = pair_started["qrPayload"]
        .as_str()
        .expect("qrPayload")
        .to_owned();
    let accepted = within("phone accept", phone.pair_accept(accept(qr_payload)))
        .await
        .expect("accept");
    let approved = within("phone approve", phone.pair_approve(&accepted.request_id))
        .await
        .expect("approve");
    assert_eq!(approved.linked, Some(true), "{approved:?}");

    // Wait for the backend to receive the linked pair event (recording `pending_guest_handoff`).
    tokio::time::timeout(WAIT, async {
        loop {
            let linked = events.lock().expect("events").iter().any(|ev| {
                ev.get("event").and_then(Value::as_str) == Some("pairEvent")
                    && ev
                        .get("pairEvent")
                        .and_then(|d| d.get("type"))
                        .and_then(Value::as_str)
                        == Some("linked")
            });
            if linked {
                break;
            }
            let msg = line_rx.recv().await.expect("backend open");
            events.lock().expect("events").push(msg);
        }
    })
    .await
    .expect("backend linked pair event");

    // Start the distinct destination store WITHOUT unlocking its vault.
    let started_locked = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "start",
        json!({
            "trackersDir": storage(trackers_dir.path()),
            "defaultFolder": "default",
            "settings": { "bootstrap": bootstrap, "lanDiscovery": false }
        }),
    )
    .await;
    assert_eq!(started_locked["channel"], phone_channel.as_str());
    let vault_st = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "vaultStatus",
        json!({}),
    )
    .await;
    assert_eq!(vault_st["locked"], json!(true), "{vault_st}");

    let prefix = phone_channel.get(..16).unwrap_or(&phone_channel);
    let marker = receiver_dir.path().join(format!(".migrated-to-{prefix}"));
    assert!(
        !marker.exists(),
        "locked destination must not migrate before unlock"
    );

    // Unlock the vault, then invoke `migrateLocalLibrary` with default arguments: the preserved
    // guest handoff must supply `receiver_dir` and copy the guest clip cleanly.
    let unlocked = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "vaultUnlock",
        json!({ "passphrase": TV_PASSPHRASE }),
    )
    .await;
    assert_eq!(unlocked["status"]["locked"], json!(false), "{unlocked}");

    let mig = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "migrateLocalLibrary",
        json!({}),
    )
    .await;
    assert_eq!(mig["migrated"], 1, "{mig}");
    assert_eq!(mig["copied"], 1, "{mig}");
    assert!(
        marker.exists(),
        "receiver store must be marked migrated after unlock"
    );

    let rows = call_backend(
        &backend,
        &next_id,
        &events,
        &mut line_rx,
        "search",
        json!({ "id": "imdb:tt0000965" }),
    )
    .await;
    assert_eq!(
        rows.as_array().map(Vec::len),
        Some(1),
        "unlocked destination must contain the migrated guest clip: {rows}"
    );
    assert_eq!(rows[0]["title"], "Locked Handoff Video");

    backend.shutdown();
    phone.close().await.expect("close phone");
}

/// Replacing an active QR pairing attempt while the first attempt is mid-verification must prevent
/// the stale attempt from committing or disturbing the replacement attempt's provisional Account
/// Sync session (neither clearing its provisional flag nor rolling back the replacement switch).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_qr_attempt_cannot_commit_or_disturb_replacement_provisional_session() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let tv_config_dir = tempfile::tempdir().expect("tv config dir");
    let phone1_dir = tempfile::tempdir().expect("phone 1 dir");
    let phone2_dir = tempfile::tempdir().expect("phone 2 dir");

    let (phrase_phone2, _, _) = generate_recovery_phrase(12);
    let phone1 = seeded(phone1_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let phone2 = seeded(phone2_dir.path(), &phrase_phone2, &bootstrap).await;
    let tv = seeded(tv_dir.path(), PHRASE_TV_OLD, &bootstrap).await;
    let old_channel = tv.status().await.channel;
    let phone2_channel = phone2.status().await.channel;

    let now_ts = now_ms();
    let seeded_store = ExternalStore::open(tv_config_dir.path());
    seeded_store
        .update(&json!({
            "debrid": [{ "id": "tb-local", "type": "torbox", "apiKey": "local-torbox-secret" }],
            "indexers": [{
                "id": "ix-local",
                "type": "torznab",
                "url": "https://local.ix.test",
                "apiKey": "local-ix-secret"
            }],
            "updatedAt": now_ts
        }))
        .expect("seed local TV provider keys");
    drop(seeded_store);

    let phone1_ts = now_ts + 60_000;
    phone1
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-p1",
                    "type": "torznab",
                    "url": "https://p1.ix.test",
                    "apiKey": "phone1-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": phone1_ts
            }),
        )
        .await
        .expect("phone1 puts newer external:config");

    let phone2_ts = now_ts + 120_000;
    phone2
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-p2",
                    "type": "torznab",
                    "url": "https://p2.ix.test",
                    "apiKey": "phone2-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": phone2_ts
            }),
        )
        .await
        .expect("phone2 puts newer external:config");

    let loopback = LoopbackApi::new(0);
    loopback
        .sync_external_storage(Some(tv_config_dir.path().to_path_buf()), Vec::new())
        .await
        .expect("pin external config dir");
    let _api_url = loopback
        .start(Arc::clone(&tv), Arc::new(|_| {}))
        .await
        .expect("start loopback api");

    let events = record_events(&tv);

    // Part A: Attempt 1 enters verify_link (returns Ok once released), gets replaced by Attempt 2
    // (which rejects). Stale Attempt 1 must roll back without committing or publishing Attempt 2's
    // provisional session.
    let (entered1_tx, mut entered1_rx) = tokio::sync::watch::channel(false);
    let (release1_tx, release1_rx) = tokio::sync::watch::channel(false);
    let started1 = tv
        .pair_start(PairStartOptions {
            verify_link: Some(verify_link(move || {
                let entered1_tx = entered1_tx.clone();
                let mut release1_rx = release1_rx.clone();
                async move {
                    let _ = entered1_tx.send(true);
                    while !*release1_rx.borrow() {
                        tokio::time::timeout(WAIT, release1_rx.changed())
                            .await
                            .expect("release1 timeout")
                            .expect("release1 channel open");
                    }
                    Ok(())
                }
            })),
            ..candidate("Replace Race TV 1")
        })
        .await
        .expect("start attempt 1");
    let accepted1 = within(
        "phone1 accept attempt 1",
        phone1.pair_accept(accept(qr_of(&started1))),
    )
    .await
    .expect("accept attempt 1");
    let approve1_task = {
        let phone1 = Arc::clone(&phone1);
        let req_id = accepted1.request_id.clone();
        tokio::spawn(async move { phone1.pair_approve(&req_id).await })
    };

    while !*entered1_rx.borrow() {
        tokio::time::timeout(WAIT, entered1_rx.changed())
            .await
            .expect("attempt 1 reaches verify_link")
            .expect("entered1 channel open");
    }
    assert!(tv.is_account_provisional());
    assert_eq!(tv.committed_account_generation(), None);

    // Replace Attempt 1 while it is still inside verify_link.
    let (entered2_tx, mut entered2_rx) = tokio::sync::watch::channel(false);
    let (release2_tx, release2_rx) = tokio::sync::watch::channel(false);
    let tv_for_v2 = Arc::clone(&tv);
    let cfg_path_v2 = tv_config_dir.path().to_path_buf();
    let started2 = tv
        .pair_start(PairStartOptions {
            verify_link: Some(verify_link(move || {
                let entered2_tx = entered2_tx.clone();
                let mut release2_rx = release2_rx.clone();
                let tv = Arc::clone(&tv_for_v2);
                let cfg_path = cfg_path_v2.clone();
                async move {
                    wait_until!(
                        "phone2 external:config replicates while attempt 2 is provisional",
                        tv.account_state()
                            .await
                            .ok()
                            .and_then(|st| st.external_config)
                            .and_then(|v| v.get("updatedAt").and_then(Value::as_u64))
                            == Some(phone2_ts)
                    );
                    assert!(
                        tv.is_account_provisional(),
                        "attempt 2 must remain provisional during its verify_link"
                    );
                    assert_eq!(tv.committed_account_generation(), None);
                    let disk = ExternalStore::open(&cfg_path).get();
                    assert_eq!(disk.debrid.len(), 1, "{disk:?}");
                    assert_eq!(disk.debrid[0].api_key, "local-torbox-secret");
                    assert_eq!(disk.indexers[0].api_key, "local-ix-secret");
                    let _ = entered2_tx.send(true);
                    while !*release2_rx.borrow() {
                        tokio::time::timeout(WAIT, release2_rx.changed())
                            .await
                            .expect("release2 timeout")
                            .expect("release2 channel open");
                    }
                    Err("reject_attempt_2".to_owned())
                }
            })),
            ..candidate("Replace Race TV 2")
        })
        .await
        .expect("start attempt 2");

    let accepted2 = within(
        "phone2 accept attempt 2",
        phone2.pair_accept(accept(qr_of(&started2))),
    )
    .await
    .expect("accept attempt 2");
    let approve2_task = {
        let phone2 = Arc::clone(&phone2);
        let req_id = accepted2.request_id.clone();
        tokio::spawn(async move { phone2.pair_approve(&req_id).await })
    };

    // Release Attempt 1's stale Ok(()) verifier while Attempt 2 is already in flight.
    let _ = release1_tx.send(true);
    let res1 = within("attempt 1 finishes", approve1_task)
        .await
        .expect("join approve1");
    if let Ok(verdict1) = res1 {
        assert_eq!(
            verdict1.linked,
            Some(false),
            "replaced attempt 1 must not link: {verdict1:?}"
        );
    }

    // Attempt 2 now verifies under its own provisional session (never published by Attempt 1).
    while !*entered2_rx.borrow() {
        tokio::time::timeout(WAIT, entered2_rx.changed())
            .await
            .expect("attempt 2 reaches verify_link")
            .expect("entered2 channel open");
    }
    assert!(tv.is_account_provisional());
    let _ = release2_tx.send(true);
    let res2 = within("attempt 2 finishes", approve2_task)
        .await
        .expect("join approve2")
        .expect("attempt 2 verdict");
    assert_eq!(res2.linked, Some(false), "{res2:?}");

    wait_until!(
        "tv rolls back cleanly to original account after attempt 2 rejection",
        !tv.is_account_provisional()
    );
    assert_eq!(tv.status().await.channel, old_channel);
    assert!(
        events_of(&events, "linked").is_empty(),
        "neither replaced attempt 1 nor rejected attempt 2 may emit linked"
    );
    let disk_after_part_a = ExternalStore::open(tv_config_dir.path()).get();
    assert_eq!(disk_after_part_a.debrid.len(), 1);
    assert_eq!(disk_after_part_a.debrid[0].api_key, "local-torbox-secret");
    assert!(!disk_after_part_a.debrid_cleared);
    assert_eq!(disk_after_part_a.indexers[0].api_key, "local-ix-secret");

    // Part B: Attempt 3 enters verify_link (returns Err once released), gets replaced by Attempt 4
    // (which succeeds). Attempt 3's rollback must not disturb Attempt 4's commit.
    let (entered3_tx, mut entered3_rx) = tokio::sync::watch::channel(false);
    let (release3_tx, release3_rx) = tokio::sync::watch::channel(false);
    let started3 = tv
        .pair_start(PairStartOptions {
            verify_link: Some(verify_link(move || {
                let entered3_tx = entered3_tx.clone();
                let mut release3_rx = release3_rx.clone();
                async move {
                    let _ = entered3_tx.send(true);
                    while !*release3_rx.borrow() {
                        tokio::time::timeout(WAIT, release3_rx.changed())
                            .await
                            .expect("release3 timeout")
                            .expect("release3 channel open");
                    }
                    Err("stale_attempt_3_failed".to_owned())
                }
            })),
            ..candidate("Replace Race TV 3")
        })
        .await
        .expect("start attempt 3");
    let accepted3 = within(
        "phone1 accept attempt 3",
        phone1.pair_accept(accept(qr_of(&started3))),
    )
    .await
    .expect("accept attempt 3");
    let approve3_task = {
        let phone1 = Arc::clone(&phone1);
        let req_id = accepted3.request_id.clone();
        tokio::spawn(async move { phone1.pair_approve(&req_id).await })
    };
    while !*entered3_rx.borrow() {
        tokio::time::timeout(WAIT, entered3_rx.changed())
            .await
            .expect("attempt 3 reaches verify_link")
            .expect("entered3 channel open");
    }

    let started4 = tv
        .pair_start(candidate("Replace Race TV 4"))
        .await
        .expect("start attempt 4");
    let accepted4 = within(
        "phone2 accept attempt 4",
        phone2.pair_accept(accept(qr_of(&started4))),
    )
    .await
    .expect("accept attempt 4");
    let approve4_task = {
        let phone2 = Arc::clone(&phone2);
        let req_id = accepted4.request_id.clone();
        tokio::spawn(async move { phone2.pair_approve(&req_id).await })
    };

    let _ = release3_tx.send(true);
    let _ = within("attempt 3 finishes", approve3_task)
        .await
        .expect("join approve3");
    let res4 = within("attempt 4 finishes", approve4_task)
        .await
        .expect("join approve4")
        .expect("attempt 4 verdict");
    assert_eq!(res4.linked, Some(true), "{res4:?}");
    assert!(!tv.is_account_provisional());

    wait_until!(
        "attempt 4 committed phone2 external:config to disk",
        ExternalStore::open(tv_config_dir.path()).get().updated_at == phone2_ts
    );
    let linked_events = events_of(&events, "linked");
    assert_eq!(linked_events.len(), 1, "{linked_events:?}");
    assert_eq!(linked_events[0]["channelKey"], phone2_channel.as_str());
    let final_disk = ExternalStore::open(tv_config_dir.path()).get();
    assert!(final_disk.debrid.is_empty() && final_disk.debrid_cleared);
    assert_eq!(final_disk.indexers[0].api_key, "phone2-ix-secret");

    loopback.close().await;
    tv.close().await.expect("close tv");
    phone1.close().await.expect("close phone1");
    phone2.close().await.expect("close phone2");
}

/// When store 1 succeeds and store 2 fails metadata inspection with a non-`NotFound` error
/// (`ENOTDIR` via `<regular_file>/legacy-store`), migration must return an error, keep the source
/// channel followed, and preserve its Account Sync `source:<key>` record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_legacy_stores_with_uninspectable_second_path_preserves_follow_and_account_record() {
    let offline = json!([OFFLINE]);
    let owner_dir = tempfile::tempdir().expect("owner dir");
    let store1_dir = tempfile::tempdir().expect("store 1 dir");
    let blocker_root = tempfile::tempdir().expect("blocker root");
    let blocker_file = blocker_root.path().join("not-a-directory");
    std::fs::write(&blocker_file, b"regular-file").expect("write blocker file");
    let unreadable_store2 = blocker_file.join("legacy-store");

    let guest_key = {
        let g1 = guest(store1_dir.path(), &offline).await;
        let key = g1.channel().primary_key();
        let clip = b"clean-store-1-with-enotdir-store-2".repeat(32);
        publish(&g1, "imdb:tt0000970", "Clean Store 1 Clip", &clip).await;
        g1.close().await.expect("close guest 1");
        key
    };

    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &offline).await;
    let source_record_key = format!("source:{guest_key}");
    owner
        .add_source(SourceSpec::Uri(guest_key.clone()), false)
        .await
        .expect("follow legacy guest channel");
    owner
        .account_put(
            &source_record_key,
            json!({ "key": guest_key, "name": "Guest Channel" }),
        )
        .await
        .expect("record guest source in account sync");

    let err = owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(store1_dir.path()), storage(&unreadable_store2)],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect_err("non-NotFound metadata error on store 2 must fail migration");
    assert!(
        err.contains("inspecting"),
        "expected metadata inspection error in migration result, got: {err}"
    );
    assert!(
        owner
            .list_sources()
            .await
            .iter()
            .any(|src| src.key == guest_key),
        "source channel must remain followed when another legacy store is uninspectable"
    );
    assert!(
        owner
            .account_state()
            .await
            .expect("account state after failed migration")
            .raw
            .contains_key(&source_record_key),
        "Account Sync source record must remain when another legacy store is uninspectable"
    );

    owner.close().await.expect("close owner");
}

/// Cancelling or replacing a candidate QR session synchronously from the `refreshing` status
/// boundary (right before commit) must roll back the seed switch cleanly without calling commit,
/// without publishing candidate Account Sync updates to provider sync, and without emitting
/// `linked`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_or_replace_during_refreshing_rolls_back_without_committing_or_linking() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let tv_dir = tempfile::tempdir().expect("tv dir");
    let tv_config_dir = tempfile::tempdir().expect("tv config dir");
    let phone1_dir = tempfile::tempdir().expect("phone 1 dir");
    let phone2_dir = tempfile::tempdir().expect("phone 2 dir");

    let (phrase_phone2, _, _) = generate_recovery_phrase(12);
    let phone1 = seeded(phone1_dir.path(), PHRASE_PHONE, &bootstrap).await;
    let phone2 = seeded(phone2_dir.path(), &phrase_phone2, &bootstrap).await;
    let tv = seeded(tv_dir.path(), PHRASE_TV_OLD, &bootstrap).await;
    let old_channel = tv.status().await.channel;
    let phone2_channel = phone2.status().await.channel;

    let now_ts = now_ms();
    let seeded_store = ExternalStore::open(tv_config_dir.path());
    seeded_store
        .update(&json!({
            "debrid": [{ "id": "tb-local", "type": "torbox", "apiKey": "local-torbox-secret" }],
            "indexers": [{
                "id": "ix-local",
                "type": "torznab",
                "url": "https://local.ix.test",
                "apiKey": "local-ix-secret"
            }],
            "updatedAt": now_ts
        }))
        .expect("seed local TV provider keys");
    drop(seeded_store);

    let phone1_ts = now_ts + 60_000;
    phone1
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-p1",
                    "type": "torznab",
                    "url": "https://p1.ix.test",
                    "apiKey": "phone1-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": phone1_ts
            }),
        )
        .await
        .expect("phone1 puts newer external:config");

    let phone2_ts = now_ts + 120_000;
    phone2
        .account_put(
            "external:config",
            json!({
                "version": 1,
                "allowExternalOverClearnet": false,
                "shareMagnetIndex": true,
                "tmdbApiKey": "",
                "debrid": [],
                "debridCleared": true,
                "indexers": [{
                    "id": "ix-p2",
                    "type": "torznab",
                    "url": "https://p2.ix.test",
                    "apiKey": "phone2-ix-secret"
                }],
                "indexersCleared": false,
                "updatedAt": phone2_ts
            }),
        )
        .await
        .expect("phone2 puts newer external:config");

    let loopback = LoopbackApi::new(0);
    loopback
        .sync_external_storage(Some(tv_config_dir.path().to_path_buf()), Vec::new())
        .await
        .expect("pin external config dir");
    let _api_url = loopback
        .start(Arc::clone(&tv), Arc::new(|_| {}))
        .await
        .expect("start loopback api");

    let events = record_events(&tv);
    let pairing = Arc::clone(tv.pairing().expect("pairing subsystem"));

    // Part A: synchronous `cancel()` fired directly from the `refreshing` status listener.
    let cancelled_at_refreshing = Arc::new(AtomicBool::new(false));
    let unsub_cancel = {
        let pairing_cb = Arc::clone(&pairing);
        let fired = Arc::clone(&cancelled_at_refreshing);
        pairing.on_change(Box::new(move |snap| {
            if snap.state.as_deref() == Some("refreshing") && !fired.swap(true, Ordering::AcqRel) {
                let _ = pairing_cb.cancel("cancelled_during_refreshing");
            }
        }))
    };

    let started1 = tv
        .pair_start(candidate("Refresh Cancel TV"))
        .await
        .expect("start attempt 1");
    let accepted1 = within(
        "phone1 accept refresh-cancel",
        phone1.pair_accept(accept(qr_of(&started1))),
    )
    .await
    .expect("accept attempt 1");
    let approve1 = within(
        "phone1 approve refresh-cancel",
        phone1.pair_approve(&accepted1.request_id),
    )
    .await;
    if let Ok(verdict) = approve1 {
        assert_eq!(
            verdict.linked,
            Some(false),
            "phone1 must not see linked=true after cancel during refreshing: {verdict:?}"
        );
    }
    unsub_cancel();

    assert!(
        cancelled_at_refreshing.load(Ordering::Acquire),
        "listener must have triggered cancel() at the refreshing boundary"
    );
    wait_until!(
        "tv rolls back provisional state after cancel during refreshing",
        !tv.is_account_provisional() && !tv.pair_status().await.active
    );
    assert!(
        events_of(&events, "linked").is_empty(),
        "cancelled attempt at refreshing must never emit linked"
    );
    assert!(
        events_of(&events, "failed")
            .iter()
            .any(|ev| ev["reason"] == "cancelled_during_refreshing"),
        "expected cancelled_during_refreshing failure event: {:?}",
        events_of(&events, "failed")
    );
    assert_eq!(tv.status().await.channel, old_channel);
    assert_eq!(
        tv.identity(false).await.expect("identity").channel,
        old_channel
    );
    let disk_after_cancel = ExternalStore::open(tv_config_dir.path()).get();
    assert_eq!(disk_after_cancel.debrid.len(), 1, "{disk_after_cancel:?}");
    assert_eq!(disk_after_cancel.debrid[0].api_key, "local-torbox-secret");
    assert!(!disk_after_cancel.debrid_cleared);
    assert_eq!(disk_after_cancel.indexers[0].api_key, "local-ix-secret");

    // Part B: synchronous replacement `start()` fired directly from the `refreshing` status
    // listener. Attempt 1 must roll back without linking or touching provider keys, while the
    // replacement QR session stays active and links cleanly to phone2.
    let replaced_qr: Arc<Mutex<Option<String>>> = Arc::default();
    let unsub_replace = {
        let pairing_cb = Arc::clone(&pairing);
        let qr_slot = Arc::clone(&replaced_qr);
        pairing.on_change(Box::new(move |snap| {
            if snap.state.as_deref() == Some("refreshing") {
                let mut slot = qr_slot.lock().expect("qr slot");
                if slot.is_none() {
                    let next = pairing_cb
                        .start(candidate("Refresh Replacement TV"))
                        .expect("replacement start during refreshing");
                    *slot = Some(qr_of(&next));
                }
            }
        }))
    };

    let started2 = tv
        .pair_start(candidate("Refresh Replaced TV"))
        .await
        .expect("start attempt 2");
    let accepted2 = within(
        "phone1 accept refresh-replace",
        phone1.pair_accept(accept(qr_of(&started2))),
    )
    .await
    .expect("accept attempt 2");
    let approve2 = within(
        "phone1 approve refresh-replace",
        phone1.pair_approve(&accepted2.request_id),
    )
    .await;
    if let Ok(verdict) = approve2 {
        assert_eq!(
            verdict.linked,
            Some(false),
            "replaced attempt at refreshing must not link phone1: {verdict:?}"
        );
    }
    unsub_replace();

    let replacement_qr = replaced_qr
        .lock()
        .expect("qr slot")
        .clone()
        .expect("replacement start must have fired at refreshing");
    wait_until!(
        "tv rolls back provisional state after replacement during refreshing",
        !tv.is_account_provisional()
    );
    assert!(
        events_of(&events, "linked").is_empty(),
        "replaced attempt at refreshing must never emit linked"
    );
    assert_eq!(tv.status().await.channel, old_channel);
    assert!(
        tv.pair_status().await.active,
        "replacement QR session started during refreshing must remain active"
    );
    let disk_after_replace = ExternalStore::open(tv_config_dir.path()).get();
    assert_eq!(disk_after_replace.debrid.len(), 1);
    assert_eq!(disk_after_replace.debrid[0].api_key, "local-torbox-secret");
    assert!(!disk_after_replace.debrid_cleared);
    assert_eq!(disk_after_replace.indexers[0].api_key, "local-ix-secret");

    // Complete the replacement session with phone2 and verify clean commit + provider sync.
    let accepted3 = within(
        "phone2 accept replacement",
        phone2.pair_accept(accept(replacement_qr)),
    )
    .await
    .expect("accept replacement");
    let approved3 = within(
        "phone2 approve replacement",
        phone2.pair_approve(&accepted3.request_id),
    )
    .await
    .expect("approve replacement");
    assert_eq!(approved3.linked, Some(true), "{approved3:?}");
    wait_until!(
        "phone2 external:config persisted after replacement commit",
        ExternalStore::open(tv_config_dir.path()).get().updated_at == phone2_ts
    );
    let linked_events = events_of(&events, "linked");
    assert_eq!(linked_events.len(), 1, "{linked_events:?}");
    assert_eq!(linked_events[0]["channelKey"], phone2_channel.as_str());
    let final_disk = ExternalStore::open(tv_config_dir.path()).get();
    assert!(final_disk.debrid.is_empty() && final_disk.debrid_cleared);
    assert_eq!(final_disk.indexers[0].api_key, "phone2-ix-secret");

    loopback.close().await;
    tv.close().await.expect("close tv");
    phone1.close().await.expect("close phone1");
    phone2.close().await.expect("close phone2");
}

/// Shared cross-engine store-stamp fixture must match JS bit-for-bit.
#[test]
fn shared_store_stamp_fixture_hash_matches_across_engines() {
    use peartube_native::node::migrate::{StoreStampEntry, hash_store_entries};
    let table: Value =
        serde_json::from_str(include_str!("../fixtures/storage-format-reference.json"))
            .expect("storage-format-reference.json");
    let entries: Vec<StoreStampEntry> = table["legacy"]["storeStamp"]["entries"]
        .as_array()
        .expect("storeStamp entries")
        .iter()
        .map(|row| StoreStampEntry {
            rel: row["rel"].as_str().expect("rel").to_owned(),
            size: row["size"].as_u64().expect("size"),
            mtime_ms: row["mtimeMs"].as_i64().expect("mtimeMs"),
        })
        .collect();
    assert_eq!(
        hash_store_entries(&entries),
        table["legacy"]["storeStamp"]["hash"]
            .as_str()
            .expect("hash")
    );
}

/// Reads back a listed title's local bytes through the node and verifies exact SHA-256.
async fn read_title_bytes(node: &CoreNode, id: &str) -> (Vec<u8>, String) {
    use sha2::{Digest, Sha256};
    let rows = node
        .search(Some(id), SearchOptions::default())
        .await
        .expect("search");
    assert_eq!(
        rows.len(),
        1,
        "expected 1 listed row for {id}, got {rows:?}"
    );
    let entry = node
        .find_entry(&rows[0].key)
        .await
        .expect("find_entry")
        .expect("entry present");
    let blobs = entry["blobs"].as_str().expect("blobs");
    let blob = &entry["blob"];
    let block_offset = blob["blockOffset"].as_u64().expect("blockOffset");
    let block_length = blob["blockLength"].as_u64().expect("blockLength");
    let byte_offset = blob["byteOffset"].as_u64().expect("byteOffset") as usize;
    let byte_length = blob["byteLength"].as_u64().expect("byteLength") as usize;
    let core = node.blob_core(blobs).await.expect("blob_core");
    let mut raw = Vec::new();
    for idx in block_offset..block_offset + block_length {
        let blk = core
            .get(
                idx,
                hypercore::GetOptions {
                    wait: false,
                    ..Default::default()
                },
            )
            .await
            .expect("get block")
            .expect("local block present");
        raw.extend_from_slice(&blk);
    }
    let bytes = raw[byte_offset..byte_offset + byte_length].to_vec();
    let got_sha = local_hex(Sha256::digest(&bytes));
    assert_eq!(
        Some(got_sha.as_str()),
        entry["sha256"].as_str(),
        "SHA-256 mismatch reading back {id}"
    );
    (bytes, got_sha)
}

fn local_hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

async fn count_title(node: &CoreNode, id: &str) -> usize {
    node.search(Some(id), SearchOptions::default())
        .await
        .expect("search")
        .len()
}

async fn remove_title(node: &CoreNode, id: &str) {
    let rows = node
        .search(Some(id), SearchOptions::default())
        .await
        .expect("search");
    for row in rows {
        node.remove(&row.key).await.expect("remove");
    }
}

/// Reopens an old folder on its guest/former channel (preserving `identity.json` afterward).
async fn in_old_guest<F, Fut, T>(dir: &Path, f: F) -> T
where
    F: FnOnce(Arc<CoreNode>) -> Fut,
    Fut: Future<Output = T>,
{
    Box::pin(async move {
        let id_path = dir.join("identity.json");
        let saved_id = std::fs::read(&id_path).ok();
        if let Err(err) = std::fs::remove_file(&id_path) {
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::NotFound,
                "remove old identity"
            );
        }
        let old = guest(dir, &json!([OFFLINE])).await;
        let out = f(Arc::clone(&old)).await;
        old.close().await.expect("close old");
        if let Some(bytes) = saved_id {
            std::fs::write(&id_path, bytes).expect("restore identity");
        }
        out
    })
    .await
}

/// Proof (g): an unchanged finished folder causes no full scan on a later start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unchanged_finished_folder_causes_no_new_scan() {
    let (old, _) = old_folder("imdb:tt9400020", &[]).await;
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = owner.status().await.channel;
    let res = owner
        .reclaim_legacy_storage(vec![storage(old.path())], None)
        .await
        .expect("first reclaim");
    assert_eq!(res.migrated, 1);
    let marker_path = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).expect("prefix")
    ));
    let marker: Value =
        serde_json::from_str(&std::fs::read_to_string(&marker_path).expect("marker"))
            .expect("marker json");
    assert_eq!(marker["unmigrated"], json!(0));
    assert!(marker["store"].as_str().is_some_and(|s| s.len() == 64));
    assert_eq!(marker["titles"].as_array().expect("titles").len(), 1);
    owner.close().await.expect("close");

    // A full scan reads identity.json first and would fail on this damaged file.
    std::fs::write(old.path().join("identity.json"), "{").expect("damage identity");
    let owner2 = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let res2 = owner2
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(old.path())],
            cleanup_ghosts: true,
            force: false,
        })
        .await
        .expect("unchanged finished folder is not scanned");
    assert_eq!(res2.migrated, 0);
    owner2.close().await.expect("close2");
}

/// Proofs (a), (b), (c), (d), (e): incomplete retry, checksum retry, late save after finished
/// marker, deleted title staying gone across all three rescans, and old-folder immutability.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retries_late_title_deleted_title_and_old_folder_immutability_hold_together() {
    use corestore::{Corestore, GetOptions as StoreGetOptions};
    use sha2::{Digest, Sha256};

    let good_id = "imdb:tt9400021";
    let del_id = "imdb:tt9400022";
    let inc_id = "imdb:tt9400023";
    let bad_id = "imdb:tt9400024";
    let late_id = "imdb:tt9400025";
    let kept_body = b"untouched user staging file bytes".to_vec();

    let blk0 = vec![0x11u8; 4096];
    let blk1 = vec![0x22u8; 4096];
    let mut inc_full = blk0.clone();
    inc_full.extend_from_slice(&blk1);
    let inc_hash = local_hex(Sha256::digest(&inc_full));

    let bad_good_bytes = b"repaired-checksum-title-bytes---".repeat(64);
    let bad_good_hash = local_hex(Sha256::digest(&bad_good_bytes));
    let wrong_bytes = vec![0xeeu8; bad_good_bytes.len()];
    let late_bytes = b"late-title-after-finished-marker".repeat(64);
    let late_hash = local_hex(Sha256::digest(&late_bytes));

    let (old, _) = old_folder(del_id, &[("staging/keep.bin", &kept_body)]).await;

    // Add good_id, a 1-of-2-block incomplete title (inc_id), and a checksum-failed title (bad_id).
    let inc_blob_key = {
        let cs = Corestore::open(&old.path().join("corestore")).expect("open old cs");
        let core = cs
            .get(StoreGetOptions::name("incomplete-blob-rust"))
            .await
            .expect("get inc core");
        core.append(&[blk0.as_slice()]).await.expect("append blk0");
        let key = local_hex(core.key());
        core.close();
        cs.close().await;
        key
    };
    let inc_len = inc_full.len();
    let inc_hash_c = inc_hash.clone();
    let bad_good_bytes_c = bad_good_bytes.clone();
    let (bad_good_op, bad_key) = in_old_guest(old.path(), |node| async move {
        let good_op = node
            .put(
                PutMeta {
                    id: good_id.to_owned(),
                    title: "Good Film".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(b"good film bytes"),
            )
            .await
            .expect("put good");
        node.channel()
            .append(serde_json::to_value(&good_op).expect("good json"))
            .await
            .expect("append good");

        node.channel()
            .append(json!({
                "type": "announce",
                "id": inc_id,
                "title": "Incomplete Rust",
                "size": inc_len,
                "sha256": inc_hash_c,
                "blobs": inc_blob_key,
                "blob": {
                    "blockOffset": 0,
                    "blockLength": 2,
                    "byteOffset": 0,
                    "byteLength": inc_len
                }
            }))
            .await
            .expect("append inc");

        let bad_good = node
            .put(
                PutMeta {
                    id: bad_id.to_owned(),
                    title: "Bad Rust".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(bad_good_bytes_c),
            )
            .await
            .expect("put bad_good");
        let wrong_op = node
            .put(
                PutMeta {
                    id: "imdb:tt9400096".to_owned(),
                    title: "Wrong".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(wrong_bytes),
            )
            .await
            .expect("put wrong");
        let mut tampered = serde_json::to_value(&bad_good).expect("bad_good json");
        tampered["blobs"] = json!(wrong_op.blobs);
        tampered["blob"] = serde_json::to_value(&wrong_op.blob).expect("wrong blob");
        node.channel()
            .append(tampered)
            .await
            .expect("append tampered");
        let bad_rows = node
            .search(Some(bad_id), SearchOptions::default())
            .await
            .expect("search bad");
        (
            serde_json::to_value(&bad_good).expect("good op json"),
            bad_rows[0].key.clone(),
        )
    })
    .await;

    // Snapshot good_id's original bytes in old store for proof (e).
    let (good_before, _) = in_old_guest(old.path(), |node| async move {
        read_title_bytes(&node, good_id).await
    })
    .await;

    // Start 1: good_id and del_id copy; inc_id (incomplete) and bad_id (checksum) stay unlisted & retryable.
    let owner_dir = tempfile::tempdir().expect("owner");
    let marker_path = Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let primary = owner.status().await.channel;
        let marker_path = old.path().join(format!(
            ".migrated-to-{}",
            primary.get(..16).expect("prefix")
        ));
        let r1 = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("start 1");
        assert_eq!(r1.migrated, 2, "{r1:?}");
        assert_eq!(r1.dirs.len(), 1);
        assert!(
            !r1.dirs[0].complete,
            "retryable titles keep folder unfinished"
        );
        assert_eq!(count_title(&owner, del_id).await, 1);
        assert_eq!(count_title(&owner, good_id).await, 1);
        assert_eq!(count_title(&owner, inc_id).await, 0);
        assert_eq!(count_title(&owner, bad_id).await, 0);
        let m1: Value = serde_json::from_str(&std::fs::read_to_string(&marker_path).expect("m1"))
            .expect("m1 json");
        assert_eq!(m1["unmigrated"], json!(2));
        assert!(
            m1.get("store").is_none(),
            "unfinished marker has no store stamp"
        );

        // User deletes del_id from the active library.
        remove_title(&owner, del_id).await;
        assert_eq!(count_title(&owner, del_id).await, 0);
        owner.close().await.expect("close 1");
        marker_path
    })
    .await;

    // Restart without repair: bad_id and inc_id stay unlisted; del_id stays gone.
    Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r_unrepaired = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("unrepaired restart");
        assert_eq!(r_unrepaired.migrated, 0);
        assert!(!r_unrepaired.dirs[0].complete);
        assert_eq!(count_title(&owner, del_id).await, 0);
        assert_eq!(count_title(&owner, inc_id).await, 0);
        assert_eq!(count_title(&owner, bad_id).await, 0);
        owner.close().await.expect("close unrepaired");
    })
    .await;

    // (a) Complete inc_id's second block in old store -> restart lists & verifies inc_id; del_id stays gone.
    {
        let cs = Corestore::open(&old.path().join("corestore")).expect("open old cs 2");
        let core = cs
            .get(StoreGetOptions::name("incomplete-blob-rust"))
            .await
            .expect("get inc core 2");
        core.append(&[blk1.as_slice()]).await.expect("append blk1");
        core.close();
        cs.close().await;
    }
    Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r_a = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("restart a");
        assert_eq!(r_a.migrated, 1);
        assert!(!r_a.dirs[0].complete, "bad_id still retryable");
        let (got_inc, got_inc_sha) = read_title_bytes(&owner, inc_id).await;
        assert_eq!(got_inc, inc_full);
        assert_eq!(got_inc_sha, inc_hash);
        assert_eq!(
            count_title(&owner, del_id).await,
            0,
            "deleted stays gone after (a)"
        );
        owner.close().await.expect("close a");
    })
    .await;

    // (b) Repair bad_id in old store -> restart lists & verifies bad_id; del_id stays gone; folder finishes.
    in_old_guest(old.path(), |node| async move {
        node.remove(&bad_key).await.expect("remove bad");
        node.channel()
            .append(bad_good_op)
            .await
            .expect("append repaired");
    })
    .await;
    Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r_b = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("restart b");
        assert_eq!(r_b.migrated, 1);
        assert!(
            r_b.dirs[0].complete,
            "folder finishes once all titles copied"
        );
        let (got_bad, got_bad_sha) = read_title_bytes(&owner, bad_id).await;
        assert_eq!(got_bad, bad_good_bytes);
        assert_eq!(got_bad_sha, bad_good_hash);
        assert_eq!(
            count_title(&owner, del_id).await,
            0,
            "deleted stays gone after (b)"
        );
        let m_b: Value = serde_json::from_str(&std::fs::read_to_string(&marker_path).expect("mb"))
            .expect("mb json");
        assert_eq!(m_b["unmigrated"], json!(0));
        assert!(m_b["store"].as_str().is_some_and(|s| s.len() == 64));
        owner.close().await.expect("close b");
    })
    .await;

    // (c) Late title saved after finished marker -> restart lists & verifies late_id; del_id stays gone.
    let late_bytes_c = late_bytes.clone();
    in_old_guest(old.path(), |node| async move {
        let op = node
            .put(
                PutMeta {
                    id: late_id.to_owned(),
                    title: "Late Rust".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(late_bytes_c),
            )
            .await
            .expect("put late");
        node.channel()
            .append(serde_json::to_value(&op).expect("late json"))
            .await
            .expect("append late");
    })
    .await;
    Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r_c = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("restart c");
        assert_eq!(r_c.migrated, 1);
        assert!(r_c.dirs[0].complete);
        let (got_late, got_late_sha) = read_title_bytes(&owner, late_id).await;
        assert_eq!(got_late, late_bytes);
        assert_eq!(got_late_sha, late_hash);
        assert_eq!(
            count_title(&owner, del_id).await,
            0,
            "deleted stays gone after (c)"
        );
        owner.close().await.expect("close c");
    })
    .await;

    // Second restart makes no duplicate.
    Box::pin(async {
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r_d = owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .expect("restart d");
        assert_eq!(r_d.migrated, 0);
        assert_eq!(count_title(&owner, late_id).await, 1);
        assert_eq!(count_title(&owner, del_id).await, 0);
        owner.close().await.expect("close d");
    })
    .await;

    // (e) Old folder user file and original media bytes are unchanged.
    assert_eq!(
        std::fs::read(old.path().join("staging/keep.bin")).expect("kept file"),
        kept_body
    );
    let (good_after, _) = in_old_guest(old.path(), |node| async move {
        read_title_bytes(&node, good_id).await
    })
    .await;
    assert_eq!(good_after, good_before);
}

/// Proof (f): refused marker write (history fallback) still preserves deleted titles and retries incomplete titles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_marker_write_keeps_deleted_titles_gone_and_retries_incomplete() {
    use corestore::{Corestore, GetOptions as StoreGetOptions};
    use sha2::{Digest, Sha256};

    let del_id = "imdb:tt9400026";
    let inc_id = "imdb:tt9400027";
    let blk0 = vec![0x33u8; 4096];
    let blk1 = vec![0x44u8; 4096];
    let mut full = blk0.clone();
    full.extend_from_slice(&blk1);
    let full_hash = local_hex(Sha256::digest(&full));

    let (old, _) = old_folder(del_id, &[]).await;
    let blob_key = {
        let cs = Corestore::open(&old.path().join("corestore")).expect("cs");
        let core = cs
            .get(StoreGetOptions::name("inc-blob-f"))
            .await
            .expect("core");
        core.append(&[blk0.as_slice()]).await.expect("blk0");
        let key = local_hex(core.key());
        core.close();
        cs.close().await;
        key
    };
    let full_len = full.len();
    in_old_guest(old.path(), |node| async move {
        node.channel()
            .append(json!({
                "type": "announce",
                "id": inc_id,
                "title": "Incomplete F Rust",
                "size": full_len,
                "sha256": full_hash,
                "blobs": blob_key,
                "blob": { "blockOffset": 0, "blockLength": 2, "byteOffset": 0, "byteLength": full_len }
            }))
            .await
            .expect("append inc f");
    })
    .await;

    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = owner.status().await.channel;
    let marker_path = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).expect("prefix")
    ));
    // Refuse marker writes by putting a directory at the marker path.
    std::fs::create_dir_all(&marker_path).expect("block marker");
    assert!(
        owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .is_err()
    );
    assert_eq!(count_title(&owner, del_id).await, 1);
    assert_eq!(count_title(&owner, inc_id).await, 0);
    remove_title(&owner, del_id).await;
    owner.close().await.expect("close 1");

    {
        let cs = Corestore::open(&old.path().join("corestore")).expect("cs 2");
        let core = cs
            .get(StoreGetOptions::name("inc-blob-f"))
            .await
            .expect("core 2");
        core.append(&[blk1.as_slice()]).await.expect("blk1");
        core.close();
        cs.close().await;
    }

    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    assert!(
        owner
            .migrate_local_library(MigrateOptions {
                legacy_dirs: vec![storage(old.path())],
                cleanup_ghosts: true,
                force: false,
            })
            .await
            .is_err()
    );
    assert_eq!(
        count_title(&owner, del_id).await,
        0,
        "deleted stays gone via history"
    );
    let (got, _) = read_title_bytes(&owner, inc_id).await;
    assert_eq!(got, full);
    owner.close().await.expect("close 2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn released_v2_late_save_with_equal_mtime_upgrades_once() {
    check_v2_late_save(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn released_v2_late_save_after_clock_rollback_upgrades_once() {
    check_v2_late_save(60_000).await;
}

async fn check_v2_late_save(offset: i64) {
    use peartube_native::node::migrate::read_store_stamp;
    use sha2::{Digest, Sha256};
    let del_id = "imdb:tt9400028";
    let late_id = "imdb:tt9400029";
    let late_bytes = b"late-v2-rust-title-bytes".repeat(64);
    let late_hash = local_hex(Sha256::digest(&late_bytes));
    let (old, _) = old_folder(del_id, &[]).await;
    let owner_dir = tempfile::tempdir().expect("owner");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let primary = owner.status().await.channel;
    let marker_path = old.path().join(format!(
        ".migrated-to-{}",
        primary.get(..16).expect("prefix")
    ));
    assert_eq!(
        owner
            .reclaim_legacy_storage(vec![storage(old.path())], None)
            .await
            .expect("initial")
            .migrated,
        1
    );
    remove_title(&owner, del_id).await;
    owner.close().await.expect("close 1");

    let late_bytes_c = late_bytes.clone();
    in_old_guest(old.path(), |node| async move {
        let op = node
            .put(
                PutMeta {
                    id: late_id.to_owned(),
                    title: "Late V2 Rust".to_owned(),
                    private_entry: None,
                    epoch: None,
                    store: None,
                    expected_size: None,
                    extra: serde_json::Map::new(),
                },
                NodeSource::bytes(late_bytes_c),
            )
            .await
            .expect("put late");
        node.channel()
            .append(serde_json::to_value(&op).expect("json"))
            .await
            .expect("append late");
    })
    .await;

    // Use the closed store's actual timestamp, even on coarse filesystems.
    let at = read_store_stamp(old.path())
        .expect("late stamp")
        .max_mtime_ms
        + offset;
    std::fs::write(
        &marker_path,
        json!({
            "version": 2, "to": primary, "at": at, "copied": 1, "locked": 0,
            "holdsActive": false, "unmigrated": 0
        })
        .to_string(),
    )
    .expect("v2 marker");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    let r = owner
        .reclaim_legacy_storage(vec![storage(old.path())], None)
        .await
        .expect("v2 rescan");
    assert_eq!(r.migrated, 1);
    assert_eq!(
        count_title(&owner, del_id).await,
        0,
        "deleted title stays gone"
    );
    let (got, sha) = read_title_bytes(&owner, late_id).await;
    assert_eq!(got, late_bytes);
    assert_eq!(sha, late_hash);
    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(&marker_path).expect("m")).expect("m json");
    assert_eq!(m["version"], json!(3));
    assert_eq!(m["unmigrated"], json!(0));
    assert_eq!(
        m["store"],
        read_store_stamp(old.path()).expect("stamp").hash
    );
    owner.close().await.expect("close 2");

    // A rescan would read the broken identity and report a failure.
    std::fs::write(old.path().join("identity.json"), "{").expect("break identity");
    let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
    owner
        .migrate_local_library(MigrateOptions {
            legacy_dirs: vec![storage(old.path())],
            ..Default::default()
        })
        .await
        .expect("skip unchanged v3 store");
    assert_eq!(count_title(&owner, del_id).await, 0);
    assert_eq!(count_title(&owner, late_id).await, 1);
    owner.close().await.expect("close 3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn released_v2_marker_uses_active_oplog_and_never_resurrects_deleted_titles() {
    use corestore::{Corestore, GetOptions as StoreGetOptions};

    check_v2_late_save(-1).await;

    // Incomplete local channel log -> unknown titles never listed, named once, no loop.
    {
        let del_id = "imdb:tt9400030";
        let late_id = "imdb:tt9400031";
        let (old, _) = old_folder(del_id, &[]).await;
        let owner_dir = tempfile::tempdir().expect("owner");
        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let primary = owner.status().await.channel;
        let local_key = parse_hex32(&owner.channel().local_key()).expect("local key");
        let marker_path = old.path().join(format!(
            ".migrated-to-{}",
            primary.get(..16).expect("prefix")
        ));
        assert_eq!(
            owner
                .reclaim_legacy_storage(vec![storage(old.path())], None)
                .await
                .expect("initial")
                .migrated,
            1
        );
        remove_title(&owner, del_id).await;
        std::fs::write(
            &marker_path,
            json!({
                "version": 2, "to": primary, "at": 1, "copied": 1, "locked": 0,
                "holdsActive": false, "unmigrated": 0
            })
            .to_string(),
        )
        .expect("v2 marker");
        owner.close().await.expect("close 1");

        // Drop block 0 of the active local writer core so the oplog is incomplete.
        {
            let cs = Corestore::open(&owner_dir.path().join("corestore")).expect("owner cs");
            let core = cs
                .get(StoreGetOptions::key(local_key))
                .await
                .expect("local core");
            assert!(core.length() > 0, "control: local core has blocks");
            core.clear(0, 1).await.expect("clear block 0");
            core.close();
            cs.close().await;
        }

        in_old_guest(old.path(), |node| async move {
            let op = node
                .put(
                    PutMeta {
                        id: late_id.to_owned(),
                        title: "Late Unknown Rust".to_owned(),
                        private_entry: None,
                        epoch: None,
                        store: None,
                        expected_size: None,
                        extra: serde_json::Map::new(),
                    },
                    NodeSource::bytes(b"late-unknown-rust".repeat(64)),
                )
                .await
                .expect("put late");
            node.channel()
                .append(serde_json::to_value(&op).expect("json"))
                .await
                .expect("append late");
        })
        .await;

        let owner = seeded(owner_dir.path(), PHRASE_PHONE, &json!([OFFLINE])).await;
        let r = owner
            .reclaim_legacy_storage(vec![storage(old.path())], None)
            .await
            .expect("v2 unknown rescan");
        assert_eq!(r.migrated, 0, "unknown titles must not be copied");
        assert_eq!(count_title(&owner, del_id).await, 0);
        assert_eq!(count_title(&owner, late_id).await, 0);
        let m: Value = serde_json::from_str(&std::fs::read_to_string(&marker_path).expect("m"))
            .expect("m json");
        assert_eq!(m["version"], json!(3));
        assert_eq!(m["unmigrated"], json!(0));
        assert!(m["store"].as_str().is_some_and(|s| s.len() == 64));
        let mut unknown_ids: Vec<&str> = m["missing"]
            .as_array()
            .expect("missing")
            .iter()
            .filter(|x| x["reason"] == "unknown")
            .filter_map(|x| x["id"].as_str())
            .collect();
        unknown_ids.sort_unstable();
        assert_eq!(unknown_ids, vec![del_id, late_id]);
        owner.close().await.expect("close 2");
    }
}
