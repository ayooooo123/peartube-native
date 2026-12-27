//! Keet-style blind-pairing node subsystem (`peartube/pair/v1`) and its QR-only
//! `peartube/pair-candidate/v1` halves, ported from `src/node/pairing.js`.
//!
//! Inviter hosts a 5-minute ephemeral invite with explicit owner approval + 4-digit SAS check code;
//! Candidate connects over LAN/Hyperswarm, displays the same SAS code, receives the encrypted owner
//! vault, and immediately claims ownership. In candidate mode the TV shows a QR and the phone that
//! reads it delivers its vault (see `pair_candidate_host` and `pair_candidate_dialer`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use peeroxide::JoinOpts;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, oneshot, watch};
use tokio::time::Instant;
use zeroize::Zeroize;

use super::api::{CodedError, present_nullable};
use super::network::{ConnectionHandle, Network, TopicJoin};
use super::pair_candidate_dialer::CandidateDialer;
use super::pair_candidate_host::CandidateHost;
use super::pair_transport::{PairDial, is_conn_closed_err, open_pair_proto_channel};
use crate::app_settings::js_string_or_empty;
use crate::control_channel::{
    Control, ControlHandlers, OpenHandler, RequestHandler, ServeHandle, Spec, serve_channel,
};
use crate::control_protocol::Body;
use crate::identity::SeedSwitch;
use crate::mnemonic::{
    Identity as VaultIdentity, derive_identity_from_seed_hex, mnemonic_to_master_seed,
    validate_mnemonic,
};
use crate::pairing::{
    PAIR_DEFAULT_TTL_MS, PairKeys, ParsedPairInvite, compute_pair_request_mac,
    compute_pair_sas_code, create_pair_invite, decrypt_pair_payload, derive_pair_keys,
    derive_pair_session_key, encrypt_pair_payload, parse_pair_invite,
};
use crate::protocol::{clean_name, hex_decode, hex_encode, is_hex64};
use crate::traffic::Connection as _;
use crate::wire::peartube::{PairDecision, PairRequest};

const PAIR_INVITER_LAN_TOPIC_ID: &str = "pair:inviter";
const PAIR_JOIN_LAN_TOPIC_ID: &str = "pair:join";
const ZERO_NONCE: [u8; 24] = [0u8; 24];
const PAIR_UNREACHABLE: &str =
    "Could not reach the other device. Check the code and keep both devices online.";

pub(super) static PAIR_SPEC: Spec = Spec {
    protocol: &crate::control_protocol::PAIR,
    label: "DevicePair",
    refused: "The other device is not currently accepting pairing requests",
    duplicate: "Pairing already in progress with this device",
    timed_out: "Timed out opening pairing channel",
};

pub(super) fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

/// Runs a pairing step as the app runs its async function: up to its first pending await at
/// call time, then on a task of its own. What the step takes before it waits (the accept's
/// generation, the session an approve delivers to, a join's attempt) is then taken before any
/// call sent after it, so a cancel, a vault lock or a close sent next ends it rather than
/// running first. A caller that goes away (an HTTP client that hangs up) does not stop the
/// rest halfway: the step ends and cleans up after itself, as the app's promise does.
async fn run_detached<T: Send + 'static>(
    step: impl Future<Output = T> + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let mut step = Box::pin(step);
    if let std::task::Poll::Ready(done) = futures_util::poll!(step.as_mut()) {
        return Ok(done);
    }
    tokio::spawn(step).await
}

fn stopped<T>(error: tokio::task::JoinError) -> Result<T, CodedError> {
    Err(CodedError::new(format!("Pairing stopped: {error}")))
}

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

pub(super) fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if !is_hex64(text) {
        return None;
    }
    hex_decode(text)?.try_into().ok()
}

pub(super) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(super) fn random_uuid() -> String {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

/// A candidate device waiting for the inviter owner to approve or deny.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairPendingRequest {
    pub request_id: String,
    pub device_name: String,
    pub sas_code: String,
    pub channel_writer_key: String,
    #[serde(default)]
    pub peer_key: String,
}

/// Candidate-side pairing progress while waiting for the inviter owner to approve.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairJoining {
    pub sas_code: String,
    pub device_name: String,
    pub started_at: u64,
}

/// The phone that reached the TV's candidate QR.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairPhoneConnected {
    pub phone_name: String,
    pub owner_pub: String,
}

/// The phone side of a candidate session: the TV's check code waits for the owner's approval.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairAccepting {
    pub request_id: String,
    pub session_id: String,
    pub sas_code: String,
    pub device_name: String,
    pub peer_key: String,
    pub state: String,
}

/// `pairStatus()` / `pairStart()` / `pairCancel()` reply shape.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairStatus {
    pub active: bool,
    /// `candidate` while the TV shows its QR, `inviter` for a v1 session, else empty.
    #[serde(default)]
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qr_payload: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Candidate mode only: `null` until a phone makes its offer.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_nullable"
    )]
    pub phone_connected: Option<Option<PairPhoneConnected>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sas_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_request: Option<PairPendingRequest>,
    pub joining: Option<PairJoining>,
    #[serde(default)]
    pub accepting: Option<PairAccepting>,
    #[serde(default)]
    pub last_event: Option<Value>,
}

/// What a candidate link check sees after the seed switch (`verifyLink(check)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairLinkCheck {
    pub channel_key: String,
    pub account_key: String,
    pub inviter_name: String,
    pub session_id: String,
}

/// `verifyLink`: an extra check of a delivered vault after the TV switched to it. An `Err` rolls
/// the switch back; its text is the reason both sides see.
#[derive(Clone)]
pub struct VerifyLink(
    pub Arc<dyn Fn(PairLinkCheck) -> BoxFuture<'static, Result<(), String>> + Send + Sync>,
);

impl std::fmt::Debug for VerifyLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VerifyLink")
    }
}

impl PartialEq for VerifyLink {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for VerifyLink {}

/// `pairStart(opts)` options.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PairStartOptions {
    pub ttl_ms: Option<u64>,
    pub device_name: Option<String>,
    /// `candidate` shows the TV's QR; anything else starts a v1 inviter session.
    pub mode: Option<String>,
    pub reveal_timeout_ms: Option<u64>,
    #[serde(skip)]
    pub verify_link: Option<VerifyLink>,
}

impl PairStartOptions {
    /// The options of a JSON request body; fields of the wrong type count as missing.
    pub fn from_value(body: &Value) -> Self {
        Self {
            ttl_ms: body.get("ttlMs").and_then(Value::as_u64),
            device_name: Some(js_string_or_empty(body.get("deviceName")))
                .filter(|name| !name.is_empty()),
            mode: body.get("mode").and_then(Value::as_str).map(str::to_owned),
            reveal_timeout_ms: body.get("revealTimeoutMs").and_then(Value::as_u64),
            verify_link: None,
        }
    }
}

/// `pairApprove(requestId)` reply shape. A candidate approval also says whether the TV linked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairApproveResult {
    pub approved: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rolled_back: Option<bool>,
    pub device_name: String,
    pub sas_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_key: Option<String>,
}

/// `pairAccept(opts)` options: the phone read the TV's candidate QR.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PairAcceptOptions {
    pub uri: String,
    pub phone_name: String,
    pub device_name: String,
    /// Defaults to 120 s.
    pub timeout_ms: Option<u64>,
}

impl PairAcceptOptions {
    /// The options of a JSON request body. The names and the link read as the app's
    /// `String(value || '')`; a `timeoutMs` of the wrong type counts as missing.
    pub fn from_value(body: &Value) -> Self {
        let text = |key: &str| js_string_or_empty(body.get(key));
        Self {
            uri: text("uri"),
            phone_name: text("phoneName"),
            device_name: text("deviceName"),
            timeout_ms: body.get("timeoutMs").and_then(Value::as_u64),
        }
    }
}

/// `pairAccept(opts)` reply: the check code that both screens show.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairAcceptResult {
    pub mode: String,
    pub request_id: String,
    pub session_id: String,
    pub sas_code: String,
    pub device_name: String,
    pub peer_key: String,
    pub state: String,
}

/// `pairDeny(requestId)` reply shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairDenyResult {
    pub denied: bool,
    pub device_name: String,
}

/// `pairJoin(opts)` options.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PairJoinOptions {
    pub uri: Option<String>,
    pub code: Option<String>,
    pub device_name: Option<String>,
    pub timeout_ms: Option<u64>,
    pub apply_now: Option<bool>,
}

/// `pairJoin(opts)` reply shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairJoinResult {
    pub paired: bool,
    pub sas_code: String,
    pub master_seed: String,
    pub channel_key: String,
    pub account_key: String,
    pub inviter_name: String,
    pub reopen_needed: bool,
}

/// Owning transaction handle for an in-progress candidate seed switch.
pub struct SeedSwitchTx {
    pub snapshot: SeedSwitch,
    pub token: u64,
}

/// What [`DevicePairing`] reads from and asks of the owning node.
pub trait PairHost: Send + Sync + 'static {
    fn closing(&self) -> bool;
    /// `ctx.identity.markAccountUsed()`: before the seed leaves this device.
    fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>>;
    fn is_vault_locked(&self) -> bool;
    fn vault(&self) -> Option<VaultIdentity>;
    fn primary_key(&self) -> String;
    fn channel_writable(&self) -> bool;
    fn channel_local_key(&self) -> [u8; 32];
    /// The node runs the throwaway guest channel (`opts.guest`).
    fn is_guest(&self) -> bool;
    fn grant_writer(
        &self,
        writer: String,
        role: String,
        alias: String,
        indexer: bool,
    ) -> BoxFuture<'static, Result<(), String>>;
    fn claim_with_seed(
        &self,
        master_seed: String,
        alias: String,
    ) -> BoxFuture<'static, Result<bool, String>>;
    fn open_and_claim_account(&self, alias: String) -> BoxFuture<'static, ()>;
    /// `beginSeedSwitch()`: snapshots the vault and enters a token-owned provisional session.
    fn begin_seed_switch(&self) -> BoxFuture<'static, Result<SeedSwitchTx, String>>;
    /// `switchMasterSeed(seed)`: keeps the delivered seed as this device's vault for `token`.
    fn switch_master_seed(
        &self,
        token: u64,
        seed_hex: String,
    ) -> BoxFuture<'static, Result<(), String>>;
    /// `rollbackSeedSwitch(tx)`: restores the snapshot if `tx` still owns the active switch.
    fn rollback_seed_switch(&self, tx: SeedSwitchTx) -> BoxFuture<'static, Result<(), String>>;
    /// Commits a verified candidate seed switch owned by `tx` and publishes deferred Account Sync
    /// updates.
    fn commit_seed_switch(&self, tx: SeedSwitchTx) -> Result<(), String>;
    /// Opens and joins the vault's account for `token`; the joined account key, `None` without an
    /// account.
    fn open_account_join(&self, token: u64) -> BoxFuture<'static, Result<Option<String>, String>>;
    /// The node's network; `None` once the node is gone, when a late timer or close handler
    /// has nothing left to release.
    fn network(&self) -> Option<Arc<Network>>;
    fn update(&self);
}

struct PendingRequest {
    request_id: String,
    device_name: String,
    sas_code: String,
    /// The connection and channel the request came on: the request ends when they close.
    conn: ConnectionHandle,
    control: Control,
    candidate_pub: [u8; 32],
    nonce_c: [u8; 32],
    channel_writer_key_hex: String,
    reply: Option<oneshot::Sender<PairDecision>>,
    timer: tokio::task::JoinHandle<()>,
}

struct ActiveSession {
    session_id: [u8; 16],
    invite_secret: [u8; 32],
    invite_auth_key: [u8; 32],
    invite_enc_key: [u8; 32],
    pair_topic: [u8; 32],
    joined_swarm: bool,
    uri: String,
    code: String,
    expires_at: u64,
    device_name: String,
    timer: tokio::task::JoinHandle<()>,
    pending: Option<PendingRequest>,
    /// An approve took this single-use invite's request: it takes no other.
    consumed: bool,
}

impl Drop for ActiveSession {
    fn drop(&mut self) {
        self.invite_secret.zeroize();
        self.invite_auth_key.zeroize();
        self.invite_enc_key.zeroize();
    }
}

#[derive(Default)]
struct State {
    active: Option<ActiveSession>,
    /// Each live `pairJoin` attempt's verification code, by attempt number. Attempts run side by
    /// side (a retry with another code while the first still looks for its inviter): the device
    /// shows the newest attempt's code, so a late answer of an older one neither replaces it
    /// nor clears it.
    joins: BTreeMap<u64, Option<PairJoining>>,
    /// The last `pairJoin` attempt's number.
    join_attempts: u64,
    served: HashMap<u64, ServeHandle>,
    /// The accept of a TV QR that still connects, by link, with its number: a second scan of that
    /// QR joins it.
    connecting: Option<(String, u64, AcceptRun)>,
    accepts: u64,
}

type AcceptRun = Shared<BoxFuture<'static, Result<PairAcceptResult, CodedError>>>;

impl State {
    /// The code the device shows: the newest live attempt's.
    fn shown_joining(&self) -> Option<PairJoining> {
        self.joins
            .last_key_value()
            .and_then(|(_, code)| code.clone())
    }
}

/// A `pairJoin` attempt once it holds its pair topic: what its task owns and releases.
struct JoinRun {
    attempt: u64,
    net: Arc<Network>,
    invite: ParsedPairInvite,
    keys: PairKeys,
    device_name: String,
    apply_now: bool,
    topic_join: Option<TopicJoin>,
    lan_topic_id: String,
    dial: PairDial,
}

type ChangeListener = Arc<dyn Fn(PairStatus) + Send + Sync>;

/// Blind-pairing node subsystem (`peartube/pair/v1` and `peartube/pair-candidate/v1`).
pub struct DevicePairing {
    weak: Weak<DevicePairing>,
    host: Arc<dyn PairHost>,
    state: Mutex<State>,
    changes: watch::Sender<u64>,
    listeners: Mutex<Vec<(u64, ChangeListener)>>,
    next_listener: AtomicU64,
    conn_unlisten: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    events: broadcast::Sender<Value>,
    last_event: Mutex<Option<Value>>,
    cand_host: Arc<CandidateHost>,
    cand_dialer: Arc<CandidateDialer>,
}

/// What the candidate halves call back into (`{ notify, emitEvent }`).
pub(super) struct PairHooks(Weak<DevicePairing>);

impl PairHooks {
    pub(super) fn notify(&self) {
        if let Some(pairing) = self.0.upgrade() {
            pairing.notify();
        }
    }

    pub(super) fn emit(&self, event: Value) {
        if let Some(pairing) = self.0.upgrade() {
            pairing.emit_event(event);
        }
    }
}

fn denied_decision(error: impl Into<String>) -> PairDecision {
    PairDecision {
        approved: false,
        nonce: ZERO_NONCE,
        ciphertext: Bytes::new(),
        error: error.into(),
    }
}

impl DevicePairing {
    /// Creates the subsystem and attaches its connection listener for incoming pairing requests.
    pub fn create(host: Arc<dyn PairHost>) -> Arc<Self> {
        let (changes, _rx) = watch::channel(0u64);
        let (events, _) = broadcast::channel(64);
        let pairing = Arc::new_cyclic(|weak: &Weak<DevicePairing>| Self {
            weak: weak.clone(),
            cand_host: CandidateHost::create(Arc::clone(&host), PairHooks(weak.clone())),
            cand_dialer: CandidateDialer::create(Arc::clone(&host), PairHooks(weak.clone())),
            host,
            state: Mutex::new(State::default()),
            changes,
            listeners: Mutex::new(Vec::new()),
            next_listener: AtomicU64::new(0),
            conn_unlisten: Mutex::new(None),
            events,
            last_event: Mutex::new(None),
        });

        let weak_conn = pairing.weak.clone();
        if let Some(net) = pairing.host.network() {
            let unlisten = net.on_connection(Arc::new(move |conn| {
                if let Some(pairing) = weak_conn.upgrade() {
                    pairing.serve_pair_on_conn(&conn);
                    pairing.cand_host.serve_on_conn(&conn);
                }
            }));
            *lock(&pairing.conn_unlisten) = Some(unlisten);
        }
        pairing
    }

    /// Subscribes to pairing status changes as a `watch::Receiver`.
    pub fn onchange(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    /// `onChange(fn)`: callback invoked whenever pairing state updates.
    pub fn on_change(
        &self,
        cb: Box<dyn Fn(PairStatus) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        let id = self.next_listener.fetch_add(1, Ordering::AcqRel) + 1;
        lock(&self.listeners).push((id, Arc::from(cb)));
        let weak = self.weak.clone();
        Box::new(move || {
            if let Some(pairing) = weak.upgrade() {
                lock(&pairing.listeners).retain(|(kept, _)| *kept != id);
            }
        })
    }

    /// `onEvent(fn)`: every pairing step (`phoneConnected`, `sas`, `linked`, `failed`, …) with
    /// the time it happened.
    pub fn on_event(&self) -> broadcast::Receiver<Value> {
        self.events.subscribe()
    }

    /// Fires strictly after a candidate peer control-channel close callback finishes.
    pub fn on_candidate_peer_close(&self) -> watch::Receiver<u64> {
        self.cand_host.on_peer_close_signal()
    }

    fn emit_event(&self, mut event: Value) {
        if let Value::Object(fields) = &mut event {
            fields.insert("at".to_owned(), json!(now_ms()));
        }
        *lock(&self.last_event) = Some(event.clone());
        let _ = self.events.send(event);
    }

    /// Current pairing status snapshot (`pairStatus()`).
    pub fn status(&self) -> PairStatus {
        let accepting = self.cand_dialer.status();
        let last_event = lock(&self.last_event).clone();
        if let Some(host) = self.cand_host.status() {
            return PairStatus {
                active: true,
                mode: "candidate".to_owned(),
                session_id: Some(host.session_id),
                qr_payload: Some(host.qr_payload),
                expires_at: Some(host.expires_at),
                state: Some(host.state.to_owned()),
                phone_connected: Some(host.phone_connected),
                sas_code: Some(host.sas_code),
                joining: lock(&self.state).shown_joining(),
                accepting,
                last_event,
                ..PairStatus::default()
            };
        }
        let st = lock(&self.state);
        match &st.active {
            Some(cur) => PairStatus {
                active: true,
                mode: "inviter".to_owned(),
                session_id: Some(hex_encode(&cur.session_id)),
                uri: Some(cur.uri.clone()),
                code: Some(cur.code.clone()),
                expires_at: Some(cur.expires_at),
                pending_request: cur.pending.as_ref().map(|p| PairPendingRequest {
                    request_id: p.request_id.clone(),
                    device_name: p.device_name.clone(),
                    sas_code: p.sas_code.clone(),
                    channel_writer_key: p.channel_writer_key_hex.clone(),
                    peer_key: hex_encode(&p.candidate_pub),
                }),
                joining: st.shown_joining(),
                accepting,
                last_event,
                ..PairStatus::default()
            },
            None => PairStatus {
                joining: st.shown_joining(),
                accepting,
                last_event,
                ..PairStatus::default()
            },
        }
    }

    fn notify(&self) {
        let snap = self.status();
        self.changes.send_modify(|n| *n += 1);
        let listeners: Vec<ChangeListener> = lock(&self.listeners)
            .iter()
            .map(|(_, cb)| Arc::clone(cb))
            .collect();
        for cb in listeners {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(snap.clone())));
        }
        self.host.update();
    }

    fn end_active(&self, deny_reason: &str) {
        let Some(mut cur) = lock(&self.state).active.take() else {
            return;
        };
        cur.timer.abort();
        if let Some(mut pending) = cur.pending.take() {
            pending.timer.abort();
            if let Some(reply) = pending.reply.take() {
                let _ = reply.send(denied_decision(deny_reason));
            }
        }
        if let Some(net) = self.host.network() {
            net.release_lan_topic(PAIR_INVITER_LAN_TOPIC_ID);
            if cur.joined_swarm && !self.host.closing() {
                let topic = cur.pair_topic;
                let swarm = net.swarm().clone();
                tokio::spawn(async move {
                    let _ = swarm.leave(topic).await;
                });
            }
        }
        cur.invite_secret.zeroize();
        cur.invite_auth_key.zeroize();
        cur.invite_enc_key.zeroize();
        drop(cur);
        self.notify();
    }

    fn serve_pair_on_conn(&self, conn: &ConnectionHandle) {
        if conn.destroyed() {
            return;
        }
        let conn_id = conn.id();
        {
            let st = lock(&self.state);
            if st.served.contains_key(&conn_id) {
                return;
            }
        }
        let weak = self.weak.clone();
        let conn_for_handler = conn.clone();
        let on_request: RequestHandler = Arc::new(move |op, body, ctrl: Control| {
            let weak = weak.clone();
            let conn = conn_for_handler.clone();
            Box::pin(async move {
                let Some(pairing) = weak.upgrade() else {
                    return Ok(denied_decision("Pairing session expired or inactive").into());
                };
                if op != 0 {
                    return Err("Unknown pairing op".to_owned());
                }
                let Body::PairRequest(req) = body else {
                    return Err("Invalid pairing request".to_owned());
                };
                pairing
                    .handle_pair_request(&conn, ctrl, req)
                    .await
                    .map(Into::into)
            })
        });
        // `onClose`: the request waiting on this connection ends with it, so the device's retry
        // on another connection is not refused as a second device.
        let weak = self.weak.clone();
        let on_close: OpenHandler = Arc::new(move |_ctrl: Control| {
            if let Some(pairing) = weak.upgrade() {
                pairing.on_pair_channel_close(conn_id);
            }
        });

        let handle = serve_channel(
            conn.mux(),
            &PAIR_SPEC,
            ControlHandlers {
                handled: 0b1,
                on_request: Some(on_request),
                on_event: None,
                on_open: None,
                on_close: Some(on_close),
            },
        );
        {
            let mut st = lock(&self.state);
            st.served.insert(conn_id, handle);
        }
        let weak = self.weak.clone();
        let mux = conn.mux().clone();
        tokio::spawn(async move {
            mux.closed().await;
            if let Some(pairing) = weak.upgrade() {
                lock(&pairing.state).served.remove(&conn_id);
            }
        });
    }

    /// The pairing channel of `conn_id` closed: a request waiting on it ends
    /// (`servePairOnConn`'s `onClose`).
    fn on_pair_channel_close(&self, conn_id: u64) {
        let closed = {
            let mut st = lock(&self.state);
            st.active
                .as_mut()
                .and_then(|cur| cur.pending.take_if(|p| p.conn.id() == conn_id))
        };
        let Some(mut pending) = closed else {
            return;
        };
        pending.timer.abort();
        if let Some(reply) = pending.reply.take() {
            let _ = reply.send(denied_decision("Pairing connection closed"));
        }
        self.notify();
    }

    async fn handle_pair_request(
        &self,
        conn: &ConnectionHandle,
        control: Control,
        req: PairRequest,
    ) -> Result<PairDecision, String> {
        let Some(net) = self.host.network() else {
            return Ok(denied_decision("Node closed"));
        };
        let local_pub = net.peer_key();
        let rx = {
            let mut st = lock(&self.state);
            let Some(cur) = st.active.as_mut() else {
                return Ok(denied_decision("Pairing session expired or inactive"));
            };
            if cur.consumed || now_ms() > cur.expires_at {
                return Ok(denied_decision("Pairing session expired or inactive"));
            }
            let Some(remote_pub) = crate::traffic::Connection::remote_public_key(conn) else {
                return Ok(denied_decision("Invalid pairing session"));
            };
            if !ct_eq(&req.session_id, &cur.session_id) {
                return Ok(denied_decision("Invalid pairing session"));
            }
            let device_name = clean_name(Some(&req.device_name), "New Device");
            let expected_mac = compute_pair_request_mac(
                &cur.invite_auth_key,
                &cur.session_id,
                &remote_pub,
                &local_pub,
                &req.nonce_c,
                &device_name,
            );
            if !ct_eq(&expected_mac, &req.mac) {
                return Ok(denied_decision("Pairing authentication failed"));
            }
            // One request waits at a time. One whose channel or connection went, or one of the
            // same device (its retry on another connection), gives way to this one.
            if let Some(p) = cur.pending.as_ref() {
                let stale = p.control.is_closed()
                    || p.conn.destroyed()
                    || ct_eq(&p.candidate_pub, &remote_pub);
                if !stale {
                    return Ok(denied_decision(
                        "Another device is already waiting for approval",
                    ));
                }
            }
            if let Some(mut replaced) = cur.pending.take() {
                replaced.timer.abort();
                if let Some(reply) = replaced.reply.take() {
                    let _ = reply.send(denied_decision("Pairing connection replaced"));
                }
            }
            let sas_code = compute_pair_sas_code(
                &cur.invite_auth_key,
                &cur.session_id,
                &remote_pub,
                &local_pub,
                &req.nonce_c,
                None,
            );
            let request_id = random_uuid();
            let remaining = cur.expires_at.saturating_sub(now_ms()).max(1_000);
            let (tx, rx) = oneshot::channel();
            let weak = self.weak.clone();
            let req_id_for_timer = request_id.clone();
            let req_timer = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(remaining)).await;
                let Some(pairing) = weak.upgrade() else {
                    return;
                };
                let timed_out = {
                    let mut st = lock(&pairing.state);
                    match st.active.as_mut().and_then(|cur| {
                        let matches = cur
                            .pending
                            .as_ref()
                            .is_some_and(|p| p.request_id == req_id_for_timer);
                        matches.then(|| cur.pending.take()).flatten()
                    }) {
                        Some(mut pending) => {
                            if let Some(reply) = pending.reply.take() {
                                let _ = reply.send(denied_decision("Approval timed out"));
                            }
                            true
                        }
                        None => false,
                    }
                };
                if timed_out {
                    pairing.notify();
                }
            });
            cur.pending = Some(PendingRequest {
                request_id,
                device_name,
                sas_code,
                conn: conn.clone(),
                control,
                candidate_pub: remote_pub,
                nonce_c: req.nonce_c,
                channel_writer_key_hex: hex_encode(&req.channel_writer_key),
                reply: Some(tx),
                timer: req_timer,
            });
            rx
        };
        self.notify();
        Ok(rx
            .await
            .unwrap_or_else(|_| denied_decision("Pairing session cancelled")))
    }

    /// Starts a pairing session (`pairStart`): a 5-minute v1 invite, or with `mode: candidate`
    /// the TV's QR.
    pub fn start(&self, opts: PairStartOptions) -> Result<PairStatus, CodedError> {
        if opts.mode.as_deref() == Some("candidate") {
            self.end_active("Replaced by a candidate pairing session");
            self.cand_host.start(&opts)?;
            return Ok(self.status());
        }
        self.start_v1(opts).map_err(CodedError::new)
    }

    fn start_v1(&self, opts: PairStartOptions) -> Result<PairStatus, String> {
        if self.host.is_vault_locked() {
            return Err("Unlock your vault before adding a device".to_owned());
        }
        let Some(mut vault) = self.host.vault() else {
            return Err("Unlock your vault before adding a device".to_owned());
        };
        vault.zeroize();

        self.cand_host.cancel("replaced");
        self.end_active("Replaced by a new pairing session");
        let bounded_ttl = opts
            .ttl_ms
            .filter(|&ms| ms > 0)
            .unwrap_or(PAIR_DEFAULT_TTL_MS)
            .clamp(15_000, 15 * 60_000);
        let net = self.host.network().ok_or("Node closed")?;
        let lan_ep = net.lan_endpoint();
        let invite = create_pair_invite(
            None,
            None,
            &hex_encode(&net.peer_key()),
            lan_ep.as_ref().map_or("", |ep| ep.host.as_str()),
            lan_ep.as_ref().map_or(0, |ep| ep.port),
        );
        let keys = derive_pair_keys(&invite.invite_secret);
        let expires_at = now_ms() + bounded_ttl;
        let joined_swarm = !net.private_routing();
        if joined_swarm {
            net.join_lan_topic(PAIR_INVITER_LAN_TOPIC_ID, keys.pair_topic);
            let swarm = net.swarm().clone();
            let topic = keys.pair_topic;
            tokio::spawn(async move {
                let mut join_opts = JoinOpts::default();
                join_opts.server = true;
                join_opts.client = true;
                let _ = swarm.join(topic, join_opts).await;
            });
        }
        let weak = self.weak.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(bounded_ttl)).await;
            if let Some(pairing) = weak.upgrade() {
                pairing.end_active("Pairing session expired");
            }
        });
        let session = ActiveSession {
            session_id: invite.session_id,
            invite_secret: invite.invite_secret,
            invite_auth_key: keys.invite_auth_key,
            invite_enc_key: keys.invite_enc_key,
            pair_topic: keys.pair_topic,
            joined_swarm,
            uri: invite.uri,
            code: invite.code,
            expires_at,
            device_name: clean_name(opts.device_name.as_deref(), "PearTube Device"),
            timer,
            pending: None,
            consumed: false,
        };
        lock(&self.state).active = Some(session);
        for conn in net.connections() {
            self.serve_pair_on_conn(&conn);
        }
        self.notify();
        Ok(self.status())
    }

    /// Cancels every pairing session (`pairCancel(reason)`); candidate peers see `reason`.
    pub fn cancel(&self, reason: &str) -> PairStatus {
        self.end_active("Pairing session cancelled");
        self.cand_host.cancel(reason);
        // A scan after the cancel starts its own accept and joins none it ended.
        lock(&self.state).connecting = None;
        self.cand_dialer.cancel(reason);
        self.status()
    }

    /// `pairAccept(opts)`: this phone read a TV's candidate QR.
    /// A second scan of the QR whose accept still connects joins that accept: a new one would end
    /// it and then find the TV's channel already open.
    pub async fn accept(&self, opts: PairAcceptOptions) -> Result<PairAcceptResult, CodedError> {
        let run = {
            let mut st = lock(&self.state);
            match &st.connecting {
                Some((uri, _, run)) if *uri == opts.uri => run.clone(),
                _ => {
                    st.accepts += 1;
                    let id = st.accepts;
                    let uri = opts.uri.clone();
                    let dialer = Arc::clone(&self.cand_dialer);
                    let weak = self.weak.clone();
                    let run = async move {
                        let done = run_detached(async move { dialer.accept(opts).await })
                            .await
                            .unwrap_or_else(stopped);
                        if let Some(pairing) = weak.upgrade() {
                            let mut st = lock(&pairing.state);
                            if st.connecting.as_ref().is_some_and(|(_, run, _)| *run == id) {
                                st.connecting = None;
                            }
                        }
                        done
                    }
                    .boxed()
                    .shared();
                    // It settles, and leaves `connecting`, even once every scan stopped waiting.
                    tokio::spawn(run.clone().map(drop));
                    st.connecting = Some((uri, id, run.clone()));
                    run
                }
            }
        };
        run.await
    }

    /// The vault locked: a TV session that no phone reached, the phone's session and the v1
    /// session end.
    pub fn on_vault_lock(&self) {
        self.cand_host.on_vault_lock();
        lock(&self.state).connecting = None;
        self.cand_dialer.on_vault_lock();
        self.end_active("Vault locked");
    }

    fn v1_pending(&self) -> bool {
        lock(&self.state)
            .active
            .as_ref()
            .is_some_and(|cur| cur.pending.is_some())
    }

    /// Approves the pending pairing request (`pairApprove`): the v1 candidate's, else the TV
    /// whose check code this phone shows.
    pub async fn approve(&self, request_id: &str) -> Result<PairApproveResult, CodedError> {
        if !self.v1_pending() && self.cand_dialer.has_accepting() {
            let dialer = Arc::clone(&self.cand_dialer);
            let request_id = request_id.to_owned();
            return run_detached(async move { dialer.approve(&request_id).await })
                .await
                .unwrap_or_else(stopped);
        }
        self.approve_v1(request_id).await.map_err(CodedError::new)
    }

    async fn approve_v1(&self, request_id: &str) -> Result<PairApproveResult, String> {
        let (
            session_id,
            mut invite_enc_key,
            inviter_name,
            candidate_pub,
            nonce_c,
            channel_writer_key_hex,
            device_name,
            sas_code,
            req_id,
        ) = {
            let st = lock(&self.state);
            let Some(cur) = st.active.as_ref() else {
                return Err("No matching pairing request waiting for approval".to_owned());
            };
            let Some(req) = cur.pending.as_ref() else {
                return Err("No matching pairing request waiting for approval".to_owned());
            };
            if !request_id.is_empty() && req.request_id != request_id {
                return Err("No matching pairing request waiting for approval".to_owned());
            }
            (
                cur.session_id,
                cur.invite_enc_key,
                cur.device_name.clone(),
                req.candidate_pub,
                req.nonce_c,
                req.channel_writer_key_hex.clone(),
                req.device_name.clone(),
                req.sas_code.clone(),
                req.request_id.clone(),
            )
        };

        if let Err(error) = self.host.mark_account_used().await {
            invite_enc_key.zeroize();
            return Err(error);
        }
        if self.host.is_vault_locked() {
            invite_enc_key.zeroize();
            return Err("Vault is locked".to_owned());
        }
        let Some(mut id_vault) = self.host.vault() else {
            invite_enc_key.zeroize();
            return Err("Vault is locked".to_owned());
        };
        let mut session_key =
            derive_pair_session_key(&invite_enc_key, &session_id, &candidate_pub, &nonce_c, None);
        invite_enc_key.zeroize();

        let primary_key = self.host.primary_key();
        let account_channel_key = if id_vault.channel_key.is_empty() {
            primary_key.clone()
        } else {
            id_vault.channel_key.clone()
        };
        let mut master_seed_hex = id_vault.master_seed_hex();
        let payload = json!({
            "masterSeed": master_seed_hex,
            "channelKey": account_channel_key,
            "accountKey": id_vault.account_key,
            "inviterName": inviter_name,
        });
        master_seed_hex.zeroize();
        id_vault.zeroize();
        let encrypted = encrypt_pair_payload(&session_key, &payload, None);
        session_key.zeroize();
        let (nonce, ciphertext) = encrypted?;

        // The request is this approve's from here, before its first wait (the app's `approve`
        // takes it before its first `await`): a cancel, a vault lock, a close or the request's
        // timer behind it no longer deny it, so the device is approved exactly when its writer
        // is granted and this approve says so.
        let Some(mut pending) = lock(&self.state).active.as_mut().and_then(|cur| {
            let matches = cur.pending.as_ref().is_some_and(|p| p.request_id == req_id);
            cur.consumed |= matches;
            matches.then(|| cur.pending.take()).flatten()
        }) else {
            return Err("No matching pairing request waiting for approval".to_owned());
        };
        pending.timer.abort();
        if self.host.channel_writable()
            && primary_key == account_channel_key
            && !channel_writer_key_hex.is_empty()
            && !channel_writer_key_hex.bytes().all(|b| b == b'0')
            && channel_writer_key_hex != primary_key
        {
            let _ = self
                .host
                .grant_writer(
                    channel_writer_key_hex,
                    "owner".to_owned(),
                    device_name.clone(),
                    true,
                )
                .await;
        }
        if let Some(reply) = pending.reply.take() {
            let _ = reply.send(PairDecision {
                approved: true,
                nonce,
                ciphertext: Bytes::from(ciphertext),
                error: String::new(),
            });
        }
        // An end that ran during the grant ended this session already; a session started since
        // is not this approve's to end.
        let still_active = lock(&self.state)
            .active
            .as_ref()
            .is_some_and(|cur| cur.session_id == session_id);
        if still_active {
            self.end_active("Pairing completed");
        }
        Ok(PairApproveResult {
            approved: true,
            linked: None,
            reason: None,
            rolled_back: None,
            device_name,
            sas_code,
            channel_key: None,
        })
    }

    /// Denies the pending pairing request (`pairDeny(requestId, reason)`); a candidate TV sees
    /// `reason`.
    pub fn deny(&self, request_id: &str, reason: &str) -> Result<PairDenyResult, CodedError> {
        if !self.v1_pending() && self.cand_dialer.has_accepting() {
            return self.cand_dialer.deny(request_id, reason);
        }
        self.deny_v1(request_id).map_err(CodedError::new)
    }

    fn deny_v1(&self, request_id: &str) -> Result<PairDenyResult, String> {
        let device_name = {
            let mut st = lock(&self.state);
            let pending = st.active.as_mut().and_then(|cur| {
                cur.pending
                    .take_if(|p| request_id.is_empty() || p.request_id == request_id)
            });
            let Some(mut pending) = pending else {
                return Err("No matching pairing request waiting for approval".to_owned());
            };
            pending.timer.abort();
            if let Some(reply) = pending.reply.take() {
                let _ = reply.send(denied_decision("Pairing denied by device owner"));
            }
            pending.device_name
        };
        self.notify();
        Ok(PairDenyResult {
            denied: true,
            device_name,
        })
    }

    /// Sets or clears the verification code of `attempt` while it runs.
    fn set_joining(&self, attempt: u64, code: Option<PairJoining>) {
        if let Some(slot) = lock(&self.state).joins.get_mut(&attempt) {
            *slot = code;
        }
    }

    /// Joins an active pairing session as the candidate device (`pairJoin`). Once the attempt
    /// holds its pair topic it runs as [`run_detached`] runs a step: a caller that goes away (an
    /// HTTP request the app's suspend cut off) does not stop it halfway, and it releases its
    /// holds when it ends, as the app's promise does.
    pub async fn join(&self, opts: PairJoinOptions) -> Result<PairJoinResult, String> {
        let Some(pairing) = self.weak.upgrade() else {
            return Err("Node closed".to_owned());
        };
        let raw_input = opts
            .uri
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or(opts.code.as_deref())
            .unwrap_or("");
        let mut invite = parse_pair_invite(raw_input)?;
        if invite.mode == "candidate" {
            invite.zeroize();
            return Err("Candidate pairing link (m=c) requires pairAccept".to_owned());
        }
        let mut keys = derive_pair_keys(&invite.invite_secret);
        let clean_dev_name = clean_name(opts.device_name.as_deref(), "New Device");
        let timeout_ms = opts.timeout_ms.filter(|&ms| ms > 0).unwrap_or(120_000);
        let apply_now = opts.apply_now.unwrap_or(true);
        let Some(net) = self.host.network() else {
            invite.zeroize();
            keys.zeroize();
            return Err("Node closed".to_owned());
        };
        // Attempts run side by side (a retry with another code while the first still looks for
        // its inviter): each holds its own LAN topic and topic session, and clears only the
        // verification code it set, or the first one's end undid the retry's.
        let attempt = {
            let mut st = lock(&self.state);
            st.join_attempts += 1;
            let attempt = st.join_attempts;
            st.joins.insert(attempt, None);
            attempt
        };
        let lan_topic_id = format!("{PAIR_JOIN_LAN_TOPIC_ID}:{attempt}");
        let topic_join = if net.private_routing() {
            None
        } else {
            net.join_lan_topic(&lan_topic_id, keys.pair_topic);
            net.join_session_topic(keys.pair_topic, true, true)
        };
        let dial = PairDial {
            target: parse_hex32(&invite.peer_key),
            lan_host: invite.lan_host.clone(),
            lan_port: invite.lan_port,
            pair_topic: keys.pair_topic,
            refresh: topic_join.as_ref().map(TopicJoin::refresher),
            lan_topic_id: lan_topic_id.clone(),
            deadline: Instant::now() + Duration::from_millis(timeout_ms),
            spec: &PAIR_SPEC,
            unreachable: PAIR_UNREACHABLE,
        };
        let run = JoinRun {
            attempt,
            net,
            invite,
            keys,
            device_name: clean_dev_name,
            apply_now,
            topic_join,
            lan_topic_id,
            dial,
        };
        run_detached(async move { pairing.run_join(run).await })
            .await
            .unwrap_or_else(|error| Err(format!("Pairing stopped: {error}")))
    }

    /// `runPairJoin` from the first dial to the release of the attempt's holds.
    async fn run_join(&self, run: JoinRun) -> Result<PairJoinResult, String> {
        let JoinRun {
            attempt,
            net,
            mut invite,
            mut keys,
            device_name: clean_dev_name,
            apply_now,
            topic_join,
            lan_topic_id,
            dial,
        } = run;
        let mut ctrl_slot: Option<Control> = None;
        let mut session_key: Option<[u8; 32]> = None;

        let result = async {
            let local_pub = net.peer_key();
            let mut skip = HashSet::new();
            // `runPairJoin`: a request whose connection closed under it (a duplicate connection
            // the swarm dropped) goes again on another connection, and without a target so does
            // one the device answered for another session.
            let (decision, nonce_c, sas_code) = loop {
                let (conn, ctrl) = open_pair_proto_channel(
                    &net,
                    || self.host.closing(),
                    || None,
                    |_| {},
                    &dial,
                    &mut skip,
                    |_| ControlHandlers::default(),
                )
                .await
                .map_err(|e| e.message)?;
                ctrl_slot = Some(ctrl.clone());
                let Some(inviter_pub) = crate::traffic::Connection::remote_public_key(&conn) else {
                    return Err("Could not identify remote peer".to_owned());
                };

                let nonce_c: [u8; 32] = rand::random();
                let mac = compute_pair_request_mac(
                    &keys.invite_auth_key,
                    &invite.session_id,
                    &local_pub,
                    &inviter_pub,
                    &nonce_c,
                    &clean_dev_name,
                );
                let sas_code = compute_pair_sas_code(
                    &keys.invite_auth_key,
                    &invite.session_id,
                    &local_pub,
                    &inviter_pub,
                    &nonce_c,
                    None,
                );
                self.set_joining(
                    attempt,
                    Some(PairJoining {
                        sas_code: sas_code.clone(),
                        device_name: clean_dev_name.clone(),
                        started_at: now_ms(),
                    }),
                );
                self.notify();

                let req = PairRequest {
                    session_id: invite.session_id,
                    nonce_c,
                    mac,
                    device_name: clean_dev_name.clone(),
                    channel_writer_key: [0u8; 32],
                    account_writer_key: [0u8; 32],
                };
                let wait = dial
                    .deadline
                    .saturating_duration_since(Instant::now())
                    .max(Duration::from_secs(1));
                let decision = match ctrl.call(0, req.into(), wait).await {
                    Ok(Body::PairDecision(decision)) => decision,
                    Ok(_) => return Err("Unexpected pairing response".to_owned()),
                    Err(error) => {
                        ctrl.close();
                        ctrl_slot = None;
                        self.set_joining(attempt, None);
                        self.notify();
                        if self.host.closing()
                            || Instant::now() >= dial.deadline
                            || !is_conn_closed_err(&error, &conn)
                        {
                            return Err(error.message);
                        }
                        skip.insert(conn.id());
                        continue;
                    }
                };
                let retry = !decision.approved
                    && invite.peer_key.is_empty()
                    && (decision.error == "Invalid pairing session"
                        || decision.error == "Pairing session expired or inactive");
                if retry && Instant::now() < dial.deadline {
                    ctrl.close();
                    ctrl_slot = None;
                    self.set_joining(attempt, None);
                    self.notify();
                    skip.insert(conn.id());
                    continue;
                }
                break (decision, nonce_c, sas_code);
            };

            if !decision.approved {
                return Err(if decision.error.is_empty() {
                    "Pairing was not approved".to_owned()
                } else {
                    decision.error
                });
            }

            let sk = derive_pair_session_key(
                &keys.invite_enc_key,
                &invite.session_id,
                &local_pub,
                &nonce_c,
                None,
            );
            session_key = Some(sk);
            let payload = decrypt_pair_payload(&sk, &decision.nonce, &decision.ciphertext)
                .ok_or_else(|| "Received invalid pairing payload".to_owned())?;
            let master_seed = if let Some(seed_hex) = payload
                .get("masterSeed")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_lowercase())
                .filter(|s| is_hex64(s))
            {
                seed_hex
            } else if let Some(mnemonic) = payload
                .get("mnemonic")
                .and_then(|v| v.as_str())
                .filter(|m| validate_mnemonic(m))
            {
                let mut seed_buf = mnemonic_to_master_seed(mnemonic)
                    .map_err(|_| "Received invalid pairing payload".to_owned())?;
                let hex = hex_encode(&seed_buf);
                seed_buf.zeroize();
                hex
            } else {
                return Err("Received invalid pairing payload".to_owned());
            };
            let channel_key = payload
                .get("channelKey")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            let account_key = payload
                .get("accountKey")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            let inviter_name = payload
                .get("inviterName")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();

            let mut derived = derive_identity_from_seed_hex(&master_seed)
                .map_err(|_| "Received invalid pairing payload".to_owned())?;
            let key_mismatch = !channel_key.is_empty() && derived.channel_key != channel_key;
            derived.zeroize();
            if key_mismatch {
                return Err("Pairing channel key mismatch".to_owned());
            }

            let mut reopen_needed = true;
            if apply_now && !self.host.is_vault_locked() {
                reopen_needed = self
                    .host
                    .claim_with_seed(master_seed.clone(), clean_dev_name.clone())
                    .await?;
                if !reopen_needed {
                    self.host
                        .open_and_claim_account(clean_dev_name.clone())
                        .await;
                }
            }

            Ok(PairJoinResult {
                paired: true,
                sas_code,
                master_seed,
                channel_key,
                account_key,
                inviter_name,
                reopen_needed,
            })
        }
        .await;

        lock(&self.state).joins.remove(&attempt);
        if let Some(ctrl) = ctrl_slot.take() {
            ctrl.close();
        }
        net.release_lan_topic(&lan_topic_id);
        if let Some(target) = dial.target {
            net.leave_peer(&lan_topic_id, &hex_encode(&target));
        }
        if let Some(join) = topic_join
            && !self.host.closing()
        {
            join.leave();
        }
        if let Some(mut sk) = session_key.take() {
            sk.zeroize();
        }
        invite.zeroize();
        keys.zeroize();
        self.notify();
        result
    }

    /// Final teardown on node close, zeroizing all active secrets.
    pub fn close(&self) {
        if let Some(unlisten) = lock(&self.conn_unlisten).take() {
            unlisten();
        }
        self.cand_host.close();
        lock(&self.state).connecting = None;
        self.cand_dialer.close();
        let served = std::mem::take(&mut lock(&self.state).served);
        drop(served);
        self.end_active("Node closed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Node as _;
    use crate::node::core::create_node;
    use protomux::{Mux, StreamInfo};

    type RecordedGrant = (String, String, String, bool);

    struct FakeHost {
        network: Arc<Network>,
        vault: Option<VaultIdentity>,
        primary_key: String,
        writable: bool,
        grants: Arc<Mutex<Vec<RecordedGrant>>>,
        /// A grant waits while a test holds this.
        hold: Arc<tokio::sync::Mutex<()>>,
    }

    impl FakeHost {
        fn new(
            network: Arc<Network>,
            primary_key: String,
            vault: Option<VaultIdentity>,
            writable: bool,
        ) -> Self {
            Self {
                network,
                vault,
                primary_key,
                writable,
                grants: Arc::new(Mutex::new(Vec::new())),
                hold: Arc::new(tokio::sync::Mutex::new(())),
            }
        }
    }

    impl PairHost for FakeHost {
        fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn closing(&self) -> bool {
            false
        }
        fn is_vault_locked(&self) -> bool {
            self.vault.is_none()
        }
        fn vault(&self) -> Option<VaultIdentity> {
            self.vault.clone()
        }
        fn primary_key(&self) -> String {
            self.primary_key.clone()
        }
        fn channel_writable(&self) -> bool {
            self.writable
        }
        fn channel_local_key(&self) -> [u8; 32] {
            [0x11; 32]
        }
        fn grant_writer(
            &self,
            writer: String,
            role: String,
            alias: String,
            indexer: bool,
        ) -> BoxFuture<'static, Result<(), String>> {
            let grants = Arc::clone(&self.grants);
            let hold = Arc::clone(&self.hold);
            Box::pin(async move {
                let _held = hold.lock().await;
                lock(&grants).push((writer, role, alias, indexer));
                Ok(())
            })
        }
        fn claim_with_seed(
            &self,
            _master_seed: String,
            _alias: String,
        ) -> BoxFuture<'static, Result<bool, String>> {
            Box::pin(async { Ok(false) })
        }
        fn open_and_claim_account(&self, _alias: String) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
        fn is_guest(&self) -> bool {
            false
        }
        fn begin_seed_switch(&self) -> BoxFuture<'static, Result<SeedSwitchTx, String>> {
            Box::pin(async { Err("not supported by FakeHost".to_owned()) })
        }
        fn switch_master_seed(
            &self,
            _token: u64,
            _seed_hex: String,
        ) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Err("not supported by FakeHost".to_owned()) })
        }
        fn rollback_seed_switch(
            &self,
            _tx: SeedSwitchTx,
        ) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn commit_seed_switch(&self, _tx: SeedSwitchTx) -> Result<(), String> {
            Ok(())
        }
        fn open_account_join(
            &self,
            _token: u64,
        ) -> BoxFuture<'static, Result<Option<String>, String>> {
            Box::pin(async { Ok(None) })
        }
        fn network(&self) -> Option<Arc<Network>> {
            Some(Arc::clone(&self.network))
        }
        fn update(&self) {}
    }

    /// A pairing channel from `peer` over an in-memory connection, as a request's connection and
    /// channel; the remote half that keeps it open comes with it.
    async fn request_channel(peer: [u8; 32]) -> (ConnectionHandle, Control, (Mux, ServeHandle)) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let local = Mux::new(
            ar,
            aw,
            StreamInfo {
                is_initiator: true,
                ..StreamInfo::default()
            },
        );
        let remote = Mux::new(br, bw, StreamInfo::default());
        let served = serve_channel(&remote, &PAIR_SPEC, ControlHandlers::default());
        let control = crate::control_channel::open_channel(
            &local,
            &PAIR_SPEC,
            ControlHandlers::default(),
            Duration::from_secs(5),
        )
        .await
        .expect("pairing channel");
        (
            ConnectionHandle::for_test(peer, local, false, Vec::new()),
            control,
            (remote, served),
        )
    }

    #[tokio::test]
    async fn pair_start_allows_unlocked_vault_on_foreign_channel_and_rejects_locked() {
        let dir_owner = tempfile::tempdir().unwrap();
        let owner = create_node(json!({
            "storage": dir_owner.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .unwrap();
        let owner_channel = owner.status().await.channel;

        // Owner node can start pairing.
        let started = owner
            .pair_start(PairStartOptions {
                device_name: Some("Owner Relay".to_owned()),
                ..Default::default()
            })
            .await
            .expect("owner node can pairStart");
        assert!(started.active);
        owner.pair_cancel("cancelled").await;

        // Device following a read-only foreign channel with an unlocked vault can still
        // start pairing to link another device onto its own account vault (Keet model).
        let dir_ro = tempfile::tempdir().unwrap();
        let follower = create_node(json!({
            "storage": dir_ro.path(),
            "tracker": owner_channel,
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .unwrap();
        assert!(!follower.status().await.writable);
        let follower_started = follower
            .pair_start(PairStartOptions {
                device_name: Some("Follower Device".to_owned()),
                ..Default::default()
            })
            .await
            .expect("unlocked device following a foreign channel can pairStart");
        assert!(follower_started.active);
        follower.pair_cancel("cancelled").await;

        // Missing or locked vault must still be refused.
        let host_locked = Arc::new(FakeHost::new(
            owner.net().clone(),
            owner_channel.clone(),
            None,
            false,
        ));
        let pairing_locked = DevicePairing::create(host_locked);
        let err = pairing_locked
            .start(PairStartOptions::default())
            .expect_err("missing/locked vault must not start pairing");
        assert_eq!(err, "Unlock your vault before adding a device");
        pairing_locked.close();

        // Owner whose vault matches primary_key can still pairStart even when !channel_writable.
        let vault = derive_identity_from_seed_hex(&"42".repeat(32)).unwrap();
        let host = Arc::new(FakeHost::new(
            owner.net().clone(),
            vault.channel_key.clone(),
            Some(vault),
            false,
        ));
        let pairing = DevicePairing::create(host);
        let st = pairing
            .start(PairStartOptions::default())
            .expect("vault owner matching primary channel can pairStart");
        assert!(st.active);
        pairing.close();

        follower.close().await.unwrap();
        owner.close().await.unwrap();
    }

    /// A `pairJoin` or a `pairAccept` that fails beside another one still looking for its device
    /// releases only its own LAN topic hold. Both held one id, so the first to end released the
    /// other's, and the LAN no longer found that one's device.
    #[tokio::test]
    async fn a_failed_dial_keeps_the_lan_topic_of_the_dial_beside_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .expect("create_node");
        let net = node.net();
        let vault = derive_identity_from_seed_hex(&"77".repeat(32)).expect("derive vault");
        let host = Arc::new(FakeHost::new(
            Arc::clone(&net),
            vault.channel_key.clone(),
            Some(vault),
            true,
        ));
        let pairing = DevicePairing::create(host);
        // A device that is nowhere: a dial to it waits until its timeout.
        let nowhere = "ab".repeat(32);

        let waiting = crate::pairing::create_pair_invite(None, None, &nowhere, "", 0);
        let waiting_topic = derive_pair_keys(&waiting.invite_secret).pair_topic;
        let mut joining = std::pin::pin!(pairing.join(PairJoinOptions {
            uri: Some(waiting.uri.clone()),
            timeout_ms: Some(60_000),
            ..PairJoinOptions::default()
        }));
        assert!(futures_util::poll!(&mut joining).is_pending());
        assert!(net.lan_holds(waiting_topic));
        let failing = crate::pairing::create_pair_invite(None, None, &nowhere, "", 0);
        let failed = pairing
            .join(PairJoinOptions {
                uri: Some(failing.uri.clone()),
                timeout_ms: Some(200),
                ..PairJoinOptions::default()
            })
            .await;
        assert!(failed.is_err(), "{failed:?}");
        assert!(
            net.lan_holds(waiting_topic),
            "the failed join released the LAN topic of the join beside it"
        );

        let accept = |uri: String, timeout_ms: u64| PairAcceptOptions {
            uri,
            phone_name: "Phone".to_owned(),
            device_name: String::new(),
            timeout_ms: Some(timeout_ms),
        };
        let tv = crate::pairing::create_pair_candidate_invite(None, None, &nowhere, "", 0)
            .expect("TV invite");
        let tv_topic = crate::pairing::derive_pair_candidate_keys(&tv.candidate_secret).pair_topic;
        let mut accepting = std::pin::pin!(
            pairing
                .cand_dialer
                .accept(accept(tv.qr_payload.clone(), 60_000))
        );
        assert!(futures_util::poll!(&mut accepting).is_pending());
        assert!(net.lan_holds(tv_topic));
        let other = crate::pairing::create_pair_candidate_invite(None, None, &nowhere, "", 0)
            .expect("TV invite");
        let failed = pairing
            .cand_dialer
            .accept(accept(other.qr_payload.clone(), 200))
            .await;
        assert!(failed.is_err(), "{failed:?}");
        assert!(
            net.lan_holds(tv_topic),
            "the failed accept released the LAN topic of the accept beside it"
        );

        pairing.close();
        node.close().await.expect("close node");
    }

    #[tokio::test]
    async fn pair_status_exposes_lowercase_peer_key_and_zero_channel_writer_key() {
        let dir = tempfile::tempdir().unwrap();
        let node = create_node(json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .unwrap();
        let vault = derive_identity_from_seed_hex(&"77".repeat(32)).unwrap();
        let host = Arc::new(FakeHost::new(
            node.net().clone(),
            vault.channel_key.clone(),
            Some(vault),
            true,
        ));
        let pairing = DevicePairing::create(host);
        pairing
            .start(PairStartOptions::default())
            .expect("start pairing");

        let candidate_pub = [0xABu8; 32];
        let zero_writer = "00".repeat(32);
        let (conn, control, _link) = request_channel(candidate_pub).await;
        {
            let mut st = lock(&pairing.state);
            let cur = st.active.as_mut().expect("active session");
            let (tx, _rx) = oneshot::channel();
            cur.pending = Some(PendingRequest {
                request_id: "req-test-1".to_owned(),
                device_name: "Cross-Channel Phone".to_owned(),
                sas_code: "0420".to_owned(),
                conn,
                control,
                candidate_pub,
                nonce_c: [0x22; 32],
                channel_writer_key_hex: zero_writer.clone(),
                reply: Some(tx),
                timer: tokio::spawn(async {}),
            });
        }

        let status = pairing.status();
        let pending = status.pending_request.as_ref().expect("pending request");
        assert_eq!(pending.peer_key, "ab".repeat(32));
        assert_eq!(pending.channel_writer_key, zero_writer);

        let serialized = serde_json::to_value(&status).unwrap();
        assert_eq!(serialized["pendingRequest"]["peerKey"], "ab".repeat(32));
        assert_eq!(
            serialized["pendingRequest"]["channelWriterKey"],
            zero_writer
        );

        pairing.close();
        node.close().await.unwrap();
    }

    #[tokio::test]
    async fn pair_approve_grants_new_device_as_owner_with_indexer_true() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .expect("create_node");
        let vault = derive_identity_from_seed_hex(&"88".repeat(32)).expect("derive vault");
        let host = Arc::new(FakeHost::new(
            node.net().clone(),
            vault.channel_key.clone(),
            Some(vault),
            true,
        ));
        let grants = Arc::clone(&host.grants);
        let pairing = DevicePairing::create(host);
        pairing
            .start(PairStartOptions::default())
            .expect("start pairing");

        let candidate_writer = "cc".repeat(32);
        let (tx, rx) = oneshot::channel();
        let (conn, control, _link) = request_channel([0xCDu8; 32]).await;
        {
            let mut st = lock(&pairing.state);
            let cur = st.active.as_mut().expect("active session");
            cur.pending = Some(PendingRequest {
                request_id: "req-approve-indexer".to_owned(),
                device_name: "Paired Phone".to_owned(),
                sas_code: "1337".to_owned(),
                conn,
                control,
                candidate_pub: [0xCDu8; 32],
                nonce_c: [0x33; 32],
                channel_writer_key_hex: candidate_writer.clone(),
                reply: Some(tx),
                timer: tokio::spawn(async {}),
            });
        }

        let res = pairing
            .approve("req-approve-indexer")
            .await
            .expect("approve succeeds");
        assert!(res.approved);
        assert_eq!(res.device_name, "Paired Phone");
        assert_eq!(res.sas_code, "1337");

        let decision = rx.await.expect("decision delivered");
        assert!(decision.approved);

        let recorded = lock(&grants).clone();
        assert_eq!(
            recorded,
            vec![(
                candidate_writer,
                "owner".to_owned(),
                "Paired Phone".to_owned(),
                true,
            )]
        );

        pairing.close();
        node.close().await.expect("close node");
    }

    /// A single-use invite takes no second request while its approve grants the first: the
    /// second device is refused at once and never waits on the used invite.
    #[tokio::test]
    async fn a_single_use_invite_takes_no_second_request_while_its_approve_grants_the_first() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        }))
        .await
        .expect("create_node");
        let vault = derive_identity_from_seed_hex(&"88".repeat(32)).expect("derive vault");
        let host = Arc::new(FakeHost::new(
            node.net().clone(),
            vault.channel_key.clone(),
            Some(vault),
            true,
        ));
        let held = Arc::clone(&host.hold).lock_owned().await;
        let pairing = DevicePairing::create(host);
        pairing
            .start(PairStartOptions::default())
            .expect("start pairing");

        let (tx, _rx) = oneshot::channel();
        let (conn, control, _link) = request_channel([0xCDu8; 32]).await;
        let (session_id, auth_key) = {
            let mut st = lock(&pairing.state);
            let cur = st.active.as_mut().expect("active session");
            cur.pending = Some(PendingRequest {
                request_id: "req-first".to_owned(),
                device_name: "Paired Phone".to_owned(),
                sas_code: "1337".to_owned(),
                conn,
                control,
                candidate_pub: [0xCDu8; 32],
                nonce_c: [0x33; 32],
                channel_writer_key_hex: "cc".repeat(32),
                reply: Some(tx),
                timer: tokio::spawn(async {}),
            });
            (cur.session_id, cur.invite_auth_key)
        };
        let approving = tokio::spawn({
            let pairing = Arc::clone(&pairing);
            async move { pairing.approve("req-first").await }
        });
        let granting = tokio::time::timeout(Duration::from_secs(5), async {
            while lock(&pairing.state)
                .active
                .as_ref()
                .is_some_and(|cur| cur.pending.is_some())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(granting.is_ok(), "the approve takes the first request");

        let (conn, control, _link) = request_channel([0xEFu8; 32]).await;
        let nonce_c = [0x44; 32];
        let req = PairRequest {
            session_id,
            nonce_c,
            mac: compute_pair_request_mac(
                &auth_key,
                &session_id,
                &[0xEFu8; 32],
                &node.net().peer_key(),
                &nonce_c,
                "Second Phone",
            ),
            device_name: "Second Phone".to_owned(),
            channel_writer_key: [0xEE; 32],
            account_writer_key: [0; 32],
        };
        let second = tokio::time::timeout(
            Duration::from_secs(2),
            pairing.handle_pair_request(&conn, control, req),
        )
        .await;
        assert!(
            second.is_ok_and(|reply| reply.is_ok_and(|decision| !decision.approved)),
            "the used invite refuses the second device at once"
        );

        drop(held);
        let first = approving.await.expect("approve task");
        assert!(first.is_ok_and(|res| res.approved));
        pairing.close();
        node.close().await.expect("close node");
    }
}
