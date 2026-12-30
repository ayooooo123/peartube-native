//! The TV half of QR-only `peartube/pair-candidate/v1` (`src/node/pair-candidate-host.js`).
//!
//! The TV shows a QR pinned to its own Noise key with a 256-bit secret, takes at most one valid
//! phone `offer` per session, and runs the commit-reveal: `offer` with H(nonceO), an `ack` with
//! a fresh nonceC, `reveal` with nonceO, then the 4-digit check code. On the phone's approval it
//! switches to the delivered seed and checks it, rolling the switch back when a check fails.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde_json::json;
use tokio::task::JoinHandle;
use zeroize::Zeroize;

use super::api::CodedError;
use super::network::{ConnectionHandle, TopicJoin};
use super::pair_transport::{
    DeliverKeys, DeliveredVault, PAIR_CANDIDATE_SPEC, decrypt_and_validate_deliver,
    verify_switched_identity,
};
use super::pairing::{
    PairHooks, PairHost, PairPhoneConnected, PairStartOptions, SeedSwitchTx, VerifyLink, ct_eq,
    lock, now_ms,
};
use crate::control_channel::{
    Control, ControlHandlers, EventHandler, OpenHandler, RequestHandler, ServeHandle, serve_channel,
};
use crate::control_protocol::Body;
use crate::pairing::{
    PAIR_CANDIDATE_MAX_NAME_BYTES, PAIR_CANDIDATE_MAX_VALID_OFFERS,
    PAIR_CANDIDATE_REVEAL_TIMEOUT_MS, PAIR_DEFAULT_TTL_MS, PairCandidateAck, PairKeys,
    cap_pair_candidate_reason, cap_utf8_bytes, compute_pair_candidate_ack_mac,
    compute_pair_candidate_offer_mac, compute_pair_nonce_commit, compute_pair_sas_code,
    create_pair_candidate_invite, derive_pair_candidate_keys, pair_candidate_ciphertext_fits,
    pair_candidate_phone_name_fits,
};
use crate::protocol::{clean_name, hex_encode};
use crate::traffic::Connection as _;
use crate::wire::peartube::{
    PairCandidateDeliver, PairCandidateOffer, PairCandidateOfferAck, PairCandidateResult,
    PairCandidateReveal, PairCandidateRevealAck,
};

const HOST_LAN_TOPIC_ID: &str = "pair-cand:host";
const MAX_BAD_MACS: u32 = 5;
/// The `result` event's op in `PAIR_CANDIDATE`.
pub(super) const OP_RESULT: u64 = 3;

fn reject_offer(error: &str) -> PairCandidateOfferAck {
    PairCandidateOfferAck {
        accepted: false,
        nonce_c: [0; 32],
        mac: [0; 32],
        device_name: String::new(),
        error: cap_pair_candidate_reason(error),
    }
}

fn reveal_ack(error: &str) -> PairCandidateRevealAck {
    PairCandidateRevealAck {
        ok: error.is_empty(),
        error: error.to_owned(),
    }
}

fn deliver_result(linked: bool, reason: &str, rolled_back: bool) -> PairCandidateResult {
    PairCandidateResult {
        linked,
        reason: reason.to_owned(),
        rolled_back,
    }
}

/// A failed seed switch is `vault_locked` when the vault locked under it, else `switch_failed`.
fn switch_reason(message: &str) -> &'static str {
    if message.to_lowercase().contains("locked") {
        "vault_locked"
    } else {
        "switch_failed"
    }
}

/// The phone that made the session's one valid offer.
struct HostPeer {
    conn_id: u64,
    control: Control,
    owner_pub: [u8; 32],
    nonce_o_commit: [u8; 32],
    nonce_o: Option<[u8; 32]>,
    nonce_c: [u8; 32],
    revealed: bool,
    reveal_timer: Option<JoinHandle<()>>,
    phone_name: String,
}

impl Drop for HostPeer {
    fn drop(&mut self) {
        if let Some(timer) = self.reveal_timer.take() {
            timer.abort();
        }
        self.nonce_o_commit.zeroize();
        if let Some(nonce_o) = self.nonce_o.as_mut() {
            nonce_o.zeroize();
        }
        self.nonce_c.zeroize();
    }
}

struct HostSession {
    generation: u64,
    session_id: [u8; 16],
    session_id_hex: String,
    candidate_secret: [u8; 32],
    keys: PairKeys,
    /// The pair topic's join on the swarm that routes this node, when the session joined one.
    join: Option<TopicJoin>,
    qr_payload: String,
    expires_at: u64,
    reveal_timeout_ms: u64,
    device_name: String,
    verify_link: Option<VerifyLink>,
    state: &'static str,
    phone_connected: Option<PairPhoneConnected>,
    sas_code: String,
    valid_offers: u32,
    bad_macs: u32,
    delivering: bool,
    /// Point of no return set under `self.state` right before `commit_seed_switch`, making final
    /// commit strictly mutually exclusive with `cancel()` and replacement `start()`.
    committing: bool,
    timer: Option<JoinHandle<()>>,
    peer: Option<HostPeer>,
}

impl Drop for HostSession {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        self.candidate_secret.zeroize();
        self.keys.zeroize();
    }
}

#[derive(Default)]
struct HostState {
    active: Option<HostSession>,
    /// Connection id to (serial, handle): the serial keeps a late close from dropping a newer
    /// handle on the same connection.
    served: HashMap<u64, (u64, ServeHandle)>,
    next_generation: u64,
    next_serial: u64,
}

/// `endActive`'s options.
struct End {
    close_peer: bool,
    emit_failed: bool,
    step: &'static str,
    rolled_back: bool,
}

/// The TV side's part of `pairStatus()` while a candidate session runs.
pub(super) struct HostStatus {
    pub session_id: String,
    pub qr_payload: String,
    pub expires_at: u64,
    pub state: &'static str,
    pub phone_connected: Option<PairPhoneConnected>,
    pub sas_code: String,
}

/// What `deliver` does once its checks ran under the lock.
enum DeliverGate {
    Reply(PairCandidateResult),
    Fail(u64, &'static str, &'static str),
    Switch(Box<DeliverJob>),
}

struct DeliverJob {
    generation: u64,
    session_id_hex: String,
    verify_link: Option<VerifyLink>,
    info: DeliveredVault,
}

/// `createCandidateHost`.
pub(super) struct CandidateHost {
    weak: Weak<CandidateHost>,
    ctx: Arc<dyn PairHost>,
    hooks: PairHooks,
    state: Mutex<HostState>,
    /// Serializes candidate seed switches from `begin_seed_switch` through commit/rollback so a
    /// replacement QR attempt never overlaps or snapshots an unverified provisional session.
    switch_lock: tokio::sync::Mutex<()>,
    peer_closes: tokio::sync::watch::Sender<u64>,
}

impl CandidateHost {
    pub(super) fn create(ctx: Arc<dyn PairHost>, hooks: PairHooks) -> Arc<Self> {
        let (peer_closes, _) = tokio::sync::watch::channel(0u64);
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            ctx,
            hooks,
            state: Mutex::new(HostState::default()),
            switch_lock: tokio::sync::Mutex::new(()),
            peer_closes,
        })
    }

    /// Fires strictly after each peer control-channel close callback finishes running.
    pub(super) fn on_peer_close_signal(&self) -> tokio::sync::watch::Receiver<u64> {
        self.peer_closes.subscribe()
    }

    /// `start({ ttlMs, revealTimeoutMs, deviceName, verifyLink })`: a new QR session; it ends
    /// the one before.
    pub(super) fn start(&self, opts: &PairStartOptions) -> Result<(), CodedError> {
        if self.ctx.is_vault_locked() {
            return Err(CodedError::vault_locked());
        }
        if lock(&self.state)
            .active
            .as_ref()
            .is_some_and(|cur| cur.committing)
        {
            return Err(CodedError::new("pair_committing"));
        }
        self.end_active_if(
            |cur| !cur.committing,
            "replaced",
            End {
                close_peer: true,
                emit_failed: false,
                step: "cancelled",
                rolled_back: false,
            },
        );
        let bounded_ttl = opts
            .ttl_ms
            .filter(|&ms| ms > 0)
            .unwrap_or(PAIR_DEFAULT_TTL_MS)
            .clamp(1_000, 15 * 60_000);
        let reveal_timeout_ms = opts
            .reveal_timeout_ms
            .filter(|&ms| ms > 0)
            .unwrap_or(PAIR_CANDIDATE_REVEAL_TIMEOUT_MS)
            .clamp(100, 120_000);
        let net = self
            .ctx
            .network()
            .ok_or_else(|| CodedError::new("Node closed"))?;
        let lan = net.lan_endpoint();
        let mut invite = create_pair_candidate_invite(
            None,
            None,
            &hex_encode(&net.peer_key()),
            lan.as_ref().map_or("", |ep| ep.host.as_str()),
            lan.as_ref().map_or(0, |ep| ep.port),
        )?;
        let keys = derive_pair_candidate_keys(&invite.candidate_secret);
        let expires_at = now_ms() + bounded_ttl;
        let join = net.join_session_topic(keys.pair_topic, true, false);
        net.join_lan_topic(HOST_LAN_TOPIC_ID, keys.pair_topic);
        let mut st = lock(&self.state);
        if st.active.as_ref().is_some_and(|cur| cur.committing) {
            drop(st);
            if let Some(join) = join {
                join.leave();
            }
            invite.zeroize();
            return Err(CodedError::new("pair_committing"));
        }
        st.next_generation += 1;
        let generation = st.next_generation;
        let weak = self.weak.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(bounded_ttl)).await;
            if let Some(host) = weak.upgrade() {
                host.fail_if(generation, |cur| !cur.delivering, "expired", "timeout");
            }
        });
        st.active = Some(HostSession {
            generation,
            session_id: invite.session_id,
            session_id_hex: std::mem::take(&mut invite.session_id_hex),
            candidate_secret: invite.candidate_secret,
            keys,
            join,
            qr_payload: std::mem::take(&mut invite.qr_payload),
            expires_at,
            reveal_timeout_ms,
            device_name: cap_utf8_bytes(
                &clean_name(opts.device_name.as_deref(), "PearTube TV"),
                PAIR_CANDIDATE_MAX_NAME_BYTES,
            ),
            verify_link: opts.verify_link.clone(),
            state: "waiting",
            phone_connected: None,
            sas_code: String::new(),
            valid_offers: 0,
            bad_macs: 0,
            delivering: false,
            committing: false,
            timer: Some(timer),
            peer: None,
        });
        invite.zeroize();
        for conn in net.connections() {
            self.serve_locked(&mut st, &conn);
        }
        drop(st);
        self.hooks.notify();
        Ok(())
    }

    pub(super) fn status(&self) -> Option<HostStatus> {
        let st = lock(&self.state);
        let cur = st.active.as_ref()?;
        Some(HostStatus {
            session_id: cur.session_id_hex.clone(),
            qr_payload: cur.qr_payload.clone(),
            expires_at: cur.expires_at,
            state: cur.state,
            phone_connected: cur.phone_connected.clone(),
            sas_code: cur.sas_code.clone(),
        })
    }

    /// `cancel(reason)`: ends the session and tells the phone unless commit has already won.
    pub(super) fn cancel(&self, reason: &str) {
        self.end_active_if(
            |cur| !cur.committing,
            reason,
            End {
                close_peer: true,
                emit_failed: true,
                step: "cancelled",
                rolled_back: false,
            },
        );
    }

    /// The vault locked: a session that no phone has reached yet ends.
    pub(super) fn on_vault_lock(&self) {
        let waiting = lock(&self.state)
            .active
            .as_ref()
            .filter(|cur| cur.peer.is_none() && !cur.committing)
            .map(|cur| cur.generation);
        if let Some(generation) = waiting {
            self.fail_active(generation, "vault_locked", "vault", true, false);
        }
    }

    pub(super) fn close(&self) {
        self.end_active(
            None,
            "node_closed",
            End {
                close_peer: true,
                emit_failed: false,
                step: "cancelled",
                rolled_back: false,
            },
        );
    }

    /// `serveCandidateOnConn`: answers the protocol on `conn` while a session runs.
    pub(super) fn serve_on_conn(&self, conn: &ConnectionHandle) {
        let mut st = lock(&self.state);
        self.serve_locked(&mut st, conn);
    }

    fn serve_locked(&self, st: &mut HostState, conn: &ConnectionHandle) {
        let conn_id = conn.id();
        if st.active.is_none() || conn.destroyed() || st.served.contains_key(&conn_id) {
            return;
        }
        st.next_serial += 1;
        let serial = st.next_serial;
        let handle = serve_channel(conn.mux(), &PAIR_CANDIDATE_SPEC, self.handlers(conn));
        st.served.insert(conn_id, (serial, handle));
        let weak = self.weak.clone();
        let mux = conn.mux().clone();
        tokio::spawn(async move {
            mux.closed().await;
            let Some(host) = weak.upgrade() else {
                return;
            };
            let mut st = lock(&host.state);
            let gone = st
                .served
                .get(&conn_id)
                .is_some_and(|(kept, _)| *kept == serial)
                .then(|| st.served.remove(&conn_id))
                .flatten();
            drop(st);
            drop(gone);
        });
    }

    fn handlers(&self, conn: &ConnectionHandle) -> ControlHandlers {
        let conn_id = conn.id();
        let remote = crate::traffic::Connection::remote_public_key(conn);
        let on_request: RequestHandler = {
            let weak = self.weak.clone();
            Arc::new(move |_op, body, control: Control| {
                let weak = weak.clone();
                Box::pin(async move {
                    let Some(host) = weak.upgrade() else {
                        return Err("Node closed".to_owned());
                    };
                    match body {
                        Body::PairCandidateOffer(req) => {
                            Ok(host.handle_offer(conn_id, remote, req, control).into())
                        }
                        Body::PairCandidateReveal(req) => {
                            Ok(host.handle_reveal(conn_id, req).into())
                        }
                        Body::PairCandidateDeliver(req) => {
                            Ok(host.handle_deliver(conn_id, req).await.into())
                        }
                        _ => Err("Unknown pairing op".to_owned()),
                    }
                })
            })
        };
        let on_event: EventHandler = {
            let weak = self.weak.clone();
            Arc::new(move |_op, body, control: Control| {
                if let (Some(host), Body::PairCandidateResult(res)) = (weak.upgrade(), body) {
                    host.on_remote_result(control.id(), res);
                }
            })
        };
        let on_close: OpenHandler = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(host) = weak.upgrade() {
                    host.on_peer_close(control.id());
                }
            })
        };
        ControlHandlers {
            handled: 0b1111,
            on_request: Some(on_request),
            on_event: Some(on_event),
            on_open: None,
            on_close: Some(on_close),
        }
    }

    /// The generation of the running session when `channel` is the one its phone's offer came
    /// on and no deliver runs. A deliver in flight ignores the phone's close and `result` (it
    /// ends the session itself); another channel's, even on the same connection, is not the
    /// phone's.
    fn idle_peer_session(&self, channel: u64) -> Option<u64> {
        lock(&self.state)
            .active
            .as_ref()
            .filter(|cur| {
                !cur.delivering && cur.peer.as_ref().is_some_and(|p| p.control.id() == channel)
            })
            .map(|cur| cur.generation)
    }

    fn on_peer_close(&self, channel: u64) {
        if let Some(generation) = self.idle_peer_session(channel) {
            self.fail_active(generation, "disconnected", "connection", false, false);
        }
        self.peer_closes.send_modify(|n| *n = n.wrapping_add(1));
    }

    fn on_remote_result(&self, channel: u64, res: PairCandidateResult) {
        let Some(generation) = self.idle_peer_session(channel) else {
            return;
        };
        let reason = if res.reason.is_empty() {
            "denied"
        } else {
            res.reason.as_str()
        };
        let reason = cap_pair_candidate_reason(reason);
        self.fail_active(generation, &reason, "approval", false, res.rolled_back);
    }

    fn handle_offer(
        &self,
        conn_id: u64,
        remote: Option<[u8; 32]>,
        req: PairCandidateOffer,
        control: Control,
    ) -> PairCandidateOfferAck {
        let Some(net) = self.ctx.network() else {
            return reject_offer("node_closed");
        };
        let local_pub = net.peer_key();
        let (ack, event) = {
            let mut st = lock(&self.state);
            let Some(cur) = st.active.as_mut().filter(|cur| now_ms() <= cur.expires_at) else {
                return reject_offer("expired");
            };
            let generation = cur.generation;
            if self.ctx.is_vault_locked() {
                drop(st);
                self.fail_active(generation, "vault_locked", "vault", false, false);
                return reject_offer("vault_locked");
            }
            if !pair_candidate_phone_name_fits(&req.phone_name) {
                return reject_offer("name_too_long");
            }
            let Some(owner_pub) = remote.filter(|key| ct_eq(&req.owner_pub, key)) else {
                return reject_offer("invalid_peer");
            };
            if !ct_eq(&req.session_id, &cur.session_id) {
                return reject_offer("invalid_session");
            }
            let phone_name = cap_utf8_bytes(
                &clean_name(Some(&req.phone_name), "PearTube Phone"),
                PAIR_CANDIDATE_MAX_NAME_BYTES,
            );
            let expected_mac = compute_pair_candidate_offer_mac(
                &cur.keys.invite_auth_key,
                &cur.session_id,
                &owner_pub,
                &local_pub,
                &req.nonce_o_commit,
                &phone_name,
            );
            if !ct_eq(&expected_mac, &req.mac) {
                cur.bad_macs += 1;
                if cur.bad_macs >= MAX_BAD_MACS {
                    drop(st);
                    self.fail_active(generation, "auth_failed", "offer", false, false);
                }
                return reject_offer("auth_failed");
            }
            // At most one valid offer per session, from any phone: a second one ends the
            // session, so nobody can grind nonceC or the check code online.
            if cur.valid_offers >= PAIR_CANDIDATE_MAX_VALID_OFFERS {
                drop(st);
                self.fail_active(generation, "offer_limit_exceeded", "offer", true, false);
                return reject_offer("offer_limit_exceeded");
            }
            cur.valid_offers += 1;
            let nonce_c: [u8; 32] = rand::random();
            let mac = compute_pair_candidate_ack_mac(
                &cur.keys.invite_auth_key,
                &PairCandidateAck {
                    session_id: &cur.session_id,
                    candidate_pub: &local_pub,
                    owner_pub: &owner_pub,
                    nonce_o_commit: &req.nonce_o_commit,
                    nonce_c: &nonce_c,
                    device_name: &cur.device_name,
                },
            );
            let weak = self.weak.clone();
            let reveal_ms = cur.reveal_timeout_ms;
            let reveal_timer = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(reveal_ms)).await;
                if let Some(host) = weak.upgrade() {
                    host.on_reveal_timeout(generation);
                }
            });
            cur.peer = Some(HostPeer {
                conn_id,
                control,
                owner_pub,
                nonce_o_commit: req.nonce_o_commit,
                nonce_o: None,
                nonce_c,
                revealed: false,
                reveal_timer: Some(reveal_timer),
                phone_name: phone_name.clone(),
            });
            cur.state = "offered";
            cur.sas_code.clear();
            let owner_pub_hex = hex_encode(&owner_pub);
            cur.phone_connected = Some(PairPhoneConnected {
                phone_name: phone_name.clone(),
                owner_pub: owner_pub_hex.clone(),
            });
            let event = json!({
                "type": "phoneConnected",
                "sessionId": cur.session_id_hex,
                "phoneName": phone_name,
                "ownerPub": owner_pub_hex,
            });
            let ack = PairCandidateOfferAck {
                accepted: true,
                nonce_c,
                mac,
                device_name: cur.device_name.clone(),
                error: String::new(),
            };
            (ack, event)
        };
        self.hooks.emit(event);
        self.hooks.notify();
        ack
    }

    fn on_reveal_timeout(&self, generation: u64) {
        self.fail_if(
            generation,
            |cur| cur.peer.as_ref().is_some_and(|peer| !peer.revealed),
            "reveal_timeout",
            "reveal",
        );
    }

    fn handle_reveal(&self, conn_id: u64, req: PairCandidateReveal) -> PairCandidateRevealAck {
        let Some(net) = self.ctx.network() else {
            return reveal_ack("node_closed");
        };
        let local_pub = net.peer_key();
        let event = {
            let mut st = lock(&self.state);
            let Some(cur) = st.active.as_mut().filter(|cur| now_ms() <= cur.expires_at) else {
                return reveal_ack("invalid_session");
            };
            let generation = cur.generation;
            let Some(peer) = cur
                .peer
                .as_mut()
                .filter(|peer| peer.conn_id == conn_id && !peer.revealed)
            else {
                return reveal_ack("invalid_session");
            };
            if !ct_eq(&req.session_id, &cur.session_id) {
                return reveal_ack("invalid_session");
            }
            if let Some(timer) = peer.reveal_timer.take() {
                timer.abort();
            }
            if self.ctx.is_vault_locked() {
                drop(st);
                self.fail_active(generation, "vault_locked", "vault", false, false);
                return reveal_ack("vault_locked");
            }
            if !ct_eq(
                &compute_pair_nonce_commit(&req.nonce_o),
                &peer.nonce_o_commit,
            ) {
                drop(st);
                self.fail_active(generation, "commit_mismatch", "reveal", false, false);
                return reveal_ack("commit_mismatch");
            }
            peer.nonce_o = Some(req.nonce_o);
            peer.revealed = true;
            let sas_code = compute_pair_sas_code(
                &cur.keys.invite_auth_key,
                &cur.session_id,
                &local_pub,
                &peer.owner_pub,
                &peer.nonce_c,
                Some(&req.nonce_o),
            );
            let phone_name = peer.phone_name.clone();
            cur.state = "sas";
            cur.sas_code.clone_from(&sas_code);
            json!({
                "type": "sas",
                "sessionId": cur.session_id_hex,
                "code": sas_code,
                "phoneName": phone_name,
            })
        };
        self.hooks.emit(event);
        self.hooks.notify();
        reveal_ack("")
    }

    /// The checks of `deliver` up to the seed switch, all under one lock so that nothing ends
    /// the session between them.
    fn gate_deliver(&self, conn_id: u64, req: &PairCandidateDeliver) -> DeliverGate {
        let Some(net) = self.ctx.network() else {
            return DeliverGate::Reply(deliver_result(false, "node_closed", false));
        };
        let local_pub = net.peer_key();
        let mut st = lock(&self.state);
        let Some(cur) = st.active.as_mut() else {
            return DeliverGate::Reply(deliver_result(false, "invalid_session", false));
        };
        let generation = cur.generation;
        let Some(peer) = cur.peer.as_ref().filter(|peer| peer.conn_id == conn_id) else {
            return DeliverGate::Reply(deliver_result(false, "invalid_session", false));
        };
        if now_ms() > cur.expires_at || !ct_eq(&req.session_id, &cur.session_id) {
            return DeliverGate::Reply(deliver_result(false, "invalid_session", false));
        }
        let Some(nonce_o) = peer.nonce_o.as_ref().filter(|_| peer.revealed) else {
            return DeliverGate::Reply(deliver_result(false, "not_revealed", false));
        };
        if cur.delivering {
            return DeliverGate::Reply(deliver_result(false, "already_delivering", false));
        }
        if !pair_candidate_ciphertext_fits(&req.ciphertext) {
            return DeliverGate::Fail(generation, "ciphertext_too_large", "decrypt");
        }
        if self.ctx.is_vault_locked() {
            return DeliverGate::Fail(generation, "vault_locked", "vault");
        }
        let keys = DeliverKeys {
            invite_enc_key: &cur.keys.invite_enc_key,
            session_id: &cur.session_id,
            candidate_pub: &local_pub,
            nonce_c: &peer.nonce_c,
            nonce_o,
        };
        let info = match decrypt_and_validate_deliver(
            &keys,
            &peer.phone_name,
            &req.nonce,
            &req.ciphertext,
        ) {
            Ok(info) => info,
            Err(refusal) => return DeliverGate::Fail(generation, refusal.reason, refusal.step),
        };
        if self.ctx.is_vault_locked() {
            return DeliverGate::Fail(generation, "vault_locked", "vault");
        }
        cur.delivering = true;
        if let Some(timer) = cur.timer.take() {
            timer.abort();
        }
        DeliverGate::Switch(Box::new(DeliverJob {
            generation,
            session_id_hex: cur.session_id_hex.clone(),
            verify_link: cur.verify_link.clone(),
            info,
        }))
    }

    async fn handle_deliver(&self, conn_id: u64, req: PairCandidateDeliver) -> PairCandidateResult {
        let job = match self.gate_deliver(conn_id, &req) {
            DeliverGate::Reply(result) => return result,
            DeliverGate::Fail(generation, reason, step) => {
                self.fail_active(generation, reason, step, false, false);
                return deliver_result(false, reason, false);
            }
            DeliverGate::Switch(job) => job,
        };
        let generation = job.generation;
        let _switch_guard = self.switch_lock.lock().await;
        if !self.is_active_generation(generation) {
            return deliver_result(false, "replaced", false);
        }
        let tx = match self.ctx.begin_seed_switch().await {
            Ok(tx) => tx,
            Err(message) => {
                let reason = switch_reason(&message);
                self.fail_active(generation, reason, "switch", false, false);
                return deliver_result(false, reason, false);
            }
        };
        if let Err(message) = self
            .ctx
            .switch_master_seed(tx.token, job.info.master_seed_hex.clone())
            .await
        {
            // A rollback that fails says so (`rolledBack: false`) and still ends the session;
            // the app's rollback throws there and leaves the session delivering.
            let rolled_back = self.roll_back(tx, "switch").await;
            let reason = switch_reason(&message);
            self.fail_active(generation, reason, "switch", false, rolled_back);
            return deliver_result(false, reason, rolled_back);
        }
        self.emit_stage(&job, "reopening");
        self.emit_stage(&job, "verifying");
        let verified = match verify_switched_identity(
            &self.ctx,
            tx.token,
            &job.info,
            &job.session_id_hex,
            job.verify_link.as_ref(),
        )
        .await
        {
            Ok(()) if !self.is_active_generation(generation) => Err("replaced".to_owned()),
            Ok(()) if self.ctx.is_vault_locked() => Err("vault_locked".to_owned()),
            other => other,
        };
        if let Err(message) = verified {
            let rolled_back = self.roll_back(tx, "verifying").await;
            let reason = if message.is_empty() {
                "verification_failed"
            } else {
                message.as_str()
            };
            let reason = cap_pair_candidate_reason(reason);
            self.fail_active(generation, &reason, "verifying", false, rolled_back);
            return deliver_result(false, &reason, rolled_back);
        }
        if !self.is_active_generation(generation) {
            let rolled_back = self.roll_back(tx, "replaced").await;
            return deliver_result(false, "replaced", rolled_back);
        }
        self.emit_stage(&job, "refreshing");
        if let Err(reason) = self.try_begin_commit(generation) {
            let rolled_back = self.roll_back(tx, reason).await;
            self.fail_active(generation, reason, "refreshing", false, rolled_back);
            return deliver_result(false, reason, rolled_back);
        }
        if let Err(error) = self.ctx.commit_seed_switch(tx).await {
            let reason = cap_pair_candidate_reason(&error);
            self.fail_active(generation, &reason, "refreshing", false, false);
            return deliver_result(false, &reason, false);
        }
        let reopen_needed =
            self.ctx.is_guest() || self.ctx.primary_key() != job.info.expected_channel_key;
        self.end_active(
            Some(generation),
            "",
            End {
                close_peer: false,
                emit_failed: false,
                step: "cancelled",
                rolled_back: false,
            },
        );
        self.hooks.emit(json!({
            "type": "linked",
            "sessionId": job.session_id_hex,
            "channelKey": job.info.expected_channel_key,
            "accountKey": job.info.derived_account_key,
            "inviterName": job.info.inviter_name,
            "reopenNeeded": reopen_needed,
        }));
        self.hooks.notify();
        deliver_result(true, "", false)
    }

    /// Single atomic transition under `self.state`: either commit wins (`committing = true`,
    /// blocking any later cancel/replacement from failing or overwriting this session) or
    /// cancel/replacement/vault-lock already won (so the caller rolls back without committing).
    fn try_begin_commit(&self, generation: u64) -> Result<(), &'static str> {
        let mut st = lock(&self.state);
        if self.ctx.is_vault_locked() {
            Err("vault_locked")
        } else if let Some(cur) = st
            .active
            .as_mut()
            .filter(|cur| cur.generation == generation && !cur.committing)
        {
            cur.committing = true;
            Ok(())
        } else {
            Err("cancelled")
        }
    }

    fn is_active_generation(&self, generation: u64) -> bool {
        lock(&self.state)
            .active
            .as_ref()
            .is_some_and(|cur| cur.generation == generation)
    }

    /// `rollbackSeedSwitch(tx)`, and whether it rolled back. Only that flag reaches the
    /// phone (`rolledBack`), so a failed rollback logs its error.
    async fn roll_back(&self, tx: SeedSwitchTx, step: &str) -> bool {
        match self.ctx.rollback_seed_switch(tx).await {
            Ok(()) => true,
            Err(error) => {
                crate::relay::log(
                    "pair-candidate rollback failed",
                    json!({ "step": step, "error": error }),
                );
                false
            }
        }
    }

    fn emit_stage(&self, job: &DeliverJob, stage: &'static str) {
        if let Some(cur) = lock(&self.state)
            .active
            .as_mut()
            .filter(|cur| cur.generation == job.generation)
        {
            cur.state = stage;
        }
        self.hooks.emit(json!({
            "type": stage,
            "sessionId": job.session_id_hex,
            "channelKey": job.info.expected_channel_key,
            "accountKey": job.info.derived_account_key,
        }));
        self.hooks.notify();
    }

    /// `failActive(reason, step, extra)` for the session of `generation` only.
    fn fail_active(
        &self,
        generation: u64,
        reason: &str,
        step: &'static str,
        close_peer: bool,
        rolled_back: bool,
    ) {
        self.end_active(
            Some(generation),
            reason,
            End {
                close_peer,
                emit_failed: true,
                step,
                rolled_back,
            },
        );
    }

    /// `failActive` from a timer: the session of `generation` ends only while `due` holds under
    /// the lock that ends it. A timer that already woke cannot be stopped, so a deliver or a
    /// reveal that took the lock first wins.
    fn fail_if(
        &self,
        generation: u64,
        due: impl FnOnce(&HostSession) -> bool,
        reason: &str,
        step: &'static str,
    ) {
        self.end_active_if(
            |cur| cur.generation == generation && !cur.committing && due(cur),
            reason,
            End {
                close_peer: true,
                emit_failed: true,
                step,
                rolled_back: false,
            },
        );
    }

    /// `endActive(reason, opts)`: with a `target`, only that session ends.
    fn end_active(&self, target: Option<u64>, reason: &str, end: End) {
        self.end_active_if(
            |cur| target.is_none_or(|generation| cur.generation == generation),
            reason,
            end,
        );
    }

    /// Ends the active session when `due` holds for it. No lock is held while the peer's channel
    /// closes, since its close hook takes the lock again.
    fn end_active_if(&self, due: impl FnOnce(&mut HostSession) -> bool, reason: &str, end: End) {
        let (mut cur, served) = {
            let mut st = lock(&self.state);
            let Some(cur) = st.active.take_if(due) else {
                return;
            };
            (cur, std::mem::take(&mut st.served))
        };
        drop(served);
        let clean_reason = cap_pair_candidate_reason(reason);
        if end.close_peer
            && let Some(peer) = cur.peer.as_ref().filter(|peer| !peer.control.is_closed())
        {
            let _ = peer.control.push(
                OP_RESULT,
                PairCandidateResult {
                    linked: false,
                    reason: clean_reason.clone(),
                    rolled_back: end.rolled_back,
                }
                .into(),
            );
            peer.control.close();
        }
        if let Some(net) = self.ctx.network() {
            net.release_lan_topic(HOST_LAN_TOPIC_ID);
        }
        if let Some(join) = cur.join.take()
            && !self.ctx.closing()
        {
            join.leave();
        }
        let session_id = cur.session_id_hex.clone();
        drop(cur);
        if end.emit_failed {
            self.hooks.emit(json!({
                "type": "failed",
                "sessionId": session_id,
                "step": end.step,
                "reason": clean_reason,
                "rolledBack": end.rolled_back,
            }));
        }
        self.hooks.notify();
    }
}
