//! The phone half of QR-only `peartube/pair-candidate/v1` (`src/node/pair-candidate-dialer.js`).
//!
//! The phone reads the TV's pk-pinned QR (`peartube://pair/<token>?m=c&pk=<tv key>`), needs an
//! unlocked vault, and runs the commit-reveal: `offer` with H(nonceO), a check of the TV's `ack`,
//! `reveal` with nonceO, then the 4-digit check code. Only on the owner's approval does it send
//! the sealed vault.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;
use tokio::time::Instant;
use zeroize::{Zeroize, Zeroizing};

use super::api::CodedError;
use super::network::{ConnectionHandle, TopicJoin};
use super::pair_candidate_host::OP_RESULT;
use super::pair_transport::{
    PAIR_CANDIDATE_SPEC, PairDial, is_conn_closed_err, open_pair_proto_channel,
};
use super::pairing::{
    PairAcceptOptions, PairAcceptResult, PairAccepting, PairApproveResult, PairDenyResult,
    PairHooks, PairHost, ct_eq, lock, parse_hex32, random_uuid,
};
use crate::control_channel::{Control, ControlHandlers, EventHandler, OpenHandler};
use crate::control_protocol::Body;
use crate::pairing::{
    PAIR_CANDIDATE_MAX_NAME_BYTES, PairCandidateAck, PairKeys, cap_pair_candidate_reason,
    cap_utf8_bytes, check_pair_candidate_offer_ack, check_pair_candidate_reveal_ack,
    compute_pair_candidate_ack_mac, compute_pair_candidate_offer_mac, compute_pair_nonce_commit,
    compute_pair_sas_code, derive_pair_candidate_keys, derive_pair_session_key,
    encrypt_pair_payload, pair_candidate_ciphertext_fits, parse_pair_candidate_invite,
};
use crate::protocol::{clean_name, hex_encode};
use crate::traffic::Connection as _;
use crate::wire::peartube::{
    PairCandidateDeliver, PairCandidateOffer, PairCandidateOfferAck, PairCandidateResult,
    PairCandidateReveal,
};

const DIAL_LAN_TOPIC_ID: &str = "pair-cand:dial";
const OP_OFFER: u64 = 0;
const OP_REVEAL: u64 = 1;
const OP_DELIVER: u64 = 2;
const UNREACHABLE: &str = "Could not reach the TV. Check the QR code and keep both devices online.";
const NO_MATCH: &str = "No matching candidate pairing session waiting for approval";
const UNEXPECTED: &str = "Unexpected pairing response";

/// A TV that showed its check code and waits for the owner's approval.
struct Accepting {
    generation: u64,
    request_id: String,
    session_id: [u8; 16],
    session_id_hex: String,
    sas_code: String,
    device_name: String,
    phone_name: String,
    peer_key: String,
    candidate_pub: [u8; 32],
    nonce_c: [u8; 32],
    nonce_o: [u8; 32],
    keys: PairKeys,
    invite_secret: [u8; 32],
    conn: ConnectionHandle,
    ctrl: Control,
    /// The pair topic's join on the swarm that routes this node, when the dial joined one.
    join: Option<TopicJoin>,
    /// This dial's hold on the pair topic's LAN join.
    lan_topic_id: String,
    state: &'static str,
}

impl Drop for Accepting {
    fn drop(&mut self) {
        self.invite_secret.zeroize();
        self.keys.zeroize();
        self.nonce_o.zeroize();
        self.nonce_c.zeroize();
    }
}

impl Accepting {
    /// `approve`/`deny` take the request id or the session id; an empty one takes any.
    fn matches(&self, request_id: &str) -> bool {
        request_id.is_empty() || self.request_id == request_id || self.session_id_hex == request_id
    }
}

#[derive(Default)]
struct DialerState {
    accepting: Option<Accepting>,
    next_generation: u64,
    /// The live generation. Each has its own end, so a cancelled accept fails with the cancel
    /// even when a newer accept started since.
    live: Arc<Generation>,
    /// The last dial's number, which names its LAN topic hold.
    dials: u64,
}

impl DialerState {
    /// Ends the live generation with `reason` and starts the next. Returns the channel its
    /// handshake opens, for the caller to close once it let go of the lock (the close hook
    /// takes it).
    fn end_generation(&mut self, reason: &str) -> Option<Control> {
        self.next_generation += 1;
        self.live.ended_by.get_or_init(|| reason.to_owned());
        let ch = lock(&self.live.ch).take();
        self.live = Arc::default();
        ch
    }
}

/// A generation of accepts: why it ended, once it did (`replaced` by a newer accept, a cancel's
/// reason, `vault_locked` or `node_closed`), and the pairing channel its handshake opens. The end
/// closes that channel, also before the TV answered, so the TV hears nothing more of it and the
/// accept after it opens its own.
#[derive(Default)]
struct Generation {
    ended_by: OnceLock<String>,
    ch: Mutex<Option<Control>>,
}

impl Generation {
    fn ended(&self) -> Option<CodedError> {
        self.ended_by.get().map(|reason| ended_error(reason))
    }

    /// Takes the channel its handshake starts to open; one that starts after the end closes.
    fn opening(&self, ctrl: &Control) {
        {
            let mut ch = lock(&self.ch);
            if self.ended_by.get().is_none() {
                *ch = Some(ctrl.clone());
                return;
            }
        }
        ctrl.close();
    }
}

/// Tells the TV on `ctrl` why its accept ended, when there is a reason, and closes it.
fn end_channel(ctrl: &Control, reason: &str) {
    if !reason.is_empty() && !ctrl.is_closed() {
        let _ = ctrl.push(
            OP_RESULT,
            PairCandidateResult {
                linked: false,
                reason: cap_pair_candidate_reason(reason),
                rolled_back: false,
            }
            .into(),
        );
    }
    ctrl.close();
}

/// The error an accept that `reason` ended fails with.
fn ended_error(reason: &str) -> CodedError {
    if reason == "vault_locked" {
        CodedError::vault_locked()
    } else {
        CodedError::coded(reason)
    }
}

/// What the handshake learned from the TV.
struct Handshake {
    conn: ConnectionHandle,
    ctrl: Control,
    nonce_c: [u8; 32],
    sas_code: String,
    device_name: String,
}

/// `createCandidateDialer`.
pub(super) struct CandidateDialer {
    weak: Weak<CandidateDialer>,
    ctx: Arc<dyn PairHost>,
    hooks: PairHooks,
    state: Mutex<DialerState>,
}

impl CandidateDialer {
    pub(super) fn create(ctx: Arc<dyn PairHost>, hooks: PairHooks) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            ctx,
            hooks,
            state: Mutex::new(DialerState::default()),
        })
    }

    pub(super) fn has_accepting(&self) -> bool {
        lock(&self.state).accepting.is_some()
    }

    pub(super) fn status(&self) -> Option<PairAccepting> {
        let st = lock(&self.state);
        let acc = st.accepting.as_ref()?;
        Some(PairAccepting {
            request_id: acc.request_id.clone(),
            session_id: acc.session_id_hex.clone(),
            sas_code: acc.sas_code.clone(),
            device_name: acc.device_name.clone(),
            peer_key: acc.peer_key.clone(),
            state: acc.state.to_owned(),
        })
    }

    /// `cleanup(cur, { notifyPeerReason })` of a session already taken out of the state: no
    /// lock is held while its channel closes, since the close hook takes the lock again.
    fn teardown(&self, mut acc: Accepting, notify_peer_reason: &str) {
        end_channel(&acc.ctrl, notify_peer_reason);
        self.leave(acc.join.take(), &acc.lan_topic_id, &acc.peer_key);
    }

    /// Ends a dial's holds on its pair topic and its TV. Each dial holds the LAN topic and joins
    /// the TV under its own id: two accepts run side by side, and the first one's end released
    /// the other's hold.
    fn leave(&self, join: Option<TopicJoin>, lan_topic_id: &str, peer_key: &str) {
        if let Some(net) = self.ctx.network() {
            net.release_lan_topic(lan_topic_id);
            net.leave_peer(lan_topic_id, peer_key);
        }
        if let Some(join) = join
            && !self.ctx.closing()
        {
            join.leave();
        }
    }

    /// Ends the session of `generation` if it still runs.
    fn end(&self, generation: u64, notify_peer_reason: &str) {
        let taken = lock(&self.state)
            .accepting
            .take_if(|acc| acc.generation == generation);
        if let Some(acc) = taken {
            self.teardown(acc, notify_peer_reason);
        }
    }

    fn emit_failed(&self, session_id: &str, step: &str, reason: &str, rolled_back: bool) {
        self.hooks.emit(json!({
            "type": "failed",
            "role": "owner",
            "sessionId": session_id,
            "step": step,
            "reason": reason,
            "rolledBack": rolled_back,
        }));
    }

    /// The TV ended the session with a `result` event on `channel`. Only the session of that
    /// channel ends: a dial still in its handshake, or one another accept replaced, ended the
    /// session that waits for approval.
    fn on_remote_result(&self, channel: u64, res: PairCandidateResult) {
        let taken = lock(&self.state)
            .accepting
            .take_if(|acc| acc.ctrl.id() == channel);
        let Some(acc) = taken else {
            return;
        };
        let reason = if res.reason.is_empty() {
            "cancelled"
        } else {
            res.reason.as_str()
        };
        let reason = cap_pair_candidate_reason(reason);
        let session_id = acc.session_id_hex.clone();
        self.teardown(acc, "");
        self.hooks.emit(json!({
            "type": "failed",
            "sessionId": session_id,
            "step": "remote",
            "reason": reason,
            "rolledBack": res.rolled_back,
        }));
        self.hooks.notify();
    }

    /// `channel` closed: the session on it ends, and no other one on the same connection.
    fn on_close(&self, channel: u64) {
        let taken = lock(&self.state)
            .accepting
            .take_if(|acc| acc.ctrl.id() == channel);
        let Some(acc) = taken else {
            return;
        };
        let session_id = acc.session_id_hex.clone();
        self.teardown(acc, "");
        self.hooks.emit(json!({
            "type": "failed",
            "sessionId": session_id,
            "step": "connection",
            "reason": "disconnected",
            "rolledBack": false,
        }));
        self.hooks.notify();
    }

    /// Ends the accept that runs now: its session, or a handshake still under way, which then
    /// tells its TV `reason` and fails with it.
    fn end_current(&self, reason: &str) -> Option<Accepting> {
        let (acc, opening) = {
            let mut st = lock(&self.state);
            let opening = st.end_generation(reason);
            (st.accepting.take(), opening)
        };
        if let Some(ctrl) = opening {
            end_channel(&ctrl, reason);
        }
        acc
    }

    pub(super) fn on_vault_lock(&self) {
        let Some(acc) = self.end_current("vault_locked") else {
            return;
        };
        let session_id = acc.session_id_hex.clone();
        self.teardown(acc, "vault_locked");
        self.hooks.emit(json!({
            "type": "failed",
            "sessionId": session_id,
            "step": "vault",
            "reason": "vault_locked",
            "rolledBack": false,
        }));
        self.hooks.notify();
    }

    pub(super) fn cancel(&self, reason: &str) {
        let reason = cap_pair_candidate_reason(reason);
        let Some(acc) = self.end_current(&reason) else {
            return;
        };
        let session_id = acc.session_id_hex.clone();
        self.teardown(acc, &reason);
        self.emit_failed(&session_id, "cancelled", &reason, false);
        self.hooks.notify();
    }

    pub(super) fn close(&self) {
        let taken = self.end_current("node_closed");
        if let Some(acc) = taken {
            self.teardown(acc, "node_closed");
        }
    }

    fn handlers(&self) -> ControlHandlers {
        let on_event: EventHandler = {
            let weak = self.weak.clone();
            Arc::new(move |_op, body, control: Control| {
                if let (Some(dialer), Body::PairCandidateResult(res)) = (weak.upgrade(), body) {
                    dialer.on_remote_result(control.id(), res);
                }
            })
        };
        let on_close: OpenHandler = {
            let weak = self.weak.clone();
            Arc::new(move |control: Control| {
                if let Some(dialer) = weak.upgrade() {
                    dialer.on_close(control.id());
                }
            })
        };
        ControlHandlers {
            handled: 1 << OP_RESULT,
            on_request: None,
            on_event: Some(on_event),
            on_open: None,
            on_close: Some(on_close),
        }
    }

    /// `accept({ uri, phoneName, deviceName, timeoutMs })`: reaches the TV of a candidate QR
    /// and runs the commit-reveal up to the check code.
    pub(super) async fn accept(
        &self,
        opts: PairAcceptOptions,
    ) -> Result<PairAcceptResult, CodedError> {
        if self.ctx.is_vault_locked() {
            return Err(CodedError::vault_locked());
        }
        let Some(mut vault) = self.ctx.vault() else {
            return Err(CodedError::vault_locked());
        };
        vault.zeroize();
        let mut invite = parse_pair_candidate_invite(&opts.uri)?;
        let Some(tv_pub) = parse_hex32(&invite.peer_key) else {
            invite.zeroize();
            return Err(CodedError::new(
                "Candidate pairing link must include a 64-hex peer key (pk)",
            ));
        };
        let mut keys = derive_pair_candidate_keys(&invite.candidate_secret);
        let name = if opts.phone_name.is_empty() {
            opts.device_name.as_str()
        } else {
            opts.phone_name.as_str()
        };
        let phone_name = cap_utf8_bytes(
            &clean_name(Some(name), "PearTube Phone"),
            PAIR_CANDIDATE_MAX_NAME_BYTES,
        );
        let Some(net) = self.ctx.network() else {
            invite.zeroize();
            keys.zeroize();
            return Err(CodedError::new("Node closed"));
        };
        // The generation is this accept's before it dials: one that started later, a cancel, a
        // vault lock or the node's close supersedes it, whichever finishes first.
        let (generation, live, replaced, opening) = {
            let mut st = lock(&self.state);
            let opening = st.end_generation("replaced");
            (
                st.next_generation,
                Arc::clone(&st.live),
                st.accepting.take(),
                opening,
            )
        };
        if let Some(ctrl) = opening {
            end_channel(&ctrl, "replaced");
        }
        if let Some(prev) = replaced {
            self.teardown(prev, "replaced");
        }
        let lan_topic_id = {
            let mut st = lock(&self.state);
            st.dials += 1;
            format!("{DIAL_LAN_TOPIC_ID}:{}", st.dials)
        };
        let join = net.join_session_topic(keys.pair_topic, false, true);
        net.join_lan_topic(&lan_topic_id, keys.pair_topic);
        let dial = PairDial {
            target: Some(tv_pub),
            lan_host: invite.lan_host.clone(),
            lan_port: invite.lan_port,
            pair_topic: keys.pair_topic,
            refresh: join.as_ref().map(TopicJoin::refresher),
            lan_topic_id,
            deadline: Instant::now() + Duration::from_millis(opts.timeout_ms.unwrap_or(120_000)),
            spec: &PAIR_CANDIDATE_SPEC,
            unreachable: UNREACHABLE,
        };
        let mut nonce_o = Zeroizing::new([0u8; 32]);
        let mut opened: Option<Control> = None;
        let outcome = self
            .handshake(
                &dial,
                &live,
                &invite.session_id,
                &keys,
                &phone_name,
                &mut nonce_o,
                &mut opened,
            )
            .await;
        let done = match outcome {
            Ok(done) => done,
            Err(error) => {
                if let Some(ctrl) = opened {
                    ctrl.close();
                }
                self.leave(join, &dial.lan_topic_id, &hex_encode(&tv_pub));
                invite.zeroize();
                keys.zeroize();
                // An accept that ended fails with why, whatever its closed channel failed with.
                return Err(live.ended().unwrap_or(error));
            }
        };
        let session_id_hex = hex_encode(&invite.session_id);
        let request_id = random_uuid();
        let peer_key = hex_encode(&tv_pub);
        let result = PairAcceptResult {
            mode: "candidate".to_owned(),
            request_id: request_id.clone(),
            session_id: session_id_hex.clone(),
            sas_code: done.sas_code.clone(),
            device_name: done.device_name.clone(),
            peer_key: peer_key.clone(),
            state: "sas".to_owned(),
        };
        let acc = Accepting {
            generation,
            request_id,
            session_id: invite.session_id,
            session_id_hex,
            sas_code: done.sas_code,
            device_name: done.device_name,
            phone_name,
            peer_key,
            candidate_pub: tv_pub,
            nonce_c: done.nonce_c,
            nonce_o: *nonce_o,
            keys,
            invite_secret: invite.candidate_secret,
            conn: done.conn,
            ctrl: done.ctrl,
            join,
            lan_topic_id: dial.lan_topic_id,
            state: "sas",
        };
        invite.zeroize();
        // A later accept, a cancel, a vault lock or the close supersedes this one: its TV hears
        // why, the accept fails with it, and a newer session stays.
        let superseded = {
            let mut st = lock(&self.state);
            if st.next_generation == generation {
                // The newest accept took any earlier session when it started. Its channel is the
                // session's now: the session's end tells the TV.
                lock(&live.ch).take();
                st.accepting = Some(acc);
                None
            } else {
                Some((acc, live.ended_by.get().cloned().unwrap_or_default()))
            }
        };
        if let Some((acc, reason)) = superseded {
            self.teardown(acc, &reason);
            return Err(ended_error(&reason));
        }
        self.hooks.emit(json!({
            "type": "sas",
            "role": "owner",
            "sessionId": result.session_id,
            "requestId": result.request_id,
            "code": result.sas_code,
            "deviceName": result.device_name,
            "peerKey": result.peer_key,
        }));
        self.hooks.notify();
        Ok(result)
    }

    /// `offer` until a connection answers it, then the `ack` checks and `reveal`. The channel
    /// that answered stays in `opened` so that the caller closes it on failure.
    #[allow(clippy::too_many_arguments)] // the dial, plus the accept's secrets and its generation
    async fn handshake(
        &self,
        dial: &PairDial,
        live: &Generation,
        session_id: &[u8; 16],
        keys: &PairKeys,
        phone_name: &str,
        nonce_o: &mut Zeroizing<[u8; 32]>,
        opened: &mut Option<Control>,
    ) -> Result<Handshake, CodedError> {
        let net = self
            .ctx
            .network()
            .ok_or_else(|| CodedError::new("Node closed"))?;
        let local_pub = net.peer_key();
        let mut skip = HashSet::new();
        let (conn, tv_pub, ack, nonce_o_commit) = loop {
            let (conn, ctrl) = open_pair_proto_channel(
                &net,
                || self.ctx.closing(),
                || live.ended(),
                |ctrl| live.opening(ctrl),
                dial,
                &mut skip,
                |_| self.handlers(),
            )
            .await?;
            let Some(tv_pub) = crate::traffic::Connection::remote_public_key(&conn) else {
                ctrl.close();
                return Err(CodedError::new(dial.unreachable));
            };
            **nonce_o = rand::random();
            let nonce_o_commit = compute_pair_nonce_commit(nonce_o);
            let mac = compute_pair_candidate_offer_mac(
                &keys.invite_auth_key,
                session_id,
                &local_pub,
                &tv_pub,
                &nonce_o_commit,
                phone_name,
            );
            let offer = PairCandidateOffer {
                session_id: *session_id,
                owner_pub: local_pub,
                nonce_o_commit,
                mac,
                phone_name: phone_name.to_owned(),
            };
            let wait = dial
                .deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_secs(1));
            // An accept that ended sends nothing more.
            if let Some(error) = live.ended() {
                ctrl.close();
                return Err(error);
            }
            match ctrl.call(OP_OFFER, offer.into(), wait).await {
                Ok(Body::PairCandidateOfferAck(ack)) => {
                    *opened = Some(ctrl);
                    break (conn, tv_pub, ack, nonce_o_commit);
                }
                Ok(_) => {
                    ctrl.close();
                    return Err(CodedError::new(UNEXPECTED));
                }
                Err(error) => {
                    ctrl.close();
                    nonce_o.zeroize();
                    if self.ctx.closing()
                        || live.ended().is_some()
                        || Instant::now() >= dial.deadline
                        || !is_conn_closed_err(&error, &conn)
                    {
                        return Err(error.into());
                    }
                    skip.insert(conn.id());
                }
            }
        };
        check_offer_ack(&ack, keys, session_id, &tv_pub, &local_pub, &nonce_o_commit)?;
        let Some(ctrl) = opened.clone() else {
            return Err(CodedError::new(UNEXPECTED));
        };
        let wait = dial
            .deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_secs(1));
        let reveal = PairCandidateReveal {
            session_id: *session_id,
            nonce_o: **nonce_o,
        };
        if let Some(error) = live.ended() {
            return Err(error);
        }
        let Body::PairCandidateRevealAck(reveal_ack) =
            ctrl.call(OP_REVEAL, reveal.into(), wait).await?
        else {
            return Err(CodedError::new(UNEXPECTED));
        };
        check_pair_candidate_reveal_ack(&reveal_ack).map_err(CodedError::coded)?;
        let sas_code = compute_pair_sas_code(
            &keys.invite_auth_key,
            session_id,
            &tv_pub,
            &local_pub,
            &ack.nonce_c,
            Some(nonce_o),
        );
        Ok(Handshake {
            conn,
            ctrl,
            nonce_c: ack.nonce_c,
            sas_code,
            device_name: cap_utf8_bytes(
                &clean_name(Some(&ack.device_name), "PearTube TV"),
                PAIR_CANDIDATE_MAX_NAME_BYTES,
            ),
        })
    }

    /// `approve(requestId)`: seals this device's vault to the TV and waits for its verdict.
    pub(super) async fn approve(&self, request_id: &str) -> Result<PairApproveResult, CodedError> {
        self.ctx
            .mark_account_used()
            .await
            .map_err(CodedError::new)?;
        let (generation, ctrl, gone, session_key, session_id, session_id_hex, phone_name) = {
            let st = lock(&self.state);
            let Some(acc) = st.accepting.as_ref().filter(|acc| acc.matches(request_id)) else {
                return Err(CodedError::new(NO_MATCH));
            };
            let session_key = Zeroizing::new(derive_pair_session_key(
                &acc.keys.invite_enc_key,
                &acc.session_id,
                &acc.candidate_pub,
                &acc.nonce_c,
                Some(&acc.nonce_o),
            ));
            (
                acc.generation,
                acc.ctrl.clone(),
                acc.ctrl.is_closed() || acc.conn.destroyed(),
                session_key,
                acc.session_id,
                acc.session_id_hex.clone(),
                acc.phone_name.clone(),
            )
        };
        let vault = if self.ctx.is_vault_locked() {
            None
        } else {
            self.ctx.vault()
        };
        let Some(mut vault) = vault else {
            self.end(generation, "vault_locked");
            self.hooks.notify();
            return Err(CodedError::vault_locked());
        };
        if gone {
            vault.zeroize();
            self.end(generation, "");
            self.hooks.notify();
            return Err(CodedError::coded("disconnected"));
        }
        let channel_key = if vault.channel_key.is_empty() {
            self.ctx.primary_key()
        } else {
            vault.channel_key.clone()
        };
        let mut payload = json!({
            "masterSeed": vault.master_seed_hex(),
            "channelKey": channel_key,
            "accountKey": vault.account_key,
            "inviterName": phone_name,
        });
        vault.zeroize();
        let encrypted = encrypt_pair_payload(&session_key, &payload, None);
        if let Some(serde_json::Value::String(seed)) = payload.get_mut("masterSeed") {
            seed.zeroize();
        }
        drop(session_key);
        let (nonce, ciphertext) = encrypted?;
        if !pair_candidate_ciphertext_fits(&ciphertext) {
            self.end(generation, "ciphertext_too_large");
            self.hooks.notify();
            return Err(CodedError::coded("ciphertext_too_large"));
        }
        let (sas_code, device_name) = {
            let mut st = lock(&self.state);
            match st
                .accepting
                .as_mut()
                .filter(|acc| acc.generation == generation)
            {
                Some(acc) => {
                    acc.state = "delivering";
                    (acc.sas_code.clone(), acc.device_name.clone())
                }
                None => return Err(CodedError::new(NO_MATCH)),
            }
        };
        self.hooks.notify();
        let deliver = PairCandidateDeliver {
            session_id,
            nonce,
            ciphertext: Bytes::from(ciphertext),
        };
        let answer = match ctrl
            .call(OP_DELIVER, deliver.into(), Duration::from_secs(60))
            .await
        {
            Ok(Body::PairCandidateResult(res)) => Ok(res),
            Ok(_) => Err(CodedError::new(UNEXPECTED)),
            Err(error) => Err(CodedError::from(error)),
        };
        self.end(generation, "");
        let res = match answer {
            Ok(res) => res,
            Err(error) => {
                let reason = error.code.as_deref().unwrap_or(error.message.as_str());
                let reason = if reason.is_empty() { "failed" } else { reason };
                self.emit_failed(
                    &session_id_hex,
                    "deliver",
                    &cap_pair_candidate_reason(reason),
                    false,
                );
                self.hooks.notify();
                return Err(error);
            }
        };
        let reason = cap_pair_candidate_reason(&res.reason);
        if res.linked {
            self.hooks.emit(json!({
                "type": "linked",
                "role": "owner",
                "sessionId": session_id_hex,
                "channelKey": channel_key,
                "deviceName": device_name,
            }));
        } else {
            let shown = if reason.is_empty() {
                "failed"
            } else {
                reason.as_str()
            };
            self.emit_failed(&session_id_hex, "deliver", shown, res.rolled_back);
        }
        self.hooks.notify();
        Ok(PairApproveResult {
            approved: res.linked,
            linked: Some(res.linked),
            reason: Some(reason),
            rolled_back: Some(res.rolled_back),
            device_name,
            sas_code,
            channel_key: Some(channel_key),
        })
    }

    /// `deny(requestId, reason)`: tells the TV and ends the session.
    pub(super) fn deny(
        &self,
        request_id: &str,
        reason: &str,
    ) -> Result<PairDenyResult, CodedError> {
        let taken = lock(&self.state)
            .accepting
            .take_if(|acc| acc.matches(request_id));
        let Some(acc) = taken else {
            return Err(CodedError::new(NO_MATCH));
        };
        let device_name = acc.device_name.clone();
        let session_id = acc.session_id_hex.clone();
        let reason = cap_pair_candidate_reason(reason);
        self.teardown(acc, &reason);
        self.emit_failed(&session_id, "approval", &reason, false);
        self.hooks.notify();
        Ok(PairDenyResult {
            denied: true,
            device_name,
        })
    }
}

/// The phone's checks of the TV's `offer` answer: the wire caps, then the TV's MAC over it.
fn check_offer_ack(
    ack: &PairCandidateOfferAck,
    keys: &PairKeys,
    session_id: &[u8; 16],
    tv_pub: &[u8; 32],
    local_pub: &[u8; 32],
    nonce_o_commit: &[u8; 32],
) -> Result<(), CodedError> {
    check_pair_candidate_offer_ack(ack).map_err(CodedError::coded)?;
    let expected = compute_pair_candidate_ack_mac(
        &keys.invite_auth_key,
        &PairCandidateAck {
            session_id,
            candidate_pub: tv_pub,
            owner_pub: local_pub,
            nonce_o_commit,
            nonce_c: &ack.nonce_c,
            device_name: &ack.device_name,
        },
    );
    if !ct_eq(&expected, &ack.mac) {
        return Err(CodedError::coded("auth_failed"));
    }
    Ok(())
}
