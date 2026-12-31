//! What both pairing halves share (`src/node/pair-transport.js`): finding the other device's
//! connection, opening the pairing channel on it, and checking a delivered vault before and
//! after the seed switch.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time::Instant;
use zeroize::Zeroize;

use super::api::{CodedError, LanEndpoint};
use super::network::{ConnectionHandle, Network, TopicRefresh};
use super::pairing::{PairHost, PairLinkCheck, VerifyLink, lock};
use crate::control_channel::{Control, ControlError, ControlHandlers, Spec, open_channel_with};
use crate::mnemonic::derive_identity_from_seed_hex;
use crate::pairing::{decrypt_pair_payload, derive_pair_session_key};
use crate::protocol::{clean_name, hex_encode, is_hex64, js_trim};
use crate::traffic::Connection as _;

/// `peartube/pair-candidate/v1` as both halves open and serve it.
pub(super) static PAIR_CANDIDATE_SPEC: Spec = Spec {
    protocol: &crate::control_protocol::PAIR_CANDIDATE,
    label: "DevicePairCandidate",
    refused: "The TV is not currently accepting pairing requests",
    duplicate: "Candidate pairing already in progress with this device",
    timed_out: "Timed out opening candidate pairing channel",
};

/// One pairing dial: which device, over which topic, until when.
pub(super) struct PairDial {
    /// The device's Noise key; `None` takes any connection.
    pub target: Option<[u8; 32]>,
    pub lan_host: String,
    pub lan_port: u16,
    pub pair_topic: [u8; 32],
    /// The pair topic's refresh, when this dial joined the topic: it runs while the dial waits.
    pub refresh: Option<TopicRefresh>,
    pub lan_topic_id: String,
    pub deadline: Instant,
    pub spec: &'static Spec,
    pub unreachable: &'static str,
}

/// `isConnClosedErr`: the call failed because its connection went.
pub(super) fn is_conn_closed_err(error: &ControlError, conn: &ConnectionHandle) -> bool {
    conn.destroyed() || error.message.to_lowercase().contains("connection closed")
}

fn is_usable_conn(conn: &ConnectionHandle, target: Option<&[u8; 32]>, skip: &HashSet<u64>) -> bool {
    if conn.destroyed() || skip.contains(&conn.id()) {
        return false;
    }
    let Some(remote) = crate::traffic::Connection::remote_public_key(conn) else {
        return false;
    };
    target.is_none_or(|target| remote == *target)
}

/// `findPairConn`: a live connection to the dial's device (any device without a target), dialing
/// it over the LAN and the swarm until `timeout`.
async fn find_pair_conn(
    net: &Arc<Network>,
    dial: &PairDial,
    skip: &HashSet<u64>,
    timeout: Duration,
) -> Result<ConnectionHandle, CodedError> {
    let target = dial.target;
    if let Some(conn) = net
        .connections()
        .into_iter()
        .find(|conn| is_usable_conn(conn, target.as_ref(), skip))
    {
        return Ok(conn);
    }
    let (tx, rx) = oneshot::channel::<ConnectionHandle>();
    let sender = Arc::new(Mutex::new(Some(tx)));
    let unlisten = {
        let sender = Arc::clone(&sender);
        let skip = skip.clone();
        net.on_connection(Arc::new(move |conn| {
            if !is_usable_conn(&conn, target.as_ref(), &skip) {
                return;
            }
            if let Some(tx) = lock(&sender).take() {
                let _ = tx.send(conn);
            }
        }))
    };
    // A connection that came between the first look and the listener.
    if let Some(conn) = net
        .connections()
        .into_iter()
        .find(|conn| is_usable_conn(conn, target.as_ref(), skip))
    {
        unlisten();
        return Ok(conn);
    }
    if let Some(target) = target {
        let peer_key = hex_encode(&target);
        if !dial.lan_host.is_empty() && dial.lan_port > 0 {
            net.dial_lan_peer(&LanEndpoint {
                host: dial.lan_host.clone(),
                port: dial.lan_port,
                public_key: peer_key.clone(),
            });
        }
        net.join_peer(&dial.lan_topic_id, &peer_key, false);
    }
    net.join_lan_topic(&dial.lan_topic_id, dial.pair_topic);
    let refresh = dial.refresh.clone().map(|topic| {
        tokio::spawn(async move {
            let mut every = tokio::time::interval(Duration::from_millis(1_500));
            every.tick().await;
            loop {
                every.tick().await;
                topic.refresh().await;
            }
        })
    });
    let found = tokio::time::timeout(timeout, rx).await;
    if let Some(task) = refresh {
        task.abort();
    }
    unlisten();
    match found {
        Ok(Ok(conn)) => Ok(conn),
        _ => Err(CodedError::new(dial.unreachable)),
    }
}

/// `openPairProtoChannel`: opens `dial.spec` on the dial's device, skipping connections that
/// closed under it; without a target it also moves on from a refusal or a timeout. A dial that
/// `ended` while it waited for a connection fails with that error and opens nothing; `opening`
/// takes each channel as it starts to open, so that the caller can close it before it opens.
pub(super) async fn open_pair_proto_channel(
    net: &Arc<Network>,
    closing: impl Fn() -> bool,
    ended: impl Fn() -> Option<CodedError>,
    opening: impl Fn(&Control),
    dial: &PairDial,
    skip: &mut HashSet<u64>,
    handlers: impl Fn(&ConnectionHandle) -> ControlHandlers,
) -> Result<(ConnectionHandle, Control), CodedError> {
    let has_target = dial.target.is_some();
    loop {
        let remaining = dial.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(CodedError::new(dial.spec.timed_out));
        }
        let conn = find_pair_conn(net, dial, skip, remaining.min(Duration::from_secs(30))).await?;
        if let Some(error) = ended() {
            return Err(error);
        }
        if conn.destroyed() {
            skip.insert(conn.id());
            continue;
        }
        let left = dial
            .deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_secs(1));
        let open_for = Duration::from_secs(if has_target { 15 } else { 5 }).min(left);
        match open_channel_with(conn.mux(), dial.spec, handlers(&conn), open_for, &opening).await {
            Ok(control) => return Ok((conn, control)),
            Err(error) => {
                if let Some(end) = ended() {
                    return Err(end);
                }
                let retryable = is_conn_closed_err(&error, &conn)
                    || (!has_target
                        && (error.message == dial.spec.refused
                            || error.message == dial.spec.timed_out
                            || error.code.as_deref() == Some("ETIMEDOUT")));
                if closing() || Instant::now() >= dial.deadline || !retryable {
                    return Err(error.into());
                }
                skip.insert(conn.id());
            }
        }
    }
}

/// The inputs of the candidate session key, as the TV holds them for its phone.
pub(super) struct DeliverKeys<'a> {
    pub invite_enc_key: &'a [u8; 32],
    pub session_id: &'a [u8; 16],
    pub candidate_pub: &'a [u8; 32],
    pub nonce_c: &'a [u8; 32],
    pub nonce_o: &'a [u8; 32],
}

/// A delivered vault that passed `decryptAndValidateDeliver`. The seed is zeroized on drop.
pub(super) struct DeliveredVault {
    pub master_seed_hex: String,
    pub expected_channel_key: String,
    pub derived_account_key: String,
    pub inviter_name: String,
}

impl Drop for DeliveredVault {
    fn drop(&mut self) {
        self.master_seed_hex.zeroize();
    }
}

/// Why a delivered vault was refused: the failed step and the reason both sides see.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct DeliverRefusal {
    pub step: &'static str,
    pub reason: &'static str,
}

fn payload_hex(payload: Option<&Value>, key: &str) -> String {
    payload
        .and_then(|p| p.get(key))
        .and_then(Value::as_str)
        .map(|s| js_trim(s).to_lowercase())
        .unwrap_or_default()
}

/// `decryptAndValidateDeliver`: opens the sealed vault and checks that its seed derives the
/// channel (and account) it names. The TV checks the ciphertext size before this.
pub(super) fn decrypt_and_validate_deliver(
    keys: &DeliverKeys<'_>,
    phone_name: &str,
    nonce: &[u8; 24],
    ciphertext: &[u8],
) -> Result<DeliveredVault, DeliverRefusal> {
    let mut session_key = derive_pair_session_key(
        keys.invite_enc_key,
        keys.session_id,
        keys.candidate_pub,
        keys.nonce_c,
        Some(keys.nonce_o),
    );
    let mut payload = decrypt_pair_payload(&session_key, nonce, ciphertext);
    session_key.zeroize();
    let mut master_seed_hex = payload_hex(payload.as_ref(), "masterSeed");
    if let Some(Value::String(seed)) = payload.as_mut().and_then(|p| p.get_mut("masterSeed")) {
        seed.zeroize();
    }
    let expected_channel_key = payload_hex(payload.as_ref(), "channelKey");
    let expected_account_key = payload_hex(payload.as_ref(), "accountKey");
    // `payload?.inviterName || peer.phoneName`: a name that is no string or is empty falls back.
    let inviter_name = payload
        .as_ref()
        .and_then(|p| p.get("inviterName"))
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or(phone_name);
    let inviter_name = clean_name(Some(inviter_name), "PearTube Phone");
    let invalid = DeliverRefusal {
        step: "decrypt",
        reason: "invalid_payload",
    };
    if !is_hex64(&master_seed_hex) || !is_hex64(&expected_channel_key) {
        master_seed_hex.zeroize();
        return Err(invalid);
    }
    let (derived_channel_key, derived_account_key) =
        match derive_identity_from_seed_hex(&master_seed_hex) {
            Ok(mut derived) => {
                let keys = (derived.channel_key.clone(), derived.account_key.clone());
                derived.zeroize();
                keys
            }
            Err(_) => {
                master_seed_hex.zeroize();
                return Err(invalid);
            }
        };
    let refusal = if derived_channel_key != expected_channel_key {
        Some("channel_mismatch")
    } else if !expected_account_key.is_empty() && derived_account_key != expected_account_key {
        Some("account_mismatch")
    } else {
        None
    };
    if let Some(reason) = refusal {
        master_seed_hex.zeroize();
        return Err(DeliverRefusal {
            step: "verify",
            reason,
        });
    }
    Ok(DeliveredVault {
        master_seed_hex,
        expected_channel_key,
        derived_account_key,
        inviter_name,
    })
}

/// `verifySwitchedIdentity`: after the switch, the vault must hold the delivered channel, the
/// joined account must be the derived one, and a link verifier (if any) must agree. The built-in
/// checks run first, so a verifier cannot skip them.
pub(super) async fn verify_switched_identity(
    host: &Arc<dyn PairHost>,
    token: u64,
    info: &DeliveredVault,
    session_id_hex: &str,
    verify_link: Option<&VerifyLink>,
) -> Result<(), String> {
    if host.is_vault_locked() {
        return Err("vault_locked".to_owned());
    }
    let vault_channel = host.vault().map(|mut vault| {
        let key = std::mem::take(&mut vault.channel_key);
        vault.zeroize();
        key
    });
    if vault_channel.as_deref() != Some(info.expected_channel_key.as_str()) {
        return Err("channel_mismatch".to_owned());
    }
    let account_key = host.open_account_join(token).await?;
    if host.is_vault_locked() {
        return Err("vault_locked".to_owned());
    }
    match account_key.as_deref() {
        // A lock or a close ended the open.
        Some("") => return Err("account_unavailable".to_owned()),
        Some(key) if key != info.derived_account_key => {
            return Err("account_mismatch".to_owned());
        }
        _ => {}
    }
    if let Some(verify) = verify_link {
        let check = PairLinkCheck {
            channel_key: info.expected_channel_key.clone(),
            account_key: info.derived_account_key.clone(),
            inviter_name: info.inviter_name.clone(),
            session_id: session_id_hex.to_owned(),
        };
        (verify.0)(check).await.map_err(|reason| {
            if reason.is_empty() {
                "verification_failed".to_owned()
            } else {
                reason
            }
        })?;
    }
    Ok(())
}
