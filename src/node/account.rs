//! Isolated private Account Sync Autobee subsystem (`<storage>/account-store/`),
//! ported from `src/node/account.js`.
//!
//! Never attached to public `store.replicate(conn)`; replicates ONLY over peers that mutually
//! authenticate with `accountAuthKey` over `peartube/account-auth/v1`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use autobee::Autobee;
use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use futures_util::future::BoxFuture;
use hyperbee::RangeOptions;
use hypercore::CoreEvent;
use hypercore::core::Session;
use protomux_wakeup::WakeupSwarm;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::{broadcast, watch};
use zeroize::Zeroize;

use super::founder;
use super::network::{ConnectionHandle, Network};
use crate::account_apply::{
    AccountApply, SlotViewRecord, account_topic, compute_account_auth_mac, decrypt_account_value,
    derive_account_slot_key, encrypt_account_value,
};
use crate::app_settings::js_number;
use crate::control_channel::{
    Control, ControlHandlers, OpenHandler, RequestHandler, ServeHandle, Spec, open_channel,
    serve_channel,
};
use crate::control_protocol::Body;
use crate::mnemonic::Identity as VaultIdentity;
use crate::protocol::{clean_text, hex_decode, hex_encode, is_hex64};
use crate::traffic::Connection as _;
use crate::vault::{SealedPending, check_owner};
use crate::wire::peartube::{
    AccountAuthAck, AccountAuthChallenge, AccountAuthConfirm, AccountAuthHello,
};

const APPLIED_TIMEOUT: Duration = Duration::from_secs(1);
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_POLL: Duration = Duration::from_millis(250);
/// `appendOp`: the longest wait for an appended op to reach this device's log.
const WRITE_LIMIT: Duration = Duration::from_secs(15);
const ACCOUNT_LAN_TOPIC_ID: &str = "account:sync";
/// `damagedError()`: the code, then the message.
const LOG_DAMAGED: &str = "ACCOUNT_LOG_DAMAGED: Account log is damaged";

static ACCOUNT_AUTH_SPEC: Spec = Spec {
    protocol: &crate::control_protocol::ACCOUNT_AUTH,
    label: "AccountAuth",
    refused: "AccountAuth refused",
    duplicate: "AccountAuth already open",
    timed_out: "AccountAuth open timed out",
};

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|error| error.into_inner())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if !is_hex64(text) {
        return None;
    }
    hex_decode(text)?.try_into().ok()
}

fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn json_u64(value: Option<&Value>) -> Option<u64> {
    let v = value?;
    match v {
        Value::Number(n) => n
            .as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f.floor() as u64),
        Value::String(s) => {
            let n = js_number(s);
            (n.is_finite() && n >= 0.0).then_some(n.floor() as u64)
        }
        _ => None,
    }
}

fn wipe(vault: &mut Option<VaultIdentity>) {
    if let Some(mut vault) = vault.take() {
        vault.zeroize();
    }
}

/// `isEmptyViewHead`: this device holds no record of the account yet.
fn view_is_empty(bee: &Autobee) -> bool {
    bee.view.view().head().is_none_or(|head| head.length == 0)
}

/// `canIndex`: whether a write can be indexed now. A device that holds the account's records
/// admits its own log without a peer.
fn can_index(bee: &Autobee, peers: usize) -> bool {
    bee.writable() || peers > 0 || !view_is_empty(bee)
}

/// The namespace an account opens in.
struct AccountNamespace {
    ns: Corestore,
    /// The key of its `local` core, and whether that core has blocks.
    local_hex: String,
    has_local: bool,
    /// It is the legacy `account` namespace.
    legacy: bool,
}

/// `openUnlocked`'s namespace: the legacy `account` namespace while its `local` core belongs to
/// `target` (or is still empty and no other channel was founded here), else `account:<target>`.
async fn select_namespace(
    store: &Corestore,
    founded: &str,
    vault_channel_key: Option<&str>,
    target: &str,
) -> Result<AccountNamespace, String> {
    let legacy = store.namespace("account");
    let (local_hex, has_local, ref_hex) = probe_local(&legacy).await?;
    let legacy_has_other_founder =
        !founded.is_empty() && vault_channel_key.is_some_and(|key| key != founded);
    let mut matches_legacy = (!has_local && ref_hex.is_empty() && !legacy_has_other_founder)
        || ref_hex == target
        || local_hex == target;
    if !matches_legacy
        && has_local
        && ref_hex.is_empty()
        && let Some(key) = parse_hex32(target)
    {
        let mut opts = StoreGetOptions::key(key);
        opts.inactive = true;
        let tb = legacy.get(opts).await.map_err(|e| e.to_string())?;
        let marked = match tb.user_data("autobee/local") {
            Ok(Some(_)) => Ok(true),
            Ok(None) => tb.user_data("autobase/local").map(|data| data.is_some()),
            Err(err) => Err(err),
        };
        tb.close();
        matches_legacy = marked.map_err(|e| e.to_string())?;
    }
    if matches_legacy {
        return Ok(AccountNamespace {
            ns: legacy,
            local_hex,
            has_local,
            legacy: true,
        });
    }
    legacy.close().await;
    let ns = store.namespace(format!("account:{target}"));
    let (local_hex, has_local, _) = probe_local(&ns).await?;
    Ok(AccountNamespace {
        ns,
        local_hex,
        has_local,
        legacy: false,
    })
}

/// The namespace's `local` core: its key, whether it has blocks, and its `referrer` (hex, or
/// empty).
pub(super) async fn probe_local(ns: &Corestore) -> Result<(String, bool, String), String> {
    let mut opts = StoreGetOptions::name("local");
    opts.inactive = true;
    let probe = ns.get(opts).await.map_err(|e| e.to_string())?;
    let local_hex = hex_encode(probe.key());
    let has_local = probe.length() > 0;
    let referrer = probe.user_data("referrer");
    probe.close();
    let ref_hex = referrer
        .map_err(|e| e.to_string())?
        .map(|bytes| hex_encode(&bytes))
        .unwrap_or_default();
    Ok((local_hex, has_local, ref_hex))
}

/// What a put or a delete wrote.
struct Written {
    slot_key: String,
    rev: u64,
    ts: u64,
}

/// `accountSyncStatus()` reply shape.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSyncStatus {
    pub open: bool,
    /// Why this device cannot save account entries now; empty when it can, or when only a
    /// connection is missing. `log-damaged`: never again in this log. `waits-for-device`: only
    /// another device of the account can send the first record.
    pub problem: String,
    pub writable: bool,
    pub blind_mirror: bool,
    pub account_key: String,
    pub authenticated_peers: usize,
    pub record_count: usize,
    pub last_sync_at: u64,
}

/// `accountPut()` reply shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPutResult {
    pub key: String,
    pub slot_key: String,
    pub rev: u64,
    pub ts: u64,
}

/// `accountDelete()` reply shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountDeleteResult {
    pub key: String,
    pub slot_key: String,
    pub rev: u64,
    pub ts: u64,
    pub deleted: bool,
}

/// `accountClaimDevice()` reply shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountClaimResult {
    pub claimed: bool,
    pub writer: String,
}

/// `accountState()` reply shape: decrypted records grouped by logical namespace.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountState {
    pub sources: Vec<Value>,
    #[serde(default)]
    pub meta_sources: Vec<Value>,
    pub watch_history: Map<String, Value>,
    pub music_state: Option<Value>,
    pub discover_creators: Vec<Value>,
    pub access_keys: Map<String, Value>,
    pub soulseek: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_config: Option<Value>,
    pub visited_shelves: Vec<Value>,
    pub network_prefs: Option<Value>,
    #[serde(default)]
    pub album_art: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub devices: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub tombstones: Map<String, Value>,
    pub raw: Map<String, Value>,
}

/// Configuration for [`AccountSync`].
pub struct AccountOptions {
    pub storage: PathBuf,
    pub wal: bool,
    /// This start links a device: it never founds the account.
    pub join: bool,
    pub blind_mirror_account: bool,
    pub account_key: String,
    pub account_auth_key: Option<[u8; 32]>,
}

impl Drop for AccountOptions {
    fn drop(&mut self) {
        if let Some(mut key) = self.account_auth_key.take() {
            key.zeroize();
        }
    }
}

/// What [`AccountSync`] reads from the owning node.
pub trait AccountHost: Send + Sync + 'static {
    fn closing(&self) -> bool;
    fn vault(&self) -> Option<VaultIdentity>;
    fn is_vault_locked(&self) -> bool;
    fn founded_key(&self) -> String;
    /// Whether this store created the channel of the active identity.
    fn created_channel(&self) -> BoxFuture<'static, Result<bool, String>>;
    fn network(&self) -> Arc<Network>;
    fn update(&self);
    /// `markAccountUsed()`: before a record reaches the log.
    fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>>;
    /// `readSealedPending()`: the queued records that the open identity unseals.
    fn sealed_pending(&self) -> BoxFuture<'static, Vec<SealedPending>>;
    /// `clearSealedPending(lines)`.
    fn clear_sealed_pending(&self, lines: Vec<String>) -> BoxFuture<'static, ()>;
}

/// `scheduleFlush`: one flush of the sealed queue at a time; a request during it runs it again.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flush {
    Idle,
    Running,
    Again,
}

#[derive(Default)]
struct State {
    store: Option<Corestore>,
    bee: Option<Arc<Autobee>>,
    wakeup: Option<Arc<WakeupSwarm>>,
    account_key: String,
    blind_mirror: bool,
    /// The creator's account log has two histories: other devices take nothing that is written
    /// after it.
    damaged: bool,
    last_join: bool,
    current_topic: Option<[u8; 32]>,
    writer_cores: HashMap<String, Session>,
    auth_peers: HashSet<u64>,
    pending_nonces: HashMap<u64, PendingAuth>,
    served: HashMap<u64, ServeHandle>,
}

impl State {
    /// `getSession`: the bee that auth and replication may use. A damaged log has none: on the
    /// network it only meets the other history again.
    fn session(&self) -> Option<&Arc<Autobee>> {
        self.bee.as_ref().filter(|_| !self.damaged)
    }

    /// `accountProblem`.
    fn problem(&self) -> &'static str {
        if self.damaged {
            return "log-damaged";
        }
        match &self.bee {
            Some(bee) if !self.blind_mirror && !bee.writable() && view_is_empty(bee) => {
                "waits-for-device"
            }
            _ => "",
        }
    }
}

/// What one `openUnlocked` opens.
struct Opening<'a> {
    vault: Option<&'a VaultIdentity>,
    target: &'a str,
    blind: bool,
    /// This open links a device: it never founds the account.
    joining: bool,
    /// `lockEpoch` when the open began.
    epoch: u64,
}

/// An account bee that is open, but not on the network yet.
struct Opened {
    bee: Arc<Autobee>,
    topic: [u8; 32],
    /// The events of the genesis core.
    events: broadcast::Receiver<CoreEvent>,
    damaged: bool,
}

type ChangeListener = Box<dyn Fn() + Send + Sync>;

/// The nonces of an auth that a peer began, and the session (bee) it began in.
type PendingAuth = ([u8; 32], [u8; 32], Arc<Autobee>);

/// An auth this device began on a connection under a session: on every way it ends, a restart
/// that outran it starts it again (`reauth_if_stale`).
struct ReauthOnEnd<'a>(&'a AccountSync, &'a ConnectionHandle, Arc<Autobee>);

impl Drop for ReauthOnEnd<'_> {
    fn drop(&mut self) {
        self.0.reauth_if_stale(self.1, &self.2);
    }
}

/// Private Account Sync Autobee subsystem.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AccountEpoch {
    generation: u64,
    provisional_owner: Option<u64>,
}

pub struct AccountSync {
    weak: Weak<AccountSync>,
    opts: AccountOptions,
    host: Arc<dyn AccountHost>,
    lifecycle: tokio::sync::Mutex<()>,
    writer_sync: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    last_sync_at: AtomicU64,
    flush: Mutex<Flush>,
    /// Monotonic account session generation and provisional flag: suppresses account change
    /// notifications and rejects stale/provisional provider-config sync until pairing commits or
    /// rolls back.
    epoch: Mutex<AccountEpoch>,
    /// `lockEpoch`: bumped by every vault lock before it waits for the lifecycle lock, so an open
    /// that is still running stops before it joins the swarm.
    lock_epoch: AtomicU64,
    changes: watch::Sender<u64>,
    listeners: Mutex<Vec<(u64, ChangeListener)>>,
    next_listener: AtomicU64,
    conn_unlisten: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

async fn applied(bee: &Autobee) {
    let _ = tokio::time::timeout(APPLIED_TIMEOUT, bee.update()).await;
}

fn group_account_records(
    decrypted: Vec<(String, Value, u64, u64, String)>,
    tombstones: Map<String, Value>,
) -> AccountState {
    let mut out = AccountState {
        tombstones,
        ..AccountState::default()
    };
    for (k, v, rev, ts, writer) in decrypted {
        out.raw.insert(
            k.clone(),
            json!({
                "value": v,
                "rev": rev,
                "ts": ts,
                "writer": writer,
            }),
        );
        if k.starts_with("source:") {
            out.sources.push(v);
        } else if k.starts_with("meta:") {
            out.meta_sources.push(v);
        } else if let Some(rest) = k.strip_prefix("watch:") {
            out.watch_history.insert(rest.to_owned(), v);
        } else if k == "music:state" {
            out.music_state = Some(v);
        } else if k.starts_with("discover:") {
            out.discover_creators.push(v);
        } else if let Some(rest) = k.strip_prefix("access:") {
            out.access_keys.insert(rest.to_owned(), v);
        } else if k == "soulseek:config" {
            out.soulseek = Some(v);
        } else if k == "external:config" {
            out.external_config = Some(v);
        } else if k.starts_with("shelf:") {
            out.visited_shelves.push(v);
        } else if k == "prefs:network" {
            out.network_prefs = Some(v);
        } else if let Some(rest) = k.strip_prefix("art:") {
            out.album_art.insert(rest.to_owned(), v);
        } else if let Some(rest) = k.strip_prefix("device:") {
            out.devices.insert(rest.to_owned(), v);
        }
    }
    out
}

impl AccountSync {
    /// Creates the subsystem, registers its connection listener, and opens immediately when an
    /// unlocked vault or blind-mirror config is available.
    pub async fn create(
        opts: AccountOptions,
        host: Arc<dyn AccountHost>,
    ) -> Result<Arc<Self>, String> {
        let (changes, _rx) = watch::channel(0u64);
        let acc = Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            opts,
            host,
            lifecycle: tokio::sync::Mutex::new(()),
            writer_sync: tokio::sync::Mutex::new(()),
            state: Mutex::new(State::default()),
            last_sync_at: AtomicU64::new(0),
            flush: Mutex::new(Flush::Idle),
            epoch: Mutex::new(AccountEpoch {
                generation: 1,
                provisional_owner: None,
            }),
            lock_epoch: AtomicU64::new(0),
            changes,
            listeners: Mutex::new(Vec::new()),
            next_listener: AtomicU64::new(0),
            conn_unlisten: Mutex::new(None),
        });

        let weak_conn = acc.weak.clone();
        let unlisten = acc.host.network().on_connection(Arc::new(move |conn| {
            if let Some(acc) = weak_conn.upgrade() {
                acc.on_peer_connection(conn);
            }
        }));
        *lock(&acc.conn_unlisten) = Some(unlisten);

        acc.open().await?;
        Ok(acc)
    }

    /// Subscribes to account sync changes as a `watch::Receiver`.
    pub fn onchange(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    /// `onChange(fn)`: callback invoked whenever account sync state updates.
    pub fn on_change(&self, cb: ChangeListener) -> Box<dyn Fn() + Send + Sync> {
        let id = self.next_listener.fetch_add(1, Ordering::AcqRel) + 1;
        lock(&self.listeners).push((id, cb));
        let weak = self.weak.clone();
        Box::new(move || {
            if let Some(acc) = weak.upgrade() {
                lock(&acc.listeners).retain(|(kept, _)| *kept != id);
            }
        })
    }

    /// Enters provisional (pre-verdict pairing) mode owned by `token` and advances the monotonic
    /// session generation so in-flight committed operations abort.
    pub fn enter_provisional(&self, token: u64) {
        let mut epoch = lock(&self.epoch);
        epoch.generation = epoch.generation.wrapping_add(1);
        epoch.provisional_owner = Some(token);
    }

    /// Returns true while a provisional candidate account session is being verified.
    pub fn is_provisional(&self) -> bool {
        lock(&self.epoch).provisional_owner.is_some()
    }

    /// Returns the monotonic committed session generation, or `None` while provisional.
    pub fn committed_generation(&self) -> Option<u64> {
        let epoch = *lock(&self.epoch);
        epoch
            .provisional_owner
            .is_none()
            .then_some(epoch.generation)
    }

    fn check_generation(&self, expected_gen: Option<u64>) -> Result<(), String> {
        if let Some(expected) = expected_gen {
            let epoch = *lock(&self.epoch);
            if epoch.provisional_owner.is_some() || epoch.generation != expected {
                return Err("Account sync session is provisional or changed".to_owned());
            }
        }
        Ok(())
    }

    /// Commits a verified candidate account session owned by `token` and publishes deferred change
    /// notifications. Returns `false` without clearing provisional state if `token` is stale.
    pub fn commit_provisional(&self, token: u64) -> bool {
        {
            let mut epoch = lock(&self.epoch);
            if epoch.provisional_owner != Some(token) {
                return false;
            }
            epoch.generation = epoch.generation.wrapping_add(1);
            epoch.provisional_owner = None;
        }
        self.notify_change();
        true
    }

    fn notify_change(&self) {
        if lock(&self.epoch).provisional_owner.is_some() {
            return;
        }
        self.last_sync_at.store(now_ms(), Ordering::Release);
        self.changes.send_modify(|n| *n += 1);
        {
            let guard = lock(&self.listeners);
            for (_, cb) in guard.iter() {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cb));
            }
        }
        self.schedule_flush();
        self.host.update();
    }

    fn auth_key_for_session(&self) -> Option<[u8; 32]> {
        let blind = lock(&self.state).blind_mirror;
        if blind && let Some(key) = self.opts.account_auth_key {
            return Some(key);
        }
        if let Some(mut vault) = self.host.vault() {
            let key = vault.account_auth_key;
            vault.zeroize();
            return Some(key);
        }
        None
    }

    /// Lists `conn_id` among the authenticated peers of the open session, unless it is not
    /// `session`, the one its auth began in: an auth that a close or a rollback outlived never
    /// joins the session after it.
    fn join_session(
        &self,
        conn_id: u64,
        session: &Arc<Autobee>,
    ) -> Option<(Corestore, Arc<Autobee>, Arc<WakeupSwarm>, bool)> {
        let mut st = lock(&self.state);
        let bee = st
            .session()
            .filter(|bee| Arc::ptr_eq(bee, session))
            .cloned()?;
        let (store, wakeup) = (st.store.clone()?, st.wakeup.clone()?);
        let inserted = st.auth_peers.insert(conn_id);
        Some((store, bee, wakeup, inserted))
    }

    fn attach_replicated_conn(&self, conn: &ConnectionHandle, session: &Arc<Autobee>) -> bool {
        if conn.destroyed() {
            return false;
        }
        let conn_id = conn.id();
        let Some((store, bee, wakeup, inserted)) = self.join_session(conn_id, session) else {
            return false;
        };
        if inserted {
            self.host.network().replication().attach_secondary_store(
                conn.mux(),
                &store,
                &wakeup,
                |mux| bee.wakeup.add_stream(mux),
            );
            let weak = self.weak.clone();
            let mux = conn.mux().clone();
            tokio::spawn(async move {
                mux.closed().await;
                if let Some(acc) = weak.upgrade() {
                    let mut st = lock(&acc.state);
                    st.auth_peers.remove(&conn_id);
                    st.pending_nonces.remove(&conn_id);
                    st.served.remove(&conn_id);
                }
            });
        }
        bee.wakeup.request_lookup();
        let bee_update = bee.clone();
        tokio::spawn(async move {
            let _ = bee_update.update().await;
        });
        self.notify_change();
        true
    }

    /// The answering side. A channel this device opens needs it too: when both sides start auth at
    /// the same time, protomux joins the two opens into one channel, and each side asks the other
    /// on it.
    fn answering(&self, conn: &ConnectionHandle) -> ControlHandlers {
        // The session the served handshake began in.
        let began: Arc<Mutex<Option<Arc<Autobee>>>> = Arc::default();
        let weak = self.weak.clone();
        let conn_for_handler = conn.clone();
        let began_in = Arc::clone(&began);
        let on_request: RequestHandler = Arc::new(move |op, body, _ctrl: Control| {
            let weak = weak.clone();
            let conn = conn_for_handler.clone();
            let began = Arc::clone(&began_in);
            Box::pin(async move {
                let Some(acc) = weak.upgrade() else {
                    return Err("Account sync unavailable".to_owned());
                };
                match (op, body) {
                    (0, Body::AccountAuthHello(AccountAuthHello { nonce: nonce_a })) => {
                        let Some(mut auth_key) = acc.auth_key_for_session() else {
                            return Err("Account sync unavailable".to_owned());
                        };
                        let session = lock(&acc.state).session().cloned();
                        let remote_pub = crate::traffic::Connection::remote_public_key(&conn);
                        let (Some(session), Some(remote_pub)) = (session, remote_pub) else {
                            auth_key.zeroize();
                            return Err("Account sync unavailable".to_owned());
                        };
                        let local_pub = acc.host.network().peer_key();
                        let nonce_b: [u8; 32] = rand::random();
                        *lock(&began) = Some(session.clone());
                        lock(&acc.state)
                            .pending_nonces
                            .insert(conn.id(), (nonce_a, nonce_b, session));
                        let mac = compute_account_auth_mac(
                            &auth_key,
                            "resp",
                            &remote_pub,
                            &local_pub,
                            &nonce_a,
                            &nonce_b,
                        );
                        auth_key.zeroize();
                        Ok(AccountAuthChallenge {
                            nonce: nonce_b,
                            mac,
                        }
                        .into())
                    }
                    (
                        1,
                        Body::AccountAuthConfirm(AccountAuthConfirm {
                            nonce_a,
                            nonce_b,
                            mac,
                        }),
                    ) => {
                        let saved = lock(&acc.state).pending_nonces.remove(&conn.id());
                        let has_session = lock(&acc.state).session().is_some();
                        let Some(mut auth_key) = acc.auth_key_for_session() else {
                            return Ok(AccountAuthAck { ok: false }.into());
                        };
                        let (Some((saved_a, saved_b, session)), Some(remote_pub)) =
                            (saved, crate::traffic::Connection::remote_public_key(&conn))
                        else {
                            auth_key.zeroize();
                            return Ok(AccountAuthAck { ok: false }.into());
                        };
                        if !has_session
                            || !ct_eq_32(&saved_a, &nonce_a)
                            || !ct_eq_32(&saved_b, &nonce_b)
                        {
                            auth_key.zeroize();
                            return Ok(AccountAuthAck { ok: false }.into());
                        }
                        let local_pub = acc.host.network().peer_key();
                        let expected = compute_account_auth_mac(
                            &auth_key,
                            "init",
                            &remote_pub,
                            &local_pub,
                            &nonce_a,
                            &nonce_b,
                        );
                        auth_key.zeroize();
                        if !ct_eq_32(&expected, &mac) {
                            return Ok(AccountAuthAck { ok: false }.into());
                        }
                        let ok = acc.attach_replicated_conn(&conn, &session);
                        Ok(AccountAuthAck { ok }.into())
                    }
                    _ => Err("Unknown account auth op".to_owned()),
                }
            })
        });

        let on_close: OpenHandler = {
            let weak = self.weak.clone();
            let conn = conn.clone();
            Arc::new(move |_: Control| {
                if let (Some(acc), Some(session)) = (weak.upgrade(), lock(&began).take()) {
                    acc.reauth_if_stale(&conn, &session);
                }
            })
        };
        ControlHandlers {
            handled: 0b11,
            on_request: Some(on_request),
            on_event: None,
            on_open: None,
            on_close: Some(on_close),
        }
    }

    fn serve_auth_on_conn(&self, conn: &ConnectionHandle) {
        if conn.destroyed() {
            return;
        }
        let conn_id = conn.id();
        {
            let st = lock(&self.state);
            if st.session().is_none() || st.served.contains_key(&conn_id) {
                return;
            }
        }
        let handle = serve_channel(conn.mux(), &ACCOUNT_AUTH_SPEC, self.answering(conn));
        {
            let mut st = lock(&self.state);
            if st.session().is_none() {
                drop(handle);
                return;
            }
            st.served.insert(conn_id, handle);
        }
        let weak = self.weak.clone();
        let mux = conn.mux().clone();
        tokio::spawn(async move {
            mux.closed().await;
            if let Some(acc) = weak.upgrade() {
                let mut st = lock(&acc.state);
                st.served.remove(&conn_id);
                st.pending_nonces.remove(&conn_id);
                st.auth_peers.remove(&conn_id);
            }
        });
    }

    /// A handshake begun under `session` that a restart outran attaches nothing, and the
    /// restart's own auth found its channel still open: once that channel closed, auth starts
    /// again under the current session.
    fn reauth_if_stale(&self, conn: &ConnectionHandle, session: &Arc<Autobee>) {
        let stale = {
            let st = lock(&self.state);
            !st.auth_peers.contains(&conn.id())
                && st.session().is_some_and(|bee| !Arc::ptr_eq(bee, session))
        };
        if stale && let Some(acc) = self.weak.upgrade() {
            let conn = conn.clone();
            tokio::spawn(async move { acc.initiate_auth_on_conn(conn, true).await });
        }
    }

    async fn initiate_auth_on_conn(&self, conn: ConnectionHandle, force: bool) {
        // A peer of an earlier version answers nothing on a channel that it opened, and does not
        // try again. Its serving side answers the next one.
        if self.auth_unanswered(&conn, force).await {
            self.auth_unanswered(&conn, true).await;
        }
    }

    /// One handshake; whether the peer's end of the channel answers no request.
    async fn auth_unanswered(&self, conn: &ConnectionHandle, force: bool) -> bool {
        if conn.destroyed() {
            return false;
        }
        let Some(mut auth_key) = self.auth_key_for_session() else {
            return false;
        };
        let session = {
            let st = lock(&self.state);
            st.session()
                .filter(|_| !st.auth_peers.contains(&conn.id()))
                .cloned()
        };
        let (Some(session), Some(remote_pub)) =
            (session, crate::traffic::Connection::remote_public_key(conn))
        else {
            auth_key.zeroize();
            return false;
        };
        let _reauth = ReauthOnEnd(self, conn, session.clone());
        let local_pub = self.host.network().peer_key();
        if !force && local_pub <= remote_pub {
            auth_key.zeroize();
            return false;
        }

        let Ok(ctrl) = open_channel(
            conn.mux(),
            &ACCOUNT_AUTH_SPEC,
            self.answering(conn),
            AUTH_TIMEOUT,
        )
        .await
        else {
            auth_key.zeroize();
            return false;
        };

        let nonce_a: [u8; 32] = rand::random();
        let res = match ctrl
            .call(0, AccountAuthHello { nonce: nonce_a }.into(), AUTH_TIMEOUT)
            .await
        {
            Ok(Body::AccountAuthChallenge(challenge)) => challenge,
            res => {
                auth_key.zeroize();
                ctrl.close();
                return res.is_err_and(|err| err.code.as_deref() == Some("UNKNOWN_OP"));
            }
        };

        let expected_resp = compute_account_auth_mac(
            &auth_key,
            "resp",
            &local_pub,
            &remote_pub,
            &nonce_a,
            &res.nonce,
        );
        if !ct_eq_32(&expected_resp, &res.mac) {
            auth_key.zeroize();
            ctrl.close();
            return false;
        }

        let mac_a = compute_account_auth_mac(
            &auth_key,
            "init",
            &local_pub,
            &remote_pub,
            &nonce_a,
            &res.nonce,
        );
        auth_key.zeroize();

        let ok = matches!(
            ctrl.call(
                1,
                AccountAuthConfirm {
                    nonce_a,
                    nonce_b: res.nonce,
                    mac: mac_a,
                }
                .into(),
                AUTH_TIMEOUT,
            )
            .await,
            Ok(Body::AccountAuthAck(AccountAuthAck { ok: true }))
        );
        if ok {
            self.attach_replicated_conn(conn, &session);
        }
        ctrl.close();
        false
    }

    fn on_peer_connection(&self, conn: ConnectionHandle) {
        if lock(&self.state).session().is_none() {
            return;
        }
        self.serve_auth_on_conn(&conn);
        if let Some(acc) = self.weak.upgrade() {
            tokio::spawn(async move {
                acc.initiate_auth_on_conn(conn, false).await;
            });
        }
    }

    fn spawn_sync_writer_cores(&self) {
        if let Some(acc) = self.weak.upgrade() {
            tokio::spawn(async move {
                acc.sync_writer_cores().await;
            });
        }
    }

    async fn sync_writer_cores(&self) {
        let _serial = self.writer_sync.lock().await;
        if self.host.closing() {
            return;
        }
        let (bee, store, acc_key) = {
            let st = lock(&self.state);
            let (Some(bee), Some(store)) = (st.bee.clone(), st.store.clone()) else {
                return;
            };
            (bee, store, st.account_key.clone())
        };
        let mut wanted = HashSet::new();
        let mut stream = bee.view.view().range(RangeOptions {
            gte: Some(Bytes::from_static(b"writer/")),
            lt: Some(Bytes::from_static(b"writer/\xff")),
            ..RangeOptions::default()
        });
        while let Ok(Some(entry)) = stream.next().await {
            let key_str = String::from_utf8_lossy(&entry.key);
            if let Some(w_hex) = key_str.strip_prefix("writer/")
                && is_hex64(w_hex)
                && w_hex != acc_key
            {
                wanted.insert(w_hex.to_owned());
            }
        }
        if self.host.closing() {
            return;
        }
        let stale: Vec<Session> = {
            let mut st = lock(&self.state);
            let stale_keys: Vec<String> = st
                .writer_cores
                .keys()
                .filter(|k| !wanted.contains(*k))
                .cloned()
                .collect();
            stale_keys
                .into_iter()
                .filter_map(|k| st.writer_cores.remove(&k))
                .collect()
        };
        for core in stale {
            core.close();
        }
        for hex in wanted {
            if self.host.closing() || lock(&self.state).writer_cores.contains_key(&hex) {
                continue;
            }
            let Some(key) = parse_hex32(&hex) else {
                continue;
            };
            let mut opts = StoreGetOptions::key(key);
            opts.inactive = true;
            if let Ok(session) = store.get(opts).await {
                let mut st = lock(&self.state);
                if st.store.is_some() {
                    st.writer_cores.insert(hex, session);
                } else {
                    session.close();
                }
            }
        }
    }

    async fn close_unlocked(&self) {
        let (topic, served, writer_cores, bee, wakeup, store) = {
            let mut st = lock(&self.state);
            let topic = st.current_topic.take();
            let served = std::mem::take(&mut st.served);
            st.pending_nonces.clear();
            st.auth_peers.clear();
            let writer_cores: Vec<Session> = st
                .writer_cores
                .drain()
                .map(|(_, session)| session)
                .collect();
            let bee = st.bee.take();
            let wakeup = st.wakeup.take();
            let store = st.store.take();
            st.account_key.clear();
            st.blind_mirror = false;
            st.damaged = false;
            (topic, served, writer_cores, bee, wakeup, store)
        };
        if store.is_some() {
            let mut epoch = lock(&self.epoch);
            epoch.generation = epoch.generation.wrapping_add(1);
        }
        drop(served);
        if let Some(topic) = topic {
            let net = self.host.network();
            net.release_lan_topic(ACCOUNT_LAN_TOPIC_ID);
            if !self.host.closing() {
                let _ =
                    tokio::time::timeout(Duration::from_secs(2), net.swarm().leave(topic)).await;
            }
        }
        for c in writer_cores {
            c.close();
        }
        if let Some(wk) = wakeup {
            if !self.host.closing() {
                self.host
                    .network()
                    .replication()
                    .detach_secondary_store(&wk);
            }
            wk.destroy();
        }
        if let Some(bee) = bee {
            let _ = bee.close().await;
        }
        if let Some(store) = store {
            store.close().await;
        }
    }

    /// Whether a vault lock or a node close landed since `lockEpoch` was `epoch`.
    fn open_cancelled(&self, epoch: u64) -> bool {
        self.host.closing() || self.lock_epoch.load(Ordering::Acquire) != epoch
    }

    /// `foundsAccount`: this store founded the account of the active identity, or founds it now.
    /// Only the device that created the account's channel may found it: every linked device can
    /// derive the same key pair.
    async fn founds_account(
        &self,
        store: &Corestore,
        found: &AccountNamespace,
        opening: &Opening<'_>,
    ) -> Result<bool, String> {
        let target = opening.target;
        if found.has_local && found.local_hex == target {
            return Ok(true);
        }
        let mut names = ["account".to_owned(), format!("account:{target}")];
        if !found.legacy {
            names.reverse();
        }
        // A linked device could write in the creator's account log before this rule: the log alone
        // proves nothing.
        let opened =
            founder::store_signs_genesis(store, &names, target, self.host.created_channel())
                .await?;
        if opened.signs_genesis {
            return Ok(true);
        }
        if opened.joined || found.has_local || opening.joining {
            return Ok(false);
        }
        Ok(self.host.created_channel().await? && !founder::holds_blocks(store, target).await?)
    }

    /// Opens the account's bee in `store`, as its founder only when `foundsAccount` says so.
    /// `None` when a lock or a close stopped it. The caller then closes `store`, which closes the
    /// namespaces too.
    async fn open_bee(
        &self,
        store: &Corestore,
        wakeup: &Arc<WakeupSwarm>,
        opening: &Opening<'_>,
    ) -> Result<Option<Opened>, String> {
        let topic = account_topic(opening.target).map_err(|e| e.to_string())?;
        let founded = self.host.founded_key();
        let found = select_namespace(
            store,
            &founded,
            opening.vault.map(|vault| vault.channel_key.as_str()),
            opening.target,
        )
        .await?;
        if self.open_cancelled(opening.epoch) {
            return Ok(None);
        }
        // The app also requires `!identity.isGuest()`; a guest has no vault.
        let founds = !opening.blind
            && opening.vault.is_some()
            && self.founds_account(store, &found, opening).await?;
        // A lock wipes the keys that the founder path below signs with.
        if self.open_cancelled(opening.epoch) {
            return Ok(None);
        }
        let founder = opening.vault.filter(|_| founds);

        let weak = self.weak.clone();
        let apply = AccountApply::new(opening.target)
            .with_key_pair(founder.map(|vault| vault.account_key_pair.clone()))
            .with_update(Arc::new(move || {
                if let Some(acc) = weak.upgrade() {
                    acc.spawn_sync_writer_cores();
                    acc.notify_change();
                }
            }));
        let key = if founds {
            None
        } else {
            parse_hex32(opening.target)
        };
        let bee = Autobee::open_with_wakeup(&found.ns, key, Arc::new(apply), wakeup.clone())
            .await
            .map_err(|e| e.to_string())?;
        match self.settle_bee(store, &bee, founder, opening).await {
            Ok(Some((events, damaged))) => Ok(Some(Opened {
                bee,
                topic,
                events,
                damaged,
            })),
            stopped => {
                if let Err(err) = bee.close().await {
                    eprintln!("closing the account bee of a stopped open failed: {err}");
                }
                stopped.map(|_| None)
            }
        }
    }

    /// Reads the damage mark of an open bee, and writes the init of an account this device founds.
    /// Returns the events of the genesis core and the mark; `None` when a lock or a close stopped
    /// it.
    async fn settle_bee(
        &self,
        store: &Corestore,
        bee: &Autobee,
        founder: Option<&VaultIdentity>,
        opening: &Opening<'_>,
    ) -> Result<Option<(broadcast::Receiver<CoreEvent>, bool)>, String> {
        // Subscribed before the mark is read, so no conflict is lost between the two.
        let events = bee.bootstrap.events();
        let damaged = founder::is_marked_damaged(store, opening.target).await?;
        if self.open_cancelled(opening.epoch) {
            return Ok(None);
        }
        // `signsGenesis(accountBee)`: a retried Create reopens a bootstrap first opened by key,
        // whose session stays read-only, while its local writer signs the genesis core.
        if let Some(vault) = founder
            && bee.local.length() == 0
            && bee.local.writable()
            && *bee.local.key() == bee.key
        {
            let init_op = json!({ "type": "init", "owner": vault.owner_public_key });
            let bytes = Bytes::from(serde_json::to_vec(&init_op).expect("init op serializes"));
            if crate::account_apply::decode_account_op(&bytes).is_none() {
                return Err("Rejected invalid account init op".to_owned());
            }
            founder::record_creator(bee).await?;
            bee.append(vec![bytes], false)
                .await
                .map_err(|e| e.to_string())?;
            let _ = bee.updated().await;
        }
        // The lock's or the close's cleanup waits behind this open, but the swarm can already be
        // gone.
        if self.open_cancelled(opening.epoch) {
            return Ok(None);
        }
        Ok(Some((events, damaged)))
    }

    /// `watchDamage`: waits for a second signed history of the genesis core. It holds the account
    /// and the bee weakly, so it keeps no store open. The boxed type ends the cycle of an open that
    /// spawns this and is awaited by it.
    fn watch_damage(
        account: Weak<AccountSync>,
        watched: Weak<Autobee>,
        mut events: broadcast::Receiver<CoreEvent>,
    ) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            loop {
                match events.recv().await {
                    Ok(CoreEvent::Conflict { .. }) => {
                        if let Some(acc) = account.upgrade() {
                            acc.on_damage(&watched).await;
                        }
                        return;
                    }
                    Ok(CoreEvent::Close) | Err(broadcast::error::RecvError::Closed) => return,
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                }
            }
        })
    }

    /// `onDamage`: hypercore forgets the damage when the log closes, so the store remembers it. The
    /// bee is dead after the conflict; a new one can still read what was saved, without the
    /// network. Without a saved mark a new bee would take writes again, so the bee then stays.
    async fn on_damage(&self, watched: &Weak<Autobee>) {
        let _guard = self.lifecycle.lock().await;
        let (store, key, join) = {
            let mut st = lock(&self.state);
            let same = st
                .bee
                .as_ref()
                .is_some_and(|bee| std::ptr::eq(Arc::as_ptr(bee), watched.as_ptr()));
            let Some(store) = st.store.clone().filter(|_| same) else {
                return;
            };
            st.damaged = true;
            (store, st.account_key.clone(), st.last_join)
        };
        eprintln!("account log damaged: key={key}");
        let marked = founder::mark_damaged(&store, &key).await;
        drop(store);
        let reopened = match marked {
            Ok(()) => {
                self.close_unlocked().await;
                self.open_unlocked(join).await
            }
            Err(err) => Err(err),
        };
        if let Err(err) = reopened {
            eprintln!("damaged account log not closed cleanly: {err}");
        }
        self.notify_change();
    }

    async fn open_unlocked(&self, join: bool) -> Result<(), String> {
        if self.host.closing() {
            return Ok(());
        }
        // A vault lock or a node close that lands during this open stops it before it keeps a
        // store or joins the swarm.
        let epoch = self.lock_epoch.load(Ordering::Acquire);
        let mut id_vault = self.host.vault();
        let explicit_key = self.opts.account_key.trim().to_lowercase();
        let has_explicit_mirror = self.opts.blind_mirror_account
            && is_hex64(&explicit_key)
            && self.opts.account_auth_key.is_some();
        let can_blind = has_explicit_mirror
            && id_vault
                .as_ref()
                .is_none_or(|v| v.account_key != explicit_key);
        if id_vault.is_none() && !can_blind {
            return Ok(());
        }
        let target_acc_key = if can_blind {
            explicit_key
        } else {
            id_vault
                .as_ref()
                .expect("checked above")
                .account_key
                .clone()
        };
        {
            let st = lock(&self.state);
            if st.store.is_some()
                && st.account_key == target_acc_key
                && st.blind_mirror == can_blind
            {
                wipe(&mut id_vault);
                return Ok(());
            }
        }
        self.close_unlocked().await;
        if self.open_cancelled(epoch) {
            wipe(&mut id_vault);
            return Ok(());
        }

        let acc_dir = self.opts.storage.join("account-store");
        let store = match Corestore::open_with_options(
            &acc_dir,
            hypercore::storage::StoreOptions {
                wal: self.opts.wal,
                ..Default::default()
            },
        ) {
            Ok(s) => s,
            Err(err) => {
                wipe(&mut id_vault);
                return Err(err.to_string());
            }
        };
        let account_wakeup = self.host.network().replication().routed_wakeup_swarm();
        let opened = self
            .open_bee(
                &store,
                &account_wakeup,
                &Opening {
                    vault: id_vault.as_ref(),
                    target: &target_acc_key,
                    blind: can_blind,
                    joining: self.opts.join || join,
                    epoch,
                },
            )
            .await;
        wipe(&mut id_vault);
        let Opened {
            bee,
            topic,
            events,
            damaged,
        } = match opened {
            Ok(Some(opened)) => opened,
            stopped => {
                account_wakeup.destroy();
                store.close().await;
                return stopped.map(|_| ());
            }
        };

        let net = self.host.network();
        // A damaged log stays off the network: there it only meets the other history again.
        let join_topic = !damaged && !net.private_routing();
        let watched = Arc::downgrade(&bee);
        {
            let mut st = lock(&self.state);
            st.store = Some(store);
            st.bee = Some(bee);
            st.wakeup = Some(account_wakeup);
            st.account_key = target_acc_key;
            st.blind_mirror = can_blind;
            st.damaged = damaged;
            st.last_join = join;
            if join_topic {
                st.current_topic = Some(topic);
            }
        }
        if damaged {
            return Ok(());
        }
        tokio::spawn(Self::watch_damage(self.weak.clone(), watched, events));
        if join_topic {
            net.join_lan_topic(ACCOUNT_LAN_TOPIC_ID, topic);
            let mut opts = peeroxide::JoinOpts::default();
            opts.server = true;
            opts.client = true;
            let _ = net.swarm().join(topic, opts).await;
        }
        for conn in net.connections() {
            self.serve_auth_on_conn(&conn);
            if let Some(acc) = self.weak.upgrade() {
                tokio::spawn(async move {
                    acc.initiate_auth_on_conn(conn, true).await;
                });
            }
        }
        self.notify_change();
        Ok(())
    }

    /// Serialized open.
    pub async fn open(&self) -> Result<(), String> {
        self.open_with(false).await
    }

    /// Serialized `open({ join })`: a device that pairing has just linked opens the account as a
    /// joiner, never as its founder.
    pub async fn open_with(&self, join: bool) -> Result<(), String> {
        let _guard = self.lifecycle.lock().await;
        self.open_unlocked(join).await
    }

    /// Called when the vault locks: closes the Account Sync store & Autobee immediately.
    pub async fn on_vault_lock(&self) {
        self.lock_epoch.fetch_add(1, Ordering::AcqRel);
        let _guard = self.lifecycle.lock().await;
        self.close_unlocked().await;
    }

    /// Reconciles Account Sync after rolling back a candidate seed switch: always closes the
    /// candidate session (leaving its swarm/LAN topic) while still provisional, reopens the
    /// restored identity's account if `reopen` is true (a no-op for a former guest or locked
    /// vault), then clears the provisional gate and notifies listeners.
    pub async fn reconcile_after_rollback(
        &self,
        token: u64,
        reopen: bool,
        prior_join: bool,
    ) -> Result<(), String> {
        let _guard = self.lifecycle.lock().await;
        if lock(&self.epoch).provisional_owner != Some(token) {
            return Ok(());
        }
        self.close_unlocked().await;
        let res = if reopen {
            self.open_unlocked(prior_join).await
        } else {
            Ok(())
        };
        let cleared = {
            let mut epoch = lock(&self.epoch);
            if epoch.provisional_owner == Some(token) {
                epoch.generation = epoch.generation.wrapping_add(1);
                epoch.provisional_owner = None;
                true
            } else {
                false
            }
        };
        if cleared {
            self.notify_change();
        }
        res
    }

    /// Returns whether the currently open session was opened in join mode.
    pub fn is_join_session(&self) -> bool {
        lock(&self.state).last_join
    }

    /// Called when the vault unlocks: reopens Account Sync and starts a flush of the sealed queue.
    pub async fn on_vault_unlock(&self) {
        let _ = self.open().await;
        self.schedule_flush();
    }

    /// Final teardown on node close.
    pub async fn close(&self) {
        if let Some(unlisten) = lock(&self.conn_unlisten).take() {
            unlisten();
        }
        let _guard = self.lifecycle.lock().await;
        self.close_unlocked().await;
    }

    /// Runs a pre-append read of the account view until it ends or the account closes. A read of
    /// a block no peer serves waits with no limit; `appendOp` in `src/node/account.js` reads a view
    /// snapshot that the closing session ends.
    async fn until_closed<T>(&self, read: impl Future<Output = T>) -> Result<T, String> {
        let mut read = std::pin::pin!(read);
        loop {
            if self.host.closing() || lock(&self.state).bee.is_none() {
                return Err("Account sync closed before write was durable".to_owned());
            }
            if let Ok(done) = tokio::time::timeout(APPLIED_TIMEOUT, read.as_mut()).await {
                return Ok(done);
            }
        }
    }

    async fn append_op(&self, op: Value) -> Result<(), String> {
        self.append_op_with_generation(op, None).await
    }

    async fn append_op_with_generation(
        &self,
        mut op: Value,
        expected_gen: Option<u64>,
    ) -> Result<(), String> {
        self.check_generation(expected_gen)?;
        let (bee, acc_key, auth_peers) = {
            let st = lock(&self.state);
            self.check_generation(expected_gen)?;
            if st.damaged {
                return Err(LOG_DAMAGED.to_owned());
            }
            let Some(bee) = st.bee.clone() else {
                return Err("Account sync requires an unlocked vault".to_owned());
            };
            (bee, st.account_key.clone(), st.auth_peers.len())
        };
        if !can_index(&bee, auth_peers + self.host.network().connections().len()) {
            return Err("Account sync requires a connected peer to index first write".to_owned());
        }
        let Some(mut id_vault) = self.host.vault() else {
            return Err("Account sync requires an unlocked vault".to_owned());
        };
        if let Err(err) = self.check_generation(expected_gen) {
            id_vault.zeroize();
            return Err(err);
        }
        let writer_hex = hex_encode(bee.local.key());
        let writable = bee.writable();
        let is_claim = op.get("type").and_then(Value::as_str) == Some("claim");
        if !writable && !is_claim {
            let sig = id_vault.sign_claim(&acc_key, &writer_hex);
            if let Value::Object(map) = &mut op {
                map.insert("claim".to_owned(), Value::String(sig));
            }
        }
        id_vault.zeroize();

        let text = serde_json::to_string(&op).map_err(|e| e.to_string())?;
        let raw = Bytes::from(text.into_bytes());
        let Some(decoded) = crate::account_apply::decode_account_op(&raw) else {
            return Err("Rejected invalid account op".to_owned());
        };
        let op_type = decoded
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        self.check_generation(expected_gen)?;

        // Pre-append `dry_run` guard: prevent invalid, unauthorized, or stale-rev no-op ops
        // from growing the account writer core.
        if writable {
            let would_mutate = self
                .until_closed(bee.dry_run(vec![raw.clone()], false))
                .await?
                .map_err(|e| e.to_string())?;
            if !would_mutate {
                return Err(format!(
                    "Account op '{op_type}' rejected by pre-append dry_run"
                ));
            }
        } else if bee.view.view().head().is_some_and(|head| head.length > 0)
            && self
                .until_closed(bee.view.view().get(b"meta/owner"))
                .await?
                .ok()
                .flatten()
                .is_some()
        {
            let would_mutate = self
                .until_closed(bee.dry_run(vec![raw.clone()], true))
                .await?
                .map_err(|e| e.to_string())?;
            if !would_mutate {
                return Err(format!(
                    "Optimistic account op '{op_type}' rejected by pre-append dry_run"
                ));
            }
        }

        self.host.mark_account_used().await?;
        self.check_generation(expected_gen)?;
        let before = bee.local.length();
        bee.append(vec![raw.clone()], !writable)
            .await
            .map_err(|e| e.to_string())?;
        // An op waits in memory until the account's system admits this writer. An earlier op that
        // still waits can reach the log first, so the length alone does not show that this one did.
        let deadline = tokio::time::Instant::now() + WRITE_LIMIT;
        while bee.local.length() <= before
            || bee
                .writers
                .lock()
                .await
                .pending_nodes()
                .iter()
                .any(|node| node.value.as_ref() == Some(&raw))
        {
            let open = lock(&self.state)
                .bee
                .as_ref()
                .is_some_and(|open| Arc::ptr_eq(open, &bee));
            if self.host.closing() || !open {
                return Err("Account sync closed before write was durable".to_owned());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("Timed out waiting for account write to index".to_owned());
            }
            tokio::time::sleep(WRITE_POLL).await;
            let _ = tokio::time::timeout(APPLIED_TIMEOUT, bee.update()).await;
        }
        self.sync_writer_cores().await;
        self.notify_change();
        Ok(())
    }

    /// `readCurrentRev(bee, slotKey)`: read from the Autobee that the write checked.
    async fn read_current_rev(bee: &Autobee, slot_key: &str) -> u64 {
        applied(bee).await;
        let path = format!("a/{slot_key}");
        let Ok(Some(entry)) = bee.view.view().get(path.as_bytes()).await else {
            return 0;
        };
        serde_json::from_slice::<SlotViewRecord>(&entry.value)
            .map(|rec| rec.rev)
            .unwrap_or(0)
    }

    /// Encrypts and appends a `set` op (`rev = cur + 1`).
    pub async fn put(&self, logical_key: &str, value: Value) -> Result<AccountPutResult, String> {
        self.put_with_generation(logical_key, value, None).await
    }

    /// Encrypts and appends a `set` op bound to a committed session generation.
    pub async fn put_committed(
        &self,
        expected_gen: u64,
        logical_key: &str,
        value: Value,
    ) -> Result<AccountPutResult, String> {
        self.put_with_generation(logical_key, value, Some(expected_gen))
            .await
    }

    async fn put_with_generation(
        &self,
        logical_key: &str,
        value: Value,
        expected_gen: Option<u64>,
    ) -> Result<AccountPutResult, String> {
        let written = self
            .write(logical_key, Some(&value), expected_gen, "")
            .await?;
        Ok(AccountPutResult {
            key: logical_key.to_owned(),
            slot_key: written.slot_key,
            rev: written.rev,
            ts: written.ts,
        })
    }

    /// Encrypts and appends a deletion tombstone `set` op (`d: true`, `rev = cur + 1`).
    pub async fn del(&self, logical_key: &str) -> Result<AccountDeleteResult, String> {
        self.del_for(logical_key, "").await
    }

    /// `del`, refused unless `owner` is empty or the current identity's seal public key.
    pub async fn del_for(
        &self,
        logical_key: &str,
        owner: &str,
    ) -> Result<AccountDeleteResult, String> {
        let written = self.write(logical_key, None, None, owner).await?;
        Ok(AccountDeleteResult {
            key: logical_key.to_owned(),
            slot_key: written.slot_key,
            rev: written.rev,
            ts: written.ts,
            deleted: true,
        })
    }

    /// `write(logicalKey, value, deleted)`: a put (`value`) or a tombstone (`None`). The write
    /// belongs to the identity that is current when it starts; a close, a lock or a replaced
    /// identity that lands during the open wait or the version read refuses it before any op is
    /// appended.
    async fn write(
        &self,
        logical_key: &str,
        value: Option<&Value>,
        expected_gen: Option<u64>,
        owner: &str,
    ) -> Result<Written, String> {
        if self.host.closing() {
            return Err("Node closing".to_owned());
        }
        self.check_generation(expected_gen)?;
        if self.host.is_vault_locked() {
            return Err("Vault is locked".to_owned());
        }
        let Some(mut id_vault) = self.host.vault() else {
            return Err("Vault is locked".to_owned());
        };
        // The check reads the identity that the write below is bound to.
        let result = match check_owner(owner, &id_vault.seal_public_key_hex) {
            Ok(()) => {
                self.write_as(&id_vault, logical_key, value, expected_gen)
                    .await
            }
            Err(error) => Err(error),
        };
        id_vault.zeroize();
        result
    }

    async fn write_as(
        &self,
        id_vault: &VaultIdentity,
        logical_key: &str,
        value: Option<&Value>,
        expected_gen: Option<u64>,
    ) -> Result<Written, String> {
        self.open().await?;
        let (bee, acc_key) = {
            let st = lock(&self.state);
            (st.bee.clone(), st.account_key.clone())
        };
        let ensure_open = || -> Result<Arc<Autobee>, String> {
            if self.host.closing() {
                return Err("Node closing".to_owned());
            }
            let (current_bee, damaged) = {
                let st = lock(&self.state);
                (st.bee.clone(), st.damaged)
            };
            if damaged {
                return Err(LOG_DAMAGED.to_owned());
            }
            let current = (!self.host.is_vault_locked())
                .then(|| self.host.vault())
                .flatten();
            let same_bee = matches!((&bee, &current_bee), (Some(a), Some(b)) if Arc::ptr_eq(a, b));
            let Some(mut current) = current.filter(|_| same_bee) else {
                return Err("Account sync unavailable while locked or suspended".to_owned());
            };
            let same_owner = current.account_key == id_vault.account_key;
            current.zeroize();
            if !same_owner {
                return Err("Account changed during the write".to_owned());
            }
            self.check_generation(expected_gen)?;
            Ok(current_bee.expect("checked above"))
        };
        let bee = ensure_open()?;
        let slot_key = derive_account_slot_key(&id_vault.account_encryption_key, logical_key)
            .map_err(|err| err.to_string())?;
        let rev = Self::read_current_rev(&bee, &slot_key).await + 1;
        ensure_open()?;
        let ts = now_ms();
        let op = encrypt_account_value(
            &id_vault.account_encryption_key,
            &acc_key,
            logical_key,
            value.is_none(),
            value,
            rev,
            ts,
            None,
        )
        .map_err(|e| e.to_string())?;
        let op_val = serde_json::to_value(&op).map_err(|e| e.to_string())?;
        self.append_op_with_generation(op_val, expected_gen).await?;
        Ok(Written { slot_key, rev, ts })
    }

    /// Hex public key of this device's local Account Sync writer core, if open.
    pub fn local_writer_key(&self) -> Option<String> {
        lock(&self.state)
            .bee
            .as_ref()
            .map(|bee| hex_encode(bee.local.key()))
    }

    /// True when the Account Sync Autobee is open and currently writable by this device.
    pub fn is_bee_writable(&self) -> bool {
        let st = lock(&self.state);
        !st.blind_mirror && st.bee.as_ref().is_some_and(|bee| bee.writable())
    }

    /// Revokes another owner writer from the private Account Sync Autobee.
    pub async fn revoke_writer(&self, writer_key: &str) -> Result<Value, String> {
        let w_hex = writer_key.trim().to_lowercase();
        if !is_hex64(&w_hex) {
            return Err("Writer key must be 64 hex characters".to_owned());
        }
        if self.host.is_vault_locked() || self.host.vault().is_none() {
            return Err("Vault is locked".to_owned());
        }
        self.open().await?;
        let self_hex = self
            .local_writer_key()
            .ok_or_else(|| "Account sync requires an unlocked vault".to_owned())?;
        if w_hex == self_hex {
            return Err("Cannot remove this device from itself".to_owned());
        }
        self.append_op(json!({
            "type": "revoke",
            "writer": w_hex,
        }))
        .await?;
        Ok(json!({ "revoked": true, "writer": w_hex }))
    }

    /// Claims this device as an owner writer of the private Account Sync Autobee.
    pub async fn claim_device(&self, alias: &str) -> Result<AccountClaimResult, String> {
        if self.host.is_vault_locked() || self.host.vault().is_none() {
            return Err("Vault is locked".to_owned());
        }
        self.open().await?;
        let (bee, acc_key) = {
            let st = lock(&self.state);
            let Some(bee) = st.bee.clone() else {
                return Err("Account sync requires an unlocked vault".to_owned());
            };
            (bee, st.account_key.clone())
        };
        let writer_hex = hex_encode(bee.local.key());
        if bee.writable() {
            return Ok(AccountClaimResult {
                claimed: true,
                writer: writer_hex,
            });
        }
        let Some(mut id_vault) = self.host.vault() else {
            return Err("Vault is locked".to_owned());
        };
        let sig = id_vault.sign_claim(&acc_key, &writer_hex);
        id_vault.zeroize();
        self.append_op(json!({
            "type": "claim",
            "sig": sig,
            "alias": clean_text(Some(alias), ""),
        }))
        .await?;
        Ok(AccountClaimResult {
            claimed: true,
            writer: writer_hex,
        })
    }

    /// Full decrypted account snapshot grouped by namespace.
    pub async fn state(&self) -> Result<AccountState, String> {
        self.state_with_generation(None).await
    }

    /// Full decrypted account snapshot bound to a committed session generation.
    pub async fn state_committed(&self, expected_gen: u64) -> Result<AccountState, String> {
        self.state_with_generation(Some(expected_gen)).await
    }

    async fn state_with_generation(
        &self,
        expected_gen: Option<u64>,
    ) -> Result<AccountState, String> {
        self.check_generation(expected_gen)?;
        if self.host.is_vault_locked() || self.host.vault().is_none() {
            return Err("Vault is locked".to_owned());
        }
        self.open().await?;
        self.check_generation(expected_gen)?;
        let (bee, acc_key) = {
            let st = lock(&self.state);
            self.check_generation(expected_gen)?;
            let Some(bee) = st.bee.clone() else {
                return Err("Account sync requires an unlocked vault".to_owned());
            };
            (bee, st.account_key.clone())
        };
        applied(&bee).await;
        self.check_generation(expected_gen)?;
        let Some(mut id_vault) = self.host.vault() else {
            return Err("Vault is locked".to_owned());
        };
        if let Err(err) = self.check_generation(expected_gen) {
            id_vault.zeroize();
            return Err(err);
        }
        let mut decrypted = Vec::new();
        let mut tombstones = Map::new();
        let mut stream = bee.view.view().range(RangeOptions {
            gte: Some(Bytes::from_static(b"a/")),
            lt: Some(Bytes::from_static(b"a/\xff")),
            ..RangeOptions::default()
        });
        while let Ok(Some(entry)) = stream.next().await {
            let key_str = String::from_utf8_lossy(&entry.key);
            let Some(slot_key) = key_str.strip_prefix("a/") else {
                continue;
            };
            let Ok(rec) = serde_json::from_slice::<SlotViewRecord>(&entry.value) else {
                continue;
            };
            let Some(opened) = decrypt_account_value(
                &id_vault.account_encryption_key,
                &acc_key,
                slot_key,
                rec.rev,
                rec.ts,
                &rec.nonce,
                &rec.ct,
            ) else {
                continue;
            };
            if opened.d {
                tombstones.insert(
                    opened.k,
                    json!({
                        "rev": rec.rev,
                        "ts": rec.ts,
                        "writer": rec.writer,
                    }),
                );
                continue;
            }
            decrypted.push((opened.k, opened.v, rec.rev, rec.ts, rec.writer));
        }
        id_vault.zeroize();
        self.check_generation(expected_gen)?;
        Ok(group_account_records(decrypted, tombstones))
    }

    /// Current sync status, safe to call while locked or in blind-mirror mode.
    pub async fn status(&self) -> AccountSyncStatus {
        // Wait for any in-flight open/close lifecycle step to settle (JS `await lifecycle`).
        let _settled = self.lifecycle.lock().await;
        drop(_settled);

        let bee = lock(&self.state).bee.clone();
        let mut record_count = 0usize;
        if let Some(bee) = bee {
            applied(&bee).await;
            let same_bee = lock(&self.state)
                .bee
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, &bee));
            if same_bee {
                let mut stream = bee.view.view().range(RangeOptions {
                    gte: Some(Bytes::from_static(b"a/")),
                    lt: Some(Bytes::from_static(b"a/\xff")),
                    ..RangeOptions::default()
                });
                loop {
                    match stream.next().await {
                        Ok(Some(_)) => record_count += 1,
                        Ok(None) => break,
                        Err(_) => {
                            record_count = 0;
                            break;
                        }
                    }
                }
            }
        }
        let has_vault = self.host.vault().map(|mut v| {
            v.zeroize();
            true
        }) == Some(true);
        let st = lock(&self.state);
        let open = st.bee.is_some();
        // `writableNow` in `src/node/account-status.js`: the same conditions the write path checks, so a
        // caller that saves on this flag never meets a rejection. A damaged log, a device that still
        // waits for its first record with no peer to index it, a locked vault and a closing life all
        // answer false.
        let writable = has_vault
            && !st.blind_mirror
            && st
                .session()
                .is_some_and(|bee| can_index(bee, st.auth_peers.len()))
            && !self.host.closing()
            && !self.host.is_vault_locked();
        AccountSyncStatus {
            open,
            problem: st.problem().to_owned(),
            writable,
            blind_mirror: st.blind_mirror,
            account_key: st.account_key.clone(),
            authenticated_peers: st.auth_peers.len(),
            record_count,
            last_sync_at: self.last_sync_at.load(Ordering::Acquire),
        }
    }

    /// `canFlush`: a sealed record can be written now.
    fn can_flush(&self) -> bool {
        let reachable = {
            let st = lock(&self.state);
            st.session()
                .is_some_and(|bee| can_index(bee, st.auth_peers.len()))
        };
        reachable && !self.host.closing() && !self.host.is_vault_locked()
    }

    /// `scheduleFlush`: writes the sealed queue in the background when the account can take it.
    fn schedule_flush(&self) {
        if !self.can_flush() {
            return;
        }
        let Some(acc) = self.weak.upgrade() else {
            return;
        };
        {
            let mut flush = lock(&self.flush);
            if *flush != Flush::Idle {
                *flush = Flush::Again;
                return;
            }
            *flush = Flush::Running;
        }
        tokio::spawn(async move {
            loop {
                acc.flush_pending().await;
                let again = acc.can_flush();
                let mut flush = lock(&acc.flush);
                if *flush != Flush::Again || !again {
                    *flush = Flush::Idle;
                    break;
                }
                *flush = Flush::Running;
            }
        });
    }

    /// `flushPending`: writes the sealed records and removes each line once its write is durable; a
    /// record whose write fails stays queued. A close or a replaced identity stops it, so the next
    /// record does not go to another account.
    async fn flush_pending(&self) {
        let owner_key = || {
            self.host.vault().map(|mut vault| {
                let key = std::mem::take(&mut vault.account_key);
                vault.zeroize();
                key
            })
        };
        let owner = owner_key();
        let pending = self.host.sealed_pending().await;
        let mut written = Vec::new();
        for SealedPending { line, item } in pending {
            if !self.can_flush() || owner.is_none() || owner_key() != owner {
                break;
            }
            if self.write_sealed(&item).await.is_ok() {
                written.push(line);
            }
        }
        if !written.is_empty() {
            self.host.clear_sealed_pending(written).await;
            self.host.update();
        }
    }

    /// Writes one sealed record. A record of no known type is done.
    async fn write_sealed(&self, item: &Value) -> Result<(), String> {
        let Some(rec) = item.get("record").filter(|r| r.is_object()) else {
            return Ok(());
        };
        let text = |name: &str| rec.get(name).and_then(Value::as_str);
        match (text("type").unwrap_or_default(), text("key")) {
            ("put", Some(key)) => {
                let val = rec.get("value").cloned().unwrap_or(Value::Null);
                self.put(key, val).await?;
            }
            ("del", Some(key)) => {
                self.del(key).await?;
            }
            ("watchProgress" | "history", key) => {
                let Some(entry_key) = text("entryKey").or(key).or_else(|| text("id")) else {
                    return Ok(());
                };
                let id = text("id").unwrap_or(entry_key);
                let position_ms = json_u64(rec.get("positionMs"))
                    .or_else(|| json_u64(rec.get("posMs")))
                    .unwrap_or(0);
                let duration_ms = json_u64(rec.get("durationMs")).unwrap_or(0);
                let updated_at = json_u64(rec.get("updatedAt"))
                    .or_else(|| json_u64(item.get("ts")))
                    .unwrap_or_else(now_ms);
                self.put(
                    &format!("watch:{entry_key}"),
                    json!({
                        "key": entry_key,
                        "id": id,
                        "positionMs": position_ms,
                        "durationMs": duration_ms,
                        "updatedAt": updated_at,
                    }),
                )
                .await?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `openUnlocked`'s namespace (app #735): an empty legacy `account` namespace takes the
    /// account; one that another account's writer holds, or one on a device that founded a
    /// channel other than its vault's, is left alone for `account:<target>`.
    #[tokio::test]
    async fn select_namespace_leaves_a_held_legacy_namespace_alone() {
        let target = "ab".repeat(32);
        let own_namespace = |store: &Corestore| store.namespace(format!("account:{target}"));

        let dir = tempfile::tempdir().expect("dir");
        let store = Corestore::open(dir.path()).expect("store");
        let (legacy_local, _, _) = probe_local(&store.namespace("account"))
            .await
            .expect("probe");
        let found = select_namespace(&store, "", None, &target)
            .await
            .expect("empty store");
        let local = found.local_hex.clone();
        let has_local = found.has_local;
        assert_eq!(local, legacy_local, "an empty legacy namespace takes it");
        assert!(!has_local);
        assert!(found.legacy);

        let other = store
            .namespace("account")
            .get(StoreGetOptions::name("local"))
            .await
            .expect("legacy local core");
        other
            .append(&[b"another account's op"])
            .await
            .expect("append");
        other.close();
        let (own_local, _, _) = probe_local(&own_namespace(&store)).await.expect("probe");
        let found = select_namespace(&store, "", None, &target)
            .await
            .expect("held legacy namespace");
        let local = found.local_hex.clone();
        let has_local = found.has_local;
        assert_eq!(local, own_local, "a held legacy namespace is left alone");
        assert!(!has_local);
        assert!(!found.legacy);

        let dir = tempfile::tempdir().expect("dir");
        let store = Corestore::open(dir.path()).expect("store");
        let (own_local, _, _) = probe_local(&own_namespace(&store)).await.expect("probe");
        let (founded, vault_channel) = ("cd".repeat(32), "ef".repeat(32));
        let found = select_namespace(&store, &founded, Some(vault_channel.as_str()), &target)
            .await
            .expect("other founder");
        let local = found.local_hex.clone();
        assert_eq!(
            local, own_local,
            "another founder's legacy namespace is left alone"
        );
    }

    /// A host with an unlocked vault, or with none for a blind mirror of one account.
    struct TestHost {
        network: Arc<Network>,
        vault: Option<VaultIdentity>,
        created_channel: bool,
    }

    impl AccountHost for TestHost {
        fn closing(&self) -> bool {
            false
        }
        fn vault(&self) -> Option<VaultIdentity> {
            self.vault.clone()
        }
        fn is_vault_locked(&self) -> bool {
            false
        }
        fn founded_key(&self) -> String {
            String::new()
        }
        fn created_channel(&self) -> BoxFuture<'static, Result<bool, String>> {
            Box::pin(std::future::ready(Ok(self.created_channel)))
        }
        fn network(&self) -> Arc<Network> {
            self.network.clone()
        }
        fn update(&self) {}
        fn mark_account_used(&self) -> BoxFuture<'static, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn sealed_pending(&self) -> BoxFuture<'static, Vec<SealedPending>> {
            Box::pin(async { Vec::new() })
        }
        fn clear_sealed_pending(&self, _lines: Vec<String>) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    /// An auth that began before a pairing rollback reopened the account never joins the session
    /// after it.
    #[tokio::test]
    async fn an_auth_from_a_rolled_back_session_never_joins_the_next() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network, acc) = blind_account(dir.path()).await;
        let before = lock(&acc.state).bee.clone().expect("open");
        acc.enter_provisional(1);
        acc.reconcile_after_rollback(1, true, false)
            .await
            .expect("rollback");
        assert!(
            acc.join_session(9, &before).is_none(),
            "an auth of the rolled back session does not join"
        );
        assert!(lock(&acc.state).auth_peers.is_empty());
        let after = lock(&acc.state).bee.clone().expect("reopened");
        assert!(
            acc.join_session(9, &after).is_some(),
            "an auth of the open session joins it"
        );
        acc.close().await;
        network.close().await;
    }

    const HAND: [u8; 32] = [0xff; 32];

    /// A network that reaches nobody (the socket is its bootstrap).
    async fn test_network(dir: &std::path::Path) -> (tokio::net::UdpSocket, Arc<Network>) {
        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("blackhole");
        let network = Network::open(
            Corestore::open(&dir.join("network")).expect("store"),
            vec![blackhole.local_addr().expect("address").to_string()],
            None,
            0,
            None,
            None,
            false,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .expect("network");
        (blackhole, network)
    }

    /// A blind mirror of one account whose auth key is `[7; 32]`.
    async fn blind_account(
        dir: &std::path::Path,
    ) -> (tokio::net::UdpSocket, Arc<Network>, Arc<AccountSync>) {
        let (blackhole, network) = test_network(dir).await;
        let acc = AccountSync::create(
            AccountOptions {
                storage: dir.join("account"),
                wal: false,
                join: false,
                blind_mirror_account: true,
                account_key: "ab".repeat(32),
                account_auth_key: Some([7; 32]),
            },
            Arc::new(TestHost {
                network: network.clone(),
                vault: None,
                created_channel: false,
            }),
        )
        .await
        .expect("account");
        (blackhole, network, acc)
    }

    fn test_vault() -> VaultIdentity {
        crate::mnemonic::derive_identity_from_seed([9; 32])
    }

    /// The account of `test_vault` in `dir`, on a device whose store created the channel or not.
    async fn vault_account(
        network: &Arc<Network>,
        dir: &std::path::Path,
        created_channel: bool,
        join: bool,
    ) -> Arc<AccountSync> {
        AccountSync::create(
            AccountOptions {
                storage: dir.join("account"),
                wal: true,
                join,
                blind_mirror_account: false,
                account_key: String::new(),
                account_auth_key: None,
            },
            Arc::new(TestHost {
                network: network.clone(),
                vault: Some(test_vault()),
                created_channel,
            }),
        )
        .await
        .expect("account")
    }

    fn open_bee_of(acc: &AccountSync) -> Arc<Autobee> {
        lock(&acc.state).bee.clone().expect("open")
    }

    /// Every device of an account derives the same key pair, so a device that did not create the
    /// channel opens an empty account with a log of its own and waits.
    #[tokio::test]
    async fn a_device_that_did_not_create_the_channel_never_founds_an_empty_account() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network) = test_network(dir.path()).await;
        for (name, created_channel, join) in [("second", false, false), ("linked", true, true)] {
            let acc = vault_account(&network, &dir.path().join(name), created_channel, join).await;
            let bee = open_bee_of(&acc);
            assert_eq!(hex_encode(&bee.key), test_vault().account_key);
            assert_ne!(*bee.local.key(), bee.key, "{name}: a log of its own");
            assert!(!bee.writable());
            assert_eq!(bee.local.length(), 0);
            assert_eq!(acc.status().await.problem, "waits-for-device");
            let refused = acc
                .put("prefs:network", json!({ "a": 1 }))
                .await
                .expect_err("no device can index the write");
            assert_eq!(
                refused,
                "Account sync requires a connected peer to index first write"
            );
            acc.close().await;
        }
        network.close().await;
    }

    #[tokio::test]
    async fn either_account_referrer_vetoes_a_missing_genesis() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network) = test_network(dir.path()).await;
        let key = test_vault().account_key;
        let target = parse_hex32(&key).expect("key");
        for namespace in ["account".to_owned(), format!("account:{key}")] {
            let path = dir.path().join(&namespace);
            let store = Corestore::open(&path.join("account/account-store")).expect("store");
            let own = store
                .namespace(&namespace)
                .get(StoreGetOptions::name("local"))
                .await
                .expect("writer");
            own.set_user_data("referrer", Some(&target))
                .await
                .expect("referrer");
            own.close();
            store.close().await;
            let account = vault_account(&network, &path, true, false).await;
            let bee = open_bee_of(&account);
            assert_ne!(
                *bee.local.key(),
                target,
                "{namespace}: not a second creator"
            );
            assert_eq!(bee.local.length(), 0);
            account.close().await;
        }
        network.close().await;
    }

    /// The device that created the channel founds its account once; after that its store proves
    /// it, whatever the host answers.
    #[tokio::test]
    async fn the_device_that_created_the_channel_founds_its_account_once() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network) = test_network(dir.path()).await;
        let acc = vault_account(&network, dir.path(), true, false).await;
        let bee = open_bee_of(&acc);
        assert_eq!(*bee.local.key(), bee.key, "it signs the genesis core");
        let founded = bee.local.length();
        assert!(founded > 0, "the init is written");
        assert_eq!(acc.status().await.problem, "");
        acc.close().await;

        let acc = vault_account(&network, dir.path(), false, false).await;
        let bee = open_bee_of(&acc);
        assert_eq!(*bee.local.key(), bee.key, "the store proves the founder");
        assert_eq!(bee.local.length(), founded, "no second init");
        acc.close().await;
        network.close().await;
    }

    #[tokio::test]
    async fn a_blind_mirror_reports_no_problem() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network, acc) = blind_account(dir.path()).await;
        assert_eq!(acc.status().await.problem, "");
        acc.close().await;
        network.close().await;
    }

    /// A second signed history of the account log closes it for writes, also after a restart. What
    /// was saved can still be read.
    #[tokio::test]
    async fn a_damaged_log_refuses_writes_and_keeps_reads_after_a_reopen() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network) = test_network(dir.path()).await;
        let mut acc = vault_account(&network, dir.path(), true, false).await;
        let prefs = json!({ "a": 1 });
        acc.put("prefs:network", prefs.clone())
            .await
            .expect("a healthy log takes a write");

        // Another device wrote in the same log with the same key pair.
        let other = Corestore::open(&dir.path().join("other")).expect("store");
        let log = other
            .get(StoreGetOptions {
                key_pair: Some(test_vault().account_key_pair.clone()),
                ..StoreGetOptions::default()
            })
            .await
            .expect("the same log");
        log.append(&[b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"])
            .await
            .expect("append");
        let bee = open_bee_of(&acc);
        assert_eq!(*log.key(), bee.key);
        assert!(log.length() > bee.local.length());
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let info = |is_initiator| protomux::StreamInfo {
            is_initiator,
            handshake_hash: Some([7; 64]),
            ..protomux::StreamInfo::default()
        };
        let near = protomux::Mux::new(ar, aw, info(true));
        let far = protomux::Mux::new(br, bw, info(false));
        let store = lock(&acc.state).store.clone().expect("open");
        store.replicate(&near);
        drop(store);
        other.replicate(&far);
        // The longer log makes this one ask for an upgrade, which proves the conflict.
        let _ = bee
            .bootstrap
            .core()
            .update(Some(Duration::from_secs(5)))
            .await;
        let reopened = || {
            let st = lock(&acc.state);
            st.damaged && st.bee.as_ref().is_some_and(|open| !Arc::ptr_eq(open, &bee))
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while !reopened() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the damaged log reopens");
        near.destroy();
        far.destroy();

        for start in ["the same start", "the next start"] {
            assert_eq!(acc.status().await.problem, "log-damaged", "{start}");
            let refused = acc
                .put("prefs:network", json!({ "a": 2 }))
                .await
                .expect_err("a damaged log takes no write");
            assert_eq!(refused, LOG_DAMAGED, "{start}");
            assert!(!acc.can_flush(), "{start}: sealed records stay queued");
            let state = acc.state().await.expect("reads still work");
            assert_eq!(state.network_prefs.as_ref(), Some(&prefs), "{start}");
            let on_request: RequestHandler =
                Arc::new(|_, _, _| Box::pin(async { Err("a hand device".to_owned()) }));
            let (hand, _conn, _served) = hand_conn(&network, &acc, on_request);
            assert!(
                lock(&acc.state).served.is_empty(),
                "{start}: no auth is served"
            );
            hand.destroy();
            acc.close().await;
            acc = vault_account(&network, dir.path(), true, false).await;
        }
        acc.close().await;
        other.close().await;
        network.close().await;
    }

    /// A connection that `acc` serves to a device played by hand, which answers the account auth
    /// channel with `on_request`: the hand's end, the connection and the hand's serve.
    fn hand_conn(
        network: &Network,
        acc: &AccountSync,
        on_request: RequestHandler,
    ) -> (protomux::Mux, ConnectionHandle, ServeHandle) {
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let hand = protomux::Mux::new(
            ar,
            aw,
            protomux::StreamInfo {
                is_initiator: true,
                ..protomux::StreamInfo::default()
            },
        );
        let conn = network.attach_test_conn(
            HAND,
            protomux::Mux::new(br, bw, protomux::StreamInfo::default()),
        );
        acc.serve_auth_on_conn(&conn);
        let served = serve_channel(
            &hand,
            &ACCOUNT_AUTH_SPEC,
            ControlHandlers {
                handled: 0b11,
                on_request: Some(on_request),
                ..ControlHandlers::default()
            },
        );
        (hand, conn, served)
    }

    /// Waits up to 5 s for `hellos` to pass `seen`; whether it did.
    async fn hello_after(hellos: &AtomicU64, seen: u64) -> bool {
        tokio::time::timeout(Duration::from_secs(5), async {
            while hellos.load(Ordering::SeqCst) <= seen {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    /// Two devices of one account on one connection, each serving the auth channel on it.
    struct Linked {
        accounts: [Arc<AccountSync>; 2],
        networks: [Arc<Network>; 2],
        conns: [ConnectionHandle; 2],
        _dirs: [tempfile::TempDir; 2],
        _blackholes: [tokio::net::UdpSocket; 2],
    }

    impl Linked {
        async fn open() -> Self {
            let dirs = [(); 2].map(|()| tempfile::tempdir().expect("dir"));
            let (hole_a, net_a, acc_a) = blind_account(dirs[0].path()).await;
            let (hole_b, net_b, acc_b) = blind_account(dirs[1].path()).await;
            let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
            let initiator = protomux::StreamInfo {
                is_initiator: true,
                ..protomux::StreamInfo::default()
            };
            let conn_a =
                net_a.attach_test_conn(net_b.peer_key(), protomux::Mux::new(ar, aw, initiator));
            let conn_b = net_b.attach_test_conn(
                net_a.peer_key(),
                protomux::Mux::new(br, bw, protomux::StreamInfo::default()),
            );
            acc_a.serve_auth_on_conn(&conn_a);
            acc_b.serve_auth_on_conn(&conn_b);
            Self {
                accounts: [acc_a, acc_b],
                networks: [net_a, net_b],
                conns: [conn_a, conn_b],
                _dirs: dirs,
                _blackholes: [hole_a, hole_b],
            }
        }

        /// Waits up to 2 s for both sides to join the connection; whether each did.
        async fn joined(&self) -> [bool; 2] {
            let now = || {
                [0, 1].map(|i| {
                    lock(&self.accounts[i].state)
                        .auth_peers
                        .contains(&self.conns[i].id())
                })
            };
            let started = tokio::time::Instant::now();
            while now() != [true, true] && started.elapsed() < Duration::from_secs(2) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            now()
        }

        async fn close(self) {
            for (account, network) in self.accounts.iter().zip(&self.networks) {
                account.close().await;
                network.close().await;
            }
        }
    }

    /// An unlock starts auth on each live connection, and the peer can start it at the same moment.
    /// protomux joins two opens of one protocol into one channel, where each side is the asking
    /// half.
    #[tokio::test]
    async fn two_devices_that_start_auth_at_the_same_time_both_join_the_connection() {
        let linked = Linked::open().await;
        let [a, b] = &linked.accounts;
        let [conn_a, conn_b] = &linked.conns;
        tokio::join!(
            a.initiate_auth_on_conn(conn_a.clone(), true),
            b.initiate_auth_on_conn(conn_b.clone(), true),
        );
        assert_eq!(linked.joined().await, [true, true]);
        linked.close().await;
    }

    /// A device of an earlier version answers no request on a channel that it opened, and does not
    /// try again.
    #[tokio::test]
    async fn auth_that_meets_the_one_of_an_earlier_version_still_joins_the_connection() {
        let linked = Linked::open().await;
        let [conn_a, conn_b] = &linked.conns;
        let earlier = async {
            let ctrl = open_channel(
                conn_b.mux(),
                &ACCOUNT_AUTH_SPEC,
                ControlHandlers::default(),
                AUTH_TIMEOUT,
            )
            .await
            .expect("the earlier version's channel");
            let hello = AccountAuthHello { nonce: [1; 32] };
            let reply = ctrl.call(0, hello.into(), AUTH_TIMEOUT).await;
            ctrl.close();
            reply
        };
        let ((), reply) = tokio::join!(
            linked.accounts[0].initiate_auth_on_conn(conn_a.clone(), true),
            earlier,
        );
        assert_eq!(linked.joined().await, [true, true]);
        // This device answers the hello, or closes the channel first to try again.
        assert!(
            !reply.is_err_and(|err| err.code.as_deref() == Some("UNKNOWN_OP")),
            "this device answers on the channel it opened"
        );
        linked.close().await;
    }

    /// A handshake that a restart of the account outran fails; once its channel closes, this
    /// device authenticates the connection again in the restarted account.
    #[tokio::test]
    async fn a_handshake_a_restart_outran_begins_again_once_its_channel_closes()
    -> Result<(), String> {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network, acc) = blind_account(dir.path()).await;
        let hellos = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&hellos);
        let on_request: RequestHandler = Arc::new(move |_, _, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err("a hand device".to_owned()) })
        });
        let (hand, _conn, _served) = hand_conn(&network, &acc, on_request);
        let ctrl = open_channel(
            &hand,
            &ACCOUNT_AUTH_SPEC,
            ControlHandlers::default(),
            AUTH_TIMEOUT,
        )
        .await
        .expect("auth channel");
        let nonce_a = [1; 32];
        let Ok(Body::AccountAuthChallenge(challenge)) = ctrl
            .call(0, AccountAuthHello { nonce: nonce_a }.into(), AUTH_TIMEOUT)
            .await
        else {
            return Err("the account answers the hello".to_owned());
        };
        acc.enter_provisional(1);
        acc.reconcile_after_rollback(1, true, false)
            .await
            .expect("restart");
        let nonce_b = challenge.nonce;
        let mac = compute_account_auth_mac(
            &[7; 32],
            "init",
            &HAND,
            &network.peer_key(),
            &nonce_a,
            &nonce_b,
        );
        let ack = ctrl
            .call(
                1,
                AccountAuthConfirm {
                    nonce_a,
                    nonce_b,
                    mac,
                }
                .into(),
                AUTH_TIMEOUT,
            )
            .await;
        assert!(
            matches!(ack, Ok(Body::AccountAuthAck(AccountAuthAck { ok: false }))),
            "the restart outran the handshake"
        );
        let seen = hellos.load(Ordering::SeqCst);
        ctrl.close();
        assert!(
            hello_after(&hellos, seen).await,
            "the connection authenticates again in the restarted account"
        );
        acc.close().await;
        network.close().await;
        Ok(())
    }

    /// An auth this device began before a restart of the account ends unlisted; it then
    /// authenticates the connection again in the restarted account.
    #[tokio::test]
    async fn an_auth_begun_before_a_restart_begins_again_in_the_restarted_account() {
        let dir = tempfile::tempdir().expect("dir");
        let (_blackhole, network, acc) = blind_account(dir.path()).await;
        let local = network.peer_key();
        let hellos = Arc::new(AtomicU64::new(0));
        let confirmed = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let on_request: RequestHandler = {
            let (hellos, confirmed, release) = (
                Arc::clone(&hellos),
                Arc::clone(&confirmed),
                Arc::clone(&release),
            );
            Arc::new(move |op, body, _| {
                let (hellos, confirmed, release) = (
                    Arc::clone(&hellos),
                    Arc::clone(&confirmed),
                    Arc::clone(&release),
                );
                Box::pin(async move {
                    if let (0, Body::AccountAuthHello(AccountAuthHello { nonce: nonce_a })) =
                        (op, body)
                    {
                        hellos.fetch_add(1, Ordering::SeqCst);
                        let nonce = [2; 32];
                        let mac = compute_account_auth_mac(
                            &[7; 32], "resp", &local, &HAND, &nonce_a, &nonce,
                        );
                        return Ok(AccountAuthChallenge { nonce, mac }.into());
                    }
                    confirmed.notify_one();
                    release.notified().await;
                    Ok(AccountAuthAck { ok: true }.into())
                })
            })
        };
        let (_hand, conn, _served) = hand_conn(&network, &acc, on_request);
        let initiating = tokio::spawn({
            let acc = Arc::clone(&acc);
            async move { acc.initiate_auth_on_conn(conn, true).await }
        });
        tokio::time::timeout(Duration::from_secs(5), confirmed.notified())
            .await
            .expect("the confirm reaches the hand device");
        acc.enter_provisional(1);
        acc.reconcile_after_rollback(1, true, false)
            .await
            .expect("restart");
        release.notify_one();
        initiating.await.expect("initiate task");
        assert!(
            hello_after(&hellos, 1).await,
            "this device authenticates the connection again in the restarted account"
        );
        acc.close().await;
        network.close().await;
    }

    #[test]
    fn group_account_records_separates_meta_sources() {
        let mut tombstones = Map::new();
        tombstones.insert("source:ccc".to_owned(), json!({ "rev": 1, "ts": 200 }));
        let state = group_account_records(
            vec![
                (
                    "source:aaa".to_owned(),
                    json!({ "key": "aaa", "alias": "Movies" }),
                    1,
                    100,
                    "w1".to_owned(),
                ),
                (
                    "meta:bbb".to_owned(),
                    json!({ "key": "bbb", "title": "Meta" }),
                    2,
                    101,
                    "w1".to_owned(),
                ),
                (
                    "watch:tt1".to_owned(),
                    json!({ "posMs": 5000 }),
                    3,
                    102,
                    "w1".to_owned(),
                ),
            ],
            tombstones,
        );
        assert_eq!(state.sources.len(), 1);
        assert_eq!(state.sources[0]["key"], "aaa");
        assert_eq!(state.meta_sources.len(), 1);
        assert_eq!(state.meta_sources[0]["key"], "bbb");
        assert_eq!(state.watch_history["tt1"]["posMs"], 5000);
        assert!(state.raw.contains_key("meta:bbb"));
        assert_eq!(state.tombstones["source:ccc"]["ts"], 200);
    }

    #[test]
    fn group_account_records_groups_album_art() {
        let state = group_account_records(
            vec![
                (
                    "art:album:deadbeef".to_owned(),
                    json!({ "url": "https://img.example/cover.jpg", "updatedAt": 1234 }),
                    1,
                    100,
                    "w1".to_owned(),
                ),
                (
                    "art:mb:0123456789abcdef0123456789abcdef".to_owned(),
                    json!({ "url": "https://img.example/mb.jpg" }),
                    2,
                    101,
                    "w1".to_owned(),
                ),
            ],
            Map::new(),
        );
        assert_eq!(state.album_art.len(), 2);
        assert_eq!(
            state.album_art["album:deadbeef"]["url"],
            "https://img.example/cover.jpg"
        );
        assert_eq!(
            state.album_art["mb:0123456789abcdef0123456789abcdef"]["url"],
            "https://img.example/mb.jpg"
        );
        assert!(state.raw.contains_key("art:album:deadbeef"));
        let serialized = serde_json::to_value(&state).expect("serialize");
        assert_eq!(
            serialized["albumArt"]["album:deadbeef"]["url"],
            "https://img.example/cover.jpg"
        );
    }
}
