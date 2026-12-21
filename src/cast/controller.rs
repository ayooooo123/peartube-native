//! The cast sender, ported from `createCastController` in `src/cast.js`: finds receivers by mDNS,
//! keeps the ones it paired with, and casts to one over this device's node. The control channel
//! rides the peer connection the two nodes already share (`src/cast-control.js`), so a cast needs
//! no transport of its own.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use super::control::{command_to_wire, state_from_wire};
use crate::control_protocol::Body;
use crate::wire::peartube::{CastPair, CastSubscribe};
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use serde_json::{Value, json};

use crate::protocol::{
    ParsedUri, WatchEntry, clean_text, encode_uri_component, format_watch_uri,
    format_watch_uri_with_peers, is_hex64, parse_uri,
};

use super::CastError;
use super::control::{
    Control, ControlHandlers, DEFAULT_TIMEOUT, EventHandler, OpenHandler, open_control,
};
use super::pairing::normalize_pair_code;
use super::receiver::{Receiver, cast_lan_topic};
use super::records::{
    DiscoveredReceiver, ListedReceiver, ReceiverTarget, SavedReceiver, SavedReceivers,
    list_receivers, receiver_target, record_json,
};
use super::state::{self, CastState};
use super::traits::{CastPeer, LanAddress};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn text(params: &Value, key: &str) -> String {
    params
        .get(key)
        .map(state::text_value)
        .filter(|text| text != "null" && text != "undefined")
        .unwrap_or_default()
}

/// The most of a load's link the wire carries (`command_to_wire`, `src/cast-control.js`).
const MAX_LINK: usize = 2048;

/// `castWatchLink`: a cast load's watch link, cut to what the wire carries. The title gives way
/// first, a whole character at a time, so the channel and its kind stay; relay peer hints go only
/// when the link is still too long without a title.
pub fn cast_watch_link(entry: &WatchEntry, source: &str, peers: &[String]) -> String {
    let link = format_watch_uri_with_peers(entry, source, "channel", peers);
    if link.len() <= MAX_LINK {
        return link;
    }
    let mut over = link.len() - MAX_LINK;
    let mut title: Vec<char> = clean_text(Some(&entry.title), &entry.id).chars().collect();
    while over > 0 {
        let Some(ch) = title.pop() else {
            break;
        };
        over = over.saturating_sub(encode_uri_component(ch.encode_utf8(&mut [0; 4])).len());
    }
    let cut = WatchEntry {
        title: title.into_iter().collect(),
        ..entry.clone()
    };
    let mut peers = peers;
    let mut link = format_watch_uri_with_peers(&cut, source, "channel", peers);
    while let Some((_, kept)) = peers.split_last()
        && link.len() > MAX_LINK
    {
        peers = kept;
        link = format_watch_uri_with_peers(&cut, source, "channel", peers);
    }
    link
}

/// `describeCastLink`: what a cast load link carries, for the sender's log: its kind, the first 8
/// hex digits of its media key and the names of its query parameters, with the number of peer
/// hints. Never a value: a key, a source or a peer is a capability, and a stream URL can name a
/// host.
pub fn describe_cast_link(link: &str) -> String {
    let lower = link.get(..8).map(str::to_ascii_lowercase);
    if lower.as_deref() == Some("https://")
        || lower.as_deref().is_some_and(|l| l.starts_with("http://"))
    {
        return "http stream".to_owned();
    }
    let unknown = || "unknown link".to_owned();
    let Some(rest) = link
        .get(..11)
        .filter(|scheme| scheme.eq_ignore_ascii_case("peartube://"))
        .and_then(|_| link.get(11..))
    else {
        return unknown();
    };
    let kind_len = rest
        .bytes()
        .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
        .count();
    if kind_len == 0 || rest.as_bytes().get(kind_len) != Some(&b'/') {
        return unknown();
    }
    let (kind, rest) = (&rest[..kind_len], &rest[kind_len + 1..]);
    let key = rest
        .get(..8)
        .filter(|head| head.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let query = rest.split_once('?').map_or("", |(_, query)| query);
    // `(.*)$` stops at a line terminator.
    if query.contains(['\n', '\r', '\u{2028}', '\u{2029}']) {
        return unknown();
    }
    let params: Vec<String> = url::form_urlencoded::parse(query.as_bytes())
        .map(|(name, value)| {
            if name == "peers" {
                let count = value.split(',').filter(|hint| !hint.is_empty()).count();
                format!("peers({count})")
            } else {
                name.into_owned()
            }
        })
        .collect();
    format!(
        "{kind} {} params={}",
        key.map_or("?".to_owned(), |key| format!(
            "{}…",
            key.to_ascii_lowercase()
        )),
        if params.is_empty() {
            "none".to_owned()
        } else {
            params.join(",")
        }
    )
}

fn cast_error(message: impl Into<String>) -> CastError {
    CastError::new(message.into(), 0)
}

/// `createCastController`'s argument object, minus what the host owns.
pub struct ControllerOptions {
    pub storage: PathBuf,
    /// `getNode`: the node a start opened, if any.
    pub get_node: Arc<dyn Fn() -> Option<Arc<dyn CastPeer>> + Send + Sync>,
    /// `getLanHost`: the device address last sampled while discovering on the LAN.
    pub get_lan_host: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    /// Bind an mDNS browser (the apps always do; tests stand in for the adapter).
    pub mdns: bool,
    pub on_change: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for ControllerOptions {
    fn default() -> Self {
        Self {
            storage: PathBuf::new(),
            get_node: Arc::new(|| None),
            get_lan_host: Arc::new(|| None),
            mdns: false,
            on_change: None,
        }
    }
}

/// The receiver's peer, as one channel joined it: under an owner of its own (`cast:<n>`), so the
/// end of one channel never leaves a peer that another one, a pairing or a newer cast, still uses.
/// Dropped, it leaves the peer.
struct PeerJoin {
    node: Arc<dyn CastPeer>,
    key: String,
    owner: String,
}

impl Drop for PeerJoin {
    fn drop(&mut self) {
        self.node.leave_peer(&self.key, &self.owner);
    }
}

/// `withReceiver`: a cast channel to a receiver and the peer join under it. Dropped, it closes the
/// channel and leaves the peer, so an open that fails, times out or is replaced ends both; only a
/// session made active keeps them.
struct ReceiverLink {
    control: Control,
    transport: &'static str,
    _join: PeerJoin,
}

impl Drop for ReceiverLink {
    fn drop(&mut self) {
        // The channel first; `_join` drops after this and leaves the peer.
        self.control.close();
    }
}

/// One cast or attach that owns the session. Dropped, it ends the session's channel and join;
/// never drop one under the `active` lock: its channel's close callback takes that lock.
struct Active {
    /// Distinguishes two sessions of the same receiver in the event and close callbacks.
    serial: u64,
    /// A failed Play can leave this session in charge. A pending Stop cannot.
    recovery: u64,
    pending_stops: usize,
    receiver_id: String,
    receiver_name: String,
    stop_target: Option<ReceiverTarget>,
    state: CastState,
    remote: Arc<Remote>,
}

struct Remote {
    pair_token: String,
    link: ReceiverLink,
}

enum StopTarget {
    Live(Arc<Remote>),
    /// The receiver's id and target, and the reconnect to it under way.
    Recovering(
        String,
        ReceiverTarget,
        Option<tokio::sync::oneshot::Receiver<Arc<Remote>>>,
    ),
}

#[derive(Default)]
struct PendingLoad {
    live: std::sync::Weak<Remote>,
    /// The receiver's id and target.
    target: Option<(String, ReceiverTarget)>,
    connecting: Option<tokio::sync::oneshot::Receiver<Arc<Remote>>>,
}

impl PendingLoad {
    fn take(&mut self) -> Option<StopTarget> {
        let pending = std::mem::take(self);
        if let Some(remote) = pending
            .live
            .upgrade()
            .filter(|r| !r.link.control.is_closed())
        {
            return Some(StopTarget::Live(remote));
        }
        pending
            .target
            .map(|(id, target)| StopTarget::Recovering(id, target, pending.connecting))
    }
}

impl Remote {
    async fn stop(&self, inner: &Inner, generation: u64) -> Result<(), CastError> {
        let command = command_to_wire(&json!({"action":"stop"}), self.pair_token.clone());
        let mut call = std::pin::pin!(self.link.control.call(2, command.into(), DEFAULT_TIMEOUT));
        let first = {
            let _active = lock(&inner.active);
            if inner.attempt.load(Ordering::Acquire) != generation
                || inner.closing.load(Ordering::Acquire)
            {
                return Err(cast_error("A newer cast or stop replaced this one"));
            }
            call.as_mut().now_or_never()
        };
        let reply = match first {
            Some(reply) => reply,
            None => call.await,
        };
        self.link.control.close();
        reply.map(drop).map_err(Into::into)
    }
}

/// A pending lookup supersedes an unsent Load, but not a recovery or a Load
/// the TV has already received. Only Stop or a committed replacement ends those.
#[derive(Clone, Copy)]
struct OpenAttempt {
    generation: u64,
    intent: Option<u64>,
}

/// A refused or cancelled control Stop leaves the live TV usable. If its link
/// closed, on_close owns cleanup even when the pending call wakes first.
struct PendingStop<'a> {
    inner: &'a Inner,
    serial: u64,
}

impl Drop for PendingStop<'_> {
    fn drop(&mut self) {
        let mut active = lock(&self.inner.active);
        if let Some(session) = active.as_mut()
            && session.serial == self.serial
            && !session.remote.link.control.is_closed()
        {
            session.pending_stops -= 1;
        }
    }
}

impl Active {
    fn to_json(&self) -> Value {
        json!({
            "receiverId": self.receiver_id,
            "receiverName": self.receiver_name,
            "transport": self.remote.link.transport,
            "state": state::to_json(&self.state)
        })
    }
}

struct Inner {
    storage: PathBuf,
    saved: Mutex<SavedReceivers>,
    discovered: Mutex<Vec<DiscoveredReceiver>>,
    /// Discovered id → mDNS fullname of the advertisement heard last for it. Only that
    /// advertisement going down removes the receiver: an older one (from before a restart or a
    /// new address) can expire or say goodbye while the receiver is live.
    heard_last: Mutex<HashMap<String, String>>,
    browse: Mutex<Option<super::mdns::BrowseHandle>>,
    browse_host: Mutex<Option<Option<String>>>,
    local_receiver: Mutex<Option<Arc<Receiver>>>,
    active: Mutex<Option<Active>>,
    /// Published under the active lock only while Load can already be playing.
    /// A weak reference cannot keep an abandoned channel or peer join alive.
    pending_load: Mutex<PendingLoad>,
    stream_relay: super::stream_relay::CastStreamRelay,
    play_intent: AtomicU64,
    attempt: AtomicU64,
    /// Per TV, the newest cast or attach until it settles. A connection carries one cast channel,
    /// so a newer one to the same TV waits for it before it opens its own, and an attach to that
    /// TV shares it while no stop came after it. A TV slow to answer never holds up another one.
    opening: Mutex<HashMap<String, Opening>>,
    serial: AtomicU64,
    /// Numbers each channel's peer join owner (`cast:<n>`).
    holds: AtomicU64,
    closing: AtomicBool,
    get_node: Arc<dyn Fn() -> Option<Arc<dyn CastPeer>> + Send + Sync>,
    get_lan_host: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    mdns: bool,
    on_change: Option<Arc<dyn Fn() + Send + Sync>>,
}

type SessionResult = Result<Value, CastError>;

enum SessionStart {
    Play(u64, Option<super::stream_relay::ActiveRoute>),
    Attach,
    Recover(u64),
}

/// Takes a Stop-only dial's entry from `opening` once it ends, unless a newer one replaced it.
struct Settle<'a>(&'a Inner, String, u64);

impl Drop for Settle<'_> {
    fn drop(&mut self) {
        let mut opening = lock(&self.0.opening);
        if opening
            .get(&self.1)
            .is_some_and(|kept| kept.serial == self.2)
        {
            opening.remove(&self.1);
        }
    }
}

/// One cast or attach to a TV under way, as `opening` keeps it.
struct Opening {
    /// Tells this one from a newer one that replaced it in the map.
    serial: u64,
    /// `attempt` once it began: an attach shares it only while no newer cast or stop came.
    attempt: u64,
    done: Shared<BoxFuture<'static, SessionResult>>,
}

impl Inner {
    fn emit_change(&self) {
        if self.closing.load(Ordering::Acquire) {
            return;
        }
        if let Some(on_change) = self.on_change.as_ref() {
            on_change();
        }
    }

    fn node(&self) -> Option<Arc<dyn CastPeer>> {
        (self.get_node)()
    }

    fn persist_saved(&self) -> Result<(), super::pairing::PairingError> {
        let saved = lock(&self.saved).clone();
        saved.save(&self.storage)
    }

    fn discovered(&self) -> Vec<DiscoveredReceiver> {
        lock(&self.discovered).clone()
    }

    /// `refreshBrowse(host)`: a browse per LAN address, stopped when the LAN goes away.
    fn refresh_browse(self: &Arc<Self>, host: Option<String>) {
        if *lock(&self.browse_host) == Some(host.clone()) && lock(&self.browse).is_some() {
            return;
        }
        let previous = lock(&self.browse).take();
        if let Some(previous) = previous {
            previous.stop();
        }
        *lock(&self.browse_host) = Some(host.clone());
        if self.closing.load(Ordering::Acquire) || (host.is_none() && !self.mdns) {
            lock(&self.discovered).clear();
            lock(&self.heard_last).clear();
            self.emit_change();
            return;
        }
        let inner = self.clone();
        let up: Arc<dyn Fn(super::mdns::BrowsedService) + Send + Sync> =
            Arc::new(move |service| inner.on_service(service));
        let inner = self.clone();
        let down: Arc<dyn Fn(String) + Send + Sync> =
            Arc::new(move |fullname| inner.on_service_down(&fullname));
        if let Ok(handle) = super::mdns::browse(up, Some(down)) {
            *lock(&self.browse) = Some(handle);
        }
    }

    fn on_service(self: &Arc<Self>, service: super::mdns::BrowsedService) {
        let Some(record) = service.to_discovered() else {
            return;
        };
        let local = lock(&self.local_receiver)
            .as_ref()
            .map(|receiver| receiver.device_id());
        if local.as_deref() == Some(record.id.as_str()) {
            return;
        }
        let fullname = service.fullname.clone();
        let id = record.id.clone();
        {
            let mut discovered = lock(&self.discovered);
            match discovered.iter_mut().find(|item| item.id == id) {
                Some(slot) => *slot = record,
                None => discovered.push(record),
            }
        }
        lock(&self.heard_last).insert(id, fullname);
        self.emit_change();
    }

    /// `onServiceDown`: `ServiceRemoved` names one advertisement by its fullname. Only the
    /// advertisement heard last for an id removes the receiver; an older one belongs to a name
    /// the receiver no longer advertises, so its expiry says nothing about the live receiver.
    fn on_service_down(&self, fullname: &str) {
        let id = {
            let mut heard_last = lock(&self.heard_last);
            let id = heard_last
                .iter()
                .find(|(_, heard)| heard.as_str() == fullname)
                .map(|(id, _)| id.clone());
            if let Some(id) = id.as_ref() {
                heard_last.remove(id);
            }
            id
        };
        let Some(id) = id else {
            return;
        };
        lock(&self.discovered).retain(|item| item.id != id);
        self.emit_change();
    }

    fn list(&self) -> Vec<ListedReceiver> {
        list_receivers(&self.discovered(), &lock(&self.saved).clone())
    }

    fn local_receiver(&self) -> Option<Arc<Receiver>> {
        lock(&self.local_receiver).clone()
    }

    fn status(&self) -> Value {
        let local = self.local_receiver();
        let session = lock(&self.active).as_ref().map(Active::to_json);
        json!({
            "receivers": if local.is_some() { json!([]) } else { json!(self.list()) },
            "session": session.unwrap_or(Value::Null),
            "receiverMode": local.map(|receiver| receiver.info()).unwrap_or(Value::Null)
        })
    }

    /// `withReceiver`: the connection to the receiver's node and the cast channel on it, joined
    /// under an owner of this channel's own. A failure here leaves the peer again.
    async fn connect_receiver(
        &self,
        public_key: &str,
        lan: Option<LanAddress>,
        current: bool,
        handlers: ControlHandlers,
    ) -> Result<ReceiverLink, CastError> {
        if !is_hex64(public_key) {
            return Err(cast_error(
                "This receiver has no key: pair it again with its link or code",
            ));
        }
        if !current {
            return Err(cast_error(
                "This receiver runs a different PearTube version: update PearTube on both devices",
            ));
        }
        let Some(node) = self.node() else {
            return Err(cast_error("P2P node is not started"));
        };
        node.join_lan_topic("cast", cast_lan_topic());
        let owner = format!("cast:{}", self.holds.fetch_add(1, Ordering::AcqRel) + 1);
        let join = PeerJoin {
            node: node.clone(),
            key: public_key.to_owned(),
            owner,
        };
        // One `connectPeer`, one channel on it. The only retry in a setup is `startSession`'s,
        // one connection later; a connection that went away here is an error.
        let conn = node
            .connect_peer(public_key, &join.owner, lan, Duration::from_secs(30))
            .await?;
        let transport = if conn.is_lan() { "lan" } else { "p2p" };
        let control = open_control(&conn.mux(), handlers, DEFAULT_TIMEOUT).await?;
        Ok(ReceiverLink {
            control,
            transport,
            _join: join,
        })
    }

    /// Reserve the Play before any wait. Route changes and claim use the same lock.
    fn begin_play(&self) -> u64 {
        let _active = lock(&self.active);
        self.play_intent.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn retire(&self) -> (u64, Option<StopTarget>) {
        let mut active = lock(&self.active);
        self.play_intent.fetch_add(1, Ordering::AcqRel);
        let generation = self.attempt.fetch_add(1, Ordering::AcqRel) + 1;
        self.stream_relay.clear();
        let target = active
            .take()
            .map(|session| StopTarget::Live(session.remote))
            .or_else(|| lock(&self.pending_load).take());
        (generation, target)
    }

    async fn stop_target(
        self: &Arc<Self>,
        target: StopTarget,
        generation: u64,
    ) -> Result<(), CastError> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let remote = match target {
                StopTarget::Live(remote) => remote,
                StopTarget::Recovering(receiver_id, target, ready) => {
                    if let Some(ready) = ready
                        && let Ok(remote) = ready.await
                    {
                        remote
                    } else {
                        self.still_current(OpenAttempt {
                            generation,
                            intent: None,
                        })?;
                        return self.stop_alone(receiver_id, target, generation).await;
                    }
                }
            };
            remote.stop(self, generation).await
        })
        .await
        .map_err(|_| cast_error("Timed out stopping the receiver"))?
    }

    /// A Stop-only dial. It holds the TV's cast channel: a newer cast to that TV waits for it, as
    /// for an opening, and no attach shares it (its `attempt` is none's).
    async fn stop_alone(
        self: &Arc<Self>,
        receiver_id: String,
        target: ReceiverTarget,
        generation: u64,
    ) -> Result<(), CastError> {
        let inner = self.clone();
        let done = async move {
            let link = inner
                .connect_receiver(
                    &target.public_key,
                    target.lan,
                    target.current,
                    ControlHandlers::default(),
                )
                .await?;
            let remote = Remote {
                pair_token: target.token,
                link,
            };
            remote.stop(&inner, generation).await.map(|()| Value::Null)
        }
        .boxed()
        .shared();
        let serial = self.serial.fetch_add(1, Ordering::AcqRel) + 1;
        lock(&self.opening).insert(
            receiver_id.clone(),
            Opening {
                serial,
                attempt: 0,
                done: done.clone(),
            },
        );
        let _settle = Settle(self, receiver_id, serial);
        done.await.map(drop)
    }

    /// `stillCurrent`: whether no newer cast, attach or stop came after `mine`.
    fn check_play(&self, mine: u64) -> Result<(), CastError> {
        if crate::backend::cast_replaced()
            || self.closing.load(Ordering::Acquire)
            || mine != self.play_intent.load(Ordering::Acquire)
        {
            return Err(cast_error("A newer cast or stop replaced this one"));
        }
        Ok(())
    }

    fn still_current(&self, mine: OpenAttempt) -> Result<(), CastError> {
        if let Some(intent) = mine.intent {
            self.check_play(intent)?;
        }
        if self.closing.load(Ordering::Acquire)
            || mine.generation != self.attempt.load(Ordering::Acquire)
        {
            return Err(cast_error("A newer cast or stop replaced this one"));
        }
        Ok(())
    }

    /// One setup attempt: open the channel, subscribe, send the command. Each wait can outlast a
    /// stop or a newer cast: after each, a replaced attempt sends the TV nothing more.
    async fn attempt_session(
        self: &Arc<Self>,
        receiver_id: &str,
        target: &ReceiverTarget,
        command: Value,
        timeout: Duration,
        mine: OpenAttempt,
    ) -> Result<Active, CastError> {
        let recovery = {
            let _active = lock(&self.active);
            self.still_current(mine)?;
            let mut pending = lock(&self.pending_load);
            if pending
                .target
                .as_ref()
                .is_some_and(|(_, tv)| tv.public_key == target.public_key)
            {
                let (send, ready) = tokio::sync::oneshot::channel();
                pending.connecting = Some(ready);
                Some(send)
            } else {
                None
            }
        };
        let serial = self.serial.fetch_add(1, Ordering::AcqRel) + 1;
        let event_inner = self.clone();
        let close_inner = self.clone();
        let on_event: EventHandler = Arc::new(move |_, body, _| {
            let Body::CastState(state) = body else {
                return;
            };
            let next = state_from_wire(state);
            let mut active = lock(&event_inner.active);
            if let Some(session) = active.as_mut()
                && session.serial == serial
                && let Value::Object(state) = next
            {
                session.state = state;
                drop(active);
                event_inner.emit_change();
            }
        });
        let on_close: OpenHandler = Arc::new(move |_: Control| {
            let taken = {
                let mut active = lock(&close_inner.active);
                match active.as_mut() {
                    Some(session) if session.serial == serial => {
                        if session.pending_stops != 0 {
                            close_inner.stream_relay.clear();
                        } else if let Some(target) = session.stop_target.take() {
                            // Only a Load, not a status-only attach, owns Stop across reconnect.
                            lock(&close_inner.pending_load).target =
                                Some((session.receiver_id.clone(), target));
                        }
                        active.take()
                    }
                    _ => None,
                }
            };
            if let Some(session) = taken {
                close_inner.disconnected(session);
            }
        });
        let handlers = ControlHandlers {
            handled: 1 << 3,
            on_request: None,
            on_event: Some(on_event),
            on_open: None,
            on_close: Some(on_close),
        };
        let link = self
            .connect_receiver(
                &target.public_key,
                target.lan.clone(),
                target.current,
                handlers,
            )
            .await?;
        let remote = Arc::new(Remote {
            pair_token: target.token.clone(),
            link,
        });
        if let Some(ready) = recovery {
            let _active = lock(&self.active);
            // A Stop during the dial took the receiver and owns this channel.
            // Otherwise publish it before Subscribe can block.
            if mine.generation == self.attempt.load(Ordering::Acquire) {
                let mut pending = lock(&self.pending_load);
                pending.live = Arc::downgrade(&remote);
                pending.connecting = None;
            } else if lock(&self.pending_load).connecting.is_none() {
                // Only a Stop that took the waiter can receive a stale dial.
                drop(ready.send(remote.clone()));
            }
        }
        self.still_current(mine)?;
        remote
            .link
            .control
            .call(
                1,
                CastSubscribe {
                    token: target.token.clone(),
                }
                .into(),
                DEFAULT_TIMEOUT,
            )
            .await?;
        let wire = command_to_wire(&command, target.token.clone());
        let reply = {
            let mut call = std::pin::pin!(remote.link.control.call(2, wire.into(), timeout));
            // The first poll writes the frame. Stop must either prevent that write or
            // see the exact channel that delivered Load, even before its reply.
            let first = {
                let _active = lock(&self.active);
                self.still_current(mine)?;
                if command["action"] == "load" {
                    *lock(&self.pending_load) = PendingLoad {
                        live: Arc::downgrade(&remote),
                        target: Some((receiver_id.to_owned(), target.clone())),
                        connecting: None,
                    };
                }
                call.as_mut().now_or_never()
            };
            let result = match first {
                Some(result) => result,
                None => call.await,
            };
            if command["action"] == "load"
                && let Err(error) = &result
                && matches!(error.code.as_deref(), Some("HANDLER_ERROR" | "UNKNOWN_OP"))
            {
                // A lost reply is not a refusal. A newer Load can already own Stop.
                let mut pending = lock(&self.pending_load);
                if pending.live.ptr_eq(&Arc::downgrade(&remote)) {
                    *pending = PendingLoad::default();
                }
            }
            result?
        };
        let Body::CastState(reply) = reply else {
            unreachable!("response type checked by the control channel")
        };
        let Value::Object(state) = state_from_wire(reply) else {
            unreachable!()
        };
        Ok(Active {
            serial,
            recovery: mine.generation,
            pending_stops: 0,
            receiver_id: receiver_id.to_owned(),
            receiver_name: target.name.clone(),
            stop_target: None,
            state,
            remote,
        })
    }

    /// A successful command is never replayed. Release the old join before asking for
    /// status on the remaining link. The open runs independently of the original waiter.
    fn disconnected(self: &Arc<Self>, session: Active) {
        let recovery = (session.pending_stops == 0).then_some(session.recovery);
        let receiver_id = session.receiver_id;
        drop(session.remote);
        self.emit_change();
        if let Some(generation) = recovery {
            drop(self.start_session(
                &receiver_id,
                json!({ "action": "status" }),
                Duration::from_secs(10),
                SessionStart::Recover(generation),
            ));
        }
    }

    /// Makes `session` the active one unless a newer cast, attach or stop came after `mine`;
    /// a refused session ends its channel and join.
    fn claim(&self, mine: OpenAttempt, mut session: Active) -> Result<bool, CastError> {
        // Stop and replacement use the same lock as this check and installation.
        let mut active = lock(&self.active);
        // A queued worker Stop still needs this channel when it dispatches.
        if self.closing.load(Ordering::Acquire)
            || mine.generation != self.attempt.load(Ordering::Acquire)
        {
            drop(active);
            drop(session);
            return Err(cast_error("A newer cast or stop replaced this one"));
        }
        // finish marks the channel closed before on_close locks active. Either we see
        // that mark here or the callback will take the session we install below.
        if session.remote.link.control.is_closed() {
            drop(active);
            drop(session);
            return Ok(false);
        }
        let pending = std::mem::take(&mut *lock(&self.pending_load));
        if pending.live.ptr_eq(&Arc::downgrade(&session.remote)) {
            session.stop_target = pending.target.map(|(_, target)| target);
        }
        let replaced = active.replace(session);
        drop(active);
        drop(replaced);
        self.emit_change();
        Ok(true)
    }

    /// Play owns its attempt from entry. Attach starts a new attempt but keeps the relay.
    fn start_session(
        self: &Arc<Self>,
        receiver_id: &str,
        command: Value,
        timeout: Duration,
        start: SessionStart,
    ) -> Shared<BoxFuture<'static, SessionResult>> {
        let target = receiver_target(receiver_id, &self.discovered(), &lock(&self.saved).clone());
        if target.token.is_empty() && target.auth != "open" {
            return futures_util::future::ready(Err(cast_error(format!(
                "Pair with {} using its 6-character TV code before casting",
                target.name
            ))))
            .boxed()
            .shared();
        }
        let mut active = lock(&self.active);
        let mine = match start {
            SessionStart::Recover(generation) => {
                let recovery = OpenAttempt {
                    generation,
                    intent: None,
                };
                if let Err(error) = self.still_current(recovery) {
                    return futures_util::future::ready(Err(error)).boxed().shared();
                }
                recovery
            }
            SessionStart::Attach => OpenAttempt {
                generation: self.attempt.fetch_add(1, Ordering::AcqRel) + 1,
                intent: Some(self.play_intent.fetch_add(1, Ordering::AcqRel) + 1),
            },
            SessionStart::Play(intent, route) => {
                if let Err(error) = self.check_play(intent) {
                    return futures_util::future::ready(Err(error)).boxed().shared();
                }
                self.stream_relay.replace(route);
                OpenAttempt {
                    generation: self.attempt.fetch_add(1, Ordering::AcqRel) + 1,
                    intent: Some(intent),
                }
            }
        };
        // A new open may wait for a delivered Load. Keep that Stop target
        // until another Load is actually sent or a session takes over.
        let mut previous = active.take();
        if let Some(session) = previous.as_mut()
            && session.pending_stops == 0
            && let Some(target) = session.stop_target.take()
        {
            lock(&self.pending_load).target = Some((session.receiver_id.clone(), target));
        }
        let mut opening = lock(&self.opening);
        let older = opening.get(receiver_id).map(|opening| opening.done.clone());
        let inner = self.clone();
        let id = receiver_id.to_owned();
        // The settle task can poll the shared open, so carry the worker's intent with it.
        let worker = crate::backend::CAST_INTENT.try_with(Clone::clone).ok();
        let done = async move {
            let open = inner.open_and_send(&id, target, command, timeout, mine, older);
            match worker {
                Some(intent) => crate::backend::CAST_INTENT.scope(intent, open).await,
                None => open.await,
            }
        }
        .boxed()
        .shared();
        let serial = self.serial.fetch_add(1, Ordering::AcqRel) + 1;
        opening.insert(
            receiver_id.to_owned(),
            Opening {
                serial,
                attempt: mine.generation,
                done: done.clone(),
            },
        );
        drop(opening);
        drop(active);
        drop(previous);
        let inner = self.clone();
        let id = receiver_id.to_owned();
        let settle = done.clone();
        tokio::spawn(async move {
            // Its caller reads the outcome; this task only waits for it to settle.
            settle.map(drop).await;
            let mut opening = lock(&inner.opening);
            if opening.get(&id).is_some_and(|kept| kept.serial == serial) {
                opening.remove(&id);
            }
        });
        done
    }

    /// `openAndSend`: opens a session with a receiver and sends it `command`: a load, or a status
    /// read to take over a TV that plays.
    async fn open_and_send(
        self: &Arc<Self>,
        receiver_id: &str,
        target: ReceiverTarget,
        command: Value,
        timeout: Duration,
        mine: OpenAttempt,
        older: Option<Shared<BoxFuture<'static, SessionResult>>>,
    ) -> SessionResult {
        // The older one has lost to this one: it closes its channel once its open or command
        // settles.
        if let Some(older) = older {
            // The older attempt's caller reads its outcome; it only has to settle first.
            older.map(drop).await;
        }
        self.still_current(mine)?;
        // The link as the wire carries it: a link longer than the wire's limit loses its tail,
        // parameters included.
        if command.get("action").and_then(Value::as_str) == Some("load") {
            let wire = command_to_wire(&command, target.token.clone());
            let sent = command
                .get("magnetUrl")
                .and_then(Value::as_str)
                .unwrap_or("");
            let trimmed = wire.magnet_url.encode_utf16().count() < sent.encode_utf16().count();
            eprintln!(
                "cast load link: {}{}",
                describe_cast_link(&wire.magnet_url),
                if trimmed { " (trimmed)" } else { "" }
            );
        }
        let first = self
            .attempt_session(receiver_id, &target, command.clone(), timeout, mine)
            .await;
        let (command, mine, timeout) = match first {
            Ok(session) => {
                if self.claim(mine, session)? {
                    return Ok(self.status());
                }
                // The reply and close arrived together. The TV already accepted the
                // command, so recover controls once without replaying Load.
                (
                    json!({"action":"status"}),
                    OpenAttempt {
                        intent: None,
                        ..mine
                    },
                    Duration::from_secs(10),
                )
            }
            Err(error) if error.message == "Receiver connection closed" => (command, mine, timeout),
            Err(error) => return Err(error),
        };
        self.still_current(mine)?;
        let session = self
            .attempt_session(receiver_id, &target, command, timeout, mine)
            .await?;
        if !self.claim(mine, session)? {
            return Err(cast_error("Receiver connection closed"));
        }
        Ok(self.status())
    }

    /// `resolveEntryToCast`.
    async fn resolve_entry_to_cast(
        &self,
        node: &Arc<dyn CastPeer>,
        key: &str,
        uri: &str,
    ) -> Result<(Value, Value), CastError> {
        if !uri.is_empty() {
            let opened = node
                .open_uri(uri, true)
                .await?
                .ok_or_else(|| cast_error("URI is not a playable watch link"))?;
            if opened.action != "watch" {
                return Err(cast_error("URI is not a playable watch link"));
            }
            let entry_key = opened
                .entry
                .get("key")
                .map(state::text_value)
                .unwrap_or_default();
            let raw = node.find_entry(&entry_key).await;
            let raw = raw.ok_or_else(|| cast_error(format!("Entry not found: {entry_key}")))?;
            return Ok((opened.entry, raw));
        }
        if key.is_empty() {
            return Err(cast_error("Entry key or watch URI required to cast"));
        }
        let raw = node
            .find_entry(key)
            .await
            .ok_or_else(|| cast_error(format!("Entry not found: {key}")))?;
        let id = raw.get("id").map(state::text_value).unwrap_or_default();
        let list = node.search(&id).await;
        let item = list
            .iter()
            .find(|entry| entry.get("key").map(state::text_value).as_deref() == Some(key))
            .cloned()
            .unwrap_or_else(|| {
                json!({
                    "key": key,
                    "source": node.source_of(key),
                    "id": id,
                    "title": raw.get("title").cloned().unwrap_or(Value::Null),
                    "size": raw.get("size").cloned().unwrap_or(json!(0)),
                    "sha256": raw.get("sha256").cloned().unwrap_or(Value::Null),
                    "magnetUrl": format_watch_uri(&watch_entry_from(&raw), "", "")
                })
            });
        Ok((item, raw))
    }

    async fn cast_play(self: &Arc<Self>, params: &Value) -> Result<Value, CastError> {
        let mine = self.begin_play();
        self.check_play(mine)?;
        let Some(node) = self.node() else {
            return Err(cast_error("P2P node is not started"));
        };
        let receiver_id = text(params, "receiverId");
        let start_position_ms = params
            .get("startPositionMs")
            .map(state::num)
            .unwrap_or(0.0)
            .max(0.0);
        let stream_url = text(params, "streamUrl").trim().to_owned();
        if !stream_url.is_empty() {
            if !super::stream_relay::is_http_stream_url(&stream_url) {
                return Err(cast_error("Stream URL must start with http:// or https://"));
            }
            let (magnet_url, route) = if super::stream_relay::url_is_loopback(&stream_url) {
                let lan_host = (self.get_lan_host)()
                    .filter(|host| !host.trim().is_empty())
                    .or_else(super::stream_relay::fallback_lan_host)
                    .unwrap_or_default();
                let (url, route) = self.stream_relay.prepare(&stream_url, &lan_host).await?;
                (url, Some(route))
            } else {
                (stream_url, None)
            };
            let entry_key = text(params, "key");
            let entry_id = text(params, "id");
            let entry_title = text(params, "title");
            let entry_size = params.get("size").map(state::num).unwrap_or(0.0).max(0.0);
            let command = json!({
                "action": "load",
                "entry": {
                    "key": if entry_key.is_empty() { "ext:stream" } else { entry_key.as_str() },
                    "id": if entry_id.is_empty() { "ext" } else { entry_id.as_str() },
                    "title": if entry_title.is_empty() { "PearTube Stream" } else { entry_title.as_str() },
                    "size": entry_size,
                    "sha256": ""
                },
                "magnetUrl": magnet_url.clone(),
                "startPositionMs": start_position_ms
            });
            let relayed = route.is_some();
            let result = self
                .start_session(
                    &receiver_id,
                    command,
                    Duration::from_secs(20),
                    SessionStart::Play(mine, route),
                )
                .await;
            if relayed && result.is_err() {
                // Only this cast's stream: a newer cast that replaced this one may already have
                // exposed its own.
                self.stream_relay.release(&magnet_url);
            }
            return result;
        }
        let key = text(params, "key");
        let uri = text(params, "uri");
        let (item, raw) = self.resolve_entry_to_cast(&node, &key, &uri).await?;
        self.check_play(mine)?;
        // A sender that holds the film opens it, so the TV fetches it from this device over their
        // connection. One that does not leaves the download to the TV: no second 4K stream onto a
        // phone's Wi-Fi.
        let local = item.get("local").is_some_and(state::truthy);
        let cached = item.get("cachedBytes").map(state::num).unwrap_or(0.0) > 0.0;
        if local || cached {
            node.warm(&raw).await;
            self.check_play(mine)?;
        }
        let source = item
            .get("source")
            .map(state::text_value)
            .unwrap_or_default();
        // With its channel, so the TV joins that channel's swarm; without one (a global-search
        // hit), with the relays that answered the search with it, as many as fit in the link the
        // wire carries.
        let watch = watch_entry_from(&raw);
        let peers = if is_hex64(&source) {
            Vec::new()
        } else {
            let offset = watch.blob.map_or(0, |blob| blob.block_offset);
            node.search_holders(&format!("{}:{offset}", watch.blobs))
        };
        let command = json!({
            "action": "load",
            "entry": {
                "key": item.get("key").cloned().unwrap_or(Value::Null),
                "id": item.get("id").cloned().unwrap_or(Value::Null),
                "title": item.get("title").cloned().unwrap_or(Value::Null),
                "size": item.get("size").cloned().unwrap_or(json!(0)),
                "sha256": item.get("sha256").cloned().unwrap_or(Value::Null)
            },
            "magnetUrl": cast_watch_link(&watch, &source, &peers),
            "startPositionMs": start_position_ms
        });
        self.start_session(
            &receiver_id,
            command,
            Duration::from_secs(20),
            SessionStart::Play(mine, None),
        )
        .await
    }

    /// While a TV is slow to answer, the app may ask again from several places; those asks share
    /// the one in flight, so none replaces it before it opens.
    async fn cast_attach(self: &Arc<Self>, params: &Value) -> Result<Value, CastError> {
        let receiver_id = text(params, "receiverId");
        let in_flight = lock(&self.opening)
            .get(&receiver_id)
            .filter(|opening| opening.attempt == self.attempt.load(Ordering::Acquire))
            .map(|opening| opening.done.clone());
        if let Some(done) = in_flight {
            return done.await;
        }
        self.start_session(
            &receiver_id,
            json!({ "action": "status" }),
            Duration::from_secs(10),
            SessionStart::Attach,
        )
        .await
    }

    async fn cast_control(self: &Arc<Self>, cmd: &Value) -> Result<Value, CastError> {
        let stop = cmd.get("action").and_then(Value::as_str) == Some("stop");
        let target = {
            let mut active = lock(&self.active);
            if stop {
                self.play_intent.fetch_add(1, Ordering::AcqRel);
                let mine = self.attempt.fetch_add(1, Ordering::AcqRel) + 1;
                if active.is_none() {
                    self.stream_relay.clear();
                }
                if let Some(session) = active.as_mut() {
                    session.recovery = mine;
                    session.pending_stops += 1;
                }
            }
            if let Some(session) = active.as_ref() {
                Ok((session.remote.clone(), session.serial))
            } else if stop && let Some(target) = lock(&self.pending_load).take() {
                Err((target, self.attempt.load(Ordering::Acquire)))
            } else {
                return Err(cast_error("No active cast session"));
            }
        };
        let (remote, serial) = match target {
            Ok(active) => active,
            Err((target, generation)) => {
                self.stop_target(target, generation).await?;
                self.emit_change();
                return Ok(self.status());
            }
        };
        let control = remote.link.control.clone();
        let pair_token = remote.pair_token.clone();
        drop(remote);
        let _pending_stop = if stop {
            Some(PendingStop {
                inner: self,
                serial,
            })
        } else {
            None
        };
        let Body::CastState(reply) = control
            .call(2, command_to_wire(cmd, pair_token).into(), DEFAULT_TIMEOUT)
            .await?
        else {
            unreachable!()
        };
        {
            let mut active = lock(&self.active);
            if let Some(session) = active.as_mut()
                && session.serial == serial
                && let Value::Object(next) = state_from_wire(reply)
            {
                session.state = next;
            }
        }
        if stop {
            let mut active = lock(&self.active);
            if active
                .as_ref()
                .is_some_and(|session| session.serial == serial)
            {
                self.stream_relay.clear();
                let previous = active.take();
                drop(active);
                drop(previous);
            }
        }
        self.emit_change();
        Ok(self.status())
    }

    async fn cast_stop(self: &Arc<Self>, stop_playback: bool) -> Result<Value, CastError> {
        // Stop only the session we retired, even if a new Play starts during the reply.
        if let (generation, Some(target)) = self.retire() {
            if stop_playback {
                drop(self.stop_target(target, generation).await);
            } else if let StopTarget::Live(remote) = target {
                remote.link.control.close();
            }
        }
        self.emit_change();
        Ok(self.status())
    }

    async fn pair_receiver(self: &Arc<Self>, params: &Value) -> Result<Value, CastError> {
        let mut id = text(params, "id");
        let code = text(params, "code");
        let uri = text(params, "uri");
        let mut public_key = text(params, "publicKey");
        let mut name = text(params, "name");
        let mut token = String::new();
        if !uri.is_empty() {
            match parse_uri(&uri).map_err(|error| cast_error(error.to_string()))? {
                ParsedUri::Receiver {
                    public_key: uri_key,
                    device_id,
                    token: uri_token,
                    name: uri_name,
                    ..
                } => {
                    public_key = uri_key;
                    token = uri_token;
                    if id.is_empty() {
                        id = device_id;
                    }
                    if name.is_empty() {
                        name = uri_name;
                    }
                }
                _ => {
                    return Err(cast_error("Expected a peartube://receiver/... URI"));
                }
            }
        }
        let address = text(params, "address");
        if !address.is_empty() {
            public_key = address.trim().to_owned();
        }
        let disc = {
            let discovered = self.discovered();
            discovered
                .iter()
                .find(|item| !id.is_empty() && item.id == id)
                .or_else(|| {
                    discovered.iter().find(|item| {
                        !item.public_key.is_empty() && item.public_key == public_key.to_lowercase()
                    })
                })
                .cloned()
        };
        let key = if !public_key.is_empty() {
            public_key.to_lowercase()
        } else if let Some(disc) = disc.as_ref() {
            disc.public_key.to_lowercase()
        } else {
            id.to_lowercase()
        };
        if !is_hex64(&key) {
            return Err(cast_error("Enter a receiver link or its 64-hex key"));
        }
        let mut record = SavedReceiver {
            id: disc
                .as_ref()
                .map(|disc| disc.id.clone())
                .filter(|id| !id.is_empty())
                .or_else(|| (!id.is_empty()).then(|| id.clone()))
                .unwrap_or_else(|| key.clone()),
            name: crate::protocol::clean_name(
                Some(&if !name.is_empty() {
                    name.clone()
                } else {
                    disc.as_ref()
                        .map(|disc| disc.name.clone())
                        .unwrap_or_default()
                }),
                "PearTube TV",
            ),
            public_key: key.clone(),
            token: token.clone(),
        };
        if record.token.is_empty() {
            let link = self
                .connect_receiver(
                    &key,
                    disc.as_ref().and_then(|disc| disc.lan.clone()),
                    disc.as_ref().is_none_or(|disc| disc.current),
                    ControlHandlers::default(),
                )
                .await?;
            let reply = link
                .control
                .call(
                    0,
                    CastPair {
                        code: super::control::bounded(&normalize_pair_code(Some(&code)), 16),
                    }
                    .into(),
                    DEFAULT_TIMEOUT,
                )
                .await;
            // The pairing's channel and join end here, paired or not; a live session to the
            // same TV keeps its own join.
            drop(link);
            let reply = match reply {
                Ok(Body::CastPaired(reply)) => reply,
                Ok(_) => unreachable!(),
                Err(error) => return Err(error.into()),
            };
            record = SavedReceiver {
                id: if reply.device_id.is_empty() {
                    record.id
                } else {
                    reply.device_id
                },
                name: crate::protocol::clean_name(
                    Some(if reply.name.is_empty() {
                        &record.name
                    } else {
                        &reply.name
                    }),
                    "PearTube TV",
                ),
                public_key: key,
                token: reply.token,
            };
        }
        lock(&self.saved).set(record.clone());
        self.persist_saved()
            .map_err(|error| CastError::new(error.to_string(), 500))?;
        self.emit_change();
        Ok(record_json(&record))
    }
}

/// `watch_entry_from`: the watch link's view of a raw announcement.
pub fn watch_entry_from(raw: &Value) -> WatchEntry {
    WatchEntry {
        id: raw.get("id").map(state::text_value).unwrap_or_default(),
        title: raw.get("title").map(state::text_value).unwrap_or_default(),
        sha256: raw.get("sha256").map(state::text_value),
        blobs: raw.get("blobs").map(state::text_value).unwrap_or_default(),
        blob: raw
            .get("blob")
            .cloned()
            .and_then(|blob| serde_json::from_value(blob).ok()),
        synthetic: raw.get("synthetic") == Some(&Value::Bool(true)),
    }
}

/// `createCastController`: finds receivers, keeps the paired ones, casts over this device's node.
pub struct CastController {
    inner: Arc<Inner>,
}

impl CastController {
    pub async fn start(options: ControllerOptions) -> Result<Self, CastError> {
        if let Err(error) = crate::storage_format::open_storage_folder(&options.storage, || Ok(()))
        {
            return Err(CastError::new(error, 500));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ =
                std::fs::set_permissions(&options.storage, std::fs::Permissions::from_mode(0o700));
        }
        let saved = SavedReceivers::load(&options.storage);
        Ok(Self {
            inner: Arc::new(Inner {
                storage: options.storage,
                saved: Mutex::new(saved),
                discovered: Mutex::new(Vec::new()),
                heard_last: Mutex::new(HashMap::new()),
                browse: Mutex::new(None),
                browse_host: Mutex::new(None),
                local_receiver: Mutex::new(None),
                active: Mutex::new(None),
                pending_load: Mutex::default(),
                stream_relay: super::stream_relay::CastStreamRelay::new(),
                play_intent: AtomicU64::new(0),
                attempt: AtomicU64::new(0),
                opening: Mutex::new(HashMap::new()),
                serial: AtomicU64::new(0),
                holds: AtomicU64::new(0),
                closing: AtomicBool::new(false),
                get_node: options.get_node,
                get_lan_host: options.get_lan_host,
                mdns: options.mdns,
                on_change: options.on_change,
            }),
        })
    }

    /// Looking for TVs on this LAN is when this device's node should become reachable to them.
    pub async fn set_lan_host(&self, host: Option<String>) {
        if let Some(node) = self.inner.node() {
            node.join_lan_topic("cast", cast_lan_topic());
        }
        self.inner.refresh_browse(host.clone());
        if let Some(receiver) = self.inner.local_receiver() {
            receiver.set_host(host).await;
        }
    }

    pub fn list_receivers(&self) -> Vec<ListedReceiver> {
        self.inner.list()
    }

    pub fn status(&self) -> Value {
        self.inner.status()
    }

    pub async fn pair_receiver(&self, params: &Value) -> Result<Value, CastError> {
        self.inner.pair_receiver(params).await
    }

    pub fn remove_receiver(&self, id: &str) -> Value {
        let removed = lock(&self.inner.saved).remove(id);
        if removed {
            if let Err(error) = self.inner.persist_saved() {
                eprintln!("failed to persist cast-receivers.json: {error}");
            }
            self.inner.emit_change();
        }
        json!({ "removed": removed })
    }

    pub async fn cast_play(&self, params: &Value) -> Result<Value, CastError> {
        self.inner.cast_play(params).await
    }

    pub async fn cast_attach(&self, params: &Value) -> Result<Value, CastError> {
        self.inner.cast_attach(params).await
    }

    pub async fn cast_control(&self, cmd: &Value) -> Result<Value, CastError> {
        self.inner.cast_control(cmd).await
    }

    pub async fn cast_stop(&self, stop_playback: bool) -> Result<Value, CastError> {
        self.inner.cast_stop(stop_playback).await
    }

    /// `startLocalReceiver`: this device becomes the TV a sender pairs with.
    pub async fn start_local_receiver(
        &self,
        options: super::receiver::ReceiverOptions,
    ) -> Result<Value, CastError> {
        let previous = lock(&self.inner.local_receiver).take();
        if let Some(previous) = previous {
            previous.close().await;
        }
        let receiver = Arc::new(Receiver::start(options).await?);
        self.inner
            .local_receiver
            .lock()
            .map_err(|_| CastError::new("The cast controller is poisoned", 500))?
            .replace(receiver.clone());
        self.inner.emit_change();
        Ok(receiver.info())
    }

    pub fn report_local_receiver_state(&self, patch: &Value) -> Option<Value> {
        self.inner
            .local_receiver()
            .map(|receiver| state::to_json(&receiver.report_state(patch)))
    }

    /// The LAN address the app last sampled (`getLanHost`).
    pub fn lan_host(&self) -> Option<String> {
        (self.inner.get_lan_host)()
    }

    pub async fn close(&self) {
        if self.inner.closing.swap(true, Ordering::AcqRel) {
            return;
        }
        if let (_, Some(StopTarget::Live(remote))) = self.inner.retire() {
            remote.link.control.close();
        }
        self.inner.stream_relay.close().await;
        if let Some(previous) = lock(&self.inner.browse).take() {
            previous.stop();
        }
        let receiver = lock(&self.inner.local_receiver).take();
        if let Some(receiver) = receiver {
            receiver.close().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn saved_receivers_round_trip_and_a_stop_retires_the_session() {
        let storage = tempfile::tempdir().unwrap();
        let controller = CastController::start(ControllerOptions {
            storage: storage.path().to_owned(),
            ..ControllerOptions::default()
        })
        .await
        .unwrap();
        assert_eq!(controller.status()["session"], Value::Null);
        assert!(controller.list_receivers().is_empty());
        // A stop with nothing active is a no-op that still reports the (empty) status.
        let status = controller.cast_stop(true).await.unwrap();
        assert_eq!(status["session"], Value::Null);
        controller.close().await;
    }

    /// A Stop owed to a TV that a Load reached, which went offline since: the Stop dials it on its
    /// own, gives up at its 10 s bound before the dial's 30 s end, and lets go of what the dial
    /// took through the node's adapter, its connection listener and its peer join.
    #[tokio::test]
    async fn a_stop_that_dials_an_offline_tv_leaves_no_listener_or_peer_join() {
        let storage = tempfile::tempdir().expect("tempdir");
        let node = crate::node::core::create_node(json!({
            "storage": storage.path().join("node"),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
            "guest": true,
        }))
        .await
        .expect("create_node");
        let get = node.clone();
        let controller = Arc::new(
            CastController::start(ControllerOptions {
                storage: storage.path().to_owned(),
                get_node: Arc::new(move || {
                    let peer = super::super::adapters::NodePeer::new(get.clone());
                    Some(Arc::new(peer) as Arc<dyn CastPeer>)
                }),
                ..ControllerOptions::default()
            })
            .await
            .expect("controller starts"),
        );
        let net = node.net();
        let before = (net.connection_listener_count(), net.peer_owner_count());
        *lock(&controller.inner.pending_load) = PendingLoad {
            target: Some((
                "tv".to_owned(),
                ReceiverTarget {
                    public_key: "cc".repeat(32),
                    lan: None,
                    current: true,
                    token: "token".to_owned(),
                    name: "TV".to_owned(),
                    auth: String::new(),
                },
            )),
            ..PendingLoad::default()
        };
        // The paused clock reaches the Stop's bound once nothing else runs.
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let stop = tokio::spawn({
            let controller = controller.clone();
            async move { controller.cast_stop(true).await.map(drop) }
        });
        let dialing = async {
            while net.peer_owner_count() == before.1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(1), dialing)
            .await
            .expect("the Stop dials the TV");
        assert_eq!(
            net.connection_listener_count(),
            before.0 + 1,
            "the dial listens for the TV"
        );
        stop.await.expect("stop task").expect("stop");
        // `cast_stop` reports the status either way: the time says the bound cut the 30 s dial.
        let took = started.elapsed();
        assert!(
            took >= Duration::from_secs(10) && took < Duration::from_secs(30),
            "the Stop ends at its bound, not the dial's: {took:?}"
        );
        assert_eq!(
            (net.connection_listener_count(), net.peer_owner_count()),
            before,
            "the cut dial keeps a listener or a peer join"
        );
        controller.close().await;
        node.close().await.expect("close node");
    }

    #[tokio::test]
    async fn pairing_needs_a_receiver_link_or_key() {
        let storage = tempfile::tempdir().unwrap();
        let controller = CastController::start(ControllerOptions {
            storage: storage.path().to_owned(),
            ..ControllerOptions::default()
        })
        .await
        .unwrap();
        let error = controller
            .pair_receiver(&json!({ "code": "ABC123" }))
            .await
            .expect_err("no key");
        assert_eq!(error.message, "Enter a receiver link or its 64-hex key");
        controller.close().await;
    }

    #[test]
    fn a_watch_link_keeps_its_blob_and_channel() {
        let raw = json!({
            "id": "imdb:tt0133093",
            "title": "The Matrix",
            "sha256": "ab".repeat(32),
            "blobs": "cd".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 3, "byteOffset": 0, "byteLength": 1200 },
            "source": "ef".repeat(32)
        });
        let uri = format_watch_uri(&watch_entry_from(&raw), &"ef".repeat(32), "channel");
        assert!(uri.contains("kind=channel"));
        match parse_uri(&uri).unwrap() {
            ParsedUri::Watch { entry, .. } => {
                assert_eq!(entry.blobs, "cd".repeat(32));
                assert_eq!(entry.blob.block_length, 3);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// `the logged link tells a channel source from relay peer hints, and a stream from both`
    /// (`test/cast-media-key.test.js`).
    #[test]
    fn the_logged_link_tells_a_channel_source_from_relay_peer_hints() {
        let key = "ab".repeat(32);
        let peer = "cd".repeat(32);
        assert_eq!(
            describe_cast_link(&format!(
                "peartube://watch/{key}:0:2:0:9?id=x&title=y&source={peer}&kind=channel"
            )),
            "watch abababab… params=id,title,source,kind"
        );
        assert_eq!(
            describe_cast_link(&format!(
                "peartube://watch/{key}:0:2:0:9?id=x&title=y&peers={peer},{key}"
            )),
            "watch abababab… params=id,title,peers(2)"
        );
        assert_eq!(
            describe_cast_link("http://10.0.0.5:8174/v1/blob?key=secret"),
            "http stream"
        );
    }

    /// `a film whose title is too long for the wire logs a link that keeps its channel`
    /// (`test/cast-media-key.test.js`, `test/cast-link-length.test.js`): 220 CJK characters
    /// encode to 1980 bytes of the link; the title is cut, whole characters, so the channel
    /// source and kind go out and the wire cuts nothing.
    #[test]
    fn a_title_too_long_for_the_wire_gives_way_to_the_channel() {
        let title = "鉄".repeat(220);
        let channel = "ef".repeat(32);
        let raw = json!({
            "id": "imdb:tt0371746",
            "title": title,
            "sha256": "ab".repeat(32),
            "blobs": "cd".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 16, "byteOffset": 0, "byteLength": 1048576 }
        });
        let link = cast_watch_link(&watch_entry_from(&raw), &channel, &[]);
        assert!(
            link.len() <= MAX_LINK,
            "the link fits the wire: {}",
            link.len()
        );
        assert_eq!(
            describe_cast_link(&link),
            format!(
                "watch {}… params=id,title,sha256,source,kind",
                "cd".repeat(4)
            )
        );
        let parsed = serde_json::to_value(parse_uri(&link).expect("a watch link")).expect("json");
        assert_eq!(parsed["sourceKey"], json!(channel));
        let cut = parsed["entry"]["title"].as_str().unwrap_or_default();
        assert!(!cut.is_empty() && title.starts_with(cut));

        // A global-search hit: the title gives way before the relay hints do.
        let hints = vec!["12".repeat(32), "34".repeat(32)];
        let raw = json!({
            "id": "imdb:tt0371746",
            "title": title,
            "blobs": "cd".repeat(32),
            "blob": { "blockOffset": 0, "blockLength": 16, "byteOffset": 0, "byteLength": 1048576 }
        });
        let link = cast_watch_link(&watch_entry_from(&raw), "", &hints);
        assert!(
            link.len() <= MAX_LINK,
            "the link fits the wire: {}",
            link.len()
        );
        assert_eq!(
            describe_cast_link(&link),
            format!("watch {}… params=id,title,peers(2)", "cd".repeat(4))
        );
        let parsed = serde_json::to_value(parse_uri(&link).expect("a watch link")).expect("json");
        assert_eq!(parsed["peers"], json!(hints));
        let cut = parsed["entry"]["title"].as_str().unwrap_or_default();
        assert!(!cut.is_empty() && title.starts_with(cut));
    }

    #[test]
    fn pairing_codes_normalize_before_compare() {
        use super::super::pairing::{random_hex, safe_equal};
        assert!(safe_equal(
            Some(&normalize_pair_code(Some(" abc-123 "))),
            Some("ABC123")
        ));
        assert_eq!(random_hex(16).len(), 32);
    }

    #[tokio::test]
    async fn a_restarted_receiver_stays_listed_when_its_old_advertisement_goes_down() {
        use crate::cast::mdns::{BrowsedService, advertisement_txt, instance_name, service_type};

        const ID: &str = "0123456789abcdef0123456789abcdef";

        fn browsed(id: &str, nonce: &str, port: u16) -> BrowsedService {
            let name = instance_name("Kitchen TV", id, nonce);
            BrowsedService {
                fullname: format!("{name}.{}", service_type()),
                name,
                port,
                addresses: Vec::new(),
                txt: advertisement_txt(
                    id,
                    "Kitchen TV",
                    Some("192.168.1.9"),
                    &"ab".repeat(32),
                    port,
                    false,
                ),
            }
        }

        let storage = tempfile::tempdir().expect("tempdir");
        let controller = CastController::start(ControllerOptions {
            storage: storage.path().to_owned(),
            ..ControllerOptions::default()
        })
        .await
        .expect("start cast controller");
        let first = browsed(ID, "aaa", 40_000);
        let second = browsed(ID, "bbb", 40_001);
        assert_ne!(first.fullname, second.fullname);
        controller.inner.on_service(first.clone());
        controller.inner.on_service(second.clone());
        controller.inner.on_service_down(&first.fullname);
        let discovered = controller.inner.discovered();
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].id, ID);
        assert_eq!(
            discovered[0].lan,
            Some(LanAddress {
                host: "192.168.1.9".to_owned(),
                port: 40_001
            })
        );
        controller.inner.on_service_down(&second.fullname);
        assert!(controller.inner.discovered().is_empty());
        controller.close().await;
    }
}
