//! Two overlapping pairing attempts on one device, in every way the older one can end or stall,
//! against the invariants the device and its inviters keep (the app's twin is the matrix in
//! `test/pair-attempts.test.js`):
//!
//! - P1: the code the device shows is the newest live attempt's. A TV accept that started
//!   before another one never shows its code, however late its handshake ends.
//! - P2: a retry after a closed connection is accepted by the inviter.
//! - P3: every LAN hold, topic count, direct peer join and listener an attempt took is released
//!   when it ends, by any path.
//! - P4: the inviter holds at most one request, and it is the joining device's.
//! - P5: an inviter's approve grants the device's writer, approves the device and says it
//!   approved, all three or none.
//!
//! The devices meet over in-memory connections, so each cell decides when a connection comes
//! and goes. Attempt A starts first, attempt B second; B waits at its inviter while A's cell runs.
//!
//! The `…Then…` cells send a pairing call and, right behind it, a cancel, a vault lock or a
//! close, as the worker reads two requests of one write: the call runs up to its first wait,
//! then the end runs, with no wait for discovery or the LAN hold between them. They run on one
//! thread, as the worker's loop does, so a step the call left for later runs only after the end.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use protomux::{Mux, StreamInfo};
use serde_json::json;
use tempfile::TempDir;

use super::Node as _;
use super::api::CodedError;
use super::core::{CoreNode, create_node};
use super::network::ConnectionHandle;
use super::pair_candidate_host::OP_RESULT;
use super::pair_transport::PAIR_CANDIDATE_SPEC;
use super::pairing::{
    DevicePairing, PAIR_SPEC, PairAcceptOptions, PairAcceptResult, PairApproveResult,
    PairJoinOptions, PairJoinResult, PairStartOptions,
};
use crate::control_channel::{
    Control, ControlHandlers, RequestHandler, open_channel, serve_channel,
};
use crate::control_protocol::Body;
use crate::mnemonic::generate_recovery_phrase;
use crate::pairing::{
    compute_pair_request_mac, create_pair_candidate_invite, derive_pair_candidate_keys,
    derive_pair_keys, parse_pair_candidate_invite, parse_pair_invite,
};
use crate::protocol::hex_encode;
use crate::wire::peartube::{PairCandidateResult, PairRequest};

/// The longest wait for one step; the devices are in one process.
const STEP: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cell {
    /// A reaches its inviter only after B shows its code.
    ConnectsLate,
    /// A reaches its inviter late and the inviter denies it.
    Rejected,
    /// A's connection closes before its inviter gets the request.
    ClosedBeforeRequest,
    /// A's connection closes after its inviter got the request.
    ClosedAfterRequest,
    /// A's inviter cancels its session while A waits.
    InviterCancelled,
    /// A's caller goes away while A looks for its inviter (an HTTP request cut by suspend).
    CallerDropped,
    /// Two accepts of TV QRs: A's TV cancels while B waits for approval.
    RemoteCancelWhileBAccepts,
    /// Two accepts of TV QRs: A's TV answers only after B shows its code.
    ASucceedsLateAfterBShows,
    /// Two accepts of TV QRs: A's TV answers only after B's session ended.
    ASucceedsLateAfterBFinishes,
    /// The phone cancels while its accept still connects to the TV.
    CancelWhileConnecting,
    /// The vault locks (a suspend) while the accept still connects to the TV.
    VaultLockWhileConnecting,
    /// The node closes its pairing while the accept still connects to the TV.
    CloseWhileConnecting,
    /// The phone accepts a TV QR and cancels right behind it.
    AcceptThenCancel,
    /// The phone accepts a TV QR and its vault locks right behind it.
    AcceptThenVaultLock,
    /// The phone accepts a TV QR and its node closes its pairing right behind it.
    AcceptThenClose,
    /// The phone approves the TV whose code it shows and cancels right behind it.
    ApproveThenCancel,
    /// The phone approves the TV whose code it shows and its vault locks right behind it.
    ApproveThenVaultLock,
    /// The phone approves the TV whose code it shows and closes its pairing right behind it.
    ApproveThenClose,
    /// The device sends a pairing request and cancels right behind it.
    JoinThenCancel,
    /// The device sends a pairing request and its vault locks right behind it.
    JoinThenVaultLock,
    /// The device sends a pairing request and closes its pairing right behind it.
    JoinThenClose,
    /// A device that sends its own writer key is approved and the inviter cancels right behind.
    GrantThenCancel,
    /// A device that sends its own writer key is approved and the inviter's vault locks right
    /// behind.
    GrantThenVaultLock,
    /// A device that sends its own writer key is approved and the inviter closes its pairing
    /// right behind.
    GrantThenClose,
}

impl Cell {
    fn ends_by_close(self) -> bool {
        matches!(
            self,
            Self::CloseWhileConnecting
                | Self::AcceptThenClose
                | Self::ApproveThenClose
                | Self::JoinThenClose
                | Self::GrantThenClose
        )
    }
}

const CELLS: [Cell; 24] = [
    Cell::ConnectsLate,
    Cell::Rejected,
    Cell::ClosedBeforeRequest,
    Cell::ClosedAfterRequest,
    Cell::InviterCancelled,
    Cell::CallerDropped,
    Cell::RemoteCancelWhileBAccepts,
    Cell::ASucceedsLateAfterBShows,
    Cell::ASucceedsLateAfterBFinishes,
    Cell::CancelWhileConnecting,
    Cell::VaultLockWhileConnecting,
    Cell::CloseWhileConnecting,
    Cell::AcceptThenCancel,
    Cell::AcceptThenVaultLock,
    Cell::AcceptThenClose,
    Cell::ApproveThenCancel,
    Cell::ApproveThenVaultLock,
    Cell::ApproveThenClose,
    Cell::JoinThenCancel,
    Cell::JoinThenVaultLock,
    Cell::JoinThenClose,
    Cell::GrantThenCancel,
    Cell::GrantThenVaultLock,
    Cell::GrantThenClose,
];

/// A pairing call the cell sends as the worker does.
type Call<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Sends `call` as the worker sends a request: polled once, up to its first pending await,
/// before the next request is read. Its reply when it needed no wait.
async fn send<T>(call: &mut Call<T>) -> Option<T> {
    match futures_util::poll!(call.as_mut()) {
        Poll::Ready(done) => Some(done),
        Poll::Pending => None,
    }
}

/// The rest of a sent call, for at most [`STEP`].
async fn reply<T>(sent: Option<T>, call: Call<T>) -> Option<T> {
    match sent {
        Some(done) => Some(done),
        None => tokio::time::timeout(STEP, call).await.ok(),
    }
}

/// Ends what the cell ends on `pairing`: the reason an accept it ended fails with.
fn end_attempt(cell: Cell, pairing: &DevicePairing) -> &'static str {
    match cell {
        Cell::CancelWhileConnecting
        | Cell::AcceptThenCancel
        | Cell::ApproveThenCancel
        | Cell::JoinThenCancel
        | Cell::GrantThenCancel => {
            pairing.cancel("cancelled");
            "cancelled"
        }
        Cell::VaultLockWhileConnecting
        | Cell::AcceptThenVaultLock
        | Cell::ApproveThenVaultLock
        | Cell::JoinThenVaultLock
        | Cell::GrantThenVaultLock => {
            pairing.on_vault_lock();
            "vault_locked"
        }
        _ => {
            pairing.close();
            "node_closed"
        }
    }
}

/// The connection listeners `device` keeps once the cell's end ran. A closed pairing holds no
/// listeners of its own: what a closed idle device keeps is the mark.
async fn listeners_after(cell: Cell, device: &Peer) -> usize {
    if !cell.ends_by_close() {
        return device.node.net().connection_listener_count();
    }
    let idle = Peer::open(false).await;
    idle.pairing().close();
    let listeners = idle.node.net().connection_listener_count();
    idle.close().await;
    listeners
}

/// Runs a `…Then…` cell on a runtime of one thread, as the worker's loop runs its calls.
async fn on_one_thread(cell: Cell) -> Findings {
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("cell runtime")
            .block_on(async move {
                match cell {
                    Cell::AcceptThenCancel | Cell::AcceptThenVaultLock | Cell::AcceptThenClose => {
                        run_ended_accept_cell(cell).await
                    }
                    Cell::ApproveThenCancel
                    | Cell::ApproveThenVaultLock
                    | Cell::ApproveThenClose => run_approve_then_end_cell(cell).await,
                    Cell::GrantThenCancel | Cell::GrantThenVaultLock | Cell::GrantThenClose => {
                        run_grant_then_end_cell(cell).await
                    }
                    _ => run_join_then_end_cell(cell).await,
                }
            })
    })
    .await
    .expect("cell thread")
}

struct Peer {
    node: Arc<CoreNode>,
    _dir: TempDir,
}

impl Peer {
    async fn open(guest: bool) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut options = json!({
            "storage": dir.path(),
            "bootstrap": ["127.0.0.1:9"],
            "worklet": true,
        });
        if guest {
            options["guest"] = json!(true);
        } else {
            options["mnemonic"] = json!(generate_recovery_phrase(12).0);
            // Words alone never make a device the creator, and only a creator can grant.
            options["found"] = json!(true);
        }
        let node = create_node(options).await.expect("create_node");
        Self { node, _dir: dir }
    }

    fn pairing(&self) -> Arc<DevicePairing> {
        Arc::clone(self.node.pairing().expect("pairing"))
    }

    fn key(&self) -> [u8; 32] {
        self.node.net().peer_key()
    }

    async fn close(self) {
        self.node.close().await.expect("close node");
    }
}

/// Both ends of an in-memory connection, as the swarm wires one into each node.
struct Link(ConnectionHandle, ConnectionHandle);

impl Link {
    fn close(&self) {
        self.0.close();
        self.1.close();
    }
}

fn muxes() -> (Mux, Mux) {
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let a = Mux::new(
        ar,
        aw,
        StreamInfo {
            is_initiator: true,
            ..StreamInfo::default()
        },
    );
    (a, Mux::new(br, bw, StreamInfo::default()))
}

fn link(a: &Peer, b: &Peer) -> Link {
    let (am, bm) = muxes();
    Link(
        a.node.net().attach_test_conn(b.key(), am),
        b.node.net().attach_test_conn(a.key(), bm),
    )
}

/// Polls `probe` until it holds, for at most [`STEP`]; whether it did.
async fn eventually(mut probe: impl FnMut() -> bool) -> bool {
    let until = tokio::time::Instant::now() + STEP;
    loop {
        if probe() {
            return true;
        }
        if tokio::time::Instant::now() >= until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn join_opts(uri: &str, timeout_ms: u64) -> PairJoinOptions {
    PairJoinOptions {
        uri: Some(uri.to_owned()),
        device_name: Some("Device".to_owned()),
        timeout_ms: Some(timeout_ms),
        apply_now: Some(false),
        ..PairJoinOptions::default()
    }
}

fn accept_opts(uri: &str, timeout_ms: u64) -> PairAcceptOptions {
    PairAcceptOptions {
        uri: uri.to_owned(),
        phone_name: "Phone".to_owned(),
        device_name: String::new(),
        timeout_ms: Some(timeout_ms),
    }
}

type Join = tokio::task::JoinHandle<Result<PairJoinResult, String>>;

fn spawn_join(device: &Peer, uri: &str, timeout_ms: u64) -> Join {
    let pairing = device.pairing();
    let opts = join_opts(uri, timeout_ms);
    tokio::spawn(async move { pairing.join(opts).await })
}

/// What one cell broke, by invariant.
#[derive(Default)]
struct Findings(Vec<(&'static str, String)>);

impl Findings {
    fn check(&mut self, invariant: &'static str, held: bool, what: impl Into<String>) {
        if !held {
            self.0.push((invariant, what.into()));
        }
    }

    fn broke(&self, invariant: &str) -> bool {
        self.0.iter().any(|(broken, _)| *broken == invariant)
    }
}

/// P1 for joins: the device shows the code of the request `inviter` holds from it.
async fn shows_request_of(device: &Peer, inviter: &Peer) -> bool {
    let (device, inviter) = (device.pairing(), inviter.pairing());
    eventually(|| {
        let shown = device.status().joining.map(|joining| joining.sas_code);
        let held = inviter
            .status()
            .pending_request
            .map(|request| request.sas_code);
        shown.is_some() && shown == held
    })
    .await
}

/// P4: the inviter's request, when it holds one, is the device's.
fn holds_only_device(inviter: &Peer, device: &Peer) -> bool {
    inviter
        .pairing()
        .status()
        .pending_request
        .is_none_or(|request| request.peer_key == hex_encode(&device.key()))
}

/// P3: nothing of the attempts on `topics` to `peers` is held once they ended.
async fn released(
    device: &Peer,
    topics: &[[u8; 32]],
    peers: &[[u8; 32]],
    listeners: usize,
    found: &mut Findings,
) {
    let net = device.node.net();
    let lan = eventually(|| topics.iter().all(|topic| !net.lan_holds(*topic))).await;
    found.check("P3", lan, "a LAN hold of an ended attempt stayed");
    let named = eventually(|| peers.iter().all(|peer| !net.names_peer(&hex_encode(peer)))).await;
    found.check("P3", named, "a direct peer join of an ended attempt stayed");
    let swarm = eventually(|| {
        topics
            .iter()
            .all(|topic| net.session_topic_holds(*topic) == 0)
    })
    .await;
    found.check("P3", swarm, "a topic session of an ended attempt stayed");
    let listening = eventually(|| net.connection_listener_count() == listeners).await;
    found.check(
        "P3",
        listening,
        format!(
            "connection listeners: {} after, {listeners} before",
            net.connection_listener_count()
        ),
    );
}

async fn ended(join: Join) -> Result<PairJoinResult, String> {
    tokio::time::timeout(STEP, join).await.map_or_else(
        |_| Err("still running".to_owned()),
        |done| done.expect("join task"),
    )
}

/// Denies the request `inviter` holds, if any.
fn deny(inviter: &Peer) {
    if let Some(request) = inviter.pairing().status().pending_request {
        inviter
            .pairing()
            .deny(&request.request_id, "denied")
            .expect("deny the request the inviter holds");
    }
}

async fn run_join_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let device = Peer::open(false).await;
    let inviter_a = Peer::open(false).await;
    let inviter_b = Peer::open(false).await;
    let listeners = device.node.net().connection_listener_count();

    let start = |peer: &Peer| {
        peer.pairing()
            .start(PairStartOptions::default())
            .expect("start")
            .uri
            .expect("uri")
    };
    let (uri_a, uri_b) = (start(&inviter_a), start(&inviter_b));
    let topic = |uri: &str| {
        let invite = parse_pair_invite(uri).expect("invite");
        derive_pair_keys(&invite.invite_secret).pair_topic
    };
    let topics = [topic(&uri_a), topic(&uri_b)];

    // A looks for its inviter, which it cannot reach yet. A dropped caller's attempt ends at
    // its own timeout.
    let a_timeout = if matches!(cell, Cell::CallerDropped) {
        1_500
    } else {
        60_000
    };
    let join_a = spawn_join(&device, &uri_a, a_timeout);
    let net = device.node.net();
    found.check(
        "P3",
        eventually(|| net.lan_holds(topics[0])).await,
        "A holds no LAN topic while it looks",
    );
    let join_b = spawn_join(&device, &uri_b, 60_000);
    let _link_b = link(&device, &inviter_b);
    found.check(
        "P1",
        shows_request_of(&device, &inviter_b).await,
        "the device does not show B's code",
    );

    let mut join_a = Some(join_a);
    match cell {
        Cell::ConnectsLate | Cell::Rejected | Cell::InviterCancelled => {
            let _link_a = link(&device, &inviter_a);
            let a = inviter_a.pairing();
            found.check(
                "P2",
                eventually(|| a.status().pending_request.is_some()).await,
                "A's inviter got no request",
            );
            found.check(
                "P4",
                holds_only_device(&inviter_a, &device),
                "A's inviter holds another request",
            );
            found.check(
                "P1",
                shows_request_of(&device, &inviter_b).await,
                "A's late code replaced B's",
            );
            match cell {
                Cell::Rejected => deny(&inviter_a),
                Cell::InviterCancelled => {
                    let _ = a.cancel("cancelled");
                }
                _ => {}
            }
            if !matches!(cell, Cell::ConnectsLate) {
                let a_end = ended(join_a.take().expect("A")).await;
                found.check("P1", a_end.is_err(), format!("A did not fail: {a_end:?}"));
                found.check(
                    "P1",
                    shows_request_of(&device, &inviter_b).await,
                    "A's end cleared B's code",
                );
            }
        }
        Cell::ClosedBeforeRequest => {
            // A's first answer sets its code and notifies before the request goes: the
            // inviter's end of the connection closes right there, so the request never lands.
            let (device_mux, inviter_mux) = muxes();
            let inviter_end = inviter_a
                .node
                .net()
                .attach_test_conn(device.key(), inviter_mux);
            let fired = Arc::new(AtomicBool::new(false));
            let unlisten = device.pairing().on_change(Box::new({
                let fired = Arc::clone(&fired);
                move |_| {
                    if !fired.swap(true, Ordering::AcqRel) {
                        inviter_end.close();
                    }
                }
            }));
            let device_end = device
                .node
                .net()
                .attach_test_conn(inviter_a.key(), device_mux);
            let a = inviter_a.pairing();
            let closed =
                eventually(|| fired.load(Ordering::Acquire) && device_end.destroyed()).await;
            unlisten();
            found.check("P2", closed, "A never answered on its first connection");
            found.check(
                "P2",
                a.status().pending_request.is_none(),
                "A's inviter holds a request that never reached it",
            );
            let _link_a = link(&device, &inviter_a);
            found.check(
                "P2",
                eventually(|| a.status().pending_request.is_some()).await,
                "A's inviter refused the retry",
            );
            found.check(
                "P4",
                holds_only_device(&inviter_a, &device),
                "A's inviter holds another request",
            );
            found.check(
                "P1",
                shows_request_of(&device, &inviter_b).await,
                "A's retry replaced B's code",
            );
        }
        Cell::ClosedAfterRequest => {
            let first = link(&device, &inviter_a);
            let a = inviter_a.pairing();
            let got = eventually(|| a.status().pending_request.is_some()).await;
            found.check("P2", got, "A's inviter got no request");
            let first_id = a.status().pending_request.map(|request| request.request_id);
            first.close();
            let _link_a = link(&device, &inviter_a);
            let retried = eventually(|| {
                a.status()
                    .pending_request
                    .is_some_and(|request| Some(&request.request_id) != first_id.as_ref())
            })
            .await;
            found.check("P2", retried, "A's inviter did not take the retry");
            let a_alive = join_a.as_ref().is_some_and(|join| !join.is_finished());
            found.check("P2", a_alive, "A failed on its retry");
            found.check(
                "P4",
                holds_only_device(&inviter_a, &device),
                "A's inviter holds another request",
            );
            found.check(
                "P1",
                shows_request_of(&device, &inviter_b).await,
                "A's retry replaced B's code",
            );
        }
        Cell::CallerDropped => {
            join_a.take().expect("A").abort();
            // The attempt runs on to its timeout and lets go of its holds while B still waits.
            let gone =
                eventually(|| !net.lan_holds(topics[0]) && net.session_topic_holds(topics[0]) == 0)
                    .await;
            found.check("P3", gone, "the dropped attempt kept its holds");
            found.check(
                "P1",
                shows_request_of(&device, &inviter_b).await,
                "the dropped attempt cleared B's code",
            );
        }
        Cell::RemoteCancelWhileBAccepts
        | Cell::ASucceedsLateAfterBShows
        | Cell::ASucceedsLateAfterBFinishes
        | Cell::CancelWhileConnecting
        | Cell::VaultLockWhileConnecting
        | Cell::CloseWhileConnecting
        | Cell::AcceptThenCancel
        | Cell::AcceptThenVaultLock
        | Cell::AcceptThenClose
        | Cell::ApproveThenCancel
        | Cell::ApproveThenVaultLock
        | Cell::ApproveThenClose
        | Cell::JoinThenCancel
        | Cell::JoinThenVaultLock
        | Cell::JoinThenClose
        | Cell::GrantThenCancel
        | Cell::GrantThenVaultLock
        | Cell::GrantThenClose => unreachable!("a cell of its own runner"),
    }

    deny(&inviter_a);
    if let Some(join) = join_a.take() {
        let a_end = ended(join).await;
        found.check(
            "P1",
            a_end.is_err(),
            format!("A did not end on the deny: {a_end:?}"),
        );
    }
    deny(&inviter_b);
    let b_end = ended(join_b).await;
    found.check(
        "P1",
        b_end.is_err(),
        format!("B did not end on the deny: {b_end:?}"),
    );
    found.check(
        "P1",
        device.pairing().status().joining.is_none(),
        "a code stayed after both attempts ended",
    );
    let peers = [inviter_a.key(), inviter_b.key()];
    released(&device, &topics, &peers, listeners, &mut found).await;

    device.close().await;
    inviter_a.close().await;
    inviter_b.close().await;
    found
}

/// A second scan of the TV QR whose accept still connects joins that accept: the phone shows
/// that TV's code and neither scan fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_scan_of_a_tv_qr_whose_accept_still_connects_shows_that_tv_code() {
    let phone = Peer::open(false).await;
    let tv = Peer::open(true).await;
    let qr = tv_qr(&tv);
    let scan = || {
        let pairing = phone.pairing();
        let opts = accept_opts(&qr, 3_000);
        tokio::spawn(async move { pairing.accept(opts).await })
    };
    let first = scan();
    let net = phone.node.net();
    assert!(
        eventually(|| net.lan_holds(qr_topic(&qr))).await,
        "the first scan looks for its TV"
    );
    let second = scan();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _link = link(&phone, &tv);
    let first = first.await.expect("accept task").map(|_| ());
    let second = second.await.expect("accept task").map(|_| ());
    assert!(
        shows_code_of(&phone, &tv),
        "the phone shows no TV code: {first:?}"
    );
    assert!(
        first.is_ok() && second.is_ok(),
        "a scan failed: {first:?} {second:?}"
    );
    phone.close().await;
    tv.close().await;
}

/// A scan after a Cancel starts its own accept: the cancelled accept ends with the cancel and
/// opens no channel, and the phone shows the TV's code.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_after_a_cancel_starts_its_own_accept_and_shows_the_tv_code() {
    let phone = Peer::open(false).await;
    let tv = Peer::open(true).await;
    let qr = tv_qr(&tv);
    // Longer than the wait below, so that a scan ends only by the cancel or with a code.
    let scan = || {
        let pairing = phone.pairing();
        let opts = accept_opts(&qr, 30_000);
        tokio::spawn(async move { pairing.accept(opts).await })
    };
    let first = scan();
    let net = phone.node.net();
    assert!(
        eventually(|| net.lan_holds(qr_topic(&qr))).await,
        "the first scan looks for its TV"
    );
    let listening = net.connection_listener_count();
    phone.pairing().cancel("cancelled");
    let second = scan();
    // The new scan looks for the TV beside the cancelled one, which waits for a connection. A
    // scan that joined the cancelled accept never does: then the wait ends at its bound.
    eventually(|| net.connection_listener_count() > listening).await;
    let _link = link(&phone, &tv);
    let first = first.await.expect("accept task").map(|_| ());
    let second = second.await.expect("accept task").map(|_| ());
    assert_eq!(
        first.map_err(|error| error.message),
        Err("cancelled".to_owned()),
        "the cancelled scan ends"
    );
    assert!(second.is_ok(), "the new scan failed: {second:?}");
    assert!(shows_code_of(&phone, &tv), "the phone shows the TV code");
    phone.close().await;
    tv.close().await;
}

/// A phone and a TV on a link whose TV sends nothing while the test corks its mux, and the
/// events the TV emits.
struct HeldTv {
    phone: Peer,
    tv: Peer,
    qr: String,
    phone_mux: Mux,
    tv_mux: Mux,
    tv_events: tokio::sync::broadcast::Receiver<serde_json::Value>,
    seen: Vec<String>,
    _link: Link,
}

impl HeldTv {
    /// The TV's mux starts corked.
    async fn open() -> Self {
        let phone = Peer::open(false).await;
        let tv = Peer::open(true).await;
        let qr = tv_qr(&tv);
        let tv_events = tv.pairing().on_event();
        let (phone_mux, tv_mux) = muxes();
        tv_mux.cork();
        let link = Link(
            phone
                .node
                .net()
                .attach_test_conn(tv.key(), phone_mux.clone()),
            tv.node.net().attach_test_conn(phone.key(), tv_mux.clone()),
        );
        Self {
            phone,
            tv,
            qr,
            phone_mux,
            tv_mux,
            tv_events,
            seen: Vec::new(),
            _link: link,
        }
    }

    fn scan(&self) -> tokio::task::JoinHandle<Result<PairAcceptResult, CodedError>> {
        let pairing = self.phone.pairing();
        let opts = accept_opts(&self.qr, 30_000);
        tokio::spawn(async move { pairing.accept(opts).await })
    }

    /// Whether the phone's pairing channel waits for the TV or is open.
    async fn opening(&self) -> bool {
        eventually(|| {
            self.phone_mux
                .is_opened(PAIR_CANDIDATE_SPEC.protocol.name, None)
        })
        .await
    }

    /// Whether the TV answered the phone's open: the TV opens its side on a task of its own, so
    /// its open may still be on the way after the phone's channel waits.
    async fn tv_answered(&self) -> bool {
        eventually(|| {
            self.tv_mux
                .is_opened(PAIR_CANDIDATE_SPEC.protocol.name, None)
        })
        .await
    }

    /// The types of the events the TV emitted so far.
    fn tv_saw(&mut self) -> &[String] {
        while let Ok(event) = self.tv_events.try_recv() {
            self.seen
                .push(event["type"].as_str().unwrap_or_default().to_owned());
        }
        &self.seen
    }

    async fn close(self) {
        self.phone.close().await;
        self.tv.close().await;
    }
}

/// app `a scan after a Cancel while the TV channel opens shows the TV code`: the cancel closes
/// the channel that waits for the TV, so the scan after it opens its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_after_a_cancel_while_the_tv_channel_opens_shows_the_tv_code() {
    let mut held = HeldTv::open().await;
    let first = held.scan();
    assert!(held.opening().await, "the phone opens the pairing channel");
    held.phone.pairing().cancel("cancelled");
    let second = held.scan();
    // The new scan reaches its open while the TV's answers wait.
    tokio::time::sleep(Duration::from_millis(300)).await;
    held.tv_mux.uncork();
    let first = first.await.expect("accept task").map(|_| ());
    let second = second.await.expect("accept task").map(|_| ());
    assert_eq!(
        first.map_err(|error| error.message),
        Err("cancelled".to_owned()),
        "the cancelled scan ends with the cancel"
    );
    assert!(second.is_ok(), "the new scan failed: {second:?}");
    assert!(
        shows_code_of(&held.phone, &held.tv),
        "the phone shows the TV code"
    );
    let offers = held
        .tv_saw()
        .iter()
        .filter(|seen| *seen == "phoneConnected")
        .count();
    assert_eq!(offers, 1, "the TV takes only the new offer");
    held.close().await;
}

/// app `a cancel|lock|close while the TV channel opens sends the TV no offer`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_lock_or_close_while_the_tv_channel_opens_sends_the_tv_no_offer() {
    for end in ["cancel", "lock", "close"] {
        let mut held = HeldTv::open().await;
        let first = held.scan();
        assert!(
            held.opening().await,
            "{end}: the phone opens the pairing channel"
        );
        let pairing = held.phone.pairing();
        match end {
            "cancel" => {
                pairing.cancel("cancelled");
            }
            "lock" => pairing.on_vault_lock(),
            _ => pairing.close(),
        }
        held.tv_mux.uncork();
        let first = first.await.expect("accept task");
        assert!(first.is_err(), "{end}: the ended scan did not fail");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            held.tv_saw(),
            &[] as &[String],
            "{end}: the TV hears no offer of the ended scan"
        );
        held.close().await;
    }
}

/// app `a Cancel after the offer sends the TV no reveal`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_after_the_offer_sends_the_tv_no_reveal() {
    let mut held = HeldTv::open().await;
    let first = held.scan();
    assert!(held.opening().await, "the phone opens the pairing channel");
    // The TV answers the open; its answer to the offer waits until the phone cancelled. The
    // uncork sends only what the TV wrote before it, so its open must be written first.
    assert!(held.tv_answered().await, "the TV answers the open");
    // The phone's offer waits until the TV's hold is back, so the TV's answer to it is held.
    held.phone_mux.cork();
    held.tv_mux.uncork();
    held.tv_mux.cork();
    held.phone_mux.uncork();
    let offered = eventually(|| held.tv_saw().iter().any(|seen| seen == "phoneConnected")).await;
    assert!(offered, "the TV takes the offer");
    held.phone.pairing().cancel("cancelled");
    held.tv_mux.uncork();
    let first = first.await.expect("accept task").map(|_| ());
    assert_eq!(
        first.map_err(|error| error.message),
        Err("cancelled".to_owned()),
        "the cancelled scan ends with the cancel"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let seen = held.tv_saw().to_vec();
    assert!(
        !seen.iter().any(|seen| seen == "sas"),
        "the TV reached its code: {seen:?}"
    );
    held.close().await;
}

/// A TV's candidate QR, from its pairing in candidate mode.
fn tv_qr(tv: &Peer) -> String {
    tv.pairing()
        .start(PairStartOptions {
            mode: Some("candidate".to_owned()),
            ..PairStartOptions::default()
        })
        .expect("TV start")
        .qr_payload
        .expect("TV QR")
}

fn qr_topic(qr: &str) -> [u8; 32] {
    let invite = parse_pair_candidate_invite(qr).expect("QR");
    derive_pair_candidate_keys(&invite.candidate_secret).pair_topic
}

/// P1 for accepts: the phone shows the code `tv` shows.
fn shows_code_of(phone: &Peer, tv: &Peer) -> bool {
    let shown = phone.pairing().status().accepting.map(|acc| acc.sas_code);
    shown.is_some() && shown == tv.pairing().status().sas_code
}

async fn run_accept_cell() -> Findings {
    let mut found = Findings::default();
    let phone = Peer::open(false).await;
    let tv_b = Peer::open(true).await;
    let listeners = phone.node.net().connection_listener_count();

    // TV A is played by hand: it takes the offer and never answers it, as a TV still
    // deciding does.
    let tv_a_key = [0x5a; 32];
    let qr_a = create_pair_candidate_invite(None, None, &hex_encode(&tv_a_key), "", 0)
        .expect("TV A QR")
        .qr_payload;
    let offered: Arc<Mutex<Option<Control>>> = Arc::default();
    let on_request: RequestHandler = {
        let offered = Arc::clone(&offered);
        Arc::new(move |_op, _body, control: Control| {
            *offered.lock().expect("offer") = Some(control);
            Box::pin(std::future::pending())
        })
    };
    let (phone_mux, tv_a_mux) = muxes();
    let _served = serve_channel(
        &tv_a_mux,
        &PAIR_CANDIDATE_SPEC,
        ControlHandlers {
            handled: 0b1111,
            on_request: Some(on_request),
            ..ControlHandlers::default()
        },
    );
    let accept_a = {
        let pairing = phone.pairing();
        let opts = accept_opts(&qr_a, 3_000);
        tokio::spawn(async move { pairing.accept(opts).await })
    };
    let tv_a_conn = phone.node.net().attach_test_conn(tv_a_key, phone_mux);
    found.check(
        "P1",
        eventually(|| offered.lock().expect("offer").is_some()).await,
        "TV A got no offer",
    );

    let qr_b = tv_qr(&tv_b);
    let _link_b = link(&phone, &tv_b);
    let accepted_b = tokio::time::timeout(STEP, phone.pairing().accept(accept_opts(&qr_b, 30_000)))
        .await
        .map_err(|_| "timed out".to_owned())
        .and_then(|done| done.map_err(|error| error.message));
    let accepted_b = accepted_b.map(|_| ());
    found.check(
        "P1",
        accepted_b.is_ok(),
        format!("B did not accept: {accepted_b:?}"),
    );
    let shows_b = || shows_code_of(&phone, &tv_b);
    found.check("P1", shows_b(), "the phone does not show B's code");

    // TV A cancels on its own channel and, once the phone had time to read it, goes.
    let tv_a_control = offered.lock().expect("offer").clone();
    if let Some(control) = tv_a_control {
        control.push(
            OP_RESULT,
            Body::PairCandidateResult(PairCandidateResult {
                linked: false,
                reason: "cancelled".to_owned(),
                rolled_back: false,
            }),
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        control.close();
    }
    tv_a_conn.close();
    let a_end = tokio::time::timeout(STEP, accept_a).await;
    found.check(
        "P1",
        matches!(a_end, Ok(Ok(Err(_)))),
        "A's accept did not fail once its TV went",
    );
    found.check("P1", shows_b(), "TV A's cancel ended B's session");

    let _ = phone.pairing().cancel("cancelled");
    released(
        &phone,
        &[qr_topic(&qr_a), qr_topic(&qr_b)],
        &[tv_a_key, tv_b.key()],
        listeners,
        &mut found,
    )
    .await;

    phone.close().await;
    tv_b.close().await;
    found
}

/// Two accepts of TV QRs, where A's TV is reached only once B showed its code (and, in
/// `ASucceedsLateAfterBFinishes`, once B's session ended): A's handshake then succeeds late.
async fn run_late_accept_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let phone = Peer::open(false).await;
    let tv_a = Peer::open(true).await;
    let tv_b = Peer::open(true).await;
    let listeners = phone.node.net().connection_listener_count();
    let (qr_a, qr_b) = (tv_qr(&tv_a), tv_qr(&tv_b));

    let accept_a = {
        let pairing = phone.pairing();
        let opts = accept_opts(&qr_a, 30_000);
        tokio::spawn(async move { pairing.accept(opts).await })
    };
    let net = phone.node.net();
    found.check(
        "P3",
        eventually(|| net.lan_holds(qr_topic(&qr_a))).await,
        "A holds no LAN topic while it looks",
    );
    let _link_b = link(&phone, &tv_b);
    let accepted_b = tokio::time::timeout(STEP, phone.pairing().accept(accept_opts(&qr_b, 30_000)))
        .await
        .map_err(|_| "timed out".to_owned())
        .and_then(|done| done.map(|_| ()).map_err(|error| error.message));
    found.check(
        "P1",
        accepted_b.is_ok(),
        format!("B did not accept: {accepted_b:?}"),
    );
    found.check(
        "P1",
        shows_code_of(&phone, &tv_b),
        "the phone does not show B's code",
    );
    if matches!(cell, Cell::ASucceedsLateAfterBFinishes) {
        let denied = phone.pairing().deny("", "denied").map(|_| ());
        found.check(
            "P1",
            denied.is_ok(),
            format!("B was not denied: {denied:?}"),
        );
    }

    let _link_a = link(&phone, &tv_a);
    let a_end = tokio::time::timeout(STEP, accept_a).await;
    let a_end = match a_end {
        Ok(done) => done
            .expect("accept task")
            .map(|_| ())
            .map_err(|error| error.code.unwrap_or(error.message)),
        Err(_) => Err("still running".to_owned()),
    };
    found.check(
        "P1",
        a_end.as_ref().is_err_and(|code| code == "replaced"),
        format!("A's late handshake was not refused as replaced: {a_end:?}"),
    );
    if matches!(cell, Cell::ASucceedsLateAfterBFinishes) {
        found.check(
            "P1",
            phone.pairing().status().accepting.is_none(),
            "A's late handshake shows its code after B ended",
        );
    } else {
        found.check(
            "P1",
            shows_code_of(&phone, &tv_b),
            "A's late handshake replaced B's code",
        );
    }

    let _ = phone.pairing().cancel("cancelled");
    released(
        &phone,
        &[qr_topic(&qr_a), qr_topic(&qr_b)],
        &[tv_a.key(), tv_b.key()],
        listeners,
        &mut found,
    )
    .await;

    phone.close().await;
    tv_a.close().await;
    tv_b.close().await;
    found
}

/// An accept that the phone cancels, the vault lock ends or the node's close ends while it still
/// connects to its TV (`…WhileConnecting`), or right behind its call (`AcceptThen…`): the TV is
/// reached only after that end, and its handshake then shows no code and fails with the end's
/// reason.
async fn run_ended_accept_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let phone = Peer::open(false).await;
    let tv = Peer::open(true).await;
    let listeners = listeners_after(cell, &phone).await;
    let qr = tv_qr(&tv);

    let mut accept: Call<Result<PairAcceptResult, CodedError>> = {
        let pairing = phone.pairing();
        let opts = accept_opts(&qr, 30_000);
        Box::pin(async move { pairing.accept(opts).await })
    };
    let sent = if matches!(
        cell,
        Cell::AcceptThenCancel | Cell::AcceptThenVaultLock | Cell::AcceptThenClose
    ) {
        send(&mut accept).await
    } else {
        let task = tokio::spawn(accept);
        accept = Box::pin(async move { task.await.expect("accept task") });
        let net = phone.node.net();
        found.check(
            "P3",
            eventually(|| net.lan_holds(qr_topic(&qr))).await,
            "the accept holds no LAN topic while it looks",
        );
        None
    };
    let reason = end_attempt(cell, &phone.pairing());

    let _link = link(&phone, &tv);
    let end = match reply(sent, accept).await {
        Some(done) => done
            .map(|_| ())
            .map_err(|error| error.code.unwrap_or(error.message)),
        None => Err("still running".to_owned()),
    };
    found.check(
        "P1",
        end.as_ref().is_err_and(|code| code == reason),
        format!("the handshake after the end did not fail with {reason}: {end:?}"),
    );
    found.check(
        "P1",
        phone.pairing().status().accepting.is_none(),
        "the handshake after the end shows its code",
    );

    released(&phone, &[qr_topic(&qr)], &[tv.key()], listeners, &mut found).await;

    phone.close().await;
    tv.close().await;
    found
}

/// An approve of the TV whose code the phone shows, with a cancel, a vault lock or the node's
/// close right behind it: the approve was sent first, so its delivery reaches the TV, and the
/// end then leaves the phone showing no code and holding nothing.
async fn run_approve_then_end_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let phone = Peer::open(false).await;
    let tv = Peer::open(true).await;
    let listeners = listeners_after(cell, &phone).await;
    let qr = tv_qr(&tv);
    let _link = link(&phone, &tv);
    let accepted = tokio::time::timeout(STEP, phone.pairing().accept(accept_opts(&qr, 30_000)))
        .await
        .map_err(|_| "timed out".to_owned())
        .and_then(|done| done.map(|_| ()).map_err(|error| error.message));
    found.check(
        "P1",
        accepted.is_ok() && shows_code_of(&phone, &tv),
        format!("the phone does not show the TV's code: {accepted:?}"),
    );

    let mut tv_events = tv.pairing().on_event();
    let mut approve: Call<Result<PairApproveResult, CodedError>> = {
        let pairing = phone.pairing();
        Box::pin(async move { pairing.approve("").await })
    };
    let sent = send(&mut approve).await;
    end_attempt(cell, &phone.pairing());
    let approved = reply(sent, approve).await;
    found.check(
        "P1",
        approved.is_some(),
        "the approve still runs after the end",
    );
    let delivered = tokio::time::timeout(STEP, async {
        loop {
            match tv_events.recv().await {
                Ok(event)
                    if matches!(
                        event["type"].as_str(),
                        Some("reopening" | "verifying" | "refreshing" | "linked")
                    ) =>
                {
                    return true;
                }
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    found.check(
        "P1",
        delivered,
        format!(
            "the approve sent before the end did not reach the TV: {:?}",
            approved.map(|done| done.map(|_| ()).map_err(|error| error.message))
        ),
    );
    found.check(
        "P1",
        phone.pairing().status().accepting.is_none(),
        "the phone shows a code after the end",
    );

    released(&phone, &[qr_topic(&qr)], &[tv.key()], listeners, &mut found).await;

    phone.close().await;
    tv.close().await;
    found
}

/// A pairing request with a cancel, a vault lock or the pairing's close right behind it. Those
/// end the sessions this device hosts and its TV accepts, not its requests (the app's
/// `pairing.js` `cancel`, `onVaultLock` and `close`): the request goes on, shows the code its
/// inviter holds, and releases what it held once its inviter denies it.
async fn run_join_then_end_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let device = Peer::open(false).await;
    let inviter = Peer::open(false).await;
    let listeners = listeners_after(cell, &device).await;
    let uri = inviter
        .pairing()
        .start(PairStartOptions::default())
        .expect("start")
        .uri
        .expect("uri");
    let topic =
        derive_pair_keys(&parse_pair_invite(&uri).expect("invite").invite_secret).pair_topic;

    let mut join: Call<Result<PairJoinResult, String>> = {
        let pairing = device.pairing();
        let opts = join_opts(&uri, 60_000);
        Box::pin(async move { pairing.join(opts).await })
    };
    let sent = send(&mut join).await;
    end_attempt(cell, &device.pairing());
    let join: Join = tokio::spawn(async move {
        match sent {
            Some(done) => done,
            None => join.await,
        }
    });

    let _link = link(&device, &inviter);
    found.check(
        "P1",
        shows_request_of(&device, &inviter).await,
        "the request sent before the end does not show its code",
    );
    found.check(
        "P4",
        holds_only_device(&inviter, &device),
        "the inviter holds another device's request",
    );
    deny(&inviter);
    let end = ended(join).await;
    found.check(
        "P1",
        end.as_ref().is_err_and(|error| error != "still running"),
        format!("the denied request did not end: {end:?}"),
    );
    released(&device, &[topic], &[inviter.key()], listeners, &mut found).await;

    device.close().await;
    inviter.close().await;
    found
}

/// Whether `inviter`'s channel lists `writer`.
async fn lists_writer(inviter: &Peer, writer: &str) -> bool {
    inviter
        .node
        .identity(false)
        .await
        .is_ok_and(|identity| identity.writers.iter().any(|w| w.key == writer))
}

/// A pairing request from a device that sends its own writer key (stock clients send zeros),
/// then the inviter's approve with a cancel, a vault lock or the pairing's close right behind it.
/// The approve was sent first: the device is approved, and the inviter grants its writer key and
/// says it approved, all three or none.
async fn run_grant_then_end_cell(cell: Cell) -> Findings {
    let mut found = Findings::default();
    let inviter = Peer::open(false).await;
    let uri = inviter
        .pairing()
        .start(PairStartOptions::default())
        .expect("start")
        .uri
        .expect("uri");
    let invite = parse_pair_invite(&uri).expect("invite");
    let keys = derive_pair_keys(&invite.invite_secret);

    // The device is played by hand, so it can send a writer key of its own.
    let device_key = [0x6b; 32];
    let writer = [0x6e; 32];
    let (inviter_mux, device_mux) = muxes();
    let _conn = inviter.node.net().attach_test_conn(device_key, inviter_mux);
    let ctrl = open_channel(&device_mux, &PAIR_SPEC, ControlHandlers::default(), STEP)
        .await
        .expect("the device's pairing channel");
    let nonce_c = [7u8; 32];
    let request = PairRequest {
        session_id: invite.session_id,
        nonce_c,
        mac: compute_pair_request_mac(
            &keys.invite_auth_key,
            &invite.session_id,
            &device_key,
            &inviter.key(),
            &nonce_c,
            "Device",
        ),
        device_name: "Device".to_owned(),
        channel_writer_key: writer,
        account_writer_key: [0u8; 32],
    };
    let deciding = {
        let ctrl = ctrl.clone();
        tokio::spawn(async move { ctrl.call(0, request.into(), STEP).await })
    };
    let pairing = inviter.pairing();
    let pending = eventually(|| pairing.status().pending_request.is_some()).await;
    found.check("P4", pending, "the inviter holds no request");

    let mut approve: Call<Result<PairApproveResult, CodedError>> = {
        let pairing = inviter.pairing();
        Box::pin(async move { pairing.approve("").await })
    };
    let sent = send(&mut approve).await;
    end_attempt(cell, &inviter.pairing());
    let approved = reply(sent, approve)
        .await
        .map(|done| done.map(|res| res.approved).map_err(|error| error.message));
    let decision = match tokio::time::timeout(STEP, deciding).await {
        Ok(Ok(Ok(Body::PairDecision(decision)))) => Ok(decision),
        Ok(Ok(other)) => Err(format!("{other:?}")),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("still running".to_owned()),
    };
    let device_approved = decision.as_ref().is_ok_and(|decision| decision.approved);
    let granted = lists_writer(&inviter, &hex_encode(&writer)).await;
    let said = matches!(approved, Some(Ok(true)));
    found.check(
        "P5",
        granted == device_approved && said == device_approved,
        format!("granted {granted}, device approved {device_approved}, approve said {approved:?}"),
    );
    found.check(
        "P5",
        device_approved,
        format!(
            "the approve sent before the end lost to it: {:?}",
            decision.map(|decision| decision.error)
        ),
    );
    found.check(
        "P4",
        inviter.pairing().status().pending_request.is_none(),
        "the inviter still holds the request",
    );

    ctrl.close();
    inviter.close().await;
    found
}

/// The matrix: every cell runs on fresh devices, and the table of what broke is the failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_pairing_attempts_keep_the_pairing_invariants() {
    let mut table = format!("{:<28} P1  P2  P3  P4  P5\n", "cell");
    let mut failures = Vec::new();
    for cell in CELLS {
        let found = match cell {
            Cell::RemoteCancelWhileBAccepts => run_accept_cell().await,
            Cell::ASucceedsLateAfterBShows | Cell::ASucceedsLateAfterBFinishes => {
                run_late_accept_cell(cell).await
            }
            Cell::CancelWhileConnecting
            | Cell::VaultLockWhileConnecting
            | Cell::CloseWhileConnecting => run_ended_accept_cell(cell).await,
            Cell::AcceptThenCancel
            | Cell::AcceptThenVaultLock
            | Cell::AcceptThenClose
            | Cell::ApproveThenCancel
            | Cell::ApproveThenVaultLock
            | Cell::ApproveThenClose
            | Cell::JoinThenCancel
            | Cell::JoinThenVaultLock
            | Cell::JoinThenClose
            | Cell::GrantThenCancel
            | Cell::GrantThenVaultLock
            | Cell::GrantThenClose => on_one_thread(cell).await,
            _ => run_join_cell(cell).await,
        };
        let mark = |invariant| if found.broke(invariant) { "X " } else { "ok" };
        table.push_str(&format!(
            "{:<28} {}  {}  {}  {}  {}\n",
            format!("{cell:?}"),
            mark("P1"),
            mark("P2"),
            mark("P3"),
            mark("P4"),
            mark("P5")
        ));
        for (invariant, what) in found.0 {
            failures.push(format!("{cell:?} {invariant}: {what}"));
        }
    }
    eprintln!("{table}");
    assert!(failures.is_empty(), "{table}\n{}", failures.join("\n"));
}
