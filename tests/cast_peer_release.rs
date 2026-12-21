//! Every way a sender opens a cast channel joins the receiver's peer on the node. Each failure or
//! cancel on the way must leave that peer again: a peer left joined keeps the swarm dialing a TV
//! that no session uses. And a stop at any wait of an open must keep the TV from getting a
//! command: no load starts playback on a TV the user already stopped. Mirrors the app's
//! `test/cast-peer-release.test.js`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use futures_util::future::BoxFuture;
use hyperblobs::BlobId;
use hypercore::Core;
use protomux::memory::{MemoryReader, MemoryWriter};
use protomux::{Mux, StreamInfo};
use serde_json::{Value, json};

use peartube_native::cast::control::{
    ControlHandlers, RequestHandler, ServeHandle, serve_control, state_to_wire,
};
use peartube_native::cast::traits::{
    CastPeer, ClearCacheOptions, EvictOptions, LanAddress, LanEndpoint, OpenedMedia, PeerConn,
    PeerConnection, PeerStatus,
};
use peartube_native::cast::{
    CastController, CastError, ControllerOptions, SavedReceiver, SavedReceivers, state,
};
use peartube_native::control_protocol::Body;
use peartube_native::wire::peartube::CastPaired;

const TV: &str = "7b2f0c4d9e1a3b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f9001122334";
const FILM_BLOBS: &str = "5c1e0d2b3a4f5e6d7c8b9a0f1e2d3c4b5a69788796a5b4c3d2e1f00112233445";

fn film() -> Value {
    json!({
        "id": "film",
        "title": "Film",
        "size": 10,
        "sha256": "",
        "blobs": FILM_BLOBS,
        "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 10 }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// A TV that never answers: the open waits out its timeout.
    OpenTimesOut,
    /// A peer that never connects, which the node leaves before the dial fails.
    ConnectTimeout,
    /// The TV refuses the pairing or the command.
    CallFails,
    /// The sender stops before the TV answers.
    StopDuringOpen,
    /// The sender closes before the TV answers.
    CloseDuringOpen,
}

const FAULTS: [Fault; 5] = [
    Fault::OpenTimesOut,
    Fault::ConnectTimeout,
    Fault::CallFails,
    Fault::StopDuringOpen,
    Fault::CloseDuringOpen,
];

/// The waits of a cast: finding and warming the film, the dial, the TV serving the channel and
/// the TV answering the subscribe. The app's `ensure node` wait has no Rust counterpart: the host
/// hands the controller a node that already runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    Resolve,
    Warm,
    Connect,
    Open,
    Subscribe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Site {
    Pair,
    Cast,
    Attach,
    /// The TV's link drops under a live session, and the sender takes the remote back on a new
    /// channel.
    Reattach,
}

const SITES: [Site; 4] = [Site::Pair, Site::Cast, Site::Attach, Site::Reattach];

/// Each wait a stop can come during, per site that opens a session.
const STOP_SITES: [(Site, &[Point]); 3] = [
    (
        Site::Cast,
        &[
            Point::Resolve,
            Point::Warm,
            Point::Connect,
            Point::Open,
            Point::Subscribe,
        ],
    ),
    (
        Site::Attach,
        &[Point::Connect, Point::Open, Point::Subscribe],
    ),
    (
        Site::Reattach,
        &[Point::Connect, Point::Open, Point::Subscribe],
    ),
];

impl Site {
    /// The dial (1-based) that meets the fault.
    fn faulted(self) -> u64 {
        match self {
            Site::Reattach => 2,
            Site::Pair | Site::Cast | Site::Attach => 1,
        }
    }
}

struct MemConn {
    id: u64,
    mux: Mux,
}

impl PeerConnection for MemConn {
    fn id(&self) -> u64 {
        self.id
    }
    fn remote_public_key(&self) -> String {
        TV.to_owned()
    }
    fn is_lan(&self) -> bool {
        false
    }
    fn destroyed(&self) -> bool {
        self.mux.is_destroyed()
    }
    fn mux(&self) -> Mux {
        self.mux.clone()
    }
    fn closed(&self) -> BoxFuture<'static, ()> {
        let mux = self.mux.clone();
        Box::pin(async move { mux.closed().await })
    }
    fn close(&self) {
        self.mux.destroy();
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Disconnect {
    WithReply,
    OnClaim,
    AfterClaim,
}

/// The TV and the sender's controller as one row drives them. The `faulted`-th connection
/// (1-based) meets `fault`, and a stop comes at `stop_at` on it.
struct Tv {
    fault: Option<Fault>,
    stop_at: Option<Point>,
    faulted: u64,
    stopped: AtomicBool,
    /// The connection number of each command the TV got.
    commands: Mutex<Vec<u64>>,
    loads: Mutex<Vec<String>>,
    warm_gate: Option<tokio::sync::Notify>,
    stop_requested: tokio::sync::Notify,
    stop_gate: tokio::sync::Notify,
    recovery_gate: Option<tokio::sync::Notify>,
    dial_gate: Option<tokio::sync::Notify>,
    recovering: tokio::sync::Notify,
    lookup_gate: Option<tokio::sync::Notify>,
    load_gate: Option<tokio::sync::Notify>,
    loaded: tokio::sync::Notify,
    refuse_stop: bool,
    disconnect: Option<Disconnect>,
    /// Dials as the node does: an open connection to the TV is the one a dial returns.
    reuse: bool,
    /// The dial (1-based) that takes 8 s, after which the TV's end of the first connection holds
    /// what it sends 3 s more: the channel that dial opens answers only then.
    slow_dial: Option<u64>,
    receiver: Option<Arc<peartube_native::cast::Receiver>>,
    served: Mutex<Vec<(Mux, ServeHandle)>>,
    cast: OnceLock<Weak<CastController>>,
}

impl Tv {
    fn controller(&self) -> Option<Arc<CastController>> {
        self.cast.get().and_then(Weak::upgrade)
    }

    /// Runs at each wait of a cast: the stop comes once, at `stop_at` on the faulted connection.
    async fn at(&self, point: Point, n: u64) {
        if self.stop_at != Some(point)
            || n != self.faulted
            || self.stopped.swap(true, Ordering::SeqCst)
        {
            return;
        }
        if let Some(cast) = self.controller() {
            cast.cast_stop(true).await.expect("stop");
        }
    }

    /// Serves the cast channel on the TV's end of connection `n`.
    fn serve(self: &Arc<Self>, (reader, writer): (MemoryReader, MemoryWriter), n: u64) {
        let mux = Mux::new(reader, writer, StreamInfo::default());
        let served = serve_control(
            &mux,
            ControlHandlers {
                on_request: Some(self.answers(n)),
                ..Default::default()
            },
        );
        self.served.lock().expect("served").push((mux, served));
    }

    /// The TV's answers on connection `n`: on the faulted one, a refusal, or a stop or close of
    /// the sender before it answers.
    fn answers(self: &Arc<Self>, n: u64) -> RequestHandler {
        let tv = self.clone();
        Arc::new(move |op, body, control| {
            let tv = tv.clone();
            Box::pin(async move {
                let idle: Body = state_to_wire(&state::idle(0)).into();
                if op == 1 {
                    tv.at(Point::Subscribe, n).await;
                    if n == 2
                        && let Some(gate) = &tv.recovery_gate
                    {
                        tv.recovering.notify_one();
                        tokio::time::timeout(Duration::from_secs(5), gate.notified())
                            .await
                            .expect("recovery subscribe was not released");
                    }
                    return Ok(idle);
                }
                if op == 2 {
                    let first = {
                        let mut commands = tv.commands.lock().expect("commands");
                        commands.push(n);
                        commands.iter().filter(|&&c| c == n).count() == 1
                    };
                    // Only the first command on the connection: a reused connection serves later
                    // channels as a receiver would.
                    if n == 1
                        && first
                        && tv.disconnect == Some(Disconnect::WithReply)
                        && tv.receiver.is_none()
                    {
                        // The handler answers inline. Batch its answer and the close so
                        // the reader sees both before the command waiter can resume.
                        let control = control.clone();
                        control.mux().cork();
                        tokio::spawn(async move {
                            control.close();
                            control.mux().uncork();
                        });
                    }
                    if let Body::CastCommand(command) = body {
                        if let Some(receiver) = &tv.receiver {
                            let request =
                                peartube_native::cast::control::command_from_wire(command);
                            let state = receiver
                                .command(&request)
                                .await
                                .map_err(|err| err.message)?;
                            if n == 1 && request["action"] == "load" {
                                tv.loaded.notify_one();
                                tokio::time::timeout(
                                    Duration::from_secs(5),
                                    tv.load_gate.as_ref().expect("gate").notified(),
                                )
                                .await
                                .expect("Load reply was not released");
                                if tv.disconnect == Some(Disconnect::WithReply) {
                                    control.mux().cork();
                                    tokio::spawn(async move {
                                        control.close();
                                        control.mux().uncork();
                                    });
                                }
                            }
                            return Ok(state_to_wire(&state).into());
                        }
                        if command.action == "stop" {
                            tv.stop_requested.notify_one();
                            tokio::time::timeout(Duration::from_secs(5), tv.stop_gate.notified())
                                .await
                                .expect("Stop reply was not released");
                            if tv.refuse_stop {
                                return Err("TV refused Stop".into());
                            }
                        } else {
                            tv.loads.lock().expect("loads").push(command.magnet_url);
                            if n == 1
                                && command.action == "load"
                                && let Some(gate) = &tv.load_gate
                            {
                                tv.loaded.notify_one();
                                tokio::time::timeout(Duration::from_secs(5), gate.notified())
                                    .await
                                    .expect("Load reply was not released");
                            }
                        }
                    }
                }
                let faulty = if n == tv.faulted { tv.fault } else { None };
                match (faulty, tv.controller()) {
                    (Some(Fault::CallFails), _) => return Err("No".to_owned()),
                    (Some(Fault::StopDuringOpen), Some(cast)) => {
                        cast.cast_stop(false).await.map_err(|error| error.message)?;
                    }
                    (Some(Fault::CloseDuringOpen), Some(cast)) => cast.close().await,
                    _ => {}
                }
                if op == 0 {
                    return Ok(CastPaired {
                        device_id: "tv".to_owned(),
                        name: "TV".to_owned(),
                        public_key: peartube_native::node::sources::topic_key(TV)
                            .ok_or("TV key")?,
                        token: "t".to_owned(),
                    }
                    .into());
                }
                Ok(idle)
            })
        })
    }
}

/// A node whose peer joins are counted by owner, as `NetworkHandle`'s owners keep them, and whose
/// connections reach the TV.
struct FakeNode {
    tv: Arc<Tv>,
    owners: Mutex<HashSet<String>>,
    dials: AtomicU64,
    conns: Mutex<Vec<PeerConn>>,
    /// The TV ends nothing reads: a mux would refuse the channel at once.
    silent: Mutex<Vec<(MemoryReader, MemoryWriter)>>,
}

impl FakeNode {
    fn joined(&self) -> usize {
        self.owners.lock().expect("owners").len()
    }
    fn dials(&self) -> u64 {
        self.dials.load(Ordering::SeqCst)
    }
}

impl CastPeer for FakeNode {
    fn peer_key(&self) -> String {
        "aa".repeat(32)
    }
    fn private_routing(&self) -> bool {
        false
    }
    fn has_lan(&self) -> bool {
        false
    }
    fn lan_endpoint(&self) -> Option<LanEndpoint> {
        None
    }
    fn status(&self) -> PeerStatus {
        PeerStatus {
            peers: 0,
            lan_peers: 0,
            routes: None,
        }
    }
    fn join_lan_topic(&self, _id: &str, _topic: [u8; 32]) {}
    fn peer_connections(&self) -> Vec<PeerConn> {
        Vec::new()
    }
    fn on_connection(
        &self,
        _callback: Arc<dyn Fn(PeerConn) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
    fn connect_peer(
        &self,
        key: &str,
        owner: &str,
        _lan: Option<LanAddress>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<PeerConn, CastError>> {
        let n = self.dials.fetch_add(1, Ordering::SeqCst) + 1;
        let joined = format!("{key}/{owner}");
        self.owners.lock().expect("owners").insert(joined.clone());
        Box::pin(async move {
            self.tv.at(Point::Connect, n).await;
            if self.tv.slow_dial == Some(n) {
                tokio::time::sleep(Duration::from_secs(8)).await;
                let tv_end = self.tv.served.lock().expect("served")[0].0.clone();
                tv_end.cork();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    tv_end.uncork();
                });
            }
            if n == 2
                && let Some(gate) = &self.tv.dial_gate
            {
                self.tv.recovering.notify_one();
                tokio::time::timeout(Duration::from_secs(15), gate.notified())
                    .await
                    .expect("dial released");
            }
            let faulty = if n == self.tv.faulted {
                self.tv.fault
            } else {
                None
            };
            // As the node's own `connect_peer`: a peer that never connects is left before the
            // dial fails.
            if faulty == Some(Fault::ConnectTimeout) {
                tokio::time::sleep(Duration::from_millis(20)).await;
                self.owners.lock().expect("owners").remove(&joined);
                return Err(CastError::new("The peer did not connect", 0));
            }
            if self.tv.reuse
                && let Some(live) = self
                    .conns
                    .lock()
                    .expect("conns")
                    .iter()
                    .rev()
                    .find(|conn| !conn.destroyed())
                    .cloned()
            {
                return Ok(live);
            }
            let ((ar, aw), tv_end) = protomux::memory::duplex(64);
            let sender = Mux::new(ar, aw, StreamInfo::default());
            if faulty == Some(Fault::OpenTimesOut) {
                self.silent.lock().expect("silent").push(tv_end);
            } else if self.tv.stop_at == Some(Point::Open) && n == self.tv.faulted {
                // The TV serves the channel only once the stop came.
                let tv = self.tv.clone();
                tokio::spawn(async move {
                    tv.at(Point::Open, n).await;
                    tv.serve(tv_end, n);
                });
            } else {
                self.tv.serve(tv_end, n);
            }
            let conn: PeerConn = Arc::new(MemConn { id: n, mux: sender });
            self.conns.lock().expect("conns").push(conn.clone());
            Ok(conn)
        })
    }
    fn leave_peer(&self, key: &str, owner: &str) {
        self.owners
            .lock()
            .expect("owners")
            .remove(&format!("{key}/{owner}"));
    }
    fn open_uri(
        &self,
        _uri: &str,
        _join_source: bool,
    ) -> BoxFuture<'_, Result<Option<OpenedMedia>, CastError>> {
        Box::pin(async { Ok(None) })
    }
    fn blob_core(&self, _blobs_hex: &str) -> BoxFuture<'_, Result<Option<Core>, CastError>> {
        Box::pin(async { Ok(None) })
    }
    fn clear_cache(&self, _opts: ClearCacheOptions) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn evict_behind(
        &self,
        _core_key_hex: &str,
        _blob: BlobId,
        _opts: EvictOptions,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn find_entry(&self, key: &str) -> BoxFuture<'_, Option<Value>> {
        let found = key == "film-key";
        Box::pin(async move {
            self.tv.at(Point::Resolve, self.tv.faulted).await;
            if let Some(gate) = &self.tv.lookup_gate {
                tokio::time::timeout(Duration::from_secs(5), gate.notified())
                    .await
                    .expect("lookup was not released");
            }
            found.then(film)
        })
    }
    fn search(&self, _id: &str) -> BoxFuture<'_, Vec<Value>> {
        Box::pin(async {
            let mut item = film();
            item["key"] = json!("film-key");
            item["source"] = json!("");
            item["local"] = json!(true);
            vec![item]
        })
    }
    fn warm(&self, _raw: &Value) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.tv.at(Point::Warm, self.tv.faulted).await;
            if let Some(gate) = &self.tv.warm_gate {
                tokio::time::timeout(Duration::from_secs(5), gate.notified())
                    .await
                    .expect("film warm was not released");
            }
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// A controller with the TV paired, over a node that reaches it.
async fn setup(dir: &tempfile::TempDir, tv: Tv) -> (Arc<FakeNode>, Arc<CastController>) {
    let mut saved = SavedReceivers::load(dir.path());
    saved.set(SavedReceiver {
        id: "tv".to_owned(),
        name: "TV".to_owned(),
        public_key: TV.to_owned(),
        token: "t".to_owned(),
    });
    saved.set(SavedReceiver {
        id: "second".to_owned(),
        name: "Second TV".to_owned(),
        public_key: "bb".repeat(32),
        token: "second-token".to_owned(),
    });
    saved.save(dir.path()).expect("saved receivers");
    let node = Arc::new(FakeNode {
        tv: Arc::new(tv),
        owners: Mutex::new(HashSet::new()),
        dials: AtomicU64::new(0),
        conns: Mutex::new(Vec::new()),
        silent: Mutex::new(Vec::new()),
    });
    let get = node.clone();
    let observer = Arc::downgrade(&node);
    let cast = Arc::new(
        CastController::start(ControllerOptions {
            storage: dir.path().to_path_buf(),
            get_node: Arc::new(move || Some(get.clone() as Arc<dyn CastPeer>)),
            get_lan_host: Arc::new(|| Some("192.168.1.25".into())),
            mdns: false,
            on_change: Some(Arc::new(move || {
                if let Some(node) = observer.upgrade()
                    && node.tv.disconnect == Some(Disconnect::OnClaim)
                    && node.dials() == 1
                    && node
                        .tv
                        .controller()
                        .is_some_and(|cast| !cast.status()["session"].is_null())
                {
                    let first = node.conns.lock().expect("conns")[0].clone();
                    first.close();
                }
            })),
        })
        .await
        .expect("controller starts"),
    );
    node.tv
        .cast
        .set(Arc::downgrade(&cast))
        .expect("the TV reaches the controller");
    (node, cast)
}

fn tv(site: Site, fault: Option<Fault>, stop_at: Option<Point>) -> Tv {
    Tv {
        fault,
        stop_at,
        faulted: site.faulted(),
        stopped: AtomicBool::new(false),
        commands: Mutex::new(Vec::new()),
        loads: Mutex::new(Vec::new()),
        warm_gate: None,
        stop_requested: tokio::sync::Notify::new(),
        stop_gate: tokio::sync::Notify::new(),
        recovery_gate: None,
        dial_gate: None,
        recovering: tokio::sync::Notify::new(),
        lookup_gate: None,
        load_gate: None,
        loaded: tokio::sync::Notify::new(),
        refuse_stop: false,
        disconnect: None,
        reuse: false,
        slow_dial: None,
        receiver: None,
        served: Mutex::new(Vec::new()),
        cast: OnceLock::new(),
    }
}

/// Opens a channel as `site` does; a reattach attaches, then drops the first link under the
/// session so the sender opens the faulted channel on its own.
async fn run(site: Site, node: &FakeNode, cast: &CastController) -> Result<(), CastError> {
    match site {
        Site::Pair => cast
            .pair_receiver(&json!({ "address": TV, "code": "ABC234" }))
            .await
            .map(drop),
        Site::Cast => cast
            .cast_play(&json!({
                "receiverId": "tv",
                "streamUrl": "https://media.example/film.mp4"
            }))
            .await
            .map(drop),
        Site::Attach => cast
            .cast_attach(&json!({ "receiverId": "tv" }))
            .await
            .map(drop),
        Site::Reattach => {
            let attached = cast.cast_attach(&json!({ "receiverId": "tv" })).await;
            if attached.is_ok() {
                let first = node.conns.lock().expect("conns")[0].clone();
                first.close();
            }
            attached.map(drop)
        }
    }
}

/// Runs one peer-release row; returns what is wrong with it, if anything.
async fn row(site: Site, fault: Fault) -> Option<String> {
    let dir = tempfile::tempdir().expect("storage");
    let (node, cast) = setup(&dir, tv(site, Some(fault), None)).await;
    let faulted = site.faulted();
    if let Err(error) = run(site, &node, &cast).await {
        eprintln!("{site:?} × {fault:?}: {}", error.message);
    }
    // A reattach runs on its own once the link drops: wait for its dial, then for the peer to be
    // left.
    for _ in 0..750 {
        if node.dials() >= faulted && node.joined() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (dials, joined) = (node.dials(), node.joined());
    cast.close().await;
    if dials != faulted {
        return Some(format!(
            "{site:?} × {fault:?}: {dials} dials, the faulted one is {faulted}"
        ));
    }
    (joined > 0).then(|| format!("{site:?} × {fault:?}: the receiver's peer is still joined"))
}

/// On the paused clock, so an open that waits out its timeout takes no wall time.
#[tokio::test(start_paused = true)]
async fn a_cast_channel_that_never_becomes_a_session_leaves_its_peer() {
    let mut failed = Vec::new();
    for site in SITES {
        for fault in FAULTS {
            failed.extend(row(site, fault).await);
        }
    }
    assert!(
        failed.is_empty(),
        "{} of 20 rows failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A Play sent while a Stop-only dial waits on the TV plays once that Stop ends: the dial holds
/// the TV's cast channel, so the Play waits for it instead of opening a second one beside it.
#[tokio::test]
async fn a_play_sent_while_a_stop_only_dial_waits_on_the_tv_plays_once_that_stop_ends() {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, Some(Fault::ConnectTimeout), None);
    // The Load's reply comes with the channel's close, and the reconnect behind it fails.
    receiver.faulted = 2;
    receiver.disconnect = Some(Disconnect::WithReply);
    receiver.reuse = true;
    let (node, cast) = setup(&dir, receiver).await;
    // The TV takes the Load, but its reply comes with the close and the reconnect fails: the Play
    // ends without a session while Stop is still owed to the TV.
    drop(run(Site::Cast, &node, &cast).await);
    assert_eq!(
        node.tv.loads.lock().expect("loads").len(),
        1,
        "the TV took the Load"
    );
    for _ in 0..250 {
        if node.dials() == 2 && node.joined() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stop = tokio::spawn({
        let cast = cast.clone();
        async move { cast.cast_stop(true).await }
    });
    tokio::time::timeout(Duration::from_secs(5), node.tv.stop_requested.notified())
        .await
        .expect("the Stop-only dial reaches the TV");
    let play = tokio::spawn({
        let cast = cast.clone();
        async move {
            cast.cast_play(&json!({
                "receiverId": "tv",
                "streamUrl": "https://media.example/film.mp4"
            }))
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    node.tv.stop_gate.notify_one();
    stop.await.expect("stop task").expect("stop");
    let played = play.await.expect("play task").map(drop);
    assert!(
        played.is_ok(),
        "the Play after the Stop plays: {:?}",
        played.err().map(|error| error.message)
    );
    cast.close().await;
}

/// A Stop-only dial that Stop's 10 s bound cuts while its channel still opens (an 8 s dial, then
/// a 3 s open) closes that channel: the next Play on the connection opens its own.
#[tokio::test(start_paused = true)]
async fn a_play_after_a_stop_cut_while_its_channel_opened_plays() {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, Some(Fault::ConnectTimeout), None);
    // The Load's reply comes with the channel's close, the reconnect behind it fails, and the
    // Stop-only dial is the third.
    receiver.faulted = 2;
    receiver.disconnect = Some(Disconnect::WithReply);
    receiver.reuse = true;
    receiver.slow_dial = Some(3);
    let (node, cast) = setup(&dir, receiver).await;
    drop(run(Site::Cast, &node, &cast).await);
    for _ in 0..250 {
        if node.dials() == 2 && node.joined() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stopped = cast.cast_stop(true).await.map(drop);
    assert_eq!(node.dials(), 3, "the Stop dialed the TV on its own");
    // The TV has answered the cut open by now.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let played = cast
        .cast_play(&json!({
            "receiverId": "tv",
            "streamUrl": "https://media.example/film.mp4"
        }))
        .await
        .map(drop);
    assert!(
        played.is_ok(),
        "the Play after the Stop plays: {:?} (the Stop: {:?})",
        played.err().map(|error| error.message),
        stopped.err().map(|error| error.message)
    );
    cast.close().await;
}

#[tokio::test]
async fn late_stop_reply_cannot_retire_a_newer_play() {
    for control in [false, true] {
        for refuse in [false, true] {
            for warming in [false, true] {
                late_stop(control, refuse, warming).await;
            }
        }
    }
}

async fn late_stop(control: bool, refuse: bool, warming: bool) {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.warm_gate = Some(tokio::sync::Notify::new());
    receiver.refuse_stop = refuse;
    let (node, cast) = setup(&dir, receiver).await;
    run(Site::Attach, &node, &cast).await.expect("attach A");
    let mut stop = Box::pin(async {
        if control {
            cast.cast_control(&json!({"action":"stop"})).await
        } else {
            cast.cast_stop(true).await
        }
    });
    assert!(futures_util::poll!(&mut stop).is_pending());
    tokio::time::timeout(Duration::from_secs(5), node.tv.stop_requested.notified())
        .await
        .expect("TV received Stop");
    if warming {
        let film = json!({"receiverId":"second","key":"film-key"});
        let mut play = Box::pin(cast.cast_play(&film));
        assert!(futures_util::poll!(&mut play).is_pending());
        node.tv.stop_gate.notify_one();
        assert_eq!(stop.await.is_err(), control && refuse);
        node.tv.warm_gate.as_ref().expect("warm gate").notify_one();
        play.await.expect("B plays after A's late Stop reply");
        assert!(node.tv.loads.lock().expect("loads")[1].starts_with("peartube://watch"));
    } else {
        let source = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("source");
        let url = format!("http://{}/film", source.local_addr().expect("address"));
        cast.cast_play(&json!({"receiverId":"second","streamUrl":url}))
            .await
            .expect("play B");
        node.tv.stop_gate.notify_one();
        // Replacing A can close its channel before its Stop reply arrives.
        let result = stop.await;
        if !control {
            result.expect("best effort Stop");
        }
        let relay =
            node.tv.loads.lock().expect("loads")[1].replacen("192.168.1.25", "127.0.0.1", 1);
        assert_relay(source, relay, 200).await;
    }
    assert_eq!(cast.status()["session"]["receiverId"], "second");
    assert_eq!(
        node.tv.commands.lock().expect("commands").as_slice(),
        &[1, 1, 2]
    );
    cast.close().await;
}

#[tokio::test(start_paused = true)]
async fn refused_control_stop_keeps_live_tv_recoverable() {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.refuse_stop = true;
    receiver.stop_gate.notify_one();
    let (node, cast) = setup(&dir, receiver).await;
    run(Site::Cast, &node, &cast).await.expect("play A");
    let err = cast
        .cast_control(&json!({"action":"stop"}))
        .await
        .expect_err("refused Stop");
    assert_eq!(err.message, "TV refused Stop");
    assert_eq!(cast.status()["session"]["receiverId"], "tv");
    let first = node.conns.lock().expect("conns")[0].clone();
    first.close();
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(cast.status()["session"]["receiverId"], "tv");
    assert_eq!(
        node.tv.commands.lock().expect("commands").as_slice(),
        &[1, 1, 2]
    );
    cast.close().await;
}

#[tokio::test]
async fn stop_survives_failed_replacement_and_link_loss() {
    for control in [false, true] {
        for stage in ["disconnect", "lookup", "warm"] {
            let dir = tempfile::tempdir().expect("storage");
            let mut receiver = tv(Site::Cast, None, None);
            receiver.warm_gate = Some(tokio::sync::Notify::new());
            let (node, cast) = setup(&dir, receiver).await;
            let source = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("source");
            let url = format!("http://{}/film", source.local_addr().expect("address"));
            cast.cast_play(&json!({"receiverId":"tv","streamUrl":url}))
                .await
                .expect("play A");
            let relay =
                node.tv.loads.lock().expect("loads")[0].replacen("192.168.1.25", "127.0.0.1", 1);
            let mut stop = Box::pin(async {
                if control {
                    cast.cast_control(&json!({"action":"stop"})).await
                } else {
                    cast.cast_stop(true).await
                }
            });
            assert!(futures_util::poll!(&mut stop).is_pending());
            tokio::time::timeout(Duration::from_secs(5), node.tv.stop_requested.notified())
                .await
                .expect("Stop reached A");
            if stage == "warm" {
                // Native warm is infallible. Cancel the request at that wait.
                let film = json!({"receiverId":"second","key":"film-key"});
                let mut play = Box::pin(cast.cast_play(&film));
                assert!(futures_util::poll!(&mut play).is_pending());
                drop(play);
            } else if stage == "lookup" {
                let err = cast
                    .cast_play(&json!({"receiverId":"second","key":"missing"}))
                    .await
                    .expect_err("B lookup fails");
                assert_eq!(err.message, "Entry not found: missing");
            } else {
                let first = node.conns.lock().expect("conns")[0].clone();
                first.close();
                tokio::time::timeout(Duration::from_secs(5), first.closed())
                    .await
                    .expect("A disconnected");
            }
            node.tv.stop_gate.notify_one();
            let result = stop.await;
            if !control || stage != "disconnect" {
                result.expect("Stop");
            }
            assert_relay(source, relay, 404).await;
            assert!(cast.status()["session"].is_null());
            assert_eq!(node.dials(), 1);
            assert_eq!(node.joined(), 0);
            cast.close().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn failed_lookup_preserves_recovery_until_stop_or_new_play() {
    for interrupt in ["none", "stop", "play"] {
        let dir = tempfile::tempdir().expect("storage");
        let mut receiver = tv(Site::Cast, None, None);
        receiver.recovery_gate = Some(tokio::sync::Notify::new());
        let (node, cast) = setup(&dir, receiver).await;
        run(Site::Cast, &node, &cast).await.expect("play A");
        let error = cast
            .cast_play(&json!({"receiverId":"second","key":"missing"}))
            .await
            .expect_err("B lookup fails");
        assert_eq!(error.message, "Entry not found: missing");
        assert_eq!(cast.status()["session"]["receiverId"], "tv");
        let first = node.conns.lock().expect("conns")[0].clone();
        first.close();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(node.dials(), 2, "A must reconnect after B lookup fails");
        match interrupt {
            "stop" => {
                cast.cast_stop(false).await.expect("stop");
            }
            "play" => {
                cast.cast_play(
                    &json!({"receiverId":"second","streamUrl":"https://media.example/B"}),
                )
                .await
                .expect("new play");
            }
            _ => {}
        }
        node.tv.recovery_gate.as_ref().expect("gate").notify_one();
        tokio::time::sleep(Duration::from_millis(1)).await;
        let (expected, commands): (Value, &[u64]) = match interrupt {
            "stop" => (Value::Null, &[1]),
            "play" => (json!("second"), &[1, 3]),
            _ => (json!("tv"), &[1, 2]),
        };
        assert_eq!(cast.status()["session"]["receiverId"], expected);
        assert_eq!(
            node.tv.commands.lock().expect("commands").as_slice(),
            commands
        );
        assert_eq!(node.joined(), usize::from(interrupt != "stop"));
        cast.close().await;
    }
}

#[tokio::test]
async fn refused_load_is_not_a_stop_target_while_a_second_tv_connects() {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, Some(Fault::CallFails), None);
    receiver.dial_gate = Some(tokio::sync::Notify::new());
    let (node, cast) = setup(&dir, receiver).await;
    let failure = cast
        .cast_play(&json!({"receiverId":"tv","streamUrl":"https://media.example/A"}))
        .await
        .expect_err("TV refused Load");
    assert_eq!(failure.message, "No");
    let sender = cast.clone();
    let next = tokio::spawn(async move {
        sender
            .cast_play(&json!({"receiverId":"second","streamUrl":"https://media.example/B"}))
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), node.tv.recovering.notified())
        .await
        .expect("second TV connecting");
    node.tv.stop_gate.notify_one();
    cast.cast_stop(true).await.expect("stop");
    node.tv.dial_gate.as_ref().expect("dial").notify_one();
    assert!(next.await.expect("second Play").is_err());
    assert_eq!(node.tv.commands.lock().expect("commands").as_slice(), &[1]);
    cast.close().await;
}

#[tokio::test]
async fn stop_reaches_the_playing_tv_before_its_load_reply() {
    use peartube_native::cast::{Receiver, ReceiverOptions};
    for (stage, method) in [
        ("pending", "stop"),
        ("pending", "control"),
        ("pending", "detach"),
        ("pending", "close"),
        ("waiting", "stop"),
        ("waiting", "control"),
        ("subscribe", "stop"),
        ("subscribe", "control"),
        ("dial", "stop"),
        ("after claim", "stop"),
        ("replacement dial", "stop"),
        ("dial", "control"),
        ("fallback", "stop"),
        ("fallback", "control"),
        ("expired", "control"),
        ("replaced", "control"),
    ] {
        let dir = tempfile::tempdir().expect("storage");
        let receiver_dir = tempfile::tempdir().expect("receiver storage");
        let (peer, _remote) = setup(&receiver_dir, tv(Site::Cast, None, None)).await;
        let receiver = Arc::new(
            Receiver::start(ReceiverOptions {
                storage: receiver_dir.path().to_owned(),
                peer: Some(peer),
                port: 0,
                ..Default::default()
            })
            .await
            .expect("receiver"),
        );
        let mut tv = tv(Site::Cast, None, None);
        tv.receiver = Some(receiver.clone());
        if matches!(
            stage,
            "subscribe" | "dial" | "fallback" | "expired" | "replaced"
        ) {
            tv.disconnect = Some(Disconnect::WithReply);
            if stage == "fallback" {
                tv.faulted = 2;
                tv.fault = Some(Fault::ConnectTimeout);
            }
            if stage != "subscribe" {
                tv.dial_gate = Some(tokio::sync::Notify::new());
            } else {
                tv.recovery_gate = Some(tokio::sync::Notify::new());
            }
        }
        if matches!(stage, "after claim" | "replacement dial") {
            tv.dial_gate = Some(tokio::sync::Notify::new());
        }
        tv.load_gate = Some(tokio::sync::Notify::new());
        let (node, cast) = setup(&dir, tv).await;
        let sender = cast.clone();
        let mut first = tokio::spawn(async move {
            sender
                .cast_play(&json!({"receiverId":"tv","streamUrl":"https://media.example/A"}))
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), node.tv.loaded.notified())
            .await
            .expect("TV accepted A");
        assert_eq!(receiver.state()["playing"], true);
        let replacement = json!({"receiverId":"tv","streamUrl":"https://media.example/waiting"});
        let mut waiting = Box::pin(cast.cast_play(&replacement));
        if stage == "waiting" {
            assert!(futures_util::poll!(&mut waiting).is_pending());
        }
        if matches!(stage, "after claim" | "replacement dial") {
            node.tv.load_gate.as_ref().expect("gate").notify_one();
            (&mut first)
                .await
                .expect("first Play")
                .expect("Load acknowledged");
            if stage == "replacement dial" {
                assert!(futures_util::poll!(&mut waiting).is_pending());
            } else {
                node.conns.lock().expect("conns")[0].clone().close();
            }
            tokio::time::timeout(Duration::from_secs(3), node.tv.recovering.notified())
                .await
                .expect("reconnect started");
            if stage == "replacement dial" {
                let (stop, play) = tokio::join!(biased; cast.cast_stop(true), async {
                    node.tv.dial_gate.as_ref().expect("dial").notify_one();
                    waiting.await
                });
                stop.expect("stop");
                assert!(play.is_err());
            } else {
                let mut stop = Box::pin(cast.cast_stop(true));
                assert!(futures_util::poll!(&mut stop).is_pending());
                node.tv.dial_gate.as_ref().expect("dial").notify_one();
                stop.await.expect("stop");
            }
            assert_eq!(receiver.state()["playing"], false);
            cast.close().await;
            receiver.close().await;
            continue;
        }
        if node.tv.disconnect.is_some() {
            node.tv.load_gate.as_ref().expect("gate").notify_one();
            tokio::time::timeout(Duration::from_secs(3), node.tv.recovering.notified())
                .await
                .expect("recovery started");
        }
        if matches!(stage, "expired" | "replaced") {
            let cmd = json!({"action":"stop"});
            let mut stop = Box::pin(cast.cast_control(&cmd));
            assert!(futures_util::poll!(&mut stop).is_pending());
            if stage == "expired" {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(10)).await;
                assert!(stop.await.is_err());
                tokio::time::resume();
                node.tv.dial_gate.as_ref().expect("dial").notify_one();
            } else {
                cast.cast_play(
                    &json!({"receiverId":"second","streamUrl":"https://media.example/B"}),
                )
                .await
                .expect("replacement");
                node.tv.dial_gate.as_ref().expect("dial").notify_one();
                assert!(stop.await.is_err());
            }
            assert!(first.await.expect("task").is_err());
            assert_eq!(receiver.state()["playing"], true);
            assert_eq!(
                node.tv.commands.lock().expect("commands").as_slice(),
                if stage == "expired" {
                    &[1][..]
                } else {
                    &[1, 3][..]
                }
            );
            cast.close().await;
            receiver.close().await;
            continue;
        }
        let mut stopping = Box::pin(async {
            match method {
                "control" => {
                    cast.cast_control(&json!({"action":"stop"}))
                        .await
                        .expect("control Stop");
                }
                "close" => cast.close().await,
                _ => {
                    cast.cast_stop(method == "stop").await.expect("Stop");
                }
            }
        });
        if matches!(stage, "dial" | "fallback") {
            assert!(futures_util::poll!(&mut stopping).is_pending());
            node.tv.dial_gate.as_ref().expect("dial").notify_one();
        }
        tokio::time::timeout(Duration::from_secs(3), stopping)
            .await
            .expect("Stop completed");
        if let Some(gate) = &node.tv.recovery_gate {
            gate.notify_one();
        }
        if stage == "waiting" {
            assert!(waiting.await.is_err());
        }
        assert_eq!(
            receiver.state()["playing"],
            matches!(method, "detach" | "close"),
            "{stage} {method}: TV playback before Load reply"
        );
        assert!(cast.status()["session"].is_null());
        if method != "close" {
            tokio::time::timeout(
                Duration::from_secs(3),
                cast.cast_play(&json!({"receiverId":"tv","streamUrl":"https://media.example/B"})),
            )
            .await
            .expect("B must not wait for A")
            .expect("play B");
        }
        node.tv.load_gate.as_ref().expect("gate").notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), first)
                .await
                .expect("A settled")
                .expect("task")
                .is_err()
        );
        assert_eq!(receiver.state()["playing"], true);
        assert_eq!(node.joined(), usize::from(method != "close"));
        cast.close().await;
        receiver.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn accepted_load_disconnect_at_claim_recovers_without_replay() {
    for timing in [
        Disconnect::WithReply,
        Disconnect::OnClaim,
        Disconnect::AfterClaim,
    ] {
        for interrupt in ["none", "play", "stop"] {
            disconnect_at_claim(timing, interrupt).await;
        }
    }
}

async fn disconnect_at_claim(timing: Disconnect, interrupt: &str) {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.disconnect = Some(timing);
    receiver.recovery_gate = Some(tokio::sync::Notify::new());
    let (node, cast) = setup(&dir, receiver).await;
    let sender = cast.clone();
    let peer = node.clone();
    let playing = tokio::spawn(async move { run(Site::Cast, &peer, &sender).await });
    tokio::time::sleep(Duration::from_millis(1)).await;
    if timing == Disconnect::AfterClaim {
        let first = node.conns.lock().expect("conns")[0].clone();
        first.close();
    }
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        cast.status()["session"].is_null(),
        "{timing:?}: dead session retained"
    );
    assert_eq!(node.dials(), 2, "{timing:?}: no recovery");
    assert_eq!(node.joined(), 1, "only recovery owns the peer");
    match interrupt {
        "play" => {
            cast.cast_play(&json!({"receiverId":"second","streamUrl":"https://media.example/B"}))
                .await
                .expect("replacement");
        }
        "stop" => {
            cast.cast_stop(false).await.expect("stop");
        }
        _ => {}
    }
    node.tv.recovery_gate.as_ref().expect("gate").notify_one();
    tokio::time::sleep(Duration::from_millis(1)).await;
    let result = playing.await.expect("play task");
    assert_eq!(
        result.is_ok(),
        timing != Disconnect::WithReply || interrupt == "none"
    );
    let expected = match interrupt {
        "play" => json!("second"),
        "stop" => Value::Null,
        _ => json!("tv"),
    };
    assert_eq!(cast.status()["session"]["receiverId"], expected);
    if interrupt != "stop" {
        cast.cast_control(&json!({"action":"pause"}))
            .await
            .expect("live remote");
    }
    let expected_commands: &[u64] = match interrupt {
        "play" => &[1, 3, 3],
        "stop" => &[1],
        _ => &[1, 2, 2],
    };
    assert_eq!(
        node.tv.commands.lock().expect("commands").as_slice(),
        expected_commands
    );
    assert_eq!(
        node.tv
            .loads
            .lock()
            .expect("loads")
            .iter()
            .filter(|url| !url.is_empty())
            .count(),
        if interrupt == "play" { 2 } else { 1 }
    );
    cast.close().await;
    assert_eq!(node.joined(), 0);
}

#[tokio::test]
async fn dispatched_load_survives_failed_lookup_in_either_order() {
    for reply_first in [false, true] {
        for outcome in ["missing", "stop", "play"] {
            pending_load(reply_first, outcome).await;
        }
    }
}

async fn pending_load(reply_first: bool, outcome: &str) {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.lookup_gate = Some(tokio::sync::Notify::new());
    receiver.load_gate = Some(tokio::sync::Notify::new());
    let (node, cast) = setup(&dir, receiver).await;
    let source = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("source");
    let url = format!("http://{}/film", source.local_addr().expect("address"));
    let sender = cast.clone();
    let first = tokio::spawn(async move {
        sender
            .cast_play(&json!({"receiverId":"tv","streamUrl":url}))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), node.tv.loaded.notified())
        .await
        .expect("A received Load");
    let relay = node.tv.loads.lock().expect("loads")[0].replacen("192.168.1.25", "127.0.0.1", 1);
    let params =
        json!({"receiverId":"second","key":if outcome == "missing" {"missing"} else {"film-key"}});
    let mut second = Box::pin(cast.cast_play(&params));
    assert!(futures_util::poll!(&mut second).is_pending());
    let reply = async {
        node.tv.load_gate.as_ref().expect("load gate").notify_one();
        tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("A settled")
            .expect("task")
    };
    let finish = async {
        if outcome == "stop" {
            cast.cast_stop(false).await.expect("stop");
        }
        node.tv
            .lookup_gate
            .as_ref()
            .expect("lookup gate")
            .notify_one();
        let result = second.await;
        assert_eq!(result.is_ok(), outcome == "play");
    };
    if reply_first {
        reply.await.expect("A claims during lookup");
        assert_eq!(cast.status()["session"]["receiverId"], "tv");
        finish.await;
    } else {
        finish.await;
        assert_eq!(reply.await.is_ok(), outcome == "missing");
    }
    let expected = match outcome {
        "missing" => json!("tv"),
        "play" => json!("second"),
        _ => Value::Null,
    };
    assert_eq!(cast.status()["session"]["receiverId"], expected);
    if outcome != "stop" {
        cast.cast_control(&json!({"action":"pause"}))
            .await
            .expect("remote works");
        assert_eq!(
            node.tv.commands.lock().expect("commands").last(),
            Some(if outcome == "missing" { &1 } else { &2 })
        );
    }
    assert_relay(source, relay, if outcome == "missing" { 200 } else { 404 }).await;
    cast.close().await;
}

#[tokio::test(start_paused = true)]
async fn recovery_and_replacement_can_finish_in_either_order() {
    for drop_first in [true, false] {
        for recover_first in [false, true] {
            for outcome in ["missing", "play", "stop"] {
                recovery_race(drop_first, recover_first, outcome).await;
            }
        }
    }
}

async fn recovery_race(drop_first: bool, recover_first: bool, outcome: &str) {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.recovery_gate = Some(tokio::sync::Notify::new());
    receiver.lookup_gate = Some(tokio::sync::Notify::new());
    let (node, cast) = setup(&dir, receiver).await;
    run(Site::Cast, &node, &cast).await.expect("play A");
    let first = node.conns.lock().expect("conns")[0].clone();
    let disconnect = async {
        first.close();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(node.dials(), 2, "A started recovery");
    };
    let key = if outcome == "missing" {
        "missing"
    } else {
        "film-key"
    };
    let params = json!({"receiverId":"second","key":key});
    let mut play = Box::pin(cast.cast_play(&params));
    if drop_first {
        disconnect.await;
        assert!(futures_util::poll!(&mut play).is_pending());
    } else {
        assert!(futures_util::poll!(&mut play).is_pending());
        disconnect.await;
    }
    let recover = || async {
        node.tv
            .recovery_gate
            .as_ref()
            .expect("subscribe gate")
            .notify_one();
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    if recover_first {
        recover().await;
        assert_eq!(cast.status()["session"]["receiverId"], "tv");
    }
    if outcome == "stop" {
        cast.cast_stop(false).await.expect("stop");
    }
    node.tv
        .lookup_gate
        .as_ref()
        .expect("lookup gate")
        .notify_one();
    let result = play.await;
    if !recover_first {
        recover().await;
    }
    let expected = match outcome {
        "missing" => {
            assert_eq!(
                result.expect_err("missing").message,
                "Entry not found: missing"
            );
            json!("tv")
        }
        "play" => {
            result.expect("play B");
            json!("second")
        }
        _ => {
            assert!(result.is_err());
            Value::Null
        }
    };
    assert_eq!(
        cast.status()["session"]["receiverId"],
        expected,
        "drop_first={drop_first} recover_first={recover_first} outcome={outcome}"
    );
    assert_eq!(node.joined(), usize::from(outcome != "stop"));
    let commands = node.tv.commands.lock().expect("commands").clone();
    assert_eq!(commands.contains(&2), recover_first || outcome == "missing");
    assert_eq!(commands.contains(&3), outcome == "play");
    cast.close().await;
}

#[tokio::test(start_paused = true)]
async fn dropped_tv_cannot_replace_a_warming_play() {
    let dir = tempfile::tempdir().expect("storage");
    let mut receiver = tv(Site::Cast, None, None);
    receiver.warm_gate = Some(tokio::sync::Notify::new());
    let (node, cast) = setup(&dir, receiver).await;
    run(Site::Attach, &node, &cast).await.expect("attach A");
    let film = json!({"receiverId":"second","key":"film-key"});
    let mut play = Box::pin(cast.cast_play(&film));
    assert!(futures_util::poll!(&mut play).is_pending());
    let first = node.conns.lock().expect("conns")[0].clone();
    first.close();
    // The paused clock advances only after the close and queued recovery have run.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(first.destroyed());
    node.tv.warm_gate.as_ref().expect("gate").notify_one();
    play.await.expect("A's recovery must not cancel B's Play");
    assert_eq!(cast.status()["session"]["receiverId"], "second");
    assert_eq!(
        node.tv.commands.lock().expect("commands").as_slice(),
        &[1, 2, 3]
    );
    assert!(!node.tv.loads.lock().expect("loads")[2].is_empty());
    cast.close().await;
}

#[tokio::test(start_paused = true)]
async fn dropped_tv_recovers_unless_stopped() {
    for stop in [false, true] {
        let dir = tempfile::tempdir().expect("storage");
        let (node, cast) = setup(&dir, tv(Site::Reattach, None, None)).await;
        run(Site::Reattach, &node, &cast).await.expect("attach A");
        if stop {
            cast.cast_stop(false).await.expect("stop");
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(cast.status()["session"].is_null(), stop);
        assert_eq!(node.dials(), if stop { 1 } else { 2 });
        assert_eq!(node.joined(), usize::from(!stop));
        cast.close().await;
    }
}

#[tokio::test]
async fn stale_warm_cannot_revoke_a_newer_relay() {
    for stop in [true, false] {
        let dir = tempfile::tempdir().expect("storage");
        let mut receiver = tv(Site::Cast, None, None);
        receiver.warm_gate = Some(tokio::sync::Notify::new());
        let (node, cast) = setup(&dir, receiver).await;
        let film = json!({"receiverId":"tv","key":"film-key"});
        let mut older = Box::pin(cast.cast_play(&film));
        // Lookup and search return synchronously. The first pending poll is warm.
        assert!(futures_util::poll!(&mut older).is_pending());
        if stop {
            cast.cast_stop(false).await.expect("stop");
        }
        let source = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("source");
        let url = format!("http://{}/film", source.local_addr().expect("address"));
        cast.cast_play(&json!({"receiverId":"tv","streamUrl":url}))
            .await
            .expect("new play");
        let relay =
            node.tv.loads.lock().expect("loads")[0].replacen("192.168.1.25", "127.0.0.1", 1);
        node.tv.warm_gate.as_ref().expect("gate").notify_one();
        let stale = older.await;
        assert_relay(source, relay, 200).await;
        assert!(stale.is_err());
        assert_eq!(node.tv.commands.lock().expect("commands").as_slice(), &[1]);
        assert!(!cast.status()["session"].is_null());
        cast.close().await;
    }
}

async fn assert_relay(source: tokio::net::TcpListener, relay: String, expected: u16) {
    use peartube_native::external::http_client::{HttpFetchOptions, RequestBody, http_fetch_bytes};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let server = tokio::spawn(async move {
        let (mut client, _) = source.accept().await.expect("accept");
        let mut request = [0; 4096];
        assert!(client.read(&mut request).await.expect("request") > 0);
        client
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfilm")
            .await
            .expect("response");
    });
    let reply = http_fetch_bytes(
        &relay,
        HttpFetchOptions {
            method: hyper::Method::GET,
            headers: Vec::new(),
            body: RequestBody::None,
            timeout_ms: 5000,
            max_bytes: 1024,
            allow_private: true,
            allow_lan: false,
        },
    )
    .await
    .expect("fetch through relay");
    server.abort();
    assert_eq!(reply.status, expected);
    if expected == 200 {
        assert_eq!(reply.body, b"film");
    }
}

/// Runs one stop row; returns what is wrong with it, if anything.
async fn stop_row(site: Site, point: Point) -> Option<String> {
    let dir = tempfile::tempdir().expect("storage");
    let (node, cast) = setup(&dir, tv(site, None, Some(point))).await;
    let faulted = site.faulted();
    let ran = match site {
        Site::Cast => cast
            .cast_play(&json!({ "receiverId": "tv", "key": "film-key" }))
            .await
            .map(drop),
        Site::Pair | Site::Attach | Site::Reattach => run(site, &node, &cast).await,
    };
    if let Err(error) = ran {
        eprintln!("{site:?} × stop during {point:?}: {}", error.message);
    }
    for _ in 0..150 {
        if node.tv.stopped.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = node.tv.stopped.load(Ordering::SeqCst);
    let commands = node
        .tv
        .commands
        .lock()
        .expect("commands")
        .iter()
        .filter(|&&n| n == faulted)
        .count();
    let session = cast.status()["session"].clone();
    cast.close().await;
    if !stopped {
        return Some(format!("{site:?}: the stop never came during {point:?}"));
    }
    if commands > 0 {
        return Some(format!(
            "{site:?} × stop during {point:?}: the TV got a command after the stop"
        ));
    }
    (!session.is_null()).then(|| format!("{site:?} × stop during {point:?}: a session plays"))
}

/// A stop at any wait of a cast, an attach or a reattach keeps the TV from getting a command.
#[tokio::test(start_paused = true)]
async fn a_stop_during_an_open_sends_the_tv_no_command() {
    let mut failed = Vec::new();
    let mut rows = 0;
    for (site, points) in STOP_SITES {
        for &point in points {
            rows += 1;
            failed.extend(stop_row(site, point).await);
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {rows} rows failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}
