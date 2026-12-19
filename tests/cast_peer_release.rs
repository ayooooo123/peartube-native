//! Every way a sender opens a cast channel joins the receiver's peer on the node. Each failure or
//! cancel on the way must leave that peer again: a peer left joined keeps the swarm dialing a TV
//! that no session uses. Mirrors the app's `test/cast-peer-release.test.js`: four places a sender
//! opens a channel, five faults each.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// A node whose peer joins are counted by owner, as `NetworkHandle`'s owners keep them, and whose
/// connections reach a TV. The `faulted`-th connection meets `fault`.
struct FakeNode {
    fault: Fault,
    faulted: u64,
    owners: Mutex<HashSet<String>>,
    dials: AtomicU64,
    conns: Mutex<Vec<PeerConn>>,
    tv: Mutex<Vec<(Mux, ServeHandle)>>,
    /// The TV ends nothing reads: a mux would refuse the channel at once.
    silent: Mutex<Vec<(MemoryReader, MemoryWriter)>>,
    cast: Arc<OnceLock<Weak<CastController>>>,
}

impl FakeNode {
    fn joined(&self) -> usize {
        self.owners.lock().expect("owners").len()
    }
    fn dials(&self) -> u64 {
        self.dials.load(Ordering::SeqCst)
    }
}

/// The TV's answer: on the faulted channel, a refusal, or a stop or close of the sender before it
/// answers.
fn tv_answers(faulty: Option<Fault>, cast: Arc<OnceLock<Weak<CastController>>>) -> RequestHandler {
    Arc::new(move |op, _, _| {
        let cast = cast.get().and_then(Weak::upgrade);
        Box::pin(async move {
            let idle: Body = state_to_wire(&state::idle(0)).into();
            if op == 1 {
                return Ok(idle);
            }
            match (faulty, cast) {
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
                    public_key: peartube_native::node::sources::topic_key(TV).ok_or("TV key")?,
                    token: "t".to_owned(),
                }
                .into());
            }
            Ok(idle)
        })
    })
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
            let faulty = (n == self.faulted).then_some(self.fault);
            // As the node's own `connect_peer`: a peer that never connects is left before the
            // dial fails.
            if faulty == Some(Fault::ConnectTimeout) {
                tokio::time::sleep(Duration::from_millis(20)).await;
                self.owners.lock().expect("owners").remove(&joined);
                return Err(CastError::new("The peer did not connect", 0));
            }
            let ((ar, aw), tv) = protomux::memory::duplex(64);
            let sender = Mux::new(ar, aw, StreamInfo::default());
            if faulty == Some(Fault::OpenTimesOut) {
                self.silent.lock().expect("silent").push(tv);
            } else {
                let tv = Mux::new(tv.0, tv.1, StreamInfo::default());
                let served = serve_control(
                    &tv,
                    ControlHandlers {
                        on_request: Some(tv_answers(faulty, self.cast.clone())),
                        ..Default::default()
                    },
                );
                self.tv.lock().expect("tv").push((tv, served));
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
    fn find_entry(&self, _key: &str) -> BoxFuture<'_, Option<Value>> {
        Box::pin(async { None })
    }
    fn search(&self, _id: &str) -> BoxFuture<'_, Vec<Value>> {
        Box::pin(async { Vec::new() })
    }
    fn warm(&self, _raw: &Value) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Runs one row; returns what is wrong with it, if anything.
async fn row(site: Site, fault: Fault) -> Option<String> {
    let dir = tempfile::tempdir().expect("storage");
    let mut saved = SavedReceivers::load(dir.path());
    saved.set(SavedReceiver {
        id: "tv".to_owned(),
        name: "TV".to_owned(),
        public_key: TV.to_owned(),
        token: "t".to_owned(),
    });
    saved.save(dir.path()).expect("saved receivers");
    let faulted = site.faulted();
    let node = Arc::new(FakeNode {
        fault,
        faulted,
        owners: Mutex::new(HashSet::new()),
        dials: AtomicU64::new(0),
        conns: Mutex::new(Vec::new()),
        tv: Mutex::new(Vec::new()),
        silent: Mutex::new(Vec::new()),
        cast: Arc::new(OnceLock::new()),
    });
    let get = node.clone();
    let cast = Arc::new(
        CastController::start(ControllerOptions {
            storage: dir.path().to_path_buf(),
            get_node: Arc::new(move || Some(get.clone() as Arc<dyn CastPeer>)),
            get_lan_host: Arc::new(|| None),
            mdns: false,
            on_change: None,
        })
        .await
        .expect("controller starts"),
    );
    node.cast
        .set(Arc::downgrade(&cast))
        .expect("the TV reaches the controller");

    let ran = match site {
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
    };
    if let Err(error) = ran {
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
