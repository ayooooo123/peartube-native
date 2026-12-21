//! `joinHolder` (`src/node/runtime.js`): read one file from a peer that a cast link names as
//! holding it (`peers=`), and the watch on holders a stopped cast dialed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use crate::cast::traits::HolderStop;
use crate::node::Node;
use crate::node::core::CoreNode;
use crate::node::network::{ConnectionHandle, Network};
use crate::node::replication::ScopedReplication;
use crate::protocol::{ParsedEntry, is_hex64};

/// How soon a holder that refused a cast's ask as busy is asked again, doubling up to the most.
/// A relay counts searches in 10 s windows (`src/search.rs`).
const ASK_RETRY: Duration = Duration::from_secs(2);
const ASK_RETRY_MAX: Duration = Duration::from_secs(30);
/// A holder still busy after this long is not asked again.
const ASK_RETRY_FOR: Duration = Duration::from_secs(120);
/// After a cast stops, an outgoing connection to a holder it dialed that opens within this long
/// is closed: leaving a peer cancels no dial already under way or queued. At most this many
/// stopped holders are watched.
const LEFT_HOLDER: Duration = Duration::from_secs(120);
const MAX_LEFT_HOLDERS: usize = 64;
/// Answers after which asking again cannot help: the peer does not serve search, or not to this
/// node.
const FINAL_ASK_ERRORS: [&str; 3] = ["off", "bad query", "This peer does not answer searches"];

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

/// Holders a stopped cast dialed: peer hex and until when, oldest first. One connection
/// listener serves them all, so a stop leaves no listener behind, whether the peer is online or
/// not.
pub(crate) struct LeftHolders {
    left: Arc<Mutex<Vec<(String, Instant)>>>,
    unlisten: Box<dyn Fn() + Send + Sync>,
}

impl LeftHolders {
    pub(crate) fn new(node: &CoreNode) -> Self {
        let left: Arc<Mutex<Vec<(String, Instant)>>> = Arc::default();
        let net = node.net();
        let weak_net: Weak<Network> = Arc::downgrade(&net);
        let weak_replication: Weak<ScopedReplication> = Arc::downgrade(node.replication());
        let watched = left.clone();
        let unlisten = net.on_connection(Arc::new(move |conn: ConnectionHandle| {
            if !conn.mux().stream_info().is_initiator {
                return;
            }
            let hex = conn.remote_public_key();
            let until = {
                let mut left = lock(&watched);
                let Some(index) = left.iter().position(|(kept, _)| *kept == hex) else {
                    return;
                };
                left.remove(index).1
            };
            let (Some(net), Some(replication)) = (weak_net.upgrade(), weak_replication.upgrade())
            else {
                return;
            };
            if until < Instant::now() || net.is_explicit_peer(&hex) {
                return;
            }
            if replication.mark_strict_if_unscoped(conn.mux(), "search") {
                conn.close();
            }
        }));
        Self { left, unlisten }
    }

    fn forget(&self, hex: &str) {
        lock(&self.left).retain(|(kept, _)| kept != hex);
    }

    fn add(&self, hex: &str) {
        let now = Instant::now();
        let mut left = lock(&self.left);
        left.retain(|(kept, until)| *until >= now && kept != hex);
        left.push((hex.to_owned(), now + LEFT_HOLDER));
        if left.len() > MAX_LEFT_HOLDERS {
            left.remove(0);
        }
    }
}

impl Drop for LeftHolders {
    fn drop(&mut self) {
        (self.unlisten)();
    }
}

fn holder_owner() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!("cast:holder:{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

struct Holder {
    owner: String,
    key_hex: String,
    blobs: [u8; 32],
    id: String,
    title: String,
    stopped: AtomicBool,
    joined: AtomicBool,
    /// Connections that opened after this joined the peer: kept to the file like a search
    /// connection.
    made: Mutex<Vec<ConnectionHandle>>,
    /// The asks under way and the wait for the open connection to close.
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Holder {
    fn is_peer(&self, conn: &ConnectionHandle) -> bool {
        !conn.destroyed() && conn.remote_public_key() == self.key_hex
    }

    /// The peer is dialed only when no other part of the node has joined it.
    fn join(&self, net: &Network) {
        if !net.is_explicit_peer(&self.key_hex) {
            self.register(
                |owner| {
                    net.join_peer(owner, &self.key_hex, false);
                },
                |owner| net.leave_peer(owner, &self.key_hex),
            );
        }
    }

    fn register(&self, join: impl FnOnce(&str), leave: impl FnOnce(&str)) {
        if self.stopped.load(Ordering::Acquire) || self.joined.swap(true, Ordering::SeqCst) {
            return;
        }
        join(&self.owner);
        // Cleanup may have left before the network inserted this owner. An
        // idempotent leave here cannot remove a newer holder of the same peer.
        if self.stopped.load(Ordering::SeqCst) {
            leave(&self.owner);
        }
    }

    fn leave(&self, leave: impl FnOnce(&str)) {
        if self.joined.load(Ordering::SeqCst) {
            leave(&self.owner);
        }
    }

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = lock(&self.tasks);
        tasks.retain(|task| !task.is_finished());
        tasks.push(tokio::spawn(task));
    }
}

/// A relay answers a few searches per peer each window and refuses the rest as `busy`; it grants
/// the core only on an answer, so a busy relay is asked again, less often each time, until it
/// answers, says a final no, the cast ends, or `ASK_RETRY_FOR` passes. Only then is the file's
/// core offered on `conn`.
async fn use_conn(node: Arc<CoreNode>, holder: Arc<Holder>, conn: ConnectionHandle) {
    let give_up_at = Instant::now() + ASK_RETRY_FOR;
    let mut wait = ASK_RETRY;
    loop {
        let asked = match node.net().search.get().cloned() {
            Some(search) => search.ask_file(&conn, &holder.id, &holder.title).await,
            None => Ok(()),
        };
        if holder.stopped.load(Ordering::Acquire) || conn.destroyed() {
            return;
        }
        match asked {
            Ok(()) => break,
            Err(message) if FINAL_ASK_ERRORS.contains(&message.as_str()) => break,
            Err(_) => {}
        }
        if Instant::now() + wait > give_up_at {
            return;
        }
        tokio::time::sleep(wait).await;
        if holder.stopped.load(Ordering::Acquire) || conn.destroyed() {
            return;
        }
        wait = (wait * 2).min(ASK_RETRY_MAX);
    }
    node.replication()
        .allow_core_on_conn(conn.mux(), holder.blobs);
}

/// `joinHolder(keyHex, entry)`: reads one file (`entry`) from a peer named as holding it. On
/// each connection to the peer, this node asks the peer for the file by its id and title (a relay
/// grants the file's core to a peer that asks, even on a connection it keeps to search), and only
/// then offers that core alone there. The peer is dialed only when no connection is open (or once
/// that one closes) and no other part of the node has joined it. A connection made for it is
/// kept to that core like a search connection, so the peer can read nothing else here.
pub(crate) fn join_holder(
    node: &Arc<CoreNode>,
    left: &Arc<LeftHolders>,
    key_hex: &str,
    entry: &ParsedEntry,
) -> HolderStop {
    let Some(blobs) = crate::node::meta_helpers::parse_hex32(&entry.blobs) else {
        return Box::new(|| {});
    };
    if !is_hex64(key_hex) || !is_hex64(&entry.blobs) || key_hex == node.peer_key() {
        return Box::new(|| {});
    }
    left.forget(key_hex);
    let net = node.net();
    let holder = Arc::new(Holder {
        owner: holder_owner(),
        key_hex: key_hex.to_owned(),
        blobs,
        id: entry.id.clone(),
        title: entry.title.clone(),
        stopped: AtomicBool::new(false),
        joined: AtomicBool::new(false),
        made: Mutex::new(Vec::new()),
        tasks: Mutex::new(Vec::new()),
    });
    let unlisten = {
        let node = node.clone();
        let holder = holder.clone();
        net.on_connection(Arc::new(move |conn: ConnectionHandle| {
            if holder.stopped.load(Ordering::Acquire) || !holder.is_peer(&conn) {
                return;
            }
            if holder.joined.load(Ordering::Acquire) {
                node.replication()
                    .mark_strict_if_unscoped(conn.mux(), "search");
                let mut made = lock(&holder.made);
                made.retain(|kept| !kept.destroyed());
                made.push(conn.clone());
            }
            holder.spawn(use_conn(node.clone(), holder.clone(), conn));
        }))
    };
    match net
        .connections()
        .into_iter()
        .find(|conn| holder.is_peer(conn))
    {
        Some(open) => {
            holder.spawn(use_conn(node.clone(), holder.clone(), open.clone()));
            let watcher = holder.clone();
            let weak_net = Arc::downgrade(&net);
            holder.spawn(async move {
                open.mux().closed().await;
                if let Some(net) = weak_net.upgrade() {
                    watcher.join(&net);
                }
            });
        }
        None => holder.join(&net),
    }
    let node = node.clone();
    let left = left.clone();
    Box::new(move || {
        if holder.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        unlisten();
        for task in lock(&holder.tasks).drain(..) {
            task.abort();
        }
        // Leaving a peer does not close an open connection to it.
        let replication = node.replication();
        for conn in lock(&holder.made).drain(..) {
            if replication.is_search_only_conn(conn.mux()) {
                conn.close();
            }
        }
        holder.leave(|owner| {
            node.net().leave_peer(owner, &holder.key_hex);
            // A dial still under way or queued opens a connection with no scope after this.
            left.add(&holder.key_hex);
        });
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn holder() -> Holder {
        Holder {
            owner: holder_owner(),
            key_hex: "12".repeat(32),
            blobs: [3; 32],
            id: "film".into(),
            title: "Film".into(),
            stopped: AtomicBool::new(false),
            joined: AtomicBool::new(false),
            made: Mutex::default(),
            tasks: Mutex::default(),
        }
    }

    #[test]
    fn reconnect_registration_cannot_outlive_cleanup_or_leave_a_replacement() {
        for replace in [false, true] {
            let owners = Mutex::new(HashSet::new());
            let join = |owner: &str| {
                lock(&owners).insert(owner.to_owned());
            };
            let leave = |owner: &str| {
                lock(&owners).remove(owner);
            };
            let old = holder();
            let next = holder();
            old.register(
                |owner| {
                    // A reconnect has passed its check, but the network has not yet
                    // inserted its owner. Run cleanup before registration completes.
                    old.stopped.store(true, Ordering::Release);
                    old.leave(leave);
                    if replace {
                        next.register(join, leave);
                    }
                    join(owner);
                },
                leave,
            );
            assert_eq!(
                lock(&owners).len(),
                usize::from(replace),
                "late holder join leaked"
            );
            old.register(join, leave);
            assert_eq!(lock(&owners).len(), usize::from(replace));
            next.stopped.store(true, Ordering::Release);
            next.leave(leave);
            assert!(lock(&owners).is_empty());
        }
    }
}
