//! Thread-owned runtime and host-facing transport.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::{
    fmt,
    sync::{Mutex, mpsc},
    thread::{self, JoinHandle},
    time::Duration,
};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::{mpsc as tokio_mpsc, oneshot, watch};

use crate::app::{App, DiagnosticsReporter, NodeCloser, SystemClock};
use crate::hrpc_server::{
    WorkerHrpcHandler, attach_hrpc, emit_worker_event_value, is_binary_rpc_header,
};
use crate::ipc::Framer;
use crate::ipc_hrpc::HrpcClient;
use crate::lifecycle::{self, Reply};
use crate::media_session::MediaSessionManager;
use crate::peer_commands::PeerCommands;
use crate::suspend::{Lifecycle, Suspension};

#[derive(Debug)]
pub struct BackendError(String);

impl BackendError {
    /// An error the host shows as-is.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}
impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for BackendError {}

/// The engine's runtime. The app loop stays on the calling thread (`block_on`); spawned work —
/// replication, verification, HTTP serving, storage — runs on a small worker pool, so one busy or
/// blocking task no longer stalls playback. Capped at four workers for big.LITTLE phones.
pub(crate) fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    raise_fd_limit();
    let workers = thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .thread_name("peartube-worker")
        .enable_all()
        .build()
}

/// macOS and iOS start GUI apps with a 256 soft descriptor limit. Node/libuv raised it at
/// startup, and the engine's peers, loopback HTTP pairs and RocksDB files can briefly pass
/// 256 when playback starts (`EMFILE` on the player's first request). Raise the soft limit
/// to the hard one, capped at macOS's `OPEN_MAX`.
fn raise_fd_limit() {
    #[cfg(unix)]
    {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        const OPEN_MAX: u64 = 10_240;
        let limit = getrlimit(Resource::Nofile);
        let target = limit.maximum.map_or(OPEN_MAX, |max| max.min(OPEN_MAX));
        if limit.current.is_none_or(|current| current >= target) {
            return;
        }
        let _ = setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(target),
                maximum: limit.maximum,
            },
        );
    }
}

/// What the host hands the backend, in its order: line bytes, and the steps that must follow them.
/// The suspension thread's steps come this way too, so a request the host sent before `suspend`
/// reaches the loop before that suspend.
enum Ingress {
    Bytes(Vec<u8>),
    Lifecycle(Lifecycle),
    Barrier(mpsc::SyncSender<()>),
    Shutdown,
}

/// The suspension thread's forwarder: every step queues behind the lines already accepted.
fn forward_lifecycle(ingress: tokio_mpsc::UnboundedSender<Ingress>) -> impl Fn(Lifecycle) + Send {
    move |step| {
        // The front door is gone only once the backend shut down; nothing is left to suspend.
        if ingress.send(Ingress::Lifecycle(step)).is_err() {
            eprintln!("backend: lifecycle step after shutdown");
        }
    }
}

enum Command {
    Malformed,
    AppCall {
        method: String,
        params: Value,
        reply: Answer,
        intent: Option<CastIntent>,
    },
    HostEvent(Value),
    /// The linger and the suspension thread's number for this suspend.
    Suspend(u64, u64),
    /// The store is already resumed; the error is its own, if it could not reopen.
    Resume(Option<String>),
    /// Answered when the loop reaches it: every earlier command is done.
    Barrier(mpsc::SyncSender<()>),
    Shutdown,
}

/// LAN setup runs inside the app loop. Record replacements at ingress, where Stop can
/// still arrive while that loop is waiting, and check before polling the controller call.
#[derive(Default)]
struct CastIngress {
    revision: AtomicU64,
}

#[derive(Clone)]
pub(crate) struct CastIntent {
    ingress: Arc<CastIngress>,
    mine: u64,
}

tokio::task_local! {
    pub(crate) static CAST_INTENT: CastIntent;
}

pub(crate) fn cast_replaced() -> bool {
    CAST_INTENT
        .try_with(|intent| intent.ingress.revision.load(Ordering::Acquire) != intent.mine)
        .unwrap_or(false)
}

fn app_call(latest: &Arc<CastIngress>, method: String, params: Value, reply: Answer) -> Command {
    let intent = match method.as_str() {
        "castPlay" | "castAttach" => Some(CastIntent {
            ingress: latest.clone(),
            mine: if method == "castPlay" {
                latest.revision.fetch_add(1, Ordering::AcqRel) + 1
            } else {
                latest.revision.load(Ordering::Acquire)
            },
        }),
        "castStop" | "castControl" if method == "castStop" || params["action"] == "stop" => {
            latest.revision.fetch_add(1, Ordering::AcqRel);
            None
        }
        _ => None,
    };
    Command::AppCall {
        method,
        params,
        reply,
        intent,
    }
}

#[cfg(test)]
pub(crate) fn queued_cast_stop(control: bool) -> Option<(CastIntent, impl FnOnce())> {
    let ingress = Arc::new(CastIngress::default());
    let Command::AppCall {
        intent: Some(intent),
        ..
    } = app_call(&ingress, "castPlay".into(), Value::Null, Answer::Line(None))
    else {
        return None;
    };
    Some((intent, move || {
        let method = if control { "castControl" } else { "castStop" };
        drop(app_call(
            &ingress,
            method.into(),
            serde_json::json!({"action":"stop"}),
            Answer::Line(None),
        ));
    }))
}

fn after_lan(intent: Option<CastIntent>, reply: Reply) -> Reply {
    match (intent, reply) {
        (Some(intent), Reply::Pending(call)) => {
            Reply::Pending(Box::pin(CAST_INTENT.scope(intent, async move {
                if cast_replaced() {
                    return Err("A newer cast or stop replaced this one".into());
                }
                call.await
            })))
        }
        (_, reply) => reply,
    }
}

/// Who a reply goes to: a line's id, or an HRPC call's waiter.
enum Answer {
    Line(Option<Value>),
    Call(oneshot::Sender<Result<Value, String>>),
}

impl Answer {
    fn send(self, reply: Result<Value, String>, line: impl FnOnce(String)) {
        match self {
            Self::Line(id) => line(crate::ipc::response(id, reply)),
            // The caller may have stopped waiting.
            Self::Call(waiter) => drop(waiter.send(reply)),
        }
    }
}

/// The calls running beside a loop, each with who it answers.
type Writes = tokio::task::JoinSet<(Answer, Result<Value, String>)>;

/// How long a shutdown waits, once the app closed, for the calls still running beside the loop.
/// The close ends each wait on the node; a call that waits on none (a pairing join looking for
/// its inviter, a cast) answers "Node closed" after this.
const CALLS_GRACE: Duration = Duration::from_secs(2);

/// A call's reply now, or the call started beside the loop, which answers "Node closed" once
/// `ended` is set and it has not ended. The loop sends a reply returned here as it sends one a
/// call beside it ends with.
///
/// The loop polls a call once before it starts it beside the loop, as `worker.js` runs a call up
/// to its first pending `await` before the next one: what it changes without waiting (a vault
/// lock, a pairing session ended, a channel unfollowed) is changed before any call or lifecycle
/// step sent after it, and a tokio lock it waits for is granted to it before a later call's. A
/// call that ends without waiting is answered here, so two such calls answer in request order,
/// as the app answers a `status` and a `search` sent in one write.
async fn answer_or_start(
    writes: &mut Writes,
    ended: &watch::Sender<bool>,
    to: Answer,
    reply: Reply,
) -> Option<(Answer, Result<Value, String>)> {
    let mut call = match reply {
        Reply::Ready(reply) => return Some((to, reply)),
        Reply::Pending(call) => call,
    };
    if let Poll::Ready(reply) = std::future::poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await
    {
        return Some((to, reply));
    }
    let mut ended = ended.subscribe();
    writes.spawn(async move {
        tokio::select! {
            biased;
            reply = call => (to, reply),
            _ = ended.wait_for(|ended| *ended) => (to, Err("Node closed".to_owned())),
        }
    });
    None
}

/// Answers every call still running beside the loop once the app closed: each answers as it
/// ends, and those still running after [`CALLS_GRACE`] answer "Node closed".
async fn end_calls(writes: &mut Writes, ended: &watch::Sender<bool>, line: impl Fn(String) + Copy) {
    let grace = tokio::time::sleep(CALLS_GRACE);
    tokio::pin!(grace);
    let mut late = false;
    loop {
        tokio::select! {
            done = writes.join_next() => match done {
                Some(Ok((to, res))) => to.send(res, line),
                Some(Err(_)) => {}
                None => break,
            },
            () = &mut grace, if !late => {
                late = true;
                ended.send_modify(|ended| *ended = true);
            }
        }
    }
}

/// Whether a call asked for an `update` as it ended (see [`App::changed`]).
fn changed(change_rx: &mut tokio_mpsc::UnboundedReceiver<()>) -> bool {
    let mut changed = false;
    while change_rx.try_recv().is_ok() {
        changed = true;
    }
    changed
}

/// Everything the worker drives: the node factory, the clock it schedules on, LAN discovery, the
/// loopback API and the cast controller. `spawn_with` takes them; the FFI's `pt_init` passes the
/// platform's own.
pub struct Adapters<F, C, L, A, K> {
    pub factory: Arc<F>,
    pub clock: Arc<C>,
    pub lan: Arc<L>,
    pub api: Option<Arc<A>>,
    pub cast: Option<Arc<K>>,
}

pub struct Backend {
    ingress: tokio_mpsc::UnboundedSender<Ingress>,
    bytes_ingress: Option<Arc<Mutex<BytesIngress>>>,
    suspension: Suspension,
    thread: Mutex<Option<JoinHandle<()>>>,
    done: Mutex<Option<mpsc::Receiver<()>>>,
}

impl Backend {
    /// A backend wired like `worker.js`: the native node factory, the loopback API, LAN discovery
    /// and the cast controller. Hosts that need their own transports use [`Self::spawn_with`].
    ///
    /// `config.apiPort` picks the loopback API's preferred port (`0` for an ephemeral one); the
    /// default is the app's [`crate::protocol::API_PORT`].
    ///
    /// `config.bonjour: "host"` asks the platform's Bonjour daemon over the line protocol instead
    /// of opening a multicast socket (iOS, see [`crate::lan::host`]): the requests go out on the
    /// same channel the events come back on.
    pub fn spawn(
        config: Value,
        on_line: impl Fn(String) + Send + 'static,
    ) -> Result<Self, BackendError> {
        let api_port = config
            .get("apiPort")
            .and_then(Value::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .unwrap_or(crate::protocol::API_PORT);
        let sink = Arc::new(Mutex::new(on_line));
        let lan = if config.get("bonjour").and_then(Value::as_str) == Some("host") {
            let sink = Arc::clone(&sink);
            crate::lan::Choice::Host(crate::lan::HostFactory::new(move |value: Value| {
                write(&sink, value.to_string())
            }))
        } else {
            crate::lan::Choice::Native(crate::lan::Factory)
        };
        Self::spawn_with(config, adapters(api_port, Arc::new(lan)), move |line| {
            write(&sink, line)
        })
    }

    /// Spawns a binary-stream backend (ABI v2) supporting both multiplexed HRPC/bare-rpc
    /// and legacy NDJSON, auto-detected on the first 4 bytes from the host.
    pub fn spawn_bytes(
        config: Value,
        on_bytes: impl Fn(Vec<u8>) + Send + 'static,
    ) -> Result<Self, BackendError> {
        let api_port = config
            .get("apiPort")
            .and_then(Value::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .unwrap_or(crate::protocol::API_PORT);
        let eager_loopback = config
            .get("loopbackHttp")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let media = Arc::new(MediaSessionManager::new());
        let peer = Arc::new(PeerCommands::new());
        let (bonjour_tx, bonjour_rx) = tokio_mpsc::unbounded_channel::<Value>();
        let lan = if config.get("bonjour").and_then(Value::as_str) == Some("host") {
            let tx = bonjour_tx.clone();
            crate::lan::Choice::Host(crate::lan::HostFactory::new(move |value: Value| {
                let _ = tx.send(value);
            }))
        } else {
            crate::lan::Choice::Native(crate::lan::Factory)
        };
        let hook_media = Arc::clone(&media);
        let hook_peer = Arc::clone(&peer);
        let hook = Arc::new(move |live_api, live_node| {
            hook_peer.set_api(live_api);
            hook_media.set_node(live_node);
        });
        let api = Arc::new(if eager_loopback {
            crate::adapters::LoopbackApi::with_live_hook(api_port, hook)
        } else {
            crate::adapters::LoopbackApi::with_live_hook_lazy(hook)
        });
        let bridge_api = Arc::clone(&api);
        peer.set_http_bridge(Some(Arc::new(move |bind_all, need_blob_server| {
            let bridge_api = Arc::clone(&bridge_api);
            Box::pin(async move {
                bridge_api
                    .ensure_http_bridge(bind_all, need_blob_server)
                    .await
            })
        })));
        let adapters = Adapters {
            factory: Arc::new(crate::node::factory::Factory),
            clock: Arc::new(SystemClock),
            lan: Arc::new(lan),
            api: Some(api),
            cast: Some(Arc::new(crate::cast::adapters::Factory)),
        };
        Self::spawn_with_bytes(config, adapters, media, peer, bonjour_rx, on_bytes)
    }

    pub fn spawn_with_bytes<F, C, L, A, K>(
        config: Value,
        adapters: Adapters<F, C, L, A, K>,
        media: Arc<MediaSessionManager>,
        peer: Arc<PeerCommands>,
        mut bonjour_rx: tokio_mpsc::UnboundedReceiver<Value>,
        on_bytes: impl Fn(Vec<u8>) + Send + 'static,
    ) -> Result<Self, BackendError>
    where
        F: crate::node::api::NodeFactory + Send + Sync + 'static,
        C: crate::node::api::Clock + Send + Sync + 'static,
        L: crate::node::api::LanFactory<F::Node> + Send + Sync + 'static,
        A: crate::node::api::ApiServer<F::Node> + Send + Sync + 'static,
        K: crate::node::api::CastFactory<F::Node> + Send + Sync + 'static,
        F::Node: 'static,
    {
        let (commands, mut incoming) = tokio_mpsc::unbounded_channel();
        let (ingress, ingress_rx) = tokio_mpsc::unbounded_channel();
        let suspension = Suspension::spawn(forward_lifecycle(ingress.clone()))
            .map_err(|e| BackendError(e.to_string()))?;
        let parker = suspension.parker();
        let loop_commands = commands;
        let ndjson_ingress = ingress.clone();
        let (ready_tx, ready_rx) =
            mpsc::sync_channel::<Result<Arc<Mutex<BytesIngress>>, String>>(1);
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("peartube-backend".into())
            .spawn(move || {
                let _done = crate::app::SignalOnDrop::new(done_tx);
                let runtime = match runtime() {
                    Ok(runtime) => runtime,
                    Err(err) => {
                        let _ = ready_tx.send(Err(err.to_string()));
                        return;
                    }
                };
                let Adapters {
                    factory,
                    clock,
                    lan,
                    api,
                    cast,
                } = adapters;
                runtime.block_on(async move {
                    let (changes, mut change_rx) = tokio_mpsc::unbounded_channel();
                    let (events, mut event_rx) = tokio_mpsc::unbounded_channel();
                    let sink: BytesSink = Arc::new(Mutex::new(Box::new(on_bytes)));
                    let emit = Arc::new(Mutex::new(BytesEmitMode::Undecided {
                        buffered: Vec::new(),
                    }));
                    let (hrpc_in_tx, hrpc_in_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
                    let (out_tx, mut out_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
                    let writer_sink = Arc::clone(&sink);
                    let writer_task = tokio::spawn(async move {
                        while let Some(bytes) = out_rx.recv().await {
                            write_bytes_sink(&writer_sink, bytes.to_vec());
                        }
                    });
                    let mut app =
                        App::new(factory, clock.clone(), lan, api, cast, events, changes, parker);
                    app.configure_node(config, false);
                    let answer_sink = Arc::clone(&sink);
                    let latest = Arc::new(CastIngress::default());
                    tokio::spawn(frontdoor(
                        ingress_rx,
                        latest.clone(),
                        loop_commands.clone(),
                        app.diagnostics_reporter(),
                        app.node_closer(),
                        move |line: String| write_bytes_sink(&answer_sink, line.into_bytes()),
                    ));
                    let call_tx = loop_commands.clone();
                    let reporter = app.diagnostics_reporter();
                    let app_call = Arc::new(move |method: String, params: Value| {
                        let tx = call_tx.clone();
                        let latest = latest.clone();
                        let reporter = reporter.clone();
                        Box::pin(async move {
                            // Never queued behind the loop: it answers while a call hangs there.
                            if method == "diagnostics" {
                                return Ok(reporter.report().await);
                            }
                            let (reply_tx, reply_rx) = oneshot::channel();
                            tx.send(app_call(&latest, method, params, Answer::Call(reply_tx)))
                            .map_err(|_| "backend is shut down".to_owned())?;
                            reply_rx
                                .await
                                .map_err(|_| "backend closed before answering".to_owned())?
                        }) as bare_rpc::BoxFuture<'static, Result<Value, String>>
                    });
                    let host_tx = loop_commands.clone();
                    let on_host_event = Arc::new(move |value: Value| {
                        let _ = host_tx.send(Command::HostEvent(value));
                    });
                    let handler = Arc::new(WorkerHrpcHandler::new(
                        Arc::clone(&media),
                        Arc::clone(&peer),
                        app_call,
                        on_host_event,
                    ));
                    let hrpc_client = attach_hrpc(out_tx, hrpc_in_rx, handler);
                    let ingress = Arc::new(Mutex::new(BytesIngress::Undecided {
                        pending: Vec::new(),
                        hrpc_in_tx,
                        hrpc_client,
                        emit: Arc::clone(&emit),
                        sink: Arc::clone(&sink),
                        ingress: ndjson_ingress,
                    }));
                    let _ = ready_tx.send(Ok(Arc::clone(&ingress)));

                    let mut writes = Writes::new();
                    let (ended, _) = watch::channel(false);
                    let mut barriers = Vec::new();
                    let line_out = |line: String| write_bytes_sink(&sink, line.into_bytes());
                    loop {
                        while let Some(timer) = app.take_due() {
                            app.timer(timer).await;
                        }
                        drain_bytes_events(&mut event_rx, &emit, &sink);
                        // Release fake-clock callers only after the writes have answered and
                        // their events have drained. Keep serving lifecycle commands meanwhile.
                        if writes.is_empty() {
                            barriers.clear();
                        }
                        let deadline = app.next_deadline();
                        tokio::select! {
                            command = incoming.recv() => match command {
                                None => break,
                                Some(Command::Malformed) => app.fatal("Malformed message from app"),
                                Some(Command::AppCall { method, params, reply, intent }) => {
                                    let res = lifecycle::begin(&mut app, &method, params).await;
                                    if let Some((to, res)) = answer_or_start(&mut writes, &ended, reply, after_lan(intent, res)).await {
                                        // A call asks for its `update` before its reply.
                                        if changed(&mut change_rx) {
                                            app.changed();
                                        }
                                        drain_bytes_events(&mut event_rx, &emit, &sink);
                                        to.send(res, line_out);
                                    }
                                }
                                Some(Command::HostEvent(value)) => {
                                    app.host_event(value).await;
                                }
                                Some(Command::Suspend(linger, generation)) => {
                                    app.suspend(linger, generation).await
                                }
                                Some(Command::Resume(error)) => app.resume(error).await,
                                Some(Command::Barrier(reached)) => barriers.push(reached),
                                Some(Command::Shutdown) => {
                                    media.abort_all(None, None);
                                    peer.set_api(None);
                                    *ingress.lock().unwrap_or_else(|e| e.into_inner()) =
                                        BytesIngress::Closed;
                                    *emit.lock().unwrap_or_else(|e| e.into_inner()) =
                                        BytesEmitMode::Closed;
                                    app.shutdown().await;
                                    end_calls(&mut writes, &ended, line_out).await;
                                    break;
                                }
                            },
                            Some(Ok((to, res))) = writes.join_next(), if !writes.is_empty() => {
                                if changed(&mut change_rx) {
                                    app.changed();
                                }
                                drain_bytes_events(&mut event_rx, &emit, &sink);
                                to.send(res, line_out);
                            }
                            () = clock.wait_until(deadline.unwrap_or(u64::MAX)), if deadline.is_some() => {},
                            Some(()) = change_rx.recv() => app.changed(),
                            Some(event) = event_rx.recv() => {
                                if let Ok(val) = serde_json::to_value(&event) {
                                    emit_bytes_event(&emit, &sink, val);
                                }
                            }
                            Some(bonjour_val) = bonjour_rx.recv() => {
                                emit_bytes_event(&emit, &sink, bonjour_val);
                            }
                        }
                    }
                    *ingress.lock().unwrap_or_else(|e| e.into_inner()) = BytesIngress::Closed;
                    *emit.lock().unwrap_or_else(|e| e.into_inner()) = BytesEmitMode::Closed;
                    writer_task.abort();
                });
            })
            .map_err(|e| BackendError(e.to_string()))?;
        let bytes_ingress = ready_rx
            .recv()
            .map_err(|e| BackendError(e.to_string()))?
            .map_err(BackendError)?;
        Ok(Self {
            ingress,
            bytes_ingress: Some(bytes_ingress),
            suspension,
            thread: Mutex::new(Some(thread)),
            done: Mutex::new(Some(done_rx)),
        })
    }

    pub fn spawn_with<F, C, L, A, K>(
        config: Value,
        adapters: Adapters<F, C, L, A, K>,
        on_line: impl Fn(String) + Send + 'static,
    ) -> Result<Self, BackendError>
    where
        F: crate::node::api::NodeFactory + Send + Sync + 'static,
        C: crate::node::api::Clock + Send + Sync + 'static,
        L: crate::node::api::LanFactory<F::Node> + Send + Sync + 'static,
        A: crate::node::api::ApiServer<F::Node> + Send + Sync + 'static,
        K: crate::node::api::CastFactory<F::Node> + Send + Sync + 'static,
        F::Node: 'static,
    {
        let (commands, mut incoming) = tokio_mpsc::unbounded_channel();
        let (ingress, ingress_rx) = tokio_mpsc::unbounded_channel();
        let suspension = Suspension::spawn(forward_lifecycle(ingress.clone()))
            .map_err(|e| BackendError(e.to_string()))?;
        let parker = suspension.parker();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("peartube-backend".into())
            .spawn(move || {
                let _done = crate::app::SignalOnDrop::new(done_tx);
                let runtime = match runtime() {
                    Ok(runtime) => {
                        let _ = ready_tx.send(Ok(()));
                        runtime
                    }
                    Err(err) => {
                        let _ = ready_tx.send(Err(err.to_string()));
                        return;
                    }
                };
                let Adapters { factory, clock, lan, api, cast } = adapters;
                runtime.block_on(async move {
                    let (changes, mut change_rx) = tokio_mpsc::unbounded_channel();
                    let (events, mut event_rx) = tokio_mpsc::unbounded_channel();
                    let sink = Arc::new(Mutex::new(on_line));
                    let mut app =
                        App::new(factory, clock.clone(), lan, api, cast, events, changes, parker);
                    app.configure_node(config, true);
                    let answer_sink = Arc::clone(&sink);
                    tokio::spawn(frontdoor(
                        ingress_rx,
                        Arc::new(CastIngress::default()),
                        commands,
                        app.diagnostics_reporter(),
                        app.node_closer(),
                        move |line: String| write(&answer_sink, line),
                    ));
                    let write = |line: String| write(&sink, line);
                    let mut writes = Writes::new();
                    let (ended, _) = watch::channel(false);
                    let mut barriers = Vec::new();
                    loop {
                        while let Some(timer) = app.take_due() {
                            app.timer(timer).await;
                        }
                        write_events(&mut event_rx, &write);
                        // Release fake-clock callers only after the writes have answered and
                        // their events have drained. Keep serving lifecycle commands meanwhile.
                        if writes.is_empty() {
                            barriers.clear();
                        }
                        let deadline = app.next_deadline();
                        tokio::select! {
                            command = incoming.recv() => match command {
                                None => break,
                                Some(Command::Malformed) => app.fatal("Malformed message from app"),
                                Some(Command::AppCall { method, params, reply, intent }) => {
                                    let res = lifecycle::begin(&mut app, &method, params).await;
                                    if let Some((to, res)) = answer_or_start(&mut writes, &ended, reply, after_lan(intent, res)).await {
                                        // A call asks for its `update` before its reply.
                                        if changed(&mut change_rx) {
                                            app.changed();
                                        }
                                        write_events(&mut event_rx, &write);
                                        to.send(res, write);
                                    }
                                }
                                Some(Command::HostEvent(value)) => {
                                    app.host_event(value).await;
                                }
                                Some(Command::Suspend(linger, generation)) => {
                                    app.suspend(linger, generation).await
                                }
                                Some(Command::Resume(error)) => app.resume(error).await,
                                Some(Command::Barrier(reached)) => barriers.push(reached),
                                Some(Command::Shutdown) => {
                                    app.shutdown().await;
                                    end_calls(&mut writes, &ended, write).await;
                                    break;
                                }
                            },
                            Some(Ok((to, res))) = writes.join_next(), if !writes.is_empty() => {
                                if changed(&mut change_rx) {
                                    app.changed();
                                }
                                write_events(&mut event_rx, &write);
                                to.send(res, write);
                            }
                            () = clock.wait_until(deadline.unwrap_or(u64::MAX)), if deadline.is_some() => {},
                            Some(()) = change_rx.recv() => app.changed(),
                            Some(event) = event_rx.recv() => {
                                if let Some(line) = lifecycle::event_line(&event) {
                                    write(line);
                                }
                            }
                        }
                    }
                });
            })
            .map_err(|e| BackendError(e.to_string()))?;
        ready_rx
            .recv()
            .map_err(|e| BackendError(e.to_string()))?
            .map_err(BackendError)?;
        Ok(Self {
            ingress,
            bytes_ingress: None,
            suspension,
            thread: Mutex::new(Some(thread)),
            done: Mutex::new(Some(done_rx)),
        })
    }

    pub fn send(&self, line: &str) -> Result<(), BackendError> {
        let mut line = line.to_owned();
        if !line.ends_with('\n') {
            line.push('\n');
        }
        self.send_bytes(line.into_bytes())
    }
    pub fn send_bytes(&self, bytes: Vec<u8>) -> Result<(), BackendError> {
        if let Some(ingress) = &self.bytes_ingress {
            return push_bytes_ingress(ingress, bytes);
        }
        self.ingress
            .send(Ingress::Bytes(bytes))
            .map_err(|_| BackendError("backend is shut down".into()))
    }
    pub fn suspend(&self, linger_ms: u64) {
        self.suspension.suspend(linger_ms);
    }
    /// Returns at once: the store reopens on the suspension thread, then the loop resumes the
    /// swarm, even if the loop is blocked in a store access when the host comes back.
    pub fn resume(&self) {
        self.suspension.resume();
    }
    /// Blocks until the loop ran every line, `suspend` and `resume` and all writes answered.
    /// A write waiting for a grant can therefore hold the caller indefinitely. Hosts do not
    /// need it. A test that steps a fake clock calls it before the clock moves: the suspension
    /// thread hands a lifecycle step to the loop on its own time, and a clock step that ran
    /// first would pass the linger timer by. Never call it from the line sink: the loop answers.
    #[doc(hidden)]
    pub fn caught_up(&self) {
        self.suspension.settle();
        // The loop drops the sender when caught up, or on shutdown.
        let (reached, applied) = mpsc::sync_channel(0);
        if self.ingress.send(Ingress::Barrier(reached)).is_ok() {
            let _ = applied.recv();
        }
    }
    /// Resumes a suspended store first (as `close()` does), so a loop blocked in a store access
    /// reaches the shutdown. Bounded by [`crate::app::SHUTDOWN_TIMEOUT`] so shutdown never hangs:
    /// returns whether the backend thread ended within it.
    pub fn shutdown(&self) -> bool {
        let deadline = std::time::Instant::now() + crate::app::SHUTDOWN_TIMEOUT;
        self.suspension
            .release_with_timeout(crate::app::SHUTDOWN_TIMEOUT);
        if self.ingress.send(Ingress::Shutdown).is_err() {
            eprintln!("backend: the ingress task ended before shutdown");
        }
        if let Some(handle) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let done = self.done.lock().unwrap_or_else(|e| e.into_inner()).take();
            return crate::app::join_with_timeout(handle, done, remaining, "backend");
        }
        true
    }
}

/// One line to the host; the sink is shared by the event loop and the Bonjour bridge.
fn write(sink: &Mutex<impl Fn(String) + Send>, line: String) {
    let sink = sink.lock().unwrap_or_else(|error| error.into_inner());
    sink(line);
}

/// The adapters a native host has: the node factory, the process clock, LAN discovery, the
/// loopback API on `api_port` and the cast stack.
pub fn native_adapters(
    api_port: u16,
) -> Adapters<
    crate::node::factory::Factory,
    SystemClock,
    crate::lan::Factory,
    crate::adapters::LoopbackApi,
    crate::cast::adapters::Factory,
> {
    adapters(api_port, Arc::new(crate::lan::Factory))
}

/// [`native_adapters`] with the LAN factory the platform needs.
fn adapters<L>(
    api_port: u16,
    lan: Arc<L>,
) -> Adapters<
    crate::node::factory::Factory,
    SystemClock,
    L,
    crate::adapters::LoopbackApi,
    crate::cast::adapters::Factory,
> {
    Adapters {
        factory: Arc::new(crate::node::factory::Factory),
        clock: Arc::new(SystemClock),
        lan,
        api: Some(Arc::new(crate::adapters::LoopbackApi::new(api_port))),
        cast: Some(Arc::new(crate::cast::adapters::Factory)),
    }
}

/// Frames the host's lines ahead of the app loop. `worker.js` answers `diagnostics` outside
/// `serial`, so that request is answered here at once, even while the loop is inside a call;
/// every other line, and the steps sent after them, reach the loop in order. A shutdown also
/// starts the node's close here, so a write that waits for a grant ends and the teardown, which
/// waits for it, finishes.
async fn frontdoor<N, A>(
    mut ingress: tokio_mpsc::UnboundedReceiver<Ingress>,
    latest: Arc<CastIngress>,
    to_loop: tokio_mpsc::UnboundedSender<Command>,
    reporter: DiagnosticsReporter<N, A>,
    closer: NodeCloser<N, A>,
    answer: impl Fn(String) + Clone + Send + Sync + 'static,
) where
    N: crate::node::Node + 'static,
    A: crate::node::api::ApiServer<N> + 'static,
{
    let mut framing = Framer::new();
    let mut lines = Vec::new();
    while let Some(step) = ingress.recv().await {
        let bytes = match step {
            Ingress::Bytes(bytes) => bytes,
            Ingress::Lifecycle(step) => {
                let command = match step {
                    Lifecycle::Suspend(linger, generation) => Command::Suspend(linger, generation),
                    Lifecycle::Resume(error) => Command::Resume(error),
                };
                if to_loop.send(command).is_err() {
                    return;
                }
                continue;
            }
            // The loop has ended once its receiver is gone; there is nothing left to forward.
            Ingress::Barrier(reached) => {
                if to_loop.send(Command::Barrier(reached)).is_err() {
                    return;
                }
                continue;
            }
            Ingress::Shutdown => {
                closer.begin();
                if to_loop.send(Command::Shutdown).is_err() {
                    return;
                }
                continue;
            }
        };
        framing.push(&bytes, |line| lines.push(line.to_owned()));
        for line in lines.drain(..) {
            use crate::ipc::Incoming;
            let command = match crate::ipc::decode(&line) {
                Incoming::Malformed => Command::Malformed,
                Incoming::Event(event) => Command::HostEvent(event),
                Incoming::Request { id, method, params } => {
                    if method == "diagnostics" {
                        let reporter = reporter.clone();
                        let answer = answer.clone();
                        tokio::spawn(async move {
                            answer(crate::ipc::response(id, Ok(reporter.report().await)));
                        });
                        continue;
                    }
                    app_call(
                        &latest,
                        lifecycle::method_name(&method),
                        params,
                        Answer::Line(id),
                    )
                }
            };
            if to_loop.send(command).is_err() {
                return;
            }
        }
    }
}

/// Writes every event the app has queued, in the order it emitted them.
fn write_events(
    events: &mut tokio_mpsc::UnboundedReceiver<crate::app::AppEvent>,
    write: &impl Fn(String),
) {
    while let Ok(event) = events.try_recv() {
        if let Some(line) = lifecycle::event_line(&event) {
            write(line);
        }
    }
}

enum BytesEmitMode {
    Undecided { buffered: Vec<Value> },
    Hrpc { client: HrpcClient },
    Ndjson,
    Closed,
}

enum BytesIngress {
    Undecided {
        pending: Vec<u8>,
        hrpc_in_tx: tokio_mpsc::UnboundedSender<Bytes>,
        hrpc_client: HrpcClient,
        emit: Arc<Mutex<BytesEmitMode>>,
        sink: BytesSink,
        ingress: tokio_mpsc::UnboundedSender<Ingress>,
    },
    Hrpc {
        in_tx: tokio_mpsc::UnboundedSender<Bytes>,
    },
    Ndjson {
        ingress: tokio_mpsc::UnboundedSender<Ingress>,
    },
    Closed,
}

type BytesSink = Arc<Mutex<Box<dyn Fn(Vec<u8>) + Send>>>;

fn write_bytes_sink(sink: &BytesSink, bytes: Vec<u8>) {
    let f = sink.lock().unwrap_or_else(|e| e.into_inner());
    f(bytes);
}

fn push_bytes_ingress(ingress: &Mutex<BytesIngress>, chunk: Vec<u8>) -> Result<(), BackendError> {
    let mut guard = ingress.lock().unwrap_or_else(|e| e.into_inner());
    match &mut *guard {
        BytesIngress::Hrpc { in_tx } => in_tx
            .send(Bytes::from(chunk))
            .map_err(|_| BackendError("backend is shut down".into())),
        BytesIngress::Ndjson { ingress } => ingress
            .send(Ingress::Bytes(chunk))
            .map_err(|_| BackendError("backend is shut down".into())),
        BytesIngress::Closed => Err(BackendError("backend is shut down".into())),
        BytesIngress::Undecided { pending, .. } => {
            pending.extend_from_slice(&chunk);
            if pending.len() < 4 {
                return Ok(());
            }
            let prev = std::mem::replace(&mut *guard, BytesIngress::Closed);
            let BytesIngress::Undecided {
                pending: initial,
                hrpc_in_tx,
                hrpc_client,
                emit,
                sink,
                ingress,
            } = prev
            else {
                unreachable!();
            };
            if is_binary_rpc_header(&initial) {
                let queued = {
                    let mut mode = emit.lock().unwrap_or_else(|e| e.into_inner());
                    let buffered = match &mut *mode {
                        BytesEmitMode::Undecided { buffered } => std::mem::take(buffered),
                        BytesEmitMode::Closed => {
                            return Err(BackendError("backend is shut down".into()));
                        }
                        _ => Vec::new(),
                    };
                    *mode = BytesEmitMode::Hrpc {
                        client: hrpc_client.clone(),
                    };
                    buffered
                };
                for ev in queued {
                    emit_worker_event_value(&hrpc_client, ev);
                }
                let res = hrpc_in_tx
                    .send(Bytes::from(initial))
                    .map_err(|_| BackendError("backend is shut down".into()));
                *guard = BytesIngress::Hrpc { in_tx: hrpc_in_tx };
                res
            } else {
                let queued = {
                    let mut mode = emit.lock().unwrap_or_else(|e| e.into_inner());
                    let buffered = match &mut *mode {
                        BytesEmitMode::Undecided { buffered } => std::mem::take(buffered),
                        BytesEmitMode::Closed => {
                            return Err(BackendError("backend is shut down".into()));
                        }
                        _ => Vec::new(),
                    };
                    *mode = BytesEmitMode::Ndjson;
                    buffered
                };
                for ev in queued {
                    let mut line = ev.to_string();
                    line.push('\n');
                    write_bytes_sink(&sink, line.into_bytes());
                }
                drop(hrpc_in_tx);
                drop(hrpc_client);
                let res = ingress
                    .send(Ingress::Bytes(initial))
                    .map_err(|_| BackendError("backend is shut down".into()));
                *guard = BytesIngress::Ndjson { ingress };
                res
            }
        }
    }
}

fn emit_bytes_event(emit: &Mutex<BytesEmitMode>, sink: &BytesSink, value: Value) {
    let client = {
        let mut mode = emit.lock().unwrap_or_else(|e| e.into_inner());
        match &mut *mode {
            BytesEmitMode::Undecided { buffered } => {
                if buffered.len() < 64 {
                    buffered.push(value);
                }
                return;
            }
            BytesEmitMode::Hrpc { client } => Some(client.clone()),
            BytesEmitMode::Ndjson => None,
            BytesEmitMode::Closed => return,
        }
    };
    if let Some(client) = client {
        emit_worker_event_value(&client, value);
    } else {
        let mut line = value.to_string();
        line.push('\n');
        write_bytes_sink(sink, line.into_bytes());
    }
}

fn drain_bytes_events(
    events: &mut tokio_mpsc::UnboundedReceiver<crate::app::AppEvent>,
    emit: &Mutex<BytesEmitMode>,
    sink: &BytesSink,
) {
    while let Ok(event) = events.try_recv() {
        if let Ok(val) = serde_json::to_value(&event) {
            emit_bytes_event(emit, sink, val);
        }
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The adapters a bare `spawn` has: no node, no LAN, no API.
pub struct Unconfigured;

/// The node type of an unconfigured backend; it is never constructed.
pub enum MissingNode {}

impl crate::node::Node for MissingNode {
    type Error = std::convert::Infallible;
    type Store = ();
    type Core = ();
    type Channel = ();
    type Swarm = MissingSwarm;
    type Dht = ();
    type Connection = ();
    type ConnectionSubscription = ();
    type Lan = ();
    type BlobServer = ();
    type PutSource = MissingPutSource;
    type RechunkOptions = ();

    fn store(&self) -> &Self::Store {
        match *self {}
    }
    fn channel(&self) -> &Self::Channel {
        match *self {}
    }
    fn swarm(&self) -> &Self::Swarm {
        match *self {}
    }
    fn store_suspension(&self) -> Arc<dyn crate::node::api::StoreSuspension> {
        match *self {}
    }
    fn dht(&self) -> &Self::Dht {
        match *self {}
    }
    fn blob_server(&self) -> &Self::BlobServer {
        match *self {}
    }
    fn private_routing(&self) -> bool {
        match *self {}
    }
    fn bootstrap(&self) -> Option<Value> {
        match *self {}
    }
    fn relay_through(&self) -> Option<Value> {
        match *self {}
    }
    fn peer_key(&self) -> String {
        match *self {}
    }
    fn closing(&self) -> bool {
        match *self {}
    }
    fn peer_connections(&self) -> Vec<Self::Connection> {
        match *self {}
    }
    fn on_connection(
        &self,
        _callback: Box<dyn Fn(Self::Connection) + Send + Sync>,
    ) -> Self::ConnectionSubscription {
        match *self {}
    }
    fn onchange(&self) -> tokio::sync::watch::Receiver<u64> {
        match *self {}
    }
    async fn find_entry(&self, _key: &str) -> Result<Option<Value>, Self::Error> {
        match *self {}
    }
    async fn blob_core(&self, _key: &str) -> Result<Self::Core, Self::Error> {
        match *self {}
    }
    async fn seedable_cores(
        &self,
        _include_cached: bool,
    ) -> Result<Vec<crate::node::api::SeedableCore>, Self::Error> {
        match *self {}
    }
    async fn has_lan(&self) -> bool {
        match *self {}
    }
    async fn lan_endpoint(&self) -> Option<crate::node::api::LanEndpoint> {
        match *self {}
    }
    async fn dial_lan_peer(&self, _endpoint: crate::node::api::LanEndpoint) {
        match *self {}
    }
    async fn join_peer(&self, _key: &str, _lan_first: bool) {
        match *self {}
    }
    async fn evict_behind(
        &self,
        _blobs: &str,
        _blob: crate::node::api::Blob,
        _options: Value,
    ) -> Result<u64, Self::Error> {
        match *self {}
    }
    async fn refresh_block_count(&self, _core: &Self::Core) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn search(
        &self,
        _id: Option<&str>,
        _options: crate::node::api::SearchOptions,
    ) -> Result<Vec<crate::node::api::Entry>, Self::Error> {
        match *self {}
    }
    async fn put(
        &self,
        _meta: crate::node::api::PutMeta,
        _source: Self::PutSource,
    ) -> Result<crate::node::api::Announce, Self::Error> {
        match *self {}
    }
    async fn drop_store(&self, _name: &str) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn append(&self, _op: Value) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn publish(
        &self,
        _meta: crate::node::api::PutMeta,
        _source: Self::PutSource,
    ) -> Result<crate::node::api::Published, Self::Error> {
        match *self {}
    }
    async fn publish_channel(
        &self,
        _meta_or_op: Value,
        _source: Option<Self::PutSource>,
    ) -> Result<crate::node::api::Published, Self::Error> {
        match *self {}
    }
    async fn remove(&self, _key: &str) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn publish_source(&self, _source_key: &str, _title: &str) -> Result<Value, Self::Error> {
        match *self {}
    }
    async fn sync_local_channel(&self) -> Result<crate::node::api::SyncResult, Self::Error> {
        match *self {}
    }
    async fn rechunk_legacy_blobs(
        &self,
        _options: Self::RechunkOptions,
    ) -> Result<crate::node::api::RechunkResult, Self::Error> {
        match *self {}
    }
    async fn unpublish_source(&self, _key: &str) -> Result<Value, Self::Error> {
        match *self {}
    }
    async fn published_sources(
        &self,
    ) -> Result<Vec<crate::node::api::PublishedSource>, Self::Error> {
        match *self {}
    }
    async fn add_source(
        &self,
        _spec: crate::node::api::SourceSpec,
        _wake: bool,
    ) -> Result<crate::node::api::Source, Self::Error> {
        match *self {}
    }
    async fn remove_source(&self, _key: &str) -> Result<crate::node::api::Removed, Self::Error> {
        match *self {}
    }
    async fn list_sources(&self) -> Vec<crate::node::api::Source> {
        match *self {}
    }
    async fn focus_source(&self, _key: &str) -> Result<bool, Self::Error> {
        match *self {}
    }
    async fn set_player_active(&self, _active: bool) -> crate::node::api::OkResult {
        match *self {}
    }
    async fn active_source_count(&self) -> usize {
        match *self {}
    }
    async fn overlay_topic_count(&self) -> usize {
        match *self {}
    }
    async fn discovered_sources(
        &self,
    ) -> Result<Vec<crate::node::api::DiscoveredSource>, Self::Error> {
        match *self {}
    }
    async fn open_uri(
        &self,
        _uri: &str,
        _join_source: bool,
    ) -> Result<crate::node::api::OpenUri, Self::Error> {
        match *self {}
    }
    async fn warm(&self, _entry: &Value) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn identity(
        &self,
        _reveal_mnemonic: bool,
    ) -> Result<crate::node::api::Identity, Self::Error> {
        match *self {}
    }
    async fn grant_writer(
        &self,
        _writer: &str,
        _role: &str,
        _alias: &str,
    ) -> Result<crate::node::api::Grant, Self::Error> {
        match *self {}
    }
    async fn revoke_writer(
        &self,
        _writer: &str,
        _purge_entries: bool,
    ) -> Result<crate::node::api::Revoke, Self::Error> {
        match *self {}
    }
    async fn claim_with_seed(
        &self,
        _master_seed: &str,
        _alias: &str,
    ) -> Result<crate::node::api::Claim, Self::Error> {
        match *self {}
    }
    async fn rename_writer(
        &self,
        _writer: &str,
        _name: &str,
    ) -> Result<crate::node::api::Rename, Self::Error> {
        match *self {}
    }
    async fn claim_with_mnemonic(
        &self,
        _mnemonic: &str,
        _alias: &str,
    ) -> Result<crate::node::api::Claim, Self::Error> {
        match *self {}
    }
    async fn rotate_epoch(&self) -> Result<crate::node::api::Epoch, Self::Error> {
        match *self {}
    }
    async fn set_allowed_peers(&self, _peers: Option<Vec<String>>) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn clear_cache(
        &self,
        _key: Option<&str>,
        _keep_blobs_hex: Option<&str>,
    ) -> Result<crate::node::api::CacheCleared, Self::Error> {
        match *self {}
    }
    async fn set_cache_max_bytes(&self, _bytes: f64) -> u64 {
        match *self {}
    }
    async fn enforce_cache_ceiling(
        &self,
        _keep_hex: Option<&str>,
    ) -> Result<crate::node::api::CacheCeiling, Self::Error> {
        match *self {}
    }
    async fn gc_storage(
        &self,
        _full: bool,
        _streaming: bool,
    ) -> Result<crate::node::api::StorageGc, Self::Error> {
        match *self {}
    }
    async fn status(&self) -> crate::node::api::Status {
        match *self {}
    }
    async fn stream_url(&self, _entry: &crate::node::api::Announce) -> String {
        match *self {}
    }
    async fn http_viewing(&self) -> bool {
        match *self {}
    }
    async fn mark_bulk_peer(&self, _key: &str, _on: bool) {
        match *self {}
    }
    async fn is_source_peer(&self, _key: &str) -> bool {
        match *self {}
    }
    async fn set_lan(&self, _lan: Option<Self::Lan>) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn lan_stats(&self) -> Option<Value> {
        match *self {}
    }
    async fn close(&self) -> Result<(), Self::Error> {
        match *self {}
    }
}

pub enum MissingPutSource {}

impl crate::node::PutSource for MissingPutSource {
    type Error = std::convert::Infallible;
    async fn open(
        &mut self,
        _offset: u64,
        _meta: &mut crate::node::api::PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>>, Self::Error> {
        match *self {}
    }
    fn on_data(&mut self, _bytes: u64) {
        match *self {}
    }
    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {
        match *self {}
    }
}

/// The swarm of a backend with no node factory; it is never constructed.
pub enum MissingSwarm {}

impl crate::node::api::Swarm for MissingSwarm {
    type Error = std::convert::Infallible;
    async fn suspend(&self) -> Result<(), Self::Error> {
        match *self {}
    }
    async fn resume(&self) -> Result<(), Self::Error> {
        match *self {}
    }
    fn on_update(&self, _callback: Arc<dyn Fn() + Send + Sync>) -> Box<dyn Fn() + Send + Sync> {
        match *self {}
    }
}

impl crate::node::api::NodeFactory for Unconfigured {
    type Node = MissingNode;
    type Error = BackendError;
    async fn create(&self, _options: Value) -> Result<Arc<Self::Node>, Self::Error> {
        Err(BackendError("Native node factory is not configured".into()))
    }
}

impl<N: crate::node::Node> crate::node::api::LanFactory<N> for Unconfigured {
    type Error = BackendError;
    async fn interfaces(&self) -> Result<Vec<(String, std::net::IpAddr, bool)>, Self::Error> {
        Err(BackendError("LAN adapters are not configured".into()))
    }
    async fn create(&self, _host: std::net::Ipv4Addr, _node: &N) -> Result<N::Lan, Self::Error> {
        Err(BackendError("LAN adapters are not configured".into()))
    }
    async fn host_event(&self, _event: Value) {}
}

impl<N: crate::node::Node> crate::node::api::ApiServer<N> for Unconfigured {
    type Error = BackendError;
    async fn start(
        &self,
        _node: Arc<N>,
        _on_sources: Arc<dyn Fn(Vec<crate::node::api::Source>) + Send + Sync>,
    ) -> Result<Option<String>, Self::Error> {
        Err(BackendError("The loopback API is not configured".into()))
    }
    fn notify(&self, _event: &str) {}
    async fn close(&self) {}
}

impl<N: crate::node::Node> crate::node::api::CastFactory<N> for Unconfigured {
    async fn create(
        &self,
        _options: crate::node::api::CastOptions<N>,
    ) -> Result<Arc<dyn crate::node::api::Cast>, String> {
        Err("Cast adapters are not configured".into())
    }
    async fn peer_storage(
        &self,
        candidate: Option<&str>,
        fallback: &str,
    ) -> Result<String, String> {
        Ok(candidate.unwrap_or(fallback).to_owned())
    }
    fn open_storage(&self, _storage: &str) -> Result<(), String> {
        Ok(())
    }
    fn receiver_key_pair(&self, _storage: &str) -> Result<Option<Value>, String> {
        Ok(None)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bare_rpc::{CommandRouter, Options, Rpc};
    use bytes::Bytes;
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    use serde_json::{Value, json};
    use tokio::sync::{Notify, mpsc as tokio_mpsc};

    use super::{
        Adapters, Answer, Backend, BackendError, MissingNode, Unconfigured, Writes, answer_or_start,
    };
    use crate::app::SystemClock;
    use crate::ipc_hrpc::HrpcClient;
    use crate::ipc_schema::peartube_ipc::{ArtGetReq, ControlReq, MediaCloseReq};
    use crate::media_session::MediaSessionManager;
    use crate::peer_commands::PeerCommands;

    /// A call the loop starts has run up to its first wait before the loop goes on, as
    /// `worker.js` runs each call up to its first pending `await` before the next. Started on a
    /// worker and left there, a `vaultLock` sent just before a `start` could lock the vault after
    /// that start read it unlocked and carried its key into the node it reopened.
    #[test]
    fn a_started_call_runs_up_to_its_first_wait_before_the_loop_goes_on() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let mut writes = Writes::new();
            let (ended, _) = tokio::sync::watch::channel(false);
            let locked = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let call: crate::lifecycle::Pending = Box::pin({
                let locked = locked.clone();
                async move {
                    locked.store(true, std::sync::atomic::Ordering::Release);
                    released.await.ok();
                    Ok::<Value, String>(Value::Bool(true))
                }
            });
            let (answer, answered) = tokio::sync::oneshot::channel();
            let started = answer_or_start(
                &mut writes,
                &ended,
                Answer::Call(answer),
                crate::lifecycle::Reply::Pending(call),
            )
            .await;
            assert!(started.is_none(), "a call that waits answers as it ends");
            assert!(
                locked.load(std::sync::atomic::Ordering::Acquire),
                "the loop went on before the call ran up to its first wait"
            );
            release.send(()).ok();
            let (to, reply) = tokio::time::timeout(Duration::from_secs(5), writes.join_next())
                .await
                .expect("the call ends")
                .expect("one call")
                .expect("the call does not panic");
            to.send(reply, |_| {});
            assert_eq!(answered.await.expect("an answer"), Ok(Value::Bool(true)));
        });
    }

    /// A call that ends without waiting answers before the loop reads the next line, so two
    /// such calls sent in one write answer in request order, as `worker.js` answers a `status`
    /// and a `search` (`worker_matches_worker_js_line_for_line`). Left to end on a worker, the
    /// later one could answer first.
    #[test]
    fn a_call_that_ends_without_waiting_answers_before_the_next_line() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let mut writes = Writes::new();
            let (ended, _) = tokio::sync::watch::channel(false);
            let call: crate::lifecycle::Pending =
                Box::pin(async { Ok::<Value, String>(Value::Bool(true)) });
            let (answer, answered) = tokio::sync::oneshot::channel();
            let (to, reply) = answer_or_start(
                &mut writes,
                &ended,
                Answer::Call(answer),
                crate::lifecycle::Reply::Pending(call),
            )
            .await
            .expect("the call answers before the loop goes on");
            assert!(writes.is_empty());
            to.send(reply, |_| {});
            assert_eq!(answered.await.expect("an answer"), Ok(Value::Bool(true)));
        });
    }

    struct BlockingFactory {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl crate::node::api::NodeFactory for BlockingFactory {
        type Node = MissingNode;
        type Error = BackendError;
        async fn create(&self, _options: Value) -> Result<Arc<Self::Node>, Self::Error> {
            self.entered.notify_one();
            self.release.notified().await;
            Err(BackendError("released".into()))
        }
    }

    /// Hands each `create` options object to the test, then fails the start.
    struct RecordingFactory(tokio_mpsc::UnboundedSender<Value>);

    impl crate::node::api::NodeFactory for RecordingFactory {
        type Node = MissingNode;
        type Error = BackendError;
        async fn create(&self, options: Value) -> Result<Arc<Self::Node>, Self::Error> {
            let _ = self.0.send(options);
            Err(BackendError("recorded".into()))
        }
    }

    fn recording(
        options: tokio_mpsc::UnboundedSender<Value>,
    ) -> Adapters<RecordingFactory, SystemClock, Unconfigured, Unconfigured, Unconfigured> {
        Adapters {
            factory: Arc::new(RecordingFactory(options)),
            clock: Arc::new(SystemClock),
            lan: Arc::new(Unconfigured),
            api: None,
            cast: None,
        }
    }

    /// The node options a `start` sends to the factory of a backend made with `config`, over
    /// the line transport (`spawn_with`) and the FFI bytes transport (`spawn_with_bytes`).
    async fn started_options(config: Value) -> [Value; 2] {
        let (options_tx, mut options_rx) = tokio_mpsc::unbounded_channel();
        let lines = Backend::spawn_with(config.clone(), recording(options_tx), |_| {})
            .expect("spawn line backend");
        lines
            .send(r#"{"id":1,"method":"start","params":{}}"#)
            .expect("send start");
        let from_lines = tokio::time::timeout(UNSTUCK, options_rx.recv())
            .await
            .expect("line start reached the factory")
            .expect("options");
        lines.shutdown();

        let (options_tx, mut options_rx) = tokio_mpsc::unbounded_channel();
        let (_bonjour_tx, bonjour_rx) = tokio_mpsc::unbounded_channel();
        let (from_backend_tx, from_backend_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
        let backend = Arc::new(
            Backend::spawn_with_bytes(
                config,
                recording(options_tx),
                Arc::new(MediaSessionManager::new()),
                Arc::new(PeerCommands::new()),
                bonjour_rx,
                move |chunk| {
                    let _ = from_backend_tx.send(Bytes::from(chunk));
                },
            )
            .expect("spawn bytes backend"),
        );
        let (to_backend_tx, mut to_backend_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
        let sender = Arc::clone(&backend);
        let forward = tokio::spawn(async move {
            while let Some(bytes) = to_backend_rx.recv().await {
                let _ = sender.send_bytes(bytes.to_vec());
            }
        });
        let client = HrpcClient::new(Rpc::from_channels(
            to_backend_tx,
            from_backend_rx,
            Arc::new(CommandRouter::new()),
            Options::default(),
        ));
        let start = tokio::spawn(async move {
            let _ = client
                .control_call(&ControlReq {
                    method: "start".into(),
                    params_json: "{}".into(),
                })
                .await;
        });
        let from_bytes = tokio::time::timeout(UNSTUCK, options_rx.recv())
            .await
            .expect("bytes start reached the factory")
            .expect("options");
        start.abort();
        forward.abort();
        backend.shutdown();
        [from_lines, from_bytes]
    }

    /// app #964: a host that configures a fixture publisher (`fixture: true` and a test
    /// `bootstrap`) gets a fixture node from `start` on both transports, never a normal one.
    #[tokio::test]
    async fn a_fixture_config_reaches_the_node_on_both_transports() {
        for options in started_options(json!({ "fixture": true, "bootstrap": [] })).await {
            assert_eq!(options["fixture"], true, "{options}");
            assert_eq!(options["bootstrap"], json!([]), "{options}");
        }
        for options in started_options(json!({})).await {
            assert_eq!(options.get("fixture"), None, "{options}");
        }
    }

    #[test]
    fn engine_runtime_lifts_a_256_descriptor_limit() {
        let original = getrlimit(Resource::Nofile);
        // The limit a macOS GUI app starts with.
        setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(256),
                maximum: original.maximum,
            },
        )
        .unwrap();
        drop(super::runtime().unwrap());
        let raised = getrlimit(Resource::Nofile).current.unwrap_or(u64::MAX);
        setrlimit(Resource::Nofile, original).unwrap();
        assert!(raised > 256, "soft limit stayed at {raised}");
    }

    #[tokio::test]
    async fn hrpc_media_and_art_bypass_blocked_app_loop() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let adapters = Adapters {
            factory: Arc::new(BlockingFactory {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
            clock: Arc::new(SystemClock),
            lan: Arc::new(Unconfigured),
            api: None::<Arc<Unconfigured>>,
            cast: None::<Arc<Unconfigured>>,
        };
        let (_bonjour_tx, bonjour_rx) = tokio_mpsc::unbounded_channel();
        let (from_backend_tx, from_backend_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
        let backend = Arc::new(
            Backend::spawn_with_bytes(
                json!({}),
                adapters,
                Arc::new(MediaSessionManager::new()),
                Arc::new(PeerCommands::new()),
                bonjour_rx,
                move |chunk| {
                    let _ = from_backend_tx.send(Bytes::from(chunk));
                },
            )
            .expect("spawn bytes backend"),
        );

        let (to_backend_tx, mut to_backend_rx) = tokio_mpsc::unbounded_channel::<Bytes>();
        let sender_backend = Arc::clone(&backend);
        let forward = tokio::spawn(async move {
            while let Some(bytes) = to_backend_rx.recv().await {
                let _ = sender_backend.send_bytes(bytes.to_vec());
            }
        });

        let rpc = Rpc::from_channels(
            to_backend_tx,
            from_backend_rx,
            Arc::new(CommandRouter::new()),
            Options::default(),
        );
        let client = HrpcClient::new(rpc);

        // Hold the serial App loop inside `start` until we explicitly release it.
        let blocked_client = client.clone();
        let blocked_start = tokio::spawn(async move {
            let _ = blocked_client
                .control_call(&ControlReq {
                    method: "start".into(),
                    params_json: "{}".into(),
                })
                .await;
        });
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("App loop entered blocking start");

        // Binary HRPC frames (`mediaClose`, `artGet`) must bypass the blocked App loop immediately.
        let t0 = Instant::now();
        let close_res = tokio::time::timeout(
            Duration::from_millis(500),
            client.media_close(&MediaCloseReq { handle: 42 }),
        )
        .await
        .expect("media_close must not stall behind blocked App loop")
        .expect("media_close ok");
        assert!(!close_res.ok);

        let art_res = tokio::time::timeout(
            Duration::from_millis(500),
            client.art_get(&ArtGetReq {
                kind: "p2p".into(),
                id: "b".repeat(64),
                provider: String::new(),
            }),
        )
        .await
        .expect("art_get must not stall behind blocked App loop")
        .expect("art_get ok");
        assert!(!art_res.found);
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "HRPC calls took {:?}",
            t0.elapsed()
        );

        // app #900: worker.js answers `diagnostics` outside `serial`, so Settings > Share
        // diagnostics works while a start hangs.
        let diagnostics = tokio::time::timeout(
            UNSTUCK,
            client.control_call(&ControlReq {
                method: "diagnostics".into(),
                params_json: "{}".into(),
            }),
        )
        .await;
        assert!(
            diagnostics.is_ok(),
            "diagnostics waited behind the blocked start"
        );
        let report: Value = serde_json::from_str(
            &diagnostics
                .expect("answered")
                .expect("diagnostics ok")
                .result_json,
        )
        .expect("report json");
        assert_eq!(report["format"], 1);
        assert_eq!(report["channel"], Value::Null);

        release.notify_one();
        let _ = tokio::time::timeout(Duration::from_secs(2), blocked_start).await;
        forward.abort();
        backend.shutdown();
    }

    /// app #900 over the line protocol: a `diagnostics` request is answered while `start` holds
    /// the loop, with the report shape Android reads.
    #[tokio::test]
    async fn ndjson_diagnostics_answers_while_start_holds_the_loop() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let adapters = Adapters {
            factory: Arc::new(BlockingFactory {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
            clock: Arc::new(SystemClock),
            lan: Arc::new(Unconfigured),
            api: None::<Arc<Unconfigured>>,
            cast: None::<Arc<Unconfigured>>,
        };
        let (lines_tx, mut lines_rx) = tokio_mpsc::unbounded_channel::<String>();
        let backend = Backend::spawn_with(json!({}), adapters, move |line| {
            let _ = lines_tx.send(line);
        })
        .expect("spawn line backend");

        backend
            .send(r#"{"id":1,"method":"start","params":{}}"#)
            .expect("send start");
        tokio::time::timeout(UNSTUCK, entered.notified())
            .await
            .expect("App loop entered blocking start");
        backend
            .send(r#"{"id":2,"method":"diagnostics"}"#)
            .expect("send diagnostics");
        let reply = tokio::time::timeout(UNSTUCK, async {
            while let Some(line) = lines_rx.recv().await {
                let message: Value = serde_json::from_str(&line).expect("line json");
                if message["id"] == 2 {
                    return Some(message);
                }
            }
            None
        })
        .await;
        assert!(
            matches!(reply, Ok(Some(_))),
            "diagnostics waited behind the blocked start"
        );
        let report = reply.expect("answered").expect("a reply")["result"].take();
        assert_eq!(report["format"], 1);
        assert_eq!(report["engine"]["runtime"]["name"], "rust");
        assert_eq!(report["nodeOwner"], Value::Null);
        assert_eq!(report["suspended"], false);
        assert_eq!(report["channel"], Value::Null);
        assert_eq!(report["jobs"], json!([]));
        assert!(report["log"].is_array());

        release.notify_one();
        backend.shutdown();
    }

    /// A line backend on a real node and loopback API, with a passphrase vault set up and locked.
    struct LockedVault {
        backend: Backend,
        lines: std::sync::mpsc::Receiver<String>,
        api_url: String,
        dir: tempfile::TempDir,
    }

    impl LockedVault {
        const PASSPHRASE: &str = "backend-pass";

        fn start() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let adapters = Adapters {
                factory: Arc::new(crate::node::factory::Factory),
                clock: Arc::new(SystemClock),
                lan: Arc::new(Unconfigured),
                api: Some(Arc::new(crate::adapters::LoopbackApi::new(0))),
                cast: None::<Arc<Unconfigured>>,
            };
            let (lines_tx, lines) = std::sync::mpsc::channel::<String>();
            let backend = Backend::spawn_with(json!({}), adapters, move |line| {
                // The test stops reading once it has its answers; later lines have nowhere to go.
                drop(lines_tx.send(line));
            })
            .expect("spawn line backend");
            let mut vault = Self {
                backend,
                lines,
                api_url: String::new(),
                dir,
            };
            let start = json!({
                "id": 1,
                "method": "start",
                "params": {
                    "storageDir": vault.dir.path(),
                    "settings": { "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] },
                },
            });
            let started = vault.call(&start);
            assert!(started["error"].is_null(), "start failed: {started}");
            vault.api_url = started["result"]["apiUrl"]
                .as_str()
                .expect("the start reports the loopback API")
                .to_owned();
            let set_up = vault.call(&json!({
                "id": 2,
                "method": "vaultSetup",
                "params": {
                    "slotKind": "passphrase",
                    "slotLabel": "Test",
                    "passphrase": Self::PASSPHRASE,
                    "iterations": 10_000,
                },
            }));
            assert!(set_up["error"].is_null(), "vault setup failed: {set_up}");
            assert_eq!(
                vault.call(&json!({ "id": 3, "method": "vaultLock" }))["result"]["locked"],
                true
            );
            vault
        }

        fn reply(&self, id: u64) -> Value {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let wait = deadline.saturating_duration_since(Instant::now());
                let line = self.lines.recv_timeout(wait).expect("a reply in time");
                let message: Value = serde_json::from_str(&line).expect("line json");
                if message["id"] == id {
                    return message;
                }
            }
        }

        fn call(&self, request: &Value) -> Value {
            self.backend
                .send(&request.to_string())
                .expect("send request");
            self.reply(request["id"].as_u64().expect("request id"))
        }

        fn locked(&self, id: u64) -> Value {
            self.call(&json!({ "id": id, "method": "vaultStatus" }))["result"]["locked"].clone()
        }

        fn unlock_request(id: u64) -> Value {
            json!({
                "id": id,
                "method": "vaultUnlock",
                "params": { "passphrase": Self::PASSPHRASE },
            })
        }

        /// `POST /v1/vault/unlock` on the loopback API: the status line and the body.
        fn http_unlock(&self) -> (String, String) {
            use std::io::{Read, Write};
            let addr = self
                .api_url
                .strip_prefix("http://")
                .expect("a plain loopback URL");
            let body = json!({ "passphrase": Self::PASSPHRASE }).to_string();
            let mut stream = std::net::TcpStream::connect(addr).expect("connect to the API");
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("read timeout");
            write!(
                stream,
                "POST /v1/vault/unlock HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .expect("send the request");
            let mut response = String::new();
            stream
                .read_to_string(&mut response)
                .expect("read the response");
            let (head, body) = response.split_once("\r\n\r\n").expect("an HTTP response");
            let status = head.lines().next().unwrap_or_default().to_owned();
            (status, body.to_owned())
        }
    }

    /// A vault unlock the host sent before `suspend` reaches the loop before that suspend, so it
    /// succeeds and the suspend then locks the vault. A long batch ahead of it keeps the front
    /// door busy while the suspension thread forwards the step.
    #[test]
    fn a_vault_unlock_sent_before_suspend_is_handled_before_it() {
        const QUEUED: u64 = 20_000;
        let vault = LockedVault::start();
        let unlock_id = 10 + QUEUED;
        let mut batch = String::new();
        for id in 10..unlock_id {
            batch.push_str(&json!({ "id": id, "method": "vaultStatus" }).to_string());
            batch.push('\n');
        }
        batch.push_str(&LockedVault::unlock_request(unlock_id).to_string());
        batch.push('\n');
        vault
            .backend
            .send_bytes(batch.into_bytes())
            .expect("send batch");
        vault.backend.suspend(5_000);
        let unlocked = vault.reply(unlock_id);
        assert!(
            unlocked["error"].is_null(),
            "the unlock sent before suspend was refused: {unlocked}"
        );
        // The suspension thread hands the suspend to the loop on its own time.
        vault.backend.caught_up();
        assert_eq!(vault.locked(4), true, "the suspend did not lock the vault");
        vault.backend.resume();
        vault.backend.shutdown();
    }

    /// The loopback HTTP API stays up for the suspend's linger, and its vault unlock waits for
    /// the resume, as the host's own does.
    #[test]
    fn a_vault_unlock_over_http_waits_for_the_resume() {
        let vault = LockedVault::start();
        vault.backend.suspend(5_000);
        // The suspension thread hands the suspend to the loop on its own time: a line sent after
        // it can reach the loop first.
        vault.backend.caught_up();
        assert_eq!(vault.locked(10), true);
        let (status, body) = vault.http_unlock();
        assert!(
            !status.contains(" 200 "),
            "the HTTP unlock went through in the background: {status} {body}"
        );
        assert!(
            body.contains(crate::node::VAULT_KEYS_HELD),
            "unexpected refusal: {status} {body}"
        );
        assert_eq!(vault.locked(11), true, "the HTTP unlock opened the vault");

        vault.backend.resume();
        vault.backend.caught_up();
        assert_eq!(vault.locked(12), true);
        let (status, body) = vault.http_unlock();
        assert!(
            status.contains(" 200 "),
            "after the resume: {status} {body}"
        );
        assert_eq!(vault.locked(13), false);
        vault.backend.shutdown();
    }

    /// How long a call sent after a waiting one may take to answer: a call stuck behind the
    /// waiting one never answers, so this only has to outlast a slow runner.
    const UNSTUCK: Duration = Duration::from_secs(30);

    /// A line backend on a real node and loopback API, started on `dir` with `settings`.
    struct LineNode {
        backend: Backend,
        lines: std::sync::mpsc::Receiver<String>,
        /// Replies read while waiting for another one.
        early: std::cell::RefCell<Vec<Value>>,
    }

    impl LineNode {
        /// The backend and its `start` result.
        fn start(dir: &std::path::Path, settings: Value) -> (Self, Value) {
            let adapters = Adapters {
                factory: Arc::new(crate::node::factory::Factory),
                clock: Arc::new(SystemClock),
                lan: Arc::new(Unconfigured),
                api: Some(Arc::new(crate::adapters::LoopbackApi::new(0))),
                cast: None::<Arc<Unconfigured>>,
            };
            let (lines_tx, lines) = std::sync::mpsc::channel::<String>();
            let backend = Backend::spawn_with(json!({}), adapters, move |line| {
                // The test stops reading once it has its answers; later lines have nowhere to go.
                drop(lines_tx.send(line));
            })
            .expect("spawn line backend");
            let node = Self {
                backend,
                lines,
                early: std::cell::RefCell::default(),
            };
            let start = json!({
                "id": 1,
                "method": "start",
                "params": { "storageDir": dir, "settings": settings },
            });
            node.backend.send(&start.to_string()).expect("send start");
            let mut started = node
                .reply(1, Duration::from_secs(60))
                .expect("the start answers");
            assert!(started["error"].is_null(), "start failed: {started}");
            (node, started["result"].take())
        }

        /// The answer to request `id`, if it comes `within`.
        fn reply(&self, id: u64, within: Duration) -> Option<Value> {
            let mut early = self.early.borrow_mut();
            if let Some(at) = early.iter().position(|message| message["id"] == id) {
                return Some(early.swap_remove(at));
            }
            let deadline = Instant::now() + within;
            loop {
                let wait = deadline.saturating_duration_since(Instant::now());
                let line = self.lines.recv_timeout(wait).ok()?;
                let message: Value = serde_json::from_str(&line).expect("line json");
                if message["id"] == id {
                    return Some(message);
                }
                if !message["id"].is_null() {
                    early.push(message);
                }
            }
        }
    }

    /// A follower that can neither write nor claim the channel, with request 2 a remove that
    /// waits for a grant with no limit (app #871), and the folder the follower keeps.
    fn ungranted_remove() -> (LineNode, tempfile::TempDir) {
        ungranted(
            json!({}),
            json!({ "method": "remove", "params": { "key": "yt:ungranted01:s01e01" } }),
        )
    }

    /// A follower started with `extra` settings that can neither write nor claim the channel,
    /// with request 2 the `call` that waits for a grant with no limit (app #871), and the folder
    /// the follower keeps.
    fn ungranted(extra: Value, call: Value) -> (LineNode, tempfile::TempDir) {
        let settings = |extra: Value| {
            let mut settings = json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] });
            if let (Value::Object(settings), Value::Object(extra)) = (&mut settings, extra) {
                settings.extend(extra);
            }
            settings
        };
        let owner_dir = tempfile::tempdir().expect("tempdir");
        let (owner, started) = LineNode::start(owner_dir.path(), settings(json!({})));
        let channel = started["channel"]
            .as_str()
            .expect("the owner's channel")
            .to_owned();
        owner.backend.shutdown();

        let dir = tempfile::tempdir().expect("tempdir");
        let mut follower_settings = settings(extra);
        follower_settings["tracker"] = json!(channel);
        let (follower, started) = LineNode::start(dir.path(), follower_settings);
        assert_eq!(
            started["writable"], false,
            "the follower must not be a writer"
        );
        let mut call = call;
        call["id"] = json!(2);
        follower
            .backend
            .send(&call.to_string())
            .expect("send the call");
        assert!(
            follower.reply(2, Duration::from_secs(2)).is_none(),
            "an unadmitted {} must wait for a grant",
            call["method"]
        );
        (follower, dir)
    }

    /// `node-methods.js` runs `rotateEpoch` outside `serial`, and its append holds no lock that
    /// a vault call needs: while the epoch write waits for a grant, the suspend and the vault
    /// call after it go on, and shutdown ends the write.
    #[test]
    fn a_suspend_goes_on_while_an_epoch_rotation_waits_for_a_grant() {
        let (follower, _dir) = ungranted(
            json!({ "masterSeed": "44".repeat(32) }),
            json!({ "method": "rotateEpoch" }),
        );
        follower.backend.suspend(0);
        let status = json!({ "id": 3, "method": "vaultStatus" });
        follower
            .backend
            .send(&status.to_string())
            .expect("send vaultStatus");
        assert!(
            follower.reply(3, UNSTUCK).is_some(),
            "the suspend and the vault call after it waited behind the epoch rotation"
        );
        assert!(
            follower.reply(2, Duration::ZERO).is_none(),
            "the waiting call answered before the call sent after it"
        );
        follower.backend.resume();
        assert!(
            follower.backend.shutdown(),
            "shutdown timed out behind the epoch rotation"
        );
        let rotated = follower
            .reply(2, Duration::from_secs(1))
            .expect("the shutdown answers the epoch rotation");
        assert!(
            rotated["error"]
                .to_string()
                .contains("Node closed before the write was durable"),
            "the epoch rotation must end with the close: {rotated}"
        );
    }

    /// `node-methods.js` runs `claimDevice` outside `serial`, and `finalizeClaim` holds no lock
    /// across its append: while the claim of a follower restoring its channel's seed waits for an
    /// owner record no peer serves, the suspend and the vault call after it go on, and shutdown
    /// ends the claim.
    #[test]
    fn a_suspend_goes_on_while_a_device_claim_waits_for_the_owner_record() {
        let seed = "77".repeat(32);
        let channel = crate::mnemonic::derive_identity_from_seed_hex(&seed)
            .expect("the seed's identity")
            .channel_key;
        let dir = tempfile::tempdir().expect("tempdir");
        let (follower, started) = LineNode::start(
            dir.path(),
            json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"], "tracker": channel }),
        );
        assert_eq!(
            started["writable"], false,
            "the follower must not be a writer"
        );
        let claim = json!({ "id": 2, "method": "claimDevice", "params": { "masterSeed": seed } });
        follower
            .backend
            .send(&claim.to_string())
            .expect("send the claim");
        assert!(
            follower.reply(2, Duration::from_secs(2)).is_none(),
            "a claim with no owner record must wait for it"
        );
        follower.backend.suspend(0);
        let status = json!({ "id": 3, "method": "vaultStatus" });
        follower
            .backend
            .send(&status.to_string())
            .expect("send vaultStatus");
        assert!(
            follower.reply(3, UNSTUCK).is_some(),
            "the suspend and the vault call after it waited behind the device claim"
        );
        assert!(
            follower.reply(2, Duration::ZERO).is_none(),
            "the waiting call answered before the call sent after it"
        );
        follower.backend.resume();
        assert!(
            follower.backend.shutdown(),
            "shutdown timed out behind the device claim"
        );
        let claimed = follower
            .reply(2, Duration::from_secs(1))
            .expect("the shutdown answers the device claim");
        assert!(
            claimed["error"]
                .to_string()
                .contains("Node closed before the write was durable"),
            "the device claim must end with the close: {claimed}"
        );
    }

    /// `node-methods.js` runs `pairJoin` outside `serial`, like every call but `init`, `start`
    /// and `receiverStart`: while a join looks for an inviter no peer serves, the suspend and the
    /// vault call after it go on, and shutdown answers the join.
    #[test]
    fn a_suspend_goes_on_while_a_pairing_join_looks_for_its_inviter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (node, _) = LineNode::start(
            dir.path(),
            json!({ "lanDiscovery": false, "bootstrap": ["127.0.0.1:9"] }),
        );
        let invite = crate::pairing::create_pair_invite(None, None, &"ab".repeat(32), "", 0);
        let join = json!({ "id": 2, "method": "pairJoin", "params": { "uri": invite.uri } });
        node.backend.send(&join.to_string()).expect("send the join");
        assert!(
            node.reply(2, Duration::from_secs(2)).is_none(),
            "a join with no inviter must look for one"
        );
        node.backend.suspend(0);
        let status = json!({ "id": 3, "method": "vaultStatus" });
        node.backend
            .send(&status.to_string())
            .expect("send vaultStatus");
        assert!(
            node.reply(3, UNSTUCK).is_some(),
            "the suspend and the vault call after it waited behind the pairing join"
        );
        assert!(
            node.reply(2, Duration::ZERO).is_none(),
            "the waiting call answered before the call sent after it"
        );
        node.backend.resume();
        assert!(
            node.backend.shutdown(),
            "shutdown timed out behind the pairing join"
        );
        let joined = node
            .reply(2, Duration::from_secs(1))
            .expect("the shutdown answers the pairing join");
        assert!(
            !joined["error"].is_null(),
            "a join with no inviter cannot succeed: {joined}"
        );
    }

    /// `worker.js` runs the remove outside `serial`, so its teardown never waits behind it and
    /// the close it starts ends the write: the host's shutdown must stop the backend well inside
    /// its budget and answer the remove.
    #[test]
    fn shutdown_ends_a_remove_that_waits_for_a_grant() {
        let (follower, _dir) = ungranted_remove();
        assert!(
            follower.backend.shutdown(),
            "shutdown timed out behind the remove"
        );
        let removed = follower
            .reply(2, Duration::from_secs(1))
            .expect("the shutdown answers the remove");
        assert!(
            removed["error"]
                .to_string()
                .contains("Node closed before the write was durable"),
            "the remove must end with the close: {removed}"
        );
    }

    /// `worker.js` runs the remove outside `serial`, and suspend (`lifecycle.js`) leaves a waiting
    /// write alone: the suspend and the calls after it go on, and the write still waits.
    #[test]
    fn a_suspend_goes_on_while_a_remove_waits_for_a_grant() {
        let (follower, _dir) = ungranted_remove();
        follower.backend.suspend(0);
        let status = json!({ "id": 3, "method": "vaultStatus" });
        follower
            .backend
            .send(&status.to_string())
            .expect("send vaultStatus");
        // The loop answers this line only once it has handled the suspend sent before it.
        assert!(
            follower.reply(3, UNSTUCK).is_some(),
            "the suspend and the call after it waited behind the remove"
        );
        follower.backend.resume();
        assert!(
            follower.reply(2, Duration::from_secs(1)).is_none(),
            "the suspend ended the remove"
        );
        follower.backend.shutdown();
    }
}
