//! Thread-owned runtime and host-facing transport.

use std::sync::Arc;
use std::{
    fmt,
    sync::{Mutex, mpsc},
    thread::{self, JoinHandle},
};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::{mpsc as tokio_mpsc, oneshot};

use crate::app::{App, SystemClock};
use crate::hrpc_server::{
    WorkerHrpcHandler, attach_hrpc, emit_worker_event_value, is_binary_rpc_header,
};
use crate::ipc::Framer;
use crate::ipc_hrpc::HrpcClient;
use crate::lifecycle;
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

enum Command {
    Input(String),
    Bytes(Vec<u8>),
    AppCall {
        method: String,
        params: Value,
        reply: oneshot::Sender<Result<Value, String>>,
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
    commands: tokio_mpsc::UnboundedSender<Command>,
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
        let stream_server = config
            .get("streamServer")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let (commands, mut incoming) = tokio_mpsc::unbounded_channel();
        let suspension = Suspension::spawn({
            let commands = commands.clone();
            move |step| {
                let _ = commands.send(match step {
                    Lifecycle::Suspend(linger, generation) => Command::Suspend(linger, generation),
                    Lifecycle::Resume(error) => Command::Resume(error),
                });
            }
        })
        .map_err(|e| BackendError(e.to_string()))?;
        let parker = suspension.parker();
        let loop_commands = commands.clone();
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
                    let call_tx = loop_commands.clone();
                    let app_call = Arc::new(move |method: String, params: Value| {
                        let tx = call_tx.clone();
                        Box::pin(async move {
                            let (reply_tx, reply_rx) = oneshot::channel();
                            tx.send(Command::AppCall {
                                method,
                                params,
                                reply: reply_tx,
                            })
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
                        commands: loop_commands.clone(),
                    }));
                    let _ = ready_tx.send(Ok(Arc::clone(&ingress)));

                    let mut app =
                        App::new(factory, clock.clone(), lan, api, cast, events, changes, parker);
                    app.set_stream_server(stream_server);
                    let mut framing = Framer::new();
                    let mut lines: Vec<String> = Vec::new();

                    loop {
                        while let Some(timer) = app.take_due() {
                            app.timer(timer).await;
                        }
                        drain_bytes_events(&mut event_rx, &emit, &sink);
                        let deadline = app.next_deadline();
                        tokio::select! {
                            command = incoming.recv() => match command {
                                None => break,
                                Some(Command::Input(text)) => {
                                    handle_ndjson_bytes(
                                        text.as_bytes(),
                                        &mut framing,
                                        &mut app,
                                        &mut event_rx,
                                        &mut lines,
                                        &emit,
                                        &sink,
                                    ).await;
                                }
                                Some(Command::Bytes(bytes)) => {
                                    handle_ndjson_bytes(
                                        &bytes,
                                        &mut framing,
                                        &mut app,
                                        &mut event_rx,
                                        &mut lines,
                                        &emit,
                                        &sink,
                                    ).await;
                                }
                                Some(Command::AppCall { method, params, reply }) => {
                                    let res = lifecycle::call(&mut app, &method, params).await;
                                    drain_bytes_events(&mut event_rx, &emit, &sink);
                                    let _ = reply.send(res);
                                }
                                Some(Command::HostEvent(value)) => {
                                    app.host_event(value).await;
                                }
                                Some(Command::Suspend(linger, generation)) => {
                                    app.suspend(linger, generation).await
                                }
                                Some(Command::Resume(error)) => app.resume(error).await,
                                Some(Command::Barrier(reached)) => {
                                    let _ = reached.send(());
                                }
                                Some(Command::Shutdown) => {
                                    media.abort_all(None, None);
                                    peer.set_api(None);
                                    *ingress.lock().unwrap_or_else(|e| e.into_inner()) =
                                        BytesIngress::Closed;
                                    *emit.lock().unwrap_or_else(|e| e.into_inner()) =
                                        BytesEmitMode::Closed;
                                    app.shutdown().await;
                                    break;
                                }
                            },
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
        let ingress = ready_rx
            .recv()
            .map_err(|e| BackendError(e.to_string()))?
            .map_err(BackendError)?;
        Ok(Self {
            commands,
            bytes_ingress: Some(ingress),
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
        let stream_server = config
            .get("streamServer")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let (commands, mut incoming) = tokio_mpsc::unbounded_channel();
        let suspension = Suspension::spawn({
            let commands = commands.clone();
            move |step| {
                let _ = commands.send(match step {
                    Lifecycle::Suspend(linger, generation) => Command::Suspend(linger, generation),
                    Lifecycle::Resume(error) => Command::Resume(error),
                });
            }
        })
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
                    let sink = Mutex::new(on_line);
                    let write = |line: String| {
                        let sink = sink.lock().unwrap_or_else(|error| error.into_inner());
                        sink(line);
                    };
                    let mut app =
                        App::new(factory, clock.clone(), lan, api, cast, events, changes, parker);
                    app.set_stream_server(stream_server);
                    let mut framing = Framer::new();
                    let mut lines: Vec<String> = Vec::new();
                    loop {
                        while let Some(timer) = app.take_due() {
                            app.timer(timer).await;
                        }
                        write_events(&mut event_rx, &write);
                        let deadline = app.next_deadline();
                        tokio::select! {
                            command = incoming.recv() => match command {
                                None => break,
                                Some(Command::Input(text)) => {
                                    lines.clear();
                                    framing.push(text.as_bytes(), |line| lines.push(line.to_owned()));
                                    for line in lines.drain(..) {
                                        let response = lifecycle::input(&mut app, &line).await;
                                        write_events(&mut event_rx, &write);
                                        if let Some(response) = response {
                                            write(response);
                                        }
                                    }
                                }
                                Some(Command::Bytes(bytes)) => {
                                    lines.clear();
                                    framing.push(&bytes, |line| lines.push(line.to_owned()));
                                    for line in lines.drain(..) {
                                        let response = lifecycle::input(&mut app, &line).await;
                                        write_events(&mut event_rx, &write);
                                        if let Some(response) = response {
                                            write(response);
                                        }
                                    }
                                }
                                Some(Command::AppCall { method, params, reply }) => {
                                    let res = lifecycle::call(&mut app, &method, params).await;
                                    write_events(&mut event_rx, &write);
                                    let _ = reply.send(res);
                                }
                                Some(Command::HostEvent(value)) => {
                                    app.host_event(value).await;
                                }
                                Some(Command::Suspend(linger, generation)) => {
                                    app.suspend(linger, generation).await
                                }
                                Some(Command::Resume(error)) => app.resume(error).await,
                                Some(Command::Barrier(reached)) => {
                                    let _ = reached.send(());
                                }
                                Some(Command::Shutdown) => {
                                    app.shutdown().await;
                                    break;
                                }
                            },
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
            commands,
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
        if let Some(ingress) = &self.bytes_ingress {
            return push_bytes_ingress(ingress, line.into_bytes());
        }
        self.commands
            .send(Command::Input(line))
            .map_err(|_| BackendError("backend is shut down".into()))
    }
    pub fn send_bytes(&self, bytes: Vec<u8>) -> Result<(), BackendError> {
        if let Some(ingress) = &self.bytes_ingress {
            return push_bytes_ingress(ingress, bytes);
        }
        self.commands
            .send(Command::Bytes(bytes))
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
    /// Blocks until the loop ran every line, `suspend` and `resume` sent so far. Hosts do not
    /// need it. A test that steps a fake clock calls it before the clock moves: the suspension
    /// thread hands a lifecycle step to the loop on its own time, and a clock step that ran
    /// first would pass the linger timer by. Never call it from the line sink: the loop answers.
    #[doc(hidden)]
    pub fn caught_up(&self) {
        self.suspension.settle();
        let (reached, applied) = mpsc::sync_channel(1);
        if self.commands.send(Command::Barrier(reached)).is_ok() {
            let _ = applied.recv();
        }
    }
    /// Resumes a suspended store first (as `close()` does), so a loop blocked in a store access
    /// reaches the shutdown. Bounded by [`crate::app::SHUTDOWN_TIMEOUT`] so shutdown never hangs.
    pub fn shutdown(&self) {
        let deadline = std::time::Instant::now() + crate::app::SHUTDOWN_TIMEOUT;
        self.suspension
            .release_with_timeout(crate::app::SHUTDOWN_TIMEOUT);
        let _ = self.commands.send(Command::Shutdown);
        if let Some(handle) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let done = self.done.lock().unwrap_or_else(|e| e.into_inner()).take();
            crate::app::join_with_timeout(handle, done, remaining, "backend");
        }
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
        commands: tokio_mpsc::UnboundedSender<Command>,
    },
    Hrpc {
        in_tx: tokio_mpsc::UnboundedSender<Bytes>,
    },
    Ndjson {
        commands: tokio_mpsc::UnboundedSender<Command>,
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
        BytesIngress::Ndjson { commands } => commands
            .send(Command::Bytes(chunk))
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
                commands,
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
                let res = commands
                    .send(Command::Bytes(initial))
                    .map_err(|_| BackendError("backend is shut down".into()));
                *guard = BytesIngress::Ndjson { commands };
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

async fn handle_ndjson_bytes<N, F, C, L, A, K>(
    chunk: &[u8],
    framing: &mut Framer,
    app: &mut App<N, F, C, L, A, K>,
    event_rx: &mut tokio_mpsc::UnboundedReceiver<crate::app::AppEvent>,
    lines: &mut Vec<String>,
    emit: &Mutex<BytesEmitMode>,
    sink: &BytesSink,
) where
    N: crate::node::Node + 'static,
    F: crate::node::api::NodeFactory<Node = N> + 'static,
    C: crate::node::api::Clock + 'static,
    L: crate::node::api::LanFactory<N> + 'static,
    A: crate::node::api::ApiServer<N> + 'static,
    K: crate::node::api::CastFactory<N> + 'static,
{
    lines.clear();
    framing.push(chunk, |line| lines.push(line.to_owned()));
    for line in lines.drain(..) {
        let response = lifecycle::input(app, &line).await;
        drain_bytes_events(event_rx, emit, sink);
        if let Some(response) = response {
            write_bytes_sink(sink, response.into_bytes());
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
    async fn peer_storage(&self, candidate: Option<&str>, fallback: &str) -> String {
        candidate.unwrap_or(fallback).to_owned()
    }
    fn reclaim(&self, _storage: &str) {}
    fn receiver_key_pair(&self, _storage: &str) -> Option<Value> {
        None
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

    use super::{Adapters, Backend, BackendError, MissingNode, Unconfigured};
    use crate::app::SystemClock;
    use crate::ipc_hrpc::HrpcClient;
    use crate::ipc_schema::peartube_ipc::{ArtGetReq, ControlReq, MediaCloseReq};
    use crate::media_session::MediaSessionManager;
    use crate::peer_commands::PeerCommands;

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

        release.notify_one();
        let _ = tokio::time::timeout(Duration::from_secs(2), blocked_start).await;
        forward.abort();
        backend.shutdown();
    }
}
