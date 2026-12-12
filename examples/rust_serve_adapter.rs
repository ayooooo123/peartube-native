//! `rust_serve_adapter <config.json>`: serve the uncached P2P fixture to an external verifier.
//! Emit one JSON line at readiness, per `stats` line on stdin, and at EOF or shutdown.
use byte_stream::server::{BlobServer, Resolved, ServerOptions};
use futures_util::future::BoxFuture;
use hyperblobs::BlobId;
use peartube_native::lan::{Adapter, HostAdapter, LanDiscovery, SelfAddressAdapter};
use peartube_native::node::{
    Node,
    api::{Announce, LanEndpoint},
    blobs::BlobStreams,
    core::{CoreNode, create_node},
    meta_helpers::parse_hex32,
    network::{LanBinding, LanConnection, WireBytes},
    sources::key_hex,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::net::Ipv4Addr;
use std::process::{self, ExitCode};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::{sleep, timeout};

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Config {
    host: Option<Ipv4Addr>,
    worklet: Option<bool>,
    #[serde(default)]
    peers: Vec<LanEndpoint>,
    #[serde(default)]
    skip_connect: bool,
    connect_timeout_ms: Option<u64>,
    entry: Announce,
}

// The node reports lifetime RX across all peers. Keep each live LAN wire's own counter too.
struct BenchLan {
    lan: Arc<LanDiscovery>,
    wires: Arc<HashMap<String, Mutex<Option<WireBytes>>>>,
}

impl LanBinding for BenchLan {
    fn on_connection(
        &self,
        accept: Arc<dyn Fn(LanConnection) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        let wires = self.wires.clone();
        self.lan.on_connection(Arc::new(move |conn| {
            let key = conn.remote_public_key.as_ref().map(key_hex);
            let Some(slot) = key.as_ref().and_then(|key| wires.get(key)) else {
                (conn.close)();
                return;
            };
            *slot.lock().expect("LAN counter lock") = Some(conn.bytes.clone());
            accept(conn);
        }))
    }

    fn on_peer_topic(
        &self,
        callback: Arc<dyn Fn(protomux::Mux, [u8; 32]) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        self.lan.on_peer_topic(callback)
    }

    fn join(&self, topic: [u8; 32]) {
        self.lan.join(topic);
    }
    fn leave(&self, topic: [u8; 32]) {
        self.lan.leave(topic);
    }
    fn destroy(&self) -> BoxFuture<'_, ()> {
        self.lan.destroy()
    }
    fn host(&self) -> Option<String> {
        self.lan.host()
    }
    fn port(&self) -> Option<u16> {
        self.lan.port()
    }
    fn stats(&self) -> Option<Value> {
        self.lan.stats()
    }
    fn dial_direct(&self, public_key: &str, host: &str, port: u16) {
        self.lan.dial_direct(public_key, host, port);
    }
}

async fn connect(node: &CoreNode, config: &Config) -> Result<Arc<BenchLan>> {
    // Only explicit dials, never ambient mDNS peers.
    let adapter = SelfAddressAdapter::with_adapter(
        Adapter::Host(Arc::new(HostAdapter::new(|_| {}))),
        config.host.unwrap_or(Ipv4Addr::LOCALHOST),
    );
    let net = node.net();
    let lan = Arc::new(BenchLan {
        lan: LanDiscovery::open_with_adapter(adapter, net.key_pair().clone()).await?,
        wires: Arc::new(
            config
                .peers
                .iter()
                .map(|p| (p.public_key.to_ascii_lowercase(), Mutex::new(None)))
                .collect(),
        ),
    });
    net.set_lan(Some(lan.clone())).await?;
    if !config.skip_connect {
        for peer in &config.peers {
            net.dial_lan_peer(peer);
        }
        let ms = config
            .connect_timeout_ms
            .filter(|&n| n > 0)
            .unwrap_or(30_000);
        timeout(Duration::from_millis(ms), async {
            while net.lan_connection_count() < config.peers.len() as u64 {
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| format!("LAN peer connect timeout after {ms}ms"))?;
    }
    Ok(lan)
}

// CoreNode exposes only the bound address. Own the same Range server here to read its live
// stream count, and register it with the node for cache protection and cancellation.
struct Streams(BlobServer);

impl BlobStreams for Streams {
    fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        self.0.streaming_keys()
    }
    fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        self.0.stream_progress()
    }
    fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        self.0.abort_streams(only, except);
    }
    fn link(&self, key: &[u8; 32], blob: &BlobId, mime: &str) -> String {
        self.0.link(key, blob, mime)
    }
}

async fn bind(node: &Arc<CoreNode>) -> io::Result<BlobServer> {
    let opts = ServerOptions {
        token: None,
        window_bytes: node.media_window_bytes(),
        ..ServerOptions::default()
    };
    let weak = Arc::downgrade(node);
    BlobServer::bind(
        (Ipv4Addr::LOCALHOST, 0).into(),
        opts,
        Arc::new(move |key| {
            let node = weak.upgrade();
            Box::pin(async move {
                let session = node?.resolve_media_session(key).await?;
                Some(Resolved { session })
            })
        }),
    )
    .await
}

async fn emit(
    node: &CoreNode,
    server: &BlobServer,
    lan: &BenchLan,
    mut event: Value,
) -> Result<()> {
    let status = node.status().await;
    if event["event"] == "ready" {
        if status.cached_bytes != 0 {
            let bytes = status.cached_bytes;
            return Err(format!("receiver must start uncached, got cachedBytes={bytes}").into());
        }
    } else {
        let mut peers = Vec::new();
        for conn in node.peer_connections() {
            let key = conn.remote_public_key();
            let rx = lan.wires.get(&key).and_then(|slot| {
                slot.lock()
                    .expect("LAN counter lock")
                    .as_ref()
                    .map(WireBytes::rx)
            });
            peers.push(json!({
                "key": key, "connected": !conn.destroyed(),
                "host": conn.remote_addr().map(|addr| addr.ip()), "rxBytes": rx,
                "rtt": conn.mux().udx_rtt(), "retransmits": null,
            }));
        }
        event["peers"] = Value::Array(peers);
    }
    if event["event"] != "stats" {
        event["pid"] = process::id().into();
        event["runtime"] = "rust".into();
    }
    event["peer_rx_bytes"] = status.rx_bytes.into();
    event["active_streams"] = server.active_streams().into();
    event["status"] = serde_json::to_value(status)?;
    writeln!(io::stdout().lock(), "{event}")?;
    Ok(())
}

#[cfg(unix)]
async fn shutdown() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

async fn serve(node: &Arc<CoreNode>, config: &Config) -> Result<()> {
    let key = parse_hex32(&config.entry.blobs).ok_or("invalid entry.blobs")?;
    let blob = &config.entry.blob;
    let id = BlobId {
        block_offset: blob.block_offset,
        block_length: blob.block_length,
        byte_offset: blob.byte_offset,
        byte_length: blob.byte_length,
    };
    // Explicit dials have no mDNS topic exchange. The watch scope appears only at the
    // first GET, so authorize just this fixture on each allowed LAN connection.
    let replication = node.replication().clone();
    let unsubscribe = node.on_connection(Box::new(move |conn| {
        if conn.is_lan() {
            replication.allow_core_on_conn(conn.mux(), key);
        }
    }));
    let stop = shutdown();
    tokio::pin!(stop);
    let lan = tokio::select! {
        biased;
        result = &mut stop => return Ok(result?),
        result = connect(node, config) => result?,
    };
    let server = Arc::new(Streams(bind(node).await?));
    node.register_media_streams(Some(server.clone()));
    let result = async {
        let url = server.link(&key, &id, "application/octet-stream");
        let ready = json!({"event":"ready", "url":url, "storage":node.storage_dir()});
        emit(node, &server.0, &lan, ready).await?;
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            let line = tokio::select! {
                result = &mut stop => { result?; break; }
                line = lines.next_line() => line?,
            };
            let Some(line) = line else { break };
            if line.trim() == "stats" {
                emit(node, &server.0, &lan, json!({"event":"stats"})).await?;
            }
        }
        emit(node, &server.0, &lan, json!({"event":"final"})).await
    }
    .await;
    unsubscribe();
    node.register_media_streams(None);
    let streams = Arc::try_unwrap(server).map_err(|_| "Range server still in use")?;
    streams.0.close().await;
    result
}

async fn run(path: std::ffi::OsString) -> Result<()> {
    let config: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    let storage = tempfile::Builder::new()
        .prefix("pt-bench-serve-")
        .tempdir()?;
    let node = create_node(json!({
        "storage": storage.path(), "bootstrap": ["127.0.0.1:9"], "streamServer": false,
        "worklet": config.worklet.unwrap_or(true),
        "allowedPeers": config.peers.iter().map(|p| &p.public_key).collect::<Vec<_>>(),
    }))
    .await?;
    let result = serve(&node, &config).await;
    timeout(Duration::from_secs(10), node.close()).await??;
    storage.close()?;
    result
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        eprintln!("usage: rust_serve_adapter <config.json>");
        return ExitCode::from(2);
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build();
    let result = runtime.map_err(Into::into).and_then(|runtime| {
        let result = runtime.block_on(run(path));
        // A pending Tokio stdin read cannot be cancelled on SIGINT/SIGTERM.
        runtime.shutdown_timeout(Duration::from_millis(100));
        result
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rust_serve_adapter: {error}");
            ExitCode::FAILURE
        }
    }
}
