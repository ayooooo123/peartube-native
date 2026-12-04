//! Concurrent HRPC server adapter binding generated `ipc_hrpc::HrpcHandler` onto
//! `bare-rpc-rs` byte channels. Mirrors JS `worklet/hrpc-server.js`:
//! - Media open/read/close, binary art fetches, streaming `search.sources`, and
//!   all peer commands run concurrently on Tokio worker threads.
//! - Serialized `App` lifecycle calls (`start`, `status`, `search`, `vault*`,
//!   `account*`, `pair*`, `cast*`, `receiver*`) hop through `app_call`.

use std::sync::Arc;

use bare_rpc::{BoxFuture, CancelSignal, Options, OutgoingStream, RemoteError, Rpc};
use bytes::Bytes;
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::ipc_hrpc::{HrpcClient, HrpcHandler, into_router};
use crate::ipc_schema::peartube_ipc::{
    ArtGetReq, ArtGetRes, ControlReq, ControlRes, EventMsg, MediaCloseReq, MediaOpenReq,
    MediaOpenRes, MediaReadReq, OkRes,
};
use crate::media_session::MediaSessionManager;
use crate::peer_commands::PeerCommands;

/// Any valid `bare-rpc` frame is <= 16 MiB, so byte 3 of its uint32le length
/// prefix is `0x00`. Any valid NDJSON line starts with printable ASCII (`>= 0x20`).
pub fn is_binary_rpc_header(buf: &[u8]) -> bool {
    buf.len() >= 4 && buf[3] == 0
}

/// Callback dispatching serialized `App` methods onto the backend event loop.
pub type AppCallFn =
    Arc<dyn Fn(String, Value) -> BoxFuture<'static, Result<Value, String>> + Send + Sync>;

/// Callback delivering inbound host events (such as iOS Bonjour answers) to `App`.
pub type HostEventFn = Arc<dyn Fn(Value) + Send + Sync>;

/// Concrete HRPC handler bridging `bare-rpc-rs` to `MediaSessionManager`,
/// `PeerCommands`, and serialized `App` calls.
pub struct WorkerHrpcHandler {
    media: Arc<MediaSessionManager>,
    peer: Arc<PeerCommands>,
    app_call: AppCallFn,
    on_host_event: HostEventFn,
}

impl WorkerHrpcHandler {
    pub fn new(
        media: Arc<MediaSessionManager>,
        peer: Arc<PeerCommands>,
        app_call: AppCallFn,
        on_host_event: HostEventFn,
    ) -> Self {
        Self {
            media,
            peer,
            app_call,
            on_host_event,
        }
    }
}

fn parse_params_json(raw: &str) -> Result<Value, RemoteError> {
    if raw.trim().is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    serde_json::from_str::<Value>(raw)
        .map_err(|e| RemoteError::new(format!("Invalid paramsJson: {e}")))
}

impl HrpcHandler for WorkerHrpcHandler {
    fn on_media_open(
        &self,
        req: MediaOpenReq,
        _cancel: CancelSignal,
    ) -> BoxFuture<'static, Result<MediaOpenRes, RemoteError>> {
        let media = Arc::clone(&self.media);
        Box::pin(async move { media.open(req).await.map_err(RemoteError::new) })
    }

    fn on_media_read(
        &self,
        req: MediaReadReq,
        stream: OutgoingStream,
        cancel: CancelSignal,
    ) -> BoxFuture<'static, ()> {
        let media = Arc::clone(&self.media);
        Box::pin(async move {
            media.read_stream(req, stream, cancel).await;
        })
    }

    fn on_media_close(
        &self,
        req: MediaCloseReq,
        _cancel: CancelSignal,
    ) -> BoxFuture<'static, Result<OkRes, RemoteError>> {
        let media = Arc::clone(&self.media);
        Box::pin(async move {
            Ok(OkRes {
                ok: media.close(req.handle),
            })
        })
    }

    fn on_art_get(
        &self,
        req: ArtGetReq,
        _cancel: CancelSignal,
    ) -> BoxFuture<'static, Result<ArtGetRes, RemoteError>> {
        let peer = Arc::clone(&self.peer);
        Box::pin(async move { Ok(peer.get_art(req).await) })
    }

    fn on_control_call(
        &self,
        req: ControlReq,
        _cancel: CancelSignal,
    ) -> BoxFuture<'static, Result<ControlRes, RemoteError>> {
        let peer = Arc::clone(&self.peer);
        let app_call = Arc::clone(&self.app_call);
        Box::pin(async move {
            let params = parse_params_json(&req.params_json)?;
            let res = if PeerCommands::is_peer_method(&req.method) {
                peer.dispatch_control(&req.method, params).await
            } else {
                (app_call)(req.method, params).await
            };
            let value = res.map_err(RemoteError::new)?;
            Ok(ControlRes {
                result_json: value.to_string(),
            })
        })
    }

    fn on_control_stream(
        &self,
        req: ControlReq,
        stream: OutgoingStream,
        cancel: CancelSignal,
    ) -> BoxFuture<'static, ()> {
        let peer = Arc::clone(&self.peer);
        Box::pin(async move {
            let params = match parse_params_json(&req.params_json) {
                Ok(v) => v,
                Err(err) => {
                    let _ = stream.abort(err).await;
                    return;
                }
            };
            peer.dispatch_stream(&req.method, params, stream, cancel)
                .await;
        })
    }

    fn on_worker_event(&self, _req: EventMsg) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }

    fn on_host_event(&self, req: EventMsg) -> BoxFuture<'static, ()> {
        let on_host_event = Arc::clone(&self.on_host_event);
        Box::pin(async move {
            let mut map = match serde_json::from_str::<Value>(&req.payload_json) {
                Ok(Value::Object(m)) => m,
                _ => Map::new(),
            };
            map.insert("event".into(), Value::String(req.name));
            (on_host_event)(Value::Object(map));
        })
    }
}

/// Attaches a `WorkerHrpcHandler` to raw byte channels and returns an
/// [`HrpcClient`] for pushing `workerEvent` notifications back to the host.
pub fn attach_hrpc(
    out_tx: mpsc::UnboundedSender<Bytes>,
    in_rx: mpsc::UnboundedReceiver<Bytes>,
    handler: Arc<WorkerHrpcHandler>,
) -> HrpcClient {
    let router = Arc::new(into_router(handler));
    let rpc = Rpc::from_channels(out_tx, in_rx, router, Options::default());
    HrpcClient::new(rpc)
}

/// Encodes an `AppEvent` JSON object (`{ "event": "<name>", ... }`) as an HRPC `workerEvent`.
pub fn emit_worker_event_value(client: &HrpcClient, value: Value) {
    let mut map = match value {
        Value::Object(m) => m,
        _ => return,
    };
    let Some(name) = map
        .shift_remove("event")
        .and_then(|v| v.as_str().map(str::to_owned))
    else {
        return;
    };
    let _ = client.worker_event(&EventMsg {
        name,
        payload_json: Value::Object(map).to_string(),
    });
}
