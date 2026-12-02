//! Minimal CASTV2 sender over TLS (port 8009) with hand-written CastMessage protobuf wire framing.
//!
//! Wire format (matching CastV2 1.0):
//!   4-byte big-endian body length, followed by protobuf `CastMessage`:
//!   - 1 `protocol_version` (varint, 0 = CASTV2_1_0)
//!   - 2 `source_id` (string)
//!   - 3 `destination_id` (string)
//!   - 4 `namespace` (string)
//!   - 5 `payload_type` (varint, 0 = STRING, 1 = BINARY)
//!   - 6 `payload_utf8` (string)
//!   - 7 `payload_binary` (bytes)

use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::{ring, verify_tls12_signature, verify_tls13_signature};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{
    ClientConfig, DigitallySignedStruct, Error as TlsError, SignatureScheme,
};

pub const NS_CONNECTION: &str = "urn:x-cast:com.google.cast.tp.connection";
pub const NS_HEARTBEAT: &str = "urn:x-cast:com.google.cast.tp.heartbeat";
pub const NS_RECEIVER: &str = "urn:x-cast:com.google.cast.receiver";
pub const NS_MEDIA: &str = "urn:x-cast:com.google.cast.media";
pub const NS_DASHCAST: &str = "urn:x-cast:com.madmod.dashcast";
pub const NS_PROBE: &str = "urn:x-cast:com.peartube.probe";

pub const APP_BACKDROP: &str = "E8C28D3C";
pub const APP_DEFAULT_MEDIA_RECEIVER: &str = "CC1AD845";
pub const APP_DASHCAST: &str = "84912283";

pub const DEFAULT_CAST_PORT: u16 = 8009;
pub const MAX_FRAME_LEN: usize = 1 << 20;
pub const DEFAULT_SOURCE_ID: &str = "sender-peartube";
pub const RECEIVER_DESTINATION: &str = "receiver-0";

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Error returned by CastV2 wire framing or transport operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CastV2Error(pub String);

impl CastV2Error {
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl fmt::Display for CastV2Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CastV2Error {}

/// Payload of a CastV2 `CastMessage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CastPayload {
    Utf8(String),
    Binary(Vec<u8>),
}

/// Decoded CastV2 `CastMessage` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CastMessage {
    pub protocol_version: u32,
    pub source_id: String,
    pub destination_id: String,
    pub namespace: String,
    pub payload: CastPayload,
}

impl CastMessage {
    pub fn json(
        source_id: impl Into<String>,
        destination_id: impl Into<String>,
        namespace: impl Into<String>,
        payload: &Value,
    ) -> Self {
        Self {
            protocol_version: 0,
            source_id: source_id.into(),
            destination_id: destination_id.into(),
            namespace: namespace.into(),
            payload: CastPayload::Utf8(payload.to_string()),
        }
    }

    pub fn payload_json(&self) -> Option<Value> {
        match &self.payload {
            CastPayload::Utf8(s) => serde_json::from_str(s).ok(),
            CastPayload::Binary(_) => None,
        }
    }
}

// ---------------------------------------------------------------------------
// CastMessage Protobuf Wire Encoder / Decoder (no external protobuf crate)
// ---------------------------------------------------------------------------

fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn decode_varint(buf: &[u8], pos: &mut usize) -> Result<u64, CastV2Error> {
    let mut result = 0u64;
    let mut shift = 0u32;
    while *pos < buf.len() {
        let byte = buf[*pos];
        *pos += 1;
        if shift >= 64 {
            return Err(CastV2Error::new("varint overflow"));
        }
        result |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err(CastV2Error::new("truncated varint"))
}

fn encode_len_delimited(field_no: u64, bytes: &[u8], out: &mut Vec<u8>) {
    encode_varint((field_no << 3) | 2, out);
    encode_varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

/// Encode a `CastMessage` into raw protobuf bytes (without the 4-byte length prefix).
pub fn encode_cast_message(msg: &CastMessage) -> Vec<u8> {
    let mut body = Vec::with_capacity(
        msg.source_id.len() + msg.destination_id.len() + msg.namespace.len() + 64,
    );
    // Field 1: protocol_version (varint, 0 = CASTV2_1_0)
    encode_varint(1 << 3, &mut body);
    encode_varint(u64::from(msg.protocol_version), &mut body);
    // Field 2: source_id
    encode_len_delimited(2, msg.source_id.as_bytes(), &mut body);
    // Field 3: destination_id
    encode_len_delimited(3, msg.destination_id.as_bytes(), &mut body);
    // Field 4: namespace
    encode_len_delimited(4, msg.namespace.as_bytes(), &mut body);
    match &msg.payload {
        CastPayload::Utf8(text) => {
            // Field 5: payload_type = 0 (STRING)
            encode_varint(5 << 3, &mut body);
            encode_varint(0, &mut body);
            // Field 6: payload_utf8
            encode_len_delimited(6, text.as_bytes(), &mut body);
        }
        CastPayload::Binary(bytes) => {
            // Field 5: payload_type = 1 (BINARY)
            encode_varint(5 << 3, &mut body);
            encode_varint(1, &mut body);
            // Field 7: payload_binary
            encode_len_delimited(7, bytes, &mut body);
        }
    }
    body
}

/// Decode a raw protobuf `CastMessage` body (without the 4-byte length prefix).
pub fn decode_cast_message(buf: &[u8]) -> Result<CastMessage, CastV2Error> {
    let mut protocol_version = 0u32;
    let mut source_id = String::new();
    let mut destination_id = String::new();
    let mut namespace = String::new();
    let mut payload_type = 0u64;
    let mut payload_utf8: Option<String> = None;
    let mut payload_binary: Option<Vec<u8>> = None;

    let mut pos = 0usize;
    while pos < buf.len() {
        let tag = decode_varint(buf, &mut pos)?;
        let field_no = tag >> 3;
        let wire = tag & 7;
        match wire {
            0 => {
                let v = decode_varint(buf, &mut pos)?;
                match field_no {
                    1 => protocol_version = v as u32,
                    5 => payload_type = v,
                    _ => {}
                }
            }
            1 => {
                if pos + 8 > buf.len() {
                    return Err(CastV2Error::new("truncated 64-bit field"));
                }
                pos += 8;
            }
            2 => {
                let len = decode_varint(buf, &mut pos)? as usize;
                if pos.checked_add(len).is_none_or(|end| end > buf.len()) {
                    return Err(CastV2Error::new("truncated length-delimited field"));
                }
                let slice = &buf[pos..pos + len];
                pos += len;
                match field_no {
                    2 => source_id = String::from_utf8_lossy(slice).into_owned(),
                    3 => destination_id = String::from_utf8_lossy(slice).into_owned(),
                    4 => namespace = String::from_utf8_lossy(slice).into_owned(),
                    6 => payload_utf8 = Some(String::from_utf8_lossy(slice).into_owned()),
                    7 => payload_binary = Some(slice.to_vec()),
                    _ => {}
                }
            }
            5 => {
                if pos + 4 > buf.len() {
                    return Err(CastV2Error::new("truncated 32-bit field"));
                }
                pos += 4;
            }
            other => {
                return Err(CastV2Error::new(format!("unsupported wire type {other}")));
            }
        }
    }

    let payload = if payload_type == 1 {
        CastPayload::Binary(payload_binary.unwrap_or_default())
    } else if let Some(text) = payload_utf8 {
        CastPayload::Utf8(text)
    } else if let Some(bytes) = payload_binary {
        CastPayload::Binary(bytes)
    } else {
        CastPayload::Utf8(String::new())
    };

    Ok(CastMessage {
        protocol_version,
        source_id,
        destination_id,
        namespace,
        payload,
    })
}

/// Encode a `CastMessage` with its 4-byte big-endian length header.
pub fn encode_frame(msg: &CastMessage) -> Result<Vec<u8>, CastV2Error> {
    let body = encode_cast_message(msg);
    if body.len() > MAX_FRAME_LEN {
        return Err(CastV2Error::new(format!(
            "CastV2 frame length {} exceeds limit {MAX_FRAME_LEN}",
            body.len()
        )));
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Decode one 4-byte big-endian length-prefixed frame from `buf`, returning `(message, bytes_consumed)`.
pub fn decode_frame(buf: &[u8]) -> Result<(CastMessage, usize), CastV2Error> {
    if buf.len() < 4 {
        return Err(CastV2Error::new("incomplete frame header"));
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_FRAME_LEN {
        return Err(CastV2Error::new(format!(
            "CastV2 frame length {len} exceeds limit {MAX_FRAME_LEN}"
        )));
    }
    if buf.len() < 4 + len {
        return Err(CastV2Error::new("incomplete frame body"));
    }
    let msg = decode_cast_message(&buf[4..4 + len])?;
    Ok((msg, 4 + len))
}

// ---------------------------------------------------------------------------
// LAN Chromecast Self-Signed TLS Verifier (matches rejectUnauthorized: false)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct CastLanCertVerifier;

impl ServerCertVerifier for CastLanCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        // Chromecast devices present a certificate chained to Google's Cast device CA,
        // which is not in public web PKI trust stores. On LAN port 8009, accept the peer cert.
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

static CAST_TLS_CONFIG: LazyLock<Arc<ClientConfig>> = LazyLock::new(|| {
    let provider = Arc::new(ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring TLS protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(CastLanCertVerifier))
        .with_no_client_auth();
    Arc::new(config)
});

// ---------------------------------------------------------------------------
// Tracked Media & Receiver Status Snapshot
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaStatusSnapshot {
    pub media_session_id: Option<u64>,
    pub player_state: String,
    pub current_time: f64,
    pub duration: Option<f64>,
    pub idle_reason: Option<String>,
    pub volume: Option<f64>,
    pub muted: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct RunningApp {
    pub app_id: String,
    pub display_name: String,
    pub session_id: String,
    pub transport_id: String,
    pub is_idle_screen: bool,
    pub namespaces: Vec<String>,
}

fn parse_running_apps(receiver_status: &Value) -> Vec<RunningApp> {
    let apps = receiver_status
        .pointer("/status/applications")
        .or_else(|| receiver_status.get("applications"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    apps.iter()
        .filter_map(|app| {
            let app_id = app.get("appId").and_then(Value::as_str)?.to_owned();
            let display_name = app
                .get("displayName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let session_id = app
                .get("sessionId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let transport_id = app
                .get("transportId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let is_idle_screen = app
                .get("isIdleScreen")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let namespaces = app
                .get("namespaces")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
                        .filter_map(|n| n.get("name").and_then(Value::as_str).map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            Some(RunningApp {
                app_id,
                display_name,
                session_id,
                transport_id,
                is_idle_screen,
                namespaces,
            })
        })
        .collect()
}

fn update_status_from_message(state: &Mutex<MediaStatusSnapshot>, msg: &CastMessage) {
    let Some(payload) = msg.payload_json() else {
        return;
    };
    if msg.namespace == NS_MEDIA
        && payload.get("type").and_then(Value::as_str) == Some("MEDIA_STATUS")
    {
        if let Some(first) = payload
            .get("status")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
        {
            let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = first.get("mediaSessionId").and_then(Value::as_u64) {
                guard.media_session_id = Some(id);
            }
            if let Some(ps) = first.get("playerState").and_then(Value::as_str) {
                guard.player_state = ps.to_owned();
            }
            if let Some(ct) = first.get("currentTime").and_then(Value::as_f64) {
                guard.current_time = ct;
            }
            if let Some(dur) = first.pointer("/media/duration").and_then(Value::as_f64) {
                guard.duration = Some(dur);
            }
            if let Some(reason) = first.get("idleReason").and_then(Value::as_str) {
                guard.idle_reason = Some(reason.to_owned());
            }
            if let Some(level) = first.pointer("/volume/level").and_then(Value::as_f64) {
                guard.volume = Some(level);
            }
            if let Some(muted) = first.pointer("/volume/muted").and_then(Value::as_bool) {
                guard.muted = Some(muted);
            }
        }
    } else if msg.namespace == NS_RECEIVER
        && payload.get("type").and_then(Value::as_str) == Some("RECEIVER_STATUS")
    {
        let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(level) = payload
            .pointer("/status/volume/level")
            .and_then(Value::as_f64)
        {
            guard.volume = Some(level);
        }
        if let Some(muted) = payload
            .pointer("/status/volume/muted")
            .and_then(Value::as_bool)
        {
            guard.muted = Some(muted);
        }
    } else if msg.namespace == NS_PROBE
        && payload.get("type").and_then(Value::as_str) == Some("stats")
        && let Some(stats) = payload.get("stats")
    {
        let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = stats.get("mediaSessionId").and_then(Value::as_u64) {
            guard.media_session_id = Some(id);
        }
        if let Some(ps) = stats.get("playerState").and_then(Value::as_str) {
            guard.player_state = ps.to_owned();
        }
        if let Some(ct) = stats.get("currentTime").and_then(Value::as_f64) {
            guard.current_time = ct;
        }
        if let Some(dur) = stats.get("duration").and_then(Value::as_f64) {
            guard.duration = Some(dur);
        }
    }
}

// ---------------------------------------------------------------------------
// CastV2Client
// ---------------------------------------------------------------------------

type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>;

/// Live CastV2 client connection managing framing, heartbeat, request/reply, and media status.
pub struct CastV2Client {
    source_id: String,
    request_seq: AtomicU64,
    write_tx: mpsc::UnboundedSender<Vec<u8>>,
    pending: PendingMap,
    events: broadcast::Sender<CastMessage>,
    media_status: Arc<Mutex<MediaStatusSnapshot>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl CastV2Client {
    /// Open a TLS connection to a Chromecast on `host:port` (typically port 8009).
    pub async fn connect(
        host: &str,
        port: u16,
        timeout: Option<Duration>,
    ) -> Result<Self, CastV2Error> {
        let deadline = timeout.unwrap_or(DEFAULT_CONNECT_TIMEOUT);
        let addr = format!("{host}:{port}");
        let tcp = tokio::time::timeout(deadline, TcpStream::connect(&addr))
            .await
            .map_err(|_| CastV2Error::new(format!("TCP connect timeout to {addr}")))?
            .map_err(|e| CastV2Error::new(format!("TCP connect to {addr} failed: {e}")))?;
        let _ = tcp.set_nodelay(true);

        let server_name = if let Ok(ip) = host.parse::<IpAddr>() {
            ServerName::from(ip)
        } else {
            ServerName::try_from(host.to_owned())
                .unwrap_or_else(|_| ServerName::try_from("chromecast.local").expect("valid DNS"))
        };
        let connector = TlsConnector::from(Arc::clone(&CAST_TLS_CONFIG));
        let tls = tokio::time::timeout(deadline, connector.connect(server_name, tcp))
            .await
            .map_err(|_| CastV2Error::new(format!("TLS handshake timeout to {addr}")))?
            .map_err(|e| CastV2Error::new(format!("TLS handshake to {addr} failed: {e}")))?;

        Ok(Self::from_stream(tls, DEFAULT_SOURCE_ID.to_owned()))
    }

    /// Wrap any `AsyncRead + AsyncWrite` stream (TLS or in-memory duplex for testing).
    pub fn from_stream<S>(stream: S, source_id: String) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (events, _) = broadcast::channel::<CastMessage>(64);
        let media_status = Arc::new(Mutex::new(MediaStatusSnapshot {
            player_state: "IDLE".to_owned(),
            ..MediaStatusSnapshot::default()
        }));

        let writer_task = tokio::spawn(async move {
            while let Some(frame) = write_rx.recv().await {
                if writer.write_all(&frame).await.is_err() {
                    break;
                }
                let _ = writer.flush().await;
            }
            let _ = writer.shutdown().await;
        });

        let reader_pending = Arc::clone(&pending);
        let reader_events = events.clone();
        let reader_status = Arc::clone(&media_status);
        let reader_write_tx = write_tx.clone();
        let reader_source = source_id.clone();
        let reader_task = tokio::spawn(async move {
            let mut head = [0u8; 4];
            loop {
                if reader.read_exact(&mut head).await.is_err() {
                    break;
                }
                let len = u32::from_be_bytes(head) as usize;
                if len > MAX_FRAME_LEN {
                    break;
                }
                let mut body = vec![0u8; len];
                if reader.read_exact(&mut body).await.is_err() {
                    break;
                }
                let Ok(msg) = decode_cast_message(&body) else {
                    continue;
                };
                if msg.namespace == NS_HEARTBEAT
                    && let Some(payload) = msg.payload_json()
                    && payload.get("type").and_then(Value::as_str) == Some("PING")
                {
                    let pong = CastMessage::json(
                        &reader_source,
                        &msg.source_id,
                        NS_HEARTBEAT,
                        &json!({ "type": "PONG" }),
                    );
                    if let Ok(frame) = encode_frame(&pong) {
                        let _ = reader_write_tx.send(frame);
                    }
                    continue;
                }

                update_status_from_message(&reader_status, &msg);

                if let Some(payload) = msg.payload_json()
                    && let Some(req_id) = payload.get("requestId").and_then(Value::as_u64)
                    && let Some(tx) = reader_pending
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&req_id)
                {
                    let _ = tx.send(payload);
                }
                let _ = reader_events.send(msg);
            }
            // Drop any waiting request channels on EOF so callers fail immediately.
            reader_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        });

        let hb_tx = write_tx.clone();
        let hb_source = source_id.clone();
        let heartbeat_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            interval.tick().await;
            loop {
                interval.tick().await;
                let ping = CastMessage::json(
                    &hb_source,
                    RECEIVER_DESTINATION,
                    NS_HEARTBEAT,
                    &json!({ "type": "PING" }),
                );
                let Ok(frame) = encode_frame(&ping) else {
                    break;
                };
                if hb_tx.send(frame).is_err() {
                    break;
                }
            }
        });

        Self {
            source_id,
            request_seq: AtomicU64::new(0),
            write_tx,
            pending,
            events,
            media_status,
            tasks: Mutex::new(vec![writer_task, reader_task, heartbeat_task]),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<CastMessage> {
        self.events.subscribe()
    }

    pub fn media_status(&self) -> MediaStatusSnapshot {
        self.media_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn send(
        &self,
        destination: &str,
        namespace: &str,
        payload: &Value,
    ) -> Result<(), CastV2Error> {
        let msg = CastMessage::json(&self.source_id, destination, namespace, payload);
        let frame = encode_frame(&msg)?;
        self.write_tx
            .send(frame)
            .map_err(|_| CastV2Error::new("CastV2 connection closed"))
    }

    /// Send a message with a fresh `requestId` and await the reply echoing that `requestId`.
    pub async fn request(
        &self,
        destination: &str,
        namespace: &str,
        payload: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, CastV2Error> {
        let request_id = self.request_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mut obj = match payload {
            Value::Object(map) => map,
            _ => serde_json::Map::new(),
        };
        obj.insert("requestId".to_owned(), Value::from(request_id));
        let msg_type = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("REQUEST")
            .to_owned();

        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(request_id, tx);

        if let Err(err) = self.send(destination, namespace, &Value::Object(obj)) {
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&request_id);
            return Err(err);
        }

        let wait = timeout.unwrap_or(DEFAULT_REQUEST_TIMEOUT);
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err(CastV2Error::new(format!(
                "CastV2 closed while awaiting reply to {msg_type}"
            ))),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&request_id);
                Err(CastV2Error::new(format!(
                    "no reply to {msg_type} (requestId {request_id}) within {} ms",
                    wait.as_millis()
                )))
            }
        }
    }

    /// Wait for the first incoming message matching `predicate` within `timeout`.
    pub async fn wait_for<F>(
        &self,
        mut predicate: F,
        timeout: Duration,
        label: &str,
    ) -> Result<CastMessage, CastV2Error>
    where
        F: FnMut(&CastMessage) -> bool,
    {
        let mut rx = self.events.subscribe();
        let fut = async move {
            loop {
                match rx.recv().await {
                    Ok(msg) if predicate(&msg) => return Ok(msg),
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => {
                        return Err(CastV2Error::new(format!(
                            "CastV2 closed while waiting for {label}"
                        )));
                    }
                }
            }
        };
        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| CastV2Error::new(format!("timeout waiting for {label}")))?
    }

    pub fn connect_receiver(&self) -> Result<(), CastV2Error> {
        self.send(
            RECEIVER_DESTINATION,
            NS_CONNECTION,
            &json!({ "type": "CONNECT" }),
        )
    }

    pub fn connect_transport(&self, transport_id: &str) -> Result<(), CastV2Error> {
        self.send(transport_id, NS_CONNECTION, &json!({ "type": "CONNECT" }))
    }

    pub async fn get_receiver_status(&self) -> Result<Value, CastV2Error> {
        self.request(
            RECEIVER_DESTINATION,
            NS_RECEIVER,
            json!({ "type": "GET_STATUS" }),
            None,
        )
        .await
    }

    pub async fn launch_app(&self, app_id: &str) -> Result<RunningApp, CastV2Error> {
        let reply = self
            .request(
                RECEIVER_DESTINATION,
                NS_RECEIVER,
                json!({ "type": "LAUNCH", "appId": app_id }),
                Some(Duration::from_secs(30)),
            )
            .await?;
        if reply.get("type").and_then(Value::as_str) == Some("LAUNCH_ERROR") {
            let reason = reply
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            return Err(CastV2Error::new(format!("LAUNCH_ERROR: {reason}")));
        }
        if let Some(app) = parse_running_apps(&reply)
            .into_iter()
            .find(|a| a.app_id == app_id && !a.transport_id.is_empty())
        {
            return Ok(app);
        }
        // Poll GET_STATUS briefly until the app reports its transportId.
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let st = self.get_receiver_status().await?;
            if let Some(app) = parse_running_apps(&st)
                .into_iter()
                .find(|a| a.app_id == app_id && !a.transport_id.is_empty())
            {
                return Ok(app);
            }
        }
        Err(CastV2Error::new(format!(
            "app {app_id} did not report transportId in GET_STATUS"
        )))
    }

    pub async fn stop_app(&self, session_id: &str) -> Result<Value, CastV2Error> {
        self.request(
            RECEIVER_DESTINATION,
            NS_RECEIVER,
            json!({ "type": "STOP", "sessionId": session_id }),
            None,
        )
        .await
    }

    pub async fn set_volume(
        &self,
        level: Option<f64>,
        muted: Option<bool>,
    ) -> Result<Value, CastV2Error> {
        let mut vol = serde_json::Map::new();
        if let Some(l) = level {
            vol.insert("level".to_owned(), Value::from(l.clamp(0.0, 1.0)));
        }
        if let Some(m) = muted {
            vol.insert("muted".to_owned(), Value::Bool(m));
        }
        self.request(
            RECEIVER_DESTINATION,
            NS_RECEIVER,
            json!({ "type": "SET_VOLUME", "volume": Value::Object(vol) }),
            None,
        )
        .await
    }

    pub fn dashcast_load(
        &self,
        transport_id: &str,
        page_url: &str,
        force: bool,
    ) -> Result<(), CastV2Error> {
        self.send(
            transport_id,
            NS_DASHCAST,
            &json!({
                "url": page_url,
                "force": force,
                "reload": false,
                "reload_time": 0
            }),
        )
    }

    pub async fn media_load(
        &self,
        transport_id: &str,
        media_url: &str,
        content_type: &str,
        title: &str,
        autoplay: bool,
        current_time: f64,
    ) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({
                "type": "LOAD",
                "autoplay": autoplay,
                "currentTime": current_time,
                "media": {
                    "contentId": media_url,
                    "contentUrl": media_url,
                    "contentType": content_type,
                    "streamType": "BUFFERED",
                    "metadata": {
                        "metadataType": 0,
                        "title": title,
                    }
                }
            }),
            Some(Duration::from_secs(15)),
        )
        .await
    }

    pub async fn media_play(
        &self,
        transport_id: &str,
        media_session_id: u64,
    ) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({ "type": "PLAY", "mediaSessionId": media_session_id }),
            None,
        )
        .await
    }

    pub async fn media_pause(
        &self,
        transport_id: &str,
        media_session_id: u64,
    ) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({ "type": "PAUSE", "mediaSessionId": media_session_id }),
            None,
        )
        .await
    }

    pub async fn media_seek(
        &self,
        transport_id: &str,
        media_session_id: u64,
        current_time: f64,
    ) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({
                "type": "SEEK",
                "mediaSessionId": media_session_id,
                "currentTime": current_time.max(0.0),
            }),
            None,
        )
        .await
    }

    pub async fn media_stop(
        &self,
        transport_id: &str,
        media_session_id: u64,
    ) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({ "type": "STOP", "mediaSessionId": media_session_id }),
            None,
        )
        .await
    }

    pub async fn media_get_status(&self, transport_id: &str) -> Result<Value, CastV2Error> {
        self.request(
            transport_id,
            NS_MEDIA,
            json!({ "type": "GET_STATUS" }),
            None,
        )
        .await
    }

    pub fn probe_send(&self, transport_id: &str, payload: &Value) -> Result<(), CastV2Error> {
        self.send(transport_id, NS_PROBE, payload)
    }

    pub fn close(&self) {
        let _ = self.send(
            RECEIVER_DESTINATION,
            NS_CONNECTION,
            &json!({ "type": "CLOSE" }),
        );
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        for handle in tasks.drain(..) {
            handle.abort();
        }
    }
}

impl Drop for CastV2Client {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cast_message_utf8_round_trip_and_framing() {
        let msg = CastMessage::json(
            "sender-0",
            "receiver-0",
            NS_RECEIVER,
            &json!({ "type": "LAUNCH", "appId": APP_DASHCAST, "requestId": 7 }),
        );
        let frame = encode_frame(&msg).expect("encode frame");
        let declared_len = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        assert_eq!(declared_len + 4, frame.len());

        let (decoded, consumed) = decode_frame(&frame).expect("decode frame");
        assert_eq!(consumed, frame.len());
        assert_eq!(decoded.protocol_version, 0);
        assert_eq!(decoded.source_id, "sender-0");
        assert_eq!(decoded.destination_id, "receiver-0");
        assert_eq!(decoded.namespace, NS_RECEIVER);
        let payload = decoded.payload_json().expect("json payload");
        assert_eq!(payload["type"], "LAUNCH");
        assert_eq!(payload["appId"], APP_DASHCAST);
        assert_eq!(payload["requestId"], 7);
    }

    #[test]
    fn cast_message_binary_payload_round_trip() {
        let msg = CastMessage {
            protocol_version: 0,
            source_id: "sender-1".to_owned(),
            destination_id: "receiver-0".to_owned(),
            namespace: "urn:x-cast:com.google.cast.tp.deviceauth".to_owned(),
            payload: CastPayload::Binary(vec![0x0a, 0x02, 0xde, 0xad]),
        };
        let encoded = encode_cast_message(&msg);
        let decoded = decode_cast_message(&encoded).expect("decode binary");
        assert_eq!(decoded, msg);
    }

    #[test]
    fn decode_frame_rejects_oversized_and_truncated_frames() {
        let oversized = ((MAX_FRAME_LEN as u32) + 1).to_be_bytes();
        assert!(decode_frame(&oversized).is_err());
        assert!(decode_frame(&[0, 0]).is_err());
        assert!(decode_frame(&[0, 0, 0, 10, 1, 2]).is_err());
    }

    #[tokio::test]
    async fn client_handles_ping_pong_launch_and_media_status_over_duplex() {
        let (client_io, mut server_io) = tokio::io::duplex(64 * 1024);
        let client = CastV2Client::from_stream(client_io, "sender-test".to_owned());

        let server = tokio::spawn(async move {
            async fn read_msg(s: &mut tokio::io::DuplexStream) -> CastMessage {
                let mut head = [0u8; 4];
                s.read_exact(&mut head).await.unwrap();
                let len = u32::from_be_bytes(head) as usize;
                let mut body = vec![0u8; len];
                s.read_exact(&mut body).await.unwrap();
                decode_cast_message(&body).unwrap()
            }
            async fn write_msg(s: &mut tokio::io::DuplexStream, m: &CastMessage) {
                let f = encode_frame(m).unwrap();
                s.write_all(&f).await.unwrap();
                s.flush().await.unwrap();
            }

            // 1. Expect CONNECT, then inject PING to verify automatic PONG while full-duplex traffic runs.
            let m = read_msg(&mut server_io).await;
            assert_eq!(m.namespace, NS_CONNECTION);
            assert_eq!(m.payload_json().unwrap()["type"], "CONNECT");

            write_msg(
                &mut server_io,
                &CastMessage::json(
                    "receiver-0",
                    "sender-test",
                    NS_HEARTBEAT,
                    &json!({ "type": "PING" }),
                ),
            )
            .await;

            let mut saw_pong = false;
            let mut saw_launch = false;
            let mut saw_load = false;
            while !(saw_pong && saw_launch && saw_load) {
                let msg = read_msg(&mut server_io).await;
                let payload = msg.payload_json().unwrap();
                match msg.namespace.as_str() {
                    NS_HEARTBEAT => {
                        assert_eq!(payload["type"], "PONG");
                        saw_pong = true;
                    }
                    NS_RECEIVER => {
                        assert_eq!(payload["type"], "LAUNCH");
                        assert_eq!(payload["appId"], APP_DASHCAST);
                        let req_id = payload["requestId"].as_u64().unwrap();
                        saw_launch = true;
                        write_msg(
                            &mut server_io,
                            &CastMessage::json(
                                "receiver-0",
                                "sender-test",
                                NS_RECEIVER,
                                &json!({
                                    "type": "RECEIVER_STATUS",
                                    "requestId": req_id,
                                    "status": {
                                        "applications": [{
                                            "appId": APP_DASHCAST,
                                            "displayName": "DashCast",
                                            "sessionId": "sess-1",
                                            "transportId": "web-1",
                                            "isIdleScreen": false,
                                            "namespaces": [{ "name": NS_DASHCAST }]
                                        }],
                                        "volume": { "level": 0.75, "muted": false }
                                    }
                                }),
                            ),
                        )
                        .await;
                    }
                    NS_MEDIA => {
                        assert_eq!(payload["type"], "LOAD");
                        let load_req = payload["requestId"].as_u64().unwrap();
                        saw_load = true;
                        write_msg(
                            &mut server_io,
                            &CastMessage::json(
                                "web-1",
                                "sender-test",
                                NS_MEDIA,
                                &json!({
                                    "type": "MEDIA_STATUS",
                                    "requestId": load_req,
                                    "status": [{
                                        "mediaSessionId": 42,
                                        "playerState": "PLAYING",
                                        "currentTime": 1.25,
                                        "media": { "duration": 120.0 }
                                    }]
                                }),
                            ),
                        )
                        .await;
                    }
                    other => panic!("unexpected namespace {other}"),
                }
            }
        });

        client.connect_receiver().unwrap();
        let app = client.launch_app(APP_DASHCAST).await.expect("launch");
        assert_eq!(app.transport_id, "web-1");
        assert_eq!(app.session_id, "sess-1");

        let reply = client
            .media_load(
                &app.transport_id,
                "http://192.168.8.10:8174/media/test.mp4",
                "video/mp4",
                "Test Video",
                true,
                0.0,
            )
            .await
            .expect("load");
        assert_eq!(reply["type"], "MEDIA_STATUS");

        let snap = client.media_status();
        assert_eq!(snap.media_session_id, Some(42));
        assert_eq!(snap.player_state, "PLAYING");
        assert_eq!(snap.duration, Some(120.0));
        assert_eq!(snap.volume, Some(0.75));
        assert_eq!(snap.muted, Some(false));

        server.await.unwrap();
        client.close();
    }
}
