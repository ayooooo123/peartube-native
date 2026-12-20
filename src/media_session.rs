//! Transport-agnostic media session manager for direct `bare-rpc` / HRPC playback,
//! downloads, and probing. Mirrors JS `src/media-session.js`:
//! - 60 KiB zero-copy `Bytes::slice` chunks matching `bare-kit` 64 KiB `ipcRead` buffers
//! - 256-byte container sniff on `open` (skipped for `purpose == "probe"`)
//! - `BlobStreams` integration so cache GC never evicts an open session
//! - Immediate `RequestBag::cancel()` when `bare-rpc` receives `CANCEL = 4` or `close` runs

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use byte_stream::{ByteStream, StreamOptions};
use bytes::Bytes;
use compact_encoding::Reader as CReader;
use hyperblobs::BlobId;
use hypercore::{RequestBag, Session};
use serde_json::Value;

use crate::ipc_schema::peartube_ipc::{MediaOpenReq, MediaOpenRes, MediaReadReq};
use crate::node::Node;
use crate::node::blobs::{BlobStreams, SendFuture, has_whole_blob};
use crate::node::core::CoreNode;
use crate::protocol::{hex_decode, is_hex64, is_media_file, media_format};

pub(crate) mod stall;

use stall::{StallGuard, StallPeer, StallPeers, StallWatch};

/// `suspendedError()`: a read the node's suspend stopped fails, never ends as a clean EOF.
const MEDIA_SUSPENDED: &str = "MEDIA_SUSPENDED";
const MEDIA_SUSPENDED_MESSAGE: &str = "Media read stopped: the node is suspending";

fn suspended_error() -> bare_rpc::RemoteError {
    bare_rpc::RemoteError::with_code(MEDIA_SUSPENDED_MESSAGE, MEDIA_SUSPENDED, 0)
}

/// Ends a read with `err`. A reader that has already gone cannot receive it, so a failed
/// send is only logged.
async fn abort_read(out: bare_rpc::OutgoingStream, err: bare_rpc::RemoteError) {
    if let Err(send_err) = out.abort(err).await {
        eprintln!("media read: the stream could not be ended: {send_err}");
    }
}

async fn stopped(
    suspended: &mut tokio::sync::watch::Receiver<bool>,
    closed: &mut tokio::sync::watch::Receiver<bool>,
) -> bare_rpc::RemoteError {
    tokio::select! {
        _ = suspended.wait_for(|s| *s) => (),
        _ = closed.wait_for(|s| *s) => (),
    }
    // Suspension marks the manager before closing its sessions, so both
    // notifications can already be ready by the time a paused writer wakes.
    if *suspended.borrow() {
        suspended_error()
    } else {
        interrupted_error()
    }
}

fn interrupted_error() -> bare_rpc::RemoteError {
    bare_rpc::RemoteError::with_code(
        "Media read interrupted: session closed",
        "MEDIA_INTERRUPTED",
        0,
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// The stall guard's view of one read's core: its replicating peers on this node's connections.
struct CorePeers {
    core: hypercore::Core,
    net: Arc<crate::node::network::Network>,
}

impl StallPeers for CorePeers {
    fn peers(&self) -> Vec<StallPeer> {
        self.net.stall_peers(&self.core.peer_stats())
    }
    fn reset(&self, peer: &StallPeer) {
        self.net.reset_connection(peer.conn);
    }
}

/// One read's stall watch on its timer and the core's downloads; stops on drop.
struct StallTask {
    watch: Arc<Mutex<StallWatch>>,
    task: tokio::task::JoinHandle<()>,
}

impl StallTask {
    fn start(
        guard: &Arc<StallGuard>,
        source: CorePeers,
        hex: String,
        position: Arc<AtomicU64>,
    ) -> Self {
        let mut events = source.core.events();
        let watch = Arc::new(Mutex::new(guard.watch(&hex, now_ms(), &source.peers())));
        let period = Duration::from_millis(guard.period_ms());
        let watched = Arc::clone(&watch);
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                tokio::select! {
                    _ = timer.tick() => {
                        let line = lock(&watched).check(
                            now_ms(),
                            position.load(Ordering::Relaxed),
                            &source,
                        );
                        if let Some(line) = line {
                            eprintln!("{line}");
                        }
                    }
                    event = events.recv() => match event {
                        Ok(hypercore::CoreEvent::Download { from, .. }) => {
                            let peers = source.peers();
                            lock(&watched).on_download(now_ms(), from, &peers);
                        }
                        Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    },
                }
            }
        });
        Self { watch, task }
    }

    fn pause(&self) {
        lock(&self.watch).pause();
    }

    fn resume(&self) {
        lock(&self.watch).resume(now_ms());
    }
}

impl Drop for StallTask {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Verified in PR-0 benchmark: 60 KiB fits inside one 64 KiB `bare-kit` `ipcRead`
/// buffer, yielding 788 MiB/s throughput, 0.18 ms control p50, and 1.0x copy amplification.
pub const MEDIA_CHUNK_BYTES: usize = 60 * 1024;

const SNIFF_BYTES: u64 = 256;
const SNIFF_TIMEOUT: Duration = Duration::from_millis(1500);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Decodes a compact-encoding `BlobId` (`blockOffset`, `blockLength`, `byteOffset`, `byteLength`).
pub fn decode_blob_spec(raw: &[u8]) -> Result<BlobId, String> {
    if raw.is_empty() {
        return Err("Empty blobSpec".into());
    }
    let mut r = CReader::new(Bytes::copy_from_slice(raw));
    let block_offset = r.uint().map_err(|e| e.to_string())?;
    let block_length = r.uint().map_err(|e| e.to_string())?;
    let byte_offset = r.uint().map_err(|e| e.to_string())?;
    let byte_length = r.uint().map_err(|e| e.to_string())?;
    Ok(BlobId {
        block_offset,
        block_length,
        byte_offset,
        byte_length,
    })
}

fn format_meta(kind: &str) -> Option<(&'static str, &'static str)> {
    match kind {
        "mkv" => Some(("mkv", "video/x-matroska")),
        "webm" => Some(("webm", "video/webm")),
        "mp4" => Some(("mp4", "video/mp4")),
        "mov" => Some(("mov", "video/quicktime")),
        "avi" => Some(("avi", "video/x-msvideo")),
        "wav" => Some(("wav", "audio/wav")),
        "ogg" => Some(("ogv", "video/ogg")),
        "flac" => Some(("flac", "audio/flac")),
        "mp3" => Some(("mp3", "audio/mpeg")),
        "aac" => Some(("aac", "audio/aac")),
        "flv" => Some(("flv", "video/x-flv")),
        "wmv" => Some(("wmv", "video/x-ms-wmv")),
        "mpg" => Some(("mpg", "video/mpeg")),
        "ts" => Some(("ts", "video/mp2t")),
        "m2ts" => Some(("m2ts", "video/mp2t")),
        _ => None,
    }
}

pub fn suggest_filename(raw_title: &str, ext: &str) -> String {
    let source = if raw_title.is_empty() {
        "media"
    } else {
        raw_title
    };
    let mut cleaned = String::with_capacity(source.len().min(180));
    let mut last_space = true;
    for ch in source.chars() {
        let forbidden = matches!(
            ch,
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\x00'..='\x1f'
        );
        if forbidden || ch.is_whitespace() {
            if !last_space {
                cleaned.push(' ');
                last_space = true;
            }
        } else {
            cleaned.push(ch);
            last_space = false;
        }
        if cleaned.chars().count() >= 180 {
            break;
        }
    }
    let base = cleaned.trim();
    let base = if base.is_empty() { "media" } else { base };
    if is_media_file(base) || ext.is_empty() {
        base.to_owned()
    } else {
        format!("{base}.{ext}")
    }
}

pub struct SniffedFormat {
    pub ext: String,
    pub mime: String,
    pub suggested_filename: String,
}

pub fn sniff_media_format(head: &[u8], raw_title: &str) -> SniffedFormat {
    let fmt = if head.is_empty() {
        None
    } else {
        media_format(head).and_then(format_meta)
    };
    let (ext, mime) = match fmt {
        Some((e, m)) => (e, m),
        None => ("", "application/octet-stream"),
    };
    let fallback_ext = if ext.is_empty() { "mkv" } else { ext };
    SniffedFormat {
        ext: ext.to_owned(),
        mime: mime.to_owned(),
        suggested_filename: suggest_filename(raw_title, fallback_ext),
    }
}

fn parse_entry_blob(entry: &Value) -> Option<(String, BlobId, String)> {
    let blobs = entry.get("blobs")?.as_str()?.to_owned();
    let b = entry.get("blob")?;
    let blob = BlobId {
        block_offset: b.get("blockOffset")?.as_u64()?,
        block_length: b.get("blockLength")?.as_u64()?,
        byte_offset: b.get("byteOffset")?.as_u64()?,
        byte_length: b.get("byteLength")?.as_u64()?,
    };
    let title = entry
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Some((blobs, blob, title))
}

async fn sniff_head_bytes(session: &Session, blob: BlobId, active: bool) -> Vec<u8> {
    let want = SNIFF_BYTES.min(blob.byte_length);
    if want == 0 {
        return Vec::new();
    }
    let bag = RequestBag::new();
    let core = session.core().clone();
    let opts = StreamOptions {
        start: 0,
        length: Some(want),
        window_bytes: 0,
        active: active && !has_whole_blob(&core, &blob),
    };
    let read_fut = async {
        let mut stream = ByteStream::open(&core, blob, opts, bag.clone())
            .await
            .ok()?;
        let mut out = Vec::with_capacity(want as usize);
        while out.len() < want as usize {
            match stream.next().await.ok()? {
                Some(chunk) => out.extend_from_slice(&chunk),
                None => break,
            }
        }
        out.truncate(want as usize);
        Some(out)
    };
    match tokio::time::timeout(SNIFF_TIMEOUT, read_fut).await {
        Ok(Some(bytes)) => bytes,
        _ => {
            bag.destroy("sniff timeout");
            Vec::new()
        }
    }
}

struct OpenSession {
    key: [u8; 32],
    session: Session,
    blob: BlobId,
    window_bytes: u64,
    probe: bool,
    next_bag_id: AtomicU64,
    active_bags: Mutex<HashMap<u64, RequestBag>>,
    closed: tokio::sync::watch::Sender<bool>,
}

struct BagGuard {
    session: Arc<OpenSession>,
    id: u64,
}

impl Drop for BagGuard {
    fn drop(&mut self) {
        lock(&self.session.active_bags).remove(&self.id);
    }
}

impl OpenSession {
    /// A read's stream options, and whether it waits on the network (and so gets a stall watch).
    /// Whether every block of the blob is here decides both (`has_whole_blob`): a core this
    /// device wrote and then freed is writable with none of its blocks.
    fn read_options(&self, offset: u64, length: u64) -> (StreamOptions, bool) {
        let local_blob = has_whole_blob(self.session.core(), &self.blob);
        let opts = StreamOptions {
            start: offset,
            length: Some(length),
            window_bytes: if self.probe || local_blob {
                0
            } else {
                self.window_bytes
            },
            active: !local_blob,
        };
        (opts, !local_blob)
    }

    fn register_bag(self: &Arc<Self>, bag: RequestBag) -> BagGuard {
        let id = self.next_bag_id.fetch_add(1, Ordering::Relaxed);
        lock(&self.active_bags).insert(id, bag);
        BagGuard {
            session: Arc::clone(self),
            id,
        }
    }

    fn cancel_all(&self) {
        // A paused RPC writer does not poll its request bag.
        self.closed.send_replace(true);
        let bags: Vec<RequestBag> = lock(&self.active_bags)
            .drain()
            .map(|(_, bag)| bag)
            .collect();
        for bag in bags {
            bag.destroy("session closed");
        }
        self.session.close();
    }
}

/// Manages open direct-IPC media sessions for a running `CoreNode`.
pub struct MediaSessionManager {
    node: Mutex<Option<Arc<CoreNode>>>,
    next_handle: AtomicU64,
    sessions: Mutex<HashMap<u64, Arc<OpenSession>>>,
    progress: Mutex<HashMap<[u8; 32], u64>>,
    /// `createStallGuard({ stallMs })`, shared by every read so a peer's reset budget holds.
    stall: Arc<StallGuard>,
    /// `suspended`: reads fail with `MEDIA_SUSPENDED` while it is true.
    suspended: tokio::sync::watch::Sender<bool>,
}

impl Default for MediaSessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl MediaSessionManager {
    pub fn new() -> Self {
        Self {
            node: Mutex::new(None),
            next_handle: AtomicU64::new(1),
            sessions: Mutex::new(HashMap::new()),
            progress: Mutex::new(HashMap::new()),
            stall: StallGuard::new(stall::STALL_MS),
            suspended: tokio::sync::watch::Sender::new(false),
        }
    }

    /// `suspend()`: in-flight and new reads fail with `MEDIA_SUSPENDED` instead of ending as a
    /// clean EOF of a truncated read. The flag is set before the sessions close, so a read sees
    /// it first.
    pub fn suspend(&self) {
        self.suspended.send_replace(true);
        self.abort_all(None, None);
    }

    pub fn resume(&self) {
        self.suspended.send_replace(false);
    }

    pub fn is_suspended(&self) -> bool {
        *self.suspended.borrow()
    }

    pub fn set_node(self: &Arc<Self>, node: Option<Arc<CoreNode>>) {
        let prev = lock(&self.node).replace_or_take(node.clone());
        if let Some(old) = prev {
            old.register_media_streams(None);
        }
        self.abort_all(None, None);
        if let Some(next) = node {
            next.register_media_streams(Some(Arc::clone(self) as Arc<dyn BlobStreams>));
        }
    }

    pub fn active_count(&self) -> usize {
        lock(&self.sessions).len()
    }

    pub async fn open(&self, req: MediaOpenReq) -> Result<MediaOpenRes, String> {
        let kind = if req.kind.is_empty() {
            "p2p"
        } else {
            req.kind.as_str()
        };
        if kind != "p2p" {
            return Err(format!("{kind} media adapter unavailable"));
        }

        let node = lock(&self.node)
            .clone()
            .ok_or_else(|| "Media node not started".to_owned())?;

        let mut hex = if is_hex64(&req.blobs) {
            req.blobs.to_ascii_lowercase()
        } else {
            String::new()
        };
        let mut blob = if req.blob_spec.is_empty() {
            None
        } else {
            Some(decode_blob_spec(&req.blob_spec)?)
        };
        let mut title = req.key.clone();

        if (hex.is_empty() || blob.is_none()) && !req.key.is_empty() {
            let entry = node
                .find_entry(&req.key)
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "Media entry not found".to_owned())?;
            if let Some((entry_blobs, entry_blob, entry_title)) = parse_entry_blob(&entry) {
                if hex.is_empty() {
                    hex = entry_blobs.to_ascii_lowercase();
                }
                if blob.is_none() {
                    blob = Some(entry_blob);
                }
                if !entry_title.is_empty() {
                    title = entry_title;
                }
            }
        }

        let blob = blob.ok_or_else(|| "Invalid P2P media reference".to_owned())?;
        if !is_hex64(&hex) {
            return Err("Invalid P2P media reference".into());
        }
        let key_vec = hex_decode(&hex).ok_or_else(|| "Invalid P2P media key".to_owned())?;
        let key: [u8; 32] = key_vec
            .try_into()
            .map_err(|_| "Invalid P2P media key length".to_owned())?;

        let session = node
            .resolve_media_session_blob(key, Some(blob))
            .await
            .ok_or_else(|| "Media blob unavailable or locked".to_owned())?;
        let core = session.core();
        let active_key = *session.key();
        let probe = req.purpose == "probe";
        let head = if req.purpose == "download" {
            sniff_head_bytes(&session, blob, true).await
        } else if !probe && core.has(blob.block_offset) {
            // Keep mediaOpen's mime/ext parity with JS src/media-session.js when block 0 is local.
            sniff_head_bytes(&session, blob, false).await
        } else {
            // Avoid a 1.5 s cold-core sniff stall during playback: native players probe directly
            // from the live mediaRead stream without using mediaOpen's mime/ext metadata.
            Vec::new()
        };
        let meta = sniff_media_format(&head, &title);
        let handle = self.next_handle.fetch_add(1, Ordering::Relaxed);
        let size = i64::try_from(blob.byte_length).unwrap_or(i64::MAX);

        let rec = Arc::new(OpenSession {
            key: active_key,
            session,
            blob,
            window_bytes: node.media_window_bytes(),
            probe,
            next_bag_id: AtomicU64::new(1),
            active_bags: Mutex::new(HashMap::new()),
            closed: tokio::sync::watch::Sender::new(false),
        });
        lock(&self.sessions).insert(handle, rec);

        Ok(MediaOpenRes {
            handle,
            size,
            seekable: true,
            mime: meta.mime,
            ext: meta.ext,
            suggested_filename: meta.suggested_filename,
        })
    }

    pub async fn read_stream(
        &self,
        req: MediaReadReq,
        mut out: bare_rpc::OutgoingStream,
        cancel: bare_rpc::CancelSignal,
    ) {
        let mut suspended = self.suspended.subscribe();
        if *suspended.borrow_and_update() {
            abort_read(out, suspended_error()).await;
            return;
        }
        let Some(rec) = lock(&self.sessions).get(&req.handle).cloned() else {
            abort_read(out, bare_rpc::RemoteError::new("Unknown media handle")).await;
            return;
        };

        let total = rec.blob.byte_length;
        if req.offset >= total {
            let _ = out.finish().await;
            return;
        }
        let remaining_total = total.saturating_sub(req.offset);
        let length = if req.length > 0 {
            req.length.min(remaining_total)
        } else {
            remaining_total
        };
        if length == 0 {
            let _ = out.finish().await;
            return;
        }

        let bag = RequestBag::new();
        let mut closed = rec.closed.subscribe();
        let _bag_guard = rec.register_bag(bag.clone());
        let core = rec.session.core().clone();
        let (opts, waits_on_network) = rec.read_options(req.offset, length);

        // A read that waits on the network gets a stall watch from its first network wait, the
        // seeks of a non-uniform blob included; a fully local blob needs none.
        let position = Arc::new(AtomicU64::new(req.offset));
        let net = lock(&self.node).as_ref().map(|node| node.net());
        let stall = match net {
            Some(net) if waits_on_network => Some(StallTask::start(
                &self.stall,
                CorePeers {
                    core: core.clone(),
                    net,
                },
                hex_lower(&rec.key),
                Arc::clone(&position),
            )),
            _ => None,
        };

        let open_res = tokio::select! {
            biased;
            err = stopped(&mut suspended, &mut closed) => {
                bag.destroy("media stopped");
                abort_read(out, err).await;
                return;
            }
            _ = cancel.cancelled() => {
                bag.destroy("stream cancelled");
                return;
            }
            () = out.cancelled() => {
                bag.destroy("stream cancelled");
                return;
            }
            res = ByteStream::open(&core, rec.blob, opts, bag.clone()) => res,
        };

        let mut stream = match open_res {
            Ok(s) => s,
            Err(err) => {
                bag.destroy("open failed");
                abort_read(out, bare_rpc::RemoteError::new(err.to_string())).await;
                return;
            }
        };

        let mut served = 0u64;
        loop {
            let next = tokio::select! {
                biased;
                err = stopped(&mut suspended, &mut closed) => {
                    bag.destroy("media stopped");
                    abort_read(out, err).await;
                    return;
                }
                _ = cancel.cancelled() => {
                    bag.destroy("stream cancelled");
                    return;
                }
                () = out.cancelled() => {
                    bag.destroy("stream cancelled");
                    return;
                }
                item = stream.next() => item,
            };

            let block = match next {
                Ok(Some(b)) => b,
                Ok(None) => {
                    if served == length {
                        let _ = out.finish().await;
                    } else {
                        abort_read(out, interrupted_error()).await;
                    }
                    return;
                }
                Err(err) => {
                    bag.destroy("read failed");
                    if !out.is_closed() && !cancel.is_cancelled() {
                        abort_read(out, bare_rpc::RemoteError::new(err.to_string())).await;
                    }
                    return;
                }
            };

            served = served.saturating_add(block.len() as u64);
            position.store(req.offset.saturating_add(served), Ordering::Relaxed);
            // Ignore small metadata/Cues/moov EOF probes so playhead tracking reflects actual
            // sequential playback (and tracks backward seeks accurately instead of pinning at EOF).
            if !rec.probe && (served >= 256 * 1024 || total < 2 * 1024 * 1024) {
                let end_pos = req.offset.saturating_add(served);
                lock(&self.progress).insert(rec.key, end_pos);
            }

            // A player that holds the read back is no network stall.
            if let Some(stall) = &stall {
                stall.pause();
            }
            let mut off = 0usize;
            while off < block.len() {
                let end = (off + MEDIA_CHUNK_BYTES).min(block.len());
                let slice = block.slice(off..end);
                off = end;
                // A player that holds the read back sends no resume once the node suspends, so a
                // write waiting on it ends with the suspend too.
                let written = tokio::select! {
                    biased;
                    err = stopped(&mut suspended, &mut closed) => {
                        bag.destroy("media stopped");
                        abort_read(out, err).await;
                        return;
                    }
                    res = out.write(slice) => res,
                };
                if written.is_err() {
                    bag.destroy("stream write closed");
                    return;
                }
            }
            if let Some(stall) = &stall {
                stall.resume();
            }
        }
    }

    pub fn close(&self, handle: u64) -> bool {
        let (rec, clear_key, now_idle) = {
            let mut sessions = lock(&self.sessions);
            let Some(rec) = sessions.remove(&handle) else {
                return false;
            };
            let still_open = sessions.values().any(|s| s.key == rec.key);
            let clear_key = if still_open { None } else { Some(rec.key) };
            (rec, clear_key, sessions.is_empty())
        };
        if let Some(key) = clear_key {
            lock(&self.progress).remove(&key);
        }
        rec.cancel_all();
        if now_idle && let Some(node) = lock(&self.node).clone() {
            node.on_stream_idle();
        }
        true
    }

    pub fn abort_all(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        let (targets, clear_keys, now_idle): (Vec<Arc<OpenSession>>, Vec<[u8; 32]>, bool) = {
            let mut map = lock(&self.sessions);
            let mut drop_ids = Vec::new();
            for (&handle, rec) in map.iter() {
                if except.is_some_and(|ex| rec.key == ex) {
                    continue;
                }
                if only.is_some_and(|k| rec.key != k) {
                    continue;
                }
                drop_ids.push(handle);
            }
            let targets: Vec<Arc<OpenSession>> = drop_ids
                .into_iter()
                .filter_map(|id| map.remove(&id))
                .collect();
            let remaining: HashSet<[u8; 32]> = map.values().map(|s| s.key).collect();
            let clear_keys: Vec<[u8; 32]> = targets
                .iter()
                .map(|s| s.key)
                .filter(|k| !remaining.contains(k))
                .collect();
            let now_idle = !targets.is_empty() && map.is_empty();
            (targets, clear_keys, now_idle)
        };
        if !clear_keys.is_empty() {
            let mut progress = lock(&self.progress);
            for key in clear_keys {
                progress.remove(&key);
            }
        }
        for rec in targets {
            rec.cancel_all();
        }
        if now_idle && let Some(node) = lock(&self.node).clone() {
            node.on_stream_idle();
        }
    }
}

trait OptionReplaceTake<T> {
    fn replace_or_take(&mut self, next: Option<T>) -> Option<T>;
}

impl<T> OptionReplaceTake<T> for Option<T> {
    fn replace_or_take(&mut self, next: Option<T>) -> Option<T> {
        std::mem::replace(self, next)
    }
}

impl BlobStreams for MediaSessionManager {
    fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        lock(&self.sessions).values().map(|s| s.key).collect()
    }

    fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        lock(&self.progress).clone()
    }

    fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        self.abort_all(only, except);
    }
    fn abort_span(&self, key: [u8; 32], start: u64, end: u64) -> SendFuture<'_, ()> {
        Box::pin(async move {
            let handles: Vec<u64> = lock(&self.sessions)
                .iter()
                .filter_map(|(&handle, rec)| {
                    let a = rec.blob.block_offset;
                    (key == rec.key && a < end && a.saturating_add(rec.blob.block_length) > start)
                        .then_some(handle)
                })
                .collect();
            for handle in handles {
                self.close(handle);
            }
        })
    }

    fn link(&self, _key: &[u8; 32], _blob: &BlobId, _mime: &str) -> String {
        String::new()
    }

    fn suspend_streams(&self) {
        self.suspend();
    }

    fn resume_streams(&self) {
        self.resume();
    }
}

fn hex_lower(key: &[u8; 32]) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bare_rpc::{
        CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, Rpc, STREAM_ERROR,
        STREAM_PAUSE, STREAM_RESPONSE, encode_frame,
    };
    use tokio::sync::{Semaphore, mpsc};

    const READ: u64 = 1;
    const PING: u64 = 2;
    const BLOCK_BYTES: usize = 64 * 1024;
    const BLOCKS: u64 = 8;

    /// Reads the server's frames until `wanted` picks one.
    async fn next_frame<T>(
        frames: &mut mpsc::UnboundedReceiver<Bytes>,
        splitter: &mut FrameSplitter,
        wanted: impl Fn(Message) -> Option<T>,
    ) -> T {
        loop {
            let chunk = frames.recv().await.expect("the server stays up");
            for msg in splitter.push(&chunk).expect("a whole frame") {
                if let Some(found) = wanted(msg) {
                    return found;
                }
            }
        }
    }

    /// JS `suspend()` ends every read: one the player holds back with `PAUSE` ends with
    /// `MEDIA_SUSPENDED` too, instead of waiting for a resume a suspended player never sends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspend_ends_a_read_the_player_holds_back() {
        check_held_read(false).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cleanup_interrupts_a_held_download_over_rpc() {
        check_held_read(true).await
    }

    async fn check_held_read(cleanup: bool) {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = crate::node::core::create_node(serde_json::json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true
        }))
        .await
        .expect("node");
        let film = node
            .store()
            .get(corestore::GetOptions::name("media-fixture"))
            .await
            .expect("film core");
        let blocks: Vec<Vec<u8>> = (0..BLOCKS).map(|_| vec![7u8; BLOCK_BYTES]).collect();
        film.append(&blocks).await.expect("append the film");
        let key = *film.key();
        let media = Arc::new(MediaSessionManager::new());
        let handle = 1;
        lock(&media.sessions).insert(
            handle,
            Arc::new(OpenSession {
                key,
                session: film,
                blob: BlobId {
                    block_offset: 0,
                    block_length: BLOCKS,
                    byte_offset: 0,
                    byte_length: BLOCKS * 64 * 1024,
                },
                window_bytes: 0,
                probe: false,
                next_bag_id: AtomicU64::new(1),
                active_bags: Mutex::new(HashMap::new()),
                closed: tokio::sync::watch::Sender::new(false),
            }),
        );

        // The read starts only once the player's `PAUSE` landed, so its first write waits.
        let gate = Arc::new(Semaphore::new(0));
        let (event_tx, mut events) = mpsc::unbounded_channel::<&'static str>();
        let mut router = CommandRouter::new();
        {
            let media = media.clone();
            let gate = gate.clone();
            router.on_request(READ, move |req| {
                let media = media.clone();
                let gate = gate.clone();
                let event_tx = event_tx.clone();
                async move {
                    let cancel = req.cancel_signal();
                    let out = req.create_response_stream().await.expect("response stream");
                    event_tx.send("opened").expect("the test listens");
                    let _permit = gate.acquire().await.expect("gate open");
                    let read = MediaReadReq {
                        handle,
                        offset: 0,
                        length: 0,
                    };
                    media.read_stream(read, out, cancel).await;
                    event_tx.send("done").expect("the test listens");
                }
            });
        }
        router.on_request(PING, |req| async move {
            req.reply(Bytes::new()).expect("pong");
        });
        let (to_server, server_in) = mpsc::unbounded_channel::<Bytes>();
        let (server_out, mut from_server) = mpsc::unbounded_channel::<Bytes>();
        let server =
            Rpc::from_channels(server_out, server_in, Arc::new(router), Options::default());
        let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);

        let request = |id, command| {
            encode_frame(&Message::Request {
                id,
                command,
                stream: 0,
                data: Some(Bytes::new()),
            })
        };
        to_server.send(request(1, READ)).expect("read request");
        assert_eq!(events.recv().await, Some("opened"));
        to_server
            .send(encode_frame(&Message::Stream {
                id: 1,
                flags: STREAM_RESPONSE | STREAM_PAUSE,
                error: None,
                data: None,
            }))
            .expect("pause");
        // The server handles frames in order: its answer to the ping comes after the pause.
        to_server.send(request(2, PING)).expect("ping");
        next_frame(&mut from_server, &mut splitter, |msg| {
            matches!(msg, Message::Response { id: 2, .. }).then_some(())
        })
        .await;
        gate.add_permits(1);
        // The read tracks its first block just before it writes it.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !media.stream_progress().contains_key(&key) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the read reached its first write");

        if cleanup {
            media.abort_span(key, 0, 1).await
        } else {
            media.suspend()
        }
        let done = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
        assert_eq!(
            done.expect("the held-back read ends even without a resume"),
            Some("done")
        );
        let error = next_frame(&mut from_server, &mut splitter, |msg| match msg {
            Message::Stream {
                id: 1,
                flags,
                error,
                ..
            } if flags & STREAM_ERROR != 0 => Some(error),
            _ => None,
        })
        .await;
        assert_eq!(
            error.map(|error| error.code),
            Some(
                if cleanup {
                    "MEDIA_INTERRUPTED"
                } else {
                    MEDIA_SUSPENDED
                }
                .to_owned()
            )
        );
        drop(server);
        node.close().await.expect("close node");
    }

    /// A replay of a file this device wrote and then freed (Remove all saved media) reads from
    /// peers: it prefetches its window and gets a stall watch, though the core is still writable.
    /// A blob whose blocks are all here does neither.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replay_of_a_freed_own_file_prefetches_and_watches_for_stalls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = corestore::Corestore::open(dir.path()).expect("store");
        let film = store
            .get(corestore::GetOptions::name("media-fixture"))
            .await
            .expect("film core");
        let blocks: Vec<Vec<u8>> = (0..BLOCKS).map(|_| vec![7u8; BLOCK_BYTES]).collect();
        film.append(&blocks).await.expect("append the film");
        let rec = OpenSession {
            key: *film.key(),
            session: film,
            blob: BlobId {
                block_offset: 0,
                block_length: BLOCKS,
                byte_offset: 0,
                byte_length: BLOCKS * BLOCK_BYTES as u64,
            },
            window_bytes: 1 << 20,
            probe: false,
            next_bag_id: AtomicU64::new(1),
            active_bags: Mutex::new(HashMap::new()),
            closed: tokio::sync::watch::Sender::new(false),
        };
        let length = BLOCKS * BLOCK_BYTES as u64;

        let (whole, waits) = rec.read_options(0, length);
        assert_eq!(
            (whole.window_bytes, whole.active, waits),
            (0, false, false),
            "a blob whose blocks are all here reads locally"
        );

        rec.session.clear(0, BLOCKS).await.expect("free the blocks");
        assert!(rec.session.writable(), "the freed core keeps its key pair");
        let (replay, waits) = rec.read_options(0, length);
        assert_eq!(
            (replay.window_bytes, replay.active, waits),
            (1 << 20, true, true),
            "the replay prefetches its window and watches for stalls"
        );
        rec.session.close();
        store.close().await;
    }
}
