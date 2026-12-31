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
use crate::node::blobs::{BlobStreams, Film};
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

/// Resolves once the manager suspends; the watch `Ref` it waits with is not `Send`, so it never
/// lives past this future.
async fn until_suspended(suspended: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = suspended.wait_for(|s| *s).await;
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

pub(crate) const NO_MEDIA_SPACE: &str = "Not enough free space to download more media";

/// ByteStream yields one block at a time. On a tight disk locate the next one locally,
/// without requesting a seek proof or assuming the film's blocks have a uniform size.
pub(crate) async fn needs_block(core: &hypercore::Core, blob: BlobId, offset: u64) -> bool {
    if offset == 0 {
        return !core.has(blob.block_offset);
    }
    let Some(pos) = blob.byte_offset.checked_add(offset) else {
        return true;
    };
    !matches!(core.seek(pos, false).await, Ok(Some((index, _))) if core.has(index))
}

fn space_error() -> bare_rpc::RemoteError {
    bare_rpc::RemoteError::with_code(NO_MEDIA_SPACE, "507", 507)
}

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
        active: active && !session.writable(),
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
    /// The byte this player last read.
    last_byte: Mutex<Option<u64>>,
    window_bytes: u64,
    probe: bool,
    next_bag_id: AtomicU64,
    /// The open reads, and the byte each has reached.
    active_bags: Mutex<HashMap<u64, (RequestBag, Arc<AtomicU64>)>>,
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
    fn register_bag(self: &Arc<Self>, bag: RequestBag, position: Arc<AtomicU64>) -> BagGuard {
        let id = self.next_bag_id.fetch_add(1, Ordering::Relaxed);
        lock(&self.active_bags).insert(id, (bag, position));
        BagGuard {
            session: Arc::clone(self),
            id,
        }
    }

    fn stop_reads(&self, reason: &'static str) {
        let bags: Vec<RequestBag> = lock(&self.active_bags)
            .drain()
            .map(|(_, (bag, _))| bag)
            .collect();
        for bag in bags {
            bag.destroy(reason);
        }
    }

    fn cancel_all(&self) {
        self.stop_reads("session closed");
        self.session.close();
    }

    fn film(&self, handle: u64) -> Film {
        let reads = lock(&self.active_bags);
        let last_byte = *lock(&self.last_byte);
        // A seek can overlap the read before it: the earlier one counts.
        let open = reads.values().map(|(_, at)| at.load(Ordering::Relaxed));
        Film {
            handle,
            key: self.key,
            blob: self.blob,
            position: last_byte.map(|at| open.fold(at, u64::min)),
            reading: last_byte.is_some() || !reads.is_empty(),
        }
    }
}

/// Manages open direct-IPC media sessions for a running `CoreNode`.
pub struct MediaSessionManager {
    node: Mutex<Option<Arc<CoreNode>>>,
    next_handle: AtomicU64,
    sessions: Mutex<HashMap<u64, Arc<OpenSession>>>,
    /// Films whose player closed since the last `take_closed`.
    closed: Mutex<HashSet<[u8; 32]>>,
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
            closed: Mutex::new(HashSet::new()),
            stall: StallGuard::new(stall::STALL_MS),
            suspended: tokio::sync::watch::Sender::new(false),
        }
    }

    /// `suspend()`: in-flight and new reads fail with `MEDIA_SUSPENDED` instead of ending as a
    /// clean EOF of a truncated read. The flag is set before the reads stop, so a read sees it
    /// first. The handles stay open: the player reads on with them after [`Self::resume`].
    pub fn suspend(&self) {
        self.suspended.send_replace(true);
        let open: Vec<Arc<OpenSession>> = lock(&self.sessions).values().cloned().collect();
        for rec in open {
            rec.stop_reads("media suspended");
        }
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
        lock(&self.closed).clear();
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
        let head = if req.purpose == "download" && !node.blobs().media_download_blocked() {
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
            last_byte: Mutex::new(None),
            window_bytes: node.media_window_bytes(),
            probe,
            next_bag_id: AtomicU64::new(1),
            active_bags: Mutex::new(HashMap::new()),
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
        let position = Arc::new(AtomicU64::new(req.offset));
        let _bag_guard = rec.register_bag(bag.clone(), Arc::clone(&position));
        let core = rec.session.core().clone();
        let local_blob = rec.session.writable()
            || (rec.blob.block_length > 0
                && rec
                    .blob
                    .block_offset
                    .checked_add(rec.blob.block_length)
                    .is_some_and(|end| {
                        end <= core.length()
                            && core.count_local(rec.blob.block_offset, end) >= rec.blob.block_length
                    }));
        let node = lock(&self.node).clone();
        let guarded = node
            .as_ref()
            .filter(|node| !local_blob && node.blobs().downloads_incomplete());
        let blocked = || guarded.is_some_and(|node| node.blobs().media_download_blocked());
        if req.offset > 0 && blocked() && needs_block(&core, rec.blob, req.offset).await {
            abort_read(out, space_error()).await;
            return;
        }
        let opts = StreamOptions {
            start: req.offset,
            length: Some(length),
            window_bytes: if rec.probe || local_blob || guarded.is_some() {
                0
            } else {
                rec.window_bytes
            },
            active: !local_blob,
        };

        // A read that waits on the network gets a stall watch from its first network wait, the
        // seeks of a non-uniform blob included; a fully local blob needs none.
        let net = node.as_ref().map(|node| node.net());
        let stall = match net {
            Some(net) if !local_blob => Some(StallTask::start(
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
            () = until_suspended(&mut suspended) => {
                bag.destroy("media suspended");
                abort_read(out, suspended_error()).await;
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
            if stream.remaining() > 0
                && blocked()
                && needs_block(&core, rec.blob, req.offset + served).await
            {
                bag.destroy(NO_MEDIA_SPACE);
                abort_read(out, space_error()).await;
                return;
            }
            let next = tokio::select! {
                biased;
                () = until_suspended(&mut suspended) => {
                    bag.destroy("media suspended");
                    abort_read(out, suspended_error()).await;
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
                    let _ = out.finish().await;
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
                *lock(&rec.last_byte) = Some(end_pos);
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
                    () = until_suspended(&mut suspended) => {
                        bag.destroy("media suspended");
                        abort_read(out, suspended_error()).await;
                        return;
                    }
                    res = out.write(slice) => res,
                };
                if written.is_err() {
                    bag.destroy("stream write closed");
                    return;
                }
            }
            // Local blocks and an unpaused write never wait, and a task woken from here runs on
            // this worker only once this read lets go of it. Without this the RPC writer starves:
            // the player gets no byte, sends no `PAUSE`, and the film piles up in memory.
            tokio::task::yield_now().await;
            if let Some(stall) = &stall {
                stall.resume();
            }
        }
    }

    pub fn close(&self, handle: u64) -> bool {
        let (rec, now_idle) = {
            let mut sessions = lock(&self.sessions);
            let Some(rec) = sessions.remove(&handle) else {
                return false;
            };
            (rec, sessions.is_empty())
        };
        if !rec.probe {
            lock(&self.closed).insert(rec.key);
        }
        rec.cancel_all();
        if now_idle && let Some(node) = lock(&self.node).clone() {
            node.on_stream_idle();
        }
        true
    }

    pub fn abort_all(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        let (targets, now_idle): (Vec<Arc<OpenSession>>, bool) = {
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
            let now_idle = !targets.is_empty() && map.is_empty();
            (targets, now_idle)
        };
        for rec in targets {
            if !rec.probe {
                lock(&self.closed).insert(rec.key);
            }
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
        let mut progress = HashMap::new();
        for film in self.films() {
            if let Some(at) = film.position {
                let furthest = progress.entry(film.key).or_insert(at);
                *furthest = at.max(*furthest);
            }
        }
        progress
    }

    fn films(&self) -> Vec<Film> {
        lock(&self.sessions)
            .iter()
            .map(|(&handle, s)| s.film(handle))
            .collect()
    }

    fn take_closed(&self) -> HashSet<[u8; 32]> {
        std::mem::take(&mut *lock(&self.closed))
    }

    fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        self.abort_all(only, except);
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

    fn suspended(&self) -> bool {
        self.is_suspended()
    }
}

fn hex_lower(key: &[u8; 32]) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bare_rpc::{
        CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, Rpc, STREAM_DATA,
        STREAM_END, STREAM_ERROR, STREAM_PAUSE, STREAM_RESPONSE, encode_frame,
    };
    use tokio::sync::{Semaphore, mpsc};

    const READ: u64 = 1;
    const PING: u64 = 2;
    const PING_ID: u64 = 1000;
    const HANDLE: u64 = 1;
    const BLOCK_BYTES: usize = 64 * 1024;

    /// Reads the server's frames until `wanted` picks one.
    async fn next_frame<T>(
        frames: &mut mpsc::UnboundedReceiver<Bytes>,
        splitter: &mut FrameSplitter,
        mut wanted: impl FnMut(Message) -> Option<T>,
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

    /// A node with a film of local blocks, open as media handle `HANDLE`.
    struct Film {
        _dir: tempfile::TempDir,
        node: Arc<CoreNode>,
        media: Arc<MediaSessionManager>,
        key: [u8; 32],
    }

    impl Film {
        async fn open(blocks: u64) -> Self {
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
            let mut left = blocks;
            while left > 0 {
                let batch = left.min(64);
                let data: Vec<Vec<u8>> = (0..batch).map(|_| vec![7u8; BLOCK_BYTES]).collect();
                film.append(&data).await.expect("append the film");
                left -= batch;
            }
            let key = *film.key();
            let media = Arc::new(MediaSessionManager::new());
            media.set_node(Some(node.clone()));
            lock(&media.sessions).insert(
                HANDLE,
                Arc::new(OpenSession {
                    key,
                    session: film,
                    blob: BlobId {
                        block_offset: 0,
                        block_length: blocks,
                        byte_offset: 0,
                        byte_length: blocks * BLOCK_BYTES as u64,
                    },
                    last_byte: Mutex::new(None),
                    window_bytes: 0,
                    probe: false,
                    next_bag_id: AtomicU64::new(1),
                    active_bags: Mutex::new(HashMap::new()),
                }),
            );
            Self {
                _dir: dir,
                node,
                media,
                key,
            }
        }

        /// The byte the read has reached, once it has one.
        fn served(&self) -> Option<u64> {
            self.media.stream_progress().get(&self.key).copied()
        }
    }

    /// A player's connection to the engine. Each read waits for a permit of `gate`.
    struct Player {
        _server: Rpc,
        to_server: mpsc::UnboundedSender<Bytes>,
        from_server: mpsc::UnboundedReceiver<Bytes>,
        splitter: FrameSplitter,
        gate: Arc<Semaphore>,
        events: mpsc::UnboundedReceiver<&'static str>,
    }

    impl Player {
        fn connect(media: &Arc<MediaSessionManager>) -> Self {
            let gate = Arc::new(Semaphore::new(0));
            let (event_tx, events) = mpsc::unbounded_channel::<&'static str>();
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
                        gate.acquire().await.expect("gate open").forget();
                        let read = MediaReadReq {
                            handle: HANDLE,
                            offset: 0,
                            length: 0,
                        };
                        media.read_stream(read, out, cancel).await;
                        let _ = event_tx.send("done");
                    }
                });
            }
            router.on_request(PING, |req| async move {
                req.reply(Bytes::new()).expect("pong");
            });
            let (to_server, server_in) = mpsc::unbounded_channel::<Bytes>();
            let (server_out, from_server) = mpsc::unbounded_channel::<Bytes>();
            let router = Arc::new(router);
            Self {
                _server: Rpc::from_channels(server_out, server_in, router, Options::default()),
                to_server,
                from_server,
                splitter: FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE),
                gate,
                events,
            }
        }

        fn request(&self, id: u64, command: u64) {
            self.to_server
                .send(encode_frame(&Message::Request {
                    id,
                    command,
                    stream: 0,
                    data: Some(Bytes::new()),
                }))
                .expect("the server listens");
        }

        async fn frame<T>(&mut self, wanted: impl FnMut(Message) -> Option<T>) -> T {
            next_frame(&mut self.from_server, &mut self.splitter, wanted).await
        }

        /// Holds read `id` back. The server handles frames in order: its answer to the ping
        /// comes after the pause.
        async fn pause(&mut self, id: u64) {
            self.to_server
                .send(encode_frame(&Message::Stream {
                    id,
                    flags: STREAM_RESPONSE | STREAM_PAUSE,
                    error: None,
                    data: None,
                }))
                .expect("pause");
            self.request(PING_ID, PING);
            self.frame(|msg| matches!(msg, Message::Response { id: PING_ID, .. }).then_some(()))
                .await;
        }

        /// Reads the film from its start: the bytes up to its end, or the error it stopped with.
        async fn read_all(&mut self, id: u64) -> Result<u64, bare_rpc::RemoteError> {
            self.request(id, READ);
            self.gate.add_permits(1);
            let mut got = 0u64;
            self.frame(|msg| match msg {
                Message::Stream {
                    id: of,
                    flags,
                    error,
                    data,
                } if of == id => {
                    got += data.map_or(0, |data| data.len() as u64);
                    if let Some(error) = error {
                        return Some(Err(error));
                    }
                    (flags & STREAM_END != 0).then_some(Ok(got))
                }
                _ => None,
            })
            .await
        }
    }

    // The peer stays reachable: only the disk guard can keep block 1 off this node.
    async fn reserve_reader(
        pins: &str,
    ) -> (tempfile::TempDir, Arc<CoreNode>, hypercore::Core, Session) {
        let dir = tempfile::tempdir().expect("create playback storage");
        std::fs::write(dir.path().join("pins.json"), pins).expect("seed downloads list");
        let node = crate::node::core::create_node(serde_json::json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
            "streamServer": false
        }))
        .await
        .expect("open playback node");
        node.set_test_free_bytes(4 << 30);
        let source =
            corestore::Corestore::open(&dir.path().join("source")).expect("open source store");
        let writer = source
            .get(corestore::GetOptions::name("film"))
            .await
            .expect("open film writer");
        writer
            .append(&[vec![7; BLOCK_BYTES], vec![8; BLOCK_BYTES]])
            .await
            .expect("publish both film blocks");
        let reader = node
            .blobs()
            .blob_core(writer.key())
            .await
            .expect("open film reader");
        let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
        let info = |is_initiator| protomux::StreamInfo {
            is_initiator,
            handshake_hash: Some([7; 64]),
            remote_public_key: None,
        };
        let a = protomux::Mux::new(ar, aw, info(true));
        let b = protomux::Mux::new(br, bw, info(false));
        writer.core().replicate(&a);
        reader.core().replicate(&b);
        tokio::time::timeout(Duration::from_secs(10), reader.get(0, Default::default()))
            .await
            .expect("first block arrives within 10 seconds")
            .expect("read first film block")
            .expect("first film block exists");
        assert!(!reader.has(1));
        (dir, node, reader.core().clone(), writer)
    }

    #[tokio::test]
    async fn downloads_reserve_media_stops_at_the_gap_and_keeps_local_playback() {
        for broken in [true, false] {
            let (_dir, node, reader, _writer) =
                reserve_reader(if broken { "[" } else { "[]" }).await;
            let media = Arc::new(MediaSessionManager::new());
            media.set_node(Some(node.clone()));
            let request = || MediaOpenReq {
                kind: "p2p".into(),
                key: String::new(),
                blobs: hex_lower(reader.key()),
                blob_spec: vec![0, 2, 0, 0xfe, 0, 0, 2, 0].into(),
                purpose: "play".into(),
            };
            assert_eq!(
                media
                    .open(request())
                    .await
                    .expect("open partial film")
                    .handle,
                HANDLE
            );
            node.set_test_free_bytes(1 << 30);
            let mut player = Player::connect(&media);
            let read = player.read_all(1).await;
            if broken {
                assert!(read.is_err());
                assert_eq!(
                    read.expect_err("missing block must stop playback").code,
                    "507"
                );
                assert!(!reader.has(1));
                media.set_node(None);
                let retry = Arc::new(MediaSessionManager::new());
                retry.set_node(Some(node.clone()));
                retry.open(request()).await.expect("reopen partial film");
                let mut player = Player::connect(&retry);
                assert_eq!(
                    player
                        .read_all(2)
                        .await
                        .expect_err("reopen must obey disk reserve")
                        .code,
                    "507"
                );
                assert!(!reader.has(1));
                node.set_test_free_bytes(4 << 30);
                reader
                    .get(1, Default::default())
                    .await
                    .expect("fetch missing block with space available")
                    .expect("second film block exists");
                node.set_test_free_bytes(1 << 30);
                assert_eq!(
                    player.read_all(3).await.expect("play fully local film"),
                    2 * BLOCK_BYTES as u64
                );
                retry.set_node(None);
            } else {
                assert_eq!(
                    read.expect("play with healthy downloads list"),
                    2 * BLOCK_BYTES as u64
                );
                media.set_node(None);
            }
            node.close().await.expect("close playback node");
        }
    }

    #[tokio::test]
    async fn downloads_reserve_cast_stops_at_the_gap_and_keeps_local_playback() {
        use crate::cast::adapters::NodePeer;
        use crate::cast::media::{Media, windowed_response};
        use http_body_util::BodyExt;
        for broken in [true, false] {
            let (_dir, node, reader, _writer) =
                reserve_reader(if broken { "[" } else { "[]" }).await;
            let media = Arc::new(Media::new(
                "stream".into(),
                serde_json::json!({}),
                String::new(),
                Some(reader.clone()),
                hex_lower(reader.key()),
                Some(BlobId {
                    block_offset: 0,
                    block_length: 2,
                    byte_offset: 0,
                    byte_length: 2 * BLOCK_BYTES as u64,
                }),
                Some(Arc::new(NodePeer::new(node.clone()))),
            ));
            let response = || windowed_response(media.clone(), None, false).into_body();
            let mut body = response();
            node.set_test_free_bytes(1 << 30);
            assert_eq!(
                body.frame()
                    .await
                    .expect("first cast frame exists")
                    .expect("read cached cast frame")
                    .into_data()
                    .expect("first cast frame contains data")
                    .len(),
                BLOCK_BYTES
            );
            let next = body
                .frame()
                .await
                .expect("cast returns a second frame or a disk error");
            if broken {
                assert!(next.is_err());
                assert!(
                    next.expect_err("missing block must stop cast")
                        .to_string()
                        .contains("507")
                );
                assert!(response().collect().await.is_err());
                assert!(!reader.has(1));
                assert_eq!(media.window_range(), None);
                node.set_test_free_bytes(4 << 30);
                reader
                    .get(1, Default::default())
                    .await
                    .expect("fetch missing block with space available")
                    .expect("second film block exists");
                node.set_test_free_bytes(1 << 30);
                assert_eq!(
                    response()
                        .collect()
                        .await
                        .expect("cast fully local film")
                        .to_bytes()
                        .len(),
                    2 * BLOCK_BYTES
                );
            } else {
                assert_eq!(
                    next.expect("read second cast frame")
                        .into_data()
                        .expect("second cast frame contains data")
                        .len(),
                    BLOCK_BYTES
                );
            }
            node.close().await.expect("close playback node");
        }
    }

    /// JS `suspend()` ends every read: one the player holds back with `PAUSE` ends with
    /// `MEDIA_SUSPENDED` too, instead of waiting for a resume a suspended player never sends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspend_ends_a_read_the_player_holds_back() {
        let film = Film::open(8).await;
        let mut player = Player::connect(&film.media);
        // The read starts only once the player's `PAUSE` landed, so its first write waits.
        player.request(1, READ);
        assert_eq!(player.events.recv().await, Some("opened"));
        player.pause(1).await;
        player.gate.add_permits(1);
        // The read tracks its first block just before it writes it.
        tokio::time::timeout(Duration::from_secs(5), async {
            while film.served().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the read reached its first write");

        film.media.suspend();
        let done = tokio::time::timeout(Duration::from_secs(5), player.events.recv()).await;
        assert_eq!(
            done.expect("the held-back read ends on suspend"),
            Some("done")
        );
        assert!(film.served().is_some(), "the player keeps its place");
        let error = player
            .frame(|msg| match msg {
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
            Some(MEDIA_SUSPENDED.to_owned())
        );
        film.node.close().await.expect("close node");
    }

    /// Clear Cache, a vault lock or a shutdown closes a film under its reader. A clean end there
    /// would make a film with bytes missing look finished.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_film_closed_while_its_reader_waits_ends_with_an_error() {
        for all in [false, true] {
            let film = Film::open(2).await;
            let rec = lock(&film.media.sessions)
                .get(&HANDLE)
                .cloned()
                .expect("open film");
            // No peer has the second block, so the read waits for it for ever.
            rec.session
                .clear(1, 2)
                .await
                .expect("drop the second block");
            let mut player = Player::connect(&film.media);
            player.request(1, READ);
            player.gate.add_permits(1);
            let mut got = 0;
            player
                .frame(|msg| match msg {
                    Message::Stream { id: 1, data, .. } => {
                        got += data.map_or(0, |data| data.len());
                        (got >= BLOCK_BYTES).then_some(())
                    }
                    _ => None,
                })
                .await;
            let early = tokio::time::timeout(Duration::from_millis(100), player.events.recv());
            assert_eq!(early.await, Ok(Some("opened")));
            let early = tokio::time::timeout(Duration::from_millis(100), player.events.recv());
            assert!(early.await.is_err(), "the read waits for the second block");

            if all {
                film.media.abort_all(None, None);
            } else {
                assert!(film.media.close(HANDLE));
            }
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                player.frame(|msg| match msg {
                    Message::Stream {
                        id: 1,
                        flags,
                        error,
                        data,
                    } => {
                        got += data.map_or(0, |data| data.len());
                        (flags & (STREAM_END | STREAM_ERROR) != 0).then_some(error)
                    }
                    _ => None,
                }),
            )
            .await
            .expect("the read ends when the film is closed");
            assert!(error.is_some(), "a clean end after {got} bytes");
            assert_eq!(got, BLOCK_BYTES);
            film.node.close().await.expect("close node");
        }
    }

    /// JS `suspend()` ends the reads and keeps the handles: a player that comes back from the
    /// home screen reads on with the handle it has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_media_handle_survives_a_suspend_and_resume() {
        let film = Film::open(8).await;
        let mut player = Player::connect(&film.media);
        // `suspend_node` and `resume` in `app.rs`: the store first, then the streams.
        film.node.store().suspend().await.expect("park the store");
        film.node.suspend_blob_server().await;
        let suspended = player.read_all(1).await;
        assert_eq!(
            suspended.map_err(|error| error.code),
            Err(MEDIA_SUSPENDED.to_owned())
        );

        film.node.store().resume().await.expect("reopen the store");
        film.node.resume_blob_server().await;
        let resumed = player.read_all(2).await;
        assert_eq!(
            resumed.map_err(|error| error.message),
            Ok(8 * BLOCK_BYTES as u64)
        );
        film.node.close().await.expect("close node");
    }

    /// The film is on disk, so no read of it waits on the network. The player must still get its
    /// first bytes, and its `PAUSE` must stop the read, long before the film is all in memory.
    /// Four workers, as in `backend::runtime`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_of_local_blocks_stops_when_the_player_holds_it_back() {
        const FILM_BLOCKS: u64 = 1024;
        let film = Film::open(FILM_BLOCKS).await;
        let mut player = Player::connect(&film.media);
        player.request(1, READ);
        player.gate.add_permits(1);
        player
            .frame(|msg| match msg {
                Message::Stream { id: 1, flags, .. } => (flags & STREAM_DATA != 0).then_some(()),
                _ => None,
            })
            .await;
        player.pause(1).await;

        // The read notes its progress from 256 KiB on: none means it stopped before that.
        let served = film.served().unwrap_or(0);
        let total = FILM_BLOCKS * BLOCK_BYTES as u64;
        assert!(
            served < total / 2,
            "{served} of {total} bytes were queued for a player that held the read back"
        );
        film.node.close().await.expect("close node");
    }
}
