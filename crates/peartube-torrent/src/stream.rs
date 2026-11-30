use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use librqbit::ManagedTorrent;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, ReadBuf};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::cache::{PinGuard, TorrentSeedingGate};

pub(crate) type BoxedAsyncRead = Box<dyn AsyncRead + Send + Unpin>;
pub(crate) type ReopenStreamFn = Arc<
    dyn Fn(u64) -> Pin<Box<dyn Future<Output = io::Result<BoxedAsyncRead>> + Send>> + Send + Sync,
>;

const MAX_STALL_REOPENS: usize = 8;

enum ReaderState {
    Streaming(tokio::io::Take<BoxedAsyncRead>),
    Reopening(Pin<Box<dyn Future<Output = io::Result<BoxedAsyncRead>> + Send>>),
    Closed,
}

pub struct TorrentRangeReader {
    state: ReaderState,
    pos: u64,
    remaining: u64,
    file_offset: u64,
    dpl: u64,
    last_piece: u32,
    pin_guard: PinGuard,
    reopen: ReopenStreamFn,
    reopen_attempts: usize,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl TorrentRangeReader {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        stream: BoxedAsyncRead,
        start: u64,
        len: u64,
        file_offset: u64,
        dpl: u64,
        last_piece: u32,
        pin_guard: PinGuard,
        reopen: ReopenStreamFn,
        on_drop: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            state: ReaderState::Streaming(stream.take(len)),
            pos: start,
            remaining: len,
            file_offset,
            dpl: dpl.max(1),
            last_piece,
            pin_guard,
            reopen,
            reopen_attempts: 0,
            on_drop: Some(Box::new(on_drop)),
        }
    }
}

fn is_recoverable_stream_error(err: &io::Error) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("not in cache")
        || msg.contains("no chunk tracker")
        || msg.contains("neither paused nor live")
        || msg.contains("invalid state")
}

impl AsyncRead for TorrentRangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.remaining == 0 || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            match &mut self.state {
                ReaderState::Closed => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "torrent stream closed",
                    )));
                }
                ReaderState::Reopening(fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(new_stream)) => {
                        self.state = ReaderState::Streaming(new_stream.take(self.remaining));
                    }
                    Poll::Ready(Err(e)) => {
                        self.state = ReaderState::Closed;
                        return Poll::Ready(Err(e));
                    }
                },
                ReaderState::Streaming(take_stream) => {
                    let before = buf.filled().len();
                    match Pin::new(take_stream).poll_read(cx, buf) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(())) => {
                            let n = buf.filled().len() - before;
                            if n > 0 {
                                self.pos = self.pos.saturating_add(n as u64);
                                self.remaining = self.remaining.saturating_sub(n as u64);
                                self.reopen_attempts = 0;
                                let cur_piece = u32::try_from(
                                    self.file_offset.saturating_add(self.pos) / self.dpl,
                                )
                                .unwrap_or(self.last_piece)
                                .min(self.last_piece);
                                self.pin_guard.advance_to(cur_piece);
                                return Poll::Ready(Ok(()));
                            }
                            if self.remaining > 0 {
                                self.state = ReaderState::Closed;
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF on torrent range stream",
                                )));
                            }
                            return Poll::Ready(Ok(()));
                        }
                        Poll::Ready(Err(e)) => {
                            if is_recoverable_stream_error(&e)
                                && self.reopen_attempts < MAX_STALL_REOPENS
                            {
                                self.reopen_attempts += 1;
                                let fut = (self.reopen)(self.pos);
                                self.state = ReaderState::Reopening(fut);
                                continue;
                            }
                            self.state = ReaderState::Closed;
                            return Poll::Ready(Err(e));
                        }
                    }
                }
            }
        }
    }
}

impl Drop for TorrentRangeReader {
    fn drop(&mut self) {
        if let Some(cb) = self.on_drop.take() {
            cb();
        }
    }
}

pub(crate) struct PrewarmActiveGuard {
    active: Arc<AtomicUsize>,
    wake: Arc<Notify>,
    gate: Arc<TorrentSeedingGate>,
}

impl PrewarmActiveGuard {
    pub(crate) fn new(
        active: Arc<AtomicUsize>,
        wake: Arc<Notify>,
        gate: Arc<TorrentSeedingGate>,
    ) -> Self {
        gate.reset_idle_timer();
        active.fetch_add(1, Ordering::AcqRel);
        Self { active, wake, gate }
    }
}

impl Drop for PrewarmActiveGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.gate.mark_idle_now();
        self.wake.notify_one();
    }
}

pub(crate) async fn run_prewarm(
    handle: Arc<ManagedTorrent>,
    file_idx: usize,
    size_bytes: u64,
    prewarm_bytes: u64,
    cancel: CancellationToken,
    _guard: PrewarmActiveGuard,
) {
    if size_bytes == 0 || prewarm_bytes == 0 {
        return;
    }
    let head_len = prewarm_bytes.min(size_bytes);
    if !warm_span(&handle, file_idx, 0, head_len, &cancel).await {
        return;
    }
    if size_bytes > prewarm_bytes {
        let tail_start = size_bytes.saturating_sub(prewarm_bytes);
        let tail_len = size_bytes - tail_start;
        let _ = warm_span(&handle, file_idx, tail_start, tail_len, &cancel).await;
    }
}

async fn warm_span(
    handle: &Arc<ManagedTorrent>,
    file_idx: usize,
    offset: u64,
    len: u64,
    cancel: &CancellationToken,
) -> bool {
    let stream_fut = handle.clone().stream(file_idx);
    let mut stream = tokio::select! {
        _ = cancel.cancelled() => return false,
        res = stream_fut => match res {
            Ok(s) => s,
            Err(_) => return false,
        }
    };
    if offset > 0 && stream.seek(io::SeekFrom::Start(offset)).await.is_err() {
        return false;
    }
    let mut limited = stream.take(len);
    let mut scratch = vec![0u8; 64 * 1024];
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return false,
            res = limited.read(&mut scratch) => match res {
                Ok(0) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    }
}

#[cfg(feature = "c-abi")]
pub(crate) mod http_server {
    use std::convert::Infallible;
    use std::io;
    use std::net::SocketAddr;
    use std::sync::Weak;

    use bytes::Bytes;
    use http_body_util::combinators::UnsyncBoxBody;
    use http_body_util::{BodyExt, Empty, Full, StreamBody};
    use hyper::body::{Frame, Incoming};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode, header};
    use hyper_util::rt::TokioIo;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use crate::engine::TorrentEngine;
    use crate::select::guess_mime;

    type Body = UnsyncBoxBody<Bytes, io::Error>;

    pub(crate) struct LoopbackServer {
        pub port: u16,
        pub task: JoinHandle<()>,
    }

    pub(crate) async fn start(engine: Weak<TorrentEngine>) -> anyhow::Result<LoopbackServer> {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let port = listener.local_addr()?.port();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let eng = engine.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let eng = eng.clone();
                        async move { Ok::<_, Infallible>(handle_request(eng, req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        Ok(LoopbackServer { port, task })
    }

    async fn handle_request(engine: Weak<TorrentEngine>, req: Request<Incoming>) -> Response<Body> {
        let Some(engine) = engine.upgrade() else {
            return text_resp(StatusCode::SERVICE_UNAVAILABLE, "engine closed");
        };
        let path = req.uri().path();
        let Some(session_id) = path.strip_prefix("/stream/") else {
            return text_resp(StatusCode::NOT_FOUND, "not found");
        };
        if !matches!(*req.method(), Method::GET | Method::HEAD) {
            return text_resp(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        let Some(info) = engine.session_info(session_id) else {
            return text_resp(StatusCode::NOT_FOUND, "unknown session");
        };
        let total = info.size_bytes;
        let range_hdr = req
            .headers()
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok());
        let range = match range_hdr {
            Some(h) => parse_range(h, total),
            None if total > 0 => Some((0, total - 1)),
            None => None,
        };
        let Some((start, end)) = range.filter(|_| total > 0) else {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                .body(Empty::new().map_err(|e| match e {}).boxed_unsync())
                .unwrap_or_else(|_| text_resp(StatusCode::RANGE_NOT_SATISFIABLE, "416"));
        };

        let len = end - start + 1;
        let status = if range_hdr.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };
        let mut builder = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, guess_mime(&info.filename))
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, len.to_string());
        if status == StatusCode::PARTIAL_CONTENT {
            builder = builder.header(
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{total}"),
            );
        }
        if *req.method() == Method::HEAD {
            return builder
                .body(Empty::new().map_err(|e| match e {}).boxed_unsync())
                .unwrap_or_else(|_| text_resp(StatusCode::INTERNAL_SERVER_ERROR, "head error"));
        }

        let reader = match engine.open_range_stream(session_id, start, end).await {
            Ok(r) => r,
            Err(e) => return text_resp(StatusCode::BAD_GATEWAY, &e.to_string()),
        };

        let stream = futures::stream::unfold(Some(reader), |state| async move {
            let mut r = state?;
            let mut buf = vec![0u8; 64 * 1024];
            match r.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok::<_, io::Error>(Frame::data(Bytes::from(buf))), Some(r)))
                }
                Err(e) => Some((Err(e), None)),
            }
        });
        builder
            .body(StreamBody::new(stream).boxed_unsync())
            .unwrap_or_else(|_| text_resp(StatusCode::INTERNAL_SERVER_ERROR, "stream error"))
    }

    fn text_resp(status: StatusCode, msg: &str) -> Response<Body> {
        Response::builder()
            .status(status)
            .body(
                Full::new(Bytes::from(msg.to_owned()))
                    .map_err(|e| match e {})
                    .boxed_unsync(),
            )
            .unwrap_or_else(|_| Response::new(Empty::new().map_err(|e| match e {}).boxed_unsync()))
    }

    fn parse_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
        let trimmed = hdr.trim();
        let spec = trimmed
            .strip_prefix("bytes=")
            .or_else(|| trimmed.strip_prefix("BYTES="))?;
        let (s, e) = spec.split_once('-')?;
        if s.is_empty() && e.is_empty() {
            return None;
        }
        if s.is_empty() {
            let suffix = e.parse::<u64>().ok()?;
            if suffix == 0 {
                return None;
            }
            return Some((total.saturating_sub(suffix), total - 1));
        }
        let start = s.parse::<u64>().ok()?;
        if start >= total {
            return None;
        }
        let end = if e.is_empty() {
            total - 1
        } else {
            e.parse::<u64>().ok()?.min(total - 1)
        };
        (end >= start).then_some((start, end))
    }
}
