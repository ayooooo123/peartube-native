use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use peartube_bt::PieceRangeReader;
use tokio::io::{AsyncRead, ReadBuf};

pub struct TorrentRangeReader {
    inner: PieceRangeReader,
}

impl TorrentRangeReader {
    pub(crate) fn new(inner: PieceRangeReader) -> Self {
        Self { inner }
    }
}

impl AsyncRead for TorrentRangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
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
