//! Ephemeral LAN HTTP reverse proxy for casting loopback streams (YouTube VirtualWebm, Rumble
//! HlsTs, Odysee, PeerTube, Debrid, Usenet, BitTorrent) from a sender to a receiver on the LAN.
//!
//! Security model:
//! - The sender's loopback owner API (`127.0.0.1:8174`) stays bound strictly to loopback.
//! - This relay binds `0.0.0.0:0` lazily on the first loopback cast and exposes **only** one
//!   unguessable 128-bit random token path (`/cast-relay/<32-hex>`) for `GET` and `HEAD` requests.
//! - Only loopback `http://127.0.0.1:<port>/...` (or `localhost`) targets are accepted.
//! - Clearing or replacing the active cast immediately revokes the previous token.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

use crate::external::http_client::open_upstream_stream;

use super::CastError;
use super::pairing::{random_hex, safe_equal};

type BoxBody = UnsyncBoxBody<Bytes, io::Error>;

#[derive(Clone)]
pub(super) struct ActiveRoute {
    token: String,
    target_url: String,
}

struct RelayRunning {
    port: u16,
    stop: watch::Sender<bool>,
}

/// Manages one ephemeral LAN HTTP relay listener for a [`super::CastController`].
pub(crate) struct CastStreamRelay {
    route: Arc<Mutex<Option<ActiveRoute>>>,
    running: tokio::sync::Mutex<Option<RelayRunning>>,
}

impl Default for CastStreamRelay {
    fn default() -> Self {
        Self::new()
    }
}

impl CastStreamRelay {
    pub(crate) fn new() -> Self {
        Self {
            route: Arc::new(Mutex::new(None)),
            running: tokio::sync::Mutex::new(None),
        }
    }

    /// Start the listener without changing the route until the controller commits the Play.
    pub(super) async fn prepare(
        &self,
        target_url: &str,
        lan_host: &str,
    ) -> Result<(String, ActiveRoute), CastError> {
        if !is_http_stream_url(target_url) || !url_is_loopback(target_url) {
            return Err(CastError::new(
                "Only local loopback stream URLs can be relayed.".to_owned(),
                400,
            ));
        }
        let host = lan_host.trim();
        if host.is_empty() || is_loopback_host(host) {
            return Err(CastError::new(
                "Connect to the same Wi-Fi/LAN as your TV to cast external streams.".to_owned(),
                400,
            ));
        }
        let port = self.ensure_listening().await?;
        let token = random_hex(16);
        let url = format!("http://{host}:{port}/cast-relay/{token}");
        Ok((
            url,
            ActiveRoute {
                token,
                target_url: target_url.to_owned(),
            },
        ))
    }

    pub(super) fn replace(&self, route: Option<ActiveRoute>) {
        *self.route.lock().unwrap_or_else(|error| error.into_inner()) = route;
    }

    /// Revokes any active cast relay token (listener stays ready until `close`).
    pub(crate) fn clear(&self) {
        self.replace(None);
    }

    /// Ends the stream `url` names, unless a newer expose already replaced it.
    pub(crate) fn release(&self, url: &str) {
        let mut route = self.route.lock().unwrap_or_else(|error| error.into_inner());
        if route
            .as_ref()
            .is_some_and(|active| url.ends_with(&format!("/cast-relay/{}", active.token)))
        {
            *route = None;
        }
    }

    /// Revokes the active token and stops the relay listener.
    pub(crate) async fn close(&self) {
        self.clear();
        if let Some(running) = self.running.lock().await.take() {
            let _ = running.stop.send(true);
        }
    }

    async fn ensure_listening(&self) -> Result<u16, CastError> {
        let mut guard = self.running.lock().await;
        if let Some(running) = guard.as_ref() {
            return Ok(running.port);
        }
        let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .map_err(|error| CastError::new(format!("Could not bind cast relay: {error}"), 500))?;
        let port = listener
            .local_addr()
            .map_err(|error| {
                CastError::new(format!("Could not read cast relay port: {error}"), 500)
            })?
            .port();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let route = self.route.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let route = route.clone();
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let route = route.clone();
                                async move { Ok::<_, hyper::Error>(handle_request(req, &route).await) }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        *guard = Some(RelayRunning {
            port,
            stop: stop_tx,
        });
        Ok(port)
    }
}

pub(crate) fn is_loopback_host(host: &str) -> bool {
    let clean = host.trim().trim_start_matches('[').trim_end_matches(']');
    if clean.eq_ignore_ascii_case("localhost") || clean == "::1" || clean == "0.0.0.0" {
        return true;
    }
    clean
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
}

pub(crate) fn is_http_stream_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

pub(crate) fn url_is_loopback(raw: &str) -> bool {
    url::Url::parse(raw)
        .ok()
        .and_then(|u| u.host_str().map(is_loopback_host))
        .unwrap_or(false)
}

pub(crate) fn fallback_lan_host() -> Option<String> {
    let raw = if_addrs::get_if_addrs().ok()?;
    let items: Vec<(String, std::net::IpAddr, bool)> = raw
        .into_iter()
        .map(|iface| (iface.name.clone(), iface.ip(), iface.is_loopback()))
        .collect();
    let borrowed: Vec<crate::lan::IfaceAddress<'_>> = items
        .iter()
        .map(|(name, address, internal)| crate::lan::IfaceAddress {
            name: name.as_str(),
            address: *address,
            internal: *internal,
        })
        .collect();
    crate::lan::lan_address(&borrowed).map(|ip| ip.to_string())
}

fn plain_response(status: StatusCode, text: &'static str) -> Response<BoxBody> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(
            Full::new(Bytes::from_static(text.as_bytes()))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .unwrap_or_else(|_| {
            Response::new(
                Full::new(Bytes::new())
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
        })
}

async fn handle_request(
    req: Request<Incoming>,
    route: &Arc<Mutex<Option<ActiveRoute>>>,
) -> Response<BoxBody> {
    let method = req.method().clone();
    if method != Method::GET && method != Method::HEAD {
        return plain_response(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed");
    }
    let Some(token) = req.uri().path().strip_prefix("/cast-relay/") else {
        return plain_response(StatusCode::NOT_FOUND, "Not found");
    };
    if token.is_empty() || token.contains('/') {
        return plain_response(StatusCode::NOT_FOUND, "Not found");
    }
    let target_url = {
        let guard = route.lock().unwrap_or_else(|error| error.into_inner());
        guard
            .as_ref()
            .filter(|active| safe_equal(Some(active.token.as_str()), Some(token)))
            .map(|active| active.target_url.clone())
    };
    let Some(target_url) = target_url else {
        return plain_response(StatusCode::NOT_FOUND, "Cast stream expired");
    };

    let mut up_headers = Vec::new();
    if let Some(range) = req.headers().get("range").and_then(|v| v.to_str().ok()) {
        up_headers.push(("range".to_owned(), range.to_owned()));
    }
    let Ok(upstream) = open_upstream_stream(
        &target_url,
        method.clone(),
        up_headers,
        Duration::from_secs(20),
        true,
    )
    .await
    else {
        return plain_response(StatusCode::BAD_GATEWAY, "Upstream stream unreachable");
    };

    let status = StatusCode::from_u16(upstream.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for name in [
        "content-type",
        "content-length",
        "content-range",
        "accept-ranges",
    ] {
        if let Some(val) = upstream.header(name) {
            builder = builder.header(name, val);
        }
    }
    if method == Method::HEAD {
        drop(upstream.body);
        return builder
            .body(
                Full::new(Bytes::new())
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap_or_else(|_| plain_response(StatusCode::INTERNAL_SERVER_ERROR, "Build error"));
    }

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(8);
    tokio::spawn(async move {
        let mut body = upstream.body;
        while !tx.is_closed() {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(chunk) = frame.into_data()
                        && !chunk.is_empty()
                        && tx.send(Ok(Frame::data(chunk))).await.is_err()
                    {
                        return;
                    }
                }
                Some(Err(error)) => {
                    let _ = tx.send(Err(io::Error::other(error.to_string()))).await;
                    return;
                }
                None => break,
            }
        }
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    builder
        .body(StreamBody::new(stream).boxed_unsync())
        .unwrap_or_else(|_| plain_response(StatusCode::INTERNAL_SERVER_ERROR, "Build error"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::external::http_client::{HttpFetchOptions, RequestBody, http_fetch_bytes};

    #[tokio::test]
    async fn cast_stream_relay_proxies_loopback_ranges_and_revokes_on_clear() {
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec();
        let payload_srv = payload.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let data = payload_srv.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let data = data.clone();
                        async move {
                            if let Some(r) =
                                req.headers().get("range").and_then(|v| v.to_str().ok())
                                && r == "bytes=4-9"
                            {
                                return Ok::<_, hyper::Error>(
                                    Response::builder()
                                        .status(StatusCode::PARTIAL_CONTENT)
                                        .header("content-type", "video/mp2t")
                                        .header(
                                            "content-range",
                                            format!("bytes 4-9/{}", data.len()),
                                        )
                                        .header("accept-ranges", "bytes")
                                        .body(Full::new(Bytes::from(data[4..=9].to_vec())))
                                        .expect("partial response"),
                                );
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "video/mp2t")
                                .header("accept-ranges", "bytes")
                                .body(Full::new(Bytes::from(data)))
                                .expect("ok response"))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let relay = CastStreamRelay::new();
        let (exposed, route) = relay
            .prepare(
                &format!("http://127.0.0.1:{port}/v1/discover/stream/abc"),
                "192.168.1.25",
            )
            .await
            .expect("expose");
        relay.replace(Some(route));
        assert!(exposed.starts_with("http://192.168.1.25:"));
        // Connect to the bound relay port via loopback for local test verification.
        let test_url = exposed.replacen("192.168.1.25", "127.0.0.1", 1);
        let reply = http_fetch_bytes(
            &test_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: vec![("range".to_owned(), "bytes=4-9".to_owned())],
                body: RequestBody::None,
                timeout_ms: 5_000,
                max_bytes: 1024,
                allow_private: true,
                allow_lan: false,
            },
        )
        .await
        .expect("range fetch");
        assert_eq!(reply.status, 206);
        assert_eq!(reply.body, b"456789");

        relay.clear();
        let revoked = http_fetch_bytes(
            &test_url,
            HttpFetchOptions {
                method: Method::GET,
                headers: Vec::new(),
                body: RequestBody::None,
                timeout_ms: 5_000,
                max_bytes: 1024,
                allow_private: true,
                allow_lan: false,
            },
        )
        .await
        .expect("revoked fetch");
        assert_eq!(revoked.status, 404);

        relay.close().await;
        srv.abort();
    }
}
