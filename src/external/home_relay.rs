//! `src/external/home-relay.js`: keeps this node connected to the Home relay over the LAN, so that a
//! search asks the relay at once. The public DHT may not connect the two: a relay behind another NAT
//! or a VPN fails to punch, and mDNS does not leave a subnet.
//!
//! The relay's `/v1/status` gives its LAN endpoint, read again before each dial because the port
//! changes on a restart. It is dialed only when it is the host of the configured URL: a status
//! cannot point this node at another address.
//!
//! Only the Relay URL matters here. The `enabled` switch beside it says where saves go. Account Sync
//! copies the URL to the user's other devices. Away from home its private address can be a
//! stranger's machine: the request carries no token and follows no redirect, and what is not a
//! relay's status ends the try. Nothing here is awaited by a search, and with no URL set nothing
//! runs.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use url::Url;

use crate::node::meta_helpers::parse_hex32;
use crate::node::network::HomeRelayEndpoint;

use super::http_client::{
    FetchExtras, HttpFetchOptions, RequestBody, http_json, http_json_with, parse_http_url,
};
use super::store::HomeRelayConfig;
use super::{ExternalError, NodeGetter, SaveResponse, lock};

const STATUS_TIMEOUT_MS: u64 = 5_000;
const MAX_STATUS_BYTES: usize = 1024 * 1024;
/// A connection that lasted this long starts the backoff again when it closes.
const STABLE: Duration = Duration::from_secs(30);

/// The waits between two tries.
#[derive(Clone, Copy)]
struct Pace {
    min: Duration,
    /// The longest wait on the network where the relay was last connected.
    home_max: Duration,
    /// And on any other.
    away_max: Duration,
    /// A waiting retry looks this often whether the device is on another network.
    look: Duration,
}

const PACE: Pace = Pace {
    min: Duration::from_secs(1),
    home_max: Duration::from_secs(60),
    away_max: Duration::from_secs(15 * 60),
    look: Duration::from_secs(30),
};

/// An open connection to the Home relay.
pub struct HomeRelayConnection {
    /// The relay's proven key.
    pub key: [u8; 32],
    /// Ends when the connection closes.
    pub closed: BoxFuture<'static, ()>,
    /// Closes the connection if the dial opened it: one that LAN discovery made stays.
    pub close: Box<dyn Fn() + Send + Sync>,
}

impl Drop for HomeRelayConnection {
    fn drop(&mut self) {
        (self.close)();
    }
}

#[derive(Default)]
pub(super) struct HomeRelayLink {
    state: Mutex<LinkState>,
    /// Ends the backoff's wait: the node or the configuration changed.
    kick: Arc<Notify>,
}

#[derive(Default)]
struct LinkState {
    /// The URL in use, empty when there is none.
    target: String,
    /// Its task ends when this sender goes, and closes the connection that it holds.
    alive: Option<watch::Sender<()>>,
}

impl HomeRelayLink {
    /// `update()`: follows the URL, and dials at once unless a connection is open or a dial runs.
    /// Called when the node starts and when the configuration changes.
    pub(super) fn update(&self, url: &str, node: &NodeGetter, allow_private: bool) {
        let mut state = lock(&self.state);
        if state.target == url {
            self.kick.notify_one();
            return;
        }
        url.clone_into(&mut state.target);
        state.alive = (!url.is_empty()).then(|| {
            let (alive, link) = watch::channel(());
            tokio::spawn(keep_connected(
                url.to_owned(),
                Arc::clone(node),
                allow_private,
                Arc::clone(&self.kick),
                link,
                PACE,
            ));
            alive
        });
    }

    /// `close()`: ends the retries and closes the connection that this link opened.
    pub(super) fn close(&self) {
        *lock(&self.state) = LinkState::default();
    }
}

/// This node's own LAN endpoint: another network gives another one. `None` without LAN discovery,
/// which has no socket to dial from, and with private routing, which dials no address directly.
fn own_endpoint(node: &NodeGetter) -> Option<(String, u16)> {
    node()
        .filter(|node| !node.private_routing())
        .and_then(|node| node.lan_address())
}

async fn keep_connected(
    url: String,
    node: NodeGetter,
    allow_private: bool,
    kick: Arc<Notify>,
    mut link: watch::Receiver<()>,
    pace: Pace,
) {
    let mut wait = pace.min;
    let mut last_key = None;
    let mut home = None;
    let mut reported = String::new();
    loop {
        let network = own_endpoint(&node);
        let read = async {
            match &network {
                Some(_) => read_endpoint(&url, allow_private, last_key).await.map(Some),
                None => Ok(None),
            }
        };
        let read = tokio::select! {
            read = read => read,
            _ = link.changed() => return,
        };
        // Not dropped when `link` ends: it checks `link` itself, and a dial that opened has to reach
        // this task, which then closes it.
        let tried = match (read, node().filter(|node| !node.private_routing())) {
            (Ok(Some(endpoint)), Some(node)) => {
                Ok(node.connect_home_relay(endpoint, link.clone()).await)
            }
            (Err(error), _) => Err(error),
            _ => Ok(None),
        };
        if link.has_changed().is_err() {
            return;
        }
        let reason = match tried {
            Ok(Some(mut connection)) => {
                last_key = Some(connection.key);
                home.clone_from(&network);
                let opened = Instant::now();
                tokio::select! {
                    () = &mut connection.closed => {}
                    _ = link.changed() => return,
                }
                if opened.elapsed() >= STABLE {
                    wait = pace.min;
                }
                String::new()
            }
            Ok(None) => String::new(),
            Err(error) => error.message,
        };
        if !reason.is_empty() && reason != reported {
            crate::relay::log("home relay not connected", json!({ "error": reason }));
        }
        reported = reason;
        let due = Instant::now() + wait;
        let longest = if network.is_some() && network == home {
            pace.home_max
        } else {
            pace.away_max
        };
        wait = (wait * 2).min(longest);
        loop {
            let left = due.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            let kicked = tokio::select! {
                () = tokio::time::sleep(left.min(pace.look)) => false,
                () = kick.notified() => true,
                _ = link.changed() => return,
            };
            if kicked || own_endpoint(&node) != network {
                wait = pace.min;
                break;
            }
        }
    }
}

async fn read_endpoint(
    url: &str,
    allow_private: bool,
    last_key: Option<[u8; 32]>,
) -> Result<HomeRelayEndpoint, ExternalError> {
    let mut url = parse_http_url(&format!("{}/v1/status", url.trim_end_matches('/')))?;
    // A user and password in the URL stay here.
    let bare = url.set_username("").and_then(|()| url.set_password(None));
    if bare.is_err() {
        return Err(ExternalError::bad_request("Invalid URL"));
    }
    let response = http_json_with(
        url.as_str(),
        HttpFetchOptions {
            timeout_ms: STATUS_TIMEOUT_MS,
            max_bytes: MAX_STATUS_BYTES,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
        &FetchExtras {
            allow_hop: Some(Arc::new(|_| false)),
            ..FetchExtras::default()
        },
    )
    .await?;
    let status = response.data.filter(|_| response.status == 200);
    let Some(status) = status else {
        return Err(ExternalError::bad_gateway(format!(
            "Home relay answered HTTP {}",
            response.status
        )));
    };
    let Some(endpoint) = endpoint_of(&status, last_key) else {
        return Err(ExternalError::bad_gateway("Home relay has no LAN endpoint"));
    };
    if !addresses_of(&url).await?.contains(endpoint.address.ip()) {
        return Err(ExternalError::bad_gateway(
            "Home relay names a LAN address other than its own",
        ));
    }
    Ok(endpoint)
}

/// The LAN endpoint, peer key and channels that a relay's status names.
fn endpoint_of(status: &Value, last_key: Option<[u8; 32]>) -> Option<HomeRelayEndpoint> {
    let host: Ipv4Addr = status["lan"]["host"].as_str()?.parse().ok()?;
    let port = u16::try_from(status["lan"]["port"].as_u64()?).ok()?;
    if port == 0 {
        return None;
    }
    let key = |value: &Value| value.as_str().and_then(parse_hex32);
    let followed = status["sources"].as_array().into_iter().flatten();
    Some(HomeRelayEndpoint {
        address: SocketAddrV4::new(host, port),
        key: key(&status["peerKey"]),
        last_key,
        channels: key(&status["channel"])
            .into_iter()
            .chain(
                followed
                    .filter(|source| source["kind"] == "channel")
                    .filter_map(|source| key(&source["key"])),
            )
            .collect(),
    })
}

async fn addresses_of(url: &Url) -> Result<Vec<Ipv4Addr>, ExternalError> {
    let host = url.host_str().unwrap_or_default().to_owned();
    let found = tokio::net::lookup_host((host, 0))
        .await
        .map_err(|error| ExternalError::bad_gateway(error.to_string()))?;
    Ok(found
        .filter_map(|address| match address.ip() {
            std::net::IpAddr::V4(ip) => Some(ip),
            std::net::IpAddr::V6(_) => None,
        })
        .collect())
}

pub(super) fn auth_headers(token: &str) -> Vec<(String, String)> {
    if token.is_empty() {
        return Vec::new();
    }
    vec![("authorization".to_owned(), format!("Bearer {token}"))]
}

/// `homeRelayAcquire`: starts a save on the home relay, `POST /v1/acquire` with `body`.
pub(super) async fn home_relay_acquire(
    relay: &HomeRelayConfig,
    body: Value,
    allow_private: bool,
) -> Result<SaveResponse, ExternalError> {
    if !relay.enabled || relay.url.is_empty() {
        return Err(ExternalError::bad_request(
            "Home relay is not enabled or configured",
        ));
    }
    let id = body["id"].as_str().unwrap_or_default().to_owned();
    let title = body["title"].as_str().unwrap_or_default().to_owned();
    let res = http_json(
        &format!("{}/v1/acquire", relay.url.trim_end_matches('/')),
        HttpFetchOptions {
            method: hyper::Method::POST,
            headers: auth_headers(&relay.api_token),
            body: RequestBody::Json(body),
            timeout_ms: 15_000,
            allow_private,
            allow_lan: true,
            ..Default::default()
        },
    )
    .await?;
    if !(200..300).contains(&res.status) {
        let msg = res
            .data
            .as_ref()
            .and_then(|d| d.get("error"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Home relay refused acquire (HTTP {})", res.status));
        return Err(ExternalError::bad_gateway(msg));
    }
    Ok(SaveResponse {
        target: "relay".to_owned(),
        job: res.data.unwrap_or(Value::Null),
        id,
        title,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::external::ExternalNode;
    use crate::external::tests::MockNodeState;
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// App `test/home-relay-dial.test.js`, "a stranger at the URL gets no token and is asked less
    /// and less often". Account Sync copies the URL to the user's other devices, and away from home
    /// another machine can have its address.
    #[tokio::test]
    async fn a_stranger_at_the_url_is_asked_less_and_less_often() {
        for reply in [
            "HTTP/1.1 200 OK\r\ncontent-length: 6\r\nconnection: close\r\n\r\n<html>",
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\ncontent-length: 15\r\nconnection: close\r\n\r\n{\"status\":\"ok\"}",
            "HTTP/1.1 302 Found\r\nlocation: /target\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            "",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let url = format!("http://{}", listener.local_addr().expect("address"));
            let asked = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&asked);
            let server = tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let mut request = vec![0u8; 4096];
                    let read = socket.read(&mut request).await.expect("request");
                    request.truncate(read);
                    let text = String::from_utf8(request).expect("text").to_lowercase();
                    assert!(text.starts_with("get /v1/status "), "{text}");
                    assert!(!text.contains("authorization"), "{text}");
                    seen.fetch_add(1, Ordering::AcqRel);
                    socket.write_all(reply.as_bytes()).await.expect("reply");
                }
            });

            let port = Arc::new(AtomicU16::new(4100));
            let node: NodeGetter = {
                let port = Arc::clone(&port);
                Arc::new(move || {
                    let mut node = MockNodeState::default();
                    node.lan = Some(("192.0.2.20".to_owned(), port.load(Ordering::Acquire)));
                    Some(Arc::new(node) as Arc<dyn ExternalNode>)
                })
            };
            let pace = Pace {
                min: Duration::from_millis(20),
                home_max: Duration::from_millis(20),
                away_max: Duration::from_secs(60),
                look: Duration::from_millis(50),
            };
            let (alive, link) = watch::channel(());
            let kick = Arc::new(Notify::new());
            let task = tokio::spawn(keep_connected(url, node, true, kick, link, pace));
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let before = asked.load(Ordering::Acquire);
            assert!((2..=8).contains(&before), "{reply:?} asked {before} times");

            // Back on another network, the relay is asked at once and not after the long wait.
            port.store(4200, Ordering::Release);
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(asked.load(Ordering::Acquire) > before, "{reply:?}");

            drop(alive);
            task.await.expect("the link's task ends");
            assert!(!server.is_finished(), "a request was not as expected");
            server.abort();
        }
    }
}
