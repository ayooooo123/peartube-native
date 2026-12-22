//! `src/external/home-relay.js`: keeps this node connected to the Home relay over the LAN, so that a
//! search asks the relay at once. The public DHT may not connect the two: a relay behind another NAT
//! or a VPN fails to punch, and mDNS does not leave a subnet.
//!
//! The relay's `/v1/status` gives its LAN endpoint, read again before each dial because the port
//! changes on a restart. It is dialed only when it is the host of the configured URL: a status
//! cannot point this node at another address. Nothing here is awaited by a search, and with no Home
//! relay URL set nothing runs.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::node::meta_helpers::parse_hex32;
use crate::node::network::HomeRelayEndpoint;

use super::http_client::{HttpFetchOptions, http_json, parse_http_url};
use super::store::HomeRelayConfig;
use super::{ExternalError, NodeGetter, lock};

const RETRY_MIN: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(60);
const STATUS_TIMEOUT_MS: u64 = 5_000;
/// A connection that lasted this long starts the backoff again when it closes.
const STABLE: Duration = Duration::from_secs(30);

/// An open connection to the Home relay.
pub struct HomeRelayConnection {
    /// The relay's proven key.
    pub key: [u8; 32],
    /// Ends when the connection closes.
    pub closed: BoxFuture<'static, ()>,
}

#[derive(Default)]
pub(super) struct HomeRelayLink {
    state: Mutex<LinkState>,
    /// Ends the backoff's wait: the node or the configuration changed.
    kick: Arc<Notify>,
}

#[derive(Default)]
struct LinkState {
    target: Option<HomeRelayConfig>,
    task: Option<JoinHandle<()>>,
}

impl HomeRelayLink {
    /// `update()`: follows the setting, and dials at once unless a connection is open or a dial runs.
    /// Called when the node starts and when the configuration changes.
    pub(super) fn update(&self, config: &HomeRelayConfig, node: &NodeGetter, allow_private: bool) {
        let next = (config.enabled && !config.url.is_empty()).then(|| config.clone());
        let mut state = lock(&self.state);
        if state.target == next {
            self.kick.notify_one();
            return;
        }
        if let Some(task) = state.task.take() {
            task.abort();
        }
        state.task = next.clone().map(|config| {
            tokio::spawn(keep_connected(
                config,
                Arc::clone(node),
                allow_private,
                Arc::clone(&self.kick),
            ))
        });
        state.target = next;
    }

    /// `close()`: stops dialing. An open connection stays: something may be playing from it.
    pub(super) fn close(&self) {
        let mut state = lock(&self.state);
        state.target = None;
        if let Some(task) = state.task.take() {
            task.abort();
        }
    }
}

impl Drop for HomeRelayLink {
    fn drop(&mut self) {
        self.close();
    }
}

async fn keep_connected(
    config: HomeRelayConfig,
    node: NodeGetter,
    allow_private: bool,
    kick: Arc<Notify>,
) {
    let mut wait = RETRY_MIN;
    let mut last_key = None;
    let mut reported = String::new();
    loop {
        let reason = match connect(&config, &node, allow_private, last_key).await {
            Ok(Some(connection)) => {
                last_key = Some(connection.key);
                let opened = Instant::now();
                connection.closed.await;
                if opened.elapsed() >= STABLE {
                    wait = RETRY_MIN;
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
        tokio::select! {
            () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY_MAX),
            () = kick.notified() => wait = RETRY_MIN,
        }
    }
}

async fn connect(
    config: &HomeRelayConfig,
    node: &NodeGetter,
    allow_private: bool,
    last_key: Option<[u8; 32]>,
) -> Result<Option<HomeRelayConnection>, ExternalError> {
    // Without LAN discovery there is no socket to dial from, and private routing dials no address
    // directly.
    let ready = || node().filter(|node| !node.private_routing() && node.has_lan());
    if ready().is_none() {
        return Ok(None);
    }
    let base = config.url.trim_end_matches('/');
    let response = http_json(
        &format!("{base}/v1/status"),
        HttpFetchOptions {
            headers: auth_headers(&config.api_token),
            timeout_ms: STATUS_TIMEOUT_MS,
            allow_private,
            allow_lan: true,
            ..Default::default()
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
    if !addresses_of(base).await?.contains(endpoint.address.ip()) {
        return Err(ExternalError::bad_gateway(
            "Home relay names a LAN address other than its own",
        ));
    }
    let Some(node) = ready() else {
        return Ok(None);
    };
    Ok(node.connect_home_relay(endpoint).await)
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

async fn addresses_of(base: &str) -> Result<Vec<Ipv4Addr>, ExternalError> {
    let url = parse_http_url(base)?;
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
