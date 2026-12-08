use std::net::{IpAddr, SocketAddr};
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::Request;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use url::Url;

use crate::bencode::{BVal, decode};
use crate::metainfo::InfoHash;
use crate::pex::{decode_compact_v4, decode_compact_v6};

const MAX_TRACKER_BODY: usize = 512 * 1024;
const DEFAULT_TRACKER_TIMEOUT: Duration = Duration::from_secs(10);

type Https = HttpsConnector<HttpConnector>;
type HttpClient = Client<Https, Empty<Bytes>>;

static TRACKER_HTTP_CLIENT: LazyLock<HttpClient> = LazyLock::new(|| {
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
    Client::builder(TokioExecutor::new()).build(https)
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackerEvent {
    None,
    Started,
    Stopped,
    Completed,
}

impl TrackerEvent {
    pub fn as_str(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Started => Some("started"),
            Self::Stopped => Some("stopped"),
            Self::Completed => Some("completed"),
        }
    }

    pub fn as_udp_id(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Completed => 1,
            Self::Started => 2,
            Self::Stopped => 3,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AnnounceParams {
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: TrackerEvent,
    pub numwant: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackerResponse {
    pub interval_secs: u64,
    pub min_interval_secs: Option<u64>,
    pub peers: Vec<SocketAddr>,
}

pub fn build_http_announce_url(
    tracker_url: &str,
    params: &AnnounceParams,
) -> anyhow::Result<String> {
    let parsed =
        Url::parse(tracker_url).with_context(|| format!("invalid tracker URL: {tracker_url}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("unsupported HTTP tracker scheme: {}", parsed.scheme());
    }
    let sep = if tracker_url.contains('?') { '&' } else { '?' };
    let ih_enc = percent_encode_bytes(&params.info_hash.0);
    let pid_enc = percent_encode_bytes(&params.peer_id);
    let mut url = format!(
        "{tracker_url}{sep}info_hash={ih_enc}&peer_id={pid_enc}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}",
        params.port, params.uploaded, params.downloaded, params.left, params.numwant
    );
    if let Some(ev) = params.event.as_str() {
        url.push_str("&event=");
        url.push_str(ev);
    }
    Ok(url)
}

pub fn percent_encode_bytes(raw: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(raw.len() * 3);
    for &b in raw {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 0x0f) as usize]));
        }
    }
    out
}

pub fn parse_http_tracker_response(body: &[u8]) -> anyhow::Result<TrackerResponse> {
    let val = decode(body).context("decode HTTP tracker bencode response")?;
    if let Some(failure) = val.dict_get(b"failure reason").and_then(BVal::as_str) {
        bail!("tracker failure: {failure}");
    }
    let interval_secs = val
        .dict_get(b"interval")
        .and_then(BVal::as_int)
        .and_then(|v| u64::try_from(v).ok())
        .unwrap_or(1800)
        .max(30);
    let min_interval_secs = val
        .dict_get(b"min interval")
        .and_then(BVal::as_int)
        .and_then(|v| u64::try_from(v).ok());

    let mut peers = Vec::new();
    if let Some(peers_val) = val.dict_get(b"peers") {
        if let Some(compact) = peers_val.as_bytes() {
            decode_compact_v4(compact, &mut peers);
        } else if let Some(list) = peers_val.as_list() {
            for item in list {
                let Some(ip_str) = item.dict_get(b"ip").and_then(BVal::as_str) else {
                    continue;
                };
                let Some(port_i64) = item.dict_get(b"port").and_then(BVal::as_int) else {
                    continue;
                };
                if let (Ok(ip), Ok(port)) = (ip_str.parse::<IpAddr>(), u16::try_from(port_i64))
                    && port != 0
                {
                    let addr = SocketAddr::new(ip, port);
                    if !peers.contains(&addr) {
                        peers.push(addr);
                    }
                }
            }
        }
    }
    if let Some(peers6) = val.dict_get(b"peers6").and_then(BVal::as_bytes) {
        decode_compact_v6(peers6, &mut peers);
    }

    Ok(TrackerResponse {
        interval_secs,
        min_interval_secs,
        peers,
    })
}

pub async fn announce_http(
    tracker_url: &str,
    params: &AnnounceParams,
    timeout_dur: Option<Duration>,
) -> anyhow::Result<TrackerResponse> {
    let url = build_http_announce_url(tracker_url, params)?;
    let req = Request::builder()
        .method("GET")
        .uri(&url)
        .header("user-agent", "peartube-bt/0.1")
        .body(Empty::new())
        .context("build tracker HTTP request")?;

    let dur = timeout_dur.unwrap_or(DEFAULT_TRACKER_TIMEOUT);
    let resp = tokio::time::timeout(dur, TRACKER_HTTP_CLIENT.request(req))
        .await
        .context("HTTP tracker request timed out")?
        .context("HTTP tracker request failed")?;
    let status = resp.status();
    if !status.is_success() {
        bail!("HTTP tracker returned status {status}");
    }
    let limited = Limited::new(resp.into_body(), MAX_TRACKER_BODY);
    let collected = tokio::time::timeout(dur, limited.collect())
        .await
        .context("HTTP tracker body timed out")?
        .map_err(|e| anyhow::anyhow!("HTTP tracker body read failed: {e}"))?
        .to_bytes();
    parse_http_tracker_response(&collected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::convert::Infallible;
    use std::sync::{Arc, Mutex};

    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    use crate::bencode::BValOwned;

    #[test]
    fn parses_compact_and_dict_tracker_responses() {
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BValOwned::Int(900));
        dict.insert(
            b"peers".to_vec(),
            BValOwned::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1, 10, 0, 0, 2, 0xc8, 0xd5]),
        );
        let enc = BValOwned::Dict(dict).encode();
        let parsed = parse_http_tracker_response(&enc).unwrap();
        assert_eq!(parsed.interval_secs, 900);
        assert_eq!(
            parsed.peers,
            vec![
                "127.0.0.1:6881".parse().unwrap(),
                "10.0.0.2:51413".parse().unwrap(),
            ]
        );

        let mut p1 = BTreeMap::new();
        p1.insert(b"ip".to_vec(), BValOwned::bytes("192.168.1.10"));
        p1.insert(b"port".to_vec(), BValOwned::Int(6889));
        let mut dict2 = BTreeMap::new();
        dict2.insert(b"interval".to_vec(), BValOwned::Int(600));
        dict2.insert(
            b"peers".to_vec(),
            BValOwned::List(vec![BValOwned::Dict(p1)]),
        );
        let parsed2 = parse_http_tracker_response(&BValOwned::Dict(dict2).encode()).unwrap();
        assert_eq!(parsed2.peers, vec!["192.168.1.10:6889".parse().unwrap()]);
    }

    #[test]
    fn https_announce_url_and_peers6_compact_parsing() {
        let params = AnnounceParams {
            info_hash: InfoHash([0xaa; 20]),
            peer_id: [0xbb; 20],
            port: 6881,
            uploaded: 10,
            downloaded: 20,
            left: 30,
            event: TrackerEvent::Started,
            numwant: 50,
        };
        let url = build_http_announce_url("https://tracker.example.com/announce?pass=1", &params)
            .unwrap();
        assert!(url.starts_with("https://tracker.example.com/announce?pass=1&info_hash="));
        assert!(url.contains("&compact=1&numwant=50&event=started"));

        let mut peers6 = vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        peers6.extend_from_slice(&6889u16.to_be_bytes());
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BValOwned::Int(300));
        dict.insert(b"peers6".to_vec(), BValOwned::Bytes(peers6));
        let parsed = parse_http_tracker_response(&BValOwned::Dict(dict).encode()).unwrap();
        assert_eq!(parsed.peers, vec!["[2001:db8::1]:6889".parse().unwrap()]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn mock_hyper_http_tracker_announce() {
        let seen_uri = Arc::new(Mutex::new(String::new()));
        let seen_c = Arc::clone(&seen_uri);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let srv = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let seen = Arc::clone(&seen_c);
                    async move {
                        *seen.lock().unwrap() = req.uri().to_string();
                        let mut d = BTreeMap::new();
                        d.insert(b"interval".to_vec(), BValOwned::Int(120));
                        d.insert(
                            b"peers".to_vec(),
                            BValOwned::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1]),
                        );
                        let body = Bytes::from(BValOwned::Dict(d).encode());
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(body))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            }
        });

        let params = AnnounceParams {
            info_hash: InfoHash([0x12; 20]),
            peer_id: [0x34; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            event: TrackerEvent::Started,
            numwant: 50,
        };
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            announce_http(
                &format!("http://127.0.0.1:{port}/announce"),
                &params,
                Some(Duration::from_secs(3)),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(resp.interval_secs, 120);
        assert_eq!(resp.peers, vec!["127.0.0.1:6881".parse().unwrap()]);
        let uri = seen_uri.lock().unwrap().clone();
        assert!(uri.contains("compact=1"));
        assert!(uri.contains("event=started"));
        srv.abort();
    }
}
