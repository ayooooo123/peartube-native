use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use bytes::{BufMut, BytesMut};
use rand::Rng;
use tokio::net::UdpSocket;
use url::Url;

use crate::pex::decode_compact_v4;
use crate::tracker_http::{AnnounceParams, TrackerResponse};

const UDP_MAGIC_PROTOCOL_ID: u64 = 0x417_2710_1980;
const ACTION_CONNECT: u32 = 0;
const ACTION_ANNOUNCE: u32 = 1;
const ACTION_ERROR: u32 = 3;
const MAX_UDP_ATTEMPTS: u32 = 3;

pub fn encode_connect_req(transaction_id: u32) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[0..8].copy_from_slice(&UDP_MAGIC_PROTOCOL_ID.to_be_bytes());
    buf[8..12].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
    buf[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    buf
}

pub fn decode_connect_resp(buf: &[u8], expected_tx: u32) -> anyhow::Result<u64> {
    if buf.len() < 16 {
        bail!("UDP tracker connect response too short: {}", buf.len());
    }
    let action = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let tx = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if action == ACTION_ERROR {
        let msg = String::from_utf8_lossy(&buf[8..]);
        bail!("UDP tracker connect error: {msg}");
    }
    if action != ACTION_CONNECT {
        bail!("unexpected UDP connect response action {action}");
    }
    if tx != expected_tx {
        bail!("UDP connect transaction_id mismatch");
    }
    Ok(u64::from_be_bytes([
        buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
    ]))
}

pub fn encode_announce_req(
    connection_id: u64,
    transaction_id: u32,
    params: &AnnounceParams,
    key: u32,
) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(98);
    buf.put_u64(connection_id);
    buf.put_u32(ACTION_ANNOUNCE);
    buf.put_u32(transaction_id);
    buf.extend_from_slice(&params.info_hash.0);
    buf.extend_from_slice(&params.peer_id);
    buf.put_u64(params.downloaded);
    buf.put_u64(params.left);
    buf.put_u64(params.uploaded);
    buf.put_u32(params.event.as_udp_id());
    buf.put_u32(0); // IP = 0 (default)
    buf.put_u32(key);
    buf.put_i32(i32::try_from(params.numwant).unwrap_or(50));
    buf.put_u16(params.port);
    buf.to_vec()
}

pub fn decode_announce_resp(buf: &[u8], expected_tx: u32) -> anyhow::Result<TrackerResponse> {
    if buf.len() < 8 {
        bail!("UDP announce response too short: {}", buf.len());
    }
    let action = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let tx = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if action == ACTION_ERROR {
        let msg = String::from_utf8_lossy(&buf[8..]);
        bail!("UDP tracker announce error: {msg}");
    }
    if action != ACTION_ANNOUNCE {
        bail!("unexpected UDP announce action {action}");
    }
    if tx != expected_tx {
        bail!("UDP announce transaction_id mismatch");
    }
    if buf.len() < 20 {
        bail!("UDP announce response missing header fields");
    }
    let interval_secs = u64::from(u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]])).max(30);
    let mut peers = Vec::new();
    decode_compact_v4(&buf[20..], &mut peers);
    Ok(TrackerResponse {
        interval_secs,
        min_interval_secs: None,
        peers,
    })
}

pub async fn announce_udp(
    tracker_url: &str,
    params: &AnnounceParams,
    timeout_dur: Option<Duration>,
) -> anyhow::Result<TrackerResponse> {
    let parsed = Url::parse(tracker_url)
        .with_context(|| format!("invalid UDP tracker URL: {tracker_url}"))?;
    if parsed.scheme() != "udp" {
        bail!("expected udp scheme, got {}", parsed.scheme());
    }
    let host = parsed.host_str().context("UDP tracker missing host")?;
    let port = parsed.port().unwrap_or(80);
    let target = format!("{host}:{port}");
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(&target)
        .await
        .with_context(|| format!("DNS lookup failed for {target}"))?
        .collect();
    let remote = addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.first())
        .copied()
        .context("no resolved address for UDP tracker")?;

    let bind_addr = if remote.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let sock = UdpSocket::bind(bind_addr).await?;
    sock.connect(remote).await?;

    let total_budget = timeout_dur.unwrap_or_else(|| Duration::from_secs(45));
    let deadline = Instant::now() + total_budget;
    let conn_id = udp_connect_with_retry(&sock, deadline, timeout_dur.is_some()).await?;
    udp_announce_with_retry(&sock, conn_id, params, deadline, timeout_dur.is_some()).await
}

fn attempt_wait(attempt: u32, deadline: Instant, short_budget: bool) -> Option<Duration> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return None;
    }
    // BEP-15 specifies 15 * 2^n seconds; under a caller-supplied short timeout budget,
    // cap early attempts so retries can actually run before `deadline`.
    let bep15 = Duration::from_secs(15u64 << attempt.min(3));
    if short_budget && attempt + 1 < MAX_UDP_ATTEMPTS {
        let cap = (rem / 2).max(Duration::from_millis(250));
        Some(bep15.min(cap).min(rem))
    } else {
        Some(bep15.min(rem))
    }
}

async fn udp_connect_with_retry(
    sock: &UdpSocket,
    deadline: Instant,
    short_budget: bool,
) -> anyhow::Result<u64> {
    let mut recv_buf = [0u8; 4096];
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..MAX_UDP_ATTEMPTS {
        let Some(wait) = attempt_wait(attempt, deadline, short_budget) else {
            break;
        };
        let tx: u32 = rand::thread_rng().r#gen();
        let pkt = encode_connect_req(tx);
        sock.send(&pkt).await?;
        match tokio::time::timeout(wait, sock.recv(&mut recv_buf)).await {
            Ok(Ok(n)) => match decode_connect_resp(&recv_buf[..n], tx) {
                Ok(cid) => return Ok(cid),
                Err(e) => last_err = Some(e),
            },
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => {
                last_err = Some(anyhow::anyhow!("UDP tracker connect timed out"));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("UDP tracker connect timed out")))
}

async fn udp_announce_with_retry(
    sock: &UdpSocket,
    conn_id: u64,
    params: &AnnounceParams,
    deadline: Instant,
    short_budget: bool,
) -> anyhow::Result<TrackerResponse> {
    let mut recv_buf = [0u8; 4096];
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..MAX_UDP_ATTEMPTS {
        let Some(wait) = attempt_wait(attempt, deadline, short_budget) else {
            break;
        };
        let (tx, key): (u32, u32) = {
            let mut rng = rand::thread_rng();
            (rng.r#gen(), rng.r#gen())
        };
        let pkt = encode_announce_req(conn_id, tx, params, key);
        sock.send(&pkt).await?;
        match tokio::time::timeout(wait, sock.recv(&mut recv_buf)).await {
            Ok(Ok(n)) => match decode_announce_resp(&recv_buf[..n], tx) {
                Ok(resp) => return Ok(resp),
                Err(e) => last_err = Some(e),
            },
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => {
                last_err = Some(anyhow::anyhow!("UDP tracker announce timed out"));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("UDP tracker announce timed out")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::InfoHash;
    use crate::tracker_http::TrackerEvent;

    #[test]
    fn udp_packet_encode_decode_round_trip() {
        let req = encode_connect_req(0x1122_3344);
        assert_eq!(req.len(), 16);
        assert_eq!(&req[0..8], &UDP_MAGIC_PROTOCOL_ID.to_be_bytes());

        let mut conn_resp = [0u8; 16];
        conn_resp[0..4].copy_from_slice(&0u32.to_be_bytes());
        conn_resp[4..8].copy_from_slice(&0x1122_3344u32.to_be_bytes());
        conn_resp[8..16].copy_from_slice(&0xdead_beef_cafe_babau64.to_be_bytes());
        assert_eq!(
            decode_connect_resp(&conn_resp, 0x1122_3344).unwrap(),
            0xdead_beef_cafe_baba
        );

        let params = AnnounceParams {
            info_hash: InfoHash([0xaa; 20]),
            peer_id: [0xbb; 20],
            port: 6881,
            uploaded: 100,
            downloaded: 200,
            left: 300,
            event: TrackerEvent::Started,
            numwant: 50,
        };
        let ann_req = encode_announce_req(0xdead_beef_cafe_baba, 0x5566_7788, &params, 99);
        assert_eq!(ann_req.len(), 98);

        let mut ann_resp = BytesMut::new();
        ann_resp.put_u32(1);
        ann_resp.put_u32(0x5566_7788);
        ann_resp.put_u32(600);
        ann_resp.put_u32(3); // leechers
        ann_resp.put_u32(12); // seeders
        ann_resp.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
        let parsed = decode_announce_resp(&ann_resp, 0x5566_7788).unwrap();
        assert_eq!(parsed.interval_secs, 600);
        assert_eq!(parsed.peers, vec!["127.0.0.1:6881".parse().unwrap()]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn udp_loopback_connect_and_announce() {
        let srv_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = srv_sock.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let (n1, src1) = srv_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n1, 16);
            let tx1 = &buf[12..16];
            let mut r1 = [0u8; 16];
            r1[0..4].copy_from_slice(&0u32.to_be_bytes());
            r1[4..8].copy_from_slice(tx1);
            r1[8..16].copy_from_slice(&0x0102_0304_0506_0708u64.to_be_bytes());
            srv_sock.send_to(&r1, src1).await.unwrap();

            let (n2, src2) = srv_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n2, 98);
            let tx2 = &buf[12..16];
            let mut r2 = BytesMut::new();
            r2.put_u32(1);
            r2.extend_from_slice(tx2);
            r2.put_u32(180);
            r2.put_u32(1);
            r2.put_u32(2);
            r2.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe2]);
            srv_sock.send_to(&r2, src2).await.unwrap();
        });

        let params = AnnounceParams {
            info_hash: InfoHash([0x11; 20]),
            peer_id: [0x22; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 512,
            event: TrackerEvent::Started,
            numwant: 50,
        };
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            announce_udp(
                &format!("udp://127.0.0.1:{port}/announce"),
                &params,
                Some(Duration::from_secs(3)),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(resp.peers, vec!["127.0.0.1:6882".parse().unwrap()]);
        srv.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn udp_retries_after_dropped_connect_packet() {
        let srv_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = srv_sock.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            // Drop first connect packet intentionally
            let _ = srv_sock.recv_from(&mut buf).await.unwrap();

            // Respond on retry
            let (n1, src1) = srv_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n1, 16);
            let tx1 = &buf[12..16];
            let mut r1 = [0u8; 16];
            r1[0..4].copy_from_slice(&0u32.to_be_bytes());
            r1[4..8].copy_from_slice(tx1);
            r1[8..16].copy_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
            srv_sock.send_to(&r1, src1).await.unwrap();

            let (n2, src2) = srv_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n2, 98);
            let tx2 = &buf[12..16];
            let mut r2 = BytesMut::new();
            r2.put_u32(1);
            r2.extend_from_slice(tx2);
            r2.put_u32(120);
            r2.put_u32(0);
            r2.put_u32(1);
            r2.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe3]);
            srv_sock.send_to(&r2, src2).await.unwrap();
        });

        let params = AnnounceParams {
            info_hash: InfoHash([0x22; 20]),
            peer_id: [0x33; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 512,
            event: TrackerEvent::Started,
            numwant: 50,
        };
        let resp = tokio::time::timeout(
            Duration::from_secs(6),
            announce_udp(
                &format!("udp://127.0.0.1:{port}/announce"),
                &params,
                Some(Duration::from_secs(4)),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(resp.peers, vec!["127.0.0.1:6883".parse().unwrap()]);
        srv.abort();
    }
}
