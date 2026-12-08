use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::bencode::{BVal, BValOwned, decode};
use crate::metainfo::InfoHash;
use crate::pex::{decode_compact_v4, decode_compact_v6};

const BOOTSTRAP_NODES: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
];

const LSD_MCAST_ADDR: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
const LSD_PORT: u16 = 6771;
const MAX_STORED_PEERS_PER_TORRENT: usize = 64;
const MAX_ROUTING_NODES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactNodeInfo {
    pub id: [u8; 20],
    pub addr: SocketAddrV4,
}

impl CompactNodeInfo {
    pub fn encode_list(nodes: &[Self]) -> Vec<u8> {
        let mut out = Vec::with_capacity(nodes.len() * 26);
        for n in nodes {
            out.extend_from_slice(&n.id);
            out.extend_from_slice(&n.addr.ip().octets());
            out.extend_from_slice(&n.addr.port().to_be_bytes());
        }
        out
    }

    pub fn decode_list(raw: &[u8]) -> Vec<Self> {
        let mut out = Vec::new();
        for chunk in raw.as_chunks::<26>().0 {
            let mut id = [0u8; 20];
            id.copy_from_slice(&chunk[..20]);
            let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
            let port = u16::from_be_bytes([chunk[24], chunk[25]]);
            if port != 0 {
                out.push(Self {
                    id,
                    addr: SocketAddrV4::new(ip, port),
                });
            }
        }
        out
    }
}

pub fn xor_distance(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut out = [0u8; 20];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = a[i] ^ b[i];
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcMessage {
    Query {
        tx: Vec<u8>,
        method: String,
        args: BTreeMap<Vec<u8>, BValOwned>,
    },
    Response {
        tx: Vec<u8>,
        values: BTreeMap<Vec<u8>, BValOwned>,
    },
    Error {
        tx: Vec<u8>,
        code: i64,
        msg: String,
    },
}

impl KrpcMessage {
    pub fn encode(&self) -> Vec<u8> {
        let mut root = BTreeMap::new();
        match self {
            Self::Query { tx, method, args } => {
                root.insert(b"t".to_vec(), BValOwned::Bytes(tx.clone()));
                root.insert(b"y".to_vec(), BValOwned::bytes("q"));
                root.insert(b"q".to_vec(), BValOwned::bytes(method.as_bytes()));
                root.insert(b"a".to_vec(), BValOwned::Dict(args.clone()));
            }
            Self::Response { tx, values } => {
                root.insert(b"t".to_vec(), BValOwned::Bytes(tx.clone()));
                root.insert(b"y".to_vec(), BValOwned::bytes("r"));
                root.insert(b"r".to_vec(), BValOwned::Dict(values.clone()));
            }
            Self::Error { tx, code, msg } => {
                root.insert(b"t".to_vec(), BValOwned::Bytes(tx.clone()));
                root.insert(b"y".to_vec(), BValOwned::bytes("e"));
                root.insert(
                    b"e".to_vec(),
                    BValOwned::List(vec![
                        BValOwned::Int(*code),
                        BValOwned::bytes(msg.as_bytes()),
                    ]),
                );
            }
        }
        BValOwned::Dict(root).encode()
    }

    pub fn decode(raw: &[u8]) -> anyhow::Result<Self> {
        let val = decode(raw).context("decode KRPC bencode")?;
        let tx = val
            .dict_get(b"t")
            .and_then(BVal::as_bytes)
            .context("KRPC missing transaction id 't'")?
            .to_vec();
        let y = val
            .dict_get(b"y")
            .and_then(BVal::as_str)
            .context("KRPC missing type 'y'")?;
        match y {
            "q" => {
                let method = val
                    .dict_get(b"q")
                    .and_then(BVal::as_str)
                    .context("KRPC query missing 'q'")?
                    .to_owned();
                let args = match val.dict_get(b"a").map(BVal::to_owned_val) {
                    Some(BValOwned::Dict(d)) => d,
                    _ => BTreeMap::new(),
                };
                Ok(Self::Query { tx, method, args })
            }
            "r" => {
                let values = match val.dict_get(b"r").map(BVal::to_owned_val) {
                    Some(BValOwned::Dict(d)) => d,
                    _ => BTreeMap::new(),
                };
                Ok(Self::Response { tx, values })
            }
            "e" => {
                let list = val.dict_get(b"e").and_then(BVal::as_list);
                let code = list
                    .and_then(|l| l.first())
                    .and_then(BVal::as_int)
                    .unwrap_or(202);
                let msg = list
                    .and_then(|l| l.get(1))
                    .and_then(BVal::as_str)
                    .unwrap_or("error")
                    .to_owned();
                Ok(Self::Error { tx, code, msg })
            }
            other => bail!("unknown KRPC message type '{other}'"),
        }
    }
}

pub fn build_ping_query(tx: Vec<u8>, node_id: [u8; 20]) -> KrpcMessage {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), BValOwned::Bytes(node_id.to_vec()));
    KrpcMessage::Query {
        tx,
        method: "ping".to_owned(),
        args,
    }
}

pub fn build_find_node_query(tx: Vec<u8>, node_id: [u8; 20], target: [u8; 20]) -> KrpcMessage {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), BValOwned::Bytes(node_id.to_vec()));
    args.insert(b"target".to_vec(), BValOwned::Bytes(target.to_vec()));
    KrpcMessage::Query {
        tx,
        method: "find_node".to_owned(),
        args,
    }
}

pub fn build_get_peers_query(tx: Vec<u8>, node_id: [u8; 20], info_hash: InfoHash) -> KrpcMessage {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), BValOwned::Bytes(node_id.to_vec()));
    args.insert(
        b"info_hash".to_vec(),
        BValOwned::Bytes(info_hash.0.to_vec()),
    );
    KrpcMessage::Query {
        tx,
        method: "get_peers".to_owned(),
        args,
    }
}

pub fn build_announce_peer_query(
    tx: Vec<u8>,
    node_id: [u8; 20],
    info_hash: InfoHash,
    port: u16,
    token: Vec<u8>,
) -> KrpcMessage {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), BValOwned::Bytes(node_id.to_vec()));
    args.insert(
        b"info_hash".to_vec(),
        BValOwned::Bytes(info_hash.0.to_vec()),
    );
    args.insert(b"implied_port".to_vec(), BValOwned::Int(0));
    args.insert(b"port".to_vec(), BValOwned::Int(i64::from(port)));
    args.insert(b"token".to_vec(), BValOwned::Bytes(token));
    KrpcMessage::Query {
        tx,
        method: "announce_peer".to_owned(),
        args,
    }
}

pub struct DhtReply {
    pub peers: Vec<SocketAddr>,
    pub nodes: Vec<CompactNodeInfo>,
    pub token: Option<Vec<u8>>,
    pub sender_id: Option<[u8; 20]>,
}

pub fn parse_get_peers_reply(values: &BTreeMap<Vec<u8>, BValOwned>) -> DhtReply {
    let sender_id = match values.get(b"id".as_slice()) {
        Some(BValOwned::Bytes(b)) => b.as_slice().try_into().ok(),
        _ => None,
    };
    let token = match values.get(b"token".as_slice()) {
        Some(BValOwned::Bytes(b)) => Some(b.clone()),
        _ => None,
    };
    let mut peers = Vec::new();
    if let Some(BValOwned::List(items)) = values.get(b"values".as_slice()) {
        for item in items {
            if let BValOwned::Bytes(b) = item {
                if b.len() == 6 {
                    decode_compact_v4(b, &mut peers);
                } else if b.len() == 18 {
                    decode_compact_v6(b, &mut peers);
                }
            }
        }
    }
    let nodes = match values.get(b"nodes".as_slice()) {
        Some(BValOwned::Bytes(b)) => CompactNodeInfo::decode_list(b),
        _ => Vec::new(),
    };
    DhtReply {
        peers,
        nodes,
        token,
        sender_id,
    }
}

pub struct DhtNode {
    node_id: [u8; 20],
    socket: Arc<UdpSocket>,
    routing: Arc<RwLock<Vec<CompactNodeInfo>>>,
    stored_peers: Arc<Mutex<HashMap<InfoHash, Vec<SocketAddr>>>>,
    pending: Arc<Mutex<HashMap<Vec<u8>, oneshot::Sender<KrpcMessage>>>>,
    token_secret: [u8; 16],
    cancel: CancellationToken,
    recv_task: Mutex<Option<JoinHandle<()>>>,
}

impl DhtNode {
    pub async fn bind(bind_addr: SocketAddr) -> anyhow::Result<Arc<Self>> {
        let socket = Arc::new(UdpSocket::bind(bind_addr).await?);
        let mut node_id = [0u8; 20];
        let mut token_secret = [0u8; 16];
        {
            let mut rng = rand::thread_rng();
            rng.fill(&mut node_id);
            rng.fill(&mut token_secret);
        }
        let node = Arc::new(Self {
            node_id,
            socket,
            routing: Arc::new(RwLock::new(Vec::new())),
            stored_peers: Arc::new(Mutex::new(HashMap::new())),
            pending: Arc::new(Mutex::new(HashMap::new())),
            token_secret,
            cancel: CancellationToken::new(),
            recv_task: Mutex::new(None),
        });

        let weak = Arc::downgrade(&node);
        let task = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                let Some(me) = weak.upgrade() else {
                    break;
                };
                tokio::select! {
                    _ = me.cancel.cancelled() => break,
                    res = me.socket.recv_from(&mut buf) => {
                        match res {
                            Ok((n, src)) => {
                                me.handle_packet(&buf[..n], src).await;
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });
        *node.recv_task.lock() = Some(task);
        Ok(node)
    }

    pub fn local_addr(&self) -> anyhow::Result<SocketAddr> {
        Ok(self.socket.local_addr()?)
    }

    pub fn node_id(&self) -> [u8; 20] {
        self.node_id
    }

    pub fn add_node(&self, info: CompactNodeInfo) {
        let mut table = self.routing.write();
        if let Some(pos) = table.iter().position(|n| n.addr == info.addr) {
            table[pos] = info;
            return;
        }
        if table.len() >= MAX_ROUTING_NODES {
            table.remove(0);
        }
        table.push(info);
    }

    fn make_token(&self, addr: SocketAddr) -> Vec<u8> {
        let mut input = Vec::with_capacity(32);
        input.extend_from_slice(&self.token_secret);
        match addr.ip() {
            IpAddr::V4(v4) => input.extend_from_slice(&v4.octets()),
            IpAddr::V6(v6) => input.extend_from_slice(&v6.octets()),
        }
        let h = crate::metainfo::sha1_bytes(&input);
        h[..8].to_vec()
    }

    fn closest_nodes(&self, target: &[u8; 20], limit: usize) -> Vec<CompactNodeInfo> {
        let mut nodes = self.routing.read().clone();
        nodes.sort_by_key(|n| xor_distance(&n.id, target));
        nodes.truncate(limit);
        nodes
    }

    async fn handle_packet(&self, raw: &[u8], src: SocketAddr) {
        let Ok(msg) = KrpcMessage::decode(raw) else {
            return;
        };
        match msg {
            KrpcMessage::Response { ref tx, .. } | KrpcMessage::Error { ref tx, .. } => {
                if let Some(waiter) = self.pending.lock().remove(tx) {
                    let _ = waiter.send(msg);
                }
            }
            KrpcMessage::Query { tx, method, args } => {
                if let Some(BValOwned::Bytes(id_bytes)) = args.get(b"id".as_slice())
                    && let (Ok(id), SocketAddr::V4(v4)) = (id_bytes.as_slice().try_into(), src)
                {
                    self.add_node(CompactNodeInfo { id, addr: v4 });
                }
                let resp = self.build_query_response(&tx, &method, &args, src);
                let encoded = resp.encode();
                let _ = self.socket.send_to(&encoded, src).await;
            }
        }
    }

    fn build_query_response(
        &self,
        tx: &[u8],
        method: &str,
        args: &BTreeMap<Vec<u8>, BValOwned>,
        src: SocketAddr,
    ) -> KrpcMessage {
        let mut values = BTreeMap::new();
        values.insert(b"id".to_vec(), BValOwned::Bytes(self.node_id.to_vec()));
        match method {
            "ping" => KrpcMessage::Response {
                tx: tx.to_vec(),
                values,
            },
            "find_node" => {
                let target = match args.get(b"target".as_slice()) {
                    Some(BValOwned::Bytes(b)) => b.as_slice().try_into().unwrap_or(self.node_id),
                    _ => self.node_id,
                };
                let closest = self.closest_nodes(&target, 8);
                values.insert(
                    b"nodes".to_vec(),
                    BValOwned::Bytes(CompactNodeInfo::encode_list(&closest)),
                );
                KrpcMessage::Response {
                    tx: tx.to_vec(),
                    values,
                }
            }
            "get_peers" => {
                let ih = match args.get(b"info_hash".as_slice()) {
                    Some(BValOwned::Bytes(b)) => InfoHash::from_slice(b).ok(),
                    _ => None,
                };
                values.insert(b"token".to_vec(), BValOwned::Bytes(self.make_token(src)));
                if let Some(ih) = ih {
                    let peers = self
                        .stored_peers
                        .lock()
                        .get(&ih)
                        .cloned()
                        .unwrap_or_default();
                    if !peers.is_empty() {
                        let list = peers
                            .into_iter()
                            .filter_map(|p| match p {
                                SocketAddr::V4(v4) => {
                                    let mut b = Vec::with_capacity(6);
                                    b.extend_from_slice(&v4.ip().octets());
                                    b.extend_from_slice(&v4.port().to_be_bytes());
                                    Some(BValOwned::Bytes(b))
                                }
                                SocketAddr::V6(_) => None,
                            })
                            .collect();
                        values.insert(b"values".to_vec(), BValOwned::List(list));
                    } else {
                        let closest = self.closest_nodes(&ih.0, 8);
                        values.insert(
                            b"nodes".to_vec(),
                            BValOwned::Bytes(CompactNodeInfo::encode_list(&closest)),
                        );
                    }
                }
                KrpcMessage::Response {
                    tx: tx.to_vec(),
                    values,
                }
            }
            "announce_peer" => {
                let valid_token = matches!(
                    args.get(b"token".as_slice()),
                    Some(BValOwned::Bytes(tok)) if *tok == self.make_token(src)
                );
                if !valid_token {
                    return KrpcMessage::Error {
                        tx: tx.to_vec(),
                        code: 203,
                        msg: "invalid token".to_owned(),
                    };
                }
                if let Some(BValOwned::Bytes(b)) = args.get(b"info_hash".as_slice())
                    && let Ok(ih) = InfoHash::from_slice(b)
                {
                    let implied = matches!(
                        args.get(b"implied_port".as_slice()),
                        Some(BValOwned::Int(v)) if *v != 0
                    );
                    let port = if implied {
                        src.port()
                    } else {
                        match args.get(b"port".as_slice()) {
                            Some(BValOwned::Int(p)) => u16::try_from(*p).unwrap_or(src.port()),
                            _ => src.port(),
                        }
                    };
                    let peer_addr = SocketAddr::new(src.ip(), port);
                    let mut store = self.stored_peers.lock();
                    let list = store.entry(ih).or_default();
                    if !list.contains(&peer_addr) {
                        if list.len() >= MAX_STORED_PEERS_PER_TORRENT {
                            list.remove(0);
                        }
                        list.push(peer_addr);
                    }
                }
                KrpcMessage::Response {
                    tx: tx.to_vec(),
                    values,
                }
            }
            _ => KrpcMessage::Error {
                tx: tx.to_vec(),
                code: 204,
                msg: "method unknown".to_owned(),
            },
        }
    }

    pub async fn send_query(
        &self,
        addr: SocketAddr,
        build: impl FnOnce(Vec<u8>) -> KrpcMessage,
        timeout_dur: Duration,
    ) -> anyhow::Result<KrpcMessage> {
        let tx = {
            let mut rng = rand::thread_rng();
            let id: u32 = rng.r#gen();
            id.to_be_bytes().to_vec()
        };
        let msg = build(tx.clone());
        let encoded = msg.encode();
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().insert(tx.clone(), sender);
        if let Err(e) = self.socket.send_to(&encoded, addr).await {
            self.pending.lock().remove(&tx);
            return Err(e.into());
        }
        match tokio::time::timeout(timeout_dur, receiver).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => bail!("DHT query channel dropped"),
            Err(_) => {
                self.pending.lock().remove(&tx);
                bail!("DHT query to {addr} timed out");
            }
        }
    }

    pub async fn bootstrap(&self) {
        let mut seeds = Vec::new();
        for host in BOOTSTRAP_NODES {
            if let Ok(resolved) = tokio::net::lookup_host(host).await {
                for addr in resolved {
                    if addr.is_ipv4() {
                        seeds.push(addr);
                        break;
                    }
                }
            }
        }
        for addr in seeds {
            let my_id = self.node_id;
            if let Ok(KrpcMessage::Response { values, .. }) = self
                .send_query(
                    addr,
                    |tx| build_find_node_query(tx, my_id, my_id),
                    Duration::from_millis(800),
                )
                .await
            {
                let reply = parse_get_peers_reply(&values);
                for n in reply.nodes {
                    self.add_node(n);
                }
            }
        }
    }

    pub async fn lookup_peers(
        &self,
        info_hash: InfoHash,
        announce_port: Option<u16>,
        extra_seeds: &[SocketAddr],
        max_duration: Duration,
    ) -> Vec<SocketAddr> {
        let deadline = Instant::now() + max_duration;
        let mut found_peers: Vec<SocketAddr> = Vec::new();
        let mut queried: HashSet<SocketAddr> = HashSet::new();
        let mut frontier: Vec<SocketAddr> = self
            .closest_nodes(&info_hash.0, 16)
            .into_iter()
            .map(|n| SocketAddr::V4(n.addr))
            .collect();
        for &seed in extra_seeds {
            if !frontier.contains(&seed) {
                frontier.push(seed);
            }
        }
        if frontier.is_empty() {
            for host in BOOTSTRAP_NODES {
                if let Ok(resolved) = tokio::net::lookup_host(host).await {
                    for a in resolved {
                        if a.is_ipv4() && !frontier.contains(&a) {
                            frontier.push(a);
                            break;
                        }
                    }
                }
            }
        }

        let my_id = self.node_id;
        for _round in 0..4 {
            if Instant::now() >= deadline {
                break;
            }
            let batch: Vec<SocketAddr> = frontier
                .iter()
                .copied()
                .filter(|a| !queried.contains(a))
                .take(8)
                .collect();
            if batch.is_empty() {
                break;
            }
            for addr in &batch {
                queried.insert(*addr);
            }

            let futs = batch.into_iter().map(|addr| async move {
                let res = self
                    .send_query(
                        addr,
                        |tx| build_get_peers_query(tx, my_id, info_hash),
                        Duration::from_millis(750),
                    )
                    .await;
                (addr, res)
            });
            let results = futures::future::join_all(futs).await;
            for (addr, res) in results {
                let Ok(KrpcMessage::Response { values, .. }) = res else {
                    continue;
                };
                let reply = parse_get_peers_reply(&values);
                if let (Some(sid), SocketAddr::V4(v4)) = (reply.sender_id, addr) {
                    self.add_node(CompactNodeInfo { id: sid, addr: v4 });
                }
                for p in reply.peers {
                    if !found_peers.contains(&p) {
                        found_peers.push(p);
                    }
                }
                for n in reply.nodes {
                    let na = SocketAddr::V4(n.addr);
                    self.add_node(n);
                    if !queried.contains(&na) && !frontier.contains(&na) {
                        frontier.push(na);
                    }
                }
                if let (Some(port), Some(token)) = (announce_port, reply.token) {
                    let _ = self
                        .send_query(
                            addr,
                            |tx| build_announce_peer_query(tx, my_id, info_hash, port, token),
                            Duration::from_millis(500),
                        )
                        .await;
                }
            }
        }
        found_peers
    }

    pub fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(task) = self.recv_task.lock().take() {
            task.abort();
        }
    }
}

pub struct LsdHandle {
    cancel: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl LsdHandle {
    pub async fn start(
        listen_port: u16,
        on_peer: Arc<dyn Fn(InfoHash, SocketAddr) + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let sock = UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, LSD_PORT))).await?;
        let _ = sock.join_multicast_v4(LSD_MCAST_ADDR, Ipv4Addr::UNSPECIFIED);
        let cancel = CancellationToken::new();
        let c2 = cancel.clone();
        let task = tokio::spawn(async move {
            let mut buf = vec![0u8; 2048];
            loop {
                tokio::select! {
                    _ = c2.cancelled() => break,
                    res = sock.recv_from(&mut buf) => {
                        let Ok((n, src)) = res else { break; };
                        let text = String::from_utf8_lossy(&buf[..n]);
                        if let Some((ih, port)) = parse_lsd_announce(&text)
                            && port != listen_port
                        {
                            on_peer(ih, SocketAddr::new(src.ip(), port));
                        }
                    }
                }
            }
        });
        Ok(Self {
            cancel,
            task: Mutex::new(Some(task)),
        })
    }

    pub async fn announce(listen_port: u16, info_hash: InfoHash) {
        let Ok(sock) = UdpSocket::bind("0.0.0.0:0").await else {
            return;
        };
        let msg = format!(
            "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: {listen_port}\r\nInfohash: {}\r\n\r\n",
            info_hash.to_hex()
        );
        let _ = sock
            .send_to(msg.as_bytes(), SocketAddr::from((LSD_MCAST_ADDR, LSD_PORT)))
            .await;
    }

    pub fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(t) = self.task.lock().take() {
            t.abort();
        }
    }
}

fn parse_lsd_announce(text: &str) -> Option<(InfoHash, u16)> {
    let mut port: Option<u16> = None;
    let mut ih: Option<InfoHash> = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(v) = trimmed
            .strip_prefix("Port:")
            .or_else(|| trimmed.strip_prefix("port:"))
        {
            port = v.trim().parse::<u16>().ok();
        } else if let Some(v) = trimmed
            .strip_prefix("Infohash:")
            .or_else(|| trimmed.strip_prefix("infohash:"))
        {
            ih = InfoHash::from_hex(v.trim()).ok();
        }
    }
    Some((ih?, port?))
}

// Keep unused Bytes import out if unneeded
#[allow(dead_code)]
fn _bytes_marker(_: Bytes) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn krpc_and_compact_node_encode_decode() {
        let nid = [0x11; 20];
        let ih = InfoHash([0x22; 20]);
        let q = build_get_peers_query(b"aa".to_vec(), nid, ih);
        let dec = KrpcMessage::decode(&q.encode()).unwrap();
        assert_eq!(dec, q);

        let nodes = vec![CompactNodeInfo {
            id: [0x33; 20],
            addr: "127.0.0.1:6881".parse().unwrap(),
        }];
        let raw_nodes = CompactNodeInfo::encode_list(&nodes);
        assert_eq!(raw_nodes.len(), 26);
        assert_eq!(CompactNodeInfo::decode_list(&raw_nodes), nodes);

        // IPv4 (6-byte) and IPv6 (18-byte) values in get_peers reply
        let mut v6_bytes = vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        v6_bytes.extend_from_slice(&6882u16.to_be_bytes());
        let mut r = BTreeMap::new();
        r.insert(
            b"values".to_vec(),
            BValOwned::List(vec![
                BValOwned::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1]),
                BValOwned::Bytes(v6_bytes),
            ]),
        );
        let parsed = parse_get_peers_reply(&r);
        assert_eq!(
            parsed.peers,
            vec![
                "127.0.0.1:6881".parse().unwrap(),
                "[2001:db8::1]:6882".parse().unwrap(),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn iterative_loopback_dht_node_exchange() {
        let node_a = DhtNode::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let node_b = DhtNode::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let node_c = DhtNode::bind("127.0.0.1:0".parse().unwrap()).await.unwrap();

        let addr_b = node_b.local_addr().unwrap();
        let addr_c = node_c.local_addr().unwrap();

        // A knows B, B knows C, and C has a peer stored for `ih`.
        let SocketAddr::V4(b_v4) = addr_b else {
            panic!()
        };
        let SocketAddr::V4(c_v4) = addr_c else {
            panic!()
        };
        node_a.add_node(CompactNodeInfo {
            id: node_b.node_id(),
            addr: b_v4,
        });
        node_b.add_node(CompactNodeInfo {
            id: node_c.node_id(),
            addr: c_v4,
        });

        let ih = InfoHash([0x55; 20]);
        let expected_peer: SocketAddr = "127.0.0.1:51413".parse().unwrap();

        // Announce peer to C using token from C's get_peers
        let reply = tokio::time::timeout(
            Duration::from_secs(3),
            node_b.send_query(
                addr_c,
                |tx| build_get_peers_query(tx, node_b.node_id(), ih),
                Duration::from_secs(2),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let KrpcMessage::Response { values, .. } = reply else {
            panic!("expected KRPC response");
        };
        let token = parse_get_peers_reply(&values).token.unwrap();
        let ann_reply = tokio::time::timeout(
            Duration::from_secs(3),
            node_b.send_query(
                addr_c,
                |tx| build_announce_peer_query(tx, node_b.node_id(), ih, 51413, token),
                Duration::from_secs(2),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(ann_reply, KrpcMessage::Response { .. }));

        // Now A iteratively queries B -> discovers C -> gets peer 127.0.0.1:51413!
        let found = tokio::time::timeout(
            Duration::from_secs(5),
            node_a.lookup_peers(ih, None, &[addr_b], Duration::from_secs(3)),
        )
        .await
        .unwrap();
        assert!(found.contains(&expected_peer), "found peers: {found:?}");

        node_a.shutdown();
        node_b.shutdown();
        node_c.shutdown();
    }
}
