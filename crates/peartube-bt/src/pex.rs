use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use bytes::Bytes;

use crate::bencode::{BVal, BValOwned, decode};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PexMessage {
    pub added: Vec<SocketAddr>,
    pub dropped: Vec<SocketAddr>,
}

impl PexMessage {
    pub fn encode(&self) -> Bytes {
        let mut added4 = Vec::new();
        let mut added6 = Vec::new();
        for addr in &self.added {
            encode_compact_addr(*addr, &mut added4, &mut added6);
        }
        let mut dropped4 = Vec::new();
        let mut dropped6 = Vec::new();
        for addr in &self.dropped {
            encode_compact_addr(*addr, &mut dropped4, &mut dropped6);
        }

        let mut dict = BTreeMap::new();
        if !added4.is_empty() {
            dict.insert(
                b"added.f".to_vec(),
                BValOwned::Bytes(vec![0u8; added4.len() / 6]),
            );
            dict.insert(b"added".to_vec(), BValOwned::Bytes(added4));
        }
        if !added6.is_empty() {
            dict.insert(
                b"added6.f".to_vec(),
                BValOwned::Bytes(vec![0u8; added6.len() / 18]),
            );
            dict.insert(b"added6".to_vec(), BValOwned::Bytes(added6));
        }
        if !dropped4.is_empty() {
            dict.insert(b"dropped".to_vec(), BValOwned::Bytes(dropped4));
        }
        if !dropped6.is_empty() {
            dict.insert(b"dropped6".to_vec(), BValOwned::Bytes(dropped6));
        }
        Bytes::from(BValOwned::Dict(dict).encode())
    }

    pub fn decode(payload: &[u8]) -> anyhow::Result<Self> {
        let val = decode(payload)?;
        let mut added = Vec::new();
        if let Some(b) = val.dict_get(b"added").and_then(BVal::as_bytes) {
            decode_compact_v4(b, &mut added);
        }
        if let Some(b) = val.dict_get(b"added6").and_then(BVal::as_bytes) {
            decode_compact_v6(b, &mut added);
        }
        let mut dropped = Vec::new();
        if let Some(b) = val.dict_get(b"dropped").and_then(BVal::as_bytes) {
            decode_compact_v4(b, &mut dropped);
        }
        if let Some(b) = val.dict_get(b"dropped6").and_then(BVal::as_bytes) {
            decode_compact_v6(b, &mut dropped);
        }
        Ok(Self { added, dropped })
    }
}

pub fn encode_compact_addr(addr: SocketAddr, v4_out: &mut Vec<u8>, v6_out: &mut Vec<u8>) {
    match addr {
        SocketAddr::V4(v4) => {
            v4_out.extend_from_slice(&v4.ip().octets());
            v4_out.extend_from_slice(&v4.port().to_be_bytes());
        }
        SocketAddr::V6(v6) => {
            v6_out.extend_from_slice(&v6.ip().octets());
            v6_out.extend_from_slice(&v6.port().to_be_bytes());
        }
    }
}

pub fn decode_compact_v4(bytes: &[u8], out: &mut Vec<SocketAddr>) {
    for chunk in bytes.as_chunks::<6>().0 {
        let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        if port != 0 {
            let addr = SocketAddr::new(IpAddr::V4(ip), port);
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
    }
}

pub fn decode_compact_v6(bytes: &[u8], out: &mut Vec<SocketAddr>) {
    for chunk in bytes.as_chunks::<18>().0 {
        let mut octets = [0u8; 16];
        octets.copy_from_slice(&chunk[..16]);
        let ip = Ipv6Addr::from(octets);
        let port = u16::from_be_bytes([chunk[16], chunk[17]]);
        if port != 0 {
            let addr = SocketAddr::new(IpAddr::V6(ip), port);
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pex_compact_round_trip() {
        let msg = PexMessage {
            added: vec![
                "127.0.0.1:6881".parse().unwrap(),
                "[2001:db8::1]:6882".parse().unwrap(),
            ],
            dropped: vec!["10.0.0.1:51413".parse().unwrap()],
        };
        let dec = PexMessage::decode(&msg.encode()).unwrap();
        assert_eq!(dec, msg);
    }
}
