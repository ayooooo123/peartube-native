use std::collections::BTreeMap;

use anyhow::{Context, bail};
use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::bencode::{BVal, BValOwned, decode};
use crate::metainfo::InfoHash;

pub const PROTOCOL_STR: &[u8; 19] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;
pub const MAX_WIRE_FRAME_LEN: usize = 2 * 1024 * 1024;
pub const EXT_HANDSHAKE_ID: u8 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: InfoHash, peer_id: [u8; 20], dht: bool) -> Self {
        let mut reserved = [0u8; 8];
        reserved[5] |= 0x10; // BEP-10 extension protocol
        if dht {
            reserved[7] |= 0x01; // BEP-5 DHT
        }
        Self {
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub fn supports_extensions(&self) -> bool {
        (self.reserved[5] & 0x10) != 0
    }

    pub fn supports_dht(&self) -> bool {
        (self.reserved[7] & 0x01) != 0
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = 19;
        buf[1..20].copy_from_slice(PROTOCOL_STR);
        buf[20..28].copy_from_slice(&self.reserved);
        buf[28..48].copy_from_slice(&self.info_hash.0);
        buf[48..68].copy_from_slice(&self.peer_id);
        buf
    }

    pub fn decode(buf: &[u8; HANDSHAKE_LEN]) -> anyhow::Result<Self> {
        if buf[0] != 19 || &buf[1..20] != PROTOCOL_STR {
            bail!("invalid BitTorrent protocol handshake header");
        }
        let mut reserved = [0u8; 8];
        reserved.copy_from_slice(&buf[20..28]);
        let info_hash = InfoHash::from_slice(&buf[28..48])?;
        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(&buf[48..68]);
        Ok(Self {
            reserved,
            info_hash,
            peer_id,
        })
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> anyhow::Result<Self> {
        let mut buf = [0u8; HANDSHAKE_LEN];
        reader
            .read_exact(&mut buf)
            .await
            .context("read handshake")?;
        Self::decode(&buf)
    }

    pub async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> anyhow::Result<()> {
        writer
            .write_all(&self.encode())
            .await
            .context("write handshake")?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Bytes),
    Request { index: u32, begin: u32, length: u32 },
    Piece { index: u32, begin: u32, data: Bytes },
    Cancel { index: u32, begin: u32, length: u32 },
    Port(u16),
    Extended { ext_id: u8, payload: Bytes },
}

impl PeerMessage {
    pub fn encode(&self) -> BytesMut {
        let mut out = BytesMut::new();
        match self {
            Self::KeepAlive => out.put_u32(0),
            Self::Choke => {
                out.put_u32(1);
                out.put_u8(0);
            }
            Self::Unchoke => {
                out.put_u32(1);
                out.put_u8(1);
            }
            Self::Interested => {
                out.put_u32(1);
                out.put_u8(2);
            }
            Self::NotInterested => {
                out.put_u32(1);
                out.put_u8(3);
            }
            Self::Have(idx) => {
                out.put_u32(5);
                out.put_u8(4);
                out.put_u32(*idx);
            }
            Self::Bitfield(bits) => {
                out.put_u32(1 + bits.len() as u32);
                out.put_u8(5);
                out.extend_from_slice(bits);
            }
            Self::Request {
                index,
                begin,
                length,
            } => {
                out.put_u32(13);
                out.put_u8(6);
                out.put_u32(*index);
                out.put_u32(*begin);
                out.put_u32(*length);
            }
            Self::Piece { index, begin, data } => {
                out.put_u32(9 + data.len() as u32);
                out.put_u8(7);
                out.put_u32(*index);
                out.put_u32(*begin);
                out.extend_from_slice(data);
            }
            Self::Cancel {
                index,
                begin,
                length,
            } => {
                out.put_u32(13);
                out.put_u8(8);
                out.put_u32(*index);
                out.put_u32(*begin);
                out.put_u32(*length);
            }
            Self::Port(port) => {
                out.put_u32(3);
                out.put_u8(9);
                out.put_u16(*port);
            }
            Self::Extended { ext_id, payload } => {
                out.put_u32(2 + payload.len() as u32);
                out.put_u8(20);
                out.put_u8(*ext_id);
                out.extend_from_slice(payload);
            }
        }
        out
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> anyhow::Result<Self> {
        let len = reader.read_u32().await.context("read peer frame length")? as usize;
        if len == 0 {
            return Ok(Self::KeepAlive);
        }
        if len > MAX_WIRE_FRAME_LEN {
            bail!("peer wire frame too large: {len}");
        }
        let mut payload = vec![0u8; len];
        reader
            .read_exact(&mut payload)
            .await
            .context("read peer frame body")?;
        Self::decode_body(&payload)
    }

    pub fn decode_body(body: &[u8]) -> anyhow::Result<Self> {
        let Some(&msg_id) = body.first() else {
            return Ok(Self::KeepAlive);
        };
        let rest = &body[1..];
        match msg_id {
            0 => Ok(Self::Choke),
            1 => Ok(Self::Unchoke),
            2 => Ok(Self::Interested),
            3 => Ok(Self::NotInterested),
            4 => {
                let b: [u8; 4] = rest.try_into().context("Have length")?;
                Ok(Self::Have(u32::from_be_bytes(b)))
            }
            5 => Ok(Self::Bitfield(Bytes::copy_from_slice(rest))),
            6 => {
                let (index, begin, length) = parse_triple_u32(rest)?;
                Ok(Self::Request {
                    index,
                    begin,
                    length,
                })
            }
            7 => {
                if rest.len() < 8 {
                    bail!("Piece frame too short");
                }
                let index = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
                let begin = u32::from_be_bytes([rest[4], rest[5], rest[6], rest[7]]);
                Ok(Self::Piece {
                    index,
                    begin,
                    data: Bytes::copy_from_slice(&rest[8..]),
                })
            }
            8 => {
                let (index, begin, length) = parse_triple_u32(rest)?;
                Ok(Self::Cancel {
                    index,
                    begin,
                    length,
                })
            }
            9 => {
                let b: [u8; 2] = rest.try_into().context("Port length")?;
                Ok(Self::Port(u16::from_be_bytes(b)))
            }
            20 => {
                let Some(&ext_id) = rest.first() else {
                    bail!("Extended frame missing ext_id");
                };
                Ok(Self::Extended {
                    ext_id,
                    payload: Bytes::copy_from_slice(&rest[1..]),
                })
            }
            other => bail!("unknown peer wire message id {other}"),
        }
    }
}

fn parse_triple_u32(rest: &[u8]) -> anyhow::Result<(u32, u32, u32)> {
    if rest.len() != 12 {
        bail!("expected 12 bytes for block triple, got {}", rest.len());
    }
    Ok((
        u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]),
        u32::from_be_bytes([rest[4], rest[5], rest[6], rest[7]]),
        u32::from_be_bytes([rest[8], rest[9], rest[10], rest[11]]),
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtHandshake {
    pub ut_metadata: Option<u8>,
    pub ut_pex: Option<u8>,
    pub metadata_size: Option<u64>,
    pub listen_port: Option<u16>,
    pub client: Option<String>,
    pub reqq: Option<u32>,
}

impl ExtHandshake {
    pub fn encode(&self) -> Bytes {
        let mut m = BTreeMap::new();
        if let Some(id) = self.ut_metadata {
            m.insert(b"ut_metadata".to_vec(), BValOwned::Int(i64::from(id)));
        }
        if let Some(id) = self.ut_pex {
            m.insert(b"ut_pex".to_vec(), BValOwned::Int(i64::from(id)));
        }

        let mut root = BTreeMap::new();
        root.insert(b"m".to_vec(), BValOwned::Dict(m));
        if let Some(sz) = self.metadata_size {
            root.insert(b"metadata_size".to_vec(), BValOwned::Int(sz as i64));
        }
        if let Some(p) = self.listen_port {
            root.insert(b"p".to_vec(), BValOwned::Int(i64::from(p)));
        }
        if let Some(v) = &self.client {
            root.insert(b"v".to_vec(), BValOwned::bytes(v.as_bytes()));
        }
        if let Some(reqq) = self.reqq {
            root.insert(b"reqq".to_vec(), BValOwned::Int(i64::from(reqq)));
        }
        Bytes::from(BValOwned::Dict(root).encode())
    }

    pub fn decode(payload: &[u8]) -> anyhow::Result<Self> {
        let val = decode(payload).context("decode BEP-10 ext handshake")?;
        let m = val.dict_get(b"m");
        let ut_metadata = m
            .and_then(|d| d.dict_get(b"ut_metadata"))
            .and_then(BVal::as_int)
            .and_then(|v| u8::try_from(v).ok())
            .filter(|&v| v > 0);
        let ut_pex = m
            .and_then(|d| d.dict_get(b"ut_pex"))
            .and_then(BVal::as_int)
            .and_then(|v| u8::try_from(v).ok())
            .filter(|&v| v > 0);
        let metadata_size = val
            .dict_get(b"metadata_size")
            .and_then(BVal::as_int)
            .and_then(|v| u64::try_from(v).ok());
        let listen_port = val
            .dict_get(b"p")
            .and_then(BVal::as_int)
            .and_then(|v| u16::try_from(v).ok());
        let client = val.dict_get(b"v").and_then(BVal::as_str).map(str::to_owned);
        let reqq = val
            .dict_get(b"reqq")
            .and_then(BVal::as_int)
            .and_then(|v| u32::try_from(v).ok());
        Ok(Self {
            ut_metadata,
            ut_pex,
            metadata_size,
            listen_port,
            client,
            reqq,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_and_messages_round_trip() {
        let ih = InfoHash([0x33; 20]);
        let pid = [0x44; 20];
        let hs = Handshake::new(ih, pid, true);
        let decoded = Handshake::decode(&hs.encode()).unwrap();
        assert_eq!(decoded, hs);
        assert!(decoded.supports_extensions());
        assert!(decoded.supports_dht());

        let ext = ExtHandshake {
            ut_metadata: Some(1),
            ut_pex: Some(2),
            metadata_size: Some(4096),
            listen_port: Some(6881),
            client: Some("peartube-bt/0.1".to_owned()),
            reqq: Some(64),
        };
        let ext_dec = ExtHandshake::decode(&ext.encode()).unwrap();
        assert_eq!(ext_dec, ext);

        for msg in [
            PeerMessage::Choke,
            PeerMessage::Unchoke,
            PeerMessage::Interested,
            PeerMessage::NotInterested,
            PeerMessage::Have(7),
            PeerMessage::Bitfield(Bytes::from_static(&[0b1010_0000])),
            PeerMessage::Request {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            PeerMessage::Piece {
                index: 1,
                begin: 0,
                data: Bytes::from_static(b"hello"),
            },
            PeerMessage::Cancel {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            PeerMessage::Port(6881),
            PeerMessage::Extended {
                ext_id: 0,
                payload: ext.encode(),
            },
        ] {
            let encoded = msg.encode();
            let decoded = PeerMessage::decode_body(&encoded[4..]).unwrap();
            assert_eq!(decoded, msg);
        }
    }
}
