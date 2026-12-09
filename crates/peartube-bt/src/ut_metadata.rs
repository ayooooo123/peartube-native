use std::collections::BTreeMap;

use anyhow::{Context, bail};
use bytes::Bytes;

use crate::bencode::{BVal, BValOwned, decode_prefix};
use crate::metainfo::{InfoHash, TorrentMetadata, parse_info_bytes};

pub const UT_METADATA_SLICE_SIZE: usize = 16_384;
pub const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_METADATA_CANDIDATES: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UtMetadataMsg {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: u64,
        data: Bytes,
    },
    Reject {
        piece: u32,
    },
}

impl UtMetadataMsg {
    pub fn encode(&self) -> Bytes {
        let mut dict = BTreeMap::new();
        match self {
            Self::Request { piece } => {
                dict.insert(b"msg_type".to_vec(), BValOwned::Int(0));
                dict.insert(b"piece".to_vec(), BValOwned::Int(i64::from(*piece)));
                Bytes::from(BValOwned::Dict(dict).encode())
            }
            Self::Data {
                piece,
                total_size,
                data,
            } => {
                dict.insert(b"msg_type".to_vec(), BValOwned::Int(1));
                dict.insert(b"piece".to_vec(), BValOwned::Int(i64::from(*piece)));
                dict.insert(b"total_size".to_vec(), BValOwned::Int(*total_size as i64));
                let mut out = BValOwned::Dict(dict).encode();
                out.extend_from_slice(data);
                Bytes::from(out)
            }
            Self::Reject { piece } => {
                dict.insert(b"msg_type".to_vec(), BValOwned::Int(2));
                dict.insert(b"piece".to_vec(), BValOwned::Int(i64::from(*piece)));
                Bytes::from(BValOwned::Dict(dict).encode())
            }
        }
    }

    pub fn decode(payload: &[u8]) -> anyhow::Result<Self> {
        let (hdr, rest) = decode_prefix(payload).context("decode ut_metadata header")?;
        let msg_type = hdr
            .dict_get(b"msg_type")
            .and_then(BVal::as_int)
            .context("ut_metadata missing msg_type")?;
        let piece_i64 = hdr
            .dict_get(b"piece")
            .and_then(BVal::as_int)
            .context("ut_metadata missing piece")?;
        let piece = u32::try_from(piece_i64).context("invalid ut_metadata piece")?;
        match msg_type {
            0 => Ok(Self::Request { piece }),
            1 => {
                let total_i64 = hdr
                    .dict_get(b"total_size")
                    .and_then(BVal::as_int)
                    .context("ut_metadata data missing total_size")?;
                let total_size = u64::try_from(total_i64).context("negative total_size")?;
                Ok(Self::Data {
                    piece,
                    total_size,
                    data: Bytes::copy_from_slice(rest),
                })
            }
            2 => Ok(Self::Reject { piece }),
            other => bail!("unknown ut_metadata msg_type {other}"),
        }
    }
}

pub struct MetadataCollector {
    info_hash: InfoHash,
    total_size: Option<usize>,
    slices: Vec<Option<Bytes>>,
    num_slices: usize,
}

impl MetadataCollector {
    pub fn new(info_hash: InfoHash) -> Self {
        Self {
            info_hash,
            total_size: None,
            slices: Vec::new(),
            num_slices: 0,
        }
    }

    pub fn init_size(&mut self, total_size: u64) -> anyhow::Result<usize> {
        if total_size == 0 || total_size > MAX_METADATA_BYTES {
            bail!("invalid metadata_size {total_size}");
        }
        let sz = total_size as usize;
        if let Some(existing) = self.total_size {
            if existing != sz {
                bail!("metadata_size mismatch: {existing} vs {sz}");
            }
            return Ok(self.num_slices);
        }
        let count = sz.div_ceil(UT_METADATA_SLICE_SIZE);
        self.total_size = Some(sz);
        self.num_slices = count;
        self.slices = vec![None; count];
        Ok(count)
    }

    pub fn num_slices(&self) -> usize {
        self.num_slices
    }

    pub fn missing_slices(&self) -> Vec<u32> {
        self.slices
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.is_none().then_some(i as u32))
            .collect()
    }

    pub fn push_slice(
        &mut self,
        piece: u32,
        total_size: u64,
        data: Bytes,
    ) -> anyhow::Result<Option<TorrentMetadata>> {
        self.init_size(total_size)?;
        let idx = piece as usize;
        let expected_total = self.total_size.context("metadata size missing")?;
        if idx >= self.num_slices {
            bail!("ut_metadata piece {idx} out of range {}", self.num_slices);
        }
        let start = idx * UT_METADATA_SLICE_SIZE;
        let expected_len = (expected_total - start).min(UT_METADATA_SLICE_SIZE);
        if data.len() != expected_len {
            bail!(
                "ut_metadata slice {idx} length mismatch: expected {expected_len}, got {}",
                data.len()
            );
        }
        self.slices[idx] = Some(data);

        if self.slices.iter().any(Option::is_none) {
            return Ok(None);
        }

        let mut assembled = Vec::with_capacity(expected_total);
        for slice in self.slices.iter().flatten() {
            assembled.extend_from_slice(slice);
        }
        match parse_info_bytes(&assembled, self.info_hash) {
            Ok(meta) => Ok(Some(meta)),
            Err(e) => {
                // Reset total_size and slices so honest peers with the real metadata_size can succeed
                self.total_size = None;
                self.num_slices = 0;
                self.slices.clear();
                Err(e)
            }
        }
    }
}

pub struct MetadataCollectorPool {
    info_hash: InfoHash,
    candidates: Vec<(u64, MetadataCollector)>,
}

impl MetadataCollectorPool {
    pub fn new(info_hash: InfoHash) -> Self {
        Self {
            info_hash,
            candidates: Vec::new(),
        }
    }

    pub fn missing_for_size(&mut self, total_size: u64) -> anyhow::Result<Vec<u32>> {
        if total_size == 0 || total_size > MAX_METADATA_BYTES {
            bail!("invalid metadata_size {total_size}");
        }
        let col = self.get_or_insert_candidate(total_size);
        col.init_size(total_size)?;
        Ok(col.missing_slices())
    }

    pub fn push_slice(
        &mut self,
        piece: u32,
        total_size: u64,
        data: Bytes,
    ) -> anyhow::Result<Option<TorrentMetadata>> {
        if total_size == 0 || total_size > MAX_METADATA_BYTES {
            bail!("invalid metadata_size {total_size}");
        }
        let idx = self.ensure_candidate_idx(total_size);
        match self.candidates[idx].1.push_slice(piece, total_size, data) {
            Ok(Some(meta)) => {
                self.candidates.clear();
                Ok(Some(meta))
            }
            Ok(None) => Ok(None),
            Err(e) => {
                self.candidates.remove(idx);
                Err(e)
            }
        }
    }

    fn ensure_candidate_idx(&mut self, total_size: u64) -> usize {
        if let Some(pos) = self.candidates.iter().position(|(sz, _)| *sz == total_size) {
            return pos;
        }
        if self.candidates.len() >= MAX_METADATA_CANDIDATES {
            let evict_idx = self
                .candidates
                .iter()
                .enumerate()
                .min_by_key(|(_, (_, c))| c.slices.iter().filter(|s| s.is_some()).count())
                .map_or(0, |(i, _)| i);
            self.candidates.remove(evict_idx);
        }
        self.candidates
            .push((total_size, MetadataCollector::new(self.info_hash)));
        self.candidates.len() - 1
    }

    fn get_or_insert_candidate(&mut self, total_size: u64) -> &mut MetadataCollector {
        let idx = self.ensure_candidate_idx(total_size);
        &mut self.candidates[idx].1
    }
}

pub fn serve_metadata_slice(raw_info: &[u8], piece: u32) -> Option<UtMetadataMsg> {
    let idx = piece as usize;
    let start = idx.checked_mul(UT_METADATA_SLICE_SIZE)?;
    if start >= raw_info.len() {
        return None;
    }
    let end = (start + UT_METADATA_SLICE_SIZE).min(raw_info.len());
    Some(UtMetadataMsg::Data {
        piece,
        total_size: raw_info.len() as u64,
        data: Bytes::copy_from_slice(&raw_info[start..end]),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::create_torrent_bytes;

    #[test]
    fn ut_metadata_slice_assembly_and_corrupt_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("video.mkv");
        std::fs::write(&file, vec![0x77; 128 * 1024]).unwrap();
        let created = create_torrent_bytes(&file, Some(16_384), &[]).unwrap();
        let parsed = crate::metainfo::parse_torrent_bytes(&created.torrent_bytes).unwrap();
        let raw_info = parsed.raw_info;

        // Corrupt hash check
        let wrong_ih = InfoHash([0x99; 20]);
        let mut bad_collector = MetadataCollector::new(wrong_ih);
        let msg0 = serve_metadata_slice(&raw_info, 0).unwrap();
        if let UtMetadataMsg::Data {
            piece,
            total_size,
            data,
        } = msg0
        {
            let encoded = UtMetadataMsg::Data {
                piece,
                total_size,
                data,
            }
            .encode();
            let decoded = UtMetadataMsg::decode(&encoded).unwrap();
            if let UtMetadataMsg::Data {
                piece,
                total_size,
                data,
            } = decoded
            {
                let res = bad_collector.push_slice(piece, total_size, data);
                assert!(res.is_err());
            }
        }

        // Valid assembly (even if raw_info > 16 KiB or <= 16 KiB)
        let mut collector = MetadataCollector::new(parsed.info_hash);
        let total = raw_info.len();
        let n_slices = total.div_ceil(UT_METADATA_SLICE_SIZE);
        let mut assembled = None;
        for p in 0..n_slices as u32 {
            let slice_msg = serve_metadata_slice(&raw_info, p).unwrap();
            let enc = slice_msg.encode();
            if let UtMetadataMsg::Data {
                piece,
                total_size,
                data,
            } = UtMetadataMsg::decode(&enc).unwrap()
            {
                assembled = collector.push_slice(piece, total_size, data).unwrap();
            }
        }
        let meta = assembled.expect("assembled metadata");
        assert_eq!(meta.info_hash, parsed.info_hash);
        assert_eq!(meta.files.len(), 1);

        // Corrupt metadata with bogus total_size must reset total_size so real metadata succeeds
        let mut retry_collector = MetadataCollector::new(parsed.info_hash);
        assert!(
            retry_collector
                .push_slice(0, 5, Bytes::from_static(b"12345"))
                .is_err()
        );
        let n_slices = raw_info.len().div_ceil(UT_METADATA_SLICE_SIZE);
        let mut ok_meta = None;
        for p in 0..n_slices as u32 {
            if let UtMetadataMsg::Data {
                piece,
                total_size,
                data,
            } = serve_metadata_slice(&raw_info, p).unwrap()
            {
                ok_meta = retry_collector.push_slice(piece, total_size, data).unwrap();
            }
        }
        assert!(ok_meta.is_some());

        // Pool isolates a spoofed/stalled metadata_size from honest peers' real metadata_size
        let mut pool = MetadataCollectorPool::new(parsed.info_hash);
        let spoof_missing = pool.missing_for_size(32_768).unwrap();
        assert_eq!(spoof_missing, vec![0, 1]);
        let real_missing = pool.missing_for_size(raw_info.len() as u64).unwrap();
        assert_eq!(real_missing.len(), n_slices);
        let mut pool_meta = None;
        for p in real_missing {
            if let UtMetadataMsg::Data {
                piece,
                total_size,
                data,
            } = serve_metadata_slice(&raw_info, p).unwrap()
            {
                pool_meta = pool.push_slice(piece, total_size, data).unwrap();
            }
        }
        assert!(pool_meta.is_some());
    }
}
