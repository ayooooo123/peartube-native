use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use bytes::Bytes;
use ring::digest::{Context as Sha1Ctx, SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::bencode::{BVal, BValOwned, decode, decode_with_info_slice};

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InfoHash(pub [u8; 20]);

impl InfoHash {
    pub fn from_slice(raw: &[u8]) -> anyhow::Result<Self> {
        let arr: [u8; 20] = raw
            .try_into()
            .map_err(|_| anyhow::anyhow!("expected 20-byte info_hash, got {}", raw.len()))?;
        Ok(Self(arr))
    }

    pub fn from_hex(s: &str) -> anyhow::Result<Self> {
        let bytes = s.as_bytes();
        if bytes.len() != 40 {
            bail!("expected 40-char hex info_hash, got {}", bytes.len());
        }
        let mut out = [0u8; 20];
        for (idx, pair) in bytes.as_chunks::<2>().0.iter().enumerate() {
            let hi = hex_nibble(pair[0]).context("invalid hex character")?;
            let lo = hex_nibble(pair[1]).context("invalid hex character")?;
            out[idx] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }

    pub fn from_base32(s: &str) -> anyhow::Result<Self> {
        let bytes = s.as_bytes();
        if bytes.len() != 32 {
            bail!("expected 32-char base32 info_hash, got {}", bytes.len());
        }
        let mut out = [0u8; 20];
        let mut bit_buf: u32 = 0;
        let mut bits: u8 = 0;
        let mut out_idx = 0usize;
        for &b in bytes {
            let val = match b.to_ascii_uppercase() {
                c @ b'A'..=b'Z' => c - b'A',
                c @ b'2'..=b'7' => c - b'2' + 26,
                _ => bail!("invalid base32 character in info_hash"),
            };
            bit_buf = (bit_buf << 5) | u32::from(val);
            bits += 5;
            while bits >= 8 {
                bits -= 8;
                out[out_idx] = ((bit_buf >> bits) & 0xff) as u8;
                out_idx += 1;
            }
        }
        Ok(Self(out))
    }

    pub fn to_hex(&self) -> String {
        let mut out = String::with_capacity(40);
        for &b in &self.0 {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 0x0f) as usize]));
        }
        out
    }

    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub idx: usize,
    pub path: String,
    pub length: u64,
    pub offset: u64,
    pub padding: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceLayout {
    pub piece_length: u32,
    pub total_length: u64,
    pub num_pieces: u32,
}

impl PieceLayout {
    pub fn new(piece_length: u32, total_length: u64) -> anyhow::Result<Self> {
        if piece_length == 0 {
            bail!("piece_length cannot be zero");
        }
        let pl = u64::from(piece_length);
        let num = if total_length == 0 {
            0
        } else {
            total_length.div_ceil(pl)
        };
        let num_pieces = u32::try_from(num).context("piece count exceeds u32")?;
        Ok(Self {
            piece_length,
            total_length,
            num_pieces,
        })
    }

    pub fn piece_size(&self, piece_idx: u32) -> Option<u32> {
        if piece_idx >= self.num_pieces {
            return None;
        }
        let offset = u64::from(piece_idx) * u64::from(self.piece_length);
        let rem = self.total_length.saturating_sub(offset);
        Some(rem.min(u64::from(self.piece_length)) as u32)
    }

    pub fn piece_offset(&self, piece_idx: u32) -> Option<u64> {
        if piece_idx >= self.num_pieces {
            return None;
        }
        Some(u64::from(piece_idx) * u64::from(self.piece_length))
    }

    pub fn piece_for_offset(&self, abs_offset: u64) -> Option<u32> {
        if abs_offset >= self.total_length || self.num_pieces == 0 {
            return None;
        }
        u32::try_from(abs_offset / u64::from(self.piece_length)).ok()
    }
}

#[derive(Debug, Clone)]
pub struct TorrentMetadata {
    pub info_hash: InfoHash,
    pub raw_info: Bytes,
    pub raw_torrent: Bytes,
    pub name: String,
    pub announce: Option<String>,
    pub announce_list: Vec<String>,
    pub files: Vec<FileEntry>,
    pub piece_hashes: Vec<[u8; 20]>,
    pub layout: PieceLayout,
    pub private: bool,
}

pub fn sha1_bytes(data: &[u8]) -> [u8; 20] {
    let d = digest(&SHA1_FOR_LEGACY_USE_ONLY, data);
    let mut out = [0u8; 20];
    out.copy_from_slice(d.as_ref());
    out
}

pub fn parse_torrent_bytes(raw: &[u8]) -> anyhow::Result<TorrentMetadata> {
    let (root, info_slice) = decode_with_info_slice(raw)?;
    let raw_info = info_slice.context("torrent missing 'info' dictionary")?;
    let info_val = root.dict_get(b"info").context("torrent missing 'info'")?;
    let info_hash = InfoHash(sha1_bytes(raw_info));

    let announce = root
        .dict_get(b"announce")
        .and_then(BVal::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut announce_list = Vec::new();
    if let Some(tr) = &announce {
        announce_list.push(tr.clone());
    }
    if let Some(tiers) = root.dict_get(b"announce-list").and_then(BVal::as_list) {
        for tier in tiers {
            if let Some(urls) = tier.as_list() {
                for u in urls {
                    if let Some(s) = u.as_str().map(str::trim).filter(|s| !s.is_empty())
                        && !announce_list.iter().any(|existing| existing == s)
                    {
                        announce_list.push(s.to_owned());
                    }
                }
            }
        }
    }

    parse_info_dict(
        info_val,
        Bytes::copy_from_slice(raw_info),
        Bytes::copy_from_slice(raw),
        info_hash,
        announce,
        announce_list,
    )
}

pub fn parse_info_bytes(
    raw_info: &[u8],
    expected_hash: InfoHash,
) -> anyhow::Result<TorrentMetadata> {
    let actual_hash = InfoHash(sha1_bytes(raw_info));
    if actual_hash != expected_hash {
        bail!("metadata info_hash mismatch: expected {expected_hash}, got {actual_hash}");
    }
    let info_val = decode(raw_info).context("invalid bencoded info dict")?;
    let mut wrapper = BTreeMap::new();
    wrapper.insert(b"info".to_vec(), info_val.to_owned_val());
    let raw_torrent = Bytes::from(BValOwned::Dict(wrapper).encode());
    parse_info_dict(
        &info_val,
        Bytes::copy_from_slice(raw_info),
        raw_torrent,
        expected_hash,
        None,
        Vec::new(),
    )
}

fn parse_info_dict(
    info: &BVal<'_>,
    raw_info: Bytes,
    raw_torrent: Bytes,
    info_hash: InfoHash,
    announce: Option<String>,
    announce_list: Vec<String>,
) -> anyhow::Result<TorrentMetadata> {
    let piece_len_i64 = info
        .dict_get(b"piece length")
        .and_then(BVal::as_int)
        .context("info missing 'piece length'")?;
    let piece_length = u32::try_from(piece_len_i64).context("invalid piece length")?;
    if piece_length == 0 {
        bail!("piece length must be > 0");
    }

    let pieces_raw = info
        .dict_get(b"pieces")
        .and_then(BVal::as_bytes)
        .context("info missing 'pieces'")?;
    if pieces_raw.len() % 20 != 0 {
        bail!(
            "pieces byte length {} is not a multiple of 20",
            pieces_raw.len()
        );
    }
    let mut piece_hashes = Vec::with_capacity(pieces_raw.len() / 20);
    for chunk in pieces_raw.as_chunks::<20>().0 {
        piece_hashes.push(*chunk);
    }

    let name = info
        .dict_get(b"name")
        .and_then(BVal::as_str)
        .unwrap_or("torrent")
        .to_owned();
    let private = info
        .dict_get(b"private")
        .and_then(BVal::as_int)
        .is_some_and(|v| v == 1);

    let (files, total_length) = parse_files(info, &name)?;
    let layout = PieceLayout::new(piece_length, total_length)?;
    if layout.num_pieces as usize != piece_hashes.len() {
        bail!(
            "piece hash count {} does not match total length {} / piece length {}",
            piece_hashes.len(),
            total_length,
            piece_length
        );
    }

    Ok(TorrentMetadata {
        info_hash,
        raw_info,
        raw_torrent,
        name,
        announce,
        announce_list,
        files,
        piece_hashes,
        layout,
        private,
    })
}

fn parse_files(info: &BVal<'_>, default_name: &str) -> anyhow::Result<(Vec<FileEntry>, u64)> {
    if let Some(files_list) = info.dict_get(b"files").and_then(BVal::as_list) {
        let mut entries = Vec::with_capacity(files_list.len());
        let mut offset = 0u64;
        for (idx, item) in files_list.iter().enumerate() {
            let len_i64 = item
                .dict_get(b"length")
                .and_then(BVal::as_int)
                .context("file entry missing 'length'")?;
            let length = u64::try_from(len_i64).context("negative file length")?;
            let path_parts = item
                .dict_get(b"path")
                .and_then(BVal::as_list)
                .context("file entry missing 'path'")?;
            let mut parts = Vec::with_capacity(path_parts.len());
            for seg in path_parts {
                let s = seg.as_str().context("non-utf8 path segment in torrent")?;
                if s.is_empty()
                    || s == "."
                    || s == ".."
                    || s.contains('/')
                    || s.contains('\\')
                    || s.contains('\0')
                {
                    bail!("unsafe path segment in torrent: {s}");
                }
                parts.push(s);
            }
            let path = if parts.is_empty() {
                format!("file_{idx}")
            } else {
                parts.join("/")
            };
            let padding = item
                .dict_get(b"attr")
                .and_then(BVal::as_str)
                .is_some_and(|attr| attr.contains('p'));
            entries.push(FileEntry {
                idx,
                path,
                length,
                offset,
                padding,
            });
            offset = offset
                .checked_add(length)
                .context("torrent total length overflow")?;
        }
        return Ok((entries, offset));
    }

    let len_i64 = info
        .dict_get(b"length")
        .and_then(BVal::as_int)
        .context("single-file torrent missing 'length'")?;
    let length = u64::try_from(len_i64).context("negative file length")?;
    let entry = FileEntry {
        idx: 0,
        path: default_name.to_owned(),
        length,
        offset: 0,
        padding: false,
    };
    Ok((vec![entry], length))
}

#[derive(Debug, Clone)]
pub struct CreatedTorrent {
    pub torrent_bytes: Bytes,
    pub magnet: String,
    pub info_hash: InfoHash,
    pub output_folder: PathBuf,
    pub files: Vec<(usize, String, u64)>,
}

pub fn create_torrent_bytes(
    path: &Path,
    piece_length: Option<u32>,
    trackers: &[String],
) -> anyhow::Result<CreatedTorrent> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("stat torrent source {}", path.display()))?;

    let (output_folder, torrent_name, disk_files, is_single_file) = if meta.is_file() {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("invalid file name")?
            .to_owned();
        let rel = PathBuf::from(&file_name);
        (
            parent,
            file_name.clone(),
            vec![(path.to_path_buf(), rel, meta.len())],
            true,
        )
    } else if meta.is_dir() {
        let dir_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("torrent")
            .to_owned();
        let mut collected = Vec::new();
        collect_dir_files(path, path, &mut collected)?;
        collected.sort_by(|a, b| a.1.cmp(&b.1));
        if collected.is_empty() {
            bail!("directory {} has no files", path.display());
        }
        (path.to_path_buf(), dir_name, collected, false)
    } else {
        bail!("unsupported torrent source {}", path.display());
    };

    let total_len: u64 = disk_files.iter().map(|(_, _, l)| *l).sum();
    let chosen_piece_len = piece_length
        .filter(|&p| p >= 16_384)
        .unwrap_or_else(|| choose_piece_length(total_len));

    let piece_hashes = hash_files_for_pieces(&disk_files, chosen_piece_len as usize)?;

    let mut info = BTreeMap::new();
    info.insert(b"name".to_vec(), BValOwned::bytes(torrent_name.as_bytes()));
    info.insert(
        b"piece length".to_vec(),
        BValOwned::Int(i64::from(chosen_piece_len)),
    );
    info.insert(b"pieces".to_vec(), BValOwned::Bytes(piece_hashes));

    let mut files_out = Vec::with_capacity(disk_files.len());
    if is_single_file {
        let (_, _, len) = &disk_files[0];
        info.insert(b"length".to_vec(), BValOwned::Int(*len as i64));
        files_out.push((0, torrent_name, *len));
    } else {
        let mut file_dicts = Vec::with_capacity(disk_files.len());
        for (idx, (_, rel, len)) in disk_files.iter().enumerate() {
            let mut segments = Vec::new();
            let mut rel_str_parts = Vec::new();
            for comp in rel.components() {
                let s = comp
                    .as_os_str()
                    .to_str()
                    .context("non-utf8 path component")?;
                segments.push(BValOwned::bytes(s.as_bytes()));
                rel_str_parts.push(s);
            }
            let mut fd = BTreeMap::new();
            fd.insert(b"length".to_vec(), BValOwned::Int(*len as i64));
            fd.insert(b"path".to_vec(), BValOwned::List(segments));
            file_dicts.push(BValOwned::Dict(fd));
            files_out.push((idx, rel_str_parts.join("/"), *len));
        }
        info.insert(b"files".to_vec(), BValOwned::List(file_dicts));
    }

    let info_val = BValOwned::Dict(info);
    let info_hash = InfoHash(sha1_bytes(&info_val.encode()));

    let mut root = BTreeMap::new();
    if let Some(first) = trackers.first() {
        root.insert(b"announce".to_vec(), BValOwned::bytes(first.as_bytes()));
    }
    if trackers.len() > 1 {
        let tiers = trackers
            .iter()
            .map(|t| BValOwned::List(vec![BValOwned::bytes(t.as_bytes())]))
            .collect();
        root.insert(b"announce-list".to_vec(), BValOwned::List(tiers));
    }
    root.insert(b"info".to_vec(), info_val);

    let torrent_bytes = Bytes::from(BValOwned::Dict(root).encode());
    let mut magnet = format!("magnet:?xt=urn:btih:{}", info_hash.to_hex());
    for tr in trackers {
        magnet.push_str("&tr=");
        for byte in tr.as_bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
                magnet.push(char::from(*byte));
            } else {
                magnet.push('%');
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                magnet.push(char::from(HEX[(byte >> 4) as usize]));
                magnet.push(char::from(HEX[(byte & 0x0f) as usize]));
            }
        }
    }

    Ok(CreatedTorrent {
        torrent_bytes,
        magnet,
        info_hash,
        output_folder,
        files: files_out,
    })
}

fn collect_dir_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(PathBuf, PathBuf, u64)>,
) -> anyhow::Result<()> {
    for entry in std::fs::read_dir(dir).with_context(|| format!("read dir {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let meta = entry.metadata()?;
        if meta.is_dir() {
            collect_dir_files(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .context("strip root prefix")?
                .to_path_buf();
            out.push((path, rel, meta.len()));
        }
    }
    Ok(())
}

fn choose_piece_length(total_len: u64) -> u32 {
    let mut pl = 16_384u32;
    while pl < 4 * 1024 * 1024 && total_len / u64::from(pl) > 1500 {
        pl *= 2;
    }
    pl
}

fn hash_files_for_pieces(
    files: &[(PathBuf, PathBuf, u64)],
    piece_len: usize,
) -> anyhow::Result<Vec<u8>> {
    let mut hashes = Vec::new();
    let mut ctx = Sha1Ctx::new(&SHA1_FOR_LEGACY_USE_ONLY);
    let mut in_piece = 0usize;
    let mut buf = vec![0u8; 64 * 1024];

    for (abs_path, _, _) in files {
        let mut f = File::open(abs_path)
            .with_context(|| format!("open file {} for hashing", abs_path.display()))?;
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let mut slice = &buf[..n];
            while !slice.is_empty() {
                let need = piece_len - in_piece;
                let take = slice.len().min(need);
                ctx.update(&slice[..take]);
                in_piece += take;
                slice = &slice[take..];
                if in_piece == piece_len {
                    let d = ctx.finish();
                    hashes.extend_from_slice(d.as_ref());
                    ctx = Sha1Ctx::new(&SHA1_FOR_LEGACY_USE_ONLY);
                    in_piece = 0;
                }
            }
        }
    }
    if in_piece > 0 {
        let d = ctx.finish();
        hashes.extend_from_slice(d.as_ref());
    }
    Ok(hashes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_hash_hex_and_base32() {
        let hex = "0123456789abcdef0123456789abcdef01234567";
        let ih = InfoHash::from_hex(hex).unwrap();
        assert_eq!(ih.to_hex(), hex);

        // 20 zero bytes in base32 = 32 'A's
        let zeros = InfoHash::from_base32("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
        assert_eq!(zeros.0, [0u8; 20]);

        assert!(InfoHash::from_hex("short").is_err());
        assert!(InfoHash::from_base32("short").is_err());
    }

    #[test]
    fn create_and_parse_single_and_multifile_with_padding() {
        let dir = tempfile::tempdir().unwrap();
        let single = dir.path().join("movie.mkv");
        std::fs::write(&single, vec![0xab; 100_000]).unwrap();
        let created = create_torrent_bytes(&single, Some(32_768), &[]).unwrap();
        let parsed = parse_torrent_bytes(&created.torrent_bytes).unwrap();
        assert_eq!(parsed.info_hash, created.info_hash);
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].path, "movie.mkv");
        assert_eq!(parsed.files[0].length, 100_000);
        assert_eq!(parsed.layout.num_pieces, 4);

        let multi_dir = dir.path().join("pack");
        std::fs::create_dir_all(multi_dir.join("sub")).unwrap();
        std::fs::write(multi_dir.join("a.mkv"), vec![1u8; 40_000]).unwrap();
        std::fs::write(multi_dir.join("sub/b.mkv"), vec![2u8; 40_000]).unwrap();
        let m_created = create_torrent_bytes(&multi_dir, Some(32_768), &[]).unwrap();
        let m_parsed = parse_torrent_bytes(&m_created.torrent_bytes).unwrap();
        assert_eq!(m_parsed.files.len(), 2);
        assert_eq!(m_parsed.files[0].path, "a.mkv");
        assert_eq!(m_parsed.files[1].path, "sub/b.mkv");

        // BEP-47 padding attribute parsing
        let mut pfile = BTreeMap::new();
        pfile.insert(b"attr".to_vec(), BValOwned::bytes("p"));
        pfile.insert(b"length".to_vec(), BValOwned::Int(16384));
        pfile.insert(
            b"path".to_vec(),
            BValOwned::List(vec![BValOwned::bytes(".pad"), BValOwned::bytes("16384")]),
        );
        let mut rfile = BTreeMap::new();
        rfile.insert(b"length".to_vec(), BValOwned::Int(16384));
        rfile.insert(
            b"path".to_vec(),
            BValOwned::List(vec![BValOwned::bytes("ep.mkv")]),
        );
        let mut info = BTreeMap::new();
        info.insert(
            b"files".to_vec(),
            BValOwned::List(vec![BValOwned::Dict(pfile), BValOwned::Dict(rfile)]),
        );
        info.insert(b"name".to_vec(), BValOwned::bytes("pack"));
        info.insert(b"piece length".to_vec(), BValOwned::Int(32_768));
        info.insert(b"pieces".to_vec(), BValOwned::Bytes(vec![0u8; 20]));
        let info_bytes = BValOwned::Dict(info).encode();
        let ih = InfoHash(sha1_bytes(&info_bytes));
        let pad_meta = parse_info_bytes(&info_bytes, ih).unwrap();
        assert!(pad_meta.files[0].padding);
        assert!(!pad_meta.files[1].padding);
    }
}
