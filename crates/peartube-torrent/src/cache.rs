#[cfg(test)]
use std::cmp::Reverse;
#[cfg(test)]
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
#[cfg(test)]
use std::fs;
#[cfg(test)]
use std::io::Write;
#[cfg(test)]
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[cfg(test)]
use anyhow::Context;
#[cfg(test)]
use bytes::Bytes;
use parking_lot::Mutex;
#[cfg(test)]
use peartube_bt::InfoHash;
use tokio::sync::Notify;

#[cfg(test)]
const MAX_HOT_RAM_BYTES: u64 = 16 * 1024 * 1024;

#[cfg(test)]
#[derive(Debug, Clone)]
struct CachedPieceMeta {
    len: u64,
    seq: u64,
}

#[cfg(test)]
#[derive(Debug)]
struct LruState {
    next_seq: u64,
    total_bytes: u64,
    max_bytes: u64,
    entries: HashMap<(InfoHash, u32), CachedPieceMeta>,
    pieces_by_torrent: HashMap<InfoHash, BTreeSet<u32>>,
    queue: VecDeque<(InfoHash, u32, u64)>,
    pinned: HashMap<(InfoHash, u32), usize>,
    active_torrents: HashMap<InfoHash, usize>,
    reader_cursors: HashMap<(InfoHash, u64), u32>,
    evicted: HashMap<InfoHash, HashSet<u32>>,
    hot_ram: HashMap<(InfoHash, u32), (Bytes, u64)>,
    hot_queue: VecDeque<(InfoHash, u32, u64)>,
    hot_bytes: u64,
}

#[cfg(test)]
impl LruState {
    fn new(max_bytes: u64) -> Self {
        Self {
            next_seq: 0,
            total_bytes: 0,
            max_bytes,
            entries: HashMap::new(),
            pieces_by_torrent: HashMap::new(),
            queue: VecDeque::new(),
            pinned: HashMap::new(),
            active_torrents: HashMap::new(),
            reader_cursors: HashMap::new(),
            evicted: HashMap::new(),
            hot_ram: HashMap::new(),
            hot_queue: VecDeque::new(),
            hot_bytes: 0,
        }
    }
}

#[cfg(test)]
pub struct CacheCoordinator {
    cache_dir: PathBuf,
    max_bytes: AtomicU64,
    total_bytes: AtomicU64,
    tmp_seq: AtomicU64,
    state: Mutex<LruState>,
}

#[cfg(test)]
impl CacheCoordinator {
    pub fn new(cache_dir: PathBuf, max_bytes: u64) -> anyhow::Result<Self> {
        fs::create_dir_all(&cache_dir)
            .with_context(|| format!("create torrent cache dir {}", cache_dir.display()))?;
        let effective_max = max_bytes.max(16_384);
        let coord = Self {
            cache_dir,
            max_bytes: AtomicU64::new(effective_max),
            total_bytes: AtomicU64::new(0),
            tmp_seq: AtomicU64::new(1),
            state: Mutex::new(LruState::new(effective_max)),
        };
        coord.scan_existing_cache();
        coord.evict_if_needed();
        Ok(coord)
    }

    fn scan_existing_cache(&self) {
        let Ok(dirs) = fs::read_dir(&self.cache_dir) else {
            return;
        };
        let mut st = self.state.lock();
        let mut sum = 0u64;
        for dir_ent in dirs.flatten() {
            let path = dir_ent.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = dir_ent.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(ih) = InfoHash::from_hex(&name) else {
                continue;
            };
            let Ok(files) = fs::read_dir(&path) else {
                continue;
            };
            for file_ent in files.flatten() {
                let fpath = file_ent.path();
                let Some(stem) = fpath.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if fpath.extension().and_then(|s| s.to_str()) != Some("bin") {
                    continue;
                }
                let Ok(piece_idx) = stem.parse::<u32>() else {
                    continue;
                };
                let Ok(meta) = file_ent.metadata() else {
                    continue;
                };
                let len = meta.len();
                st.next_seq += 1;
                let seq = st.next_seq;
                st.entries
                    .insert((ih, piece_idx), CachedPieceMeta { len, seq });
                st.pieces_by_torrent
                    .entry(ih)
                    .or_default()
                    .insert(piece_idx);
                st.queue.push_back((ih, piece_idx, seq));
                sum = sum.saturating_add(len);
            }
        }
        st.total_bytes = sum;
        self.total_bytes.store(sum, Ordering::Release);
    }

    pub fn cache_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }

    pub fn cache_max_bytes(&self) -> u64 {
        self.max_bytes.load(Ordering::Acquire)
    }

    pub fn usage_snapshot(&self) -> (u64, u64) {
        let st = self.state.lock();
        (st.total_bytes, st.max_bytes)
    }

    pub fn set_max_bytes(&self, max_bytes: u64) {
        let new_max = max_bytes.max(16_384);
        let mut to_remove_files = Vec::new();
        {
            let mut st = self.state.lock();
            let old_max = st.max_bytes;
            if new_max < old_max {
                Self::evict_to_target_locked(
                    &self.cache_dir,
                    &mut st,
                    new_max,
                    &mut to_remove_files,
                );
                self.total_bytes.store(st.total_bytes, Ordering::Release);
            }
            st.max_bytes = new_max;
            self.max_bytes.store(new_max, Ordering::Release);
        }
        for path in to_remove_files {
            let _ = fs::remove_file(path);
        }
    }

    fn piece_path_in(cache_dir: &Path, ih: InfoHash, piece_idx: u32) -> PathBuf {
        cache_dir.join(ih.to_hex()).join(format!("{piece_idx}.bin"))
    }

    fn piece_path(&self, ih: InfoHash, piece_idx: u32) -> PathBuf {
        Self::piece_path_in(&self.cache_dir, ih, piece_idx)
    }

    fn hot_ram_limit(&self) -> u64 {
        let cap = self.max_bytes.load(Ordering::Acquire);
        MAX_HOT_RAM_BYTES.min(cap / 2).max(16_384)
    }

    fn insert_hot_ram(st: &mut LruState, key: (InfoHash, u32), data: Bytes, limit: u64) {
        if let Some((old, _)) = st.hot_ram.remove(&key) {
            st.hot_bytes = st.hot_bytes.saturating_sub(old.len() as u64);
        }
        let len = data.len() as u64;
        if len > limit {
            return;
        }
        st.next_seq += 1;
        let seq = st.next_seq;
        st.hot_ram.insert(key, (data, seq));
        st.hot_queue.push_back((key.0, key.1, seq));
        st.hot_bytes = st.hot_bytes.saturating_add(len);

        while st.hot_bytes > limit {
            let Some((h_ih, h_p, q_seq)) = st.hot_queue.pop_front() else {
                break;
            };
            if let Some((_, cur_seq)) = st.hot_ram.get(&(h_ih, h_p))
                && *cur_seq == q_seq
                && let Some((ev, _)) = st.hot_ram.remove(&(h_ih, h_p))
            {
                st.hot_bytes = st.hot_bytes.saturating_sub(ev.len() as u64);
            }
        }
    }

    fn remove_entry_locked(
        cache_dir: &Path,
        st: &mut LruState,
        ih: InfoHash,
        piece_idx: u32,
        mark_evicted: bool,
        to_remove_files: &mut Vec<PathBuf>,
    ) {
        if let Some(removed) = st.entries.remove(&(ih, piece_idx)) {
            st.total_bytes = st.total_bytes.saturating_sub(removed.len);
            if let Some(set) = st.pieces_by_torrent.get_mut(&ih) {
                set.remove(&piece_idx);
                if set.is_empty() {
                    st.pieces_by_torrent.remove(&ih);
                }
            }
            if let Some((hot, _)) = st.hot_ram.remove(&(ih, piece_idx)) {
                st.hot_bytes = st.hot_bytes.saturating_sub(hot.len() as u64);
            }
            if mark_evicted {
                st.evicted.entry(ih).or_default().insert(piece_idx);
            }
            to_remove_files.push(Self::piece_path_in(cache_dir, ih, piece_idx));
        } else if mark_evicted {
            st.evicted.entry(ih).or_default().insert(piece_idx);
        }
    }

    pub fn commit_piece(&self, ih: InfoHash, piece_idx: u32, data: Vec<u8>) -> anyhow::Result<()> {
        let len = data.len() as u64;
        let max = self.max_bytes.load(Ordering::Acquire);
        if len > max {
            let mut to_remove_files = Vec::new();
            {
                let mut st = self.state.lock();
                Self::remove_entry_locked(
                    &self.cache_dir,
                    &mut st,
                    ih,
                    piece_idx,
                    true,
                    &mut to_remove_files,
                );
                self.total_bytes.store(st.total_bytes, Ordering::Release);
            }
            for p in to_remove_files {
                let _ = fs::remove_file(p);
            }
            return Ok(());
        }

        let path = self.piece_path(ih, piece_idx);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_id = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path = path.with_extension(format!("tmp.{tmp_id}"));
        {
            let mut file = fs::File::create(&tmp_path)?;
            file.write_all(&data)?;
        }
        fs::rename(&tmp_path, &path)?;

        let bytes = Bytes::from(data);
        let hot_limit = self.hot_ram_limit();
        let mut to_remove_files = Vec::new();
        {
            let mut st = self.state.lock();
            let max = st.max_bytes;
            if len > max {
                Self::remove_entry_locked(
                    &self.cache_dir,
                    &mut st,
                    ih,
                    piece_idx,
                    true,
                    &mut to_remove_files,
                );
                self.total_bytes.store(st.total_bytes, Ordering::Release);
                drop(st);
                let _ = fs::remove_file(&path);
                for p in to_remove_files {
                    let _ = fs::remove_file(p);
                }
                return Ok(());
            }

            let mut ignored_old_path = Vec::new();
            Self::remove_entry_locked(
                &self.cache_dir,
                &mut st,
                ih,
                piece_idx,
                false,
                &mut ignored_old_path,
            );

            let target = max.saturating_sub(len);
            Self::evict_to_target_locked(&self.cache_dir, &mut st, target, &mut to_remove_files);

            st.next_seq += 1;
            let seq = st.next_seq;
            st.entries
                .insert((ih, piece_idx), CachedPieceMeta { len, seq });
            st.pieces_by_torrent
                .entry(ih)
                .or_default()
                .insert(piece_idx);
            st.total_bytes = st.total_bytes.saturating_add(len);
            st.queue.push_back((ih, piece_idx, seq));
            if let Some(ev) = st.evicted.get_mut(&ih) {
                ev.remove(&piece_idx);
            }
            Self::insert_hot_ram(&mut st, (ih, piece_idx), bytes, hot_limit);
            self.total_bytes.store(st.total_bytes, Ordering::Release);
        }

        for p in to_remove_files {
            let _ = fs::remove_file(p);
        }
        Ok(())
    }

    pub fn evict_if_needed(&self) {
        let mut to_remove_files = Vec::new();
        {
            let mut st = self.state.lock();
            let max = st.max_bytes;
            if st.total_bytes <= max {
                return;
            }
            Self::evict_to_target_locked(&self.cache_dir, &mut st, max, &mut to_remove_files);
            self.total_bytes.store(st.total_bytes, Ordering::Release);
        }
        for path in to_remove_files {
            let _ = fs::remove_file(path);
        }
    }

    fn evict_to_target_locked(
        cache_dir: &Path,
        st: &mut LruState,
        target: u64,
        to_remove_files: &mut Vec<PathBuf>,
    ) {
        if st.total_bytes <= target {
            return;
        }

        let q_len = st.queue.len();
        let mut scanned = 0usize;
        while st.total_bytes > target && scanned < q_len {
            let Some((ih, p, seq)) = st.queue.pop_front() else {
                break;
            };
            scanned += 1;
            let Some(meta) = st.entries.get(&(ih, p)) else {
                continue;
            };
            if meta.seq != seq {
                continue;
            }
            let is_active = st.active_torrents.get(&ih).copied().unwrap_or(0) > 0;
            let is_pinned = st.pinned.get(&(ih, p)).copied().unwrap_or(0) > 0;
            if is_active || is_pinned {
                st.queue.push_back((ih, p, seq));
                continue;
            }
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files);
        }
        if st.total_bytes <= target {
            return;
        }

        let mut cursors_by_ih: HashMap<InfoHash, Vec<u32>> = HashMap::new();
        for (&(ih, _), &cursor) in &st.reader_cursors {
            cursors_by_ih.entry(ih).or_default().push(cursor);
        }
        let mut behind_candidates: Vec<(u64, InfoHash, u32)> = Vec::new();
        for (&ih, cursors) in &cursors_by_ih {
            let Some(&min_cursor) = cursors.iter().min() else {
                continue;
            };
            let Some(pieces) = st.pieces_by_torrent.get(&ih) else {
                continue;
            };
            for &p in pieces.range(..min_cursor) {
                if st.pinned.get(&(ih, p)).copied().unwrap_or(0) == 0
                    && let Some(meta) = st.entries.get(&(ih, p))
                {
                    behind_candidates.push((meta.seq, ih, p));
                }
            }
        }
        behind_candidates.sort_unstable_by_key(|&(seq, _, _)| seq);
        for (_, ih, p) in behind_candidates {
            if st.total_bytes <= target {
                break;
            }
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files);
        }
        if st.total_bytes <= target {
            return;
        }

        type AheadScore = (u8, u32, Reverse<u64>);
        type AheadCandidate = (AheadScore, InfoHash, u32);
        let mut ahead_candidates: Vec<AheadCandidate> = st
            .entries
            .iter()
            .filter_map(|(&(ih, p), meta)| {
                if st.pinned.get(&(ih, p)).copied().unwrap_or(0) > 0 {
                    return None;
                }
                let is_active = st.active_torrents.get(&ih).copied().unwrap_or(0) > 0;
                if !is_active {
                    return Some(((2u8, 0u32, Reverse(meta.seq)), ih, p));
                }
                let nearest_prec = cursors_by_ih
                    .get(&ih)
                    .and_then(|cs| cs.iter().copied().filter(|&c| c <= p).max());
                let key = match nearest_prec {
                    Some(c) => (1u8, p.saturating_sub(c), Reverse(meta.seq)),
                    None => (0u8, 0u32, Reverse(meta.seq)),
                };
                Some((key, ih, p))
            })
            .collect();
        ahead_candidates.sort_unstable_by_key(|&(key, _, _)| key);
        while st.total_bytes > target {
            let Some((_, ih, p)) = ahead_candidates.pop() else {
                break;
            };
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files);
        }
        if st.total_bytes <= target {
            return;
        }

        let q_len = st.queue.len();
        let mut scanned = 0usize;
        while st.total_bytes > target && scanned < q_len {
            let Some((ih, p, seq)) = st.queue.pop_front() else {
                break;
            };
            scanned += 1;
            let Some(meta) = st.entries.get(&(ih, p)) else {
                continue;
            };
            if meta.seq != seq {
                continue;
            }
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files);
        }
    }
}

pub struct TorrentSeedingGate {
    active_readers: Arc<AtomicUsize>,
    prewarm_active: Arc<AtomicUsize>,
    seeding_wake: Arc<Notify>,
    ratio_hit_at: Mutex<Option<Instant>>,
    idle_since: Mutex<Option<Instant>>,
}

impl TorrentSeedingGate {
    pub fn new(
        active_readers: Arc<AtomicUsize>,
        prewarm_active: Arc<AtomicUsize>,
        seeding_wake: Arc<Notify>,
    ) -> Self {
        Self {
            active_readers,
            prewarm_active,
            seeding_wake,
            ratio_hit_at: Mutex::new(None),
            idle_since: Mutex::new(None),
        }
    }

    pub fn reset_ratio_timer(&self) {
        *self.ratio_hit_at.lock() = None;
    }

    pub fn reset_idle_timer(&self) {
        *self.idle_since.lock() = None;
    }

    pub fn mark_idle_now(&self) {
        if self.active_readers.load(Ordering::Acquire) + self.prewarm_active.load(Ordering::Acquire)
            == 0
        {
            let mut guard = self.idle_since.lock();
            if guard.is_none() {
                *guard = Some(Instant::now());
            }
            self.seeding_wake.notify_one();
        }
    }

    pub fn record_or_check_idle_grace(&self, grace: Duration) -> bool {
        let mut guard = self.idle_since.lock();
        if let Some(hit) = *guard {
            hit.elapsed() >= grace
        } else {
            *guard = Some(Instant::now());
            false
        }
    }

    pub fn record_or_check_ratio_grace(&self, grace: Duration) -> bool {
        let mut guard = self.ratio_hit_at.lock();
        if let Some(hit) = *guard {
            hit.elapsed() >= grace
        } else {
            *guard = Some(Instant::now());
            false
        }
    }
}

#[cfg(test)]
struct Sha1State {
    h: [u32; 5],
    buf: [u8; 64],
    buf_len: usize,
    total_bytes: u64,
}

#[cfg(test)]
impl Sha1State {
    fn new() -> Self {
        Self {
            h: [
                0x6745_2301,
                0xEFCD_AB89,
                0x98BA_DCFE,
                0x1032_5476,
                0xC3D2_E1F0,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_bytes: 0,
        }
    }

    fn compress(h: &mut [u32; 5], block: &[u8; 64]) {
        let mut w = [0u32; 80];
        for (slot, chunk) in w[..16].iter_mut().zip(block.as_chunks::<4>().0) {
            *slot = u32::from_be_bytes(*chunk);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = *h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDCu32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_bytes = self.total_bytes.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.h, &block);
                self.buf_len = 0;
            }
        }
        let (blocks, tail) = data.as_chunks::<64>();
        for block in blocks {
            Self::compress(&mut self.h, block);
        }
        if !tail.is_empty() {
            self.buf[..tail.len()].copy_from_slice(tail);
            self.buf_len = tail.len();
        }
    }

    fn finish(mut self) -> [u8; 20] {
        let bit_len = self.total_bytes.wrapping_mul(8);
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..].fill(0);
            let block = self.buf;
            Self::compress(&mut self.h, &block);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buf;
        Self::compress(&mut self.h, &block);

        let mut out = [0u8; 20];
        for (slot, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.h.iter()) {
            *slot = word.to_be_bytes();
        }
        out
    }
}

#[cfg(test)]
fn sha1_zeros(len: usize) -> [u8; 20] {
    let mut hasher = Sha1State::new();
    let zeros = [0u8; 4096];
    let mut rem = len;
    while rem > 0 {
        let n = rem.min(zeros.len());
        hasher.update(&zeros[..n]);
        rem -= n;
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn concurrent_commit_piece_never_exceeds_max_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let max_bytes = 256 * 1024;
        let coord = Arc::new(CacheCoordinator::new(dir.path().to_path_buf(), max_bytes).unwrap());
        let ih = InfoHash([7u8; 20]);
        let done = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::new();
        for t in 0..4u32 {
            let c = Arc::clone(&coord);
            handles.push(std::thread::spawn(move || {
                for i in 0..40u32 {
                    let piece = t * 40 + i;
                    c.commit_piece(ih, piece, vec![piece as u8; 32 * 1024])
                        .unwrap();
                }
            }));
        }

        let obs_c = Arc::clone(&coord);
        let obs_done = Arc::clone(&done);
        let observer = std::thread::spawn(move || {
            while !obs_done.load(Ordering::Acquire) {
                let bytes = obs_c.cache_bytes();
                let cap = obs_c.cache_max_bytes();
                assert!(bytes <= cap, "cache_bytes {bytes} > cache_max_bytes {cap}");
                std::thread::yield_now();
            }
        });

        let shrink_c = Arc::clone(&coord);
        let shrinker = std::thread::spawn(move || {
            for cap in [192 * 1024, 128 * 1024, 256 * 1024, 64 * 1024] {
                shrink_c.set_max_bytes(cap);
                let bytes = shrink_c.cache_bytes();
                let cur_cap = shrink_c.cache_max_bytes();
                assert!(bytes <= cur_cap, "after set_max_bytes: {bytes} > {cur_cap}");
                std::thread::yield_now();
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        shrinker.join().unwrap();
        done.store(true, Ordering::Release);
        observer.join().unwrap();

        assert!(coord.cache_bytes() <= coord.cache_max_bytes());
    }

    #[test]
    fn sha1_zeros_matches_fips_180_4_vectors() {
        let digest = |data: &[u8]| {
            let mut h = Sha1State::new();
            h.update(data);
            h.finish()
        };
        assert_eq!(
            digest(b""),
            [
                0xda, 0x39, 0xa3, 0xee, 0x5e, 0x6b, 0x4b, 0x0d, 0x32, 0x55, 0xbf, 0xef, 0x95, 0x60,
                0x18, 0x90, 0xaf, 0xd8, 0x07, 0x09
            ]
        );
        assert_eq!(
            digest(b"abc"),
            [
                0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50,
                0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d
            ]
        );
        assert_eq!(
            digest(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            [
                0x84, 0x98, 0x3e, 0x44, 0x1c, 0x3b, 0xd2, 0x6e, 0xba, 0xae, 0x4a, 0xa1, 0xf9, 0x51,
                0x29, 0xe5, 0xe5, 0x46, 0x70, 0xf1
            ]
        );
        assert_eq!(sha1_zeros(65_536), digest(&vec![0u8; 65_536]));
        assert_eq!(sha1_zeros(137), digest(&[0u8; 137]));
    }

    #[test]
    fn concurrent_commit_shrink_usage_snapshot_never_exceeds_max_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let max_bytes = 256 * 1024;
        let coord = Arc::new(CacheCoordinator::new(dir.path().to_path_buf(), max_bytes).unwrap());
        let ih = InfoHash([9u8; 20]);
        let done = Arc::new(AtomicBool::new(false));
        let polls = Arc::new(AtomicU64::new(0));

        let mut writers = Vec::new();
        for t in 0..4u32 {
            let c = Arc::clone(&coord);
            writers.push(std::thread::spawn(move || {
                for i in 0..100u32 {
                    let piece = t * 100 + i;
                    c.commit_piece(ih, piece, vec![piece as u8; 32 * 1024])
                        .unwrap();
                }
            }));
        }

        let obs_c = Arc::clone(&coord);
        let obs_done = Arc::clone(&done);
        let obs_polls = Arc::clone(&polls);
        let observer = std::thread::spawn(move || {
            let mut local_polls = 0u64;
            while !obs_done.load(Ordering::Acquire) {
                let (bytes, cap) = obs_c.usage_snapshot();
                assert!(
                    bytes <= cap,
                    "torn usage_snapshot: cache_bytes {bytes} > cache_max_bytes {cap}"
                );
                local_polls += 1;
            }
            obs_polls.store(local_polls, Ordering::Release);
        });

        let shrink_c = Arc::clone(&coord);
        let shrinker = std::thread::spawn(move || {
            let pattern = [
                192 * 1024,
                128 * 1024,
                64 * 1024,
                256 * 1024,
                32 * 1024,
                128 * 1024,
            ];
            for _ in 0..50 {
                for &cap in &pattern {
                    shrink_c.set_max_bytes(cap);
                    let (bytes, cur_cap) = shrink_c.usage_snapshot();
                    assert!(bytes <= cur_cap, "after set_max_bytes: {bytes} > {cur_cap}");
                }
                std::thread::yield_now();
            }
        });

        for h in writers {
            h.join().unwrap();
        }
        shrinker.join().unwrap();
        done.store(true, Ordering::Release);
        observer.join().unwrap();

        let (bytes, cap) = coord.usage_snapshot();
        assert!(bytes <= cap);
        assert!(polls.load(Ordering::Acquire) > 0);
    }
}
