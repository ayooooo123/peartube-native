use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, bail};
use bytes::Bytes;
use parking_lot::Mutex;
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::metainfo::{InfoHash, TorrentMetadata};

const MAX_HOT_RAM_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PieceStatus {
    Needed,
    InFlight,
    Verified,
}

#[derive(Debug, Clone)]
struct CachedPieceMeta {
    len: u64,
    seq: u64,
    commit_seq: u64,
}

enum DiskCmd {
    Write {
        ih: InfoHash,
        piece_idx: u32,
        seq: u64,
        data: Bytes,
    },
    RemoveFiles(Vec<PathBuf>),
    RemoveTorrentDir(PathBuf),
    ClearAll(PathBuf),
    Flush(oneshot::Sender<()>),
}

type EvictListener = Arc<dyn Fn(InfoHash, u32) + Send + Sync>;

struct CacheState {
    next_seq: u64,
    next_commit_seq: u64,
    next_pin_id: u64,
    total_bytes: u64,
    max_bytes: u64,
    entries: HashMap<(InfoHash, u32), CachedPieceMeta>,
    pieces_by_torrent: HashMap<InfoHash, BTreeSet<u32>>,
    queue: VecDeque<(InfoHash, u32, u64)>,
    pinned: HashMap<(InfoHash, u32), usize>,
    active_torrents: HashMap<InfoHash, usize>,
    reader_cursors: HashMap<(InfoHash, u64), u32>,
    hot_ram: HashMap<(InfoHash, u32), (Bytes, u64)>,
    hot_queue: VecDeque<(InfoHash, u32, u64)>,
    hot_bytes: u64,
    pending_disk: HashMap<(InfoHash, u32), (Bytes, u64)>,
    listeners: HashMap<InfoHash, Vec<EvictListener>>,
}

impl CacheState {
    fn new(max_bytes: u64) -> Self {
        Self {
            next_seq: 0,
            next_commit_seq: 0,
            next_pin_id: 0,
            total_bytes: 0,
            max_bytes,
            entries: HashMap::new(),
            pieces_by_torrent: HashMap::new(),
            queue: VecDeque::new(),
            pinned: HashMap::new(),
            active_torrents: HashMap::new(),
            reader_cursors: HashMap::new(),
            hot_ram: HashMap::new(),
            hot_queue: VecDeque::new(),
            hot_bytes: 0,
            pending_disk: HashMap::new(),
            listeners: HashMap::new(),
        }
    }
}

pub struct PieceCache {
    cache_dir: PathBuf,
    max_bytes: AtomicU64,
    total_bytes: AtomicU64,
    state: Arc<Mutex<CacheState>>,
    disk_tx: mpsc::UnboundedSender<DiskCmd>,
}

impl PieceCache {
    pub fn new(cache_dir: PathBuf, max_bytes: u64) -> anyhow::Result<Arc<Self>> {
        fs::create_dir_all(&cache_dir)
            .with_context(|| format!("create piece cache dir {}", cache_dir.display()))?;
        let effective_max = max_bytes.max(16_384);
        let state = Arc::new(Mutex::new(CacheState::new(effective_max)));
        let (disk_tx, disk_rx) = mpsc::unbounded_channel();

        let cache = Arc::new(Self {
            cache_dir: cache_dir.clone(),
            max_bytes: AtomicU64::new(effective_max),
            total_bytes: AtomicU64::new(0),
            state: Arc::clone(&state),
            disk_tx,
        });

        cache.scan_existing_cache();
        cache.evict_if_needed();

        let state_bg = Arc::clone(&state);
        tokio::spawn(async move {
            run_disk_writer(cache_dir, state_bg, disk_rx).await;
        });

        Ok(cache)
    }

    pub fn register_evict_listener(&self, ih: InfoHash, cb: EvictListener) {
        self.state.lock().listeners.entry(ih).or_default().push(cb);
    }

    pub fn unregister_evict_listeners(&self, ih: InfoHash) {
        self.state.lock().listeners.remove(&ih);
    }

    pub fn cached_pieces_for(&self, ih: InfoHash) -> Vec<u32> {
        self.state
            .lock()
            .pieces_by_torrent
            .get(&ih)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn cached_pieces_with_len(&self, ih: InfoHash) -> Vec<(u32, u64)> {
        let st = self.state.lock();
        let Some(set) = st.pieces_by_torrent.get(&ih) else {
            return Vec::new();
        };
        set.iter()
            .filter_map(|&p| st.entries.get(&(ih, p)).map(|m| (p, m.len)))
            .collect()
    }

    pub fn contains_piece(&self, ih: InfoHash, piece_idx: u32) -> bool {
        self.state.lock().entries.contains_key(&(ih, piece_idx))
    }

    pub fn invalidate_piece(&self, ih: InfoHash, piece_idx: u32) {
        let mut to_remove_files = Vec::new();
        let mut evicted_items = Vec::new();
        let listeners: Vec<(InfoHash, EvictListener)>;
        {
            let mut st = self.state.lock();
            Self::remove_entry_locked(
                &self.cache_dir,
                &mut st,
                ih,
                piece_idx,
                true,
                &mut to_remove_files,
                &mut evicted_items,
            );
            self.total_bytes.store(st.total_bytes, Ordering::Release);
            listeners = Self::collect_listeners(&st, &evicted_items);
        }
        if !to_remove_files.is_empty() {
            let _ = self.disk_tx.send(DiskCmd::RemoveFiles(to_remove_files));
        }
        Self::fire_listeners(&listeners, &evicted_items);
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
                if fpath.extension().and_then(|s| s.to_str()) != Some("bin") {
                    continue;
                }
                let Some(stem) = fpath.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                let Ok(piece_idx) = stem.parse::<u32>() else {
                    continue;
                };
                let Ok(meta) = file_ent.metadata() else {
                    continue;
                };
                let len = meta.len();
                st.next_seq += 1;
                let seq = st.next_seq;
                st.entries.insert(
                    (ih, piece_idx),
                    CachedPieceMeta {
                        len,
                        seq,
                        commit_seq: 0,
                    },
                );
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
        let mut evicted_items = Vec::new();
        let listeners: Vec<(InfoHash, EvictListener)>;
        {
            let mut st = self.state.lock();
            let old_max = st.max_bytes;
            if new_max < old_max {
                Self::evict_to_target_locked(
                    &self.cache_dir,
                    &mut st,
                    new_max,
                    &mut to_remove_files,
                    &mut evicted_items,
                );
                self.total_bytes.store(st.total_bytes, Ordering::Release);
            }
            st.max_bytes = new_max;
            self.max_bytes.store(new_max, Ordering::Release);
            listeners = Self::collect_listeners(&st, &evicted_items);
        }
        if !to_remove_files.is_empty() {
            let _ = self.disk_tx.send(DiskCmd::RemoveFiles(to_remove_files));
        }
        Self::fire_listeners(&listeners, &evicted_items);
    }

    fn collect_listeners(
        st: &CacheState,
        evicted: &[(InfoHash, u32)],
    ) -> Vec<(InfoHash, EvictListener)> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for &(ih, _) in evicted {
            if seen.insert(ih)
                && let Some(cbs) = st.listeners.get(&ih)
            {
                for cb in cbs {
                    out.push((ih, Arc::clone(cb)));
                }
            }
        }
        out
    }

    fn fire_listeners(listeners: &[(InfoHash, EvictListener)], evicted: &[(InfoHash, u32)]) {
        for &(ih, piece_idx) in evicted {
            for (l_ih, cb) in listeners {
                if *l_ih == ih {
                    cb(ih, piece_idx);
                }
            }
        }
    }

    fn piece_path_in(cache_dir: &Path, ih: InfoHash, piece_idx: u32) -> PathBuf {
        cache_dir.join(ih.to_hex()).join(format!("{piece_idx}.bin"))
    }

    fn hot_ram_limit(&self) -> u64 {
        let cap = self.max_bytes.load(Ordering::Acquire);
        MAX_HOT_RAM_BYTES.min(cap).max(16_384)
    }

    fn insert_hot_ram(st: &mut CacheState, key: (InfoHash, u32), data: Bytes, limit: u64) {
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
        st: &mut CacheState,
        ih: InfoHash,
        piece_idx: u32,
        record_eviction: bool,
        to_remove_files: &mut Vec<PathBuf>,
        evicted_items: &mut Vec<(InfoHash, u32)>,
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
            st.pending_disk.remove(&(ih, piece_idx));
            to_remove_files.push(Self::piece_path_in(cache_dir, ih, piece_idx));
            if record_eviction {
                evicted_items.push((ih, piece_idx));
            }
        }
    }

    pub fn commit_piece(&self, ih: InfoHash, piece_idx: u32, data: Bytes) -> anyhow::Result<bool> {
        let len = data.len() as u64;
        let hot_limit = self.hot_ram_limit();
        let mut to_remove_files = Vec::new();
        let mut evicted_items = Vec::new();
        let listeners: Vec<(InfoHash, EvictListener)>;
        let committed_seq: u64;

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
                    &mut evicted_items,
                );
                self.total_bytes.store(st.total_bytes, Ordering::Release);
                listeners = Self::collect_listeners(&st, &evicted_items);
                drop(st);
                if !to_remove_files.is_empty() {
                    let _ = self.disk_tx.send(DiskCmd::RemoveFiles(to_remove_files));
                }
                Self::fire_listeners(&listeners, &evicted_items);
                return Ok(false);
            }

            let mut ignored_old = Vec::new();
            let mut ignored_ev = Vec::new();
            Self::remove_entry_locked(
                &self.cache_dir,
                &mut st,
                ih,
                piece_idx,
                false,
                &mut ignored_old,
                &mut ignored_ev,
            );

            let target = max.saturating_sub(len);
            Self::evict_to_target_locked(
                &self.cache_dir,
                &mut st,
                target,
                &mut to_remove_files,
                &mut evicted_items,
            );

            st.next_seq += 1;
            let seq = st.next_seq;
            st.next_commit_seq += 1;
            let cseq = st.next_commit_seq;
            committed_seq = cseq;
            st.entries.insert(
                (ih, piece_idx),
                CachedPieceMeta {
                    len,
                    seq,
                    commit_seq: cseq,
                },
            );
            st.pieces_by_torrent
                .entry(ih)
                .or_default()
                .insert(piece_idx);
            st.total_bytes = st.total_bytes.saturating_add(len);
            st.queue.push_back((ih, piece_idx, seq));
            st.pending_disk
                .insert((ih, piece_idx), (data.clone(), cseq));
            Self::insert_hot_ram(&mut st, (ih, piece_idx), data.clone(), hot_limit);
            self.total_bytes.store(st.total_bytes, Ordering::Release);
            listeners = Self::collect_listeners(&st, &evicted_items);
        }

        if !to_remove_files.is_empty() {
            let _ = self.disk_tx.send(DiskCmd::RemoveFiles(to_remove_files));
        }
        let _ = self.disk_tx.send(DiskCmd::Write {
            ih,
            piece_idx,
            seq: committed_seq,
            data,
        });
        Self::fire_listeners(&listeners, &evicted_items);
        Ok(true)
    }

    pub fn read_piece_slice(
        &self,
        ih: InfoHash,
        piece_idx: u32,
        piece_offset: usize,
        out: &mut [u8],
    ) -> anyhow::Result<bool> {
        let in_mem_hit = {
            let mut st = self.state.lock();
            if let Some((bytes, _)) = st.hot_ram.get(&(ih, piece_idx)).cloned() {
                st.next_seq += 1;
                let seq = st.next_seq;
                if let Some(meta) = st.entries.get_mut(&(ih, piece_idx)) {
                    meta.seq = seq;
                    st.queue.push_back((ih, piece_idx, seq));
                }
                if let Some(entry) = st.hot_ram.get_mut(&(ih, piece_idx)) {
                    entry.1 = seq;
                    st.hot_queue.push_back((ih, piece_idx, seq));
                }
                Some(bytes)
            } else if let Some((bytes, _)) = st.pending_disk.get(&(ih, piece_idx)).cloned() {
                Some(bytes)
            } else {
                None
            }
        };

        if let Some(bytes) = in_mem_hit {
            let end = piece_offset
                .checked_add(out.len())
                .context("piece slice offset overflow")?;
            if end > bytes.len() {
                self.invalidate_piece(ih, piece_idx);
                return Ok(false);
            }
            out.copy_from_slice(&bytes[piece_offset..end]);
            return Ok(true);
        }

        let exists = self.state.lock().entries.contains_key(&(ih, piece_idx));
        if !exists {
            return Ok(false);
        }

        let path = Self::piece_path_in(&self.cache_dir, ih, piece_idx);
        let Ok(disk_bytes) = fs::read(&path) else {
            self.invalidate_piece(ih, piece_idx);
            return Ok(false);
        };
        let end = piece_offset
            .checked_add(out.len())
            .context("piece slice offset overflow")?;
        if end > disk_bytes.len() {
            self.invalidate_piece(ih, piece_idx);
            return Ok(false);
        }
        out.copy_from_slice(&disk_bytes[piece_offset..end]);

        let hot_limit = self.hot_ram_limit();
        let mut st = self.state.lock();
        if st.entries.contains_key(&(ih, piece_idx)) {
            st.next_seq += 1;
            let seq = st.next_seq;
            if let Some(meta) = st.entries.get_mut(&(ih, piece_idx)) {
                meta.seq = seq;
                st.queue.push_back((ih, piece_idx, seq));
            }
            Self::insert_hot_ram(&mut st, (ih, piece_idx), Bytes::from(disk_bytes), hot_limit);
        }
        Ok(true)
    }

    pub fn evict_if_needed(&self) {
        let mut to_remove_files = Vec::new();
        let mut evicted_items = Vec::new();
        let listeners: Vec<(InfoHash, EvictListener)>;
        {
            let mut st = self.state.lock();
            let max = st.max_bytes;
            if st.total_bytes <= max {
                return;
            }
            Self::evict_to_target_locked(
                &self.cache_dir,
                &mut st,
                max,
                &mut to_remove_files,
                &mut evicted_items,
            );
            self.total_bytes.store(st.total_bytes, Ordering::Release);
            listeners = Self::collect_listeners(&st, &evicted_items);
        }
        if !to_remove_files.is_empty() {
            let _ = self.disk_tx.send(DiskCmd::RemoveFiles(to_remove_files));
        }
        Self::fire_listeners(&listeners, &evicted_items);
    }

    fn evict_to_target_locked(
        cache_dir: &Path,
        st: &mut CacheState,
        target: u64,
        to_remove_files: &mut Vec<PathBuf>,
        evicted_items: &mut Vec<(InfoHash, u32)>,
    ) {
        if st.total_bytes <= target {
            return;
        }

        // Pass 0: LRU over inactive and unpinned entries.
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
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files, evicted_items);
        }
        if st.total_bytes <= target {
            return;
        }

        // Pass 1: Active torrents with cursors: evict unpinned pieces strictly behind min_cursor.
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
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files, evicted_items);
        }
        if st.total_bytes <= target {
            return;
        }

        // Pass 2: Unpinned pieces furthest ahead of nearest preceding cursor.
        type AheadScore = (u8, u32, Reverse<u64>);
        let mut ahead_candidates: Vec<(AheadScore, InfoHash, u32)> = st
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
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files, evicted_items);
        }
        if st.total_bytes <= target {
            return;
        }

        // Pass 3: Fallback over pinned entries if pinned pieces alone exceed target.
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
            Self::remove_entry_locked(cache_dir, st, ih, p, true, to_remove_files, evicted_items);
        }
    }

    pub fn pin_cursor(
        self: &Arc<Self>,
        ih: InfoHash,
        cur_piece: u32,
        max_piece: u32,
        dpl: u64,
    ) -> PinGuard {
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        let span = ((max_bytes / 2) / dpl.max(1)).clamp(1, 4) as u32;
        let first_piece = cur_piece.min(max_piece);
        let last_piece = first_piece
            .saturating_add(span.saturating_sub(1))
            .min(max_piece);

        let mut st = self.state.lock();
        st.next_pin_id += 1;
        let pin_id = st.next_pin_id;
        *st.active_torrents.entry(ih).or_insert(0) += 1;
        st.reader_cursors.insert((ih, pin_id), first_piece);
        for p in first_piece..=last_piece {
            *st.pinned.entry((ih, p)).or_insert(0) += 1;
        }
        PinGuard {
            cache: Arc::clone(self),
            ih,
            pin_id,
            first_piece,
            last_piece,
            max_piece,
            span,
        }
    }

    pub fn remove_torrent_cache(&self, ih: InfoHash) {
        let mut paths = Vec::new();
        let mut ignored_ev = Vec::new();
        {
            let mut st = self.state.lock();
            let keys: Vec<u32> = st
                .pieces_by_torrent
                .get(&ih)
                .map(|s| s.iter().copied().collect())
                .unwrap_or_default();
            for p in keys {
                Self::remove_entry_locked(
                    &self.cache_dir,
                    &mut st,
                    ih,
                    p,
                    false,
                    &mut paths,
                    &mut ignored_ev,
                );
            }
            self.total_bytes.store(st.total_bytes, Ordering::Release);
        }
        if !paths.is_empty() {
            let _ = self.disk_tx.send(DiskCmd::RemoveFiles(paths));
        }
        let _ = self
            .disk_tx
            .send(DiskCmd::RemoveTorrentDir(self.cache_dir.join(ih.to_hex())));
    }

    pub fn clear_all(&self) {
        {
            let mut st = self.state.lock();
            st.entries.clear();
            st.pieces_by_torrent.clear();
            st.queue.clear();
            st.hot_ram.clear();
            st.hot_queue.clear();
            st.pending_disk.clear();
            st.total_bytes = 0;
            st.hot_bytes = 0;
            self.total_bytes.store(0, Ordering::Release);
        }
        let _ = self.disk_tx.send(DiskCmd::ClearAll(self.cache_dir.clone()));
    }

    pub async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.disk_tx.send(DiskCmd::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

async fn run_disk_writer(
    cache_dir: PathBuf,
    state: Arc<Mutex<CacheState>>,
    mut rx: mpsc::UnboundedReceiver<DiskCmd>,
) {
    let mut tmp_seq: u64 = 1;
    while let Some(cmd) = rx.recv().await {
        match cmd {
            DiskCmd::Write {
                ih,
                piece_idx,
                seq,
                data,
            } => {
                let still_valid = {
                    let st = state.lock();
                    st.entries
                        .get(&(ih, piece_idx))
                        .is_some_and(|m| m.commit_seq == seq)
                };
                if !still_valid {
                    continue;
                }
                let path = PieceCache::piece_path_in(&cache_dir, ih, piece_idx);
                tmp_seq += 1;
                let cur_tmp = tmp_seq;
                let data_clone = data.clone();
                let res = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                    if let Some(parent) = path.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    let tmp = path.with_extension(format!("tmp.{cur_tmp}"));
                    {
                        let mut f = fs::File::create(&tmp)?;
                        f.write_all(&data_clone)?;
                    }
                    fs::rename(&tmp, &path)?;
                    Ok(())
                })
                .await;

                let mut st = state.lock();
                if let Some((_, p_seq)) = st.pending_disk.get(&(ih, piece_idx))
                    && *p_seq == seq
                {
                    st.pending_disk.remove(&(ih, piece_idx));
                }
                if res.is_err() || !st.entries.contains_key(&(ih, piece_idx)) {
                    let p = PieceCache::piece_path_in(&cache_dir, ih, piece_idx);
                    drop(st);
                    let _ = fs::remove_file(p);
                }
            }
            DiskCmd::RemoveFiles(paths) => {
                let _ = tokio::task::spawn_blocking(move || {
                    for p in paths {
                        let _ = fs::remove_file(p);
                    }
                })
                .await;
            }
            DiskCmd::RemoveTorrentDir(dir) => {
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = fs::remove_dir_all(dir);
                })
                .await;
            }
            DiskCmd::ClearAll(dir) => {
                let _ = tokio::task::spawn_blocking(move || {
                    if let Ok(entries) = fs::read_dir(&dir) {
                        for ent in entries.flatten() {
                            let path = ent.path();
                            if path.is_dir() {
                                let _ = fs::remove_dir_all(path);
                            } else {
                                let _ = fs::remove_file(path);
                            }
                        }
                    }
                })
                .await;
            }
            DiskCmd::Flush(tx) => {
                let _ = tx.send(());
            }
        }
    }
}

pub struct PinGuard {
    cache: Arc<PieceCache>,
    ih: InfoHash,
    pin_id: u64,
    first_piece: u32,
    last_piece: u32,
    max_piece: u32,
    span: u32,
}

impl PinGuard {
    pub fn last_piece(&self) -> u32 {
        self.last_piece
    }

    pub fn advance_to(&mut self, new_piece: u32) {
        let new_first = new_piece.min(self.max_piece);
        if new_first == self.first_piece {
            return;
        }
        let new_last = new_first
            .saturating_add(self.span.saturating_sub(1))
            .min(self.max_piece);

        let mut st = self.cache.state.lock();
        for p in self.first_piece..=self.last_piece {
            if let Some(count) = st.pinned.get_mut(&(self.ih, p)) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    st.pinned.remove(&(self.ih, p));
                }
            }
        }
        for p in new_first..=new_last {
            *st.pinned.entry((self.ih, p)).or_insert(0) += 1;
        }
        st.reader_cursors.insert((self.ih, self.pin_id), new_first);
        self.first_piece = new_first;
        self.last_piece = new_last;
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let mut st = self.cache.state.lock();
        st.reader_cursors.remove(&(self.ih, self.pin_id));
        if let Some(count) = st.active_torrents.get_mut(&self.ih) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                st.active_torrents.remove(&self.ih);
            }
        }
        for p in self.first_piece..=self.last_piece {
            if let Some(count) = st.pinned.get_mut(&(self.ih, p)) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    st.pinned.remove(&(self.ih, p));
                }
            }
        }
    }
}

pub struct LocalDiskBacking {
    output_folder: PathBuf,
    files: Vec<(PathBuf, u64, u64)>, // (relative path, offset, length)
}

impl LocalDiskBacking {
    pub fn from_metadata(output_folder: &Path, meta: &TorrentMetadata) -> Self {
        let files = meta
            .files
            .iter()
            .map(|f| (output_folder.join(&f.path), f.offset, f.length))
            .collect();
        Self {
            output_folder: output_folder.to_path_buf(),
            files,
        }
    }

    pub fn verify_all_pieces(&self, meta: &TorrentMetadata) -> anyhow::Result<Vec<bool>> {
        let mut out = vec![false; meta.layout.num_pieces as usize];
        let mut buf = Vec::new();
        for piece_idx in 0..meta.layout.num_pieces {
            let p_len = meta.layout.piece_size(piece_idx).unwrap_or(0) as usize;
            buf.resize(p_len, 0);
            if self.read_piece(meta, piece_idx, 0, &mut buf).is_ok() {
                let d = digest(&SHA1_FOR_LEGACY_USE_ONLY, &buf);
                if d.as_ref() == meta.piece_hashes[piece_idx as usize] {
                    out[piece_idx as usize] = true;
                }
            }
        }
        Ok(out)
    }

    pub fn read_piece(
        &self,
        meta: &TorrentMetadata,
        piece_idx: u32,
        piece_offset: usize,
        out: &mut [u8],
    ) -> anyhow::Result<()> {
        let p_off = meta
            .layout
            .piece_offset(piece_idx)
            .context("invalid piece index")?;
        let p_len = meta
            .layout
            .piece_size(piece_idx)
            .context("invalid piece index")? as usize;
        let end = piece_offset
            .checked_add(out.len())
            .context("piece slice offset overflow")?;
        if end > p_len {
            bail!("read_piece out of bounds for piece {piece_idx}");
        }
        let mut abs = p_off + piece_offset as u64;
        let mut written = 0usize;

        while written < out.len() {
            let mut matched = false;
            for (path, f_off, f_len) in &self.files {
                let f_end = f_off + f_len;
                if abs >= *f_off && abs < f_end {
                    let rel_off = abs - f_off;
                    let avail = (f_end - abs) as usize;
                    let take = (out.len() - written).min(avail);
                    let mut f = fs::File::open(path).with_context(|| {
                        format!(
                            "open local seeding file {} in {}",
                            path.display(),
                            self.output_folder.display()
                        )
                    })?;
                    f.seek(SeekFrom::Start(rel_off))?;
                    f.read_exact(&mut out[written..written + take])?;
                    written += take;
                    abs += take as u64;
                    matched = true;
                    break;
                }
            }
            if !matched {
                bail!("no local file covers offset {abs}");
            }
        }
        Ok(())
    }
}

pub enum PieceBacking {
    Cache(Arc<PieceCache>),
    Local(Arc<LocalDiskBacking>),
}

pub struct TorrentPieceStore {
    pub info_hash: InfoHash,
    pub metadata: TorrentMetadata,
    pub backing: PieceBacking,
    statuses: parking_lot::RwLock<Vec<PieceStatus>>,
    pub piece_notify: Arc<Notify>,
    pub wanted_files: parking_lot::RwLock<HashSet<usize>>,
    wanted_pieces: parking_lot::RwLock<Vec<bool>>,
}

impl TorrentPieceStore {
    pub fn new_streaming(
        metadata: TorrentMetadata,
        cache: Arc<PieceCache>,
        only_files: Option<&[usize]>,
    ) -> Arc<Self> {
        let num_pieces = metadata.layout.num_pieces as usize;
        let mut statuses = vec![PieceStatus::Needed; num_pieces];
        for (p, len) in cache.cached_pieces_with_len(metadata.info_hash) {
            if metadata
                .layout
                .piece_size(p)
                .is_some_and(|expected| u64::from(expected) == len)
            {
                if let Some(slot) = statuses.get_mut(p as usize) {
                    *slot = PieceStatus::Verified;
                }
            } else {
                cache.invalidate_piece(metadata.info_hash, p);
            }
        }

        let mut wanted_files = HashSet::new();
        if let Some(list) = only_files {
            wanted_files.extend(list.iter().copied());
        } else {
            for f in &metadata.files {
                wanted_files.insert(f.idx);
            }
        }
        let wanted_pieces = compute_wanted_pieces(&metadata, &wanted_files);

        let store = Arc::new(Self {
            info_hash: metadata.info_hash,
            metadata,
            backing: PieceBacking::Cache(Arc::clone(&cache)),
            statuses: parking_lot::RwLock::new(statuses),
            piece_notify: Arc::new(Notify::new()),
            wanted_files: parking_lot::RwLock::new(wanted_files),
            wanted_pieces: parking_lot::RwLock::new(wanted_pieces),
        });

        let weak = Arc::downgrade(&store);
        cache.register_evict_listener(
            store.info_hash,
            Arc::new(move |_ih, piece_idx| {
                if let Some(me) = weak.upgrade() {
                    let mut st = me.statuses.write();
                    if let Some(slot) = st.get_mut(piece_idx as usize)
                        && *slot == PieceStatus::Verified
                    {
                        *slot = PieceStatus::Needed;
                    }
                }
            }),
        );
        store
    }

    pub fn new_local_seeder(
        metadata: TorrentMetadata,
        backing: Arc<LocalDiskBacking>,
        verified: Vec<bool>,
    ) -> Arc<Self> {
        let statuses = verified
            .into_iter()
            .map(|ok| {
                if ok {
                    PieceStatus::Verified
                } else {
                    PieceStatus::Needed
                }
            })
            .collect();
        let wanted_files: HashSet<usize> = metadata.files.iter().map(|f| f.idx).collect();
        let wanted_pieces = vec![true; metadata.layout.num_pieces as usize];
        Arc::new(Self {
            info_hash: metadata.info_hash,
            metadata,
            backing: PieceBacking::Local(backing),
            statuses: parking_lot::RwLock::new(statuses),
            piece_notify: Arc::new(Notify::new()),
            wanted_files: parking_lot::RwLock::new(wanted_files),
            wanted_pieces: parking_lot::RwLock::new(wanted_pieces),
        })
    }

    pub fn update_only_files(&self, files: &HashSet<usize>) -> bool {
        let changed = {
            let mut wf = self.wanted_files.write();
            if *wf == *files {
                false
            } else {
                *wf = files.clone();
                true
            }
        };
        if changed {
            let next = compute_wanted_pieces(&self.metadata, files);
            *self.wanted_pieces.write() = next;
        }
        changed
    }

    pub fn only_files(&self) -> Vec<usize> {
        self.wanted_files.read().iter().copied().collect()
    }

    pub fn is_piece_wanted(&self, piece_idx: u32) -> bool {
        self.wanted_pieces
            .read()
            .get(piece_idx as usize)
            .copied()
            .unwrap_or(false)
    }

    pub fn piece_status(&self, piece_idx: u32) -> PieceStatus {
        self.statuses
            .read()
            .get(piece_idx as usize)
            .copied()
            .unwrap_or(PieceStatus::Needed)
    }

    pub fn set_piece_status(&self, piece_idx: u32, status: PieceStatus) {
        if let Some(slot) = self.statuses.write().get_mut(piece_idx as usize) {
            *slot = status;
        }
    }

    pub fn is_finished(&self) -> bool {
        let st = self.statuses.read();
        let wanted = self.wanted_pieces.read();
        let mut any_wanted = false;
        for (idx, &w) in wanted.iter().enumerate() {
            if w {
                any_wanted = true;
                if st.get(idx).copied() != Some(PieceStatus::Verified) {
                    return false;
                }
            }
        }
        any_wanted
    }

    pub fn bitfield_bytes(&self) -> Bytes {
        let st = self.statuses.read();
        let byte_len = st.len().div_ceil(8);
        let mut out = vec![0u8; byte_len];
        for (idx, status) in st.iter().enumerate() {
            if *status == PieceStatus::Verified {
                out[idx / 8] |= 1 << (7 - (idx % 8));
            }
        }
        Bytes::from(out)
    }

    pub fn verify_and_commit(&self, piece_idx: u32, data: Vec<u8>) -> anyhow::Result<bool> {
        let Some(expected_hash) = self.metadata.piece_hashes.get(piece_idx as usize) else {
            bail!("piece {piece_idx} out of range");
        };
        let actual = digest(&SHA1_FOR_LEGACY_USE_ONLY, &data);
        if actual.as_ref() != expected_hash {
            self.set_piece_status(piece_idx, PieceStatus::Needed);
            return Ok(false);
        }

        let bytes = Bytes::from(data);
        match &self.backing {
            PieceBacking::Cache(cache) => {
                let stored = cache.commit_piece(self.info_hash, piece_idx, bytes)?;
                if stored {
                    let still_cached = {
                        let mut st = self.statuses.write();
                        let present = cache.contains_piece(self.info_hash, piece_idx);
                        if let Some(slot) = st.get_mut(piece_idx as usize) {
                            *slot = if present {
                                PieceStatus::Verified
                            } else {
                                PieceStatus::Needed
                            };
                        }
                        present
                    };
                    if still_cached {
                        self.piece_notify.notify_waiters();
                    }
                    Ok(still_cached)
                } else {
                    self.set_piece_status(piece_idx, PieceStatus::Needed);
                    Ok(false)
                }
            }
            PieceBacking::Local(_) => {
                self.set_piece_status(piece_idx, PieceStatus::Verified);
                self.piece_notify.notify_waiters();
                Ok(true)
            }
        }
    }

    pub fn read_slice(
        &self,
        piece_idx: u32,
        piece_offset: usize,
        out: &mut [u8],
    ) -> anyhow::Result<bool> {
        match &self.backing {
            PieceBacking::Cache(cache) => {
                let ok = cache.read_piece_slice(self.info_hash, piece_idx, piece_offset, out)?;
                if !ok {
                    // Ensure evicted piece flips back to Needed without delete/re-add.
                    let mut st = self.statuses.write();
                    if let Some(slot) = st.get_mut(piece_idx as usize)
                        && *slot == PieceStatus::Verified
                    {
                        *slot = PieceStatus::Needed;
                    }
                }
                Ok(ok)
            }
            PieceBacking::Local(local) => {
                if self.piece_status(piece_idx) != PieceStatus::Verified {
                    return Ok(false);
                }
                local.read_piece(&self.metadata, piece_idx, piece_offset, out)?;
                Ok(true)
            }
        }
    }
}

fn compute_wanted_pieces(meta: &TorrentMetadata, wanted_files: &HashSet<usize>) -> Vec<bool> {
    let n = meta.layout.num_pieces as usize;
    let mut wanted = vec![false; n];
    let pl = u64::from(meta.layout.piece_length.max(1));
    for f in &meta.files {
        if !wanted_files.contains(&f.idx) || f.length == 0 {
            continue;
        }
        let first = (f.offset / pl) as usize;
        let last = ((f.offset + f.length - 1) / pl) as usize;
        for slot in wanted.iter_mut().take((last + 1).min(n)).skip(first) {
            *slot = true;
        }
    }
    wanted
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{create_torrent_bytes, parse_torrent_bytes};

    #[tokio::test(flavor = "multi_thread")]
    async fn sha1_failure_requeues_and_pass_wakes_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sample.bin");
        let payload = vec![0x5Au8; 65_536];
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache = PieceCache::new(dir.path().join("pieces"), 1024 * 1024).unwrap();
        let store = TorrentPieceStore::new_streaming(meta, Arc::clone(&cache), None);

        // Bad SHA-1 keeps piece Needed
        let ok_bad = store.verify_and_commit(0, vec![0x00; 32_768]).unwrap();
        assert!(!ok_bad);
        assert_eq!(store.piece_status(0), PieceStatus::Needed);

        // Register waiter BEFORE verify_and_commit: notify_waiters() wakes only registered
        // waiters, and the spawned task may not have polled notified() before the commit.
        let mut notified = Box::pin(Arc::clone(&store.piece_notify).notified_owned());
        notified.as_mut().enable();
        let waiter = tokio::spawn(async move {
            tokio::time::timeout(std::time::Duration::from_secs(2), notified)
                .await
                .is_ok()
        });

        let ok_good = store.verify_and_commit(0, vec![0x5Au8; 32_768]).unwrap();
        assert!(ok_good);
        assert_eq!(store.piece_status(0), PieceStatus::Verified);
        assert!(waiter.await.unwrap());

        let mut out = vec![0u8; 16];
        assert!(store.read_slice(0, 100, &mut out).unwrap());
        assert_eq!(out, vec![0x5Au8; 16]);
        cache.flush().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn eviction_flips_piece_to_needed_without_readd_and_persists_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("evict.bin");
        let payload: Vec<u8> = (0..(256 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache_dir = dir.path().join("pieces");
        let cache = PieceCache::new(cache_dir.clone(), 65_536).unwrap();
        let store = TorrentPieceStore::new_streaming(meta.clone(), Arc::clone(&cache), None);

        for p in 0..4u32 {
            let start = p as usize * 32_768;
            let slice = payload[start..start + 32_768].to_vec();
            assert!(store.verify_and_commit(p, slice).unwrap());
        }

        // Pieces 0 and 1 must have been evicted and flipped back to Needed in-place
        assert_eq!(store.piece_status(0), PieceStatus::Needed);
        assert_eq!(store.piece_status(1), PieceStatus::Needed);
        assert_eq!(store.piece_status(2), PieceStatus::Verified);
        assert_eq!(store.piece_status(3), PieceStatus::Verified);
        assert_eq!(cache.cache_bytes(), 65_536);

        cache.flush().await;
        drop(store);
        drop(cache);

        // Reload on same dir: pieces 2 & 3 reload as Verified, 0 & 1 stay Needed
        let cache2 = PieceCache::new(cache_dir, 65_536).unwrap();
        assert_eq!(cache2.cache_bytes(), 65_536);
        let store2 = TorrentPieceStore::new_streaming(meta, cache2, None);
        assert_eq!(store2.piece_status(0), PieceStatus::Needed);
        assert_eq!(store2.piece_status(2), PieceStatus::Verified);
        assert_eq!(store2.piece_status(3), PieceStatus::Verified);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hot_ram_hit_persists_to_disk_on_flush_and_reloads() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hot_persist.bin");
        let payload: Vec<u8> = (0..(64 * 1024)).map(|i| (i % 239) as u8).collect();
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache_dir = dir.path().join("pieces");
        let cache = PieceCache::new(cache_dir.clone(), 512 * 1024).unwrap();
        let store = TorrentPieceStore::new_streaming(meta.clone(), Arc::clone(&cache), None);

        assert!(
            store
                .verify_and_commit(0, payload[..32_768].to_vec())
                .unwrap()
        );
        // Immediate hot_ram hit before disk writer completes
        let mut out = vec![0u8; 64];
        assert!(store.read_slice(0, 0, &mut out).unwrap());
        assert_eq!(out, payload[..64]);

        cache.flush().await;
        assert!(
            cache_dir
                .join(meta.info_hash.to_hex())
                .join("0.bin")
                .is_file(),
            "hot_ram read must not suppress disk write"
        );
        assert!(cache.state.lock().pending_disk.is_empty());
        drop(store);
        drop(cache);

        let cache2 = PieceCache::new(cache_dir, 512 * 1024).unwrap();
        let store2 = TorrentPieceStore::new_streaming(meta, cache2, None);
        assert_eq!(store2.piece_status(0), PieceStatus::Verified);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn truncated_bin_file_on_disk_invalidates_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("trunc.bin");
        let payload: Vec<u8> = (0..(64 * 1024)).map(|i| (i % 233) as u8).collect();
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(32_768), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache_dir = dir.path().join("pieces");
        let ih_dir = cache_dir.join(meta.info_hash.to_hex());
        std::fs::create_dir_all(&ih_dir).unwrap();
        // Piece 0 has a 10-byte truncated file (length mismatch on reload)
        let p0_path = ih_dir.join("0.bin");
        std::fs::write(&p0_path, b"short10byt").unwrap();
        // Piece 1 has matching size on scan, then gets truncated before read_slice
        let p1_path = ih_dir.join("1.bin");
        std::fs::write(&p1_path, &payload[32_768..]).unwrap();

        let cache = PieceCache::new(cache_dir, 512 * 1024).unwrap();
        let store = TorrentPieceStore::new_streaming(meta, Arc::clone(&cache), None);
        assert_eq!(store.piece_status(0), PieceStatus::Needed);
        assert_eq!(store.piece_status(1), PieceStatus::Verified);

        // Corrupt piece 1 on disk after startup, then attempt read_slice -> self-heals to Needed
        std::fs::write(&p1_path, b"truncated").unwrap();
        let mut out = vec![0u8; 64];
        assert!(!store.read_slice(1, 0, &mut out).unwrap());
        assert_eq!(store.piece_status(1), PieceStatus::Needed);
        cache.flush().await;
        assert!(!p1_path.exists());
    }
}
