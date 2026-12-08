use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::piece_store::{PieceStatus, TorrentPieceStore};

pub const BLOCK_SIZE: u32 = 16_384;
const BLOCK_TIMEOUT: Duration = Duration::from_secs(4);
const MAX_CACHED_ASSEMBLIES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub piece: u32,
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct ReaderWindow {
    pub id: u64,
    pub current_piece: u32,
    pub end_piece: u32,
}

#[derive(Debug, Clone)]
struct BlockSlot {
    received: bool,
    requested_by: Vec<(u64, Instant)>,
}

struct PieceAssembly {
    data: Vec<u8>,
    blocks: Vec<BlockSlot>,
    received_count: usize,
}

impl PieceAssembly {
    fn new(piece_len: usize) -> Self {
        let num_blocks = piece_len.div_ceil(BLOCK_SIZE as usize).max(1);
        Self {
            data: vec![0u8; piece_len],
            blocks: vec![
                BlockSlot {
                    received: false,
                    requested_by: Vec::new(),
                };
                num_blocks
            ],
            received_count: 0,
        }
    }
}

struct SchedulerInner {
    next_reader_id: u64,
    readers: HashMap<u64, ReaderWindow>,
    prewarm_urgent: Vec<u32>,
    prewarm_pieces: BTreeSet<u32>,
    assemblies: HashMap<u32, PieceAssembly>,
    peer_in_flight: HashMap<u64, HashSet<BlockKey>>,
}

pub struct PieceScheduler {
    store: Arc<TorrentPieceStore>,
    cache_max_bytes: Arc<std::sync::atomic::AtomicU64>,
    inner: Mutex<SchedulerInner>,
}

impl PieceScheduler {
    pub fn new(
        store: Arc<TorrentPieceStore>,
        cache_max_bytes: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            store,
            cache_max_bytes,
            inner: Mutex::new(SchedulerInner {
                next_reader_id: 0,
                readers: HashMap::new(),
                prewarm_urgent: Vec::new(),
                prewarm_pieces: BTreeSet::new(),
                assemblies: HashMap::new(),
                peer_in_flight: HashMap::new(),
            }),
        }
    }

    pub fn register_reader(&self, current_piece: u32, end_piece: u32) -> u64 {
        let mut st = self.inner.lock();
        st.next_reader_id += 1;
        let id = st.next_reader_id;
        st.readers.insert(
            id,
            ReaderWindow {
                id,
                current_piece,
                end_piece,
            },
        );
        id
    }

    pub fn update_reader(&self, id: u64, current_piece: u32) {
        let mut st = self.inner.lock();
        if let Some(r) = st.readers.get_mut(&id) {
            r.current_piece = current_piece.min(r.end_piece);
        }
        self.prune_abandoned_assemblies_locked(&mut st);
    }

    pub fn unregister_reader(&self, id: u64) {
        let mut st = self.inner.lock();
        st.readers.remove(&id);
        self.prune_abandoned_assemblies_locked(&mut st);
    }

    pub fn set_prewarm_windows(&self, file_offset: u64, file_len: u64, prewarm_bytes: u64) {
        if file_len == 0 || prewarm_bytes == 0 {
            return;
        }
        let pl = u64::from(self.store.metadata.layout.piece_length.max(1));
        let num_pieces = self.store.metadata.layout.num_pieces;
        if num_pieces == 0 {
            return;
        }
        let first_piece = (file_offset / pl) as u32;
        let last_piece = ((file_offset + file_len - 1) / pl) as u32;
        let head_end_off = file_offset + prewarm_bytes.min(file_len) - 1;
        let head_end = ((head_end_off / pl) as u32).min(last_piece);

        let tail_len = prewarm_bytes.min(file_len);
        let tail_start_off = file_offset + file_len - tail_len;
        let tail_start = ((tail_start_off / pl) as u32).max(first_piece);

        let mut st = self.inner.lock();
        st.prewarm_pieces.clear();
        st.prewarm_urgent.clear();

        // Cold-start urgent pieces: piece 0 of file + tail end piece (MKV Cues / MP4 moov)
        st.prewarm_urgent.push(first_piece);
        if first_piece < head_end {
            st.prewarm_urgent.push(first_piece + 1);
        }
        if last_piece > first_piece {
            st.prewarm_urgent.push(last_piece);
            if last_piece.saturating_sub(1) >= tail_start && last_piece - 1 > first_piece {
                st.prewarm_urgent.push(last_piece - 1);
            }
        }
        for p in first_piece..=head_end {
            st.prewarm_pieces.insert(p);
        }
        for p in tail_start..=last_piece {
            st.prewarm_pieces.insert(p);
        }
    }

    pub fn clear_prewarm(&self) {
        let mut st = self.inner.lock();
        st.prewarm_pieces.clear();
        st.prewarm_urgent.clear();
        self.prune_abandoned_assemblies_locked(&mut st);
    }

    pub fn is_prewarm_complete(&self) -> bool {
        let st = self.inner.lock();
        st.prewarm_pieces
            .iter()
            .all(|&p| self.store.piece_status(p) == PieceStatus::Verified)
    }

    pub fn has_active_demand(&self) -> bool {
        let st = self.inner.lock();
        !st.readers.is_empty()
            || st
                .prewarm_pieces
                .iter()
                .any(|&p| self.store.piece_status(p) != PieceStatus::Verified)
    }

    pub fn has_wanted_from_peer(&self, peer_has: &[bool]) -> bool {
        let st = self.inner.lock();
        let (urgent, normal) = self.build_priority_lists(&st);
        urgent.into_iter().chain(normal).any(|p| {
            peer_has.get(p as usize).copied().unwrap_or(false)
                && self.store.is_piece_wanted(p)
                && self.store.piece_status(p) != PieceStatus::Verified
        })
    }

    pub fn disconnect_peer(&self, peer_id: u64) {
        let mut st = self.inner.lock();
        st.peer_in_flight.remove(&peer_id);
        for assembly in st.assemblies.values_mut() {
            for slot in &mut assembly.blocks {
                slot.requested_by.retain(|(pid, _)| *pid != peer_id);
            }
        }
    }

    pub fn stale_cancellations_for_peer(&self, peer_id: u64) -> Vec<BlockKey> {
        let mut st = self.inner.lock();
        let (urgent, normal) = self.build_priority_lists(&st);
        let active_set: HashSet<u32> = urgent.into_iter().chain(normal).collect();
        let Some(in_flight) = st.peer_in_flight.get_mut(&peer_id) else {
            return Vec::new();
        };
        let mut cancels = Vec::new();
        in_flight.retain(|k| {
            let keep = active_set.contains(&k.piece)
                && self.store.piece_status(k.piece) != PieceStatus::Verified;
            if !keep {
                cancels.push(*k);
            }
            keep
        });
        if !cancels.is_empty() {
            for k in &cancels {
                if let Some(asm) = st.assemblies.get_mut(&k.piece) {
                    let b_idx = (k.begin / BLOCK_SIZE) as usize;
                    if let Some(slot) = asm.blocks.get_mut(b_idx) {
                        slot.requested_by.retain(|(pid, _)| *pid != peer_id);
                    }
                }
            }
            self.prune_abandoned_assemblies_locked(&mut st);
        }
        cancels
    }

    pub fn pick_requests_for_peer(
        &self,
        peer_id: u64,
        peer_has: &[bool],
        max_window: usize,
        now: Instant,
    ) -> Vec<BlockKey> {
        let mut st = self.inner.lock();
        Self::expire_timeouts_locked(&mut st, now);
        self.prune_abandoned_assemblies_locked(&mut st);

        let cur_in_flight = st.peer_in_flight.get(&peer_id).map_or(0, HashSet::len);
        let budget = max_window.saturating_sub(cur_in_flight);
        if budget == 0 {
            return Vec::new();
        }

        let (urgent_pieces, normal_pieces) = self.build_priority_lists(&st);
        let mut chosen = Vec::new();

        // Pass A: Unrequested blocks in urgent pieces, then normal lookahead/prewarm pieces
        for &piece in urgent_pieces.iter().chain(normal_pieces.iter()) {
            if chosen.len() >= budget {
                break;
            }
            if !peer_has.get(piece as usize).copied().unwrap_or(false) {
                continue;
            }
            if !self.store.is_piece_wanted(piece)
                || self.store.piece_status(piece) == PieceStatus::Verified
            {
                continue;
            }
            self.pick_blocks_from_piece(
                &mut st,
                peer_id,
                piece,
                false,
                budget - chosen.len(),
                now,
                &mut chosen,
            );
        }

        // Pass B (Endgame racing): duplicate-request urgent blocks already in-flight on other peers
        if chosen.len() < budget {
            for &piece in &urgent_pieces {
                if chosen.len() >= budget {
                    break;
                }
                if !peer_has.get(piece as usize).copied().unwrap_or(false) {
                    continue;
                }
                if !self.store.is_piece_wanted(piece)
                    || self.store.piece_status(piece) == PieceStatus::Verified
                {
                    continue;
                }
                self.pick_blocks_from_piece(
                    &mut st,
                    peer_id,
                    piece,
                    true,
                    budget - chosen.len(),
                    now,
                    &mut chosen,
                );
            }
        }

        chosen
    }

    #[allow(clippy::too_many_arguments)]
    fn pick_blocks_from_piece(
        &self,
        st: &mut SchedulerInner,
        peer_id: u64,
        piece: u32,
        endgame: bool,
        limit: usize,
        now: Instant,
        out: &mut Vec<BlockKey>,
    ) {
        if limit == 0 {
            return;
        }
        let Some(piece_len) = self.store.metadata.layout.piece_size(piece) else {
            return;
        };
        let asm = st
            .assemblies
            .entry(piece)
            .or_insert_with(|| PieceAssembly::new(piece_len as usize));
        let num_blocks = asm.blocks.len();
        let mut added = 0usize;

        for b_idx in 0..num_blocks {
            if added >= limit {
                break;
            }
            let begin = (b_idx as u32) * BLOCK_SIZE;
            let len = (piece_len - begin).min(BLOCK_SIZE);
            let slot = &mut asm.blocks[b_idx];
            if slot.received {
                continue;
            }
            let already_on_peer = slot.requested_by.iter().any(|(pid, _)| *pid == peer_id);
            if already_on_peer {
                continue;
            }
            if !endgame && !slot.requested_by.is_empty() {
                continue;
            }
            slot.requested_by.push((peer_id, now));
            let key = BlockKey {
                piece,
                begin,
                length: len,
            };
            st.peer_in_flight.entry(peer_id).or_default().insert(key);
            self.store.set_piece_status(piece, PieceStatus::InFlight);
            out.push(key);
            added += 1;
        }
    }

    fn prune_abandoned_assemblies_locked(&self, st: &mut SchedulerInner) {
        let (urgent, normal) = self.build_priority_lists(st);
        let active_set: HashSet<u32> = urgent.into_iter().chain(normal).collect();
        let mut reset_pieces = Vec::new();
        st.assemblies.retain(|&piece, asm| {
            let has_in_flight = asm.blocks.iter().any(|b| !b.requested_by.is_empty());
            let keep = active_set.contains(&piece) || has_in_flight;
            if !keep {
                reset_pieces.push(piece);
            }
            keep
        });
        if st.assemblies.len() > MAX_CACHED_ASSEMBLIES {
            let removable: Vec<u32> = st
                .assemblies
                .iter()
                .filter(|(p, asm)| {
                    !active_set.contains(p) && asm.blocks.iter().all(|b| b.requested_by.is_empty())
                })
                .map(|(&p, _)| p)
                .collect();
            for p in removable {
                if st.assemblies.len() <= MAX_CACHED_ASSEMBLIES {
                    break;
                }
                st.assemblies.remove(&p);
                reset_pieces.push(p);
            }
        }
        for p in reset_pieces {
            if self.store.piece_status(p) == PieceStatus::InFlight {
                self.store.set_piece_status(p, PieceStatus::Needed);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn assembly_count(&self) -> usize {
        self.inner.lock().assemblies.len()
    }

    pub fn on_block_received(
        &self,
        peer_id: u64,
        piece: u32,
        begin: u32,
        data: &[u8],
    ) -> BlockReceiveResult {
        if !begin.is_multiple_of(BLOCK_SIZE) {
            return BlockReceiveResult::default();
        }
        let b_idx = (begin / BLOCK_SIZE) as usize;
        let Some(piece_len) = self.store.metadata.layout.piece_size(piece) else {
            return BlockReceiveResult::default();
        };
        let expected_len = (piece_len.saturating_sub(begin)).min(BLOCK_SIZE) as usize;
        if data.len() != expected_len || expected_len == 0 {
            return BlockReceiveResult::default();
        }

        let key = BlockKey {
            piece,
            begin,
            length: expected_len as u32,
        };

        let mut cancel_peers = Vec::new();
        let completed_piece_data: Option<Vec<u8>>;
        {
            let mut st = self.inner.lock();
            if let Some(set) = st.peer_in_flight.get_mut(&peer_id) {
                set.remove(&key);
            }
            let Some(asm) = st.assemblies.get_mut(&piece) else {
                return BlockReceiveResult::default();
            };
            let Some(slot) = asm.blocks.get_mut(b_idx) else {
                return BlockReceiveResult::default();
            };
            if slot.received {
                return BlockReceiveResult::default();
            }

            let end_byte = begin as usize + data.len();
            if end_byte > asm.data.len() {
                return BlockReceiveResult::default();
            }
            asm.data[begin as usize..end_byte].copy_from_slice(data);
            slot.received = true;
            asm.received_count += 1;

            for (other_pid, _) in slot.requested_by.drain(..) {
                if other_pid != peer_id {
                    cancel_peers.push((other_pid, key));
                }
            }
            let piece_complete = asm.received_count == asm.blocks.len();
            for (other_pid, k) in &cancel_peers {
                if let Some(set) = st.peer_in_flight.get_mut(other_pid) {
                    set.remove(k);
                }
            }

            if piece_complete {
                completed_piece_data = st.assemblies.remove(&piece).map(|a| a.data);
            } else {
                completed_piece_data = None;
            }
        }

        let mut verified_piece = None;
        let mut hash_failed = false;
        if let Some(full_data) = completed_piece_data {
            match self.store.verify_and_commit(piece, full_data) {
                Ok(true) => verified_piece = Some(piece),
                Ok(false) | Err(_) => {
                    hash_failed = true;
                    self.store.set_piece_status(piece, PieceStatus::Needed);
                }
            }
        }

        BlockReceiveResult {
            cancel_peers,
            verified_piece,
            hash_failed,
        }
    }

    fn expire_timeouts_locked(st: &mut SchedulerInner, now: Instant) {
        let mut expired_peer_keys = Vec::new();
        for (&piece, asm) in &mut st.assemblies {
            for (b_idx, slot) in asm.blocks.iter_mut().enumerate() {
                if slot.received {
                    continue;
                }
                let begin = (b_idx as u32) * BLOCK_SIZE;
                slot.requested_by.retain(|(pid, ts)| {
                    if now.duration_since(*ts) >= BLOCK_TIMEOUT {
                        expired_peer_keys.push((*pid, piece, begin));
                        false
                    } else {
                        true
                    }
                });
            }
        }
        for (pid, piece, begin) in expired_peer_keys {
            if let Some(set) = st.peer_in_flight.get_mut(&pid) {
                set.retain(|k| !(k.piece == piece && k.begin == begin));
            }
        }
    }

    fn build_priority_lists(&self, st: &SchedulerInner) -> (Vec<u32>, Vec<u32>) {
        let pl = u64::from(self.store.metadata.layout.piece_length.max(1));
        let max_bytes = self.cache_max_bytes.load(Ordering::Acquire);
        let lookahead = ((max_bytes / 2) / pl).clamp(2, 32) as u32;

        let mut urgent = Vec::new();
        let mut urgent_seen = HashSet::new();
        let mut normal = Vec::new();
        let mut normal_seen = HashSet::new();

        // Active readers' immediate cursor pieces are highest urgency
        let mut readers: Vec<ReaderWindow> = st.readers.values().copied().collect();
        readers.sort_by_key(|r| r.id);

        for r in &readers {
            let imm_end = r.current_piece.saturating_add(1).min(r.end_piece);
            for p in r.current_piece..=imm_end {
                if urgent_seen.insert(p) {
                    urgent.push(p);
                }
            }
        }

        // Cold-start urgent pieces (piece 0 + tail pieces) when prewarm is active
        for &p in &st.prewarm_urgent {
            if urgent_seen.insert(p) {
                urgent.push(p);
            }
        }

        // Lookahead pieces for active readers (closest to cursor first)
        for offset in 2..=lookahead {
            for r in &readers {
                let p = r.current_piece.saturating_add(offset);
                if p <= r.end_piece && !urgent_seen.contains(&p) && normal_seen.insert(p) {
                    normal.push(p);
                }
            }
        }

        // Remaining prewarm pieces
        for &p in &st.prewarm_pieces {
            if !urgent_seen.contains(&p) && normal_seen.insert(p) {
                normal.push(p);
            }
        }

        (urgent, normal)
    }
}

use std::sync::atomic::Ordering;

#[derive(Debug, Default)]
pub struct BlockReceiveResult {
    pub cancel_peers: Vec<(u64, BlockKey)>,
    pub verified_piece: Option<u32>,
    pub hash_failed: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{create_torrent_bytes, parse_torrent_bytes};
    use crate::piece_store::PieceCache;

    #[tokio::test(flavor = "multi_thread")]
    async fn striping_endgame_cancel_and_seek_reprioritization() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sched.mkv");
        let total_len = 256 * 1024;
        let payload: Vec<u8> = (0..total_len).map(|i| (i % 241) as u8).collect();
        std::fs::write(&file, &payload).unwrap();
        let created = create_torrent_bytes(&file, Some(65_536), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache = PieceCache::new(dir.path().join("pieces"), 1024 * 1024).unwrap();
        let cap = Arc::new(std::sync::atomic::AtomicU64::new(1024 * 1024));
        let store = TorrentPieceStore::new_streaming(meta, Arc::clone(&cache), None);
        let sched = PieceScheduler::new(Arc::clone(&store), cap);

        // Cold start prewarm marks piece 0 and tail piece 3 urgent
        sched.set_prewarm_windows(0, total_len as u64, 65_536);

        let all_has = vec![true; 4];
        let now = Instant::now();

        // Peer 1 takes 2 blocks of piece 0 (16 KiB each)
        let reqs_p1 = sched.pick_requests_for_peer(1, &all_has, 2, now);
        assert_eq!(reqs_p1.len(), 2);
        assert_eq!(reqs_p1[0].piece, 0);
        assert_eq!(reqs_p1[0].begin, 0);
        assert_eq!(reqs_p1[1].piece, 0);
        assert_eq!(reqs_p1[1].begin, 16_384);

        // Peer 2 stripes remaining 2 blocks of piece 0 + blocks of urgent tail piece 3
        let reqs_p2 = sched.pick_requests_for_peer(2, &all_has, 4, now);
        assert_eq!(reqs_p2.len(), 4);
        assert_eq!(
            reqs_p2[0],
            BlockKey {
                piece: 0,
                begin: 32_768,
                length: 16_384
            }
        );
        assert_eq!(
            reqs_p2[1],
            BlockKey {
                piece: 0,
                begin: 49_152,
                length: 16_384
            }
        );
        assert_eq!(reqs_p2[2].piece, 3);

        // Endgame: Peer 3 with large window duplicates urgent blocks from peer 1 & 2
        let reqs_p3 = sched.pick_requests_for_peer(3, &all_has, 8, now);
        assert!(reqs_p3.iter().any(|k| k.piece == 0 && k.begin == 0));

        // When Peer 1 delivers block (0, 0), scheduler returns Cancel for Peer 3
        let res = sched.on_block_received(1, 0, 0, &payload[0..16_384]);
        assert!(
            res.cancel_peers
                .iter()
                .any(|(pid, k)| *pid == 3 && k.piece == 0 && k.begin == 0)
        );

        // Complete piece 0
        for (pid, begin) in [(1, 16_384u32), (2, 32_768u32), (2, 49_152u32)] {
            let b = begin as usize;
            let r = sched.on_block_received(pid, 0, begin, &payload[b..b + 16_384]);
            if begin == 49_152 {
                assert_eq!(r.verified_piece, Some(0));
            }
        }
        assert_eq!(store.piece_status(0), PieceStatus::Verified);

        // Dynamic seek to piece 2: clears prewarm, registers reader at piece 2 -> cancels stale piece 3 on peer 2
        sched.clear_prewarm();
        let rid = sched.register_reader(2, 2);
        let cancels = sched.stale_cancellations_for_peer(2);
        assert!(cancels.iter().any(|k| k.piece == 3));

        let seek_reqs = sched.pick_requests_for_peer(1, &all_has, 4, now);
        assert!(seek_reqs.iter().all(|k| k.piece == 2));
        sched.unregister_reader(rid);
        // Abandoned partial assemblies (piece 1/2/3 with no in-flight requests) must be pruned
        sched.disconnect_peer(1);
        sched.disconnect_peer(2);
        sched.disconnect_peer(3);
        let _ = sched.pick_requests_for_peer(1, &all_has, 4, now);
        assert_eq!(sched.assembly_count(), 0);
        cache.flush().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sequential_multi_piece_window_fills_full_budget() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("window.mkv");
        let total_len = 512 * 1024;
        std::fs::write(&file, vec![0x33u8; total_len]).unwrap();
        let created = create_torrent_bytes(&file, Some(65_536), &[]).unwrap();
        let meta = parse_torrent_bytes(&created.torrent_bytes).unwrap();

        let cache = PieceCache::new(dir.path().join("pieces"), 2 * 1024 * 1024).unwrap();
        let cap = Arc::new(std::sync::atomic::AtomicU64::new(2 * 1024 * 1024));
        let store = TorrentPieceStore::new_streaming(meta, Arc::clone(&cache), None);
        let sched = PieceScheduler::new(Arc::clone(&store), cap);
        let rid = sched.register_reader(0, 7);

        let all_has = vec![true; 8];
        let now = Instant::now();
        // 4 pieces x 4 blocks = 16 blocks; request window = 16 must return all 16 sequentially!
        let reqs = sched.pick_requests_for_peer(1, &all_has, 16, now);
        assert_eq!(reqs.len(), 16);
        assert_eq!(reqs[0..4].iter().filter(|k| k.piece == 0).count(), 4);
        assert_eq!(reqs[4..8].iter().filter(|k| k.piece == 1).count(), 4);
        assert_eq!(reqs[8..12].iter().filter(|k| k.piece == 2).count(), 4);
        assert_eq!(reqs[12..16].iter().filter(|k| k.piece == 3).count(), 4);
        sched.unregister_reader(rid);
        cache.flush().await;
    }
}
