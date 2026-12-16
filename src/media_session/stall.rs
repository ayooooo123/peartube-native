//! `src/media-stall.js`: finds a P2P media read that hangs on a wedged peer connection and closes
//! that connection, so discovery dials a fresh one. On a TV the LAN UDX stream to a relay went
//! silent but stayed open, and each player retry rode that stream until playback failed.
//!
//! The guard closes a peer's connection only when all of these hold for the wait time: the core
//! got no block, the peer had requests in flight for the core the whole time, and the connection
//! received no bytes. The wait is `stall_ms`, or three times the longest recent gap between
//! blocks, so a slow read that still moves gets more time. A connection that carries cast control
//! stays open. Each peer gets at most [`MAX_RESETS`] resets, and the wait before each one doubles.
//! The log names a peer by a key prefix, never by its address. While the player holds the read
//! back the watch pauses: it logs nothing, and a block that lands meanwhile adds no gap.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

/// `stallMs`: the shortest wait without a block before a read counts as stalled.
pub(crate) const STALL_MS: u64 = 6_000;
const GAP_FACTOR: u64 = 3;
const RECENT_GAPS: usize = 8;
const MAX_RESETS: u32 = 4;
const RESET_MEMORY_MS: u64 = 10 * 60_000;

/// One peer of the read's core, as the guard sees it at a check.
#[derive(Clone, Debug)]
pub(crate) struct StallPeer {
    pub key: [u8; 32],
    /// The connection, by identity: a reset peer that dials again is a new connection.
    pub conn: u64,
    /// Requests in flight for this core (`peer.inflight`).
    pub inflight: usize,
    /// Data this peer sent that is still being verified and stored (`peer.dataProcessing`).
    pub processing: usize,
    /// Bytes the connection received, counted per transport read, not per decrypted frame.
    pub received: u64,
    pub rtt: Option<u32>,
    pub retransmits: Option<u64>,
    pub carries_cast: bool,
}

/// The read's core peers and the means to close one of their connections.
pub(crate) trait StallPeers: Send + Sync {
    fn peers(&self) -> Vec<StallPeer>;
    fn reset(&self, peer: &StallPeer);
}

/// `createStallGuard`: the reset budget each peer key keeps across reads.
pub(crate) struct StallGuard {
    stall_ms: u64,
    resets: Mutex<HashMap<[u8; 32], (u32, u64)>>,
}

impl StallGuard {
    pub(crate) fn new(stall_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            stall_ms,
            resets: Mutex::new(HashMap::new()),
        })
    }

    /// Counts the reset when it is allowed. The first needs no wait; the next waits
    /// `stall_ms * 2^count` after the one before.
    fn allow_reset(&self, key: &[u8; 32], t: u64) -> Option<u32> {
        let mut resets = self.resets.lock().unwrap_or_else(|e| e.into_inner());
        let prev = resets
            .get(key)
            .copied()
            .filter(|(_, at)| t.saturating_sub(*at) <= RESET_MEMORY_MS);
        if let Some((count, at)) = prev
            && (count >= MAX_RESETS || t.saturating_sub(at) < self.stall_ms << count)
        {
            return None;
        }
        let count = prev.map_or(0, |(count, _)| count) + 1;
        resets.insert(*key, (count, t));
        Some(count)
    }

    /// The timer period of a watch: four checks per `stall_ms`.
    pub(crate) fn period_ms(&self) -> u64 {
        (self.stall_ms >> 2).max(50)
    }

    /// `watch(core, { hex })`: starts the watch of one read at `now`, before its first network
    /// wait.
    pub(crate) fn watch(self: &Arc<Self>, hex: &str, now: u64, peers: &[StallPeer]) -> StallWatch {
        let mut watch = StallWatch {
            guard: Arc::clone(self),
            hex: hex.to_owned(),
            last_block_at: now,
            blocks: 0,
            reported_at: None,
            paused: false,
            gaps: VecDeque::new(),
            conns: HashMap::new(),
        };
        watch.observe(now, peers);
        watch
    }
}

/// When a connection's received byte count last changed or its requests began.
struct Seen {
    bytes: u64,
    at: u64,
    busy: bool,
}

/// One read's watch.
pub(crate) struct StallWatch {
    guard: Arc<StallGuard>,
    hex: String,
    last_block_at: u64,
    blocks: u64,
    reported_at: Option<u64>,
    paused: bool,
    gaps: VecDeque<u64>,
    conns: HashMap<u64, Seen>,
}

impl StallWatch {
    /// Silence counts only while the peer has requests in flight; a request sent after an idle
    /// spell starts its silence at the first check that sees it.
    fn observe(&mut self, t: u64, peers: &[StallPeer]) {
        for peer in peers {
            let busy = peer.inflight > 0;
            let keep = self
                .conns
                .get(&peer.conn)
                .is_some_and(|seen| seen.bytes == peer.received && busy && seen.busy);
            if !keep {
                self.conns.insert(
                    peer.conn,
                    Seen {
                        bytes: peer.received,
                        at: t,
                        busy,
                    },
                );
            }
        }
    }

    /// `core.on('download')`: a block landed, sent by `from`. The time to the first block
    /// includes the seek, and a block that lands while the player holds the read back measures
    /// the player, so only the gaps the read waited through count.
    pub(crate) fn on_download(&mut self, t: u64, from: Option<[u8; 32]>, peers: &[StallPeer]) {
        let first = self.blocks == 0;
        self.blocks += 1;
        if !first && !self.paused {
            self.gaps.push_back(t.saturating_sub(self.last_block_at));
        }
        if self.gaps.len() > RECENT_GAPS {
            self.gaps.pop_front();
        }
        self.last_block_at = t;
        if let Some(from) = from {
            for peer in peers.iter().filter(|peer| peer.key == from) {
                if let Some(seen) = self.conns.get_mut(&peer.conn) {
                    seen.at = t;
                }
            }
        }
    }

    /// One pass of the timer: the log line when the read stalled, after any resets it made.
    pub(crate) fn check(
        &mut self,
        t: u64,
        position: u64,
        source: &dyn StallPeers,
    ) -> Option<String> {
        let peers = source.peers();
        self.observe(t, &peers);
        if self.paused {
            return None;
        }
        let longest = self.gaps.iter().copied().max().unwrap_or(0);
        let wait = self.guard.stall_ms.max(GAP_FACTOR * longest);
        let stalled = t.saturating_sub(self.last_block_at);
        if stalled < wait
            || self
                .reported_at
                .is_some_and(|at| t.saturating_sub(at) < wait)
        {
            return None;
        }
        self.reported_at = Some(t);
        let verdicts: Vec<String> = peers
            .iter()
            .map(|peer| {
                let quiet = self
                    .conns
                    .get(&peer.conn)
                    .map_or(0, |seen| t.saturating_sub(seen.at));
                let verdict = if peer.inflight == 0 {
                    if peer.processing > 0 {
                        "kept: its data is being processed".to_owned()
                    } else {
                        "kept: no requests".to_owned()
                    }
                } else if quiet < wait {
                    "kept: still receiving".to_owned()
                } else if peer.carries_cast {
                    "kept: carries cast control".to_owned()
                } else if let Some(count) = self.guard.allow_reset(&peer.key, t) {
                    source.reset(peer);
                    format!("reset {count}/{MAX_RESETS}")
                } else {
                    "kept: reset limit".to_owned()
                };
                format!(
                    "peer {} inflight={} processing={} rtt={} retransmits={} quiet={quiet} ms: {verdict}",
                    hex8(&peer.key),
                    peer.inflight,
                    peer.processing,
                    peer.rtt.map_or_else(|| "?".to_owned(), |v| v.to_string()),
                    peer.retransmits
                        .map_or_else(|| "?".to_owned(), |v| v.to_string()),
                )
            })
            .collect();
        let joined = if verdicts.is_empty() {
            String::new()
        } else {
            format!("; {}", verdicts.join("; "))
        };
        Some(format!(
            "Media read stalled {stalled} ms (wait {wait} ms) at {} byte {position}: {} peer(s){joined}",
            self.hex.get(..12).unwrap_or(&self.hex),
            verdicts.len(),
        ))
    }

    /// The player stopped taking bytes: the read waits on it until [`Self::resume`].
    pub(crate) fn pause(&mut self) {
        self.paused = true;
    }

    /// The player takes bytes again: the read waits on the network from `t`.
    pub(crate) fn resume(&mut self, t: u64) {
        self.paused = false;
        self.last_block_at = t;
    }
}

fn hex8(key: &[u8; 32]) -> String {
    key[..4].iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer of a core as the guard sees it (app `test/media-stall.test.js` `fakePeer`).
    struct Fake {
        peer: StallPeer,
        destroyed: bool,
    }

    #[derive(Default)]
    struct Core {
        peers: Mutex<Vec<Fake>>,
        next_conn: Mutex<u64>,
    }

    impl Core {
        fn push(&self, key: u8, inflight: usize, cast: bool, processing: usize) -> usize {
            let mut next = self.next_conn.lock().expect("test lock");
            *next += 1;
            let mut peers = self.peers.lock().expect("test lock");
            peers.push(Fake {
                peer: StallPeer {
                    key: [key; 32],
                    conn: *next,
                    inflight,
                    processing,
                    received: 0,
                    rtt: None,
                    retransmits: None,
                    carries_cast: cast,
                },
                destroyed: false,
            });
            peers.len() - 1
        }
        fn with<R>(&self, i: usize, f: impl FnOnce(&mut Fake) -> R) -> R {
            f(&mut self.peers.lock().expect("test lock")[i])
        }
        fn destroyed(&self, i: usize) -> bool {
            self.with(i, |p| p.destroyed)
        }
    }

    impl StallPeers for Core {
        fn peers(&self) -> Vec<StallPeer> {
            self.peers
                .lock()
                .expect("test lock")
                .iter()
                .map(|p| p.peer.clone())
                .collect()
        }
        fn reset(&self, peer: &StallPeer) {
            for p in self.peers.lock().expect("test lock").iter_mut() {
                if p.peer.conn == peer.conn {
                    p.destroyed = true;
                }
            }
        }
    }

    struct Harness {
        core: Arc<Core>,
        watch: StallWatch,
        clock: u64,
        logs: Vec<String>,
    }

    impl Harness {
        fn new(stall_ms: u64) -> Self {
            let core = Arc::new(Core::default());
            let watch = StallGuard::new(stall_ms).watch(&"ab".repeat(32), 0, &[]);
            Self {
                core,
                watch,
                clock: 0,
                logs: Vec::new(),
            }
        }
        /// Moves the clock in `step` ms steps, as the timer would check, calling `each` first.
        fn run_to(&mut self, to: u64, step: u64, mut each: impl FnMut(&Core, u64)) {
            while self.clock < to {
                self.clock += step;
                each(&self.core, self.clock);
                if let Some(line) = self.watch.check(self.clock, 0, self.core.as_ref()) {
                    self.logs.push(line);
                }
            }
        }
        fn block(&mut self, from: usize) {
            let key = self.core.with(from, |p| p.peer.key);
            let peers = self.core.peers();
            self.watch.on_download(self.clock, Some(key), &peers);
        }
    }

    #[test]
    fn the_wait_grows_with_the_gap_between_blocks_so_a_slow_read_that_still_moves_is_not_reset() {
        let mut h = Harness::new(1000);
        let peer = h.core.push(1, 1, false, 0);
        // Packets flow and a block completes every 2 s, so the wait becomes 3 x 2 s = 6 s.
        for at in [2000, 4000, 6000] {
            h.run_to(at, 100, |core, _| {
                core.with(peer, |p| p.peer.received += 1400)
            });
            h.block(peer);
        }
        h.run_to(6000 + 5000, 100, |_, _| {});
        assert!(
            !h.core.destroyed(peer),
            "no reset after 5 s of silence when blocks came every 2 s"
        );
        h.run_to(6000 + 6100, 100, |_, _| {});
        assert!(
            h.core.destroyed(peer),
            "a reset once the silence passes 3 gaps"
        );
    }

    #[test]
    fn a_peer_idle_without_requests_gets_the_full_wait_once_a_new_request_goes_out() {
        let mut h = Harness::new(1000);
        let peer = h.core.push(1, 0, false, 0);
        h.run_to(5500, 100, |_, _| {});
        h.core.with(peer, |p| p.peer.inflight = 1);
        h.run_to(6900, 100, |_, _| {});
        assert!(
            !h.core.destroyed(peer),
            "no reset 1.4 s into a 1 s wait that started with the request"
        );
        h.run_to(7000, 100, |_, _| {});
        assert!(
            h.core.destroyed(peer),
            "a reset once the request has gone unanswered for the wait"
        );
    }

    #[test]
    fn a_request_sent_between_two_checks_gets_the_full_wait_from_the_first_check_that_sees_it() {
        let mut h = Harness::new(6000);
        let peer = h.core.push(1, 0, false, 0);
        h.run_to(6000, 1500, |_, _| {});
        h.core.with(peer, |p| p.peer.inflight = 1);
        h.run_to(12_000, 1500, |_, _| {});
        assert!(
            !h.core.destroyed(peer),
            "no reset 4.5 s after the first check that saw the request"
        );
        h.run_to(18_000, 1500, |_, _| {});
        assert!(
            h.core.destroyed(peer),
            "a reset once the request has gone unanswered for the wait"
        );
    }

    #[test]
    fn a_paused_cast_logs_no_stall_and_leaves_the_wait_for_the_next_real_stall_unchanged() {
        let mut h = Harness::new(1000);
        let peer = h.core.push(1, 0, false, 0);
        for at in (200..=1000).step_by(200) {
            h.run_to(at, 100, |_, _| {});
            h.block(peer);
        }
        h.watch.pause();
        h.run_to(15_000, 100, |_, _| {});
        h.block(peer);
        h.run_to(31_000, 100, |_, _| {});
        assert!(
            h.logs.is_empty(),
            "a read the player holds back is no stall: {:?}",
            h.logs
        );
        h.watch.resume(h.clock);
        h.run_to(31_200, 100, |_, _| {});
        h.block(peer);
        h.core.with(peer, |p| p.peer.inflight = 1);
        h.run_to(33_500, 100, |_, _| {});
        assert!(
            h.core.destroyed(peer),
            "the wedge is reset after about the 1 s wait, not 3 x the 30 s pause"
        );
    }

    #[test]
    fn a_connection_that_receives_packets_is_kept_although_no_block_completes() {
        let mut h = Harness::new(1000);
        let peer = h.core.push(1, 1, false, 0);
        h.run_to(5000, 100, |core, _| {
            core.with(peer, |p| p.peer.received += 1400)
        });
        assert!(!h.core.destroyed(peer));
    }

    #[test]
    fn a_connection_that_carries_cast_control_or_has_no_requests_is_kept_and_a_wedged_one_is_reset()
    {
        let mut h = Harness::new(1000);
        let cast = h.core.push(1, 1, true, 0);
        let idle = h.core.push(2, 0, false, 0);
        let wedged = h.core.push(3, 1, false, 0);
        // Its data arrived, so no request counts, but the read waits while it is stored.
        let processing = h.core.push(4, 0, false, 2);
        h.run_to(2100, 100, |_, _| {});
        assert!(
            !h.core.destroyed(cast),
            "closing the cast control link would end the cast"
        );
        assert!(!h.core.destroyed(idle));
        assert!(h.core.destroyed(wedged));
        assert!(!h.core.destroyed(processing));
        let last = h.logs.last().expect("a stall line");
        assert!(last.contains("peer 01010101 inflight=1"), "{last}");
        assert!(last.contains("kept: carries cast control"), "{last}");
        assert!(last.contains("peer 03030303 inflight=1"), "{last}");
        assert!(last.contains("reset 1/4"), "{last}");
        assert!(
            last.contains("peer 02020202 inflight=0 processing=0 ")
                && last.contains("kept: no requests"),
            "{last}"
        );
        assert!(
            last.contains("peer 04040404 inflight=0 processing=2 ")
                && last.contains("kept: its data is being processed"),
            "{last}"
        );
        let has_address = h.logs.iter().any(|line| {
            line.split(|c: char| !(c.is_ascii_digit() || c == '.'))
                .any(|word| word.split('.').count() == 4 && word.split('.').all(|p| !p.is_empty()))
        });
        assert!(!has_address, "no peer address in the log");
    }

    #[test]
    fn a_peer_is_reset_at_most_4_times_each_wait_twice_the_one_before() {
        let mut h = Harness::new(1000);
        h.core.push(9, 1, false, 0);
        let mut reset_at = Vec::new();
        h.run_to(40_000, 100, |core, now| {
            if !core.destroyed(0) {
                return;
            }
            reset_at.push(now - 100);
            // Discovery dials the same peer again on a fresh connection.
            let mut next = core.next_conn.lock().expect("test lock");
            *next += 1;
            core.with(0, |p| {
                p.destroyed = false;
                p.peer.conn = *next;
            });
        });
        assert_eq!(reset_at.len(), 4, "resets at {reset_at:?}");
        for (i, pair) in reset_at.windows(2).enumerate() {
            let wait = pair[1] - pair[0];
            assert!(wait >= 1000 << (i + 1), "wait {} was {wait} ms", i + 1);
        }
    }
}
