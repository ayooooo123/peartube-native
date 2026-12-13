//! 33-bit 90 kHz MPEG-TS live timestamp rebaser (PCR, OPCR, PTS, DTS).
//!
//! Live HLS-TS streams (such as Rumble `chunklist_i0_DVR.m3u8`) often carry raw broadcast
//! timestamps hours into the stream (e.g. `4,515,120,180` ticks = 13h 56m). Rebasing all 33-bit
//! timestamps so playback begins at `0.000s` preserves exact A/V relative offsets and 33-bit
//! rollover while keeping downstream players whose clocks start at `0.0s` in sync.

use std::collections::HashSet;

pub const TS_PACKET_SIZE: usize = 188;
const TS_SYNC: u8 = 0x47;
pub const TS_MOD: u64 = 1u64 << 33;
pub const TS_MASK: u64 = TS_MOD - 1;
const TS_HALF: u64 = 1u64 << 32;
const INITIAL_SCAN_BYTES: usize = 256 * 1024;
const SMALL_BACKWARD_TICKS: i64 = 900_000; // 10s at 90 kHz
const LARGE_FORWARD_JUMP_TICKS: i64 = 5_400_000; // 60s at 90 kHz
const DISCONTINUITY_STEP_TICKS: u64 = 3_000; // ~33ms at 90 kHz

/// Signed 33-bit modular difference `a - b` in `[-2^32, 2^32 - 1]`.
pub fn ts_diff33(a: u64, b: u64) -> i64 {
    let d = a.wrapping_sub(b) & TS_MASK;
    if d >= TS_HALF {
        (d as i64) - (TS_MOD as i64)
    } else {
        d as i64
    }
}

/// Reads a 33-bit PTS or DTS field from a 5-byte PES timestamp slot.
pub fn read_pts33(pkt: &[u8], off: usize) -> u64 {
    ((((pkt[off] >> 1) & 0x07) as u64) << 30)
        | ((pkt[off + 1] as u64) << 22)
        | ((((pkt[off + 2] >> 1) & 0x7f) as u64) << 15)
        | ((pkt[off + 3] as u64) << 7)
        | (((pkt[off + 4] >> 1) & 0x7f) as u64)
}

/// Writes a 33-bit PTS or DTS value into a 5-byte PES timestamp slot, preserving the 4-bit prefix
/// and setting all 3 marker bits.
pub fn write_pts33(pkt: &mut [u8], off: usize, val: u64) {
    let v = val & TS_MASK;
    let prefix = pkt[off] & 0xf0;
    pkt[off] = prefix | ((((v >> 30) & 0x07) as u8) << 1) | 0x01;
    pkt[off + 1] = ((v >> 22) & 0xff) as u8;
    pkt[off + 2] = ((((v >> 15) & 0x7f) as u8) << 1) | 0x01;
    pkt[off + 3] = ((v >> 7) & 0xff) as u8;
    pkt[off + 4] = (((v & 0x7f) as u8) << 1) | 0x01;
}

/// Reads the 33-bit PCR/OPCR base from a 6-byte adaptation field PCR slot.
pub fn read_pcr33(pkt: &[u8], off: usize) -> u64 {
    ((pkt[off] as u64) << 25)
        | ((pkt[off + 1] as u64) << 17)
        | ((pkt[off + 2] as u64) << 9)
        | ((pkt[off + 3] as u64) << 1)
        | (((pkt[off + 4] >> 7) & 0x01) as u64)
}

/// Writes the 33-bit PCR/OPCR base into a 6-byte adaptation field PCR slot, preserving the 6
/// reserved bits and 9-bit PCR extension.
pub fn write_pcr33(pkt: &mut [u8], off: usize, val: u64) {
    let v = val & TS_MASK;
    pkt[off] = ((v >> 25) & 0xff) as u8;
    pkt[off + 1] = ((v >> 17) & 0xff) as u8;
    pkt[off + 2] = ((v >> 9) & 0xff) as u8;
    pkt[off + 3] = ((v >> 1) & 0xff) as u8;
    pkt[off + 4] = (((v & 0x01) as u8) << 7) | (pkt[off + 4] & 0x7f);
}

/// PES `stream_id` values that carry no optional PES header / PTS / DTS (ISO/IEC 13818-1 Table 2-21).
fn is_no_pes_header_stream(stream_id: u8) -> bool {
    matches!(
        stream_id,
        0xbc | 0xbe | 0xbf | 0xf0 | 0xf1 | 0xf2 | 0xf8 | 0xff
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TsKind {
    Pcr,
    Pts,
}

#[derive(Debug, Clone, Copy)]
struct PacketTs {
    kind: TsKind,
    pid: u16,
    pos: usize,
    val: u64,
}

fn collect_packet_timestamps(buf: &[u8], off: usize) -> ([Option<PacketTs>; 4], usize) {
    let mut out = [None; 4];
    let mut count = 0usize;
    if off + TS_PACKET_SIZE > buf.len() || buf[off] != TS_SYNC {
        return (out, 0);
    }
    let pusi = (buf[off + 1] & 0x40) != 0;
    let pid = (((buf[off + 1] & 0x1f) as u16) << 8) | (buf[off + 2] as u16);
    let afc = (buf[off + 3] >> 4) & 0x03;
    let mut pay_off = off + 4;
    if afc == 2 || afc == 3 {
        let afl = buf[pay_off] as usize;
        let af_end = off + 5 + afl;
        if afl >= 1 && af_end <= off + TS_PACKET_SIZE {
            let flags = buf[off + 5];
            let mut pos = off + 6;
            if (flags & 0x10) != 0 && pos + 6 <= af_end {
                out[count] = Some(PacketTs {
                    kind: TsKind::Pcr,
                    pid,
                    pos,
                    val: read_pcr33(buf, pos),
                });
                count += 1;
                pos += 6;
            }
            if (flags & 0x08) != 0 && pos + 6 <= af_end {
                out[count] = Some(PacketTs {
                    kind: TsKind::Pcr,
                    pid,
                    pos,
                    val: read_pcr33(buf, pos),
                });
                count += 1;
            }
        }
        pay_off = af_end;
    }
    if !pusi || (afc != 1 && afc != 3) {
        return (out, count);
    }
    if pay_off + 9 > off + TS_PACKET_SIZE {
        return (out, count);
    }
    if buf[pay_off] != 0x00 || buf[pay_off + 1] != 0x00 || buf[pay_off + 2] != 0x01 {
        return (out, count);
    }
    let stream_id = buf[pay_off + 3];
    if is_no_pes_header_stream(stream_id) {
        return (out, count);
    }
    if (buf[pay_off + 6] & 0xc0) != 0x80 {
        return (out, count);
    }
    let pts_dts_flags = (buf[pay_off + 7] >> 6) & 0x03;
    let hdr_len = buf[pay_off + 8] as usize;
    if pts_dts_flags == 2 && hdr_len >= 5 && pay_off + 14 <= off + TS_PACKET_SIZE {
        out[count] = Some(PacketTs {
            kind: TsKind::Pts,
            pid,
            pos: pay_off + 9,
            val: read_pts33(buf, pay_off + 9),
        });
        count += 1;
    } else if pts_dts_flags == 3 && hdr_len >= 10 && pay_off + 19 <= off + TS_PACKET_SIZE {
        out[count] = Some(PacketTs {
            kind: TsKind::Pts,
            pid,
            pos: pay_off + 9,
            val: read_pts33(buf, pay_off + 9),
        });
        count += 1;
        out[count] = Some(PacketTs {
            kind: TsKind::Pts,
            pid,
            pos: pay_off + 14,
            val: read_pts33(buf, pay_off + 14),
        });
        count += 1;
    }
    (out, count)
}

/// Stateful streaming MPEG-TS timestamp rebaser for live broadcasts.
pub struct TsRebaser {
    scan_bytes: usize,
    carry: Vec<u8>,
    anchored: bool,
    base_ts: u64,
    output_offset: u64,
    last_output_ts: u64,
    last_raw_ts: Option<u64>,
    epoch_advanced: bool,
    pending: Vec<u8>,
    pending_pids: HashSet<u16>,
    pending_min_ts: Option<u64>,
    expect_discontinuity: bool,
}

impl Default for TsRebaser {
    fn default() -> Self {
        Self::new()
    }
}

impl TsRebaser {
    /// Creates a new rebaser with the default 256 KiB initial anchor scan window.
    pub fn new() -> Self {
        Self::with_scan_bytes(INITIAL_SCAN_BYTES)
    }

    /// Creates a new rebaser with a custom initial anchor scan window (in bytes).
    pub fn with_scan_bytes(scan_bytes: usize) -> Self {
        Self {
            scan_bytes: scan_bytes.max(TS_PACKET_SIZE),
            carry: Vec::new(),
            anchored: false,
            base_ts: 0,
            output_offset: 0,
            last_output_ts: 0,
            last_raw_ts: None,
            epoch_advanced: false,
            pending: Vec::new(),
            pending_pids: HashSet::new(),
            pending_min_ts: None,
            expect_discontinuity: false,
        }
    }

    /// Signals an explicit HLS `#EXT-X-DISCONTINUITY` before the next segment's bytes arrive.
    pub fn mark_discontinuity(&mut self) {
        if self.anchored {
            self.expect_discontinuity = true;
        }
    }

    /// Feeds arbitrary network chunk bytes and returns rebased, 188-byte packet-aligned TS bytes.
    pub fn push(&mut self, raw_chunk: &[u8]) -> Vec<u8> {
        if raw_chunk.is_empty() {
            return Vec::new();
        }
        let aligned = self.extract_aligned_packets(raw_chunk);
        if aligned.is_empty() {
            return Vec::new();
        }
        if !self.anchored {
            self.observe_for_anchor(&aligned);
            self.pending.extend_from_slice(&aligned);
            if self.pending.len() >= self.scan_bytes || self.pending_pids.len() >= 2 {
                return self.finalize_anchor();
            }
            return Vec::new();
        }
        self.rebase_buffer(aligned)
    }

    /// Flushes initial buffered packets at segment boundaries so a small or single-PID first segment
    /// never stalls playback.
    pub fn flush_pending(&mut self) -> Vec<u8> {
        if !self.anchored && !self.pending.is_empty() {
            return self.finalize_anchor();
        }
        Vec::new()
    }

    /// Flushes all remaining buffered packets and any trailing partial-packet carry bytes at EOF.
    pub fn flush(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        if !self.anchored && !self.pending.is_empty() {
            out.extend_from_slice(&self.finalize_anchor());
        }
        if !self.carry.is_empty() {
            out.extend_from_slice(&self.carry);
            self.carry.clear();
        }
        out
    }

    fn extract_aligned_packets(&mut self, chunk: &[u8]) -> Vec<u8> {
        let mut combined = if self.carry.is_empty() {
            chunk.to_vec()
        } else {
            let mut v = std::mem::take(&mut self.carry);
            v.extend_from_slice(chunk);
            v
        };
        let len = combined.len();
        let mut start = 0usize;
        while start < len {
            if combined[start] == TS_SYNC
                && (start + TS_PACKET_SIZE >= len || combined[start + TS_PACKET_SIZE] == TS_SYNC)
            {
                break;
            }
            start += 1;
        }
        let avail = len - start;
        let whole = avail - (avail % TS_PACKET_SIZE);
        if whole == 0 {
            if start < len {
                self.carry = combined.split_off(start);
            }
            return Vec::new();
        }
        if start + whole < len {
            self.carry = combined.split_off(start + whole);
        }
        if start > 0 {
            combined.drain(..start);
        }
        combined
    }

    fn observe_for_anchor(&mut self, buf: &[u8]) {
        let mut off = 0usize;
        while off + TS_PACKET_SIZE <= buf.len() {
            if buf[off] == TS_SYNC {
                let (items, count) = collect_packet_timestamps(buf, off);
                for ts in items.into_iter().take(count).flatten() {
                    self.pending_pids.insert(ts.pid);
                    match self.pending_min_ts {
                        None => self.pending_min_ts = Some(ts.val),
                        Some(cur) if ts_diff33(ts.val, cur) < 0 => {
                            self.pending_min_ts = Some(ts.val);
                        }
                        _ => {}
                    }
                }
            }
            off += TS_PACKET_SIZE;
        }
    }

    fn finalize_anchor(&mut self) -> Vec<u8> {
        if let Some(min_ts) = self.pending_min_ts {
            self.base_ts = min_ts;
            self.anchored = true;
            self.last_raw_ts = None;
            self.epoch_advanced = false;
        }
        let merged = std::mem::take(&mut self.pending);
        self.pending_pids.clear();
        self.pending_min_ts = None;
        self.rebase_buffer(merged)
    }

    fn find_epoch_min_ts(buf: &[u8], start_off: usize, seed_ts: u64) -> u64 {
        let mut min_ts = seed_ts;
        let mut off = start_off;
        while off + TS_PACKET_SIZE <= buf.len() {
            if buf[off] == TS_SYNC {
                let (items, count) = collect_packet_timestamps(buf, off);
                for ts in items.into_iter().take(count).flatten() {
                    let rel = ts_diff33(ts.val, seed_ts);
                    if (-SMALL_BACKWARD_TICKS..=LARGE_FORWARD_JUMP_TICKS).contains(&rel)
                        && ts_diff33(ts.val, min_ts) < 0
                    {
                        min_ts = ts.val;
                    }
                }
            }
            off += TS_PACKET_SIZE;
        }
        min_ts
    }

    fn rebase_buffer(&mut self, mut buf: Vec<u8>) -> Vec<u8> {
        if !self.anchored || buf.is_empty() {
            return buf;
        }
        let mut off = 0usize;
        while off + TS_PACKET_SIZE <= buf.len() {
            if buf[off] != TS_SYNC {
                off += TS_PACKET_SIZE;
                continue;
            }
            let (items, count) = collect_packet_timestamps(&buf, off);
            for ts in items.into_iter().take(count).flatten() {
                let needs_reanchor = self.expect_discontinuity
                    || self.last_raw_ts.is_some_and(|prev| {
                        let jump = ts_diff33(ts.val, prev);
                        !(-SMALL_BACKWARD_TICKS..=LARGE_FORWARD_JUMP_TICKS).contains(&jump)
                    });
                if needs_reanchor {
                    let min_seg_ts = Self::find_epoch_min_ts(&buf, off, ts.val);
                    self.output_offset =
                        self.last_output_ts.wrapping_add(DISCONTINUITY_STEP_TICKS) & TS_MASK;
                    self.base_ts = min_seg_ts;
                    self.last_raw_ts = Some(min_seg_ts);
                    self.epoch_advanced = false;
                    self.expect_discontinuity = false;
                }
                match self.last_raw_ts {
                    None => self.last_raw_ts = Some(ts.val),
                    Some(prev) if ts_diff33(ts.val, prev) > 0 => self.last_raw_ts = Some(ts.val),
                    _ => {}
                }
                let mut delta = ts_diff33(ts.val, self.base_ts);
                if !self.epoch_advanced && delta < 0 && delta > -SMALL_BACKWARD_TICKS {
                    delta = 0;
                }
                let shifted = self.output_offset.wrapping_add_signed(delta) & TS_MASK;
                if ts_diff33(shifted, self.output_offset) >= SMALL_BACKWARD_TICKS {
                    self.epoch_advanced = true;
                }
                if ts_diff33(shifted, self.last_output_ts) > 0 {
                    self.last_output_ts = shifted;
                }
                match ts.kind {
                    TsKind::Pcr => write_pcr33(&mut buf, ts.pos, shifted),
                    TsKind::Pts => write_pts33(&mut buf, ts.pos, shifted),
                }
            }
            off += TS_PACKET_SIZE;
        }
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_pes_packet(
        pid: u16,
        stream_id: u8,
        pcr: Option<u64>,
        opcr: Option<u64>,
        pts: Option<u64>,
        dts: Option<u64>,
        cc: u8,
    ) -> Vec<u8> {
        let mut pkt = vec![0xffu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC;
        let has_pes = pts.is_some();
        pkt[1] = (if has_pes { 0x40 } else { 0x00 }) | (((pid >> 8) as u8) & 0x1f);
        pkt[2] = (pid & 0xff) as u8;

        let has_af = pcr.is_some() || opcr.is_some();
        let afc = match (has_af, has_pes) {
            (true, true) => 3,
            (true, false) => 2,
            (false, true) => 1,
            (false, false) => 1,
        };
        pkt[3] = (afc << 4) | (cc & 0x0f);

        let mut pay_off = 4usize;
        if has_af {
            let mut flags = 0u8;
            let mut af_len = 1usize;
            if pcr.is_some() {
                flags |= 0x10;
                af_len += 6;
            }
            if opcr.is_some() {
                flags |= 0x08;
                af_len += 6;
            }
            pkt[4] = af_len as u8;
            pkt[5] = flags;
            let mut pos = 6usize;
            if let Some(p) = pcr {
                pkt[pos..pos + 6].fill(0);
                pkt[pos + 4] = 0x7e; // reserved 6 bits + 1-bit ext MSB
                pkt[pos + 5] = 0xab; // PCR extension LSB
                write_pcr33(&mut pkt, pos, p);
                pos += 6;
            }
            if let Some(op) = opcr {
                pkt[pos..pos + 6].fill(0);
                pkt[pos + 4] = 0x7e;
                pkt[pos + 5] = 0x55;
                write_pcr33(&mut pkt, pos, op);
            }
            pay_off = 5 + af_len;
        }

        if let Some(pts_val) = pts {
            pkt[pay_off] = 0x00;
            pkt[pay_off + 1] = 0x00;
            pkt[pay_off + 2] = 0x01;
            pkt[pay_off + 3] = stream_id;
            pkt[pay_off + 4] = 0x00;
            pkt[pay_off + 5] = 0x00;
            pkt[pay_off + 6] = 0x80;
            if let Some(dts_val) = dts {
                pkt[pay_off + 7] = 0xc0; // PTS + DTS
                pkt[pay_off + 8] = 10;
                pkt[pay_off + 9] = 0x30; // prefix 0011
                write_pts33(&mut pkt, pay_off + 9, pts_val);
                pkt[pay_off + 14] = 0x10; // prefix 0001
                write_pts33(&mut pkt, pay_off + 14, dts_val);
            } else {
                pkt[pay_off + 7] = 0x80; // PTS only
                pkt[pay_off + 8] = 5;
                pkt[pay_off + 9] = 0x20; // prefix 0010
                write_pts33(&mut pkt, pay_off + 9, pts_val);
            }
        }
        pkt
    }

    fn extract_all_ts(buf: &[u8]) -> Vec<(u16, TsKind, u64)> {
        let mut out = Vec::new();
        let mut off = 0usize;
        while off + TS_PACKET_SIZE <= buf.len() {
            let (items, count) = collect_packet_timestamps(buf, off);
            for ts in items.into_iter().take(count).flatten() {
                out.push((ts.pid, ts.kind, ts.val));
            }
            off += TS_PACKET_SIZE;
        }
        out
    }

    #[test]
    fn pcr_and_pts_33bit_roundtrip_preserves_reserved_and_marker_bits() {
        for &val in &[0u64, 1, 90_000, 4_515_120_180, TS_HALF, TS_MASK] {
            let mut pts_slot = [0x30u8, 0, 0, 0, 0];
            write_pts33(&mut pts_slot, 0, val);
            assert_eq!(read_pts33(&pts_slot, 0), val);
            assert_eq!(pts_slot[0] & 0xf0, 0x30);
            assert_eq!(pts_slot[0] & 0x01, 0x01);
            assert_eq!(pts_slot[2] & 0x01, 0x01);
            assert_eq!(pts_slot[4] & 0x01, 0x01);

            let mut pcr_slot = [0u8, 0, 0, 0, 0x7f, 0xa5];
            write_pcr33(&mut pcr_slot, 0, val);
            assert_eq!(read_pcr33(&pcr_slot, 0), val);
            assert_eq!(pcr_slot[4] & 0x7f, 0x7f);
            assert_eq!(pcr_slot[5], 0xa5);
        }
    }

    #[test]
    fn rebases_multihour_rumble_timestamps_to_zero_preserving_av_offsets() {
        // Real Rumble live DVR offset (~13h 56m in).
        const BASE_RAW: u64 = 4_515_119_910;
        let mut seg = Vec::new();
        seg.extend_from_slice(&make_pes_packet(
            0x0100,
            0xe0,
            Some(BASE_RAW),
            Some(BASE_RAW + 90),
            Some(BASE_RAW + 270),
            Some(BASE_RAW),
            0,
        ));
        seg.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(BASE_RAW + 1_090),
            None,
            0,
        ));

        let mut rebaser = TsRebaser::new();
        let out = rebaser.push(&seg);
        assert_eq!(out.len(), 2 * TS_PACKET_SIZE);

        let ts = extract_all_ts(&out);
        assert_eq!(
            ts,
            vec![
                (0x0100, TsKind::Pcr, 0),
                (0x0100, TsKind::Pcr, 90),
                (0x0100, TsKind::Pts, 270),
                (0x0100, TsKind::Pts, 0),
                (0x0101, TsKind::Pts, 1_090),
            ]
        );
    }

    #[test]
    fn handles_arbitrary_unaligned_chunk_splits_and_leading_garbage() {
        const BASE_RAW: u64 = 4_515_119_910;
        let mut raw = vec![0x11, 0x22, 0x33, 0x44, 0x55]; // leading garbage
        raw.extend_from_slice(&make_pes_packet(
            0x0100,
            0xe0,
            Some(BASE_RAW),
            None,
            Some(BASE_RAW + 3_000),
            None,
            0,
        ));
        raw.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(BASE_RAW + 1_500),
            None,
            0,
        ));
        raw.extend_from_slice(&make_pes_packet(
            0x0100,
            0xe0,
            None,
            None,
            Some(BASE_RAW + 93_000),
            None,
            1,
        ));

        let mut rebaser = TsRebaser::new();
        let mut collected = Vec::new();
        let split_sizes = [7usize, 19, 187, 1, 53, 100, 13, 999];
        let mut cursor = 0usize;
        let mut step = 0usize;
        while cursor < raw.len() {
            let take = split_sizes[step % split_sizes.len()].min(raw.len() - cursor);
            collected.extend_from_slice(&rebaser.push(&raw[cursor..cursor + take]));
            cursor += take;
            step += 1;
        }
        collected.extend_from_slice(&rebaser.flush());
        assert_eq!(collected.len(), 3 * TS_PACKET_SIZE);

        let ts = extract_all_ts(&collected);
        assert_eq!(
            ts,
            vec![
                (0x0100, TsKind::Pcr, 0),
                (0x0100, TsKind::Pts, 3_000),
                (0x0101, TsKind::Pts, 1_500),
                (0x0100, TsKind::Pts, 93_000),
            ]
        );
    }

    #[test]
    fn preserves_monotonicity_across_33bit_wraparound() {
        let start = TS_MOD - 90_000; // 1.0s before 2^33 wrap
        let mut seg1 = Vec::new();
        seg1.extend_from_slice(&make_pes_packet(
            0x0100,
            0xe0,
            Some(start),
            None,
            Some(start),
            None,
            0,
        ));
        seg1.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some((start + 5_000) & TS_MASK),
            None,
            0,
        ));

        let mut seg2 = Vec::new();
        seg2.extend_from_slice(&make_pes_packet(
            0x0100,
            0xe0,
            Some(90_000), // 1.0s after wrap = 2.0s after start
            None,
            Some(90_000),
            None,
            1,
        ));
        seg2.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(95_000),
            None,
            1,
        ));

        let mut rebaser = TsRebaser::new();
        let mut out = rebaser.push(&seg1);
        out.extend_from_slice(&rebaser.push(&seg2));

        let ts = extract_all_ts(&out);
        assert_eq!(
            ts,
            vec![
                (0x0100, TsKind::Pcr, 0),
                (0x0100, TsKind::Pts, 0),
                (0x0101, TsKind::Pts, 5_000),
                (0x0100, TsKind::Pcr, 180_000),
                (0x0100, TsKind::Pts, 180_000),
                (0x0101, TsKind::Pts, 185_000),
            ]
        );
    }

    #[test]
    fn clamps_small_backward_offset_instead_of_wrapping_to_26h() {
        let mut rebaser = TsRebaser::new();
        let pkt1 = make_pes_packet(0x0100, 0xe0, None, None, Some(1_000_000), None, 0);
        assert!(
            rebaser.push(&pkt1).is_empty(),
            "single PID waits until flush_pending"
        );
        let out1 = rebaser.flush_pending();
        assert_eq!(extract_all_ts(&out1), vec![(0x0100, TsKind::Pts, 0)]);

        // Audio packet arrives 0.5s earlier than first anchored video packet -> clamp to 0.
        let pkt2 = make_pes_packet(0x0101, 0xc0, None, None, Some(955_000), None, 0);
        let out2 = rebaser.push(&pkt2);
        assert_eq!(extract_all_ts(&out2), vec![(0x0101, TsKind::Pts, 0)]);
    }

    #[test]
    fn reanchors_on_explicit_discontinuity_and_implicit_large_jumps() {
        const BASE_RAW: u64 = 4_515_119_910;
        let mut rebaser = TsRebaser::new();

        // Segment 1: raw ~13h 56m.
        let mut seg1 = make_pes_packet(0x0100, 0xe0, None, None, Some(BASE_RAW), None, 0);
        seg1.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(BASE_RAW + 90_000),
            None,
            0,
        ));
        let out1 = rebaser.push(&seg1);
        assert_eq!(
            extract_all_ts(&out1),
            vec![(0x0100, TsKind::Pts, 0), (0x0101, TsKind::Pts, 90_000)]
        );

        // Segment 2: explicit discontinuity where upstream resets to ~0.2s (audio slightly ahead).
        rebaser.mark_discontinuity();
        let mut seg2 = make_pes_packet(0x0100, 0xe0, None, None, Some(18_900), None, 1);
        seg2.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(18_000),
            None,
            1,
        ));
        let out2 = rebaser.push(&seg2);
        // last_output_ts was 90_000 -> output_offset = 93_000, min_seg_ts = 18_000.
        assert_eq!(
            extract_all_ts(&out2),
            vec![(0x0100, TsKind::Pts, 93_900), (0x0101, TsKind::Pts, 93_000),]
        );

        // Segment 3: implicit large forward jump (+80s = +7_200_000 ticks) without explicit tag.
        let mut seg3 = make_pes_packet(0x0100, 0xe0, None, None, Some(7_218_900), None, 2);
        seg3.extend_from_slice(&make_pes_packet(
            0x0101,
            0xc0,
            None,
            None,
            Some(7_219_500),
            None,
            2,
        ));
        let out3 = rebaser.push(&seg3);
        // last_output_ts was 93_900 -> output_offset = 96_900, min_seg_ts = 7_218_900.
        assert_eq!(
            extract_all_ts(&out3),
            vec![(0x0100, TsKind::Pts, 96_900), (0x0101, TsKind::Pts, 97_500),]
        );

        // Segment 4: implicit large backward jump (-20s = -1_800_000 ticks) without explicit tag.
        let seg4 = make_pes_packet(0x0100, 0xe0, None, None, Some(5_418_900), None, 3);
        let out4 = rebaser.push(&seg4);
        // last_output_ts was 97_500 -> output_offset = 100_500.
        assert_eq!(extract_all_ts(&out4), vec![(0x0100, TsKind::Pts, 100_500)]);
    }
}
