//! General-purpose MiniBlock short-series page format (`<= 16` plain float samples/series).
//!
//! Packs up to 8,192 short series into a single byte-driven 128 KiB page with:
//! - Shared `page_min_ts` and modal `step_hint`,
//! - 1-byte per-series count/flags (`MINI_STEP_HINT`, `MINI_CONST_VAL`, `MINI_CUSTOM_STEP`),
//! - Byte-transposed contiguous `first_ts_rel` (4 planes), `ts_deltas` (4 planes), and
//!   XOR-coded IEEE-754 `values` (8 planes) for high cross-series Zstd compression,
//! - 64-series prefix-sum checkpoints enabling O(log N) lookup and O(1) single-series
//!   on-demand decode without touching any other series in the page.
use super::Value;
use crate::{
    model::{SampleRef, SeriesId},
    storage::journal::{le_u32, le_u64},
};
use anyhow::{Result, ensure};
use hashbrown::HashMap;

pub(in crate::storage) const MINI_MAGIC: u32 = 0x4D49_4E49; // "MINI"
pub(in crate::storage) const MINI_MAX_POINTS: usize = 16;
pub(in crate::storage) const MINI_MAX_SERIES: usize = 8192;
const HEADER_LEN: usize = 28;
const BLOCK_SIZE: usize = 64;

const MINI_STEP_HINT: u8 = 0x10;
const MINI_CONST_VAL: u8 = 0x20;
const MINI_CUSTOM_STEP: u8 = 0x40;
const MINI_RESERVED: u8 = 0x80;

#[inline]
pub(in crate::storage) fn eligible(points: &[SampleRef<'_>]) -> bool {
    let n = points.len();
    if n == 0 || n > MINI_MAX_POINTS {
        return false;
    }
    let first_ts = points[0].ts;
    let last_ts = points[n - 1].ts;
    if (last_ts as i128) - (first_ts as i128) > u32::MAX as i128 {
        return false;
    }
    if !points[0].detail.is_empty() {
        return false;
    }
    for i in 1..n {
        if !points[i].detail.is_empty() || points[i].ts <= points[i - 1].ts {
            return false;
        }
    }
    true
}

#[inline]
fn ts_delta_count(meta: u8) -> usize {
    let count = (meta & 0x0f) as usize + 1;
    if count <= 1 || meta & MINI_STEP_HINT != 0 {
        0
    } else if meta & MINI_CUSTOM_STEP != 0 {
        1
    } else {
        count - 1
    }
}

#[inline]
fn val_count(meta: u8) -> usize {
    if meta & MINI_CONST_VAL != 0 {
        1
    } else {
        (meta & 0x0f) as usize + 1
    }
}

#[derive(Clone, Copy)]
struct MiniEntry {
    id: SeriesId,
    start: u32,
    len: u8,
}

#[derive(Default)]
pub(in crate::storage) struct MiniPageBuilder {
    entries: Vec<MiniEntry>,
    points: Vec<(i64, u64)>,
    min_ts: i64,
    max_ts: i64,
    est_bytes: usize,
    // Reusable scratch for serialization.
    metas: Vec<u8>,
    first_ts_rel: Vec<u32>,
    ts_delta_prefix: Vec<u32>,
    val_prefix: Vec<u32>,
    ts_deltas: Vec<u32>,
    values: Vec<u64>,
    step_counts: HashMap<u32, u32>,
}

impl MiniPageBuilder {
    pub(in crate::storage) fn new() -> Self {
        Self {
            min_ts: i64::MAX,
            max_ts: i64::MIN,
            ..Default::default()
        }
    }

    #[inline]
    pub(in crate::storage) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Check whether `points` (already verified `eligible`) can fit into the current MiniBlock page
    /// without exceeding `u32` timestamp span, `MINI_MAX_SERIES`, or `page_target` bytes.
    #[inline]
    pub(in crate::storage) fn can_fit(
        &self,
        id: SeriesId,
        points: &[SampleRef<'_>],
        page_target: usize,
    ) -> bool {
        if self.entries.is_empty() {
            return true;
        }
        if self.entries.len() >= MINI_MAX_SERIES || self.est_bytes >= page_target {
            return false;
        }
        // Prevent duplicate series IDs within the same page.
        if self.entries.last().is_some_and(|e| e.id == id) {
            return false;
        }
        let lo = self.min_ts.min(points[0].ts);
        let hi = self.max_ts.max(points[points.len() - 1].ts);
        (hi as i128) - (lo as i128) <= u32::MAX as i128
    }

    pub(in crate::storage) fn push(&mut self, id: SeriesId, points: &[SampleRef<'_>]) {
        debug_assert!(eligible(points));
        let start = self.points.len() as u32;
        let len = points.len() as u8;
        self.entries.push(MiniEntry { id, start, len });
        for p in points {
            self.points.push((p.ts, p.bits));
        }
        self.min_ts = self.min_ts.min(points[0].ts);
        self.max_ts = self.max_ts.max(points[points.len() - 1].ts);
        // Header + id(4) + meta(1) + first_ts_rel(4) + values(len*8) + conservative deltas.
        let extra = 9 + points.len() * 8 + points.len().saturating_sub(1) * 2;
        if self.entries.len() == 1 {
            self.est_bytes = HEADER_LEN + extra;
        } else {
            self.est_bytes += extra;
        }
    }

    /// Check if the page has reached target size or series cap.
    #[inline]
    pub(in crate::storage) fn should_flush(&self, page_target: usize) -> bool {
        self.entries.len() >= MINI_MAX_SERIES || self.est_bytes >= page_target
    }

    /// Return the sorted `SeriesId`s in this page after `finish` sorts `entries`, or inspect before clear.
    pub(in crate::storage) fn finish(
        &mut self,
        out: &mut Vec<u8>,
        ids_out: &mut Vec<SeriesId>,
    ) -> Result<(u32, u32, i64, i64)> {
        ensure!(!self.entries.is_empty(), "empty miniblock page");
        if !self.entries.is_sorted_by_key(|e| e.id) {
            self.entries.sort_unstable_by_key(|e| e.id);
        }
        ensure!(
            self.entries.windows(2).all(|w| w[0].id < w[1].id),
            "duplicate series id in miniblock page"
        );
        let n_series = self.entries.len();
        let page_min_ts = self.min_ts;
        let page_max_ts = self.max_ts;
        let first_id = self.entries[0].id;
        let last_id = self.entries[n_series - 1].id;

        ids_out.clear();
        ids_out.reserve(n_series);
        for e in &self.entries {
            ids_out.push(e.id);
        }

        // Choose modal positive step across multi-point series on this page.
        self.step_counts.clear();
        for e in &self.entries {
            if e.len >= 2 {
                let s = e.start as usize;
                let step = self.points[s + 1].0.wrapping_sub(self.points[s].0) as u32;
                if step > 0 {
                    *self.step_counts.entry(step).or_insert(0) += 1;
                }
            }
        }
        let step_hint = self
            .step_counts
            .iter()
            .max_by_key(|&(step, count)| (*count, std::cmp::Reverse(*step)))
            .map(|(&step, _)| step)
            .unwrap_or(0);

        let n_blocks = n_series.div_ceil(BLOCK_SIZE);
        self.metas.clear();
        self.metas.reserve(n_series);
        self.first_ts_rel.clear();
        self.first_ts_rel.reserve(n_series);
        self.ts_delta_prefix.clear();
        self.ts_delta_prefix.reserve(n_blocks);
        self.val_prefix.clear();
        self.val_prefix.reserve(n_blocks);
        self.ts_deltas.clear();
        self.values.clear();

        for (i, e) in self.entries.iter().enumerate() {
            if i % BLOCK_SIZE == 0 {
                self.ts_delta_prefix.push(self.ts_deltas.len() as u32);
                self.val_prefix.push(self.values.len() as u32);
            }
            let pts = &self.points[e.start as usize..e.start as usize + e.len as usize];
            let count = pts.len();
            let first_rel = ((pts[0].0 as i128) - (page_min_ts as i128)) as u32;
            self.first_ts_rel.push(first_rel);

            let mut meta = (count - 1) as u8;
            if count > 1 {
                let step0 = (pts[1].0 as i128 - pts[0].0 as i128) as u32;
                let regular = pts
                    .windows(2)
                    .all(|w| (w[1].0 as i128 - w[0].0 as i128) as u32 == step0);
                if regular && step0 == step_hint && step_hint > 0 {
                    meta |= MINI_STEP_HINT;
                } else if regular && step0 > 0 {
                    meta |= MINI_CUSTOM_STEP;
                    self.ts_deltas.push(step0);
                } else {
                    for w in pts.windows(2) {
                        self.ts_deltas
                            .push((w[1].0 as i128 - w[0].0 as i128) as u32);
                    }
                }
            }

            let base_bits = pts[0].1;
            if count == 1 || pts[1..].iter().all(|p| p.1 == base_bits) {
                meta |= MINI_CONST_VAL;
                self.values.push(base_bits);
            } else {
                self.values.push(base_bits);
                let mut prev = base_bits;
                for &(_, bits) in &pts[1..] {
                    self.values.push(bits ^ prev);
                    prev = bits;
                }
            }
            self.metas.push(meta);
        }

        let n_ts_deltas = self.ts_deltas.len();
        let n_values = self.values.len();
        let total_len = HEADER_LEN
            + n_series * 4
            + n_series
            + n_series * 4
            + n_blocks * 8
            + n_ts_deltas * 4
            + n_values * 8;
        out.clear();
        out.reserve(total_len);

        // Header (28 bytes)
        out.extend_from_slice(&MINI_MAGIC.to_le_bytes());
        out.extend_from_slice(&(n_series as u32).to_le_bytes());
        out.extend_from_slice(&(n_ts_deltas as u32).to_le_bytes());
        out.extend_from_slice(&(n_values as u32).to_le_bytes());
        out.extend_from_slice(&step_hint.to_le_bytes());
        out.extend_from_slice(&page_min_ts.to_le_bytes());

        // 1. Sorted series IDs
        for e in &self.entries {
            out.extend_from_slice(&e.id.to_le_bytes());
        }
        // 2. Meta bytes
        out.extend_from_slice(&self.metas);
        // 3. 4 byte-transposed planes of first_ts_rel
        for byte_idx in 0..4 {
            let shift = byte_idx * 8;
            for &v in &self.first_ts_rel {
                out.push((v >> shift) as u8);
            }
        }
        // 4. ts_delta_prefix
        for &p in &self.ts_delta_prefix {
            out.extend_from_slice(&p.to_le_bytes());
        }
        // 5. val_prefix
        for &p in &self.val_prefix {
            out.extend_from_slice(&p.to_le_bytes());
        }
        // 6. 4 byte-transposed planes of ts_deltas
        for byte_idx in 0..4 {
            let shift = byte_idx * 8;
            for &v in &self.ts_deltas {
                out.push((v >> shift) as u8);
            }
        }
        // 7. 8 byte-transposed planes of XOR-coded values
        for byte_idx in 0..8 {
            let shift = byte_idx * 8;
            for &v in &self.values {
                out.push((v >> shift) as u8);
            }
        }
        debug_assert_eq!(out.len(), total_len);

        self.clear();
        Ok((first_id, last_id, page_min_ts, page_max_ts))
    }

    pub(in crate::storage) fn clear(&mut self) {
        self.entries.clear();
        self.points.clear();
        self.min_ts = i64::MAX;
        self.max_ts = i64::MIN;
        self.est_bytes = 0;
    }
}

/// Zero-copy validated view over a decompressed MiniBlock page.
#[derive(Clone, Copy)]
pub(in crate::storage) struct MiniPageView<'a> {
    n_series: usize,
    n_ts_deltas: usize,
    n_values: usize,
    step_hint: u32,
    page_min_ts: i64,
    series_ids: &'a [u8],
    metas: &'a [u8],
    first_ts_planes: &'a [u8],
    ts_delta_prefix: &'a [u8],
    val_prefix: &'a [u8],
    ts_delta_planes: &'a [u8],
    val_planes: &'a [u8],
}

impl<'a> MiniPageView<'a> {
    pub(in crate::storage) fn parse(raw: &'a [u8]) -> Result<Self> {
        ensure!(raw.len() >= HEADER_LEN, "short miniblock header");
        let magic = le_u32(raw);
        ensure!(magic == MINI_MAGIC, "invalid miniblock magic");
        let n_series = le_u32(&raw[4..]) as usize;
        let n_ts_deltas = le_u32(&raw[8..]) as usize;
        let n_values = le_u32(&raw[12..]) as usize;
        let step_hint = le_u32(&raw[16..]);
        let page_min_ts = le_u64(&raw[20..]) as i64;
        ensure!(
            (1..=MINI_MAX_SERIES).contains(&n_series)
                && n_ts_deltas <= n_series * (MINI_MAX_POINTS - 1)
                && n_values >= n_series
                && n_values <= n_series * MINI_MAX_POINTS,
            "invalid miniblock counts"
        );
        let n_blocks = n_series.div_ceil(BLOCK_SIZE);
        let expected = HEADER_LEN
            .checked_add(
                n_series
                    .checked_mul(9)
                    .ok_or_else(|| anyhow::anyhow!("overflow"))?,
            )
            .and_then(|v| v.checked_add(n_blocks.checked_mul(8)?))
            .and_then(|v| v.checked_add(n_ts_deltas.checked_mul(4)?))
            .and_then(|v| v.checked_add(n_values.checked_mul(8)?))
            .ok_or_else(|| anyhow::anyhow!("miniblock size overflow"))?;
        ensure!(raw.len() == expected, "miniblock page length mismatch");

        let mut pos = HEADER_LEN;
        let series_ids = &raw[pos..pos + n_series * 4];
        pos += n_series * 4;
        let metas = &raw[pos..pos + n_series];
        pos += n_series;
        let first_ts_planes = &raw[pos..pos + n_series * 4];
        pos += n_series * 4;
        let ts_delta_prefix = &raw[pos..pos + n_blocks * 4];
        pos += n_blocks * 4;
        let val_prefix = &raw[pos..pos + n_blocks * 4];
        pos += n_blocks * 4;
        let ts_delta_planes = &raw[pos..pos + n_ts_deltas * 4];
        pos += n_ts_deltas * 4;
        let val_planes = &raw[pos..pos + n_values * 8];
        debug_assert_eq!(pos + n_values * 8, raw.len());

        Ok(Self {
            n_series,
            n_ts_deltas,
            n_values,
            step_hint,
            page_min_ts,
            series_ids,
            metas,
            first_ts_planes,
            ts_delta_prefix,
            val_prefix,
            ts_delta_planes,
            val_planes,
        })
    }

    #[inline]
    pub(in crate::storage) fn series_count(&self) -> usize {
        self.n_series
    }

    #[inline]
    pub(in crate::storage) fn id(&self, idx: usize) -> SeriesId {
        le_u32(&self.series_ids[idx * 4..])
    }

    #[inline]
    pub(in crate::storage) fn find_id(&self, target: SeriesId) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.n_series;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mid_id = self.id(mid);
            if mid_id < target {
                lo = mid + 1;
            } else if mid_id > target {
                hi = mid;
            } else {
                return Some(mid);
            }
        }
        None
    }

    #[inline]
    fn read_u32_plane(planes: &[u8], stride: usize, idx: usize) -> u32 {
        u32::from_le_bytes([
            planes[idx],
            planes[stride + idx],
            planes[2 * stride + idx],
            planes[3 * stride + idx],
        ])
    }

    #[inline]
    fn read_u64_plane(planes: &[u8], stride: usize, idx: usize) -> u64 {
        u64::from_le_bytes([
            planes[idx],
            planes[stride + idx],
            planes[2 * stride + idx],
            planes[3 * stride + idx],
            planes[4 * stride + idx],
            planes[5 * stride + idx],
            planes[6 * stride + idx],
            planes[7 * stride + idx],
        ])
    }

    #[inline]
    fn check_meta(&self, meta: u8) -> Result<()> {
        ensure!(
            meta & MINI_RESERVED == 0
                && !((meta & MINI_STEP_HINT != 0) && (meta & MINI_CUSTOM_STEP != 0))
                && (meta & MINI_STEP_HINT == 0 || self.step_hint > 0),
            "corrupt miniblock series metadata"
        );
        Ok(())
    }

    #[inline]
    fn offsets(&self, idx: usize) -> Result<(usize, usize)> {
        let block = idx / BLOCK_SIZE;
        let mut ts_off = le_u32(&self.ts_delta_prefix[block * 4..]) as usize;
        let mut val_off = le_u32(&self.val_prefix[block * 4..]) as usize;
        let start = block * BLOCK_SIZE;
        for &m in &self.metas[start..idx] {
            self.check_meta(m)?;
            ts_off += ts_delta_count(m);
            val_off += val_count(m);
        }
        let meta = self.metas[idx];
        self.check_meta(meta)?;
        ensure!(
            ts_off + ts_delta_count(meta) <= self.n_ts_deltas
                && val_off + val_count(meta) <= self.n_values,
            "miniblock stream offset out of bounds"
        );
        Ok((ts_off, val_off))
    }

    #[inline]
    fn first_ts(&self, idx: usize) -> Result<i64> {
        let rel = Self::read_u32_plane(self.first_ts_planes, self.n_series, idx);
        let ts = self.page_min_ts as i128 + rel as i128;
        ensure!(ts <= i64::MAX as i128, "miniblock timestamp overflow");
        Ok(ts as i64)
    }

    /// Timestamp-only range check for a single series without touching `val_planes`.
    pub(in crate::storage) fn has_point_in(&self, idx: usize, lo: i64, hi: i64) -> Result<bool> {
        if lo > hi {
            return Ok(false);
        }
        let meta = self.metas[idx];
        self.check_meta(meta)?;
        let count = (meta & 0x0f) as usize + 1;
        let first = self.first_ts(idx)?;
        if first > hi {
            return Ok(false);
        }
        if first >= lo {
            return Ok(true);
        }
        if count == 1 {
            return Ok(false);
        }
        if meta & MINI_STEP_HINT != 0 {
            let stride = self.step_hint as i128;
            let last = first as i128 + stride * (count - 1) as i128;
            ensure!(last <= i64::MAX as i128, "miniblock stride overflow");
            if (lo as i128) > last {
                return Ok(false);
            }
            let i = ((lo as i128 - first as i128) as u128).div_ceil(stride as u128);
            let ts = first as i128 + (i as i128) * stride;
            return Ok(ts <= hi as i128);
        }
        let (ts_off, _) = self.offsets(idx)?;
        if meta & MINI_CUSTOM_STEP != 0 {
            let step = Self::read_u32_plane(self.ts_delta_planes, self.n_ts_deltas, ts_off);
            ensure!(step > 0, "invalid miniblock custom step");
            let stride = step as i128;
            let last = first as i128 + stride * (count - 1) as i128;
            ensure!(last <= i64::MAX as i128, "miniblock stride overflow");
            if (lo as i128) > last {
                return Ok(false);
            }
            let i = ((lo as i128 - first as i128) as u128).div_ceil(stride as u128);
            let ts = first as i128 + (i as i128) * stride;
            return Ok(ts <= hi as i128);
        }
        let mut ts = first;
        for k in 0..count - 1 {
            let d = Self::read_u32_plane(self.ts_delta_planes, self.n_ts_deltas, ts_off + k);
            ensure!(d > 0, "invalid miniblock timestamp delta");
            let next = ts as i128 + d as i128;
            ensure!(next <= i64::MAX as i128, "miniblock timestamp overflow");
            ts = next as i64;
            if ts >= lo {
                return Ok(ts <= hi);
            }
        }
        Ok(false)
    }

    /// Decode ONLY series `idx` within `[lo, hi]` (or last matching point if `last_only`).
    pub(in crate::storage) fn decode_series<T: Value>(
        &self,
        idx: usize,
        lo: i64,
        hi: i64,
        out: &mut Vec<T>,
        last_only: bool,
    ) -> Result<()> {
        if lo > hi {
            return Ok(());
        }
        let meta = self.metas[idx];
        let count = (meta & 0x0f) as usize + 1;
        let first = self.first_ts(idx)?;
        if first > hi {
            return Ok(());
        }
        let (ts_off, val_off) = self.offsets(idx)?;

        // Reconstruct timestamps on stack (<= 16 entries, zero heap allocation).
        let mut times = [0i64; MINI_MAX_POINTS];
        times[0] = first;
        if count > 1 {
            if meta & MINI_STEP_HINT != 0 {
                let step = self.step_hint as i128;
                let last = first as i128 + step * (count - 1) as i128;
                ensure!(last <= i64::MAX as i128, "miniblock stride overflow");
                for (k, slot) in times[1..count].iter_mut().enumerate() {
                    *slot = (first as i128 + step * (k as i128 + 1)) as i64;
                }
            } else if meta & MINI_CUSTOM_STEP != 0 {
                let step = Self::read_u32_plane(self.ts_delta_planes, self.n_ts_deltas, ts_off);
                ensure!(step > 0, "invalid miniblock custom step");
                let step = step as i128;
                let last = first as i128 + step * (count - 1) as i128;
                ensure!(last <= i64::MAX as i128, "miniblock stride overflow");
                for (k, slot) in times[1..count].iter_mut().enumerate() {
                    *slot = (first as i128 + step * (k as i128 + 1)) as i64;
                }
            } else {
                let mut cur = first;
                for (k, slot) in times[1..count].iter_mut().enumerate() {
                    let d =
                        Self::read_u32_plane(self.ts_delta_planes, self.n_ts_deltas, ts_off + k);
                    ensure!(d > 0, "invalid miniblock timestamp delta");
                    let next = cur as i128 + d as i128;
                    ensure!(next <= i64::MAX as i128, "miniblock timestamp overflow");
                    cur = next as i64;
                    *slot = cur;
                }
            }
        }
        if times[count - 1] < lo {
            return Ok(());
        }

        let is_const = meta & MINI_CONST_VAL != 0;
        let base_bits = Self::read_u64_plane(self.val_planes, self.n_values, val_off);
        if is_const {
            if last_only {
                let end = times[..count].partition_point(|&t| t <= hi);
                if end > 0 && times[end - 1] >= lo {
                    out.push(T::pair(times[end - 1], base_bits));
                }
            } else {
                for &t in &times[..count] {
                    if t >= lo && t <= hi {
                        out.push(T::pair(t, base_bits));
                    }
                }
            }
            return Ok(());
        }

        let start_out = out.len();
        let mut bits = base_bits;
        for (k, &t) in times[..count].iter().enumerate() {
            if k > 0 {
                bits ^= Self::read_u64_plane(self.val_planes, self.n_values, val_off + k);
            }
            if t >= lo && t <= hi {
                if last_only {
                    out.truncate(start_out);
                }
                out.push(T::pair(t, bits));
            }
        }
        Ok(())
    }

    /// Decode all samples (`<= 16`) of a single series into `[ts, bits]` pairs for `Column::new`.
    pub(in crate::storage) fn decode_all_pairs(
        &self,
        idx: usize,
        out: &mut Vec<[u64; 2]>,
    ) -> Result<()> {
        out.clear();
        self.decode_series(idx, i64::MIN, i64::MAX, out, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{kernel, model::Point};

    #[test]
    fn miniblock_roundtrips_all_shapes_special_floats_and_range_queries() {
        let mut b = MiniPageBuilder::new();
        let base_ts = 1_700_000_000_000i64;
        let expected: Vec<(u32, Vec<(i64, u64)>)> = vec![
            // Out-of-order IDs should be sorted on finish.
            (500, vec![(base_ts, (-0.0f64).to_bits())]),
            (
                10,
                vec![
                    (base_ts, 42.0f64.to_bits()),
                    (base_ts + 30_000, 42.0f64.to_bits()),
                    (base_ts + 60_000, 42.0f64.to_bits()),
                ],
            ),
            (
                25,
                vec![
                    (base_ts + 5_000, 1.0f64.to_bits()),
                    (base_ts + 35_000, 2.5f64.to_bits()),
                    (base_ts + 65_000, kernel::STALE_BITS),
                    (base_ts + 95_000, 0x7ff8_1234_5678_9abc),
                    (base_ts + 125_000, f64::INFINITY.to_bits()),
                    (base_ts + 155_000, f64::NEG_INFINITY.to_bits()),
                ],
            ),
            // Custom regular step != modal 30_000
            (
                30,
                vec![
                    (base_ts + 1_000, 100.0f64.to_bits()),
                    (base_ts + 16_000, 110.0f64.to_bits()),
                    (base_ts + 31_000, 125.0f64.to_bits()),
                ],
            ),
            // Irregular timestamps up to 16 points
            (
                77,
                (0..16i64)
                    .map(|k| {
                        (
                            base_ts + k * 10_000 + (k * k * 17),
                            ((k as f64) * 2.75 - 10.0).to_bits(),
                        )
                    })
                    .collect(),
            ),
        ];

        for (id, pts) in &expected {
            let refs: Vec<_> = pts
                .iter()
                .map(|&(ts, bits)| SampleRef {
                    ts,
                    bits,
                    detail: &[],
                })
                .collect();
            assert!(eligible(&refs));
            assert!(b.can_fit(*id, &refs, 128 * 1024));
            b.push(*id, &refs);
        }

        let mut raw = Vec::new();
        let mut ids = Vec::new();
        let (first, last, min_ts, max_ts) = b.finish(&mut raw, &mut ids).unwrap();
        assert_eq!((first, last), (10, 500));
        assert_eq!(ids, vec![10, 25, 30, 77, 500]);
        assert_eq!(min_ts, base_ts);
        assert_eq!(max_ts, base_ts + 155_000);

        let view = MiniPageView::parse(&raw).unwrap();
        assert_eq!(view.series_count(), 5);
        assert_eq!(view.find_id(999), None);

        for (id, pts) in &expected {
            let idx = view.find_id(*id).expect("series present");
            for (lo, hi) in [
                (i64::MIN, i64::MAX),
                (base_ts, base_ts),
                (base_ts + 15_000, base_ts + 70_000),
                (base_ts + 150_000, base_ts + 200_000),
                (base_ts - 100, base_ts - 1),
                (base_ts + 500_000, base_ts + 600_000),
            ] {
                let want: Vec<Point> = pts
                    .iter()
                    .copied()
                    .filter(|&(t, _)| t >= lo && t <= hi)
                    .map(|(ts, bits)| Point {
                        ts,
                        bits,
                        detail: Box::default(),
                    })
                    .collect();
                assert_eq!(view.has_point_in(idx, lo, hi).unwrap(), !want.is_empty());
                let mut got: Vec<Point> = Vec::new();
                view.decode_series(idx, lo, hi, &mut got, false).unwrap();
                assert_eq!(got, want, "id={id} [{lo}, {hi}]");

                got.clear();
                view.decode_series(idx, lo, hi, &mut got, true).unwrap();
                assert_eq!(got.as_slice(), &want[want.len().saturating_sub(1)..]);
            }
        }
    }

    #[test]
    fn miniblock_packs_4096_ephemeral_series_compactly_with_zstd() {
        let mut b = MiniPageBuilder::new();
        let base_ts = 1_700_000_000_000i64;
        let mut all_expected = Vec::new();
        for i in 0..4096u32 {
            let id = i * 3 + 7;
            let count = (i % 6) as usize + 1; // 1..=6 samples like Family H
            let t0 = base_ts + ((i % 120) as i64) * 30_000;
            let pts: Vec<_> = (0..count)
                .map(|k| {
                    SampleRef::float(
                        t0 + (k as i64) * 30_000,
                        ((i % 50) as f64) + (k as f64) * 2.0,
                    )
                })
                .collect();
            assert!(b.can_fit(id, &pts, 256 * 1024));
            b.push(id, &pts);
            all_expected.push((
                id,
                pts.iter()
                    .map(|p| [p.ts as u64, p.bits])
                    .collect::<Vec<_>>(),
            ));
        }
        let total_samples: usize = all_expected.iter().map(|(_, p)| p.len()).sum();
        let mut raw = Vec::new();
        let mut ids = Vec::new();
        b.finish(&mut raw, &mut ids).unwrap();
        let packed = zstd::bulk::compress(&raw, 3).unwrap();
        let bps = packed.len() as f64 / total_samples as f64;
        assert!(
            bps < 3.5,
            "expected compact miniblock Zstd ratio < 3.5 B/sample, got {bps:.2} ({} B / {total_samples})",
            packed.len()
        );

        let view = MiniPageView::parse(&raw).unwrap();
        let mut got = Vec::new();
        for (id, want) in all_expected.iter().step_by(37) {
            let idx = view.find_id(*id).unwrap();
            view.decode_all_pairs(idx, &mut got).unwrap();
            assert_eq!(&got, want);
        }
    }

    #[test]
    fn miniblock_rejects_corrupt_and_truncated_pages_without_panicking() {
        let mut b = MiniPageBuilder::new();
        b.push(
            0,
            &[
                SampleRef::float(1000, 1.0),
                SampleRef::float(2000, 2.0),
                SampleRef::float(3500, 3.0),
            ],
        );
        let mut raw = Vec::new();
        b.finish(&mut raw, &mut Vec::new()).unwrap();
        for len in 0..raw.len() {
            assert!(MiniPageView::parse(&raw[..len]).is_err());
        }
        let mut out = Vec::<[u64; 2]>::new();
        for pos in 0..raw.len() {
            let mut mutated = raw.clone();
            mutated[pos] ^= 0xff;
            if let Ok(v) = MiniPageView::parse(&mutated) {
                for i in 0..v.series_count() {
                    out.clear();
                    let _ = v.has_point_in(i, 0, 10_000);
                    let _ = v.decode_series(i, 0, 10_000, &mut out, false);
                }
            }
        }
    }
}
