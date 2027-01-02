//! General-purpose MiniBlock short-series page format (`<= 64` plain float samples/series, byte-budgeted).
//! Writes `MIN2` (`0x4D49_4E32`) and maintains full backward read compatibility for v0.7.0 `MINI` (`0x4D49_4E49`).
use super::Value;
use crate::{
    kernel,
    model::{Point, SampleRef, SeriesId},
    storage::journal::{le_u32, le_u64},
};
use anyhow::{Result, bail, ensure};
use hashbrown::HashMap;
use smallvec::SmallVec;

pub(in crate::storage) const MINI_MAGIC_V1: u32 = 0x4D49_4E49; // "MINI" (v0.7.0)
pub(in crate::storage) const MINI_MAGIC: u32 = 0x4D49_4E32; // "MIN2" (v0.8.0+)
pub(in crate::storage) const MINI_V1_MAX_POINTS: usize = 16;
pub(in crate::storage) const MINI_MAX_POINTS: usize = 64;
pub(in crate::storage) const MINI_MAX_SERIES: usize = 8192;
pub(in crate::storage) const MINI_MAX_SERIES_BYTES: usize = 512;
const HEADER_LEN: usize = 28;
const SERIES_OVERHEAD_V1: usize = 9; // 4B series_id + 1B packed(count|flags) + 4B first_ts_rel
const SERIES_OVERHEAD: usize = 10; // 4B series_id + 1B count + 1B meta + 4B first_ts_rel
const BLOCK_SIZE: usize = 64;
/// Minimum run length batch-untransposed via the byte-plane kernels; shorter runs keep the
/// direct scalar plane gathers so tiny (1-7 element) series add zero overhead.
const UNTRANSPOSE_MIN: usize = 8;

const MINI_STEP_HINT: u8 = 0x01;
const MINI_CONST_VAL: u8 = 0x02;
const MINI_CUSTOM_STEP: u8 = 0x04;
const MINI_VALID_FLAGS: u8 = MINI_STEP_HINT | MINI_CONST_VAL | MINI_CUSTOM_STEP;

const MINI_V1_STEP_HINT: u8 = 0x10;
#[cfg(test)]
const MINI_V1_CONST_VAL: u8 = 0x20;
const MINI_V1_CUSTOM_STEP: u8 = 0x40;
const MINI_V1_RESERVED: u8 = 0x80;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::storage) enum MiniVersion {
    V1,
    V2,
}

#[inline]
pub(in crate::storage) fn estimated_series_bytes(points: &[SampleRef<'_>]) -> usize {
    let n = points.len();
    if n == 0 {
        return 0;
    }
    let regular_ts = n <= 1 || {
        let step0 = (points[1].ts as i128) - (points[0].ts as i128);
        step0 > 0
            && points
                .windows(2)
                .all(|w| (w[1].ts as i128) - (w[0].ts as i128) == step0)
    };
    let ts_bytes = if regular_ts { 0 } else { (n - 1) * 4 };
    let base = points[0].bits;
    let const_val = n == 1 || points[1..].iter().all(|p| p.bits == base);
    let val_bytes = if const_val { 8 } else { n * 8 };
    SERIES_OVERHEAD + ts_bytes + val_bytes
}

#[inline]
pub(in crate::storage) fn eligible(points: &[SampleRef<'_>]) -> bool {
    let n = points.len();
    n > 0
        && n <= MINI_MAX_POINTS
        && (points[n - 1].ts as i128) - (points[0].ts as i128) <= u32::MAX as i128
        && points[0].detail.is_empty()
        && points
            .windows(2)
            .all(|w| w[1].detail.is_empty() && w[1].ts > w[0].ts)
        && estimated_series_bytes(points) <= MINI_MAX_SERIES_BYTES
}

#[inline]
fn unpack_v1_meta(raw_meta: u8) -> (u8, u8) {
    (raw_meta & 0x0f, raw_meta >> 4)
}

#[inline]
fn validate_v1_meta(raw_meta: u8, step_hint: u32) -> bool {
    let count_m1 = raw_meta & 0x0f;
    raw_meta & MINI_V1_RESERVED == 0
        && !((raw_meta & MINI_V1_STEP_HINT != 0) && (raw_meta & MINI_V1_CUSTOM_STEP != 0))
        && (raw_meta & MINI_V1_STEP_HINT == 0 || step_hint > 0)
        && (count_m1 > 0 || raw_meta & (MINI_V1_STEP_HINT | MINI_V1_CUSTOM_STEP) == 0)
}

#[inline]
fn validate_meta(count_m1: u8, meta: u8, step_hint: u32) -> bool {
    (count_m1 as usize) < MINI_MAX_POINTS
        && (meta & !MINI_VALID_FLAGS == 0)
        && !((meta & MINI_STEP_HINT != 0) && (meta & MINI_CUSTOM_STEP != 0))
        && (meta & MINI_STEP_HINT == 0 || step_hint > 0)
        && (count_m1 > 0 || meta & (MINI_STEP_HINT | MINI_CUSTOM_STEP) == 0)
}

#[inline]
fn ts_delta_count(count_m1: u8, meta: u8) -> usize {
    let count = count_m1 as usize + 1;
    if count <= 1 || meta & MINI_STEP_HINT != 0 {
        0
    } else if meta & MINI_CUSTOM_STEP != 0 {
        1
    } else {
        count - 1
    }
}
#[inline]
fn val_count(count_m1: u8, meta: u8) -> usize {
    if meta & MINI_CONST_VAL != 0 {
        1
    } else {
        count_m1 as usize + 1
    }
}

#[inline]
fn read_u32_plane(p: &[u8], s: usize, i: usize) -> u32 {
    u32::from_le_bytes([p[i], p[s + i], p[2 * s + i], p[3 * s + i]])
}
#[inline]
fn read_u64_plane(p: &[u8], s: usize, i: usize) -> u64 {
    u64::from_le_bytes([
        p[i],
        p[s + i],
        p[2 * s + i],
        p[3 * s + i],
        p[4 * s + i],
        p[5 * s + i],
        p[6 * s + i],
        p[7 * s + i],
    ])
}

#[inline]
fn push_transposed_u32(out: &mut Vec<u8>, vals: &[u32]) {
    kernel::miniblock::transpose_u32(vals, out);
}
#[inline]
fn push_transposed_u64(out: &mut Vec<u8>, vals: &[u64]) {
    kernel::miniblock::transpose_u64(vals, out);
}

/// Gathers `dst.len()` consecutive `u32`s starting at element `start` from 4 byte planes of
/// `stride` elements each. Bounds are validated up front (no panics on corrupt pages).
#[inline]
fn gather_u32_plane(p: &[u8], stride: usize, start: usize, dst: &mut [u32]) -> Result<()> {
    let n = dst.len();
    ensure!(
        start.checked_add(n).is_some_and(|e| e <= stride)
            && stride.checked_mul(4).is_some_and(|l| l <= p.len()),
        "miniblock stream offset out of bounds"
    );
    if n >= UNTRANSPOSE_MIN {
        kernel::miniblock::untranspose_u32(p, stride, start, dst);
    } else {
        for (k, d) in dst.iter_mut().enumerate() {
            *d = read_u32_plane(p, stride, start + k);
        }
    }
    Ok(())
}
/// Gathers `dst.len()` consecutive `u64`s starting at element `start` from 8 byte planes of
/// `stride` elements each. Bounds are validated up front (no panics on corrupt pages).
#[inline]
fn gather_u64_plane(p: &[u8], stride: usize, start: usize, dst: &mut [u64]) -> Result<()> {
    let n = dst.len();
    ensure!(
        start.checked_add(n).is_some_and(|e| e <= stride)
            && stride.checked_mul(8).is_some_and(|l| l <= p.len()),
        "miniblock stream offset out of bounds"
    );
    if n >= UNTRANSPOSE_MIN {
        kernel::miniblock::untranspose_u64(p, stride, start, dst);
    } else {
        for (k, d) in dst.iter_mut().enumerate() {
            *d = read_u64_plane(p, stride, start + k);
        }
    }
    Ok(())
}

/// Advances `cur` by a strictly positive timestamp delta, rejecting zero deltas and overflow.
#[inline]
fn advance_ts(cur: &mut i128, d: u32) -> Result<i64> {
    ensure!(d > 0, "invalid miniblock timestamp delta");
    *cur += d as i128;
    ensure!(*cur <= i64::MAX as i128, "miniblock timestamp overflow");
    Ok(*cur as i64)
}

#[derive(Default)]
pub(in crate::storage) struct MiniPageBuilder {
    entries: Vec<(SeriesId, u32, u8)>,
    points: Vec<(i64, u64)>,
    min_ts: i64,
    max_ts: i64,
    est_bytes: usize,
    counts: Vec<u8>,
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
    #[inline]
    pub(in crate::storage) fn can_fit(
        &self,
        id: SeriesId,
        points: &[SampleRef<'_>],
        page_target: usize,
    ) -> bool {
        if points.is_empty() {
            return false;
        }
        if self.entries.is_empty() {
            return (points[points.len() - 1].ts as i128) - (points[0].ts as i128)
                <= u32::MAX as i128;
        }
        if self.entries.len() >= MINI_MAX_SERIES
            || self.est_bytes >= page_target
            || self.entries.last().is_some_and(|e| e.0 == id)
        {
            return false;
        }
        (self.max_ts.max(points[points.len() - 1].ts) as i128)
            - (self.min_ts.min(points[0].ts) as i128)
            <= u32::MAX as i128
    }
    pub(in crate::storage) fn push(&mut self, id: SeriesId, points: &[SampleRef<'_>]) {
        debug_assert!(eligible(points));
        self.entries
            .push((id, self.points.len() as u32, points.len() as u8));
        self.points.extend(points.iter().map(|p| (p.ts, p.bits)));
        self.min_ts = self.min_ts.min(points[0].ts);
        self.max_ts = self.max_ts.max(points[points.len() - 1].ts);
        let extra = estimated_series_bytes(points);
        self.est_bytes = if self.entries.len() == 1 {
            HEADER_LEN + extra
        } else {
            self.est_bytes + extra
        };
    }
    #[inline]
    pub(in crate::storage) fn should_flush(&self, page_target: usize) -> bool {
        self.entries.len() >= MINI_MAX_SERIES || self.est_bytes >= page_target
    }
    pub(in crate::storage) fn finish(
        &mut self,
        out: &mut Vec<u8>,
        ids_out: &mut Vec<SeriesId>,
    ) -> Result<(u32, u32, i64, i64)> {
        ensure!(
            !self.entries.is_empty() && self.entries.len() <= MINI_MAX_SERIES,
            "invalid miniblock series count"
        );
        if !self.entries.is_sorted_by_key(|e| e.0) {
            self.entries.sort_unstable_by_key(|e| e.0);
        }
        ensure!(
            self.entries.windows(2).all(|w| w[0].0 < w[1].0),
            "duplicate series id in miniblock page"
        );
        let (n_series, page_min_ts, page_max_ts) = (self.entries.len(), self.min_ts, self.max_ts);
        ensure!(
            (page_max_ts as i128) - (page_min_ts as i128) <= u32::MAX as i128,
            "miniblock timestamp span overflow"
        );
        let (first_id, last_id) = (self.entries[0].0, self.entries[n_series - 1].0);
        ids_out.clear();
        ids_out.extend(self.entries.iter().map(|e| e.0));
        self.step_counts.clear();
        for &(_, s, len) in &self.entries {
            if len >= 2 {
                let delta =
                    (self.points[s as usize + 1].0 as i128) - (self.points[s as usize].0 as i128);
                if (1..=u32::MAX as i128).contains(&delta) {
                    *self.step_counts.entry(delta as u32).or_insert(0) += 1;
                }
            }
        }
        let step_hint = self
            .step_counts
            .iter()
            .max_by_key(|&(s, c)| (*c, std::cmp::Reverse(*s)))
            .map_or(0, |(&s, _)| s);
        let n_blocks = n_series.div_ceil(BLOCK_SIZE);
        self.counts.clear();
        self.metas.clear();
        self.first_ts_rel.clear();
        self.ts_delta_prefix.clear();
        self.val_prefix.clear();
        self.ts_deltas.clear();
        self.values.clear();
        for (i, &(_, start, len)) in self.entries.iter().enumerate() {
            if i % BLOCK_SIZE == 0 {
                self.ts_delta_prefix.push(self.ts_deltas.len() as u32);
                self.val_prefix.push(self.values.len() as u32);
            }
            let pts = &self.points[start as usize..start as usize + len as usize];
            let count = pts.len();
            ensure!(
                (1..=MINI_MAX_POINTS).contains(&count)
                    && pts[0].0 >= page_min_ts
                    && pts[count - 1].0 <= page_max_ts
                    && pts.windows(2).all(|w| w[1].0 > w[0].0),
                "invalid miniblock series timestamps"
            );
            self.first_ts_rel
                .push(((pts[0].0 as i128) - (page_min_ts as i128)) as u32);
            let mut meta = 0u8;
            if count > 1 {
                let step0_i128 = (pts[1].0 as i128) - (pts[0].0 as i128);
                let step0 = step0_i128 as u32;
                let regular = pts
                    .windows(2)
                    .all(|w| (w[1].0 as i128) - (w[0].0 as i128) == step0_i128);
                if regular && step0 == step_hint && step_hint > 0 {
                    meta |= MINI_STEP_HINT;
                } else if regular && step0 > 0 {
                    meta |= MINI_CUSTOM_STEP;
                    self.ts_deltas.push(step0);
                } else {
                    self.ts_deltas.extend(
                        pts.windows(2)
                            .map(|w| ((w[1].0 as i128) - (w[0].0 as i128)) as u32),
                    );
                }
            }
            let base = pts[0].1;
            self.values.push(base);
            if count == 1 || pts[1..].iter().all(|p| p.1 == base) {
                meta |= MINI_CONST_VAL;
            } else {
                let mut prev = base;
                for &(_, bits) in &pts[1..] {
                    self.values.push(bits ^ prev);
                    prev = bits;
                }
            }
            self.counts.push((count - 1) as u8);
            self.metas.push(meta);
        }
        let (n_ts, n_val) = (self.ts_deltas.len(), self.values.len());
        let total = HEADER_LEN + n_series * SERIES_OVERHEAD + n_blocks * 8 + n_ts * 4 + n_val * 8;
        out.clear();
        out.reserve(total);
        for w in [
            MINI_MAGIC,
            n_series as u32,
            n_ts as u32,
            n_val as u32,
            step_hint,
        ] {
            out.extend_from_slice(&w.to_le_bytes());
        }
        out.extend_from_slice(&page_min_ts.to_le_bytes());
        self.entries
            .iter()
            .for_each(|e| out.extend_from_slice(&e.0.to_le_bytes()));
        out.extend_from_slice(&self.counts);
        out.extend_from_slice(&self.metas);
        push_transposed_u32(out, &self.first_ts_rel);
        self.ts_delta_prefix
            .iter()
            .chain(&self.val_prefix)
            .for_each(|p| out.extend_from_slice(&p.to_le_bytes()));
        push_transposed_u32(out, &self.ts_deltas);
        push_transposed_u64(out, &self.values);
        debug_assert_eq!(out.len(), total);
        self.entries.clear();
        self.points.clear();
        (self.min_ts, self.max_ts, self.est_bytes) = (i64::MAX, i64::MIN, 0);
        Ok((first_id, last_id, page_min_ts, page_max_ts))
    }
}

/// Cached pre-validated MiniBlock header stored inside `CachedPage`.
/// Supports both v0.7.0 `MINI` (v1) and v0.8.0+ `MIN2` (v2) page layouts.
#[derive(Clone, Copy)]
pub(in crate::storage) struct MiniHeader {
    pub(in crate::storage) n_series: usize,
    n_ts_deltas: usize,
    n_values: usize,
    step_hint: u32,
    page_min_ts: i64,
    version: MiniVersion,
}

impl MiniHeader {
    pub(in crate::storage) fn parse(raw: &[u8]) -> Result<Self> {
        ensure!(raw.len() >= HEADER_LEN, "invalid miniblock header");
        let version = match le_u32(raw) {
            MINI_MAGIC => MiniVersion::V2,
            MINI_MAGIC_V1 => MiniVersion::V1,
            _ => bail!("invalid miniblock header"),
        };
        let (max_pts, overhead) = match version {
            MiniVersion::V1 => (MINI_V1_MAX_POINTS, SERIES_OVERHEAD_V1),
            MiniVersion::V2 => (MINI_MAX_POINTS, SERIES_OVERHEAD),
        };
        let (n_series, n_ts_deltas, n_values) = (
            le_u32(&raw[4..]) as usize,
            le_u32(&raw[8..]) as usize,
            le_u32(&raw[12..]) as usize,
        );
        let (step_hint, page_min_ts) = (le_u32(&raw[16..]), le_u64(&raw[20..]) as i64);
        ensure!(
            (1..=MINI_MAX_SERIES).contains(&n_series)
                && n_ts_deltas <= n_series.saturating_mul(max_pts - 1)
                && (n_series..=n_series.saturating_mul(max_pts)).contains(&n_values),
            "invalid miniblock counts"
        );
        let n_blocks = n_series.div_ceil(BLOCK_SIZE);
        let expected = HEADER_LEN
            .checked_add(
                n_series
                    .checked_mul(overhead)
                    .ok_or_else(|| anyhow::anyhow!("overflow"))?,
            )
            .and_then(|v| v.checked_add(n_blocks.checked_mul(8)?))
            .and_then(|v| v.checked_add(n_ts_deltas.checked_mul(4)?))
            .and_then(|v| v.checked_add(n_values.checked_mul(8)?))
            .ok_or_else(|| anyhow::anyhow!("miniblock size overflow"))?;
        ensure!(raw.len() == expected, "miniblock page length mismatch");

        // Validate strictly ascending unique series IDs (required for binary search).
        let ids_start = HEADER_LEN;
        let ids_end = ids_start + n_series * 4;
        let series_ids = &raw[ids_start..ids_end];
        let mut prev_id = le_u32(series_ids);
        for i in 1..n_series {
            let id = le_u32(&series_ids[i * 4..]);
            ensure!(id > prev_id, "unsorted or duplicate miniblock series ids");
            prev_id = id;
        }

        // Validate metadata, exact block prefix sums, exact stream lengths, and timestamp bounds.
        let after_meta = match version {
            MiniVersion::V1 => ids_end + n_series,
            MiniVersion::V2 => ids_end + n_series * 2,
        };
        let p_ts_pfx = after_meta + n_series * 4;
        let p_val_pfx = p_ts_pfx + n_blocks * 4;
        let p_ts_deltas = p_val_pfx + n_blocks * 4;
        let p_vals = p_ts_deltas + n_ts_deltas * 4;
        let first_ts_planes = &raw[after_meta..p_ts_pfx];
        let ts_delta_prefix = &raw[p_ts_pfx..p_val_pfx];
        let val_prefix = &raw[p_val_pfx..p_ts_deltas];
        let ts_delta_planes = &raw[p_ts_deltas..p_vals];

        let (mut ts_sum, mut val_sum) = (0usize, 0usize);
        let check_entry = |i: usize,
                           count_m1: u8,
                           meta: u8,
                           ts_sum: &mut usize,
                           val_sum: &mut usize|
         -> Result<()> {
            if i.is_multiple_of(BLOCK_SIZE) {
                let b = i / BLOCK_SIZE;
                ensure!(
                    le_u32(&ts_delta_prefix[b * 4..]) as usize == *ts_sum
                        && le_u32(&val_prefix[b * 4..]) as usize == *val_sum,
                    "corrupt miniblock block prefix sum"
                );
            }
            let td = ts_delta_count(count_m1, meta);
            let vc = val_count(count_m1, meta);
            let next_ts = ts_sum
                .checked_add(td)
                .filter(|&v| v <= n_ts_deltas)
                .ok_or_else(|| anyhow::anyhow!("miniblock stream offset out of bounds"))?;
            let next_val = val_sum
                .checked_add(vc)
                .filter(|&v| v <= n_values)
                .ok_or_else(|| anyhow::anyhow!("miniblock stream offset out of bounds"))?;

            let mut cur =
                page_min_ts as i128 + read_u32_plane(first_ts_planes, n_series, i) as i128;
            ensure!(cur <= i64::MAX as i128, "miniblock timestamp overflow");
            let count = count_m1 as usize + 1;
            if count > 1 {
                if meta & MINI_STEP_HINT != 0 {
                    cur += (count - 1) as i128 * step_hint as i128;
                    ensure!(cur <= i64::MAX as i128, "miniblock timestamp overflow");
                } else if meta & MINI_CUSTOM_STEP != 0 {
                    let step = read_u32_plane(ts_delta_planes, n_ts_deltas, *ts_sum);
                    ensure!(step > 0, "invalid miniblock timestamp delta");
                    cur += (count - 1) as i128 * step as i128;
                    ensure!(cur <= i64::MAX as i128, "miniblock timestamp overflow");
                } else if count > UNTRANSPOSE_MIN {
                    let mut deltas = [0u32; MINI_MAX_POINTS];
                    let deltas = &mut deltas[..count - 1];
                    gather_u32_plane(ts_delta_planes, n_ts_deltas, *ts_sum, deltas)?;
                    for &d in deltas.iter() {
                        advance_ts(&mut cur, d)?;
                    }
                } else {
                    for k in 0..count - 1 {
                        let d = read_u32_plane(ts_delta_planes, n_ts_deltas, *ts_sum + k);
                        advance_ts(&mut cur, d)?;
                    }
                }
            }
            *ts_sum = next_ts;
            *val_sum = next_val;
            Ok(())
        };

        match version {
            MiniVersion::V1 => {
                let metas = &raw[ids_end..after_meta];
                for (i, &raw_meta) in metas.iter().enumerate() {
                    ensure!(
                        validate_v1_meta(raw_meta, step_hint),
                        "corrupt miniblock series metadata"
                    );
                    let (count_m1, meta) = unpack_v1_meta(raw_meta);
                    check_entry(i, count_m1, meta, &mut ts_sum, &mut val_sum)?;
                }
            }
            MiniVersion::V2 => {
                let counts = &raw[ids_end..ids_end + n_series];
                let metas = &raw[ids_end + n_series..after_meta];
                for (i, (&count_m1, &meta)) in counts.iter().zip(metas).enumerate() {
                    ensure!(
                        validate_meta(count_m1, meta, step_hint),
                        "corrupt miniblock series metadata"
                    );
                    check_entry(i, count_m1, meta, &mut ts_sum, &mut val_sum)?;
                }
            }
        }
        ensure!(
            ts_sum == n_ts_deltas && val_sum == n_values,
            "miniblock stream length mismatch"
        );
        Ok(Self {
            n_series,
            n_ts_deltas,
            n_values,
            step_hint,
            page_min_ts,
            version,
        })
    }
    #[cfg(test)]
    #[inline]
    pub(in crate::storage) fn version(&self) -> MiniVersion {
        self.version
    }
}

/// Incremental O(1) cursor for scanning ascending `col_idx` entries in a MiniBlock page.
#[derive(Default, Clone, Copy)]
pub(in crate::storage) struct MiniCursor {
    next_idx: usize,
    ts_off: usize,
    val_off: usize,
}

#[derive(Clone, Copy)]
pub(in crate::storage) struct MiniPageView<'a> {
    h: MiniHeader,
    series_ids: &'a [u8],
    counts: &'a [u8],
    metas: &'a [u8],
    first_ts_planes: &'a [u8],
    ts_delta_prefix: &'a [u8],
    val_prefix: &'a [u8],
    ts_delta_planes: &'a [u8],
    val_planes: &'a [u8],
}

impl<'a> MiniPageView<'a> {
    pub(in crate::storage) fn parse(raw: &'a [u8]) -> Result<Self> {
        Ok(Self::from_header(raw, MiniHeader::parse(raw)?))
    }
    #[inline]
    pub(in crate::storage) fn from_header(raw: &'a [u8], h: MiniHeader) -> Self {
        let nb = h.n_series.div_ceil(BLOCK_SIZE);
        let p0 = HEADER_LEN;
        let p1 = p0 + h.n_series * 4;
        let (counts, metas, after_meta) = match h.version {
            MiniVersion::V1 => {
                let p2 = p1 + h.n_series;
                (&[][..], &raw[p1..p2], p2)
            }
            MiniVersion::V2 => {
                let p2 = p1 + h.n_series;
                let p3 = p2 + h.n_series;
                (&raw[p1..p2], &raw[p2..p3], p3)
            }
        };
        let p_ts_pfx = after_meta + h.n_series * 4;
        let p_val_pfx = p_ts_pfx + nb * 4;
        let p_ts_deltas = p_val_pfx + nb * 4;
        let p_vals = p_ts_deltas + h.n_ts_deltas * 4;
        Self {
            h,
            series_ids: &raw[p0..p1],
            counts,
            metas,
            first_ts_planes: &raw[after_meta..p_ts_pfx],
            ts_delta_prefix: &raw[p_ts_pfx..p_val_pfx],
            val_prefix: &raw[p_val_pfx..p_ts_deltas],
            ts_delta_planes: &raw[p_ts_deltas..p_vals],
            val_planes: &raw[p_vals..p_vals + h.n_values * 8],
        }
    }
    #[inline]
    fn entry_meta(&self, idx: usize) -> (u8, u8) {
        match self.h.version {
            MiniVersion::V1 => unpack_v1_meta(self.metas[idx]),
            MiniVersion::V2 => (self.counts[idx], self.metas[idx]),
        }
    }
    #[inline]
    pub(in crate::storage) fn id(&self, idx: usize) -> SeriesId {
        le_u32(&self.series_ids[idx * 4..])
    }
    #[inline]
    fn read_u32_plane(p: &[u8], s: usize, i: usize) -> u32 {
        read_u32_plane(p, s, i)
    }
    #[inline]
    fn read_u64_plane(p: &[u8], s: usize, i: usize) -> u64 {
        read_u64_plane(p, s, i)
    }
    #[inline]
    fn check_meta(&self, count_m1: u8, meta: u8) -> Result<()> {
        let max_pts = match self.h.version {
            MiniVersion::V1 => MINI_V1_MAX_POINTS,
            MiniVersion::V2 => MINI_MAX_POINTS,
        };
        ensure!(
            (count_m1 as usize) < max_pts && validate_meta(count_m1, meta, self.h.step_hint),
            "corrupt miniblock series metadata"
        );
        Ok(())
    }
    #[inline]
    fn offsets_with_cursor(
        &self,
        idx: usize,
        cur: Option<&mut MiniCursor>,
    ) -> Result<(usize, usize)> {
        ensure!(
            idx < self.h.n_series,
            "miniblock series index out of bounds"
        );
        let block = idx / BLOCK_SIZE;
        let bstart = block * BLOCK_SIZE;
        let (start, mut ts_off, mut val_off) = match cur.as_deref() {
            Some(c) if (bstart..=idx).contains(&c.next_idx) => (c.next_idx, c.ts_off, c.val_off),
            _ => (
                bstart,
                le_u32(&self.ts_delta_prefix[block * 4..]) as usize,
                le_u32(&self.val_prefix[block * 4..]) as usize,
            ),
        };
        for j in start..idx {
            let (c, m) = self.entry_meta(j);
            self.check_meta(c, m)?;
            ts_off = ts_off.saturating_add(ts_delta_count(c, m));
            val_off = val_off.saturating_add(val_count(c, m));
        }
        let (count_m1, meta) = self.entry_meta(idx);
        self.check_meta(count_m1, meta)?;
        let (td, vc) = (ts_delta_count(count_m1, meta), val_count(count_m1, meta));
        let (next_ts, next_val) = match (ts_off.checked_add(td), val_off.checked_add(vc)) {
            (Some(nt), Some(nv)) if nt <= self.h.n_ts_deltas && nv <= self.h.n_values => (nt, nv),
            _ => bail!("miniblock stream offset out of bounds"),
        };
        if let Some(c) = cur {
            *c = MiniCursor {
                next_idx: idx + 1,
                ts_off: next_ts,
                val_off: next_val,
            };
        }
        Ok((ts_off, val_off))
    }
    #[inline]
    fn decode_times(
        &self,
        idx: usize,
        count_m1: u8,
        meta: u8,
        ts_off: usize,
        times: &mut [i64; MINI_MAX_POINTS],
    ) -> Result<usize> {
        let count = count_m1 as usize + 1;
        ensure!(count <= MINI_MAX_POINTS, "corrupt miniblock point count");
        let mut cur = self.h.page_min_ts as i128
            + Self::read_u32_plane(self.first_ts_planes, self.h.n_series, idx) as i128;
        ensure!(cur <= i64::MAX as i128, "miniblock timestamp overflow");
        times[0] = cur as i64;
        if count == 1 {
            return Ok(count);
        }
        let slots = &mut times[1..count];
        if meta & (MINI_STEP_HINT | MINI_CUSTOM_STEP) != 0 {
            let step = if meta & MINI_STEP_HINT != 0 {
                self.h.step_hint
            } else {
                Self::read_u32_plane(self.ts_delta_planes, self.h.n_ts_deltas, ts_off)
            };
            for slot in slots {
                *slot = advance_ts(&mut cur, step)?;
            }
        } else if slots.len() >= UNTRANSPOSE_MIN {
            let mut deltas = [0u32; MINI_MAX_POINTS];
            let deltas = &mut deltas[..slots.len()];
            gather_u32_plane(self.ts_delta_planes, self.h.n_ts_deltas, ts_off, deltas)?;
            for (slot, &d) in slots.iter_mut().zip(deltas.iter()) {
                *slot = advance_ts(&mut cur, d)?;
            }
        } else {
            for (k, slot) in slots.iter_mut().enumerate() {
                let d = Self::read_u32_plane(self.ts_delta_planes, self.h.n_ts_deltas, ts_off + k);
                *slot = advance_ts(&mut cur, d)?;
            }
        }
        Ok(count)
    }
    pub(in crate::storage) fn has_point_in(&self, idx: usize, lo: i64, hi: i64) -> Result<bool> {
        if lo > hi {
            return Ok(false);
        }
        ensure!(
            idx < self.h.n_series,
            "miniblock series index out of bounds"
        );
        let (count_m1, meta) = self.entry_meta(idx);
        let ts_off = if count_m1 == 0 || meta & MINI_STEP_HINT != 0 {
            self.check_meta(count_m1, meta)?;
            0
        } else {
            self.offsets_with_cursor(idx, None)?.0
        };
        let mut times = [0i64; MINI_MAX_POINTS];
        let count = self.decode_times(idx, count_m1, meta, ts_off, &mut times)?;
        Ok(times[..count].iter().any(|&t| t >= lo && t <= hi))
    }
    /// Fast point-probe for sorted target timestamps on a MiniBlock series.
    /// Avoids reading `val_planes` completely whenever no target timestamp matches.
    pub(in crate::storage) fn probe_ts_sorted(
        &self,
        idx: usize,
        cur: Option<&mut MiniCursor>,
        targets: &[i64],
        out: &mut Vec<Point>,
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }
        ensure!(
            idx < self.h.n_series,
            "miniblock series index out of bounds"
        );
        let first_i128 = self.h.page_min_ts as i128
            + Self::read_u32_plane(self.first_ts_planes, self.h.n_series, idx) as i128;
        ensure!(
            first_i128 <= i64::MAX as i128,
            "miniblock timestamp overflow"
        );
        let first = first_i128 as i64;
        let (t_min, t_max) = (targets[0], *targets.last().unwrap());
        if first > t_max {
            return Ok(());
        }
        let (count_m1, meta) = self.entry_meta(idx);
        let count = count_m1 as usize + 1;
        if count == 1 {
            if targets.binary_search(&first).is_err() {
                return Ok(());
            }
            let (_, val_off) = self.offsets_with_cursor(idx, cur)?;
            let bits = Self::read_u64_plane(self.val_planes, self.h.n_values, val_off);
            out.push(Point {
                ts: first,
                bits,
                detail: Box::default(),
            });
            return Ok(());
        }
        let mut hits: SmallVec<[(usize, i64); 4]> = SmallVec::new();
        let val_off = if meta & MINI_STEP_HINT != 0 {
            self.check_meta(count_m1, meta)?;
            let step = self.h.step_hint as u64;
            for &t in targets {
                if t < first {
                    continue;
                }
                let diff = t.wrapping_sub(first) as u64;
                if diff.is_multiple_of(step) {
                    let k = (diff / step) as usize;
                    if k < count {
                        hits.push((k, t));
                    }
                }
            }
            if hits.is_empty() {
                return Ok(());
            }
            self.offsets_with_cursor(idx, cur)?.1
        } else {
            let (ts_off, val_off) = self.offsets_with_cursor(idx, cur)?;
            if meta & MINI_CUSTOM_STEP != 0 {
                let step = Self::read_u32_plane(self.ts_delta_planes, self.h.n_ts_deltas, ts_off);
                ensure!(step > 0, "invalid miniblock timestamp delta");
                let step = step as u64;
                for &t in targets {
                    if t < first {
                        continue;
                    }
                    let diff = t.wrapping_sub(first) as u64;
                    if diff.is_multiple_of(step) {
                        let k = (diff / step) as usize;
                        if k < count {
                            hits.push((k, t));
                        }
                    }
                }
            } else {
                let mut times = [0i64; MINI_MAX_POINTS];
                let c = self.decode_times(idx, count_m1, meta, ts_off, &mut times)?;
                if times[c - 1] < t_min {
                    return Ok(());
                }
                let (mut bi, mut ti) = (0usize, targets.partition_point(|&t| t < times[0]));
                while bi < c && ti < targets.len() {
                    match times[bi].cmp(&targets[ti]) {
                        std::cmp::Ordering::Less => bi += 1,
                        std::cmp::Ordering::Greater => ti += 1,
                        std::cmp::Ordering::Equal => {
                            hits.push((bi, times[bi]));
                            bi += 1;
                            ti += 1;
                        }
                    }
                }
            }
            if hits.is_empty() {
                return Ok(());
            }
            val_off
        };
        let is_const = meta & MINI_CONST_VAL != 0;
        let base_bits = Self::read_u64_plane(self.val_planes, self.h.n_values, val_off);
        if is_const {
            for &(_, ts) in &hits {
                out.push(Point {
                    ts,
                    bits: base_bits,
                    detail: Box::default(),
                });
            }
            return Ok(());
        }
        let max_k = hits.last().unwrap().0;
        let mut hi = 0usize;
        if max_k + 1 >= UNTRANSPOSE_MIN {
            let mut vals = [0u64; MINI_MAX_POINTS];
            let vals = &mut vals[..=max_k];
            gather_u64_plane(self.val_planes, self.h.n_values, val_off, vals)?;
            let mut bits = 0u64;
            for v in vals.iter_mut() {
                bits ^= *v;
                *v = bits;
            }
            for (k, &bits) in vals.iter().enumerate() {
                if hits[hi].0 == k {
                    out.push(Point {
                        ts: hits[hi].1,
                        bits,
                        detail: Box::default(),
                    });
                    hi += 1;
                    if hi == hits.len() {
                        break;
                    }
                }
            }
            return Ok(());
        }
        let mut bits = base_bits;
        for k in 0..=max_k {
            if k > 0 {
                bits ^= Self::read_u64_plane(self.val_planes, self.h.n_values, val_off + k);
            }
            if hits[hi].0 == k {
                out.push(Point {
                    ts: hits[hi].1,
                    bits,
                    detail: Box::default(),
                });
                hi += 1;
                if hi == hits.len() {
                    break;
                }
            }
        }
        Ok(())
    }
    pub(in crate::storage) fn decode_series_cursor<T: Value>(
        &self,
        idx: usize,
        cur: Option<&mut MiniCursor>,
        lo: i64,
        hi: i64,
        out: &mut Vec<T>,
        last_only: bool,
    ) -> Result<()> {
        if lo > hi {
            return Ok(());
        }
        let (ts_off, val_off) = self.offsets_with_cursor(idx, cur)?;
        let (count_m1, meta) = self.entry_meta(idx);
        let mut times = [0i64; MINI_MAX_POINTS];
        let count = self.decode_times(idx, count_m1, meta, ts_off, &mut times)?;
        if times[0] > hi || times[count - 1] < lo {
            return Ok(());
        }
        let is_const = meta & MINI_CONST_VAL != 0;
        let start_out = out.len();
        if !is_const && count >= UNTRANSPOSE_MIN {
            let mut xors = [0u64; MINI_MAX_POINTS];
            let xors = &mut xors[..count];
            gather_u64_plane(self.val_planes, self.h.n_values, val_off, xors)?;
            let mut bits = 0u64;
            for (&t, &x) in times[..count].iter().zip(xors.iter()) {
                bits ^= x;
                if t >= lo && t <= hi {
                    if last_only {
                        out.truncate(start_out);
                    }
                    out.push(T::pair(t, bits));
                }
            }
            return Ok(());
        }
        let mut bits = Self::read_u64_plane(self.val_planes, self.h.n_values, val_off);
        for (k, &t) in times[..count].iter().enumerate() {
            if k > 0 && !is_const {
                bits ^= Self::read_u64_plane(self.val_planes, self.h.n_values, val_off + k);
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
    pub(in crate::storage) fn decode_all_pairs_cursor(
        &self,
        idx: usize,
        cur: &mut MiniCursor,
        out: &mut Vec<[u64; 2]>,
    ) -> Result<()> {
        out.clear();
        self.decode_series_cursor(idx, Some(cur), i64::MIN, i64::MAX, out, false)
    }
}

#[cfg(test)]
pub(in crate::storage) type V1PageMeta = (u32, u32, i64, i64);

/// Authentic v0.7.0 `"MINI"` page encoder (<= 16 points/series, 9B per-series overhead)
/// kept strictly under `#[cfg(test)]` to generate genuine v0.7.0 golden fixtures.
#[cfg(test)]
pub(in crate::storage) fn encode_v1_page(
    series: &[(SeriesId, Vec<(i64, u64)>)],
) -> Result<(Vec<u8>, V1PageMeta)> {
    ensure!(!series.is_empty(), "empty v1 miniblock page");
    let mut entries: Vec<(SeriesId, &[(i64, u64)])> = series
        .iter()
        .map(|(id, pts)| (*id, pts.as_slice()))
        .collect();
    entries.sort_unstable_by_key(|e| e.0);
    ensure!(
        entries.windows(2).all(|w| w[0].0 < w[1].0),
        "duplicate series id in v1 miniblock page"
    );
    let mut page_min_ts = i64::MAX;
    let mut page_max_ts = i64::MIN;
    let mut step_counts: HashMap<u32, u32> = HashMap::new();
    for &(_, pts) in &entries {
        ensure!(
            !pts.is_empty()
                && pts.len() <= MINI_V1_MAX_POINTS
                && pts.windows(2).all(|w| w[1].0 > w[0].0),
            "v1 miniblock requires 1..=16 strictly ascending points"
        );
        page_min_ts = page_min_ts.min(pts[0].0);
        page_max_ts = page_max_ts.max(pts[pts.len() - 1].0);
        if pts.len() >= 2 {
            let delta = (pts[1].0 as i128) - (pts[0].0 as i128);
            if (1..=u32::MAX as i128).contains(&delta) {
                *step_counts.entry(delta as u32).or_insert(0) += 1;
            }
        }
    }
    ensure!(
        (page_max_ts as i128) - (page_min_ts as i128) <= u32::MAX as i128,
        "v1 miniblock timestamp span overflow"
    );
    let step_hint = step_counts
        .iter()
        .max_by_key(|&(s, c)| (*c, std::cmp::Reverse(*s)))
        .map_or(0, |(&s, _)| s);
    let n_series = entries.len();
    let n_blocks = n_series.div_ceil(BLOCK_SIZE);
    let mut metas = Vec::with_capacity(n_series);
    let mut first_ts_rel = Vec::with_capacity(n_series);
    let mut ts_delta_prefix = Vec::with_capacity(n_blocks);
    let mut val_prefix = Vec::with_capacity(n_blocks);
    let mut ts_deltas = Vec::new();
    let mut values = Vec::new();
    for (i, &(_, pts)) in entries.iter().enumerate() {
        if i % BLOCK_SIZE == 0 {
            ts_delta_prefix.push(ts_deltas.len() as u32);
            val_prefix.push(values.len() as u32);
        }
        let count = pts.len();
        first_ts_rel.push(((pts[0].0 as i128) - (page_min_ts as i128)) as u32);
        let mut meta = (count - 1) as u8;
        if count > 1 {
            let step0_i128 = (pts[1].0 as i128) - (pts[0].0 as i128);
            let step0 = step0_i128 as u32;
            let regular = pts
                .windows(2)
                .all(|w| (w[1].0 as i128) - (w[0].0 as i128) == step0_i128);
            if regular && step0 == step_hint && step_hint > 0 {
                meta |= MINI_V1_STEP_HINT;
            } else if regular && step0 > 0 {
                meta |= MINI_V1_CUSTOM_STEP;
                ts_deltas.push(step0);
            } else {
                ts_deltas.extend(
                    pts.windows(2)
                        .map(|w| ((w[1].0 as i128) - (w[0].0 as i128)) as u32),
                );
            }
        }
        let base = pts[0].1;
        values.push(base);
        if count == 1 || pts[1..].iter().all(|p| p.1 == base) {
            meta |= MINI_V1_CONST_VAL;
        } else {
            let mut prev = base;
            for &(_, bits) in &pts[1..] {
                values.push(bits ^ prev);
                prev = bits;
            }
        }
        metas.push(meta);
    }
    let (n_ts, n_val) = (ts_deltas.len(), values.len());
    let total = HEADER_LEN + n_series * SERIES_OVERHEAD_V1 + n_blocks * 8 + n_ts * 4 + n_val * 8;
    let mut out = Vec::with_capacity(total);
    for w in [
        MINI_MAGIC_V1,
        n_series as u32,
        n_ts as u32,
        n_val as u32,
        step_hint,
    ] {
        out.extend_from_slice(&w.to_le_bytes());
    }
    out.extend_from_slice(&page_min_ts.to_le_bytes());
    entries
        .iter()
        .for_each(|e| out.extend_from_slice(&e.0.to_le_bytes()));
    out.extend_from_slice(&metas);
    push_transposed_u32(&mut out, &first_ts_rel);
    ts_delta_prefix
        .iter()
        .chain(&val_prefix)
        .for_each(|p| out.extend_from_slice(&p.to_le_bytes()));
    push_transposed_u32(&mut out, &ts_deltas);
    push_transposed_u64(&mut out, &values);
    debug_assert_eq!(out.len(), total);
    Ok((
        out,
        (
            entries[0].0,
            entries[n_series - 1].0,
            page_min_ts,
            page_max_ts,
        ),
    ))
}

#[cfg(test)]
impl MiniPageView<'_> {
    #[inline]
    pub(in crate::storage) fn series_count(&self) -> usize {
        self.h.n_series
    }
    pub(in crate::storage) fn find_id(&self, target: SeriesId) -> Option<usize> {
        let (mut lo, mut hi) = (0usize, self.h.n_series);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.id(mid).cmp(&target) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }
    pub(in crate::storage) fn decode_series<T: Value>(
        &self,
        idx: usize,
        lo: i64,
        hi: i64,
        out: &mut Vec<T>,
        last_only: bool,
    ) -> Result<()> {
        self.decode_series_cursor(idx, None, lo, hi, out, last_only)
    }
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
            (
                30,
                vec![
                    (base_ts + 1_000, 100.0f64.to_bits()),
                    (base_ts + 16_000, 110.0f64.to_bits()),
                    (base_ts + 31_000, 125.0f64.to_bits()),
                ],
            ),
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
            assert!(eligible(&refs) && b.can_fit(*id, &refs, 128 * 1024));
            b.push(*id, &refs);
        }
        let (mut raw, mut ids) = (Vec::new(), Vec::new());
        let (first, last, min_ts, max_ts) = b.finish(&mut raw, &mut ids).unwrap();
        assert_eq!(
            (first, last, min_ts, max_ts),
            (10, 500, base_ts, base_ts + 155_000)
        );
        assert_eq!(ids, vec![10, 25, 30, 77, 500]);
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
            let count = (i % 6) as usize + 1;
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
        let (mut raw, mut ids) = (Vec::new(), Vec::new());
        b.finish(&mut raw, &mut ids).unwrap();
        let packed = zstd::bulk::compress(&raw, 3).unwrap();
        let bps = packed.len() as f64 / total_samples as f64;
        assert!(bps < 3.5, "bps={bps:.2}");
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
        // Mismatched V1 magic on a V2 payload length and unknown magics are strictly rejected.
        let mut wrong_ver = raw.clone();
        wrong_ver[0..4].copy_from_slice(&MINI_MAGIC_V1.to_le_bytes());
        assert!(MiniPageView::parse(&wrong_ver).is_err());
        let mut bad_magic = raw.clone();
        bad_magic[0..4].copy_from_slice(&0x4D49_4E33u32.to_le_bytes()); // "MIN3"
        assert!(MiniPageView::parse(&bad_magic).is_err());

        // count_m1 >= MINI_MAX_POINTS (e.g. 64 => 65 points) is strictly rejected on parse.
        let mut bad_count = raw.clone();
        bad_count[HEADER_LEN + 4] = MINI_MAX_POINTS as u8;
        assert!(MiniPageView::parse(&bad_count).is_err());

        // Reserved/unknown meta flag bits are strictly rejected on parse.
        for bit in [0x08u8, 0x10, 0x20, 0x40, 0x80] {
            let mut bad_meta = raw.clone();
            bad_meta[HEADER_LEN + 5] |= bit;
            assert!(
                MiniPageView::parse(&bad_meta).is_err(),
                "reserved bit {bit:#x} must fail parse"
            );
        }
    }

    #[test]
    fn mini_v1_backward_compat_reads_all_shapes_and_rejects_corrupt_pages() {
        let base_ts = 1_700_000_000_000i64;
        let mut cases: Vec<(SeriesId, Vec<(i64, u64)>)> = vec![
            (5, vec![(base_ts, (-0.0f64).to_bits())]),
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
            (
                30,
                vec![
                    (base_ts + 1_000, 100.0f64.to_bits()),
                    (base_ts + 16_000, 110.0f64.to_bits()),
                    (base_ts + 31_000, 125.0f64.to_bits()),
                ],
            ),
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
        // Cross BLOCK_SIZE=64 boundary to exercise v1 ts_delta_prefix/val_prefix offsets.
        for s in 0..90u32 {
            let sid = 100 + s * 2;
            let count = (s as usize % 16) + 1;
            let pts: Vec<(i64, u64)> = (0..count as i64)
                .map(|k| {
                    let ts = if s % 3 == 0 {
                        base_ts + k * 30_000
                    } else if s % 3 == 1 {
                        base_ts + k * 12_500
                    } else {
                        base_ts + k * 7_000 + k * k * 5
                    };
                    let bits = if s % 4 == 0 {
                        (s as f64 + 0.5).to_bits()
                    } else {
                        ((s as f64) * 1.5 + (k as f64) * 0.25).to_bits()
                    };
                    (ts, bits)
                })
                .collect();
            cases.push((sid, pts));
        }

        let (raw, meta) = encode_v1_page(&cases).unwrap();
        assert_eq!(le_u32(&raw), MINI_MAGIC_V1);
        assert_eq!(meta.0, 5);
        assert_eq!(meta.1, 100 + 89 * 2);

        let hdr = MiniHeader::parse(&raw).unwrap();
        assert_eq!(hdr.version(), MiniVersion::V1);
        assert_eq!(hdr.n_series, cases.len());
        let view = MiniPageView::from_header(&raw, hdr);
        let mut cur = MiniCursor::default();
        let mut pairs = Vec::new();
        for (i, (id, pts)) in cases.iter().enumerate() {
            assert_eq!(view.id(i), *id);
            assert_eq!(view.find_id(*id), Some(i));
            view.decode_all_pairs_cursor(i, &mut cur, &mut pairs)
                .unwrap();
            let want: Vec<[u64; 2]> = pts.iter().map(|&(t, b)| [t as u64, b]).collect();
            assert_eq!(pairs, want, "v1 full decode mismatch for id={id}");
            for (lo, hi) in [
                (base_ts, base_ts + 40_000),
                (base_ts + 60_000, base_ts + 160_000),
                (base_ts - 10, base_ts - 1),
            ] {
                let want_sub: Vec<[u64; 2]> = want
                    .iter()
                    .copied()
                    .filter(|&[t, _]| (t as i64) >= lo && (t as i64) <= hi)
                    .collect();
                assert_eq!(view.has_point_in(i, lo, hi).unwrap(), !want_sub.is_empty());
                let mut got_sub = Vec::<[u64; 2]>::new();
                view.decode_series(i, lo, hi, &mut got_sub, false).unwrap();
                assert_eq!(got_sub, want_sub);
            }
        }

        // Truncated v1 page and reserved bit 0x80 must be rejected.
        for len in 0..raw.len().min(64) {
            assert!(MiniHeader::parse(&raw[..len]).is_err());
        }
        assert!(MiniHeader::parse(&raw[..raw.len() - 1]).is_err());
        let mut bad_reserved = raw.clone();
        bad_reserved[HEADER_LEN + cases.len() * 4] |= MINI_V1_RESERVED;
        assert!(MiniHeader::parse(&bad_reserved).is_err());
        // Mutually exclusive STEP_HINT | CUSTOM_STEP must be rejected.
        let mut bad_combo = raw.clone();
        bad_combo[HEADER_LEN + cases.len() * 4 + 1] |= MINI_V1_STEP_HINT | MINI_V1_CUSTOM_STEP;
        assert!(MiniHeader::parse(&bad_combo).is_err());
    }

    #[test]
    fn min2_expanded_1_to_64_roundtrip_and_byte_budget_gate() {
        let base_ts = 1_700_000_000_000i64;
        // 1. Byte-budget eligibility checks even when n <= 64.
        let const_64: Vec<_> = (0..64i64)
            .map(|k| SampleRef::float(base_ts + k * 15_000, 7.5))
            .collect();
        assert_eq!(estimated_series_bytes(&const_64), 18);
        assert!(eligible(&const_64));

        let irreg_const_64: Vec<_> = (0..64i64)
            .map(|k| SampleRef::float(base_ts + k * 10_000 + k * k * 7, 9.0))
            .collect();
        assert_eq!(estimated_series_bytes(&irreg_const_64), 10 + 63 * 4 + 8);
        assert!(eligible(&irreg_const_64));

        let reg_vary_62: Vec<_> = (0..62i64)
            .map(|k| SampleRef::float(base_ts + k * 15_000, k as f64 * 1.5))
            .collect();
        assert_eq!(estimated_series_bytes(&reg_vary_62), 10 + 62 * 8);
        assert!(eligible(&reg_vary_62));

        // 63 varying points with regular ts => 10 + 63 * 8 = 514 > 512 => rejected!
        let reg_vary_63: Vec<_> = (0..63i64)
            .map(|k| SampleRef::float(base_ts + k * 15_000, k as f64 * 1.5))
            .collect();
        assert_eq!(estimated_series_bytes(&reg_vary_63), 514);
        assert!(!eligible(&reg_vary_63));

        // 43 varying points with irregular ts => 10 + 42 * 4 + 43 * 8 = 522 > 512 => rejected!
        let irreg_vary_43: Vec<_> = (0..43i64)
            .map(|k| SampleRef::float(base_ts + k * 10_000 + k * k * 3, k as f64 * 2.25))
            .collect();
        assert_eq!(estimated_series_bytes(&irreg_vary_43), 522);
        assert!(!eligible(&irreg_vary_43));

        // 65 constant points => > MINI_MAX_POINTS => rejected!
        let const_65: Vec<_> = (0..65i64)
            .map(|k| SampleRef::float(base_ts + k * 15_000, 1.0))
            .collect();
        assert!(!eligible(&const_65));

        // 2. Round-trip 1..=64 points (constant regular, constant irregular, regular varying,
        //    custom-step varying, irregular varying up to budget) + cursor scan + bit-parity.
        let mut b = MiniPageBuilder::new();
        let mut cases: Vec<(u32, Vec<(i64, u64)>)> = Vec::new();
        for n in 1..=64usize {
            let sid = n as u32 * 10;
            let pts: Vec<_> = (0..n as i64)
                .map(|k| (base_ts + k * 15_000, (n as f64).to_bits()))
                .collect();
            cases.push((sid, pts));
        }
        cases.push((
            1000,
            irreg_const_64.iter().map(|p| (p.ts, p.bits)).collect(),
        ));
        cases.push((1001, reg_vary_62.iter().map(|p| (p.ts, p.bits)).collect()));
        cases.push((
            1002,
            (0..42i64)
                .map(|k| {
                    (
                        base_ts + k * 10_000 + k * k * 13,
                        ((k as f64) * 3.125 - 4.0).to_bits(),
                    )
                })
                .collect(),
        ));
        cases.push((
            1003,
            (0..62i64)
                .map(|k| (base_ts + k * 7_500, ((k as f64) * -0.5).to_bits()))
                .collect(),
        ));

        for (id, pts) in &cases {
            let refs: Vec<_> = pts
                .iter()
                .map(|&(ts, bits)| SampleRef {
                    ts,
                    bits,
                    detail: &[],
                })
                .collect();
            assert!(
                eligible(&refs),
                "id={id} len={} should be eligible",
                pts.len()
            );
            b.push(*id, &refs);
        }
        let (mut raw, mut ids) = (Vec::new(), Vec::new());
        b.finish(&mut raw, &mut ids).unwrap();
        assert_eq!(le_u32(&raw), MINI_MAGIC);
        let view = MiniPageView::parse(&raw).unwrap();
        assert_eq!(view.series_count(), cases.len());
        let mut cur = MiniCursor::default();
        let mut got = Vec::new();
        for (i, (id, pts)) in cases.iter().enumerate() {
            assert_eq!(view.id(i), *id);
            view.decode_all_pairs_cursor(i, &mut cur, &mut got).unwrap();
            let want: Vec<[u64; 2]> = pts.iter().map(|&(t, b)| [t as u64, b]).collect();
            assert_eq!(got, want, "mismatch for id={id} len={}", pts.len());
        }
    }

    #[test]
    fn miniblock_rejects_unsorted_ids_bad_prefixes_zero_deltas_and_ts_overflow_v1_and_v2() {
        let base_ts = 1_700_000_000_000i64;
        // Build a valid >BLOCK_SIZE (70 series) page for BOTH v1 and v2 to test prefix tables & IDs.
        let cases_v1: Vec<(SeriesId, Vec<(i64, u64)>)> = (0..70u32)
            .map(|s| {
                let pts = if s % 3 == 0 {
                    vec![
                        (base_ts, 1.0f64.to_bits()),
                        (base_ts + 1000, 2.0f64.to_bits()),
                    ]
                } else if s % 3 == 1 {
                    vec![
                        (base_ts, 3.0f64.to_bits()),
                        (base_ts + 2500, 3.0f64.to_bits()),
                        (base_ts + 5000, 3.0f64.to_bits()),
                    ]
                } else {
                    vec![
                        (base_ts, 4.0f64.to_bits()),
                        (base_ts + 1200, 5.0f64.to_bits()),
                        (base_ts + 3100, 6.0f64.to_bits()),
                    ]
                };
                (s * 2 + 10, pts)
            })
            .collect();
        let (v1_raw, _) = encode_v1_page(&cases_v1).unwrap();
        let mut b = MiniPageBuilder::new();
        for (id, pts) in &cases_v1 {
            let refs: Vec<_> = pts
                .iter()
                .map(|&(ts, bits)| SampleRef {
                    ts,
                    bits,
                    detail: &[],
                })
                .collect();
            b.push(*id, &refs);
        }
        let mut v2_raw = Vec::new();
        b.finish(&mut v2_raw, &mut Vec::new()).unwrap();

        for (label, raw, overhead_after_ids) in [
            ("v1", &v1_raw, cases_v1.len()),
            ("v2", &v2_raw, cases_v1.len() * 2),
        ] {
            let n = cases_v1.len();
            let nb = n.div_ceil(BLOCK_SIZE);
            let p_ids = HEADER_LEN;
            let p_ts_pfx = p_ids + n * 4 + overhead_after_ids + n * 4;
            let p_val_pfx = p_ts_pfx + nb * 4;
            let p_ts_deltas = p_val_pfx + nb * 4;

            // 1. Unsorted series IDs (swap series 0 and series 1).
            let mut unsorted = raw.clone();
            let id0 = unsorted[p_ids..p_ids + 4].to_vec();
            let id1 = unsorted[p_ids + 4..p_ids + 8].to_vec();
            unsorted[p_ids..p_ids + 4].copy_from_slice(&id1);
            unsorted[p_ids + 4..p_ids + 8].copy_from_slice(&id0);
            assert!(
                MiniHeader::parse(&unsorted).is_err(),
                "{label}: unsorted series_ids must fail"
            );

            // 2. Duplicate series IDs.
            let mut dup = raw.clone();
            dup[p_ids + 4..p_ids + 8].copy_from_slice(&id0);
            assert!(
                MiniHeader::parse(&dup).is_err(),
                "{label}: duplicate series_ids must fail"
            );

            // 3. Non-zero ts_delta_prefix[0] (would silently desync MiniCursor::default()!).
            let mut bad_pfx0 = raw.clone();
            bad_pfx0[p_ts_pfx..p_ts_pfx + 4].copy_from_slice(&1u32.to_le_bytes());
            assert!(
                MiniHeader::parse(&bad_pfx0).is_err(),
                "{label}: nonzero ts_delta_prefix[0] must fail"
            );

            // 4. Non-zero val_prefix[0].
            let mut bad_vpfx0 = raw.clone();
            bad_vpfx0[p_val_pfx..p_val_pfx + 4].copy_from_slice(&1u32.to_le_bytes());
            assert!(
                MiniHeader::parse(&bad_vpfx0).is_err(),
                "{label}: nonzero val_prefix[0] must fail"
            );

            // 5. Corrupt block-1 ts_delta_prefix and val_prefix (non-monotonic / mismatched sum).
            let mut bad_pfx1 = raw.clone();
            bad_pfx1[p_ts_pfx + 4..p_ts_pfx + 8].copy_from_slice(&0u32.to_le_bytes());
            assert!(
                MiniHeader::parse(&bad_pfx1).is_err(),
                "{label}: inconsistent ts_delta_prefix[1] must fail"
            );
            let mut bad_vpfx1 = raw.clone();
            bad_vpfx1[p_val_pfx + 4..p_val_pfx + 8].copy_from_slice(&999_999u32.to_le_bytes());
            assert!(
                MiniHeader::parse(&bad_vpfx1).is_err(),
                "{label}: out-of-bounds val_prefix[1] must fail"
            );

            // 6. Zero timestamp delta in ts_delta_planes.
            let n_ts = le_u32(&raw[8..]) as usize;
            assert!(n_ts > 0);
            let mut zero_delta = raw.clone();
            for byte_plane in 0..4 {
                zero_delta[p_ts_deltas + byte_plane * n_ts] = 0;
            }
            assert!(
                MiniHeader::parse(&zero_delta).is_err(),
                "{label}: zero timestamp delta must fail"
            );

            // 7. i64::MAX timestamp overflow via page_min_ts + step_hint multiplication (point 0 & 1 fit, point 2 overflows!).
            let mut ts_overflow = raw.clone();
            ts_overflow[20..28].copy_from_slice(&(i64::MAX - 3_000).to_le_bytes());
            assert!(
                MiniHeader::parse(&ts_overflow).is_err(),
                "{label}: page_min_ts + step_hint/delta overflow must fail"
            );
            // Also test first_ts_rel + page_min_ts overflow directly.
            let mut ts_first_overflow = raw.clone();
            ts_first_overflow[20..28].copy_from_slice(&(i64::MAX - 500).to_le_bytes());
            assert!(
                MiniHeader::parse(&ts_first_overflow).is_err(),
                "{label}: page_min_ts + first_ts_rel overflow must fail"
            );

            // 8. n_series == 0 and n_series > MINI_MAX_SERIES.
            let mut zero_series = raw.clone();
            zero_series[4..8].copy_from_slice(&0u32.to_le_bytes());
            assert!(MiniHeader::parse(&zero_series).is_err());
            let mut huge_series = raw.clone();
            huge_series[4..8].copy_from_slice(&((MINI_MAX_SERIES as u32) + 1).to_le_bytes());
            assert!(MiniHeader::parse(&huge_series).is_err());
        }

        // 9. V2 mutually exclusive STEP_HINT | CUSTOM_STEP must be rejected.
        let mut combo_v2 = v2_raw.clone();
        combo_v2[HEADER_LEN + cases_v1.len() * 4 + cases_v1.len()] |=
            MINI_STEP_HINT | MINI_CUSTOM_STEP;
        assert!(MiniHeader::parse(&combo_v2).is_err());

        // 10. Extreme valid timestamps near i64::MIN and i64::MAX round-trip bit-exactly!
        for base in [i64::MIN, i64::MAX - 10_000] {
            let mut bx = MiniPageBuilder::new();
            let edge_pts = [
                SampleRef {
                    ts: base,
                    bits: (-0.0f64).to_bits(),
                    detail: &[],
                },
                SampleRef {
                    ts: base + 5_000,
                    bits: kernel::STALE_BITS,
                    detail: &[],
                },
                SampleRef {
                    ts: base + 10_000,
                    bits: f64::MAX.to_bits(),
                    detail: &[],
                },
            ];
            assert!(eligible(&edge_pts) && bx.can_fit(1, &edge_pts, 64 * 1024));
            bx.push(1, &edge_pts);
            let mut buf = Vec::new();
            bx.finish(&mut buf, &mut Vec::new()).unwrap();
            let view = MiniPageView::parse(&buf).unwrap();
            let mut got = Vec::new();
            view.decode_all_pairs(0, &mut got).unwrap();
            assert_eq!(
                got,
                vec![
                    [base as u64, (-0.0f64).to_bits()],
                    [(base + 5_000) as u64, kernel::STALE_BITS],
                    [(base + 10_000) as u64, f64::MAX.to_bits()],
                ]
            );
        }
    }

    /// Scalar reference byte-plane transposition (the pre-kernel `MINI`/`MIN2` writer).
    fn ref_transpose_u32(out: &mut Vec<u8>, vals: &[u32]) {
        for b in 0..4 {
            out.extend(vals.iter().map(|&v| (v >> (b * 8)) as u8));
        }
    }
    fn ref_transpose_u64(out: &mut Vec<u8>, vals: &[u64]) {
        for b in 0..8 {
            out.extend(vals.iter().map(|&v| (v >> (b * 8)) as u8));
        }
    }

    fn mix(i: u64) -> u64 {
        let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    const EDGE_BITS: [u64; 8] = [
        0x8000_0000_0000_0000, // -0.0
        0x7ff8_0000_0000_0000, // NaN
        0x7ff8_dead_beef_0001, // NaN with payload
        kernel::STALE_BITS,
        0x7ff0_0000_0000_0000, // +Inf
        0xfff0_0000_0000_0000, // -Inf
        1,                     // min subnormal
        u64::MAX,
    ];

    #[test]
    fn transpose_and_gather_kernels_match_scalar_planes_bit_exact() {
        for n in 0..=300usize {
            let v32: Vec<u32> = (0..n as u64).map(|i| mix(i ^ 0x55) as u32).collect();
            let v64: Vec<u64> = (0..n as u64)
                .map(|i| {
                    if i % 7 == 3 {
                        EDGE_BITS[i as usize % EDGE_BITS.len()]
                    } else {
                        mix(i)
                    }
                })
                .collect();
            // Non-empty prefix exercises appending at an unaligned base offset.
            let (mut got32, mut want32) = (vec![0xa5u8; 3], vec![0xa5u8; 3]);
            push_transposed_u32(&mut got32, &v32);
            ref_transpose_u32(&mut want32, &v32);
            assert_eq!(got32, want32, "u32 transpose n={n}");
            let (mut got64, mut want64) = (vec![0x5au8; 5], vec![0x5au8; 5]);
            push_transposed_u64(&mut got64, &v64);
            ref_transpose_u64(&mut want64, &v64);
            assert_eq!(got64, want64, "u64 transpose n={n}");
            if n == 0 {
                continue;
            }
            let (p32, p64) = (&want32[3..], &want64[5..]);
            for start in [0usize, 1, n / 3, n.saturating_sub(9)] {
                for len in [1usize, 7, 8, 9, 15, 16, 17, 63, 64] {
                    if start + len > n || len > MINI_MAX_POINTS {
                        continue;
                    }
                    let mut d32 = [0u32; MINI_MAX_POINTS];
                    gather_u32_plane(p32, n, start, &mut d32[..len]).unwrap();
                    let mut d64 = [0u64; MINI_MAX_POINTS];
                    gather_u64_plane(p64, n, start, &mut d64[..len]).unwrap();
                    for k in 0..len {
                        assert_eq!(d32[k], read_u32_plane(p32, n, start + k));
                        assert_eq!(d64[k], read_u64_plane(p64, n, start + k));
                        assert_eq!(d64[k], v64[start + k]);
                    }
                }
            }
            // Out-of-range gathers are rejected, never panic.
            let mut d = [0u64; MINI_MAX_POINTS];
            assert!(gather_u64_plane(p64, n, n, &mut d[..1]).is_err());
            assert!(gather_u64_plane(p64, n + 1, 0, &mut d[..8.min(n)]).is_err());
            assert!(gather_u32_plane(p32, n, usize::MAX, &mut [0u32; 8]).is_err());
        }
    }

    /// Builds every eligible series shape for lengths `1..=max_pts` (irregular/custom/hinted
    /// timestamps x varying/constant values, with IEEE-754 edge bit patterns).
    fn simd_parity_cases(max_pts: usize, id_base: u32) -> Vec<(SeriesId, Vec<(i64, u64)>)> {
        let base_ts = 1_700_000_000_000i64;
        let mut cases = Vec::new();
        let mut id = id_base;
        for n in 1..=max_pts {
            for shape in 0..5u64 {
                let pts: Vec<(i64, u64)> = (0..n as i64)
                    .map(|k| {
                        let ts = match shape {
                            0 | 2 => base_ts + k * 15_000,
                            1 => base_ts + k * 7_000,
                            _ => base_ts + k * 10_000 + k * k * 13 + (mix(k as u64) % 97) as i64,
                        };
                        let bits = match shape {
                            2 | 4 => EDGE_BITS[n % EDGE_BITS.len()],
                            _ if k % 5 == 4 => EDGE_BITS[(k as usize + n) % EDGE_BITS.len()],
                            _ => mix(((n as u64) << 8) | (k as u64) | (shape << 20)),
                        };
                        (ts, bits)
                    })
                    .collect();
                let refs: Vec<_> = pts
                    .iter()
                    .map(|&(ts, bits)| SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    })
                    .collect();
                if max_pts == MINI_V1_MAX_POINTS || eligible(&refs) {
                    cases.push((id, pts));
                    id += 1;
                }
            }
        }
        cases
    }

    fn assert_view_parity(raw: &[u8], cases: &[(SeriesId, Vec<(i64, u64)>)], label: &str) {
        let view = MiniPageView::parse(raw).unwrap();
        assert_eq!(view.series_count(), cases.len());
        let (mut cur, mut pcur, mut got) =
            (MiniCursor::default(), MiniCursor::default(), Vec::new());
        for (i, (id, pts)) in cases.iter().enumerate() {
            assert_eq!(view.find_id(*id), Some(i));
            view.decode_all_pairs_cursor(i, &mut cur, &mut got).unwrap();
            let want: Vec<[u64; 2]> = pts.iter().map(|&(t, b)| [t as u64, b]).collect();
            assert_eq!(got, want, "{label}: id={id} len={}", pts.len());
            // Cursor-free sub-range + last-only decode.
            let n = pts.len();
            let (lo, hi) = (pts[n / 4].0, pts[(3 * n) / 4].0);
            let mut sub: Vec<[u64; 2]> = Vec::new();
            view.decode_series(i, lo, hi, &mut sub, false).unwrap();
            let want_sub: Vec<[u64; 2]> = want
                .iter()
                .copied()
                .filter(|p| (p[0] as i64) >= lo && (p[0] as i64) <= hi)
                .collect();
            assert_eq!(sub, want_sub, "{label}: subrange id={id}");
            sub.clear();
            view.decode_series(i, lo, hi, &mut sub, true).unwrap();
            assert_eq!(sub, vec![*want_sub.last().unwrap()]);
            assert!(view.has_point_in(i, lo, hi).unwrap());
            assert!(!view.has_point_in(i, pts[n - 1].0 + 1, i64::MAX).unwrap());
            // Point probes: every 3rd timestamp plus the last one and a few misses.
            let mut targets: Vec<i64> = pts.iter().step_by(3).map(|p| p.0).collect();
            targets.push(pts[n - 1].0);
            targets.push(pts[n - 1].0 + 1);
            targets.sort_unstable();
            targets.dedup();
            let mut probed = Vec::new();
            view.probe_ts_sorted(i, Some(&mut pcur), &targets, &mut probed)
                .unwrap();
            let want_probe: Vec<(i64, u64)> = pts
                .iter()
                .copied()
                .filter(|p| targets.binary_search(&p.0).is_ok())
                .collect();
            let got_probe: Vec<(i64, u64)> = probed.iter().map(|p| (p.ts, p.bits)).collect();
            assert_eq!(got_probe, want_probe, "{label}: probe id={id}");
        }
    }

    #[test]
    fn min2_and_mini_v1_simd_untranspose_decode_parity_all_lengths() {
        // MIN2: every eligible shape for 1..=64 points/series.
        let cases = simd_parity_cases(MINI_MAX_POINTS, 1);
        assert!(cases.iter().any(|c| c.1.len() == MINI_MAX_POINTS));
        let mut b = MiniPageBuilder::new();
        for (id, pts) in &cases {
            let refs: Vec<_> = pts
                .iter()
                .map(|&(ts, bits)| SampleRef {
                    ts,
                    bits,
                    detail: &[],
                })
                .collect();
            b.push(*id, &refs);
        }
        let (mut raw, mut ids) = (Vec::new(), Vec::new());
        b.finish(&mut raw, &mut ids).unwrap();
        assert_eq!(le_u32(&raw), MINI_MAGIC);
        assert_view_parity(&raw, &cases, "min2");

        // Legacy v0.7.0 MINI: every shape for 1..=16 points/series (straddles the 8-elem gate).
        let v1_cases = simd_parity_cases(MINI_V1_MAX_POINTS, 1);
        let (v1_raw, _) = encode_v1_page(&v1_cases).unwrap();
        assert_eq!(le_u32(&v1_raw), MINI_MAGIC_V1);
        assert_eq!(
            MiniHeader::parse(&v1_raw).unwrap().version(),
            MiniVersion::V1
        );
        assert_view_parity(&v1_raw, &v1_cases, "mini-v1");
    }

    #[test]
    fn min2_simd_untranspose_parity_1_to_8192_series_per_page() {
        let base_ts = 1_700_000_000_000i64;
        for n_series in [1usize, 7, 8, 63, 64, 65, 1000, MINI_MAX_SERIES] {
            let cases: Vec<(SeriesId, Vec<(i64, u64)>)> = (0..n_series)
                .map(|s| {
                    let n = 1 + (mix(s as u64) % 42) as usize;
                    let irregular = s % 3 != 0;
                    let pts = (0..n as i64)
                        .map(|k| {
                            let ts = base_ts
                                + (s as i64 % 17) * 1_000
                                + k * 15_000
                                + if irregular { k * k * 11 } else { 0 };
                            let bits = if (s + k as usize).is_multiple_of(11) {
                                EDGE_BITS[(s + k as usize) % EDGE_BITS.len()]
                            } else {
                                mix(((s as u64) << 16) | (k as u64))
                            };
                            (ts, bits)
                        })
                        .collect();
                    (s as u32 * 3 + 1, pts)
                })
                .collect();
            let mut b = MiniPageBuilder::new();
            for (id, pts) in &cases {
                let refs: Vec<_> = pts
                    .iter()
                    .map(|&(ts, bits)| SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    })
                    .collect();
                assert!(eligible(&refs));
                b.push(*id, &refs);
            }
            let mut raw = Vec::new();
            b.finish(&mut raw, &mut Vec::new()).unwrap();
            let view = MiniPageView::parse(&raw).unwrap();
            assert_eq!(view.series_count(), n_series);
            let (mut cur, mut got) = (MiniCursor::default(), Vec::new());
            for (i, (id, pts)) in cases.iter().enumerate() {
                view.decode_all_pairs_cursor(i, &mut cur, &mut got).unwrap();
                let want: Vec<[u64; 2]> = pts.iter().map(|&(t, b)| [t as u64, b]).collect();
                assert_eq!(got, want, "n_series={n_series} id={id}");
            }
        }
    }
}
